use std::{
  collections::{BTreeMap, HashMap},
  str,
  sync::{
    Arc,
    Mutex as StdMutex,
    PoisonError,
    atomic::{AtomicBool, Ordering as AtomicOrdering},
  },
  time::{Duration, Instant},
};

use dashmap::{DashMap, mapref::entry::Entry};
use flub::Error;
use jiff::Timestamp;
use lru::LruCache;
use misstep::Report;
use ncro_config::{
  FilterAction,
  FilterField,
  FilterRule,
  NarUrlMode,
  OnUnavailable,
  UpstreamConfig,
};
use ncro_db::{Db, DbError, RouteEntry};
use ncro_health::{Prober, Status};
use ncro_narinfo::{NarInfo, NarInfoError, is_store_hash, parse_public_key};
use ncro_upstream::{BackendError, Upstreams};
use reqwest::{
  Method,
  header::{HeaderMap, HeaderName, HeaderValue},
};
use tokio::{
  sync::{Mutex, RwLock, Semaphore},
  task::JoinSet,
  time,
};

#[derive(Debug, Error)]
pub enum RouterError {
  #[error("not found in any upstream")]
  NotFound,
  #[error("required upstreams unavailable: {0:?}")]
  UpstreamUnavailable(Vec<String>),
  #[error("no candidates for {0:?}")]
  NoCandidates(String),
  #[error("narinfo signature verification failed")]
  SignatureVerificationFailed,
  #[error("fetch narinfo")]
  Backend(#[from] BackendError),
  #[error("parse narinfo")]
  ParseNarinfo(#[from] NarInfoError),
}

#[derive(Debug, Error)]
pub enum UpstreamRegistrationError {
  #[error("invalid upstream public key")]
  PublicKey(#[from] NarInfoError),
}

pub trait RouterUpstream {
  fn url(&self) -> &str;
  fn public_key(&self) -> &str;
  fn public_keys(&self) -> &[String];
  fn filters(&self) -> &[FilterRule];
  fn nar_url_mode(&self) -> NarUrlMode;
  fn narinfo_timeout(&self) -> Option<Duration>;
  fn on_unavailable(&self) -> OnUnavailable;
}

impl RouterUpstream for UpstreamConfig {
  fn url(&self) -> &str {
    &self.url
  }

  fn public_key(&self) -> &str {
    &self.public_key
  }

  fn public_keys(&self) -> &[String] {
    &self.public_keys
  }

  fn filters(&self) -> &[FilterRule] {
    &self.filters
  }

  fn nar_url_mode(&self) -> NarUrlMode {
    self.nar_url_mode
  }

  fn narinfo_timeout(&self) -> Option<Duration> {
    self.narinfo_timeout.as_ref().map(|timeout| timeout.0)
  }

  fn on_unavailable(&self) -> OnUnavailable {
    self.on_unavailable
  }
}

#[derive(Debug, Clone)]
pub struct ResolveResult {
  pub url:           String,
  pub latency_ms:    f64,
  pub cache_hit:     bool,
  pub narinfo_bytes: Option<Vec<u8>>,
}

/// Carries a narinfo request's [`Hop`] between ncro instances.
pub const HOP_HEADER: HeaderName = HeaderName::from_static("x-ncro-hop");

/// How many ncro instances a narinfo lookup has passed through.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Hop {
  Client,
  Peer,
  PeerOfPeer,
}

impl Hop {
  #[must_use]
  pub fn from_headers(headers: &HeaderMap) -> Self {
    match headers.get(HOP_HEADER) {
      None => Self::Client,
      Some(value) if *value == "1" => Self::Peer,
      Some(_) => Self::PeerOfPeer,
    }
  }

  /// The [`HOP_HEADER`] value for requests this lookup sends upstream.
  #[must_use]
  pub const fn outgoing(self) -> HeaderValue {
    match self {
      Self::Client => HeaderValue::from_static("1"),
      Self::Peer | Self::PeerOfPeer => HeaderValue::from_static("2"),
    }
  }
}

#[derive(Clone)]
pub struct Router {
  inner: Arc<RouterInner>,
}

#[derive(Debug, Clone, Copy)]
pub struct RouterTuning {
  pub max_concurrent_races:      u32,
  pub per_upstream_max_inflight: u32,
  pub in_memory_negative_ttl:    Duration,
  pub upstream_cooldown:         Duration,
}

/// A bounded LRU whose entries expire `ttl` after insertion.
struct TtlCache<V> {
  entries:  StdMutex<LruCache<String, (Instant, V)>>,
  capacity: usize,
  ttl:      Duration,
}

impl<V: Clone> TtlCache<V> {
  fn new(capacity: usize, ttl: Duration) -> Self {
    Self {
      entries: StdMutex::new(LruCache::unbounded()),
      capacity: capacity.max(1),
      ttl,
    }
  }

  fn get(&self, key: &str) -> Option<V> {
    let mut entries =
      self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    let (inserted, value) = entries.get(key)?;
    if inserted.elapsed() < self.ttl {
      return Some(value.clone());
    }
    entries.pop(key);
    None
  }

  fn insert(&self, key: String, value: V) {
    let mut entries =
      self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    entries.put(key, (Instant::now(), value));
    if entries.len() > self.capacity {
      entries.pop_lru();
    }
  }

  fn invalidate(&self, key: &str) {
    let mut entries =
      self.entries.lock().unwrap_or_else(PoisonError::into_inner);
    entries.pop(key);
  }
}

struct RouterInner {
  db:                       Db,
  prober:                   Prober,
  route_ttl:                Duration,
  race_timeout:             Duration,
  negative_ttl:             Duration,
  upstreams:                Upstreams,
  upstream_settings:        RwLock<HashMap<String, UpstreamSettings>>,
  inflight:                 DashMap<String, Arc<Mutex<()>>>,
  lru:                      TtlCache<Arc<ResolveResult>>,
  miss_lru:                 TtlCache<()>,
  built_at:                 TtlCache<Instant>,
  race_semaphore:           Arc<Semaphore>,
  per_upstream_limit:       u32,
  upstream_semaphores:      DashMap<(String, Hop), Arc<Semaphore>>,
  upstream_cooldown:        DashMap<String, Cooldown>,
  upstream_cooldown_window: Duration,
}

/// Per-upstream configuration. Unregistered upstreams (such as discovered
/// peers) use [`Default`], which notably sets `on_unavailable = Skip`.
#[derive(Debug, Clone)]
struct UpstreamSettings {
  public_keys:     Vec<String>,
  filters:         Vec<FilterRule>,
  nar_url_mode:    NarUrlMode,
  narinfo_timeout: Option<Duration>,
  on_unavailable:  OnUnavailable,
}

impl Default for UpstreamSettings {
  fn default() -> Self {
    Self {
      public_keys:     Vec::new(),
      filters:         Vec::new(),
      nar_url_mode:    NarUrlMode::default(),
      narinfo_timeout: None,
      on_unavailable:  OnUnavailable::Skip,
    }
  }
}

/// Races skip an upstream while it has a cooldown entry. Only a successful
/// background probe removes the entry, so no client request waits on a host
/// that may still be down.
#[derive(Debug, Clone, Copy)]
enum Cooldown {
  Until(Instant),
  /// The cooldown expired and a single probe is testing the upstream.
  Probing,
}

/// Restarts the cooldown on drop unless settled, so a cancelled or panicking
/// probe cannot leave an upstream stuck in [`Cooldown::Probing`].
struct ProbeGuard {
  router:  Router,
  url:     String,
  settled: bool,
}

impl ProbeGuard {
  const fn new(router: Router, url: String) -> Self {
    Self {
      router,
      url,
      settled: false,
    }
  }

  fn settle(mut self, reachable: bool) {
    self.settled = true;
    if reachable {
      if self
        .router
        .inner
        .upstream_cooldown
        .remove_if(&self.url, |_, state| matches!(state, Cooldown::Probing))
        .is_some()
      {
        tracing::info!(upstream = self.url, "upstream reachable again");
      }
    } else {
      self.restart_cooldown();
    }
  }

  fn restart_cooldown(&self) {
    if let Entry::Occupied(mut entry) =
      self.router.inner.upstream_cooldown.entry(self.url.clone())
      && matches!(*entry.get(), Cooldown::Probing)
    {
      entry.insert(Cooldown::Until(
        Instant::now() + self.router.inner.upstream_cooldown_window,
      ));
    }
  }
}

impl Drop for ProbeGuard {
  fn drop(&mut self) {
    if !self.settled {
      self.restart_cooldown();
    }
  }
}

#[derive(Debug)]
struct RaceResult {
  url:        String,
  latency_ms: f64,
}

enum CommitOutcome {
  Accepted(ResolveResult),
  Rejected,
}

enum CachedFilterCheck {
  /// The cached narinfo, if any, still passes the upstream's filters.
  Cached,
  /// A freshly fetched narinfo passed where the cached one did not.
  Fetched(Vec<u8>),
  Rejected,
}

struct GroupOutcome {
  winner:     Option<RaceResult>,
  attempts:   u32,
  /// Upstreams that failed or hit the deadline without answering.
  unanswered: Vec<String>,
  /// Upstreams still in flight when `winner` answered.
  pending:    Vec<String>,
}

enum RaceOutcome {
  Won(ResolveResult),
  /// No upstream that answered has the path. `confirmed` is false when a
  /// `skip` upstream could not be asked, so the miss must not be remembered.
  NotFound {
    confirmed: bool,
  },
}

enum RaceAttempt {
  Winner(RaceResult),
  NotFound {
    upstream: String,
  },
  Unanswered {
    upstream:             String,
    upstream_unavailable: bool,
  },
}

impl RaceAttempt {
  fn upstream(&self) -> &str {
    match self {
      Self::Winner(result) => &result.url,
      Self::NotFound { upstream } | Self::Unanswered { upstream, .. } => {
        upstream
      },
    }
  }
}

struct InflightGuard<'a> {
  map: &'a DashMap<String, Arc<Mutex<()>>>,
  key: String,
  arc: Arc<Mutex<()>>,
}

impl Drop for InflightGuard<'_> {
  fn drop(&mut self) {
    self
      .map
      .remove_if(&self.key, |_, v| Arc::ptr_eq(v, &self.arc));
  }
}

/// Compression accepted when resolving an upstream NAR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NarCompression<'a> {
  Any,
  Exact(&'a str),
  NoneOrCompressed,
}

/// Resolved upstream path and compression metadata for a NAR fetch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamNar {
  /// Upstream URL path with leading `/`, derived from the upstream narinfo.
  pub path:        String,
  /// Upstream narinfo `Compression:` value.
  pub compression: String,
  /// Uncompressed NAR byte size from `NarSize:`.
  pub nar_size:    u64,
}

impl Router {
  /// Create a router backed by the database and health prober.
  #[must_use]
  pub fn new(
    db: Db,
    prober: Prober,
    upstreams: Upstreams,
    route_ttl: Duration,
    race_timeout: Duration,
    negative_ttl: Duration,
    tuning: RouterTuning,
  ) -> Self {
    let inner = Arc::new(RouterInner {
      db,
      prober,
      route_ttl,
      race_timeout,
      negative_ttl,
      upstreams,
      upstream_settings: RwLock::new(HashMap::new()),
      inflight: DashMap::new(),
      lru: TtlCache::new(1024, route_ttl),
      miss_lru: TtlCache::new(32_768, tuning.in_memory_negative_ttl),
      built_at: TtlCache::new(4096, negative_ttl),
      race_semaphore: Arc::new(Semaphore::new(
        usize::try_from(tuning.max_concurrent_races).unwrap_or(64),
      )),
      per_upstream_limit: tuning.per_upstream_max_inflight,
      upstream_semaphores: DashMap::new(),
      upstream_cooldown: DashMap::new(),
      upstream_cooldown_window: tuning.upstream_cooldown,
    });
    // Weak, since the prober is owned by the router it would call back into.
    let router = Arc::downgrade(&inner);
    inner.prober.set_removal_hook(move |url| {
      if let Some(router) = router.upgrade() {
        router.upstream_cooldown.remove(url);
        router
          .upstream_semaphores
          .retain(|(upstream, _), _| upstream != url);
      }
    });
    Self { inner }
  }

  /// # Errors
  ///
  /// Returns [`UpstreamRegistrationError`] if the upstream public key is
  /// invalid or a per-upstream HTTP client cannot be built.
  pub async fn register_upstream(
    &self,
    upstream: &(impl RouterUpstream + Sync + ?Sized),
  ) -> Result<(), UpstreamRegistrationError> {
    let public_keys = normalized_public_keys(
      upstream.public_key().to_string(),
      upstream.public_keys().to_vec(),
    );
    for key in &public_keys {
      parse_public_key(key)?;
    }
    let settings = UpstreamSettings {
      public_keys,
      filters: upstream.filters().to_vec(),
      nar_url_mode: upstream.nar_url_mode(),
      narinfo_timeout: upstream.narinfo_timeout(),
      on_unavailable: upstream.on_unavailable(),
    };
    self
      .inner
      .upstream_settings
      .write()
      .await
      .insert(upstream.url().to_string(), settings);
    Ok(())
  }

  #[cfg(test)]
  async fn register_upstream_filters(
    &self,
    url: String,
    filters: Vec<FilterRule>,
  ) {
    self
      .inner
      .upstream_settings
      .write()
      .await
      .entry(url)
      .or_default()
      .filters = filters;
  }

  /// Reads `upstream`'s settings, or the defaults for an unregistered one.
  async fn with_settings<T>(
    &self,
    upstream: &str,
    read: impl FnOnce(&UpstreamSettings) -> T,
  ) -> T {
    let settings = self.inner.upstream_settings.read().await;
    match settings.get(upstream) {
      Some(found) => read(found),
      None => read(&UpstreamSettings::default()),
    }
  }

  /// Keep only upstreams that block a definitive miss. Discovered peers
  /// have no settings and are always optional.
  pub async fn retain_required(&self, unanswered: &mut Vec<String>) {
    let settings = self.inner.upstream_settings.read().await;
    unanswered.retain(|url| {
      settings
        .get(url)
        .is_some_and(|s| s.on_unavailable == OnUnavailable::Fail)
    });
  }

  /// How long a confirmed miss is remembered.
  #[must_use]
  pub fn negative_ttl(&self) -> Duration {
    self.inner.negative_ttl
  }

  /// The timeout for a narinfo-sized fetch from `upstream`.
  pub async fn narinfo_timeout(&self, upstream: &str) -> Duration {
    self
      .with_settings(upstream, |s| s.narinfo_timeout)
      .await
      .unwrap_or(self.inner.race_timeout)
  }

  /// The keys `upstream`'s signatures must verify against, or [`None`] when it
  /// has none configured and is trusted as is.
  pub async fn public_keys(&self, upstream: &str) -> Option<Vec<String>> {
    self
      .with_settings(upstream, |s| {
        (!s.public_keys.is_empty()).then(|| s.public_keys.clone())
      })
      .await
  }

  /// Resolve through a last-resort fallback cache without using route cache,
  /// health, priority, cooldown, filters, or route persistence.
  ///
  /// # Errors
  ///
  /// Returns [`RouterError::NotFound`] if the fallback cache does not have the
  /// narinfo, or propagates fetch/parse/signature errors from the fallback.
  pub async fn resolve_fallback(
    &self,
    store_hash: &str,
    upstream: &str,
    hop: Hop,
  ) -> Result<ResolveResult, RouterError> {
    let start = Instant::now();
    let (body, _) = self.fetch_narinfo(upstream, store_hash, hop).await?;
    let narinfo_bytes = self
      .response_narinfo_bytes(upstream, store_hash, body.as_deref())
      .await;
    Ok(ResolveResult {
      url: upstream.to_string(),
      latency_ms: start.elapsed().as_secs_f64() * 1000.0,
      cache_hit: false,
      narinfo_bytes,
    })
  }

  /// Drop remembered misses so the next lookup races upstreams again.
  ///
  /// # Errors
  ///
  /// Returns [`DbError`] if the persisted negative cache cannot be updated.
  pub async fn forget_misses(
    &self,
    store_hashes: &[String],
  ) -> Result<(), DbError> {
    let now = Instant::now();
    for store_hash in store_hashes {
      self.inner.built_at.insert(store_hash.clone(), now);
      self.inner.miss_lru.invalidate(store_hash);
    }
    self.inner.db.clear_negatives(store_hashes).await
  }

  /// Resolve a narinfo hash to an upstream URL by checking the route cache
  /// then racing all candidates.
  ///
  /// # Errors
  ///
  /// Returns [`RouterError::NotFound`] if no upstream has the path, and
  /// [`RouterError::UpstreamUnavailable`] if a required upstream
  /// did not answer.
  pub async fn resolve(
    &self,
    store_hash: &str,
    candidates: &[String],
    hop: Hop,
  ) -> Result<ResolveResult, RouterError> {
    if let Some(result) = self.resolve_cached(store_hash, hop).await? {
      return Ok(result);
    }
    if hop == Hop::PeerOfPeer {
      return Err(RouterError::NotFound);
    }
    ncro_metrics::get().narinfo_cache_misses.inc();

    let lock = (hop == Hop::Client).then(|| {
      match self.inner.inflight.entry(store_hash.to_string()) {
        Entry::Occupied(entry) => {
          ncro_metrics::get().narinfo_singleflight_waiters.inc();
          Arc::clone(entry.get())
        },
        Entry::Vacant(entry) => {
          let inserted = entry.insert(Arc::new(Mutex::new(())));
          Arc::clone(&inserted)
        },
      }
    });
    let _guard = match &lock {
      Some(lock) => Some(lock.lock().await),
      None => None,
    };
    let _cleanup = lock.as_ref().map(|lock| {
      InflightGuard {
        map: &self.inner.inflight,
        key: store_hash.to_string(),
        arc: Arc::clone(lock),
      }
    });
    if lock.is_some()
      && let Some(result) = self.resolve_cached(store_hash, hop).await?
    {
      return Ok(result);
    }

    let race_start = Instant::now();
    let outcome = self.race(store_hash, candidates, hop).await;
    let built_during_race = || {
      self
        .inner
        .built_at
        .get(store_hash)
        .is_some_and(|built| built >= race_start)
    };

    if hop == Hop::Client
      && !built_during_race()
      && matches!(outcome, Ok(RaceOutcome::NotFound { confirmed: true }))
    {
      self.inner.miss_lru.insert(store_hash.to_string(), ());
      let _ = self
        .inner
        .db
        .set_negative(store_hash, self.inner.negative_ttl)
        .await;

      // Relies on forget_misses setting built_at before it clears misses.
      if built_during_race() {
        self.inner.miss_lru.invalidate(store_hash);
        let _ = self
          .inner
          .db
          .clear_negatives(&[store_hash.to_string()])
          .await;
      }
    }

    match outcome? {
      RaceOutcome::Won(result) => Ok(result),
      RaceOutcome::NotFound { .. } => Err(RouterError::NotFound),
    }
  }

  async fn resolve_cached(
    &self,
    store_hash: &str,
    hop: Hop,
  ) -> Result<Option<ResolveResult>, RouterError> {
    if self.inner.miss_lru.get(store_hash).is_some() {
      ncro_metrics::get().narinfo_memory_negative_hits.inc();
      return Err(RouterError::NotFound);
    }
    if let Some(result) = self.valid_cached_route(store_hash, hop).await {
      return Ok(Some(result));
    }
    let negative = self.inner.db.is_negative(store_hash).await;
    if route_cache_ok(negative, "read negative cache") == Some(true) {
      return Err(RouterError::NotFound);
    }
    Ok(None)
  }

  async fn valid_cached_route(
    &self,
    store_hash: &str,
    hop: Hop,
  ) -> Option<ResolveResult> {
    if let Some(cached) = self.inner.lru.get(store_hash) {
      let fetched = match self
        .cached_route_filter_check(
          &cached.url,
          store_hash,
          cached.narinfo_bytes.as_deref(),
          hop,
        )
        .await
      {
        CachedFilterCheck::Cached => None,
        CachedFilterCheck::Fetched(bytes) => Some(bytes),
        CachedFilterCheck::Rejected => {
          self.inner.lru.invalidate(store_hash);
          return None;
        },
      };
      ncro_metrics::get().narinfo_cache_hits.inc();
      let mut result = (*cached).clone();
      result.cache_hit = true;
      if let Some(bytes) = fetched {
        result.narinfo_bytes = self
          .response_narinfo_bytes(&cached.url, store_hash, Some(&bytes))
          .await;
        self
          .inner
          .lru
          .insert(store_hash.to_string(), Arc::new(result.clone()));
      }
      return Some(result);
    }
    let route = self.inner.db.get_route(store_hash).await;
    let mut entry = route_cache_ok(route, "read route")??;
    if !entry.is_valid() {
      return None;
    }
    let health = self.inner.prober.get_health(&entry.upstream_url).await;
    let admitted = self.admits(&entry.upstream_url);
    if health.as_ref().is_some_and(|h| h.status == Status::Down) || !admitted {
      return None;
    }
    match self
      .cached_route_filter_check(
        &entry.upstream_url,
        store_hash,
        entry.narinfo_bytes.as_deref(),
        hop,
      )
      .await
    {
      CachedFilterCheck::Cached if entry.narinfo_bytes.is_some() => {},
      CachedFilterCheck::Cached => {
        let Ok((Some(bytes), _)) = self
          .fetch_narinfo(&entry.upstream_url, store_hash, hop)
          .await
        else {
          return None;
        };
        entry.narinfo_bytes = Some(bytes);
        route_cache_ok(self.inner.db.set_route(&entry).await, "store route");
      },
      CachedFilterCheck::Fetched(bytes) => {
        entry.narinfo_bytes = Some(bytes);
        route_cache_ok(self.inner.db.set_route(&entry).await, "store route");
      },
      CachedFilterCheck::Rejected => return None,
    }
    ncro_metrics::get().narinfo_cache_hits.inc();
    let narinfo_bytes = self
      .response_narinfo_bytes(
        &entry.upstream_url,
        store_hash,
        entry.narinfo_bytes.as_deref(),
      )
      .await;
    let result = ResolveResult {
      url: entry.upstream_url.clone(),
      latency_ms: entry.latency_ema,
      cache_hit: true,
      narinfo_bytes,
    };
    let arc = Arc::new(result.clone());
    self.inner.lru.insert(store_hash.to_string(), arc);
    Some(result)
  }

  async fn race(
    &self,
    store_hash: &str,
    candidates: &[String],
    hop: Hop,
  ) -> Result<RaceOutcome, RouterError> {
    if candidates.is_empty() {
      return Err(RouterError::NoCandidates(store_hash.to_string()));
    }
    // Group candidates by priority. Lower number means higher priority, tried
    // first. Upstreams whose health entry is missing get i32::MAX so that they
    // fall into the lowest-priority group rather than being silently dropped.
    let mut groups: BTreeMap<i32, Vec<String>> = BTreeMap::new();
    let mut unanswered = Vec::new();
    for url in candidates {
      let health = self.inner.prober.get_health(url).await;
      // Checked even for a down upstream so an expired cooldown still probes
      // and clears before the prober marks it up again.
      let admitted = self.admits(url);
      let down = health.as_ref().is_some_and(|h| h.status == Status::Down);
      if down || !admitted {
        unanswered.push(url.clone());
      } else {
        let priority = health.map_or(i32::MAX, |h| h.priority);
        groups.entry(priority).or_default().push(url.clone());
      }
    }
    if groups.is_empty() {
      return self.decide_miss(unanswered, 0).await;
    }
    let _race_permit = if hop == Hop::Client {
      let wait_start = Instant::now();
      let permit = Arc::clone(&self.inner.race_semaphore)
        .acquire_owned()
        .await
        .map_err(|_| RouterError::UpstreamUnavailable(Vec::new()))?;
      ncro_metrics::get()
        .narinfo_race_wait_seconds
        .with_label_values(&["global"])
        .observe(wait_start.elapsed().as_secs_f64());
      Some(permit)
    } else {
      None
    };

    let mut attempts_total = 0_u32;
    for (_priority, group) in groups {
      let mut group_candidates = group;
      while !group_candidates.is_empty() {
        let outcome = self.race_group(store_hash, &group_candidates, hop).await;
        attempts_total += outcome.attempts;
        unanswered.extend(outcome.unanswered);
        let Some(winner) = outcome.winner else {
          break;
        };
        // If the winner cannot be used, only upstreams that had not answered
        // yet may still have the path.
        group_candidates = outcome.pending;
        let winner_url = winner.url.clone();
        match self.commit_winner(winner, store_hash, hop).await {
          Ok(CommitOutcome::Accepted(result)) => {
            ncro_metrics::get()
              .narinfo_upstream_attempts_per_resolve
              .with_label_values(&["success"])
              .observe(f64::from(attempts_total));
            return Ok(RaceOutcome::Won(result));
          },
          Ok(CommitOutcome::Rejected) => {},
          Err(err) if commit_error_is_retryable(&err) => {
            if let RouterError::Backend(backend) = &err {
              if backend.upstream_unavailable() {
                self.mark_cooldown(&winner_url);
              }
              unanswered.push(winner_url.clone());
            }
            tracing::warn!(
              upstream = &winner_url,
              store = store_hash,
              error = %Report::new(err),
              "narinfo winner could not be committed; trying next candidate"
            );
          },
          Err(err) => return Err(err),
        }
      }
    }
    self.decide_miss(unanswered, attempts_total).await
  }

  async fn decide_miss(
    &self,
    mut unanswered: Vec<String>,
    attempts: u32,
  ) -> Result<RaceOutcome, RouterError> {
    let confirmed = unanswered.is_empty();
    if !confirmed {
      self.retain_required(&mut unanswered).await;
    }
    let (outcome, label) = if unanswered.is_empty() {
      let label = if confirmed {
        "not_found"
      } else {
        "not_found_unconfirmed"
      };
      (Ok(RaceOutcome::NotFound { confirmed }), label)
    } else {
      (
        Err(RouterError::UpstreamUnavailable(unanswered)),
        "unavailable",
      )
    };
    ncro_metrics::get()
      .narinfo_upstream_attempts_per_resolve
      .with_label_values(&[label])
      .observe(f64::from(attempts));
    outcome
  }

  async fn race_group(
    &self,
    store_hash: &str,
    group: &[String],
    hop: Hop,
  ) -> GroupOutcome {
    let mut handles = JoinSet::new();
    let mut pending = HashMap::with_capacity(group.len());
    for upstream in group {
      let path = format!("/{store_hash}.narinfo");
      let backend = self.inner.upstreams.get(upstream);
      let timeout = self.narinfo_timeout(upstream).await;
      let gate = self.upstream_gate(upstream, hop);
      let waited = Arc::new(AtomicBool::new(false));
      pending.insert(upstream.as_str(), Arc::clone(&waited));
      let upstream = upstream.clone();
      handles.spawn(async move {
        let _permit = if let Ok(permit) = Arc::clone(&gate).try_acquire_owned()
        {
          permit
        } else {
          waited.store(true, AtomicOrdering::Relaxed);
          let Ok(permit) = gate.acquire_owned().await else {
            return RaceAttempt::Unanswered {
              upstream,
              upstream_unavailable: false,
            };
          };
          permit
        };
        let start = Instant::now();
        match backend
          .send(Method::HEAD, &path, hop_headers(hop), Some(timeout))
          .await
        {
          Ok(Some(_)) => {
            RaceAttempt::Winner(RaceResult {
              url:        upstream,
              latency_ms: start.elapsed().as_secs_f64() * 1000.0,
            })
          },
          Ok(None) => RaceAttempt::NotFound { upstream },
          Err(err) => {
            RaceAttempt::Unanswered {
              upstream,
              upstream_unavailable: err.upstream_unavailable(),
            }
          },
        }
      });
    }

    let mut unanswered = Vec::new();
    let mut attempts = 0_u32;
    let deadline = time::sleep(self.inner.race_timeout);
    tokio::pin!(deadline);

    let winner = loop {
      if handles.is_empty() {
        break None;
      }
      tokio::select! {
          () = &mut deadline => {
              // Cool down upstreams still in flight at the deadline, unless
              // they spent time queued behind our own per-upstream semaphore.
              for (upstream, waited) in &pending {
                  if !waited.load(AtomicOrdering::Relaxed) {
                      self.mark_cooldown(upstream);
                  }
              }
              break None
          },
          joined = handles.join_next() => {
              let Some(joined) = joined else { break None };
              attempts += 1;
              ncro_metrics::get().narinfo_upstream_attempts.inc();
              if let Ok(attempt) = &joined {
                  pending.remove(attempt.upstream());
              }
              match joined {
                  Ok(RaceAttempt::Winner(res)) => break Some(res),
                  Ok(RaceAttempt::Unanswered { upstream, upstream_unavailable }) => {
                      if upstream_unavailable {
                          self.mark_cooldown(&upstream);
                      }
                      unanswered.push(upstream);
                  },
                  Ok(RaceAttempt::NotFound { .. }) | Err(_) => {},
              }
          }
      }
    };

    let pending: Vec<String> =
      pending.into_keys().map(str::to_string).collect();
    if winner.is_some() {
      return GroupOutcome {
        winner,
        attempts,
        unanswered,
        pending,
      };
    }
    unanswered.extend(pending);
    GroupOutcome {
      winner,
      attempts,
      unanswered,
      pending: Vec::new(),
    }
  }

  /// Whether a race may use `url`. The first caller to see an expired
  /// cooldown starts the probe.
  fn admits(&self, url: &str) -> bool {
    let state = self.inner.upstream_cooldown.get(url).as_deref().copied();
    match state {
      None => return true,
      Some(Cooldown::Until(until)) if until <= Instant::now() => {},
      Some(_) => return false,
    }
    let Entry::Occupied(mut entry) =
      self.inner.upstream_cooldown.entry(url.to_string())
    else {
      return true;
    };
    if let Cooldown::Until(until) = *entry.get()
      && until <= Instant::now()
    {
      entry.insert(Cooldown::Probing);
      drop(entry);
      self.spawn_probe(url.to_string());
    }
    false
  }

  #[cfg(test)]
  fn in_cooldown(&self, url: &str) -> bool {
    self.inner.upstream_cooldown.get(url).is_some_and(|state| {
      match *state {
        Cooldown::Until(until) => until > Instant::now(),
        Cooldown::Probing => true,
      }
    })
  }

  fn mark_cooldown(&self, url: &str) {
    let window = self.inner.upstream_cooldown_window;
    let previous = self
      .inner
      .upstream_cooldown
      .insert(url.to_string(), Cooldown::Until(Instant::now() + window));
    if previous.is_none() {
      tracing::warn!(
        upstream = url,
        cooldown = ?window,
        "upstream unavailable; skipping it until a probe succeeds"
      );
    }
  }

  fn spawn_probe(&self, url: String) {
    let probe = ProbeGuard::new(self.clone(), url);
    tokio::spawn(async move {
      let timeout = probe.router.narinfo_timeout(&probe.url).await;
      let reachable = probe
        .router
        .inner
        .upstreams
        .get(&probe.url)
        .send(
          Method::HEAD,
          "/nix-cache-info",
          HeaderMap::new(),
          Some(timeout),
        )
        .await
        .map_or_else(|err| !err.upstream_unavailable(), |_| true);
      probe.settle(reachable);
    });
  }

  /// Peer races get their own gates, since a client race holds its gate
  /// permit while waiting on a peer whose race may need the reverse gate.
  fn upstream_gate(&self, upstream: &str, hop: Hop) -> Arc<Semaphore> {
    match self
      .inner
      .upstream_semaphores
      .entry((upstream.to_string(), hop))
    {
      Entry::Occupied(entry) => Arc::clone(entry.get()),
      Entry::Vacant(entry) => {
        Arc::clone(&entry.insert(Arc::new(Semaphore::new(
          usize::try_from(self.inner.per_upstream_limit).unwrap_or(8),
        ))))
      },
    }
  }

  /// Fetch the full narinfo, then record metrics, update the prober and DB
  /// for a race winner.
  ///
  /// Metrics and side-effects are only committed once the fetch succeeds, so
  /// a failure does not inflate the win/latency counters.
  async fn commit_winner(
    &self,
    winner: RaceResult,
    store_hash: &str,
    hop: Hop,
  ) -> Result<CommitOutcome, RouterError> {
    let (body, parsed) =
      self.fetch_narinfo(&winner.url, store_hash, hop).await?;
    if !self.upstream_allows_narinfo(&winner.url, &parsed).await {
      tracing::debug!(
        upstream = &winner.url,
        store_path = &parsed.store_path,
        "narinfo rejected by upstream filter"
      );
      return Ok(CommitOutcome::Rejected);
    }
    // harmonia appends `?hash=STORE_HASH` and needs it to locate the store
    // path, so the fetch keeps the query and only the lookup key drops it.
    let upstream_path = parsed.url.trim_start_matches('/');
    let key = upstream_path
      .split_once('?')
      .map_or(upstream_path, |(path, _)| path);
    let nar_url = match self.nar_url_mode(&winner.url).await {
      NarUrlMode::ToSelf => canonical_nar_url(&parsed.url, store_hash),
      NarUrlMode::Keep | NarUrlMode::ToUpstream => key.to_string(),
    };
    // Stored `/`-prefixed and host-stripped because the NAR handler appends it
    // to the upstream base. An upstream may publish an absolute URL here.
    let upstream_nar_url = format!("/{}", relative_nar_url(&parsed.url));

    ncro_metrics::get()
      .upstream_race_wins
      .with_label_values(&[&winner.url])
      .inc();
    ncro_metrics::get()
      .upstream_latency
      .with_label_values(&[&winner.url])
      .observe(winner.latency_ms / 1000.0);

    let ema = self.inner.prober.get_health(&winner.url).await.map_or(
      winner.latency_ms,
      |h| {
        self.inner.prober.alpha().mul_add(
          winner.latency_ms,
          (1.0 - self.inner.prober.alpha()) * h.ema_latency,
        )
      },
    );
    self
      .inner
      .prober
      .record_latency(&winner.url, winner.latency_ms)
      .await;
    let now = Timestamp::now();
    let stored = self
      .inner
      .db
      .set_route(&RouteEntry {
        store_path: store_hash.to_string(),
        upstream_url: winner.url.clone(),
        latency_ms: winner.latency_ms,
        latency_ema: ema,
        last_verified: now,
        query_count: 1,
        failure_count: 0,
        ttl: now
          .saturating_add(self.inner.route_ttl)
          .unwrap_or(Timestamp::MAX),
        nar_hash: parsed.nar_hash,
        nar_size: parsed.nar_size,
        nar_url,
        upstream_nar_url,
        narinfo_bytes: body.clone(),
      })
      .await;
    route_cache_ok(stored, "store route");
    let result = ResolveResult {
      url:           winner.url.clone(),
      latency_ms:    winner.latency_ms,
      cache_hit:     false,
      narinfo_bytes: self
        .response_narinfo_bytes(&winner.url, store_hash, body.as_deref())
        .await,
    };
    self
      .inner
      .lru
      .insert(store_hash.to_string(), Arc::new(result.clone()));
    Ok(CommitOutcome::Accepted(result))
  }

  async fn upstream_allows_narinfo(
    &self,
    upstream: &str,
    narinfo: &NarInfo,
  ) -> bool {
    self
      .with_settings(upstream, |s| narinfo_passes_filters(&s.filters, narinfo))
      .await
  }

  async fn cached_route_filter_check(
    &self,
    upstream: &str,
    store_hash: &str,
    narinfo_bytes: Option<&[u8]>,
    hop: Hop,
  ) -> CachedFilterCheck {
    if self.with_settings(upstream, |s| s.filters.is_empty()).await {
      return CachedFilterCheck::Cached;
    }
    if let Some(bytes) = narinfo_bytes
      && let Ok(narinfo) = NarInfo::parse(bytes)
      && self.upstream_allows_narinfo(upstream, &narinfo).await
    {
      return CachedFilterCheck::Cached;
    }

    if !self.admits(upstream) {
      return CachedFilterCheck::Rejected;
    }

    if let Ok((Some(body), parsed)) =
      self.fetch_narinfo(upstream, store_hash, hop).await
      && self.upstream_allows_narinfo(upstream, &parsed).await
    {
      return CachedFilterCheck::Fetched(body);
    }
    CachedFilterCheck::Rejected
  }

  /// Ask one upstream where it keeps the NAR for `store_hash`, enforcing its
  /// filters, `expected_narinfo`, and `compression`.
  ///
  /// # Errors
  ///
  /// Returns [`RouterError::NotFound`] if the upstream lacks a matching NAR or
  /// filters it out, or propagates fetch, parse, and signature errors.
  pub async fn upstream_nar(
    &self,
    upstream: &str,
    store_hash: &str,
    expected_narinfo: Option<&NarInfo>,
    compression: NarCompression<'_>,
  ) -> Result<UpstreamNar, RouterError> {
    let (_, parsed) = self
      .fetch_narinfo(upstream, store_hash, Hop::Client)
      .await?;
    if !self.upstream_allows_narinfo(upstream, &parsed).await {
      tracing::debug!(
        upstream,
        store_path = &parsed.store_path,
        "nar path rejected by upstream filter"
      );
      return Err(RouterError::NotFound);
    }
    if parsed.url.is_empty() {
      return Err(RouterError::NotFound);
    }
    let compression_ok = match compression {
      NarCompression::Any => true,
      NarCompression::Exact(expected) => parsed.compression == expected,
      NarCompression::NoneOrCompressed => !parsed.compression.is_empty(),
    };
    if !compression_ok {
      tracing::debug!(
        upstream,
        store_hash,
        compression = parsed.compression,
        "nar compression differs from the requested extension"
      );
      return Err(RouterError::NotFound);
    }
    if let Some(expected) = expected_narinfo {
      let same_nar = parsed.store_path == expected.store_path
        && parsed.nar_hash == expected.nar_hash
        && parsed.nar_size == expected.nar_size;
      let same_file = parsed.compression == expected.compression
        && parsed.file_hash == expected.file_hash
        && parsed.file_size == expected.file_size;
      let decompressing = compression == NarCompression::NoneOrCompressed
        && expected.compression == "none"
        && (expected.file_hash.is_empty()
          || expected.file_hash == expected.nar_hash)
        && (expected.file_size == 0 || expected.file_size == expected.nar_size);
      if !same_nar || (!same_file && !decompressing) {
        tracing::debug!(
          upstream,
          store_hash,
          "nar metadata differs from routed narinfo"
        );
        return Err(RouterError::NotFound);
      }
    }
    Ok(UpstreamNar {
      path:        format!("/{}", relative_nar_url(&parsed.url)),
      compression: parsed.compression,
      nar_size:    parsed.nar_size,
    })
  }

  async fn fetch_narinfo(
    &self,
    upstream: &str,
    store_hash: &str,
    hop: Hop,
  ) -> Result<(Option<Vec<u8>>, NarInfo), RouterError> {
    let timeout = self.narinfo_timeout(upstream).await;
    let body = self
      .inner
      .upstreams
      .get(upstream)
      .get_bytes(
        &format!("/{store_hash}.narinfo"),
        hop_headers(hop),
        Some(timeout),
      )
      .await?
      .ok_or(RouterError::NotFound)?
      .to_vec();
    let parsed = NarInfo::parse(body.as_slice())?;
    let trusted = self
      .with_settings(upstream, |s| {
        s.public_keys.is_empty()
          || narinfo_verifies_any_key(&parsed, &s.public_keys)
      })
      .await;
    if !trusted {
      tracing::warn!(
        upstream,
        store = store_hash,
        "narinfo signature verification failed"
      );
      return Err(RouterError::SignatureVerificationFailed);
    }
    Ok((Some(body), parsed))
  }

  async fn response_narinfo_bytes(
    &self,
    upstream: &str,
    store_hash: &str,
    body: Option<&[u8]>,
  ) -> Option<Vec<u8>> {
    let body = body?;
    let mode = self.nar_url_mode(upstream).await;
    if mode == NarUrlMode::Keep {
      return Some(body.to_vec());
    }
    Some(rewrite_narinfo_url(body, upstream, store_hash, mode))
  }

  async fn nar_url_mode(&self, upstream: &str) -> NarUrlMode {
    self.with_settings(upstream, |s| s.nar_url_mode).await
  }
}

/// Deny rules reject a match. If any allow rules exist, at least one must
/// match.
fn narinfo_passes_filters(rules: &[FilterRule], narinfo: &NarInfo) -> bool {
  let has_allow = rules
    .iter()
    .any(|rule| matches!(rule.action, FilterAction::Allow));
  let mut allow_matched = false;
  for rule in rules {
    if !filter_rule_matches(rule, narinfo) {
      continue;
    }
    match rule.action {
      FilterAction::Deny => return false,
      FilterAction::Allow => allow_matched = true,
    }
  }
  !has_allow || allow_matched
}

fn normalized_public_keys(
  public_key: String,
  public_keys: Vec<String>,
) -> Vec<String> {
  let mut keys =
    Vec::with_capacity(usize::from(!public_key.is_empty()) + public_keys.len());
  if !public_key.is_empty() {
    keys.push(public_key);
  }
  keys.extend(public_keys);
  keys.sort();
  keys.dedup();
  keys
}

fn narinfo_verifies_any_key(narinfo: &NarInfo, public_keys: &[String]) -> bool {
  public_keys
    .iter()
    .any(|public_key| narinfo.verify(public_key).unwrap_or(false))
}

fn rewrite_narinfo_url(
  body: &[u8],
  upstream: &str,
  store_hash: &str,
  mode: NarUrlMode,
) -> Vec<u8> {
  if mode == NarUrlMode::Keep {
    return body.to_vec();
  }
  let Ok(text) = str::from_utf8(body) else {
    return body.to_vec();
  };
  let mut out = String::with_capacity(text.len() + upstream.len());
  for line in text.split_inclusive('\n') {
    let (line, newline) = line.strip_suffix('\n').map_or((line, ""), |line| {
      line
        .strip_suffix('\r')
        .map_or((line, "\n"), |line| (line, "\r\n"))
    });
    if let Some(url) = line.strip_prefix("URL: ") {
      out.push_str("URL: ");
      out.push_str(&rewrite_nar_url_value(url, upstream, store_hash, mode));
    } else {
      out.push_str(line);
    }
    out.push_str(newline);
  }
  out.into_bytes()
}

fn rewrite_nar_url_value(
  url: &str,
  upstream: &str,
  store_hash: &str,
  mode: NarUrlMode,
) -> String {
  match mode {
    NarUrlMode::Keep => url.to_string(),
    NarUrlMode::ToSelf => canonical_nar_url(url, store_hash),
    NarUrlMode::ToUpstream => {
      format!(
        "{}/{}",
        upstream.trim_end_matches('/'),
        relative_nar_url(url).trim_start_matches('/')
      )
    },
  }
}

/// Build the `nar/<store-hash>` path NCRO serves for a NAR body.
///
/// Upstreams key NAR paths differently and a root-level one misses
/// `/nar/{*path}` entirely, so only the store hash works against all of them.
#[must_use]
pub fn canonical_nar_url(url: &str, store_hash: &str) -> String {
  format!("nar/{store_hash}{}", nar_extension(url))
}

fn nar_extension(url: &str) -> &str {
  let path = relative_nar_url(url);
  let path = path.split_once('?').map_or(path, |(path, _)| path);
  let file = path.rsplit('/').next().unwrap_or(path);
  file.rfind(".nar").map_or("", |idx| &file[idx..])
}

/// The narinfo `Compression:` value a NAR URL's extension promises.
#[must_use]
pub fn compression_for_nar_url(url: &str) -> Option<&'static str> {
  match nar_extension(url) {
    ".nar" => Some("none"),
    ".nar.xz" => Some("xz"),
    ".nar.bz2" => Some("bzip2"),
    ".nar.gz" => Some("gzip"),
    ".nar.zst" => Some("zstd"),
    ".nar.br" => Some("br"),
    _ => None,
  }
}

/// Recover the store hash from a [`canonical_nar_url`] path.
#[must_use]
pub fn store_hash_from_canonical_nar_url(path: &str) -> Option<&str> {
  let rest = path.trim_start_matches('/').strip_prefix("nar/")?;
  let hash = rest.split_once(".nar").map_or(rest, |(hash, _)| hash);
  is_store_hash(hash).then_some(hash)
}

fn relative_nar_url(url: &str) -> &str {
  if let Some((_, rest)) = url.split_once("://")
    && let Some((_, path)) = rest.split_once('/')
  {
    return path;
  }
  url.trim_start_matches('/')
}

fn filter_rule_matches(rule: &FilterRule, narinfo: &NarInfo) -> bool {
  match rule.field {
    FilterField::StorePath => {
      wildcard_match(&rule.pattern, &narinfo.store_path)
    },
    FilterField::Name => {
      wildcard_match(&rule.pattern, store_path_name(&narinfo.store_path))
    },
    FilterField::Reference => {
      narinfo
        .references
        .iter()
        .any(|reference| wildcard_match(&rule.pattern, reference))
    },
    FilterField::Deriver => wildcard_match(&rule.pattern, &narinfo.deriver),
  }
}

fn hop_headers(hop: Hop) -> HeaderMap {
  HeaderMap::from_iter([(HOP_HEADER, hop.outgoing())])
}

/// Logs route-DB failures and degrades to an uncached lookup.
fn route_cache_ok<T>(result: Result<T, DbError>, operation: &str) -> Option<T> {
  result
    .map_err(|err| {
      tracing::warn!(operation, error = %Report::new(err), "route database query failed");
    })
    .ok()
}

const fn commit_error_is_retryable(err: &RouterError) -> bool {
  matches!(
    err,
    RouterError::NotFound
      | RouterError::SignatureVerificationFailed
      | RouterError::ParseNarinfo(_)
      | RouterError::Backend(_)
  )
}

fn store_path_name(store_path: &str) -> &str {
  let Some(base) = store_path.rsplit('/').next() else {
    return store_path;
  };
  base.split_once('-').map_or(base, |(_, name)| name)
}

fn wildcard_match(pattern: &str, value: &str) -> bool {
  if pattern == "*" {
    return true;
  }
  let mut remainder = value;
  let parts = pattern.split('*');
  let anchored_start = !pattern.starts_with('*');
  let anchored_end = !pattern.ends_with('*');
  let mut first = true;

  for part in parts {
    if part.is_empty() {
      continue;
    }
    if first && anchored_start {
      let Some(next) = remainder.strip_prefix(part) else {
        return false;
      };
      remainder = next;
    } else if let Some(index) = remainder.find(part) {
      remainder = &remainder[index + part.len()..];
    } else {
      return false;
    }
    first = false;
  }

  !anchored_end || remainder.is_empty()
}

#[cfg(test)]
mod tests {
  #![expect(clippy::unwrap_used, reason = "Fine in tests")]
  use std::{
    future::pending,
    slice,
    sync::{
      Arc,
      Mutex as StdMutex,
      atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
  };

  use data_encoding::BASE64;
  use ed25519_compact::{KeyPair, Seed};
  use jiff::{SignedDuration, Timestamp};
  use ncro_config::{HumanDuration, NarUrlMode, OnUnavailable, UpstreamConfig};
  use ncro_db::{Db, RouteEntry};
  use ncro_health::Prober;
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Mutex,
    task::JoinSet,
    time::sleep,
  };

  use super::{
    FilterAction,
    FilterField,
    FilterRule,
    Hop,
    InflightGuard,
    NarCompression,
    NarInfo,
    Router,
    RouterError,
    RouterTuning,
    Upstreams,
    canonical_nar_url,
    filter_rule_matches,
    narinfo_verifies_any_key,
    rewrite_narinfo_url,
    store_hash_from_canonical_nar_url,
    store_path_name,
    wildcard_match,
  };

  /// Per-upstream narinfo timeout for mock upstreams.
  const TIMEOUT: Duration = Duration::from_millis(200);
  /// Upper bound for a lookup that must not contact any upstream. Lookups that
  /// do wait at least `TIMEOUT`.
  const FAST: Duration = Duration::from_millis(150);

  /// Polls `condition` every 10ms until it holds, for at most 2s.
  async fn eventually(condition: impl Fn() -> bool) {
    for _ in 0..200 {
      if condition() {
        return;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(condition(), "condition did not hold within 2s");
  }

  async fn make_router(cooldown: Duration) -> Router {
    make_router_with_upstreams(cooldown, &[]).await
  }

  async fn make_router_with_upstreams(
    cooldown: Duration,
    upstreams: &[UpstreamConfig],
  ) -> Router {
    make_router_with_race_timeout(cooldown, Duration::from_secs(5), upstreams)
      .await
  }

  async fn make_router_with_race_timeout(
    cooldown: Duration,
    race_timeout: Duration,
    upstreams: &[UpstreamConfig],
  ) -> Router {
    let db = Db::open(":memory:", 100, Duration::from_secs(1))
      .await
      .unwrap();
    let registry = Upstreams::new().unwrap();
    for upstream in upstreams {
      registry.register(upstream);
    }
    let prober = Prober::new(0.3, registry.clone());
    prober.init_upstreams(upstreams).await;
    let router = Router::new(
      db,
      prober,
      registry,
      Duration::from_hours(1),
      race_timeout,
      Duration::from_mins(10),
      RouterTuning {
        max_concurrent_races:      4,
        per_upstream_max_inflight: 2,
        in_memory_negative_ttl:    Duration::from_mins(5),
        upstream_cooldown:         cooldown,
      },
    );
    for upstream in upstreams {
      router.register_upstream(upstream).await.unwrap();
    }
    router
  }

  async fn spawn_narinfo_server(get_status: u16, store_name: &str) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let store_name = store_name.to_string();
    tokio::spawn(async move {
      loop {
        let Ok((mut stream, _)) = listener.accept().await else {
          return;
        };
        let store_name = store_name.clone();
        tokio::spawn(async move {
          let mut buf = [0_u8; 1024];
          let Ok(n) = stream.read(&mut buf).await else {
            return;
          };
          let request = String::from_utf8_lossy(&buf[..n]);
          if request.starts_with("HEAD ") {
            let _ = stream
              .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
              .await;
            return;
          }
          if request.starts_with("GET ") && get_status == 200 {
            let body = format!(
              "StorePath: /nix/store/abc123-{store_name}\nURL: \
               nar/test.nar.xz\nCompression: xz\nNarHash: \
               sha256:abc\nNarSize: 1\nReferences: \n"
            );
            let response = format!(
              "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
              body.len(),
              body
            );
            let _ = stream.write_all(response.as_bytes()).await;
            return;
          }
          let response =
            format!("HTTP/1.1 {get_status} Error\r\nContent-Length: 0\r\n\r\n");
          let _ = stream.write_all(response.as_bytes()).await;
        });
      }
    });
    format!("http://{addr}")
  }

  async fn spawn_head_ok_get_drop_server() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
      loop {
        let Ok((mut stream, _)) = listener.accept().await else {
          return;
        };
        tokio::spawn(async move {
          let mut buf = [0_u8; 1024];
          let Ok(n) = stream.read(&mut buf).await else {
            return;
          };
          let request = String::from_utf8_lossy(&buf[..n]);
          if request.starts_with("HEAD ") {
            let _ = stream
              .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
              .await;
          }
        });
      }
    });
    format!("http://{addr}")
  }

  #[derive(Debug, Clone, Copy, PartialEq, Eq)]
  enum MockMode {
    /// Accepts connections and never answers, like an unroutable host.
    Hang,
    Missing,
    Present,
    /// Answers every request with this status.
    Status(u16),
  }

  struct MockUpstream {
    url:      String,
    mode:     Arc<StdMutex<MockMode>>,
    delay:    Arc<StdMutex<Duration>>,
    requests: Arc<AtomicUsize>,
  }

  impl MockUpstream {
    fn set_mode(&self, mode: MockMode) {
      *self.mode.lock().unwrap() = mode;
    }

    /// Answers every request only after `delay`.
    fn set_delay(&self, delay: Duration) {
      *self.delay.lock().unwrap() = delay;
    }

    fn requests(&self) -> usize {
      self.requests.load(Ordering::SeqCst)
    }

    fn config(&self, narinfo_timeout: Duration) -> UpstreamConfig {
      UpstreamConfig {
        url: self.url.clone(),
        narinfo_timeout: Some(HumanDuration(narinfo_timeout)),
        on_unavailable: OnUnavailable::Fail,
        ..Default::default()
      }
    }
  }

  async fn spawn_mock(mode: MockMode) -> MockUpstream {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let mode = Arc::new(StdMutex::new(mode));
    let delay = Arc::new(StdMutex::new(Duration::ZERO));
    let requests = Arc::new(AtomicUsize::new(0));
    let (shared_mode, shared_delay, counter) =
      (Arc::clone(&mode), Arc::clone(&delay), Arc::clone(&requests));
    tokio::spawn(async move {
      loop {
        let Ok((mut stream, _)) = listener.accept().await else {
          return;
        };
        let mode = Arc::clone(&shared_mode);
        let delay = Arc::clone(&shared_delay);
        let counter = Arc::clone(&counter);
        tokio::spawn(async move {
          let mut buf = [0_u8; 1024];
          let Ok(n @ 1..) = stream.read(&mut buf).await else {
            return;
          };
          counter.fetch_add(1, Ordering::SeqCst);
          let request = String::from_utf8_lossy(&buf[..n]).into_owned();
          let delay = *delay.lock().unwrap();
          sleep(delay).await;
          let mode = *mode.lock().unwrap();
          let response = match mode {
            MockMode::Hang => {
              pending::<()>().await;
              return;
            },
            MockMode::Missing => {
              "HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: \
               0\r\n\r\n"
                .to_string()
            },
            MockMode::Status(status) => {
              format!(
                "HTTP/1.1 {status} Error\r\nConnection: \
                 close\r\nContent-Length: 0\r\n\r\n"
              )
            },
            MockMode::Present
              if request.starts_with("GET ")
                && request.contains(".narinfo") =>
            {
              let body = "StorePath: /nix/store/abc123-present\nURL: \
                          nar/test.nar.xz\nCompression: xz\nNarHash: \
                          sha256:abc\nNarSize: 1\nReferences: \n";
              format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: \
                 {}\r\n\r\n{body}",
                body.len()
              )
            },
            MockMode::Present => {
              "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: \
               0\r\n\r\n"
                .to_string()
            },
          };
          let _ = stream.write_all(response.as_bytes()).await;
        });
      }
    });
    MockUpstream {
      url,
      mode,
      delay,
      requests,
    }
  }

  fn signed_narinfo(key_name: &str) -> (NarInfo, String) {
    let key_bytes = [7_u8; 32];
    let signing = KeyPair::from_seed(Seed::new(key_bytes));
    let mut narinfo = NarInfo {
      store_path: "/nix/store/abc123-test".to_string(),
      nar_hash: "sha256:abc".to_string(),
      nar_size: 12,
      references: vec![],
      ..Default::default()
    };
    let sig = signing.sk.sign(narinfo.fingerprint(), None);
    narinfo.sig = vec![format!("{key_name}:{}", BASE64.encode(sig.as_ref()))];
    let public_key = format!("{key_name}:{}", BASE64.encode(&*signing.pk));
    (narinfo, public_key)
  }

  #[test]
  fn extracts_store_path_name() {
    assert_eq!(
      store_path_name("/nix/store/abc123-zedless-0.1.0"),
      "zedless-0.1.0"
    );
  }

  #[test]
  fn wildcard_patterns_match_expected_values() {
    assert!(wildcard_match("zedless*", "zedless-0.1.0"));
    assert!(wildcard_match("*-source", "foo-source"));
    assert!(wildcard_match("*zed*", "my-zedless-package"));
    assert!(!wildcard_match("zedless", "zedless-0.1.0"));
  }

  #[test]
  fn narinfo_verification_accepts_any_configured_public_key() {
    let (narinfo, matching_key) = signed_narinfo("origin");
    let (_, other_key) = signed_narinfo("other");

    assert!(narinfo_verifies_any_key(&narinfo, &[
      other_key.clone(),
      matching_key
    ]));
    assert!(!narinfo_verifies_any_key(&narinfo, &[other_key]));
  }

  #[test]
  fn filter_rules_match_selected_fields() {
    let narinfo = NarInfo {
      store_path: "/nix/store/abc123-zedless-0.1.0".to_string(),
      references: vec!["dep-one".to_string()],
      deriver: "abc123-zedless.drv".to_string(),
      ..Default::default()
    };

    assert!(filter_rule_matches(
      &FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      },
      &narinfo,
    ));
    assert!(filter_rule_matches(
      &FilterRule {
        action:  FilterAction::Deny,
        field:   FilterField::Reference,
        pattern: "dep-*".to_string(),
      },
      &narinfo,
    ));
  }

  const STORE_HASH: &str = "ad4slq98kiq9ypdd35yfg0bykdwj86ba";

  #[test]
  fn narinfo_url_to_self_rewrites_to_canonical_path() {
    // An absolute URL with no `nar/` prefix
    let body = b"StorePath: /nix/store/abc-hello\nURL: https://blobs.example/ad4slq98kiq9ypdd35yfg0bykdwj86ba-hello-1.0.nar.xz\nNarHash: sha256:abc\nNarSize: 1\n";

    let rewritten = rewrite_narinfo_url(
      body,
      "https://cache.example",
      STORE_HASH,
      NarUrlMode::ToSelf,
    );

    let rewritten = String::from_utf8(rewritten).unwrap();
    assert!(rewritten.contains(&format!("URL: nar/{STORE_HASH}.nar.xz\n")));
  }

  #[test]
  fn canonical_nar_url_round_trips() {
    let url =
      canonical_nar_url("https://blobs.example/x-foo.nar.zst", STORE_HASH);
    assert_eq!(url, format!("nar/{STORE_HASH}.nar.zst"));
    assert_eq!(store_hash_from_canonical_nar_url(&url), Some(STORE_HASH));

    // A `nar/` path keyed on the 52-character NAR hash belongs to an upstream,
    // so a path NCRO didn't mint must not be taken for one it did.
    assert_eq!(
      store_hash_from_canonical_nar_url(
        "nar/1bpq616dpxk1pn7f9w8pw1zjs9x2q3vv3f8kmc1a9k6ha2b4mmzz.nar.xz"
      ),
      None
    );
  }

  #[test]
  fn narinfo_url_to_upstream_uses_selected_upstream() {
    let body = b"StorePath: /nix/store/abc-hello\nURL: /nar/abc.nar.xz\nNarHash: sha256:abc\nNarSize: 1\n";

    let rewritten = rewrite_narinfo_url(
      body,
      "https://cache.example/root/",
      STORE_HASH,
      NarUrlMode::ToUpstream,
    );

    let rewritten = String::from_utf8(rewritten).unwrap();
    assert!(
      rewritten.contains("URL: https://cache.example/root/nar/abc.nar.xz\n")
    );
  }

  #[tokio::test]
  async fn resolve_retries_after_winner_get_returns_not_found() {
    let failing = spawn_narinfo_server(404, "wrong").await;
    let working = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: failing.clone(),
        priority: 1,
        ..Default::default()
      },
      UpstreamConfig {
        url: working.clone(),
        priority: 2,
        ..Default::default()
      },
    ])
    .await;

    let result = router
      .resolve("abc123", &[failing.clone(), working.clone()], Hop::Client)
      .await
      .unwrap();

    assert_eq!(result.url, working);
    assert!(!router.in_cooldown(&failing));
  }

  #[tokio::test]
  async fn resolve_retries_after_winner_get_network_error() {
    let failing = spawn_head_ok_get_drop_server().await;
    let working = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: failing.clone(),
        priority: 1,
        ..Default::default()
      },
      UpstreamConfig {
        url: working.clone(),
        priority: 2,
        ..Default::default()
      },
    ])
    .await;

    let result = router
      .resolve("abc123", &[failing.clone(), working.clone()], Hop::Client)
      .await
      .unwrap();

    assert_eq!(result.url, working);
    assert!(router.in_cooldown(&failing));
  }

  #[tokio::test]
  async fn resolve_retries_after_filter_rejects_winner() {
    let rejected = spawn_narinfo_server(200, "unrelated-1.0").await;
    let accepted = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: rejected.clone(),
        priority: 1,
        ..Default::default()
      },
      UpstreamConfig {
        url: accepted.clone(),
        priority: 2,
        ..Default::default()
      },
    ])
    .await;
    router
      .register_upstream_filters(rejected.clone(), vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let result = router
      .resolve("abc123", &[rejected, accepted.clone()], Hop::Client)
      .await
      .unwrap();

    assert_eq!(result.url, accepted);
  }

  #[tokio::test]
  async fn upstream_nar_rejected_by_filter_reports_not_found() {
    let upstream = spawn_narinfo_server(200, "unrelated-1.0").await;
    let router = make_router(Duration::from_mins(1)).await;
    router
      .register_upstream_filters(upstream.clone(), vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let result = router
      .upstream_nar(&upstream, "abc123", None, NarCompression::Any)
      .await;

    assert!(matches!(result, Err(RouterError::NotFound)));
  }

  #[tokio::test]
  async fn upstream_nar_allowed_by_filter_returns_path() {
    let upstream = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router(Duration::from_mins(1)).await;
    router
      .register_upstream_filters(upstream.clone(), vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let resolved = router
      .upstream_nar(&upstream, "abc123", None, NarCompression::Any)
      .await
      .unwrap();

    assert_eq!(resolved.path, "/nar/test.nar.xz");
  }

  #[tokio::test]
  async fn upstream_nar_decompress_matching() {
    let upstream = spawn_narinfo_server(200, "hello-1.0").await;
    let router = make_router(Duration::from_mins(1)).await;

    for compression in
      [NarCompression::Exact("none"), NarCompression::Exact("zstd")]
    {
      assert!(matches!(
        router
          .upstream_nar(&upstream, "abc123", None, compression)
          .await,
        Err(RouterError::NotFound)
      ));
    }

    let matching = NarInfo {
      store_path: "/nix/store/abc123-hello-1.0".to_string(),
      url: "nar/abc123.nar".to_string(),
      compression: "none".to_string(),
      file_hash: "sha256:abc".to_string(),
      file_size: 1,
      nar_hash: "sha256:abc".to_string(),
      nar_size: 1,
      ..Default::default()
    };
    let resolved = router
      .upstream_nar(
        &upstream,
        "abc123",
        Some(&matching),
        NarCompression::NoneOrCompressed,
      )
      .await
      .unwrap();
    assert_eq!(resolved.path, "/nar/test.nar.xz");
    assert_eq!(resolved.compression, "xz");
    assert_eq!(resolved.nar_size, 1);

    let wrong_hash = NarInfo {
      nar_hash: "sha256:different".to_string(),
      file_hash: "sha256:different".to_string(),
      ..matching
    };
    assert!(matches!(
      router
        .upstream_nar(
          &upstream,
          "abc123",
          Some(&wrong_hash),
          NarCompression::NoneOrCompressed,
        )
        .await,
      Err(RouterError::NotFound)
    ));
  }

  #[tokio::test]
  async fn fallback_resolve_ignores_filters_and_does_not_persist_route() {
    let fallback = spawn_narinfo_server(200, "unrelated-1.0").await;
    let router = make_router(Duration::from_mins(1)).await;
    router
      .register_upstream_filters(fallback.clone(), vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let result = router
      .resolve_fallback("abc123", &fallback, Hop::Client)
      .await
      .unwrap();

    assert_eq!(result.url, fallback);
    assert!(!result.cache_hit);
    assert!(result.narinfo_bytes.is_some());
    assert!(router.inner.db.get_route("abc123").await.unwrap().is_none());
  }

  #[tokio::test]
  async fn cached_route_is_revalidated_against_new_filters() {
    let previously_accepted = spawn_narinfo_server(200, "unrelated-1.0").await;
    let accepted = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: previously_accepted.clone(),
        priority: 1,
        ..Default::default()
      },
      UpstreamConfig {
        url: accepted.clone(),
        priority: 2,
        ..Default::default()
      },
    ])
    .await;

    let cached = router
      .resolve("abc123", slice::from_ref(&previously_accepted), Hop::Client)
      .await
      .unwrap();
    assert_eq!(cached.url, previously_accepted);

    router
      .register_upstream_filters(previously_accepted.clone(), vec![
        FilterRule {
          action:  FilterAction::Allow,
          field:   FilterField::Name,
          pattern: "zedless*".to_string(),
        },
      ])
      .await;

    let result = router
      .resolve(
        "abc123",
        &[previously_accepted, accepted.clone()],
        Hop::Client,
      )
      .await
      .unwrap();

    assert_eq!(result.url, accepted);
    assert!(!result.cache_hit);
  }

  #[tokio::test]
  async fn cached_route_without_narinfo_bytes_uses_cache_after_filter_check() {
    let upstream = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router =
      make_router_with_upstreams(Duration::from_mins(1), &[UpstreamConfig {
        url: upstream.clone(),
        priority: 1,
        ..Default::default()
      }])
      .await;
    let now = Timestamp::now();
    router
      .inner
      .db
      .set_route(&RouteEntry {
        store_path:       "abc123".to_string(),
        upstream_url:     upstream.clone(),
        latency_ms:       5.0,
        latency_ema:      5.0,
        last_verified:    now,
        query_count:      1,
        failure_count:    0,
        ttl:              now + SignedDuration::from_hours(1),
        nar_hash:         "sha256:abc".to_string(),
        nar_size:         1,
        nar_url:          "nar/test.nar.xz".to_string(),
        upstream_nar_url: "nar/test.nar.xz".to_string(),
        narinfo_bytes:    None,
      })
      .await
      .unwrap();
    router
      .register_upstream_filters(upstream.clone(), vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let result = router.resolve("abc123", &[], Hop::Client).await.unwrap();

    assert_eq!(result.url, upstream);
    assert!(result.cache_hit);
    assert!(result.narinfo_bytes.is_some());
    assert!(
      router
        .inner
        .db
        .get_route("abc123")
        .await
        .unwrap()
        .unwrap()
        .narinfo_bytes
        .is_some()
    );
  }

  #[tokio::test]
  async fn cached_route_filter_check_failure_falls_back_to_race() {
    let stale = spawn_narinfo_server(500, "stale-1.0").await;
    let working = spawn_narinfo_server(200, "zedless-0.1.0").await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: stale.clone(),
        priority: 1,
        ..Default::default()
      },
      UpstreamConfig {
        url: working.clone(),
        priority: 2,
        ..Default::default()
      },
    ])
    .await;
    let now = Timestamp::now();
    router
      .inner
      .db
      .set_route(&RouteEntry {
        store_path:       "abc123".to_string(),
        upstream_url:     stale.clone(),
        latency_ms:       5.0,
        latency_ema:      5.0,
        last_verified:    now,
        query_count:      1,
        failure_count:    0,
        ttl:              now + SignedDuration::from_hours(1),
        nar_hash:         "sha256:abc".to_string(),
        nar_size:         1,
        nar_url:          "nar/test.nar.xz".to_string(),
        upstream_nar_url: "nar/test.nar.xz".to_string(),
        narinfo_bytes:    None,
      })
      .await
      .unwrap();
    router
      .register_upstream_filters(stale, vec![FilterRule {
        action:  FilterAction::Allow,
        field:   FilterField::Name,
        pattern: "zedless*".to_string(),
      }])
      .await;

    let result = router
      .resolve("abc123", slice::from_ref(&working), Hop::Client)
      .await
      .unwrap();

    assert_eq!(result.url, working);
    assert!(!result.cache_hit);
  }

  #[test]
  fn inflight_guard_removes_entry_on_drop() {
    use dashmap::DashMap;
    let map: DashMap<String, Arc<Mutex<()>>> = DashMap::new();
    let key = "test_hash".to_string();
    let arc = Arc::new(Mutex::new(()));
    map.insert(key.clone(), Arc::clone(&arc));
    assert!(map.contains_key(&key));
    {
      let _guard = InflightGuard {
        map: &map,
        key: key.clone(),
        arc: Arc::clone(&arc),
      };
    }
    assert!(
      !map.contains_key(&key),
      "entry not removed after guard drop"
    );
  }

  #[tokio::test]
  async fn mark_cooldown_makes_upstream_unavailable() {
    let router = make_router(Duration::from_mins(1)).await;
    let url = "https://cache.example.com";
    assert!(!router.in_cooldown(url));
    router.mark_cooldown(url);
    assert!(router.in_cooldown(url));
  }

  #[tokio::test]
  async fn cooldown_expires_with_zero_window() {
    let router = make_router(Duration::ZERO).await;
    let url = "https://cache.example.com";
    // Deadline is Instant::now() + 0, already not in the future.
    router.mark_cooldown(url);
    assert!(!router.in_cooldown(url));
  }

  #[tokio::test]
  async fn probe_that_ends_without_a_verdict_restarts_cooldown() {
    let router = make_router(Duration::from_mins(1)).await;
    let url = "https://cache.example.com";
    router
      .inner
      .upstream_cooldown
      .insert(url.to_string(), super::Cooldown::Probing);

    drop(super::ProbeGuard::new(router.clone(), url.to_string()));

    assert!(matches!(
      router.inner.upstream_cooldown.get(url).as_deref(),
      Some(super::Cooldown::Until(_))
    ));
  }

  #[tokio::test]
  async fn removed_upstream_leaves_no_router_state_behind() {
    let router = make_router(Duration::from_mins(1)).await;
    let peer = spawn_mock(MockMode::Missing).await;
    router.inner.prober.add_upstream(peer.url.clone(), 0).await;
    router.mark_cooldown(&peer.url);
    let _gate = router.upstream_gate(&peer.url, Hop::Client);

    router.inner.prober.remove_upstream(&peer.url).await;

    assert!(!router.inner.upstream_cooldown.contains_key(&peer.url));
    assert!(
      !router
        .inner
        .upstream_semaphores
        .contains_key(&(peer.url.clone(), Hop::Client))
    );
  }

  #[tokio::test]
  async fn removed_upstream_is_not_readded_when_probe_finishes() {
    let router = make_router(Duration::from_mins(1)).await;
    let peer = spawn_mock(MockMode::Missing).await;
    router.inner.prober.add_upstream(peer.url.clone(), 0).await;
    router
      .inner
      .upstream_cooldown
      .insert(peer.url.clone(), super::Cooldown::Probing);
    let guard = super::ProbeGuard::new(router.clone(), peer.url.clone());

    router.inner.prober.remove_upstream(&peer.url).await;
    guard.settle(false);

    assert!(!router.inner.upstream_cooldown.contains_key(&peer.url));
  }

  #[tokio::test]
  async fn cached_route_skips_cooled_down_upstream_without_fetching() {
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      dead.config(TIMEOUT)
    ])
    .await;
    let now = Timestamp::now();
    router
      .inner
      .db
      .set_route(&RouteEntry {
        store_path:       "hash0".to_string(),
        upstream_url:     dead.url.clone(),
        latency_ms:       1.0,
        latency_ema:      1.0,
        last_verified:    now,
        query_count:      1,
        failure_count:    0,
        ttl:              now + SignedDuration::from_hours(1),
        nar_hash:         "sha256:abc".to_string(),
        nar_size:         1,
        nar_url:          "nar/test.nar.xz".to_string(),
        upstream_nar_url: "nar/test.nar.xz".to_string(),
        narinfo_bytes:    None,
      })
      .await
      .unwrap();
    router.mark_cooldown(&dead.url);

    let (result, elapsed) =
      timed_resolve(&router, "hash0", slice::from_ref(&dead.url)).await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < FAST, "cooled-down cached route took {elapsed:?}");
    assert_eq!(dead.requests(), 0);
  }

  #[tokio::test]
  async fn upstream_gate_is_stable_per_key() {
    let router = make_router(Duration::from_mins(1)).await;
    let url = "https://cache.example.com";
    let gate1 = router.upstream_gate(url, Hop::Client);
    let gate2 = router.upstream_gate(url, Hop::Client);
    assert!(Arc::ptr_eq(&gate1, &gate2));
  }

  #[tokio::test]
  async fn upstream_gate_is_distinct_per_upstream() {
    let router = make_router(Duration::from_mins(1)).await;
    let gate_a = router.upstream_gate("https://a.example.com", Hop::Client);
    let gate_b = router.upstream_gate("https://b.example.com", Hop::Client);
    assert!(!Arc::ptr_eq(&gate_a, &gate_b));
  }

  #[tokio::test]
  async fn upstream_gate_semaphore_capacity_matches_tuning() {
    let router = make_router(Duration::from_mins(1)).await;
    let gate = router.upstream_gate("https://cache.example.com", Hop::Client);
    assert_eq!(gate.available_permits(), 2);
  }

  async fn timed_resolve(
    router: &Router,
    hash: &str,
    candidates: &[String],
  ) -> (Result<super::ResolveResult, RouterError>, Duration) {
    let start = Instant::now();
    let result = router.resolve(hash, candidates, Hop::Client).await;
    (result, start.elapsed())
  }

  #[tokio::test]
  async fn all_upstreams_cooled_down_fails_fast_without_contacting_them() {
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      dead.config(Duration::from_millis(500))
    ])
    .await;
    let candidates = [dead.url.clone()];

    let (first, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(first, Err(RouterError::UpstreamUnavailable(_))));
    assert!(router.in_cooldown(&dead.url));

    let (second, elapsed) = timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(second, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < FAST, "cooled-down race took {elapsed:?}");
    assert_eq!(dead.requests(), 1);
  }

  #[tokio::test]
  async fn race_deadline_cools_down_upstreams_still_pending() {
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_race_timeout(
      Duration::from_mins(1),
      Duration::from_millis(200),
      &[dead.config(Duration::from_secs(20))],
    )
    .await;
    let candidates = [dead.url.clone()];

    let (first, elapsed) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(first, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < Duration::from_secs(2), "race took {elapsed:?}");
    assert!(router.in_cooldown(&dead.url));

    let (second, elapsed) = timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(second, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < FAST, "cooled-down race took {elapsed:?}");
  }

  #[tokio::test]
  async fn cooled_down_upstream_recovers_through_background_probe() {
    let upstream = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_millis(100), &[
      upstream.config(Duration::from_millis(300)),
    ])
    .await;
    let candidates = [upstream.url.clone()];

    let (first, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(first, Err(RouterError::UpstreamUnavailable(_))));

    upstream.set_mode(MockMode::Present);
    sleep(Duration::from_millis(150)).await;

    let (during_probe, elapsed) =
      timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(
      during_probe,
      Err(RouterError::UpstreamUnavailable(_))
    ));
    assert!(elapsed < FAST, "half-open request took {elapsed:?}");

    eventually(|| !router.in_cooldown(&upstream.url)).await;
    let (recovered, _) = timed_resolve(&router, "hash1", &candidates).await;
    assert_eq!(recovered.unwrap().url, upstream.url);
  }

  #[tokio::test]
  async fn failed_probe_restarts_cooldown() {
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_millis(300), &[
      dead.config(Duration::from_millis(300)),
    ])
    .await;
    let candidates = [dead.url.clone()];

    let _ = timed_resolve(&router, "hash0", &candidates).await;
    assert_eq!(dead.requests(), 1);

    sleep(Duration::from_millis(400)).await;
    let (probing, elapsed) = timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(probing, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < FAST, "half-open request took {elapsed:?}");
    eventually(|| dead.requests() == 2).await;

    // The probe times out after 300ms and starts a new 300ms cooldown.
    sleep(Duration::from_millis(350)).await;
    let (cooling, elapsed) = timed_resolve(&router, "hash2", &candidates).await;
    assert!(matches!(cooling, Err(RouterError::UpstreamUnavailable(_))));
    assert!(elapsed < FAST, "cooled-down request took {elapsed:?}");
    assert_eq!(dead.requests(), 2);

    sleep(Duration::from_millis(350)).await;
    let _ = timed_resolve(&router, "hash3", &candidates).await;
    eventually(|| dead.requests() == 3).await;
  }

  #[tokio::test]
  async fn concurrent_requests_during_half_open_share_one_probe() {
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_millis(100), &[
      dead.config(Duration::from_millis(300)),
    ])
    .await;
    let candidates = vec![dead.url.clone()];

    let _ = timed_resolve(&router, "hash0", &candidates).await;
    sleep(Duration::from_millis(150)).await;

    let start = Instant::now();
    let mut requests = JoinSet::new();
    for i in 0..16 {
      let router = router.clone();
      let candidates = candidates.clone();
      requests.spawn(async move {
        router
          .resolve(&format!("hash{}", i + 1), &candidates, Hop::Client)
          .await
      });
    }
    while let Some(result) = requests.join_next().await {
      assert!(matches!(
        result.unwrap(),
        Err(RouterError::UpstreamUnavailable(_))
      ));
    }
    let elapsed = start.elapsed();
    assert!(elapsed < FAST, "half-open requests took {elapsed:?}");

    eventually(|| dead.requests() == 2).await;
  }

  async fn miss_remembered(router: &Router, hash: &str) -> bool {
    router.inner.miss_lru.get(hash).is_some()
      || router.inner.db.is_negative(hash).await.unwrap()
  }

  fn skipped(config: UpstreamConfig) -> UpstreamConfig {
    UpstreamConfig {
      on_unavailable: OnUnavailable::Skip,
      ..config
    }
  }

  #[tokio::test]
  async fn not_found_plus_unreachable_is_unavailable_until_it_recovers() {
    let missing = spawn_mock(MockMode::Missing).await;
    let flaky = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_millis(100), &[
      missing.config(TIMEOUT),
      flaky.config(TIMEOUT),
    ])
    .await;
    let candidates = [missing.url.clone(), flaky.url.clone()];

    let (result, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!miss_remembered(&router, "hash0").await);

    flaky.set_mode(MockMode::Present);
    sleep(Duration::from_millis(150)).await;
    let (probing, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(probing, Err(RouterError::UpstreamUnavailable(_))));
    eventually(|| !router.in_cooldown(&flaky.url)).await;

    let (result, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert_eq!(result.unwrap().url, flaky.url);
  }

  #[tokio::test]
  async fn not_found_plus_cooled_down_is_unavailable() {
    let missing = spawn_mock(MockMode::Missing).await;
    let cold = spawn_mock(MockMode::Present).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      cold.config(TIMEOUT),
    ])
    .await;
    router.mark_cooldown(&cold.url);

    let (result, _) =
      timed_resolve(&router, "hash0", &[missing.url.clone(), cold.url.clone()])
        .await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!miss_remembered(&router, "hash0").await);
  }

  #[tokio::test]
  async fn winner_get_network_error_then_not_found_is_unavailable() {
    let failing = spawn_head_ok_get_drop_server().await;
    let missing = spawn_mock(MockMode::Missing).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: failing.clone(),
        on_unavailable: OnUnavailable::Fail,
        ..Default::default()
      },
      missing.config(TIMEOUT),
    ])
    .await;

    let (result, _) =
      timed_resolve(&router, "hash0", &[failing, missing.url.clone()]).await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!miss_remembered(&router, "hash0").await);
  }

  #[tokio::test]
  async fn every_upstream_not_found_is_remembered() {
    let missing = spawn_mock(MockMode::Missing).await;
    let optional = spawn_mock(MockMode::Missing).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      skipped(optional.config(TIMEOUT)),
    ])
    .await;

    let (result, _) = timed_resolve(&router, "hash0", &[
      missing.url.clone(),
      optional.url.clone(),
    ])
    .await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(miss_remembered(&router, "hash0").await);
  }

  #[tokio::test]
  async fn unreachable_skip_upstream_does_not_block_not_found() {
    let missing = spawn_mock(MockMode::Missing).await;
    let optional = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      skipped(optional.config(TIMEOUT)),
    ])
    .await;
    let candidates = [missing.url.clone(), optional.url.clone()];

    let (result, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(!miss_remembered(&router, "hash0").await);

    let (result, elapsed) = timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(elapsed < FAST, "cooled-down skip upstream took {elapsed:?}");
  }

  #[tokio::test]
  async fn all_skip_upstreams_down_is_not_found_without_remembering() {
    let optional = spawn_mock(MockMode::Hang).await;
    let router =
      make_router_with_upstreams(Duration::from_mins(1), &[skipped(
        optional.config(TIMEOUT),
      )])
      .await;
    let candidates = [optional.url.clone()];

    let (result, _) = timed_resolve(&router, "hash0", &candidates).await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(!miss_remembered(&router, "hash0").await);

    let (result, elapsed) = timed_resolve(&router, "hash1", &candidates).await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(elapsed < FAST, "cooled-down skip upstream took {elapsed:?}");
    assert!(!miss_remembered(&router, "hash1").await);
  }

  #[tokio::test]
  async fn upstream_marked_down_by_prober_is_not_an_answer() {
    let missing = spawn_mock(MockMode::Missing).await;
    let down = spawn_mock(MockMode::Present).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      down.config(TIMEOUT),
    ])
    .await;
    for _ in 0..10 {
      router.inner.prober.record_failure(&down.url).await;
    }

    let (result, _) =
      timed_resolve(&router, "hash0", &[missing.url.clone(), down.url.clone()])
        .await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!miss_remembered(&router, "hash0").await);
    assert_eq!(down.requests(), 0, "a down upstream is not raced");
  }

  #[tokio::test]
  async fn server_error_is_unanswered_without_cooling_upstream_down() {
    let missing = spawn_mock(MockMode::Missing).await;
    let erroring = spawn_mock(MockMode::Status(502)).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      erroring.config(TIMEOUT),
    ])
    .await;

    let (result, _) = timed_resolve(&router, "hash0", &[
      missing.url.clone(),
      erroring.url.clone(),
    ])
    .await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!router.in_cooldown(&erroring.url));
  }

  #[tokio::test]
  async fn back_off_status_cools_upstream_down() {
    let busy = spawn_mock(MockMode::Status(503)).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      busy.config(TIMEOUT)
    ])
    .await;

    let _ = timed_resolve(&router, "hash0", slice::from_ref(&busy.url)).await;
    assert!(router.in_cooldown(&busy.url));
  }

  #[tokio::test]
  async fn winner_get_server_error_is_unanswered_without_cooldown() {
    let failing = spawn_narinfo_server(500, "broken").await;
    let missing = spawn_mock(MockMode::Missing).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        url: failing.clone(),
        on_unavailable: OnUnavailable::Fail,
        ..Default::default()
      },
      missing.config(TIMEOUT),
    ])
    .await;

    let (result, _) =
      timed_resolve(&router, "hash0", &[failing.clone(), missing.url.clone()])
        .await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert!(!router.in_cooldown(&failing));
  }

  #[tokio::test]
  async fn probe_readmits_upstream_that_answers_with_an_error() {
    let upstream = spawn_mock(MockMode::Status(500)).await;
    let router = make_router_with_upstreams(Duration::from_millis(300), &[
      upstream.config(TIMEOUT),
    ])
    .await;
    router.mark_cooldown(&upstream.url);

    sleep(Duration::from_millis(350)).await;
    let _ =
      timed_resolve(&router, "hash0", slice::from_ref(&upstream.url)).await;
    eventually(|| !router.in_cooldown(&upstream.url)).await;
  }

  #[tokio::test]
  async fn probe_keeps_backing_off_upstream_cooled_down() {
    let busy = spawn_mock(MockMode::Status(503)).await;
    let router = make_router_with_upstreams(Duration::from_millis(300), &[
      busy.config(TIMEOUT),
    ])
    .await;
    router.mark_cooldown(&busy.url);

    sleep(Duration::from_millis(350)).await;
    let _ = timed_resolve(&router, "hash0", slice::from_ref(&busy.url)).await;
    eventually(|| busy.requests() == 1).await;
    assert!(router.in_cooldown(&busy.url));
  }

  #[tokio::test]
  async fn database_failure_does_not_fail_a_lookup() {
    let present = spawn_mock(MockMode::Present).await;
    let missing = spawn_mock(MockMode::Missing).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      present.config(TIMEOUT)
    ])
    .await;
    router.inner.db.close().await;

    let (found, _) =
      timed_resolve(&router, "hash0", slice::from_ref(&present.url)).await;
    assert_eq!(found.unwrap().url, present.url);

    let (missed, _) =
      timed_resolve(&router, "hash1", slice::from_ref(&missing.url)).await;
    assert!(matches!(missed, Err(RouterError::NotFound)));
  }

  #[tokio::test]
  async fn unanswered_discovered_upstream_does_not_block_not_found() {
    let missing = spawn_mock(MockMode::Missing).await;
    let discovered = spawn_mock(MockMode::Hang).await;
    let router =
      make_router_with_race_timeout(Duration::from_mins(1), TIMEOUT, &[
        missing.config(TIMEOUT),
      ])
      .await;

    let (result, _) = timed_resolve(&router, "hash0", &[
      missing.url.clone(),
      discovered.url.clone(),
    ])
    .await;
    assert!(matches!(result, Err(RouterError::NotFound)));
    assert!(!miss_remembered(&router, "hash0").await);
  }

  #[tokio::test]
  async fn upstream_queued_behind_own_gate_is_not_cooled_down() {
    // The test router lets 2 requests per upstream through at a time. The
    // first 2 races answer in 160ms and the other 2 wait for them, so their
    // requests are still in flight at the 240ms race deadline.
    let slow = spawn_mock(MockMode::Missing).await;
    slow.set_delay(Duration::from_millis(160));
    let router = make_router_with_race_timeout(
      Duration::from_mins(1),
      Duration::from_millis(240),
      &[slow.config(Duration::from_secs(1))],
    )
    .await;

    let mut races = JoinSet::new();
    for i in 0..4 {
      let router = router.clone();
      let candidates = vec![slow.url.clone()];
      races.spawn(async move {
        router
          .resolve(&format!("hash{i}"), &candidates, Hop::Client)
          .await
      });
    }
    while races.join_next().await.is_some() {}

    assert!(!router.in_cooldown(&slow.url));
  }

  #[tokio::test]
  async fn retry_after_rejected_winner_asks_only_unanswered_upstreams() {
    let rejected = spawn_mock(MockMode::Present).await;
    rejected.set_delay(Duration::from_millis(100));
    let missing = spawn_mock(MockMode::Missing).await;
    let erroring = spawn_mock(MockMode::Status(500)).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        filters: vec![FilterRule {
          action:  FilterAction::Deny,
          field:   FilterField::Name,
          pattern: "present".to_string(),
        }],
        ..rejected.config(TIMEOUT)
      },
      missing.config(TIMEOUT),
      erroring.config(TIMEOUT),
    ])
    .await;

    let (result, _) = timed_resolve(&router, "hash0", &[
      rejected.url.clone(),
      missing.url.clone(),
      erroring.url.clone(),
    ])
    .await;
    assert!(matches!(result, Err(RouterError::UpstreamUnavailable(_))));
    assert_eq!(missing.requests(), 1, "a 404 is final");
    assert_eq!(erroring.requests(), 1, "a failed upstream is not retried");
  }

  #[tokio::test]
  async fn unanswered_higher_priority_upstream_spans_priority_groups() {
    let dead = spawn_mock(MockMode::Hang).await;
    let missing = spawn_mock(MockMode::Missing).await;
    let present = spawn_mock(MockMode::Present).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      UpstreamConfig {
        priority: 1,
        ..dead.config(TIMEOUT)
      },
      UpstreamConfig {
        priority: 2,
        ..missing.config(TIMEOUT)
      },
      UpstreamConfig {
        priority: 2,
        ..present.config(TIMEOUT)
      },
    ])
    .await;

    let (missed, _) =
      timed_resolve(&router, "hash0", &[dead.url.clone(), missing.url.clone()])
        .await;
    assert!(matches!(missed, Err(RouterError::UpstreamUnavailable(_))));

    let (found, _) =
      timed_resolve(&router, "hash1", &[dead.url.clone(), present.url.clone()])
        .await;
    assert_eq!(found.unwrap().url, present.url);
  }

  #[tokio::test]
  async fn peer_lookups_decide_misses_but_never_remember_them() {
    let missing = spawn_mock(MockMode::Missing).await;
    let dead = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      dead.config(TIMEOUT),
    ])
    .await;

    let peer = router
      .resolve("hash0", slice::from_ref(&missing.url), Hop::Peer)
      .await;
    assert!(matches!(peer, Err(RouterError::NotFound)));
    assert!(!miss_remembered(&router, "hash0").await);

    let unanswered = router
      .resolve("hash1", &[missing.url.clone(), dead.url.clone()], Hop::Peer)
      .await;
    assert!(matches!(
      unanswered,
      Err(RouterError::UpstreamUnavailable(_))
    ));

    let requests = missing.requests();
    let peer_of_peer = router
      .resolve("hash2", slice::from_ref(&missing.url), Hop::PeerOfPeer)
      .await;
    assert!(matches!(peer_of_peer, Err(RouterError::NotFound)));
    assert_eq!(
      missing.requests(),
      requests,
      "a peer of a peer is not raced"
    );
  }

  #[tokio::test]
  async fn concurrent_lookups_of_an_unconfirmed_miss_ask_a_dead_skip_upstream_once()
   {
    let missing = spawn_mock(MockMode::Missing).await;
    let optional = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      missing.config(TIMEOUT),
      skipped(optional.config(TIMEOUT)),
    ])
    .await;
    let candidates = vec![missing.url.clone(), optional.url.clone()];

    let start = Instant::now();
    let mut lookups = JoinSet::new();
    for _ in 0..4 {
      let router = router.clone();
      let candidates = candidates.clone();
      lookups.spawn(async move {
        router.resolve("hash0", &candidates, Hop::Client).await
      });
    }
    while let Some(result) = lookups.join_next().await {
      assert!(matches!(result.unwrap(), Err(RouterError::NotFound)));
    }
    let elapsed = start.elapsed();

    assert_eq!(optional.requests(), 1);
    assert!(elapsed < TIMEOUT * 2, "waiters took {elapsed:?}");
    assert!(!miss_remembered(&router, "hash0").await);
  }

  #[tokio::test]
  async fn unreachable_fail_upstream_wins_over_unreachable_skip_upstream() {
    let required = spawn_mock(MockMode::Hang).await;
    let optional = spawn_mock(MockMode::Hang).await;
    let router = make_router_with_upstreams(Duration::from_mins(1), &[
      required.config(TIMEOUT),
      skipped(optional.config(TIMEOUT)),
    ])
    .await;

    let (result, _) = timed_resolve(&router, "hash0", &[
      required.url.clone(),
      optional.url.clone(),
    ])
    .await;
    assert!(matches!(
      result,
      Err(RouterError::UpstreamUnavailable(urls)) if urls == [required.url]
    ));
  }
}
