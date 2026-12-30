use std::{
  collections::{BTreeMap, HashMap, HashSet},
  io,
  pin::Pin,
  sync::Arc,
  time::{Duration, Instant},
};

use async_compression::tokio::bufread::{
  BrotliDecoder,
  BzDecoder,
  GzipDecoder,
  XzDecoder,
  ZstdDecoder,
};
use axum::{
  Router as AxumRouter,
  body::{Body, Bytes},
  extract::{Path, State},
  http::{
    HeaderMap,
    HeaderName,
    HeaderValue,
    Method,
    Request,
    StatusCode,
    Uri,
    header::{ACCEPT, ACCEPT_ENCODING, RANGE},
    response::Builder as ResponseBuilder,
    uri::PathAndQuery,
  },
  response::{IntoResponse, Response},
  routing::get,
};
use futures_util::{Stream, StreamExt, TryStreamExt, stream};
use misstep::Report;
use ncro_config::{NarHedgingConfig, UpstreamConfig};
use ncro_db::Db;
use ncro_health::{Prober, Status, UpstreamHealth};
use ncro_narinfo::{
  NarInfo,
  is_store_hash,
  realisation::{DrvOutput, Realisation},
};
use ncro_router::{
  HOP_HEADER,
  Hop,
  NarCompression,
  Router,
  RouterError,
  compression_for_nar_url,
  store_hash_from_canonical_nar_url,
};
use ncro_upstream::{Backend, BackendError, Upstreams};
use serde::Serialize;
use tokio::{
  io::AsyncRead,
  task::JoinSet,
  time::{Instant as TokioInstant, sleep_until, timeout},
};
use tokio_util::io::{ReaderStream, StreamReader};
use tower_http::timeout::{RequestBodyTimeoutLayer, ResponseBodyTimeoutLayer};
use url::Url;

#[derive(Clone, Copy, PartialEq, Eq)]
enum RouteKind {
  CacheHit,
  Direct,
  Hedge,
  Fallback,
  Race,
}

impl RouteKind {
  const fn header_value(self) -> &'static str {
    match self {
      Self::CacheHit => "cache-hit",
      Self::Direct => "direct",
      Self::Hedge => "hedge",
      Self::Fallback => "fallback",
      Self::Race => "race",
    }
  }
}

/// Add diagnostic source metadata without forwarding arbitrary upstream
/// headers.
fn with_provenance(
  mut response: Response,
  upstream: &str,
  route: RouteKind,
) -> Response {
  let source = Url::parse(upstream)
    .ok()
    .and_then(|url| url.host_str().map(str::to_owned))
    .unwrap_or_else(|| "unknown".to_string());
  let headers = response.headers_mut();
  headers.insert(
    HeaderName::from_static("x-ncro-upstream"),
    HeaderValue::from_str(&source)
      .unwrap_or_else(|_| HeaderValue::from_static("unknown")),
  );
  headers.insert(
    HeaderName::from_static("x-ncro-route"),
    HeaderValue::from_static(route.header_value()),
  );
  response
}

#[derive(Clone)]
pub struct AppState {
  router:              Router,
  prober:              Prober,
  db:                  Db,
  upstreams:           Vec<UpstreamConfig>,
  fallback_cache:      Option<UpstreamConfig>,
  backends:            Upstreams,
  nar_timeouts:        HashMap<String, Duration>,
  default_nar_timeout: Duration,
  nar_hedging:         NarHedgingConfig,
  cache_priority:      i32,
  want_mass_query:     bool,
  started:             Instant,
}

impl AppState {
  fn nar_timeout(&self, url: &str) -> Duration {
    self
      .nar_timeouts
      .get(url)
      .copied()
      .unwrap_or(self.default_nar_timeout)
  }
}

pub struct AppConfig {
  pub upstreams:       Vec<UpstreamConfig>,
  pub fallback_cache:  Option<UpstreamConfig>,
  pub nar_hedging:     NarHedgingConfig,
  pub cache_priority:  i32,
  pub want_mass_query: bool,
  pub read_timeout:    Duration,
  pub write_timeout:   Duration,
}

/// Build the HTTP application router.
pub fn app(
  router: Router,
  prober: Prober,
  db: Db,
  backends: Upstreams,
  config: AppConfig,
) -> AxumRouter {
  let AppConfig {
    upstreams,
    fallback_cache,
    nar_hedging,
    cache_priority,
    want_mass_query,
    read_timeout,
    write_timeout,
  } = config;
  let mut nar_timeouts = HashMap::new();
  for upstream in upstreams.iter().chain(fallback_cache.iter()) {
    let timeout = upstream.nar_timeout.as_ref().map_or(read_timeout, |t| t.0);
    nar_timeouts.entry(upstream.url.clone()).or_insert(timeout);
  }

  let state = AppState {
    router,
    prober,
    db,
    upstreams,
    fallback_cache,
    backends,
    nar_timeouts,
    default_nar_timeout: read_timeout,
    nar_hedging,
    cache_priority,
    want_mass_query,
    started: Instant::now(),
  };
  AxumRouter::new()
    .merge(
      AxumRouter::new()
        .route("/nix-cache-info", get(cache_info).head(cache_info))
        .route("/health", get(health))
        .route("/status", get(status_endpoint))
        .route("/metrics", get(metrics_endpoint))
        .route("/{hash_narinfo}", get(narinfo).head(narinfo))
        .route("/build-trace-v2/{drv}/{output}", get(build_trace))
        .route("/realisations/{id}", get(legacy_realisation))
        .route_layer(ResponseBodyTimeoutLayer::new(write_timeout)),
    )
    .merge(AxumRouter::new().route("/nar/{*path}", get(nar).head(nar)))
    .layer(RequestBodyTimeoutLayer::new(read_timeout))
    .with_state(Arc::new(state))
}

/// Render the `/nix-cache-info` body. `WantMassQuery` is `1` when
/// `want_mass_query` is set and `0` otherwise; `Priority` is the advertised
/// cache priority.
fn cache_info_body(want_mass_query: bool, cache_priority: i32) -> String {
  format!(
    "StoreDir: /nix/store\nWantMassQuery: {}\nPriority: {cache_priority}\n",
    u8::from(want_mass_query),
  )
}

async fn cache_info(State(state): State<Arc<AppState>>) -> Response {
  (
    [("content-type", "text/plain")],
    cache_info_body(state.want_mass_query, state.cache_priority),
  )
    .into_response()
}

#[derive(Serialize)]
struct HealthResponse {
  status: String,
}

/// Derive an overall health verdict from per-upstream statuses.
///
/// Returns `"down"` only when every upstream is [`Status::Down`],
/// `"degraded"` when any upstream is down or degraded, and `"ok"` otherwise.
fn overall_status(health: &[UpstreamHealth]) -> &'static str {
  let down_count = health.iter().filter(|h| h.status == Status::Down).count();
  let any_degraded = health.iter().any(|h| h.status == Status::Degraded);
  if !health.is_empty() && down_count == health.len() {
    "down"
  } else if down_count > 0 || any_degraded {
    "degraded"
  } else {
    "ok"
  }
}

/// Liveness/readiness probe. Returns `503` when every upstream is down (ncro
/// cannot serve any cache), `200` otherwise. Per-upstream detail lives at
/// `/status`.
async fn health(State(state): State<Arc<AppState>>) -> Response {
  let sorted = state.prober.sorted_by_latency().await;
  let status = overall_status(&sorted);
  let code = if status == "down" {
    StatusCode::SERVICE_UNAVAILABLE
  } else {
    StatusCode::OK
  };
  (
    code,
    axum::Json(HealthResponse {
      status: status.to_string(),
    }),
  )
    .into_response()
}

#[derive(Serialize)]
struct StatusResponse {
  version:     &'static str,
  uptime_secs: u64,
  status:      String,
  cache:       CacheStatus,
  config:      ConfigStatus,
  upstreams:   Vec<UpstreamStatusFull>,
  fallback:    Option<UpstreamStatusFull>,
}

#[derive(Serialize)]
struct CacheStatus {
  route_entries:         i64,
  narinfo_hits:          u64,
  narinfo_misses:        u64,
  narinfo_negative_hits: u64,
  nar_requests:          u64,
}

#[derive(Serialize)]
struct ConfigStatus {
  cache_priority:      i32,
  upstream_count:      usize,
  fallback_configured: bool,
}

#[derive(Serialize)]
struct UpstreamStatusFull {
  url:                 String,
  status:              String,
  priority:            i32,
  ema_latency_ms:      f64,
  consecutive_fails:   u32,
  total_queries:       u64,
  last_probe_secs_ago: Option<u64>,
  kind:                &'static str,
  authenticated:       bool,
}

/// Build a detailed status view for a single upstream. `now` anchors the
/// last-probe age; `kind` is `"s3"` or `"http"`; `authenticated` reflects
/// whether credentials are configured for the upstream.
fn upstream_status_full(
  health: UpstreamHealth,
  now: Instant,
  kind: &'static str,
  authenticated: bool,
) -> UpstreamStatusFull {
  UpstreamStatusFull {
    last_probe_secs_ago: health
      .last_probe
      .map(|t| now.saturating_duration_since(t).as_secs()),
    status: health.status.as_str().to_string(),
    url: health.url,
    priority: health.priority,
    ema_latency_ms: health.ema_latency,
    consecutive_fails: health.consecutive_fails,
    total_queries: health.total_queries,
    kind,
    authenticated,
  }
}

async fn status_endpoint(State(state): State<Arc<AppState>>) -> Response {
  let now = Instant::now();
  let sorted = state.prober.sorted_by_latency().await;
  let status = overall_status(&sorted).to_string();

  let metrics = ncro_metrics::get();
  let cache = CacheStatus {
    route_entries:         metrics.route_entries.get(),
    narinfo_hits:          metrics.narinfo_cache_hits.get(),
    narinfo_misses:        metrics.narinfo_cache_misses.get(),
    narinfo_negative_hits: metrics.narinfo_memory_negative_hits.get(),
    nar_requests:          metrics.nar_requests.get(),
  };

  let upstreams = sorted
    .into_iter()
    .map(|h| {
      let backend = state.backends.get(&h.url);
      upstream_status_full(h, now, backend.kind(), backend.is_authenticated())
    })
    .collect();

  let fallback = if let Some(fallback) = &state.fallback_cache {
    let health =
      state
        .prober
        .get_health(&fallback.url)
        .await
        .unwrap_or_else(|| {
          UpstreamHealth::new(fallback.url.clone(), fallback.priority)
        });
    let backend = state.backends.get(&fallback.url);
    Some(upstream_status_full(
      health,
      now,
      backend.kind(),
      backend.is_authenticated(),
    ))
  } else {
    None
  };

  axum::Json(StatusResponse {
    version: env!("CARGO_PKG_VERSION"),
    uptime_secs: now.saturating_duration_since(state.started).as_secs(),
    status,
    cache,
    config: ConfigStatus {
      cache_priority:      state.cache_priority,
      upstream_count:      state.upstreams.len(),
      fallback_configured: state.fallback_cache.is_some(),
    },
    upstreams,
    fallback,
  })
  .into_response()
}

async fn metrics_endpoint() -> Response {
  (
    [("content-type", "text/plain; version=0.0.4")],
    ncro_metrics::gather(),
  )
    .into_response()
}

async fn narinfo(
  State(state): State<Arc<AppState>>,
  Path(hash_narinfo): Path<String>,
  req: Request<Body>,
) -> Response {
  let Some(hash) = hash_narinfo
    .strip_suffix(".narinfo")
    .filter(|hash| is_store_hash(hash))
  else {
    return StatusCode::NOT_FOUND.into_response();
  };
  let hop = Hop::from_headers(req.headers());
  let candidates = upstream_urls(&state).await;
  match state.router.resolve(hash, &candidates, hop).await {
    Ok(result) => {
      tracing::info!(
        hash = hash,
        upstream = result.url,
        cache_hit = result.cache_hit,
        latency_ms = format_args!("{:.5}", result.latency_ms),
        "narinfo routed"
      );
      ncro_metrics::get()
        .narinfo_requests
        .with_label_values(&["200"])
        .inc();
      let route = if result.cache_hit {
        RouteKind::CacheHit
      } else {
        RouteKind::Race
      };
      if let Some(bytes) = result.narinfo_bytes {
        return with_provenance(
          (
            StatusCode::OK,
            [("content-type", "text/x-nix-narinfo")],
            Bytes::from(bytes),
          )
            .into_response(),
          &result.url,
          route,
        );
      }
      with_provenance(
        proxy(
          &state,
          &result.url,
          req.method().clone(),
          req.uri().path(),
          forwarded_headers(req.headers(), Some(hop)),
        )
        .await,
        &result.url,
        route,
      )
    },
    Err(RouterError::NotFound) => {
      ncro_metrics::get()
        .narinfo_requests
        .with_label_values(&["error"])
        .inc();
      StatusCode::NOT_FOUND.into_response()
    },
    Err(err) => {
      // A fallback miss is final only when there were no candidates.
      let no_candidates = matches!(err, RouterError::NoCandidates(_));
      if (no_candidates || matches!(err, RouterError::UpstreamUnavailable(_)))
        && let Some(resp) =
          try_fallback_narinfo(&state, hash, req, no_candidates).await
      {
        return resp;
      }
      tracing::warn!(hash, status = 502, error = %Report::new(err), "narinfo resolve failed");
      ncro_metrics::get()
        .narinfo_requests
        .with_label_values(&["error"])
        .inc();
      (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response()
    },
  }
}

async fn build_trace(
  State(state): State<Arc<AppState>>,
  Path((drv, output)): Path<(String, String)>,
  uri: Uri,
  headers: HeaderMap,
) -> Response {
  let Some(output_name) = output.strip_suffix(".doi") else {
    return StatusCode::NOT_FOUND.into_response();
  };
  if !has_extension(&drv, "drv") {
    return StatusCode::NOT_FOUND.into_response();
  }
  let id = DrvOutput::BuildTrace {
    drv_path: &drv,
    output_name,
  };

  realisation(&state, uri.path(), id, Hop::from_headers(&headers)).await
}

async fn legacy_realisation(
  State(state): State<Arc<AppState>>,
  Path(id): Path<String>,
  uri: Uri,
  headers: HeaderMap,
) -> Response {
  if !has_extension(&id, "doi") {
    return StatusCode::NOT_FOUND.into_response();
  }

  realisation(
    &state,
    uri.path(),
    DrvOutput::Legacy,
    Hop::from_headers(&headers),
  )
  .await
}

/// Nix store paths are case-sensitive, so the extension is too.
fn has_extension(name: &str, extension: &str) -> bool {
  name
    .rsplit_once('.')
    .is_some_and(|(_, found)| found == extension)
}

/// Serve a CA realisation from the first upstream that has it.
async fn realisation(
  state: &AppState,
  path: &str,
  id: DrvOutput<'_>,
  hop: Hop,
) -> Response {
  if hop == Hop::PeerOfPeer
    || matches!(state.db.is_negative(path).await, Ok(true))
  {
    return StatusCode::NOT_FOUND.into_response();
  }

  let mut attempts = JoinSet::new();
  let mut unanswered = Vec::new();
  let mut failed_elsewhere = false;
  for upstream in upstream_urls(state).await {
    if !serves_realisations(state, &upstream) {
      continue;
    }
    let down = state
      .prober
      .get_health(&upstream)
      .await
      .is_some_and(|health| health.status == Status::Down);
    if down {
      unanswered.push(upstream);
      continue;
    }

    let limit = state.router.narinfo_timeout(&upstream).await;
    let backend = state.backends.get(&upstream);
    let path = path.to_string();

    attempts.spawn(async move {
      let found = timeout(
        limit,
        fetch_realisation(
          &backend,
          &path,
          HeaderMap::from_iter([(HOP_HEADER, hop.outgoing())]),
        ),
      )
      .await;
      (upstream, found)
    });
  }

  let mut asked = attempts.len();
  let mut misses = 0;
  while let Some(joined) = attempts.join_next().await {
    match joined {
      Ok((upstream, Ok(Ok(Some(found))))) => {
        if realisation_trusted(state, &upstream, path, id, &found.1).await {
          return realisation_response(found, &upstream, RouteKind::Race);
        }
      },
      Ok((upstream, Ok(Err(err)))) => {
        tracing::debug!(upstream, path, error = %Report::new(err), "realisation fetch failed");
        unanswered.push(upstream);
      },
      Ok((upstream, Err(_))) => {
        tracing::debug!(upstream, path, "realisation fetch timed out");
        unanswered.push(upstream);
      },
      Ok((_, Ok(Ok(None)))) => misses += 1,
      Err(_) => failed_elsewhere = true,
    }
  }

  let confirmed = unanswered.is_empty();
  state.router.retain_required(&mut unanswered).await;
  if let Some(fallback) = state
    .fallback_cache
    .as_ref()
    .filter(|fallback| fallback.realisations)
  {
    let limit = state.router.narinfo_timeout(&fallback.url).await;
    let backend = state.backends.get(&fallback.url);

    asked += 1;
    match timeout(
      limit,
      fetch_realisation(
        &backend,
        path,
        HeaderMap::from_iter([(HOP_HEADER, hop.outgoing())]),
      ),
    )
    .await
    {
      Ok(Ok(Some(found))) => {
        if realisation_trusted(state, &fallback.url, path, id, &found.1).await {
          return realisation_response(
            found,
            &fallback.url,
            RouteKind::Fallback,
          );
        }
      },
      Ok(Ok(None)) => misses += 1,
      Ok(Err(_)) | Err(_) => unanswered.push(fallback.url.clone()),
    }
  }

  if failed_elsewhere || !unanswered.is_empty() {
    tracing::warn!(path, status = 502, upstreams = ?unanswered, task_failed = failed_elsewhere, "realisation lookup failed");
    return (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response();
  }

  if hop == Hop::Client && misses == asked && confirmed {
    let _ = state
      .db
      .set_negative(path, state.router.negative_ttl())
      .await;
  }

  StatusCode::NOT_FOUND.into_response()
}

fn serves_realisations(state: &AppState, url: &str) -> bool {
  state
    .upstreams
    .iter()
    .find(|upstream| upstream.url == url)
    .is_none_or(|upstream| upstream.realisations)
}

/// Nix fails the build on a realisation no trusted key signed.
async fn realisation_trusted(
  state: &AppState,
  upstream: &str,
  path: &str,
  id: DrvOutput<'_>,
  body: &[u8],
) -> bool {
  let Some(public_keys) = state.router.public_keys(upstream).await else {
    return true;
  };
  let trusted = Realisation::parse(body, id).is_ok_and(|realisation| {
    public_keys
      .iter()
      .any(|public_key| realisation.verify(public_key).unwrap_or(false))
  });
  if !trusted {
    tracing::warn!(upstream, path, "realisation signature verification failed");
  }
  trusted
}

type FetchedRealisation = (Option<HeaderValue>, Bytes);

async fn fetch_realisation(
  backend: &Backend,
  path: &str,
  headers: HeaderMap,
) -> Result<Option<FetchedRealisation>, BackendError> {
  let Some(resp) = backend.send(Method::GET, path, headers, None).await? else {
    return Ok(None);
  };
  let content_type = resp.headers().get("content-type").cloned();
  let url = resp.url().to_string();
  let body = resp
    .bytes()
    .await
    .map_err(|source| BackendError::Body { url, source })?;
  Ok(Some((content_type, body)))
}

fn realisation_response(
  (content_type, body): FetchedRealisation,
  upstream: &str,
  route: RouteKind,
) -> Response {
  let mut out = Response::new(Body::from(body));
  if let Some(content_type) = content_type {
    out.headers_mut().insert("content-type", content_type);
  }
  with_provenance(out, upstream, route)
}

const DECOMPRESS_BUF_CAPACITY: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decompress {
  Zstd,
  Xz,
  Gzip,
  Bzip2,
  Brotli,
}

impl Decompress {
  fn from_compression(compression: &str) -> Option<Self> {
    match compression {
      "zstd" => Some(Self::Zstd),
      "xz" => Some(Self::Xz),
      "gzip" => Some(Self::Gzip),
      "bzip2" => Some(Self::Bzip2),
      "br" => Some(Self::Brotli),
      _ => None,
    }
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NarTransfer {
  Passthrough,
  Decompress { codec: Decompress, nar_size: u64 },
}

#[derive(Clone)]
struct NarCandidate {
  upstream: String,
  path:     String,
  route:    RouteKind,
  transfer: NarTransfer,
}

fn spawn_nar_attempt(
  attempts: &mut JoinSet<(NarCandidate, NarAttempt)>,
  state: Arc<AppState>,
  method: Method,
  headers: HeaderMap,
  candidate: NarCandidate,
) {
  attempts.spawn(async move {
    let response_timeout = state.nar_timeout(&candidate.upstream);
    let attempt = timeout(
      response_timeout,
      try_nar_upstream(NarUpstreamRequest {
        backend: &state.backends.get(&candidate.upstream),
        method,
        headers: &headers,
        upstream: &candidate.upstream,
        path: &candidate.path,
        route: candidate.route,
        transfer: candidate.transfer,
      }),
    )
    .await
    .unwrap_or(NarAttempt::Failed);
    (candidate, attempt)
  });
}

async fn hedged_nar(
  state: Arc<AppState>,
  method: Method,
  headers: HeaderMap,
  initial: NarCandidate,
  mut candidates: Vec<NarCandidate>,
  failures: &mut NarFailures,
) -> Option<Response> {
  let max_inflight = if state.nar_hedging.enabled {
    usize::try_from(state.nar_hedging.max_inflight).unwrap_or(1)
  } else {
    1
  };
  let delay = state.nar_hedging.delay.0;
  let mut attempts = JoinSet::new();
  spawn_nar_attempt(
    &mut attempts,
    Arc::clone(&state),
    method.clone(),
    headers.clone(),
    initial,
  );
  if method == Method::HEAD && state.nar_hedging.enabled {
    while let Some(candidate) = candidates.pop() {
      ncro_metrics::get()
        .nar_hedges
        .with_label_values(&["started", &candidate.upstream])
        .inc();
      spawn_nar_attempt(
        &mut attempts,
        Arc::clone(&state),
        method.clone(),
        headers.clone(),
        candidate,
      );
    }
  }
  let mut next_hedge = TokioInstant::now() + delay;

  loop {
    if attempts.is_empty() && candidates.is_empty() {
      return None;
    }
    tokio::select! {
      result = attempts.join_next(), if !attempts.is_empty() => {
        let Some(Ok((candidate, attempt))) = result else {
          failures.task_failed = true;
          continue;
        };
        match attempt {
          NarAttempt::Served(response) => {
            if candidate.route == RouteKind::Hedge {
              ncro_metrics::get().nar_hedges.with_label_values(&["won", &candidate.upstream]).inc();
            }
            tracing::info!(upstream = candidate.upstream, route = candidate.route.header_value(), "nar attempt won");
            let cancelled = attempts.len();
            if cancelled > 0 {
              ncro_metrics::get().nar_hedges.with_label_values(&["cancelled", &candidate.upstream]).inc_by(u64::try_from(cancelled).unwrap_or(u64::MAX));
              tracing::info!(upstream = candidate.upstream, cancelled, "nar hedge losers cancelled");
            }
            attempts.abort_all();
            return Some(response);
          },
          NarAttempt::Missing => {},
          NarAttempt::Failed => failures.upstreams.push(candidate.upstream.clone()),
        }
        ncro_metrics::get().nar_hedge_failures.with_label_values(&["unavailable", &candidate.upstream]).inc();
        tracing::debug!(upstream = candidate.upstream, "nar attempt failed");
        if let Some(candidate) = candidates.pop() {
          ncro_metrics::get().nar_hedges.with_label_values(&["started", &candidate.upstream]).inc();
          tracing::info!(upstream = candidate.upstream, "nar hedge started after failure");
          spawn_nar_attempt(&mut attempts, Arc::clone(&state), method.clone(), headers.clone(), candidate);
        }
      }
      () = sleep_until(next_hedge), if method != Method::HEAD && state.nar_hedging.enabled && attempts.len() < max_inflight && !candidates.is_empty() => {
        if let Some(candidate) = candidates.pop() {
          ncro_metrics::get().nar_hedges.with_label_values(&["started", &candidate.upstream]).inc();
          tracing::info!(upstream = candidate.upstream, "nar hedge started");
          spawn_nar_attempt(&mut attempts, Arc::clone(&state), method.clone(), headers.clone(), candidate);
          next_hedge = TokioInstant::now() + delay;
        }
      }
    }
  }
}

fn hedge_allowed(state: &AppState, url: &str) -> bool {
  state
    .upstreams
    .iter()
    .find(|upstream| upstream.url == url)
    .is_none_or(|upstream| upstream.allow_hedging)
}

enum NarTarget {
  Direct(String),
  Decompress {
    path:     String,
    codec:    Decompress,
    nar_size: u64,
  },
  /// Compressed NAR whose URL ends in `.nar` (Attic) with no routed narinfo.
  AmbiguousCompressed(String),
}

struct NarCandidates {
  direct:        Vec<NarCandidate>,
  /// Decompression candidates in best-first priority/latency order.
  decompress:    Vec<(i32, NarCandidate)>,
  unanswered:    Vec<String>,
  queried:       HashSet<String>,
  ambiguous_nar: bool,
}

async fn resolve_nar_target(
  state: &AppState,
  upstream: &str,
  store_hash: Option<&str>,
  path: &str,
  expected_narinfo: Option<&NarInfo>,
  compression: NarCompression<'_>,
) -> Result<NarTarget, RouterError> {
  let Some(store_hash) = store_hash else {
    return Ok(NarTarget::Direct(path.to_string()));
  };
  let resolved = state
    .router
    .upstream_nar(upstream, store_hash, expected_narinfo, compression)
    .await?;
  let compressed = compression == NarCompression::NoneOrCompressed
    && resolved.compression != "none";
  if !compressed {
    return Ok(NarTarget::Direct(resolved.path));
  }
  // Attic names every NAR `.nar` regardless of compression.
  if expected_narinfo.is_none()
    && compression_for_nar_url(&resolved.path) == Some("none")
  {
    return Ok(NarTarget::AmbiguousCompressed(resolved.path));
  }
  let codec = Decompress::from_compression(&resolved.compression)
    .ok_or(RouterError::NotFound)?;
  Ok(NarTarget::Decompress {
    path: resolved.path,
    codec,
    nar_size: resolved.nar_size,
  })
}

async fn nar_candidates(
  state: &AppState,
  store_hash: Option<&str>,
  path: &str,
  skip: &HashSet<String>,
  include_hedging_opt_outs: bool,
  expected_narinfo: Option<&NarInfo>,
  compression: NarCompression<'_>,
) -> NarCandidates {
  let mut by_priority = BTreeMap::<i32, Vec<UpstreamHealth>>::new();
  let mut unanswered = Vec::new();
  let mut queried = HashSet::new();
  for health in state.prober.sorted_by_latency().await {
    if skip.contains(&health.url) {
      continue;
    }
    if !include_hedging_opt_outs && !hedge_allowed(state, &health.url) {
      continue;
    }
    queried.insert(health.url.clone());
    if health.status == Status::Down {
      unanswered.push(health.url);
      continue;
    }
    by_priority.entry(health.priority).or_default().push(health);
  }
  let mut direct = Vec::new();
  let mut decompress = Vec::new();
  let mut ambiguous_nar = false;
  for (priority, group) in by_priority {
    for health in group {
      match resolve_nar_target(
        state,
        &health.url,
        store_hash,
        path,
        expected_narinfo,
        compression,
      )
      .await
      {
        Ok(NarTarget::Direct(candidate_path)) => {
          direct.push(NarCandidate {
            upstream: health.url,
            path:     candidate_path,
            route:    RouteKind::Hedge,
            transfer: NarTransfer::Passthrough,
          });
        },
        Ok(NarTarget::Decompress {
          path: candidate_path,
          codec,
          nar_size,
        }) => {
          decompress.push((priority, NarCandidate {
            upstream: health.url,
            path:     candidate_path,
            route:    RouteKind::Hedge,
            transfer: NarTransfer::Decompress { codec, nar_size },
          }));
        },
        Ok(NarTarget::AmbiguousCompressed(_)) => ambiguous_nar = true,
        Err(RouterError::Backend(_)) => unanswered.push(health.url),
        Err(_) => {},
      }
    }
  }
  direct.reverse();
  NarCandidates {
    direct,
    decompress,
    unanswered,
    queried,
    ambiguous_nar,
  }
}

async fn nar(
  State(state): State<Arc<AppState>>,
  req: Request<Body>,
) -> Response {
  ncro_metrics::get().nar_requests.inc();
  // Path without leading slash for DB lookup (query stripped; harmonia appends
  // ?hash=STORE_HASH which is not part of the stored key).
  let nar_url = req.uri().path().trim_start_matches('/').to_string();
  // Full path+query forwarded to upstream so harmonia can locate the store
  // path.
  let path_and_query = req
    .uri()
    .path_and_query()
    .map_or_else(|| req.uri().path(), PathAndQuery::as_str)
    .to_string();
  let store_hash = store_hash_from_canonical_nar_url(&nar_url);

  let mut failures = NarFailures::default();
  let mut unanswered = Vec::new();
  let mut normal_attempted = false;
  let mut routed_narinfo = None;
  let mut tried_direct = Vec::new();
  let mut queried = HashSet::new();
  let mut retained_decompress = Vec::new();
  let mut ambiguous_nar = false;
  if let Ok(Some(entry)) = state.db.get_route_by_nar_url(&nar_url).await
    && entry.is_valid()
  {
    let upstream_path = if entry.upstream_nar_url.is_empty() {
      path_and_query.clone()
    } else {
      entry.upstream_nar_url
    };
    routed_narinfo = entry
      .narinfo_bytes
      .as_deref()
      .and_then(|bytes| NarInfo::parse(bytes).ok());
    let candidates = if let Some(expected_narinfo) = routed_narinfo.as_ref() {
      let compression =
        if store_hash.is_some() && expected_narinfo.compression == "none" {
          NarCompression::NoneOrCompressed
        } else {
          NarCompression::Exact(&expected_narinfo.compression)
        };
      let skip = HashSet::from([entry.upstream_url.clone()]);
      let found = nar_candidates(
        &state,
        store_hash,
        &path_and_query,
        &skip,
        false,
        Some(expected_narinfo),
        compression,
      )
      .await;
      unanswered.extend(found.unanswered);
      queried.extend(found.queried);
      retained_decompress = found.decompress;
      found.direct
    } else {
      Vec::new()
    };
    tried_direct.push((entry.upstream_url.clone(), upstream_path.clone()));
    tried_direct.extend(
      candidates
        .iter()
        .map(|c| (c.upstream.clone(), c.path.clone())),
    );
    normal_attempted = true;
    if let Some(resp) = hedged_nar(
      Arc::clone(&state),
      req.method().clone(),
      req.headers().clone(),
      NarCandidate {
        upstream: entry.upstream_url,
        path:     upstream_path,
        route:    RouteKind::CacheHit,
        transfer: NarTransfer::Passthrough,
      },
      candidates,
      &mut failures,
    )
    .await
    {
      return resp;
    }
  }

  // The routed narinfo is what the client was told, so it outranks the URL's
  // extension.
  let expected_compression = routed_narinfo.as_ref().map_or_else(
    || compression_for_nar_url(&path_and_query),
    |narinfo| Some(narinfo.compression.as_str()),
  );
  // Only uncompressed .nar has FileHash == NarHash across upstreams.
  let allow_decompress =
    store_hash.is_some() && expected_compression == Some("none");
  let fallback_compression = if allow_decompress {
    NarCompression::NoneOrCompressed
  } else {
    expected_compression.map_or(NarCompression::Any, NarCompression::Exact)
  };

  let mut fallback_target = None;
  if !normal_attempted || allow_decompress {
    let found = nar_candidates(
      &state,
      store_hash,
      &path_and_query,
      &queried,
      true,
      routed_narinfo.as_ref(),
      fallback_compression,
    )
    .await;
    unanswered.extend(found.unanswered);
    ambiguous_nar |= found.ambiguous_nar;
    let mut direct = found.direct;
    direct.retain(|c| {
      !tried_direct
        .iter()
        .any(|(upstream, path)| *upstream == c.upstream && *path == c.path)
    });
    if let Some(mut initial) = direct.pop() {
      initial.route = RouteKind::Direct;
      direct.retain(|c| hedge_allowed(&state, &c.upstream));
      if let Some(resp) = hedged_nar(
        Arc::clone(&state),
        req.method().clone(),
        req.headers().clone(),
        initial,
        direct,
        &mut failures,
      )
      .await
      {
        return resp;
      }
    }

    retained_decompress.extend(found.decompress);
    if !retained_decompress.is_empty() && !ambiguous_nar {
      // Check fallback before decompressing an unrouted `.nar` in case an
      // Attic fallback advertised it as compressed without storing a route.
      if routed_narinfo.is_none()
        && let Some(fallback) = &state.fallback_cache
      {
        let target = resolve_nar_target(
          &state,
          &fallback.url,
          store_hash,
          &path_and_query,
          None,
          fallback_compression,
        )
        .await;
        if matches!(target, Ok(NarTarget::AmbiguousCompressed(_))) {
          ambiguous_nar = true;
        }
        fallback_target = Some(target);
      }
      if !ambiguous_nar {
        retained_decompress.sort_by_key(|(priority, _)| *priority);
        let mut decompress: Vec<NarCandidate> = retained_decompress
          .into_iter()
          .rev()
          .map(|(_, c)| c)
          .collect();
        if let Some(mut initial) = decompress.pop() {
          initial.route = RouteKind::Direct;
          decompress.retain(|c| hedge_allowed(&state, &c.upstream));
          if let Some(resp) = hedged_nar(
            Arc::clone(&state),
            req.method().clone(),
            req.headers().clone(),
            initial,
            decompress,
            &mut failures,
          )
          .await
          {
            return resp;
          }
        }
      }
    }
  }

  if let Some(fallback) = &state.fallback_cache {
    let target = match fallback_target {
      Some(target) => target,
      None => {
        resolve_nar_target(
          &state,
          &fallback.url,
          store_hash,
          &path_and_query,
          routed_narinfo.as_ref(),
          fallback_compression,
        )
        .await
      },
    };
    let attempt = match target {
      Ok(
        NarTarget::Direct(fallback_path)
        | NarTarget::AmbiguousCompressed(fallback_path),
      ) => {
        timeout(
          state.nar_timeout(&fallback.url),
          try_nar_upstream(NarUpstreamRequest {
            backend:  &state.backends.get(&fallback.url),
            method:   req.method().clone(),
            headers:  req.headers(),
            upstream: &fallback.url,
            path:     &fallback_path,
            route:    RouteKind::Fallback,
            transfer: NarTransfer::Passthrough,
          }),
        )
        .await
        .unwrap_or(NarAttempt::Failed)
      },
      Ok(NarTarget::Decompress { .. }) if ambiguous_nar => NarAttempt::Missing,
      Ok(NarTarget::Decompress {
        path: fallback_path,
        codec,
        nar_size,
      }) => {
        timeout(
          state.nar_timeout(&fallback.url),
          try_nar_upstream(NarUpstreamRequest {
            backend:  &state.backends.get(&fallback.url),
            method:   req.method().clone(),
            headers:  req.headers(),
            upstream: &fallback.url,
            path:     &fallback_path,
            route:    RouteKind::Fallback,
            transfer: NarTransfer::Decompress { codec, nar_size },
          }),
        )
        .await
        .unwrap_or(NarAttempt::Failed)
      },
      Err(RouterError::Backend(_)) => NarAttempt::Failed,
      Err(_) => NarAttempt::Missing,
    };
    match attempt {
      NarAttempt::Served(resp) => return resp,
      NarAttempt::Missing => {},
      NarAttempt::Failed => failures.upstreams.push(fallback.url.clone()),
    }
  }
  state.router.retain_required(&mut unanswered).await;
  failures.upstreams.extend(unanswered);
  if failures.task_failed || !failures.upstreams.is_empty() {
    tracing::warn!(nar_url, status = 502, upstreams = ?failures.upstreams, task_failed = failures.task_failed, "NAR download failed");
    return (StatusCode::BAD_GATEWAY, "upstream unavailable").into_response();
  }
  StatusCode::NOT_FOUND.into_response()
}

/// Queries the fallback cache for a narinfo.
///
/// # Returns
///
/// `None` if the caller should answer 502 because the fallback failed or
/// missed while `miss_is_final` is `false`.
async fn try_fallback_narinfo(
  state: &AppState,
  hash: &str,
  req: Request<Body>,
  miss_is_final: bool,
) -> Option<Response> {
  let fallback = state.fallback_cache.as_ref()?;
  let hop = Hop::from_headers(req.headers());
  match state
    .router
    .resolve_fallback(hash, &fallback.url, hop)
    .await
  {
    Ok(result) => {
      tracing::warn!(
        hash,
        upstream = result.url,
        latency_ms = format_args!("{:.5}", result.latency_ms),
        "narinfo routed to fallback cache"
      );
      ncro_metrics::get()
        .narinfo_requests
        .with_label_values(&["200"])
        .inc();
      if let Some(bytes) = result.narinfo_bytes {
        return Some(with_provenance(
          (
            StatusCode::OK,
            [("content-type", "text/x-nix-narinfo")],
            Bytes::from(bytes),
          )
            .into_response(),
          &result.url,
          RouteKind::Fallback,
        ));
      }
      Some(with_provenance(
        proxy(
          state,
          &result.url,
          req.method().clone(),
          req.uri().path(),
          forwarded_headers(req.headers(), Some(hop)),
        )
        .await,
        &result.url,
        RouteKind::Fallback,
      ))
    },
    Err(RouterError::NotFound) if !miss_is_final => None,
    Err(RouterError::NotFound) => {
      ncro_metrics::get()
        .narinfo_requests
        .with_label_values(&["error"])
        .inc();
      Some(StatusCode::NOT_FOUND.into_response())
    },
    Err(err) => {
      tracing::warn!(hash, upstream = fallback.url, error = %Report::new(err), "fallback cache failed");
      None
    },
  }
}

/// All known upstreams ordered fastest first, including down ones so callers
/// can distinguish a confirmed miss from an unreachable upstream.
async fn upstream_urls(state: &AppState) -> Vec<String> {
  let urls = state
    .prober
    .sorted_by_latency()
    .await
    .into_iter()
    .map(|h| h.url)
    .collect::<Vec<_>>();
  if urls.is_empty() {
    state.upstreams.iter().map(|u| u.url.clone()).collect()
  } else {
    urls
  }
}

struct NarUpstreamRequest<'a> {
  backend:  &'a Backend,
  method:   Method,
  headers:  &'a HeaderMap,
  upstream: &'a str,
  path:     &'a str,
  route:    RouteKind,
  transfer: NarTransfer,
}

fn decompress_stream(
  codec: Decompress,
  resp: reqwest::Response,
) -> ReaderStream<Pin<Box<dyn AsyncRead + Send>>> {
  let reader = StreamReader::new(resp.bytes_stream().map_err(io::Error::other));
  macro_rules! multi {
    ($dec:ident) => {{
      let mut d = $dec::new(reader);
      d.multiple_members(true);
      Box::pin(d) as Pin<Box<dyn AsyncRead + Send>>
    }};
  }
  let decoder = match codec {
    Decompress::Zstd => multi!(ZstdDecoder),
    Decompress::Xz => multi!(XzDecoder),
    Decompress::Gzip => multi!(GzipDecoder),
    Decompress::Bzip2 => multi!(BzDecoder),
    Decompress::Brotli => Box::pin(BrotliDecoder::new(reader)),
  };
  ReaderStream::with_capacity(decoder, DECOMPRESS_BUF_CAPACITY)
}

enum NarAttempt {
  Served(Response),
  Missing,
  Failed,
}

#[derive(Default)]
struct NarFailures {
  upstreams:   Vec<String>,
  task_failed: bool,
}

async fn try_nar_upstream(req: NarUpstreamRequest<'_>) -> NarAttempt {
  let NarUpstreamRequest {
    backend,
    method,
    headers,
    upstream,
    path,
    route,
    transfer,
  } = req;
  let head = method == Method::HEAD;
  let req_headers = match transfer {
    NarTransfer::Decompress { .. } => {
      headers
        .get(&ACCEPT)
        .map(|v| HeaderMap::from_iter([(ACCEPT, v.clone())]))
        .unwrap_or_default()
    },
    NarTransfer::Passthrough => forwarded_headers(headers, None),
  };
  let resp = match backend.send(method, path, req_headers, None).await {
    Ok(Some(resp)) => resp,
    Ok(None) => return NarAttempt::Missing,
    Err(_) => return NarAttempt::Failed,
  };
  nar_response(resp, head, upstream, path, transfer)
    .await
    .map_or(NarAttempt::Failed, |response| {
      NarAttempt::Served(with_provenance(response, upstream, route))
    })
}

/// Waits for the first body chunk, so an upstream that fails before sending
/// any data counts as failed rather than served.
async fn nar_response(
  resp: reqwest::Response,
  head: bool,
  upstream: &str,
  path: &str,
  transfer: NarTransfer,
) -> Option<Response> {
  let builder = match transfer {
    NarTransfer::Decompress { codec, nar_size } => {
      // Skip non-200 or HTTP-encoded bodies before raw NAR decompression.
      if resp.status() != StatusCode::OK
        || resp
          .headers()
          .get("content-encoding")
          .is_some_and(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
      {
        return None;
      }
      tracing::debug!(upstream, path, ?codec, "decompressing NAR");
      let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/x-nix-nar");
      if nar_size > 0 {
        builder = builder.header("content-length", nar_size);
      }
      builder
    },
    NarTransfer::Passthrough => response_builder(&resp)?,
  };
  if head {
    return builder.body(Body::empty()).ok();
  }
  let mut stream: Pin<Box<dyn Stream<Item = io::Result<Bytes>> + Send>> =
    match transfer {
      NarTransfer::Decompress { codec, .. } => {
        Box::pin(decompress_stream(codec, resp))
      },
      NarTransfer::Passthrough => {
        Box::pin(resp.bytes_stream().map_err(io::Error::other))
      },
    };
  let first = stream.try_next().await.ok()??;
  builder
    .body(Body::from_stream(
      stream::once(async move { Ok(first) }).chain(stream),
    ))
    .ok()
}

async fn proxy(
  state: &AppState,
  upstream: &str,
  method: Method,
  path: &str,
  headers: HeaderMap,
) -> Response {
  let result = state
    .backends
    .get(upstream)
    .send(method, path, headers, Some(state.default_nar_timeout))
    .await;
  match result {
    Ok(Some(resp)) => {
      if resp.status() == StatusCode::BAD_GATEWAY {
        tracing::warn!(path, upstream, status = 502, "upstream returned 502");
      }
      let Some(builder) = response_builder(&resp) else {
        tracing::warn!(
          path,
          upstream,
          status = 502,
          "invalid upstream response"
        );
        return StatusCode::BAD_GATEWAY.into_response();
      };
      let stream = resp.bytes_stream().map_err(io::Error::other);
      builder
        .body(Body::from_stream(stream))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
    },
    Ok(None) => StatusCode::NOT_FOUND.into_response(),
    Err(err) => {
      tracing::warn!(path, upstream, status = 502, error = %Report::new(err), "upstream request failed");
      (StatusCode::BAD_GATEWAY, "upstream error").into_response()
    },
  }
}

fn forwarded_headers(headers: &HeaderMap, hop: Option<Hop>) -> HeaderMap {
  let mut out = HeaderMap::new();
  for name in [ACCEPT, ACCEPT_ENCODING, RANGE] {
    if let Some(value) = headers.get(&name) {
      out.insert(name, value.clone());
    }
  }
  if let Some(hop) = hop {
    out.insert(HOP_HEADER, hop.outgoing());
  }
  out
}

fn response_builder(resp: &reqwest::Response) -> Option<ResponseBuilder> {
  let mut out = Response::builder()
    .status(StatusCode::from_u16(resp.status().as_u16()).ok()?);
  for name in [
    "accept-ranges",
    "content-type",
    "content-length",
    "content-range",
    "content-encoding",
    "etag",
    "x-nix-signature",
    "cache-control",
    "last-modified",
  ] {
    if let Some(value) = resp.headers().get(name) {
      out = out.header(name, value);
    }
  }
  Some(out)
}

#[cfg(test)]
mod tests {
  use std::{
    sync::{
      Arc,
      atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
  };

  use async_compression::tokio::write::{GzipEncoder, XzEncoder, ZstdEncoder};
  use axum::{
    Router as AxumRouter,
    body::Body,
    http::{HeaderMap, HeaderValue, Response, StatusCode},
    response::IntoResponse,
    routing::get,
  };
  use jiff::{SignedDuration, Timestamp};
  use misstep::Result as TestResult;
  use ncro_config::{NarHedgingConfig, UpstreamConfig};
  use ncro_db::{Db, RouteEntry};
  use ncro_health::{Prober, Status, UpstreamHealth};
  use ncro_router::{Router, RouterTuning};
  use ncro_upstream::Upstreams;
  use reqwest::Client;
  use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    net::TcpListener,
  };

  use super::{
    AppConfig,
    RouteKind,
    app,
    cache_info_body,
    overall_status,
    upstream_status_full,
    with_provenance,
  };

  #[test]
  fn cache_info_body_reflects_want_mass_query() {
    assert_eq!(
      cache_info_body(true, 30),
      "StoreDir: /nix/store\nWantMassQuery: 1\nPriority: 30\n"
    );
    assert_eq!(
      cache_info_body(false, 42),
      "StoreDir: /nix/store\nWantMassQuery: 0\nPriority: 42\n"
    );
  }

  #[test]
  fn provenance_uses_hostname_and_preserves_response_headers() {
    let mut response = Response::new(Body::empty());
    response
      .headers_mut()
      .insert("content-type", HeaderValue::from_static("text/plain"));
    let response = with_provenance(
      response,
      "https://cache.example.test:8443/path?secret=ignored",
      RouteKind::Race,
    );

    assert_eq!(response.headers()["content-type"], "text/plain");
    assert_eq!(response.headers()["x-ncro-upstream"], "cache.example.test");
    assert_eq!(response.headers()["x-ncro-route"], "race");
  }

  #[test]
  fn provenance_marks_hedge_winners() {
    let response = with_provenance(
      Response::new(Body::empty()),
      "https://cache.example.test",
      RouteKind::Hedge,
    );

    assert_eq!(response.headers()["x-ncro-route"], "hedge");
  }

  #[test]
  fn provenance_hides_invalid_upstream_values() {
    let response = with_provenance(
      Response::new(Body::empty()),
      "not a valid URL\r\nX-Injected: no",
      RouteKind::Fallback,
    );

    assert_eq!(response.headers()["x-ncro-upstream"], "unknown");
    assert_eq!(response.headers()["x-ncro-route"], "fallback");
  }

  fn health(url: &str, status: Status) -> UpstreamHealth {
    let mut h = UpstreamHealth::new(url.to_string(), 40);
    h.status = status;
    h
  }

  #[test]
  fn overall_status_ok_when_all_active() {
    let all = [health("a", Status::Active), health("b", Status::Active)];
    assert_eq!(overall_status(&all), "ok");
  }

  #[test]
  fn overall_status_degraded_when_any_down_or_degraded() {
    let mixed = [health("a", Status::Active), health("b", Status::Down)];
    assert_eq!(overall_status(&mixed), "degraded");
    let degraded = [health("a", Status::Degraded)];
    assert_eq!(overall_status(&degraded), "degraded");
  }

  #[test]
  fn overall_status_down_only_when_all_down() {
    let all = [health("a", Status::Down), health("b", Status::Down)];
    assert_eq!(overall_status(&all), "down");
  }

  #[test]
  fn overall_status_ok_when_empty() {
    assert_eq!(overall_status(&[]), "ok");
  }

  #[test]
  fn upstream_status_full_never_probed_has_no_age() {
    let full = upstream_status_full(
      health("a", Status::Active),
      Instant::now(),
      "http",
      false,
    );
    assert_eq!(full.last_probe_secs_ago, None);
  }

  #[test]
  fn upstream_status_full_computes_probe_age() {
    let now = Instant::now();
    let mut h = health("a", Status::Active);
    h.last_probe = now.checked_sub(Duration::from_secs(5));
    let full = upstream_status_full(h, now, "http", false);
    assert_eq!(full.last_probe_secs_ago, Some(5));
  }

  const TEST_HASH: &str = "0123456789abcdfghijklmnpqrsvwxyz";

  async fn encode<W: AsyncWrite + Unpin>(
    mut enc: W,
    input: &[u8],
  ) -> TestResult<W> {
    enc.write_all(input).await?;
    enc.shutdown().await?;
    Ok(enc)
  }

  async fn spawn_router(router: AxumRouter) -> TestResult<String> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    tokio::spawn(async move {
      let _ = axum::serve(listener, router).await;
    });
    Ok(format!("http://{addr}"))
  }

  fn sample_narinfo(
    url: &str,
    compression: &str,
    nar_size: usize,
    file_size: usize,
  ) -> String {
    let file_hash = if compression == "none" {
      "sha256:narhash"
    } else {
      "sha256:filehash"
    };
    format!(
      "StorePath: /nix/store/{TEST_HASH}-hello\nURL: {url}\nCompression: \
       {compression}\nFileHash: {file_hash}\nFileSize: {file_size}\nNarHash: \
       sha256:narhash\nNarSize: {nar_size}\nReferences: \n"
    )
  }

  async fn spawn_mock_upstream(
    path: &'static str,
    compression: &str,
    nar_size: usize,
    body: Vec<u8>,
    forbid_range: bool,
    hits: Option<Arc<AtomicUsize>>,
  ) -> TestResult<String> {
    let info = sample_narinfo(
      path.trim_start_matches('/'),
      compression,
      nar_size,
      body.len(),
    );
    let nar = move |headers: HeaderMap| {
      let (body, hits) = (body.clone(), hits.clone());
      async move {
        if let Some(hits) = hits {
          hits.fetch_add(1, Ordering::Relaxed);
        }
        if forbid_range && headers.contains_key("range") {
          return StatusCode::BAD_REQUEST.into_response();
        }
        (
          StatusCode::OK,
          [("content-type", "application/x-nix-nar")],
          body,
        )
          .into_response()
      }
    };
    spawn_router(
      AxumRouter::new()
        .route(
          &format!("/{TEST_HASH}.narinfo"),
          get(move || {
            async move {
              (
                StatusCode::OK,
                [("content-type", "text/x-nix-narinfo")],
                info,
              )
            }
          }),
        )
        .route(path, get(nar).head(|| async { StatusCode::OK })),
    )
    .await
  }

  fn upstream(url: String, priority: i32) -> UpstreamConfig {
    UpstreamConfig {
      url,
      priority,
      ..Default::default()
    }
  }

  async fn spawn_test_server(
    upstreams: Vec<UpstreamConfig>,
    fallback_cache: Option<UpstreamConfig>,
  ) -> TestResult<(String, Db)> {
    let db = Db::open(":memory:", 1000, Duration::from_secs(5)).await?;
    let backends = Upstreams::new()?;
    for u in upstreams.iter().chain(fallback_cache.iter()) {
      backends.register(u);
    }
    let prober = Prober::new(0.3, backends.clone());
    prober.init_upstreams(&upstreams).await;
    let router = Router::new(
      db.clone(),
      prober.clone(),
      backends.clone(),
      Duration::from_hours(1),
      Duration::from_secs(5),
      Duration::from_mins(10),
      RouterTuning {
        max_concurrent_races:      4,
        per_upstream_max_inflight: 2,
        in_memory_negative_ttl:    Duration::from_mins(5),
        upstream_cooldown:         Duration::from_secs(30),
      },
    );
    let server = app(router, prober, db.clone(), backends, AppConfig {
      upstreams,
      fallback_cache,
      nar_hedging: NarHedgingConfig::default(),
      cache_priority: 20,
      want_mass_query: true,
      read_timeout: Duration::from_secs(5),
      write_timeout: Duration::from_secs(5),
    });
    Ok((spawn_router(server).await?, db))
  }

  fn route_entry(
    upstream_url: String,
    upstream_nar_url: &str,
    compression: &str,
    nar_size: usize,
    file_size: usize,
  ) -> RouteEntry {
    let now = Timestamp::now();
    RouteEntry {
      store_path: TEST_HASH.to_string(),
      upstream_url,
      latency_ms: 1.0,
      latency_ema: 1.0,
      last_verified: now,
      query_count: 1,
      failure_count: 0,
      ttl: now + SignedDuration::from_hours(1),
      nar_hash: "sha256:narhash".to_string(),
      nar_size: nar_size as u64,
      nar_url: format!("nar/{TEST_HASH}.nar"),
      upstream_nar_url: upstream_nar_url.to_string(),
      narinfo_bytes: Some(
        sample_narinfo(
          upstream_nar_url.trim_start_matches('/'),
          compression,
          nar_size,
          file_size,
        )
        .into_bytes(),
      ),
    }
  }

  #[tokio::test]
  async fn nar_uncompressed_miss_decompresses_zstd_and_rejects_mismatch()
  -> TestResult<()> {
    let payload = b"nix-archive-header-and-payload-bytes-0123456789";
    let (a, b) = payload.split_at(payload.len() / 2);
    let mut compressed =
      encode(ZstdEncoder::new(Vec::new()), a).await?.into_inner();
    compressed.extend_from_slice(
      &encode(ZstdEncoder::new(Vec::new()), b).await?.into_inner(),
    );
    let up = spawn_mock_upstream(
      "/nar/blob.nar.zst",
      "zstd",
      payload.len(),
      compressed,
      false,
      None,
    )
    .await?;
    let (server, _db) = spawn_test_server(vec![upstream(up, 10)], None).await?;

    let client = Client::new();
    let len = payload.len().to_string();
    let head = client
      .head(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(head.status(), StatusCode::OK);
    assert_eq!(head.headers()["content-length"], len.as_str());

    let resp = client
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["content-type"], "application/x-nix-nar");
    assert_eq!(resp.headers()["content-length"], len.as_str());
    assert_eq!(resp.bytes().await?.as_ref(), payload);

    let wrong = client
      .get(format!("{server}/nar/{TEST_HASH}.nar.xz"))
      .send()
      .await?;
    assert_eq!(wrong.status(), StatusCode::NOT_FOUND);
    Ok(())
  }

  #[tokio::test]
  async fn nar_uncompressed_stale_route_falls_back_to_xz_without_range()
  -> TestResult<()> {
    let payload = b"uncompressed-nar-body-for-stale-route-test";
    let compressed = encode(XzEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let dead = spawn_router(AxumRouter::new()).await?;
    let xz = spawn_mock_upstream(
      "/nar/blob.nar.xz",
      "xz",
      payload.len(),
      compressed,
      true,
      None,
    )
    .await?;
    let (server, db) = spawn_test_server(
      vec![upstream(dead.clone(), 1), UpstreamConfig {
        allow_hedging: false,
        ..upstream(xz, 10)
      }],
      None,
    )
    .await?;

    db.set_route(&route_entry(
      dead,
      "/nar/old.nar",
      "none",
      payload.len(),
      payload.len(),
    ))
    .await?;

    let resp = Client::new()
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .header("range", "bytes=0-10")
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await?.as_ref(), payload);
    Ok(())
  }

  #[tokio::test]
  async fn nar_uncompressed_prefers_direct_and_decompresses_fallback()
  -> TestResult<()> {
    let payload = b"direct-beats-decompression";
    let zstd = encode(ZstdEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let zstd_hits = Arc::new(AtomicUsize::new(0));
    let zstd_up = spawn_mock_upstream(
      "/nar/blob.nar.zst",
      "zstd",
      payload.len(),
      zstd,
      false,
      Some(Arc::clone(&zstd_hits)),
    )
    .await?;
    let direct_up = spawn_mock_upstream(
      "/nar/direct.nar",
      "none",
      payload.len(),
      payload.to_vec(),
      false,
      None,
    )
    .await?;
    let (server, _db) = spawn_test_server(
      vec![upstream(zstd_up, 1), upstream(direct_up, 10)],
      None,
    )
    .await?;
    let resp = Client::new()
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await?.as_ref(), payload);
    assert_eq!(zstd_hits.load(Ordering::Relaxed), 0);

    let gzip = encode(GzipEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let fallback = spawn_mock_upstream(
      "/nar/blob.nar.gz",
      "gzip",
      payload.len(),
      gzip,
      false,
      None,
    )
    .await?;
    let (server, _db) =
      spawn_test_server(Vec::new(), Some(upstream(fallback, 100))).await?;
    let resp = Client::new()
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-ncro-route"], "fallback");
    assert_eq!(resp.bytes().await?.as_ref(), payload);
    Ok(())
  }

  /// Attic publishes `nar/<store-hash>.nar` for every compression.
  const ATTIC_NAR: &str = "/nar/0123456789abcdfghijklmnpqrsvwxyz.nar";

  async fn spawn_attic(payload: &[u8]) -> TestResult<(String, Vec<u8>)> {
    let zstd = encode(ZstdEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let url = spawn_mock_upstream(
      ATTIC_NAR,
      "zstd",
      payload.len(),
      zstd.clone(),
      false,
      None,
    )
    .await?;
    Ok((url, zstd))
  }

  #[tokio::test]
  async fn unrouted_compressed_nar_named_nar_is_never_decompressed()
  -> TestResult<()> {
    let (attic, zstd) = spawn_attic(b"attic-nar").await?;

    let (server, _db) =
      spawn_test_server(Vec::new(), Some(upstream(attic.clone(), 100))).await?;
    let resp = Client::new()
      .get(format!("{server}{ATTIC_NAR}"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await?, zstd);

    let (server, _db) =
      spawn_test_server(vec![upstream(attic, 10)], None).await?;
    let resp = Client::new()
      .get(format!("{server}{ATTIC_NAR}"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    Ok(())
  }

  #[tokio::test]
  async fn routed_narinfo_decides_whether_a_nar_is_decompressed()
  -> TestResult<()> {
    let payload = b"attic-nar";
    let (attic, zstd) = spawn_attic(payload).await?;
    let dead = spawn_router(AxumRouter::new()).await?;
    let as_upstream = (
      vec![upstream(dead.clone(), 1), upstream(attic.clone(), 10)],
      None,
    );
    let as_fallback =
      (vec![upstream(dead.clone(), 1)], Some(upstream(attic, 100)));

    for (upstreams, fallback) in [as_upstream, as_fallback] {
      let (server, db) = spawn_test_server(upstreams, fallback).await?;
      for (compression, body) in [("zstd", &zstd[..]), ("none", &payload[..])] {
        db.set_route(&route_entry(
          dead.clone(),
          ATTIC_NAR,
          compression,
          payload.len(),
          body.len(),
        ))
        .await?;
        let resp = Client::new()
          .get(format!("{server}{ATTIC_NAR}"))
          .send()
          .await?;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.bytes().await?, body);
      }
    }
    Ok(())
  }

  #[tokio::test]
  async fn moved_uncompressed_nar_is_retried_at_its_new_url() -> TestResult<()>
  {
    let payload = b"moved-nar";
    let source = spawn_mock_upstream(
      "/nar/new.nar",
      "none",
      payload.len(),
      payload.to_vec(),
      false,
      None,
    )
    .await?;
    let (server, db) =
      spawn_test_server(vec![upstream(source.clone(), 10)], None).await?;
    db.set_route(&route_entry(
      source,
      "/nar/old.nar",
      "none",
      payload.len(),
      payload.len(),
    ))
    .await?;

    let resp = Client::new()
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await?.as_ref(), payload);
    Ok(())
  }

  #[tokio::test]
  async fn unrouted_attic_blocks_decompression_from_competing_upstreams()
  -> TestResult<()> {
    let payload = b"attic-competing-nar";
    let (attic, zstd) = spawn_attic(payload).await?;
    let xz = encode(XzEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let normal_xz = spawn_mock_upstream(
      "/nar/blob.nar.xz",
      "xz",
      payload.len(),
      xz,
      false,
      None,
    )
    .await?;

    // Attic fallback + normal .xz upstream: serve Attic zstd passthrough.
    let (server, _db) = spawn_test_server(
      vec![upstream(normal_xz.clone(), 10)],
      Some(upstream(attic.clone(), 100)),
    )
    .await?;
    let resp = Client::new()
      .get(format!("{server}{ATTIC_NAR}"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers()["x-ncro-route"], "fallback");
    assert_eq!(resp.bytes().await?, zstd);

    // Competing normal Attic + normal .xz upstream: refuse to guess.
    let (server, _db) = spawn_test_server(
      vec![upstream(normal_xz.clone(), 1), upstream(attic.clone(), 10)],
      None,
    )
    .await?;
    let resp = Client::new()
      .get(format!("{server}{ATTIC_NAR}"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);

    // Normal Attic upstream + .xz fallback: do not decompress fallback either.
    let (server, _db) = spawn_test_server(
      vec![upstream(attic, 10)],
      Some(upstream(normal_xz, 100)),
    )
    .await?;
    let resp = Client::new()
      .get(format!("{server}{ATTIC_NAR}"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    Ok(())
  }

  #[tokio::test]
  async fn failed_routed_uncompressed_nar_fetches_candidate_narinfo_once()
  -> TestResult<()> {
    let payload = b"single-narinfo-lookup";
    let zstd = encode(ZstdEncoder::new(Vec::new()), payload)
      .await?
      .into_inner();
    let narinfo_hits = Arc::new(AtomicUsize::new(0));
    let info =
      sample_narinfo("nar/blob.nar.zst", "zstd", payload.len(), zstd.len());
    let hits = Arc::clone(&narinfo_hits);
    let zstd_up = spawn_router(
      AxumRouter::new()
        .route(
          &format!("/{TEST_HASH}.narinfo"),
          get(move || {
            let (hits, info) = (Arc::clone(&hits), info.clone());
            async move {
              hits.fetch_add(1, Ordering::Relaxed);
              (
                StatusCode::OK,
                [("content-type", "text/x-nix-narinfo")],
                info,
              )
            }
          }),
        )
        .route(
          "/nar/blob.nar.zst",
          get(move || {
            let body = zstd.clone();
            async move {
              (
                StatusCode::OK,
                [("content-type", "application/x-nix-nar")],
                body,
              )
            }
          }),
        ),
    )
    .await?;
    let dead = spawn_router(AxumRouter::new()).await?;
    let (server, db) = spawn_test_server(
      vec![upstream(dead.clone(), 1), upstream(zstd_up, 10)],
      None,
    )
    .await?;
    db.set_route(&route_entry(
      dead,
      "/nar/old.nar",
      "none",
      payload.len(),
      payload.len(),
    ))
    .await?;

    let resp = Client::new()
      .get(format!("{server}/nar/{TEST_HASH}.nar"))
      .send()
      .await?;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.bytes().await?.as_ref(), payload);
    assert_eq!(narinfo_hits.load(Ordering::Relaxed), 1);
    Ok(())
  }
}

#[cfg(test)]
mod status_tests {
  #![expect(clippy::unwrap_used, reason = "Fine in tests")]
  use std::{future::pending, net::SocketAddr, time::Duration};

  use ncro_config::{
    HumanDuration,
    NarHedgingConfig,
    OnUnavailable,
    UpstreamConfig,
  };
  use ncro_db::Db;
  use ncro_health::Prober;
  use ncro_router::{Router, RouterTuning};
  use ncro_upstream::Upstreams;
  use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
  };

  use super::{AppConfig, app};

  const HASH: &str = "59nl38lak0j0psf74xkvhqak61lisj0m";
  const REALISATION: &str = "/realisations/sha256:abc!out.doi";

  enum Reply {
    Answer(u16, String),
    /// Accepts the request and never answers, like an unroutable host.
    Hang,
  }

  fn narinfo() -> String {
    format!(
      "StorePath: /nix/store/{HASH}-hello\nURL: nar/{HASH}.nar\nCompression: \
       none\nNarHash: sha256:abc\nNarSize: 1\nReferences: \n"
    )
  }

  fn missing(_: &str) -> Reply {
    Reply::Answer(404, String::new())
  }

  fn hang(_: &str) -> Reply {
    Reply::Hang
  }

  fn failing(_: &str) -> Reply {
    Reply::Answer(500, String::new())
  }

  fn has_narinfo(line: &str) -> Reply {
    if line.contains(".narinfo ") {
      Reply::Answer(200, narinfo())
    } else {
      Reply::Answer(404, String::new())
    }
  }

  fn nar_fails(line: &str) -> Reply {
    if line.contains(".nar ") {
      Reply::Answer(500, String::new())
    } else {
      has_narinfo(line)
    }
  }

  fn zstd_nar_fails(line: &str) -> Reply {
    if line.contains(".narinfo ") {
      let narinfo = narinfo()
        .replace(".nar\n", ".nar.zst\n")
        .replace("Compression: none", "Compression: zstd");
      Reply::Answer(200, narinfo)
    } else {
      Reply::Answer(500, String::new())
    }
  }

  /// Serves each request line with `reply`.
  async fn spawn_upstream(reply: fn(&str) -> Reply) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
      loop {
        let Ok((mut stream, _)) = listener.accept().await else {
          return;
        };
        tokio::spawn(async move {
          let mut buf = [0_u8; 2048];
          let Ok(n @ 1..) = stream.read(&mut buf).await else {
            return;
          };
          let request = String::from_utf8_lossy(&buf[..n]).into_owned();
          let line = request.lines().next().unwrap_or_default().to_string();
          let Reply::Answer(status, body) = reply(&line) else {
            pending::<()>().await;
            return;
          };
          let body = if line.starts_with("HEAD ") { "" } else { &body };
          let response = format!(
            "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: \
             {}\r\n\r\n{body}",
            body.len()
          );
          let _ = stream.write_all(response.as_bytes()).await;
        });
      }
    });
    url
  }

  fn upstream(url: &str) -> UpstreamConfig {
    UpstreamConfig {
      url: url.to_string(),
      narinfo_timeout: Some(HumanDuration(Duration::from_millis(300))),
      ..Default::default()
    }
  }

  fn required(url: &str) -> UpstreamConfig {
    UpstreamConfig {
      on_unavailable: OnUnavailable::Fail,
      ..upstream(url)
    }
  }

  struct Ncro {
    addr:   SocketAddr,
    prober: Prober,
  }

  impl Ncro {
    async fn start(
      upstreams: Vec<UpstreamConfig>,
      fallback: Option<UpstreamConfig>,
    ) -> Self {
      let db = Db::open(":memory:", 100, Duration::from_secs(1))
        .await
        .unwrap();
      let backends = Upstreams::new().unwrap();
      for upstream in upstreams.iter().chain(&fallback) {
        backends.register(upstream);
      }
      let prober = Prober::new(0.3, backends.clone());
      prober.init_upstreams(&upstreams).await;
      let router = Router::new(
        db.clone(),
        prober.clone(),
        backends.clone(),
        Duration::from_hours(1),
        Duration::from_millis(500),
        Duration::from_mins(10),
        RouterTuning {
          max_concurrent_races:      4,
          per_upstream_max_inflight: 2,
          in_memory_negative_ttl:    Duration::from_secs(5),
          upstream_cooldown:         Duration::from_mins(1),
        },
      );
      for upstream in fallback.iter().chain(&upstreams) {
        router.register_upstream(upstream).await.unwrap();
      }
      let app = app(router, prober.clone(), db, backends, AppConfig {
        upstreams,
        fallback_cache: fallback,
        nar_hedging: NarHedgingConfig::default(),
        cache_priority: 30,
        want_mass_query: false,
        read_timeout: Duration::from_millis(500),
        write_timeout: Duration::from_secs(5),
      });
      let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
      let addr = listener.local_addr().unwrap();
      tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
      Self { addr, prober }
    }

    async fn get(&self, path: &str) -> (u16, String) {
      let mut stream = TcpStream::connect(self.addr).await.unwrap();
      let request = format!(
        "GET {path} HTTP/1.1\r\nHost: ncro\r\nConnection: close\r\n\r\n"
      );
      stream.write_all(request.as_bytes()).await.unwrap();
      let mut response = String::new();
      stream.read_to_string(&mut response).await.unwrap();
      let status = response[9..12].parse().unwrap();
      let body = response
        .split_once("\r\n\r\n")
        .map_or("", |(_, body)| body)
        .to_string();
      (status, body)
    }

    /// The NAR status for `HASH`, fetched through the URL ncro's narinfo gives.
    async fn nar_status(&self) -> u16 {
      let (status, narinfo) = self.get(&format!("/{HASH}.narinfo")).await;
      assert_eq!(status, 200);
      let url = narinfo
        .lines()
        .find_map(|line| line.strip_prefix("URL: "))
        .unwrap();
      self.get(&format!("/{url}")).await.0
    }
  }

  #[tokio::test]
  async fn narinfo_miss_skips_a_failing_upstream_by_default() {
    let missing = spawn_upstream(missing).await;
    let optional = spawn_upstream(failing).await;
    let ncro =
      Ncro::start(vec![upstream(&missing), upstream(&optional)], None).await;

    assert_eq!(ncro.get(&format!("/{HASH}.narinfo")).await.0, 404);
  }

  #[tokio::test]
  async fn narinfo_miss_is_unavailable_while_a_required_upstream_is_down() {
    let missing = spawn_upstream(missing).await;
    let down = spawn_upstream(has_narinfo).await;
    let ncro =
      Ncro::start(vec![upstream(&missing), required(&down)], None).await;
    for _ in 0..10 {
      ncro.prober.record_failure(&down).await;
    }

    assert_eq!(ncro.get(&format!("/{HASH}.narinfo")).await.0, 502);
  }

  #[tokio::test]
  async fn fallback_miss_is_not_final_while_an_upstream_is_unanswered() {
    let dead = spawn_upstream(hang).await;
    let fallback = spawn_upstream(missing).await;
    let ncro =
      Ncro::start(vec![required(&dead)], Some(upstream(&fallback))).await;

    assert_eq!(ncro.get(&format!("/{HASH}.narinfo")).await.0, 502);
  }

  #[tokio::test]
  async fn fallback_serves_narinfo_while_upstreams_are_unanswered() {
    let dead = spawn_upstream(hang).await;
    let fallback = spawn_upstream(has_narinfo).await;
    let ncro =
      Ncro::start(vec![required(&dead)], Some(upstream(&fallback))).await;

    assert_eq!(ncro.get(&format!("/{HASH}.narinfo")).await.0, 200);
  }

  #[tokio::test]
  async fn nar_that_failed_to_download_is_unavailable() {
    let source = spawn_upstream(nar_fails).await;
    let ncro = Ncro::start(vec![upstream(&source)], None).await;

    assert_eq!(ncro.nar_status().await, 502);
  }

  #[tokio::test]
  async fn nar_missing_everywhere_is_not_found() {
    let source = spawn_upstream(has_narinfo).await;
    let ncro = Ncro::start(vec![upstream(&source)], None).await;

    assert_eq!(ncro.nar_status().await, 404);
  }

  #[tokio::test]
  async fn unrouted_nar_is_unavailable_when_upstream_is_down_or_failing() {
    let failing_source = spawn_upstream(failing).await;
    let ncro = Ncro::start(vec![required(&failing_source)], None).await;
    assert_eq!(ncro.get(&format!("/nar/{HASH}.nar.xz")).await.0, 502);

    let down = spawn_upstream(has_narinfo).await;
    let ncro = Ncro::start(vec![required(&down)], None).await;
    for _ in 0..10 {
      ncro.prober.record_failure(&down).await;
    }
    assert_eq!(ncro.get(&format!("/nar/{HASH}.nar.xz")).await.0, 502);
  }

  #[tokio::test]
  async fn nar_is_unavailable_when_decompression_source_or_fallback_fails() {
    let missing = spawn_upstream(missing).await;
    let failing = spawn_upstream(failing).await;
    let zstd = spawn_upstream(zstd_nar_fails).await;
    let nar = format!("/nar/{HASH}.nar");

    let ncro =
      Ncro::start(vec![upstream(&zstd)], Some(upstream(&missing))).await;
    assert_eq!(ncro.get(&nar).await.0, 502);

    let ncro =
      Ncro::start(vec![upstream(&missing)], Some(upstream(&failing))).await;
    assert_eq!(ncro.get(&nar).await.0, 502);
  }

  #[tokio::test]
  async fn realisation_an_upstream_failed_to_answer_is_unavailable() {
    let missing = spawn_upstream(missing).await;
    let failing = spawn_upstream(failing).await;
    let ncro =
      Ncro::start(vec![upstream(&missing), required(&failing)], None).await;

    assert_eq!(ncro.get(REALISATION).await.0, 502);
  }

  #[tokio::test]
  async fn realisation_missing_everywhere_is_not_found() {
    let missing = spawn_upstream(missing).await;
    let ncro = Ncro::start(vec![upstream(&missing)], None).await;

    assert_eq!(ncro.get(REALISATION).await.0, 404);
  }

  #[tokio::test]
  async fn realisation_skips_a_failing_upstream_by_default() {
    let missing = spawn_upstream(missing).await;
    let optional = spawn_upstream(failing).await;
    let ncro =
      Ncro::start(vec![upstream(&missing), upstream(&optional)], None).await;

    assert_eq!(ncro.get(REALISATION).await.0, 404);
  }
}
