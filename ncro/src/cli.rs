use std::{
  collections::HashMap,
  env,
  ffi::OsString,
  io::{self, Write as _},
  mem,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener},
  os::unix::{ffi::OsStringExt, io::FromRawFd, net::UnixDatagram},
  path::{Path, PathBuf},
  process,
  time::Duration,
};

use data_encoding::HEXLOWER;
use flub::Error;
use misstep::{OptionExt, Report, ResultExt, bail};
use ncro_config::{Config, ListenAddr, LogFormat};
use ncro_db::{Db, HealthRow};
use ncro_discovery::Discovery;
use ncro_health::Prober;
use ncro_narinfo::is_store_hash;
use ncro_router::{Router, RouterTuning};
use ncro_upstream::Upstreams;
use pound::Parse;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{
  net::TcpListener,
  signal,
  sync::{mpsc, watch},
  task::JoinSet,
  time,
};
use tracing::subscriber::set_default;
use tracing_subscriber::{
  filter::{LevelFilter, Targets},
  fmt,
  prelude::*,
};

use crate::warn_buffer::BufferLayer;

/// Returns the number of socket-activation fds passed by systemd, or `None`
/// if socket activation is not in use.
fn parse_listen_fds(val: Option<&str>) -> Option<u32> {
  let n: u32 = val?.parse().ok()?;
  if n >= 1 { Some(n) } else { None }
}

/// Attempts to inherit the pre-bound TCP sockets systemd passes from fd 3 on.
/// Returns `None` when `LISTEN_FDS` is absent or zero, or when `LISTEN_PID`
/// does not match this process (guards against inheriting stale env vars).
fn inherited_listeners() -> Option<Vec<StdTcpListener>> {
  let count = parse_listen_fds(env::var("LISTEN_FDS").ok().as_deref())?;
  // Confirm the fds are intended for this process, as required by the
  // sd_listen_fds(3) protocol.
  let our_pid = process::id().to_string();
  if env::var("LISTEN_PID").ok().as_deref() != Some(our_pid.as_str()) {
    return None;
  }
  let count = i32::try_from(count).ok()?;
  (3..3 + count)
    .map(|fd| {
      // SAFETY: systemd passes LISTEN_FDS pre-bound TCP sockets starting at
      // fd 3 (SD_LISTEN_FDS_START). They are valid for the lifetime of this
      // process and not owned by anyone else when LISTEN_PID matches.
      let listener = unsafe { StdTcpListener::from_raw_fd(fd) };
      listener.set_nonblocking(true).ok()?;
      Some(listener)
    })
    .collect()
}

/// Binds `listen`, or adopts the sockets systemd passed in.
async fn bind_listeners(
  listen: Option<ListenAddr>,
) -> misstep::Result<Vec<TcpListener>> {
  if let Some(inherited) = inherited_listeners() {
    tracing::info!(
      count = inherited.len(),
      "socket activation: using inherited listeners"
    );
    return inherited
      .into_iter()
      .map(TcpListener::from_std)
      .collect::<io::Result<_>>()
      .context("adopt systemd sockets")
      .erase();
  }
  let Some(listen) = listen else {
    bail!("server.listen is empty and systemd passed no sockets");
  };
  match listen {
    ListenAddr::Socket(addr) => Ok(vec![bind(addr).await?]),
    ListenAddr::Localhost(port) => {
      let mut listeners =
        vec![bind(SocketAddr::from((Ipv4Addr::LOCALHOST, port))).await?];
      match bind(SocketAddr::from((Ipv6Addr::LOCALHOST, port))).await {
        Ok(listener) => listeners.push(listener),
        Err(err) if err.source.kind() == io::ErrorKind::AddrInUse => {
          return Err(err.into());
        },
        Err(err) => {
          tracing::warn!(error = %err, "IPv6 loopback unavailable, listening on 127.0.0.1 only");
        },
      }
      Ok(listeners)
    },
    ListenAddr::Any(port) => {
      match bind_dual_stack(port) {
        Ok(listener) => Ok(vec![listener]),
        Err(err) if err.source.kind() == io::ErrorKind::AddrInUse => {
          Err(err.into())
        },
        Err(err) => {
          tracing::warn!(error = %Report::new(err), "IPv6 unavailable, listening on 0.0.0.0 only");
          Ok(vec![
            bind(SocketAddr::from((Ipv4Addr::UNSPECIFIED, port))).await?,
          ])
        },
      }
    },
  }
}

#[derive(Debug, Error)]
#[error("bind {addr}")]
struct BindError {
  addr:   SocketAddr,
  source: io::Error,
}

async fn bind(addr: SocketAddr) -> Result<TcpListener, BindError> {
  TcpListener::bind(addr)
    .await
    .map_err(|source| BindError { addr, source })
}

/// Binds `[::]:port` with `IPV6_V6ONLY` off, so one socket takes IPv4 too.
fn bind_dual_stack(port: u16) -> Result<TcpListener, BindError> {
  let addr = SocketAddr::from((Ipv6Addr::UNSPECIFIED, port));
  let listen = || -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::IPV6, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_only_v6(false)?;
    socket.set_reuse_address(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&addr.into())?;
    socket.listen(1024)?;
    TcpListener::from_std(socket.into())
  };
  listen().map_err(|source| BindError { addr, source })
}

/// Sends `READY=1` to the systemd notification socket if `$NOTIFY_SOCKET` is
/// set. Logs a warning on error but does not abort startup.
fn sd_notify_ready() {
  let Ok(socket_path) = env::var("NOTIFY_SOCKET") else {
    return;
  };
  let sock = match UnixDatagram::unbound() {
    Ok(s) => s,
    Err(e) => {
      tracing::warn!("sd_notify: failed to create socket: {e}");
      return;
    },
  };
  // NOTIFY_SOCKET may use abstract socket syntax ('@' prefix), which maps
  // to a null-byte prefix in the sockaddr_un.
  let result = socket_path.strip_prefix('@').map_or_else(
    || sock.send_to(b"READY=1\n", &socket_path),
    |name| {
      let mut bytes = vec![0u8];
      bytes.extend_from_slice(name.as_bytes());
      sock.send_to(b"READY=1\n", Path::new(&OsString::from_vec(bytes)))
    },
  );
  if let Err(e) = result {
    tracing::warn!("sd_notify failed: {e}");
  }
}

#[derive(Debug, Parse)]
#[pound(name = "ncro")]
/// Nix Cache Route Optimizer
pub struct Args {
  /// Path to the configuration file.
  #[pound(short, long, env = "NCRO_CONFIG", value_name = "PATH")]
  pub config: Option<PathBuf>,

  /// Create or read a mesh private key and print its public key.
  #[pound(
    long,
    exclusive,
    value_name = "PATH",
    validate = |path: &PathBuf| if path.as_os_str().is_empty() {
      Err("path is empty")
    } else {
      Ok(())
    }
  )]
  pub generate_mesh_key: Option<PathBuf>,

  /// Validate the config file and exit.
  #[pound(long, requires = config)]
  pub check: bool,

  /// Tell mesh peers that the store paths were just built, then exit.
  #[pound(long, requires = config)]
  pub announce_built: bool,

  /// Store paths for `--announce-built`, such as Nix's `$OUT_PATHS`.
  pub store_paths: Vec<PathBuf>,
}

enum Command {
  Serve {
    config: Option<PathBuf>,
  },
  Check {
    config: PathBuf,
  },
  GenerateMeshKey {
    path: PathBuf,
  },
  AnnounceBuilt {
    config:      PathBuf,
    store_paths: Vec<PathBuf>,
  },
}

impl TryFrom<Args> for Command {
  type Error = Report;

  fn try_from(args: Args) -> Result<Self, Self::Error> {
    let config = args.config.filter(|path| !path.as_os_str().is_empty());

    if let Some(path) = args.generate_mesh_key {
      return Ok(Self::GenerateMeshKey { path });
    }

    if args.check {
      let config = config.context("--check requires --config")?;
      return Ok(Self::Check { config });
    }

    if args.announce_built {
      let config = config.context("--announce-built requires --config")?;
      return Ok(Self::AnnounceBuilt {
        config,
        store_paths: args.store_paths,
      });
    }

    if !args.store_paths.is_empty() {
      bail!("store paths are only accepted with --announce-built");
    }

    Ok(Self::Serve { config })
  }
}

#[tokio::main]
pub async fn run() -> misstep::Result<()> {
  match Command::try_from(Args::parse())? {
    Command::Serve { config } => serve(config.as_deref()).await,
    Command::Check { config } => {
      Config::check(&config)?;
      Ok(())
    },
    Command::GenerateMeshKey { path } => {
      let node = ncro_mesh::Node::new(&path).await?;
      writeln!(
        io::stdout().lock(),
        "{}",
        HEXLOWER.encode(&node.public_key())
      )?;
      Ok(())
    },
    Command::AnnounceBuilt {
      config,
      store_paths,
    } => announce_built(&config, &store_paths).await,
  }
}

async fn announce_built(
  config: &Path,
  store_paths: &[PathBuf],
) -> misstep::Result<()> {
  let cfg = Config::load(Some(config))?;
  cfg.validate()?;
  if !cfg.mesh.enabled {
    bail!("--announce-built requires mesh.enabled");
  }
  if cfg.mesh.private_key_path.is_empty() {
    bail!("--announce-built requires a persistent mesh.private_key");
  }

  let store_hashes = store_paths
    .iter()
    .map(|path| {
      path
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.split_once('-'))
        .map(|(hash, _)| hash)
        .filter(|hash| is_store_hash(hash))
        .map(str::to_owned)
        .with_context(|| format!("{} is not a store path", path.display()))
    })
    .collect::<misstep::Result<Vec<_>>>()?;
  let node =
    ncro_mesh::Node::load(Path::new(&cfg.mesh.private_key_path)).await?;

  let mut failed = 0;
  for peer in &cfg.mesh.peers {
    if let Err(err) =
      ncro_mesh::announce_built(&peer.addr, &node, &store_hashes).await
    {
      writeln!(io::stderr().lock(), "{:?}", Report::new(err))?;
      failed += 1;
    }
  }
  if failed > 0 {
    bail!("{failed} of {} peers unreachable", cfg.mesh.peers.len());
  }
  Ok(())
}

async fn serve(config: Option<&Path>) -> misstep::Result<()> {
  // Config loading happens before we know the configured log level/format, so
  // buffer any diagnostics it emits and replay them once logging is set up.
  let buffer = BufferLayer::default();
  let cfg = {
    let subscriber = tracing_subscriber::registry().with(buffer.clone());
    let _guard = set_default(subscriber);
    let cfg = Config::load(config)?;
    cfg.validate()?;
    cfg
  };

  init_logging(
    &cfg.logging.level,
    cfg.logging.format,
    cfg.logging.timestamps,
  );
  buffer.replay();

  let _ = ncro_metrics::get();

  let db = Db::open(
    &cfg.cache.db_path,
    cfg.cache.max_entries,
    cfg.cache.slow_statement_threshold.0,
  )
  .await?;
  let upstreams = Upstreams::new()?;
  for upstream in &cfg.upstreams {
    upstreams.register(upstream);
  }
  if cfg.fallback_cache.enabled {
    upstreams.register(&cfg.fallback_cache.upstream);
  }

  let prober = Prober::new(cfg.cache.latency_alpha, upstreams.clone());
  prober.init_upstreams(&cfg.upstreams).await;
  for row in db.load_all_health().await.unwrap_or_default() {
    prober
      .seed(
        &row.url,
        row.ema_latency,
        row.consecutive_fails,
        row.total_queries,
      )
      .await;
  }
  let (health_tx, mut health_rx) = mpsc::unbounded_channel();
  prober
    .set_health_persistence(move |url, ema, fails, queries| {
      let _ = health_tx.send(HealthRow {
        url,
        ema_latency: ema,
        consecutive_fails: i64::from(fails),
        total_queries: i64::try_from(queries).unwrap_or(i64::MAX),
      });
    })
    .await;
  for upstream in &cfg.upstreams {
    let prober = prober.clone();
    let url = upstream.url.clone();
    tokio::spawn(async move {
      prober.probe_upstream(url).await;
    });
  }

  let router = Router::new(
    db.clone(),
    prober.clone(),
    upstreams.clone(),
    cfg.cache.ttl.0,
    Duration::from_secs(5),
    cfg.cache.negative_ttl.0,
    RouterTuning {
      max_concurrent_races:      cfg.cache.mass_query.max_concurrent_races,
      per_upstream_max_inflight: cfg.cache.mass_query.per_upstream_max_inflight,
      in_memory_negative_ttl:    cfg.cache.mass_query.in_memory_negative_ttl.0,
      upstream_cooldown:         cfg.cache.mass_query.upstream_cooldown.0,
    },
  );

  // Settings are keyed by URL, so when the fallback is also an upstream its
  // upstream settings have to be registered last to win.
  if cfg.fallback_cache.enabled {
    router
      .register_upstream(&cfg.fallback_cache.upstream)
      .await?;
  }
  for upstream in &cfg.upstreams {
    router.register_upstream(upstream).await?;
  }

  let (stop_tx, stop_rx) = watch::channel(false);
  let probe_prober = prober.clone();
  let probe_stop = stop_rx.clone();
  tokio::spawn(async move {
    probe_prober
      .run_probe_loop(Duration::from_secs(30), probe_stop)
      .await;
  });

  let db_for_health = db.clone();
  let mut health_stop = stop_rx.clone();
  let health_worker = tokio::spawn(async move {
    let mut ticker = time::interval(Duration::from_secs(5));
    let mut pending: HashMap<String, HealthRow> = HashMap::new();
    loop {
      tokio::select! {
          _ = health_stop.changed() => {
              while let Ok(row) = health_rx.try_recv() {
                  pending.insert(row.url.clone(), row);
              }
              for _ in 0..3 {
                  if flush_health(&db_for_health, &mut pending).await {
                      return;
                  }
                  time::sleep(Duration::from_secs(1)).await;
              }
              tracing::warn!("dropping {} unsaved health rows at shutdown", pending.len());
              return;
          },
          Some(row) = health_rx.recv() => { pending.insert(row.url.clone(), row); },
          _ = ticker.tick() => { flush_health(&db_for_health, &mut pending).await; },
      }
    }
  });

  let db_for_expiry = db.clone();
  let mut expiry_stop = stop_rx.clone();
  tokio::spawn(async move {
    let mut ticker = time::interval(Duration::from_mins(5));
    loop {
      tokio::select! {
          _ = expiry_stop.changed() => return,
          _ = ticker.tick() => {
              let _ = db_for_expiry.expire_old_routes().await;
              let _ = db_for_expiry.expire_negatives().await;
              if let Ok(count) = db_for_expiry.route_count().await { ncro_metrics::get().route_entries.set(count); }
          }
      }
    }
  });

  #[cfg(target_env = "gnu")]
  {
    let mut trim_stop = stop_rx.clone();
    tokio::spawn(async move {
      let mut ticker = time::interval(Duration::from_mins(1));
      loop {
        tokio::select! {
            _ = trim_stop.changed() => return,
            // SAFETY: malloc_trim only returns free pages to the kernel.
            _ = ticker.tick() => unsafe { libc::malloc_trim(0); },
        }
      }
    });
  }

  if cfg.discovery.enabled {
    let discovery = Discovery::new(cfg.discovery.clone(), prober.clone())?;
    let discovery_stop = stop_rx.clone();
    tokio::spawn(async move {
      let _ = discovery.run(discovery_stop).await;
    });
  }

  if cfg.mesh.enabled {
    let node =
      ncro_mesh::Node::new(Path::new(&cfg.mesh.private_key_path)).await?;
    tracing::info!(
      node_id = node.id(),
      public_key = HEXLOWER.encode(&node.public_key()),
      "mesh node identity"
    );
    let allowed = cfg
      .mesh
      .peers
      .iter()
      .map(|p| p.public_key.into())
      .collect::<Vec<[u8; 32]>>();
    ncro_mesh::listen_and_serve(
      &cfg.mesh.bind_addr,
      db.clone(),
      router.clone(),
      allowed,
      stop_rx.clone(),
    )
    .await?;
    let peers = cfg
      .mesh
      .peers
      .iter()
      .map(|p| p.addr.clone())
      .collect::<Vec<_>>();
    tokio::spawn(ncro_mesh::run_gossip_loop(
      node,
      db.clone(),
      peers,
      cfg.mesh.gossip_interval.0,
      stop_rx.clone(),
    ));
  }

  let app =
    ncro_server::app(router, prober, db, upstreams, ncro_server::AppConfig {
      upstreams:       cfg.upstreams.clone(),
      fallback_cache:  cfg
        .fallback_cache
        .enabled
        .then_some(cfg.fallback_cache.upstream.clone()),
      nar_hedging:     cfg.cache.nar_hedging.clone(),
      cache_priority:  cfg.server.cache_priority,
      want_mass_query: cfg.server.want_mass_query,
      read_timeout:    cfg.server.read_timeout.0,
      write_timeout:   cfg.server.write_timeout.0,
    });
  let listeners = bind_listeners(cfg.server.listen).await?;
  tracing::info!(
    addrs = ?listeners
      .iter()
      .filter_map(|listener| listener.local_addr().ok())
      .collect::<Vec<_>>(),
    upstreams = cfg.upstreams.len(),
    version = env!("CARGO_PKG_VERSION"),
    "ncro listening"
  );
  sd_notify_ready();
  let mut servers = JoinSet::new();
  for listener in listeners {
    let server = axum::serve(listener, app.clone())
      .with_graceful_shutdown(async move {
        let _ = signal::ctrl_c().await;
      })
      .into_future();
    servers.spawn(server);
  }
  let result = async {
    while let Some(joined) = servers.join_next().await {
      joined??;
    }
    Ok::<_, Report>(())
  }
  .await;
  drop(servers);
  let _ = stop_tx.send(true);
  let _ = health_worker.await;
  result?;
  Ok(())
}

async fn flush_health(
  db: &Db,
  pending: &mut HashMap<String, HealthRow>,
) -> bool {
  let rows = mem::take(pending).into_values().collect::<Vec<_>>();
  match db.save_health(&rows).await {
    Ok(()) => true,
    Err(err) => {
      tracing::warn!(
        "health snapshot not persisted, will retry: {}",
        Report::new(err)
      );
      pending.extend(rows.into_iter().map(|row| (row.url.clone(), row)));
      false
    },
  }
}

fn init_logging(level: &str, format: LogFormat, timestamps: bool) {
  let filter = level
    .parse::<Targets>()
    .unwrap_or_else(|_| Targets::new().with_default(LevelFilter::INFO));
  let registry = tracing_subscriber::registry().with(filter);
  match (format, timestamps) {
    (LogFormat::Json, true) => registry.with(fmt::layer().json()).init(),
    (LogFormat::Json, false) => {
      registry.with(fmt::layer().json().without_time()).init();
    },
    (LogFormat::Text, true) => registry.with(fmt::layer()).init(),
    (LogFormat::Text, false) => {
      registry.with(fmt::layer().without_time()).init();
    },
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn listen_fds_absent() {
    assert!(parse_listen_fds(None).is_none());
  }

  #[test]
  fn listen_fds_zero() {
    assert!(parse_listen_fds(Some("0")).is_none());
  }

  #[test]
  fn listen_fds_one() {
    assert_eq!(parse_listen_fds(Some("1")), Some(1));
  }

  #[test]
  fn listen_fds_invalid() {
    assert!(parse_listen_fds(Some("not-a-number")).is_none());
    assert!(parse_listen_fds(Some("")).is_none());
  }
}
