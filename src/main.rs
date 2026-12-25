//! pg-ha: PostgreSQL High Availability Agent
//!
//! Single binary containing:
//! - HA decision engine
//! - Raft DCS (embedded consensus)
//! - REST API (health checks + management)
//! - TCP Proxy (read/write splitting)

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use clap::Parser;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use pg_ha_api::{AppState, AuthConfig};
use pg_ha_core::cluster::{Member, MemberRole, MemberState};
use pg_ha_core::config::Config;
use pg_ha_core::ha::{Ha, ShutdownOutcome};
use pg_ha_core::peer_http::align_api_scheme;
use pg_ha_core::postgresql::Postgresql;
use pg_ha_dcs::RaftDcs;
use pg_ha_proxy::{PgBackend, PgProxy};

/// pg-ha: PostgreSQL High Availability Agent
#[derive(Parser)]
#[command(name = "pg-ha", version, about)]
struct Cli {
    /// Path to configuration file (YAML)
    #[arg(default_value = "pg-ha.yml")]
    configfile: PathBuf,

    /// Validate configuration and exit
    #[arg(long)]
    validate_config: bool,

    /// Generate a sample configuration file and exit
    #[arg(long)]
    generate_sample_config: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // Handle --generate-sample-config
    if cli.generate_sample_config {
        print!("{}", Config::sample());
        return Ok(());
    }

    // Load configuration
    let mut config = Config::from_file(&cli.configfile)?;
    config.apply_env_overrides();
    // Environment overrides can change ttl / loop_wait / retry_timeout.
    config.validate()?;

    // Initialize tracing: env var PG_HA_LOG_FORMAT overrides config.log_format
    let env_filter = EnvFilter::from_default_env()
        .add_directive("pg_ha=info".parse()?)
        .add_directive("openraft::replication=off".parse()?);

    let use_json = match std::env::var("PG_HA_LOG_FORMAT") {
        Ok(val) => val.eq_ignore_ascii_case("json"),
        Err(_) => config.log_format == pg_ha_core::config::LogFormat::Json,
    };

    if use_json {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer().json())
            .init();
    } else {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(tracing_subscriber::fmt::layer())
            .init();
    }

    // Handle --validate-config
    if cli.validate_config {
        info!("Configuration is valid");
        return Ok(());
    }

    info!(name = %config.name, scope = %config.scope, "Starting pg-ha agent");
    // ─── State directory ───
    // pg-ha's own per-node files live here, outside PGDATA. Refuse to start
    // when it cannot be used, before anything touches PostgreSQL or Raft.
    let state_dir = config.state_dir();
    if let Err(why) = pg_ha_core::node_state::prepare_state_dir(&state_dir) {
        error!("{why}");
        anyhow::bail!("{why}");
    }
    info!(state_dir = %state_dir.display(), "State directory ready");
    // Older versions kept pg-ha's own files in PGDATA: move them before
    // anything reads state.
    match pg_ha_core::node_state::adopt_legacy_files(&state_dir, &config.postgresql.data_dir) {
        Ok(adopted) => {
            for item in adopted {
                info!(state_dir = %state_dir.display(), "Adopted legacy pg-ha file from the data directory: {item:?}");
            }
        }
        Err(why) => {
            error!("Cannot move pg-ha's files out of the data directory: {why}");
            anyhow::bail!("Cannot move pg-ha's files out of the data directory: {why}");
        }
    }

    // ─── Initialize Raft DCS ───
    // The node id is generated at random on the first start and lives in
    // `<raft.data_dir>/raft_log.wal`. Configuration validation guarantees a
    // data_dir, a self_addr not listed in partner_addrs, and no raft.node_id.
    let all_addrs = {
        let mut addrs = vec![config.raft.self_addr.clone()];
        addrs.extend(config.raft.partner_addrs.clone());
        addrs.sort();
        addrs.dedup();
        addrs
    };
    let data_dir = config
        .raft
        .data_dir
        .clone()
        .ok_or_else(|| anyhow::anyhow!("raft.data_dir is required"))?;

    let dcs = RaftDcs::open_persistent(
        config.name.clone(),
        config.scope.clone(),
        config.namespace.clone(),
        config.ttl,
        config.loop_wait,
        config.retry_timeout,
        data_dir,
        config.raft.tls.as_ref(),
    )
    .await
    .map_err(|e| anyhow::anyhow!("Failed to initialize Raft: {e}"))?;
    let dcs = Arc::new(dcs);
    {
        let identity = dcs.identity();
        info!(
            node_id = %pg_ha_dcs::bootstrap::fmt_node_id(identity.node_id),
            cluster_id = %identity.cluster_id.map_or_else(|| "none".to_string(), pg_ha_dcs::bootstrap::fmt_cluster_id),
            self_addr = %config.raft.self_addr,
            "Raft node identity"
        );
    }

    // ─── Initialize Raft RPC server (must start BEFORE bootstrap) ───
    // A node that already has a cluster id must list itself under its own
    // address; refuse before serving anything otherwise.
    if let Err(why) = dcs.check_own_address(&config.raft.self_addr).await {
        error!("{why}");
        anyhow::bail!("{why}");
    }
    let raft_router = pg_ha_dcs::raft_router_with_member_ops(dcs.clone(), all_addrs.clone());
    let raft_addr: SocketAddr = match resolve_addr(&config.raft.self_addr).await {
        Some(addr) => addr,
        None => {
            error!(addr = %config.raft.self_addr, "Cannot resolve Raft RPC address");
            anyhow::bail!(
                "Failed to resolve Raft RPC address '{}'. Check DNS or use IP:port format.",
                config.raft.self_addr
            );
        }
    };

    // Start Raft RPC server: mutual TLS with a member certificate, or plain HTTP
    // only when raft.allow_insecure_raft is set (Config::validate enforces this).
    if let Some(ref tls_cfg) = config.raft.tls {
        use axum_server::tls_rustls::RustlsConfig;
        // Install rustls crypto provider (required by rustls 0.23+)
        let _ = rustls::crypto::ring::default_provider().install_default();
        pg_ha_dcs::raft_tls::check_own_identity(
            tls_cfg,
            &pg_ha_dcs::raft_tls::host_of(&config.raft.self_addr),
        )
        .map_err(|e| anyhow::anyhow!("Raft mTLS config error: {e}"))?;
        let members =
            pg_ha_dcs::raft_tls::MemberHosts::with_raft_metrics(&all_addrs, dcs.raft().metrics());
        let server_config = pg_ha_dcs::raft_tls::build_raft_server_config(tls_cfg, members)
            .map_err(|e| anyhow::anyhow!("Raft mTLS config error: {e}"))?;
        info!(%raft_addr, "Raft RPC listening (mTLS: member certificate required)");
        let rustls_config = RustlsConfig::from_config(Arc::new(server_config));
        tokio::spawn(async move {
            if let Err(e) = axum_server::bind_rustls(raft_addr, rustls_config)
                .serve(raft_router.into_make_service_with_connect_info::<SocketAddr>())
                .await
            {
                error!("Raft RPC TLS server fatal error: {e}");
                std::process::exit(1);
            }
        });
    } else {
        let Some(warning) = config.raft.insecure_transport_warning() else {
            anyhow::bail!("raft.tls is required unless raft.allow_insecure_raft is set");
        };
        warn!("{warning}");
        let raft_listener = tokio::net::TcpListener::bind(raft_addr).await?;
        info!(%raft_addr, "Raft RPC listening (plaintext, insecure)");
        tokio::spawn(async move {
            if let Err(e) = axum::serve(
                raft_listener,
                raft_router.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await
            {
                error!("Raft RPC server fatal error: {e}");
                std::process::exit(1);
            }
        });
    }

    // A node that already has a cluster id compares it with the partners that
    // answer; partners that are down do not block the start.
    if let Err(why) = dcs.check_peer_cluster_ids(&config.raft.partner_addrs).await {
        error!("{why}");
        anyhow::bail!("{why}");
    }

    // ─── Bootstrap Raft cluster ───
    // A node with Raft state restarts into its cluster. A pristine node polls
    // /raft/identify on its partners; the node with the smallest id initializes
    // the cluster once all of them answered, the others are contacted by the
    // leader (see pg_ha_dcs::bootstrap). The polling goes on in the background
    // until the node has Raft state, so a node that starts late still makes the
    // cluster form; startup itself only waits for the first 30 seconds.
    info!("Waiting for Raft leader election...");
    let timing = pg_ha_dcs::raft_dcs::FirstBootstrapTiming::default();
    {
        let dcs = dcs.clone();
        let self_addr = config.raft.self_addr.clone();
        let partners = config.raft.partner_addrs.clone();
        tokio::spawn(async move {
            if let Err(e) = dcs
                .drive_first_bootstrap(&self_addr, &partners, timing)
                .await
            {
                error!("Raft first bootstrap refused: {e}");
                std::process::exit(1);
            }
        });
    }
    let deadline = tokio::time::Instant::now() + timing.window;
    loop {
        if let Ok(()) = dcs.wait_for_leader(2).await {
            info!("Raft cluster ready");
            break;
        }
        if tokio::time::Instant::now() >= deadline {
            error!(
                "Raft cluster not ready after {:?}; the first bootstrap keeps polling in the background",
                timing.window
            );
            break;
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
    // ─── Initialize PostgreSQL manager ───
    let postgresql = Postgresql::new(config.postgresql.clone());

    // ─── Initialize HA engine ───
    let wal_probe = Arc::new(postgresql.live_wal_probe());
    let vote_fencer = Arc::new(postgresql.live_wal_probe());
    let (mut ha, cmd_tx) = Ha::new(config.clone(), dcs.clone(), postgresql);
    ha.set_peer_probe(Arc::new(pg_ha_core::peer_http::ReqwestPeerWalProbe::new(
        config.restapi.tls.as_ref(),
        match (&config.restapi.username, &config.restapi.password) {
            (Some(u), Some(p)) => Some((u.clone(), p.clone())),
            _ => None,
        },
    )?));
    ha.set_upstream_reader(Arc::new(pg_ha_core::peer_http::ReqwestPeerWalReader::new(
        config.restapi.tls.as_ref(),
    )?));
    let restart_peers = pg_ha_core::peer_http::ReqwestRestartPeers::new(
        config.restapi.tls.as_ref(),
        match (&config.restapi.username, &config.restapi.password) {
            (Some(u), Some(p)) => Some((u.clone(), p.clone())),
            _ => None,
        },
    )?;
    let cluster_restart = pg_ha_core::rolling_restart::Coordinator::new(
        dcs.clone(),
        Arc::new(restart_peers),
        config.name.clone(),
    );

    // ─── Initialize REST API ───
    let app_state = AppState::with_dcs(
        config.name.clone(),
        config.scope.clone(),
        config.ttl,
        dcs.clone(),
        config.lease_timing(),
    )
    .with_wal_probe(wal_probe)
    .with_vote_fencer(vote_fencer)
    .with_cluster_restart(Arc::new(cluster_restart));
    app_state.update(|s| s.set_own_tags(&config.tags)).await;
    let auth_config = AuthConfig {
        username: config.restapi.username.clone(),
        password: config.restapi.password.clone(),
    };
    let api_router =
        pg_ha_api::build_router_with_commands(app_state.clone(), Some(cmd_tx), auth_config);
    let api_addr: SocketAddr = format!("{}:{}", config.restapi.listen, config.restapi.port)
        .parse()
        .map_err(|e| {
            anyhow::anyhow!(
                "Invalid REST API address '{}:{}': {e}",
                config.restapi.listen,
                config.restapi.port
            )
        })?;

    // ─── Initialize TCP Proxy ───
    let rw_addr: SocketAddr = format!("{}:{}", config.proxy.rw_listen, config.proxy.rw_port)
        .parse()
        .map_err(|e| anyhow::anyhow!("Invalid proxy RW address: {e}"))?;
    let ro_addr: SocketAddr = format!("{}:{}", config.proxy.ro_listen, config.proxy.ro_port)
        .parse()
        .map_err(|e| anyhow::anyhow!("Invalid proxy RO address: {e}"))?;
    if proxy_probe_trusts_system_roots_only(config.restapi.tls.as_ref()) {
        warn!(
            "restapi.tls is set without ca_cert: the proxy health probe trusts system root \
             certificates only and may mark every backend DOWN if the REST certificate is \
             signed by a private CA. Set restapi.tls.ca_cert to the CA that signed it."
        );
    }
    let health_client = pg_ha_proxy::build_health_client(
        config.restapi.tls.as_ref(),
        pg_ha_proxy::HealthCheckConfig::default().timeout,
    )?;
    let proxy = Arc::new(PgProxy::with_health_client(
        rw_addr,
        ro_addr,
        pg_ha_proxy::HealthCheckConfig::default(),
        health_client,
    ));
    // Bind the proxy ports before the HA loop can start PostgreSQL: a port in
    // use ends pg-ha here with a non-zero exit and PostgreSQL untouched.
    let proxy_listeners = proxy.bind().await?;

    // ─── Initialize Raft RPC server ───
    // (Already started above before bootstrap)

    // ─── Start remaining subsystems concurrently ───
    info!(%api_addr, %rw_addr, %ro_addr, "All subsystems starting");

    let app_state_clone = app_state.clone();

    // Demotion / fence paths publish the API state from inside the cycle, so
    // /primary is 503 before PostgreSQL stops (not only after the cycle).
    let publish_state = app_state.clone();
    ha.set_state_publisher(Arc::new(move |snapshot| {
        let state = publish_state.clone();
        Box::pin(async move { state.update(|s| s.apply_ha_snapshot(&snapshot)).await })
    }));

    // Proxy backends are refreshed on their own task, fed with the latest
    // member list after each HA cycle. The task ends when the HA loop (the
    // sender) is dropped.
    let (members_tx, members_rx) = tokio::sync::watch::channel(Vec::<Member>::new());
    tokio::spawn(refresh_proxy_backends(
        members_rx,
        proxy.clone(),
        config.restapi.port,
        config.restapi.tls.is_some(),
    ));

    // REST API server: spawned so it keeps serving during graceful shutdown
    // (/primary is 503 from the signal on, the other endpoints stay truthful).
    // TLS / mTLS mirrors the Raft RPC port: cert+key -> HTTPS, plus a CA and
    // require_client_cert -> mTLS. No TLS config -> plaintext HTTP, as before.
    if let Some(ref tls_cfg) = config.restapi.tls {
        use axum_server::tls_rustls::RustlsConfig;
        // Install rustls crypto provider (required by rustls 0.23+). Idempotent
        // if the Raft TLS path already installed it.
        let _ = rustls::crypto::ring::default_provider().install_default();
        // Build the TLS config before spawning so mTLS misconfiguration (e.g.
        // require_client_cert without a readable CA) fails fast at startup.
        let rustls_config = if tls_cfg.require_client_cert {
            // mTLS: require and verify client certificates against the configured CA.
            let server_config = build_mtls_server_config(
                &tls_cfg.cert,
                &tls_cfg.key,
                tls_cfg.ca_cert.as_deref(),
                "restapi.tls",
            )
            .map_err(|e| anyhow::anyhow!("REST API mTLS config error: {e}"))?;
            info!(%api_addr, "REST API listening (HTTPS, mTLS: client certificate required)");
            RustlsConfig::from_config(Arc::new(server_config))
        } else {
            // Server-auth-only TLS (default): no client certificate verification.
            let cfg = RustlsConfig::from_pem_file(&tls_cfg.cert, &tls_cfg.key)
                .await
                .map_err(|e| anyhow::anyhow!("REST API TLS config error: {e}"))?;
            info!(%api_addr, "REST API listening (HTTPS)");
            cfg
        };
        tokio::spawn(async move {
            if let Err(e) = axum_server::bind_rustls(api_addr, rustls_config)
                .serve(api_router.into_make_service())
                .await
            {
                error!("REST API TLS server fatal error: {e}");
                std::process::exit(1);
            }
        });
    } else {
        let api_listener = match tokio::net::TcpListener::bind(api_addr).await {
            Ok(l) => l,
            Err(e) => {
                error!(%api_addr, "Failed to bind REST API: {e}");
                std::process::exit(1);
            }
        };
        info!(%api_addr, "REST API listening (HTTP)");
        tokio::spawn(async move {
            if let Err(e) = axum::serve(api_listener, api_router).await {
                error!("REST API server fatal error: {e}");
                std::process::exit(1);
            }
        });
    }

    let mut signals = ShutdownSignals::new()?;

    // Set when the proxy stopped serving. The shutdown still runs (it hands
    // the leader lock to another node), then pg-ha exits non-zero so the
    // service manager restarts it.
    let mut proxy_failure: Option<anyhow::Error> = None;
    tokio::select! {
        // HA Loop
        _ = async {
            let mut current_loop_wait = config.loop_wait;
            let mut interval = ha_interval(current_loop_wait);
            loop {
                interval.tick().await;
                ha_cycle(&mut ha, &mut current_loop_wait, &mut interval, &app_state_clone, &members_tx).await;
            }
        } => {}

        // TCP Proxy: serve() only returns on a failure
        result = proxy.serve(proxy_listeners) => {
            let e = result.err().unwrap_or_else(|| anyhow::anyhow!("TCP proxy stopped"));
            error!("TCP proxy failed, shutting down: {e:#}");
            proxy_failure = Some(e);
        }

        // Signal handling (SIGINT and SIGTERM)
        sig = signals.recv() => {
            info!("Received {sig}");
        }
    }

    // ─── Graceful Shutdown Sequence ───
    // The proxy listeners are tasks spawned inside proxy.serve(), so dropping
    // the select does not close them; the REST API keeps serving. Further
    // signals never make pg-ha exit while PostgreSQL may be writable: they
    // only make a stuck shutdown retry the stop at once.
    let retry_now = Arc::new(tokio::sync::Notify::new());
    let notify = retry_now.clone();
    tokio::spawn(async move {
        loop {
            let sig = signals.recv().await;
            warn!(
                "Received {sig} during graceful shutdown; pg-ha exits only after PostgreSQL has stopped"
            );
            notify.notify_one();
        }
    });

    let drain = std::time::Duration::from_secs(config.shutdown.drain_timeout_secs);
    let mut outcome = ha.graceful_shutdown(drain).await;
    if outcome == ShutdownOutcome::KeepRunning {
        outcome =
            keep_running_until_stopped(&mut ha, &app_state_clone, &members_tx, &retry_now).await;
    }
    info!("Graceful shutdown complete: {outcome}");
    match proxy_failure {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// SIGTERM and SIGINT, registered once for the whole process lifetime, so no
/// signal is lost between the first one and the shutdown sequence.
struct ShutdownSignals {
    term: tokio::signal::unix::Signal,
    int: tokio::signal::unix::Signal,
}

impl ShutdownSignals {
    fn new() -> anyhow::Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Self {
            term: signal(SignalKind::terminate())
                .map_err(|e| anyhow::anyhow!("Failed to register SIGTERM handler: {e}"))?,
            int: signal(SignalKind::interrupt())
                .map_err(|e| anyhow::anyhow!("Failed to register SIGINT handler: {e}"))?,
        })
    }

    async fn recv(&mut self) -> &'static str {
        tokio::select! {
            _ = self.term.recv() => "SIGTERM",
            _ = self.int.recv() => "SIGINT",
        }
    }
}

/// One HA loop iteration after the tick: the bounded cycle, then the API
/// state and the proxy member list.
async fn ha_cycle(
    ha: &mut Ha,
    current_loop_wait: &mut u64,
    interval: &mut tokio::time::Interval,
    app_state: &AppState,
    members_tx: &tokio::sync::watch::Sender<Vec<Member>>,
) {
    let result = ha.run_cycle_bounded().await;
    info!("{result}");

    // Detect dynamic loop_wait change and recreate interval
    let new_loop_wait = ha.config().loop_wait;
    if new_loop_wait != *current_loop_wait {
        info!(
            old = *current_loop_wait,
            new = new_loop_wait,
            "loop_wait changed, recreating interval"
        );
        *current_loop_wait = new_loop_wait;
        *interval = ha_interval(new_loop_wait);
    }

    // Track DCS last seen: if the cycle didn't return an error about DCS,
    // we consider DCS as reachable
    let dcs_ok = !matches!(&result, pg_ha_core::CycleResult::Error(msg) if msg.contains("DCS"));

    // Update shared API state (state: same derivation as the state published
    // to DCS)
    let snapshot = ha.api_snapshot();
    app_state
        .update(|s| {
            s.apply_ha_snapshot(&snapshot);
            s.last_loop_at = Some(Instant::now());
            if dcs_ok {
                s.dcs_last_seen = Some(Instant::now());
            }
        })
        .await;

    // Hand the members to the proxy refresher task. Never await the refresh
    // here: its DNS lookups have no timeout, and the HA loop must not await
    // anything unbounded outside run_cycle_bounded (docs/invariants.md 1a,
    // "leader 租约").
    members_tx.send_replace(ha.cluster().members.clone());
}

/// The shutdown could not stop a PostgreSQL that may be writable: keep
/// running the normal HA loop (it keeps renewing the lock while this node
/// holds it and retries the stop every cycle through `stop_pending`) until
/// PostgreSQL is stopped, then finish the shutdown. A further SIGTERM /
/// SIGINT runs the next cycle at once.
async fn keep_running_until_stopped(
    ha: &mut Ha,
    app_state: &AppState,
    members_tx: &tokio::sync::watch::Sender<Vec<Member>>,
    retry_now: &tokio::sync::Notify,
) -> ShutdownOutcome {
    // Keep-running loop
    let mut current_loop_wait = ha.config().loop_wait;
    let mut interval = ha_interval(current_loop_wait);
    // The shutdown just tried to stop PostgreSQL: wait one loop_wait.
    interval.reset();
    loop {
        tokio::select! {
            _ = interval.tick() => {
                ha_cycle(ha, &mut current_loop_wait, &mut interval, app_state, members_tx).await;
                // Awaits the lock delete only after PostgreSQL stopped.
                let outcome = ha.continue_shutdown().await;
                if outcome != ShutdownOutcome::KeepRunning {
                    return outcome;
                }
            }
            _ = retry_now.notified() => {
                interval.reset_immediately();
            }
        }
    }
}

/// HA loop timer. After a cycle that overran `loop_wait`, the next cycle
/// starts at once and the schedule restarts from there: missed ticks are not
/// replayed as a burst of back-to-back cycles.
fn ha_interval(loop_wait: u64) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(loop_wait));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// Rebuild the proxy backends from each member list the HA loop publishes
/// (resolves Docker DNS hostnames). Runs off the HA task because the lookups
/// have no timeout. Snapshots are handled one at a time; one published while
/// a refresh runs replaces any older pending one.
async fn refresh_proxy_backends(
    mut members_rx: tokio::sync::watch::Receiver<Vec<Member>>,
    proxy: Arc<PgProxy>,
    api_port: u16,
    https: bool,
) {
    let mut mismatch_warned = SchemeMismatchWarned::default();
    while members_rx.changed().await.is_ok() {
        let members = members_rx.borrow_and_update().clone();
        mismatch_warned.retain_members(&members);
        let mut backends: Vec<PgBackend> = Vec::new();
        for m in &members {
            let Some(addr) = resolve_pg_addr(&m.conn_url).await else {
                warn!(
                    member = %m.name,
                    conn_url = %m.conn_url,
                    "Skipping proxy backend: failed to resolve conn_url"
                );
                continue;
            };
            let api_url = if m.api_url.is_empty() {
                api_url_from_conn_url(&m.conn_url, api_port, https)
                    .unwrap_or_else(|| rest_base_url(&addr.ip().to_string(), api_port, https))
            } else {
                if mismatch_warned.should_warn(&m.name, &m.api_url, https) {
                    warn!(
                        member = %m.name,
                        api_url = %m.api_url,
                        local_rest_tls = https,
                        "Member publishes a REST scheme that differs from this node's REST TLS mode; \
                         probing with this node's scheme. All nodes must use the same restapi.tls mode \
                         (mixed clusters are not supported)."
                    );
                }
                align_api_scheme(&m.api_url, https)
            };
            backends.push(PgBackend {
                addr,
                name: m.name.clone(),
                is_primary: m.role == MemberRole::Primary,
                is_healthy: m.state == MemberState::Running,
                api_url,
            });
        }
        proxy.update_backends(backends).await;
    }
}

/// Extract host/port from a libpq-style conn_url (`host=node1 port=5432 ...`).
fn parse_pg_host_port(conn_url: &str) -> Option<(String, u16)> {
    if !conn_url.contains("host=") {
        return None;
    }
    let host = conn_url
        .split_whitespace()
        .find(|s| s.starts_with("host="))
        .and_then(|s| s.strip_prefix("host="))?
        .to_string();
    let port = conn_url
        .split_whitespace()
        .find(|s| s.starts_with("port="))
        .and_then(|s| s.strip_prefix("port="))
        .and_then(|p| p.parse().ok())
        .unwrap_or(5432);
    Some((host, port))
}

/// Resolve a PostgreSQL conn_url to a SocketAddr (supports Docker DNS hostnames).
async fn resolve_pg_addr(conn_url: &str) -> Option<SocketAddr> {
    let (host, port) = parse_pg_host_port(conn_url)?;
    resolve_addr(&format!("{host}:{port}")).await
}

/// Build REST health-check base URL from conn_url host (prefer hostname over raw IP).
fn api_url_from_conn_url(conn_url: &str, api_port: u16, https: bool) -> Option<String> {
    let (host, _) = parse_pg_host_port(conn_url)?;
    Some(rest_base_url(&host, api_port, https))
}

fn rest_base_url(host: &str, api_port: u16, https: bool) -> String {
    let scheme = if https { "https" } else { "http" };
    format!("{scheme}://{host}:{api_port}")
}

/// True when `restapi.tls` is set but has no `ca_cert`, so the proxy probe
/// can only verify the REST certificate against system roots.
fn proxy_probe_trusts_system_roots_only(
    tls: Option<&pg_ha_core::config::RestApiTlsConfig>,
) -> bool {
    tls.is_some_and(|t| t.ca_cert.is_none())
}

/// True when the URL's scheme differs from this node's REST TLS mode.
/// URLs without a recognised scheme are not counted as a mismatch.
fn api_scheme_mismatch(url: &str, https: bool) -> bool {
    if url.starts_with("https://") {
        !https
    } else if url.starts_with("http://") {
        https
    } else {
        false
    }
}

/// Remembers which members already got the scheme-mismatch warning so it is
/// logged once per member, not on every refresh cycle.
#[derive(Default)]
struct SchemeMismatchWarned(std::collections::HashSet<String>);

impl SchemeMismatchWarned {
    /// True the first time `member` is seen with a mismatching `url`.
    fn should_warn(&mut self, member: &str, url: &str, https: bool) -> bool {
        api_scheme_mismatch(url, https) && self.0.insert(member.to_string())
    }

    /// Forget members that left the cluster.
    fn retain_members(&mut self, members: &[Member]) {
        self.0
            .retain(|name| members.iter().any(|m| &m.name == name));
    }
}

/// Resolve a host:port string to a SocketAddr (supports DNS names)
async fn resolve_addr(addr: &str) -> Option<SocketAddr> {
    // Try direct parse first
    if let Ok(sa) = addr.parse::<SocketAddr>() {
        return Some(sa);
    }
    // DNS lookup
    tokio::net::lookup_host(addr).await.ok()?.next()
}

/// Build a rustls `ServerConfig` that requires and verifies client certificates
/// (server-side mTLS). Shared by the Raft RPC listener and the REST API.
///
/// The client certificate chain must validate against the CA at `ca_cert`;
/// connections presenting no certificate or a certificate signed by an untrusted
/// CA are rejected during the TLS handshake. Fails fast with a clear error when
/// `ca_cert` is missing / unreadable / empty. `what` names the caller (e.g.
/// `"raft.tls"` or `"restapi.tls"`) so errors point at the right config block.
fn build_mtls_server_config(
    cert: &std::path::Path,
    key: &std::path::Path,
    ca_cert: Option<&std::path::Path>,
    what: &str,
) -> anyhow::Result<rustls::ServerConfig> {
    use rustls::RootCertStore;
    use rustls::server::WebPkiClientVerifier;
    use rustls_pki_types::{CertificateDer, PrivateKeyDer};

    // require_client_cert demands a CA to verify client certificates against.
    let ca_path = ca_cert.ok_or_else(|| {
        anyhow::anyhow!(
            "require_client_cert is true but {what}.ca_cert is not set; \
             a CA certificate is required to verify client certificates"
        )
    })?;

    // Load the trust anchor(s) used to verify presented client certificates.
    let ca_pem = std::fs::read(ca_path)
        .map_err(|e| anyhow::anyhow!("Failed to read ca_cert '{}': {e}", ca_path.display()))?;
    let ca_certs = rustls_pemfile::certs(&mut ca_pem.as_slice())
        .collect::<Result<Vec<CertificateDer>, _>>()
        .map_err(|e| anyhow::anyhow!("Invalid ca_cert '{}': {e}", ca_path.display()))?;
    if ca_certs.is_empty() {
        anyhow::bail!("ca_cert '{}' contains no certificates", ca_path.display());
    }
    let mut roots = RootCertStore::empty();
    for cert in ca_certs {
        roots
            .add(cert)
            .map_err(|e| anyhow::anyhow!("Failed to add ca_cert to trust store: {e}"))?;
    }

    let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
        .build()
        .map_err(|e| anyhow::anyhow!("Failed to build client certificate verifier: {e}"))?;

    // Load this server's own certificate chain and private key.
    let cert_pem = std::fs::read(cert)
        .map_err(|e| anyhow::anyhow!("Failed to read server cert '{}': {e}", cert.display()))?;
    let cert_chain = rustls_pemfile::certs(&mut cert_pem.as_slice())
        .collect::<Result<Vec<CertificateDer>, _>>()
        .map_err(|e| anyhow::anyhow!("Invalid server cert '{}': {e}", cert.display()))?;
    if cert_chain.is_empty() {
        anyhow::bail!("server cert '{}' contains no certificates", cert.display());
    }

    let key_pem = std::fs::read(key)
        .map_err(|e| anyhow::anyhow!("Failed to read server key '{}': {e}", key.display()))?;
    let key = rustls_pemfile::private_key(&mut key_pem.as_slice())
        .map_err(|e| anyhow::anyhow!("Invalid server key '{}': {e}", key.display()))?
        .ok_or_else(|| anyhow::anyhow!("no private key found in '{}'", key.display()))?;
    let key: PrivateKeyDer = key;

    let mut server_config = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(cert_chain, key)
        .map_err(|e| anyhow::anyhow!("Failed to build server TLS config: {e}"))?;
    // Match axum-server's default ALPN so HTTP/2 and HTTP/1.1 both negotiate.
    server_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    Ok(server_config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
    // **Validates: Requirements 3.5, 3.6**
    //
    // Property 2: Preservation - Normal Startup Flow
    // For all valid IP:port inputs, `resolve_addr` returns `Some(valid_addr)` matching the input.
    // This captures the baseline behavior of the normal startup path.

    // Strategy: generate valid IPv4 addresses and ports
    fn ipv4_addr_strategy() -> impl Strategy<Value = (Ipv4Addr, u16)> {
        (
            (any::<u8>(), any::<u8>(), any::<u8>(), any::<u8>()),
            1u16..=65535u16,
        )
            .prop_map(|((a, b, c, d), port)| (Ipv4Addr::new(a, b, c, d), port))
    }

    // Strategy: generate valid IPv6 addresses and ports
    fn ipv6_addr_strategy() -> impl Strategy<Value = (Ipv6Addr, u16)> {
        (prop::array::uniform8(any::<u16>()), 1u16..=65535u16).prop_map(|(segments, port)| {
            (
                Ipv6Addr::new(
                    segments[0],
                    segments[1],
                    segments[2],
                    segments[3],
                    segments[4],
                    segments[5],
                    segments[6],
                    segments[7],
                ),
                port,
            )
        })
    }

    #[test]
    fn test_proxy_probe_system_roots_warning_condition() {
        use pg_ha_core::config::RestApiTlsConfig;
        let mk = |ca: Option<&str>| RestApiTlsConfig {
            cert: "/c.crt".into(),
            key: "/c.key".into(),
            ca_cert: ca.map(Into::into),
            require_client_cert: false,
        };
        assert!(!proxy_probe_trusts_system_roots_only(None));
        assert!(proxy_probe_trusts_system_roots_only(Some(&mk(None))));
        assert!(!proxy_probe_trusts_system_roots_only(Some(&mk(Some(
            "/ca.crt"
        )))));
    }

    #[test]
    fn test_api_scheme_mismatch_detection() {
        assert!(api_scheme_mismatch("http://n1:8008", true));
        assert!(api_scheme_mismatch("https://n1:8008", false));
        assert!(!api_scheme_mismatch("https://n1:8008", true));
        assert!(!api_scheme_mismatch("http://n1:8008", false));
        assert!(!api_scheme_mismatch("n1:8008", true));
    }

    #[test]
    fn test_scheme_mismatch_warns_once_per_member() {
        let mut w = SchemeMismatchWarned::default();
        assert!(w.should_warn("n1", "http://n1:8008", true));
        // Same member, later refresh cycles: silent.
        assert!(!w.should_warn("n1", "http://n1:8008", true));
        // Another member still warns once.
        assert!(w.should_warn("n2", "http://n2:8008", true));
        assert!(!w.should_warn("n2", "http://n2:8008", true));
        // Matching scheme never warns.
        assert!(!w.should_warn("n3", "https://n3:8008", true));
    }

    // Property test: all valid IPv4:port strings resolve to the correct SocketAddr
    proptest! {
        #[test]
        fn prop_resolve_addr_ipv4_returns_correct_addr((ip, port) in ipv4_addr_strategy()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            let addr_str = format!("{ip}:{port}");
            let expected = SocketAddr::new(IpAddr::V4(ip), port);

            let result = rt.block_on(resolve_addr(&addr_str));
            prop_assert_eq!(result, Some(expected));
        }

        // Property test: all valid IPv6:port strings (bracketed) resolve to the correct SocketAddr
        #[test]
        fn prop_resolve_addr_ipv6_returns_correct_addr((ip, port) in ipv6_addr_strategy()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            // IPv6 socket addresses use bracket notation: [::1]:8080
            let addr_str = format!("[{ip}]:{port}");
            let expected = SocketAddr::new(IpAddr::V6(ip), port);

            let result = rt.block_on(resolve_addr(&addr_str));
            prop_assert_eq!(result, Some(expected));
        }
    }

    // Unit test: resolve_addr with localhost (DNS lookup path)
    #[tokio::test]
    async fn test_resolve_addr_localhost_dns_path() {
        // localhost should resolve via DNS lookup to 127.0.0.1 or ::1
        let result = resolve_addr("localhost:2380").await;
        assert!(
            result.is_some(),
            "resolve_addr(\"localhost:2380\") should resolve to Some(addr)"
        );
        let addr = result.unwrap();
        assert_eq!(addr.port(), 2380);
        // localhost should resolve to either 127.0.0.1 or ::1
        let ip = addr.ip();
        assert!(
            ip == IpAddr::V4(Ipv4Addr::LOCALHOST) || ip == IpAddr::V6(Ipv6Addr::LOCALHOST),
            "localhost should resolve to 127.0.0.1 or ::1, got {ip}"
        );
    }

    // Unit test: resolve_addr with a typical Raft self_addr (IP:port format)
    #[tokio::test]
    async fn test_resolve_addr_typical_raft_addr() {
        let result = resolve_addr("127.0.0.1:2380").await;
        assert_eq!(
            result,
            Some(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                2380
            ))
        );
    }

    // Unit test: resolve_addr with 0.0.0.0 (bind-all address, common in configs)
    #[tokio::test]
    async fn test_resolve_addr_bind_all() {
        let result = resolve_addr("0.0.0.0:2380").await;
        assert_eq!(
            result,
            Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 2380))
        );
    }

    // Unit test: verify successful resolution enables normal startup (no error path)
    #[tokio::test]
    async fn test_normal_startup_resolution_proceeds() {
        // Simulate the startup path: resolve_addr succeeds → we get an addr for binding
        let addr = resolve_addr("127.0.0.1:2380").await;
        assert!(
            addr.is_some(),
            "Normal startup: resolve_addr must return Some"
        );

        // Verify the returned addr can be used for binding (format matches SocketAddr)
        let socket_addr = addr.unwrap();
        assert_eq!(socket_addr.port(), 2380);
        assert_eq!(socket_addr.ip(), IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)));

        // Verify the addr can actually be bound (proving startup proceeds)
        let listener = tokio::net::TcpListener::bind(socket_addr).await;
        assert!(
            listener.is_ok(),
            "Normal startup: should be able to bind resolved address"
        );
    }

    // ─── Generators for unresolvable hostnames ───

    /// Generate hostnames that should never resolve via DNS.
    /// Uses RFC 6761 reserved ".invalid" TLD which is guaranteed to not resolve.
    fn arb_unresolvable_hostname() -> impl Strategy<Value = String> {
        prop_oneof![
            // RFC 6761: .invalid TLD guaranteed to not resolve
            "[a-z]{3,12}".prop_map(|host| format!("{host}.invalid:2380")),
            // Nonsensical multi-level subdomains under .invalid
            ("[a-z]{2,6}", "[a-z]{2,6}")
                .prop_map(|(sub, host)| format!("{sub}.{host}.invalid:9090")),
            // Known non-existent hostnames with random ports
            (1024u16..=65535u16).prop_map(|port| format!("nonexistent.invalid:{port}")),
            // Random gibberish hostnames that won't resolve
            "[a-z0-9]{8,16}".prop_map(|host| format!("{host}.test.invalid:2380")),
        ]
    }

    // ─── Property 1: Bug Condition — DNS Resolve Panic & Raft RPC Silent Panic ───
    //
    // **Validates: Requirements 1.5, 1.6**
    //
    // For defect 5: On UNFIXED code, `resolve_addr(...).expect(...)` would panic
    // when given an unresolvable hostname. On FIXED code, `resolve_addr` returns
    // `None` and the calling code uses `match` + `anyhow::bail!` for graceful exit.
    //
    // For defect 6: On UNFIXED code, `axum::serve(...).await.unwrap()` in a
    // spawned task would panic on I/O error. On FIXED code, the pattern uses
    // `if let Err(e)` + `process::exit(1)`.
    //
    // This test verifies:
    // 1. `resolve_addr` returns `None` (not panic) for unresolvable hostnames
    // 2. The main.rs error handling pattern is correct (no .expect() on resolve_addr,
    //    no .unwrap() on axum::serve)

    proptest! {
        /// Property: For all unresolvable hostnames, `resolve_addr` returns None
        /// without panicking. On UNFIXED code, `.expect()` after resolve_addr would
        /// panic — this test confirms the bug is fixed.
        ///
        /// Counterexample on UNFIXED code: `resolve_addr("nonexistent.invalid:2380")`
        /// returns None → `.expect()` panics
        #[test]
        fn resolve_addr_returns_none_for_unresolvable_hostnames(
            addr in arb_unresolvable_hostname()
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                // This should return None, NOT panic
                let result = resolve_addr(&addr).await;

                prop_assert_eq!(
                    result, None,
                    "resolve_addr('{}') should return None for unresolvable hostname, \
                     but got {:?}. Bug condition: if .expect() were used, this would panic.",
                    addr, result
                );
                Ok(())
            })?;
        }
    }

    /// **Validates: Requirements 1.5**
    ///
    /// Specific example test: resolve_addr with a known unresolvable address.
    /// Documents the counterexample from the bug condition.
    #[tokio::test]
    async fn test_resolve_addr_unresolvable_does_not_panic() {
        // The exact counterexample from the bug description
        let result = resolve_addr("nonexistent.invalid:2380").await;
        assert_eq!(
            result, None,
            "resolve_addr('nonexistent.invalid:2380') should return None. \
             Bug condition: `.expect(...)` on None would panic the process."
        );
    }

    /// **Validates: Requirements 1.5**
    ///
    /// Verify that the main.rs code uses `match` + error handling pattern
    /// rather than `.expect()` for resolve_addr results.
    /// This is a code-path analysis test that reads the source file and
    /// confirms the dangerous pattern has been removed.
    #[test]
    fn test_resolve_addr_no_expect_pattern_in_main() {
        let source = include_str!("main.rs");

        // Only examine the production code (before #[cfg(test)])
        let prod_code = source.split("#[cfg(test)]").next().unwrap_or(source);

        // Verify NO .expect() is called on resolve_addr result in production code
        let has_resolve_expect = prod_code.lines().any(|line| {
            let trimmed = line.trim();
            // Skip comments
            if trimmed.starts_with("//") || trimmed.starts_with("///") || trimmed.starts_with("*") {
                return false;
            }
            line.contains("resolve_addr") && line.contains(".expect(")
        });

        assert!(
            !has_resolve_expect,
            "Bug condition detected: resolve_addr result is followed by .expect() in production code. \
             This would panic on DNS failure. Expected: match/if-let pattern with error handling."
        );

        // Verify the safe pattern exists (match on resolve_addr with None arm)
        let has_safe_pattern =
            prod_code.contains("match resolve_addr(") && prod_code.contains("None =>");

        assert!(
            has_safe_pattern,
            "Expected safe pattern: `match resolve_addr(...) {{ Some(addr) => ..., None => ... }}` \
             not found in main.rs production code"
        );
    }

    /// **Validates: Requirements 1.6**
    ///
    /// Verify that the Raft RPC server spawn block uses proper error handling
    /// rather than `.unwrap()` which would cause a silent task panic.
    /// This is a code-path analysis test.
    #[test]
    fn test_raft_rpc_serve_no_unwrap_pattern_in_main() {
        let source = include_str!("main.rs");

        // Only examine the production code (before #[cfg(test)])
        let prod_code = source.split("#[cfg(test)]").next().unwrap_or(source);

        // Find lines containing axum::serve and check they don't use .unwrap()
        let has_serve_unwrap = prod_code.lines().any(|line| {
            let trimmed = line.trim();
            // Skip comments
            if trimmed.starts_with("//") || trimmed.starts_with("///") || trimmed.starts_with("*") {
                return false;
            }
            line.contains("axum::serve") && line.contains(".unwrap()")
        });

        // Also check across two consecutive lines (in case .await and .unwrap() are split)
        let lines: Vec<&str> = prod_code.lines().collect();
        let has_serve_unwrap_multiline = lines.windows(2).any(|window| {
            let trimmed0 = window[0].trim();
            let trimmed1 = window[1].trim();
            // Skip comment lines
            if trimmed0.starts_with("//") || trimmed1.starts_with("//") {
                return false;
            }
            window[0].contains("axum::serve") && window[1].contains(".unwrap()")
        });

        assert!(
            !has_serve_unwrap && !has_serve_unwrap_multiline,
            "Bug condition detected: axum::serve(...).await.unwrap() found in spawned task. \
             This causes silent task panic on I/O error. \
             Expected: `if let Err(e)` pattern with error logging and process::exit(1)."
        );

        // Verify the safe error handling pattern exists for raft_listener/raft_router serve
        let has_safe_serve_pattern = prod_code.contains("if let Err(e) = axum::serve(")
            && prod_code.contains("raft_router.into_make_service_with_connect_info");

        assert!(
            has_safe_serve_pattern,
            "Expected safe pattern: `if let Err(e) = axum::serve(raft_listener, raft_router).await` \
             not found in main.rs production code. The Raft RPC server should handle errors gracefully."
        );

        // Verify process::exit is used as the recovery action
        let has_process_exit = prod_code.contains("std::process::exit(1)");
        assert!(
            has_process_exit,
            "Expected process::exit(1) for fatal Raft RPC server errors, but not found in production code."
        );
    }

    /// **Validates: Requirements 1.5**
    ///
    /// Edge case: resolve_addr with completely invalid format strings should
    /// return None without panicking.
    #[tokio::test]
    async fn test_resolve_addr_invalid_formats_no_panic() {
        let invalid_inputs = vec![
            "",                  // empty string
            ":",                 // just colon
            ":2380",             // missing host
            "no-port-here",      // no port
            "spaces in name:80", // spaces
            "very.long.nonexistent.subdomain.that.does.not.resolve.invalid:443",
        ];

        for input in invalid_inputs {
            let result = resolve_addr(input).await;
            assert_eq!(
                result, None,
                "resolve_addr('{}') should return None for invalid input without panicking",
                input
            );
        }
    }

    // ─────────────────────────────────────────────────────────────────────
    // Bug Condition Exploration: loop_wait dynamic update (Defect 1.7)
    //
    // **Property 1: Bug Condition** - loop_wait runtime update not applied
    // **Validates: Requirements 2.7**
    //
    // The interval in main.rs is created once at startup and never recreated
    // when `loop_wait` changes via PATCH /config.
    // ─────────────────────────────────────────────────────────────────────

    /// **Property 1: Bug Condition** - loop_wait dynamic update
    ///
    /// **Validates: Requirements 2.7**
    ///
    /// Verifies that the HA loop code handles dynamic `loop_wait` changes by
    /// detecting the change and recreating/resetting the interval. On unfixed
    /// code, the interval is only created once at startup.
    /// Graceful shutdown stops PostgreSQL only through the HA engine
    /// (`Ha::graceful_shutdown`): drain with renewal, CHECKPOINT + stop
    /// raced against the leader lease, lock release after the stop. main.rs
    /// only calls it and, while PostgreSQL cannot be stopped, keeps the HA
    /// loop running with `continue_shutdown`.
    #[test]
    fn test_shutdown_stops_postgres_only_through_ha() {
        let source = include_str!("main.rs");
        let prod_code = source.split("#[cfg(test)]").next().unwrap_or(source);
        let msg = "a new direct PostgreSQL stop: use fence_primary / \
                   stop_after_demotion_write, or add it to the audited table in plan \
                   section 2.2b with a reason";
        assert_eq!(prod_code.matches(".stop(").count(), 0, "{msg}");
        assert!(prod_code.contains("ha.graceful_shutdown(drain).await"));
        assert!(prod_code.contains("ha.continue_shutdown().await"));
        for inside_core in [
            "drain_renewing_leader_lock(",
            "stop_postgres_for_shutdown(",
            "release_leader_lock_if_stopped(",
            ".checkpoint(",
        ] {
            assert!(
                !prod_code.contains(inside_core),
                "{inside_core} belongs inside Ha::graceful_shutdown"
            );
        }
        // Only KeepRunning stays in the process; every other outcome exits.
        let after = prod_code
            .split("let mut outcome = ha.graceful_shutdown(drain).await;")
            .nth(1)
            .expect("graceful_shutdown call");
        assert_before_text(
            after,
            "if outcome == ShutdownOutcome::KeepRunning {",
            "keep_running_until_stopped(",
        );
    }

    fn assert_before_text(text: &str, first: &str, second: &str) {
        let a = text.find(first).unwrap_or_else(|| panic!("no `{first}`"));
        let b = text.find(second).unwrap_or_else(|| panic!("no `{second}`"));
        assert!(a < b, "`{first}` must come before `{second}`");
    }

    fn awaits_in(text: &str) -> Vec<&str> {
        text.lines()
            .map(str::trim)
            .filter(|l| l.contains(".await"))
            .collect()
    }

    /// Outside `run_cycle_bounded` the HA loop awaits only the tick and the
    /// API state write lock (handlers hold it only for local reads); nothing
    /// there races the leader lease (docs/invariants.md 1a). Anything else,
    /// such as the proxy refresh's DNS lookups, belongs on another task. The
    /// keep-running loop of a stuck shutdown adds only `continue_shutdown`,
    /// which awaits the lock delete only after PostgreSQL stopped.
    #[test]
    fn test_ha_loop_awaits_nothing_unbounded_outside_the_bounded_cycle() {
        let source = include_str!("main.rs");
        let prod_code = source.split("#[cfg(test)]").next().unwrap_or(source);
        let msg = "a new await in the HA loop is not raced against the leader lease: \
                   move it into run_cycle_bounded or onto another task";
        let ha_loop = prod_code
            .split("// HA Loop")
            .nth(1)
            .and_then(|s| s.split("// TCP Proxy").next())
            .expect("HA loop arm not found");
        assert_eq!(
            awaits_in(ha_loop),
            vec![
                "interval.tick().await;",
                "ha_cycle(&mut ha, &mut current_loop_wait, &mut interval, &app_state_clone, &members_tx).await;",
            ],
            "{msg}"
        );
        let cycle = prod_code
            .split("async fn ha_cycle(")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .expect("ha_cycle not found");
        assert_eq!(
            awaits_in(cycle),
            vec!["let result = ha.run_cycle_bounded().await;", ".await;"],
            "{msg}"
        );
        // The only other await: the API state write lock.
        assert!(cycle.contains("app_state\n        .update(|s| {"));
        let keep_running = prod_code
            .split("// Keep-running loop")
            .nth(1)
            .and_then(|s| s.split("\n}\n").next())
            .expect("keep-running loop not found");
        assert_eq!(
            awaits_in(keep_running),
            vec![
                "ha_cycle(ha, &mut current_loop_wait, &mut interval, app_state, members_tx).await;",
                "let outcome = ha.continue_shutdown().await;",
            ],
            "{msg}"
        );
        assert!(keep_running.contains("_ = interval.tick() => {"));
        assert!(keep_running.contains("_ = retry_now.notified() => {"));
    }

    /// The proxy refresher applies the published member list and ends when the
    /// HA loop drops the sender.
    #[tokio::test]
    async fn test_refresh_proxy_backends_follows_published_members() {
        let proxy = Arc::new(PgProxy::new(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        ));
        let (tx, rx) = tokio::sync::watch::channel(Vec::<Member>::new());
        let task = tokio::spawn(refresh_proxy_backends(rx, proxy.clone(), 8008, false));
        tx.send_replace(vec![Member {
            name: "node1".to_string(),
            conn_url: "host=10.0.0.1 port=5433".to_string(),
            api_url: String::new(),
            state: MemberState::Running,
            role: MemberRole::Primary,
            wal_position: None,
            timeline: None,
            tags: Default::default(),
            version: None,
            rewind_check: false,
            lineage: None,
            watchdog_failed: false,
            node_id: None,
            quorum_settled: None,
            parameter_overrides: Vec::new(),
        }]);
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("refresher did not end after the sender was dropped")
            .unwrap();
        let upstream = proxy.upstream_handle();
        let state = upstream.read().await;
        let primary = state.primary().expect("primary backend registered");
        assert_eq!(primary.name, "node1");
        assert_eq!(primary.addr, "10.0.0.1:5433".parse::<SocketAddr>().unwrap());
        assert_eq!(primary.api_url, "http://10.0.0.1:8008");
    }

    /// A member record that still says `http://` is probed with `https://`
    /// once this node is serving REST over TLS.
    #[tokio::test]
    async fn test_refresh_proxy_backends_rewrites_scheme_for_rest_tls() {
        let proxy = Arc::new(PgProxy::new(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        ));
        let (tx, rx) = tokio::sync::watch::channel(Vec::<Member>::new());
        let task = tokio::spawn(refresh_proxy_backends(rx, proxy.clone(), 8008, true));
        tx.send_replace(vec![Member {
            name: "node1".to_string(),
            conn_url: "host=10.0.0.1 port=5433".to_string(),
            api_url: "http://10.0.0.1:8008".to_string(),
            state: MemberState::Running,
            role: MemberRole::Primary,
            wal_position: None,
            timeline: None,
            tags: Default::default(),
            version: None,
            rewind_check: false,
            lineage: None,
            watchdog_failed: false,
            node_id: None,
            quorum_settled: None,
            parameter_overrides: Vec::new(),
        }]);
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("refresher did not end after the sender was dropped")
            .unwrap();
        let upstream = proxy.upstream_handle();
        let state = upstream.read().await;
        let primary = state.primary().expect("primary backend registered");
        assert_eq!(primary.api_url, "https://10.0.0.1:8008");
    }

    #[test]
    fn test_health_client_loads_dev_cluster_mtls_material() {
        use pg_ha_core::config::RestApiTlsConfig;
        let root = concat!(env!("CARGO_MANIFEST_DIR"), "/docker/tls");
        let tls = RestApiTlsConfig {
            cert: format!("{root}/server.crt").into(),
            key: format!("{root}/server.key").into(),
            ca_cert: Some(format!("{root}/ca.crt").into()),
            require_client_cert: true,
        };
        pg_ha_proxy::build_health_client(Some(&tls), std::time::Duration::from_secs(5))
            .expect("dev cluster REST PEMs should load");
    }

    #[test]
    fn test_bug_condition_loop_wait_dynamic_update() {
        let source = include_str!("main.rs");

        // Only examine production code
        let prod_code = source.split("#[cfg(test)]").next().unwrap_or(source);

        // The fix should include logic that detects loop_wait changes and
        // recreates/resets the interval. Look for telltale patterns:
        let has_dynamic_interval = prod_code.contains("current_loop_wait")
            || prod_code.contains("loop_wait_changed")
            || (prod_code.contains("ha.config().loop_wait")
                && prod_code.contains("interval = tokio::time::interval"));

        assert!(
            has_dynamic_interval,
            "BUG DETECTED: HA loop interval is created once at startup and never updated.\n\
             When `loop_wait` is changed via PATCH /config, the interval keeps the old value.\n\
             Fix: after each run_cycle(), compare ha.config().loop_wait with current interval \
             period and recreate interval if changed."
        );
    }

    // ─────────────────────────────────────────────────────────────────────
    // Raft RPC server-side mTLS (client certificate verification)
    //
    // `build_mtls_server_config` must fail fast when require_client_cert is
    // set but ca_cert is missing, and the resulting ServerConfig must reject a
    // client certificate signed by an untrusted CA while accepting one signed
    // by the configured CA.
    // ─────────────────────────────────────────────────────────────────────

    use pg_ha_core::config::RaftTlsConfig;

    /// Fail fast when require_client_cert is true but ca_cert is not configured.
    #[test]
    fn test_mtls_config_requires_ca_cert() {
        let tls_cfg = RaftTlsConfig {
            cert: PathBuf::from("/nonexistent/server.crt"),
            key: PathBuf::from("/nonexistent/server.key"),
            ca_cert: None,
            client_cert: None,
            client_key: None,
            require_client_cert: Some(true),
        };
        let err = build_mtls_server_config(
            &tls_cfg.cert,
            &tls_cfg.key,
            tls_cfg.ca_cert.as_deref(),
            "raft.tls",
        )
        .expect_err("missing ca_cert must be rejected");
        assert!(
            err.to_string().contains("ca_cert"),
            "error should mention the missing ca_cert, got: {err}"
        );
    }

    /// Fail fast when ca_cert points at an unreadable path.
    #[test]
    fn test_mtls_config_unreadable_ca_cert() {
        let tls_cfg = RaftTlsConfig {
            cert: PathBuf::from("/nonexistent/server.crt"),
            key: PathBuf::from("/nonexistent/server.key"),
            ca_cert: Some(PathBuf::from("/nonexistent/ca.crt")),
            client_cert: None,
            client_key: None,
            require_client_cert: Some(true),
        };
        let err = build_mtls_server_config(
            &tls_cfg.cert,
            &tls_cfg.key,
            tls_cfg.ca_cert.as_deref(),
            "raft.tls",
        )
        .expect_err("unreadable ca_cert must be rejected");
        assert!(
            err.to_string().contains("Failed to read ca_cert"),
            "error should report the unreadable ca_cert, got: {err}"
        );
    }

    // Helpers for the handshake test: generate a CA and a leaf cert with openssl.
    fn openssl_available() -> bool {
        std::process::Command::new("openssl")
            .arg("version")
            .output()
            .map(|o| o.status.success())
            .unwrap_or(false)
    }

    fn run_openssl(args: &[&str]) {
        let status = std::process::Command::new("openssl")
            .args(args)
            .status()
            .expect("failed to spawn openssl");
        assert!(status.success(), "openssl {args:?} failed");
    }

    /// Generate a self-signed CA (`<name>-ca.crt`/`.key`) and a leaf cert
    /// (`<name>.crt`/`.key`) signed by it, under `dir`. The leaf carries a SAN
    /// matching `cn` and both server+client EKUs so it validates in a real
    /// rustls handshake in either role.
    fn gen_ca_and_leaf(dir: &std::path::Path, name: &str, cn: &str) {
        let p = |suffix: &str| {
            dir.join(format!("{name}{suffix}"))
                .to_str()
                .unwrap()
                .to_string()
        };
        // CA key + self-signed CA cert
        run_openssl(&["genrsa", "-out", &p("-ca.key"), "2048"]);
        run_openssl(&[
            "req",
            "-x509",
            "-new",
            "-nodes",
            "-key",
            &p("-ca.key"),
            "-sha256",
            "-days",
            "1",
            "-subj",
            &format!("/CN={cn}-ca"),
            "-out",
            &p("-ca.crt"),
        ]);
        // Extension file: SAN + EKU required by webpki for leaf validation.
        let ext_path = dir.join(format!("{name}.ext"));
        std::fs::write(
            &ext_path,
            format!(
                "subjectAltName=DNS:{cn}\n\
                 extendedKeyUsage=serverAuth,clientAuth\n\
                 basicConstraints=CA:FALSE\n"
            ),
        )
        .unwrap();
        // Leaf key + CSR + CA-signed leaf cert
        run_openssl(&["genrsa", "-out", &p(".key"), "2048"]);
        run_openssl(&[
            "req",
            "-new",
            "-key",
            &p(".key"),
            "-subj",
            &format!("/CN={cn}"),
            "-out",
            &p(".csr"),
        ]);
        run_openssl(&[
            "x509",
            "-req",
            "-in",
            &p(".csr"),
            "-CA",
            &p("-ca.crt"),
            "-CAkey",
            &p("-ca.key"),
            "-CAcreateserial",
            "-days",
            "1",
            "-sha256",
            "-extfile",
            ext_path.to_str().unwrap(),
            "-out",
            &p(".crt"),
        ]);
    }

    fn load_certs(path: &std::path::Path) -> Vec<rustls_pki_types::CertificateDer<'static>> {
        let pem = std::fs::read(path).unwrap();
        rustls_pemfile::certs(&mut pem.as_slice())
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    fn load_key(path: &std::path::Path) -> rustls_pki_types::PrivateKeyDer<'static> {
        let pem = std::fs::read(path).unwrap();
        rustls_pemfile::private_key(&mut pem.as_slice())
            .unwrap()
            .unwrap()
    }

    /// End-to-end: the ServerConfig built by `build_mtls_server_config` accepts a
    /// client cert signed by the configured CA and rejects one signed by a
    /// different CA. Runs a real rustls handshake in-memory (no sockets).
    #[test]
    fn test_mtls_accepts_trusted_and_rejects_untrusted_client() {
        if !openssl_available() {
            eprintln!("skipping mTLS handshake test: openssl not available");
            return;
        }
        let _ = rustls::crypto::ring::default_provider().install_default();

        let dir = std::env::temp_dir().join(format!("pg-ha-mtls-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        // Server CA + server leaf; a separate client CA + client leaf (trusted);
        // and an unrelated "rogue" CA + leaf (untrusted by the server).
        gen_ca_and_leaf(&dir, "server", "pg-ha-server");
        gen_ca_and_leaf(&dir, "client", "pg-ha-client");
        gen_ca_and_leaf(&dir, "rogue", "pg-ha-rogue");

        // Server trusts the *client* CA for verifying presented client certs.
        let tls_cfg = RaftTlsConfig {
            cert: dir.join("server.crt"),
            key: dir.join("server.key"),
            ca_cert: Some(dir.join("client-ca.crt")),
            client_cert: None,
            client_key: None,
            require_client_cert: Some(true),
        };
        let server_config = build_mtls_server_config(
            &tls_cfg.cert,
            &tls_cfg.key,
            tls_cfg.ca_cert.as_deref(),
            "raft.tls",
        )
        .expect("valid mTLS server config should build");
        let server_config = Arc::new(server_config);

        // Client trusts the server CA (so it validates the server cert).
        let mut server_roots = rustls::RootCertStore::empty();
        for c in load_certs(&dir.join("server-ca.crt")) {
            server_roots.add(c).unwrap();
        }

        let build_client_config = |cert: &str, key: &str| {
            rustls::ClientConfig::builder()
                .with_root_certificates(server_roots.clone())
                .with_client_auth_cert(load_certs(&dir.join(cert)), load_key(&dir.join(key)))
                .unwrap()
        };

        let server_name = rustls_pki_types::ServerName::try_from("pg-ha-server").unwrap();

        // Drive a handshake between in-memory client/server connections.
        let do_handshake = |client_cfg: rustls::ClientConfig| -> Result<(), rustls::Error> {
            let mut server = rustls::ServerConnection::new(server_config.clone()).unwrap();
            let mut client =
                rustls::ClientConnection::new(Arc::new(client_cfg), server_name.clone()).unwrap();
            // Pump bytes back and forth until both sides finish or error.
            for _ in 0..16 {
                let mut buf = Vec::new();
                client.write_tls(&mut buf).ok();
                if !buf.is_empty() {
                    server.read_tls(&mut buf.as_slice()).unwrap();
                    server.process_new_packets()?;
                }
                let mut buf2 = Vec::new();
                server.write_tls(&mut buf2).ok();
                if !buf2.is_empty() {
                    client.read_tls(&mut buf2.as_slice()).unwrap();
                    client.process_new_packets()?;
                }
                if !client.is_handshaking() && !server.is_handshaking() {
                    return Ok(());
                }
            }
            Err(rustls::Error::General("handshake did not complete".into()))
        };

        // Trusted client (signed by client-ca) must succeed.
        let trusted = build_client_config("client.crt", "client.key");
        assert!(
            do_handshake(trusted).is_ok(),
            "client cert signed by the configured CA should be accepted"
        );

        // Untrusted client (signed by rogue CA) must be rejected by the server.
        let rogue = build_client_config("rogue.crt", "rogue.key");
        assert!(
            do_handshake(rogue).is_err(),
            "client cert signed by an untrusted CA must be rejected"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    // ─── REST API TLS uses the shared mTLS builder ───

    use pg_ha_core::config::RestApiTlsConfig;

    /// REST mTLS fails fast at startup when require_client_cert is set but
    /// restapi.tls.ca_cert is missing — the error names the REST config block.
    #[test]
    fn test_rest_mtls_config_requires_ca_cert() {
        let tls_cfg = RestApiTlsConfig {
            cert: PathBuf::from("/nonexistent/server.crt"),
            key: PathBuf::from("/nonexistent/server.key"),
            ca_cert: None,
            require_client_cert: true,
        };
        let err = build_mtls_server_config(
            &tls_cfg.cert,
            &tls_cfg.key,
            tls_cfg.ca_cert.as_deref(),
            "restapi.tls",
        )
        .expect_err("missing ca_cert must be rejected for REST mTLS");
        assert!(
            err.to_string().contains("restapi.tls.ca_cert"),
            "error should name the REST config block, got: {err}"
        );
    }

    /// REST mTLS ServerConfig builds from a test CA + server leaf: proves the
    /// REST path wires the shared verifier/builder correctly.
    #[test]
    fn test_rest_mtls_server_config_builds_from_test_ca() {
        if !openssl_available() {
            eprintln!("skipping REST mTLS build test: openssl not available");
            return;
        }
        let _ = rustls::crypto::ring::default_provider().install_default();

        let dir = std::env::temp_dir().join(format!("pg-ha-rest-mtls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        gen_ca_and_leaf(&dir, "server", "pg-ha-rest");
        gen_ca_and_leaf(&dir, "client", "pg-ha-rest-client");

        let tls_cfg = RestApiTlsConfig {
            cert: dir.join("server.crt"),
            key: dir.join("server.key"),
            ca_cert: Some(dir.join("client-ca.crt")),
            require_client_cert: true,
        };
        let built = build_mtls_server_config(
            &tls_cfg.cert,
            &tls_cfg.key,
            tls_cfg.ca_cert.as_deref(),
            "restapi.tls",
        );
        assert!(
            built.is_ok(),
            "REST mTLS ServerConfig should build from a valid test CA: {:?}",
            built.err()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }
}
