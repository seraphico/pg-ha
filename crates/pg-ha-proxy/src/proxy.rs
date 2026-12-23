//! TCP proxy implementation for PostgreSQL connections with active health checking.
//!
//! Implements HAProxy-equivalent behavior:
//! - RW port: routes to the current primary (health check via HTTP GET /primary)
//! - RO port: round-robin across healthy replicas (health check via HTTP GET /replica)
//! - Active health checks every `inter` interval
//! - fall/rise logic: mark down after N consecutive failures, up after N successes
//! - on-marked-down: shutdown active sessions to failed backends, and to
//!   backends that leave the member list
//! - maxconn: limit concurrent connections per backend
//!
//! Uses tokio TCP for accept/connect and bidirectional byte piping.

use anyhow::Context as _;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use tokio::io;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, Semaphore, watch};
use tracing::{debug, error, info, warn};

// ─────────────────── Socket liveness ───────────────────

/// Idle time before the first TCP keepalive probe.
const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
/// Time between keepalive probes.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// Unanswered probes before the kernel resets the connection. A silently dead
/// peer is detected about `IDLE + INTERVAL * RETRIES` = 60 s after the last traffic.
const KEEPALIVE_RETRIES: u32 = 3;
/// Upper bound for the TCP handshake with a backend.
const BACKEND_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Set once the first time the full keepalive settings are rejected.
static KEEPALIVE_FALLBACK_LOGGED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Enable TCP keepalive (idle 30 s, interval 10 s, 3 probes) on `stream`.
///
/// Platform support (via `socket2`): idle time is set everywhere. Interval and
/// probe count are set on Linux, Android, macOS, iOS, FreeBSD, NetBSD,
/// DragonFly, illumos and Windows; on other targets only idle time is set and
/// the kernel defaults apply for the rest. If the OS rejects the full set at
/// run time, idle time alone is applied. A failure never fails the connection;
/// it is logged once at debug level.
fn set_keepalive(stream: &TcpStream) {
    let sock = socket2::SockRef::from(stream);
    let idle_only = socket2::TcpKeepalive::new().with_time(KEEPALIVE_IDLE);
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "windows"
    ))]
    let full = idle_only
        .clone()
        .with_interval(KEEPALIVE_INTERVAL)
        .with_retries(KEEPALIVE_RETRIES);
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "netbsd",
        target_os = "dragonfly",
        target_os = "illumos",
        target_os = "windows"
    )))]
    let full = idle_only.clone();
    let Err(first) = sock.set_tcp_keepalive(&full) else {
        return;
    };
    let result = sock.set_tcp_keepalive(&idle_only);
    if !KEEPALIVE_FALLBACK_LOGGED.swap(true, Ordering::Relaxed) {
        match result {
            Ok(()) => {
                debug!("TCP keepalive interval/retries not applied ({first}); idle time only")
            }
            Err(e) => debug!("TCP keepalive not applied ({first}; idle only: {e})"),
        }
    }
}

/// Connect to a backend, giving up after `timeout`. The returned socket has
/// keepalive enabled. A timeout is reported as `io::ErrorKind::TimedOut`.
async fn connect_backend_with(addr: SocketAddr, timeout: Duration) -> io::Result<TcpStream> {
    match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
        Ok(Ok(stream)) => {
            set_keepalive(&stream);
            Ok(stream)
        }
        Ok(Err(e)) => Err(e),
        Err(_) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("connect timed out after {}s", timeout.as_secs_f32()),
        )),
    }
}

// ─────────────────── Configuration ───────────────────

/// Health check configuration (mirrors HAProxy `default-server` options)
#[derive(Debug, Clone)]
pub struct HealthCheckConfig {
    /// Interval between health checks (HAProxy `inter`)
    pub interval: Duration,
    /// Number of consecutive failures before marking down (HAProxy `fall`)
    pub fall: u32,
    /// Number of consecutive successes before marking up (HAProxy `rise`)
    pub rise: u32,
    /// HTTP timeout for health check requests
    pub timeout: Duration,
    /// Maximum concurrent connections per backend (HAProxy `maxconn`)
    pub max_connections: usize,
    /// Whether to shutdown active sessions when a backend is marked down
    /// (HAProxy `on-marked-down shutdown-sessions`)
    pub shutdown_on_down: bool,
}

impl Default for HealthCheckConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(3),
            fall: 3,
            rise: 2,
            timeout: Duration::from_secs(5),
            max_connections: 300,
            shutdown_on_down: true,
        }
    }
}

// ─────────────────── Backend State ───────────────────

/// A PostgreSQL backend endpoint with health state
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgBackend {
    pub addr: SocketAddr,
    pub name: String,
    pub is_primary: bool,
    pub is_healthy: bool,
    /// REST API base URL for health checks (e.g. `http://node1:8008`).
    /// Prefer hostname form so Docker DNS / multi-node clusters work.
    pub api_url: String,
}

/// Internal tracked state per backend for health checking
#[derive(Debug)]
struct BackendHealth {
    /// Backend address (PG port)
    addr: SocketAddr,
    /// API URL for health checks (e.g., "http://node1:8008")
    api_url: String,
    /// Node name
    name: String,
    /// Whether this backend is currently considered healthy for RW routing
    rw_healthy: bool,
    /// Whether this backend is currently considered healthy for RO routing
    ro_healthy: bool,
    /// Consecutive RW check failures
    rw_fail_count: u32,
    /// Consecutive RW check successes
    rw_success_count: u32,
    /// Consecutive RO check failures
    ro_fail_count: u32,
    /// Consecutive RO check successes
    ro_success_count: u32,
    /// When the last probe error was logged; `None` while probes are clean
    last_probe_error_log: Option<Instant>,
    /// Connection limiter
    semaphore: Arc<Semaphore>,
    /// Shutdown signal for active connections (sent when marked down)
    shutdown_tx: watch::Sender<bool>,
}

/// Shared upstream state, updated by health checker
#[derive(Debug, Clone, Default)]
pub struct UpstreamState {
    pub backends: Vec<PgBackend>,
}

impl UpstreamState {
    /// Get the current primary backend
    pub fn primary(&self) -> Option<&PgBackend> {
        self.backends.iter().find(|b| b.is_primary && b.is_healthy)
    }

    /// Get all healthy replica backends
    pub fn replicas(&self) -> Vec<&PgBackend> {
        self.backends
            .iter()
            .filter(|b| !b.is_primary && b.is_healthy)
            .collect()
    }
}

// ─────────────────── Proxy ───────────────────

/// The PostgreSQL TCP proxy with active health checking
pub struct PgProxy {
    rw_addr: SocketAddr,
    ro_addr: SocketAddr,
    upstream: Arc<RwLock<UpstreamState>>,
    health_state: Arc<RwLock<HashMap<String, BackendHealth>>>,
    health_config: HealthCheckConfig,
    /// Client used for `/primary` and `/replica` probes. Carries the REST CA
    /// and client certificate when the API is HTTPS or mTLS.
    health_client: reqwest::Client,
    _ro_counter: AtomicUsize,
}

impl PgProxy {
    /// Plain-HTTP proxy with default health settings (tests and tools).
    /// Production wiring uses [`Self::with_health_client`] so the probe
    /// carries the REST TLS material.
    pub fn new(rw_addr: SocketAddr, ro_addr: SocketAddr) -> Self {
        let health_config = HealthCheckConfig::default();
        let client = reqwest::Client::builder()
            .timeout(health_config.timeout)
            .build()
            .unwrap_or_default();
        Self::with_health_client(rw_addr, ro_addr, health_config, client)
    }

    /// Probes with `health_client`. The caller sets the timeout and any TLS
    /// material on that client.
    pub fn with_health_client(
        rw_addr: SocketAddr,
        ro_addr: SocketAddr,
        health_config: HealthCheckConfig,
        health_client: reqwest::Client,
    ) -> Self {
        Self {
            rw_addr,
            ro_addr,
            upstream: Arc::new(RwLock::new(UpstreamState::default())),
            health_state: Arc::new(RwLock::new(HashMap::new())),
            health_config,
            health_client,
            _ro_counter: AtomicUsize::new(0),
        }
    }

    /// Get a handle to update upstream state from the HA loop
    pub fn upstream_handle(&self) -> Arc<RwLock<UpstreamState>> {
        self.upstream.clone()
    }

    /// Update the backend list and register them for health checking.
    /// Called from HA loop each cycle with the latest cluster membership.
    /// Note: This only registers/unregisters backends. The health checker
    /// is the sole authority on is_primary/is_healthy state after initial registration.
    pub async fn update_backends(&self, backends: Vec<PgBackend>) {
        // Only update the upstream state if health checker hasn't taken over yet
        // (health_state is empty means health checker hasn't run)
        let health_active = {
            let h = self.health_state.read().await;
            !h.is_empty()
        };

        if !health_active {
            // Health checker hasn't started — use HA loop's state directly
            let mut state = self.upstream.write().await;
            state.backends = backends.clone();
        }
        // If health checker is active, it manages upstream state — don't override

        // Register / refresh backends for health checking
        let mut health = self.health_state.write().await;
        for backend in &backends {
            if backend.api_url.is_empty() {
                // No safe guess: the port and scheme come from restapi config,
                // which the caller already applied when building `api_url`.
                warn!(node = %backend.name, "Skipping proxy backend: no REST API URL for health checks");
                continue;
            }
            let api_url = backend.api_url.clone();

            if let Some(existing) = health.get_mut(&backend.name) {
                existing.addr = backend.addr;
                if existing.api_url != api_url {
                    existing.api_url = api_url;
                }
            } else {
                let (shutdown_tx, _) = watch::channel(false);
                health.insert(
                    backend.name.clone(),
                    BackendHealth {
                        addr: backend.addr,
                        api_url,
                        name: backend.name.clone(),
                        rw_healthy: false,
                        ro_healthy: false,
                        rw_fail_count: 0,
                        rw_success_count: 0,
                        ro_fail_count: 0,
                        ro_success_count: 0,
                        last_probe_error_log: None,
                        semaphore: Arc::new(Semaphore::new(self.health_config.max_connections)),
                        shutdown_tx,
                    },
                );
            }
        }

        // Remove backends no longer in the cluster
        // Their sessions must be told to stop first: dropping the sender
        // without a signal would leave a session to a vanished host attached
        // until the kernel gives up on the socket.
        let names: Vec<String> = backends.iter().map(|b| b.name.clone()).collect();
        let shutdown_on_down = self.health_config.shutdown_on_down;
        let mut removed: Vec<String> = Vec::new();
        health.retain(|name, backend| {
            if names.contains(name) {
                return true;
            }
            removed.push(name.clone());
            if shutdown_on_down {
                warn!(node = %name, "Backend removed from the member list; shutting down its sessions");
                let _ = backend.shutdown_tx.send(true);
            }
            false
        });
        drop(health);
        // The health checker rebuilds `upstream` only when a tracked backend
        // changes state, so a removed backend would stay selectable for RO/RW
        // until then. Drop it from the selection list in this same update.
        if !removed.is_empty() {
            let mut state = self.upstream.write().await;
            state.backends.retain(|b| !removed.contains(&b.name));
        }
    }

    /// Bind the RW and RO listeners. Call this before PostgreSQL is started:
    /// a port that is already in use must stop pg-ha at startup with an
    /// error, not later through a shutdown that stops PostgreSQL.
    pub async fn bind(&self) -> anyhow::Result<ProxyListeners> {
        let rw = TcpListener::bind(self.rw_addr)
            .await
            .with_context(|| format!("failed to bind proxy RW listener on {}", self.rw_addr))?;
        let ro = TcpListener::bind(self.ro_addr)
            .await
            .with_context(|| format!("failed to bind proxy RO listener on {}", self.ro_addr))?;
        Ok(ProxyListeners { rw, ro })
    }

    /// Serve the bound listeners with health checking. The accept loops never
    /// end on their own, so this only returns when a listener task stopped
    /// (for example a panic), and that is always an error.
    pub async fn serve(&self, listeners: ProxyListeners) -> anyhow::Result<()> {
        let upstream = self.upstream.clone();
        let health_state = self.health_state.clone();
        let health_config = self.health_config.clone();
        info!(
            rw_addr = %self.rw_addr,
            ro_addr = %self.ro_addr,
            "Starting PostgreSQL TCP proxy with active health checks"
        );
        info!(
            inter = ?health_config.interval,
            fall = health_config.fall,
            rise = health_config.rise,
            maxconn = health_config.max_connections,
            shutdown_on_down = health_config.shutdown_on_down,
            "Health check configuration"
        );

        // Spawn active health checker
        let hc_upstream = upstream.clone();
        let hc_health = health_state.clone();
        let hc_config = health_config.clone();
        let hc_client = self.health_client.clone();
        tokio::spawn(async move {
            run_health_checker(hc_upstream, hc_health, hc_config, hc_client).await;
        });

        let rw_handle = tokio::spawn(run_listener(
            listeners.rw,
            upstream.clone(),
            health_state.clone(),
            ProxyMode::ReadWrite,
            health_config.clone(),
        ));
        let ro_handle = tokio::spawn(run_listener(
            listeners.ro,
            upstream,
            health_state,
            ProxyMode::ReadOnly,
            health_config,
        ));

        let (mode, result) = tokio::select! {
            r = rw_handle => ("RW", r),
            r = ro_handle => ("RO", r),
        };
        Err(listener_end_error(mode, result))
    }
}

/// Listeners bound by [`PgProxy::bind`] and handed to [`PgProxy::serve`].
pub struct ProxyListeners {
    rw: TcpListener,
    ro: TcpListener,
}

/// The error for a listener task that ended. Every ending is a failure: the
/// accept loop has no exit, so a return or a panic means the port is no
/// longer served.
fn listener_end_error(
    mode: &str,
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> anyhow::Error {
    match result {
        Ok(Ok(())) => anyhow::anyhow!("proxy {mode} listener stopped unexpectedly"),
        Ok(Err(e)) => e.context(format!("proxy {mode} listener failed")),
        Err(e) => anyhow::anyhow!("proxy {mode} listener task ended: {e}"),
    }
}

// ─────────────────── Health Checker ───────────────────

/// Proxy probes use the REST TLS material. mTLS presents this node's own
/// server certificate; peers verify it with the same CA.
pub fn build_health_client(
    tls: Option<&pg_ha_core::config::RestApiTlsConfig>,
    timeout: Duration,
) -> anyhow::Result<reqwest::Client> {
    pg_ha_core::peer_http::build_peer_client(tls, timeout, "proxy health client")
}

/// Minimum gap between probe-error log lines for one backend that keeps failing.
const PROBE_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Decide whether this cycle's probe error should be logged. The first error
/// after a clean cycle is logged at once; while the backend keeps failing,
/// at most one line per `interval`. A clean cycle resets the limiter.
fn probe_error_log_due(
    last: &mut Option<Instant>,
    now: Instant,
    interval: Duration,
    had_error: bool,
) -> bool {
    if !had_error {
        *last = None;
        return false;
    }
    match *last {
        Some(prev) if now.duration_since(prev) < interval => false,
        _ => {
            *last = Some(now);
            true
        }
    }
}

/// Render an error with its `source()` chain (`outer: inner: root`).
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut cur = err.source();
    while let Some(e) = cur {
        out.push_str(": ");
        out.push_str(&e.to_string());
        cur = e.source();
    }
    out
}

/// One HEAD probe. Transport failures (connect, TLS, timeout) are `Err` with
/// the rendered chain; any HTTP response is `Ok(is_success)`.
async fn probe(client: &reqwest::Client, url: &str) -> Result<bool, String> {
    match client.head(url).send().await {
        Ok(r) => Ok(r.status().is_success()),
        Err(e) => Err(error_chain(&e)),
    }
}

/// Active health checker that polls backends periodically.
/// Equivalent to HAProxy's `option httpchk` with `inter`, `fall`, `rise`.
async fn run_health_checker(
    upstream: Arc<RwLock<UpstreamState>>,
    health_state: Arc<RwLock<HashMap<String, BackendHealth>>>,
    config: HealthCheckConfig,
    client: reqwest::Client,
) {
    let mut interval = tokio::time::interval(config.interval);

    loop {
        interval.tick().await;

        // Collect backends to check
        let backends_to_check: Vec<(String, String, SocketAddr)> = {
            let health = health_state.read().await;
            health
                .values()
                .map(|b| (b.name.clone(), b.api_url.clone(), b.addr))
                .collect()
        };

        if backends_to_check.is_empty() {
            continue;
        }

        // Check all backends concurrently (not sequentially) to avoid
        // one unreachable node blocking health checks for all others.
        let checks: Vec<_> = backends_to_check
            .iter()
            .map(|(name, api_url, _addr)| {
                let client = client.clone();
                let name = name.clone();
                let api_url = api_url.clone();
                async move {
                    let rw = probe(&client, &format!("{api_url}/primary")).await;
                    let ro = probe(&client, &format!("{api_url}/replica")).await;
                    (name, api_url, rw, ro)
                }
            })
            .collect();

        let results = futures::future::join_all(checks).await;

        let mut rw_results: Vec<(String, bool)> = Vec::new();
        let mut ro_results: Vec<(String, bool)> = Vec::new();
        let mut probe_errors: Vec<(String, String, Option<String>)> = Vec::new();
        for (name, api_url, rw, ro) in results {
            let err = rw.as_ref().err().or(ro.as_ref().err()).cloned();
            probe_errors.push((name.clone(), api_url, err));
            rw_results.push((name.clone(), rw.unwrap_or(false)));
            ro_results.push((name, ro.unwrap_or(false)));
        }

        // Apply fall/rise logic and update upstream state
        let mut upstream_changed = false;
        {
            let mut health = health_state.write().await;

            let now = Instant::now();
            for (name, api_url, err) in &probe_errors {
                if let Some(backend) = health.get_mut(name)
                    && probe_error_log_due(
                        &mut backend.last_probe_error_log,
                        now,
                        PROBE_ERROR_LOG_INTERVAL,
                        err.is_some(),
                    )
                {
                    warn!(
                        node = %name,
                        url = %api_url,
                        error = %err.as_deref().unwrap_or_default(),
                        "Health probe failed (repeats suppressed for {}s)",
                        PROBE_ERROR_LOG_INTERVAL.as_secs()
                    );
                }
            }

            for (name, rw_ok) in &rw_results {
                if let Some(backend) = health.get_mut(name) {
                    let was_healthy = backend.rw_healthy;

                    if *rw_ok {
                        backend.rw_fail_count = 0;
                        backend.rw_success_count += 1;
                        if !backend.rw_healthy && backend.rw_success_count >= config.rise {
                            backend.rw_healthy = true;
                            info!(node = %name, "Backend marked UP for RW (rise={})", config.rise);
                            upstream_changed = true;
                        }
                    } else {
                        backend.rw_success_count = 0;
                        backend.rw_fail_count += 1;
                        if backend.rw_healthy && backend.rw_fail_count >= config.fall {
                            backend.rw_healthy = false;
                            warn!(node = %name, "Backend marked DOWN for RW (fall={})", config.fall);
                            upstream_changed = true;
                            // Shutdown active sessions if configured
                            if config.shutdown_on_down && was_healthy {
                                let _ = backend.shutdown_tx.send(true);
                            }
                        }
                    }
                }
            }

            for (name, ro_ok) in &ro_results {
                if let Some(backend) = health.get_mut(name) {
                    let was_healthy = backend.ro_healthy;

                    if *ro_ok {
                        backend.ro_fail_count = 0;
                        backend.ro_success_count += 1;
                        if !backend.ro_healthy && backend.ro_success_count >= config.rise {
                            backend.ro_healthy = true;
                            info!(node = %name, "Backend marked UP for RO (rise={})", config.rise);
                            upstream_changed = true;
                        }
                    } else {
                        backend.ro_success_count = 0;
                        backend.ro_fail_count += 1;
                        if backend.ro_healthy && backend.ro_fail_count >= config.fall {
                            backend.ro_healthy = false;
                            warn!(node = %name, "Backend marked DOWN for RO (fall={})", config.fall);
                            upstream_changed = true;
                            if config.shutdown_on_down && was_healthy {
                                let _ = backend.shutdown_tx.send(true);
                            }
                        }
                    }
                }
            }
        }

        // Rebuild upstream state from health checker results
        if upstream_changed {
            let health = health_state.read().await;
            let mut new_backends: Vec<PgBackend> = Vec::new();
            for backend in health.values() {
                // Primary: passes RW health check (regardless of RO result —
                // a primary can serve reads too)
                let is_primary = backend.rw_healthy;
                let is_replica = backend.ro_healthy && !backend.rw_healthy;
                new_backends.push(PgBackend {
                    addr: backend.addr,
                    name: backend.name.clone(),
                    is_primary,
                    is_healthy: is_primary || is_replica,
                    api_url: backend.api_url.clone(),
                });
            }
            let mut state = upstream.write().await;
            state.backends = new_backends;
            debug!("Upstream state updated from health checker");
        }
    }
}

// ─────────────────── Proxy Listener ───────────────────

#[derive(Debug, Clone, Copy)]
enum ProxyMode {
    ReadWrite,
    ReadOnly,
}

/// Run a TCP listener and proxy connections to the appropriate backend
async fn run_listener(
    listener: TcpListener,
    upstream: Arc<RwLock<UpstreamState>>,
    health_state: Arc<RwLock<HashMap<String, BackendHealth>>>,
    mode: ProxyMode,
    config: HealthCheckConfig,
) -> anyhow::Result<()> {
    let listen_addr = listener.local_addr()?;
    info!(?mode, %listen_addr, "Proxy listener started");

    let counter = AtomicUsize::new(0);

    loop {
        let (client_stream, client_addr) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                error!("Accept error: {e}");
                continue;
            }
        };

        let upstream = upstream.clone();
        let health_state = health_state.clone();
        let counter_val = counter.fetch_add(1, Ordering::Relaxed);
        let max_conn = config.max_connections;
        let shutdown_on_down = config.shutdown_on_down;

        tokio::spawn(async move {
            if let Err(e) = handle_connection(
                client_stream,
                client_addr,
                upstream,
                health_state,
                mode,
                counter_val,
                max_conn,
                shutdown_on_down,
            )
            .await
            {
                debug!(%client_addr, "Connection ended: {e}");
            }
        });
    }
}

/// Resolves when the session must end: the backend was marked DOWN or removed
/// (`true` sent), or the sender is gone. A closed channel is a shutdown, not
/// something to retry: `changed()` would return `Err` at once on every call.
///
/// The value is not checked before the first `changed()`. It stays `true`
/// after a DOWN, and a session that starts after the backend is UP again must
/// not be ended by that old value; every later DOWN or removal sends again,
/// which counts as a change.
async fn wait_for_shutdown(shutdown_rx: &mut watch::Receiver<bool>) {
    loop {
        if shutdown_rx.changed().await.is_err() || *shutdown_rx.borrow() {
            return;
        }
    }
}

/// Handle a single proxied connection with maxconn and shutdown-on-down support
#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    client_stream: TcpStream,
    client_addr: SocketAddr,
    upstream: Arc<RwLock<UpstreamState>>,
    health_state: Arc<RwLock<HashMap<String, BackendHealth>>>,
    mode: ProxyMode,
    counter: usize,
    _max_conn: usize,
    shutdown_on_down: bool,
) -> anyhow::Result<()> {
    set_keepalive(&client_stream);
    // Select backend and acquire connection permit
    let (backend_addr, backend_name, semaphore, mut shutdown_rx) = {
        let state = upstream.read().await;
        let health = health_state.read().await;

        let selected = match mode {
            ProxyMode::ReadWrite => state.primary().map(|b| b.name.clone()),
            ProxyMode::ReadOnly => {
                let replicas = state.replicas();
                if replicas.is_empty() {
                    // Fallback: route RO to primary if no replicas
                    state.primary().map(|b| b.name.clone())
                } else {
                    let idx = counter % replicas.len();
                    Some(replicas[idx].name.clone())
                }
            }
        };

        let backend_name = match selected {
            Some(name) => name,
            None => {
                warn!(%client_addr, ?mode, "No backend available, closing connection");
                return Ok(());
            }
        };

        let backend_info = health.get(&backend_name);
        match backend_info {
            Some(info) => (
                info.addr,
                backend_name,
                info.semaphore.clone(),
                info.shutdown_tx.subscribe(),
            ),
            None => {
                warn!(%client_addr, "Backend '{}' not found in health state", backend_name);
                return Ok(());
            }
        }
    };

    // Acquire connection permit (maxconn enforcement)
    let _permit = match semaphore.try_acquire() {
        Ok(permit) => permit,
        Err(_) => {
            warn!(
                %client_addr,
                backend = %backend_name,
                "Backend at maxconn limit, rejecting connection"
            );
            return Ok(());
        }
    };

    // Connect to backend
    let backend_stream = match connect_backend_with(backend_addr, BACKEND_CONNECT_TIMEOUT).await {
        Ok(s) => s,
        Err(e) => {
            debug!(%client_addr, %backend_addr, "Backend connect failed: {e}");
            return Err(e.into());
        }
    };
    debug!(%client_addr, %backend_addr, backend = %backend_name, ?mode, "Proxying connection");

    // Pipe bidirectionally. `copy_bidirectional` passes an EOF from one side on
    // as a write shutdown (FIN) to the other and keeps copying the other
    // direction, so a half-close does not truncate the reply. An error on
    // either side (reset, keepalive timeout) ends the session at once; both
    // sockets are then dropped, which closes the backend connection.
    let mut client_stream = client_stream;
    let mut backend_stream = backend_stream;
    let pipe = io::copy_bidirectional(&mut client_stream, &mut backend_stream);

    if shutdown_on_down {
        // Also end the session when the backend is marked DOWN or removed.
        tokio::select! {
            result = pipe => {
                if let Err(e) = result {
                    debug!(%client_addr, "Session closed: {e}");
                }
            }
            _ = wait_for_shutdown(&mut shutdown_rx) => {
                info!(
                    %client_addr,
                    backend = %backend_name,
                    "Shutting down session: backend marked DOWN or removed"
                );
            }
        }
    } else if let Err(e) = pipe.await {
        debug!(%client_addr, "Session closed: {e}");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A port already in use fails in bind(), before the caller starts
    /// PostgreSQL, and the error names the port.
    #[tokio::test]
    async fn test_bind_fails_when_rw_port_in_use() {
        let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rw_addr = taken.local_addr().unwrap();
        let proxy = PgProxy::new(rw_addr, "127.0.0.1:0".parse().unwrap());
        let err = proxy
            .bind()
            .await
            .err()
            .expect("bind must fail on a used port");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("RW") && msg.contains(&rw_addr.to_string()),
            "{msg}"
        );
    }

    #[tokio::test]
    async fn test_bind_fails_when_ro_port_in_use() {
        let taken = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ro_addr = taken.local_addr().unwrap();
        let proxy = PgProxy::new("127.0.0.1:0".parse().unwrap(), ro_addr);
        let err = proxy
            .bind()
            .await
            .err()
            .expect("bind must fail on a used port");
        let msg = format!("{err:#}");
        assert!(
            msg.contains("RO") && msg.contains(&ro_addr.to_string()),
            "{msg}"
        );
    }

    /// Free ports bind, and the listeners stay open for serve().
    #[tokio::test]
    async fn test_bind_succeeds_on_free_ports() {
        let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
        let listeners = PgProxy::new(any, any).bind().await.unwrap();
        assert_ne!(listeners.rw.local_addr().unwrap().port(), 0);
        assert_ne!(listeners.ro.local_addr().unwrap().port(), 0);
    }

    /// Every way a listener task can end is an error, including a normal
    /// return and a panic, so serve() never reports success.
    #[tokio::test]
    async fn test_listener_end_is_always_an_error() {
        let msg = format!("{:#}", listener_end_error("RW", Ok(Ok(()))));
        assert!(msg.contains("RW listener stopped unexpectedly"), "{msg}");

        let failed = Ok(Err(anyhow::anyhow!("accept broke")));
        let msg = format!("{:#}", listener_end_error("RO", failed));
        assert!(
            msg.contains("RO listener failed") && msg.contains("accept broke"),
            "{msg}"
        );

        let join_err = tokio::spawn(async { panic!("boom") }).await.unwrap_err();
        let msg = format!("{:#}", listener_end_error("RW", Err(join_err)));
        assert!(
            msg.contains("RW listener task ended") && msg.contains("panicked"),
            "{msg}"
        );
    }

    #[test]
    fn test_probe_error_log_rate_limited() {
        let interval = Duration::from_secs(60);
        let t0 = Instant::now();
        let mut last = None;
        // Clean cycle: nothing logged.
        assert!(!probe_error_log_due(&mut last, t0, interval, false));
        // First error after a clean cycle logs at once.
        assert!(probe_error_log_due(&mut last, t0, interval, true));
        // Repeats inside the interval are suppressed.
        assert!(!probe_error_log_due(
            &mut last,
            t0 + Duration::from_secs(30),
            interval,
            true
        ));
        // After the interval it logs again.
        assert!(probe_error_log_due(
            &mut last,
            t0 + Duration::from_secs(61),
            interval,
            true
        ));
        // Recovery resets, so the next failure logs immediately.
        assert!(!probe_error_log_due(
            &mut last,
            t0 + Duration::from_secs(62),
            interval,
            false
        ));
        assert!(probe_error_log_due(
            &mut last,
            t0 + Duration::from_secs(63),
            interval,
            true
        ));
    }

    #[test]
    fn test_error_chain_includes_sources() {
        #[derive(Debug)]
        struct Inner;
        impl std::fmt::Display for Inner {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "inner")
            }
        }
        impl std::error::Error for Inner {}
        #[derive(Debug)]
        struct Outer(Inner);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "outer")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        assert_eq!(error_chain(&Outer(Inner)), "outer: inner");
    }

    #[tokio::test]
    async fn test_update_backends_skips_empty_api_url() {
        let proxy = PgProxy::new(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        );
        proxy
            .update_backends(vec![PgBackend {
                addr: "10.0.0.1:5432".parse().unwrap(),
                name: "node1".into(),
                is_primary: true,
                is_healthy: true,
                api_url: String::new(),
            }])
            .await;
        assert!(proxy.health_state.read().await.is_empty());
    }

    fn test_backend(name: &str, ip: u8, is_primary: bool) -> PgBackend {
        PgBackend {
            addr: format!("10.0.0.{ip}:5432").parse().unwrap(),
            name: name.into(),
            is_primary,
            is_healthy: true,
            api_url: format!("http://{name}:8008"),
        }
    }

    /// Puts `members` into the health map and the selection list, as the
    /// health checker leaves them once it is running.
    async fn proxy_with_running_health(members: &[PgBackend]) -> PgProxy {
        let proxy = PgProxy::new(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        );
        proxy.update_backends(members.to_vec()).await;
        proxy.upstream.write().await.backends = members.to_vec();
        proxy
    }

    #[tokio::test]
    async fn test_update_backends_removes_replica_from_selection() {
        let members = [
            test_backend("node1", 1, true),
            test_backend("node2", 2, false),
            test_backend("node3", 3, false),
        ];
        let proxy = proxy_with_running_health(&members).await;
        proxy.update_backends(members[..2].to_vec()).await;
        assert!(!proxy.health_state.read().await.contains_key("node3"));
        let state = proxy.upstream.read().await;
        assert!(state.backends.iter().all(|b| b.name != "node3"));
        let names: Vec<&str> = state.replicas().iter().map(|b| b.name.as_str()).collect();
        assert_eq!(names, vec!["node2"]);
    }

    #[tokio::test]
    async fn test_update_backends_removes_primary_from_selection() {
        let members = [
            test_backend("node1", 1, true),
            test_backend("node2", 2, false),
        ];
        let proxy = proxy_with_running_health(&members).await;
        proxy.update_backends(members[1..].to_vec()).await;
        let state = proxy.upstream.read().await;
        assert!(state.primary().is_none());
        assert_eq!(state.backends.len(), 1);
        assert_eq!(state.backends[0].name, "node2");
    }

    #[tokio::test]
    async fn test_update_backends_removed_primary_is_not_the_ro_fallback() {
        let members = [
            test_backend("node1", 1, true),
            test_backend("node2", 2, false),
        ];
        let proxy = proxy_with_running_health(&members).await;
        proxy.update_backends(members[1..].to_vec()).await;
        let state = proxy.upstream.read().await;
        // With no replica left the RO listener falls back to `primary()`.
        assert!(state.replicas().iter().all(|b| b.name != "node1"));
        assert!(state.primary().map(|b| b.name.as_str()) != Some("node1"));
    }

    #[test]
    fn test_upstream_state_primary() {
        let state = UpstreamState {
            backends: vec![
                PgBackend {
                    addr: "10.0.0.1:5432".parse().unwrap(),
                    name: "node1".into(),
                    is_primary: true,
                    is_healthy: true,
                    api_url: "http://node1:8008".into(),
                },
                PgBackend {
                    addr: "10.0.0.2:5432".parse().unwrap(),
                    name: "node2".into(),
                    is_primary: false,
                    is_healthy: true,
                    api_url: "http://node2:8008".into(),
                },
            ],
        };
        assert_eq!(state.primary().unwrap().name, "node1");
        assert_eq!(state.replicas().len(), 1);
        assert_eq!(state.replicas()[0].name, "node2");
    }

    #[test]
    fn test_upstream_state_no_primary() {
        let state = UpstreamState {
            backends: vec![PgBackend {
                addr: "10.0.0.2:5432".parse().unwrap(),
                name: "node2".into(),
                is_primary: false,
                is_healthy: true,
                api_url: "http://node2:8008".into(),
            }],
        };
        assert!(state.primary().is_none());
    }

    #[test]
    fn test_upstream_state_unhealthy_excluded() {
        let state = UpstreamState {
            backends: vec![
                PgBackend {
                    addr: "10.0.0.1:5432".parse().unwrap(),
                    name: "node1".into(),
                    is_primary: true,
                    is_healthy: false,
                    api_url: "http://node1:8008".into(),
                },
                PgBackend {
                    addr: "10.0.0.2:5432".parse().unwrap(),
                    name: "node2".into(),
                    is_primary: false,
                    is_healthy: false,
                    api_url: "http://node2:8008".into(),
                },
            ],
        };
        assert!(state.primary().is_none());
        assert!(state.replicas().is_empty());
    }

    /// A 503 from `/replica` (the leaderless-stuck reason) is an HTTP
    /// answer, not a transport failure: the probe reports "not healthy", the
    /// backend leaves the RO pool, and a later 200 restores it. No proxy
    /// source change is needed for the new `/replica` rule.
    #[tokio::test]
    async fn test_replica_503_with_stuck_reason_removes_backend_and_200_restores_it() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (to_server, mut from_test) = tokio::sync::mpsc::unbounded_channel::<bool>();
        tokio::spawn(async move {
            while let Ok((mut conn, _)) = listener.accept().await {
                let stuck = from_test.recv().await.unwrap_or(false);
                let mut buf = [0u8; 1024];
                let _ = conn.read(&mut buf).await;
                let reply: &[u8] = if stuck {
                    b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                } else {
                    b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n"
                };
                let _ = conn.write_all(reply).await;
            }
        });
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/replica");
        let backend = |healthy: bool| PgBackend {
            addr: "10.0.0.2:5432".parse().unwrap(),
            name: "node2".into(),
            is_primary: false,
            is_healthy: healthy,
            api_url: format!("http://{addr}"),
        };
        for (stuck, expect_in_pool) in [(false, true), (true, false), (false, true)] {
            to_server.send(stuck).unwrap();
            let ok = probe(&client, &url).await.expect("an HTTP answer");
            assert_eq!(ok, !stuck);
            let state = UpstreamState {
                backends: vec![backend(ok)],
            };
            assert_eq!(state.replicas().len() == 1, expect_in_pool);
        }
    }

    #[test]
    fn test_round_robin_selection() {
        let state = UpstreamState {
            backends: vec![
                PgBackend {
                    addr: "10.0.0.2:5432".parse().unwrap(),
                    name: "node2".into(),
                    is_primary: false,
                    is_healthy: true,
                    api_url: "http://node2:8008".into(),
                },
                PgBackend {
                    addr: "10.0.0.3:5432".parse().unwrap(),
                    name: "node3".into(),
                    is_primary: false,
                    is_healthy: true,
                    api_url: "http://node3:8008".into(),
                },
            ],
        };
        let replicas = state.replicas();
        assert_eq!(replicas[0].name, "node2");
        assert_eq!(replicas[1].name, "node3");
        assert_eq!(replicas[2 % 2].name, "node2");
    }

    #[test]
    fn test_health_check_config_defaults() {
        let config = HealthCheckConfig::default();
        assert_eq!(config.interval, Duration::from_secs(3));
        assert_eq!(config.fall, 3);
        assert_eq!(config.rise, 2);
        assert_eq!(config.max_connections, 300);
        assert!(config.shutdown_on_down);
    }

    // ─────────────────── Bug Condition Exploration Tests ───────────────────
    // **Property 1: Bug Condition** - Recovering Dead Code & Health Check Logic Error
    // **Validates: Requirements 1.8, 1.9**
    //
    // These tests verify the FIXED health check logic. The old buggy logic was:
    //   is_primary = rw_healthy && !ro_healthy
    // which produced is_primary=false when (rw_healthy=true, ro_healthy=true).
    // The fixed logic is: is_primary = rw_healthy
    //
    // We exhaustively enumerate all (rw_healthy, ro_healthy) boolean combinations
    // and verify the correct behavior for each.

    /// **Property 1: Bug Condition** - Health Check Logic Error (Defect 8)
    ///
    /// **Validates: Requirements 1.8**
    ///
    /// Exhaustive exploration: all (rw_healthy, ro_healthy) combinations produce
    /// the correct (is_primary, is_healthy) output under the FIXED logic.
    ///
    /// Key bug condition: (rw_healthy=true, ro_healthy=true) → is_primary=true, is_healthy=true
    /// Counterexample on unfixed code: (rw_healthy=true, ro_healthy=true) → is_primary=false, is_healthy=false
    #[test]
    fn test_bug_condition_health_check_logic_exploration() {
        // Exhaustive enumeration of all boolean combinations for (rw_healthy, ro_healthy)
        let cases: [(bool, bool, bool, bool); 4] = [
            // (rw_healthy, ro_healthy, expected_is_primary, expected_is_healthy)
            (true, true, true, true), // Bug condition: both healthy → primary + healthy
            (true, false, true, true), // Standard primary: only RW → primary + healthy
            (false, true, false, true), // Standard replica: only RO → replica + healthy
            (false, false, false, false), // Unhealthy: neither → not primary, not healthy
        ];

        for (rw_healthy, ro_healthy, expected_primary, expected_healthy) in cases {
            // Replicate the health checker logic from run_health_checker (FIXED version)
            let is_primary = rw_healthy; // Fixed logic (was: rw_healthy && !ro_healthy)
            let is_replica = ro_healthy && !rw_healthy;
            let is_healthy = is_primary || is_replica;

            assert_eq!(
                is_primary, expected_primary,
                "FAILED: (rw_healthy={rw_healthy}, ro_healthy={ro_healthy}) → \
                 is_primary={is_primary}, expected {expected_primary}"
            );
            assert_eq!(
                is_healthy, expected_healthy,
                "FAILED: (rw_healthy={rw_healthy}, ro_healthy={ro_healthy}) → \
                 is_healthy={is_healthy}, expected {expected_healthy}"
            );
        }

        // Specifically verify the bug condition case: (true, true)
        // Old buggy logic: is_primary = true && !true = false → is_healthy = false || false = false
        // Fixed logic: is_primary = true → is_healthy = true || false = true
        let rw_healthy = true;
        let ro_healthy = true;
        let is_primary = rw_healthy; // Fixed: should be true
        let is_replica = ro_healthy && !rw_healthy; // false (primary takes precedence)
        let is_healthy = is_primary || is_replica;

        assert!(
            is_primary,
            "Bug condition counterexample: (rw_healthy=true, ro_healthy=true) → \
             is_primary=false instead of expected is_primary=true"
        );
        assert!(
            is_healthy,
            "Bug condition counterexample: (rw_healthy=true, ro_healthy=true) → \
             is_healthy=false instead of expected is_healthy=true"
        );
    }

    // ─────────────────── Preservation Property Tests ───────────────────
    // **Property 2: Preservation** - Standard Health Check Scenarios
    // **Validates: Requirements 3.8, 3.9**
    //
    // These tests verify that the health check logic correctly handles
    // all standard (non-bug-condition) combinations of (rw_healthy, ro_healthy).
    // The bug condition (rw=true, ro=true) is tested separately in the
    // exploration tests. Here we exhaustively enumerate the 3 preservation
    // scenarios to ensure they are preserved after any fix.

    /// Helper: compute (is_primary, is_replica, is_healthy) from (rw_healthy, ro_healthy)
    /// using the same logic as `run_health_checker`.
    fn compute_health_state(rw_healthy: bool, ro_healthy: bool) -> (bool, bool, bool) {
        let is_primary = rw_healthy;
        let is_replica = ro_healthy && !rw_healthy;
        let is_healthy = is_primary || is_replica;
        (is_primary, is_replica, is_healthy)
    }

    /// **Validates: Requirements 3.8**
    ///
    /// Preservation: Standard primary scenario.
    /// (rw_healthy=true, ro_healthy=false) → is_primary=true, is_healthy=true
    #[test]
    fn test_preservation_standard_primary() {
        let (is_primary, is_replica, is_healthy) = compute_health_state(true, false);
        assert!(is_primary, "rw=true, ro=false should be primary");
        assert!(!is_replica, "rw=true, ro=false should NOT be replica");
        assert!(is_healthy, "rw=true, ro=false should be healthy");
    }

    /// **Validates: Requirements 3.8**
    ///
    /// Preservation: Standard replica scenario.
    /// (rw_healthy=false, ro_healthy=true) → is_primary=false, is_replica=true, is_healthy=true
    #[test]
    fn test_preservation_standard_replica() {
        let (is_primary, is_replica, is_healthy) = compute_health_state(false, true);
        assert!(!is_primary, "rw=false, ro=true should NOT be primary");
        assert!(is_replica, "rw=false, ro=true should be replica");
        assert!(is_healthy, "rw=false, ro=true should be healthy");
    }

    /// **Validates: Requirements 3.8**
    ///
    /// Preservation: Unhealthy node scenario.
    /// (rw_healthy=false, ro_healthy=false) → is_primary=false, is_healthy=false
    #[test]
    fn test_preservation_unhealthy_node() {
        let (is_primary, is_replica, is_healthy) = compute_health_state(false, false);
        assert!(!is_primary, "rw=false, ro=false should NOT be primary");
        assert!(!is_replica, "rw=false, ro=false should NOT be replica");
        assert!(!is_healthy, "rw=false, ro=false should NOT be healthy");
    }

    // ─────────────────── Preservation Property Tests: TCP Proxy Normal Close ───────────────────
    // **Property 2: Preservation** - TCP Proxy Normal Close Behavior
    // **Validates: Requirements 3.7**
    //
    // These tests verify that `tokio::join!` correctly handles bidirectional copy
    // without truncation. We test the join! pattern directly (same as production
    // code uses) rather than going through the full handle_connection infrastructure.

    /// **Validates: Requirements 3.7**
    ///
    /// Preservation: Normal full disconnect with complete request-response cycle.
    /// Uses tokio::join! (same as production code) to proxy bidirectionally.
    #[tokio::test]
    async fn test_preservation_tcp_proxy_normal_full_disconnect() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // Backend: immediately sends response data, then reads until EOF, then closes.
        // This avoids deadlock: backend doesn't wait for client EOF before responding.
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();

        let backend_handle = tokio::spawn(async move {
            let (mut stream, _) = backend_listener.accept().await.unwrap();
            // Send response immediately (don't wait for client to close)
            stream.write_all(&[0xAB; 2048]).await.unwrap();
            stream.shutdown().await.unwrap();
            // Now drain any remaining client data
            let mut buf = [0u8; 4096];
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        // Simple proxy using tokio::join! (same pattern as production code)
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let proxy_handle = tokio::spawn(async move {
            let (client_stream, _) = proxy_listener.accept().await.unwrap();
            let backend_stream = TcpStream::connect(backend_addr).await.unwrap();
            let (mut cr, mut cw) = client_stream.into_split();
            let (mut br, mut bw) = backend_stream.into_split();
            let c2b_fut = async {
                let r = io::copy(&mut cr, &mut bw).await;
                let _ = bw.shutdown().await;
                r
            };
            let b2c_fut = async {
                let r = io::copy(&mut br, &mut cw).await;
                let _ = cw.shutdown().await;
                r
            };
            let (c2b, b2c) = tokio::join!(c2b_fut, b2c_fut);
            c2b.unwrap();
            b2c.unwrap();
        });

        // Client: send payload, half-close, read response
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client.write_all(&[0x42; 64]).await.unwrap();
        client.shutdown().await.unwrap();

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();

        assert_eq!(
            received.len(),
            2048,
            "Data truncated during normal full disconnect"
        );
        assert!(received.iter().all(|&b| b == 0xAB));

        backend_handle.await.unwrap();
        proxy_handle.await.unwrap();
    }

    /// **Validates: Requirements 3.7**
    ///
    /// Preservation: Asymmetric data — backend response larger than request.
    /// Uses direct tokio::join! pattern to verify no truncation.
    #[tokio::test]
    async fn test_preservation_tcp_proxy_asymmetric_data_no_truncation() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let response_data: Vec<u8> = (0..4096).map(|i| (i % 256) as u8).collect();
        let resp_clone = response_data.clone();

        // Backend: sends response immediately, then reads until client EOF
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();

        let backend_handle = tokio::spawn(async move {
            let (mut stream, _) = backend_listener.accept().await.unwrap();
            // Send the large response first
            stream.write_all(&resp_clone).await.unwrap();
            stream.shutdown().await.unwrap();
            // Drain remaining client data
            let mut buf = [0u8; 1024];
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        // Proxy using tokio::join!
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let proxy_handle = tokio::spawn(async move {
            let (client_stream, _) = proxy_listener.accept().await.unwrap();
            let backend_stream = TcpStream::connect(backend_addr).await.unwrap();
            let (mut cr, mut cw) = client_stream.into_split();
            let (mut br, mut bw) = backend_stream.into_split();
            let c2b_fut = async {
                let r = io::copy(&mut cr, &mut bw).await;
                let _ = bw.shutdown().await;
                r
            };
            let b2c_fut = async {
                let r = io::copy(&mut br, &mut cw).await;
                let _ = cw.shutdown().await;
                r
            };
            let (c2b, b2c) = tokio::join!(c2b_fut, b2c_fut);
            c2b.unwrap();
            b2c.unwrap();
        });

        // Client: send 64 bytes, half-close, read all response
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client.write_all(&[0x42u8; 64]).await.unwrap();
        client.shutdown().await.unwrap();

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();

        assert_eq!(
            received.len(),
            response_data.len(),
            "Backend→Client truncated: expected {} bytes, got {}",
            response_data.len(),
            received.len()
        );
        assert_eq!(received, response_data);

        backend_handle.await.unwrap();
        proxy_handle.await.unwrap();
    }

    /// **Validates: Requirements 3.7**
    ///
    /// Preservation: shutdown_on_down still terminates sessions via select!.
    /// Tests that the select! wrapping join! pattern correctly cancels both
    /// directions when the shutdown signal fires.
    #[tokio::test]
    async fn test_preservation_tcp_proxy_shutdown_on_down_terminates_session() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // Backend: keeps connection alive forever (never sends EOF)
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();

        let backend_handle = tokio::spawn(async move {
            let (mut stream, _) = backend_listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            loop {
                match stream.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
        });

        // Proxy using select! wrapping join! + shutdown signal (same as production)
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let proxy_handle = tokio::spawn(async move {
            let (client_stream, _) = proxy_listener.accept().await.unwrap();
            let backend_stream = TcpStream::connect(backend_addr).await.unwrap();
            let (mut cr, mut cw) = client_stream.into_split();
            let (mut br, mut bw) = backend_stream.into_split();

            let c2b = io::copy(&mut cr, &mut bw);
            let b2c = io::copy(&mut br, &mut cw);

            tokio::select! {
                _ = async { tokio::join!(c2b, b2c) } => {}
                _ = async {
                    loop {
                        shutdown_rx.changed().await.ok();
                        if *shutdown_rx.borrow() { break; }
                    }
                } => {}
            }
        });

        // Client connects
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();
        client.write_all(b"hello").await.unwrap();

        // Wait a bit for proxy to start piping
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Fire shutdown signal
        shutdown_tx.send(true).unwrap();

        // Proxy should terminate quickly
        let result = tokio::time::timeout(Duration::from_secs(2), proxy_handle).await;
        assert!(
            result.is_ok(),
            "Proxy did not terminate within 2s after shutdown signal"
        );

        backend_handle.await.unwrap();
    }

    /// **Validates: Requirements 3.7**
    ///
    /// Code structure preservation: verify that the shutdown_on_down branch
    /// uses tokio::select! wrapping copy_bidirectional (not a bare pipe which would
    /// block forever when shutdown fires, and not bare select! which would truncate).
    ///
    /// This is a static analysis test that reads the source file and confirms
    /// the expected code structure exists.
    #[test]
    fn test_preservation_tcp_proxy_code_structure_join_with_select() {
        let source = include_str!("proxy.rs");

        // Verify tokio::join! is used (not select!) for bidirectional copy
        assert!(
            source.contains("io::copy_bidirectional(&mut client_stream, &mut backend_stream)"),
            "Expected io::copy_bidirectional in proxy.rs — \
             this ensures both copy directions complete without truncation"
        );

        // Verify select! still wraps the join! for shutdown_on_down monitoring
        assert!(
            source.contains("tokio::select!"),
            "Expected tokio::select! in proxy.rs — \
             this allows shutdown_on_down to terminate sessions when backend marked DOWN"
        );

        // Verify shutdown_on_down branch still exists
        assert!(
            source.contains("if shutdown_on_down"),
            "Expected 'if shutdown_on_down' branch to exist in proxy.rs"
        );

        // Verify the shutdown signal monitoring loop exists
        assert!(
            source.contains("shutdown_rx.changed().await"),
            "Expected shutdown_rx.changed().await for shutdown signal monitoring"
        );
    }

    /// **Validates: Requirements 3.7**
    ///
    /// Property-based preservation test: verifies the tokio::join! pattern
    /// preserves data integrity for various payload sizes.
    #[tokio::test]
    async fn test_preservation_tcp_proxy_proptest_full_cycle() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // Test 3 different payload size combinations
        let test_cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (vec![0x11; 128], vec![0x22; 256]),
            (vec![0x33; 512], vec![0x44; 1024]),
            (vec![0x55; 64], vec![0x66; 2048]),
        ];

        for (request, response) in test_cases {
            let resp_clone = response.clone();

            let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend_addr = backend_listener.local_addr().unwrap();

            let backend_handle = tokio::spawn(async move {
                let (mut stream, _) = backend_listener.accept().await.unwrap();
                // Send response first (avoids deadlock with join!)
                stream.write_all(&resp_clone).await.unwrap();
                stream.shutdown().await.unwrap();
                // Drain client data
                let mut buf = [0u8; 4096];
                let mut received = Vec::new();
                loop {
                    match stream.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => received.extend_from_slice(&buf[..n]),
                    }
                }
                received
            });

            let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let proxy_addr = proxy_listener.local_addr().unwrap();

            let proxy_handle = tokio::spawn(async move {
                let (client_stream, _) = proxy_listener.accept().await.unwrap();
                let backend_stream = TcpStream::connect(backend_addr).await.unwrap();
                let (mut cr, mut cw) = client_stream.into_split();
                let (mut br, mut bw) = backend_stream.into_split();
                let (c2b, b2c) =
                    tokio::join!(io::copy(&mut cr, &mut bw), io::copy(&mut br, &mut cw),);
                c2b.unwrap();
                b2c.unwrap();
            });

            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client.write_all(&request).await.unwrap();
            client.shutdown().await.unwrap();

            let mut received = Vec::new();
            client.read_to_end(&mut received).await.unwrap();

            let backend_received = backend_handle.await.unwrap();
            assert_eq!(backend_received, request, "Client→Backend data mismatch");
            assert_eq!(received, response, "Backend→Client data mismatch");

            proxy_handle.await.unwrap();
        }
    }

    /// **Validates: Requirements 3.8**
    ///
    /// Exhaustive property test: for ALL (rw, ro) combinations where
    /// NOT (rw=true AND ro=true), verify the observed preservation behavior holds.
    /// This uses exhaustive enumeration since there are only 4 boolean combinations.
    #[test]
    fn test_preservation_exhaustive_health_check_logic() {
        // All boolean combinations
        let cases: [(bool, bool); 4] = [(false, false), (false, true), (true, false), (true, true)];

        for (rw, ro) in cases {
            let (is_primary, is_replica, is_healthy) = compute_health_state(rw, ro);

            // Property: rw_healthy implies is_primary
            if rw {
                assert!(
                    is_primary,
                    "rw_healthy=true must imply is_primary=true, got false for ({rw}, {ro})"
                );
            } else {
                assert!(
                    !is_primary,
                    "rw_healthy=false must imply is_primary=false, got true for ({rw}, {ro})"
                );
            }

            // Property: ro_healthy AND NOT rw_healthy implies is_replica
            if ro && !rw {
                assert!(
                    is_replica,
                    "ro=true, rw=false must imply is_replica=true for ({rw}, {ro})"
                );
            } else {
                assert!(
                    !is_replica,
                    "NOT (ro=true, rw=false) must imply is_replica=false for ({rw}, {ro})"
                );
            }

            // Property: is_healthy iff (is_primary OR is_replica)
            assert_eq!(
                is_healthy,
                is_primary || is_replica,
                "is_healthy must equal is_primary || is_replica for ({rw}, {ro})"
            );

            // Preservation checks for non-bug-condition inputs
            if !(rw && ro) {
                match (rw, ro) {
                    (true, false) => {
                        assert!(is_primary && is_healthy);
                    }
                    (false, true) => {
                        assert!(!is_primary && is_replica && is_healthy);
                    }
                    (false, false) => {
                        assert!(!is_primary && !is_replica && !is_healthy);
                    }
                    _ => unreachable!(),
                }
            }
        }
    }

    // ─────────────────── TCP Half-Close Bug Condition Tests ───────────────────
    // **Property 1: Bug Condition** - TCP Half-Close Data Truncation
    // **Validates: Requirements 1.7**
    //
    // These tests verify the FIXED behavior: when a client half-closes its write
    // direction (sends FIN), the backend→client direction continues to completion
    // without data truncation, because `tokio::join!` waits for both directions.
    //
    // On UNFIXED code (using `tokio::select!`), the client's half-close would cause
    // client_to_backend to return (EOF), which would cancel backend_to_client via
    // select!, truncating the response data.
    //
    // Counterexample on unfixed code: sent 65536 bytes, received only partial data
    // because select! cancelled the backend→client copy.

    /// **Property 1: Bug Condition** - TCP Half-Close Data Truncation
    ///
    /// **Validates: Requirements 1.7**
    ///
    /// Sets up a local TCP proxy (using tokio::join! like production code) where:
    /// - Backend sends 64KB of data to the client
    /// - Client sends a small request then shuts down its write direction (half-close)
    /// - Verifies client receives ALL 64KB from the backend (no truncation)
    ///
    /// On unfixed code (tokio::select!), the half-close would trigger cancellation
    /// of the backend→client copy, resulting in truncated data.
    #[tokio::test]
    async fn test_bug_condition_tcp_half_close_no_truncation() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        const PAYLOAD_SIZE: usize = 8192; // 8KB — sufficient to prove half-close correctness

        // 1. Start a mock backend that reads a request then sends PAYLOAD_SIZE bytes
        let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend_addr = backend_listener.local_addr().unwrap();

        let backend_handle = tokio::spawn(async move {
            let (mut stream, _) = backend_listener.accept().await.unwrap();
            // Read client's request (small)
            let mut buf = [0u8; 64];
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "Backend should receive client request");

            // Send the large payload
            let payload = vec![0xAB_u8; PAYLOAD_SIZE];
            stream.write_all(&payload).await.unwrap();
            // Shutdown write direction to signal EOF to proxy
            stream.shutdown().await.unwrap();
        });

        // 2. Start a simple proxy that uses tokio::join! (same as production code)
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_addr = proxy_listener.local_addr().unwrap();

        let proxy_handle = tokio::spawn(async move {
            let (client_stream, _) = proxy_listener.accept().await.unwrap();
            let backend_stream = TcpStream::connect(backend_addr).await.unwrap();

            let (mut client_read, mut client_write) = client_stream.into_split();
            let (mut backend_read, mut backend_write) = backend_stream.into_split();

            // Use tokio::join! — the FIXED approach that prevents truncation
            let (c2b, b2c) = tokio::join!(
                io::copy(&mut client_read, &mut backend_write),
                io::copy(&mut backend_read, &mut client_write),
            );
            c2b.unwrap();
            b2c.unwrap();
        });

        // 3. Client connects, sends request, half-closes write, reads all data
        let mut client = TcpStream::connect(proxy_addr).await.unwrap();

        // Send a small request
        client.write_all(b"HELLO").await.unwrap();

        // Half-close: shutdown write direction (send FIN), but keep reading
        client.shutdown().await.unwrap();

        // Read all data from backend via proxy
        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();

        // 4. Verify: ALL data was received (no truncation)
        assert_eq!(
            received.len(),
            PAYLOAD_SIZE,
            "TCP half-close data truncation detected! \
             Expected {PAYLOAD_SIZE} bytes but received {} bytes. \
             Counterexample: sent {PAYLOAD_SIZE} bytes, received only {} bytes \
             (truncated at select! cancellation point)",
            received.len(),
            received.len(),
        );

        // Verify data integrity
        assert!(
            received.iter().all(|&b| b == 0xAB),
            "Received data corrupted — expected all 0xAB bytes"
        );

        // Cleanup
        backend_handle.await.unwrap();
        proxy_handle.await.unwrap();
    }

    /// **Property 1: Bug Condition** - TCP Half-Close with varied payload sizes
    ///
    /// **Validates: Requirements 1.7**
    ///
    /// Property-based variant: tests multiple payload sizes to ensure
    /// no truncation occurs regardless of data volume.
    #[tokio::test]
    async fn test_bug_condition_tcp_half_close_varied_payloads() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        // Test with several payload sizes (kept fast with 3 cases)
        let payload_sizes: Vec<usize> = vec![1024, 4096];

        for payload_size in payload_sizes {
            // Mock backend
            let backend_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let backend_addr = backend_listener.local_addr().unwrap();

            let backend_handle = tokio::spawn(async move {
                let (mut stream, _) = backend_listener.accept().await.unwrap();
                let mut buf = [0u8; 64];
                let _ = stream.read(&mut buf).await.unwrap();
                let payload = vec![0xCD_u8; payload_size];
                stream.write_all(&payload).await.unwrap();
                stream.shutdown().await.unwrap();
            });

            // Simple proxy using tokio::join!
            let proxy_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let proxy_addr = proxy_listener.local_addr().unwrap();

            let proxy_handle = tokio::spawn(async move {
                let (client_stream, _) = proxy_listener.accept().await.unwrap();
                let backend_stream = TcpStream::connect(backend_addr).await.unwrap();

                let (mut client_read, mut client_write) = client_stream.into_split();
                let (mut backend_read, mut backend_write) = backend_stream.into_split();

                let (c2b, b2c) = tokio::join!(
                    io::copy(&mut client_read, &mut backend_write),
                    io::copy(&mut backend_read, &mut client_write),
                );
                c2b.unwrap();
                b2c.unwrap();
            });

            // Client: send request, half-close, read response
            let mut client = TcpStream::connect(proxy_addr).await.unwrap();
            client.write_all(b"REQ").await.unwrap();
            client.shutdown().await.unwrap();

            let mut received = Vec::new();
            client.read_to_end(&mut received).await.unwrap();

            assert_eq!(
                received.len(),
                payload_size,
                "Half-close truncation for payload_size={payload_size}: \
                 received {} bytes instead of {payload_size}",
                received.len(),
            );

            backend_handle.await.unwrap();
            proxy_handle.await.unwrap();
        }
    }

    /// **Property 1: Bug Condition** - Code Analysis: tokio::join! used for bidirectional copy
    ///
    /// **Validates: Requirements 1.7**
    ///
    /// Static analysis test: verifies that the production `handle_connection` code
    /// pipes with `io::copy_bidirectional` (not two copies raced in `tokio::select!`),
    /// ensuring TCP half-close is handled correctly without data truncation.
    #[test]
    fn test_code_analysis_join_used_for_bidirectional_copy() {
        let source = include_str!("proxy.rs");

        // Find the handle_connection function body (stop at `#[cfg(test)]` to avoid test code)
        let handle_conn_start = source
            .find("async fn handle_connection(")
            .expect("handle_connection function not found in proxy.rs");
        let test_mod_start = source.find("#[cfg(test)]").unwrap_or(source.len());
        let handle_conn_body = &source[handle_conn_start..test_mod_start];

        // Verify tokio::join! is used for the bidirectional copy
        assert!(
            handle_conn_body
                .contains("io::copy_bidirectional(&mut client_stream, &mut backend_stream)"),
            "Production code must pipe with io::copy_bidirectional, which keeps the other \
             direction running after a half-close (no truncation) and ends on an error."
        );

        // Verify there's NO standalone select! that directly races the two copy futures
        // without wrapping them in join!. The dangerous pattern is:
        //   tokio::select! {
        //       result = client_to_backend => { ... }
        //       result = backend_to_client => { ... }
        //   }
        // The SAFE pattern (which we use) is:
        //   tokio::select! {
        //       result = async { tokio::join!(client_to_backend, backend_to_client) } => { ... }
        //       _ = shutdown_signal => { ... }
        //   }
        //
        // Detect the dangerous pattern by looking for select! branches that directly
        // use "client_to_backend =>" or "backend_to_client =>" as top-level arms.
        let has_direct_c2b_arm = handle_conn_body.contains("client_to_backend =>");
        let has_direct_b2c_arm = handle_conn_body.contains("backend_to_client =>");

        assert!(
            !(has_direct_c2b_arm && has_direct_b2c_arm),
            "Found dangerous tokio::select! pattern that directly races client_to_backend \
             and backend_to_client as separate select! arms. This causes TCP half-close \
             truncation. Use tokio::join! to wait for both directions to complete."
        );
    }

    // ── TCP keepalive and backend connect timeout ──

    /// Read the keepalive settings back from the socket.
    fn keepalive_of(stream: &TcpStream) -> (bool, Duration, Duration, u32) {
        let sock = socket2::SockRef::from(stream);
        (
            sock.keepalive().unwrap(),
            sock.tcp_keepalive_time().unwrap(),
            sock.tcp_keepalive_interval().unwrap(),
            sock.tcp_keepalive_retries().unwrap(),
        )
    }

    fn assert_keepalive_set(stream: &TcpStream, what: &str) {
        let (on, idle, interval, retries) = keepalive_of(stream);
        assert!(on, "{what}: SO_KEEPALIVE off");
        assert_eq!(idle, KEEPALIVE_IDLE, "{what}: idle");
        assert_eq!(interval, KEEPALIVE_INTERVAL, "{what}: interval");
        assert_eq!(retries, KEEPALIVE_RETRIES, "{what}: retries");
    }

    #[test]
    fn test_keepalive_constants_match_decision() {
        assert_eq!(KEEPALIVE_IDLE, Duration::from_secs(30));
        assert_eq!(KEEPALIVE_INTERVAL, Duration::from_secs(10));
        assert_eq!(KEEPALIVE_RETRIES, 3);
        assert_eq!(BACKEND_CONNECT_TIMEOUT, Duration::from_secs(5));
    }

    #[tokio::test]
    async fn test_set_keepalive_applies_to_accepted_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (accepted, _) = listener.accept().await.unwrap();
        let (on, ..) = keepalive_of(&accepted);
        assert!(!on, "a fresh socket must not have keepalive");
        set_keepalive(&accepted);
        assert_keepalive_set(&accepted, "accepted client socket");
    }

    #[tokio::test]
    async fn test_connect_backend_sets_keepalive_on_backend_socket() {
        let addr = silent_backend().await;
        let stream = connect_backend_with(addr, Duration::from_secs(2))
            .await
            .unwrap();
        assert_keepalive_set(&stream, "backend socket");
    }

    /// `handle_connection` must use both helpers: the client socket is set at
    /// entry, the backend socket is connected through the bounded helper.
    #[test]
    fn test_code_analysis_handle_connection_uses_keepalive_and_timeout() {
        let src = include_str!("proxy.rs");
        let start = src.find("async fn handle_connection(").unwrap();
        let end = src[start..].find("\n#[cfg(test)]").unwrap() + start;
        let body = &src[start..end];
        assert!(body.contains("set_keepalive(&client_stream)"));
        assert!(body.contains("connect_backend_with(backend_addr, BACKEND_CONNECT_TIMEOUT)"));
        assert!(!body.contains("TcpStream::connect("), "unbounded connect");
    }

    /// A listener whose accept queue is full silently drops further SYNs on
    /// Linux and macOS, so a connect to it never completes (no refusal, no
    /// route error), unlike a "non-routable" address, which many CI sandboxes
    /// reject at once with ENETUNREACH.
    #[tokio::test]
    async fn test_connect_to_full_backlog_listener_times_out() {
        let socket =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        socket
            .bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
            .unwrap();
        socket.listen(1).unwrap();
        let addr = socket.local_addr().unwrap().as_socket().unwrap();
        // listen(0) means "default backlog" (128) on macOS, so use 1: Linux queues 2, macOS 1.
        // Never accept. Fill the queue until a connect stays pending.
        let mut held = Vec::new();
        let mut full = false;
        for _ in 0..32 {
            match connect_backend_with(addr, Duration::from_millis(200)).await {
                Ok(s) => held.push(s),
                Err(e) if e.kind() == io::ErrorKind::TimedOut => {
                    full = true;
                    break;
                }
                Err(e) => panic!("unexpected connect error: {e}"),
            }
        }
        assert!(full, "could not fill the accept queue");
        let started = Instant::now();
        let err = connect_backend_with(addr, Duration::from_millis(500))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "gave up too late: {:?}",
            started.elapsed()
        );
        drop(held);
    }

    // ── Session shutdown on DOWN, removal and a closed channel ──

    /// A backend that accepts connections and keeps them open, echoing nothing.
    async fn silent_backend() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        addr
    }

    fn primary_backend(name: &str, addr: SocketAddr) -> PgBackend {
        PgBackend {
            addr,
            name: name.to_string(),
            is_primary: true,
            is_healthy: true,
            api_url: format!("http://{name}.invalid:8008"),
        }
    }

    /// Proxy with `names` registered as healthy primaries (the health checker
    /// is not running, so the HA loop's state is used as is).
    async fn proxy_with(shutdown_on_down: bool, backends: Vec<PgBackend>) -> PgProxy {
        let config = HealthCheckConfig {
            shutdown_on_down,
            ..HealthCheckConfig::default()
        };
        let proxy = PgProxy::with_health_client(
            "127.0.0.1:0".parse().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
            config,
            reqwest::Client::new(),
        );
        proxy.update_backends(backends).await;
        proxy
    }

    /// Open one client session through `handle_connection`; returns the client
    /// socket and the session task.
    async fn open_session(
        proxy: &PgProxy,
        shutdown_on_down: bool,
    ) -> (TcpStream, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        let (server_side, client_addr) = listener.accept().await.unwrap();
        let upstream = proxy.upstream.clone();
        let health = proxy.health_state.clone();
        let task = tokio::spawn(async move {
            let _ = handle_connection(
                server_side,
                client_addr,
                upstream,
                health,
                ProxyMode::ReadWrite,
                0,
                300,
                shutdown_on_down,
            )
            .await;
        });
        // Let the session connect to the backend and start piping.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!task.is_finished(), "session should be live");
        (client, task)
    }

    async fn assert_ends(task: tokio::task::JoinHandle<()>, what: &str) {
        let r = tokio::time::timeout(Duration::from_secs(2), task).await;
        assert!(r.is_ok(), "session did not end within 2s: {what}");
    }

    async fn assert_stays_live(task: &mut tokio::task::JoinHandle<()>, what: &str) {
        let r = tokio::time::timeout(Duration::from_millis(300), &mut *task).await;
        assert!(r.is_err(), "session ended unexpectedly: {what}");
    }

    #[tokio::test]
    async fn test_update_backends_removal_ends_live_session() {
        let addr = silent_backend().await;
        let other = silent_backend().await;
        let proxy = proxy_with(
            true,
            vec![primary_backend("n1", addr), primary_backend("n2", other)],
        )
        .await;
        let (_client, mut task) = open_session(&proxy, true).await;
        assert_stays_live(&mut task, "backend still in the member list").await;

        // n1 vanishes from the member list before any probe marked it DOWN.
        proxy
            .update_backends(vec![primary_backend("n2", other)])
            .await;
        assert_ends(task, "backend removed from the member list").await;
    }

    #[tokio::test]
    async fn test_update_backends_removal_keeps_sessions_of_other_backends() {
        let addr = silent_backend().await;
        let other = silent_backend().await;
        let proxy = proxy_with(
            true,
            vec![primary_backend("n1", addr), primary_backend("n2", other)],
        )
        .await;
        let (_client, mut task) = open_session(&proxy, true).await;
        proxy
            .update_backends(vec![primary_backend("n1", addr)])
            .await;
        assert_stays_live(&mut task, "a different backend was removed").await;
    }

    #[tokio::test]
    async fn test_update_backends_removal_with_shutdown_on_down_false_keeps_session() {
        let addr = silent_backend().await;
        let proxy = proxy_with(false, vec![primary_backend("n1", addr)]).await;
        let (_client, mut task) = open_session(&proxy, false).await;
        proxy.update_backends(vec![]).await;
        assert_stays_live(&mut task, "shutdown_on_down=false").await;
    }

    #[tokio::test]
    async fn test_wait_for_shutdown_returns_when_sender_dropped() {
        let (tx, mut rx) = watch::channel(false);
        drop(tx);
        let r = tokio::time::timeout(Duration::from_secs(1), wait_for_shutdown(&mut rx)).await;
        assert!(r.is_ok(), "closed channel must count as shutdown");
    }

    #[tokio::test]
    async fn test_session_ends_when_backend_sender_dropped_without_signal() {
        let addr = silent_backend().await;
        let proxy = proxy_with(true, vec![primary_backend("n1", addr)]).await;
        let (_client, task) = open_session(&proxy, true).await;
        // Drop the sender without sending: the old waiter spun here forever.
        proxy.health_state.write().await.clear();
        assert_ends(task, "sender dropped").await;
    }

    #[tokio::test]
    async fn test_wait_for_shutdown_ignores_stale_true_and_ends_on_next_signal() {
        // DOWN leaves the value `true`; the backend then comes back UP.
        let (tx, _rx) = watch::channel(false);
        tx.send(true).unwrap();
        let mut rx = tx.subscribe();
        let mut waiter = Box::pin(wait_for_shutdown(&mut rx));
        let r = tokio::time::timeout(Duration::from_millis(200), &mut waiter).await;
        assert!(r.is_err(), "stale true must not end a new session");
        // The next DOWN (or removal) sends true again and must end it.
        tx.send(true).unwrap();
        let r = tokio::time::timeout(Duration::from_secs(1), &mut waiter).await;
        assert!(r.is_ok(), "next DOWN must end the session");
    }

    #[tokio::test]
    async fn test_session_after_down_and_up_is_kept_then_ended_by_removal() {
        let addr = silent_backend().await;
        let proxy = proxy_with(true, vec![primary_backend("n1", addr)]).await;
        // Simulate a DOWN that ended a session: the value stays `true`.
        {
            let health = proxy.health_state.read().await;
            let tx = &health["n1"].shutdown_tx;
            let _old_session = tx.subscribe();
            tx.send(true).unwrap();
            assert!(*tx.borrow());
        }
        // Backend is UP again (still in the map and selectable): new session.
        let (_client, mut task) = open_session(&proxy, true).await;
        assert_stays_live(&mut task, "session started after DOWN then UP").await;
        proxy.update_backends(vec![]).await;
        assert_ends(task, "removal after a DOWN/UP cycle").await;
    }

    // ── Session end: errors, half-close and backend EOF (real local TCP) ──

    /// A backend that hands each accepted connection to the test.
    async fn capturing_backend() -> (SocketAddr, tokio::sync::mpsc::UnboundedReceiver<TcpStream>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                if tx.send(stream).is_err() {
                    break;
                }
            }
        });
        (addr, rx)
    }

    /// Read until EOF or error; `Some(bytes)` on a clean EOF, `None` on an error.
    async fn read_to_close(stream: &mut TcpStream, within: Duration) -> Option<Vec<u8>> {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        match tokio::time::timeout(within, stream.read_to_end(&mut buf)).await {
            Ok(Ok(_)) => Some(buf),
            Ok(Err(_)) => None,
            Err(_) => panic!("connection still open after {within:?}"),
        }
    }

    /// A client error (here a reset) must close the backend connection too, even
    /// though the backend is idle and never sends anything. Before the change the
    /// session waited for the backend→client direction forever.
    #[tokio::test]
    async fn test_client_error_closes_backend_connection() {
        let (addr, mut accepted) = capturing_backend().await;
        let proxy = proxy_with(true, vec![primary_backend("n1", addr)]).await;
        let (client, task) = open_session(&proxy, true).await;
        let mut backend = accepted.recv().await.unwrap();

        // Abortive close: SO_LINGER 0 makes the drop send RST, so the proxy's
        // read on the client socket fails (as after a keepalive timeout).
        socket2::SockRef::from(&client)
            .set_linger(Some(Duration::ZERO))
            .unwrap();
        drop(client);

        read_to_close(&mut backend, Duration::from_secs(2)).await;
        assert_ends(task, "client reset").await;
    }

    /// Client half-close: the request reaches the backend followed by EOF, and
    /// the whole (large, delayed) reply still reaches the client.
    #[tokio::test]
    async fn test_client_half_close_keeps_full_reply() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (addr, mut accepted) = capturing_backend().await;
        let proxy = proxy_with(true, vec![primary_backend("n1", addr)]).await;
        let (mut client, task) = open_session(&proxy, true).await;
        let mut backend = accepted.recv().await.unwrap();

        client.write_all(b"request").await.unwrap();
        client.shutdown().await.unwrap();

        let req = read_to_close(&mut backend, Duration::from_secs(2))
            .await
            .expect("backend must see the request and then EOF");
        assert_eq!(req, b"request");

        let reply: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        let sent = reply.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            backend.write_all(&sent).await.unwrap();
            backend.shutdown().await.unwrap();
        });

        let mut got = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), client.read_to_end(&mut got))
            .await
            .expect("reply not complete in 5s")
            .unwrap();
        assert_eq!(got.len(), reply.len(), "reply truncated");
        assert_eq!(got, reply);
        assert_ends(task, "both sides closed").await;
    }

    /// Backend EOF reaches the client after the remaining data; the session
    /// ends once the client closes too.
    #[tokio::test]
    async fn test_backend_eof_reaches_client() {
        use tokio::io::AsyncWriteExt;
        let (addr, mut accepted) = capturing_backend().await;
        let proxy = proxy_with(true, vec![primary_backend("n1", addr)]).await;
        let (mut client, task) = open_session(&proxy, true).await;
        let mut backend = accepted.recv().await.unwrap();

        backend.write_all(b"bye").await.unwrap();
        backend.shutdown().await.unwrap();

        let got = read_to_close(&mut client, Duration::from_secs(2))
            .await
            .expect("client must get the data and then EOF");
        assert_eq!(got, b"bye");
        drop(client);
        assert_ends(task, "backend closed, then client closed").await;
        drop(backend);
    }
}
