//! The one way pg-ha opens a connection to PostgreSQL, and the one place
//! that bounds what it does with it.
//!
//! A PostgreSQL that is stopped with SIGSTOP, frozen with its VM, or stuck on
//! I/O still accepts TCP connections (the kernel does that) and then never
//! answers. `tokio_postgres::connect` has no timeout of its own and
//! `Config::connect_timeout` only covers the TCP connect, so every connection
//! made here is bounded from the outside: the TCP connect, the startup and
//! authentication exchange, and every statement all have to finish inside one
//! deadline, [`PG_CONNECT_TIMEOUT`] at most for the connection part.
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, warn};
/// Longest the connection setup (TCP connect, startup, authentication) may
/// take.
pub(crate) const PG_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Default bound for one call (connection plus all its statements). Equal to
/// the bound `observe_recovery` already uses.
pub(crate) const PG_CALL_TIMEOUT: Duration = Duration::from_secs(5);
/// Timeout for spawned PG connection futures.
/// If PG is unresponsive, the task will be cancelled after this duration.
pub(crate) const PG_CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
/// Why a PostgreSQL call did not complete.
#[derive(Debug)]
pub(crate) enum PgCallError {
    /// No answer within the bound.
    Timeout(Duration),
    Pg(tokio_postgres::Error),
}
impl std::fmt::Display for PgCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout(limit) => write!(f, "no answer within {limit:?}"),
            Self::Pg(e) => write!(f, "{e}"),
        }
    }
}
/// A connection whose statements share the deadline of the call that opened
/// it.
pub(crate) struct PgClient {
    client: tokio_postgres::Client,
    deadline: Instant,
    limit: Duration,
}
/// Connect with `connstr` and return a client whose statements must all
/// finish within `limit` of this call (the connection setup within
/// [`PG_CONNECT_TIMEOUT`], or `limit` when that is shorter). The connection
/// driver runs in a task that ends after [`PG_CONNECTION_TIMEOUT`] at the
/// latest.
///
/// The password stays inside `connstr`; errors never echo it.
pub(crate) async fn connect_pg(connstr: &str, limit: Duration) -> Result<PgClient, PgCallError> {
    let started = Instant::now();
    let setup = limit.min(PG_CONNECT_TIMEOUT);
    let mut config: tokio_postgres::Config = connstr.parse().map_err(PgCallError::Pg)?;
    config.connect_timeout(setup);
    let (client, connection) =
        match tokio::time::timeout(setup, config.connect(tokio_postgres::NoTls)).await {
            Ok(connected) => connected.map_err(PgCallError::Pg)?,
            Err(_) => return Err(PgCallError::Timeout(setup)),
        };
    tokio::spawn(async move {
        match tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection).await {
            Ok(Err(e)) => debug!("Connection closed: {e}"),
            Err(_) => warn!("PG connection task timed out after {PG_CONNECTION_TIMEOUT:?}"),
            Ok(Ok(())) => {}
        }
    });
    Ok(PgClient {
        client,
        deadline: started + limit,
        limit,
    })
}
impl PgClient {
    /// `simple_query`, bounded by the deadline of the call.
    pub(crate) async fn simple_query(
        &self,
        sql: &str,
    ) -> Result<Vec<tokio_postgres::SimpleQueryMessage>, PgCallError> {
        match tokio::time::timeout_at(self.deadline, self.client.simple_query(sql)).await {
            Ok(result) => result.map_err(PgCallError::Pg),
            Err(_) => Err(PgCallError::Timeout(self.limit)),
        }
    }
    /// `batch_execute`, bounded by the deadline of the call.
    pub(crate) async fn batch_execute(&self, sql: &str) -> Result<(), PgCallError> {
        match tokio::time::timeout_at(self.deadline, self.client.batch_execute(sql)).await {
            Ok(result) => result.map_err(PgCallError::Pg),
            Err(_) => Err(PgCallError::Timeout(self.limit)),
        }
    }
}
