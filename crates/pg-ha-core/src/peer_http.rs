//! HTTP helpers shared by components that call a peer's REST API
//! (the proxy health checker and the quorum vote probe).
use std::time::Duration;

use async_trait::async_trait;
use serde::Deserialize;

use crate::config::RestApiTlsConfig;
use crate::postgresql::parse_lsn;
use crate::quorum::WalPosition;
use crate::quorum::round::{
    PEER_REQUEST_TIMEOUT, PeerMeta, PeerProbeError, PeerTarget, PeerWalProbe,
};

/// Build a client that talks to peers' REST API with this node's REST TLS
/// material. mTLS presents this node's own server certificate; peers verify
/// it with the same CA. `what` names the client in the build-failure message.
pub fn build_peer_client(
    tls: Option<&RestApiTlsConfig>,
    timeout: Duration,
    what: &str,
) -> anyhow::Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(timeout);
    if let Some(tls) = tls {
        if let Some(ca_path) = &tls.ca_cert {
            let pem = std::fs::read(ca_path).map_err(|err| {
                anyhow::anyhow!(
                    "failed to read REST CA certificate {}: {err}",
                    ca_path.display()
                )
            })?;
            let cert = reqwest::Certificate::from_pem(&pem).map_err(|err| {
                anyhow::anyhow!("invalid REST CA certificate {}: {err}", ca_path.display())
            })?;
            builder = builder.add_root_certificate(cert);
        }
        if tls.require_client_cert {
            let cert_pem = std::fs::read(&tls.cert).map_err(|err| {
                anyhow::anyhow!(
                    "failed to read REST certificate {}: {err}",
                    tls.cert.display()
                )
            })?;
            let key_pem = std::fs::read(&tls.key).map_err(|err| {
                anyhow::anyhow!("failed to read REST key {}: {err}", tls.key.display())
            })?;
            let mut identity_pem = cert_pem;
            if !identity_pem.ends_with(b"\n") {
                identity_pem.push(b'\n');
            }
            identity_pem.extend(key_pem);
            let identity = reqwest::Identity::from_pem(&identity_pem)
                .map_err(|err| anyhow::anyhow!("invalid REST client identity: {err}"))?;
            builder = builder.identity(identity);
        }
    }
    builder
        .build()
        .map_err(|err| anyhow::anyhow!("failed to build {what}: {err}"))
}

/// Published member URLs may still say `http://` after REST TLS is turned on.
/// Callers have to use the scheme this node is actually listening with.
pub fn align_api_scheme(url: &str, https: bool) -> String {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))
        .unwrap_or(url);
    let scheme = if https { "https" } else { "http" };
    format!("{scheme}://{rest}")
}

/// Body of a peer's `GET /wal` or `POST /vote` answer (one shape for both).
/// LSNs are PostgreSQL strings (`"0/3000060"`); a JSON number there (a peer
/// on an older version) fails deserialization, so the answer is a bad body.
#[derive(Debug, Deserialize)]
struct WalBody {
    name: String,
    timeline: Option<u64>,
    wal_position: Option<String>,
    pg_in_recovery: bool,
    /// The peer's pg-ha version.
    pg_ha_version: String,
    /// The peer's own history file for its timeline; `[]` when it has none.
    timeline_history: Vec<HistoryEntryBody>,
}

#[derive(Debug, Deserialize)]
struct HistoryEntryBody {
    timeline: u64,
    switchpoint: String,
}

fn bad_lsn(what: &str, text: &str) -> PeerProbeError {
    PeerProbeError::BadBody(format!("{what} is not an LSN: {text:?}"))
}

/// Asks a peer for its vote at `POST /vote`: the peer stops streaming
/// from its upstream, confirms that, and answers with its live WAL position.
/// The request is never retried: it is not a plain read.
///
/// Every failure is returned as a value; none aborts the election cycle.
pub struct ReqwestPeerWalProbe {
    client: reqwest::Client,
    /// REST Basic Auth credentials; `/vote` requires them when configured.
    basic_auth: Option<(String, String)>,
}

impl ReqwestPeerWalProbe {
    /// `tls` is this node's own REST TLS material, used to verify the peer
    /// (CA) and, with mTLS, to present a client certificate. `basic_auth` is
    /// this node's `restapi` username/password, sent on every vote request
    /// (peers share the same REST credentials).
    pub fn new(
        tls: Option<&RestApiTlsConfig>,
        basic_auth: Option<(String, String)>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client: build_peer_client(tls, PEER_REQUEST_TIMEOUT, "vote client")?,
            basic_auth,
        })
    }
}

fn map_reqwest_error(err: reqwest::Error) -> PeerProbeError {
    if err.is_timeout() {
        PeerProbeError::Timeout
    } else {
        PeerProbeError::Transport(err.to_string())
    }
}

#[async_trait]
impl PeerWalProbe for ReqwestPeerWalProbe {
    async fn read(&self, target: &PeerTarget) -> Result<WalPosition, PeerProbeError> {
        let url = format!("{}/vote", target.api_url.trim_end_matches('/'));
        let mut request = self.client.post(&url);
        if let Some((user, pass)) = &self.basic_auth {
            request = request.basic_auth(user, Some(pass));
        }
        let response = request.send().await.map_err(map_reqwest_error)?;
        let status = response.status();
        if matches!(status.as_u16(), 401 | 403) {
            tracing::error!(
                peer = %target.name,
                url = %url,
                status = status.as_u16(),
                "peer rejected POST /vote credentials; check restapi.username/password and REST mTLS \
                 on every node, otherwise no vote can succeed and quorum cannot be reached"
            );
        }
        wal_answer(response, target).await
    }
}
/// A `/wal` or `/vote` answer as a [`WalPosition`] of `target`.
async fn wal_answer(
    response: reqwest::Response,
    target: &PeerTarget,
) -> Result<WalPosition, PeerProbeError> {
    wal_answer_with_meta(response, target).await.map(|(p, _)| p)
}
/// [`wal_answer`] plus what the peer reports about itself.
async fn wal_answer_with_meta(
    response: reqwest::Response,
    target: &PeerTarget,
) -> Result<(WalPosition, PeerMeta), PeerProbeError> {
    let status = response.status();
    if status != reqwest::StatusCode::OK {
        return Err(PeerProbeError::Status(status.as_u16()));
    }
    let bytes = response.bytes().await.map_err(map_reqwest_error)?;
    let body: WalBody =
        serde_json::from_slice(&bytes).map_err(|err| PeerProbeError::BadBody(err.to_string()))?;
    let timeline = body
        .timeline
        .ok_or_else(|| PeerProbeError::BadBody("timeline missing".into()))?;
    let lsn_text = body
        .wal_position
        .ok_or_else(|| PeerProbeError::BadBody("wal_position missing".into()))?;
    let lsn = parse_lsn(&lsn_text).ok_or_else(|| bad_lsn("wal_position", &lsn_text))?;
    let history = body
        .timeline_history
        .into_iter()
        .map(|l| {
            parse_lsn(&l.switchpoint)
                .map(|switchpoint| crate::quorum::AncestorEnd {
                    timeline: l.timeline,
                    switchpoint,
                })
                .ok_or_else(|| bad_lsn("switchpoint", &l.switchpoint))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if !body.name.eq_ignore_ascii_case(&target.name) {
        return Err(PeerProbeError::Mismatch);
    }
    Ok((
        WalPosition {
            name: body.name,
            in_recovery: body.pg_in_recovery,
            timeline,
            lsn,
        },
        PeerMeta {
            version: Some(body.pg_ha_version),
            timeline_history: Some(history),
        },
    ))
}
/// Reads a peer's live position at `GET /wal`, which changes nothing
/// on the peer (unlike [`ReqwestPeerWalProbe`]). The follow path uses it to
/// check that the node it would restart PostgreSQL to follow is reachable and,
/// for the lock holder, runs as a primary.
pub struct ReqwestPeerWalReader {
    client: reqwest::Client,
}
impl ReqwestPeerWalReader {
    /// `tls`: this node's REST TLS material, as for [`ReqwestPeerWalProbe`].
    pub fn new(tls: Option<&RestApiTlsConfig>) -> anyhow::Result<Self> {
        Ok(Self {
            client: build_peer_client(tls, PEER_REQUEST_TIMEOUT, "upstream /wal client")?,
        })
    }
}
#[async_trait]
impl PeerWalProbe for ReqwestPeerWalReader {
    async fn read(&self, target: &PeerTarget) -> Result<WalPosition, PeerProbeError> {
        self.read_with_meta(target).await.map(|(p, _)| p)
    }
    async fn read_with_meta(
        &self,
        target: &PeerTarget,
    ) -> Result<(WalPosition, PeerMeta), PeerProbeError> {
        let url = format!("{}/wal", target.api_url.trim_end_matches('/'));
        let response = self
            .client
            .get(&url)
            .send()
            .await
            .map_err(map_reqwest_error)?;
        wal_answer_with_meta(response, target).await
    }
}

/// A peer restarts PostgreSQL before it answers `POST /restart`; a stop that
/// waits for a slow connection can take minutes.
const RESTART_REQUEST_TIMEOUT: Duration = Duration::from_secs(600);
/// Reads of `GET /node` and `GET /cluster`.
const STATUS_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// The calls of the rolling-restart coordinator on a peer's REST API:
/// `GET /node` and `GET /cluster` need no credentials, `POST /restart` does.
pub struct ReqwestRestartPeers {
    client: reqwest::Client,
    https: bool,
    basic_auth: Option<(String, String)>,
}
impl ReqwestRestartPeers {
    /// `tls` and `basic_auth` are this node's own REST settings (peers share them).
    pub fn new(
        tls: Option<&RestApiTlsConfig>,
        basic_auth: Option<(String, String)>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            client: build_peer_client(tls, RESTART_REQUEST_TIMEOUT, "restart client")?,
            https: tls.is_some(),
            basic_auth,
        })
    }
    fn url(&self, member: &crate::cluster::Member, path: &str) -> String {
        format!(
            "{}{path}",
            align_api_scheme(&member.api_url, self.https).trim_end_matches('/')
        )
    }
    async fn get_json(
        &self,
        member: &crate::cluster::Member,
        path: &str,
    ) -> Result<serde_json::Value, String> {
        let response = self
            .client
            .get(self.url(member, path))
            .timeout(STATUS_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|e| e.to_string())?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("GET {path} answered HTTP {}", status.as_u16()));
        }
        response.json().await.map_err(|e| e.to_string())
    }
}
#[async_trait]
impl crate::rolling_restart::RestartPeers for ReqwestRestartPeers {
    async fn observe(
        &self,
        member: &crate::cluster::Member,
    ) -> Result<crate::restart_planning::NodeView, String> {
        let body = self.get_json(member, "/node").await?;
        crate::restart_planning::NodeView::from_node_json(&body)
    }
    async fn sync_settled(&self, member: &crate::cluster::Member) -> Option<bool> {
        self.get_json(member, "/cluster")
            .await
            .ok()?
            .get("sync")?
            .get("settled")?
            .as_bool()
    }
    async fn restart(&self, member: &crate::cluster::Member) -> Result<(), String> {
        let mut request = self.client.post(self.url(member, "/restart"));
        if let Some((user, pass)) = &self.basic_auth {
            request = request.basic_auth(user, Some(pass));
        }
        let response = request.send().await.map_err(|e| e.to_string())?;
        let status = response.status();
        if status.is_success() {
            return Ok(());
        }
        let body = response.text().await.unwrap_or_default();
        let detail = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| {
                v.get("message")
                    .or_else(|| v.get("error"))
                    .and_then(|m| m.as_str().map(str::to_string))
            })
            .unwrap_or_else(|| body.trim().to_string());
        Err(format!("HTTP {}: {detail}", status.as_u16()))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn tls(ca: Option<&str>, mtls: bool, key: &str) -> RestApiTlsConfig {
        RestApiTlsConfig {
            cert: PathBuf::from("/nonexistent/pg-ha-test/server.crt"),
            key: PathBuf::from(key),
            ca_cert: ca.map(PathBuf::from),
            require_client_cert: mtls,
        }
    }

    /// Serve `reply` (a full HTTP response) to one connection; returns the base URL.
    async fn serve_once(reply: String) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let _ = sock.write_all(reply.as_bytes()).await;
                let _ = sock.shutdown().await;
            }
        });
        format!("http://{addr}")
    }

    fn http(status: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
    }

    async fn read_from(reply: String, name: &str) -> Result<WalPosition, PeerProbeError> {
        let api_url = serve_once(reply).await;
        let probe = ReqwestPeerWalProbe::new(None, None).unwrap();
        probe
            .read(&PeerTarget {
                name: name.into(),
                api_url,
            })
            .await
    }

    #[tokio::test]
    async fn probe_parses_ok_answer() {
        let body = r#"{"name":"Node2","scope":"c","timeline":3,"wal_position":"0/1000","pg_in_recovery":true,"pg_ha_version":"9.9.9","fenced":true,"timeline_history":[]}"#;
        let got = read_from(http("200 OK", body), "node2").await.unwrap();
        assert_eq!(got.timeline, 3);
        assert_eq!(got.lsn, 4096);
        assert!(got.in_recovery);
    }

    /// The follow-path reader only reads: `GET /wal`, never `/vote`.
    #[tokio::test]
    async fn reader_asks_with_get_wal_and_parses_the_answer() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            let body = r#"{"name":"node3","timeline":4,"wal_position":"0/7","pg_in_recovery":false,"pg_ha_version":"9.9.9","timeline_history":[]}"#;
            let _ = sock.write_all(http("200 OK", body).as_bytes()).await;
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&buf[..n]).to_string()
        });
        let got = ReqwestPeerWalReader::new(None)
            .unwrap()
            .read(&PeerTarget {
                name: "node3".into(),
                api_url: format!("http://{addr}"),
            })
            .await
            .unwrap();
        assert!(!got.in_recovery);
        assert_eq!(got.timeline, 4);
        let request = seen.await.unwrap();
        assert!(request.starts_with("GET /wal "), "{request}");
    }
    /// The reader returns the version and history a peer reports; an empty
    /// history is `Some([])`.
    #[tokio::test]
    async fn reader_returns_the_reported_version_and_history() {
        let reader = ReqwestPeerWalReader::new(None).unwrap();
        let tl2 = vec![
            crate::quorum::AncestorEnd {
                timeline: 1,
                switchpoint: 0x700_0040,
            },
            crate::quorum::AncestorEnd {
                timeline: 2,
                switchpoint: 0x1_0000_0028,
            },
        ];
        for (body, history) in [
            (
                r#"{"name":"node3","timeline":4,"wal_position":"0/7","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]}"#,
                vec![],
            ),
            (
                r#"{"name":"node3","timeline":3,"wal_position":"0/7","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[{"timeline":1,"switchpoint":"0/7000040"},{"timeline":2,"switchpoint":"1/28"}]}"#,
                tl2.clone(),
            ),
        ] {
            let api_url = serve_once(http("200 OK", body)).await;
            let (p, meta) = reader
                .read_with_meta(&PeerTarget {
                    name: "node3".into(),
                    api_url,
                })
                .await
                .unwrap();
            assert_eq!(p.lsn, 7);
            assert_eq!(meta.version.as_deref(), Some("9.9.9"));
            assert_eq!(meta.timeline_history, Some(history));
        }
    }
    /// The old numeric shape, malformed LSNs and a missing key are bad
    /// bodies (no vote), on `/vote` and `/wal` alike.
    #[tokio::test]
    async fn old_or_malformed_bodies_are_bad_bodies() {
        let ok_tail = r#""pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]"#;
        let bodies = [
            // numeric wal_position (a peer on the old version)
            format!(r#"{{"name":"node2","timeline":3,"wal_position":4096,{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,"wal_position":null,{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,"wal_position":"4096",{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,"wal_position":"0/G",{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,"wal_position":"100000000/0",{ok_tail}}}"#),
            format!(r#"{{"name":"node2","timeline":3,"wal_position":"+1/0",{ok_tail}}}"#),
            // numeric or malformed switchpoint
            r#"{"name":"node2","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[{"timeline":1,"switchpoint":117670848}]}"#.to_string(),
            r#"{"name":"node2","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[{"timeline":1,"switchpoint":"x/1"}]}"#.to_string(),
            // history missing or null: the shape is fixed
            r#"{"name":"node2","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9"}"#.to_string(),
            r#"{"name":"node2","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":null}"#.to_string(),
        ];
        for body in bodies {
            let got = read_from(http("200 OK", &body), "node2").await;
            assert!(
                matches!(got, Err(PeerProbeError::BadBody(_))),
                "{body}: {got:?}"
            );
            let api_url = serve_once(http("200 OK", &body)).await;
            let got = ReqwestPeerWalReader::new(None)
                .unwrap()
                .read_with_meta(&PeerTarget {
                    name: "node2".into(),
                    api_url,
                })
                .await;
            assert!(
                matches!(got, Err(PeerProbeError::BadBody(_))),
                "{body}: {got:?}"
            );
        }
    }
    #[tokio::test]
    async fn probe_asks_with_post_vote() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            let n = sock.read(&mut buf).await.unwrap();
            let body = r#"{"name":"node2","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]}"#;
            let _ = sock.write_all(http("200 OK", body).as_bytes()).await;
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&buf[..n]).to_string()
        });
        let probe = ReqwestPeerWalProbe::new(None, None).unwrap();
        probe
            .read(&PeerTarget {
                name: "node2".into(),
                api_url: format!("http://{addr}"),
            })
            .await
            .unwrap();
        let request = seen.await.unwrap();
        assert!(request.starts_with("POST /vote "), "{request}");
    }
    /// Capture the raw request of one `POST /vote` sent by a probe built with `auth`.
    async fn captured_request(auth: Option<(String, String)>) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let _ = sock
                .write_all(http("401 Unauthorized", "{}").as_bytes())
                .await;
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase()
        });
        let got = ReqwestPeerWalProbe::new(None, auth)
            .unwrap()
            .read(&PeerTarget {
                name: "node2".into(),
                api_url: format!("http://{addr}"),
            })
            .await;
        assert_eq!(got.unwrap_err(), PeerProbeError::Status(401));
        seen.await.unwrap()
    }

    #[tokio::test]
    async fn vote_request_carries_basic_auth_header() {
        let request = captured_request(Some(("alice".into(), "secret".into()))).await;
        // base64("alice:secret")
        assert!(
            request.contains("authorization: basic ywxpy2u6c2vjcmv0"),
            "{request}"
        );
    }

    #[tokio::test]
    async fn vote_request_without_credentials_has_no_auth_header() {
        let request = captured_request(None).await;
        assert!(!request.contains("authorization:"), "{request}");
    }

    #[test]
    fn vote_client_with_mtls_loads_the_client_certificate() {
        // require_client_cert makes the vote client read cert+key; missing
        // files prove the identity path is taken.
        let cfg = tls(None, true, "/nonexistent/pg-ha-test/server.key");
        let err = ReqwestPeerWalProbe::new(Some(&cfg), None)
            .err()
            .unwrap()
            .to_string();
        assert!(err.contains("failed to read REST certificate"), "{err}");
    }

    #[tokio::test]
    async fn probe_maps_503_to_status() {
        let got = read_from(http("503 Service Unavailable", "{}"), "node2").await;
        assert_eq!(got.unwrap_err(), PeerProbeError::Status(503));
    }

    #[tokio::test]
    async fn probe_rejects_name_mismatch() {
        let body = r#"{"name":"node9","timeline":3,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]}"#;
        let got = read_from(http("200 OK", body), "node2").await;
        assert_eq!(got.unwrap_err(), PeerProbeError::Mismatch);
    }

    #[tokio::test]
    async fn probe_rejects_garbage_body() {
        let got = read_from(http("200 OK", "not json"), "node2").await;
        assert!(matches!(got.unwrap_err(), PeerProbeError::BadBody(_)));
    }

    #[tokio::test]
    async fn probe_rejects_missing_timeline() {
        let body = r#"{"name":"node2","wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]}"#;
        let got = read_from(http("200 OK", body), "node2").await;
        assert!(matches!(got.unwrap_err(), PeerProbeError::BadBody(_)));
    }

    #[tokio::test]
    async fn probe_rejects_null_timeline() {
        let body = r#"{"name":"node2","timeline":null,"wal_position":"0/1","pg_in_recovery":true,"pg_ha_version":"9.9.9","timeline_history":[]}"#;
        let got = read_from(http("200 OK", body), "node2").await;
        assert!(matches!(got.unwrap_err(), PeerProbeError::BadBody(_)));
    }

    #[tokio::test]
    async fn probe_connection_refused_is_transport() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let probe = ReqwestPeerWalProbe::new(None, None).unwrap();
        let got = probe
            .read(&PeerTarget {
                name: "node2".into(),
                api_url: format!("http://{addr}"),
            })
            .await;
        assert!(matches!(got.unwrap_err(), PeerProbeError::Transport(_)));
    }

    #[test]
    fn align_api_scheme_table() {
        assert_eq!(align_api_scheme("http://a:8008", true), "https://a:8008");
        assert_eq!(align_api_scheme("https://a:8008", false), "http://a:8008");
        assert_eq!(align_api_scheme("a:8008", true), "https://a:8008");
        assert_eq!(align_api_scheme("a:8008", false), "http://a:8008");
        assert_eq!(align_api_scheme("http://a:8008", false), "http://a:8008");
    }

    #[test]
    fn build_without_tls_is_ok() {
        assert!(build_peer_client(None, Duration::from_secs(1), "peer client").is_ok());
    }

    #[test]
    fn unreadable_ca_reports_path() {
        let cfg = tls(Some("/nonexistent/pg-ha-test/ca.crt"), false, "/x/key");
        let err = build_peer_client(Some(&cfg), Duration::from_secs(1), "peer client")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("failed to read REST CA certificate /nonexistent/pg-ha-test/ca.crt"),
            "{err}"
        );
    }

    #[test]
    fn missing_client_material_reports_path() {
        let cfg = tls(None, true, "/nonexistent/pg-ha-test/server.key");
        let err = build_peer_client(Some(&cfg), Duration::from_secs(1), "peer client")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("failed to read REST certificate /nonexistent/pg-ha-test/server.crt"),
            "{err}"
        );
    }

    fn peer(api_url: String) -> crate::cluster::Member {
        crate::cluster::Member {
            name: "node2".into(),
            conn_url: String::new(),
            api_url,
            state: crate::cluster::MemberState::Running,
            role: crate::cluster::MemberRole::Replica,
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
        }
    }
    #[tokio::test]
    async fn restart_peers_parse_a_node_body_and_read_sync_settled() {
        use crate::rolling_restart::RestartPeers;
        let node = r#"{"name":"node2","role":"replica","state":"running","pending_restart":true,"pg_in_recovery":true,"replication_lag_bytes":0,"timeline":2,"parameter_overrides":[{"name":"max_connections","configured":50,"running":100}],"overrides_replayed":false,"insufficient_parameters":null}"#;
        let api_url = serve_once(http("200 OK", node)).await;
        let peers = ReqwestRestartPeers::new(None, None).unwrap();
        let view = peers.observe(&peer(api_url)).await.unwrap();
        assert_eq!((view.name.as_str(), view.pending_restart), ("node2", true));
        assert_eq!(view.overrides_replayed, Some(false));
        let cluster = r#"{"sync":{"kind":"quorum","settled":true}}"#;
        let api_url = serve_once(http("200 OK", cluster)).await;
        assert_eq!(peers.sync_settled(&peer(api_url)).await, Some(true));
        let api_url = serve_once(http("200 OK", r#"{"sync":null}"#)).await;
        assert_eq!(peers.sync_settled(&peer(api_url)).await, None);
    }
    #[tokio::test]
    async fn restart_peers_send_credentials_and_report_a_refusal() {
        use crate::rolling_restart::RestartPeers;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 2048];
            let n = sock.read(&mut buf).await.unwrap();
            let body = r#"{"error":"command_rejected","message":"Restart refused"}"#;
            let _ = sock.write_all(http("409 Conflict", body).as_bytes()).await;
            let _ = sock.shutdown().await;
            String::from_utf8_lossy(&buf[..n]).to_lowercase()
        });
        let peers =
            ReqwestRestartPeers::new(None, Some(("admin".into(), "secret".into()))).unwrap();
        let err = peers
            .restart(&peer(format!("https://{addr}")))
            .await
            .unwrap_err();
        assert_eq!(err, "HTTP 409: Restart refused");
        let request = seen.await.unwrap();
        assert!(request.starts_with("post /restart "), "{request}");
        assert!(request.contains("authorization: basic "), "{request}");
    }
}
