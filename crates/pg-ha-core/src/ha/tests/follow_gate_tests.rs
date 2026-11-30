//! SB-37: a standby restarts PostgreSQL to follow the lock holder only
//! when the lock is confirmed (see `follow::follow_restart_refusal`).
use super::*;
use crate::quorum::WalPosition;
use crate::quorum::round::{PeerProbeError, PeerTarget, PeerWalProbe};
/// A fixed `GET /wal` answer; counts the reads.
struct FixedReader {
    answer: std::result::Result<WalPosition, PeerProbeError>,
    reads: std::sync::atomic::AtomicUsize,
}
#[async_trait::async_trait]
impl PeerWalProbe for FixedReader {
    async fn read(&self, _target: &PeerTarget) -> std::result::Result<WalPosition, PeerProbeError> {
        self.reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.answer.clone()
    }
}
fn answer(in_recovery: bool) -> std::result::Result<WalPosition, PeerProbeError> {
    Ok(WalPosition {
        name: "node3".into(),
        in_recovery,
        timeline: 2,
        lsn: 100,
    })
}
fn reader(a: std::result::Result<WalPosition, PeerProbeError>) -> Arc<FixedReader> {
    Arc::new(FixedReader {
        answer: a,
        reads: Default::default(),
    })
}
/// node2, a running standby streaming from node1 (dead), while node3
/// holds the lock. Returns the upstream after one follow cycle.
async fn follow_once(
    label: &str,
    quorum_confirmed: bool,
    reader: Option<Arc<FixedReader>>,
) -> (Option<String>, String) {
    let dcs = Arc::new(MockDcs::with_leader("node3"));
    dcs.quorum_confirmed
        .store(quorum_confirmed, std::sync::atomic::Ordering::SeqCst);
    let (mut ha, dir) = identity_test_ha("node2", label, dcs, Some(true), true);
    preset_auto_conf(&dir, "node1");
    ha.config.retry_timeout = 0;
    if let Some(r) = reader {
        ha.set_upstream_reader(r);
    }
    ha.cluster = Cluster {
        timeline: rec(1),
        leader: Some(Leader {
            name: "node3".into(),
            version: 1,
        }),
        members: vec![
            Member {
                api_url: "http://node3:8008".into(),
                role: MemberRole::Primary,
                ..member_at("node3", "host=node3 port=5432")
            },
            member_at("node2", "host=node2 port=5432"),
        ],
        ..Default::default()
    };
    let result = ha.follow_upstream("node3").await;
    let upstream = ha.read_current_upstream();
    let _ = std::fs::remove_dir_all(&dir);
    (upstream, result.to_string())
}
#[tokio::test]
async fn no_restart_while_the_dcs_has_no_quorum_leader() {
    let r = reader(answer(false));
    let (upstream, result) = follow_once("gate-no-quorum", false, Some(r.clone())).await;
    assert_eq!(upstream.as_deref(), Some("node1"), "{result}");
    assert!(result.contains("not restarting PostgreSQL"), "{result}");
    assert!(result.contains("may be stale"), "{result}");
    assert_eq!(
        r.reads.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "no peer read while the DCS view is stale"
    );
    // Without a reader installed the DCS rule alone still holds.
    let (upstream, result) = follow_once("gate-no-quorum-noreader", false, None).await;
    assert_eq!(upstream.as_deref(), Some("node1"), "{result}");
}
#[tokio::test]
async fn no_restart_while_the_lock_holder_is_unreachable_or_not_primary() {
    for (label, a) in [
        ("gate-unreachable", Err(PeerProbeError::Timeout)),
        ("gate-in-recovery", answer(true)),
    ] {
        let (upstream, result) = follow_once(label, true, Some(reader(a))).await;
        assert_eq!(upstream.as_deref(), Some("node1"), "{label}: {result}");
        assert!(result.contains("not restarting PostgreSQL"), "{result}");
    }
}
#[tokio::test]
async fn restart_once_the_lock_is_confirmed() {
    let r = reader(answer(false));
    let (upstream, result) = follow_once("gate-confirmed", true, Some(r.clone())).await;
    assert_eq!(upstream.as_deref(), Some("node3"), "{result}");
    assert_eq!(r.reads.load(std::sync::atomic::Ordering::SeqCst), 1);
    // Adapters without a quorum notion and no reader: as before.
    let (upstream, result) = follow_once("gate-default", true, None).await;
    assert_eq!(upstream.as_deref(), Some("node3"), "{result}");
}
#[test]
fn refusal_table() {
    use crate::ha::follow::follow_restart_refusal as r;
    let up = answer(false);
    let rec = answer(true);
    let down: std::result::Result<WalPosition, PeerProbeError> =
        Err(PeerProbeError::Transport("dns".into()));
    assert!(r(false, "node3", true, Some(&up)).is_some());
    assert!(r(false, "node3", true, None).is_some());
    assert!(r(true, "node3", true, None).is_none());
    assert!(r(true, "node3", true, Some(&up)).is_none());
    assert!(r(true, "node3", true, Some(&down)).is_some());
    assert!(r(true, "node3", true, Some(&rec)).is_some());
    // A cascade source is a standby by design: reachable is enough.
    assert!(r(true, "node4", false, Some(&rec)).is_none());
    assert!(r(true, "node4", false, Some(&down)).is_some());
}
