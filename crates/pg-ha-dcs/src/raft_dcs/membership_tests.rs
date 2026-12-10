//! The removed-node record on the receiving side, the identify answer's name,
//! and a learner that loses the Raft leader.
use super::*;
use crate::KvStateMachine;
use crate::bootstrap::IdentifyResponse;
use crate::network::{CLUSTER_ID_HEADER, SENDER_ID_HEADER, TARGET_ID_HEADER};
use crate::raft_server::{REJECT_LOG_INTERVAL, RejectLog, raft_router_with};
use openraft::{BasicNode, Entry, EntryPayload, LogId, RaftStorage};
use std::time::Duration;

const REMOVED_KEY: &str = "/service/membership/removed_nodes";
const REMOVED: NodeId = 0x00aa_bbcc_ddee_ff01;

fn tombstone_entry(index: u64, ids: &[NodeId]) -> crate::store::LogEntry {
    let ids: Vec<String> = ids.iter().map(|i| format!("{i:016x}")).collect();
    let value = serde_json::json!({"format_version": 1, "ids": ids}).to_string();
    Entry {
        log_id: LogId::new(openraft::CommittedLeaderId::new(1, 1), index),
        payload: EntryPayload::Normal(Request::Set {
            key: REMOVED_KEY.into(),
            value,
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        }),
    }
}

async fn apply(store: &Arc<crate::store::MemStore>, entry: crate::store::LogEntry) {
    let mut s = store.clone();
    s.apply_to_state_machine(&[entry]).await.unwrap();
}

/// A single-node in-memory `RaftDcs` (not bootstrapped) behind its router.
async fn serve(name: &str, id: NodeId, rejects: Arc<RejectLog>) -> (Arc<RaftDcs>, String) {
    let dcs = RaftDcs::new(
        id,
        name.into(),
        "membership".into(),
        "service".into(),
        30,
        10,
        15,
        None,
        None,
    )
    .await
    .unwrap();
    let router = raft_router_with(dcs.raft().clone(), dcs.store().clone(), Vec::new(), rejects);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (Arc::new(dcs), addr)
}

struct Probe {
    client: reqwest::Client,
    url: String,
    own: String,
    cluster: String,
}

impl Probe {
    /// POST /raft/vote with the given headers; the body is not a valid vote,
    /// so a request that passes the identity checks fails later with a
    /// status other than 409 and 400 (the JSON extractor's 422).
    async fn post(
        &self,
        target: Option<&str>,
        cluster: Option<&str>,
        sender: Option<&str>,
    ) -> (u16, String) {
        let mut req = self
            .client
            .post(&self.url)
            .header("content-type", "application/json")
            .body("{}");
        for (name, value) in [
            (TARGET_ID_HEADER, target),
            (CLUSTER_ID_HEADER, cluster),
            (SENDER_ID_HEADER, sender),
        ] {
            if let Some(v) = value {
                req = req.header(name, v);
            }
        }
        let resp = req.send().await.unwrap();
        (
            resp.status().as_u16(),
            resp.text().await.unwrap_or_default(),
        )
    }

    async fn from(&self, sender: Option<&str>) -> (u16, String) {
        self.post(Some(&self.own), Some(&self.cluster), sender)
            .await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn removed_sender_is_refused_and_a_missing_sender_header_is_accepted() {
    let rejects = Arc::new(RejectLog::new(REJECT_LOG_INTERVAL));
    let (dcs, addr) = serve("a", 0x11, rejects.clone()).await;
    // Applying an entry gives the node Raft state, so it needs a cluster id.
    let cluster = dcs.store().ensure_cluster_id().await.unwrap();
    let probe = Probe {
        cluster: crate::bootstrap::fmt_cluster_id(cluster),
        client: reqwest::Client::new(),
        url: format!("http://{addr}/raft/vote"),
        own: format!("{:016x}", 0x11),
    };
    let removed = format!("{REMOVED:016x}");
    apply(dcs.store(), tombstone_entry(1, &[REMOVED])).await;
    assert!(dcs.store().is_tombstoned(REMOVED));

    // The removed node is refused with the fixed prefix, and the WARN is
    // limited to one per peer per interval.
    for _ in 0..3 {
        let (status, body) = probe.from(Some(&removed)).await;
        assert_eq!(status, 409);
        assert!(body.starts_with("node removed:"), "{body}");
    }
    assert_eq!(rejects.logged(), 1);
    assert_eq!(rejects.suppressed(), 2);

    // No sender header (a node that predates it): only the removed-node
    // check is skipped; the request goes on to the handler.
    let (status, _) = probe.from(None).await;
    assert_eq!(status, 422, "accepted past the identity checks");
    // Another sender is accepted.
    let (status, _) = probe.from(Some("0000000000000042")).await;
    assert_eq!(status, 422);
    // A malformed sender id is a bad request.
    assert_eq!(probe.from(Some("nothex")).await.0, 400);

    // The other identity checks come first.
    let (status, body) = probe
        .post(
            Some("0000000000000099"),
            Some(&probe.cluster),
            Some(&removed),
        )
        .await;
    assert_eq!(status, 409);
    assert!(body.contains("target node id mismatch"), "{body}");
    let other_cluster = "ffffffffffffffffffffffffffffffff";
    let (status, body) = probe
        .post(Some(&probe.own), Some(other_cluster), Some(&removed))
        .await;
    assert_eq!(status, 409);
    assert!(body.contains("cluster id mismatch"), "{body}");

    // A missing target or cluster header is still refused, whatever the sender.
    assert_eq!(probe.post(None, Some(&probe.cluster), None).await.0, 409);
    assert_eq!(probe.post(Some(&probe.own), None, None).await.0, 409);

    // The cache follows the record: the id is let back in once removed from it.
    apply(dcs.store(), tombstone_entry(2, &[])).await;
    assert!(!dcs.store().is_tombstoned(REMOVED));
    assert_eq!(probe.from(Some(&removed)).await.0, 422);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn identify_reports_the_node_name_and_older_answers_parse() {
    let (_dcs, addr) = serve(
        "node-x",
        0x11,
        Arc::new(RejectLog::new(REJECT_LOG_INTERVAL)),
    )
    .await;
    let answer: IdentifyResponse = reqwest::get(format!("http://{addr}/raft/identify"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(answer.name, "node-x");

    // An answer from a node that predates the field has no `name`.
    let mut old = serde_json::to_value(&answer).unwrap();
    old.as_object_mut().unwrap().remove("name");
    let old: IdentifyResponse = serde_json::from_value(old).unwrap();
    assert_eq!(old.name, "");
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("pg-ha-membership-{}-{label}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn tombstone_cache_is_refreshed_on_apply_snapshot_install_and_restart() {
    use crate::store::MemStore;
    let dir = temp_dir("cache");
    let store = Arc::new(MemStore::new_persistent_with_node_id(dir.clone(), 0x11).unwrap());
    store.ensure_cluster_id().await.unwrap();
    store.configure("a", REMOVED_KEY.into()).await;
    assert!(!store.is_tombstoned(REMOVED));

    // Apply.
    apply(&store, tombstone_entry(1, &[REMOVED])).await;
    assert!(store.is_tombstoned(REMOVED));
    assert!(!store.is_tombstoned(5));
    apply(&store, tombstone_entry(2, &[REMOVED, 5])).await;
    assert!(store.is_tombstoned(5));

    // Restart: the state machine comes back from disk; configure loads it.
    drop(store);
    let store = Arc::new(MemStore::new_persistent_with_node_id(dir.clone(), 0x11).unwrap());
    assert!(!store.is_tombstoned(REMOVED), "not loaded before configure");
    store.configure("a", REMOVED_KEY.into()).await;
    assert!(store.is_tombstoned(REMOVED));
    assert!(store.is_tombstoned(5));

    // Snapshot install replaces the state machine: the record of the
    // snapshot wins, whether it holds other ids or no record at all.
    let mut sm = KvStateMachine::new();
    sm.apply(
        &Request::Set {
            key: REMOVED_KEY.into(),
            value: r#"{"format_version":1,"ids":["0000000000000077"]}"#.into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        },
        9,
    );
    install(&store, &sm, 9).await;
    assert!(store.is_tombstoned(0x77));
    assert!(!store.is_tombstoned(REMOVED));
    install(&store, &KvStateMachine::new(), 10).await;
    assert!(!store.is_tombstoned(0x77));

    // A damaged record locks nobody out.
    apply(&store, {
        let mut e = tombstone_entry(11, &[]);
        if let EntryPayload::Normal(Request::Set { value, .. }) = &mut e.payload {
            *value = "not json".into();
        }
        e
    })
    .await;
    assert!(!store.is_tombstoned(REMOVED));
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}

async fn install(store: &Arc<crate::store::MemStore>, sm: &KvStateMachine, index: u64) {
    let meta = openraft::SnapshotMeta {
        last_log_id: Some(LogId::new(openraft::CommittedLeaderId::new(1, 1), index)),
        ..Default::default()
    };
    let data = serde_json::to_vec(sm).unwrap();
    let mut s = store.clone();
    s.install_snapshot(&meta, Box::new(std::io::Cursor::new(data)))
        .await
        .unwrap();
}

async fn wait_until(what: &str, secs: u64, mut done: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(secs);
    while !done() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Two voters and a learner: while the leader sends, nothing differs from a
/// cluster without a learner (apart from the node count). When the leader
/// stops, the learner is no longer confirmed and refuses to present its copy
/// of the state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn learner_without_leader_contact_is_not_confirmed_and_get_cluster_errs() {
    let mut nodes = Vec::new();
    let mut addrs = Vec::new();
    for id in 1..=3u64 {
        let (dcs, addr) = serve(
            &format!("n{id}"),
            id,
            Arc::new(RejectLog::new(REJECT_LOG_INTERVAL)),
        )
        .await;
        nodes.push(dcs);
        addrs.push(addr);
    }
    let voters = vec![(1, addrs[0].clone()), (2, addrs[1].clone())];
    nodes[0].bootstrap_cluster(&voters).await.unwrap();
    nodes[0].wait_for_leader(20).await.unwrap();
    wait_until("node 1 leads", 20, || {
        nodes[0].raft().metrics().borrow().state == openraft::ServerState::Leader
    })
    .await;
    nodes[0]
        .raft()
        .add_learner(3, BasicNode::new(addrs[2].clone()), true)
        .await
        .unwrap();
    let (leader, follower, learner) = (&nodes[0], &nodes[1], &nodes[2]);

    // Healthy: the learner hears the leader's heartbeats.
    wait_until("learner contact", 10, || learner.quorum_confirmed()).await;
    assert!(learner.get_cluster().await.is_ok());
    // Voters are unchanged, and every node counts the learner.
    assert!(leader.quorum_confirmed(), "leader");
    assert!(follower.quorum_confirmed(), "voter follower");
    assert!(leader.get_cluster().await.is_ok());
    assert!(follower.get_cluster().await.is_ok());
    for n in &nodes {
        wait_until("membership known", 10, || {
            n.raft()
                .metrics()
                .borrow()
                .membership_config
                .membership()
                .nodes()
                .count()
                == 3
        })
        .await;
        assert_eq!(n.get_cluster().await.unwrap().dcs_nodes, Some(3));
    }

    // The leader stops. The learner's `current_leader` stays set (openraft
    // never starts an election on a learner), so only the contact time can
    // tell.
    leader.raft().shutdown().await.unwrap();
    wait_until("learner not confirmed", 10, || !learner.quorum_confirmed()).await;
    assert!(
        learner.raft().metrics().borrow().current_leader.is_some(),
        "premise: the learner still names a leader"
    );
    match learner.get_cluster().await {
        Err(Error::Dcs(why)) => assert!(why.contains("no contact with the Raft leader"), "{why}"),
        other => panic!("expected an error, got {other:?}"),
    }
    let _ = (
        follower.raft().shutdown().await,
        learner.raft().shutdown().await,
    );
}
