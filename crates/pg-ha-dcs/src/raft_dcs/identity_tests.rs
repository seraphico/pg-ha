//! In-process multi-node tests for node identity: first bootstrap by the
//! smallest id, adoption of the cluster id, restarts and refusals.
use super::*;
use std::path::Path;
use std::time::Duration;

fn test_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("pg-ha-identity-{}-{label}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn open(name: &str, dir: &Path) -> RaftDcs {
    RaftDcs::open_persistent(
        name.into(),
        "identity".into(),
        "service".into(),
        30,
        10,
        15,
        dir.to_path_buf(),
        None,
    )
    .await
    .expect("open node")
}

/// Design premise: openraft 0.9.24 accepts replication on a node that never
/// called `initialize`. The leader's two-voter quorum needs that node's
/// acknowledgement, so a committed write proves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn node_that_never_called_initialize_accepts_replication() {
    let base = test_dir("premise");
    let mut listeners = Vec::new();
    for _ in 0..2 {
        listeners.push(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addrs: Vec<String> = listeners
        .iter()
        .map(|l| l.local_addr().unwrap().to_string())
        .collect();
    let mut nodes = Vec::new();
    let mut servers = Vec::new();
    for (i, listener) in listeners.into_iter().enumerate() {
        let dcs = open(&format!("node{i}"), &base.join(format!("n{i}"))).await;
        let router = crate::raft_router(dcs.raft().clone());
        servers.push(tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        }));
        nodes.push(Arc::new(dcs));
    }
    let ids: Vec<NodeId> = nodes.iter().map(|n| n.identity().node_id).collect();
    assert_ne!(ids[0], ids[1]);
    assert!(nodes[1].store().is_pristine().await);
    assert!(nodes[1].raft().metrics().borrow().current_leader.is_none());

    // Only node 0 initializes, with both voters.
    let members = vec![(ids[0], addrs[0].clone()), (ids[1], addrs[1].clone())];
    nodes[0].bootstrap_cluster(&members).await.unwrap();
    nodes[0].wait_for_leader(20).await.unwrap();
    let ok = nodes[0]
        .propose(Request::Set {
            key: "/identity/service/premise".into(),
            value: "replicated".into(),
            ttl: None,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: current_millis(),
        })
        .await;
    assert!(matches!(ok, Ok(Response::Ok { .. })), "{ok:?}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let on_b = nodes[1].store().get("/identity/service/premise").await;
        if on_b.is_some_and(|e| e.value == "replicated") {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "node 1 never received the entry"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        nodes[1].raft().metrics().borrow().current_leader,
        Some(ids[0])
    );
    assert!(!nodes[1].store().is_pristine().await);
    for s in servers {
        s.abort();
    }
    for n in &nodes {
        let _ = n.raft().shutdown().await;
    }
    let _ = std::fs::remove_dir_all(&base);
}
