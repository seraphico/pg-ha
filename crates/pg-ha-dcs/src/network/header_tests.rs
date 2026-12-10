//! Outbound identity headers on every Raft RPC, and the client side of a
//! `node removed:` refusal.
use super::*;
use axum::{Router, extract::State, http::HeaderMap, http::StatusCode};
use openraft::raft::{AppendEntriesRequest, VoteRequest};
use openraft::{SnapshotMeta, Vote};
use std::io::Cursor;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;

const OWN_ID: NodeId = 0x0abc_def0_1234_5678;
const TARGET: NodeId = 7;

#[derive(Clone, Default)]
struct Peer {
    /// Request path and headers, in arrival order.
    seen: Arc<Mutex<Vec<(String, HeaderMap)>>>,
    status: Arc<AtomicU16>,
    body: Arc<Mutex<String>>,
}

async fn answer(State(peer): State<Peer>, req: axum::extract::Request) -> (StatusCode, String) {
    peer.seen
        .lock()
        .unwrap()
        .push((req.uri().path().to_string(), req.headers().clone()));
    let status = StatusCode::from_u16(peer.status.load(Ordering::Relaxed)).unwrap();
    (status, peer.body.lock().unwrap().clone())
}

/// A peer that records every request and answers with `status` and `body`
/// (changeable through the returned handle).
async fn start_peer(status: u16, body: &str) -> (String, Peer) {
    let peer = Peer {
        status: Arc::new(AtomicU16::new(status)),
        body: Arc::new(Mutex::new(body.to_string())),
        ..Peer::default()
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let app = Router::new().fallback(answer).with_state(peer.clone());
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, peer)
}

async fn connection(addr: &str, store: Arc<MemStore>) -> NetworkConnection {
    NetworkFactory::new()
        .with_identity(store)
        .new_client(TARGET, &BasicNode::new(addr))
        .await
}

fn option() -> RPCOption {
    RPCOption::new(Duration::from_secs(5))
}

async fn vote(conn: &mut NetworkConnection) {
    let _ = conn
        .vote(VoteRequest::new(Vote::new(1, 1), None), option())
        .await;
}

fn header(headers: &HeaderMap, name: &str) -> Option<String> {
    headers.get(name).map(|v| v.to_str().unwrap().to_string())
}

#[tokio::test]
async fn every_rpc_path_carries_target_sender_and_cluster_ids() {
    let (addr, peer) = start_peer(200, "{}").await;
    let store = Arc::new(MemStore::new_with_node_id(OWN_ID));
    let cluster_id = store.ensure_cluster_id().await.unwrap();
    let mut conn = connection(&addr, store).await;

    vote(&mut conn).await;
    let _ = conn
        .append_entries(
            AppendEntriesRequest {
                vote: Vote::new(1, 1),
                prev_log_id: None,
                entries: vec![],
                leader_commit: None,
            },
            option(),
        )
        .await;
    let snapshot = Snapshot {
        meta: SnapshotMeta::default(),
        snapshot: Box::new(Cursor::new(Vec::new())),
    };
    let _ = conn
        .full_snapshot(
            Vote::new(1, 1),
            snapshot,
            std::future::pending::<ReplicationClosed>(),
            option(),
        )
        .await;

    let seen = peer.seen.lock().unwrap();
    let paths: Vec<&str> = seen.iter().map(|(p, _)| p.as_str()).collect();
    assert_eq!(paths, ["/raft/vote", "/raft/append", "/raft/snapshot"]);
    for (path, headers) in seen.iter() {
        assert_eq!(
            header(headers, SENDER_ID_HEADER).as_deref(),
            Some("0abcdef012345678"),
            "{path}"
        );
        assert_eq!(
            header(headers, TARGET_ID_HEADER).as_deref(),
            Some("0000000000000007"),
            "{path}"
        );
        assert_eq!(
            header(headers, CLUSTER_ID_HEADER),
            Some(crate::bootstrap::fmt_cluster_id(cluster_id)),
            "{path}"
        );
    }
}

/// The write forwarded to the Raft leader builds its headers the same way.
#[tokio::test]
async fn forwarded_requests_carry_the_sender_id() {
    let store = MemStore::new_with_node_id(OWN_ID);
    let req = with_identity_headers(
        reqwest::Client::new().post("http://127.0.0.1:1/raft/client-write"),
        Some(&store),
        TARGET,
    )
    .build()
    .unwrap();
    assert_eq!(
        header(req.headers(), SENDER_ID_HEADER).as_deref(),
        Some("0abcdef012345678")
    );
    assert_eq!(
        header(req.headers(), TARGET_ID_HEADER).as_deref(),
        Some("0000000000000007")
    );
}

#[tokio::test]
async fn a_refusal_for_a_removed_node_sets_the_flag_and_is_logged_once_per_interval() {
    let (addr, peer) = start_peer(409, "node removed: node 0abcdef012345678 was removed").await;
    let store = Arc::new(MemStore::new_with_node_id(OWN_ID));
    store.ensure_cluster_id().await.unwrap();
    let mut conn = connection(&addr, store.clone()).await;
    assert!(!store.raft_removed());

    for _ in 0..5 {
        vote(&mut conn).await;
    }
    assert!(store.raft_removed());
    assert_eq!(conn.removed_log.logged(), 1, "one WARN per interval");
    assert_eq!(conn.removed_log.suppressed(), 4);
    assert_eq!(peer.seen.lock().unwrap().len(), 5, "every RPC was sent");

    // Another 409 reason is not a removal.
    let other = Arc::new(MemStore::new_with_node_id(OWN_ID));
    other.ensure_cluster_id().await.unwrap();
    *peer.body.lock().unwrap() = "cluster id mismatch".to_string();
    let mut conn = connection(&addr, other.clone()).await;
    vote(&mut conn).await;
    assert!(!other.raft_removed());
    assert_eq!(conn.removed_log.logged(), 0);

    // A peer that accepts the RPC again clears the flag.
    peer.status.store(200, Ordering::Relaxed);
    *peer.body.lock().unwrap() = "{}".to_string();
    store.set_raft_removed(true);
    vote(&mut conn).await;
    let mut conn = connection(&addr, store.clone()).await;
    vote(&mut conn).await;
    assert!(!store.raft_removed());
}
