//! Builds the reference data directory used by the format regression test.
//!
//! The checked-in fixture `tests/fixtures/data-dir-v2` was produced by
//! [`create`] with the current WAL format (version 2). The regression test
//! builds the same directory with the current code and compares the state and
//! identity read back from both, so the fixture only changes when the format
//! is changed on purpose. `tests/fixtures/data-dir-v0` was written by the last
//! build of the unversioned format (no `format_version` anywhere, no WAL
//! header); the current build refuses it.

use super::*;
use openraft::{CommittedLeaderId, Membership};
use std::collections::BTreeSet;

/// Node id and cluster id recorded in the checked-in v2 fixture.
pub(super) const FIXTURE_NODE_ID: NodeId = 0x8000_0000_0000_0007;
pub(super) const FIXTURE_CLUSTER_ID: u128 = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;

/// Build the reference directory at `dir` with the fixture identity.
pub(super) async fn create(dir: &std::path::Path) {
    let mut s = Arc::new(
        MemStore::new_persistent_with_node_id(dir.to_path_buf(), FIXTURE_NODE_ID).unwrap(),
    );
    s.adopt_cluster_id(FIXTURE_CLUSTER_ID).await.unwrap();
    build(&mut s).await;
}

pub(super) fn log_id(term: u64, index: u64) -> LogId<NodeId> {
    LogId::new(CommittedLeaderId::new(term, 1), index)
}

fn normal(term: u64, index: u64, key: &str, value: &str, ttl: Option<u64>) -> LogEntry {
    Entry {
        log_id: log_id(term, index),
        payload: openraft::EntryPayload::Normal(Request::Set {
            key: key.into(),
            value: value.into(),
            ttl,
            prev_exist: None,
            prev_value: None,
            prev_version: None,
            now: 1_000_000,
        }),
    }
}

/// A store with: a vote and a committed id, Normal / Blank / joint Membership
/// entries, a truncate (entries 8 and 9 of term 1 replaced by term 2), applied
/// entries 1..=7, a snapshot at 7 and a purge up to 4.
pub(super) async fn build(store: &mut Arc<MemStore>) {
    store.save_vote(&Vote::new(3, 2)).await.unwrap();
    store.save_committed(Some(log_id(1, 7))).await.unwrap();

    let nodes = (1..=4u64)
        .map(|id| (id, BasicNode::new(format!("10.0.0.{id}:2380"))))
        .collect::<std::collections::BTreeMap<_, _>>();
    let joint = Membership::new(
        vec![BTreeSet::from([1, 2, 3]), BTreeSet::from([1, 2, 4])],
        nodes,
    );
    store
        .append_to_log([
            normal(1, 1, "/svc/a/leader", "node1", Some(30)),
            normal(1, 2, "/svc/a/config", "{\"ttl\":30}", None),
            Entry {
                log_id: log_id(1, 3),
                payload: openraft::EntryPayload::Blank,
            },
            normal(
                1,
                4,
                "/svc/a/members/node1",
                "{\"role\":\"primary\"}",
                Some(15),
            ),
            Entry {
                log_id: log_id(1, 5),
                payload: openraft::EntryPayload::Membership(joint),
            },
            normal(
                1,
                6,
                "/svc/a/members/node2",
                "{\"role\":\"replica\"}",
                Some(15),
            ),
            normal(1, 7, "/svc/a/timeline", "{\"timeline\":2}", None),
            normal(1, 8, "/svc/a/dropped-8", "x", None),
            normal(1, 9, "/svc/a/dropped-9", "y", None),
        ])
        .await
        .unwrap();
    store
        .delete_conflict_logs_since(log_id(1, 8))
        .await
        .unwrap();
    store
        .append_to_log([
            normal(2, 8, "/svc/a/after-truncate-8", "z", None),
            normal(2, 9, "/svc/a/after-truncate-9", "w", None),
        ])
        .await
        .unwrap();

    let applied: Vec<LogEntry> = store.try_get_log_entries(1..=7).await.unwrap();
    store.apply_to_state_machine(&applied).await.unwrap();
    store.build_snapshot().await.unwrap();
    store.purge_logs_upto(log_id(1, 4)).await.unwrap();
}
