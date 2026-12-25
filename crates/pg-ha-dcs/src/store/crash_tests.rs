//! Crash-injection tests for the persistent store.
//!
//! For each storage operation the test first runs it once with recording on,
//! which lists every persistence point the code passes (temp file written,
//! renamed, WAL record flushed, fsynced, compaction steps, ...). It then
//! repeats the operation once per point with a simulated process death at that
//! point (see `crate::fault`), drops the store without running destructors,
//! reopens the directory like a restart and checks:
//!
//! - the store opens (a failure here is a finding, not hidden),
//! - `last_applied` never points past the data that is present,
//! - everything acknowledged before the crash is still there, and an
//!   operation that returned `Ok` is fully durable,
//! - recovery (re-applying the log after `last_applied`, as openraft does)
//!   reaches the full committed state.
//!
//! Every scenario also runs on a node that already has a node id and a
//! cluster id; both must be identical after every crash point. Dedicated
//! tests cover creating the WAL, assigning the cluster id and compaction right
//! after it.
//!
//! Run with `--nocapture` to print one line per point (`POINT|...`).

#![allow(clippy::result_large_err)] // openraft's StorageError is the error type of every storage method

use super::*;
use crate::fault;
use openraft::CommittedLeaderId;
use std::sync::atomic::{AtomicU64, Ordering};

type Store = Arc<MemStore>;

fn log_id(index: u64) -> LogId<NodeId> {
    LogId::new(CommittedLeaderId::new(1, 1), index)
}

fn key(i: u64) -> String {
    format!("k{i}")
}

fn set_request(i: u64, value: String) -> Request {
    Request::Set {
        key: key(i),
        value,
        ttl: None,
        prev_exist: None,
        prev_value: None,
        prev_version: None,
        now: 1000,
    }
}

fn entry(i: u64) -> LogEntry {
    Entry {
        log_id: log_id(i),
        payload: openraft::EntryPayload::Normal(set_request(i, format!("v{i}"))),
    }
}

/// An entry whose WAL record pushes the file past `COMPACTION_THRESHOLD`.
fn big_entry(i: u64) -> LogEntry {
    Entry {
        log_id: log_id(i),
        payload: openraft::EntryPayload::Normal(set_request(
            i,
            "x".repeat(COMPACTION_THRESHOLD as usize + 64 * 1024),
        )),
    }
}

fn fresh_dir(label: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "pg-ha-crash-{}-{}-{}",
        std::process::id(),
        label,
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn open(dir: &std::path::Path) -> Result<Store, StorageError<NodeId>> {
    MemStore::new_persistent(dir.to_path_buf()).map(Arc::new)
}

#[derive(Clone, Copy, Debug)]
enum Sc {
    /// Apply entries 3 and 4 after 1 and 2 were applied.
    Apply,
    /// Append entries 2..=4 in one call after entry 1.
    Append,
    /// Append a large entry; the WAL write triggers compaction.
    AppendCompacting,
    /// Truncate from index 4 of a 5 entry log.
    Truncate,
    /// Purge up to index 3 after a snapshot at 5.
    Purge,
    /// Purge whose WAL write triggers compaction.
    PurgeCompacting,
    /// Build a snapshot after applying 1..=3.
    BuildSnapshot,
    /// Install a snapshot at index 6 on a store that applied 1..=2.
    InstallSnapshot,
    SaveVote,
    SaveCommitted,
}

async fn setup(sc: Sc, s: &mut Store) {
    match sc {
        Sc::Apply => {
            s.append_to_log((1..=4).map(entry)).await.unwrap();
            s.apply_to_state_machine(&[entry(1), entry(2)])
                .await
                .unwrap();
        }
        Sc::Append => s.append_to_log([entry(1)]).await.unwrap(),
        Sc::AppendCompacting => s.append_to_log([entry(1)]).await.unwrap(),
        Sc::Truncate => s.append_to_log((1..=5).map(entry)).await.unwrap(),
        Sc::Purge => {
            s.append_to_log((1..=5).map(entry)).await.unwrap();
            s.apply_to_state_machine(&(1..=5).map(entry).collect::<Vec<_>>())
                .await
                .unwrap();
            s.build_snapshot().await.unwrap();
        }
        Sc::PurgeCompacting => {
            s.append_to_log([entry(1), big_entry(2)]).await.unwrap();
            s.apply_to_state_machine(&[entry(1)]).await.unwrap();
            s.build_snapshot().await.unwrap();
        }
        Sc::BuildSnapshot => {
            s.append_to_log((1..=3).map(entry)).await.unwrap();
            s.apply_to_state_machine(&(1..=3).map(entry).collect::<Vec<_>>())
                .await
                .unwrap();
        }
        Sc::InstallSnapshot => {
            s.append_to_log((1..=2).map(entry)).await.unwrap();
            s.apply_to_state_machine(&[entry(1), entry(2)])
                .await
                .unwrap();
        }
        Sc::SaveVote => s.save_vote(&Vote::new(1, 1)).await.unwrap(),
        Sc::SaveCommitted => s.save_committed(Some(log_id(2))).await.unwrap(),
    }
}

async fn op(sc: Sc, s: &mut Store) -> Result<(), StorageError<NodeId>> {
    match sc {
        Sc::Apply => s
            .apply_to_state_machine(&[entry(3), entry(4)])
            .await
            .map(|_| ()),
        Sc::Append => s.append_to_log((2..=4).map(entry)).await,
        Sc::AppendCompacting => s.append_to_log([big_entry(2)]).await,
        Sc::Truncate => s.delete_conflict_logs_since(log_id(4)).await,
        Sc::Purge => s.purge_logs_upto(log_id(3)).await,
        Sc::PurgeCompacting => s.purge_logs_upto(log_id(1)).await,
        Sc::BuildSnapshot => s.build_snapshot().await.map(|_| ()),
        Sc::InstallSnapshot => {
            let mut sm = KvStateMachine::new();
            for i in 1..=6 {
                sm.apply(&set_request(i, format!("v{i}")), i);
            }
            let meta = SnapshotMeta {
                last_log_id: Some(log_id(6)),
                last_membership: StoredMembership::default(),
                snapshot_id: "crash-test".into(),
            };
            let data = serde_json::to_vec(&sm).unwrap();
            // openraft purges a lagging follower's log before it installs the
            // snapshot that covers it.
            s.purge_logs_upto(log_id(6)).await?;
            s.install_snapshot(&meta, Box::new(Cursor::new(data))).await
        }
        Sc::SaveVote => s.save_vote(&Vote::new(2, 1)).await,
        Sc::SaveCommitted => s.save_committed(Some(log_id(4))).await,
    }
}

/// Everything read back from a reopened store.
struct Observed {
    applied: u64,
    keys: Vec<u64>,
    log: Vec<u64>,
    last_purged: Option<u64>,
    snapshot: Option<u64>,
    vote_term: Option<u64>,
    committed: Option<u64>,
}

impl Observed {
    fn summary(&self) -> String {
        format!(
            "applied={} data=k{:?} log={:?} purged={:?} snapshot={:?} vote_term={:?} committed={:?}",
            self.applied,
            self.keys,
            self.log,
            self.last_purged,
            self.snapshot,
            self.vote_term,
            self.committed
        )
    }
}

async fn observe(s: &mut Store) -> Observed {
    let mut keys = Vec::new();
    for i in 1..=8 {
        if s.get(&key(i)).await.is_some() {
            keys.push(i);
        }
    }
    let inner = s.inner.read().await;
    Observed {
        applied: inner.last_applied_log.map_or(0, |l| l.index),
        keys,
        log: inner.log.keys().copied().collect(),
        last_purged: inner.last_purged.map(|l| l.index),
        snapshot: inner
            .snapshot
            .as_ref()
            .and_then(|x| x.meta.last_log_id.map(|l| l.index)),
        vote_term: inner.vote.map(|v| v.leader_id().term),
        committed: inner.committed.map(|l| l.index),
    }
}

/// Properties that hold at every point for every scenario.
fn check_generic(sc: Sc, point: &str, o: &Observed) {
    let ctx = format!("{sc:?} @ {point}: {}", o.summary());
    // (c) last_applied never points past the data that is present.
    for i in 1..=o.applied {
        assert!(
            o.keys.contains(&i),
            "last_applied={} but the data lacks k{i}: {ctx}",
            o.applied
        );
    }
    // A purged log needs a snapshot that covers it, or a far-behind follower
    // cannot be caught up.
    if let Some(p) = o.last_purged {
        assert!(
            o.snapshot.is_some_and(|s| s >= p),
            "log purged up to {p} without a covering snapshot: {ctx}"
        );
    }
    // The log is always one contiguous run.
    for w in o.log.windows(2) {
        assert_eq!(w[0] + 1, w[1], "log has a gap: {ctx}");
    }
}

/// Scenario specific properties. `acked` is true when the operation returned `Ok`.
fn check_scenario(sc: Sc, point: &str, acked: bool, o: &Observed) {
    let ctx = format!("{sc:?} @ {point} (acked={acked}): {}", o.summary());
    match sc {
        Sc::Apply => {
            // Entries 1..=4 were acknowledged by the log before the crash.
            assert_eq!(o.log, vec![1, 2, 3, 4], "{ctx}");
            assert!(o.applied >= 2, "{ctx}");
            if acked {
                assert_eq!(o.applied, 4, "{ctx}");
                assert_eq!(o.keys, vec![1, 2, 3, 4], "{ctx}");
            }
        }
        Sc::Append => {
            assert!(o.log.first() == Some(&1), "acked entry 1 lost: {ctx}");
            // Prefix: an unacknowledged batch may be partially present.
            if acked {
                assert_eq!(o.log, vec![1, 2, 3, 4], "{ctx}");
            }
        }
        Sc::AppendCompacting => {
            assert!(o.log.first() == Some(&1), "acked entry 1 lost: {ctx}");
            if acked {
                assert_eq!(o.log, vec![1, 2], "{ctx}");
            }
        }
        Sc::Truncate => {
            assert!(o.log.starts_with(&[1, 2, 3]), "{ctx}");
            assert!(
                o.log == vec![1, 2, 3] || o.log == vec![1, 2, 3, 4, 5],
                "{ctx}"
            );
            if acked {
                assert_eq!(o.log, vec![1, 2, 3], "{ctx}");
            }
        }
        Sc::Purge => {
            assert!(o.log.ends_with(&[4, 5]), "unpurged entries lost: {ctx}");
            assert!(o.last_purged.is_none() || o.last_purged == Some(3), "{ctx}");
            assert_eq!(o.applied, 5, "{ctx}");
            assert_eq!(o.keys, vec![1, 2, 3, 4, 5], "{ctx}");
            if acked {
                assert_eq!(o.log, vec![4, 5], "{ctx}");
                assert_eq!(o.last_purged, Some(3), "{ctx}");
            }
        }
        Sc::PurgeCompacting => {
            assert!(o.log.ends_with(&[2]), "unpurged big entry lost: {ctx}");
            assert_eq!(o.applied, 1, "{ctx}");
            if acked {
                assert_eq!(o.log, vec![2], "{ctx}");
                assert_eq!(o.last_purged, Some(1), "{ctx}");
            }
        }
        Sc::BuildSnapshot => {
            assert_eq!(o.applied, 3, "{ctx}");
            assert_eq!(o.keys, vec![1, 2, 3], "{ctx}");
            assert!(o.snapshot.is_none() || o.snapshot == Some(3), "{ctx}");
            if acked {
                assert_eq!(o.snapshot, Some(3), "{ctx}");
            }
        }
        Sc::InstallSnapshot => {
            // The snapshot file is the commit point. Without it the old state
            // is intact (log kept, nothing purged); with it a restart finishes
            // the install, whatever the other files hold.
            assert!(o.snapshot.is_none() || o.snapshot == Some(6), "{ctx}");
            if o.snapshot == Some(6) {
                assert_eq!(o.applied, 6, "{ctx}");
                assert_eq!(o.keys, vec![1, 2, 3, 4, 5, 6], "{ctx}");
                assert_eq!(o.last_purged, Some(6), "{ctx}");
                assert!(o.log.is_empty(), "{ctx}");
            } else {
                assert_eq!(o.applied, 2, "{ctx}");
                assert_eq!(o.last_purged, None, "{ctx}");
                assert_eq!(o.log, vec![1, 2], "{ctx}");
            }
            if acked {
                assert_eq!(o.snapshot, Some(6), "{ctx}");
            }
        }
        Sc::SaveVote => {
            assert!(o.vote_term >= Some(1), "vote went backwards: {ctx}");
            if acked {
                assert_eq!(o.vote_term, Some(2), "{ctx}");
            }
        }
        Sc::SaveCommitted => {
            assert!(o.committed >= Some(2), "committed went backwards: {ctx}");
            if acked {
                assert_eq!(o.committed, Some(4), "{ctx}");
            }
        }
    }
}

/// Re-apply the log after `last_applied` the way openraft does on start, then
/// check the acknowledged state is complete. Only for scenarios whose log
/// still holds every acknowledged entry.
async fn check_recovery(sc: Sc, point: &str, s: &mut Store) {
    let upto = match sc {
        Sc::Apply => 4,
        Sc::Truncate => 3,
        _ => return,
    };
    let (applied, _) = s.last_applied_state().await.unwrap();
    let from = applied.map_or(0, |l| l.index) + 1;
    let pending = if from <= upto {
        s.try_get_log_entries(from..=upto).await.unwrap()
    } else {
        Vec::new()
    };
    assert_eq!(
        pending.len() as u64,
        (upto + 1).saturating_sub(from),
        "{sc:?} @ {point}: the log lost committed entries after last_applied"
    );
    if !pending.is_empty() {
        s.apply_to_state_machine(&pending).await.unwrap();
    }
    for i in 1..=upto.min(4) {
        if matches!(sc, Sc::Apply) {
            let e = s.get(&key(i)).await;
            assert_eq!(
                e.map(|e| e.value),
                Some(format!("v{i}")),
                "{sc:?} @ {point}: committed k{i} missing after recovery"
            );
        }
    }
}

/// The reopened store must accept the next write (no stuck temp files, no
/// half-written WAL tail in the way).
async fn check_usable(sc: Sc, point: &str, s: &mut Store) {
    let next = {
        let inner = s.inner.read().await;
        let last = inner.log.keys().next_back().copied();
        last.or(inner.last_purged.map(|p| p.index)).unwrap_or(0) + 1
    };
    s.append_to_log([entry(next)])
        .await
        .unwrap_or_else(|e| panic!("{sc:?} @ {point}: append after restart failed: {e}"));
}

const CLUSTER: u128 = 0x00c0_ffee_0000_0000_0000_0000_dead_beef;

/// Open a new directory and give the node its cluster id (the state every
/// scenario starts from).
async fn open_with_identity(dir: &std::path::Path) -> (Store, Identity) {
    let s = open(dir).unwrap();
    s.adopt_cluster_id(CLUSTER).await.unwrap();
    let identity = s.identity();
    assert_eq!(identity.cluster_id, Some(CLUSTER));
    (s, identity)
}

async fn run(sc: Sc) {
    // Control run: record the points, no crash.
    let dir = fresh_dir("rec");
    let (mut s, identity) = open_with_identity(&dir).await;
    setup(sc, &mut s).await;
    fault::record(&dir);
    op(sc, &mut s).await.expect("operation without a crash");
    let trace = fault::trace(&dir);
    fault::reset(&dir);
    drop(s);
    assert!(!trace.is_empty(), "{sc:?}: no persistence points recorded");
    let mut s = open(&dir).expect("reopen after a clean run");
    assert_eq!(s.identity(), identity, "{sc:?}: identity after a clean run");
    let o = observe(&mut s).await;
    check_generic(sc, "no crash", &o);
    check_scenario(sc, "no crash", true, &o);
    println!("POINT|{sc:?}|(no crash)|ok|{}", o.summary());
    let _ = std::fs::remove_dir_all(&dir);

    for (n, point) in trace.iter().enumerate() {
        let dir = fresh_dir("crash");
        let (mut s, identity) = open_with_identity(&dir).await;
        setup(sc, &mut s).await;
        fault::crash_at(&dir, n);
        let result = op(sc, &mut s).await;
        assert!(
            fault::crashed(&dir) && result.is_err(),
            "{sc:?} @ {point}: injected crash did not surface: {result:?}"
        );
        // Process death: no destructors, so buffered WAL bytes are not flushed.
        std::mem::forget(s);
        fault::reset(&dir);

        let mut s = match open(&dir) {
            Ok(s) => s,
            Err(e) => panic!("{sc:?} @ {point}: store failed to reopen: {e}"),
        };
        assert_eq!(s.identity(), identity, "{sc:?} @ {point}: identity changed");
        let o = observe(&mut s).await;
        check_generic(sc, point, &o);
        check_scenario(sc, point, false, &o);
        check_recovery(sc, point, &mut s).await;
        check_usable(sc, point, &mut s).await;
        println!("POINT|{sc:?}|{point}|ok|{}", o.summary());
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[tokio::test]
async fn crash_during_apply() {
    run(Sc::Apply).await;
}

#[tokio::test]
async fn crash_during_append() {
    run(Sc::Append).await;
}

#[tokio::test]
async fn crash_during_append_with_compaction() {
    run(Sc::AppendCompacting).await;
}

#[tokio::test]
async fn crash_during_truncate() {
    run(Sc::Truncate).await;
}

#[tokio::test]
async fn crash_during_purge() {
    run(Sc::Purge).await;
}

#[tokio::test]
async fn crash_during_purge_with_compaction() {
    run(Sc::PurgeCompacting).await;
}

#[tokio::test]
async fn crash_during_snapshot_build() {
    run(Sc::BuildSnapshot).await;
}

#[tokio::test]
async fn crash_during_snapshot_install() {
    run(Sc::InstallSnapshot).await;
}

#[tokio::test]
async fn crash_during_save_vote() {
    run(Sc::SaveVote).await;
}

#[tokio::test]
async fn crash_during_save_committed() {
    run(Sc::SaveCommitted).await;
}

/// Crash at every point of creating the WAL. The node id has not been
/// published until `open` returns, so after a crash the node is either new
/// (any id) or has the complete header it wrote; it never has Raft state
/// without an identity.
#[tokio::test]
async fn crash_during_wal_creation() {
    let dir = fresh_dir("create-rec");
    fault::record(&dir);
    let first = open(&dir).unwrap().identity();
    let trace = fault::trace(&dir);
    fault::reset(&dir);
    assert!(
        trace.iter().any(|p| p == "wal:post_create_dir_fsync"),
        "directory fsync point missing: {trace:?}"
    );
    assert_eq!(open(&dir).unwrap().identity(), first);
    for (n, point) in trace.iter().enumerate() {
        let dir = fresh_dir("create-crash");
        fault::crash_at(&dir, n);
        let result = open(&dir);
        assert!(
            fault::crashed(&dir) && result.is_err(),
            "{point}: injected crash did not surface"
        );
        fault::reset(&dir);
        // A header that reached the file whole must keep its id.
        let on_disk = std::fs::read(dir.join("raft_log.wal")).unwrap_or_default();
        let written = (on_disk.len() >= 24
            && crate::wal::replay_wal(&dir.join("raft_log.wal"))
                .is_ok_and(|r| r.identity.is_some()))
        .then(|| u64::from_le_bytes(on_disk[11..19].try_into().unwrap()));
        let mut s = open(&dir).unwrap_or_else(|e| panic!("{point}: cannot reopen: {e}"));
        let id = s.identity();
        assert_ne!(id.node_id, 0, "{point}");
        assert_eq!(id.cluster_id, None, "{point}");
        if let Some(written) = written {
            assert_eq!(id.node_id, written, "{point}: written id changed");
        }
        // The cluster id precedes the first Raft write.
        s.adopt_cluster_id(CLUSTER).await.unwrap();
        let id = s.identity();
        s.append_to_log([entry(1)]).await.unwrap();
        drop(s);
        assert_eq!(open(&dir).unwrap().identity(), id, "{point}: id not stable");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// A header that was fully written and fsynced keeps its id across a crash
/// after the fsync: record the id from a run that crashes at the last point.
#[tokio::test]
async fn crash_after_wal_creation_keeps_the_written_id() {
    let dir = fresh_dir("create-last");
    fault::crash_on(&dir, "wal:post_create_dir_fsync");
    assert!(open(&dir).is_err());
    fault::reset(&dir);
    let bytes = std::fs::read(dir.join("raft_log.wal")).unwrap();
    let written = u64::from_le_bytes(bytes[11..19].try_into().unwrap());
    assert_ne!(written, 0);
    assert_eq!(open(&dir).unwrap().identity().node_id, written);
}

/// Crash at every point of assigning the cluster id, alone and followed by a
/// compaction. The node id never changes; the cluster id is absent or the new
/// value, and the new value when the call returned `Ok`.
#[tokio::test]
async fn crash_during_cluster_id_assignment() {
    for compact in [false, true] {
        let dir = fresh_dir("cid-rec");
        let s = open(&dir).unwrap();
        fault::record(&dir);
        s.adopt_cluster_id(CLUSTER).await.unwrap();
        if compact {
            s.rewrite_wal(&*s.inner.read().await).await;
        }
        let trace = fault::trace(&dir);
        fault::reset(&dir);
        drop(s);
        assert!(!trace.is_empty());
        if compact {
            assert!(trace.iter().any(|p| p == "wal_compact:post_dir_fsync"));
        }
        for (n, point) in trace.iter().enumerate() {
            let dir = fresh_dir("cid-crash");
            let s = open(&dir).unwrap();
            let node_id = s.identity().node_id;
            fault::crash_at(&dir, n);
            let result = s.adopt_cluster_id(CLUSTER).await;
            if compact && result.is_ok() {
                s.rewrite_wal(&*s.inner.read().await).await;
            }
            assert!(fault::crashed(&dir), "{point}: crash did not happen");
            std::mem::forget(s);
            fault::reset(&dir);
            let mut s = open(&dir).unwrap_or_else(|e| panic!("{point}: cannot reopen: {e}"));
            let id = s.identity();
            assert_eq!(id.node_id, node_id, "{compact} {point}: node_id changed");
            assert!(
                id.cluster_id.is_none() || id.cluster_id == Some(CLUSTER),
                "{compact} {point}: {id:?}"
            );
            if compact && result.is_ok() {
                assert_eq!(
                    id.cluster_id,
                    Some(CLUSTER),
                    "{compact} {point}: acked id lost"
                );
            }
            // The store stays usable: assignment can be repeated, writes work.
            s.adopt_cluster_id(CLUSTER).await.unwrap();
            check_usable(Sc::Append, point, &mut s).await;
            drop(s);
            assert_eq!(
                open(&dir).unwrap().identity(),
                Identity {
                    node_id,
                    cluster_id: Some(CLUSTER)
                },
                "{compact} {point}"
            );
            let _ = std::fs::remove_dir_all(&dir);
        }
    }
}

/// A crash can also tear the WAL tail. Cutting the file at every byte of the
/// last record must leave the earlier records readable and the store usable.
#[tokio::test]
async fn torn_wal_tail_at_every_byte_keeps_earlier_entries() {
    let dir = fresh_dir("torn");
    let wal_path = dir.join("raft_log.wal");
    let before_last;
    {
        let (mut s, _) = open_with_identity(&dir).await;
        s.append_to_log((1..=3).map(entry)).await.unwrap();
        before_last = std::fs::metadata(&wal_path).unwrap().len();
        s.append_to_log([entry(4)]).await.unwrap();
    }
    let full = std::fs::read(&wal_path).unwrap();
    assert!(full.len() as u64 > before_last);
    for cut in before_last..full.len() as u64 {
        let d = fresh_dir("torn-cut");
        std::fs::write(d.join("raft_log.wal"), &full[..cut as usize]).unwrap();
        let mut s = open(&d).unwrap_or_else(|e| panic!("cut at {cut}: store failed to open: {e}"));
        let o = observe(&mut s).await;
        assert_eq!(o.log, vec![1, 2, 3], "cut at {cut}");
        s.append_to_log([entry(4)])
            .await
            .expect("append after torn tail");
        drop(s);
        let mut s = open(&d).unwrap();
        assert_eq!(observe(&mut s).await.log, vec![1, 2, 3, 4], "cut at {cut}");
        let _ = std::fs::remove_dir_all(&d);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Known gap, kept as an executable demonstration. Each JSON file is written
/// atomically but not together. `apply_to_state_machine` writes
/// `state_machine.json` first and `membership.json` (which holds
/// `last_applied_log`) second, so a process crash between them leaves data
/// AHEAD of `last_applied` (see `crash_during_apply`, which passes). If the
/// state machine file is not durable while the membership file is (for
/// example the directory fsync after the rename failed: `atomic_write_json`
/// ignores that error), a restart sees `last_applied = X` with the data of
/// `X - 1`, and openraft never re-applies X. The test forges that disk image
/// by restoring the previous `state_machine.json` after a clean apply.
#[tokio::test]
#[ignore = "known gap: membership.json (last_applied_log) can be durable while state_machine.json is not; the later single-source-of-truth storage redesign removes it"]
async fn last_applied_is_not_ahead_of_state_machine_file_when_the_data_write_is_lost() {
    let dir = fresh_dir("lost-sm");
    let sm_path = dir.join("state_machine.json");
    let mut s = open(&dir).unwrap();
    s.append_to_log((1..=2).map(entry)).await.unwrap();
    s.apply_to_state_machine(&[entry(1)]).await.unwrap();
    let sm_before = std::fs::read(&sm_path).unwrap();
    s.apply_to_state_machine(&[entry(2)]).await.unwrap();
    drop(s);
    // The state machine write of entry 2 never reached the disk.
    std::fs::write(&sm_path, sm_before).unwrap();

    let mut s = open(&dir).unwrap();
    let o = observe(&mut s).await;
    check_generic(Sc::Apply, "state_machine.json write lost", &o);
}

/// A crash between the two apply writes leaves the data ahead of
/// `last_applied`, and openraft then re-applies the entries after
/// `last_applied` on top of that data. For the request kinds the HA engine
/// uses (create-only, CAS on value, delete, recursive delete, TTL, expiry)
/// the end state must equal a straight run, whatever `last_applied` was.
#[test]
fn reapplying_a_suffix_over_newer_data_converges() {
    let set = |k: &str, v: &str, exist: Option<bool>, prev: Option<&str>, ttl: Option<u64>| {
        Request::Set {
            key: k.into(),
            value: v.into(),
            ttl,
            prev_exist: exist,
            prev_value: prev.map(String::from),
            prev_version: None,
            now: 1000,
        }
    };
    let del = |k: &str, prev: Option<&str>, rec: bool| Request::Delete {
        key: k.into(),
        prev_value: prev.map(String::from),
        recursive: rec,
    };
    let seq = vec![
        set("/leader", "a", Some(false), None, Some(30)),
        set("/leader", "a", None, Some("a"), Some(30)),
        set("/cfg", "1", None, None, None),
        del("/leader", Some("a"), false),
        set("/leader", "b", Some(false), None, Some(30)),
        set("/m/x", "1", None, None, Some(5)),
        set("/m/y", "2", None, None, None),
        Request::ExpireKeys { now: 1000 + 6_000 },
        del("/m/", None, true),
        set("/m/z", "3", Some(false), None, None),
        set("/cfg", "2", None, Some("1"), None),
        set("/cfg", "3", None, Some("1"), None),
    ];
    let run = |n: usize, start: usize, sm: &mut KvStateMachine| {
        for (i, r) in seq.iter().enumerate().take(n).skip(start) {
            sm.apply(r, i as u64 + 1);
        }
    };
    let mut straight = KvStateMachine::new();
    run(seq.len(), 0, &mut straight);
    let expected = serde_json::to_value(&straight).unwrap();
    for applied in 0..=seq.len() {
        for ahead in applied..=seq.len() {
            let mut sm = KvStateMachine::new();
            run(ahead, 0, &mut sm);
            run(seq.len(), applied, &mut sm);
            assert_eq!(
                serde_json::to_value(&sm).unwrap(),
                expected,
                "last_applied={applied}, data through {ahead}"
            );
        }
    }
}

/// Build a directory the way the previous layout left it after a crash inside
/// a snapshot install, by running a real install and then putting back the
/// files the old order had not yet written.
async fn install_then_rewind_files(keep_snapshot: bool) -> PathBuf {
    let dir = fresh_dir("legacy");
    let (mut s, _) = open_with_identity(&dir).await;
    setup(Sc::InstallSnapshot, &mut s).await;
    let old_membership = std::fs::read(dir.join("membership.json")).unwrap();
    let old_state_machine = std::fs::read(dir.join("state_machine.json")).unwrap();
    op(Sc::InstallSnapshot, &mut s).await.unwrap();
    drop(s);
    std::fs::write(dir.join("membership.json"), old_membership).unwrap();
    if !keep_snapshot {
        std::fs::remove_file(dir.join("snapshot.json")).unwrap();
        // The old order had written the new state machine by then.
    } else {
        std::fs::write(dir.join("state_machine.json"), old_state_machine).unwrap();
    }
    dir
}

/// snapshot.json durable, membership.json and state_machine.json still old
/// (the state a crash after the snapshot file leaves, in any layout): the
/// store finishes the install on open.
#[tokio::test]
async fn open_finishes_an_install_interrupted_after_the_snapshot_file() {
    let dir = install_then_rewind_files(true).await;
    let mut s = open(&dir).expect("open");
    let o = observe(&mut s).await;
    assert_eq!(o.applied, 6, "{}", o.summary());
    assert_eq!(o.keys, vec![1, 2, 3, 4, 5, 6], "{}", o.summary());
    assert_eq!(o.last_purged, Some(6), "{}", o.summary());
    assert!(o.log.is_empty(), "{}", o.summary());
    // The purge was made durable by the open: a second open agrees.
    drop(s);
    let mut s = open(&dir).expect("second open");
    let o2 = observe(&mut s).await;
    assert_eq!(o2.last_purged, Some(6), "{}", o2.summary());
    let _ = std::fs::remove_dir_all(&dir);
}

/// The previous layout could leave the log purged to the snapshot id with no
/// snapshot file and an older applied state. That node cannot be repaired
/// (the purged entries are gone): opening it is refused with a message that
/// names the way out.
#[tokio::test]
async fn open_refuses_a_log_purged_past_the_applied_state_without_a_snapshot() {
    let dir = install_then_rewind_files(false).await;
    let err = match open(&dir) {
        Ok(_) => panic!("a log purged past the applied state must not open"),
        Err(e) => e.to_string(),
    };
    assert!(
        err.contains("purged up to index 6") && err.contains("remove its data directory"),
        "unclear error: {err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
