//! On-disk format tests: the checked-in v2 data directory opens and returns
//! the same state and identity, the v0 directory is refused untouched, files
//! carry a format version, unversioned JSON files keep working, newer WAL and
//! JSON versions are refused, Raft state without a WAL identity is refused,
//! and damaged or unreadable files fail startup instead of being treated as
//! absent.

use super::reference_dir::{self, log_id};
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

const JSON_FILES: [&str; 4] = [
    "hard_state.json",
    "state_machine.json",
    "membership.json",
    "snapshot.json",
];

fn fresh_dir(label: &str) -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "pg-ha-format-{}-{}-{}",
        std::process::id(),
        label,
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn fixture_copy(name: &str) -> PathBuf {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures")
        .join(name);
    let dst = fresh_dir("fixture");
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), dst.join(entry.file_name())).unwrap();
    }
    dst
}

async fn current_reference_dir(label: &str) -> PathBuf {
    let dir = fresh_dir(label);
    reference_dir::create(&dir).await;
    dir
}

/// Everything the store holds in memory after loading, as JSON. Snapshot bytes
/// are compared as parsed JSON because map order in the serialized state
/// machine is not stable.
async fn state_json(dir: &std::path::Path) -> serde_json::Value {
    let store = MemStore::new_persistent(dir.to_path_buf()).expect("open data dir");
    let inner = store.inner.read().await;
    let snapshot = inner.snapshot.as_ref().map(|s| {
        serde_json::json!({
            "meta": s.meta,
            "data": serde_json::from_slice::<serde_json::Value>(&s.data).unwrap(),
        })
    });
    let identity = store.identity();
    serde_json::json!({
        "node_id": format!("{:016x}", identity.node_id),
        "cluster_id": identity.cluster_id.map(|c| format!("{c:032x}")),
        "vote": inner.vote,
        "committed": inner.committed,
        "log": inner.log,
        "last_purged": inner.last_purged,
        "state_machine": inner.state_machine,
        "last_applied": inner.last_applied_log,
        "last_membership": inner.last_membership,
        "snapshot": snapshot,
    })
}

fn rewrite_json(dir: &std::path::Path, file: &str, f: impl FnOnce(&mut serde_json::Value)) {
    let path = dir.join(file);
    let mut v: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    f(&mut v);
    std::fs::write(&path, serde_json::to_vec(&v).unwrap()).unwrap();
}

#[tokio::test]
async fn v2_data_dir_opens_and_returns_the_reference_state() {
    let fixture = fixture_copy("data-dir-v2");
    let state = state_json(&fixture).await;

    // Same state as a directory written by the current code.
    let current = current_reference_dir("current").await;
    assert!(
        state == state_json(&current).await,
        "state differs from the current build"
    );

    // Spot checks, so a wrong reference cannot make both sides agree.
    assert_eq!(state["node_id"], "8000000000000007");
    assert_eq!(state["cluster_id"], "0123456789abcdef0011223344556677");
    assert_eq!(state["vote"]["leader_id"]["term"], 3);
    assert_eq!(state["committed"]["index"], 7);
    assert_eq!(state["last_purged"]["index"], 4);
    assert_eq!(state["last_applied"]["index"], 7);
    assert_eq!(state["snapshot"]["meta"]["last_log_id"]["index"], 7);
    let log = state["log"].as_object().unwrap();
    assert_eq!(
        log.keys().map(String::as_str).collect::<Vec<_>>(),
        ["5", "6", "7", "8", "9"]
    );
    assert_eq!(
        log["8"]["log_id"]["leader_id"]["term"], 2,
        "truncate replayed"
    );
    assert_eq!(log["9"]["log_id"]["leader_id"]["term"], 2);
    let configs = &state["last_membership"]["membership"]["configs"];
    assert_eq!(
        configs.as_array().unwrap().len(),
        2,
        "joint membership kept"
    );
    assert_eq!(state["last_membership"]["log_id"]["index"], 5);
    let data = state["state_machine"]["data"].as_object().unwrap();
    for k in [
        "/svc/a/leader",
        "/svc/a/config",
        "/svc/a/members/node1",
        "/svc/a/members/node2",
        "/svc/a/timeline",
    ] {
        assert!(data.contains_key(k), "{k} missing");
    }
    assert!(!data.contains_key("/svc/a/dropped-8"));

    // The directory is writable and survives another restart.
    let mut s = Arc::new(MemStore::new_persistent(fixture.clone()).unwrap());
    s.append_to_log([Entry {
        log_id: log_id(2, 10),
        payload: openraft::EntryPayload::Blank,
    }])
    .await
    .unwrap();
    drop(s);
    let again = state_json(&fixture).await;
    assert_eq!(again["log"].as_object().unwrap().len(), 6);
}

fn dir_contents(dir: &std::path::Path) -> Vec<(String, Vec<u8>)> {
    let mut v: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                std::fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    v.sort();
    v
}

#[tokio::test]
async fn v0_data_dir_is_refused_and_left_untouched() {
    let fixture = fixture_copy("data-dir-v0");
    let before = dir_contents(&fixture);
    let err = MemStore::new_persistent(fixture.clone())
        .expect_err("version 0 WAL")
        .to_string();
    assert!(
        err.contains("raft_log.wal")
            && err.contains("format_version 0")
            && err.contains("not migrated"),
        "unclear error: {err}"
    );
    assert!(before == dir_contents(&fixture), "directory changed");
}

#[tokio::test]
async fn current_build_writes_format_versions() {
    let dir = current_reference_dir("versions").await;
    for file in JSON_FILES {
        let v: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join(file)).unwrap()).unwrap();
        assert_eq!(v["format_version"], JSON_FORMAT_VERSION, "{file}");
    }
    let replayed = crate::wal::replay_wal(&dir.join("raft_log.wal")).unwrap();
    assert_eq!(replayed.format_version, crate::wal::WAL_FORMAT_VERSION);
}

#[tokio::test]
async fn files_without_format_version_are_read_as_version_0() {
    let dir = current_reference_dir("unversioned").await;
    let expected = state_json(&dir).await;
    for file in JSON_FILES {
        rewrite_json(&dir, file, |v| {
            assert!(
                v.as_object_mut()
                    .unwrap()
                    .remove("format_version")
                    .is_some()
            );
        });
    }
    assert!(expected == state_json(&dir).await, "state differs");
}

#[tokio::test]
async fn newer_json_format_version_is_refused_for_every_file() {
    for file in JSON_FILES {
        let dir = current_reference_dir("newer-json").await;
        rewrite_json(&dir, file, |v| {
            v["format_version"] = (u64::from(JSON_FORMAT_VERSION) + 1).into();
        });
        let err = MemStore::new_persistent(dir).expect_err(file).to_string();
        assert!(
            err.contains(file) && err.contains("format_version"),
            "unclear error for {file}: {err}"
        );
    }
}

#[tokio::test]
async fn unreadable_json_format_version_is_refused() {
    for bad in [
        serde_json::json!("two"),
        serde_json::json!(-1),
        serde_json::json!(1.5),
        serde_json::json!(null),
    ] {
        let dir = current_reference_dir("bad-version").await;
        rewrite_json(&dir, "membership.json", |v| {
            v["format_version"] = bad.clone()
        });
        let err = MemStore::new_persistent(dir)
            .expect_err("bad version")
            .to_string();
        assert!(err.contains("membership.json"), "{err}");
    }
}

#[tokio::test]
async fn newer_wal_format_version_is_refused() {
    let dir = current_reference_dir("newer-wal").await;
    let path = dir.join("raft_log.wal");
    let mut bytes = std::fs::read(&path).unwrap();
    // First record: magic(2) type(1) length(4) payload(13) crc(4); the
    // payload starts with the format version (u32 LE).
    assert_eq!(&bytes[..3], &[0x52, 0x41, 4], "first record is the header");
    assert_eq!(&bytes[3..7], &13u32.to_le_bytes());
    bytes[7..11].copy_from_slice(&(crate::wal::WAL_FORMAT_VERSION + 1).to_le_bytes());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&bytes[2..20]);
    bytes[20..24].copy_from_slice(&hasher.finalize().to_le_bytes());
    std::fs::write(&path, &bytes).unwrap();

    let err = MemStore::new_persistent(dir)
        .expect_err("newer WAL")
        .to_string();
    assert!(
        err.contains("raft_log.wal") && err.contains("format_version"),
        "unclear error: {err}"
    );
}

/// Damages the file at the given path in place.
type Damage = fn(&std::path::Path);

#[tokio::test]
async fn damaged_or_unreadable_json_is_refused_for_every_file() {
    // Not JSON, JSON with a wrong field type, and a path that cannot be read.
    let damage: [(&str, Damage); 3] = [
        ("truncated", |p| {
            let text = std::fs::read(p).unwrap();
            std::fs::write(p, &text[..text.len() / 2]).unwrap();
        }),
        ("wrong type", |p| {
            std::fs::write(p, r#"{"format_version":1,"vote":"x","committed":7,"last_applied_log":"x","last_membership":"x","meta":"x","data":"x"}"#).unwrap();
        }),
        ("unreadable", |p| {
            std::fs::remove_file(p).unwrap();
            std::fs::create_dir(p).unwrap();
        }),
    ];
    for file in JSON_FILES {
        for (kind, f) in damage {
            let dir = current_reference_dir("damaged-json").await;
            let path = dir.join(file);
            f(&path);
            let err = MemStore::new_persistent(dir.clone())
                .expect_err(&format!("{file} {kind}"))
                .to_string();
            assert!(
                err.contains(file) && err.contains("refusing to start"),
                "unclear error for {file} ({kind}): {err}"
            );
        }
    }
}

/// Offset of the first log record in the reference WAL: the header record
/// (magic, type, length, 13-byte payload, crc) and the Identity record
/// (magic, type, length, 16-byte payload, crc).
const FIRST_RECORD: usize = (2 + 1 + 4 + 13 + 4) + (2 + 1 + 4 + 16 + 4);

#[tokio::test]
async fn wal_damaged_before_its_last_record_is_refused() {
    let dir = current_reference_dir("damaged-wal").await;
    let path = dir.join("raft_log.wal");
    let mut bytes = std::fs::read(&path).unwrap();
    let before = crate::wal::replay_wal(&path).unwrap();
    assert!(before.log.len() >= 2, "premise: several log records");
    // Flip one payload byte of the first log record.
    bytes[FIRST_RECORD + 7] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();

    let err = MemStore::new_persistent(dir)
        .expect_err("damaged WAL")
        .to_string();
    assert!(
        err.contains("raft_log.wal") && err.contains("damaged"),
        "unclear error: {err}"
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "WAL must be left untouched"
    );
}

#[tokio::test]
async fn unopenable_wal_fails_startup_instead_of_running_without_it() {
    let dir = fresh_dir("unopenable-wal");
    std::fs::create_dir(dir.join("raft_log.wal")).unwrap();
    let err = MemStore::new_persistent(dir)
        .expect_err("unopenable WAL")
        .to_string();
    assert!(err.contains("Logs"), "{err}");
}

#[tokio::test]
async fn data_dir_that_cannot_be_created_fails_startup() {
    let dir = fresh_dir("not-a-dir");
    let file = dir.join("file");
    std::fs::write(&file, b"x").unwrap();
    let err = MemStore::new_persistent(file.join("raft"))
        .expect_err("data dir under a regular file")
        .to_string();
    assert!(err.contains("cannot create raft data dir"), "{err}");
}

#[tokio::test]
async fn raft_state_without_a_valid_wal_header_is_refused_and_no_wal_is_created() {
    for file in JSON_FILES {
        // The WAL is missing.
        let dir = current_reference_dir("no-wal").await;
        std::fs::remove_file(dir.join("raft_log.wal")).unwrap();
        for other in JSON_FILES.into_iter().filter(|f| *f != file) {
            std::fs::remove_file(dir.join(other)).unwrap();
        }
        let err = MemStore::new_persistent(dir.clone())
            .expect_err(file)
            .to_string();
        assert!(
            err.contains(file) && err.contains("no valid node identity"),
            "unclear error for {file}: {err}"
        );
        assert!(!dir.join("raft_log.wal").exists(), "{file}: WAL created");
    }
}

#[tokio::test]
async fn damaged_header_alone_is_torn_without_raft_state_and_refused_with_it() {
    // N1: only a damaged header and no Raft state: a new node id is made.
    let dir = fresh_dir("n1-torn");
    {
        let s = MemStore::new_persistent_with_node_id(dir.clone(), 7).unwrap();
        assert_eq!(s.identity().node_id, 7);
    }
    let path = dir.join("raft_log.wal");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[12] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();
    let s = MemStore::new_persistent(dir.clone()).expect("torn header, no Raft state");
    assert_ne!(s.identity().node_id, 0);
    drop(s);

    // The same damage with a Raft state file present is refused untouched.
    let dir = fresh_dir("n1-state");
    let mut s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    s.save_vote(&Vote::new(1, 1)).await.unwrap();
    drop(s);
    let path = dir.join("raft_log.wal");
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[12] ^= 0xff;
    std::fs::write(&path, &bytes).unwrap();
    let err = MemStore::new_persistent(dir)
        .expect_err("damaged header with Raft state")
        .to_string();
    assert!(err.contains("no valid node identity"), "{err}");
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "WAL must be untouched"
    );
}

#[tokio::test]
async fn node_id_is_random_stable_and_checked() {
    let dir = fresh_dir("node-id");
    let first = MemStore::new_persistent(dir.clone()).unwrap().identity();
    assert_ne!(first.node_id, 0);
    assert_eq!(first.cluster_id, None);
    assert_eq!(
        MemStore::new_persistent(dir.clone()).unwrap().identity(),
        first
    );
    // Seeded: the same id passes, another one is refused.
    MemStore::new_persistent_with_node_id(dir.clone(), first.node_id).unwrap();
    let err = MemStore::new_persistent_with_node_id(dir, first.node_id ^ 1)
        .expect_err("different node id")
        .to_string();
    assert!(err.contains("belongs to node"), "{err}");
    // A new directory with a seed uses it.
    let dir = fresh_dir("node-id-seed");
    let s = MemStore::new_persistent_with_node_id(dir, 3).unwrap();
    assert_eq!(s.identity().node_id, 3);
}

#[tokio::test]
async fn failing_random_source_fails_startup_and_creates_no_wal() {
    let dir = fresh_dir("no-random");
    let err = MemStore::open_persistent(dir.clone(), None, || {
        Err(std::io::Error::other(
            "cannot read random bytes for node_id",
        ))
    })
    .expect_err("no entropy")
    .to_string();
    assert!(err.contains("cannot read random bytes"), "{err}");
    assert!(!dir.join("raft_log.wal").exists());
}

#[tokio::test]
async fn cluster_id_is_assigned_once_and_survives_restart() {
    let dir = fresh_dir("cluster-id");
    let s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    let c = s.ensure_cluster_id().await.unwrap();
    assert_ne!(c, 0);
    assert_eq!(s.ensure_cluster_id().await.unwrap(), c);
    s.adopt_cluster_id(c).await.unwrap();
    let err = s.adopt_cluster_id(c ^ 1).await.expect_err("other cluster");
    assert!(matches!(err, AdoptError::Mismatch { .. }), "{err}");
    drop(s);
    let s = MemStore::new_persistent(dir).unwrap();
    assert_eq!(s.identity().cluster_id, Some(c));
}

#[tokio::test]
async fn adopting_a_cluster_id_needs_a_pristine_node() {
    let dir = fresh_dir("not-pristine");
    let mut s = Arc::new(MemStore::new_persistent(dir).unwrap());
    assert!(s.is_pristine().await);
    s.save_vote(&Vote::new(1, 1)).await.unwrap();
    assert!(!s.is_pristine().await);
    let err = s.adopt_cluster_id(5).await.expect_err("not pristine");
    assert!(matches!(err, AdoptError::NotPristine), "{err}");
    assert_eq!(s.identity().cluster_id, None);
}

/// Reading the identity must not wait for the WAL lock, which compaction and
/// fsync hold for a long time.
#[tokio::test]
async fn identity_is_readable_while_the_wal_lock_is_held() {
    let dir = fresh_dir("identity-unblocked");
    let store = Arc::new(MemStore::new_persistent(dir).unwrap());
    let expected = store.identity();
    let wal = store.wal.clone().unwrap();
    let (locked_tx, locked_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let holder = std::thread::spawn(move || {
        let _guard = wal.lock().unwrap();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();
    let reader = {
        let store = store.clone();
        std::thread::spawn(move || store.identity())
    };
    let started = std::time::Instant::now();
    while !reader.is_finished() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "identity() is blocked by the WAL lock"
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    assert_eq!(reader.join().unwrap(), expected);
    release_tx.send(()).unwrap();
    holder.join().unwrap();
}
fn blank_entry() -> LogEntry {
    Entry {
        log_id: log_id(1, 1),
        payload: openraft::EntryPayload::Blank,
    }
}
/// A valid Header without a cluster id and any Raft state is refused with the
/// files untouched; with the cluster id, or without Raft state, it starts.
#[tokio::test]
async fn raft_state_without_a_cluster_id_is_refused() {
    // JSON state (a vote) without a cluster id.
    let dir = fresh_dir("no-cid-vote");
    let mut s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    s.save_vote(&Vote::new(1, 1)).await.unwrap();
    drop(s);
    let before = dir_contents(&dir);
    let err = MemStore::new_persistent(dir.clone())
        .expect_err("vote without cluster id")
        .to_string();
    assert!(err.contains("records no cluster_id"), "{err}");
    assert_eq!(dir_contents(&dir), before, "files must be untouched");

    // A log entry in the WAL without a cluster id.
    let dir = fresh_dir("no-cid-log");
    let mut s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    s.append_to_log([blank_entry()]).await.unwrap();
    drop(s);
    let before = dir_contents(&dir);
    let err = MemStore::new_persistent(dir.clone())
        .expect_err("log without cluster id")
        .to_string();
    assert!(err.contains("records no cluster_id"), "{err}");
    assert_eq!(dir_contents(&dir), before, "files must be untouched");

    // The same state after the cluster id was recorded starts normally.
    let dir = fresh_dir("with-cid");
    let mut s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    s.adopt_cluster_id(9).await.unwrap();
    s.append_to_log([blank_entry()]).await.unwrap();
    drop(s);
    assert_eq!(
        MemStore::new_persistent(dir).unwrap().identity().cluster_id,
        Some(9)
    );

    // No Raft state: a node that has no cluster id yet restarts fine.
    let dir = fresh_dir("pristine");
    let id = MemStore::new_persistent(dir.clone()).unwrap().identity();
    assert_eq!(MemStore::new_persistent(dir).unwrap().identity(), id);
}
