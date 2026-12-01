//! On-disk format tests: the checked-in v0 data directory still opens and
//! returns the same state, files carry a format version, unversioned files
//! keep working, newer versions are refused, and damaged or unreadable files
//! fail startup instead of being treated as absent.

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

fn fixture_copy() -> PathBuf {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/data-dir-v0");
    let dst = fresh_dir("fixture");
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), dst.join(entry.file_name())).unwrap();
    }
    dst
}

async fn current_reference_dir(label: &str) -> PathBuf {
    let dir = fresh_dir(label);
    let mut s = Arc::new(MemStore::new_persistent(dir.clone()).unwrap());
    reference_dir::build(&mut s).await;
    drop(s);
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
    serde_json::json!({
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
async fn v0_data_dir_opens_and_returns_the_reference_state() {
    let fixture = fixture_copy();
    let state = state_json(&fixture).await;

    // Same state as a directory written by the current code.
    let current = current_reference_dir("current").await;
    assert!(
        state == state_json(&current).await,
        "state differs from the current build"
    );

    // Spot checks, so a wrong reference cannot make both sides agree.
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

    // The old directory is writable and survives another restart.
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
    // First record: magic(2) type(1) length(4) payload(4: u32 LE) crc(4).
    assert_eq!(&bytes[..3], &[0x52, 0x41, 4], "first record is the header");
    assert_eq!(&bytes[3..7], &4u32.to_le_bytes());
    bytes[7..11].copy_from_slice(&(crate::wal::WAL_FORMAT_VERSION + 1).to_le_bytes());
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&bytes[2..11]);
    bytes[11..15].copy_from_slice(&hasher.finalize().to_le_bytes());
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

/// Offset of the first byte after the WAL header record (magic, type,
/// length, 4-byte payload, crc), i.e. where the first log record starts.
const FIRST_RECORD: usize = 2 + 1 + 4 + 4 + 4;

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
