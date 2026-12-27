//! pg-ha's own state files live in `state_dir`, outside PGDATA: where they are
//! written, when they are cleared (state files first, then the data
//! directory) and when they are ignored.
use super::*;
use crate::node_state::{
    ACCEPT_TIMELINE_LOSS_FILE, GENERATION_FILE, REWIND_CHECK_MARKER, REWIND_HOLD_FILE,
};

const STATE_FILES: [&str; 3] = [
    REWIND_CHECK_MARKER,
    REWIND_HOLD_FILE,
    ACCEPT_TIMELINE_LOSS_FILE,
];

/// Plant every state file of this node.
fn plant_state_files(dir: &std::path::Path) {
    put_marker(dir);
    put_hold(dir);
    std::fs::write(state_of(dir).join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
    for name in STATE_FILES {
        assert!(state_of(dir).join(name).is_file(), "planted {name}");
    }
}

fn assert_no_state_files(dir: &std::path::Path) {
    for name in STATE_FILES {
        assert!(!state_of(dir).join(name).exists(), "{name} must be gone");
    }
}

/// Remove everything inside the data directory (a wiped node).
fn empty_data_dir(dir: &std::path::Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            std::fs::remove_dir_all(path).unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
    }
}

#[tokio::test]
async fn pg_ha_files_are_written_to_the_state_directory_not_pgdata() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-where", FakeBin::RewindFail);
    // rewind_test_ha put the marker; pg_rewind fails and the node is held.
    assert!(state_of(&dir).join(REWIND_CHECK_MARKER).is_file());
    let result = ha.rejoin_as_replica("node1").await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("operator action required")),
        "{result}"
    );
    assert!(state_of(&dir).join(REWIND_HOLD_FILE).is_file());
    let in_pgdata: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with("pg-ha."))
        .collect();
    assert!(in_pgdata.is_empty(), "pg-ha files in PGDATA: {in_pgdata:?}");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn reinitialize_clears_the_state_files_and_the_data() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "sf-reinit",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    plant_state_files(&dir);
    ha.rewind_hold = true;
    ha.rewind_hold_persisted = true;
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;
    assert_eq!(resp.status, CommandStatus::Accepted, "{}", resp.message);
    assert_no_state_files(&dir);
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    assert!(
        state_of(&dir).is_dir(),
        "the state directory itself stays for the next files"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn reinitialize_keeps_the_data_when_the_state_files_cannot_be_cleared() {
    let (mut ha, dir, tx) = identity_test_ha_with_cmd(
        "node2",
        "sf-reinit-keep",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        Some(fake_pg_bin(FakeBin::PgCtlStopOk)),
    );
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    // A non-empty directory under the hold's name cannot be removed as a file.
    let blocked = state_of(&dir).join(REWIND_HOLD_FILE);
    std::fs::create_dir_all(blocked.join("inner")).unwrap();
    let resp = send_cmd(&mut ha, &tx, ManagementCommand::Reinitialize).await;
    assert_eq!(resp.status, CommandStatus::Error, "{}", resp.message);
    assert!(resp.message.contains("state files"), "{}", resp.message);
    assert!(
        dir.join("PG_VERSION").is_file(),
        "state files go first; the data stays when that fails"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn rebuild_clears_the_state_files_before_pg_basebackup_starts() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-rebuild", FakeBin::BasebackupCopies);
    plant_state_files(&dir);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    // pg_rewind fails, the rebuild wipes and clones; the fake server start
    // does not produce a running PostgreSQL, so the cycle result is not the
    // point here.
    let _ = ha.rejoin_as_replica("node1").await;
    let seen = std::fs::read_to_string(dir.join("pg-ha-test.state_at_basebackup"))
        .expect("pg_basebackup ran");
    assert_eq!(
        seen.trim(),
        "pg-ha.clone_in_progress",
        "state directory at pg_basebackup time: {seen:?}"
    );
    assert_no_state_files(&dir);
    assert!(dir.join("global").join("pg_control").is_file());
    assert!(
        !std::fs::read_dir(&dir).unwrap().any(|e| e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .starts_with("pg-ha.")),
        "nothing of pg-ha in the clone"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn clone_into_an_empty_data_directory_clears_stale_state_files_first() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-clone",
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::BasebackupCopies)),
    );
    plant_state_files(&dir);
    empty_data_dir(&dir);
    ha.cluster = ready_cluster();
    let _ = ha.handle_empty_data_dir().await;
    let seen = std::fs::read_to_string(dir.join("pg-ha-test.state_at_basebackup"))
        .expect("pg_basebackup ran");
    assert_eq!(
        seen.trim(),
        "pg-ha.clone_in_progress",
        "state directory at pg_basebackup time: {seen:?}"
    );
    assert_no_state_files(&dir);
    assert!(dir.join("standby.signal").is_file(), "cloned as a standby");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn a_failed_clone_leaves_no_state_files_behind() {
    // No pg_basebackup in bin_dir: the clone fails and the cleanup runs.
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-clone-fail",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    plant_state_files(&dir);
    empty_data_dir(&dir);
    ha.cluster = ready_cluster();
    let result = ha.handle_empty_data_dir().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("Clone failed")),
        "{result}"
    );
    assert_no_state_files(&dir);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn bootstrap_of_a_new_cluster_clears_stale_state_files_before_it_creates_data() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-bootstrap",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    plant_state_files(&dir);
    empty_data_dir(&dir);
    ha.cluster = Cluster::default();
    // The custom bootstrap command records what the state directory holds
    // when the new database is created.
    let listing = state_of(&dir).with_extension("listing");
    let _ = std::fs::remove_file(&listing);
    ha.config.bootstrap = Some(BootstrapConfig {
        custom_command: Some(format!(
            "ls -A '{}' > '{}'",
            state_of(&dir).display(),
            listing.display()
        )),
        ..Default::default()
    });
    let _ = ha.handle_empty_data_dir().await;
    let seen = std::fs::read_to_string(&listing).expect("the bootstrap command ran");
    assert_eq!(seen, "", "state directory at bootstrap time: {seen:?}");
    assert_no_state_files(&dir);
    let _ = std::fs::remove_file(&listing);
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn a_leftover_hold_is_ignored_while_pgdata_holds_no_database() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-stale-hold",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    put_hold(&dir);
    put_marker(&dir);
    // Positive control: with a database the same files count.
    assert!(ha.refresh_rewind_hold());
    assert!(ha.has_rewind_check_marker());
    empty_data_dir(&dir);
    assert!(
        state_of(&dir).join(REWIND_HOLD_FILE).is_file(),
        "still on disk"
    );
    assert!(!ha.refresh_rewind_hold(), "no database, no hold");
    assert!(!ha.has_rewind_check_marker());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn the_hold_message_names_the_state_directory_path() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-message", FakeBin::RewindFail);
    let result = ha.rejoin_as_replica("node1").await;
    assert!(matches!(result, CycleResult::Error(_)), "{result}");
    let hold = state_of(&dir).join(REWIND_HOLD_FILE);
    let message = crate::standby_config::rewind_hold_message(
        "pg_rewind",
        "x",
        &dir,
        &state_of(&dir),
        "1 GiB",
    );
    assert!(
        message.contains(&format!("delete {}", hold.display())),
        "{message}"
    );
    assert!(
        hold.is_file(),
        "the file the message names is the one written"
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn the_override_file_is_read_from_the_state_directory() {
    let (ha, dir, _tx) = identity_test_ha_with_cmd(
        "node2",
        "sf-override",
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        None,
    );
    let config_state = ha.config.state_dir();
    assert_eq!(config_state, state_of(&dir));
    assert!(!crate::node_state::has_accept_timeline_loss(&config_state));
    // In PGDATA the file does nothing any more.
    std::fs::write(dir.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
    assert!(!crate::node_state::has_accept_timeline_loss(&config_state));
    std::fs::write(config_state.join(ACCEPT_TIMELINE_LOSS_FILE), "").unwrap();
    assert!(crate::node_state::has_accept_timeline_loss(&config_state));
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

// ─────────────────── history generation ───────────────────

/// Set the history generation node `name` publishes in the cluster snapshot.
fn publish_generation(ha: &mut Ha, name: &str, generation: u64) {
    let member = ha
        .cluster
        .members
        .iter_mut()
        .find(|m| m.name == name)
        .expect("member");
    member.lineage.as_mut().expect("lineage").generation = generation;
}

#[tokio::test]
async fn rebuild_stamps_the_source_generation_on_the_new_data() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-gen-rebuild", FakeBin::BasebackupCopies);
    // This node was in generation 1 with its old data (database id FAKE_...).
    crate::node_state::write_generation(&state_of(&dir), &dir, 1).unwrap();
    publish_generation(&mut ha, "node1", 3);
    // The cluster-wide generation differs from the source's own: the stamp
    // is what the source publishes, not the cluster value.
    ha.cluster.timeline = generation_record(1, 5);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    let _ = ha.rejoin_as_replica("node1").await;
    assert_eq!(
        crate::node_state::system_identifier(&dir),
        Ok(Some(u64::from_ne_bytes(*b"BACKUPID"))),
        "the data directory is the clone"
    );
    assert_eq!(
        crate::node_state::read_generation(&state_of(&dir), &dir),
        Ok(3)
    );
    assert!(!dir.join(GENERATION_FILE).exists(), "nothing in PGDATA");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn rebuild_from_a_source_without_evidence_stamps_zero() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-gen-rebuild-none", FakeBin::BasebackupCopies);
    crate::node_state::write_generation(&state_of(&dir), &dir, 2).unwrap();
    ha.cluster
        .members
        .iter_mut()
        .find(|m| m.name == "node1")
        .unwrap()
        .lineage = None;
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    let _ = ha.rejoin_as_replica("node1").await;
    assert_eq!(
        crate::node_state::read_generation(&state_of(&dir), &dir),
        Ok(0)
    );
    let content = std::fs::read_to_string(state_of(&dir).join(GENERATION_FILE)).unwrap();
    assert!(content.starts_with("0\n"), "stamped, not absent: {content}");
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn clone_stamps_the_generation_the_source_published_before_pg_basebackup() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-gen-clone",
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::BasebackupCopies)),
    );
    // A generation left from an earlier database of this node.
    crate::node_state::write_generation(&state_of(&dir), &dir, 9).unwrap();
    empty_data_dir(&dir);
    ha.cluster = ready_cluster();
    publish_generation(&mut ha, "node1", 2);
    let _ = ha.handle_empty_data_dir().await;
    assert_eq!(
        crate::node_state::system_identifier(&dir),
        Ok(Some(u64::from_ne_bytes(*b"BACKUPID")))
    );
    assert_eq!(
        crate::node_state::read_generation(&state_of(&dir), &dir),
        Ok(2)
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn a_successful_pg_rewind_leaves_the_generation_alone() {
    let (mut ha, dir, _tx) = rewind_test_ha("sf-gen-rewind", FakeBin::RewindOk);
    crate::node_state::write_generation(&state_of(&dir), &dir, 2).unwrap();
    ha.cluster.timeline = generation_record(1, 2);
    let _ = ha.rejoin_as_replica("node1").await;
    assert!(rewind_called(&dir), "pg_rewind ran");
    assert_eq!(
        crate::node_state::read_generation(&state_of(&dir), &dir),
        Ok(2)
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}

#[tokio::test]
async fn replaced_pgdata_does_not_inherit_the_old_generation() {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        "sf-gen-replaced",
        Arc::new(MockDcs::with_leader("node1")),
        None,
    );
    ha.cluster.timeline = generation_record(1, 1);
    // Current: this database is in generation 1 like the cluster.
    crate::node_state::write_generation(&state_of(&dir), &dir, 1).unwrap();
    assert_eq!(ha.local_generation(), Ok(1));
    assert!(!ha.data_generation_is_stale());
    // PGDATA replaced by another database (a restore, a manual clone): the
    // file no longer describes it, so it reads as 0 and the node is stale.
    put_pg_control(&dir, FAKE_SYSTEM_IDENTIFIER + 1);
    assert_eq!(ha.local_generation(), Ok(0));
    assert!(ha.data_generation_is_stale());
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(state_of(&dir));
}
