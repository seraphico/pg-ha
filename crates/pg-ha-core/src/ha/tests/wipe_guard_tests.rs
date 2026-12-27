//! The wipe of PGDATA refuses while a postmaster runs, and a clone that was
//! interrupted (marker `pg-ha.clone_in_progress` in the state directory, or
//! a half copy) is wiped and cloned again, but only on positive evidence.
use super::*;
use crate::bootstrap::Bootstrap;
use crate::node_state::{REWIND_CHECK_MARKER, REWIND_HOLD_FILE};
const CLONE_MARKER: &str = "pg-ha.clone_in_progress";
fn marker_path(dir: &std::path::Path) -> PathBuf {
    state_of(dir).join(CLONE_MARKER)
}
fn plant_clone_marker(dir: &std::path::Path) {
    std::fs::write(marker_path(dir), "interrupted\n").unwrap();
}
fn cleanup(dir: &std::path::Path) {
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(state_of(dir));
}
/// A running node2 (live postmaster.pid, standby) following node1.
fn running_replica(label: &str, kind: Option<FakeBin>) -> (Ha, PathBuf, CommandSender) {
    identity_test_ha_with_cmd(
        "node2",
        label,
        Arc::new(MockDcs::with_leader("node1")),
        Some(true),
        true,
        kind.map(fake_pg_bin),
    )
}
/// Stopped node2 whose DCS (and snapshot) show `cluster`; fake
/// pg_basebackup copies a database.
fn stopped_replica(label: &str, cluster: Cluster) -> (Ha, PathBuf) {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    dcs.set_cluster(cluster.clone());
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        label,
        dcs,
        Some(fake_pg_bin(FakeBin::BasebackupCopies)),
    );
    ha.cluster = cluster;
    (ha, dir)
}
/// A clone that stopped half way: no `global/pg_control`, junk under base/.
fn half_copy(dir: &std::path::Path) {
    std::fs::remove_file(dir.join("global").join("pg_control")).unwrap();
    std::fs::create_dir_all(dir.join("base").join("1")).unwrap();
    std::fs::write(dir.join("base").join("1").join("junk"), "x").unwrap();
}
fn assert_cloned_again(dir: &std::path::Path) {
    assert!(
        !dir.join("base").join("1").join("junk").exists(),
        "the half copy is gone"
    );
    assert_eq!(
        std::fs::read(dir.join("global").join("pg_control")).unwrap(),
        b"BACKUPID",
        "cloned again"
    );
    assert!(dir.join("standby.signal").is_file());
    assert!(!marker_path(dir).exists(), "marker removed after the clone");
}
fn assert_untouched(dir: &std::path::Path) {
    assert!(dir.join("PG_VERSION").is_file());
    assert!(!dir.join("pg-ha-test.state_at_basebackup").exists());
}
#[tokio::test]
async fn wipe_refuses_while_a_postmaster_runs() {
    let (ha, dir, _tx) = running_replica("wg-wipe-running", None);
    put_marker(&dir);
    put_hold(&dir);
    let err = ha.wipe_data_directory().unwrap_err();
    assert!(err.contains("running"), "{err}");
    assert!(dir.join("global").join("pg_control").is_file());
    assert!(dir.join("postmaster.pid").is_file());
    assert!(
        state_of(&dir).join(REWIND_CHECK_MARKER).is_file()
            && state_of(&dir).join(REWIND_HOLD_FILE).is_file(),
        "a refused wipe leaves the state files alone"
    );
    cleanup(&dir);
}
#[tokio::test]
async fn remove_data_directory_refuses_while_a_postmaster_runs() {
    let (ha, dir, _tx) = running_replica("wg-remove-running", None);
    assert!(ha.postgresql().remove_data_directory().is_err());
    assert!(dir.join("global").join("pg_control").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn rebuild_from_leader_does_not_clone_over_a_running_postmaster() {
    let (mut ha, dir, _tx) = rewind_test_ha("wg-rebuild-running", FakeBin::BasebackupCopies);
    std::fs::write(
        dir.join("postmaster.pid"),
        format!(
            "{}\n{}\n1793000000\n5432\n",
            std::process::id(),
            dir.display()
        ),
    )
    .unwrap();
    assert!(ha.postgresql().is_running());
    let e = crate::error::Error::Postgres("pg_rewind failed".into());
    let result = ha
        .rebuild_from_leader("node1", "host=node1 port=5432", "rewind", &e)
        .await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("cleanup=")),
        "{result}"
    );
    assert_untouched(&dir);
    assert!(dir.join("global").join("pg_control").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn cleanup_on_failure_keeps_the_data_while_a_postmaster_runs() {
    let (mut ha, dir, _tx) = running_replica("wg-bootstrap-running", None);
    std::fs::write(dir.join("PG_VERSION"), "16").unwrap();
    Bootstrap::new(&ha.config, &mut ha.postgresql, &ha.dcs).cleanup_on_failure();
    assert!(dir.join("PG_VERSION").is_file());
    assert!(dir.join("global").join("pg_control").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn cleanup_on_failure_still_empties_a_stopped_data_directory() {
    let (mut ha, dir) = stopped_replica("wg-bootstrap-stopped", ready_cluster());
    Bootstrap::new(&ha.config, &mut ha.postgresql, &ha.dcs).cleanup_on_failure();
    assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 0);
    cleanup(&dir);
}
#[tokio::test]
async fn interrupted_clone_with_marker_is_wiped_and_cloned_again() {
    let (mut ha, dir) = stopped_replica("wg-heal-marker", ready_cluster());
    half_copy(&dir);
    plant_clone_marker(&dir);
    let _ = ha.run_cycle().await;
    assert_cloned_again(&dir);
    cleanup(&dir);
}
#[tokio::test]
async fn interrupted_clone_without_marker_but_with_backup_label_is_cloned_again() {
    let (mut ha, dir) = stopped_replica("wg-heal-label", ready_cluster());
    half_copy(&dir);
    std::fs::write(dir.join("backup_label"), "START WAL LOCATION: 0/2000028\n").unwrap();
    let _ = ha.run_cycle().await;
    assert_cloned_again(&dir);
    cleanup(&dir);
}
#[tokio::test]
async fn marker_with_a_complete_directory_is_wiped_when_a_source_exists() {
    let (mut ha, dir) = stopped_replica("wg-heal-complete", ready_cluster());
    plant_clone_marker(&dir);
    let _ = ha.run_cycle().await;
    assert_eq!(
        std::fs::read(dir.join("global").join("pg_control")).unwrap(),
        b"BACKUPID"
    );
    assert!(!marker_path(&dir).exists());
    cleanup(&dir);
}
#[tokio::test]
async fn marker_with_a_complete_directory_is_kept_without_a_source() {
    let (mut ha, dir) = stopped_replica("wg-heal-nosource", Cluster::default());
    plant_clone_marker(&dir);
    let _ = ha.run_cycle().await;
    assert_untouched(&dir);
    assert!(dir.join("global").join("pg_control").is_file());
    assert_ne!(
        std::fs::read(dir.join("global").join("pg_control")).unwrap(),
        b"BACKUPID"
    );
    assert!(marker_path(&dir).is_file(), "nothing was wiped");
    cleanup(&dir);
}
#[tokio::test]
async fn marker_absent_and_complete_directory_is_untouched() {
    let (mut ha, dir) = stopped_replica("wg-heal-valid", ready_cluster());
    put_signal(&dir);
    let _ = ha.run_cycle().await;
    assert_untouched(&dir);
    assert!(dir.join("global").join("pg_control").is_file());
    assert!(dir.join("standby.signal").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn no_marker_no_pg_control_no_backup_label_is_untouched() {
    let (mut ha, dir) = stopped_replica("wg-heal-ambiguous", ready_cluster());
    half_copy(&dir);
    let _ = ha.run_cycle().await;
    assert_untouched(&dir);
    assert!(dir.join("base").join("1").join("junk").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn marker_is_ignored_while_this_node_holds_the_lock() {
    let (mut ha, dir) = stopped_replica("wg-heal-lock", cluster_led_by("node2", None, "node1"));
    half_copy(&dir);
    plant_clone_marker(&dir);
    let _ = ha.run_cycle().await;
    assert_untouched(&dir);
    assert!(dir.join("base").join("1").join("junk").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn marker_is_ignored_while_a_postmaster_runs() {
    let (mut ha, dir, _tx) = running_replica("wg-heal-running", Some(FakeBin::BasebackupCopies));
    std::fs::remove_file(dir.join("global").join("pg_control")).unwrap();
    plant_clone_marker(&dir);
    let _ = ha.run_cycle().await;
    assert!(dir.join("postmaster.pid").is_file());
    assert!(!dir.join("pg-ha-test.state_at_basebackup").exists());
    assert!(marker_path(&dir).is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn marker_is_ignored_while_paused() {
    let (mut ha, dir) = stopped_replica("wg-heal-paused", ready_cluster());
    half_copy(&dir);
    plant_clone_marker(&dir);
    let mut cluster = ready_cluster();
    cluster.config = Some(crate::cluster::ClusterConfig {
        version: 1,
        data: HashMap::from([("pause".to_string(), serde_json::json!(true))]),
    });
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    dcs.set_cluster(cluster);
    ha.dcs = dcs;
    let _ = ha.run_cycle().await;
    assert_untouched(&dir);
    assert!(dir.join("base").join("1").join("junk").is_file());
    cleanup(&dir);
}
#[tokio::test]
async fn a_failed_wipe_keeps_the_marker() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { libc::geteuid() } == 0 {
        return; // root ignores directory permissions
    }
    let (ha, dir) = stopped_replica("wg-wipe-fails", ready_cluster());
    put_marker(&dir);
    let stuck = dir.join("base").join("1");
    std::fs::create_dir_all(&stuck).unwrap();
    std::fs::write(stuck.join("junk"), "x").unwrap();
    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o500)).unwrap();
    let result = ha.wipe_data_directory();
    std::fs::set_permissions(&stuck, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert!(result.is_err());
    assert!(
        marker_path(&dir).is_file(),
        "the marker outlives a failed wipe"
    );
    assert!(
        !state_of(&dir).join(REWIND_CHECK_MARKER).exists(),
        "state files go before the data"
    );
    cleanup(&dir);
}
#[tokio::test]
async fn the_marker_exists_while_pg_basebackup_runs_and_is_gone_afterwards() {
    let (mut ha, dir) = stopped_replica("wg-marker-clone", ready_cluster());
    empty_dir(&dir);
    let _ = ha.handle_empty_data_dir().await;
    let seen = std::fs::read_to_string(dir.join("pg-ha-test.state_at_basebackup"))
        .expect("pg_basebackup ran");
    assert_eq!(seen.trim(), CLONE_MARKER);
    assert!(!marker_path(&dir).exists());
    cleanup(&dir);
}
#[tokio::test]
async fn the_marker_exists_while_a_rebuild_clones_and_is_gone_afterwards() {
    let (mut ha, dir, _tx) = rewind_test_ha("wg-marker-rebuild", FakeBin::BasebackupCopies);
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    let _ = ha.rejoin_as_replica("node1").await;
    let seen = std::fs::read_to_string(dir.join("pg-ha-test.state_at_basebackup"))
        .expect("pg_basebackup ran");
    assert_eq!(seen.trim(), CLONE_MARKER);
    assert!(!marker_path(&dir).exists());
    cleanup(&dir);
}
#[tokio::test]
async fn a_failed_clone_leaves_no_marker_behind() {
    let dcs = Arc::new(MockDcs::with_leader("node1"));
    let (mut ha, dir, _tx) = stopped_pg_test_ha("node2", "wg-marker-fail", dcs, None);
    empty_dir(&dir);
    ha.cluster = ready_cluster();
    let result = ha.handle_empty_data_dir().await;
    assert!(
        matches!(result, CycleResult::Error(ref m) if m.contains("Clone failed")),
        "{result}"
    );
    assert!(!marker_path(&dir).exists());
    cleanup(&dir);
}
fn empty_dir(dir: &std::path::Path) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            std::fs::remove_dir_all(path).unwrap();
        } else {
            std::fs::remove_file(path).unwrap();
        }
    }
}
