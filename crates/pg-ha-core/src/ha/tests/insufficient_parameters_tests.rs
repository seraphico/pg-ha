//! A standby that PostgreSQL refuses for a parameter lower than the
//! primary's is started with the required value, and is never sent into
//! rejoin, rewind or reclone because of it.
use super::*;

/// What a PostgreSQL 18 standby's `pg_controldata` prints for the five
/// parameters (`max_connections`, `max_worker_processes`, `max_wal_senders`,
/// `max_prepared_xacts`, `max_locks_per_xact`), the first two lines aside.
fn controldata(max_connections: u64) -> String {
    format!(
        "Database cluster state:               shut down in recovery\n\
         wal_level setting:                    replica\n\
         max_connections setting:              {max_connections}\n\
         max_worker_processes setting:         8\n\
         max_wal_senders setting:              10\n\
         max_prepared_xacts setting:           0\n\
         max_locks_per_xact setting:           64\n"
    )
}

fn parameter_ha(label: &str, control_max_connections: u64, need: Option<&str>) -> (Ha, PathBuf) {
    let (mut ha, dir, _tx) = stopped_pg_test_ha(
        "node2",
        label,
        Arc::new(MockDcs::with_leader("node1")),
        Some(fake_pg_bin(FakeBin::ParameterStandby)),
    );
    ha.cluster = cluster_led_by("node1", None, "node3");
    std::fs::write(
        dir.join("pg-ha-test.controldata"),
        controldata(control_max_connections),
    )
    .unwrap();
    if let Some(need) = need {
        std::fs::write(dir.join("pg-ha-test.need"), need).unwrap();
    }
    (ha, dir)
}

fn pg_ctl_calls(dir: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(dir.join("pg-ha-test.pg_ctl_calls"))
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn other_calls(dir: &std::path::Path) -> String {
    std::fs::read_to_string(dir.join("pg-ha-test.calls")).unwrap_or_default()
}

fn override_of(name: &str, configured: u64, used: u64) -> crate::postgresql::ParameterOverride {
    crate::postgresql::ParameterOverride {
        name: name.to_string(),
        configured,
        used,
    }
}

#[tokio::test]
async fn pg_control_value_above_configured_is_passed_on_the_first_start() {
    let (mut ha, dir) = parameter_ha("insufficient-control", 120, None);
    let result = ha.handle_postgres_not_running().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    let calls = pg_ctl_calls(&dir);
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].contains("-o -c max_connections=120"), "{calls:?}");
    assert_eq!(
        ha.postgresql().parameter_overrides(),
        [override_of("max_connections", 100, 120)]
    );
    let snapshot = ha.api_snapshot();
    assert!(
        snapshot.pending_restart,
        "an override means a restart is pending"
    );
    assert_eq!(snapshot.parameter_overrides.len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn requirement_found_while_replaying_the_wal_is_retried_with_that_value() {
    // pg_control says 100; the WAL still holds PARAMETER_CHANGE max_connections=120.
    let (mut ha, dir) = parameter_ha("insufficient-wal", 100, Some("max_connections 120\n"));
    let result = ha.handle_postgres_not_running().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    let calls = pg_ctl_calls(&dir);
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert!(!calls[0].contains("-o"), "{calls:?}");
    assert!(calls[1].contains("-o -c max_connections=120"), "{calls:?}");
    assert_eq!(
        ha.postgresql().parameter_overrides(),
        [override_of("max_connections", 100, 120)]
    );
    assert_eq!(ha.start_fail_count, 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn two_parameters_are_raised_one_refusal_at_a_time() {
    let (mut ha, dir) = parameter_ha(
        "insufficient-two",
        100,
        Some("max_connections 120\nmax_wal_senders 200\n"),
    );
    let result = ha.handle_postgres_not_running().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    assert_eq!(pg_ctl_calls(&dir).len(), 3);
    assert_eq!(
        ha.postgresql().parameter_overrides(),
        [
            override_of("max_connections", 100, 120),
            override_of("max_wal_senders", 100, 200),
        ]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn refusal_that_never_clears_is_not_a_start_failure_and_never_rebuilds() {
    // The start keeps being refused: no counting, no rejoin, no pg_rewind,
    // no single-user run and no reclone, even with the reclone enabled.
    let (mut ha, dir) = parameter_ha("insufficient-blocked", 100, Some("max_connections 120\n"));
    std::fs::write(dir.join("pg-ha-test.unsat"), "").unwrap();
    ha.config.postgresql.remove_data_directory_on_rewind_failure = true;
    for _ in 0..5 {
        let result = ha.handle_postgres_not_running().await;
        assert!(
            matches!(result, CycleResult::Error(ref m)
                if m.contains("max_connections") && m.contains("120") && m.contains("restart this node")),
            "{result}"
        );
        assert_eq!(ha.start_fail_count, 0);
    }
    let calls = other_calls(&dir);
    assert!(
        !calls.contains("pg_rewind") && !calls.contains("--single"),
        "{calls}"
    );
    assert!(dir.join("PG_VERSION").exists(), "data directory kept");
    assert!(!state_of(&dir).join(REWIND_HOLD_FILE).exists(), "no hold");
    let snapshot = ha.api_snapshot();
    let blocked = snapshot.insufficient_parameters.expect("reported");
    assert_eq!(
        (blocked.name.as_str(), blocked.required),
        ("max_connections", 120)
    );
    assert!(snapshot.parameter_overrides.is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn unrelated_start_failure_is_still_counted_and_rejoins() {
    let (mut ha, dir) = parameter_ha("insufficient-other", 100, None);
    std::fs::write(dir.join("pg-ha-test.other_fatal"), "").unwrap();
    for attempt in 1..=3 {
        let result = ha.handle_postgres_not_running().await;
        assert!(
            matches!(result, CycleResult::Error(ref m) if m.contains("Failed to start")),
            "{result}"
        );
        assert_eq!(ha.start_fail_count, attempt);
    }
    assert!(ha.api_snapshot().insufficient_parameters.is_none());
    let _ = ha.handle_postgres_not_running().await;
    assert_eq!(
        ha.start_fail_count, 0,
        "the fourth cycle went to the rejoin"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn primary_start_never_gets_an_override() {
    let (mut ha, dir) = parameter_ha("insufficient-primary", 120, None);
    assert!(!dir.join("standby.signal").exists());
    ha.postgresql.start().await.unwrap();
    let calls = pg_ctl_calls(&dir);
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].contains("-o"), "{calls:?}");
    assert!(ha.postgresql().parameter_overrides().is_empty());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn start_after_the_primary_lowered_the_value_has_no_override() {
    let (mut ha, dir) = parameter_ha("insufficient-lowered", 100, None);
    let result = ha.handle_postgres_not_running().await;
    assert!(matches!(result, CycleResult::Follower(_)), "{result}");
    let calls = pg_ctl_calls(&dir);
    assert_eq!(calls.len(), 1);
    assert!(!calls[0].contains("-o"), "{calls:?}");
    assert!(ha.postgresql().parameter_overrides().is_empty());
    assert!(!ha.api_snapshot().pending_restart);
    let _ = std::fs::remove_dir_all(&dir);
}
