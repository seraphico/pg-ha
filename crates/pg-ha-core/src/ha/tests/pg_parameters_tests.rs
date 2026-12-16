//! `/config` `postgresql.parameters` reach PostgreSQL, and a key removed from
//! `/config` goes back to the node's own configuration.
use super::fake_pg::{FakePg, Reply};
use super::*;

/// A PostgreSQL that accepts `ALTER SYSTEM` and `pg_reload_conf()`.
async fn accepting_pg() -> FakePg {
    FakePg::start(vec![
        ("ALTER SYSTEM", Reply::Done("ALTER SYSTEM")),
        (
            "pg_reload_conf",
            Reply::Rows(vec!["pg_reload_conf"], vec![vec!["t".into()]]),
        ),
    ])
    .await
}

fn ha_on(pg: &FakePg, label: &str) -> (Ha, Arc<MockDcs>, PathBuf) {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        label,
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlRecords)),
        pg.port,
    );
    (ha, dcs, dir)
}

fn alter_statements(pg: &FakePg) -> Vec<String> {
    pg.queries()
        .into_iter()
        .filter(|q| q.starts_with("ALTER SYSTEM"))
        .collect()
}

#[tokio::test]
async fn parameters_are_written_changed_and_removed() {
    let pg = accepting_pg().await;
    let (mut ha, dcs, dir) = ha_on(&pg, "params-lifecycle");

    store_config(
        &dcs,
        r#"{"postgresql": {"parameters": {"work_mem": "64MB", "Checkpoint_Timeout": "2min"}}}"#,
    );
    ha.process_dynamic_config().await;
    assert_eq!(
        alter_statements(&pg),
        vec![
            "ALTER SYSTEM SET checkpoint_timeout TO '2min'",
            "ALTER SYSTEM SET work_mem TO '64MB'",
        ]
    );
    assert_eq!(
        pg.queries()
            .iter()
            .filter(|q| q.contains("pg_reload_conf"))
            .count(),
        1,
        "one reload for the whole batch"
    );

    // Same document again: nothing is sent.
    let sent = pg.queries().len();
    ha.process_dynamic_config().await;
    assert_eq!(pg.queries().len(), sent);

    // One value changes, one key goes away.
    store_config(
        &dcs,
        r#"{"postgresql": {"parameters": {"work_mem": "128MB"}}}"#,
    );
    ha.process_dynamic_config().await;
    assert_eq!(
        alter_statements(&pg)[2..],
        [
            "ALTER SYSTEM SET work_mem TO '128MB'",
            "ALTER SYSTEM RESET checkpoint_timeout",
        ]
    );

    // The whole section goes away.
    store_config(&dcs, "{}");
    ha.process_dynamic_config().await;
    assert_eq!(
        alter_statements(&pg).last().unwrap(),
        "ALTER SYSTEM RESET work_mem"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn values_are_quoted_and_owned_parameters_are_never_sent() {
    let pg = accepting_pg().await;
    let (mut ha, dcs, dir) = ha_on(&pg, "params-owned");
    // `port` and `primary_conninfo` are an older stored document's leftovers:
    // the API refuses them now, a node skips them.
    store_config(
        &dcs,
        r#"{"postgresql": {"parameters": {"port": "1", "primary_conninfo": "host=x", "application_name": "it's"}}}"#,
    );
    ha.process_dynamic_config().await;
    assert_eq!(
        alter_statements(&pg),
        vec!["ALTER SYSTEM SET application_name TO 'it''s'"]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_value_postgres_rejects_is_not_retried_every_cycle() {
    // No ALTER SYSTEM rule: the fake answers it with an ErrorResponse.
    let pg = FakePg::start(vec![(
        "pg_reload_conf",
        Reply::Rows(vec!["pg_reload_conf"], vec![vec!["t".into()]]),
    )])
    .await;
    let (mut ha, dcs, dir) = ha_on(&pg, "params-rejected");
    store_config(
        &dcs,
        r#"{"postgresql": {"parameters": {"work_mem": "banana"}}}"#,
    );
    ha.process_dynamic_config().await;
    ha.process_dynamic_config().await;
    ha.process_dynamic_config().await;
    assert_eq!(alter_statements(&pg).len(), 1, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_unreachable_postgres_leaves_the_parameters_pending() {
    // A port nothing listens on: the connection is refused.
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "test_node",
        "params-unreachable",
        dcs.clone(),
        Some(false),
        false,
        Some(fake_pg_bin(FakeBin::PgCtlRecords)),
        port,
    );
    store_config(
        &dcs,
        r#"{"postgresql": {"parameters": {"work_mem": "64MB"}}}"#,
    );
    ha.process_dynamic_config().await;
    ha.process_dynamic_config().await;
    // Not recorded as applied: every cycle tries again.
    assert!(ha.applied_pg_params.is_none());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn removed_timing_keys_go_back_to_the_node_configuration() {
    let pg = accepting_pg().await;
    let (mut ha, dcs, dir) = ha_on(&pg, "params-timing");
    let own = ha.static_timing;
    store_config(&dcs, r#"{"loop_wait": 9, "ttl": 60, "retry_timeout": 7}"#);
    ha.process_dynamic_config().await;
    assert_eq!(
        (ha.config.loop_wait, ha.config.ttl, ha.config.retry_timeout),
        (9, 60, 7)
    );
    store_config(&dcs, "{}");
    ha.process_dynamic_config().await;
    assert_eq!(
        (ha.config.loop_wait, ha.config.ttl, ha.config.retry_timeout),
        (own.loop_wait, own.ttl, own.retry_timeout)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
