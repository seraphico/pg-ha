use super::*;

#[test]
fn test_global_config_serialization() {
    let config = GlobalConfig {
        loop_wait: Some(10),
        ttl: Some(30),
        retry_timeout: Some(10),
        maximum_lag_on_failover: Some(1048576),
        maximum_lag_on_syncnode: Some(8388608),
        synchronous_mode: Some(SynchronousMode::Async),
        synchronous_mode_strict: None,
        synchronous_node_count: Some(1),
        failsafe_mode: Some(true),
        pause: None,
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("max_connections".to_string(), "100".to_string()),
                ("work_mem".to_string(), "64MB".to_string()),
            ]),
        }),
        standby_cluster: None,
    };

    let json = serde_json::to_string(&config).unwrap();
    let parsed: GlobalConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(config, parsed);
}

#[test]
fn test_maximum_lag_on_syncnode_roundtrip_and_detect_and_patch() {
    // Round-trip: the field survives serialize/deserialize.
    let config = GlobalConfig {
        maximum_lag_on_syncnode: Some(8388608),
        ..Default::default()
    };
    let json = serde_json::to_string(&config).unwrap();
    let parsed: GlobalConfig = serde_json::from_str(&json).unwrap();
    assert_eq!(config, parsed);
    assert_eq!(parsed.maximum_lag_on_syncnode, Some(8388608));

    // detect_changes flags ha_params_changed when only this field differs.
    let old = GlobalConfig::default();
    let changes = detect_changes(&old, &config);
    assert!(changes.ha_params_changed);

    // patch_config with null removes the field.
    let patch = serde_json::json!({ "maximum_lag_on_syncnode": null });
    let result = patch_config(&config, &patch).unwrap();
    assert_eq!(result.maximum_lag_on_syncnode, None);
}

#[test]
fn test_global_config_deserialization_empty() {
    let json = "{}";
    let config: GlobalConfig = serde_json::from_str(json).unwrap();
    assert_eq!(config, GlobalConfig::default());
}

#[test]
fn test_global_config_deserialization_partial() {
    let json = r#"{"loop_wait": 15, "ttl": 45}"#;
    let config: GlobalConfig = serde_json::from_str(json).unwrap();
    assert_eq!(config.loop_wait, Some(15));
    assert_eq!(config.ttl, Some(45));
    assert_eq!(config.retry_timeout, None);
}

#[test]
fn test_classify_restart_params() {
    assert_eq!(
        classify_pg_param("shared_buffers"),
        PgParamClassification::NeedsRestart
    );
    assert_eq!(
        classify_pg_param("max_connections"),
        PgParamClassification::NeedsRestart
    );
    assert_eq!(
        classify_pg_param("wal_level"),
        PgParamClassification::NeedsRestart
    );
    assert_eq!(
        classify_pg_param("max_worker_processes"),
        PgParamClassification::NeedsRestart
    );
    assert_eq!(
        classify_pg_param("max_wal_senders"),
        PgParamClassification::NeedsRestart
    );
}

#[test]
fn test_classify_reload_params() {
    assert_eq!(
        classify_pg_param("work_mem"),
        PgParamClassification::NeedsReload
    );
    assert_eq!(
        classify_pg_param("maintenance_work_mem"),
        PgParamClassification::NeedsReload
    );
    assert_eq!(
        classify_pg_param("effective_cache_size"),
        PgParamClassification::NeedsReload
    );
    assert_eq!(
        classify_pg_param("log_min_duration_statement"),
        PgParamClassification::NeedsReload
    );
    assert_eq!(
        classify_pg_param("synchronous_commit"),
        PgParamClassification::NeedsReload
    );
}

#[test]
fn test_classify_case_insensitive() {
    assert_eq!(
        classify_pg_param("Shared_Buffers"),
        PgParamClassification::NeedsRestart
    );
    assert_eq!(
        classify_pg_param("WORK_MEM"),
        PgParamClassification::NeedsReload
    );
}

#[test]
fn test_detect_changes_no_changes() {
    let config = GlobalConfig {
        loop_wait: Some(10),
        ttl: Some(30),
        ..Default::default()
    };
    let changes = detect_changes(&config, &config);
    assert!(!changes.has_changes());
}

#[test]
fn test_detect_changes_ha_params() {
    let old = GlobalConfig {
        loop_wait: Some(10),
        ttl: Some(30),
        ..Default::default()
    };
    let new = GlobalConfig {
        loop_wait: Some(15),
        ttl: Some(30),
        ..Default::default()
    };
    let changes = detect_changes(&old, &new);
    assert!(changes.ha_params_changed);
    assert!(!changes.needs_restart());
    assert!(!changes.needs_reload());
}

#[test]
fn test_detect_changes_pg_reload_param() {
    let old = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("work_mem".to_string(), "32MB".to_string())]),
        }),
        ..Default::default()
    };
    let new = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("work_mem".to_string(), "64MB".to_string())]),
        }),
        ..Default::default()
    };
    let changes = detect_changes(&old, &new);
    assert!(!changes.ha_params_changed);
    assert!(changes.needs_reload());
    assert!(!changes.needs_restart());
    assert_eq!(changes.pg_reload_params.get("work_mem").unwrap(), "64MB");
}

#[test]
fn test_detect_changes_pg_restart_param() {
    let old = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("max_connections".to_string(), "100".to_string())]),
        }),
        ..Default::default()
    };
    let new = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("max_connections".to_string(), "200".to_string())]),
        }),
        ..Default::default()
    };
    let changes = detect_changes(&old, &new);
    assert!(changes.needs_restart());
    assert!(!changes.needs_reload());
    assert_eq!(
        changes.pg_restart_params.get("max_connections").unwrap(),
        "200"
    );
}

#[test]
fn test_detect_changes_pg_param_removed() {
    let old = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("work_mem".to_string(), "32MB".to_string()),
                ("shared_buffers".to_string(), "256MB".to_string()),
            ]),
        }),
        ..Default::default()
    };
    let new = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("shared_buffers".to_string(), "256MB".to_string())]),
        }),
        ..Default::default()
    };
    let changes = detect_changes(&old, &new);
    assert!(changes.pg_removed_params.contains(&"work_mem".to_string()));
}

#[test]
fn test_detect_changes_mixed() {
    let old = GlobalConfig {
        loop_wait: Some(10),
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("work_mem".to_string(), "32MB".to_string()),
                ("max_connections".to_string(), "100".to_string()),
            ]),
        }),
        ..Default::default()
    };
    let new = GlobalConfig {
        loop_wait: Some(15),
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("work_mem".to_string(), "64MB".to_string()),
                ("max_connections".to_string(), "200".to_string()),
            ]),
        }),
        ..Default::default()
    };
    let changes = detect_changes(&old, &new);
    assert!(changes.ha_params_changed);
    assert!(changes.needs_reload());
    assert!(changes.needs_restart());
}

#[test]
fn test_dynamic_config_state_apply() {
    let mut state = DynamicConfigState::new();

    // First apply — everything is a change from default
    let config = GlobalConfig {
        loop_wait: Some(10),
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([("work_mem".to_string(), "32MB".to_string())]),
        }),
        ..Default::default()
    };
    let changes = state.apply_new_config(config.clone());
    assert!(changes.has_changes());
    assert!(!state.pending_restart);

    // Same config again — no changes
    let changes = state.apply_new_config(config);
    assert!(!changes.has_changes());

    // Restart param change
    let new_config = GlobalConfig {
        loop_wait: Some(10),
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("work_mem".to_string(), "32MB".to_string()),
                ("max_connections".to_string(), "200".to_string()),
            ]),
        }),
        ..Default::default()
    };
    let changes = state.apply_new_config(new_config);
    assert!(changes.needs_restart());
    assert!(state.pending_restart);
    assert!(state.pending_restart_params.contains_key("max_connections"));
}

#[test]
fn test_dynamic_config_state_clear_restart() {
    let mut state = DynamicConfigState::new();
    state.pending_restart = true;
    state
        .pending_restart_params
        .insert("max_connections".to_string(), "200".to_string());

    state.clear_pending_restart();
    assert!(!state.pending_restart);
    assert!(state.pending_restart_params.is_empty());
}

#[test]
fn test_patch_config_basic() {
    let base = GlobalConfig {
        loop_wait: Some(10),
        ttl: Some(30),
        ..Default::default()
    };
    let patch = serde_json::json!({
        "loop_wait": 15,
        "maximum_lag_on_failover": 2097152
    });

    let result = patch_config(&base, &patch).unwrap();
    assert_eq!(result.loop_wait, Some(15));
    assert_eq!(result.ttl, Some(30)); // unchanged
    assert_eq!(result.maximum_lag_on_failover, Some(2097152));
}

#[test]
fn test_patch_config_null_removes_key() {
    let base = GlobalConfig {
        loop_wait: Some(10),
        ttl: Some(30),
        maximum_lag_on_failover: Some(1048576),
        ..Default::default()
    };
    let patch = serde_json::json!({
        "maximum_lag_on_failover": null
    });

    let result = patch_config(&base, &patch).unwrap();
    assert_eq!(result.loop_wait, Some(10));
    assert_eq!(result.ttl, Some(30));
    assert_eq!(result.maximum_lag_on_failover, None); // removed
}

#[test]
fn test_patch_config_postgresql_parameters() {
    let base = GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: HashMap::from([
                ("work_mem".to_string(), "32MB".to_string()),
                ("shared_buffers".to_string(), "256MB".to_string()),
            ]),
        }),
        ..Default::default()
    };
    let patch = serde_json::json!({
        "postgresql": {
            "parameters": {
                "work_mem": "64MB",
                "shared_buffers": null
            }
        }
    });

    let result = patch_config(&base, &patch).unwrap();
    let params = &result.postgresql.unwrap().parameters;
    assert_eq!(params.get("work_mem").unwrap(), "64MB");
    assert!(!params.contains_key("shared_buffers")); // removed by null
}

#[test]
fn test_patch_config_invalid_patch() {
    let base = GlobalConfig::default();
    let patch = serde_json::json!("not an object");
    // A non-object patch doesn't change anything, the base is returned as-is
    let result = patch_config(&base, &patch).unwrap();
    assert_eq!(result, base);
}

const ACCEPTED_TEXT: &str = r#"expected one of "async", "sync", "quorum" (lowercase)"#;

#[test]
fn test_synchronous_mode_parses_the_three_strings_and_absent() {
    for (raw, want) in [
        (
            r#"{"synchronous_mode":"async"}"#,
            Some(SynchronousMode::Async),
        ),
        (
            r#"{"synchronous_mode":"sync"}"#,
            Some(SynchronousMode::Sync),
        ),
        (
            r#"{"synchronous_mode":"quorum"}"#,
            Some(SynchronousMode::Quorum),
        ),
        (r#"{}"#, None),
    ] {
        let c: GlobalConfig = serde_json::from_str(raw).unwrap();
        assert_eq!(c.synchronous_mode, want, "{raw}");
    }
    assert_eq!(GlobalConfig::default().sync_mode(), SynchronousMode::Async);
}

#[test]
fn test_synchronous_mode_rejects_every_other_value() {
    for v in [
        "true",
        "false",
        "1",
        "0",
        "1.5",
        r#""on""#,
        r#""off""#,
        r#""true""#,
        r#""Sync""#,
        r#""QUORUM""#,
        r#""Async""#,
        r#""""#,
        r#"" sync""#,
        "[]",
        "{}",
        "null",
    ] {
        let raw = format!(r#"{{"synchronous_mode":{v}}}"#);
        let err = serde_json::from_str::<GlobalConfig>(&raw)
            .expect_err(&raw)
            .to_string();
        assert!(
            err.contains("synchronous_mode: invalid value"),
            "{raw}: {err}"
        );
        assert!(err.contains(ACCEPTED_TEXT), "{raw}: {err}");
    }
}

#[test]
fn test_patch_config_synchronous_mode() {
    let base = GlobalConfig::default();
    for bad in [
        serde_json::json!(true),
        serde_json::json!(false),
        serde_json::json!("on"),
        serde_json::json!("Sync"),
        serde_json::json!("QUORUM"),
        serde_json::json!(""),
        serde_json::json!(2),
        serde_json::Value::Null,
    ] {
        let err = patch_config(&base, &serde_json::json!({ "synchronous_mode": bad })).unwrap_err();
        assert!(err.contains(ACCEPTED_TEXT), "{bad}: {err}");
    }
    let q = patch_config(&base, &serde_json::json!({"synchronous_mode": "quorum"})).unwrap();
    assert_eq!(q.synchronous_mode, Some(SynchronousMode::Quorum));
    assert_eq!(
        serde_json::to_value(&q).unwrap()["synchronous_mode"],
        serde_json::json!("quorum")
    );
    // The operator who wants async sends "async"; null never deletes the key.
    let a = patch_config(&q, &serde_json::json!({"synchronous_mode": "async"})).unwrap();
    assert_eq!(a.synchronous_mode, Some(SynchronousMode::Async));
}

#[test]
fn test_detect_changes_flags_a_sync_to_quorum_switch() {
    let sync = GlobalConfig {
        synchronous_mode: Some(SynchronousMode::Sync),
        ..Default::default()
    };
    let quorum = GlobalConfig {
        synchronous_mode: Some(SynchronousMode::Quorum),
        ..Default::default()
    };
    assert!(detect_changes(&sync, &quorum).ha_params_changed);
    assert!(!detect_changes(&quorum, &quorum.clone()).ha_params_changed);
}

#[test]
fn test_note_invalid_rate_limits_the_error_log() {
    let mut st = DynamicConfigState::new();
    let t0 = Instant::now();
    assert!(st.note_invalid("raw-a", "why".into(), t0));
    assert!(!st.note_invalid("raw-a", "why".into(), t0 + Duration::from_secs(5)));
    assert!(!st.note_invalid("raw-a", "why".into(), t0 + Duration::from_secs(59)));
    // The stored text changed: log at once.
    assert!(st.note_invalid("raw-b", "why".into(), t0 + Duration::from_secs(6)));
    assert!(!st.note_invalid("raw-b", "why".into(), t0 + Duration::from_secs(7)));
    // 60 s after the last log of the same text.
    assert!(st.note_invalid("raw-b", "why".into(), t0 + Duration::from_secs(66)));
    // Nothing here touched the applied config.
    assert_eq!(st.last_config, GlobalConfig::default());
    assert!(!st.has_baseline);
    assert!(st.sync_config_unresolved());
}

#[test]
fn test_a_valid_config_clears_the_invalid_state() {
    let mut st = DynamicConfigState::new();
    st.note_invalid("x", "why".into(), Instant::now());
    assert!(st.sync_config_unresolved());
    st.apply_new_config(GlobalConfig::default());
    assert!(st.invalid.is_none());
    assert!(st.has_baseline);
    assert!(!st.sync_config_unresolved());
    // With a baseline, a later invalid document is not "unresolved".
    st.note_invalid("y", "why".into(), Instant::now());
    assert!(!st.sync_config_unresolved());
    st.note_absent();
    assert!(st.invalid.is_none() && st.has_baseline);
}

#[test]
fn read_error_without_baseline_is_unresolved_and_rate_limited() {
    let t0 = Instant::now();
    let mut st = DynamicConfigState::new();
    assert!(!st.sync_config_unresolved(), "nothing read yet");
    assert!(st.note_read_error(t0), "first failure logs");
    assert!(st.sync_config_unresolved());
    assert!(!st.note_read_error(t0 + Duration::from_secs(30)));
    assert!(!st.note_read_error(t0 + Duration::from_secs(59)));
    assert!(st.note_read_error(t0 + CONFIG_ERROR_LOG_INTERVAL));
    assert!(!st.note_read_error(t0 + CONFIG_ERROR_LOG_INTERVAL + Duration::from_secs(1)));
    // A successful read clears it, whatever it says.
    st.note_absent();
    assert!(!st.sync_config_unresolved());
    let mut st = DynamicConfigState::new();
    st.note_read_error(t0);
    st.apply_new_config(GlobalConfig::default());
    assert!(!st.sync_config_unresolved());
    let mut st = DynamicConfigState::new();
    st.note_read_error(t0);
    st.note_invalid("{}", "bad".into(), t0);
    assert!(
        st.sync_config_unresolved(),
        "invalid document: still unresolved"
    );
}

#[test]
fn read_error_with_baseline_changes_nothing() {
    let mut st = DynamicConfigState::new();
    st.apply_new_config(GlobalConfig {
        synchronous_mode: Some(SynchronousMode::Quorum),
        ..Default::default()
    });
    assert!(!st.note_read_error(Instant::now()));
    assert!(!st.sync_config_unresolved());
    assert!(st.has_baseline);
    assert_eq!(st.last_config.sync_mode(), SynchronousMode::Quorum);
}

// ─────────── postgresql.parameters: what is applied, what is refused ───────────

fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn with_params(pairs: &[(&str, &str)]) -> GlobalConfig {
    GlobalConfig {
        postgresql: Some(PostgresqlDynamicConfig {
            parameters: params(pairs),
        }),
        ..Default::default()
    }
}

#[test]
fn plan_sets_new_and_changed_and_resets_removed() {
    let applied = params(&[("work_mem", "4MB"), ("Max_Parallel_Workers", "2")]);
    let desired = params(&[("work_mem", "8MB"), ("checkpoint_timeout", "2min")]);
    let plan = plan_pg_params(Some(&applied), &desired);
    assert_eq!(
        plan.set,
        vec![
            ("checkpoint_timeout".to_string(), "2min".to_string()),
            ("work_mem".to_string(), "8MB".to_string())
        ]
    );
    assert_eq!(plan.reset, vec!["max_parallel_workers".to_string()]);
}

#[test]
fn plan_is_empty_when_nothing_changed_and_full_on_first_apply() {
    let desired = params(&[("work_mem", "8MB")]);
    assert!(plan_pg_params(Some(&desired), &desired).is_empty());
    assert!(plan_pg_params(None, &HashMap::new()).is_empty());
    let first = plan_pg_params(None, &desired);
    assert_eq!(first.set.len(), 1);
    assert!(first.reset.is_empty());
    // Names differ only in case: the same setting.
    assert!(plan_pg_params(Some(&params(&[("Work_Mem", "8MB")])), &desired).is_empty());
}

#[test]
fn plan_leaves_out_what_pg_ha_owns() {
    let desired = params(&[
        ("port", "1"),
        ("Listen_Addresses", "*"),
        ("work_mem", "8MB"),
    ]);
    let plan = plan_pg_params(None, &desired);
    assert_eq!(plan.set, vec![("work_mem".to_string(), "8MB".to_string())]);
}

#[test]
fn parameter_names_cannot_smuggle_sql() {
    for bad in [
        "work_mem; DROP TABLE x",
        "work mem",
        "",
        "a.b.c",
        "1abc",
        "work_mem=1",
        "x'y",
        "\"quoted\"",
    ] {
        assert!(pg_parameter_problem(bad, "1").is_some(), "{bad:?}");
    }
    for good in ["work_mem", "pg_stat_statements.max", "_x", "A1"] {
        assert_eq!(pg_parameter_problem(good, "1"), None, "{good}");
    }
    assert!(pg_parameter_problem("work_mem", "a\0b").is_some());
}

#[test]
fn owned_parameters_are_refused_in_any_case() {
    for name in [
        "port",
        "Listen_Addresses",
        "hot_standby",
        "primary_conninfo",
        "primary_slot_name",
        "synchronous_standby_names",
        "data_directory",
    ] {
        let problem = pg_parameter_problem(name, "x").unwrap();
        assert!(problem.contains("managed by pg-ha"), "{name}: {problem}");
    }
    assert_eq!(pg_parameter_problem("max_connections", "200"), None);
    assert_eq!(pg_parameter_problem("wal_level", "logical"), None);
}

#[test]
fn only_new_or_changed_entries_are_refused() {
    let stored = with_params(&[("port", "5433")]);
    // An old document that holds a refused entry does not block an update
    // that leaves it alone.
    assert_eq!(
        pg_parameter_rejection(
            &stored,
            &with_params(&[("port", "5433"), ("work_mem", "8MB")])
        ),
        None
    );
    // Adding it, or changing its value, is refused.
    assert!(pg_parameter_rejection(&GlobalConfig::default(), &stored).is_some());
    assert!(pg_parameter_rejection(&stored, &with_params(&[("port", "5434")])).is_some());
}
