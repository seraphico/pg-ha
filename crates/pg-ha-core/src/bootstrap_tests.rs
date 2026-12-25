use super::*;
use crate::cluster::{Leader, Member, MemberRole, MemberState};
use std::collections::HashMap;

fn make_member(name: &str, tags: HashMap<String, serde_json::Value>) -> Member {
    Member {
        name: name.to_string(),
        conn_url: format!("host={name} port=5432 dbname=postgres"),
        api_url: format!("http://{name}:8008"),
        state: MemberState::Running,
        role: MemberRole::Replica,
        wal_position: None,
        timeline: None,
        tags,
        version: None,
        rewind_check: false,
        lineage: None,
        watchdog_failed: false,
        node_id: None,
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

#[test]
fn test_parse_initdb_options_flags() {
    let options = vec![InitdbOption::Flag("data-checksums".to_string())];
    let result = Bootstrap::parse_initdb_options(&options);
    assert_eq!(result, vec!["data-checksums"]);
}

#[test]
fn test_parse_initdb_options_key_values() {
    let options = vec![
        InitdbOption::KeyValue(HashMap::from([(
            "encoding".to_string(),
            "UTF8".to_string(),
        )])),
        InitdbOption::KeyValue(HashMap::from([(
            "locale".to_string(),
            "en_US.UTF-8".to_string(),
        )])),
    ];
    let result = Bootstrap::parse_initdb_options(&options);
    assert!(result.contains(&"encoding=UTF8".to_string()));
    assert!(result.contains(&"locale=en_US.UTF-8".to_string()));
}

#[test]
fn test_parse_initdb_options_mixed() {
    let options = vec![
        InitdbOption::Flag("data-checksums".to_string()),
        InitdbOption::KeyValue(HashMap::from([(
            "encoding".to_string(),
            "UTF8".to_string(),
        )])),
        InitdbOption::KeyValue(HashMap::from([(
            "wal-segsize".to_string(),
            "64".to_string(),
        )])),
    ];
    let result = Bootstrap::parse_initdb_options(&options);
    assert_eq!(result.len(), 3);
    assert!(result.contains(&"data-checksums".to_string()));
    assert!(result.contains(&"encoding=UTF8".to_string()));
    assert!(result.contains(&"wal-segsize=64".to_string()));
}

#[test]
fn test_parse_initdb_options_empty() {
    let options: Vec<InitdbOption> = vec![];
    let result = Bootstrap::parse_initdb_options(&options);
    assert!(result.is_empty());
}

#[test]
fn test_select_clone_source_prefers_clonefrom_tag() {
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".to_string(),
            version: 1,
        }),
        members: vec![
            make_member("node1", HashMap::new()),
            make_member(
                "node2",
                HashMap::from([("clonefrom".to_string(), serde_json::json!(true))]),
            ),
            make_member("node3", HashMap::new()),
        ],
        ..Default::default()
    };

    let source = Bootstrap::select_clone_source(&cluster, "node3").unwrap();
    assert_eq!(source.name, "node2");
}

#[test]
fn test_select_clone_source_falls_back_to_leader() {
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".to_string(),
            version: 1,
        }),
        members: vec![
            make_member("node1", HashMap::new()),
            make_member("node2", HashMap::new()),
            make_member("node3", HashMap::new()),
        ],
        ..Default::default()
    };

    let source = Bootstrap::select_clone_source(&cluster, "node3").unwrap();
    assert_eq!(source.name, "node1"); // Falls back to leader
}

#[test]
fn test_select_clone_source_excludes_self() {
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".to_string(),
            version: 1,
        }),
        members: vec![
            make_member("node1", HashMap::new()),
            make_member(
                "node2",
                HashMap::from([("clonefrom".to_string(), serde_json::json!(true))]),
            ),
        ],
        ..Default::default()
    };

    // Requesting as node2 — should not pick itself even though it has clonefrom
    let source = Bootstrap::select_clone_source(&cluster, "node2").unwrap();
    assert_eq!(source.name, "node1");
}

#[test]
fn test_select_clone_source_excludes_noclone() {
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".to_string(),
            version: 1,
        }),
        members: vec![
            make_member(
                "node1",
                HashMap::from([("noclone".to_string(), serde_json::json!(true))]),
            ),
            make_member("node2", HashMap::new()),
        ],
        ..Default::default()
    };

    // node1 is leader but has noclone — should fall through to "any running member"
    let source = Bootstrap::select_clone_source(&cluster, "node3").unwrap();
    assert_eq!(source.name, "node2");
}

#[test]
fn test_select_clone_source_no_suitable_source() {
    let cluster = Cluster {
        leader: None,
        members: vec![make_member(
            "node1",
            HashMap::from([("noclone".to_string(), serde_json::json!(true))]),
        )],
        ..Default::default()
    };

    // node1 has noclone, and we're node2 — no source available
    let source = Bootstrap::select_clone_source(&cluster, "node2");
    assert!(source.is_none());
}

#[test]
fn test_select_clone_source_multiple_clonefrom() {
    let cluster = Cluster {
        leader: Some(Leader {
            name: "node1".to_string(),
            version: 1,
        }),
        members: vec![
            make_member("node1", HashMap::new()),
            make_member(
                "node2",
                HashMap::from([("clonefrom".to_string(), serde_json::json!(true))]),
            ),
            make_member(
                "node3",
                HashMap::from([("clonefrom".to_string(), serde_json::json!(true))]),
            ),
        ],
        ..Default::default()
    };

    // Should pick first clonefrom member found (node2)
    let source = Bootstrap::select_clone_source(&cluster, "node4").unwrap();
    assert_eq!(source.name, "node2");
}

/// Sample config with its own data directory (created, empty).
fn clone_test_config(label: &str) -> Config {
    let mut config: Config = serde_yaml::from_str(&Config::sample()).unwrap();
    let dir = std::env::temp_dir().join(format!("pg-ha-bs-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    config.postgresql.data_dir = dir.clone();
    // pg-ha's state directory: a sibling of the data directory.
    let state = dir.with_file_name(format!("pg-ha-bs-{label}-{}-state", std::process::id()));
    let _ = std::fs::remove_dir_all(&state);
    std::fs::create_dir_all(&state).unwrap();
    config.state_dir = Some(state);
    config
}
/// Make the data directory a database with system identifier `id` (what
/// pg_basebackup leaves behind).
fn put_database(config: &Config, id: u64) {
    let global = config.postgresql.data_dir.join("global");
    std::fs::create_dir_all(&global).unwrap();
    std::fs::write(global.join("pg_control"), id.to_ne_bytes()).unwrap();
}
fn remove_test_dirs(config: &Config) {
    let _ = std::fs::remove_dir_all(&config.postgresql.data_dir);
    let _ = std::fs::remove_dir_all(config.state_dir());
}

#[test]
fn test_configure_clone_writes_standby_config() {
    let config = clone_test_config("clone-ok");
    let dir = config.postgresql.data_dir.clone();
    let sync = "synchronous_standby_names = 'FIRST 1 (node2)'";
    put_database(&config, 4242);
    std::fs::write(dir.join("postgresql.auto.conf"), format!("{sync}\n")).unwrap();

    let source = make_member("node1", HashMap::new());
    assert_eq!(Bootstrap::configure_clone(&config, &source, 0), Ok(()));

    assert!(dir.join("standby.signal").is_file());
    let auto_conf = std::fs::read_to_string(dir.join("postgresql.auto.conf")).unwrap();
    assert!(auto_conf.contains(sync), "{auto_conf}");
    assert!(
        auto_conf
            .lines()
            .any(|l| l.starts_with("primary_conninfo") && l.contains("host=node1")),
        "{auto_conf}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_configure_clone_fails_when_standby_config_cannot_be_written() {
    let config = clone_test_config("clone-write-fail");
    let dir = config.postgresql.data_dir.clone();
    put_database(&config, 4242);
    std::fs::create_dir(dir.join("standby.signal")).unwrap();

    let source = make_member("node1", HashMap::new());
    assert!(Bootstrap::configure_clone(&config, &source, 0).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_configure_clone_fails_for_hostless_source() {
    let config = clone_test_config("clone-hostless");
    let dir = config.postgresql.data_dir.clone();
    put_database(&config, 4242);
    let source = Member {
        conn_url: String::new(),
        ..make_member("node1", HashMap::new())
    };

    let err = Bootstrap::configure_clone(&config, &source, 0).unwrap_err();
    assert!(err.contains("no host="), "{err}");
    assert!(!dir.join("standby.signal").exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_configure_clone_stamps_the_source_generation_bound_to_the_clone() {
    let config = clone_test_config("clone-stamp");
    put_database(&config, 4242);
    // A generation file left from the data this clone replaces.
    let state = config.state_dir();
    std::fs::write(
        state.join(node_state::GENERATION_FILE),
        "9\nsystem_identifier: 1\n",
    )
    .unwrap();
    let source = make_member("node1", HashMap::new());
    assert_eq!(Bootstrap::configure_clone(&config, &source, 3), Ok(()));
    assert_eq!(
        node_state::read_generation(&state, &config.postgresql.data_dir),
        Ok(3),
        "the source's generation, not the old file's"
    );
    // Bound to the clone: another database reads it as 0.
    put_database(&config, 7);
    assert_eq!(
        node_state::read_generation(&state, &config.postgresql.data_dir),
        Ok(0)
    );
    remove_test_dirs(&config);
}
#[test]
fn test_configure_clone_stamps_zero_when_the_source_is_in_generation_zero() {
    let config = clone_test_config("clone-stamp-zero");
    put_database(&config, 4242);
    let state = config.state_dir();
    let source = make_member("node1", HashMap::new());
    assert_eq!(Bootstrap::configure_clone(&config, &source, 0), Ok(()));
    let content = std::fs::read_to_string(state.join(node_state::GENERATION_FILE)).unwrap();
    assert_eq!(content, "0\nsystem_identifier: 4242\n");
    remove_test_dirs(&config);
}
#[test]
fn test_configure_clone_fails_when_the_generation_cannot_be_recorded() {
    // No pg_control: nothing to bind the generation to, so no standby start.
    let config = clone_test_config("clone-stamp-fail");
    let source = make_member("node1", HashMap::new());
    let err = Bootstrap::configure_clone(&config, &source, 1).unwrap_err();
    assert!(err.contains("history generation"), "{err}");
    assert!(!config.postgresql.data_dir.join("standby.signal").exists());
    remove_test_dirs(&config);
}
#[test]
fn test_default_bootstrap_config() {
    let config = BootstrapConfig::default();
    assert!(config.initdb.is_empty());
    assert!(config.dcs.is_empty());
    assert!(config.post_init.is_empty());
    assert!(config.custom_command.is_none());
    assert!(config.post_bootstrap_sql.is_empty());
}

// ─────────────────────────────────────────────────────────────────────
// Bug Condition Exploration: Bootstrap SQL connection timeout (Defect 1.3)
//
// **Property 1: Bug Condition** - Bootstrap connection task leaks without timeout
// **Validates: Requirements 2.3**
//
// The `run_post_bootstrap_sql` method spawns a tokio-postgres connection task
// without `tokio::time::timeout`, unlike all other connection spawns in
// `postgresql.rs` which use `PG_CONNECTION_TIMEOUT`.
// ─────────────────────────────────────────────────────────────────────

/// **Property 1: Bug Condition** - Bootstrap connection lacks timeout
///
/// **Validates: Requirements 2.3**
///
/// Verifies that `run_post_bootstrap_sql` wraps the connection spawn with
/// the shared connect helper. On unfixed code, the spawn has no timeout —
/// if PG becomes unresponsive, the task leaks forever.
#[test]
fn test_bug_condition_bootstrap_connection_has_timeout() {
    let source = include_str!("bootstrap.rs");

    // Find run_post_bootstrap_sql function body
    let fn_start = source
        .find("async fn run_post_bootstrap_sql")
        .expect("run_post_bootstrap_sql not found");
    let fn_body = &source[fn_start..];

    // Extract function body (first set of balanced braces)
    let mut brace_count = 0;
    let mut fn_end = 0;
    let mut found_first = false;
    for (i, ch) in fn_body.char_indices() {
        if ch == '{' {
            brace_count += 1;
            found_first = true;
        } else if ch == '}' {
            brace_count -= 1;
            if found_first && brace_count == 0 {
                fn_end = i + 1;
                break;
            }
        }
    }
    let body = &fn_body[..fn_end];

    // The fix: connection spawn must contain `tokio::time::timeout`
    // The bug: bare `connection.await` without timeout wrapper
    assert!(
        body.contains("connect_pg(&connstr, PG_CONNECTION_TIMEOUT)")
            && !body.contains("tokio_postgres::connect")
            && !body.contains("tokio::spawn"),
        "BUG DETECTED: run_post_bootstrap_sql must connect through pg_conn::connect_pg \
             (connect timeout, bounded statements, bounded driver task), like every other \
             PostgreSQL connection."
    );
}
