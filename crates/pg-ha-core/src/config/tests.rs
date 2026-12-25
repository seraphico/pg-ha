use super::*;

const MINIMAL_YAML: &str = r#"
name: node1
scope: my-cluster
postgresql:
  data_dir: /tmp/pgdata
  bin_dir: /usr/bin
  superuser:
    username: postgres
  replication:
    username: replicator
restapi:
  listen: "0.0.0.0"
  port: 8008
raft:
  self_addr: "127.0.0.1:2380"
  data_dir: /tmp/pg-ha-raft
  allow_insecure_raft: true
  partner_addrs:
    - "127.0.0.2:2380"
    - "127.0.0.3:2380"
proxy:
  rw_listen: "0.0.0.0"
  rw_port: 6432
  ro_listen: "0.0.0.0"
  ro_port: 6433
"#;

#[test]
fn test_parse_minimal_config() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(config.name, "node1");
    assert_eq!(config.scope, "my-cluster");
    assert_eq!(config.loop_wait, 10); // default
    assert_eq!(config.ttl, 30); // default
    assert_eq!(config.postgresql.port, 5432); // default
    assert_eq!(config.raft.partner_addrs.len(), 2);
}

#[test]
fn test_validation_empty_name() {
    let yaml = MINIMAL_YAML.replace("name: node1", "name: \"\"");
    let result = Config::from_yaml(&yaml);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("name"));
}

#[test]
fn test_validation_ttl_must_exceed_loop_wait() {
    let yaml = format!("{MINIMAL_YAML}\nttl: 5\nloop_wait: 10");
    let result = Config::from_yaml(&yaml);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("ttl"));
}

/// R19: refuse to start when ttl < loop_wait + retry_timeout +
/// safety_margin; the error names the four values and the inequality.
#[test]
fn test_validation_rejects_ttl_below_lease_requirement() {
    // 20 < 10 + 6 + 5 = 21
    let yaml = format!("{MINIMAL_YAML}\nttl: 20\nloop_wait: 10\nretry_timeout: 6");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    for part in [
        "ttl (20)",
        "loop_wait (10)",
        "retry_timeout (6)",
        "watchdog.safety_margin (5)",
        ">= loop_wait",
        "= 21",
    ] {
        assert!(err.contains(part), "missing {part:?} in: {err}");
    }

    // The margin is part of the sum: 21 passes with 5, fails with 6.
    let yaml = format!("{MINIMAL_YAML}\nttl: 21\nloop_wait: 10\nretry_timeout: 6");
    assert!(Config::from_yaml(&yaml).is_ok());
    let yaml = format!(
        "{MINIMAL_YAML}\nttl: 21\nloop_wait: 10\nretry_timeout: 6\nwatchdog:\n  safety_margin: 6"
    );
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("watchdog.safety_margin (6)"), "{err}");
}

#[test]
fn test_validation_rejects_zero_retry_timeout() {
    let yaml = format!("{MINIMAL_YAML}\nretry_timeout: 0");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("retry_timeout"), "{err}");
}

/// Environment overrides are validated again at startup (src/main.rs).
#[test]
fn test_validation_after_env_style_override() {
    let mut config = Config::from_yaml(MINIMAL_YAML).unwrap();
    config.ttl = 24; // 24 < 10 + 10 + 5
    let err = config.validate().unwrap_err().to_string();
    assert!(err.contains("ttl (24)"), "{err}");
}

#[test]
fn test_validation_rejects_bootstrap_dcs_below_lease_requirement() {
    let yaml = format!(
        "{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 15\n    loop_wait: 5\n    retry_timeout: 6"
    );
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("bootstrap.dcs"), "{err}");
    assert!(err.contains("ttl (15)"), "{err}");
    // Missing keys fall back to the top-level values (here 10 / 10 / 5).
    let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 25");
    assert!(Config::from_yaml(&yaml).is_ok());
}

fn bootstrap_yaml(value: &str) -> String {
    format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    synchronous_mode: {value}")
}

#[test]
fn test_bootstrap_dcs_synchronous_mode_accepts_the_three_strings() {
    for v in ["async", "sync", "quorum", "\"quorum\""] {
        assert!(Config::from_yaml(&bootstrap_yaml(v)).is_ok(), "{v}");
    }
    let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  dcs:\n    ttl: 25");
    assert!(Config::from_yaml(&yaml).is_ok());
}

#[test]
fn test_bootstrap_dcs_synchronous_mode_rejects_everything_else() {
    for v in [
        "true",
        "false",
        "on",
        "off",
        "yes",
        "Sync",
        "QUORUM",
        "Async",
        "\"\"",
        "\" sync\"",
        "1",
        "0",
        "[]",
        "null",
        "~",
        "",
    ] {
        let err = Config::from_yaml(&bootstrap_yaml(v))
            .expect_err(&format!("synchronous_mode: {v} must be rejected"))
            .to_string();
        assert!(err.contains("bootstrap.dcs"), "{v}: {err}");
        assert!(
            err.contains(r#"expected one of "async", "sync", "quorum" (lowercase)"#),
            "{v}: {err}"
        );
    }
}

/// The defaults and the docker / test configs satisfy the constraint.
#[test]
fn test_shipped_timings_satisfy_lease_requirement() {
    let defaults = Config::from_yaml(MINIMAL_YAML).unwrap().lease_timing();
    assert_eq!(
        defaults,
        LeaseTiming {
            ttl: 30,
            loop_wait: 10,
            retry_timeout: 10,
            safety_margin: 5
        }
    );
    assert!(defaults.violation().is_none());
    // test-config.yml: 15 >= 5 + 5 + 5 (docker/entrypoint.sh uses ttl 20)
    let docker = LeaseTiming {
        ttl: 15,
        loop_wait: 5,
        retry_timeout: 5,
        safety_margin: 5,
    };
    assert!(docker.violation().is_none());
    assert!(
        serde_yaml::from_str::<Config>(&Config::sample())
            .unwrap()
            .validate()
            .is_ok()
    );
}

#[test]
fn test_validation_rejects_raft_node_id() {
    let yaml = MINIMAL_YAML.replace(
        "  data_dir: /tmp/pg-ha-raft\n",
        "  data_dir: /tmp/pg-ha-raft\n  node_id: 5\n",
    );
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("raft.node_id is no longer supported"), "{err}");
    assert!(err.contains("raft_log.wal"), "{err}");
}
#[test]
fn test_validation_rejects_bootstrap_post_init() {
    let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  post_init:\n    - /tmp/init.sql");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("bootstrap.post_init is not supported"),
        "{err}"
    );
    assert!(err.contains("bootstrap.post_bootstrap_sql"), "{err}");
    // Unset (or empty) is fine, and post_bootstrap_sql keeps working.
    let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  post_bootstrap_sql:\n    - SELECT 1");
    assert!(Config::from_yaml(&yaml).is_ok());
    let yaml = format!("{MINIMAL_YAML}\nbootstrap:\n  post_init: []");
    assert!(Config::from_yaml(&yaml).is_ok());
}

#[test]
fn test_validation_requires_raft_data_dir() {
    let yaml = MINIMAL_YAML.replace("  data_dir: /tmp/pg-ha-raft\n", "");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("raft.data_dir is required"), "{err}");
}

#[test]
fn test_validation_rejects_self_addr_among_partners() {
    let yaml = MINIMAL_YAML.replace("    - \"127.0.0.2:2380\"", "    - \"127.0.0.1:2380\"");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("must not contain raft.self_addr"), "{err}");
}

#[test]
fn test_validation_accepts_duplicate_partner_addrs() {
    let yaml = MINIMAL_YAML.replace("    - \"127.0.0.3:2380\"", "    - \"127.0.0.2:2380\"");
    assert!(Config::from_yaml(&yaml).is_ok());
}

#[test]
fn test_validation_empty_raft_partners() {
    let yaml = MINIMAL_YAML.replace(
        "partner_addrs:\n    - \"127.0.0.2:2380\"\n    - \"127.0.0.3:2380\"",
        "partner_addrs: []",
    );
    let result = Config::from_yaml(&yaml);
    assert!(result.is_err());
    assert!(result.unwrap_err().to_string().contains("partner_addrs"));
}

fn with_raft_tls(extra: &str) -> String {
    MINIMAL_YAML.replace(
        "  allow_insecure_raft: true\n",
        &format!("  tls:\n    cert: /t/server.crt\n    key: /t/server.key\n{extra}"),
    )
}

#[test]
fn test_raft_tls_required_without_insecure_opt_in() {
    let yaml = MINIMAL_YAML.replace("  allow_insecure_raft: true\n", "");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("raft.tls is required"), "{err}");
}

#[test]
fn test_raft_insecure_opt_in_passes_with_warning() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    let warning = config.raft.insecure_transport_warning().unwrap();
    assert!(warning.contains("unauthenticated"), "{warning}");
}

#[test]
fn test_raft_tls_requires_ca_cert() {
    let err = Config::from_yaml(&with_raft_tls(""))
        .unwrap_err()
        .to_string();
    assert!(err.contains("ca_cert"), "{err}");
}

#[test]
fn test_raft_tls_rejects_require_client_cert_false() {
    let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    require_client_cert: false\n");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(err.contains("require_client_cert"), "{err}");
}

#[test]
fn test_raft_tls_with_ca_cert_passes_and_has_no_warning() {
    let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    require_client_cert: true\n");
    let config = Config::from_yaml(&yaml).unwrap();
    assert!(config.raft.insecure_transport_warning().is_none());
    let tls = config.raft.tls.unwrap();
    let (c, k) = tls.client_identity();
    assert_eq!(c, Path::new("/t/server.crt"));
    assert_eq!(k, Path::new("/t/server.key"));
}

#[test]
fn test_raft_tls_client_cert_without_key_rejected() {
    let yaml = with_raft_tls("    ca_cert: /t/ca.crt\n    client_cert: /t/c.crt\n");
    assert!(Config::from_yaml(&yaml).is_err());
}

#[test]
fn test_sample_config_is_valid_yaml() {
    let sample = Config::sample();
    let parsed: Result<Config, _> = serde_yaml::from_str(&sample);
    assert!(
        parsed.is_ok(),
        "Sample config should be valid YAML: {:?}",
        parsed.err()
    );
}

#[test]
fn test_tags_defaults() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert!(!config.tags.nofailover);
    assert!(!config.tags.noloadbalance);
    assert!(!config.tags.nosync);
    // When tags section is omitted, Default is used → failover_priority = 1 from serde default
    assert_eq!(config.tags.failover_priority, 1);
    assert_eq!(config.tags.replicatefrom, None);
}

#[test]
fn test_tags_custom() {
    let yaml = format!(
        "{MINIMAL_YAML}\ntags:\n  nofailover: true\n  failover_priority: 0\n  replicatefrom: node2"
    );
    let config = Config::from_yaml(&yaml).unwrap();
    assert!(config.tags.nofailover);
    assert_eq!(config.tags.failover_priority, 0);
    assert_eq!(config.tags.replicatefrom, Some("node2".to_string()));
}

#[test]
fn test_remove_data_directory_on_rewind_failure_defaults_off() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert!(!config.postgresql.remove_data_directory_on_rewind_failure);
}

#[test]
fn test_remove_data_directory_on_rewind_failure_can_be_enabled() {
    let yaml = MINIMAL_YAML.replace(
        "  bin_dir: /usr/bin\n",
        "  bin_dir: /usr/bin\n  remove_data_directory_on_rewind_failure: true\n",
    );
    assert_ne!(yaml, MINIMAL_YAML);
    let config = Config::from_yaml(&yaml).unwrap();
    assert!(config.postgresql.remove_data_directory_on_rewind_failure);
}

#[test]
fn test_tool_stall_timeout_default_and_zero_rejected() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(config.postgresql.tool_stall_timeout, 600);
    let yaml = MINIMAL_YAML.replace(
        "  bin_dir: /usr/bin\n",
        "  bin_dir: /usr/bin\n  tool_stall_timeout: 0\n",
    );
    assert_ne!(yaml, MINIMAL_YAML);
    assert!(Config::from_yaml(&yaml).is_err());
}
#[test]
fn test_watchdog_defaults() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert_eq!(config.watchdog.mode, WatchdogMode::Off);
    assert_eq!(config.watchdog.device, "/dev/watchdog");
    assert_eq!(config.watchdog.safety_margin, 5);
}

// ─── REST API TLS config ───

/// Without a `restapi.tls` block the REST API stays plaintext (absent = no TLS).
#[test]
fn test_restapi_tls_absent_defaults_to_plaintext() {
    let config = Config::from_yaml(MINIMAL_YAML).unwrap();
    assert!(config.restapi.tls.is_none());
}

/// `restapi.tls` round-trips: cert+key enable HTTPS, and the optional mTLS
/// fields (ca_cert, require_client_cert) parse when present and default off.
#[test]
fn test_restapi_tls_fields_round_trip() {
    const PLAIN_RESTAPI: &str = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n";

    // Server-auth-only: cert + key, no mTLS fields.
    let tls_restapi = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n  tls:\n    cert: /etc/pg-ha/tls/server.crt\n    key: /etc/pg-ha/tls/server.key\n";
    let yaml = MINIMAL_YAML.replace(PLAIN_RESTAPI, tls_restapi);
    assert_ne!(
        yaml, MINIMAL_YAML,
        "restapi block should have been replaced"
    );
    let config = Config::from_yaml(&yaml).unwrap();
    let tls = config.restapi.tls.expect("tls block should parse");
    assert_eq!(tls.cert, PathBuf::from("/etc/pg-ha/tls/server.crt"));
    assert_eq!(tls.key, PathBuf::from("/etc/pg-ha/tls/server.key"));
    assert!(tls.ca_cert.is_none());
    assert!(!tls.require_client_cert); // defaults off

    // mTLS: ca_cert + require_client_cert present.
    let mtls_restapi = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n  tls:\n    cert: /etc/pg-ha/tls/server.crt\n    key: /etc/pg-ha/tls/server.key\n    ca_cert: /etc/pg-ha/tls/ca.crt\n    require_client_cert: true\n";
    let yaml = MINIMAL_YAML.replace(PLAIN_RESTAPI, mtls_restapi);
    let config = Config::from_yaml(&yaml).unwrap();
    let tls = config.restapi.tls.as_ref().expect("tls block should parse");
    assert_eq!(tls.ca_cert, Some(PathBuf::from("/etc/pg-ha/tls/ca.crt")));
    assert!(tls.require_client_cert);

    // Re-serialize and re-parse to confirm the round-trip is stable.
    let serialized = serde_yaml::to_string(&config).unwrap();
    let reparsed = Config::from_yaml(&serialized).unwrap();
    let tls = reparsed.restapi.tls.expect("tls block should round-trip");
    assert!(tls.require_client_cert);
    assert_eq!(tls.ca_cert, Some(PathBuf::from("/etc/pg-ha/tls/ca.crt")));
}

#[test]
fn test_tags_block_rendered_by_entrypoint_parses_and_maps_to_member_tags() {
    // The shape docker/entrypoint.sh renders from PG_HA_TAG_* variables.
    let yaml = "nofailover: true\nnoloadbalance: false\nfailover_priority: 0\nsync_priority: 3\nreplicatefrom: \"node2\"\n";
    let tags: Tags = serde_yaml::from_str(yaml).unwrap();
    assert!(tags.nofailover);
    assert_eq!(tags.failover_priority, 0);
    let map = tags.to_member_tags();
    assert_eq!(map["nofailover"], serde_json::json!(true));
    assert_eq!(map["failover_priority"], serde_json::json!(0));
    assert_eq!(map["sync_priority"], serde_json::json!(3));
    assert_eq!(map["replicatefrom"], serde_json::json!("node2"));
}

/// A half-set Basic Auth pair used to leave the management routes open
/// (auth needs both), so startup refuses it.
#[test]
fn test_validation_rejects_half_set_restapi_credentials() {
    const PLAIN_RESTAPI: &str = "restapi:\n  listen: \"0.0.0.0\"\n  port: 8008\n";
    for extra in ["  username: admin\n", "  password: secret\n"] {
        let yaml = MINIMAL_YAML.replace(PLAIN_RESTAPI, &format!("{PLAIN_RESTAPI}{extra}"));
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(
            err.contains("restapi.username and restapi.password"),
            "{err}"
        );
    }
    let both = format!("{PLAIN_RESTAPI}  username: admin\n  password: secret\n");
    assert!(Config::from_yaml(&MINIMAL_YAML.replace(PLAIN_RESTAPI, &both)).is_ok());
    assert!(Config::from_yaml(MINIMAL_YAML).is_ok());
}

// ─────────────────── state_dir ───────────────────

#[test]
fn state_dir_defaults_to_state_next_to_the_raft_directory() {
    let yaml = MINIMAL_YAML.replace("/tmp/pg-ha-raft", "/var/lib/pg-ha/raft");
    let config = Config::from_yaml(&yaml).unwrap();
    assert_eq!(config.state_dir, None);
    assert_eq!(config.state_dir(), PathBuf::from("/var/lib/pg-ha/state"));
}

#[test]
fn explicit_state_dir_wins() {
    let yaml = format!("{MINIMAL_YAML}\nstate_dir: /srv/pg-ha-state");
    let config = Config::from_yaml(&yaml).unwrap();
    assert_eq!(config.state_dir(), PathBuf::from("/srv/pg-ha-state"));
}

#[test]
fn state_dir_must_be_absolute() {
    let yaml = format!("{MINIMAL_YAML}\nstate_dir: relative/state");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("state_dir") && err.contains("absolute"),
        "{err}"
    );
}

#[test]
fn default_state_dir_needs_a_raft_directory_with_a_parent() {
    // A relative Raft directory has no absolute parent to put `state` in.
    let yaml = MINIMAL_YAML.replace("/tmp/pg-ha-raft", "raft");
    let err = Config::from_yaml(&yaml).unwrap_err().to_string();
    assert!(
        err.contains("state_dir") && err.contains("absolute"),
        "{err}"
    );
    // Setting it explicitly is the way out.
    let yaml = format!("{yaml}\nstate_dir: /var/lib/pg-ha/state");
    assert!(Config::from_yaml(&yaml).is_ok());
}

#[test]
fn state_dir_must_not_overlap_the_data_directory() {
    for dir in ["/tmp/pgdata", "/tmp/pgdata/state", "/tmp"] {
        let yaml = format!("{MINIMAL_YAML}\nstate_dir: {dir}");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("postgresql.data_dir"), "{dir}: {err}");
    }
}

#[test]
fn state_dir_must_not_overlap_the_raft_directory() {
    for dir in ["/tmp/pg-ha-raft", "/tmp/pg-ha-raft/state", "/"] {
        let yaml = format!("{MINIMAL_YAML}\nstate_dir: {dir}");
        let err = Config::from_yaml(&yaml).unwrap_err().to_string();
        assert!(err.contains("state_dir"), "{dir}: {err}");
    }
}

#[test]
fn state_dir_sibling_of_both_directories_is_accepted() {
    let yaml = format!("{MINIMAL_YAML}\nstate_dir: /tmp/pg-ha-state");
    assert!(Config::from_yaml(&yaml).is_ok());
}
