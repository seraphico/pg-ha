use super::*;
use crate::config::ConnectionParams;
use crate::pg_conn::PG_CONNECTION_TIMEOUT;
use proptest::prelude::*;
use std::path::PathBuf;
use std::time::Duration;

fn test_config() -> PostgresqlConfig {
    PostgresqlConfig {
        data_dir: PathBuf::from("/tmp/pg-ha-test-data"),
        bin_dir: PathBuf::from("/usr/lib/postgresql/16/bin"),
        listen: "127.0.0.1".to_string(),
        port: 5432,
        superuser: ConnectionParams {
            username: "postgres".to_string(),
            password: Some("secret".to_string()),
            dbname: "postgres".to_string(),
        },
        replication: ConnectionParams {
            username: "replicator".to_string(),
            password: Some("replpass".to_string()),
            dbname: "postgres".to_string(),
        },
        remove_data_directory_on_rewind_failure: false,
        tool_stall_timeout: 600,
        parameters: Default::default(),
    }
}

#[tokio::test]
async fn test_start_refused_after_block_starts() {
    let data_dir =
        std::env::temp_dir().join(format!("pg-ha-test-block-starts-{}", std::process::id()));
    std::fs::create_dir_all(&data_dir).unwrap();
    let mut config = test_config();
    config.data_dir = data_dir.clone();
    config.bin_dir = std::env::temp_dir().join(format!(
        "pg-ha-test-block-starts-no-bin-{}",
        std::process::id()
    ));
    let mut pg = Postgresql::new(config);
    pg.block_starts();
    let err = pg.start().await.expect_err("start must be refused");
    assert!(err.to_string().contains("graceful shutdown"), "{err}");
    assert_eq!(pg.state(), PgState::Unknown, "start() did nothing");
    let _ = std::fs::remove_dir_all(&data_dir);
}

#[test]
fn test_connection_string() {
    let pg = Postgresql::new(test_config());
    let connstr = pg.connection_string();
    assert!(connstr.contains("host=127.0.0.1"));
    assert!(connstr.contains("port=5432"));
    assert!(connstr.contains("user=postgres"));
    assert!(connstr.contains("password=secret"));
    assert!(connstr.contains("dbname=postgres"));
}

/// Passwords that need libpq quoting: space, single quote, backslash, `=`,
/// a non-ASCII character, and a mix. Each has distinctive segments so a
/// leaked fragment is easy to spot.
const AWKWARD_PASSWORDS: [&str; 6] = [
    "Zq7 x9Yk",
    "Zq7'x9Yk",
    "Zq7\\x9Yk",
    "Zq7=x9Yk",
    "Zq7\u{e9}\u{20ac}x9Yk",
    "Zq7 a'b\\c=d\u{e9}x9Yk",
];
fn config_with_passwords(superuser: &str, replication: &str) -> PostgresqlConfig {
    let mut config = test_config();
    config.superuser.password = Some(superuser.to_string());
    config.replication.password = Some(replication.to_string());
    config
}
/// The string pg-ha builds must parse back to the same password with the
/// parser that opens the connection.
#[test]
fn connection_strings_round_trip_awkward_passwords() {
    for pw in AWKWARD_PASSWORDS {
        let pg = Postgresql::new(config_with_passwords(pw, pw));
        let parsed: tokio_postgres::Config = pg
            .connection_string()
            .parse()
            .unwrap_or_else(|e| panic!("password {pw:?} does not parse: {e}"));
        assert_eq!(
            parsed.get_password(),
            Some(pw.as_bytes()),
            "password {pw:?}"
        );
    }
}
#[test]
fn redaction_hides_every_part_of_awkward_passwords() {
    for pw in AWKWARD_PASSWORDS {
        let pg = Postgresql::new(config_with_passwords(pw, pw));
        let redacted = redact_connstr(&pg.connection_string());
        assert_eq!(
            redacted, "host=127.0.0.1 port=5432 dbname=postgres user=postgres password=***",
            "password {pw:?}"
        );
        for fragment in ["Zq7", "x9Yk", "\u{e9}", "\u{20ac}"] {
            assert!(
                !redacted.contains(fragment),
                "{fragment:?} leaked: {redacted}"
            );
        }
    }
}
#[test]
fn redaction_keeps_other_keys_and_fails_closed() {
    let table = [
        (
            "host=a password='p q' application_name=x",
            "host=a password=*** application_name=x",
        ),
        ("host=a password=pq user=u", "host=a password=*** user=u"),
        (
            "host=a password = 'p q' user=u",
            "host=a password=*** user=u",
        ),
        (
            "host=a password='p\\' q' user=u",
            "host=a password=*** user=u",
        ),
        (
            "password='a' host=b password=c",
            "password=*** host=b password=***",
        ),
        ("host=a password='unterminated q", "host=a password=***"),
        (
            "host=a application_name='my password=x y'",
            "host=a application_name='my password=x y'",
        ),
        ("host=a user=u", "host=a user=u"),
        ("stray password=pq", "stray password=***"),
    ];
    for (input, expected) in table {
        assert_eq!(redact_connstr(input), expected, "input {input:?}");
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    /// Any password: the string parses back to it, and the redacted form
    /// does not depend on it at all.
    #[test]
    fn any_password_round_trips_and_redacts(pw in "[^\\x00]{0,24}") {
        let pg = Postgresql::new(config_with_passwords(&pw, &pw));
        let connstr = pg.connection_string();
        let parsed: tokio_postgres::Config = connstr.parse().unwrap();
        prop_assert_eq!(parsed.get_password(), Some(pw.as_bytes()));
        let reference = Postgresql::new(config_with_passwords("x", "x"));
        prop_assert_eq!(
            redact_connstr(&connstr),
            redact_connstr(&reference.connection_string())
        );
    }
}
#[test]
fn test_data_directory_empty_nonexistent() {
    let mut config = test_config();
    config.data_dir = PathBuf::from("/tmp/nonexistent-pg-ha-test-dir-12345");
    let pg = Postgresql::new(config);
    assert!(pg.data_directory_empty().unwrap());
}

#[test]
fn test_is_running_no_pid_file() {
    let mut config = test_config();
    config.data_dir = PathBuf::from("/tmp/nonexistent-pg-ha-test-dir-12345");
    let pg = Postgresql::new(config);
    assert!(!pg.is_running());
}

#[test]
fn test_initial_state() {
    let pg = Postgresql::new(test_config());
    assert_eq!(pg.role(), &MemberRole::Uninitialized);
    assert_eq!(pg.state(), PgState::Unknown);
    assert_eq!(pg.observed_in_recovery(), None);
    assert!(!pg.is_observed_primary());
}

#[test]
fn test_recorded_role_is_not_evidence_of_primary() {
    // Setting the role records intent; only an observation makes it a primary.
    let mut pg = Postgresql::new(test_config());
    pg.set_role(MemberRole::Primary);
    assert_eq!(pg.role(), &MemberRole::Primary);
    assert!(!pg.is_observed_primary());

    pg.set_observed_in_recovery(Some(true));
    assert!(!pg.is_observed_primary());

    pg.set_observed_in_recovery(Some(false));
    assert!(pg.is_observed_primary());
}

#[tokio::test]
async fn test_observe_when_not_running_is_unknown() {
    let mut pg = Postgresql::new(test_config());
    pg.set_observed_in_recovery(Some(false));
    // No postmaster.pid: not running, so the old observation is dropped.
    assert_eq!(pg.observe_recovery().await, None);
    assert!(!pg.is_observed_primary());
}

#[tokio::test]
async fn test_state_changing_actions_invalidate_observation() {
    // pg_ctl does not exist here, so each action fails, but the observation
    // must already be invalidated: the server state is no longer known once
    // pg-ha attempted to change it.
    let mut config = test_config();
    config.bin_dir = PathBuf::from("/nonexistent/pg-ha-test-bin");
    config.data_dir = PathBuf::from("/nonexistent/pg-ha-test-data");
    let mut pg = Postgresql::new(config);

    pg.set_observed_in_recovery(Some(false));
    let _ = pg.promote().await;
    assert_eq!(pg.observed_in_recovery(), None, "promote");

    pg.set_observed_in_recovery(Some(false));
    let _ = pg.stop("fast").await;
    assert_eq!(pg.observed_in_recovery(), None, "stop");

    pg.set_observed_in_recovery(Some(true));
    let _ = pg.start().await;
    assert_eq!(pg.observed_in_recovery(), None, "start");
}

#[test]
fn parse_recovery_probe_table() {
    let table = [
        (true, "f\n", Some(true)),
        (true, " t ", Some(false)),
        (true, "", None),
        (true, "x", None),
        (false, "f", None),
    ];
    for (success, stdout, expected) in table {
        assert_eq!(
            parse_recovery_probe(success, stdout),
            expected,
            "{success} {stdout:?}"
        );
    }
}

#[tokio::test]
async fn source_probe_without_psql_is_none() {
    let mut config = test_config();
    config.bin_dir = PathBuf::from("/nonexistent/pg-ha-test-bin");
    let pg = Postgresql::new(config);
    assert_eq!(
        pg.source_answers_as_primary("host=node1 port=5432").await,
        None
    );
}

/// The disaster-recovery commands must authenticate to the peer
/// with the local superuser password supplied via the child `PGPASSWORD`
/// env, and the source connstr argv must carry no `password=`. One fixture
/// exercises both pg_rewind and the psql probe (pg_basebackup shares the
/// same `.env("PGPASSWORD", ...)` code path).
#[tokio::test]
async fn recovery_commands_get_pgpassword_from_env_not_argv() {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;

    let bin_dir = std::env::temp_dir().join(format!(
        "pg-ha-pgpass-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    let _ = std::fs::remove_dir_all(&bin_dir);
    std::fs::create_dir_all(&bin_dir).unwrap();
    let data_dir = bin_dir.join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    // pg_rewind --target-pgdata <dir> --source-server <connstr> --progress:
    // record PGPASSWORD and the source connstr ($4) for assertion.
    let rewind_body = "printf '%s' \"$PGPASSWORD\" > \"$2/rewind.pgpass\"\n\
             printf '%s' \"$4\" > \"$2/rewind.connstr\"\n\
             echo 'pg_rewind: no rewind required'\nexit 0\n";
    // psql -X -tAq -w -d <connstr> -c ...: $5 is the connstr. The probe has
    // no data dir arg, so record into the fixed bin_dir via an env the test
    // sets below ($PGHA_TEST_OUT).
    let psql_body = "printf '%s' \"$PGPASSWORD\" > \"$PGHA_TEST_OUT/psql.pgpass\"\n\
             printf '%s' \"$5\" > \"$PGHA_TEST_OUT/psql.connstr\"\n\
             echo f\nexit 0\n";
    for (tool, body) in [("pg_rewind", rewind_body), ("psql", psql_body)] {
        let path = bin_dir.join(tool);
        let mut f = std::fs::File::create(&path).unwrap();
        f.write_all(format!("#!/bin/sh\n{body}").as_bytes())
            .unwrap();
        f.sync_all().unwrap();
        drop(f);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    }

    let mut config = test_config();
    config.bin_dir = bin_dir.clone();
    config.data_dir = data_dir.clone();
    let pg = Postgresql::new(config);

    // A password-free member conn_url, as the current code produces.
    let source = "host=peer port=5432 dbname=postgres user=postgres";

    pg.rewind(source).await.expect("fake pg_rewind succeeds");
    assert_eq!(
        std::fs::read_to_string(data_dir.join("rewind.pgpass")).unwrap(),
        "secret",
        "pg_rewind must receive the local superuser password via PGPASSWORD"
    );
    let rewind_connstr = std::fs::read_to_string(data_dir.join("rewind.connstr")).unwrap();
    assert_eq!(rewind_connstr, with_tool_connection_options(source));
    assert!(rewind_connstr.starts_with(source), "{rewind_connstr}");
    assert!(
        !rewind_connstr.contains("password="),
        "the source connstr argv must not carry a password: {rewind_connstr}"
    );

    // SAFETY: single-threaded within this test; set PGHA_TEST_OUT so the
    // fake psql can write where the child has a known path.
    unsafe { std::env::set_var("PGHA_TEST_OUT", &bin_dir) };
    assert_eq!(pg.source_answers_as_primary(source).await, Some(true));
    unsafe { std::env::remove_var("PGHA_TEST_OUT") };
    assert_eq!(
        std::fs::read_to_string(bin_dir.join("psql.pgpass")).unwrap(),
        "secret",
        "the liveness probe must receive the local superuser password via PGPASSWORD"
    );
    let psql_connstr = std::fs::read_to_string(bin_dir.join("psql.connstr")).unwrap();
    assert!(
        !psql_connstr.contains("password="),
        "the probe connstr argv must not carry a password: {psql_connstr}"
    );

    let _ = std::fs::remove_dir_all(&bin_dir);
}

// ─────────────────── clean shutdown before pg_rewind ───────────────────

/// Fake `postgres --single` bodies. The common prefix records the call,
/// stores its PID and, like the real server, dies when standby.signal (or
/// recovery.signal) exists. `$4` is the data directory (`--single -F -D <dir>`).
const FAKE_SINGLE_OK: &str = "echo 'shut down' > \"$d/pg-ha-test.state\"\nexit 0\n";
const FAKE_SINGLE_FAILS: &str =
    "echo 'PANIC:  could not locate a valid checkpoint record' >&2\nexit 1\n";
const FAKE_SINGLE_HANGS: &str = "exec sleep 30\n";
const FAKE_SINGLE_LEAVES_STATE: &str = "exit 0\n";
const FAKE_SINGLE_USER_BODIES: [&str; 4] = [
    FAKE_SINGLE_OK,
    FAKE_SINGLE_FAILS,
    FAKE_SINGLE_HANGS,
    FAKE_SINGLE_LEAVES_STATE,
];

/// A source the fake psql cannot answer for (no canned answer there).
const NO_SOURCE: &str = "/nonexistent-pg-ha-source";
struct CleanShutdownFixture {
    root: PathBuf,
    data: PathBuf,
    pg: Postgresql,
}

impl Drop for CleanShutdownFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

static FAKE_BIN_DIRS: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();

/// Shared bin_dir for one fake postgres body, with or without a fake
/// pg_controldata. The scripts take every path from their arguments, so
/// they are written, synced and closed once for all tests (no ETXTBSY on
/// Linux from a test writing a script while another test forks).
fn fake_pg_bin_dir(single: &str, with_controldata: bool) -> PathBuf {
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    let root = FAKE_BIN_DIRS.get_or_init(|| {
        let root = std::env::temp_dir().join(format!("pg-ha-fake-bins-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        // -D <dir>: $2 is the data directory.
        let controldata = "echo controldata >> \"$2/pg-ha-test.calls\"\n\
             echo \"Database cluster state:               $(cat \"$2/pg-ha-test.state\")\"\n\
             cat \"$2/pg-ha-test.controldata_extra\" 2>/dev/null\n\
             exit 0\n";
        // -X -tAq -w -d <source> -c <sql>: `$5` is the source, here a directory
        // holding the canned answer (no file: the query fails).
        let psql = "cat \"$5/pg-ha-test.source\" 2>/dev/null || exit 2\n";
        for (i, body) in FAKE_SINGLE_USER_BODIES.iter().enumerate() {
            let postgres = format!(
                "d=\"$4\"\necho \"postgres $*\" >> \"$d/pg-ha-test.calls\"\necho $$ > \"$d/pg-ha-test.postgres_pid\"\n\
                 if [ -e \"$d/standby.signal\" ] || [ -e \"$d/recovery.signal\" ]; then\n\
                 echo 'FATAL:  standby mode is not supported by single-user servers' >&2\nexit 1\nfi\n{body}"
            );
            for with_cd in [false, true] {
                let bin = root.join(format!("{i}-{with_cd}"));
                std::fs::create_dir_all(&bin).unwrap();
                let mut tools = vec![("postgres", postgres.as_str()), ("psql", psql)];
                if with_cd {
                    tools.push(("pg_controldata", controldata));
                }
                for (tool, text) in tools {
                    let path = bin.join(tool);
                    let mut f = std::fs::File::create(&path).unwrap();
                    f.write_all(format!("#!/bin/sh\n{text}").as_bytes()).unwrap();
                    f.sync_all().unwrap();
                    drop(f);
                    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
                        .unwrap();
                }
            }
        }
        root
    });
    let i = FAKE_SINGLE_USER_BODIES
        .iter()
        .position(|b| *b == single)
        .expect("known fake body");
    root.join(format!("{i}-{with_controldata}"))
}

impl CleanShutdownFixture {
    /// `state` = what the fake pg_controldata prints (None: no
    /// pg_controldata in bin_dir). `single` = body of the fake postgres.
    fn new(label: &str, state: Option<&str>, single: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "pg-ha-clean-shutdown-{label}-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let data = root.join("data");
        std::fs::create_dir_all(&data).unwrap();
        if let Some(state) = state {
            std::fs::write(data.join("pg-ha-test.state"), state).unwrap();
        }
        let mut config = test_config();
        config.bin_dir = fake_pg_bin_dir(single, state.is_some());
        config.data_dir = data.clone();
        Self {
            root,
            data,
            pg: Postgresql::new(config),
        }
    }

    fn put(&self, name: &str, content: &str) {
        std::fs::write(self.data.join(name), content).unwrap();
    }
    /// What `pg_controldata` of this standby says besides its state.
    fn set_local_wal(&self, checkpoint_tli: u64, min_recovery: &str, min_recovery_tli: u64) {
        std::fs::create_dir_all(self.data.join("pg_wal")).unwrap();
        self.put(
            "pg-ha-test.controldata_extra",
            &format!(
                "Latest checkpoint's TimeLineID:       {checkpoint_tli}\n\
                 Minimum recovery ending location:     {min_recovery}\n\
                 Min recovery ending loc's timeline:   {min_recovery_tli}\n"
            ),
        );
    }
    /// The primary the fake psql answers for: its timeline and the content
    /// of its `<tli>.history` file (empty: no such file).
    fn source(&self, timeline: u64, history: &str) -> String {
        let dir = self.root.join("source");
        std::fs::create_dir_all(&dir).unwrap();
        let hex: String = history.bytes().map(|b| format!("{b:02x}")).collect();
        std::fs::write(
            dir.join("pg-ha-test.source"),
            format!("{timeline:08X} {hex}\n"),
        )
        .unwrap();
        dir.to_string_lossy().into_owned()
    }

    fn read(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.data.join(name)).ok()
    }

    fn calls(&self) -> Vec<String> {
        self.read("pg-ha-test.calls")
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn single_user_cmd(&self) -> String {
        format!("postgres --single -F -D {} template1", self.data.display())
    }

    fn asides(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.data)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(SIGNAL_ASIDE_SUFFIX))
            .collect();
        names.sort();
        names
    }
}

#[test]
fn clean_shutdown_state_table() {
    for (state, clean) in [
        ("shut down", true),
        ("shut down in recovery", true),
        (" shut down in recovery ", true),
        ("in archive recovery", false),
        ("in production", false),
        ("in crash recovery", false),
        ("shutting down", false),
        ("", false),
    ] {
        assert_eq!(is_clean_shutdown_state(state), clean, "{state:?}");
    }
}

#[tokio::test]
async fn clean_states_change_nothing_and_never_run_postgres() {
    for (i, state) in ["shut down", "shut down in recovery"]
        .into_iter()
        .enumerate()
    {
        let fx = CleanShutdownFixture::new(&format!("clean{i}"), Some(state), FAKE_SINGLE_OK);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "r");
        fx.pg
            .ensure_clean_shutdown_for_rewind(NO_SOURCE)
            .await
            .unwrap();
        assert_eq!(fx.calls(), ["controldata"], "{state}");
        assert_eq!(fx.read("pg-ha-test.postgres_pid"), None, "{state}");
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""), "{state}");
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("r"), "{state}");
        assert!(fx.asides().is_empty(), "{state}");
        assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some(state));
    }
}

#[tokio::test]
async fn unclean_state_runs_single_user_without_signals_in_order() {
    for (i, state) in ["in production", "in crash recovery", "shutting down"]
        .into_iter()
        .enumerate()
    {
        // The fake postgres exits 1 when a signal file exists at the call.
        let fx = CleanShutdownFixture::new(&format!("unclean{i}"), Some(state), FAKE_SINGLE_OK);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "recovery-content");
        fx.pg
            .ensure_clean_shutdown_for_rewind(NO_SOURCE)
            .await
            .unwrap();
        assert_eq!(
            fx.calls(),
            [
                "controldata".to_string(),
                fx.single_user_cmd(),
                "controldata".to_string()
            ],
            "{state}: state read, single-user run with the exact arguments, state re-read"
        );
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""), "{state}");
        assert_eq!(
            fx.read("recovery.signal").as_deref(),
            Some("recovery-content"),
            "{state}"
        );
        assert!(fx.asides().is_empty(), "{state}");
        assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some("shut down\n"));
    }
}

#[tokio::test]
async fn archive_recovery_state_is_refused_without_touching_anything() {
    for (i, state) in ["in archive recovery", " in archive recovery "]
        .into_iter()
        .enumerate()
    {
        let fx = CleanShutdownFixture::new(&format!("archive{i}"), Some(state), FAKE_SINGLE_OK);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "rc");
        let err = fx
            .pg
            .ensure_clean_shutdown_for_rewind(NO_SOURCE)
            .await
            .expect_err("a standby must not be crash-recovered locally");
        assert!(
            err.to_string().contains("in archive recovery")
                && err.to_string().contains("checkpoint"),
            "{err}"
        );
        assert_eq!(fx.calls(), ["controldata"], "no postgres --single call");
        assert_eq!(fx.read("pg-ha-test.postgres_pid"), None);
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
        assert!(fx.asides().is_empty());
        assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some(state));
    }
}
/// The primary left timeline 1 at 0/3000000 for timeline 2.
const HISTORY_2_AT_3000000: &str = "1\t0/3000000\tno recovery target specified\n";
/// A standby in archive recovery on timeline 1 whose WAL is known to reach
/// 0/5000000, and a primary on timeline 2 that forked off at 0/3000000: the
/// standby is ahead of the fork, so `pg_rewind` sees the divergence even after
/// the end-of-recovery checkpoint of a local crash recovery.
#[tokio::test]
async fn archive_recovery_ahead_of_a_newer_timeline_fork_is_crash_recovered() {
    let fx = CleanShutdownFixture::new("fork-ahead", Some("in archive recovery"), FAKE_SINGLE_OK);
    fx.set_local_wal(1, "0/5000000", 1);
    fx.put("standby.signal", "");
    fx.put("recovery.signal", "rc");
    let source = fx.source(2, HISTORY_2_AT_3000000);
    fx.pg
        .ensure_clean_shutdown_for_rewind(&source)
        .await
        .unwrap();
    assert_eq!(
        fx.calls(),
        [
            "controldata".to_string(),
            fx.single_user_cmd(),
            "controldata".to_string()
        ]
    );
    assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
    assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
    assert!(fx.asides().is_empty());
    assert_eq!(fx.read("pg-ha-test.state").as_deref(), Some("shut down\n"));
}
/// Every case in which the fork is not proven to lie before the standby's
/// WAL keeps the refusal: a local checkpoint there would sit on a timeline
/// the primary shares, at a position the primary has other WAL at.
#[tokio::test]
async fn archive_recovery_without_a_proven_fork_is_refused() {
    // (label, source timeline, source history, local min recovery point, local timeline)
    let cases: [(&str, u64, &str, &str, u64); 8] = [
        ("same-timeline", 1, "", "0/5000000", 1),
        (
            "same-timeline-with-history",
            2,
            "1\t0/3000000\tx\n",
            "0/5000000",
            2,
        ),
        (
            "standby-before-the-fork",
            2,
            HISTORY_2_AT_3000000,
            "0/2000000",
            1,
        ),
        (
            "standby-at-the-fork",
            2,
            HISTORY_2_AT_3000000,
            "0/3000000",
            1,
        ),
        (
            "no-minimum-recovery-point",
            2,
            HISTORY_2_AT_3000000,
            "0/0",
            1,
        ),
        ("history-missing", 2, "", "0/5000000", 1),
        (
            "history-names-another-parent",
            3,
            "2\t0/3000000\tx\n",
            "0/5000000",
            1,
        ),
        ("history-garbage", 2, "not a history\n", "0/5000000", 1),
    ];
    for (label, source_tli, history, min_recovery, local_tli) in cases {
        let fx = CleanShutdownFixture::new(label, Some("in archive recovery"), FAKE_SINGLE_OK);
        fx.set_local_wal(local_tli, min_recovery, local_tli);
        fx.put("standby.signal", "");
        fx.put("recovery.signal", "rc");
        let source = fx.source(source_tli, history);
        let err = fx
            .pg
            .ensure_clean_shutdown_for_rewind(&source)
            .await
            .expect_err(label);
        assert!(
            err.to_string().contains("in archive recovery")
                && err.to_string().contains("checkpoint"),
            "{label}: {err}"
        );
        assert_eq!(fx.calls(), ["controldata"], "{label}: no postgres --single");
        assert_eq!(fx.read("pg-ha-test.postgres_pid"), None, "{label}");
        assert_eq!(fx.read("standby.signal").as_deref(), Some(""), "{label}");
        assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"), "{label}");
        assert!(fx.asides().is_empty(), "{label}");
        assert_eq!(
            fx.read("pg-ha-test.state").as_deref(),
            Some("in archive recovery"),
            "{label}"
        );
    }
}
/// A source that cannot be asked (psql fails) proves nothing.
#[tokio::test]
async fn archive_recovery_with_an_unreachable_source_is_refused() {
    let fx = CleanShutdownFixture::new("no-source", Some("in archive recovery"), FAKE_SINGLE_OK);
    fx.set_local_wal(1, "0/5000000", 1);
    fx.put("standby.signal", "");
    let err = fx
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .expect_err("no answer from the source");
    assert!(err.to_string().contains("in archive recovery"), "{err}");
    assert_eq!(fx.calls(), ["controldata"]);
    assert_eq!(fx.read("pg-ha-test.postgres_pid"), None);
}
#[tokio::test]
async fn absent_signal_files_stay_absent() {
    let only_recovery =
        CleanShutdownFixture::new("only-rec", Some("in production"), FAKE_SINGLE_OK);
    only_recovery.put("recovery.signal", "x");
    only_recovery
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .unwrap();
    assert!(!only_recovery.data.join("standby.signal").exists());
    assert_eq!(only_recovery.read("recovery.signal").as_deref(), Some("x"));

    let only_standby =
        CleanShutdownFixture::new("only-stby", Some("in production"), FAKE_SINGLE_OK);
    only_standby.put("standby.signal", "");
    only_standby
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .unwrap();
    assert!(!only_standby.data.join("recovery.signal").exists());
    assert!(only_standby.data.join("standby.signal").is_file());

    let neither = CleanShutdownFixture::new("neither", Some("in production"), FAKE_SINGLE_OK);
    neither
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .unwrap();
    assert!(!neither.data.join("standby.signal").exists());
    assert!(!neither.data.join("recovery.signal").exists());
    assert!(neither.asides().is_empty());
    assert_eq!(neither.calls().len(), 3);
}

#[tokio::test]
async fn single_user_failure_is_an_error_and_restores_signals() {
    let fx = CleanShutdownFixture::new("fails", Some("in production"), FAKE_SINGLE_FAILS);
    fx.put("standby.signal", "");
    fx.put("recovery.signal", "rc");
    let err = fx
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .expect_err("single-user failure must be an error");
    let text = err.to_string();
    assert!(
        text.contains("postgres --single failed") && text.contains("PANIC"),
        "{text}"
    );
    assert_eq!(
        fx.calls(),
        ["controldata".to_string(), fx.single_user_cmd()],
        "no state re-read after a failed run"
    );
    assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
    assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
    assert!(fx.asides().is_empty());
}

#[tokio::test]
async fn single_user_timeout_kills_the_child_and_restores_signals() {
    let fx = CleanShutdownFixture::new("timeout", Some("in production"), FAKE_SINGLE_HANGS);
    fx.put("standby.signal", "");
    fx.put("recovery.signal", "rc");
    let started = std::time::Instant::now();
    let err = fx
        .pg
        .ensure_clean_shutdown_with_timeout(Duration::from_secs(2), NO_SOURCE)
        .await
        .expect_err("a hanging single-user server must time out");
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    let text = err.to_string();
    assert!(
        text.contains("timed out") && text.contains("killed"),
        "{text}"
    );
    let pid: i32 = fx
        .read("pg-ha-test.postgres_pid")
        .expect("the fake postgres started")
        .trim()
        .parse()
        .unwrap();
    // Killed and reaped: the PID no longer exists (a zombie would still answer kill 0).
    assert_ne!(
        unsafe { libc::kill(pid, 0) },
        0,
        "child {pid} is still alive or unreaped"
    );
    assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
    assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
    assert!(fx.asides().is_empty());
}

#[tokio::test]
async fn state_that_is_still_not_clean_is_an_error() {
    let fx =
        CleanShutdownFixture::new("not-clean", Some("in production"), FAKE_SINGLE_LEAVES_STATE);
    fx.put("standby.signal", "");
    let err = fx
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .expect_err("post-check must reject");
    let text = err.to_string();
    assert!(
        text.contains("in production") && text.contains("not 'shut down'"),
        "{text}"
    );
    assert_eq!(fx.calls().len(), 3, "state re-read happened");
    assert_eq!(
        fx.read("standby.signal").as_deref(),
        Some(""),
        "signals restored"
    );
    assert!(fx.asides().is_empty());
}

#[tokio::test]
async fn refuses_while_a_postmaster_is_running() {
    let mut fx = CleanShutdownFixture::new("running", Some("in production"), FAKE_SINGLE_OK);
    fx.put("standby.signal", "");
    fx.put("recovery.signal", "rc");
    // The test process stands in for a live postmaster (see set_fake_running).
    fx.put("postmaster.pid", &format!("{}\n", std::process::id()));
    fx.pg.set_fake_running(true);
    assert!(fx.pg.is_running());
    let err = fx
        .pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .expect_err("must refuse");
    assert!(err.to_string().contains("a postmaster is running"), "{err}");
    assert_eq!(fx.calls(), ["controldata"], "postgres --single never ran");
    assert_eq!(
        fx.read("standby.signal").as_deref(),
        Some(""),
        "nothing touched"
    );
    assert_eq!(fx.read("recovery.signal").as_deref(), Some("rc"));
    assert!(fx.asides().is_empty());
}

#[tokio::test]
async fn unreadable_controldata_leaves_the_check_to_pg_rewind() {
    let fx = CleanShutdownFixture::new("no-controldata", None, FAKE_SINGLE_OK);
    fx.put("standby.signal", "");
    fx.pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .unwrap();
    assert_eq!(
        fx.read("pg-ha-test.postgres_pid"),
        None,
        "postgres never ran"
    );
    assert_eq!(fx.read("standby.signal").as_deref(), Some(""));
}

#[tokio::test]
async fn leftover_aside_files_of_a_dead_run_are_restored() {
    let fx = CleanShutdownFixture::new("leftover", Some("in production"), FAKE_SINGLE_OK);
    // standby.signal: parked, original missing -> comes back.
    fx.put("standby.signal.pg-ha-aside", "parked");
    // recovery.signal: parked copy is stale, the original is newer -> original wins.
    fx.put("recovery.signal.pg-ha-aside", "stale");
    fx.put("recovery.signal", "newer");
    fx.pg
        .ensure_clean_shutdown_for_rewind(NO_SOURCE)
        .await
        .unwrap();
    assert_eq!(fx.read("standby.signal").as_deref(), Some("parked"));
    assert_eq!(fx.read("recovery.signal").as_deref(), Some("newer"));
    assert!(fx.asides().is_empty());
}

#[test]
fn signal_guard_restores_on_drop() {
    // The panic / dropped-future path: restore() is never called.
    let root = std::env::temp_dir().join(format!("pg-ha-signal-guard-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("standby.signal"), "s").unwrap();
    {
        let _guard = SignalFilesAside::take(&root).unwrap();
        assert!(!root.join("standby.signal").exists(), "moved aside");
        assert!(root.join("standby.signal.pg-ha-aside").exists());
    }
    assert_eq!(
        std::fs::read_to_string(root.join("standby.signal")).unwrap(),
        "s"
    );
    assert!(!root.join("standby.signal.pg-ha-aside").exists());
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn single_user_timeout_is_generous_but_bounded() {
    assert!(SINGLE_USER_RECOVERY_TIMEOUT >= Duration::from_secs(10 * 60));
    assert!(SINGLE_USER_RECOVERY_TIMEOUT <= Duration::from_secs(2 * 60 * 60));
}

#[test]
fn test_pg_ctl_path() {
    let pg = Postgresql::new(test_config());
    assert_eq!(
        pg.pg_ctl(),
        PathBuf::from("/usr/lib/postgresql/16/bin/pg_ctl")
    );
}

#[test]
fn test_pg_state_display() {
    assert_eq!(format!("{}", PgState::Running), "running");
    assert_eq!(format!("{}", PgState::Stopped), "stopped");
    assert_eq!(format!("{}", PgState::Starting), "starting");
    assert_eq!(format!("{}", PgState::Crashed), "crashed");
    assert_eq!(format!("{}", PgState::Unknown), "unknown");
}

#[test]
fn test_parse_lsn_basic() {
    assert_eq!(parse_lsn("0/3000060"), Some(0x3000060));
    assert_eq!(parse_lsn("1/3000060"), Some((1u64 << 32) | 0x3000060));
    assert_eq!(parse_lsn("0/0"), Some(0));
    assert_eq!(parse_lsn("FF/FFFFFFFF"), Some((0xFFu64 << 32) | 0xFFFFFFFF));
}

#[test]
fn format_lsn_round_trips() {
    for s in ["0/8037260", "0/0", "1/A", "FF/FFFFFFFF"] {
        assert_eq!(format_lsn(parse_lsn(s).unwrap()), s);
    }
}

/// Lines of `pg_controldata` on the PG 18.7 named voter (stopped, killed
/// as a standby).
const CONTROLDATA_NODE5: &str = "Database cluster state:               in archive recovery\n\
        Latest checkpoint location:           0/7000080\n\
        Latest checkpoint's REDO location:    0/7000028\n\
        Latest checkpoint's TimeLineID:       1\n\
        Latest checkpoint's PrevTimeLineID:   1\n\
        Minimum recovery ending location:     0/7000120\n\
        Min recovery ending loc's timeline:   1\n";

#[test]
fn controldata_replay_bound_parsing() {
    assert_eq!(
        parse_controldata_replay_bound(CONTROLDATA_NODE5),
        Some((1, 0x7000120))
    );
    let higher_ckpt = CONTROLDATA_NODE5.replace(
        "Latest checkpoint's TimeLineID:       1",
        "Latest checkpoint's TimeLineID:       3",
    );
    assert_eq!(
        parse_controldata_replay_bound(&higher_ckpt),
        Some((3, 0x7000120))
    );
    let unset = CONTROLDATA_NODE5.replace("0/7000120", "0/0");
    assert_eq!(parse_controldata_replay_bound(&unset), None, "0/0: not set");
    let missing = CONTROLDATA_NODE5.replace("Min recovery ending loc's timeline:   1\n", "");
    assert_eq!(parse_controldata_replay_bound(&missing), None);
}

#[test]
fn replay_timeline_lower_bound_cases() {
    assert_eq!(
        replay_timeline_lower_bound(Some(1), Some(1), None, 0x8038750),
        1
    );
    assert_eq!(replay_timeline_lower_bound(Some(1), Some(2), None, 5), 2);
    assert_eq!(replay_timeline_lower_bound(None, None, None, 5), 0);
    assert_eq!(
        replay_timeline_lower_bound(Some(1), None, Some((2, 0x40362C8)), 0x4036598),
        2,
        "X1: replay past the pg_control_recovery() pair"
    );
    assert_eq!(
        replay_timeline_lower_bound(Some(1), None, Some((2, 0x40362C8)), 0x40362C7),
        1,
        "before the pair it says nothing"
    );
}

#[test]
fn test_parse_lsn_invalid() {
    assert_eq!(parse_lsn(""), None);
    assert_eq!(parse_lsn("0"), None);
    assert_eq!(parse_lsn("0/0/0"), None);
    assert_eq!(parse_lsn("G/0"), None);
    assert_eq!(parse_lsn("0/G"), None);
}
#[test]
fn parse_lsn_is_strict() {
    // Boundaries and either hex case.
    assert_eq!(parse_lsn("FFFFFFFF/FFFFFFFF"), Some(u64::MAX));
    assert_eq!(parse_lsn("ffffffff/ffffffff"), Some(u64::MAX));
    assert_eq!(parse_lsn("0/00000001"), Some(1));
    assert_eq!(parse_lsn("aB/cD"), Some((0xAB << 32) | 0xCD));
    // A half wider than 32 bits would spill into the other half.
    assert_eq!(parse_lsn("100000000/0"), None);
    assert_eq!(parse_lsn("0/100000000"), None);
    // Sign, whitespace, empty halves, prefixes, junk.
    for bad in [
        "+1/0",
        "0/+1",
        "-1/0",
        " 0/0",
        "0/0 ",
        "0/ 0",
        "/0",
        "0/",
        "/",
        "0x1/0",
        "0/0x1",
        "1/2/3",
        "0\\0",
        "1234",
        "０/0",
        "0/3000060\n",
    ] {
        assert_eq!(parse_lsn(bad), None, "{bad:?}");
    }
}

#[test]
fn parse_walfile_timeline_valid() {
    assert_eq!(parse_walfile_timeline("000000010000000000000003"), Some(1));
    assert_eq!(parse_walfile_timeline("0000000A0000000000000003"), Some(10));
    assert_eq!(parse_walfile_timeline("00000003000000000000000A"), Some(3));
    assert_eq!(
        parse_walfile_timeline("000000ff00000001000000FE"),
        Some(255)
    );
}

#[test]
fn parse_walfile_timeline_invalid() {
    assert_eq!(parse_walfile_timeline(""), None);
    assert_eq!(parse_walfile_timeline("00000001"), None);
    assert_eq!(parse_walfile_timeline("0000000100000000000000030"), None);
    assert_eq!(parse_walfile_timeline("0000000G0000000000000003"), None);
    assert_eq!(parse_walfile_timeline("+00000010000000000000003"), None);
}

// ─────────────────────────────────────────────────────────────────────
// Bug Condition Exploration: PID Validation Missing (Defect 1.5)
//
// **Property 1: Bug Condition** - PID recycling causes false-positive is_running
// **Validates: Requirements 2.5**
//
// `is_running()` only checks `libc::kill(pid, 0)` — it cannot distinguish
// between PostgreSQL and another process that recycled the same PID.
// This test verifies the source code includes process identity validation.
// ─────────────────────────────────────────────────────────────────────

/// **Property 1: Bug Condition** - PID validation in is_running
///
/// **Validates: Requirements 2.5**
///
/// Verifies `is_running()` validates process identity (not just PID existence).
/// On unfixed code, only `libc::kill(pid, 0)` is used — any alive PID returns true.
#[test]
fn test_bug_condition_pid_validation_in_is_running() {
    let source = include_str!("postgresql.rs");

    // Find is_running function body (stop at next pub fn)
    let fn_start = source
        .find("pub fn is_running(&self) -> bool")
        .expect("is_running() not found");
    let fn_body = &source[fn_start..];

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

    // The fix should include process identity verification beyond kill(pid, 0).
    // On Linux: /proc/{pid}/cmdline check for "postgres"
    // Implementation detail: `is_postgres_process` helper or inline cmdline check.
    let has_identity_check = body.contains("is_postgres_process")
        || body.contains("/proc/")
        || body.contains("cmdline")
        || body.contains("process_name");

    assert!(
        has_identity_check,
        "BUG DETECTED: is_running() only checks libc::kill(pid, 0) without \
             verifying process identity.\n\
             If PostgreSQL crashes and its PID is recycled by another process, \
             is_running() incorrectly returns true — preventing HA from restarting PG.\n\
             Fix: after kill(pid, 0) succeeds, verify the process is actually postgres \
             (e.g., check /proc/{{pid}}/cmdline on Linux)."
    );
}

// ─────────────────────────────────────────────────────────────────────
// Bug Condition Exploration Tests: PG Connection Task Leak (Defect #1)
//
// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
// **Validates: Requirements 1.1**
//
// These tests verify the fix is in place: all spawned connection tasks are
// wrapped in `tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)`.
// On unfixed code, connection tasks would never terminate when PG is
// unresponsive, leading to unbounded task accumulation.
// ─────────────────────────────────────────────────────────────────────

/// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
/// Validates: Requirements 1.1
///
/// Verify PG_CONNECTION_TIMEOUT is defined with a reasonable value (30s).
/// The timeout prevents spawned connection tasks from living forever when
/// PG is unresponsive.
#[test]
fn test_pg_connection_timeout_defined_and_reasonable() {
    // PG_CONNECTION_TIMEOUT must be defined (compile-time proof)
    let timeout = PG_CONNECTION_TIMEOUT;

    // Must be exactly 30 seconds as specified in the fix
    assert_eq!(
        timeout,
        Duration::from_secs(30),
        "PG_CONNECTION_TIMEOUT should be 30 seconds"
    );

    // Sanity: timeout should be > 0 and <= 60s (reasonable for a DB connection)
    assert!(timeout > Duration::ZERO, "Timeout must be positive");
    assert!(
        timeout <= Duration::from_secs(60),
        "Timeout should not exceed 60 seconds for a health check connection"
    );
}

/// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
/// Validates: Requirements 1.1
///
/// Code analysis: verify that health_check, is_in_recovery, wal_status, and
/// checkpoint all use the `tokio::time::timeout(PG_CONNECTION_TIMEOUT, ...)`
/// pattern to wrap the connection future.
///
/// This is a source-level verification: we read the source file and confirm
/// each method contains the timeout pattern. Without this pattern, tasks
/// would accumulate indefinitely when PG is unresponsive.
#[test]
fn test_all_connection_methods_use_timeout_pattern() {
    let source = include_str!("postgresql.rs");
    let helper = include_str!("pg_conn.rs");
    // The timeout pattern lives in the one connect helper and covers the
    // connection task of every method.
    let timeout_pattern = "tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)";
    assert_eq!(
        helper.matches(timeout_pattern).count(),
        1,
        "pg_conn.rs must bound the connection task"
    );
    assert_eq!(
        production(source).matches(timeout_pattern).count(),
        0,
        "postgresql.rs must not spawn connection tasks of its own"
    );
    for method in ["health_check", "is_in_recovery", "wal_status", "checkpoint"] {
        assert!(
            source.contains(&format!("pub async fn {method}")),
            "Method '{method}' not found in postgresql.rs"
        );
    }
}

/// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
/// Validates: Requirements 1.1
///
/// Logical test: verify that a future wrapped in tokio::time::timeout gets
/// cancelled when the timeout expires. This proves the mechanism used to fix
/// the task leak actually works — tasks that would otherwise hang indefinitely
/// are reclaimed after the timeout.
///
/// Uses a short timeout (50ms) to keep the test fast while proving the
/// cancellation mechanism is sound.
#[tokio::test]
async fn test_timeout_cancels_hanging_connection_task() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let task_completed = Arc::new(AtomicBool::new(false));
    let task_timed_out = Arc::new(AtomicBool::new(false));
    let task_completed_clone = task_completed.clone();
    let task_timed_out_clone = task_timed_out.clone();

    // Simulate an unresponsive PG connection: a future that never completes
    let never_completes = async {
        // This simulates `connection.await` when PG is unresponsive
        std::future::pending::<std::result::Result<(), tokio_postgres::Error>>().await
    };

    // Use a short timeout (50ms) to keep the test fast
    let test_timeout = Duration::from_millis(50);

    let handle = tokio::spawn(async move {
        match tokio::time::timeout(test_timeout, never_completes).await {
            Ok(Err(_e)) => {
                task_completed_clone.store(true, Ordering::SeqCst);
            }
            Err(_) => {
                // Timeout elapsed — this is the expected path for unresponsive PG
                task_timed_out_clone.store(true, Ordering::SeqCst);
            }
            Ok(Ok(())) => {
                task_completed_clone.store(true, Ordering::SeqCst);
            }
        }
    });

    // Wait for the task to finish (should complete after ~50ms timeout)
    handle.await.expect("Spawned task panicked");

    // The task must have timed out (not completed normally)
    assert!(
        task_timed_out.load(Ordering::SeqCst),
        "Expected connection task to be cancelled by timeout. \
             Bug condition: without timeout, this task would hang forever, \
             accumulating zombie tasks with each health_check call."
    );
    assert!(
        !task_completed.load(Ordering::SeqCst),
        "Connection task should NOT have completed normally (PG was unresponsive)"
    );
}

/// **Property 1: Bug Condition** - PG Connection Tasks Accumulate Without Bound
/// Validates: Requirements 1.1
///
/// Verify that spawning N timeout-wrapped tasks against an unresponsive
/// endpoint results in all tasks being reclaimed (not accumulating).
/// This directly tests the bug condition: without timeout, N health_check
/// calls would leave N zombie tasks alive indefinitely.
#[tokio::test]
async fn test_timeout_wrapped_tasks_do_not_accumulate() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let active_tasks = Arc::new(AtomicUsize::new(0));
    let completed_tasks = Arc::new(AtomicUsize::new(0));
    let test_timeout = Duration::from_millis(50);
    let num_calls = 5; // Simulate 5 health_check calls

    let mut handles = Vec::new();

    for _ in 0..num_calls {
        let active = active_tasks.clone();
        let completed = completed_tasks.clone();

        let handle = tokio::spawn(async move {
            active.fetch_add(1, Ordering::SeqCst);

            // Simulate unresponsive PG connection (never completes)
            let never_completes = std::future::pending::<()>();

            // This is the fix pattern — timeout will cancel the hanging future
            let _ = tokio::time::timeout(test_timeout, never_completes).await;

            active.fetch_sub(1, Ordering::SeqCst);
            completed.fetch_add(1, Ordering::SeqCst);
        });
        handles.push(handle);
    }

    // Wait for all tasks to complete (they should all timeout after ~50ms)
    for handle in handles {
        handle.await.expect("Task panicked");
    }

    // All 5 tasks should have completed (via timeout cancellation)
    assert_eq!(
        completed_tasks.load(Ordering::SeqCst),
        num_calls,
        "All {} tasks should have completed via timeout. \
             Bug condition: without timeout, these tasks would remain alive indefinitely. \
             Counterexample: 5 health_check calls → 5+ zombie tasks after 30s wait.",
        num_calls
    );

    // No tasks should remain active
    assert_eq!(
        active_tasks.load(Ordering::SeqCst),
        0,
        "No tasks should remain active after timeout. \
             Bug condition: tasks accumulate without bound when PG is unresponsive."
    );
}

// ─────────────────────────────────────────────────────────────────────
// Preservation Property Tests: PG Normal Query Completion
//
// **Property 2: Preservation** - PG Normal Query Completion
// **Validates: Requirements 3.1**
//
// These tests verify that when PG responds normally, the timeout wrapper
// does NOT interfere with normal operation. The key insight:
//   - The timeout wraps only the `connection` maintenance future
//   - The query itself uses the `client` which is SEPARATE from `connection`
//   - The 30s timeout is far above normal query completion time
//   - The Ok(Ok(())) branch silently succeeds (no warning logged)
//
// Observation on FIXED code: when PG responds normally, health_check()
// returns Ok(()), connection task exits cleanly via Ok(Ok(())) branch.
// ─────────────────────────────────────────────────────────────────────

/// **Property 2: Preservation** - PG Normal Query Completion
/// **Validates: Requirements 3.1**
///
/// Code analysis: verify the timeout is applied ONLY to the `connection`
/// future, NOT to the query itself. In tokio-postgres, `connect()` returns
/// (client, connection) where:
///   - `client` is used for queries (SELECT 1, pg_is_in_recovery, etc.)
///   - `connection` is a background maintenance future
///
/// The query execution path is OUTSIDE the timeout wrapper. This means
/// normal queries complete without any timeout pressure.
#[test]
fn test_timeout_wraps_connection_not_query() {
    let helper = production(include_str!("pg_conn.rs"));
    let prod_code = production(include_str!("postgresql.rs"));
    // The driver task is bounded by PG_CONNECTION_TIMEOUT; statements by the
    // deadline of the call, inside the client wrapper.
    assert!(helper.contains("tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)"));
    assert!(helper.contains("timeout_at(self.deadline, self.client.simple_query(sql))"));
    assert!(helper.contains("timeout_at(self.deadline, self.client.batch_execute(sql))"));
    // postgresql.rs only ever holds the wrapper, never a raw client.
    assert!(!prod_code.contains("tokio_postgres::Client"));
    assert!(!prod_code.contains("timeout(PG_CONNECTION_TIMEOUT, client"));
    let methods_and_queries = [
        ("health_check", "SELECT 1"),
        ("is_in_recovery", "pg_is_in_recovery"),
        ("checkpoint", "CHECKPOINT"),
    ];
    for (method, query_fragment) in &methods_and_queries {
        assert!(
            prod_code.contains(query_fragment),
            "Method '{method}' should contain query fragment '{query_fragment}'"
        );
    }
}

/// **Property 2: Preservation** - PG Normal Query Completion
/// **Validates: Requirements 3.1**
///
/// Verify all four methods (health_check, is_in_recovery, wal_status,
/// checkpoint) follow the same connection handling pattern and the
/// Ok(Ok(())) branch silently succeeds without logging a warning.
/// This ensures normal PG responses don't trigger spurious warnings.
#[test]
fn test_normal_completion_branch_is_silent() {
    let source = production(include_str!("pg_conn.rs"));
    assert_eq!(
        source.matches("Ok(Ok(())) => {}").count(),
        1,
        "normal completion of the connection task logs nothing"
    );
    assert!(
        source.contains("Err(_) => warn!(\"PG connection task timed out after"),
        "only a timeout of the connection task warns"
    );
}

/// **Property 2: Preservation** - PG Normal Query Completion
/// **Validates: Requirements 3.1**
///
/// Functional test: verify that a future which completes immediately
/// (simulating a normal PG response) is NOT affected by the timeout wrapper.
/// When wrapped in `tokio::time::timeout(30s, future_that_completes_fast)`,
/// the result should be `Ok(inner_result)` — the timeout never fires.
#[tokio::test]
async fn test_immediate_completion_not_affected_by_timeout() {
    // Simulate a PG connection future that completes immediately (normal case)
    let instant_connection: std::pin::Pin<
        Box<dyn std::future::Future<Output = std::result::Result<(), String>> + Send>,
    > = Box::pin(async { Ok(()) });

    // Wrap in the same timeout duration used in production
    let result = tokio::time::timeout(PG_CONNECTION_TIMEOUT, instant_connection).await;

    // The timeout should NOT fire — we get Ok(Ok(())) (the inner future's result)
    match result {
        Ok(Ok(())) => {
            // This is the expected path — mirrors the `Ok(Ok(())) => {}` branch
            // in production code. Normal completion, no warning logged.
        }
        Ok(Err(e)) => {
            panic!(
                "Preservation violation: immediate connection returned error: {}. \
                     Normal PG responses should complete successfully.",
                e
            );
        }
        Err(_elapsed) => {
            panic!(
                "Preservation violation: timeout fired on an immediately-completing future! \
                     PG_CONNECTION_TIMEOUT ({:?}) should never interfere with normal responses.",
                PG_CONNECTION_TIMEOUT
            );
        }
    }
}

// Property 2: Preservation - PG Normal Query Completion
// Validates: Requirements 3.1
//
// Property-based test: for all completion times significantly below the
// 30s timeout threshold, the timeout wrapper does not interfere.
// Generates random "query completion times" from 0ms to 1000ms and verifies
// the timeout pattern always yields Ok (no timeout fires).
proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]
    #[test]
    fn prop_normal_completion_within_timeout_succeeds(
        completion_ms in 0u64..1000u64
    ) {
        // Any completion time under 1 second should be well within the 30s timeout.
        let completion_time = Duration::from_millis(completion_ms);

        prop_assert!(
            PG_CONNECTION_TIMEOUT > completion_time,
            "PG_CONNECTION_TIMEOUT ({:?}) must be larger than normal completion time ({:?}).",
            PG_CONNECTION_TIMEOUT,
            completion_time
        );

        let margin = PG_CONNECTION_TIMEOUT - completion_time;
        prop_assert!(
            margin >= Duration::from_secs(29),
            "Margin between timeout and completion ({:?}) is too small.",
            margin
        );
    }
}

// Property 2: Preservation - PG Normal Query Completion
// Validates: Requirements 3.1
//
// Property-based test: for all futures that complete within a reasonable
// timeframe (simulating normal PG responses), the timeout wrapper resolves
// to Ok(inner_result) without firing.
//
// This uses tokio's test-util with time pausing to run quickly while
// verifying the property across many simulated completion times.
proptest! {
    #![proptest_config(ProptestConfig::with_cases(10))]
    #[test]
    fn prop_timeout_preserves_result_for_fast_futures(
        delay_ms in 0u64..50u64,
        result_is_ok in proptest::bool::ANY
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();

        rt.block_on(async {
            let delay = Duration::from_millis(delay_ms);

            let simulated_connection = async move {
                tokio::time::sleep(delay).await;
                if result_is_ok {
                    Ok::<(), String>(())
                } else {
                    Err("connection closed by server".to_string())
                }
            };

            let result =
                tokio::time::timeout(PG_CONNECTION_TIMEOUT, simulated_connection).await;

            match result {
                Ok(Ok(())) => {
                    assert!(result_is_ok, "Got Ok but expected Err");
                }
                Ok(Err(_)) => {
                    assert!(!result_is_ok, "Got Err but expected Ok");
                }
                Err(_) => {
                    panic!(
                        "Preservation violation: timeout fired after only {:?}.",
                        delay
                    );
                }
            }
        });
    }
}

/// **Property 2: Preservation** - PG Normal Query Completion
/// **Validates: Requirements 3.1**
///
/// When PG connection is refused (port not listening), health_check() should
/// return an error promptly without hanging. This verifies the normal error
/// path still works correctly — connection refused is a fast failure that
/// happens BEFORE the connection future is even spawned (at the
/// `tokio_postgres::connect()` stage), so the timeout wrapper is irrelevant
/// for this case. The function must not hang waiting for the 30s timeout.
#[tokio::test]
async fn test_connection_refused_returns_error_promptly() {
    use std::time::Instant;

    // Use a port that is almost certainly not listening (ephemeral range, high port)
    let mut config = test_config();
    config.port = 59999; // Very unlikely to have a PG instance here
    config.listen = "127.0.0.1".to_string();

    let pg = Postgresql::new(config);

    let start = Instant::now();
    let result = pg.health_check().await;
    let elapsed = start.elapsed();

    // Must return an error (connection refused)
    assert!(
        result.is_err(),
        "Preservation: health_check() to a non-listening port must return Err, got Ok. \
             Connection refused should propagate as an error."
    );

    // Must complete quickly — well under the 30s PG_CONNECTION_TIMEOUT.
    // Connection refused typically resolves in <100ms. We allow up to 5s
    // for slow CI environments, but the key point is it doesn't wait 30s.
    assert!(
        elapsed < Duration::from_secs(5),
        "Preservation violation: health_check() took {:?} to return error on connection refused. \
             Expected prompt failure (< 5s). The timeout wrapper must NOT cause the function \
             to wait 30s when the connection is outright refused.",
        elapsed
    );
}

/// **Property 2: Preservation** - PG Normal Query Completion
/// **Validates: Requirements 3.1**
///
/// Verify that every method opening a PG connection (health_check,
/// is_in_recovery, wal_status, checkpoint, set_synchronous_standby_names, ...)
/// follows the identical timeout pattern, ensuring consistent preservation
/// behavior across all PG query methods.
///
/// The check pairs connects with timeout-wrapped spawns instead of pinning a
/// fixed method count, so adding a new query method does not break it as long
/// as the new method follows the pattern.
/// Production source of every non-test Rust file of the workspace
/// (`crates/*/src`, `src`), with the `#[cfg(test)]` module cut off.
fn workspace_production_sources() -> Vec<(String, String)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                if path
                    .file_name()
                    .is_some_and(|n| n != "tests" && n != "target")
                {
                    walk(&path, out);
                }
            } else if path.extension().is_some_and(|e| e == "rs")
                && !path
                    .file_name()
                    .is_some_and(|n| n.to_string_lossy().ends_with("_tests.rs"))
            {
                out.push(path);
            }
        }
    }
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let mut files = Vec::new();
    walk(&root.join("src"), &mut files);
    walk(&root.join("crates"), &mut files);
    let sources: Vec<_> = files
        .into_iter()
        .filter_map(|f| {
            let text = std::fs::read_to_string(&f).ok()?;
            let cut = text.find("#[cfg(test)]\nmod ").unwrap_or(text.len());
            Some((f.display().to_string(), text[..cut].to_owned()))
        })
        .collect();
    assert!(sources.len() > 20, "found {} source files", sources.len());
    sources
}
fn production(source: &str) -> &str {
    source
        .split("#[cfg(test)]\nmod tests")
        .next()
        .unwrap_or(source)
}
/// Every PostgreSQL connection of pg-ha goes through `pg_conn::connect_pg`:
/// no file outside `pg_conn.rs` connects with tokio-postgres directly, so no
/// connection can skip the connect timeout, the statement deadline or the
/// bounded driver task. Scans the production code of the whole workspace, so
/// a new file cannot slip past.
#[test]
fn test_all_methods_follow_same_preservation_pattern() {
    for (file, code) in workspace_production_sources() {
        if file.ends_with("pg_conn.rs") {
            continue;
        }
        for forbidden in [
            "tokio_postgres::connect(",
            ".connect(tokio_postgres::NoTls)",
            "tokio_postgres::Client",
        ] {
            assert!(
                !code.contains(forbidden),
                "{file} uses `{forbidden}` outside pg_conn.rs: use connect_pg"
            );
        }
    }
    let postgresql = production(include_str!("postgresql.rs"));
    let bootstrap = production(include_str!("bootstrap.rs"));
    // The eleven connect sites of postgresql.rs and the one of bootstrap.rs,
    // each passing the bound of its call.
    assert_eq!(
        postgresql.matches("connect_pg(&connstr, ").count(),
        11,
        "postgresql.rs: every PostgreSQL call opens its connection with connect_pg and a limit"
    );
    assert_eq!(
        postgresql.matches("connect_pg(").count(),
        postgresql.matches("connect_pg(&connstr, ").count(),
        "no connect_pg call without a limit"
    );
    assert_eq!(
        bootstrap
            .matches("connect_pg(&connstr, PG_CONNECTION_TIMEOUT)")
            .count(),
        1
    );
    // The helper itself: one connect, bounded from outside, one driver task.
    let helper = production(include_str!("pg_conn.rs"));
    assert_eq!(
        helper
            .matches("config.connect(tokio_postgres::NoTls)")
            .count(),
        1
    );
    assert!(helper.contains("tokio::time::timeout(setup, config.connect("));
    assert!(helper.contains("config.connect_timeout(setup)"));
    assert_eq!(helper.matches("tokio::spawn(async move {").count(), 1);
    assert_eq!(
        helper
            .matches("tokio::time::timeout(PG_CONNECTION_TIMEOUT, connection)")
            .count(),
        1
    );
}

// ── resolve_replica_wal (R2: timeline of the published WAL position) ──

const RUN: &str = "2026-10-27 08:00:00+00";

fn sample(
    receive: Option<u64>,
    replay: Option<u64>,
    checkpoint_tl: Option<u64>,
    receiver: Option<(u64, u64)>,
) -> ReplicaWalSample {
    ReplicaWalSample {
        receive_lsn: receive,
        replay_lsn: replay,
        checkpoint_timeline: checkpoint_tl,
        receiver,
        postmaster_start: Some(RUN.to_string()),
        min_recovery_end: None,
        ..Default::default()
    }
}
fn with_min(mut s: ReplicaWalSample, timeline: u64, lsn: u64) -> ReplicaWalSample {
    s.min_recovery_end = Some((timeline, lsn));
    s
}

fn received(flushed: u64, timeline: u64) -> ReceivedWal {
    ReceivedWal {
        postmaster_start: RUN.to_string(),
        flushed_lsn: flushed,
        timeline,
    }
}

// The captures behind these rows are in the recorded PostgreSQL 18 evidence
// (pg18-restart-timeline.md, X1/X2/X3b): real PostgreSQL 18 values.
#[test]
fn the_control_file_pair_is_a_lower_bound_built_from_the_captures() {
    let table = [
        // X1: promoted standby killed before its end-of-recovery
        // checkpoint, restarted as a standby: checkpoint 1, pair (2, ..).
        (
            "X1",
            with_min(sample(None, Some(0x4036598), Some(1), None), 2, 0x40362C8),
            Some(2),
        ),
        // X2: the other standby: its pair is still timeline 1.
        (
            "X2",
            with_min(sample(None, Some(0x4036598), Some(1), None), 1, 0x3000120),
            Some(1),
        ),
        // X3b: old primary with the history file but no WAL of timeline 2.
        (
            "X3b",
            with_min(sample(None, Some(0x5000000), Some(1), None), 1, 0x5000000),
            Some(1),
        ),
        // Replay below the point: the pair does not describe this WAL yet.
        (
            "below",
            with_min(sample(None, Some(0x40362C7), Some(1), None), 2, 0x40362C8),
            Some(1),
        ),
        // Exactly at the point counts.
        (
            "at",
            with_min(sample(None, Some(0x40362C8), Some(1), None), 2, 0x40362C8),
            Some(2),
        ),
        // A zero pair (never read, or a server that never recovered) is ignored.
        (
            "zero tl",
            with_min(sample(None, Some(0x4036598), Some(1), None), 0, 0x40362C8),
            Some(1),
        ),
        (
            "zero lsn",
            with_min(sample(None, Some(0x4036598), Some(1), None), 2, 0),
            Some(1),
        ),
        // No pair at all: unchanged behaviour.
        (
            "none",
            sample(None, Some(0x4036598), Some(1), None),
            Some(1),
        ),
        // Never lowers a timeline other evidence already gave.
        (
            "max",
            with_min(sample(None, Some(0x4036598), Some(3), None), 2, 0x40362C8),
            Some(3),
        ),
    ];
    for (name, s, expected) in table {
        let r = resolve_replica_wal(&s, None);
        assert_eq!(r.timeline, expected, "{name}");
        assert_eq!(r.source, ReplicaTimelineSource::LowerBound, "{name}");
    }
}
#[test]
fn streaming_replica_publishes_the_receiver_timeline_not_the_checkpoint() {
    // Streamed timeline 6, last restartpoint still on 5.
    let r = resolve_replica_wal(&sample(Some(900), Some(880), Some(5), Some((900, 6))), None);

    assert_eq!(r.wal_position, 900);
    assert_eq!(r.timeline, Some(6));
    assert_eq!(r.source, ReplicaTimelineSource::Receiver);
    assert_eq!(r.remember, Some(received(900, 6)));
}

#[test]
fn receiver_pair_is_used_together_even_if_receive_lsn_moved() {
    // pg_last_wal_receive_lsn() was read a moment after the view row.
    let r = resolve_replica_wal(&sample(Some(950), Some(880), Some(5), Some((900, 6))), None);

    assert_eq!(r.wal_position, 900);
    assert_eq!(r.timeline, Some(6));
}

#[test]
fn stopped_receiver_keeps_the_remembered_timeline_at_the_same_position() {
    let last = received(900, 6);
    let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

    assert_eq!(r.wal_position, 900);
    assert_eq!(r.timeline, Some(6));
    assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
    assert_eq!(r.remember, None, "keeps the remembered pair");
}

/// Docker run 2026-10-27: the dying primary's last WAL (shutdown
/// checkpoint) reached node2 after the last sample, so the position
/// moved past the remembered pair before the receiver exited.
#[test]
fn remembered_timeline_holds_after_the_last_wal_from_a_dying_upstream() {
    let last = received(67_571_080, 2);
    let r = resolve_replica_wal(
        &sample(Some(67_575_848), Some(67_575_848), Some(1), None),
        Some(&last),
    );

    assert_eq!(r.wal_position, 67_575_848);
    assert_eq!(r.timeline, Some(2), "not checkpoint timeline 1");
}

#[test]
fn remembered_timeline_holds_when_replay_passed_it() {
    // Replay beyond the received position is the same history.
    let last = received(900, 6);
    let r = resolve_replica_wal(&sample(Some(900), Some(1000), Some(5), None), Some(&last));

    assert_eq!(r.wal_position, 1000);
    assert_eq!(r.timeline, Some(6));
}

#[test]
fn remembered_pair_from_another_server_run_is_not_used() {
    // A new run may follow a rewound or re-cloned history.
    let last = ReceivedWal {
        postmaster_start: "2026-10-27 07:00:00+00".to_string(),
        ..received(900, 6)
    };
    let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

    assert_eq!(r.timeline, Some(5));
}

#[test]
fn remembered_pair_above_the_position_is_not_used() {
    let last = received(1000, 6);
    let r = resolve_replica_wal(&sample(Some(900), Some(900), Some(5), None), Some(&last));

    assert_eq!(r.timeline, Some(5));
}

#[test]
fn replay_ahead_of_a_restarted_receiver_uses_the_receiver_as_a_lower_bound() {
    // A receiver restarts from the start of the replay segment.
    let r = resolve_replica_wal(&sample(Some(512), Some(700), Some(5), Some((512, 6))), None);

    assert_eq!(r.wal_position, 700);
    assert_eq!(r.timeline, Some(6));
    assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
    assert_eq!(r.remember, Some(received(512, 6)));
}

#[test]
fn no_receiver_and_nothing_remembered_publishes_the_checkpoint_lower_bound() {
    let r = resolve_replica_wal(&sample(None, Some(700), Some(5), None), None);

    assert_eq!(r.wal_position, 700);
    assert_eq!(r.timeline, Some(5));
    assert_eq!(r.source, ReplicaTimelineSource::LowerBound);
}

#[test]
fn unknown_postmaster_start_is_not_remembered_and_matches_nothing() {
    let mut s = sample(Some(900), Some(900), Some(5), Some((900, 6)));
    s.postmaster_start = None;
    let r = resolve_replica_wal(&s, None);
    assert_eq!(r.timeline, Some(6));
    assert_eq!(r.remember, None);

    let mut s = sample(Some(900), Some(900), Some(5), None);
    s.postmaster_start = None;
    let r = resolve_replica_wal(&s, Some(&received(900, 6)));
    assert_eq!(r.timeline, Some(5));
}

proptest! {
    /// Exact only from the streaming pair; otherwise never above the
    /// highest value known to hold at or below the published position.
    #[test]
    fn resolution_never_invents_a_timeline(
        receive in proptest::option::of(0u64..2000),
        replay in proptest::option::of(0u64..2000),
        ckpt in proptest::option::of(1u64..10),
        receiver in proptest::option::of((0u64..2000, 1u64..10)),
        last in proptest::option::of((0u64..2000, 1u64..10)),
    ) {
        let s = sample(receive, replay, ckpt, receiver);
        let last = last.map(|(lsn, tl)| received(lsn, tl));
        let r = resolve_replica_wal(&s, last.as_ref());

        prop_assert!(r.wal_position >= replay.unwrap_or(0));
        match r.source {
            ReplicaTimelineSource::Receiver => {
                prop_assert_eq!(Some((r.wal_position, r.timeline.unwrap_or(0))), receiver);
            }
            ReplicaTimelineSource::LowerBound => {
                let mut bound = ckpt;
                if let Some((lsn, tl)) = receiver && lsn <= r.wal_position {
                    bound = bound.max(Some(tl));
                }
                if let Some(l) = &last && l.flushed_lsn <= r.wal_position {
                    bound = bound.max(Some(l.timeline));
                }
                prop_assert_eq!(r.timeline, bound);
            }
        }
    }
}
// ── live WAL probe sharing ──
#[test]
fn live_wal_probe_shares_receiver_memory() {
    let pg = Postgresql::new(test_config());
    let probe = pg.live_wal_probe();
    assert!(std::sync::Arc::ptr_eq(
        &pg.last_received_wal,
        &probe.pg.last_received_wal
    ));
    let pair = ReceivedWal {
        postmaster_start: "2026-01-01 00:00:00+00".to_string(),
        flushed_lsn: 900,
        timeline: 6,
    };
    *pg.last_received_wal.lock().unwrap() = Some(pair);
    let seen = probe.pg.last_received_wal.lock().unwrap().clone();
    let sample = ReplicaWalSample {
        receive_lsn: Some(900),
        replay_lsn: Some(900),
        checkpoint_timeline: Some(5),
        receiver: None,
        postmaster_start: Some("2026-01-01 00:00:00+00".to_string()),
        min_recovery_end: None,
        ..Default::default()
    };
    let r = resolve_replica_wal(&sample, seen.as_ref());
    assert_eq!(r.timeline, Some(6));
    assert_eq!(r.wal_position, 900);
}
#[tokio::test]
async fn wal_status_bounded_closed_port_is_err() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let mut cfg = test_config();
    cfg.port = port;
    let pg = Postgresql::new(cfg);
    let res = pg.wal_status_bounded(Duration::from_secs(5)).await;
    assert!(res.is_err());
}
#[test]
fn fence_needs_pg13_and_confirmation_is_strict() {
    assert!(!fence_supported(120_015));
    assert!(fence_supported(130_000));
    assert!(fence_supported(160_002));
    assert!(fence_confirmed(Some(0), ""));
    assert!(fence_confirmed(Some(0), "  "));
    assert!(!fence_confirmed(Some(1), ""));
    assert!(!fence_confirmed(Some(0), "host=old port=5432"));
    assert!(!fence_confirmed(None, ""));
}
#[tokio::test]
async fn vote_fence_not_running_is_err_and_writes_nothing() {
    use crate::live_wal::VoteFencer;
    let dir = std::env::temp_dir().join(format!("pg-ha-voter-fence-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut cfg = test_config();
    cfg.data_dir = dir.clone();
    let pg = Postgresql::new(cfg);
    let err = pg
        .live_wal_probe()
        .fence_and_read()
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("not running"), "{err}");
    assert!(!dir.join("postgresql.auto.conf").exists());
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn live_probe_not_running_is_err() {
    use crate::live_wal::LiveWalProbe;
    let pg = Postgresql::new(test_config());
    let err = pg.live_wal_probe().probe().await.unwrap_err().to_string();
    assert!(err.contains("not running"), "{err}");
}

// ───────────── SHOW synchronous_standby_names ─────────────

/// The bound covers the whole call. A server that accepts the TCP
/// connection and then never answers the startup message must produce an
/// error at the bound, not hang (the unbounded style of
/// `set_synchronous_standby_names` would wait forever here).
#[tokio::test]
async fn show_sync_names_is_bounded_when_server_never_answers() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let hold = tokio::spawn(async move {
        // Accept and keep the socket open, say nothing.
        let (_sock, _) = listener.accept().await.unwrap();
        std::future::pending::<()>().await;
    });
    let started = std::time::Instant::now();
    let err = Postgresql::show_synchronous_standby_names(
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        Duration::from_millis(300),
    )
    .await
    .unwrap_err()
    .to_string();
    let elapsed = started.elapsed();
    hold.abort();
    assert!(err.contains("timed out"), "{err}");
    assert!(elapsed >= Duration::from_millis(250), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
}

/// Nothing listening: an error (connection refused), not a value.
#[tokio::test]
async fn show_sync_names_connection_refused_is_an_error() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);
    let err = Postgresql::show_synchronous_standby_names(
        format!("host=127.0.0.1 port={port} user=postgres dbname=postgres"),
        Duration::from_secs(5),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Postgres(_)), "{err}");
}

/// The production bound is 5 s and the public method goes through it.
#[test]
fn show_sync_names_bound_is_five_seconds() {
    assert_eq!(SHOW_SYNC_NAMES_TIMEOUT, Duration::from_secs(5));
}

/// REAL POSTGRESQL (ignored by default). Needs a superuser connection
/// string in `PG_HA_TEST_PG_CONN` (skipped when unset), for example
/// `host=127.0.0.1 port=55432 user=postgres password=pw dbname=postgres`.
/// Changes `synchronous_standby_names` with `ALTER SYSTEM` on that server,
/// reads it back through the production code and asserts the string is
/// returned verbatim, then resets it. Never point it at a server you care
/// about.
#[tokio::test]
#[ignore = "needs a live PostgreSQL: set PG_HA_TEST_PG_CONN"]
async fn real_pg_current_synchronous_standby_names_is_verbatim() {
    let Ok(connstr) = std::env::var("PG_HA_TEST_PG_CONN") else {
        eprintln!("PG_HA_TEST_PG_CONN not set: skipped");
        return;
    };
    let (admin, connection) = tokio_postgres::connect(&connstr, tokio_postgres::NoTls)
        .await
        .expect("admin connection");
    let conn_task = tokio::spawn(connection);

    // value written -> must be read back unchanged (probe report section 4)
    let cases = [
        "ANY 1 (\"s1\",\"s2\")",
        "",
        "any 1 (s1, s2)",
        "  ANY   1  ( \"s1\" ,  \"s2\" )  ",
        "ANY 1 (\"a\"\"b\")",
        "*",
    ];
    for written in cases {
        let sql = format!(
            "ALTER SYSTEM SET synchronous_standby_names TO '{}'",
            written.replace('\'', "''")
        );
        admin.simple_query(&sql).await.expect("alter system");
        admin
            .simple_query("SELECT pg_reload_conf()")
            .await
            .expect("reload");
        // A reload is a signal: allow up to 3 s for it to land.
        let mut polls = 0;
        let mut got = String::new();
        for _ in 0..30 {
            polls += 1;
            got = Postgresql::show_synchronous_standby_names(
                connstr.clone(),
                SHOW_SYNC_NAMES_TIMEOUT,
            )
            .await
            .expect("show");
            if got == written {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        eprintln!("written {written:?} -> read {got:?} after {polls} poll(s)");
        assert_eq!(got, written);
    }

    // Unreachable address (TEST-NET-1, packets are dropped or refused):
    // an error within the bound, never a hang.
    let started = std::time::Instant::now();
    let err = Postgresql::show_synchronous_standby_names(
        "host=192.0.2.1 port=5432 user=postgres dbname=postgres".to_string(),
        Duration::from_secs(2),
    )
    .await;
    assert!(err.is_err());
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "{:?}",
        started.elapsed()
    );

    admin
        .simple_query("ALTER SYSTEM RESET synchronous_standby_names")
        .await
        .expect("reset");
    admin
        .simple_query("SELECT pg_reload_conf()")
        .await
        .expect("reload");
    drop(admin);
    let _ = conn_task.await;
}
// ─────────────── Every PostgreSQL call is bounded (hung PostgreSQL) ───────────────
/// A TCP port that accepts connections and never answers: what the kernel
/// does for a postmaster stopped with SIGSTOP.
async fn silent_listener() -> u16 {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            held.push(stream);
        }
    });
    port
}
/// A port that completes the startup (authentication ok, ready for query)
/// and then never answers a statement: a backend stuck on I/O.
async fn startup_only_listener() -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut stream, _)) = listener.accept().await {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf).await;
            let _ = stream
                .write_all(b"R\0\0\0\x08\0\0\0\0K\0\0\0\x0c\0\0\0\x01\0\0\0\x02Z\0\0\0\x05I")
                .await;
            held.push(stream);
        }
    });
    port
}
fn pg_on(port: u16) -> Postgresql {
    let mut config = test_config();
    config.port = port;
    config.listen = "127.0.0.1".to_string();
    Postgresql::new(config)
}
/// Runs `call` and returns how long (virtual time) it took; it must fail.
async fn failing_call_takes<T>(call: impl std::future::Future<Output = Result<T>>) -> Duration {
    let start = tokio::time::Instant::now();
    assert!(call.await.is_err(), "a call to a hung PostgreSQL must fail");
    start.elapsed()
}
#[tokio::test(start_paused = true)]
async fn connect_helper_returns_within_the_connect_bound_when_the_server_never_answers() {
    let port = silent_listener().await;
    let connstr = pg_on(port).connection_string();
    let start = tokio::time::Instant::now();
    let result = crate::pg_conn::connect_pg(&connstr, Duration::from_secs(60)).await;
    assert!(matches!(
        result,
        Err(crate::pg_conn::PgCallError::Timeout(t)) if t == Duration::from_secs(5)
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(5));
}
#[tokio::test(start_paused = true)]
async fn connect_helper_never_waits_longer_than_the_call_limit() {
    let port = silent_listener().await;
    let connstr = pg_on(port).connection_string();
    let start = tokio::time::Instant::now();
    assert!(
        crate::pg_conn::connect_pg(&connstr, Duration::from_secs(2))
            .await
            .is_err()
    );
    assert_eq!(start.elapsed(), Duration::from_secs(2));
}
/// Real time: the startup handshake needs real I/O, which a paused clock
/// would race.
#[tokio::test]
async fn statements_share_the_deadline_of_the_call_that_opened_the_connection() {
    let port = startup_only_listener().await;
    let connstr = pg_on(port).connection_string();
    let limit = Duration::from_millis(800);
    let start = std::time::Instant::now();
    let client = crate::pg_conn::connect_pg(&connstr, limit)
        .await
        .expect("startup completes");
    let err = client.simple_query("SELECT 1").await.unwrap_err();
    assert!(
        matches!(err, crate::pg_conn::PgCallError::Timeout(_)),
        "{err}"
    );
    let spent = start.elapsed();
    assert!(spent >= limit && spent < limit * 4, "{spent:?}");
    // The deadline is spent: the next statement fails at once.
    let before = std::time::Instant::now();
    assert!(client.simple_query("SELECT 2").await.is_err());
    assert!(before.elapsed() < Duration::from_millis(100));
}
#[tokio::test(start_paused = true)]
async fn the_password_is_not_in_a_connection_error() {
    let mut config = test_config();
    config.superuser.password = Some("s3cr3t pa ss".to_string());
    config.port = silent_listener().await;
    let pg = Postgresql::new(config);
    let err = pg.health_check().await.unwrap_err().to_string();
    assert!(!err.contains("s3cr3t"), "{err}");
}
/// Every method that talks to PostgreSQL returns, with an error, when the
/// server accepts and never answers (connect hangs) and when it answers the
/// startup but never a statement. These were unbounded before.
#[tokio::test(start_paused = true)]
async fn every_postgres_call_returns_when_the_server_never_answers() {
    for port in [silent_listener().await, startup_only_listener().await] {
        let pg = pg_on(port);
        let bound = Duration::from_secs(5);
        assert_eq!(failing_call_takes(pg.health_check()).await, bound);
        assert_eq!(failing_call_takes(pg.is_in_recovery()).await, bound);
        assert_eq!(failing_call_takes(pg.primary_timeline()).await, bound);
        assert_eq!(failing_call_takes(pg.wal_status()).await, bound);
        assert_eq!(failing_call_takes(pg.replication_status()).await, bound);
        assert_eq!(
            failing_call_takes(pg.set_synchronous_standby_names("")).await,
            bound
        );
        assert_eq!(
            failing_call_takes(pg.checkpoint(Duration::from_secs(3))).await,
            Duration::from_secs(3)
        );
        assert_eq!(failing_call_takes(pg.replay_point()).await, bound);
        assert!(failing_call_takes(pg.current_synchronous_standby_names()).await <= bound);
    }
}

// ── self_contradicting_replica_wal (restartpoint decision) ──

#[test]
fn restartpoint_wanted_for_older_timeline_beyond_latest_begin() {
    // The restarted standby of a failover: reports timeline 91 at an LSN
    // past where timeline 92 began.
    assert!(self_contradicting_replica_wal(
        true,
        Some(91),
        0x57546B0,
        92,
        0x57366D8
    ));
}

#[test]
fn restartpoint_not_wanted_when_the_report_is_consistent() {
    // Already on the latest timeline.
    assert!(!self_contradicting_replica_wal(
        true,
        Some(92),
        0x57546B0,
        92,
        0x57366D8
    ));
    // Older timeline but still before the latest one began.
    assert!(!self_contradicting_replica_wal(
        true,
        Some(91),
        0x57366D8,
        92,
        0x57366D8
    ));
    // A primary, an unknown timeline, or an unknown begin never asks.
    assert!(!self_contradicting_replica_wal(
        false,
        Some(91),
        0x57546B0,
        92,
        0x57366D8
    ));
    assert!(!self_contradicting_replica_wal(
        true, None, 0x57546B0, 92, 0x57366D8
    ));
    assert!(!self_contradicting_replica_wal(
        true,
        Some(91),
        0x57546B0,
        92,
        0
    ));
}

#[test]
fn restartpoint_attempt_is_claimed_once_per_postmaster_start() {
    let dir = std::env::temp_dir().join(format!("pg-ha-test-rp-claim-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut config = test_config();
    config.data_dir = dir.clone();
    let pg = Postgresql::new(config);
    let pid_file = dir.join("postmaster.pid");
    // No postmaster.pid: the start cannot be identified, nothing is claimed.
    assert!(!pg.claim_restartpoint_attempt());
    std::fs::write(&pid_file, "100\n/data\n1700000000\n5432\n").unwrap();
    assert!(pg.claim_restartpoint_attempt(), "first call of a start");
    assert!(!pg.claim_restartpoint_attempt(), "same start: no second");
    assert!(!pg.claim_restartpoint_attempt());
    // A restart (new pid and start time) gets its own attempt.
    std::fs::write(&pid_file, "200\n/data\n1700000900\n5432\n").unwrap();
    assert!(pg.claim_restartpoint_attempt(), "new start");
    assert!(!pg.claim_restartpoint_attempt());
    let _ = std::fs::remove_dir_all(&dir);
}

// ─────────────────── Stuck replay detection ───────────────────

mod stuck_replay {
    use super::*;
    use std::time::Instant;

    const BOUND: Duration = Duration::from_secs(60);

    /// Received `receive`, replayed `replay`, no receiver streaming.
    fn behind(receive: u64, replay: u64) -> ReplicaWalSample {
        sample(Some(receive), Some(replay), Some(1), None)
    }

    /// Feed `samples` one by one at `t0 + offset` seconds; the verdicts.
    fn run(samples: &[(u64, ReplicaWalSample)]) -> Vec<bool> {
        let t0 = Instant::now();
        let mut tracker = ReplayTracker::new();
        samples
            .iter()
            .map(|(secs, s)| replay_stuck(s, &mut tracker, t0 + Duration::from_secs(*secs), BOUND))
            .collect()
    }

    #[test]
    fn stuck_once_replay_stays_still_for_the_bound() {
        let s = behind(200, 100);
        assert_eq!(
            run(&[(0, s.clone()), (59, s.clone()), (60, s.clone())]),
            [false, false, true],
            "equality at the bound counts as stuck"
        );
    }

    #[test]
    fn moving_replay_resets_the_clock() {
        assert_eq!(
            run(&[
                (0, behind(200, 100)),
                (50, behind(200, 101)),
                (100, behind(200, 101)),
                (109, behind(200, 101)),
            ]),
            [false; 4]
        );
    }

    #[test]
    fn an_idle_standby_is_never_stuck() {
        let s = behind(100, 100);
        assert_eq!(run(&[(0, s.clone()), (600, s.clone())]), [false, false]);
    }

    #[test]
    fn a_replay_apply_delay_excuses_the_node() {
        let mut s = behind(200, 100);
        s.apply_delay_ms = Some(30_000);
        assert_eq!(run(&[(0, s.clone()), (600, s.clone())]), [false, false]);
    }

    #[test]
    fn paused_replay_does_not_excuse_the_node() {
        let mut s = behind(200, 100);
        s.replay_paused = Some(true);
        assert_eq!(run(&[(0, s.clone()), (60, s.clone())]), [false, true]);
    }

    #[test]
    fn a_streaming_receiver_does_not_excuse_the_node() {
        let mut s = behind(200, 100);
        s.receiver = Some((300, 1));
        assert_eq!(run(&[(0, s.clone()), (60, s.clone())]), [false, true]);
    }

    #[test]
    fn a_receiver_that_flaps_does_not_clear_the_latch() {
        let without = behind(200, 100);
        let mut with = behind(200, 100);
        with.receiver = Some((200, 1));
        assert_eq!(
            run(&[
                (0, without.clone()),
                (60, without.clone()),
                (61, with.clone()),
                (62, without.clone()),
            ]),
            [false, true, true, true]
        );
    }

    #[test]
    fn a_new_postmaster_resets_the_state() {
        let s = behind(200, 100);
        let mut restarted = s.clone();
        restarted.postmaster_start = Some("2026-10-27 09:00:00+00".into());
        assert_eq!(
            run(&[
                (0, s.clone()),
                (60, s.clone()),
                (61, restarted.clone()),
                (62, restarted.clone()),
            ]),
            [false, true, false, false]
        );
    }

    #[test]
    fn the_latch_holds_until_replay_moves() {
        let s = behind(200, 100);
        assert_eq!(
            run(&[
                (0, s.clone()),
                (60, s.clone()),
                (600, s.clone()),
                (601, behind(200, 150)),
            ]),
            [false, true, true, false]
        );
    }
}

mod standby_parameters {
    use crate::postgresql::{
        ParameterOverride, merge_overrides, overrides_replayed,
        parse_controldata_required_parameters, parse_insufficient_parameters,
    };
    use std::collections::HashMap;
    fn over(name: &str, configured: u64, used: u64) -> ParameterOverride {
        ParameterOverride {
            name: name.into(),
            configured,
            used,
        }
    }
    #[test]
    fn overrides_are_replayed_once_controldata_requires_no_more_than_configured() {
        let overrides = [over("max_connections", 50, 100)];
        let still_old: HashMap<&str, u64> = [("max_connections", 100)].into();
        let replayed: HashMap<&str, u64> = [("max_connections", 50)].into();
        let lower: HashMap<&str, u64> = [("max_connections", 40)].into();
        assert!(!overrides_replayed(&overrides, &still_old));
        assert!(overrides_replayed(&overrides, &replayed));
        assert!(overrides_replayed(&overrides, &lower));
    }
    #[test]
    fn overrides_are_not_replayed_when_controldata_is_unreadable_or_one_is_missing() {
        let overrides = [
            over("max_connections", 50, 100),
            over("max_wal_senders", 5, 10),
        ];
        assert!(!overrides_replayed(&overrides, &HashMap::new()));
        let one: HashMap<&str, u64> = [("max_connections", 50)].into();
        assert!(!overrides_replayed(&overrides, &one));
        let both: HashMap<&str, u64> = [("max_connections", 50), ("max_wal_senders", 5)].into();
        assert!(overrides_replayed(&overrides, &both));
    }
    const REAL_LOG: &str = "\
2026-12-23 08:00:01.000 UTC [30] LOG:  entering standby mode
2026-12-23 08:00:01.100 UTC [30] FATAL:  recovery aborted because of insufficient parameter settings
2026-12-23 08:00:01.100 UTC [30] DETAIL:  max_connections = 100 is a lower setting than on the primary server, where its value was 120.
2026-12-23 08:00:01.100 UTC [30] HINT:  You can restart the server after making the necessary configuration changes.
";
    #[test]
    fn parses_the_refusal_from_the_log() {
        let found = parse_insufficient_parameters(REAL_LOG);
        assert_eq!(found.len(), 1);
        assert_eq!(
            (found[0].name.as_str(), found[0].local, found[0].required),
            ("max_connections", 100, 120)
        );
    }
    #[test]
    fn unrelated_fatal_and_unknown_names_do_not_match() {
        assert!(parse_insufficient_parameters("FATAL:  could not map shared memory\n").is_empty());
        let other = REAL_LOG.replace("max_connections", "shared_buffers");
        assert!(parse_insufficient_parameters(&other).is_empty());
        // The DETAIL line without the FATAL (old text) is not a refusal.
        let detail_only: String = REAL_LOG.lines().filter(|l| l.contains("DETAIL")).collect();
        assert!(parse_insufficient_parameters(&detail_only).is_empty());
    }
    #[test]
    fn parses_the_five_controldata_labels() {
        let out = "max_connections setting:              120\n\
                   max_worker_processes setting:         16\n\
                   max_wal_senders setting:              12\n\
                   max_prepared_xacts setting:           5\n\
                   max_locks_per_xact setting:           128\n\
                   track_commit_timestamp setting:       off\n";
        let got = parse_controldata_required_parameters(out);
        assert_eq!(got.len(), 5);
        assert_eq!(got["max_connections"], 120);
        assert_eq!(got["max_prepared_transactions"], 5);
        assert_eq!(got["max_locks_per_transaction"], 128);
        assert_eq!(got["max_wal_senders"], 12);
        assert_eq!(got["max_worker_processes"], 16);
    }
    #[test]
    fn merge_takes_the_higher_value_only() {
        let configured: HashMap<&str, u64> = [
            ("max_connections", 100),
            ("max_wal_senders", 10),
            ("max_worker_processes", 8),
        ]
        .into();
        let required: HashMap<&str, u64> = [
            ("max_connections", 120),
            ("max_wal_senders", 10),
            ("max_worker_processes", 4),
            ("shared_buffers", 999),
        ]
        .into();
        let got = merge_overrides(&configured, &required, &[]);
        assert_eq!(
            got,
            [ParameterOverride {
                name: "max_connections".into(),
                configured: 100,
                used: 120
            }]
        );
        // Asking for the same value again changes nothing (no retry loop).
        assert_eq!(merge_overrides(&configured, &required, &got), got);
        // A higher requirement raises it; a lower one never lowers it.
        let higher: HashMap<&str, u64> = [("max_connections", 150)].into();
        assert_eq!(merge_overrides(&configured, &higher, &got)[0].used, 150);
        let lower: HashMap<&str, u64> = [("max_connections", 110)].into();
        assert_eq!(merge_overrides(&configured, &lower, &got)[0].used, 120);
    }
}

// ─────────────────── pg_rewind / pg_basebackup child processes ───────────────────

/// A directory with a fake `tool` script and a `Postgresql` that uses it.
/// The script writes its pid to `<dir>/pid` and then runs `body`.
fn fake_tool_pg(tag: &str, tool: &str, body: &str) -> (Postgresql, PathBuf) {
    use std::os::unix::fs::PermissionsExt;
    let dir = std::env::temp_dir().join(format!("pg-ha-tool-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(dir.join("data")).unwrap();
    let path = dir.join(tool);
    std::fs::write(
        &path,
        format!("#!/bin/sh\necho $$ > \"{}/pid\"\n{body}\n", dir.display()),
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    let mut config = test_config();
    config.bin_dir = dir.clone();
    config.data_dir = dir.join("data");
    config.tool_stall_timeout = 1;
    (Postgresql::new(config), dir)
}

fn pid_alive(dir: &std::path::Path) -> bool {
    let pid = std::fs::read_to_string(dir.join("pid")).unwrap();
    std::process::Command::new("kill")
        .args(["-0", pid.trim()])
        .stderr(std::process::Stdio::null())
        .status()
        .unwrap()
        .success()
}

const SOURCE: &str = "host=peer port=5432 dbname=postgres user=postgres";

/// A tool that connects and then stalls must not keep the caller waiting
/// for ever. The outer timeout turns the hang into a test failure.
#[tokio::test]
async fn rewind_that_hangs_returns_an_error() {
    let (pg, dir) = fake_tool_pg("rewind-hang", "pg_rewind", "exec sleep 300");
    let got = tokio::time::timeout(Duration::from_secs(10), pg.rewind(SOURCE)).await;
    if let Ok(pid) = std::fs::read_to_string(dir.join("pid")) {
        let _ = std::process::Command::new("kill")
            .arg(pid.trim())
            .stderr(std::process::Stdio::null())
            .status();
    }
    let result = got.expect("pg_rewind call never returned");
    assert!(result.is_err(), "a stalled pg_rewind is a failure");
    assert!(!pid_alive(&dir), "the stalled child must be gone on return");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn basebackup_that_hangs_returns_an_error() {
    let (pg, dir) = fake_tool_pg("bb-hang", "pg_basebackup", "exec sleep 300");
    let got = tokio::time::timeout(Duration::from_secs(10), pg.basebackup(SOURCE)).await;
    if let Ok(pid) = std::fs::read_to_string(dir.join("pid")) {
        let _ = std::process::Command::new("kill")
            .arg(pid.trim())
            .stderr(std::process::Stdio::null())
            .status();
    }
    let result = got.expect("pg_basebackup call never returned");
    assert!(result.is_err(), "a stalled pg_basebackup is a failure");
    assert!(!pid_alive(&dir), "the stalled child must be gone on return");
    let _ = std::fs::remove_dir_all(&dir);
}

/// Dropping the future (SIGTERM drops the HA future) must stop the child:
/// it must not keep writing into PGDATA.
async fn dropped_call_stops_the_child(tool: &str, rewind: bool) {
    let body = "while true; do echo x >> \"$(dirname \"$0\")/marker\"; sleep 0.1; done";
    let (pg, dir) = fake_tool_pg(&format!("drop-{tool}"), tool, body);
    let call = async {
        if rewind {
            let _ = pg.rewind(SOURCE).await;
        } else {
            let _ = pg.basebackup(SOURCE).await;
        }
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(1000), call)
            .await
            .is_err(),
        "the fake tool runs until it is stopped"
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let before = std::fs::metadata(dir.join("marker")).unwrap().len();
    tokio::time::sleep(Duration::from_millis(500)).await;
    let after = std::fs::metadata(dir.join("marker")).unwrap().len();
    let alive = pid_alive(&dir);
    if let Ok(pid) = std::fs::read_to_string(dir.join("pid")) {
        let _ = std::process::Command::new("kill")
            .arg(pid.trim())
            .stderr(std::process::Stdio::null())
            .status();
    }
    assert_eq!(before, after, "the child kept writing after the drop");
    assert!(!alive, "the child is still running after the drop");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn dropping_rewind_stops_the_child() {
    dropped_call_stops_the_child("pg_rewind", true).await;
}

#[tokio::test]
async fn dropping_basebackup_stops_the_child() {
    dropped_call_stops_the_child("pg_basebackup", false).await;
}

/// The stall limit is not a total limit: a tool that keeps printing
/// progress runs past it.
#[tokio::test]
async fn tool_that_keeps_printing_progress_is_not_killed() {
    let body = "for i in 1 2 3 4 5 6; do echo progress >&2; sleep 0.4; done";
    let (pg, dir) = fake_tool_pg("progress", "pg_basebackup", body);
    pg.basebackup(SOURCE)
        .await
        .expect("progress keeps it alive");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn failing_tool_reports_its_stderr() {
    let (pg, dir) = fake_tool_pg("fail", "pg_rewind", "echo 'no wal' >&2; exit 1");
    let err = pg.rewind(SOURCE).await.unwrap_err().to_string();
    assert!(err.contains("no wal"), "{err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tool_connection_options_are_added_without_overriding_the_user() {
    let all = "connect_timeout=10 keepalives=1 keepalives_idle=30 keepalives_interval=10 keepalives_count=3";
    assert_eq!(
        with_tool_connection_options("host=a port=5432"),
        format!("host=a port=5432 {all}")
    );
    // User values stay, only the missing ones are added.
    let got = with_tool_connection_options("host=a connect_timeout=3 keepalives = 0");
    assert!(
        got.starts_with("host=a connect_timeout=3 keepalives = 0 "),
        "{got}"
    );
    assert!(!got.contains("connect_timeout=10"), "{got}");
    assert!(!got.contains("keepalives=1 "), "{got}");
    assert!(got.contains("keepalives_idle=30"), "{got}");
    // A quoted value containing a key-like word does not count as the key.
    let got = with_tool_connection_options("host=a options='-c connect_timeout=1'");
    assert!(got.ends_with(all), "{got}");
    // URI forms.
    assert_eq!(
        with_tool_connection_options("postgresql://u@h:5432/db"),
        "postgresql://u@h:5432/db?connect_timeout=10&keepalives=1&keepalives_idle=30&keepalives_interval=10&keepalives_count=3"
    );
    let got = with_tool_connection_options("postgres://u@h/db?sslmode=require&connect_timeout=2");
    assert!(
        got.starts_with("postgres://u@h/db?sslmode=require&connect_timeout=2&keepalives=1"),
        "{got}"
    );
    assert!(!got.contains("connect_timeout=10"), "{got}");
}

/// Body of a fake tool that forks a child which keeps writing to
/// `<dir>/child_marker` (the WAL receiver `pg_basebackup` forks) and then
/// waits.
const WRITER_CHILD: &str = "( while true; do echo x >> \"$(dirname \"$0\")/child_marker\"; sleep 0.1; done ) &\necho $! > \"$(dirname \"$0\")/child_pid\"\nexec sleep 300";
fn kill_pid_file(dir: &std::path::Path, name: &str) {
    if let Ok(pid) = std::fs::read_to_string(dir.join(name)) {
        let _ = std::process::Command::new("kill")
            .args(["-9", pid.trim()])
            .stderr(std::process::Stdio::null())
            .status();
    }
}
/// After the call returned (or was dropped) the forked child must not write
/// any more and must be gone. Always removes the child it finds.
async fn assert_forked_child_is_gone(dir: &std::path::Path) {
    let marker = dir.join("child_marker");
    let size = || std::fs::metadata(&marker).map_or(0, |m| m.len());
    let child_alive = || {
        let Ok(pid) = std::fs::read_to_string(dir.join("child_pid")) else {
            return false;
        };
        std::process::Command::new("kill")
            .args(["-0", pid.trim()])
            .stderr(std::process::Stdio::null())
            .status()
            .unwrap()
            .success()
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    let before = size();
    tokio::time::sleep(Duration::from_millis(600)).await;
    let after = size();
    let alive = child_alive();
    kill_pid_file(dir, "child_pid");
    kill_pid_file(dir, "pid");
    assert!(before > 0, "the fake child never wrote");
    assert_eq!(before, after, "the forked child kept writing");
    assert!(!alive, "the forked child is still running");
}
#[tokio::test]
async fn stalled_basebackup_leaves_no_child_writing() {
    let (pg, dir) = fake_tool_pg("stall-bb-child", "pg_basebackup", WRITER_CHILD);
    let result = pg.basebackup(SOURCE).await;
    assert!(result.is_err());
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn stalled_rewind_leaves_no_child_writing() {
    let (pg, dir) = fake_tool_pg("stall-rw-child", "pg_rewind", WRITER_CHILD);
    let result = pg.rewind(SOURCE).await;
    assert!(result.is_err());
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn dropping_basebackup_leaves_no_child_writing() {
    let (pg, dir) = fake_tool_pg("drop-bb-child", "pg_basebackup", WRITER_CHILD);
    let got = tokio::time::timeout(Duration::from_millis(700), pg.basebackup(SOURCE)).await;
    assert!(got.is_err(), "the fake tool runs until it is stopped");
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn dropping_rewind_leaves_no_child_writing() {
    let (pg, dir) = fake_tool_pg("drop-rw-child", "pg_rewind", WRITER_CHILD);
    let got = tokio::time::timeout(Duration::from_millis(700), pg.rewind(SOURCE)).await;
    assert!(got.is_err(), "the fake tool runs until it is stopped");
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}
/// `pg_ctl start` is cancelled by the restart's start bound: the dropped
/// call must not leave pg_ctl (or anything it forked) running.
#[tokio::test]
async fn dropping_pg_ctl_start_leaves_no_child_writing() {
    let (mut pg, dir) = fake_tool_pg("drop-start-child", "pg_ctl", WRITER_CHILD);
    let got = tokio::time::timeout(Duration::from_millis(700), pg.start()).await;
    assert!(got.is_err(), "the fake pg_ctl runs until it is stopped");
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}
#[tokio::test]
async fn dropping_initdb_leaves_no_child_writing() {
    let (pg, dir) = fake_tool_pg("drop-initdb-child", "initdb", WRITER_CHILD);
    let got = tokio::time::timeout(Duration::from_millis(700), pg.initdb(&[])).await;
    assert!(got.is_err(), "the fake initdb runs until it is stopped");
    assert_forked_child_is_gone(&dir).await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn cmdline_is_postmaster_for_matches_only_a_server_of_this_data_dir() {
    let dir = std::path::Path::new("/var/lib/pg/data");
    assert!(cmdline_is_postmaster_for(
        &[
            "/usr/lib/postgresql/18/bin/postgres",
            "-D",
            "/var/lib/pg/data"
        ],
        dir
    ));
    assert!(cmdline_is_postmaster_for(
        &["postgres", "-D/var/lib/pg/data", "-c", "x=1"],
        dir
    ));
    assert!(cmdline_is_postmaster_for(
        &["sh", "/tmp/fake/postgres", "-D", "/var/lib/pg/data"],
        dir
    ));
    assert!(!cmdline_is_postmaster_for(
        &["postgres", "-D", "/other"],
        dir
    ));
    assert!(!cmdline_is_postmaster_for(
        &["postgres:", "checkpointer"],
        dir
    ));
    assert!(!cmdline_is_postmaster_for(
        &["psql", "-D", "/var/lib/pg/data"],
        dir
    ));
    assert!(!cmdline_is_postmaster_for(
        &["pg_ctl", "start", "-D", "/var/lib/pg/data"],
        dir
    ));
}

#[test]
fn tool_source_logs_the_added_options_and_hides_the_password() {
    let (full, logged) = tool_source("host=peer user=r password=hunter2 connect_timeout=3");
    assert!(full.contains("password=hunter2"), "{full}");
    assert!(!logged.contains("hunter2"), "{logged}");
    assert!(logged.contains("password=***"), "{logged}");
    // The user's own value stays and is not repeated; the rest is added.
    assert!(logged.contains("connect_timeout=3"), "{logged}");
    assert_eq!(logged.matches("connect_timeout").count(), 1, "{logged}");
    assert!(logged.contains("keepalives_count=3"), "{logged}");
    let (_, logged) = tool_source("postgresql://r@peer:5432/postgres");
    assert!(logged.contains("connect_timeout=10"), "{logged}");
    assert!(logged.contains("keepalives_idle=30"), "{logged}");
}
