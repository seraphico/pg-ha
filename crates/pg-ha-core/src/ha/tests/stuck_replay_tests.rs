//! A standby whose replay is stuck behind received WAL publishes no position,
//! is not advertised `running` and cannot win an election, not even as the
//! only candidate. The stuck state is reached through real `wal_status`
//! samples against a fake PostgreSQL, so the whole input side is covered.
use super::fake_pg::{FakePg, Reply};
use super::*;

/// Received 0/407E000, replayed only 0/404B7D0.
const RECEIVED: u64 = 0x407_E000;
const REPLAYED: u64 = 0x404_B7D0;

/// The answer of a standby to the replica WAL query (10 columns): no receiver
/// is streaming, replay is not delayed.
async fn standby_pg(receive: u64, replay: u64) -> FakePg {
    FakePg::start(vec![
        (
            "pg_is_in_recovery",
            Reply::Rows(vec!["pg_is_in_recovery"], vec![vec!["t".into()]]),
        ),
        (
            "pg_last_wal_receive_lsn",
            Reply::Rows(
                vec!["c"; 10],
                vec![vec![
                    receive.to_string(),
                    replay.to_string(),
                    "1".into(),
                    String::new(),
                    String::new(),
                    "2026-12-22 10:00:00+00".into(),
                    String::new(),
                    String::new(),
                    "f".into(),
                    "0".into(),
                ]],
            ),
        ),
    ])
    .await
}

fn standby_on(pg: &FakePg, label: &str, dcs: Arc<MockDcs>) -> (Ha, PathBuf) {
    let (mut ha, dir, _tx) =
        identity_test_ha_on_port("node2", label, dcs, Some(true), true, None, pg.port);
    ha.cluster = unlocked(vec![running_member("node2", 1000)], Some(1));
    (ha, dir)
}

/// Samples until replay counts as stuck: with a zero bound the second sample
/// at the same replay position latches.
async fn make_stuck(ha: &Ha) {
    ha.postgresql.set_replay_stuck_after(Duration::ZERO);
    let _ = ha.postgresql.wal_status().await;
    let err = ha.postgresql.wal_status().await.unwrap_err().to_string();
    assert!(
        err.contains("replay stuck") && err.contains("0/407E000") && err.contains("0/404B7D0"),
        "{err}"
    );
    assert!(ha.postgresql.replay_stuck());
}

use std::time::Duration;

#[tokio::test]
async fn a_healthy_standby_publishes_its_position_and_is_running() {
    let pg = standby_pg(REPLAYED, REPLAYED).await;
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = standby_on(&pg, "stuck-healthy", dcs.clone());
    ha.postgresql.set_replay_stuck_after(Duration::ZERO);
    ha.touch_member().await.unwrap();
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert_eq!(data["wal_position"], REPLAYED);
    assert_eq!(data["state"], "running");
    assert!(!ha.api_snapshot().replay_stuck);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_stuck_standby_publishes_no_position_and_is_not_running() {
    let pg = standby_pg(RECEIVED, REPLAYED).await;
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = standby_on(&pg, "stuck-publish", dcs.clone());
    // Before the bound runs out the position is published as before.
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert_eq!(data["wal_position"], RECEIVED);
    assert_eq!(data["state"], "running");

    make_stuck(&ha).await;
    ha.touch_member().await.unwrap();
    let data = dcs.last_member_data.lock().unwrap().clone().unwrap();
    assert!(data.get("wal_position").is_none(), "{data}");
    assert!(data.get("timeline").is_none(), "{data}");
    assert_eq!(data["state"], "unknown");
    assert_eq!(ha.advertised_state(), MemberState::Unknown);

    let snap = ha.api_snapshot();
    assert!(snap.replay_stuck);
    assert_eq!(snap.wal_position, None);
    assert_eq!(snap.state, MemberState::Unknown);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_stuck_standby_does_not_win_even_as_the_only_candidate() {
    let pg = standby_pg(RECEIVED, REPLAYED).await;
    let dcs = Arc::new(MockDcs::new());
    let (ha, dir) = standby_on(&pg, "stuck-election", dcs.clone());
    assert!(
        ha.is_healthiest_node(),
        "control: the same lone standby wins while its replay moves"
    );
    make_stuck(&ha).await;
    assert!(!ha.is_healthiest_node());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_stuck_standby_takes_no_lock_in_a_cycle() {
    let pg = standby_pg(RECEIVED, REPLAYED).await;
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir) = standby_on(&pg, "stuck-cycle", dcs.clone());
    make_stuck(&ha).await;
    dcs.set_cluster(ha.cluster.clone());
    let _ = ha.run_cycle().await;
    assert_eq!(lock_held_by(&dcs), None);
    assert!(!ha.is_leader);
    let _ = std::fs::remove_dir_all(&dir);
}
