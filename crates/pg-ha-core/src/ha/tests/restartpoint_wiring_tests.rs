//! The WAL sample that `touch_member` takes from PostgreSQL decides whether a
//! restarted standby asks for a restartpoint (`CHECKPOINT`). The decision
//! function and the once-per-start claim have their own tests; these drive the
//! whole path: SQL answer -> published timeline -> `CHECKPOINT` on the wire.
use super::fake_pg::{FakePg, Reply};
use super::*;

/// The timeline the DCS records as the latest one.
const LATEST: u64 = 92;

/// A standby that was restarted: no receiver, `pg_control` still on
/// `checkpoint_timeline`, replay at `replay_lsn`.
async fn restarted_standby(checkpoint_timeline: u64, replay_lsn: u64) -> FakePg {
    FakePg::start(vec![
        (
            "pg_is_in_recovery",
            Reply::Rows(vec!["pg_is_in_recovery"], vec![vec!["t".into()]]),
        ),
        (
            "pg_last_wal_receive_lsn",
            Reply::Rows(
                vec!["c"; 8],
                vec![vec![
                    String::new(), // receive LSN: no receiver since the restart
                    replay_lsn.to_string(),
                    checkpoint_timeline.to_string(),
                    String::new(), // receiver flushed LSN
                    String::new(), // receiver timeline
                    "2026-12-16 10:00:00+00".into(),
                    String::new(), // min recovery end timeline
                    String::new(), // min recovery end LSN
                ]],
            ),
        ),
        ("CHECKPOINT", Reply::Done("CHECKPOINT")),
    ])
    .await
}

fn standby_on(pg: &FakePg, label: &str, recorded: ClusterTimeline) -> (Ha, PathBuf) {
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) =
        identity_test_ha_on_port("node2", label, dcs, Some(true), true, None, pg.port);
    ha.cluster.timeline = recorded;
    (ha, dir)
}

fn checkpoints(pg: &FakePg) -> usize {
    pg.queries().iter().filter(|q| *q == "CHECKPOINT").count()
}

/// The request runs in a background task: give it time to arrive.
async fn settle() {
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
}

#[tokio::test]
async fn an_underreporting_restarted_standby_asks_for_one_restartpoint() {
    // Latest timeline began at tl_begin(92); this node replayed past it but
    // still reports timeline 91 from its control file.
    let past_begin = tl_begin(LATEST) + 8192;
    let pg = restarted_standby(LATEST - 1, past_begin).await;
    let (ha, dir) = standby_on(&pg, "rp-wiring-under", rec(LATEST));

    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 1, "{:?}", pg.queries());

    // Later heartbeats of the same PostgreSQL start do not ask again.
    ha.touch_member().await.unwrap();
    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 1, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_standby_that_already_reports_the_latest_timeline_does_not_ask() {
    let pg = restarted_standby(LATEST, tl_begin(LATEST) + 8192).await;
    let (ha, dir) = standby_on(&pg, "rp-wiring-latest", rec(LATEST));
    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 0, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_standby_still_before_the_latest_timeline_began_does_not_ask() {
    // Older timeline and a position that is not past where the latest began:
    // the report is consistent, a restartpoint would change nothing.
    let pg = restarted_standby(LATEST - 1, tl_begin(LATEST) - 8192).await;
    let (ha, dir) = standby_on(&pg, "rp-wiring-before", rec(LATEST));
    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 0, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn without_a_recorded_timeline_nothing_is_asked() {
    let pg = restarted_standby(LATEST - 1, tl_begin(LATEST) + 8192).await;
    let (ha, dir) = standby_on(&pg, "rp-wiring-absent", ClusterTimeline::Absent);
    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 0, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_primary_never_asks() {
    let pg = fresh_primary_pg(&[]).await;
    let dcs = Arc::new(MockDcs::new());
    let (mut ha, dir, _tx) = identity_test_ha_on_port(
        "node1",
        "rp-wiring-primary",
        dcs,
        Some(false),
        false,
        None,
        pg.port,
    );
    ha.cluster.timeline = rec(LATEST);
    ha.touch_member().await.unwrap();
    settle().await;
    assert_eq!(checkpoints(&pg), 0, "{:?}", pg.queries());
    let _ = std::fs::remove_dir_all(&dir);
}
