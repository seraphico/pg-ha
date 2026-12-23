//! The coordinator against a small in-memory cluster, with virtual time.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::cluster::{ClusterConfig, Failover, Leader, MemberRole, MemberState};
use crate::restart_plan::RESTART_PLAN_STALE_MS;

const RESTART_TAKES: Duration = Duration::from_secs(10);

/// Nodes, the DCS record and the leader, in one place.
struct World {
    nodes: Mutex<BTreeMap<String, NodeView>>,
    leader: Mutex<String>,
    plan: Mutex<Option<(RestartPlan, u64)>>,
    next_version: AtomicU64,
    restarted: Mutex<Vec<String>>,
    /// The cluster lowers the parameter: standbys restarted before the
    /// primary keep the old value.
    lowering: bool,
    primary_restarted: Mutex<bool>,
    fail_restart: Mutex<Option<(String, String)>>,
    /// Node whose lag stays above the limit after its restart.
    stay_behind: Mutex<Option<String>>,
    /// Leader after this node restarted (a failover during the plan).
    failover_on: Mutex<Option<(String, String)>>,
    config: Mutex<Option<ClusterConfig>>,
    failover: Mutex<bool>,
    base: Instant,
}

fn node(name: &str, primary: bool, pending: bool) -> NodeView {
    NodeView {
        name: name.into(),
        role: if primary { "primary" } else { "replica" }.into(),
        state: "running".into(),
        pending_restart: pending,
        overrides: 0,
        override_name: None,
        overrides_replayed: None,
        insufficient: false,
        replay_stuck: false,
        in_recovery: Some(!primary),
        lag: (!primary).then_some(0),
        timeline: Some(2),
    }
}

impl World {
    fn new(pending: [bool; 3], lowering: bool) -> Arc<Self> {
        let mut nodes = BTreeMap::new();
        for (i, p) in pending.iter().enumerate() {
            let name = format!("node{}", i + 1);
            nodes.insert(name.clone(), node(&name, i == 0, *p));
        }
        Arc::new(Self {
            nodes: Mutex::new(nodes),
            leader: Mutex::new("node1".into()),
            plan: Mutex::new(None),
            next_version: AtomicU64::new(10),
            restarted: Mutex::new(Vec::new()),
            lowering,
            primary_restarted: Mutex::new(false),
            fail_restart: Mutex::new(None),
            stay_behind: Mutex::new(None),
            failover_on: Mutex::new(None),
            config: Mutex::new(None),
            failover: Mutex::new(false),
            base: Instant::now(),
        })
    }

    fn now_ms(&self) -> u64 {
        1_000_000 + self.base.elapsed().as_millis() as u64
    }

    fn coordinator(self: &Arc<Self>) -> Coordinator {
        let w = self.clone();
        Coordinator::with_parts(
            self.clone(),
            self.clone(),
            "node3".into(),
            Timing::default(),
            Arc::new(move || w.now_ms()),
        )
    }

    fn restarted(&self) -> Vec<String> {
        self.restarted.lock().unwrap().clone()
    }

    fn record(&self) -> Option<RestartPlan> {
        self.plan.lock().unwrap().as_ref().map(|(p, _)| p.clone())
    }

    fn bump(&self) -> u64 {
        self.next_version.fetch_add(1, Ordering::SeqCst)
    }
}

fn member(name: &str) -> crate::cluster::Member {
    crate::cluster::Member {
        name: name.into(),
        conn_url: String::new(),
        api_url: format!("http://{name}:8008"),
        state: MemberState::Running,
        role: MemberRole::Replica,
        wal_position: None,
        timeline: None,
        tags: Default::default(),
        version: None,
        rewind_check: false,
        lineage: None,
        watchdog_failed: false,
        node_id: None,
        quorum_settled: None,
        parameter_overrides: Vec::new(),
    }
}

#[async_trait]
impl PlanStore for World {
    async fn cluster(&self) -> Result<Cluster, String> {
        let leader = self.leader.lock().unwrap().clone();
        Ok(Cluster {
            leader: Some(Leader {
                name: leader,
                version: 1,
            }),
            members: self
                .nodes
                .lock()
                .unwrap()
                .keys()
                .map(|n| member(n))
                .collect(),
            config: self.config.lock().unwrap().clone(),
            failover: (*self.failover.lock().unwrap()).then_some(Failover {
                leader: None,
                candidate: None,
                scheduled_at: None,
            }),
            restart_plan: self.plan.lock().unwrap().clone(),
            ..Default::default()
        })
    }
    async fn read_plan(&self) -> Result<Option<(RestartPlan, u64)>, String> {
        Ok(self.plan.lock().unwrap().clone())
    }
    async fn write_plan(&self, plan: &RestartPlan, expected: Option<u64>) -> Result<bool, String> {
        let mut slot = self.plan.lock().unwrap();
        if slot.as_ref().map(|(_, v)| *v) != expected {
            return Ok(false);
        }
        *slot = Some((plan.clone(), self.bump()));
        Ok(true)
    }
}

#[async_trait]
impl RestartPeers for World {
    async fn observe(&self, member: &Member) -> Result<NodeView, String> {
        self.nodes
            .lock()
            .unwrap()
            .get(&member.name)
            .cloned()
            .ok_or_else(|| "no answer".to_string())
    }
    async fn sync_settled(&self, _member: &Member) -> Option<bool> {
        Some(true)
    }
    async fn restart(&self, member: &Member) -> Result<(), String> {
        let name = member.name.clone();
        self.restarted.lock().unwrap().push(name.clone());
        tokio::time::sleep(RESTART_TAKES).await;
        if let Some((n, err)) = &*self.fail_restart.lock().unwrap()
            && *n == name
        {
            return Err(err.clone());
        }
        let is_primary = *self.leader.lock().unwrap() == name;
        let mut nodes = self.nodes.lock().unwrap();
        if is_primary {
            *self.primary_restarted.lock().unwrap() = true;
            let n = nodes.get_mut(&name).unwrap();
            n.pending_restart = false;
            n.overrides = 0;
            n.override_name = None;
            n.overrides_replayed = None;
            // The standbys replay the new values.
            for v in nodes.values_mut().filter(|v| v.overrides > 0) {
                v.overrides_replayed = Some(true);
            }
        } else {
            let n = nodes.get_mut(&name).unwrap();
            if self.lowering && !*self.primary_restarted.lock().unwrap() {
                n.pending_restart = true;
                n.overrides = 1;
                n.override_name = Some("max_connections".into());
                n.overrides_replayed = Some(false);
            } else {
                n.pending_restart = false;
                n.overrides = 0;
                n.override_name = None;
                n.overrides_replayed = None;
            }
            if self.stay_behind.lock().unwrap().as_deref() == Some(name.as_str()) {
                n.lag = Some(52 << 20);
            }
        }
        if let Some((on, new_leader)) = &*self.failover_on.lock().unwrap()
            && *on == name
        {
            *self.leader.lock().unwrap() = new_leader.clone();
        }
        Ok(())
    }
}

fn names(steps: &[PlanStep]) -> Vec<(&str, Phase, StepState)> {
    steps
        .iter()
        .map(|s| (s.node.as_str(), s.phase, s.state))
        .collect()
}

async fn run_to_end(w: &Arc<World>) -> RestartPlan {
    let (preview, handle) = w.coordinator().start_with_handle().await.unwrap();
    handle.unwrap().await.unwrap();
    let record = w.record().unwrap();
    assert_eq!(preview.id.as_deref(), Some(record.id.as_str()));
    record
}

#[tokio::test(start_paused = true)]
async fn raising_restarts_the_standbys_then_the_primary() {
    let w = World::new([true, true, true], false);
    let plan = run_to_end(&w).await;
    assert_eq!(w.restarted(), ["node2", "node3", "node1"]);
    assert_eq!(plan.state, PlanState::Done);
    assert_eq!(plan.last_error, None);
    assert!(plan.finished_ms.is_some());
    assert_eq!(
        names(&plan.steps),
        [
            ("node2", Phase::Standby, StepState::Done),
            ("node3", Phase::Standby, StepState::Done),
            ("node1", Phase::Primary, StepState::Done),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn lowering_restarts_the_standbys_again_after_the_primary() {
    let w = World::new([true, true, true], true);
    let plan = run_to_end(&w).await;
    assert_eq!(w.restarted(), ["node2", "node3", "node1", "node2", "node3"]);
    assert_eq!(plan.state, PlanState::Done, "{:?}", plan.last_error);
    assert_eq!(
        names(&plan.steps),
        [
            ("node2", Phase::Standby, StepState::Done),
            ("node3", Phase::Standby, StepState::Done),
            ("node1", Phase::Primary, StepState::Done),
            ("node2", Phase::StandbyAgain, StepState::Done),
            ("node3", Phase::StandbyAgain, StepState::Done),
        ]
    );
    assert!(w.nodes.lock().unwrap().values().all(|n| !n.pending_restart));
}

#[tokio::test(start_paused = true)]
async fn a_primary_with_an_override_is_restarted_and_a_standby_with_one_waits_for_it() {
    // After a failover node1 is a standby that kept an override and node2 is
    // the primary with one; node3 has none.
    let w = World::new([true, true, true], true);
    *w.leader.lock().unwrap() = "node2".into();
    {
        let mut nodes = w.nodes.lock().unwrap();
        for (name, primary) in [("node1", false), ("node2", true)] {
            let n = nodes.get_mut(name).unwrap();
            *n = node(name, primary, true);
            n.overrides = 1;
            n.override_name = Some("max_connections".into());
            n.overrides_replayed = Some(false);
        }
    }
    let plan = run_to_end(&w).await;
    assert_eq!(plan.state, PlanState::Done, "{:?}", plan.last_error);
    assert_eq!(w.restarted(), ["node3", "node2", "node1", "node3"]);
    assert_eq!(plan.primary, "node2");
}

#[tokio::test(start_paused = true)]
async fn a_failed_restart_stops_the_plan_and_touches_nothing_later() {
    let w = World::new([true, true, true], false);
    *w.fail_restart.lock().unwrap() = Some(("node3".into(), "connection refused".into()));
    let plan = run_to_end(&w).await;
    assert_eq!(w.restarted(), ["node2", "node3"]);
    assert_eq!(plan.state, PlanState::Failed);
    assert_eq!(
        plan.last_error.as_deref(),
        Some("restart of node3 failed: connection refused")
    );
    assert_eq!(
        names(&plan.steps),
        [
            ("node2", Phase::Standby, StepState::Done),
            ("node3", Phase::Standby, StepState::Failed),
            ("node1", Phase::Primary, StepState::Pending),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_cluster_that_does_not_recover_in_time_stops_the_plan() {
    let w = World::new([true, true, true], false);
    *w.stay_behind.lock().unwrap() = Some("node2".into());
    let plan = run_to_end(&w).await;
    assert_eq!(w.restarted(), ["node2"]);
    assert_eq!(plan.state, PlanState::Failed);
    let err = plan.last_error.unwrap();
    assert!(
        err.contains("node2 has not caught up") && err.contains("52 MB") && err.contains("300 s"),
        "{err}"
    );
    assert_eq!(plan.steps[0].state, StepState::Failed);
    assert_eq!(plan.steps[2].state, StepState::Pending);
}

#[tokio::test(start_paused = true)]
async fn a_changed_primary_stops_the_plan_at_once() {
    let w = World::new([true, true, true], false);
    *w.failover_on.lock().unwrap() = Some(("node2".into(), "node3".into()));
    let started = Instant::now();
    let plan = run_to_end(&w).await;
    assert_eq!(w.restarted(), ["node2"]);
    assert_eq!(plan.state, PlanState::Failed);
    assert_eq!(
        plan.last_error.as_deref(),
        Some("the primary changed from node1 to node3; plan stopped")
    );
    // It did not wait for the health timeout.
    assert!(started.elapsed() < Duration::from_secs(60));
}

#[tokio::test(start_paused = true)]
async fn a_standby_that_never_replays_the_new_value_stops_the_plan_with_its_name() {
    let w = World::new([false, true, false], true);
    {
        let mut nodes = w.nodes.lock().unwrap();
        let n = nodes.get_mut("node2").unwrap();
        n.overrides = 1;
        n.override_name = Some("max_connections".into());
        n.overrides_replayed = Some(false);
    }
    let plan = run_to_end(&w).await;
    assert_eq!(plan.state, PlanState::Failed);
    let err = plan.last_error.unwrap();
    assert!(
        err.contains("node2 still runs max_connections") && err.contains("600 s"),
        "{err}"
    );
    assert!(w.restarted().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_dead_coordinator_leaves_an_interrupted_plan_and_a_rerun_does_the_rest() {
    let w = World::new([true, true, true], false);
    let c = w.coordinator();
    let (_, handle) = c.start_with_handle().await.unwrap();
    let handle = handle.unwrap();
    // node2 is restarted and node3 is in its restart when the coordinator dies.
    tokio::time::sleep(Duration::from_secs(20)).await;
    handle.abort();
    let _ = handle.await;
    assert_eq!(w.restarted(), ["node2", "node3"]);
    let record = w.record().unwrap();
    assert_eq!(record.state, PlanState::Running);
    // Fresh: a second run is refused and says why.
    let err = c.start().await.unwrap_err();
    assert!(err.contains("already running"), "{err}");
    tokio::time::sleep(Duration::from_millis(RESTART_PLAN_STALE_MS + 1_000)).await;
    assert_eq!(record.shown_state(w.now_ms()), "interrupted");
    // node3's restart never finished in this world; node2 is done. The
    // rerun plans from what the nodes report now.
    let plan = run_to_end(&w).await;
    assert_eq!(plan.state, PlanState::Done);
    assert_eq!(w.restarted(), ["node2", "node3", "node3", "node1"]);
    assert_eq!(
        names(&plan.steps),
        [
            ("node3", Phase::Standby, StepState::Done),
            ("node1", Phase::Primary, StepState::Done),
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_that_lost_the_record_stops_without_writing() {
    let w = World::new([true, true, true], false);
    let (_, handle) = w.coordinator().start_with_handle().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    // Another run replaced the record.
    let other = RestartPlan {
        id: "other".into(),
        coordinator: "node2".into(),
        state: PlanState::Running,
        started_ms: 1,
        updated_ms: w.now_ms(),
        finished_ms: None,
        primary: "node1".into(),
        timeline: None,
        steps: vec![],
        current: None,
        last_error: None,
    };
    *w.plan.lock().unwrap() = Some((other.clone(), w.bump()));
    handle.unwrap().await.unwrap();
    assert_eq!(w.record(), Some(other));
    assert_eq!(w.restarted(), ["node2"]);
}

#[tokio::test(start_paused = true)]
async fn a_second_start_while_a_plan_runs_is_refused() {
    let w = World::new([true, true, true], false);
    let c = w.coordinator();
    let (_, handle) = c.start_with_handle().await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let err = c.start().await.unwrap_err();
    assert!(
        err.contains("already running") && err.contains("node3"),
        "{err}"
    );
    handle.unwrap().await.unwrap();
    assert_eq!(w.restarted(), ["node2", "node3", "node1"]);
}

#[tokio::test(start_paused = true)]
async fn a_plan_can_be_started_again_after_it_failed() {
    let w = World::new([true, true, true], false);
    *w.fail_restart.lock().unwrap() = Some(("node3".into(), "boom".into()));
    assert_eq!(run_to_end(&w).await.state, PlanState::Failed);
    *w.fail_restart.lock().unwrap() = None;
    let plan = run_to_end(&w).await;
    assert_eq!(plan.state, PlanState::Done);
    // node2 was restarted by the first run and is not planned again.
    assert_eq!(w.restarted(), ["node2", "node3", "node3", "node1"]);
}

#[tokio::test(start_paused = true)]
async fn nothing_pending_starts_nothing_and_writes_nothing() {
    let w = World::new([false, false, false], false);
    let (preview, handle) = w.coordinator().start_with_handle().await.unwrap();
    assert!(preview.steps.is_empty() && handle.is_none());
    assert_eq!(w.record(), None);
    assert!(w.restarted().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_preview_changes_nothing() {
    let w = World::new([true, false, true], false);
    let preview = w.coordinator().preview().await.unwrap();
    assert_eq!(preview.primary, "node1");
    assert_eq!(preview.id, None);
    assert_eq!(preview.timeline, Some(2));
    assert_eq!(
        names(&preview.steps),
        [
            ("node3", Phase::Standby, StepState::Pending),
            ("node1", Phase::Primary, StepState::Pending),
        ]
    );
    assert_eq!(w.record(), None);
    assert!(w.restarted().is_empty());
}

#[tokio::test(start_paused = true)]
async fn pause_mode_and_a_pending_failover_are_refused() {
    let w = World::new([true, true, true], false);
    *w.config.lock().unwrap() = Some(ClusterConfig {
        version: 1,
        data: serde_json::from_value(serde_json::json!({"pause": true})).unwrap(),
    });
    let err = w.coordinator().start().await.unwrap_err();
    assert!(err.contains("pause mode"), "{err}");
    *w.config.lock().unwrap() = None;
    *w.failover.lock().unwrap() = true;
    let err = w.coordinator().preview().await.unwrap_err();
    assert!(err.contains("switchover or failover"), "{err}");
    assert_eq!(w.record(), None);
}

#[tokio::test(start_paused = true)]
async fn an_unhealthy_cluster_is_refused_at_the_start() {
    let w = World::new([true, true, true], false);
    w.nodes.lock().unwrap().get_mut("node3").unwrap().lag = Some(10 << 20);
    let err = w.coordinator().start().await.unwrap_err();
    assert!(
        err.contains("not healthy") && err.contains("node3 has not caught up"),
        "{err}"
    );
    w.nodes.lock().unwrap().remove("node3");
    // node3 is gone from the DCS: the rest is healthy.
    assert!(w.coordinator().preview().await.is_ok());
    assert_eq!(w.record(), None);
}

#[tokio::test(start_paused = true)]
async fn the_heartbeat_keeps_a_long_step_from_looking_interrupted() {
    let w = World::new([true, true, true], false);
    let c = w.coordinator();
    let (_, handle) = c.start_with_handle().await.unwrap();
    let started = w.record().unwrap().updated_ms;
    tokio::time::sleep(Duration::from_secs(8)).await;
    let beat = w.record().unwrap().updated_ms;
    assert!(beat > started, "heartbeat did not write: {started} {beat}");
    handle.unwrap().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_heartbeat_keeps_a_long_wait_of_short_checks_from_looking_interrupted() {
    // A node that does not catch up: the coordinator checks, pauses, checks
    // again; each check and pause is shorter than the heartbeat period.
    let w = World::new([true, true, true], false);
    *w.stay_behind.lock().unwrap() = Some("node2".into());
    let (_, handle) = w.coordinator().start_with_handle().await.unwrap();
    for _ in 0..6 {
        tokio::time::sleep(Duration::from_secs(20)).await;
        let record = w.record().unwrap();
        assert_eq!(record.shown_state(w.now_ms()), "running", "{record:?}");
    }
    handle.unwrap().await.unwrap();
    assert_eq!(w.record().unwrap().state, PlanState::Failed);
}
