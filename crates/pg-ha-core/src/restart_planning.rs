//! Pure logic of the cluster rolling restart: what the nodes report
//! ([`NodeView`]), when a plan is refused, the restart order and the health
//! check between steps. No I/O; the coordinator in `rolling_restart` calls it.

use crate::cluster::{Cluster, SyncKind};
use crate::restart_plan::{Phase, PlanStep, StepState};

/// Replication lag allowed between steps when `/config` sets no
/// `maximum_lag_on_failover` (the value `pg-ha` writes at bootstrap).
pub const DEFAULT_MAX_LAG_BYTES: u64 = 1_048_576;

/// What one node reports at `GET /node`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeView {
    pub name: String,
    pub role: String,
    pub state: String,
    pub pending_restart: bool,
    /// Number of parameters the node runs with a raised value.
    pub overrides: usize,
    /// First such parameter, for messages.
    pub override_name: Option<String>,
    pub overrides_replayed: Option<bool>,
    pub insufficient: bool,
    pub replay_stuck: bool,
    pub in_recovery: Option<bool>,
    pub lag: Option<u64>,
    pub timeline: Option<u64>,
}

impl NodeView {
    /// Parse a `GET /node` body.
    pub fn from_node_json(v: &serde_json::Value) -> Result<Self, String> {
        let text = |key: &str| {
            v.get(key)
                .and_then(|x| x.as_str())
                .map(str::to_string)
                .ok_or_else(|| format!("the answer has no `{key}`"))
        };
        let flag = |key: &str| v.get(key).and_then(|x| x.as_bool()).unwrap_or(false);
        let overrides = v
            .get("parameter_overrides")
            .and_then(|x| x.as_array())
            .map(Vec::as_slice)
            .unwrap_or_default();
        Ok(Self {
            name: text("name")?,
            role: text("role")?,
            state: text("state")?,
            pending_restart: flag("pending_restart"),
            overrides: overrides.len(),
            override_name: overrides
                .first()
                .and_then(|o| o.get("name"))
                .and_then(|n| n.as_str())
                .map(str::to_string),
            overrides_replayed: v.get("overrides_replayed").and_then(|x| x.as_bool()),
            insufficient: v
                .get("insufficient_parameters")
                .is_some_and(|x| !x.is_null()),
            replay_stuck: flag("replay_stuck"),
            in_recovery: v.get("pg_in_recovery").and_then(|x| x.as_bool()),
            lag: v.get("replication_lag_bytes").and_then(|x| x.as_u64()),
            timeline: v.get("timeline").and_then(|x| x.as_u64()),
        })
    }
}

/// Why a health check failed. `Changed` cannot heal by waiting.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GateFailure {
    /// The cluster is not what the plan was made for (another primary).
    Changed(String),
    /// Not healthy yet; may heal while the coordinator waits.
    Waiting(String),
}

impl GateFailure {
    pub fn message(&self) -> &str {
        match self {
            Self::Changed(m) | Self::Waiting(m) => m,
        }
    }
}

/// Lag limit between steps: the cluster's `maximum_lag_on_failover`.
pub fn max_lag(cluster: &Cluster) -> u64 {
    cluster
        .config
        .as_ref()
        .and_then(|c| c.data.get("maximum_lag_on_failover"))
        .and_then(|v| v.as_u64())
        .unwrap_or(DEFAULT_MAX_LAG_BYTES)
}

/// Does the quorum state need to be settled between steps?
pub fn needs_settled_quorum(cluster: &Cluster) -> bool {
    cluster
        .sync_state
        .as_ref()
        .is_some_and(|s| s.kind == SyncKind::Quorum && !s.sync_standby_names().is_empty())
}

/// Reasons from the DCS that forbid a plan, in plain words. A scheduled
/// switchover that was sent to another node is held in that node's memory and
/// cannot be seen here; a pending failover request can.
pub fn refusal(cluster: &Cluster, now_ms: u64) -> Option<String> {
    let paused = cluster
        .config
        .as_ref()
        .and_then(|c| c.data.get("pause"))
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    if paused {
        return Some(
            "The cluster is in pause mode. Turn pause off (pg-ha-ctl resume) and run the command again."
                .into(),
        );
    }
    if cluster.failover.is_some() {
        return Some(
            "A switchover or failover request is pending. Wait until it is finished.".into(),
        );
    }
    if cluster.recovery.is_some() {
        return Some("A quorum recovery is in progress. Wait until it is finished.".into());
    }
    if cluster.leader.is_none() {
        return Some("The cluster has no leader.".into());
    }
    if let Some((plan, _)) = &cluster.restart_plan
        && plan.is_live(now_ms)
    {
        return Some(format!(
            "A rolling restart started by {} is already running. If that node is down, the plan counts as interrupted in {} s and the command can be run again.",
            plan.coordinator,
            plan.seconds_until_stale(now_ms)
        ));
    }
    None
}

fn human_bytes(b: u64) -> String {
    if b >= 1 << 20 {
        format!("{} MB", b >> 20)
    } else if b >= 1 << 10 {
        format!("{} kB", b >> 10)
    } else {
        format!("{b} bytes")
    }
}

/// Is the cluster healthy enough for the next step? Exactly the leader of
/// the DCS is `primary` (and `timeline` is unchanged, when known), it runs
/// as a primary, every other node runs as a replaying standby with a known
/// lag within `max_lag`, and (`sync_settled`, when asked for) the quorum
/// state is settled.
pub fn health_gate(
    views: &[NodeView],
    leader: Option<&str>,
    primary: &str,
    timeline: Option<u64>,
    max_lag: u64,
    sync_settled: Option<bool>,
) -> Result<(), GateFailure> {
    match leader {
        None => {
            return Err(GateFailure::Waiting("the cluster has no leader".into()));
        }
        Some(l) if l != primary => {
            return Err(GateFailure::Changed(format!(
                "the primary changed from {primary} to {l}; plan stopped"
            )));
        }
        Some(_) => {}
    }
    let Some(p) = views.iter().find(|v| v.name == primary) else {
        return Err(GateFailure::Waiting(format!("{primary} did not answer")));
    };
    if let (Some(expected), Some(now)) = (timeline, p.timeline)
        && expected != now
    {
        return Err(GateFailure::Changed(format!(
            "the timeline of the primary {primary} changed from {expected} to {now}; plan stopped"
        )));
    }
    if p.role != "primary" || p.state != "running" || p.in_recovery == Some(true) {
        return Err(GateFailure::Waiting(format!(
            "{primary} is not a running primary yet (role {}, state {})",
            p.role, p.state
        )));
    }
    for v in views.iter().filter(|v| v.name != primary) {
        let n = &v.name;
        if v.state != "running" {
            return Err(GateFailure::Waiting(format!(
                "{n} is not running (state {})",
                v.state
            )));
        }
        if v.role == "primary" || v.in_recovery == Some(false) {
            return Err(GateFailure::Changed(format!(
                "{n} is writable although {primary} is the primary; plan stopped"
            )));
        }
        if v.insufficient {
            return Err(GateFailure::Waiting(format!(
                "{n} cannot start with its current parameter values"
            )));
        }
        if v.replay_stuck {
            return Err(GateFailure::Waiting(format!(
                "{n} has stopped replaying WAL"
            )));
        }
        if v.in_recovery != Some(true) {
            return Err(GateFailure::Waiting(format!("{n} is not replaying yet")));
        }
        match v.lag {
            None => {
                return Err(GateFailure::Waiting(format!(
                    "the replication lag of {n} is not known yet"
                )));
            }
            Some(l) if l > max_lag => {
                return Err(GateFailure::Waiting(format!(
                    "{n} has not caught up: lag {} (limit {})",
                    human_bytes(l),
                    human_bytes(max_lag)
                )));
            }
            Some(_) => {}
        }
    }
    if sync_settled == Some(false) {
        return Err(GateFailure::Waiting(
            "the synchronous replication state is not settled yet".into(),
        ));
    }
    Ok(())
}

/// Steps known before anything runs, from what the nodes report now:
/// standbys that need the restart before the primary (not in `/sync` first,
/// then `/sync` members, by name), the primary if it is pending (a primary
/// that still carries an override from an earlier failover is pending), and
/// standbys that already run with an override: restarting them before the
/// primary only recreates it, so they come last. Standbys that need a second
/// restart because of this plan are added by [`add_second_restarts`].
pub fn build_plan(views: &[NodeView], primary: &str, sync_names: &[&str]) -> Vec<PlanStep> {
    let in_sync = |n: &str| sync_names.iter().any(|s| s.eq_ignore_ascii_case(n));
    let mut first: Vec<&NodeView> = views
        .iter()
        .filter(|v| v.name != primary && v.pending_restart && v.overrides == 0)
        .collect();
    first.sort_by(|a, b| (in_sync(&a.name), &a.name).cmp(&(in_sync(&b.name), &b.name)));
    let mut steps: Vec<PlanStep> = first
        .iter()
        .map(|v| PlanStep::pending(&v.name, Phase::Standby))
        .collect();
    if views.iter().any(|v| v.name == primary && v.pending_restart) {
        steps.push(PlanStep::pending(primary, Phase::Primary));
    }
    let second = add_second_restarts(views, primary, &steps);
    steps.extend(second);
    steps
}

/// Standbys that still run with an override and have no second-restart step
/// yet. After the primary, a standby that was restarted but kept a lowered
/// value at its old level is one of them; it is restarted again once it has
/// replayed the primary's values. Returns the steps to append.
pub fn add_second_restarts(views: &[NodeView], primary: &str, steps: &[PlanStep]) -> Vec<PlanStep> {
    let mut names: Vec<&str> = views
        .iter()
        .filter(|v| v.name != primary && v.pending_restart && v.overrides > 0)
        .filter(|v| {
            !steps
                .iter()
                .any(|s| s.node == v.name && s.phase == Phase::StandbyAgain)
        })
        .map(|v| v.name.as_str())
        .collect();
    names.sort_unstable();
    names
        .into_iter()
        .map(|n| PlanStep::pending(n, Phase::StandbyAgain))
        .collect()
}

/// A plan has nothing left to run.
pub fn finished(steps: &[PlanStep]) -> bool {
    steps.iter().all(|s| s.state == StepState::Done)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::{Failover, Leader, Recovery, RecoverySnapshot, SyncState};
    use crate::restart_plan::{PlanState, RESTART_PLAN_STALE_MS, RestartPlan};

    fn view(name: &str, role: &str, pending: bool, overrides: usize) -> NodeView {
        NodeView {
            name: name.into(),
            role: role.into(),
            state: "running".into(),
            pending_restart: pending,
            overrides,
            override_name: (overrides > 0).then(|| "max_connections".to_string()),
            overrides_replayed: (overrides > 0).then_some(false),
            insufficient: false,
            replay_stuck: false,
            in_recovery: Some(role != "primary"),
            lag: (role != "primary").then_some(0),
            timeline: Some(2),
        }
    }
    fn primary(name: &str, pending: bool, overrides: usize) -> NodeView {
        view(name, "primary", pending, overrides)
    }
    fn standby(name: &str, pending: bool, overrides: usize) -> NodeView {
        view(name, "replica", pending, overrides)
    }
    fn steps_of(steps: &[PlanStep]) -> Vec<(String, Phase)> {
        steps.iter().map(|s| (s.node.clone(), s.phase)).collect()
    }
    fn s(n: &str, p: Phase) -> (String, Phase) {
        (n.to_string(), p)
    }
    fn cluster() -> Cluster {
        Cluster {
            leader: Some(Leader {
                name: "node1".into(),
                version: 1,
            }),
            ..Default::default()
        }
    }
    fn config(data: serde_json::Value) -> Option<crate::cluster::ClusterConfig> {
        Some(crate::cluster::ClusterConfig {
            version: 1,
            data: serde_json::from_value(data).unwrap(),
        })
    }

    // ---- plan computation ----

    #[test]
    fn raise_restarts_the_standbys_then_the_primary() {
        let views = [
            primary("node1", true, 0),
            standby("node2", true, 0),
            standby("node3", true, 0),
        ];
        let plan = build_plan(&views, "node1", &[]);
        assert_eq!(
            steps_of(&plan),
            [
                s("node2", Phase::Standby),
                s("node3", Phase::Standby),
                s("node1", Phase::Primary)
            ]
        );
    }

    #[test]
    fn lower_starts_with_the_same_steps_and_second_restarts_come_after_the_primary() {
        // Before anything ran: the same first two groups as for a raise.
        let views = [
            primary("node1", true, 0),
            standby("node2", true, 0),
            standby("node3", true, 0),
        ];
        let mut plan = build_plan(&views, "node1", &[]);
        assert_eq!(plan.len(), 3);
        // After the first group both standbys still run the old value (held);
        // after the primary the coordinator adds their second restart.
        let after = [
            primary("node1", false, 0),
            standby("node2", true, 1),
            standby("node3", true, 1),
        ];
        let extra = add_second_restarts(&after, "node1", &plan);
        assert_eq!(
            steps_of(&extra),
            [
                s("node2", Phase::StandbyAgain),
                s("node3", Phase::StandbyAgain)
            ]
        );
        plan.extend(extra);
        // Asking again adds nothing.
        assert!(add_second_restarts(&after, "node1", &plan).is_empty());
    }

    #[test]
    fn mixed_change_restarts_only_nodes_that_are_pending() {
        let views = [
            primary("node1", true, 0),
            standby("node2", false, 0),
            standby("node3", true, 0),
        ];
        assert_eq!(
            steps_of(&build_plan(&views, "node1", &[])),
            [s("node3", Phase::Standby), s("node1", Phase::Primary)]
        );
    }

    #[test]
    fn a_primary_with_an_override_is_restarted_and_standbys_without_one_go_first() {
        let views = [
            standby("node1", true, 0),
            primary("node2", true, 1),
            standby("node3", true, 0),
        ];
        assert_eq!(
            steps_of(&build_plan(&views, "node2", &[])),
            [
                s("node1", Phase::Standby),
                s("node3", Phase::Standby),
                s("node2", Phase::Primary)
            ]
        );
    }

    #[test]
    fn a_standby_that_already_runs_an_override_goes_after_the_primary_only() {
        let views = [
            primary("node1", true, 0),
            standby("node2", true, 1),
            standby("node3", true, 0),
        ];
        assert_eq!(
            steps_of(&build_plan(&views, "node1", &[])),
            [
                s("node3", Phase::Standby),
                s("node1", Phase::Primary),
                s("node2", Phase::StandbyAgain)
            ]
        );
    }

    #[test]
    fn without_a_pending_primary_second_restarts_still_follow_the_first_group() {
        let views = [
            primary("node1", false, 0),
            standby("node2", true, 1),
            standby("node3", true, 0),
        ];
        assert_eq!(
            steps_of(&build_plan(&views, "node1", &[])),
            [s("node3", Phase::Standby), s("node2", Phase::StandbyAgain)]
        );
    }

    #[test]
    fn nothing_pending_gives_an_empty_plan() {
        let views = [
            primary("node1", false, 0),
            standby("node2", false, 0),
            standby("node3", false, 0),
        ];
        assert!(build_plan(&views, "node1", &[]).is_empty());
    }

    #[test]
    fn sync_members_are_restarted_last_among_the_standbys() {
        let views = [
            primary("node1", true, 0),
            standby("node2", true, 0),
            standby("node3", true, 0),
            standby("node4", true, 0),
        ];
        // node2 is a sync member: node3 and node4 first, ties by name.
        let plan = build_plan(&views, "node1", &["node2"]);
        assert_eq!(
            steps_of(&plan),
            [
                s("node3", Phase::Standby),
                s("node4", Phase::Standby),
                s("node2", Phase::Standby),
                s("node1", Phase::Primary)
            ]
        );
        assert!(plan.iter().all(|p| p.state == StepState::Pending));
    }

    #[test]
    fn finished_means_every_step_is_done() {
        let mut plan = build_plan(&[primary("node1", true, 0)], "node1", &[]);
        assert!(!finished(&plan));
        plan[0].state = StepState::Done;
        assert!(finished(&plan));
        assert!(finished(&[]));
    }

    // ---- refusals ----

    #[test]
    fn a_plain_cluster_is_not_refused() {
        assert_eq!(refusal(&cluster(), 1_000), None);
    }

    #[test]
    fn pause_mode_is_refused() {
        let mut c = cluster();
        c.config = config(serde_json::json!({"pause": true}));
        let msg = refusal(&c, 0).unwrap();
        assert!(msg.contains("pause mode"), "{msg}");
        c.config = config(serde_json::json!({"pause": false}));
        assert_eq!(refusal(&c, 0), None);
    }

    #[test]
    fn a_pending_failover_is_refused() {
        let mut c = cluster();
        c.failover = Some(Failover {
            leader: Some("node1".into()),
            candidate: None,
            scheduled_at: None,
        });
        assert!(refusal(&c, 0).unwrap().contains("switchover or failover"));
    }

    #[test]
    fn a_recovery_grant_is_refused() {
        let mut c = cluster();
        c.recovery = Some(Recovery {
            candidate: "node2".into(),
            lost: vec!["node1".into()],
            snapshot: RecoverySnapshot {
                sync_leader: "node1".into(),
                voters: vec!["node2".into()],
                quorum: 1,
                timeline: None,
                timeline_version: None,
            },
            timeline_loss: false,
            named_online: false,
            digest: "d".into(),
            created_by: "node2".into(),
            pg_ha_version: "0".into(),
            expire_at_ms: None,
        });
        assert!(refusal(&c, 0).unwrap().contains("recovery"));
    }

    #[test]
    fn a_cluster_without_a_leader_is_refused() {
        let c = Cluster::default();
        assert!(refusal(&c, 0).unwrap().contains("no leader"));
    }

    fn plan_record(state: PlanState, updated_ms: u64) -> RestartPlan {
        RestartPlan {
            id: "p".into(),
            coordinator: "node3".into(),
            state,
            started_ms: 0,
            updated_ms,
            finished_ms: None,
            primary: "node1".into(),
            timeline: None,
            steps: vec![],
            current: None,
            last_error: None,
        }
    }

    #[test]
    fn a_live_plan_is_refused_with_the_seconds_left_and_a_stale_or_finished_one_is_not() {
        let mut c = cluster();
        c.restart_plan = Some((plan_record(PlanState::Running, 10_000), 4));
        let msg = refusal(&c, 20_000).unwrap();
        assert!(msg.contains("node3") && msg.contains("20 s"), "{msg}");
        assert_eq!(refusal(&c, 10_001 + RESTART_PLAN_STALE_MS), None);
        c.restart_plan = Some((plan_record(PlanState::Failed, 10_000), 4));
        assert_eq!(refusal(&c, 20_000), None);
        c.restart_plan = Some((plan_record(PlanState::Done, 10_000), 4));
        assert_eq!(refusal(&c, 20_000), None);
    }

    #[test]
    fn the_lag_limit_comes_from_the_config_or_the_default() {
        let mut c = cluster();
        assert_eq!(max_lag(&c), DEFAULT_MAX_LAG_BYTES);
        c.config = config(serde_json::json!({"maximum_lag_on_failover": 2048}));
        assert_eq!(max_lag(&c), 2048);
        c.config = config(serde_json::json!({"maximum_lag_on_failover": null}));
        assert_eq!(max_lag(&c), DEFAULT_MAX_LAG_BYTES);
    }

    #[test]
    fn only_a_quorum_sync_value_needs_a_settled_state() {
        let mut c = cluster();
        assert!(!needs_settled_quorum(&c));
        let mut sync = SyncState {
            leader: "node1".into(),
            sync_standby: Some("node2,node3".into()),
            quorum: 1,
            kind: SyncKind::Priority,
        };
        c.sync_state = Some(sync.clone());
        assert!(!needs_settled_quorum(&c));
        sync.kind = SyncKind::Quorum;
        c.sync_state = Some(sync);
        assert!(needs_settled_quorum(&c));
    }

    // ---- health gate ----

    fn healthy() -> Vec<NodeView> {
        vec![
            primary("node1", false, 0),
            standby("node2", false, 0),
            standby("node3", false, 0),
        ]
    }
    fn gate(views: &[NodeView]) -> Result<(), GateFailure> {
        health_gate(views, Some("node1"), "node1", Some(2), 1000, None)
    }

    #[test]
    fn a_healthy_cluster_passes() {
        assert_eq!(gate(&healthy()), Ok(()));
    }

    #[test]
    fn a_changed_primary_stops_the_plan() {
        let err = health_gate(&healthy(), Some("node2"), "node1", Some(2), 1000, None);
        assert_eq!(
            err,
            Err(GateFailure::Changed(
                "the primary changed from node1 to node2; plan stopped".into()
            ))
        );
        let none = health_gate(&healthy(), None, "node1", Some(2), 1000, None);
        assert!(matches!(none, Err(GateFailure::Waiting(_))));
    }

    #[test]
    fn a_changed_timeline_stops_the_plan() {
        let mut v = healthy();
        v[0].timeline = Some(3);
        let err = gate(&v).unwrap_err();
        assert!(
            matches!(&err, GateFailure::Changed(m) if m.contains("from 2 to 3")),
            "{err:?}"
        );
        // Unknown on either side is not a change.
        v[0].timeline = None;
        assert_eq!(gate(&v), Ok(()));
        assert_eq!(
            health_gate(&healthy(), Some("node1"), "node1", None, 1000, None),
            Ok(())
        );
    }

    #[test]
    fn a_second_writable_node_stops_the_plan() {
        let mut v = healthy();
        v[1].role = "primary".into();
        assert!(matches!(gate(&v), Err(GateFailure::Changed(_))));
    }

    #[test]
    fn a_standby_that_is_down_or_cannot_start_waits() {
        let mut v = healthy();
        v[1].state = "stopped".into();
        assert!(
            gate(&v)
                .unwrap_err()
                .message()
                .contains("node2 is not running")
        );
        let mut v = healthy();
        v[2].insufficient = true;
        assert!(
            gate(&v)
                .unwrap_err()
                .message()
                .contains("node3 cannot start")
        );
        let mut v = healthy();
        v[2].replay_stuck = true;
        assert!(
            gate(&v)
                .unwrap_err()
                .message()
                .contains("stopped replaying")
        );
        let mut v = healthy();
        v[2].in_recovery = None;
        assert!(gate(&v).unwrap_err().message().contains("not replaying"));
    }

    #[test]
    fn lag_must_be_known_and_within_the_limit() {
        let mut v = healthy();
        v[1].lag = None;
        assert!(gate(&v).unwrap_err().message().contains("not known"));
        v[1].lag = Some(1000);
        assert_eq!(gate(&v), Ok(()));
        v[1].lag = Some(5 << 20);
        let m = gate(&v).unwrap_err();
        assert!(
            m.message().contains("node2 has not caught up") && m.message().contains("5 MB"),
            "{m:?}"
        );
    }

    #[test]
    fn the_primary_must_run_as_primary() {
        let mut v = healthy();
        v[0].state = "starting".into();
        assert!(
            gate(&v)
                .unwrap_err()
                .message()
                .contains("not a running primary")
        );
        let mut v = healthy();
        v[0].in_recovery = Some(true);
        assert!(matches!(gate(&v), Err(GateFailure::Waiting(_))));
        assert!(matches!(
            health_gate(&healthy()[1..], Some("node1"), "node1", None, 1, None),
            Err(GateFailure::Waiting(m)) if m.contains("did not answer")
        ));
    }

    #[test]
    fn an_unsettled_quorum_waits() {
        let ok = health_gate(
            &healthy(),
            Some("node1"),
            "node1",
            Some(2),
            1000,
            Some(true),
        );
        assert_eq!(ok, Ok(()));
        let err = health_gate(
            &healthy(),
            Some("node1"),
            "node1",
            Some(2),
            1000,
            Some(false),
        );
        assert!(err.unwrap_err().message().contains("not settled"));
    }

    // ---- /node parsing ----

    #[test]
    fn parses_a_node_body() {
        let body = serde_json::json!({
            "name": "node2", "role": "replica", "state": "running",
            "pending_restart": true, "pg_in_recovery": true,
            "replication_lag_bytes": 64, "timeline": 4, "replay_stuck": false,
            "parameter_overrides": [{"name": "max_connections", "configured": 50, "running": 100}],
            "overrides_replayed": false, "insufficient_parameters": null,
            "paused": false, "next_step": "x"
        });
        let v = NodeView::from_node_json(&body).unwrap();
        assert_eq!(v.name, "node2");
        assert!(v.pending_restart && !v.insufficient && !v.replay_stuck);
        assert_eq!(
            (v.overrides, v.override_name.as_deref()),
            (1, Some("max_connections"))
        );
        assert_eq!(v.overrides_replayed, Some(false));
        assert_eq!(
            (v.lag, v.timeline, v.in_recovery),
            (Some(64), Some(4), Some(true))
        );
    }

    #[test]
    fn parses_a_sparse_node_body_and_rejects_one_without_a_name() {
        let body = serde_json::json!({
            "name": "node1", "role": "primary", "state": "running",
            "replication_lag_bytes": null, "timeline": null, "pg_in_recovery": null,
            "insufficient_parameters": {"name": "max_connections", "configured": 1, "required": 2}
        });
        let v = NodeView::from_node_json(&body).unwrap();
        assert!(v.insufficient && !v.pending_restart);
        assert_eq!((v.lag, v.in_recovery, v.overrides), (None, None, 0));
        assert!(NodeView::from_node_json(&serde_json::json!({"role": "primary"})).is_err());
    }
}
