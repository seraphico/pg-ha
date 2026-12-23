//! The record of a cluster rolling restart (DCS key `restart_plan`).
//!
//! One coordinator task writes it with compare-and-set on its version, so one
//! plan runs at a time and every node shows the same progress. A running
//! coordinator rewrites it at least every few seconds (`updated_ms`); a running
//! plan that was not updated for [`RESTART_PLAN_STALE_MS`] is shown as
//! `interrupted`, because a dead coordinator cannot write that word itself.

use serde::{Deserialize, Serialize};

/// A running plan not updated for this long is shown as `interrupted`.
pub const RESTART_PLAN_STALE_MS: u64 = 30_000;

/// State as stored. The coordinator writes only these three.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlanState {
    Running,
    Done,
    Failed,
}

/// Why a node is in the plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// A standby that needs the restart before the primary.
    Standby,
    /// The primary, restarted in place.
    Primary,
    /// A standby restarted again after the primary: it still ran with a
    /// raised value that the primary no longer needs.
    StandbyAgain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StepState {
    Pending,
    Running,
    Done,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanStep {
    pub node: String,
    pub phase: Phase,
    pub state: StepState,
}

impl PlanStep {
    pub fn pending(node: &str, phase: Phase) -> Self {
        Self {
            node: node.to_string(),
            phase,
            state: StepState::Pending,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestartPlan {
    pub id: String,
    /// The node whose coordinator task runs the plan.
    pub coordinator: String,
    pub state: PlanState,
    pub started_ms: u64,
    /// Last write by the coordinator (heartbeat or progress).
    pub updated_ms: u64,
    #[serde(default)]
    pub finished_ms: Option<u64>,
    /// The primary and its timeline when the plan started; a change stops the plan.
    pub primary: String,
    #[serde(default)]
    pub timeline: Option<u64>,
    pub steps: Vec<PlanStep>,
    /// Index of the step being run.
    #[serde(default)]
    pub current: Option<usize>,
    #[serde(default)]
    pub last_error: Option<String>,
}

impl RestartPlan {
    /// A running plan whose coordinator has not written for too long.
    pub fn is_stale(&self, now_ms: u64) -> bool {
        self.state == PlanState::Running
            && now_ms.saturating_sub(self.updated_ms) > RESTART_PLAN_STALE_MS
    }

    /// A plan whose coordinator is presumed alive.
    pub fn is_live(&self, now_ms: u64) -> bool {
        self.state == PlanState::Running && !self.is_stale(now_ms)
    }

    /// Seconds until a silent running plan counts as interrupted.
    pub fn seconds_until_stale(&self, now_ms: u64) -> u64 {
        (self.updated_ms + RESTART_PLAN_STALE_MS)
            .saturating_sub(now_ms)
            .div_ceil(1000)
    }

    /// State for display: `running`, `done`, `failed` or `interrupted`.
    pub fn shown_state(&self, now_ms: u64) -> &'static str {
        match self.state {
            PlanState::Running if self.is_stale(now_ms) => "interrupted",
            PlanState::Running => "running",
            PlanState::Done => "done",
            PlanState::Failed => "failed",
        }
    }

    /// The record as served by `GET /cluster`, with the derived state.
    pub fn to_api_json(&self, now_ms: u64) -> serde_json::Value {
        let mut v = serde_json::to_value(self).unwrap_or_default();
        v["state"] = serde_json::json!(self.shown_state(now_ms));
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(state: PlanState, updated_ms: u64) -> RestartPlan {
        RestartPlan {
            id: "p1".into(),
            coordinator: "node1".into(),
            state,
            started_ms: 1_000,
            updated_ms,
            finished_ms: None,
            primary: "node1".into(),
            timeline: Some(3),
            steps: vec![
                PlanStep::pending("node2", Phase::Standby),
                PlanStep::pending("node1", Phase::Primary),
            ],
            current: Some(0),
            last_error: None,
        }
    }

    #[test]
    fn serde_round_trip_uses_snake_case_names() {
        let p = plan(PlanState::Running, 5_000);
        let json = serde_json::to_value(&p).unwrap();
        assert_eq!(json["state"], "running");
        assert_eq!(json["steps"][1]["phase"], "primary");
        assert_eq!(json["steps"][0]["state"], "pending");
        let back: RestartPlan = serde_json::from_value(json).unwrap();
        assert_eq!(back, p);
        let again = PlanStep::pending("n", Phase::StandbyAgain);
        assert_eq!(
            serde_json::to_value(&again).unwrap()["phase"],
            "standby_again"
        );
    }

    #[test]
    fn optional_fields_may_be_missing() {
        let back: RestartPlan = serde_json::from_str(
            r#"{"id":"x","coordinator":"n","state":"done","started_ms":1,"updated_ms":2,
                "primary":"n","steps":[]}"#,
        )
        .unwrap();
        assert_eq!(back.current, None);
        assert_eq!(back.timeline, None);
        assert_eq!(back.last_error, None);
    }

    #[test]
    fn a_silent_running_plan_is_interrupted() {
        let p = plan(PlanState::Running, 10_000);
        assert!(p.is_live(10_000 + RESTART_PLAN_STALE_MS));
        assert_eq!(p.shown_state(10_000 + RESTART_PLAN_STALE_MS), "running");
        assert!(p.is_stale(10_001 + RESTART_PLAN_STALE_MS));
        assert!(!p.is_live(10_001 + RESTART_PLAN_STALE_MS));
        assert_eq!(p.shown_state(10_001 + RESTART_PLAN_STALE_MS), "interrupted");
        assert_eq!(p.seconds_until_stale(10_000), 30);
        assert_eq!(p.seconds_until_stale(100_000), 0);
    }

    #[test]
    fn finished_plans_are_never_interrupted() {
        for (state, shown) in [(PlanState::Done, "done"), (PlanState::Failed, "failed")] {
            let p = plan(state, 0);
            assert!(!p.is_stale(10_000_000));
            assert!(!p.is_live(10_000_000));
            assert_eq!(p.shown_state(10_000_000), shown);
        }
    }

    #[test]
    fn api_json_carries_the_derived_state() {
        let p = plan(PlanState::Running, 0);
        assert_eq!(p.to_api_json(1_000_000)["state"], "interrupted");
        assert_eq!(p.to_api_json(1_000)["state"], "running");
    }
}
