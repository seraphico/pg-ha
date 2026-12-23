//! The coordinator of a cluster rolling restart.
//!
//! It runs as its own task, not in the HA loop: a plan lasts minutes, and the
//! loop must keep renewing the leader lock (the coordinating node may be the
//! primary). It restarts nodes through each node's own `POST /restart`, checks
//! the cluster after every step, and stops at the first problem without
//! rolling anything back. The plan record in the DCS (`restart_plan`) is
//! written with compare-and-set; a failed write means another run took over,
//! and this run ends without writing again.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tokio::time::Instant;
use tracing::{info, warn};

use crate::cluster::{Cluster, Member};
use crate::dcs::DcsAdapter;
use crate::restart_plan::{Phase, PlanState, PlanStep, RestartPlan, StepState};
use crate::restart_planning::{
    GateFailure, NodeView, add_second_restarts, build_plan, health_gate, max_lag,
    needs_settled_quorum, refusal,
};

/// How the coordinator reaches the other nodes (their REST API).
#[async_trait]
pub trait RestartPeers: Send + Sync {
    /// `GET /node` of a member.
    async fn observe(&self, member: &Member) -> Result<NodeView, String>;
    /// `sync.settled` of the member's `GET /cluster`; `None` when unknown.
    async fn sync_settled(&self, member: &Member) -> Option<bool>;
    /// `POST /restart` of a member; returns after PostgreSQL has restarted.
    async fn restart(&self, member: &Member) -> Result<(), String>;
}

/// The three DCS calls the coordinator needs.
#[async_trait]
pub trait PlanStore: Send + Sync {
    async fn cluster(&self) -> Result<Cluster, String>;
    async fn read_plan(&self) -> Result<Option<(RestartPlan, u64)>, String>;
    async fn write_plan(&self, plan: &RestartPlan, expected: Option<u64>) -> Result<bool, String>;
}

/// [`PlanStore`] over the DCS adapter.
pub struct DcsPlanStore(pub Arc<dyn DcsAdapter>);

#[async_trait]
impl PlanStore for DcsPlanStore {
    async fn cluster(&self) -> Result<Cluster, String> {
        self.0
            .get_cluster()
            .await
            .map_err(|e| format!("the DCS could not be read: {e}"))
    }
    async fn read_plan(&self) -> Result<Option<(RestartPlan, u64)>, String> {
        self.0
            .read_restart_plan()
            .await
            .map_err(|e| format!("the DCS could not be read: {e}"))
    }
    async fn write_plan(&self, plan: &RestartPlan, expected: Option<u64>) -> Result<bool, String> {
        self.0
            .write_restart_plan(plan, expected)
            .await
            .map_err(|e| format!("the DCS could not be written: {e}"))
    }
}

/// The part of the coordinator the REST API calls.
#[async_trait]
pub trait ClusterRestart: Send + Sync {
    /// The plan as it would run now, or why it is refused. Writes nothing.
    async fn preview(&self) -> Result<PlanPreview, String>;
    /// Start the plan in the background. With nothing to restart nothing is
    /// started and the preview has no steps.
    async fn start(&self) -> Result<PlanPreview, String>;
}

/// A plan before or at its start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanPreview {
    /// Id of the stored plan; None for a preview and for an empty plan.
    pub id: Option<String>,
    pub primary: String,
    pub timeline: Option<u64>,
    pub steps: Vec<PlanStep>,
}

/// Waits of the run loop.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// How long the cluster may take to become healthy after a step.
    pub health_wait: Duration,
    /// How long a standby may take to replay the primary's new values.
    pub replay_wait: Duration,
    /// Pause between two observations.
    pub poll: Duration,
    /// The plan record is rewritten at least this often.
    pub heartbeat: Duration,
    /// The cluster must stay healthy this long before the next step; the
    /// answers of a node that just restarted can be one HA cycle old.
    pub stable: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            health_wait: Duration::from_secs(300),
            replay_wait: Duration::from_secs(600),
            poll: Duration::from_secs(2),
            heartbeat: Duration::from_secs(5),
            stable: Duration::from_secs(6),
        }
    }
}

type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

fn system_clock() -> Clock {
    Arc::new(|| {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    })
}

/// Why a run ended early.
#[derive(Debug)]
enum Stop {
    /// A problem to report: written to the plan as `failed`.
    Failed(String),
    /// The record is not ours any more (or cannot be read back); end quietly.
    Gone(String),
}

#[derive(Clone)]
pub struct Coordinator {
    store: Arc<dyn PlanStore>,
    peers: Arc<dyn RestartPeers>,
    self_name: String,
    timing: Timing,
    clock: Clock,
}

impl Coordinator {
    pub fn new(dcs: Arc<dyn DcsAdapter>, peers: Arc<dyn RestartPeers>, self_name: String) -> Self {
        Self::with_parts(
            Arc::new(DcsPlanStore(dcs)),
            peers,
            self_name,
            Timing::default(),
            system_clock(),
        )
    }

    pub fn with_parts(
        store: Arc<dyn PlanStore>,
        peers: Arc<dyn RestartPeers>,
        self_name: String,
        timing: Timing,
        clock: Clock,
    ) -> Self {
        Self {
            store,
            peers,
            self_name,
            timing,
            clock,
        }
    }

    fn now(&self) -> u64 {
        (self.clock)()
    }

    /// Everything the nodes report: the DCS view plus a `/node` answer of
    /// every member and of every name in `expected` (a member whose record
    /// expired while it restarts must still be seen as missing).
    async fn observe_all(&self, expected: &[String]) -> Result<(Cluster, Vec<NodeView>), String> {
        let cluster = self.store.cluster().await?;
        let mut names: Vec<String> = expected.to_vec();
        for m in &cluster.members {
            if !names.contains(&m.name) {
                names.push(m.name.clone());
            }
        }
        let mut views = Vec::with_capacity(names.len());
        for n in &names {
            let Some(member) = cluster.get_member(n) else {
                return Err(format!("{n} is not registered in the cluster"));
            };
            let view = self
                .peers
                .observe(member)
                .await
                .map_err(|e| format!("{n} cannot be reached: {e}"))?;
            views.push(view);
        }
        Ok((cluster, views))
    }

    /// One health check of the whole cluster.
    async fn gate_now(
        &self,
        expected: &[String],
        primary: &str,
        timeline: Option<u64>,
    ) -> Result<(), GateFailure> {
        let (cluster, views) = self
            .observe_all(expected)
            .await
            .map_err(GateFailure::Waiting)?;
        let settled = if needs_settled_quorum(&cluster) {
            match cluster.get_member(primary) {
                Some(m) => Some(self.peers.sync_settled(m).await.unwrap_or(false)),
                None => Some(false),
            }
        } else {
            None
        };
        health_gate(
            &views,
            cluster.leader.as_ref().map(|l| l.name.as_str()),
            primary,
            timeline,
            max_lag(&cluster),
            settled,
        )
    }

    /// The plan for the cluster as it is now.
    async fn compute(&self) -> Result<(Cluster, PlanPreview, Vec<String>), String> {
        let cluster = self.store.cluster().await?;
        if let Some(why) = refusal(&cluster, self.now()) {
            return Err(why);
        }
        let primary = cluster
            .leader
            .as_ref()
            .map(|l| l.name.clone())
            .ok_or_else(|| "The cluster has no leader.".to_string())?;
        let (cluster, views) = self
            .observe_all(&[])
            .await
            .map_err(|e| format!("The cluster is not ready for a rolling restart: {e}."))?;
        let timeline = views
            .iter()
            .find(|v| v.name == primary)
            .and_then(|v| v.timeline);
        let settled = if needs_settled_quorum(&cluster) {
            match cluster.get_member(&primary) {
                Some(m) => Some(self.peers.sync_settled(m).await.unwrap_or(false)),
                None => Some(false),
            }
        } else {
            None
        };
        health_gate(
            &views,
            cluster.leader.as_ref().map(|l| l.name.as_str()),
            &primary,
            None,
            max_lag(&cluster),
            settled,
        )
        .map_err(|f| {
            format!(
                "The cluster is not healthy, nothing was restarted: {}.",
                f.message()
            )
        })?;
        let sync_names: Vec<&str> = cluster
            .sync_state
            .as_ref()
            .map(|s| s.sync_standby_names())
            .unwrap_or_default();
        let steps = build_plan(&views, &primary, &sync_names);
        let expected = views.iter().map(|v| v.name.clone()).collect();
        Ok((
            cluster,
            PlanPreview {
                id: None,
                primary,
                timeline,
                steps,
            },
            expected,
        ))
    }

    /// [`ClusterRestart::start`] that also returns the run, so a test can
    /// drop it like a dying coordinator.
    pub async fn start_with_handle(
        &self,
    ) -> Result<(PlanPreview, Option<tokio::task::JoinHandle<()>>), String> {
        let (cluster, mut preview, expected) = self.compute().await?;
        if preview.steps.is_empty() {
            return Ok((preview, None));
        }
        let now = self.now();
        let plan = RestartPlan {
            id: format!("{now}-{}", self.self_name),
            coordinator: self.self_name.clone(),
            state: PlanState::Running,
            started_ms: now,
            updated_ms: now,
            finished_ms: None,
            primary: preview.primary.clone(),
            timeline: preview.timeline,
            steps: preview.steps.clone(),
            current: None,
            last_error: None,
        };
        // A rerun replaces the old record by its version; a first run
        // creates it. Losing the race means another run started first.
        let before = cluster.restart_plan.as_ref().map(|(_, v)| *v);
        if !self.store.write_plan(&plan, before).await? {
            return Err("Another rolling restart was started at the same moment.".into());
        }
        let version = match self.store.read_plan().await? {
            Some((p, v)) if p == plan => v,
            _ => return Err("Another rolling restart was started at the same moment.".into()),
        };
        preview.id = Some(plan.id.clone());
        info!(
            plan = %plan.id,
            steps = plan.steps.len(),
            "rolling restart started by {}",
            self.self_name
        );
        let run = Run {
            c: self.clone(),
            plan,
            version,
            expected,
        };
        let handle = tokio::spawn(run.run());
        Ok((preview, Some(handle)))
    }
}

#[async_trait]
impl ClusterRestart for Coordinator {
    async fn preview(&self) -> Result<PlanPreview, String> {
        self.compute().await.map(|(_, p, _)| p)
    }
    async fn start(&self) -> Result<PlanPreview, String> {
        self.start_with_handle().await.map(|(p, _)| p)
    }
}

/// One running plan.
struct Run {
    c: Coordinator,
    plan: RestartPlan,
    /// Version of our last write.
    version: u64,
    /// Nodes that must answer at every check.
    expected: Vec<String>,
}

impl Run {
    async fn run(mut self) {
        match self.steps().await {
            Ok(()) => self.finish(None).await,
            Err(Stop::Failed(msg)) => {
                warn!(plan = %self.plan.id, "rolling restart stopped: {msg}");
                self.finish(Some(msg)).await;
            }
            Err(Stop::Gone(msg)) => {
                warn!(plan = %self.plan.id, "rolling restart ended without a result: {msg}");
            }
        }
    }

    /// Write the final state; a failed write is only logged.
    async fn finish(&mut self, error: Option<String>) {
        self.plan.finished_ms = Some(self.c.now());
        match &error {
            None => self.plan.state = PlanState::Done,
            Some(msg) => {
                self.plan.state = PlanState::Failed;
                self.plan.last_error = Some(msg.clone());
                if let Some(step) = self
                    .plan
                    .current
                    .and_then(|i| self.plan.steps.get_mut(i))
                    .filter(|s| s.state == StepState::Running)
                {
                    step.state = StepState::Failed;
                }
            }
        }
        if let Err(Stop::Gone(m) | Stop::Failed(m)) = self.save().await {
            warn!(plan = %self.plan.id, "could not write the final state of the plan: {m}");
        } else {
            info!(plan = %self.plan.id, state = ?self.plan.state, "rolling restart finished");
        }
    }

    /// Write the record with our version; keep the new version.
    async fn save(&mut self) -> Result<(), Stop> {
        self.plan.updated_ms = self.c.now();
        let written = self
            .c
            .store
            .write_plan(&self.plan, Some(self.version))
            .await
            .map_err(Stop::Gone)?;
        if !written {
            return Err(Stop::Gone("the plan was replaced by another run".into()));
        }
        // The write does not return the new version: read it back, and only
        // accept it when it is our record.
        let mut last = String::new();
        for _ in 0..3 {
            match self.c.store.read_plan().await {
                Ok(Some((p, v))) if p == self.plan => {
                    self.version = v;
                    return Ok(());
                }
                Ok(_) => return Err(Stop::Gone("the plan was replaced by another run".into())),
                Err(e) => last = e,
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        Err(Stop::Gone(last))
    }

    /// Await `fut` and keep the record's heartbeat going meanwhile.
    async fn beat<T>(&mut self, fut: impl Future<Output = T>) -> Result<T, Stop> {
        tokio::pin!(fut);
        let period = self.c.timing.heartbeat;
        let mut tick = tokio::time::interval_at(Instant::now() + period, period);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                out = &mut fut => return Ok(out),
                _ = tick.tick() => self.save().await?,
            }
        }
    }

    async fn pause(&mut self) -> Result<(), Stop> {
        let poll = self.c.timing.poll;
        self.beat(tokio::time::sleep(poll)).await
    }

    async fn steps(&mut self) -> Result<(), Stop> {
        let mut second_checked = false;
        let mut idx = 0;
        loop {
            // Once everything before the second restarts is done, see which
            // standbys still run an old value and add them.
            if !second_checked
                && self.plan.steps[idx..]
                    .iter()
                    .all(|s| s.phase == Phase::StandbyAgain)
            {
                second_checked = true;
                self.add_second_restarts().await?;
            }
            if idx >= self.plan.steps.len() {
                return Ok(());
            }
            self.step(idx).await?;
            idx += 1;
        }
    }

    async fn add_second_restarts(&mut self) -> Result<(), Stop> {
        let c = self.c.clone();
        let expected = self.expected.clone();
        let (_, views) = self
            .beat(async move { c.observe_all(&expected).await })
            .await?
            .map_err(Stop::Failed)?;
        let extra = add_second_restarts(&views, &self.plan.primary, &self.plan.steps);
        if !extra.is_empty() {
            self.plan.steps.extend(extra);
            self.save().await?;
        }
        Ok(())
    }

    async fn step(&mut self, idx: usize) -> Result<(), Stop> {
        let node = self.plan.steps[idx].node.clone();
        let phase = self.plan.steps[idx].phase;
        self.plan.steps[idx].state = StepState::Running;
        self.plan.current = Some(idx);
        self.save().await?;
        if phase == Phase::StandbyAgain && !self.wait_replayed(&node).await? {
            // Nothing left to restart on this node.
            self.plan.steps[idx].state = StepState::Done;
            return self.save().await;
        }
        let cluster = self.c.store.cluster().await.map_err(Stop::Failed)?;
        let Some(member) = cluster.get_member(&node).cloned() else {
            return Err(Stop::Failed(format!(
                "{node} is not registered in the cluster; plan stopped"
            )));
        };
        info!(plan = %self.plan.id, node = %node, ?phase, "restarting node");
        let peers = self.c.peers.clone();
        self.beat(async move { peers.restart(&member).await })
            .await?
            .map_err(|e| Stop::Failed(format!("restart of {node} failed: {e}")))?;
        self.wait_healthy(&node).await?;
        self.plan.steps[idx].state = StepState::Done;
        self.save().await
    }

    /// Wait until a standby runs with overrides and its `pg_controldata`
    /// shows the primary's values. Returns false when it has nothing to
    /// restart any more (no override, not pending).
    async fn wait_replayed(&mut self, node: &str) -> Result<bool, Stop> {
        let deadline = Instant::now() + self.c.timing.replay_wait;
        loop {
            let c = self.c.clone();
            let expected = self.expected.clone();
            let primary = self.plan.primary.clone();
            let waited = self
                .beat(async move { c.observe_all(&expected).await })
                .await?;
            let mut waiting_for = format!("{node} could not be read");
            match waited {
                Ok((cluster, views)) => {
                    let leader = cluster.leader.as_ref().map(|l| l.name.as_str());
                    if leader.is_some_and(|l| l != primary) {
                        return Err(Stop::Failed(format!(
                            "the primary changed from {primary} to {}; plan stopped",
                            leader.unwrap_or_default()
                        )));
                    }
                    if let Some(v) = views.iter().find(|v| v.name == node) {
                        if v.overrides == 0 && !v.pending_restart {
                            return Ok(false);
                        }
                        if v.overrides == 0 || v.overrides_replayed == Some(true) {
                            return Ok(true);
                        }
                        waiting_for = format!(
                            "{node} still runs {} with the old value",
                            v.override_name.as_deref().unwrap_or("a parameter")
                        );
                    }
                }
                Err(e) => waiting_for = e,
            }
            if Instant::now() >= deadline {
                return Err(Stop::Failed(format!(
                    "{waiting_for}; the primary's new value did not reach it within {} s",
                    self.c.timing.replay_wait.as_secs()
                )));
            }
            self.pause().await?;
        }
    }

    /// Wait until the whole cluster has been healthy for `stable`.
    async fn wait_healthy(&mut self, after: &str) -> Result<(), Stop> {
        let timing = self.c.timing;
        let deadline = Instant::now() + timing.health_wait;
        let mut healthy_since: Option<Instant> = None;
        let mut last = String::from("the cluster did not stay healthy");
        loop {
            let c = self.c.clone();
            let expected = self.expected.clone();
            let primary = self.plan.primary.clone();
            let timeline = self.plan.timeline;
            let verdict = self
                .beat(async move { c.gate_now(&expected, &primary, timeline).await })
                .await?;
            match verdict {
                Ok(()) => {
                    let since = *healthy_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= timing.stable {
                        return Ok(());
                    }
                }
                Err(GateFailure::Changed(msg)) => return Err(Stop::Failed(msg)),
                Err(GateFailure::Waiting(msg)) => {
                    healthy_since = None;
                    last = msg;
                }
            }
            if Instant::now() >= deadline {
                return Err(Stop::Failed(format!(
                    "{last} (waited {} s after restarting {after})",
                    timing.health_wait.as_secs()
                )));
            }
            self.pause().await?;
        }
    }
}

#[cfg(test)]
mod tests;
