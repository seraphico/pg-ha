//! Executor-in-model proptest (plan 5.2).
//!
//! The REAL `QuorumExec::cycle` runs against `ModelIo : SyncIo`, which is
//! built on the same `World` the planner model uses (real logs, real
//! `SyncManager`, real vote round, real `post_promotion_state`). What is new
//! compared with the planner-only model:
//!
//! * PostgreSQL holds TWO values, the `file` (`postgresql.auto.conf`) and the
//!   `effective` one (what the server runs and what SHOW returns). `set_pg`
//!   writes the file; the reload that makes it effective can land at once, land
//!   after the executor read SHOW `k` more times (so a decision taken from SHOW
//!   is followed by a change), or only when a later reload (an explicit
//!   `ReloadLands` action, the executor's restart-rule `reload()`, or another
//!   `set_pg`) delivers it. SI-1 and invariant I are checked after EVERY I/O
//!   call, on `(DCS, effective)` AND `(DCS, file)`.
//! * Faults at chosen call indexes: `write_dcs` as `Err` (not applied),
//!   `Err` after the write was applied, and `Ok(false)`; `set_pg` failing
//!   before or after it wrote the file; `replication()` failing; the lease
//!   expiring at a chosen check; a crash of pg-ha after ANY I/O call (the
//!   in-flight cycle is dropped, the next cycle runs on a fresh `QuorumExec`,
//!   which must follow the restart rule).
//! * Mode actions: `Off`, `Priority`, `Quorum` (T6, T7, T9), a Priority-shaped
//!   starting state (`GoPriority`, then `Quorum` is T8), strict toggles through
//!   `Reconfig`.
//! * Promotion finalization is the executor's own step, through both
//!   branches: the usual one (the pre-promote value is in force) and the
//!   "unknown history" reset (`blind` promotions, where the new leader still
//!   runs a stale value of its own).
//!
//! # Modelling assumptions (each one is a place the model is kinder than reality)
//!
//! * The executor's explicit `reload()` lands the file at once. Only the
//!   reload inside `set_pg` can be late or lost. The restart rule depends on
//!   this (probe P1: no stale SHOW was ever seen after a reload).
//! * PR3c: promotion goes through the REAL `pre_promote_sync` (the function
//!   `promote_and_confirm` calls) on the candidate's OWN PostgreSQL value, and
//!   the candidate promotes only when it returns `Ok`. The faults of plan 5.2
//!   are injected into it: `set_pg` failing before or after writing the file, a
//!   reload that lands after k SHOWs or is lost (SHOW stays old), the lease
//!   expiring, a crash of pg-ha after any I/O call, plus a crash right after
//!   the write and a failing `pg_ctl promote` (the retry must find the value in
//!   force). The finalization is the executor's own step.
//!   In the window between the promotion and the finalization the model now
//!   CHECKS SI-1 on `(DCS, effective)` and `(DCS, file)` excluding the sitting
//!   leader (the new one), invariant I, and lets the new leader commit and
//!   acknowledge (`window_commits` in the coverage test). Only the standby
//!   candidate's value before the promotion is exempt from SI-1 (a standby
//!   acknowledges nothing); SI-1 is asked the moment `promote` happens.
//! * A `blind` promotion (a manual `pg_ctl promote`, which bypasses
//!   `promote_and_confirm`) is the case where no pre-promote write happened: the
//!   new leader runs whatever its standby value was, `Commit` is ignored until
//!   the first `/sync` finalization succeeded and SI-1 is not checked in that
//!   window. 3c cannot close it (nothing runs before such a promotion);
//!   invariant I is still checked.
//! * The strict placeholder acknowledges no commit (PostgreSQL blocks every
//!   commit under it), so SI-1 is exempt for it whenever the voters are
//!   non-empty and `q < |V|`, whatever the effective value or `leave_open` say.
//! * Not modelled: the old leader coming back as a WRITABLE primary during the
//!   window (SI-3: that is the watchdog's and the lease's job, not this
//!   function's). Its return as a standby is (`Revive` after the promotion).
//!   The standby's value is a local file: a value written to a node that then
//!   does not promote stays in its `postgresql.auto.conf`, which the model
//!   keeps per node.
//! * `Elect` only runs while `/sync` is a Quorum one: the Priority election
//!   rules are not modelled. The Priority code itself is not modelled either:
//!   `GoPriority` jumps to the state it converges to (`FIRST k (S)`, `/sync`
//!   names are the caught-up members of `S`), and the Priority invariant (every
//!   `/sync` name holds every acknowledged commit) is checked on it, which is
//!   what T8 starts from and T9 must end in.
//! * A tampered value (wildcard, blocking, unparseable) is covered by the unit
//!   tests; commits acknowledged under a wildcard cannot be described by any
//!   `(S, n)`, so the invariant cannot be checked through them.

use super::*;
use crate::cluster::{SyncKind, SyncState};
use crate::ha::quorum_sync::{ExecInput, ExecOutcome, QuorumExec, SyncIo, pre_promote_sync};
use crate::sync::quote_ident;
use crate::sync_value::{parse_sync_value, render_quorum_value};
use crate::synchronous_mode::SynchronousMode;
use std::cell::Cell;
use tokio::sync::Notify;

// ───────────────────────────── faults ─────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DcsFault {
    /// `write_dcs` returns `Err`, nothing applied.
    Err,
    /// The write is applied, then `Err` (a timeout after the commit).
    ErrApplied,
    /// `Ok(false)`: not applied.
    NotApplied,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SetPgFault {
    FailBefore,
    FailAfterFile,
}

/// When the reload of a successful `set_pg` takes effect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Now,
    /// After SHOW was read this many more times (they return the old value).
    AfterShows(usize),
    /// Only when a later reload delivers it.
    Later,
}

#[derive(Debug, Clone)]
struct Fault {
    /// (index among this cycle's `write_dcs` calls, fault)
    dcs: Option<(usize, DcsFault)>,
    /// Applies to the first `set_pg` of the cycle.
    set_pg: Option<SetPgFault>,
    fate: Fate,
    repl_err: bool,
    /// `lease_ok()` is false from this (0-based) check on.
    lease_false_from: Option<usize>,
    /// pg-ha dies right after the k-th (1-based) I/O call of the cycle.
    crash_after: Option<usize>,
}

impl Default for Fault {
    fn default() -> Self {
        Fault {
            dcs: None,
            set_pg: None,
            fate: Fate::Now,
            repl_err: false,
            lease_false_from: None,
            crash_after: None,
        }
    }
}

#[derive(Debug, Clone)]
enum XAction {
    /// Commit, Advance, Kill, Revive, KillLeader, Reconfig of the planner model.
    Base(Action),
    Elect {
        c: usize,
        reach: u8,
        late: u8,
        fail: u8,
        /// The promotion does not go through `promote_and_confirm` (a manual
        /// `pg_ctl promote`, PostgreSQL promoted by other means): no
        /// pre-promote write, unknown history.
        blind: bool,
        /// The candidate's own standby value (bit i: n_i is listed; 0: empty),
        /// unless bit 7 is set: then the value this node already holds (left
        /// by an earlier failed attempt, or by its time as a leader).
        leftover: u8,
        /// Faults injected into the REAL `pre_promote_sync` (SET_PG failures,
        /// late or lost reload, lease, crash after the k-th I/O call).
        fault: Fault,
        /// 0: `pg_ctl promote` runs. 1: pg-ha dies right after the pre-promote
        /// write succeeded. 2: `pg_ctl promote` fails (retried by a later
        /// election, which must find the value in force).
        after: u8,
    },
    Exec(Fault),
    /// A pending reload is delivered.
    ReloadLands,
    /// pg-ha restarts between two cycles.
    Restart,
    /// 0 Off, 1 Priority, 2 Quorum.
    SetMode(u8),
    /// Jump to the state the Priority code converges to.
    GoPriority,
}

#[derive(Debug, Clone, Default)]
struct XStats {
    exec_cycles: usize,
    crashes: usize,
    restarts: usize,
    /// `q` lowered by a write made after pg-ha restarted (crash or restart).
    relax_after_restart: usize,
    relax_writes: usize,
    /// SHOW returned a value different from the file (a reload not landed yet).
    show_mismatch: usize,
    dcs_err: usize,
    dcs_err_applied: usize,
    dcs_not_applied: usize,
    set_pg_fail_before: usize,
    set_pg_fail_after: usize,
    repl_err: usize,
    lease_fault: usize,
    t8_done: usize,
    t9_done: usize,
    t7_done: usize,
    finalize_match: usize,
    finalize_reset: usize,
    reload_delivered_late: usize,
    set_pg_calls: usize,
    commits_skipped_blind: usize,
    /// Real `pre_promote_sync` runs: outcome and path.
    pre_ok: usize,
    pre_err: usize,
    pre_crash: usize,
    /// It wrote a value SHOW already showed (the file may have held another one).
    pre_rewrite: usize,
    /// SHOW did not confirm (value stayed old or the reload was lost).
    pre_unconfirmed: usize,
    /// The write succeeded and the node still did not promote.
    wrote_not_promoted: usize,
    promote_fail_after_write: usize,
    /// Commits made by the new leader while `/sync` still names the old one.
    window_commits: usize,
    /// A voter that the configuration excludes (`nosync`, which is how a node
    /// being removed looks to the executor) was taken out of `V` by a cycle.
    excluded_voter_left_v: usize,
    /// Such a node was killed after it had left `V`.
    killed_after_leaving_v: usize,
}

impl XStats {
    fn add(&mut self, o: &XStats) {
        self.exec_cycles += o.exec_cycles;
        self.crashes += o.crashes;
        self.restarts += o.restarts;
        self.relax_after_restart += o.relax_after_restart;
        self.relax_writes += o.relax_writes;
        self.show_mismatch += o.show_mismatch;
        self.dcs_err += o.dcs_err;
        self.dcs_err_applied += o.dcs_err_applied;
        self.dcs_not_applied += o.dcs_not_applied;
        self.set_pg_fail_before += o.set_pg_fail_before;
        self.set_pg_fail_after += o.set_pg_fail_after;
        self.repl_err += o.repl_err;
        self.lease_fault += o.lease_fault;
        self.t8_done += o.t8_done;
        self.t9_done += o.t9_done;
        self.t7_done += o.t7_done;
        self.finalize_match += o.finalize_match;
        self.finalize_reset += o.finalize_reset;
        self.reload_delivered_late += o.reload_delivered_late;
        self.set_pg_calls += o.set_pg_calls;
        self.commits_skipped_blind += o.commits_skipped_blind;
        self.pre_ok += o.pre_ok;
        self.pre_err += o.pre_err;
        self.pre_crash += o.pre_crash;
        self.pre_rewrite += o.pre_rewrite;
        self.pre_unconfirmed += o.pre_unconfirmed;
        self.wrote_not_promoted += o.wrote_not_promoted;
        self.promote_fail_after_write += o.promote_fail_after_write;
        self.window_commits += o.window_commits;
        self.excluded_voter_left_v += o.excluded_voter_left_v;
        self.killed_after_leaving_v += o.killed_after_leaving_v;
    }
}

// ───────────────────────────── the world ─────────────────────────────

/// DCS `/sync` as the model stores it.
#[derive(Debug, Clone)]
struct Dcs {
    present: bool,
    leader: usize,
    voters: Names,
    quorum: usize,
    kind: SyncKind,
}

/// PostgreSQL's two values.
#[derive(Debug, Clone)]
struct PgVals {
    file: String,
    effective: String,
    /// SHOW calls left until a scheduled reload lands.
    land_after: Option<usize>,
}

/// Everything but the executor memory and the runtime that drives it.
struct Core {
    w: World,
    dcs: Dcs,
    pg: PgVals,
    mode: SynchronousMode,
    /// A blind promotion has no finalized `/sync` yet: no commits, no SI-1.
    blind_open: bool,
    /// The PostgreSQL value in `pg` belongs to a node that is still a standby
    /// (the candidate during its pre-promote write): SI-1 is a statement about
    /// a writable primary, so it is not asked of it. It is asked the moment the
    /// node promotes.
    pg_standby: bool,
    /// Whose PostgreSQL `pg` is.
    pg_owner: usize,
    /// Each node's own value while it is not the one in `pg`.
    standby_pg: Vec<PgVals>,
    since_restart: bool,
    /// Bit i: node i is excluded and a cycle took it out of `V`; cleared when
    /// it is killed or revived.
    left_v: u8,
    /// A switch away from quorum started and PostgreSQL has not reached
    /// quorum again (also after the mode went back to quorum mid-leave). Only
    /// then may the file read async while the effective value still has quorum.
    leave_open: bool,
    violation: Option<String>,
    x: XStats,
    // ---- per cycle ----
    fault: Fault,
    io_calls: usize,
    dcs_calls: usize,
    set_pg_calls: usize,
    repl_calls: usize,
    lease_checks: Cell<usize>,
}

struct XWorld {
    core: Core,
    exec: QuorumExec,
    /// Drives the cycle future (no timers involved).
    rt: tokio::runtime::Runtime,
}

fn quoted_list(names: &Names) -> String {
    names
        .iter()
        .map(|n| quote_ident(n))
        .collect::<Vec<_>>()
        .join(",")
}

fn any_text(names: &Names, n: usize) -> String {
    render_quorum_value(&QuorumTarget::new(names, n), false).expect("a valid ANY value")
}

/// `(S, n)` of a value as SI-1 and the acknowledgement rule read it. The strict
/// placeholder names a fake member, so it blocks every commit (nobody can
/// acknowledge) while SI-1 sees what the planner sees (`q >= |V|`).
fn sem(text: &str) -> (Names, usize) {
    let shape = parse_sync_value(text).expect("the model only holds readable values");
    if shape.is_empty() {
        return (Names::new(), 0);
    }
    if shape.strict_hold {
        return (Names::from(["~hold".to_string()]), 1);
    }
    (shape.names_folded(), shape.n)
}
/// The value acknowledges nothing as a quorum commit: asynchronous (empty)
/// or the strict placeholder, which the executor reads as `S = {}` too.
fn reads_as_no_quorum(text: &str) -> bool {
    let shape = parse_sync_value(text).expect("the model only holds readable values");
    shape.is_empty() || shape.strict_hold
}

impl Core {
    fn leader_name(&self) -> String {
        name(self.w.leader)
    }

    /// Mirror the DCS and the effective value into the planner model's state,
    /// which its acknowledgement rule and election code read.
    fn sync_w(&mut self) {
        let (names, n) = sem(&self.pg.effective);
        let (voters, quorum) = if self.dcs.present {
            (self.dcs.voters.clone(), self.dcs.quorum)
        } else {
            (Names::new(), 0)
        };
        self.w.st = QuorumState {
            voters,
            quorum,
            pg_names: names,
            pg_n: n,
        };
        self.w.sync_leader = self.dcs.leader;
    }

    fn settle(&mut self, ctx: &str) {
        if self.mode != SynchronousMode::Quorum {
            self.leave_open = true;
        } else if !reads_as_no_quorum(&self.pg.file) && !reads_as_no_quorum(&self.pg.effective) {
            self.leave_open = false;
        }
        self.sync_w();
        self.w.refresh_acks();
        if self.violation.is_none()
            && let Err(e) = self.check_x(ctx)
        {
            self.violation = Some(e);
        }
    }

    fn check_x(&self, ctx: &str) -> Result<(), String> {
        if !self.dcs.present {
            return Ok(());
        }
        let leader = self.leader_name();
        match self.dcs.kind {
            SyncKind::Quorum => {
                let readable: Vec<&String> =
                    self.dcs.voters.iter().filter(|v| **v != leader).collect();
                for &x in &self.w.acked {
                    let missing = readable
                        .iter()
                        .filter(|v| {
                            let i: usize = v[1..].parse().unwrap();
                            !self.w.nodes[i].holds(x)
                        })
                        .count();
                    if missing > self.dcs.quorum {
                        return Err(format!(
                            "invariant I violated {ctx}: acked commit {x} is missing on {missing} voters of {readable:?} > q={} (dcs {:?}, file {:?}, effective {:?})",
                            self.dcs.quorum, self.dcs, self.pg.file, self.pg.effective
                        ));
                    }
                }
                if !self.blind_open && !self.pg_standby {
                    // Enabling window: PostgreSQL acknowledges nothing yet
                    // (asynchronous or the strict placeholder) and `/sync`
                    // already holds the settled `q < |V|`. SI-1 is false there
                    // by design; the guarantee starts with PG.
                    let async_now = reads_as_no_quorum(&self.pg.effective);
                    for (which, text) in
                        [("effective", &self.pg.effective), ("file", &self.pg.file)]
                    {
                        let (names, n) = sem(text);
                        // Only while leaving quorum can the file be
                        // async while the effective value still has quorum;
                        // `/sync` keeps `q < |V|` until the hand-off write.
                        let leaving = self.leave_open;
                        // The strict placeholder blocks every commit, so SI-1's
                        // premise (an acknowledged commit) never holds under it.
                        if parse_sync_value(text).expect("readable").strict_hold
                            && !self.dcs.voters.is_empty()
                            && self.dcs.quorum < self.dcs.voters.len()
                        {
                            continue;
                        }
                        if (async_now || leaving)
                            && reads_as_no_quorum(text)
                            && !self.dcs.voters.is_empty()
                            && self.dcs.quorum < self.dcs.voters.len()
                        {
                            continue;
                        }
                        let st = QuorumState {
                            voters: self.dcs.voters.clone(),
                            quorum: self.dcs.quorum,
                            pg_names: names,
                            pg_n: n,
                        };
                        if !st.si1_holds_excluding(&leader) {
                            return Err(format!(
                                "SI-1 violated {ctx} on (DCS, {which}): {st:?} (leader {leader}, dcs {:?}, file {:?}, effective {:?})",
                                self.dcs, self.pg.file, self.pg.effective
                            ));
                        }
                    }
                }
            }
            SyncKind::Priority => {
                // Every name in a Priority `/sync` holds every acknowledged commit.
                for v in &self.dcs.voters {
                    let i: usize = v[1..].parse().unwrap();
                    if let Some(&x) = self.w.acked.iter().find(|&&x| !self.w.nodes[i].holds(x)) {
                        return Err(format!(
                            "Priority invariant violated {ctx}: /sync names {v} which misses acknowledged commit {x} (dcs {:?}, pg {:?})",
                            self.dcs, self.pg.effective
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// A reload arrives: the server runs what the file says.
    fn land(&mut self) {
        if self.pg.effective != self.pg.file {
            self.pg.effective = self.pg.file.clone();
        }
        self.pg.land_after = None;
    }

    fn exec_input(&self) -> ExecInput {
        let w = &self.w;
        let members: Vec<Member> = (0..w.nodes.len())
            .filter(|&i| i != w.leader)
            .map(|i| {
                let mut tags = HashMap::new();
                if w.cfg_excluded & (1 << (i % 8)) != 0 {
                    tags.insert("nosync".to_string(), serde_json::json!(true));
                }
                Member {
                    name: name(i),
                    conn_url: String::new(),
                    api_url: String::new(),
                    state: MemberState::Running,
                    role: MemberRole::Replica,
                    wal_position: Some(w.nodes[i].lsn()),
                    timeline: Some(w.nodes[i].tl()),
                    tags,
                    version: None,
                    rewind_check: false,
                    lineage: None,
                    watchdog_failed: false,
                    node_id: None,
                    quorum_settled: None,
                    parameter_overrides: Vec::new(),
                }
            })
            .collect();
        let sync = self.dcs_sync();
        ExecInput {
            me: name(w.leader),
            mode: self.mode,
            count: w.cfg_n,
            strict: w.cfg_strict,
            lag_threshold: w.cfg_lag,
            members,
            sync,
            watchdog_on: true,
        }
    }

    /// `/sync` as the HA loop reads it.
    fn dcs_sync(&self) -> Option<SyncState> {
        self.dcs.present.then(|| SyncState {
            leader: name(self.dcs.leader),
            sync_standby: if self.dcs.voters.is_empty() {
                None
            } else {
                Some(
                    self.dcs
                        .voters
                        .iter()
                        .cloned()
                        .collect::<Vec<_>>()
                        .join(","),
                )
            },
            quorum: self.dcs.quorum as u32,
            kind: self.dcs.kind,
        })
    }

    fn snapshot(&self) -> ReplicationSnapshot {
        let w = &self.w;
        ReplicationSnapshot {
            primary_flush_lsn: w.nodes[w.leader].lsn(),
            replicas: (0..w.nodes.len())
                .filter(|&i| i != w.leader && w.nodes[i].alive && w.nodes[i].attached)
                .map(|i| ReplicaRow {
                    application_name: name(i),
                    flush_lsn: w.nodes[i].lsn(),
                })
                .collect(),
        }
    }

    fn begin_cycle(&mut self, fault: Fault) {
        self.fault = fault;
        self.io_calls = 0;
        self.dcs_calls = 0;
        self.set_pg_calls = 0;
        self.repl_calls = 0;
        self.lease_checks.set(0);
    }
}

/// The executor's view of the world.
struct ModelIo<'a> {
    c: &'a mut Core,
    crash: std::sync::Arc<Notify>,
}

impl ModelIo<'_> {
    /// Called after the effect of every I/O call: check the invariants, and
    /// kill pg-ha here when the fault says so.
    async fn after_call(&mut self, what: &str) {
        self.c.io_calls += 1;
        let ctx = format!("after {what} (I/O call #{})", self.c.io_calls);
        self.c.settle(&ctx);
        if self.c.fault.crash_after == Some(self.c.io_calls) {
            self.c.x.crashes += 1;
            self.crash.notify_one();
            std::future::pending::<()>().await;
        }
    }
}

#[async_trait]
impl SyncIo for ModelIo<'_> {
    async fn show_sync_names(&mut self) -> crate::error::Result<String> {
        let seen = self.c.pg.effective.clone();
        if seen != self.c.pg.file {
            self.c.x.show_mismatch += 1;
        }
        if let Some(left) = self.c.pg.land_after {
            if left <= 1 {
                self.c.land();
                self.c.x.reload_delivered_late += 1;
            } else {
                self.c.pg.land_after = Some(left - 1);
            }
        }
        self.after_call("SHOW").await;
        Ok(seen)
    }

    async fn replication(&mut self) -> crate::error::Result<ReplicationSnapshot> {
        let first = self.c.repl_calls == 0;
        self.c.repl_calls += 1;
        let snap = self.c.snapshot();
        let fail = first && self.c.fault.repl_err;
        if fail {
            self.c.x.repl_err += 1;
        }
        self.after_call("replication").await;
        if fail {
            return Err(crate::error::Error::Postgres("injected".into()));
        }
        Ok(snap)
    }

    async fn set_pg(&mut self, value: &str) -> crate::error::Result<()> {
        let first = self.c.set_pg_calls == 0;
        self.c.set_pg_calls += 1;
        self.c.x.set_pg_calls += 1;
        let injected = if first { self.c.fault.set_pg } else { None };
        match injected {
            Some(SetPgFault::FailBefore) => {
                self.c.x.set_pg_fail_before += 1;
                self.after_call("set_pg (failed before the file)").await;
                return Err(crate::error::Error::Postgres("injected".into()));
            }
            Some(SetPgFault::FailAfterFile) => {
                self.c.x.set_pg_fail_after += 1;
                self.c.pg.file = value.to_string();
                self.after_call("set_pg (file written, then failed)").await;
                return Err(crate::error::Error::Postgres("injected".into()));
            }
            None => {}
        }
        self.c.pg.file = value.to_string();
        match self.c.fault.fate {
            Fate::Now => self.c.land(),
            Fate::AfterShows(k) => self.c.pg.land_after = Some(k.max(1)),
            Fate::Later => {}
        }
        self.after_call("set_pg").await;
        Ok(())
    }

    async fn reload(&mut self) -> crate::error::Result<()> {
        // Assumption (module doc): an explicit reload lands at once.
        self.c.land();
        self.after_call("reload").await;
        Ok(())
    }

    async fn write_dcs(&mut self, state: &SyncState) -> crate::error::Result<bool> {
        let idx = self.c.dcs_calls;
        self.c.dcs_calls += 1;
        let fault = match self.c.fault.dcs {
            Some((i, f)) if i == idx => Some(f),
            _ => None,
        };
        match fault {
            Some(DcsFault::Err) => {
                self.c.x.dcs_err += 1;
                self.after_call("write_dcs (Err)").await;
                return Err(crate::error::Error::Dcs("injected".into()));
            }
            Some(DcsFault::NotApplied) => {
                self.c.x.dcs_not_applied += 1;
                self.after_call("write_dcs (Ok(false))").await;
                return Ok(false);
            }
            Some(DcsFault::ErrApplied) => self.c.x.dcs_err_applied += 1,
            None => {}
        }
        self.c.apply_dcs_write(state);
        self.after_call("write_dcs").await;
        if fault == Some(DcsFault::ErrApplied) {
            return Err(crate::error::Error::Dcs("injected after commit".into()));
        }
        Ok(true)
    }

    fn lease_ok(&self) -> bool {
        let n = self.c.lease_checks.get();
        self.c.lease_checks.set(n + 1);
        let gone = self.c.fault.lease_false_from.is_some_and(|from| n >= from);
        !gone
    }
}

impl Core {
    fn apply_dcs_write(&mut self, s: &SyncState) {
        let new_leader: usize = s.leader[1..].parse().unwrap();
        let voters: Names = s
            .sync_standby_names()
            .into_iter()
            .map(|n| n.to_ascii_lowercase())
            .collect();
        let new_q = s.quorum as usize;
        let was_quorum = self.dcs.present && self.dcs.kind == SyncKind::Quorum;
        if was_quorum && s.kind == SyncKind::Quorum && new_q < self.dcs.quorum {
            self.x.relax_writes += 1;
            if self.since_restart {
                self.x.relax_after_restart += 1;
            }
        }
        if s.kind == SyncKind::Quorum
            && reads_as_no_quorum(&self.pg.effective)
            && !voters.is_empty()
            && new_q < voters.len()
        {
            // Enabling write: the guarantee starts again when quorum is in
            // force in PG (as `World::run_planner` models it); what was
            // acknowledged before this enable is not covered.
            self.w.acked.clear();
        }
        if self.dcs.present && self.dcs.kind == SyncKind::Priority && s.kind == SyncKind::Quorum {
            self.x.t8_done += 1;
        }
        if new_leader == self.w.leader && self.dcs.leader != self.w.leader {
            // Finalization after a promotion: which branch was it?
            let old = QuorumState::new(self.dcs.voters.clone(), self.dcs.quorum, Names::new(), 0);
            let expected = post_promotion_state(&old, &name(self.w.leader), &name(self.dcs.leader))
                .map(|p| any_text(&p.pg_names, p.pg_n));
            if expected.is_some() && expected.as_deref() == Some(self.pg.effective.as_str()) {
                self.x.finalize_match += 1;
            } else {
                self.x.finalize_reset += 1;
            }
            self.blind_open = false;
        }
        self.dcs = Dcs {
            present: true,
            leader: new_leader,
            voters,
            quorum: new_q,
            kind: s.kind,
        };
    }
}

impl XWorld {
    fn new(standbys: usize, n0: usize, steady: bool) -> XWorld {
        let mut w = World::new(standbys, n0, steady);
        // The real executor has both the enabling and the rejoin-window fixes: commits made while PostgreSQL
        // is asynchronous are not covered (`refresh_acks`).
        w.fix.enable_dcs_first = true;
        w.fix.keep_offline = true;
        let names: Names = (1..=standbys).map(name).collect();
        let (dcs, text, mode) = if steady {
            let n = n0.min(standbys).max(1);
            (
                Dcs {
                    present: true,
                    leader: 0,
                    voters: names.clone(),
                    quorum: standbys - n,
                    kind: SyncKind::Quorum,
                },
                any_text(&names, n),
                SynchronousMode::Quorum,
            )
        } else {
            (
                Dcs {
                    present: false,
                    leader: 0,
                    voters: Names::new(),
                    quorum: 0,
                    kind: SyncKind::Priority,
                },
                String::new(),
                SynchronousMode::Async,
            )
        };
        let mut core = Core {
            w,
            dcs,
            pg: PgVals {
                file: text.clone(),
                effective: text,
                land_after: None,
            },
            mode,
            blind_open: false,
            pg_standby: false,
            pg_owner: 0,
            standby_pg: vec![
                PgVals {
                    file: String::new(),
                    effective: String::new(),
                    land_after: None,
                };
                standbys + 1
            ],
            since_restart: false,
            left_v: 0,
            leave_open: false,
            violation: None,
            x: XStats::default(),
            fault: Fault::default(),
            io_calls: 0,
            dcs_calls: 0,
            set_pg_calls: 0,
            repl_calls: 0,
            lease_checks: Cell::new(0),
        };
        core.w.stale_old_leader = true;
        core.sync_w();
        XWorld {
            core,
            exec: QuorumExec::default(),
            // Paused clock: the pre-promote confirmation sleeps.
            rt: tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .expect("runtime"),
        }
    }

    fn finish(&mut self, ctx: &str) -> Result<(), String> {
        self.core.settle(ctx);
        match self.core.violation.take() {
            Some(v) => Err(v),
            None => Ok(()),
        }
    }

    fn restart(&mut self) {
        self.exec = QuorumExec::default();
        self.core.since_restart = true;
        self.core.x.restarts += 1;
    }

    fn run_exec(&mut self, fault: Fault) -> Result<(), String> {
        let c = &mut self.core;
        if !c.w.leader_alive() {
            return Ok(());
        }
        let applies =
            c.mode == SynchronousMode::Quorum || (c.dcs.present && c.dcs.kind == SyncKind::Quorum);
        if !applies {
            return Ok(());
        }
        if fault.lease_false_from.is_some() {
            c.x.lease_fault += 1;
        }
        c.begin_cycle(fault);
        c.x.exec_cycles += 1;
        let voters_before = c.dcs.voters.clone();
        let input = c.exec_input();
        let crash = std::sync::Arc::new(Notify::new());
        let exec = &mut self.exec;
        let outcome = self.rt.block_on(async {
            let mut io = ModelIo {
                c: &mut *c,
                crash: crash.clone(),
            };
            tokio::select! {
                o = exec.cycle(&mut io, &input) => Some(o),
                _ = crash.notified() => None,
            }
        });
        match outcome {
            None => self.restart(),
            Some(ExecOutcome::HandedOff) => match self.core.mode {
                SynchronousMode::Async => self.core.x.t7_done += 1,
                SynchronousMode::Sync => self.core.x.t9_done += 1,
                SynchronousMode::Quorum => {}
            },
            Some(_) => {}
        }
        // An excluded voter that this cycle took out of `V`.
        let c = &mut self.core;
        for i in 1..c.w.nodes.len() {
            let excluded = c.w.cfg_excluded & (1 << (i % 8)) != 0;
            let n = name(i);
            if excluded && voters_before.contains(&n) && !c.dcs.voters.contains(&n) {
                c.x.excluded_voter_left_v += 1;
                c.left_v |= 1 << (i % 8);
            }
        }
        self.finish("after the cycle")
    }

    fn go_priority(&mut self) {
        let c = &mut self.core;
        if !c.w.leader_alive() || (c.dcs.present && c.dcs.kind == SyncKind::Quorum) {
            return;
        }
        let w = &c.w;
        let eligible: Vec<usize> = (0..w.nodes.len())
            .filter(|&i| {
                i != w.leader
                    && w.nodes[i].alive
                    && w.nodes[i].attached
                    && w.cfg_excluded & (1 << (i % 8)) == 0
            })
            .take(w.cfg_n)
            .collect();
        let s: Names = eligible.iter().map(|&i| name(i)).collect();
        let v: Names = eligible
            .iter()
            .filter(|&&i| w.acked.iter().all(|&x| w.nodes[i].holds(x)))
            .map(|&i| name(i))
            .collect();
        let text = if s.is_empty() {
            String::new()
        } else {
            format!("FIRST {} ({})", s.len(), quoted_list(&s))
        };
        c.dcs = Dcs {
            present: true,
            leader: w.leader,
            voters: v,
            quorum: w.cfg_n,
            kind: SyncKind::Priority,
        };
        c.pg = PgVals {
            file: text.clone(),
            effective: text,
            land_after: None,
        };
        c.mode = SynchronousMode::Sync;
    }

    /// A granted election is followed by the REAL `pre_promote_sync` on the
    /// candidate's own PostgreSQL value, with the faults of `fault`, and only
    /// when it returns `Ok` does the candidate promote (`promote_and_confirm`'s
    /// order). A `blind` promotion skips it (it does not go through
    /// `promote_and_confirm`).
    #[allow(clippy::too_many_arguments)]
    fn elect(
        &mut self,
        (cand, reach, late, fail): (usize, u8, u8, u8),
        blind: bool,
        leftover: u8,
        fault: Fault,
        after: u8,
    ) -> Result<(), String> {
        let c = &mut self.core;
        if !(c.dcs.present && c.dcs.kind == SyncKind::Quorum) {
            return Ok(());
        }
        c.sync_w();
        c.w.hold_promotion = true;
        c.w.granted = None;
        let elected = c.w.elect(cand, reach, late, fail);
        c.w.hold_promotion = false;
        elected?;
        let Some(cn) = c.w.granted.take() else {
            return Ok(());
        };
        // The dead leader's own value goes back to its node; the candidate's
        // is the one in force from here on.
        if c.pg_owner == c.w.leader {
            c.standby_pg[c.pg_owner] = c.pg.clone();
        }
        let keep = leftover & 0x80 != 0 && !c.standby_pg[cn].file.is_empty();
        if !keep {
            let names: Names = (0..c.w.nodes.len())
                .filter(|&i| i != cn && i != c.w.leader && leftover & (1 << (i % 7)) != 0)
                .map(name)
                .collect();
            let text = if names.is_empty() {
                String::new()
            } else {
                any_text(&names, 1)
            };
            c.standby_pg[cn] = PgVals {
                file: text.clone(),
                effective: text,
                land_after: None,
            };
        }
        c.pg = c.standby_pg[cn].clone();
        c.pg_owner = cn;
        c.pg_standby = true;

        if !blind {
            c.begin_cycle(fault);
            let sync = c.dcs_sync();
            let mode = c.mode;
            let me = name(cn);
            let crash = std::sync::Arc::new(Notify::new());
            let in_force_before = c.pg.effective.clone();
            let outcome = self.rt.block_on(async {
                let mut io = ModelIo {
                    c: &mut *c,
                    crash: crash.clone(),
                };
                tokio::select! {
                    r = pre_promote_sync(&mut io, mode, &me, sync.as_ref(), None) => Some(r),
                    _ = crash.notified() => None,
                }
            });
            let c = &mut self.core;
            match outcome {
                None => {
                    c.x.pre_crash += 1;
                    c.standby_pg[cn] = c.pg.clone();
                    self.restart();
                    return Ok(());
                }
                Some(Err(_)) => {
                    c.x.pre_err += 1;
                    if c.pg.file != c.pg.effective {
                        c.x.pre_unconfirmed += 1;
                    }
                    c.standby_pg[cn] = c.pg.clone();
                    return Ok(());
                }
                Some(Ok(())) => {
                    c.x.pre_ok += 1;
                    // Rewrote a value that SHOW already showed: the file may have held
                    // something else (a cut earlier write), so it is written anyway.
                    if c.pg.effective == in_force_before {
                        c.x.pre_rewrite += 1;
                    }
                }
            }
            if after != 0 {
                let c = &mut self.core;
                c.x.wrote_not_promoted += 1;
                c.standby_pg[cn] = c.pg.clone();
                if after == 1 {
                    self.restart();
                } else {
                    c.x.promote_fail_after_write += 1;
                }
                return Ok(());
            }
        }

        let c = &mut self.core;
        c.w.promote(cn)?;
        c.w.pending_dcs = None;
        c.pg_standby = false;
        c.blind_open = blind;
        c.since_restart = false;
        self.exec = QuorumExec::default();
        Ok(())
    }

    fn step(&mut self, a: &XAction) -> Result<(), String> {
        match a {
            XAction::Base(b) => {
                if matches!(b, Action::Commit(_)) && self.core.blind_open {
                    self.core.x.commits_skipped_blind += 1;
                } else {
                    if matches!(b, Action::Commit(_))
                        && self.core.w.leader_alive()
                        && self.core.dcs.leader != self.core.w.leader
                    {
                        self.core.x.window_commits += 1;
                    }
                    if let Action::Kill(i) | Action::Revive(i) = b {
                        let bit = 1u8 << (self.core.w.idx(*i) % 8);
                        if matches!(b, Action::Kill(_)) && self.core.left_v & bit != 0 {
                            self.core.x.killed_after_leaving_v += 1;
                        }
                        self.core.left_v &= !bit;
                    }
                    self.core.sync_w();
                    // The checks are the model's own (`check_x`): ignore the
                    // planner model's.
                    let _ = self.core.w.apply(b);
                }
            }
            XAction::Elect {
                c,
                reach,
                late,
                fail,
                blind,
                leftover,
                fault,
                after,
            } => self.elect(
                (*c, *reach, *late, *fail),
                *blind,
                *leftover,
                fault.clone(),
                *after,
            )?,
            XAction::Exec(f) => return self.run_exec(f.clone()),
            XAction::ReloadLands => self.core.land(),
            XAction::Restart => self.restart(),
            XAction::SetMode(m) => {
                self.core.mode = match m % 3 {
                    0 => SynchronousMode::Async,
                    1 => SynchronousMode::Sync,
                    _ => SynchronousMode::Quorum,
                };
                if self.core.mode != SynchronousMode::Quorum {
                    self.core.leave_open = true;
                }
            }
            XAction::GoPriority => self.go_priority(),
        }
        self.finish(&format!("after {a:?}"))
    }
}

// ───────────────────────────── strategies ─────────────────────────────

fn fault_strategy() -> impl Strategy<Value = Fault> {
    prop_oneof![
        12 => Just(Fault::default()),
        8 => (
            prop::option::weighted(0.7, (0usize..3, 0u8..3)),
            prop::option::weighted(0.5, 0u8..2),
            prop_oneof![3 => Just(0usize), 2 => 1usize..4, 2 => Just(99usize)],
            prop_oneof![9 => Just(false), 1 => Just(true)],
            prop::option::of(0usize..6),
            prop::option::of(1usize..9),
        ).prop_map(|(dcs, set_pg, fate, repl_err, lease, crash)| Fault {
            dcs: dcs.map(|(i, f)| (i, match f {
                0 => DcsFault::Err,
                1 => DcsFault::ErrApplied,
                _ => DcsFault::NotApplied,
            })),
            set_pg: set_pg.map(|f| if f == 0 { SetPgFault::FailBefore } else { SetPgFault::FailAfterFile }),
            fate: match fate {
                0 => Fate::Now,
                99 => Fate::Later,
                k => Fate::AfterShows(k),
            },
            repl_err,
            lease_false_from: lease,
            crash_after: crash,
        }),
    ]
}

fn base_strategy() -> impl Strategy<Value = Action> {
    prop_oneof![
        6 => (1usize..4).prop_map(Action::Commit),
        10 => (any::<usize>(), 1usize..5).prop_map(|(i, k)| Action::Advance(i, k)),
        4 => any::<usize>().prop_map(Action::Kill),
        5 => any::<usize>().prop_map(Action::Revive),
        2 => Just(Action::KillLeader),
        6 => (1usize..5, any::<bool>(), prop_oneof![Just(None), (0u64..4).prop_map(Some)], prop_oneof![3 => Just(0u8), 1 => any::<u8>()])
            .prop_map(|(n, strict, lag, excluded)| Action::Reconfig { n, strict, lag, excluded }),
    ]
}

fn xaction_strategy() -> impl Strategy<Value = XAction> {
    prop_oneof![
        30 => base_strategy().prop_map(XAction::Base),
        7 => (
            any::<usize>(),
            any::<u8>(),
            prop_oneof![3 => Just(0u8), 1 => any::<u8>()],
            prop_oneof![3 => Just(0u8), 1 => any::<u8>()],
            prop_oneof![6 => Just(false), 1 => Just(true)],
            any::<u8>(),
            fault_strategy(),
            prop_oneof![6 => Just(0u8), 1 => Just(1u8), 1 => Just(2u8)],
        )
            .prop_map(|(c, reach, late, fail, blind, leftover, fault, after)| XAction::Elect { c, reach, late, fail, blind, leftover, fault, after }),
        26 => fault_strategy().prop_map(XAction::Exec),
        3 => Just(XAction::ReloadLands),
        1 => Just(XAction::Restart),
        2 => (0u8..3).prop_map(XAction::SetMode),
        1 => Just(XAction::GoPriority),
    ]
}

fn run_xworld(
    standbys: usize,
    n0: usize,
    steady: bool,
    actions: &[XAction],
) -> Result<XStats, String> {
    let mut x = XWorld::new(standbys, n0, steady);
    for (k, a) in actions.iter().enumerate() {
        x.step(a).map_err(|e| format!("step {k}: {e}"))?;
    }
    Ok(x.core.x.clone())
}

const XCASES: u32 = 2500;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(XCASES))]

    /// The real executor, under crashes, delayed reloads and failing I/O, keeps
    /// SI-1 and invariant I true on (DCS, effective) and (DCS, file) after
    /// every I/O call, and no granted election loses an acknowledged commit.
    #[test]
    fn executor_keeps_the_invariants_under_every_fault(
        standbys in 2usize..6,
        n0 in 1usize..4,
        steady in any::<bool>(),
        actions in prop::collection::vec(xaction_strategy(), 20..220),
    ) {
        run_xworld(standbys, n0, steady, &actions).map_err(TestCaseError::fail)?;
    }
}

/// The generator must really reach the paths the property is about. If this
/// fails the property above proves less than it claims.
#[test]
fn model_executor_actually_exercises_the_paths() {
    use proptest::test_runner::{Config, TestRng, TestRunner};
    let total = Mutex::new(XStats::default());
    // Fixed seed: this test asserts coverage MINIMUMS, which are a property of
    // the generator, not of the system. With a random seed a run can land just
    // below a minimum (CI on 2026-11-15 hit pre_rewrite = 5 with a minimum of > 5). The
    // invariant-checking property tests keep their random seeds.
    let config = Config {
        cases: XCASES,
        ..Config::default()
    };
    let mut runner = TestRunner::new_with_rng(
        config.clone(),
        TestRng::deterministic_rng(config.rng_algorithm),
    );

    let strat = (
        2usize..6,
        1usize..4,
        any::<bool>(),
        prop::collection::vec(xaction_strategy(), 20..220),
    );
    runner
        .run(&strat, |(s, n0, steady, actions)| {
            let st = run_xworld(s, n0, steady, &actions).map_err(TestCaseError::fail)?;
            total.lock().unwrap().add(&st);
            Ok(())
        })
        .unwrap();
    let t = total.lock().unwrap().clone();
    eprintln!("executor model coverage over {XCASES} histories: {t:#?}");
    assert!(t.exec_cycles > 10_000, "executor barely ran: {t:?}");
    assert!(t.crashes > 500, "too few crashes injected: {t:?}");
    assert!(t.restarts > 2_000, "too few restarts: {t:?}");
    assert!(
        t.relax_after_restart > 200,
        "too few relaxations after a restart: {t:?}"
    );
    assert!(t.relax_writes > 400, "q rarely relaxed: {t:?}");
    assert!(t.show_mismatch > 250, "too few SHOW mismatches: {t:?}");
    assert!(
        t.reload_delivered_late > 20,
        "late reloads rarely landed: {t:?}"
    );
    assert!(t.dcs_not_applied > 45, "no Ok(false) injected: {t:?}");
    assert!(t.dcs_err > 50, "no DCS Err injected: {t:?}");
    assert!(
        t.dcs_err_applied > 50,
        "no applied-then-Err injected: {t:?}"
    );
    assert!(t.set_pg_fail_before > 150, "set_pg fail-before rare: {t:?}");
    assert!(t.set_pg_fail_after > 150, "set_pg fail-after rare: {t:?}");
    assert!(t.repl_err > 250, "replication errors rare: {t:?}");
    assert!(t.lease_fault > 1_500, "lease faults rare: {t:?}");
    assert!(t.t8_done > 60, "T8 rarely completed: {t:?}");
    assert!(t.t9_done > 70, "T9 rarely completed: {t:?}");
    // The hand-off now waits for every voter to catch up (about 78 here).
    assert!(t.t7_done > 40, "T7 rarely completed: {t:?}");
    assert!(t.finalize_match > 90, "match finalization rare: {t:?}");
    assert!(t.finalize_reset > 20, "reset finalization rare: {t:?}");
    assert!(t.commits_skipped_blind > 10, "no blind window: {t:?}");
    assert!(t.pre_ok > 150, "pre_promote_sync rarely succeeded: {t:?}");
    assert!(t.pre_err > 40, "pre_promote_sync rarely failed: {t:?}");
    assert!(t.pre_crash > 15, "no crash inside pre_promote_sync: {t:?}");
    assert!(
        t.pre_rewrite > 5,
        "no pre-promote rewrite of a value already in force: {t:?}"
    );
    assert!(t.pre_unconfirmed > 20, "SHOW never stayed old: {t:?}");
    assert!(
        t.wrote_not_promoted > 30,
        "no write without promotion: {t:?}"
    );
    assert!(
        t.promote_fail_after_write > 15,
        "no failed pg_ctl promote after the write: {t:?}"
    );
    assert!(
        t.window_commits > 50,
        "the new leader never committed in the promotion window: {t:?}"
    );
    // A node being removed looks like an excluded voter to the executor: the
    // histories must take such voters out of V and then kill them.
    assert!(
        t.excluded_voter_left_v > EXCLUDED_LEFT_V_FLOOR,
        "no excluded voter ever left V: {t:?}"
    );
    assert!(
        t.killed_after_leaving_v > KILLED_AFTER_LEAVING_FLOOR,
        "no excluded voter was killed after it left V: {t:?}"
    );
}
// The fixed seed gives 427 and 156; the floors are about half.
const EXCLUDED_LEFT_V_FLOOR: usize = 200;
const KILLED_AFTER_LEAVING_FLOOR: usize = 70;

/// A voter is excluded the way a removal excludes it, the executor drains it
/// out of `V`, then it dies and the primary dies: no election may lose an
/// acknowledged commit, and SI-1 holds after every I/O call (the model's own
/// checks run in `step`).
fn drain_then_kill_history() -> impl Strategy<Value = (usize, usize, Vec<XAction>)> {
    (3usize..6, 1usize..3).prop_flat_map(|(standbys, n0)| {
        (
            Just(standbys),
            Just(n0),
            1..=standbys,
            prop::collection::vec(
                prop_oneof![
                    3 => (1usize..4).prop_map(|k| XAction::Base(Action::Commit(k))),
                    4 => (any::<usize>(), 1usize..5).prop_map(|(i, k)| XAction::Base(Action::Advance(i, k))),
                    2 => Just(XAction::Exec(Fault::default())),
                ],
                0..12,
            ),
            prop::collection::vec(Just(XAction::Exec(Fault::default())), 3..10),
            prop::collection::vec(
                prop_oneof![
                    3 => (1usize..4).prop_map(|k| XAction::Base(Action::Commit(k))),
                    4 => (any::<usize>(), 1usize..5).prop_map(|(i, k)| XAction::Base(Action::Advance(i, k))),
                ],
                0..6,
            ),
            any::<usize>(),
            any::<u8>(),
        )
            .prop_map(move |(standbys, n0, victim, before, drain, after, c, reach)| {
                let mut acts = before;
                acts.push(XAction::Base(Action::Reconfig {
                    n: n0,
                    strict: false,
                    lag: None,
                    excluded: 1u8 << (victim % 8),
                }));
                acts.extend(drain);
                acts.extend(after);
                acts.push(XAction::Base(Action::Kill(victim)));
                acts.push(XAction::Base(Action::KillLeader));
                acts.push(XAction::Elect {
                    c,
                    reach: reach | 1,
                    late: 0,
                    fail: 0,
                    blind: false,
                    leftover: 0,
                    fault: Fault::default(),
                    after: 0,
                });
                (standbys, n0, acts)
            })
    })
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(1500))]
    #[test]
    fn drained_member_then_killed_never_loses_an_acknowledged_commit(
        (standbys, n0, acts) in drain_then_kill_history(),
    ) {
        run_xworld(standbys, n0, true, &acts).map_err(TestCaseError::fail)?;
    }
}
/// The election's pre-promote write must not trust SHOW alone. Five standbys, steady
/// `ANY 4 (n1..n5)`, q = 1. n5 once left `postgresql.auto.conf` at `ANY 1 (n1)`
/// (a pre-promote write whose reload never landed) while its effective value is
/// exactly what the election wants, `ANY 4 (n0,n1,n2,n3,n4)`. Without the write the
/// first executor cycle's reload makes the weak file effective while `/sync` still
/// holds the old record, an acknowledged commit sits on n5 alone, and a later
/// election grants a candidate that lacks it.
#[test]
fn election_rewrites_a_value_that_show_already_shows_when_the_file_differs() {
    let el = |c: usize, reach: u8, leftover: u8| XAction::Elect {
        c,
        reach,
        late: 0,
        fail: 0,
        blind: false,
        leftover,
        fault: Fault::default(),
        after: 0,
    };
    let mut x = XWorld::new(5, 4, true);
    let target: Names = ["n0", "n1", "n2", "n3", "n4"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    x.core.standby_pg[5] = PgVals {
        file: any_text(&Names::from(["n1".to_string()]), 1),
        effective: any_text(&target, 4),
        land_after: None,
    };
    let acts = [
        XAction::Base(Action::KillLeader),
        // leftover bit 7: the candidate keeps the value it holds.
        el(5, 0xFF, 128),
        XAction::Exec(Fault::default()),
        XAction::Base(Action::Commit(1)),
        XAction::Base(Action::Advance(1, 4)),
        XAction::Base(Action::KillLeader),
        el(2, !(1 << 1), 0),
    ];
    for (k, a) in acts.iter().enumerate() {
        x.step(a).unwrap_or_else(|e| panic!("step {k}: {e}"));
    }
    assert_eq!(x.core.pg.file, x.core.pg.effective);
}

/// The directed generator reaches what it is for: the excluded voter leaves
/// `V` before it is killed in a good share of the histories.
#[test]
fn the_drain_histories_kill_a_voter_that_already_left_v() {
    use proptest::test_runner::{Config, TestRng, TestRunner};
    let config = Config {
        cases: 300,
        ..Config::default()
    };
    let mut runner = TestRunner::new_with_rng(
        config.clone(),
        TestRng::deterministic_rng(config.rng_algorithm),
    );
    let total = Mutex::new(XStats::default());
    runner
        .run(&drain_then_kill_history(), |(s, n0, acts)| {
            let st = run_xworld(s, n0, true, &acts).map_err(TestCaseError::fail)?;
            total.lock().unwrap().add(&st);
            Ok(())
        })
        .unwrap();
    let t = total.lock().unwrap().clone();
    // The fixed seed gives 300 and 300 of 300 histories; the floor is half.
    assert!(t.excluded_voter_left_v >= 150, "{t:?}");
    assert!(t.killed_after_leaving_v >= 150, "{t:?}");
}
