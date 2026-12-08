//! Model: the former leader re-campaigns in the quorum window (S6 (8)).
//!
//! Breadth-first over every interleaving of a small cluster (no random
//! sampling). It drives the REAL `recampaign_vote_decision`,
//! `quorum_vote_decision_with_history`, `recovery_vote_decision`, and the
//! REAL gate (`recampaign_state` and `writer_proof`, through
//! `recampaign_record_gate`) on a `/sync` and `/timeline` built from the
//! model state.
//!
//! # Abstraction
//!
//! * 3 nodes `n0..n2`. A log is a list of entries `(term, seq)`: `seq 0` is
//!   the marker a promote writes (a new timeline), `seq 1` is a commit the
//!   leader of that term wrote (at most one per term). A node's timeline is
//!   the term of its last entry and its LSN the log length. A promote creates
//!   the term `max term + 1`, so a timeline number names one history (D6 I1).
//! * A standby catches up with its primary in one step (`CatchUp`); not
//!   catching up is an interleaving of its own.
//! * A commit is acknowledged when the writing primary's `pg_n` nodes of its
//!   `pg_names` that stream from it hold it (`pg_n = 0`: at once, the
//!   asynchronous window). Acknowledgement is never undone.
//! * The DCS keeps `/sync` (leader, V, q), `/timeline` (term, primary,
//!   pending) and the leader lock. The executor is split into the steps that
//!   matter: `Finalize` (the first `/sync` write of a term), `Window`
//!   (`q` up to `|V|`, PostgreSQL's list cleared), `Clear`
//!   (`V = {}`), and `Relax` (a new list of caught-up standbys, `n = 1`).
//! * Elections: `Elect` (normal vote), `Recamp` (this module), `Recover` (an
//!   operator grant naming the lost voters). The vote reads every voter that
//!   is alive and not `hung` and fences it (its walreceiver stops).
//! * A lock holder loses the lock (`ExpireLock`) and fences itself, except
//!   with `zombie`, where its PostgreSQL stays writable (pg-ha hung).
//! * `LateWrite`: a `/sync` value a former leader wrote earlier lands again
//!   after it lost the lock (the write has no compare-and-set on the lock).
//! * Nodes crash and come back with their log; `LoseTail` drops the last
//!   commit of a stopped node (a broken durability premise: an unflushed
//!   commit was acknowledged); `ManualPromote` promotes a standby outside
//!   pg-ha (no `/timeline` write).
//!
//! # Property checked after every step
//!
//! After a promote to term `T`, every commit acknowledged in a term below
//! `T` is in the promoted node's log, for ever (a zombie that keeps
//! acknowledging violates it). An operator grant (`Recover`) accepts the
//! loss of what the chosen node lacks: the acknowledged set restarts from
//! its log.
//!
//! # Liveness
//!
//! In every reachable state where the gate is open for a stopped node, the
//! lock is free, no node is writable and every voter answers, `Recamp` is
//! granted (the soak's state heals without an operator).
//!
//! # Mutations (each must produce a counterexample)
//!
//! * no writer proof (R2): through the operator's grant, and through a late
//!   `/sync` write;
//! * the node's own pending promote counted as proof by itself (late write
//!   plus the operator's grant);
//! * a voter ahead is ignored (needs `LoseTail`);
//! * a silent voter is ignored (needs `Hang` and a writable voter).
//!
//! A writable primary that answers is also on a newer timeline here, so
//! ignoring `PrimaryAlive` is caught by the table in `quorum/tests.rs`, as
//! are a leader that is a voter (the executor never writes one) and the
//! timeline-loss override (not modelled).
//!
//! # Scope
//!
//! The adversaries `LateWrite`, `LoseTail` and `ManualPromote` also break
//! premises of the normal vote; with them only the re-campaign's promotes
//! are checked, and a loss another election caused is accepted first.
//! `ManualPromote` promotes a voter only: the vote asks voters only, so a
//! promote outside pg-ha of a non-voter is seen by no vote. `LoseTail` drops
//! only a commit a running voter holds: a commit nobody else holds is the
//! remaining risk every single-writer failover has.
use super::*;
use crate::cluster::{ClusterTimeline, PendingPromote, SyncKind, SyncState, TimelineRecord};
use crate::ha::recampaign::{GateRule, recampaign_record_gate};
use crate::quorum::{
    AncestorEnd, RecampaignRule, VoteDecision, WalPosition, quorum_vote_decision_with_history,
    recampaign_decide, recovery_vote_decision,
};
use crate::synchronous_mode::SynchronousMode;
use std::collections::{HashMap, VecDeque};
const N: usize = 3;
type Mask = u8;
fn bit(i: usize) -> Mask {
    1 << i
}
fn name(i: usize) -> String {
    format!("n{i}")
}
fn names(mask: Mask) -> Names {
    (0..N).filter(|i| mask & bit(*i) != 0).map(name).collect()
}
fn eid(term: u8, seq: u8) -> u8 {
    term << 2 | seq
}
fn term_of(e: u8) -> u8 {
    e >> 2
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Sync {
    leader: Option<u8>,
    v: Mask,
    q: u8,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Rec {
    term: u8,
    primary: Option<u8>,
    /// `(node, base timeline)` of a promote written before `pg_ctl promote`.
    pending: Option<(u8, u8)>,
    /// The pending promote's node restarted or stopped: it cannot finish.
    void: bool,
}
/// What the executor installs in the first cycle of a term.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Fin {
    node: u8,
    /// `(V', q)` of `post_promotion_state`, or `None` (the `/sync` was not
    /// a window the node could take over: write `(me, {}, 0)`).
    post: Option<(Mask, u8)>,
    /// PostgreSQL's list at the promote.
    pg: (Mask, u8),
    /// The election was a re-campaign: `/sync` already names the node.
    keep: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct St {
    log: [Vec<u8>; N],
    alive: [bool; N],
    hung: [bool; N],
    /// PostgreSQL accepts writes.
    primary: [bool; N],
    stream: [Option<u8>; N],
    lock: Option<u8>,
    sync: Sync,
    rec: Rec,
    pg_names: [Mask; N],
    pg_n: [u8; N],
    /// Bit `eid` set: acknowledged.
    acked: u32,
    /// The last promote: term, the set of entries its log held, and whether
    /// the re-campaign elected it.
    promo: Option<(u8, u32, bool)>,
    fin: Option<Fin>,
    /// The holder relaxed `q` this term (the window does not open again).
    settled: bool,
    /// `/sync` values leaders wrote, with the writer (for `LateWrite`; empty
    /// unless late writes are modelled).
    hist: Vec<(Sync, u8)>,
    /// Elected, `/timeline` pending written, PostgreSQL not promoted yet.
    elected: Option<(u8, Fin, bool)>,
    budget: Budget,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Budget {
    promotes: u8,
    writes: u8,
    crashes: u8,
    recovers: u8,
    late: u8,
    hangs: u8,
    tail: u8,
    manual: u8,
}
#[derive(Debug, Clone, Copy)]
struct Cfg {
    gate: GateRule,
    vote: RecampaignRule,
    zombie: bool,
    hang: bool,
    late_writes: bool,
    tail_loss: bool,
    manual: bool,
    crashes: u8,
    /// Check every promote, not only the re-campaign's (off where the
    /// adversary also breaks a premise of the other elections).
    check_all: bool,
    recover: bool,
    promotes: u8,
    writes: u8,
}
impl Cfg {
    fn base() -> Self {
        Cfg {
            gate: GateRule::REAL,
            vote: RecampaignRule::REAL,
            zombie: false,
            hang: false,
            late_writes: false,
            tail_loss: false,
            manual: false,
            crashes: 1,
            check_all: true,
            recover: true,
            promotes: 3,
            writes: 3,
        }
    }
}
fn top_term(log: &[u8]) -> u8 {
    log.last().map_or(0, |e| term_of(*e))
}
fn mask_of(log: &[u8]) -> u32 {
    log.iter().fold(0u32, |m, e| m | 1u32 << e)
}
impl St {
    fn new(c: &Cfg) -> St {
        let log = vec![eid(1, 0)];
        let mut st = St {
            log: [log.clone(), log.clone(), log],
            alive: [true; N],
            hung: [false; N],
            primary: [true, false, false],
            stream: [None, Some(0), Some(0)],
            lock: Some(0),
            sync: Sync {
                leader: Some(0),
                v: bit(1) | bit(2),
                q: 1,
            },
            rec: Rec {
                term: 1,
                primary: Some(0),
                pending: None,
                void: false,
            },
            pg_names: [bit(1) | bit(2), 0, 0],
            pg_n: [1, 0, 0],
            acked: 0,
            promo: None,
            fin: None,
            settled: false,
            hist: Vec::new(),
            elected: None,
            budget: Budget {
                promotes: c.promotes,
                writes: c.writes,
                crashes: c.crashes,
                recovers: u8::from(c.recover),
                late: u8::from(c.late_writes),
                hangs: u8::from(c.hang),
                tail: u8::from(c.tail_loss),
                manual: u8::from(c.manual),
            },
        };
        st.hist.clear();
        st
    }
    fn max_term(&self) -> u8 {
        self.log.iter().map(|l| top_term(l)).max().unwrap_or(0)
    }
    fn position(&self, i: usize) -> WalPosition {
        WalPosition {
            name: name(i),
            in_recovery: !self.primary[i],
            timeline: u64::from(top_term(&self.log[i])),
            lsn: self.log[i].len() as u64,
        }
    }
    /// The latest timeline as D6 establishes it (`resolve_latest`): `Ok(term)`,
    /// or `Err(node)` while `node`'s promote is unresolved (only it may
    /// campaign).
    fn latest(&self) -> Result<u8, u8> {
        match self.rec.pending {
            None => Ok(self.rec.term),
            Some((p, base)) => {
                if let Some(t) = self.created(base) {
                    Ok(t)
                } else if self.rec.void {
                    Ok(self.rec.term)
                } else {
                    Err(p)
                }
            }
        }
    }
    /// A running node publishes a timeline above the pending promote's base.
    fn created(&self, base: u8) -> Option<u8> {
        (0..N)
            .filter(|i| self.alive[*i])
            .map(|i| top_term(&self.log[i]))
            .filter(|t| *t > base)
            .max()
    }
    /// The node whose pending promote created the latest timeline.
    fn created_by(&self) -> Option<String> {
        let (p, base) = self.rec.pending?;
        self.created(base).map(|_| name(usize::from(p)))
    }
    fn eligible(&self, c: usize) -> bool {
        match self.latest() {
            Ok(t) => top_term(&self.log[c]) == t,
            Err(p) => usize::from(p) == c,
        }
    }
    fn sync_state(&self) -> SyncState {
        SyncState {
            leader: self
                .sync
                .leader
                .map(|l| name(usize::from(l)))
                .unwrap_or_default(),
            sync_standby: Some(names(self.sync.v).into_iter().collect::<Vec<_>>().join(",")),
            quorum: u32::from(self.sync.q),
            kind: SyncKind::Quorum,
        }
    }
    fn timeline(&self) -> ClusterTimeline {
        ClusterTimeline::Record {
            record: TimelineRecord {
                timeline: u64::from(self.rec.term),
                begin: 0,
                primary: self
                    .rec
                    .primary
                    .map(|p| name(usize::from(p)))
                    .unwrap_or_default(),
                generation: 0,
                pending: self.rec.pending.map(|(p, base)| PendingPromote {
                    node: name(usize::from(p)),
                    base_timeline: u64::from(base),
                    base_begin: 0,
                    generation: 0,
                    postmaster_start: None,
                }),
            },
            version: 1,
        }
    }
    /// The answers of the voters (other than `c`) that are alive and answer.
    fn answers(&self, c: usize) -> Vec<WalPosition> {
        (0..N)
            .filter(|i| *i != c && self.sync.v & bit(*i) != 0)
            .filter(|i| self.alive[*i] && !self.hung[*i])
            .map(|i| self.position(i))
            .collect()
    }
    /// The voters that must answer: running members.
    fn expected(&self, c: usize) -> Names {
        names(
            (0..N)
                .filter(|i| *i != c && self.sync.v & bit(*i) != 0 && self.alive[*i])
                .fold(0, |m, i| m | bit(i)),
        )
    }
    fn fence_answerers(&mut self, c: usize) {
        for i in 0..N {
            if i != c && self.sync.v & bit(i) != 0 && self.alive[i] && !self.hung[i] {
                self.stream[i] = None;
            }
        }
    }
    fn ancestors(&self, c: usize) -> Vec<AncestorEnd> {
        let mut out = Vec::new();
        for (idx, w) in self.log[c].windows(2).enumerate() {
            if term_of(w[1]) != term_of(w[0]) {
                out.push(AncestorEnd {
                    timeline: u64::from(term_of(w[0])),
                    switchpoint: idx as u64 + 1,
                });
            }
        }
        out
    }
    fn settle_acks(&mut self) {
        for w in 0..N {
            if !(self.alive[w] && self.primary[w]) {
                continue;
            }
            let e = eid(top_term(&self.log[w]), 1);
            if !self.log[w].contains(&e) || self.acked & (1 << e) != 0 {
                continue;
            }
            let holders = (0..N)
                .filter(|i| {
                    self.pg_names[w] & bit(*i) != 0
                        && self.alive[*i]
                        && self.stream[*i] == Some(w as u8)
                        && self.log[*i].contains(&e)
                })
                .count();
            if holders >= usize::from(self.pg_n[w]) {
                self.acked |= 1 << e;
            }
        }
    }
    /// The property: an acknowledged commit of a term below the last promote's
    /// is in the promoted log.
    fn violation(&self, check_all: bool) -> Option<String> {
        let (term, mask, recamp) = self.promo?;
        if !(recamp || check_all) {
            return None;
        }
        let below = (1u32 << (u32::from(term) << 2)) - 1;
        let lost = self.acked & below & !mask;
        (lost != 0).then(|| format!("acknowledged entries {lost:#b} are not in the log of the node promoted to term {term}"))
    }
    /// Remember a `/sync` value for a later `LateWrite`. Only values that
    /// open the window (`q >= |V|`) are kept: another value cannot open the
    /// re-campaign gate (a late write of one is a loss of the normal vote,
    /// the known missing compare-and-set, not what this model checks).
    fn push_hist(&mut self, writer: u8, keep: bool) {
        if !keep || self.budget.late == 0 || self.sync.q < self.sync.v.count_ones() as u8 {
            return;
        }
        let entry = (self.sync.clone(), writer);
        if !self.hist.contains(&entry) {
            self.hist.push(entry);
            if self.hist.len() > 2 {
                self.hist.remove(0);
            }
        }
    }
    fn holder_ready(&self, l: usize) -> bool {
        self.lock == Some(l as u8) && self.alive[l] && self.primary[l]
    }
}
/// Acquire the lock and write `/timeline` pending (the election's end).
fn acquire(st: &mut St, c: usize, fin: Fin, recover: bool) {
    st.fence_answerers(c);
    st.lock = Some(c as u8);
    // `plan_promote`: the base is the node's own newest timeline.
    st.rec.pending = Some((c as u8, top_term(&st.log[c])));
    st.rec.void = false;
    st.elected = Some((c as u8, fin, recover));
}
fn successors(st: &St, cfg: &Cfg) -> Vec<(String, St)> {
    let mut out: Vec<(String, St)> = Vec::new();
    let mut push = |label: String, mut s: St| {
        s.settle_acks();
        out.push((label, s));
    };
    for i in 0..N {
        // Write
        if st.alive[i] && st.primary[i] && st.budget.writes > 0 {
            let e = eid(top_term(&st.log[i]), 1);
            if !st.log[i].contains(&e) {
                let mut s = st.clone();
                s.log[i].push(e);
                s.budget.writes -= 1;
                push(format!("Write(n{i})"), s);
            }
        }
        // Replicate everything the primary has (the prefix it holds)
        if let Some(l) = st.stream[i].map(usize::from)
            && st.alive[i]
            && st.alive[l]
            && st.primary[l]
            && st.log[i].len() < st.log[l].len()
            && st.log[l][..st.log[i].len()] == st.log[i][..]
        {
            let mut s = st.clone();
            s.log[i] = s.log[l].clone();
            push(format!("CatchUp(n{i}<-n{l})"), s);
        }
        // Follow the lock holder (rewinding a diverged log)
        if let Some(l) = st.lock.map(usize::from)
            && l != i
            && st.alive[i]
            && !st.primary[i]
            && st.stream[i] != Some(l as u8)
            && st.holder_ready(l)
            && st.elected.is_none()
        {
            let mut s = st.clone();
            let common = s.log[i]
                .iter()
                .zip(&s.log[l])
                .take_while(|(a, b)| a == b)
                .count();
            s.log[i].truncate(common);
            s.stream[i] = Some(l as u8);
            push(format!("Follow(n{i}->n{l})"), s);
        }
        // Crash / revive
        if st.alive[i] && st.budget.crashes > 0 {
            let mut s = st.clone();
            s.alive[i] = false;
            s.primary[i] = false;
            s.stream[i] = None;
            s.hung[i] = false;
            if s.lock == Some(i as u8) {
                s.lock = None;
                s.fin = None;
            }
            if s.elected.as_ref().is_some_and(|e| usize::from(e.0) == i) {
                s.elected = None;
            }
            s.budget.crashes -= 1;
            push(format!("Crash(n{i})"), s);
        }
        if !st.alive[i] {
            let mut s = st.clone();
            s.alive[i] = true;
            // A restarted server cannot finish a promote it had pending.
            if s.rec.pending.is_some_and(|(p, _)| usize::from(p) == i) {
                s.rec.void = true;
            }
            push(format!("Revive(n{i})"), s);
        }
        // Hang / unhang a node's REST (its PostgreSQL keeps running)
        if cfg.hang && st.alive[i] && !st.hung[i] && st.budget.hangs > 0 {
            let mut s = st.clone();
            s.hung[i] = true;
            s.budget.hangs -= 1;
            push(format!("Hang(n{i})"), s);
        }
        if st.hung[i] {
            let mut s = st.clone();
            s.hung[i] = false;
            push(format!("Unhang(n{i})"), s);
        }
        // The last commit of a stopped node is gone.
        if cfg.tail_loss
            && st.budget.tail > 0
            && !st.primary[i]
            && st.lock != Some(i as u8)
            && st.log[i].last().is_some_and(|e| {
                *e & 3 == 1
                    && (0..N).any(|k| {
                        k != i && st.alive[k] && st.sync.v & bit(k) != 0 && st.log[k].contains(e)
                    })
            })
        {
            let mut s = st.clone();
            s.log[i].pop();
            s.budget.tail -= 1;
            push(format!("LoseTail(n{i})"), s);
        }
        // A standby promoted by hand.
        if cfg.manual
            && st.budget.manual > 0
            && st.budget.promotes > 0
            && st.alive[i]
            && !st.primary[i]
            && st.sync.v & bit(i) != 0
            && st.lock.is_none()
            && st.elected.is_none()
        {
            let mut s = st.clone();
            let t = s.max_term() + 1;
            s.log[i].push(eid(t, 0));
            s.primary[i] = true;
            s.stream[i] = None;
            s.pg_names[i] = 0;
            s.pg_n[i] = 0;
            s.budget.manual -= 1;
            s.budget.promotes -= 1;
            push(format!("ManualPromote(n{i})"), s);
        }
    }
    // The lock holder loses the lock.
    if let Some(h) = st.lock.map(usize::from) {
        let mut s = st.clone();
        s.lock = None;
        s.fin = None;
        s.elected = None;
        if !cfg.zombie {
            s.primary[h] = false;
            s.stream[h] = None;
        }
        push(format!("ExpireLock(n{h})"), s);
    }
    // A zombie (writable without the lock) is finally stopped.
    for i in 0..N {
        if st.primary[i] && st.lock != Some(i as u8) && cfg.zombie {
            let mut s = st.clone();
            s.primary[i] = false;
            s.stream[i] = None;
            push(format!("StopZombie(n{i})"), s);
        }
    }
    // After the election: write the promote, confirm, executor.
    if let Some((c, fin, recover)) = st.elected.clone() {
        let c = usize::from(c);
        if st.lock == Some(c as u8) && st.alive[c] {
            let mut s = st.clone();
            let t = s.max_term() + 1;
            s.log[c].push(eid(t, 0));
            s.primary[c] = true;
            s.stream[c] = None;
            s.pg_names[c] = fin.pg.0;
            s.pg_n[c] = fin.pg.1;
            if recover || !(cfg.check_all || fin.keep) {
                // The operator accepted what this node lacks, or an election
                // this run does not check lost it: what the re-campaign
                // must keep is what is still acknowledged after it.
                s.acked &= mask_of(&s.log[c]);
            }
            s.promo = Some((t, mask_of(&s.log[c]), fin.keep));
            s.budget.promotes -= 1;
            s.fin = Some(fin);
            s.settled = false;
            s.elected = None;
            push(format!("Promote(n{c})"), s);
        }
    }
    if let Some(c) = st.lock.map(usize::from)
        && st.holder_ready(c)
        && st.elected.is_none()
    {
        // Confirm `/timeline` (the Hold cycle).
        let top = top_term(&st.log[c]);
        if st.rec.primary != Some(c as u8) || st.rec.term != top || st.rec.pending.is_some() {
            let mut s = st.clone();
            s.rec = Rec {
                term: top,
                primary: Some(c as u8),
                pending: None,
                void: false,
            };
            push(format!("Confirm(n{c})"), s);
        }
        // Executor, first cycle of a term.
        if let Some(fin) = st.fin.clone()
            && fin.node == c as u8
            && !fin.keep
        {
            let mut s = st.clone();
            s.sync = match fin.post {
                Some((v, q)) => Sync {
                    leader: Some(c as u8),
                    v,
                    q,
                },
                None => Sync {
                    leader: Some(c as u8),
                    v: 0,
                    q: 0,
                },
            };
            s.fin = None;
            s.push_hist(c as u8, cfg.late_writes);
            push(format!("Finalize(n{c})"), s);
        }
        if st.sync.leader == Some(c as u8) && st.fin.is_none() {
            let v_len = st.sync.v.count_ones() as u8;
            // q up to |V| and PostgreSQL's list cleared (the planner raises q
            // before it lowers n; both steps are one here).
            if !st.settled
                && ((v_len > 0 && st.sync.q < v_len) || (st.sync.q >= v_len && st.pg_n[c] > 0))
            {
                let mut s = st.clone();
                s.sync.q = s.sync.q.max(v_len);
                s.pg_names[c] = 0;
                s.pg_n[c] = 0;
                s.push_hist(c as u8, cfg.late_writes);
                push(format!("Window(n{c})"), s);
            }
            // `V = {}`
            if st.sync.q >= v_len && st.pg_n[c] == 0 && st.sync.v != 0 {
                let mut s = st.clone();
                s.sync.v = 0;
                s.sync.q = 0;
                s.push_hist(c as u8, cfg.late_writes);
                push(format!("Clear(n{c})"), s);
            }
            // A new list of the standbys that hold the whole log, n = 1.
            if st.sync.q >= v_len && st.pg_n[c] == 0 {
                let caught: Mask = (0..N)
                    .filter(|i| {
                        *i != c
                            && st.alive[*i]
                            && st.stream[*i] == Some(c as u8)
                            && st.log[*i] == st.log[c]
                    })
                    .fold(0, |m, i| m | bit(i));
                if caught != 0 {
                    let mut s = st.clone();
                    s.sync.v = caught;
                    s.sync.q = caught.count_ones() as u8 - 1;
                    s.pg_names[c] = caught;
                    s.pg_n[c] = 1;
                    s.settled = true;
                    s.push_hist(c as u8, cfg.late_writes);
                    push(format!("Relax(n{c})"), s);
                }
            }
        }
    }
    // A `/sync` write of a former leader lands late.
    if cfg.late_writes && st.budget.late > 0 {
        for (value, writer) in &st.hist {
            if st.lock != Some(*writer) && *value != st.sync {
                let mut s = st.clone();
                s.sync = value.clone();
                s.hist.clear();
                s.budget.late -= 1;
                push(format!("LateWrite(n{writer})"), s);
            }
        }
    }
    // Elections.
    if st.lock.is_none() && st.elected.is_none() && st.budget.promotes > 0 {
        for c in 0..N {
            if !st.alive[c] || st.hung[c] || st.primary[c] {
                continue;
            }
            let cand = st.position(c);
            let anc = st.ancestors(c);
            let voters = names(st.sync.v);
            let answers = st.answers(c);
            let v_len = st.sync.v.count_ones() as u8;
            // normal vote
            if st.sync.v & bit(c) != 0 && st.eligible(c) {
                let granted = matches!(
                    quorum_vote_decision_with_history(
                        &cand,
                        &voters,
                        usize::from(st.sync.q),
                        &answers,
                        &anc
                    ),
                    VoteDecision::Granted { .. }
                );
                if granted {
                    let old = st.sync.leader;
                    let mut v2 = st.sync.v & !bit(c);
                    if let Some(o) = old
                        && usize::from(o) != c
                    {
                        v2 |= bit(usize::from(o));
                    }
                    let n_post = v_len - st.sync.q.min(v_len);
                    let fin = Fin {
                        node: c as u8,
                        post: (st.sync.q < v_len).then_some((v2, st.sync.q)),
                        pg: if st.sync.q < v_len {
                            (v2, n_post)
                        } else {
                            (0, 0)
                        },
                        keep: false,
                    };
                    let mut s = st.clone();
                    acquire(&mut s, c, fin, false);
                    push(format!("Elect(n{c})"), s);
                }
            }
            // the former leader re-campaigns
            let gate = recampaign_record_gate(
                cfg.gate,
                Some(&st.sync_state()),
                SynchronousMode::Quorum,
                &st.timeline(),
                st.created_by().as_deref(),
                &name(c),
            ) && st.eligible(c);
            if gate {
                let mut cand = cand.clone();
                if let Ok(t) = st.latest() {
                    cand.timeline = cand.timeline.max(u64::from(t));
                }
                let expected = st.expected(c);
                let granted = matches!(
                    recampaign_decide(&cand, &voters, &expected, &answers, cfg.vote),
                    VoteDecision::Granted { .. }
                );
                if granted {
                    let fin = Fin {
                        node: c as u8,
                        post: None,
                        pg: (st.pg_names[c], st.pg_n[c]),
                        keep: true,
                    };
                    let mut s = st.clone();
                    acquire(&mut s, c, fin, false);
                    push(format!("Recamp(n{c})"), s);
                }
            }
            // the operator's grant (`recover`)
            if cfg.recover
                && st.budget.recovers > 0
                && st.sync.v & bit(c) != 0
                && st.sync.q >= v_len
                && st.eligible(c)
            {
                let others: Vec<usize> = (0..N)
                    .filter(|i| *i != c && st.sync.v & bit(*i) != 0)
                    .collect();
                for sub in 1u8..(1 << others.len()) {
                    let lost: Mask = others
                        .iter()
                        .enumerate()
                        .filter(|(k, _)| sub & (1 << k) != 0)
                        .fold(0, |m, (_, i)| m | bit(*i));
                    if matches!(
                        recovery_vote_decision(&cand, &voters, &names(lost), &answers, &anc),
                        VoteDecision::Granted { .. }
                    ) {
                        let fin = Fin {
                            node: c as u8,
                            post: None,
                            pg: (0, 0),
                            keep: false,
                        };
                        let mut s = st.clone();
                        s.budget.recovers -= 1;
                        acquire(&mut s, c, fin, true);
                        push(format!("Recover(n{c}, lost={lost:#b})"), s);
                    }
                }
            }
        }
    }
    out
}
struct Outcome {
    states: usize,
    trace: Option<Vec<String>>,
    /// Liveness: states where the gate was open and the vote still refused.
    stuck: Vec<String>,
    /// Liveness: states where `Recamp` was checked and granted.
    healed: usize,
}
fn explore(cfg: &Cfg) -> Outcome {
    explore_from(cfg, St::new(cfg))
}
fn explore_from(cfg: &Cfg, start: St) -> Outcome {
    let mut seen: HashMap<St, usize> = HashMap::new();
    let mut nodes: Vec<(St, usize, String)> = vec![(start.clone(), usize::MAX, String::new())];
    seen.insert(start, 0);
    let mut queue: VecDeque<usize> = VecDeque::from([0]);
    let mut stuck = Vec::new();
    let mut healed = 0;
    while let Some(i) = queue.pop_front() {
        let st = nodes[i].0.clone();
        // liveness
        if st.lock.is_none()
            && st.elected.is_none()
            && st.budget.promotes > 0
            && (0..N).all(|k| !st.primary[k] && !st.hung[k])
        {
            for c in 0..N {
                let gate = st.alive[c]
                    && recampaign_record_gate(
                        cfg.gate,
                        Some(&st.sync_state()),
                        SynchronousMode::Quorum,
                        &st.timeline(),
                        st.created_by().as_deref(),
                        &name(c),
                    )
                    && st.eligible(c);
                if !gate {
                    continue;
                }
                let mut cand = st.position(c);
                if let Ok(t) = st.latest() {
                    cand.timeline = cand.timeline.max(u64::from(t));
                }
                let granted = matches!(
                    recampaign_decide(
                        &cand,
                        &names(st.sync.v),
                        &st.expected(c),
                        &st.answers(c),
                        cfg.vote
                    ),
                    VoteDecision::Granted { .. }
                );
                if granted {
                    healed += 1;
                } else {
                    stuck.push(format!("{:?}", st));
                }
            }
        }
        for (label, next) in successors(&st, cfg) {
            if seen.contains_key(&next) {
                continue;
            }
            let idx = nodes.len();
            let bad = next.violation(cfg.check_all);
            seen.insert(next.clone(), idx);
            nodes.push((next, i, label));
            if let Some(why) = bad {
                let mut trace = vec![why];
                let mut k = idx;
                while k != 0 {
                    trace.push(nodes[k].2.clone());
                    k = nodes[k].1;
                }
                trace.reverse();
                return Outcome {
                    states: nodes.len(),
                    trace: Some(trace),
                    stuck,
                    healed,
                };
            }
            queue.push_back(idx);
            assert!(nodes.len() < 4_000_000, "state space too large");
        }
    }
    Outcome {
        states: nodes.len(),
        trace: None,
        stuck,
        healed,
    }
}
/// A small configuration: two promotes, one commit per run, one crash.
fn small() -> Cfg {
    Cfg {
        promotes: 2,
        writes: 1,
        ..Cfg::base()
    }
}
/// The configurations the real rule is checked on. `full` adds larger ones
/// (run with `--ignored`).
fn real_configs(full: bool) -> Vec<(&'static str, Cfg)> {
    let mut v = vec![
        ("crashes and the operator's grant", small()),
        (
            "zombie primaries and hung voters",
            Cfg {
                zombie: true,
                hang: true,
                crashes: 0,
                recover: false,
                ..small()
            },
        ),
        (
            "a promote outside pg-ha and hung voters",
            Cfg {
                manual: true,
                hang: true,
                crashes: 0,
                recover: false,
                check_all: false,
                ..small()
            },
        ),
        (
            "a stopped writer lost a commit a voter holds",
            Cfg {
                tail_loss: true,
                writes: 2,
                crashes: 0,
                recover: false,
                check_all: false,
                ..small()
            },
        ),
    ];
    if full {
        v.extend([
            (
                "two commits",
                Cfg {
                    writes: 2,
                    ..small()
                },
            ),
            (
                "late /sync writes",
                Cfg {
                    late_writes: true,
                    recover: false,
                    check_all: false,
                    ..small()
                },
            ),
            (
                "late /sync writes and the operator's grant",
                Cfg {
                    late_writes: true,
                    check_all: false,
                    ..small()
                },
            ),
            (
                "zombies, hung voters and a crash",
                Cfg {
                    zombie: true,
                    hang: true,
                    recover: false,
                    ..small()
                },
            ),
        ]);
    }
    v
}
fn real_rule_loses_no_acknowledged_commit(full: bool) {
    for (label, cfg) in real_configs(full) {
        let o = explore(&cfg);
        assert!(o.trace.is_none(), "{label}: {:#?}", o.trace);
        assert!(o.states > 1000, "{label}: only {} states", o.states);
        assert!(o.healed > 0, "{label}: the re-campaign was never granted");
    }
}
#[test]
fn the_real_rule_loses_no_acknowledged_commit() {
    real_rule_loses_no_acknowledged_commit(false);
}
#[test]
#[ignore = "larger state spaces, minutes in a debug build"]
fn the_real_rule_loses_no_acknowledged_commit_full() {
    real_rule_loses_no_acknowledged_commit(true);
}
/// A fenced former leader's late `/sync` write is harmless with the writer
/// proof. The run is about a minute in a debug build.
#[test]
fn a_late_sync_write_is_harmless_with_the_writer_proof() {
    let o = explore(&Cfg {
        late_writes: true,
        recover: false,
        check_all: false,
        ..small()
    });
    assert!(o.trace.is_none(), "{:#?}", o.trace);
    assert!(o.healed > 0);
}
/// The soak's state heals: wherever the gate is open for a node, the lock is
/// free, nothing is writable and every voter answers, the re-campaign is
/// granted.
#[test]
fn the_window_heals_without_an_operator() {
    let o = explore(&small());
    assert!(o.trace.is_none(), "{:#?}", o.trace);
    assert!(o.healed > 0, "no state with an open gate was reached");
    assert!(
        o.stuck.is_empty(),
        "stuck: {:#?}",
        &o.stuck[..o.stuck.len().min(3)]
    );
}
fn caught(cfg: Cfg) -> Vec<String> {
    explore(&cfg)
        .trace
        .expect("the mutant must lose an acknowledged commit")
}
fn has(trace: &[String], action: &str) -> bool {
    trace.iter().any(|a| a.starts_with(action))
}
/// No writer proof: the node `/sync` names runs again although the
/// operator's grant elected another node, which confirmed a later timeline
/// and wrote on it, and was lost before its executor rewrote `/sync`.
#[test]
fn mutation_no_writer_proof_is_caught() {
    let trace = caught(Cfg {
        gate: GateRule {
            writer_proof: false,
            ..GateRule::REAL
        },
        ..small()
    });
    assert!(has(&trace, "Recover("), "{trace:#?}");
    assert!(has(&trace, "Recamp("), "{trace:#?}");
}
/// No writer proof, reached through a late `/sync` write: a fenced former
/// leader's old window value lands after the new leader rewrote `/sync`.
#[test]
fn mutation_no_writer_proof_is_caught_with_a_late_sync_write() {
    let trace = caught(Cfg {
        gate: GateRule {
            writer_proof: false,
            ..GateRule::REAL
        },
        late_writes: true,
        recover: false,
        check_all: false,
        ..small()
    });
    assert!(has(&trace, "LateWrite("), "{trace:#?}");
}
/// The node's own pending promote counted as proof by itself: it won the
/// operator's grant, lost the lock before promoting, and a late `/sync`
/// write named it again while another node had written on the latest
/// timeline.
#[test]
fn mutation_own_pending_promote_as_proof_is_caught() {
    let trace = caught(Cfg {
        gate: GateRule {
            own_pending_needs_proof: false,
            ..GateRule::REAL
        },
        late_writes: true,
        check_all: false,
        ..small()
    });
    assert!(has(&trace, "LateWrite("), "{trace:#?}");
    assert!(has(&trace, "Recover("), "{trace:#?}");
}
/// A voter ahead on the same timeline is ignored: the stopped former leader
/// lost an acknowledged commit, wins, and the commit is gone.
#[test]
fn mutation_ignore_a_voter_that_is_ahead_is_caught() {
    let trace = caught(Cfg {
        tail_loss: true,
        writes: 2,
        crashes: 0,
        recover: false,
        check_all: false,
        vote: RecampaignRule {
            behind_peer: false,
            ..RecampaignRule::REAL
        },
        ..small()
    });
    assert!(has(&trace, "LoseTail("), "{trace:#?}");
}
/// A silent voter is ignored: a writable primary whose REST does not answer
/// is never seen.
#[test]
fn mutation_ignore_a_silent_voter_is_caught() {
    let trace = caught(Cfg {
        manual: true,
        hang: true,
        crashes: 0,
        recover: false,
        check_all: false,
        vote: RecampaignRule {
            require_all: false,
            ..RecampaignRule::REAL
        },
        ..small()
    });
    assert!(has(&trace, "Hang("), "{trace:#?}");
}
