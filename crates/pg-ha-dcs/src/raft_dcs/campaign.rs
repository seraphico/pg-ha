//! A removed node stops campaigning.
//!
//! Until the membership change that removes it commits, a removed voter is
//! still in the configuration: the others may need its vote and its
//! acknowledgement of appends, so it keeps answering both. What it must not
//! do is start elections: the others refuse its vote requests (`node
//! removed:`), so each election it starts only raises its term, and a node
//! that asks it for a vote adopts that higher term and stays without a
//! leader. A node therefore turns its election timer off while its own id is
//! in its removed-node cache, or while a peer has refused one of its requests
//! as removed within [`REMOVED_HOLD`]; it turns it back on once neither has
//! been true for [`REMOVED_HOLD`].
//!
//! Neither signal can be wrong about a node that was not removed: the cache
//! holds the committed removed-node record only (it is reloaded after an
//! entry is applied or a snapshot installed), and a peer refuses a sender as
//! removed only when that sender is in its own cache.

use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use openraft::Raft;
use tracing::{info, warn};

use crate::store::{MemStore, TypeConfig};

/// How long a sign of removal keeps the election timer off: twice the
/// longest election timeout (3 s), so that a removed node that is refused
/// once per election attempt never turns it back on in between.
pub(crate) const REMOVED_HOLD: Duration = Duration::from_secs(6);
/// How often the signs are checked.
const CHECK_INTERVAL: Duration = Duration::from_millis(500);

/// Tests turn the rule off to show what it prevents.
#[cfg(test)]
pub(super) static GATE_OFF: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Whether this node may start elections, from the signs of removal.
#[derive(Debug)]
pub(crate) struct CampaignGate {
    /// Last time a sign of removal was seen.
    last_sign: Option<Instant>,
    campaigning: bool,
}

impl CampaignGate {
    pub(crate) fn new() -> Self {
        Self {
            last_sign: None,
            campaigning: true,
        }
    }

    /// Take the signs seen at `now`: `own_removed` (own id in the
    /// removed-node cache) and the time of the last `node removed:` refusal.
    /// Returns the new setting when it changes.
    pub(crate) fn update(
        &mut self,
        now: Instant,
        own_removed: bool,
        last_refusal: Option<Instant>,
    ) -> Option<bool> {
        if own_removed {
            self.last_sign = Some(now);
        }
        if let Some(at) = last_refusal
            && self.last_sign.is_none_or(|s| at > s)
        {
            self.last_sign = Some(at);
        }
        let removed = self
            .last_sign
            .is_some_and(|s| now.saturating_duration_since(s) < REMOVED_HOLD);
        let campaigning = !removed;
        (campaigning != self.campaigning).then(|| {
            self.campaigning = campaigning;
            campaigning
        })
    }
}

/// Check the signs of removal every [`CHECK_INTERVAL`] and switch the
/// election timer of `raft` accordingly, until the Raft instance is gone or
/// shut down.
pub(super) fn spawn(raft: Weak<Raft<TypeConfig>>, store: Arc<MemStore>) {
    tokio::spawn(async move {
        let own = store.identity().node_id;
        let mut gate = CampaignGate::new();
        loop {
            tokio::time::sleep(CHECK_INTERVAL).await;
            let Some(raft) = raft.upgrade() else {
                return;
            };
            if raft.metrics().borrow().running_state.is_err() {
                return;
            }
            #[cfg(test)]
            if GATE_OFF.load(std::sync::atomic::Ordering::Relaxed) {
                continue;
            }
            let change = gate.update(
                Instant::now(),
                store.is_tombstoned(own),
                store.last_removed_refusal(),
            );
            match change {
                Some(false) => {
                    raft.runtime_config().elect(false);
                    warn!(
                        "This node was removed from the cluster; it no longer starts Raft \
                         elections (it still answers vote and append requests)"
                    );
                }
                Some(true) => {
                    raft.runtime_config().elect(true);
                    info!(
                        "No sign of removal for {REMOVED_HOLD:?}; this node starts Raft \
                         elections again"
                    );
                }
                None => {}
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_without_signs_of_removal_keeps_campaigning() {
        let mut g = CampaignGate::new();
        let t0 = Instant::now();
        for i in 0..100 {
            assert_eq!(g.update(t0 + Duration::from_secs(i), false, None), None);
        }
        assert!(g.campaigning);
    }

    #[test]
    fn its_own_id_in_the_cache_stops_it_until_gone_for_the_hold() {
        let mut g = CampaignGate::new();
        let t0 = Instant::now();
        assert_eq!(g.update(t0, true, None), Some(false));
        // Last seen at 20 s; the hold counts from there.
        let last = t0 + Duration::from_secs(20);
        assert_eq!(g.update(last, true, None), None);
        assert_eq!(g.update(last + Duration::from_secs(1), false, None), None);
        assert_eq!(
            g.update(last + REMOVED_HOLD - Duration::from_millis(1), false, None),
            None
        );
        assert_eq!(g.update(last + REMOVED_HOLD, false, None), Some(true));
        assert_eq!(g.update(last + REMOVED_HOLD * 2, false, None), None);
    }

    #[test]
    fn a_refusal_stops_it_for_the_hold_after_the_last_one() {
        let mut g = CampaignGate::new();
        let t0 = Instant::now();
        assert_eq!(g.update(t0, false, Some(t0)), Some(false));
        // Refused again 4 s later: the hold counts from there.
        let again = t0 + Duration::from_secs(4);
        assert_eq!(g.update(again, false, Some(again)), None);
        assert_eq!(g.update(t0 + REMOVED_HOLD, false, Some(again)), None);
        assert_eq!(
            g.update(
                again + REMOVED_HOLD - Duration::from_millis(1),
                false,
                Some(again)
            ),
            None
        );
        assert_eq!(
            g.update(again + REMOVED_HOLD, false, Some(again)),
            Some(true)
        );
    }

    #[test]
    fn an_old_refusal_does_not_stop_it() {
        let mut g = CampaignGate::new();
        let t0 = Instant::now();
        assert_eq!(g.update(t0 + REMOVED_HOLD, false, Some(t0)), None);
        assert!(g.campaigning);
    }
}
