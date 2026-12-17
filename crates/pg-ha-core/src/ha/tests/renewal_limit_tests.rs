//! The lock holder's renewal may take what is left of its lease (not only
//! `retry_timeout`), so a renewal that waits for a new Raft leader is not
//! given up while the lease still covers the primary.
use super::*;
use std::time::Duration;

fn limits(dcs: &MockDcs) -> Vec<Duration> {
    dcs.renewal_limits.lock().unwrap().clone()
}

#[tokio::test(start_paused = true)]
async fn the_renewal_may_take_what_is_left_of_the_lease() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("renew-limit-lease", dcs.clone());
    ha.config.retry_timeout = 5;
    // ttl 30 - safety_margin 5 = 25 s of lease; 4 s of it have passed.
    tokio::time::advance(Duration::from_secs(4)).await;
    let _ = ha.process_healthy_cluster().await;
    let got = limits(&dcs);
    assert_eq!(got.len(), 1, "{got:?}");
    assert!(
        got[0] > Duration::from_secs(20) && got[0] <= Duration::from_secs(21),
        "{got:?}"
    );
    // The renewal landed: a new lease from this renewal.
    assert!(ha.leader_lease.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_lease_shorter_than_retry_timeout_still_gets_retry_timeout() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("renew-limit-short", dcs.clone());
    ha.config.retry_timeout = 5;
    tokio::time::advance(Duration::from_secs(22)).await; // 3 s of lease left
    let _ = ha.process_healthy_cluster().await;
    assert_eq!(limits(&dcs), vec![Duration::from_secs(5)]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn without_a_lease_or_in_pause_mode_it_is_retry_timeout() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("renew-limit-none", dcs.clone());
    ha.config.retry_timeout = 5;
    ha.set_leader_lease(None);
    let _ = ha.process_healthy_cluster().await;
    let (mut paused, pdir) = lease_test_ha("renew-limit-pause", dcs.clone());
    paused.config.retry_timeout = 5;
    paused.is_paused = true;
    let _ = paused.process_healthy_cluster().await;
    assert_eq!(
        limits(&dcs),
        vec![Duration::from_secs(5), Duration::from_secs(5)]
    );
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_dir_all(&pdir);
}

/// A renewal that takes longer than `retry_timeout` (a Raft election) but
/// ends inside the lease keeps the lock: no demotion, no fence.
#[tokio::test(start_paused = true)]
async fn a_slow_renewal_inside_the_lease_keeps_the_lock() {
    let dcs = Arc::new(MockDcs::with_leader("test_node"));
    let (mut ha, dir) = lease_test_ha("renew-limit-slow", dcs.clone());
    ha.config.retry_timeout = 5;
    *dcs.leader_write_delay.lock().unwrap() = Duration::from_secs(9);
    let start = tokio::time::Instant::now();
    let result = ha.process_healthy_cluster().await;
    assert!(start.elapsed() >= Duration::from_secs(9));
    assert!(ha.is_leader(), "{result}");
    assert!(ha.leader_lease.is_some(), "{result}");
    assert!(!dir.join("standby.signal").exists(), "{result}");
    // The limit given to the adapter was the lease, not retry_timeout.
    assert!(
        limits(&dcs)[0] > Duration::from_secs(9),
        "{:?}",
        limits(&dcs)
    );
    let _ = std::fs::remove_dir_all(&dir);
}
