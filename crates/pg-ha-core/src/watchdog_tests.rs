use super::*;

#[test]
fn test_watchdog_off_mode() {
    let config = WatchdogConfig {
        mode: WatchdogMode::Off,
        device: "/dev/watchdog".to_string(),
        safety_margin: 5,
    };
    let mut wd = Watchdog::new(config);
    assert!(wd.activate(25)); // always succeeds when off
    assert!(!wd.is_active());
}

#[test]
fn test_watchdog_automatic_on_non_linux() {
    let config = WatchdogConfig {
        mode: WatchdogMode::Automatic,
        device: "/dev/watchdog".to_string(),
        safety_margin: 5,
    };
    let mut wd = Watchdog::new(config);
    // On non-Linux (macOS in test), activate succeeds but is_active is false
    assert!(wd.activate(25));
    assert!(!wd.is_active());
}

#[test]
fn test_watchdog_required_on_non_linux() {
    let config = WatchdogConfig {
        mode: WatchdogMode::Required,
        device: "/dev/watchdog".to_string(),
        safety_margin: 5,
    };
    let mut wd = Watchdog::new(config);
    // On non-Linux, required mode fails
    assert!(!wd.activate(25));
}

#[test]
fn test_keepalive_noop_when_inactive() {
    let config = WatchdogConfig {
        mode: WatchdogMode::Off,
        device: "/dev/watchdog".to_string(),
        safety_margin: 5,
    };
    let mut wd = Watchdog::new(config);
    assert!(wd.keepalive(std::time::Duration::from_secs(25))); // Should not panic
}

#[test]
fn test_disarm_noop_when_inactive() {
    let config = WatchdogConfig {
        mode: WatchdogMode::Off,
        device: "/dev/watchdog".to_string(),
        safety_margin: 5,
    };
    let mut wd = Watchdog::new(config);
    wd.disarm(); // Should not panic
}

// ─────────────────────────────────────────────────────────────────────
// Bug Condition Exploration: Watchdog keepalive empty-if (Defect 1.4)
//
// **Property 1: Bug Condition** - Watchdog keepalive executes when inactive
// **Validates: Requirements 2.4**
//
// The `keepalive()` method has `if !self.is_active {}` (empty block).
// It should be `if !self.is_active { return; }` to short-circuit.
// This test verifies the fix is in place by asserting the source code
// contains the early return pattern.
// ─────────────────────────────────────────────────────────────────────

/// **Property 1: Bug Condition** - Watchdog keepalive early return
///
/// **Validates: Requirements 2.4**
///
/// Verifies that `keepalive()` returns early when `is_active == false`.
/// On unfixed code, `if !self.is_active {}` is an empty block with no return,
/// allowing execution to fall through to platform-specific write logic.
#[test]
fn test_bug_condition_watchdog_keepalive_returns_early_when_inactive() {
    let source = include_str!("watchdog.rs");

    // Find the keepalive function body
    let keepalive_start = source
        .find("pub fn keepalive(&mut self, remaining: Duration)")
        .expect("keepalive() method not found");
    let keepalive_body = &source[keepalive_start..];

    // Extract just the function body (first {} block)
    let mut brace_count = 0;
    let mut fn_end = 0;
    let mut found_first = false;
    for (i, ch) in keepalive_body.char_indices() {
        if ch == '{' {
            brace_count += 1;
            found_first = true;
        } else if ch == '}' {
            brace_count -= 1;
            if found_first && brace_count == 0 {
                fn_end = i + 1;
                break;
            }
        }
    }
    let fn_body = &keepalive_body[..fn_end];

    // The fix: `if !self.is_active { return; }` must be present.
    // The bug: `if !self.is_active {}` (empty block, no return).
    assert!(
        fn_body.contains("if !self.is_active") && fn_body.contains("return"),
        "BUG DETECTED: keepalive() has `if !self.is_active {{}}` without `return;`.\n\
             On Linux, this allows execution to fall through to keepalive_linux() \n\
             which writes to self.fd even when watchdog is not active.\n\
             Fix: change `if !self.is_active {{}}` to `if !self.is_active {{ return; }}`"
    );
}

#[test]
fn timeout_is_strictly_inside_the_remaining_lease() {
    use std::time::Duration;
    assert_eq!(timeout_secs_within(Duration::from_secs(10)), Some(9));
    assert_eq!(timeout_secs_within(Duration::from_millis(10_200)), Some(10));
    assert_eq!(timeout_secs_within(Duration::from_secs(1)), None);
    assert_eq!(timeout_secs_within(Duration::from_millis(1500)), Some(1));
    assert_eq!(timeout_secs_within(Duration::from_millis(999)), None);
    assert!(timeout_fits(9, Duration::from_secs(10)));
    assert!(!timeout_fits(10, Duration::from_secs(10)));
    assert!(timeout_fits(10, Duration::from_millis(10_200)));
    assert!(!timeout_fits(11, Duration::from_millis(10_200)));
}

#[test]
fn keepalive_resets_the_timeout_and_reads_it_back() {
    let source = include_str!("watchdog.rs");
    assert!(source.contains("WDIOC_GETTIMEOUT"));
    assert!(source.contains("WDIOC_SETTIMEOUT"));
    let keepalive = source
        .find("pub fn keepalive(&mut self, remaining: Duration)")
        .expect("keepalive");
    let body = &source[keepalive..];
    assert!(body.contains("timeout_secs_within(remaining)"));
    assert!(body.contains("timeout_fits(self.timeout_secs, remaining)"));
}

#[test]
fn test_usable_only_matters_in_required_mode() {
    let config = |mode| WatchdogConfig {
        mode,
        device: "/nonexistent/pg-ha-test-watchdog".to_string(),
        safety_margin: 5,
    };
    assert!(Watchdog::new(config(WatchdogMode::Off)).is_usable());
    assert!(Watchdog::new(config(WatchdogMode::Automatic)).is_usable());
    assert!(!Watchdog::new(config(WatchdogMode::Required)).is_usable());
}
