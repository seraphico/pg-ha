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
    let wd = Watchdog::new(config);
    wd.keepalive(); // Should not panic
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
        .find("pub fn keepalive(&self)")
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
