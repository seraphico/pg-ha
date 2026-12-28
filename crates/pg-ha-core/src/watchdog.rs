//! Watchdog integration for split-brain prevention.
//!
//! On Linux, writes to /dev/watchdog keep the hardware watchdog alive.
//! If the HA loop hangs and can't pet the watchdog within its timeout,
//! the kernel reboots the machine — preventing a zombie primary.
//!
//! On non-Linux or when disabled, this is a no-op.

use std::time::Duration;

use crate::config::{WatchdogConfig, WatchdogMode};
#[allow(unused_imports)]
use tracing::{debug, error, info, warn};

/// Linux `WDIOC_GETTIMEOUT` (`_IOR('W', 7, int)`).
#[cfg(target_os = "linux")]
const WDIOC_GETTIMEOUT: libc::c_ulong = 0x8004_5707;
/// Linux `WDIOC_SETTIMEOUT` (`_IOWR('W', 6, int)`).
#[cfg(target_os = "linux")]
const WDIOC_SETTIMEOUT: libc::c_ulong = 0xC004_5706;

/// Whole seconds the watchdog may run and still fire strictly before `remaining`.
///
/// The kernel timeout is an integer number of seconds counted from the last
/// successful pet. A timeout equal to a whole-second remainder would fire on
/// the lease deadline, so that case uses one second less. `None` means the
/// lease cannot cover even a one-second timeout.
pub fn timeout_secs_within(remaining: Duration) -> Option<u64> {
    let floor = remaining.as_secs();
    let timeout = if remaining.subsec_nanos() == 0 {
        floor.checked_sub(1)?
    } else {
        floor
    };
    (timeout >= 1).then_some(timeout)
}

/// True when the device timeout is at least one second and strictly shorter
/// than the lease time left.
pub fn timeout_fits(actual_secs: u64, remaining: Duration) -> bool {
    actual_secs >= 1 && Duration::from_secs(actual_secs) < remaining
}

/// Watchdog device handler
pub struct Watchdog {
    config: WatchdogConfig,
    /// Kernel watchdog timeout in seconds last requested for the leader lease.
    timeout_secs: u64,
    /// File descriptor for the watchdog device (Linux only)
    #[cfg(target_os = "linux")]
    fd: Option<std::os::unix::io::RawFd>,
    /// Track whether we've successfully opened the device
    is_active: bool,
}

impl Watchdog {
    /// Create a new Watchdog handler based on configuration
    pub fn new(config: WatchdogConfig) -> Self {
        Self {
            config,
            timeout_secs: 30,
            #[cfg(target_os = "linux")]
            fd: None,
            is_active: false,
        }
    }

    /// Whether this node is configured to use a watchdog.
    pub fn is_enabled(&self) -> bool {
        self.config.mode != WatchdogMode::Off
    }

    /// Activate the watchdog (open the device) with the given timeout.
    /// `timeout_secs` must be strictly shorter than the current leader lease
    /// so a hung HA loop is rebooted before another node can promote over a
    /// writable primary (W2 / L5).
    pub fn activate(&mut self, timeout_secs: u64) -> bool {
        if self.config.mode == WatchdogMode::Off {
            debug!("Watchdog is disabled");
            return true;
        }
        self.timeout_secs = timeout_secs.max(1);

        #[cfg(target_os = "linux")]
        {
            self.activate_linux()
        }

        #[cfg(not(target_os = "linux"))]
        {
            if self.config.mode == WatchdogMode::Required {
                error!("Watchdog required but not available on this platform");
                return false;
            }
            info!("Watchdog not available on this platform (non-Linux)");
            true
        }
    }

    /// Set the device timeout to `timeout_secs` and confirm the value the
    /// device actually adopted. Does not pet.
    pub fn set_timeout(&mut self, timeout_secs: u64) -> bool {
        if !self.is_active {
            return true;
        }
        self.timeout_secs = timeout_secs.max(1);

        #[cfg(target_os = "linux")]
        {
            return self.apply_timeout_linux();
        }

        #[cfg(not(target_os = "linux"))]
        {
            true
        }
    }

    /// Pet (keepalive) the watchdog after setting a timeout strictly inside
    /// `remaining`, the leader lease time left.
    ///
    /// Returns false when the lease cannot cover a one-second timeout, the
    /// device cannot be given a timeout that still fits the lease, or the pet
    /// write fails. The caller must then use the existing fence path: a stale
    /// longer timeout would otherwise outlive a shortened lease.
    // Off Linux the cfg block below is gone and the early return looks needless.
    #[cfg_attr(not(target_os = "linux"), allow(clippy::needless_return))]
    pub fn keepalive(&mut self, remaining: Duration) -> bool {
        if !self.is_active {
            return true;
        }
        let Some(timeout_secs) = timeout_secs_within(remaining) else {
            warn!(
                remaining_ms = remaining.as_millis() as u64,
                "Leader lease is too short for a watchdog timeout"
            );
            return false;
        };
        if !self.set_timeout(timeout_secs) {
            return false;
        }
        if !timeout_fits(self.timeout_secs, remaining) {
            warn!(
                timeout_secs = self.timeout_secs,
                remaining_ms = remaining.as_millis() as u64,
                "Watchdog timeout is outside the remaining leader lease"
            );
            return false;
        }
        debug!(
            timeout_secs = self.timeout_secs,
            remaining_ms = remaining.as_millis() as u64,
            "Watchdog pet"
        );

        #[cfg(target_os = "linux")]
        {
            return self.keepalive_linux();
        }

        #[cfg(not(target_os = "linux"))]
        {
            true
        }
    }

    /// Safely disarm the watchdog (close without triggering reboot).
    /// Called when this node is demoted or shutting down.
    pub fn disarm(&mut self) {
        if !self.is_active {
            return;
        }

        #[cfg(target_os = "linux")]
        {
            self.disarm_linux();
        }

        self.is_active = false;
        info!("Watchdog disarmed");
    }

    /// Whether the watchdog is currently active (opened and petting)
    pub fn is_active(&self) -> bool {
        self.is_active
    }

    /// W2: may this node take the leader role as far as the watchdog is
    /// concerned? Only `required` mode can say no: true when the watchdog is
    /// already armed, or the device exists and is writable (checked without
    /// opening it, because opening arms it). Non-Linux: never in `required`.
    pub fn is_usable(&self) -> bool {
        if self.config.mode != WatchdogMode::Required || self.is_active {
            return true;
        }
        #[cfg(target_os = "linux")]
        {
            let Ok(path) = std::ffi::CString::new(self.config.device.as_str()) else {
                return false;
            };
            unsafe { libc::access(path.as_ptr(), libc::W_OK) == 0 }
        }
        #[cfg(not(target_os = "linux"))]
        {
            false
        }
    }

    /// Get the safety margin in seconds
    pub fn safety_margin(&self) -> u64 {
        self.config.safety_margin
    }

    // ─────────── Linux implementation ───────────

    #[cfg(target_os = "linux")]
    fn activate_linux(&mut self) -> bool {
        use std::ffi::CString;

        let path = CString::new(self.config.device.as_str()).unwrap();
        // O_RDWR so the adopted timeout can be read back. O_CLOEXEC:
        // PostgreSQL and every tool pg-ha starts must not inherit the device;
        // a child holding it keeps it open after disarm (the kernel stops the
        // timer only when the last descriptor closes).
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_RDWR | libc::O_CLOEXEC) };

        if fd < 0 {
            let err = std::io::Error::last_os_error();
            if self.config.mode == WatchdogMode::Required {
                error!(device = %self.config.device, "Cannot open watchdog device: {err}");
                return false;
            } else {
                warn!(device = %self.config.device, "Cannot open watchdog device: {err}");
                return true;
            }
        }

        self.fd = Some(fd);
        if !self.apply_timeout_linux() {
            // The device is open, so the timer is running. Close it safely:
            // this node is not yet a confirmed writable primary.
            self.disarm_linux();
            if self.config.mode == WatchdogMode::Required {
                error!(
                    device = %self.config.device,
                    timeout_secs = self.timeout_secs,
                    "Watchdog timeout could not be set or verified"
                );
                return false;
            }
            warn!(
                device = %self.config.device,
                timeout_secs = self.timeout_secs,
                "Watchdog timeout could not be set or verified"
            );
            return true;
        }

        self.is_active = true;
        info!(
            device = %self.config.device,
            timeout_secs = self.timeout_secs,
            "Watchdog activated"
        );
        true
    }

    /// Program the timeout and read back what the device adopted.
    #[cfg(target_os = "linux")]
    fn apply_timeout_linux(&mut self) -> bool {
        let Some(fd) = self.fd else {
            return false;
        };
        let mut requested: libc::c_int = self.timeout_secs as libc::c_int;
        let set_rc = unsafe { libc::ioctl(fd, WDIOC_SETTIMEOUT, &mut requested) };
        if set_rc < 0 {
            let err = std::io::Error::last_os_error();
            warn!(device = %self.config.device, "Watchdog SETTIMEOUT failed: {err}");
            return false;
        }
        let mut actual: libc::c_int = 0;
        let get_rc = unsafe { libc::ioctl(fd, WDIOC_GETTIMEOUT, &mut actual) };
        if get_rc < 0 {
            let err = std::io::Error::last_os_error();
            warn!(device = %self.config.device, "Watchdog GETTIMEOUT failed: {err}");
            return false;
        }
        if actual <= 0 || (actual as u64) > self.timeout_secs {
            warn!(
                device = %self.config.device,
                requested = self.timeout_secs,
                actual,
                "Watchdog adopted a timeout outside the requested lease window"
            );
            return false;
        }
        self.timeout_secs = actual as u64;
        true
    }

    #[cfg(target_os = "linux")]
    fn keepalive_linux(&self) -> bool {
        let Some(fd) = self.fd else {
            return false;
        };
        let byte: [u8; 1] = *b"1";
        let ret = unsafe { libc::write(fd, byte.as_ptr() as *const libc::c_void, 1) };
        if ret < 0 {
            warn!("Watchdog keepalive write failed");
            return false;
        }
        true
    }

    #[cfg(target_os = "linux")]
    fn disarm_linux(&mut self) {
        if let Some(fd) = self.fd.take() {
            // Write magic 'V' character to safely close without triggering reboot
            let magic: [u8; 1] = *b"V";
            unsafe {
                libc::write(fd, magic.as_ptr() as *const libc::c_void, 1);
                libc::close(fd);
            }
        }
    }
}

// No `Drop` that disarms: if the HA engine panics or is dropped while the
// watchdog is armed, PostgreSQL may still be writable. The device stays open
// and is no longer petted, and on process exit it is closed without the
// magic character, so the kernel resets the machine (W2). Only
// [`Watchdog::disarm`], called once PostgreSQL cannot write, stops it.

#[cfg(test)]
#[path = "watchdog_tests.rs"]
mod tests;
