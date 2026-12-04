//! Watchdog integration for split-brain prevention.
//!
//! On Linux, writes to /dev/watchdog keep the hardware watchdog alive.
//! If the HA loop hangs and can't pet the watchdog within its timeout,
//! the kernel reboots the machine — preventing a zombie primary.
//!
//! On non-Linux or when disabled, this is a no-op.

use crate::config::{WatchdogConfig, WatchdogMode};
#[allow(unused_imports)]
use tracing::{debug, error, info, warn};

/// Watchdog device handler
pub struct Watchdog {
    config: WatchdogConfig,
    /// Kernel watchdog timeout in seconds (`ttl − safety_margin` when armed
    /// for the leader lease).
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

    /// Activate the watchdog (open the device) with the given timeout.
    /// `timeout_secs` should be `dcs.ttl() − safety_margin` so a hung HA
    /// loop is rebooted before another node can promote over a writable
    /// primary (W2 / L5).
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

    /// Pet (keepalive) the watchdog. Must be called every HA loop cycle
    /// while this node is the primary.
    // Off Linux the cfg block below is gone and the early return looks needless.
    #[cfg_attr(not(target_os = "linux"), allow(clippy::needless_return))]
    pub fn keepalive(&self) {
        if !self.is_active {
            return;
        }

        #[cfg(target_os = "linux")]
        {
            self.keepalive_linux();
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
        // O_CLOEXEC: PostgreSQL and every tool pg-ha starts must not inherit
        // the device; a child holding it keeps it open after disarm (the
        // kernel stops the timer only when the last descriptor closes).
        let fd = unsafe { libc::open(path.as_ptr(), libc::O_WRONLY | libc::O_CLOEXEC) };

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

        // Set watchdog timeout via ioctl (WDIOC_SETTIMEOUT = 0xC0045706).
        let timeout: libc::c_int = self.timeout_secs as libc::c_int;
        unsafe {
            libc::ioctl(fd, 0xC004_5706, &timeout);
        }

        self.fd = Some(fd);
        self.is_active = true;
        info!(
            device = %self.config.device,
            timeout_secs = self.timeout_secs,
            "Watchdog activated"
        );
        true
    }

    #[cfg(target_os = "linux")]
    fn keepalive_linux(&self) {
        if let Some(fd) = self.fd {
            let byte: [u8; 1] = *b"1";
            let ret = unsafe { libc::write(fd, byte.as_ptr() as *const libc::c_void, 1) };
            if ret < 0 {
                warn!("Watchdog keepalive write failed");
            }
        }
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
