//! Host clock readings for the disposable fixture and its local generator.
use std::{io, time::Instant};

#[cfg(target_os = "macos")]
pub const CLOCK_NAME: Option<&str> = Some("clock_uptime_raw");
#[cfg(target_os = "linux")]
pub const CLOCK_NAME: Option<&str> = Some("clock_monotonic");
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub const CLOCK_NAME: Option<&str> = None;

#[cfg(target_os = "macos")]
const ACTIVE: libc::clockid_t = libc::CLOCK_UPTIME_RAW;
#[cfg(target_os = "macos")]
const CONTINUOUS: libc::clockid_t = libc::CLOCK_MONOTONIC_RAW;
#[cfg(target_os = "linux")]
const ACTIVE: libc::clockid_t = libc::CLOCK_MONOTONIC;
#[cfg(target_os = "linux")]
const CONTINUOUS: libc::clockid_t = libc::CLOCK_BOOTTIME;

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn clock_ns(id: libc::clockid_t) -> io::Result<u64> {
    let mut value = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // The OS initializes the supplied timespec on success. The pointer is
    // valid and uniquely borrowed through the synchronous call.
    if unsafe { libc::clock_gettime(id, &mut value) } != 0 {
        return Err(io::Error::last_os_error());
    }
    if !(0..1_000_000_000).contains(&value.tv_nsec) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid clock nanoseconds",
        ));
    }
    u64::try_from(value.tv_sec)
        .ok()
        .and_then(|seconds| seconds.checked_mul(1_000_000_000))
        .and_then(|ns| ns.checked_add(value.tv_nsec as u64))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "clock timestamp overflow"))
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
fn active_ns() -> io::Result<u64> {
    clock_ns(ACTIVE)
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn active_ns() -> io::Result<u64> {
    Err(io::ErrorKind::Unsupported.into())
}

pub struct ClockSample {
    pub active_ns: u64,
    pub continuous_ns: u64,
    pub clock_bracket_ns: u64,
}

#[cfg(any(target_os = "macos", target_os = "linux"))]
pub fn sample() -> io::Result<Option<ClockSample>> {
    let before = active_ns()?;
    let continuous_ns = clock_ns(CONTINUOUS)?;
    let clock_bracket_ns = active_ns()?.saturating_sub(before);
    Ok(Some(ClockSample {
        active_ns: before + clock_bracket_ns / 2,
        continuous_ns,
        clock_bracket_ns,
    }))
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub fn sample() -> io::Result<Option<ClockSample>> {
    Ok(None)
}

#[derive(Clone, Copy)]
pub struct ClockAnchor {
    instant: Instant,
    active_ns: u64,
    pub bracket_ns: u64,
}

impl ClockAnchor {
    pub fn capture() -> io::Result<Self> {
        // A scheduling interruption would widen the bracket. Keep the
        // narrowest cross-clock reading from a short bounded calibration.
        let mut sample = Self::read_pair()?;
        for _ in 0..7 {
            let next = Self::read_pair()?;
            if next.bracket_ns < sample.bracket_ns {
                sample = next;
            }
        }
        Ok(sample)
    }

    fn read_pair() -> io::Result<Self> {
        let before = Instant::now();
        let active_ns = active_ns()?;
        let elapsed = before.elapsed();
        Ok(Self {
            instant: before + elapsed / 2,
            active_ns,
            bracket_ns: elapsed.as_nanos() as u64,
        })
    }

    pub fn active_ns_at(self, instant: Instant) -> Option<u64> {
        if let Some(after) = instant.checked_duration_since(self.instant) {
            self.active_ns
                .checked_add(after.as_nanos().try_into().ok()?)
        } else {
            let before = self.instant.duration_since(instant);
            self.active_ns
                .checked_sub(before.as_nanos().try_into().ok()?)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn anchor_maps_instants_on_both_sides_of_capture() {
        let instant = Instant::now();
        let anchor = ClockAnchor {
            instant,
            active_ns: 33,
            bracket_ns: 0,
        };
        assert_eq!(
            anchor.active_ns_at(instant - Duration::from_nanos(20)),
            Some(13)
        );
        assert_eq!(
            anchor.active_ns_at(instant + Duration::from_nanos(20)),
            Some(53)
        );
        assert_eq!(
            anchor.active_ns_at(instant - Duration::from_nanos(34)),
            None
        );
    }

    #[cfg(any(target_os = "macos", target_os = "linux"))]
    #[test]
    fn mapped_instant_matches_the_kernel_clock() {
        let anchor = ClockAnchor::capture().unwrap();
        let before = active_ns().unwrap();
        let mapped = anchor.active_ns_at(Instant::now()).unwrap();
        let after = active_ns().unwrap();
        let margin = anchor.bracket_ns + 1_000;
        assert!((before.saturating_sub(margin)..=after + margin).contains(&mapped));
        let sample = sample().unwrap().unwrap();
        assert!(sample.active_ns >= before && sample.continuous_ns > 0);
    }
}
