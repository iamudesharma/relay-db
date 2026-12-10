use std::sync::atomic::{AtomicU8, Ordering};

const CANCELLED: u8 = 1;
const WRITE_STARTED: u8 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Timeout {
    BeforeWrite,
    AfterWrite,
}

pub(super) trait AtomicState {
    fn load_state(&self) -> u8;
    fn compare_state(&self, current: u8, next: u8) -> Result<u8, u8>;
    fn set_cancelled(&self) -> u8;
}

impl AtomicState for AtomicU8 {
    fn load_state(&self) -> u8 {
        self.load(Ordering::Acquire)
    }

    fn compare_state(&self, current: u8, next: u8) -> Result<u8, u8> {
        self.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
    }

    fn set_cancelled(&self) -> u8 {
        self.fetch_or(CANCELLED, Ordering::AcqRel)
    }
}

pub(super) fn check(
    state: &impl AtomicState,
    clock_live: impl FnOnce() -> bool,
) -> Result<(), Timeout> {
    if state.load_state() & CANCELLED != 0 || !clock_live() {
        Err(cancel(state))
    } else {
        Ok(())
    }
}

pub(super) fn begin_write(
    state: &impl AtomicState,
    mut clock_live: impl FnMut() -> bool,
) -> Result<(), Timeout> {
    let mut observed = state.load_state();
    loop {
        if observed & CANCELLED != 0 || !clock_live() {
            return Err(cancel(state));
        }
        match state.compare_state(observed, observed | WRITE_STARTED) {
            Ok(_) => return Ok(()),
            Err(actual) => observed = actual,
        }
    }
}

pub(super) fn cancel(state: &impl AtomicState) -> Timeout {
    if state.set_cancelled() & WRITE_STARTED == 0 {
        Timeout::BeforeWrite
    } else {
        Timeout::AfterWrite
    }
}
