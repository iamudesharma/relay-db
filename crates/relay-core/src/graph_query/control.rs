use crate::{Error, GraphOverloadReason as Reason, Result};
use std::cell::Cell;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Instant;

/// One absolute deadline and one live grant follow the request into the worker.
#[derive(Clone)]
pub(crate) struct GraphControl {
    pub cancelled: Arc<AtomicBool>,
    pub authorized: Arc<AtomicBool>,
    pub expires_at: Option<u64>,
    pub deadline: Instant,
}

impl GraphControl {
    pub fn check(&self) -> Result<()> {
        crate::credentials::check_live(&self.authorized, self.expires_at)?;
        if Instant::now() >= self.deadline {
            return Err(Error::GraphOverload(Reason::Deadline));
        }
        if self.cancelled.load(Ordering::Acquire) {
            return Err(Error::GraphOverload(Reason::Cancelled));
        }
        Ok(())
    }
}

/// Temporary bytes available during one snapshot lookup, including raw record
/// copies, JSON decoding and conversion into the typed graph record.
pub(crate) struct ReadScratch<'a> {
    pub control: &'a GraphControl,
    remaining: Cell<usize>,
}

impl<'a> ReadScratch<'a> {
    pub fn new(control: &'a GraphControl) -> Self {
        Self {
            control,
            remaining: Cell::new(0),
        }
    }

    pub fn reset(&self, bytes: usize) {
        self.remaining.set(bytes);
    }

    pub fn take(&self, bytes: usize) -> Result<()> {
        self.ensure(bytes)?;
        self.remaining.set(self.remaining.get() - bytes);
        Ok(())
    }
    pub fn ensure(&self, bytes: usize) -> Result<()> {
        self.control.check()?;
        if bytes > self.remaining.get() {
            Err(Error::GraphOverload(Reason::DecodeScratch))
        } else {
            Ok(())
        }
    }

    pub fn json(&self, bytes: &[u8]) -> Result<()> {
        // serde can own a decoded Value and a typed conversion simultaneously.
        self.take(crate::native_resources::decoded_json(bytes).saturating_mul(2))
    }
}
