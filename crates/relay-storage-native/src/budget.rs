use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};

use crate::{Error, Result};

/// Owner of part of the shared admission budget. Classes carry no separate limits.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub enum MemoryClass {
    Unclassified,
    PagerCache,
    DirtyPages,
    PageAllocator,
    Snapshot,
    WorkerQueues,
    Request,
    CommitPreparation,
    TransactionPages,
    WalStaging,
    SharedWal,
    Recovery,
    ValueMaterialization,
    DocumentDecode,
    Response,
    Idempotency,
    EventReplay,
    EphemeralValue,
    Subscriber,
    VoiceSession,
    VoiceMedia,
    VoiceWork,
    IndexWork,
    GraphWork,
    VectorWork,
}

impl MemoryClass {
    const ALL: [Self; 25] = [
        Self::Unclassified,
        Self::PagerCache,
        Self::DirtyPages,
        Self::PageAllocator,
        Self::Snapshot,
        Self::WorkerQueues,
        Self::Request,
        Self::CommitPreparation,
        Self::TransactionPages,
        Self::WalStaging,
        Self::SharedWal,
        Self::Recovery,
        Self::ValueMaterialization,
        Self::DocumentDecode,
        Self::Response,
        Self::Idempotency,
        Self::EventReplay,
        Self::EphemeralValue,
        Self::Subscriber,
        Self::VoiceSession,
        Self::VoiceMedia,
        Self::VoiceWork,
        Self::IndexWork,
        Self::GraphWork,
        Self::VectorWork,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Unclassified => "unclassified",
            Self::PagerCache => "pager_cache",
            Self::DirtyPages => "dirty_pages",
            Self::PageAllocator => "page_allocator",
            Self::Snapshot => "snapshot",
            Self::WorkerQueues => "worker_queues",
            Self::Request => "request",
            Self::CommitPreparation => "commit_preparation",
            Self::TransactionPages => "transaction_pages",
            Self::WalStaging => "wal_staging",
            Self::SharedWal => "shared_wal",
            Self::Recovery => "recovery",
            Self::ValueMaterialization => "value_materialization",
            Self::DocumentDecode => "document_decode",
            Self::Response => "response",
            Self::Idempotency => "idempotency",
            Self::EventReplay => "event_replay",
            Self::EphemeralValue => "ephemeral_value",
            Self::Subscriber => "subscriber",
            Self::VoiceSession => "voice_session",
            Self::VoiceMedia => "voice_media",
            Self::VoiceWork => "voice_work",
            Self::IndexWork => "index_work",
            Self::GraphWork => "graph_work",
            Self::VectorWork => "vector_work",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct MemoryClassUsage {
    pub class: MemoryClass,
    pub reserved: usize,
    pub peak_reserved: usize,
}

/// Independently sampled atomic counters. While reservations are changing,
/// a class sum can temporarily differ from the authoritative admission total.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryBreakdown {
    pub capacity: usize,
    pub reserved: usize,
    pub peak_reserved: usize,
    pub classes: [MemoryClassUsage; MemoryClass::ALL.len()],
}

impl MemoryBreakdown {
    pub fn class(&self, class: MemoryClass) -> MemoryClassUsage {
        self.classes[class as usize]
    }
}

#[derive(Debug)]
struct ClassCounters {
    used: AtomicUsize,
    peak: AtomicUsize,
}

impl ClassCounters {
    const fn new() -> Self {
        Self {
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }

    fn charge(&self, bytes: usize) {
        let previous = self.used.fetch_add(bytes, Relaxed);
        self.peak.fetch_max(previous + bytes, Relaxed);
    }
}

/// Shared, nonblocking byte admission for kernel and runtime allocations.
#[derive(Debug)]
pub struct MemoryBudget {
    capacity: usize,
    used: AtomicUsize,
    peak: AtomicUsize,
    classes: [ClassCounters; MemoryClass::ALL.len()],
}

impl MemoryBudget {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            used: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            classes: [const { ClassCounters::new() }; MemoryClass::ALL.len()],
        }
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn reserved(&self) -> usize {
        self.used.load(Relaxed)
    }

    pub fn peak_reserved(&self) -> usize {
        self.peak.load(Relaxed)
    }

    pub fn breakdown(&self) -> MemoryBreakdown {
        MemoryBreakdown {
            capacity: self.capacity(),
            reserved: self.reserved(),
            peak_reserved: self.peak_reserved(),
            classes: std::array::from_fn(|i| MemoryClassUsage {
                class: MemoryClass::ALL[i],
                reserved: self.classes[i].used.load(Relaxed),
                peak_reserved: self.classes[i].peak.load(Relaxed),
            }),
        }
    }

    fn charge(&self, class: MemoryClass, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let previous = self
            .used
            .fetch_update(Relaxed, Relaxed, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= self.capacity)
            })
            .map_err(|_| Error::Overloaded)?;
        self.peak.fetch_max(previous + bytes, Relaxed);
        self.classes[class as usize].charge(bytes);
        Ok(())
    }

    pub fn reserve(self: &Arc<Self>, bytes: usize) -> Result<MemoryReservation> {
        self.reserve_class(MemoryClass::Unclassified, bytes)
    }

    pub fn reserve_class(
        self: &Arc<Self>,
        class: MemoryClass,
        bytes: usize,
    ) -> Result<MemoryReservation> {
        self.charge(class, bytes)?;
        Ok(MemoryReservation {
            owner: self.clone(),
            class,
            bytes,
        })
    }
}

#[derive(Debug)]
pub struct MemoryReservation {
    owner: Arc<MemoryBudget>,
    class: MemoryClass,
    bytes: usize,
}

impl MemoryReservation {
    pub fn grow(&mut self, bytes: usize) -> Result<()> {
        self.owner.charge(self.class, bytes)?;
        self.bytes += bytes;
        Ok(())
    }

    /// Move an existing reservation to its next owner without changing admission.
    pub fn reclassify(&mut self, class: MemoryClass) {
        self.move_class(class, self.bytes);
        self.class = class;
    }

    pub(crate) fn split_off(&mut self, class: MemoryClass, bytes: usize) -> Self {
        self.bytes = self
            .bytes
            .checked_sub(bytes)
            .expect("reservation split exceeds charge");
        self.move_class(class, bytes);
        Self {
            owner: self.owner.clone(),
            class,
            bytes,
        }
    }

    fn move_class(&self, class: MemoryClass, bytes: usize) {
        if self.class != class && bytes != 0 {
            self.owner.classes[self.class as usize]
                .used
                .fetch_sub(bytes, Relaxed);
            self.owner.classes[class as usize].charge(bytes);
        }
    }
}

impl Drop for MemoryReservation {
    fn drop(&mut self) {
        if self.bytes != 0 {
            self.owner.classes[self.class as usize]
                .used
                .fetch_sub(self.bytes, Relaxed);
            self.owner.used.fetch_sub(self.bytes, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn grow_and_handoff_keep_one_admission_total() {
        let budget = Arc::new(MemoryBudget::new(100));
        let _legacy = budget.reserve(25).unwrap();
        let mut response = budget
            .reserve_class(MemoryClass::DocumentDecode, 35)
            .unwrap();
        response.grow(30).unwrap();
        assert!(matches!(response.grow(11), Err(Error::Overloaded)));
        response.reclassify(MemoryClass::Response);
        let current = budget.breakdown();
        assert_eq!(current.reserved, 90);
        assert_eq!(current.class(MemoryClass::Unclassified).reserved, 25);
        assert_eq!(current.class(MemoryClass::DocumentDecode).reserved, 0);
        assert_eq!(current.class(MemoryClass::DocumentDecode).peak_reserved, 65);
        assert_eq!(current.class(MemoryClass::Response).reserved, 65);
        drop(response);
        let final_state = budget.breakdown();
        assert_eq!(final_state.reserved, 25);
        assert_eq!(final_state.class(MemoryClass::Response).reserved, 0);
        assert_eq!(final_state.class(MemoryClass::Response).peak_reserved, 65);
    }

    #[test]
    fn simultaneous_classes_use_the_same_cap() {
        let budget = Arc::new(MemoryBudget::new(1024));
        let registered = Barrier::new(9);
        let release = Barrier::new(9);
        std::thread::scope(|scope| {
            for index in 0..8 {
                let (budget, registered, release) = (&budget, &registered, &release);
                scope.spawn(move || {
                    let class = if index % 2 == 0 {
                        MemoryClass::Request
                    } else {
                        MemoryClass::Response
                    };
                    let mut held = budget.reserve_class(class, 64).unwrap();
                    held.grow(64).unwrap();
                    registered.wait();
                    release.wait();
                    drop(held);
                });
            }
            registered.wait();
            let sample = budget.breakdown();
            release.wait();
            assert_eq!(sample.reserved, 1024);
            assert_eq!(sample.class(MemoryClass::Request).reserved, 512);
            assert_eq!(sample.class(MemoryClass::Response).reserved, 512);
        });
        let final_state = budget.breakdown();
        assert_eq!(final_state.reserved, 0);
        assert_eq!(final_state.peak_reserved, 1024);
        assert!(final_state.classes.iter().all(|class| class.reserved == 0));
    }
}
