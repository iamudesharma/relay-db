//! Experimental native storage kernel for RelayDB.
//!
//! The kernel is deliberately independent of SQLite and redb. It provides a
//! single-file copy-on-write B+tree, an append-only write-ahead log with group
//! commit, durable snapshots and persisted free-page reclamation. It is not a
//! production default: `relay-core` keeps SQLite unless the `native-storage`
//! feature is enabled and a caller explicitly selects the adapter.
//!
//! # Format invariants
//!
//! * Every page is [`PAGE_SIZE`] bytes and carries a checksum over the whole
//!   page with the checksum field zeroed.
//! * The first two pages are alternating metadata copies. A recovery selects
//!   the valid copy with the highest generation.
//! * Pages are immutable once published. A write transaction clones the pages
//!   on its root-to-leaf path, allocates new page ids and changes only the
//!   metadata root on commit.
//! * A page id is never reused while an active snapshot can still reach it.
//! * A commit is acknowledged only after all of its page records and its
//!   commit record are written to the WAL and the WAL has been synchronized.
//! * Recovery replays only checksum-valid WAL records whose commit sequence is
//!   greater than the last checkpoint's base sequence. An incomplete tail can be
//!   truncated, and a malformed complete record fails recovery.
//!
//! # Isolation
//!
//! Writers are serialized by one committer, so transactions commit in a total
//! order. Readers use the root captured when their snapshot was created and
//! therefore observe a stable, immutable version. Writers can validate expected values at their position in the commit order.
//! Workflows that read a snapshot and later submit a batch must declare the
//! expectations they need to validate.
//!
//! # Storage limits
//!
//! Keys must fit in a leaf cell. Values up to 64 KiB may span validated overflow
//! pages. Ordered secondary-key and shared-WAL research interfaces are optional.

#![forbid(unsafe_code)]

mod backup;
#[cfg(feature = "benchmark-trace")]
pub mod benchmark_trace;
mod btree;
mod budget;
mod crc;
mod engine;
mod error;
mod page;
mod pager;
#[cfg(feature = "secondary-index-research")]
pub mod secondary;
#[cfg(feature = "shared-wal-research")]
pub mod shared_wal;
mod vfs;
mod wal;

pub use backup::{BackupInfo, verify_backup};
pub use btree::TreeWriteStats;
pub use budget::{MemoryBreakdown, MemoryBudget, MemoryClass, MemoryClassUsage, MemoryReservation};
pub use engine::{
    ChargedRows, CheckpointSchedule, CheckpointStats, CommitOptions, CommitOutcome, Config, Engine,
    GroupExecutionStats, PreparedTransaction, Priority, ReadProfile, Snapshot, TransactionView,
    WorkingSet, WriteBatch,
};
pub use error::{Error, Result};
pub use page::{MAX_VALUE_BYTES, PAGE_SIZE, Page, PageId};
pub use vfs::{FaultVfs, FileIoStats, FileVfs, Vfs, WalIoTiming};
pub use wal::{WalCommitStats, WalFrameStats};
