use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

#[cfg(feature = "native-storage")]
use relay_storage_native::MemoryClass;
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedRwLockReadGuard, RwLock, Semaphore, watch};

#[cfg(feature = "native-shared-wal")]
use crate::native_durability::{self, Domains, NativeDurability};
use crate::{
    AlignmentPoint, CommitReceipt, DEFAULT_PARTITION, Document, EphemeralSubscription,
    EphemeralValue, Error, EventFilter, EventPage, IssuedCredential, MemoryRequest, MemoryResult,
    Mutation, PartitionEvents, PartitionOffset, PermitPoolKind, PermitWork, Result, Role,
    SessionFence, ShardId, SqlRows, SqlValue, SqliteDurability, StreamCursor, VersionedDocument,
    VoiceAction, VoiceCancellation, VoiceFrame, VoiceFrameReceiver, VoiceResult, VoiceSession,
    VoiceTurn, WritePriority, WriteQueueMetrics, backup,
    catalog::{Catalog, Route, shard_path},
    credentials::Grant,
    ephemeral::Ephemeral,
    lifecycle::{Lease, Slot},
    permit_timing::{PermitPoolTrace, TrackedPermit},
    storage::{
        DocumentReadFence, Idempotency, MAX_DOCUMENT_BYTES, MAX_PAGE_ROWS, Scope, ShardReader,
        ShardWriter,
    },
    voice::SessionCoordinator,
    voice_runtime,
    worker::Worker,
    write_worker::WriteWorker,
};
#[cfg(feature = "sqlite-backend")]
use crate::{
    events::ChangeRing,
    sqlite::{self, SqliteReader, SqliteWriter},
};

enum CommitSource {
    #[cfg(feature = "native-multimodel")]
    Voice(SessionFence),
    Documents(DocumentReadFence),
}

#[cfg(feature = "native-multimodel")]
#[path = "graph_memory.rs"]
pub mod graph_memory;
#[cfg(feature = "native-multimodel")]
#[path = "graph_references.rs"]
pub(crate) mod graph_references;
#[cfg(feature = "native-multimodel")]
#[path = "graph_tenant.rs"]
mod graph_tenant;
#[cfg(feature = "native-multimodel")]
#[path = "graphrag/mod.rs"]
pub mod graphrag;
#[cfg(feature = "native-storage")]
#[path = "native_tenant.rs"]
pub(crate) mod native_tenant;
#[cfg(feature = "native-multimodel")]
#[path = "retrieval_tenant.rs"]
mod retrieval_tenant;

type ActiveGrants = Arc<Mutex<HashMap<String, Weak<AtomicBool>>>>;
#[path = "database_agent.rs"]
mod database_agent;
#[path = "document_query.rs"]
pub mod document_query;
#[cfg(feature = "durable-jobs")]
#[path = "durable_jobs.rs"]
pub mod durable_jobs;
#[cfg(feature = "materialized-queries")]
#[path = "materialized_query.rs"]
pub mod materialized_query;
#[path = "persistent_memory/mod.rs"]
pub mod persistent_memory;
#[cfg(feature = "reactive-subscriptions")]
#[path = "reactive_documents.rs"]
pub mod reactive_documents;
#[cfg(test)]
#[path = "request_deadline_tests.rs"]
mod request_deadline_tests;
#[cfg(feature = "workflow-event-triggers")]
#[path = "voice_expiry.rs"]
pub(crate) mod voice_expiry;
type RouteCache = Arc<Mutex<HashMap<[u8; 32], (Route, Arc<AtomicBool>)>>>;

const MAX_SHARDS: u32 = 64;
const QUEUED_WRITE_BYTES: usize = 16 * 1024 * 1024;
/// Bytes reserved for voice transitions so document load cannot exhaust their
/// admission budget.
const QUEUED_VOICE_BYTES: usize = 4 * 1024 * 1024;
const ROUTE_CACHE_ENTRIES: usize = 4096;
const FOREGROUND_SEARCH_PERMITS: usize = 2;
const MAINTENANCE_SEARCH_PERMITS: usize = 1;
#[cfg(feature = "native-multimodel")]
const KNOWLEDGE_CONTEXT_PERMITS: usize = 2;
const MANAGED_KNOWLEDGE_PREFIX: &str = "relaydb.kr.v1.";

fn reject_managed_receipt(key: &str) -> Result<()> {
    if key.starts_with(MANAGED_KNOWLEDGE_PREFIX) {
        return Err(Error::Invalid(
            "idempotency key uses the reserved GraphRAG namespace",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug)]
pub struct Options {
    pub data_dir: PathBuf,
    #[cfg(feature = "benchmark-fingerprint")]
    pub benchmark_reference_fingerprint: bool,
    pub initial_shards: u32,
    pub readers_per_shard: usize,
    pub queue_capacity: usize,
    /// Experimentally allow one non-voice group after four voice selections
    /// when a non-voice lane is queued on the shard.
    pub bounded_background_progress: bool,
    /// Minimum free bytes retained for storage recovery. Zero disables proactive admission.
    pub disk_headroom_bytes: u64,
    /// Opt in to experimental native document shards in a dedicated data root.
    pub native_storage: bool,
    /// Experimental producer-side encoding for Native public document writes.
    #[cfg(feature = "native-storage")]
    pub native_early_document_encoding: bool,
    /// Synchronization policy for SQLite shard writers.
    pub sqlite_durability: SqliteDurability,
    /// Shared across all live native shards and snapshots in this database.
    #[cfg(feature = "native-storage")]
    pub native_config: relay_storage_native::Config,
    /// Write versioned compact native event values. Both formats can be replayed.
    #[cfg(feature = "native-storage")]
    pub native_compact_events: bool,
    /// Existing native roots bind their physical durability membership at initialization.
    #[cfg(feature = "native-shared-wal")]
    pub native_durability: NativeDurability,
    /// Group scheduling and retention limits. The layout determines the shard count.
    #[cfg(feature = "native-shared-wal")]
    pub native_shared_wal: relay_storage_native::shared_wal::DomainConfig,
    /// Request Apple device-cache barriers on SQLite shard writer connections for comparison.
    #[cfg(feature = "native-storage")]
    pub sqlite_fullfsync: bool,
}

impl Options {
    /// Whether a database catalog is present, including a legacy catalog that
    /// may require explicit conversion before this build can open it.
    pub fn catalog_exists(&self) -> Result<bool> {
        catalog_exists(&self.data_dir)
    }

    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        #[cfg(feature = "native-storage")]
        let native_config = relay_storage_native::Config::default();
        #[cfg(feature = "native-storage")]
        let dirty_cache_pages = if cfg!(feature = "native-background-checkpoints") {
            // Full page images in a local WAL checkpoint interval give the
            // dirty cache a sizing reference. Admission still enforces its cap.
            usize::try_from(native_config.checkpoint_bytes / relay_storage_native::PAGE_SIZE as u64)
                .expect("default checkpoint page count fits usize")
        } else {
            1024
        };
        Self {
            data_dir: data_dir.into(),
            #[cfg(feature = "benchmark-fingerprint")]
            benchmark_reference_fingerprint: false,
            initial_shards: 1,
            readers_per_shard: 2,
            queue_capacity: 16,
            bounded_background_progress: false,
            disk_headroom_bytes: 0,
            native_storage: !cfg!(feature = "sqlite-backend"),
            #[cfg(feature = "native-storage")]
            native_early_document_encoding: false,
            sqlite_durability: SqliteDurability::Strict,
            #[cfg(feature = "native-storage")]
            sqlite_fullfsync: false,
            #[cfg(feature = "native-storage")]
            native_compact_events: false,
            #[cfg(feature = "native-shared-wal")]
            native_durability: NativeDurability::Independent,
            #[cfg(feature = "native-shared-wal")]
            native_shared_wal: native_durability::default_domain_config(),
            #[cfg(feature = "native-storage")]
            native_config: relay_storage_native::Config {
                dirty_cache_pages,
                checkpoint_schedule: relay_storage_native::CheckpointSchedule {
                    background_sync: cfg!(feature = "native-background-checkpoints"),
                    ..native_config.checkpoint_schedule
                },
                memory_budget: Some(Arc::new(relay_storage_native::MemoryBudget::new(
                    1024 * 1024 * 1024,
                ))),
                ..native_config
            },
        }
    }

    fn validate(&self) -> Result<()> {
        if !self.native_storage && !cfg!(feature = "sqlite-backend") {
            return Err(Error::Invalid("this build does not support SQLite storage"));
        }
        if self.native_storage && !cfg!(feature = "native-storage") {
            return Err(Error::Invalid("native storage was not compiled in"));
        }
        if self.native_storage && self.sqlite_durability != SqliteDurability::Strict {
            return Err(Error::Invalid(
                "SQLite durability profiles require SQLite shards",
            ));
        }
        #[cfg(feature = "native-storage")]
        if self.native_early_document_encoding && !self.native_storage {
            return Err(Error::Invalid(
                "early document encoding requires native storage",
            ));
        }
        #[cfg(feature = "native-storage")]
        if self.sqlite_fullfsync && self.sqlite_durability != SqliteDurability::Strict {
            return Err(Error::Invalid(
                "device sync comparison requires strict SQLite durability",
            ));
        }
        #[cfg(feature = "native-shared-wal")]
        if self.native_durability != NativeDurability::Independent && !self.native_storage {
            return Err(Error::Invalid("shared durability requires native storage"));
        }
        if !(1..=MAX_SHARDS).contains(&self.initial_shards)
            || !(1..=8).contains(&self.readers_per_shard)
            || !(1..=128).contains(&self.queue_capacity)
        {
            return Err(Error::Invalid(
                "expected 1–64 shards, 1–8 readers, and 1–128 queue slots",
            ));
        }
        Ok(())
    }

    #[cfg(feature = "native-storage")]
    pub(crate) fn native_config_for_shard(&self, id: ShardId) -> relay_storage_native::Config {
        let mut config = self.native_config.clone();
        config.checkpoint_schedule = config.checkpoint_schedule.for_shard(u64::from(id));
        config
    }
}

/// A sample of native counters. Reservations, working-set counts and file I/O
/// describe different boundaries and should be reported separately.
#[cfg(feature = "native-storage")]
#[derive(Clone, Copy, Debug)]
pub struct NativeShardDiagnostics {
    pub checkpoints: relay_storage_native::CheckpointStats,
    pub working_set: relay_storage_native::WorkingSet,
    pub data: relay_storage_native::FileIoStats,
    pub wal: relay_storage_native::FileIoStats,
    pub wal_commits: relay_storage_native::WalCommitStats,
    pub execution: relay_storage_native::GroupExecutionStats,
    pub document_bytes: crate::NativeDocumentBytes,
}

pub(crate) struct Shard {
    writer: WriteWorker,
    write_bytes: Arc<Semaphore>,
    bulk_bytes: Arc<Semaphore>,
    voice_bytes: Arc<Semaphore>,
    memory_reader: Worker<Box<dyn ShardReader>>,
    #[cfg(feature = "native-multimodel")]
    index_reader: Worker<Box<dyn ShardReader>>,
    readers: Vec<Worker<Box<dyn ShardReader>>>,
    next_reader: AtomicUsize,
    #[cfg(feature = "native-storage")]
    _worker_charge: Option<relay_storage_native::MemoryReservation>,
    _file_lock: Arc<File>,
}

impl Shard {
    pub(crate) fn open(
        options: &Options,
        id: ShardId,
        write_bytes: Arc<Semaphore>,
        bulk_bytes: Arc<Semaphore>,
        voice_bytes: Arc<Semaphore>,
        file_lock: Arc<File>,
        #[cfg(feature = "native-shared-wal")] shared: Option<&crate::NativeShard>,
    ) -> Result<Self> {
        #[cfg(feature = "sqlite-backend")]
        let path = shard_path(&options.data_dir, id);
        #[cfg(feature = "sqlite-backend")]
        let ring = Arc::new(ChangeRing::default());
        #[cfg(feature = "native-storage")]
        let open_native = || {
            if options.native_storage {
                Some(crate::NativeShard::open_with_config(
                    &native_shard_path(&options.data_dir, id),
                    id,
                    options.native_config_for_shard(id),
                ))
            } else {
                None
            }
        };
        #[cfg(feature = "native-storage")]
        let native = {
            #[cfg(feature = "native-shared-wal")]
            let shared = shared.cloned().map(Ok);
            #[cfg(not(feature = "native-shared-wal"))]
            let shared = None;
            shared
                .or_else(open_native)
                .transpose()?
                .map(|shard| shard.with_compact_events(options.native_compact_events))
        };
        // Reader/writer handles, channel slots and worker-local control structures.
        #[cfg(feature = "native-storage")]
        let worker_charge = if let Some(shard) = &native {
            shard
                .engine()
                .reserve_memory_class(
                    MemoryClass::WorkerQueues,
                    4096 * (2
                        + usize::from(cfg!(feature = "native-multimodel"))
                        + options.readers_per_shard)
                        + options.queue_capacity * 1024,
                )
                .map_err(crate::native_adapter::map_native)?
        } else {
            None
        };
        let open_writer = || -> Result<Box<dyn ShardWriter>> {
            #[cfg(feature = "native-storage")]
            if let Some(shard) = &native {
                return Ok(Box::new(shard.clone()));
            }
            #[cfg(feature = "sqlite-backend")]
            {
                let writer = SqliteWriter::open(&path, id, false, ring.clone(), false)?;
                writer.configure_durability(options.sqlite_durability)?;
                #[cfg(feature = "native-storage")]
                if options.sqlite_fullfsync {
                    writer.enable_fullfsync()?;
                }
                Ok(Box::new(writer))
            }
            #[cfg(not(feature = "sqlite-backend"))]
            Err(Error::Invalid("this build does not support SQLite storage"))
        };
        let open_reader = || -> Result<Box<dyn ShardReader>> {
            #[cfg(feature = "native-storage")]
            if let Some(shard) = &native {
                return Ok(Box::new(shard.clone()));
            }
            #[cfg(feature = "sqlite-backend")]
            return Ok(Box::new(SqliteReader::open(&path, ring.clone())?));
            #[cfg(not(feature = "sqlite-backend"))]
            Err(Error::Invalid("this build does not support SQLite storage"))
        };
        let writer = WriteWorker::start(
            format!("relaydb-{id}-writer"),
            open_writer()?,
            options.queue_capacity,
            options.bounded_background_progress,
        )?;
        let memory_reader =
            Worker::start_reader(format!("relaydb-{id}-memory"), open_reader()?, 1)?;
        let slots_per_reader = 2;
        let separate_readers = || {
            (0..options.readers_per_shard)
                .map(|index| {
                    Worker::start_reader(
                        format!("relaydb-{id}-reader-{index}"),
                        open_reader()?,
                        slots_per_reader,
                    )
                })
                .collect::<Result<Vec<_>>>()
        };
        #[cfg(feature = "native-storage")]
        let readers = if native.is_some() && options.readers_per_shard > 1 {
            let resources = (0..options.readers_per_shard)
                .map(|_| open_reader())
                .collect::<Result<_>>()?;
            vec![Worker::start_reader_pool(
                format!("relaydb-{id}-reader"),
                resources,
                slots_per_reader,
            )?]
        } else {
            separate_readers()?
        };
        #[cfg(not(feature = "native-storage"))]
        let readers = separate_readers()?;
        Ok(Self {
            writer,
            write_bytes,
            bulk_bytes,
            voice_bytes,
            readers,
            memory_reader,
            #[cfg(feature = "native-multimodel")]
            index_reader: Worker::start_reader(format!("relaydb-{id}-index"), open_reader()?, 1)?,
            next_reader: AtomicUsize::new(0),
            #[cfg(feature = "native-storage")]
            _worker_charge: worker_charge,
            _file_lock: file_lock,
        })
    }

    pub(crate) fn metrics(&self) -> WriteQueueMetrics {
        self.writer.metrics()
    }

    pub(crate) fn shutdown(mut self) -> WriteQueueMetrics {
        self.writer.shutdown();
        self.writer.metrics()
    }

    fn reader(&self) -> &Worker<Box<dyn ShardReader>> {
        if let [reader] = self.readers.as_slice() {
            return reader;
        }
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        (0..self.readers.len())
            .map(|offset| &self.readers[(start + offset) % self.readers.len()])
            .max_by_key(|worker| worker.capacity())
            .expect("shard has at least one reader")
    }
}

#[derive(Clone, Copy)]
enum SearchWork {
    Memory,
    #[cfg(feature = "native-multimodel")]
    Graph,
    #[cfg(feature = "native-multimodel")]
    Retrieval,
    Maintenance,
}

/// Trusted local owner. Share authenticated sessions with application code.
pub struct Database {
    #[cfg(feature = "benchmark-fingerprint")]
    benchmark_reference_fingerprint: bool,
    catalog: Arc<Worker<Catalog>>,
    shards: BTreeMap<ShardId, Arc<Slot>>,
    root: PathBuf,
    ephemeral: Ephemeral,
    voice: Arc<SessionCoordinator>,
    active_grants: ActiveGrants,
    route_cache: RouteCache,
    catalog_recovery_required: Option<Arc<AtomicBool>>,
    disk_headroom: Option<Arc<crate::disk_headroom::Headroom>>,
    write_bytes: Arc<Semaphore>,
    bulk_bytes: Arc<Semaphore>,
    voice_bytes: Arc<Semaphore>,
    memory_searches: Arc<Semaphore>,
    foreground_permit_trace: PermitPoolTrace,
    search_refusals: [AtomicU64; 5],
    index_builds: Arc<Semaphore>,
    maintenance_permit_trace: PermitPoolTrace,
    #[cfg(feature = "durable-jobs")]
    job_requests: Semaphore,
    #[cfg(feature = "agent-inbox")]
    inbox_waiters: Semaphore,
    #[cfg(feature = "durable-jobs")]
    job_worker: Semaphore,
    #[cfg(feature = "native-multimodel")]
    knowledge_contexts: Arc<Semaphore>,
    #[cfg(feature = "native-multimodel")]
    context_permit_trace: PermitPoolTrace,
    #[cfg(feature = "native-multimodel")]
    knowledge_prepares: Semaphore,
    #[cfg(feature = "native-multimodel")]
    retrieval: Arc<crate::retrieval::Registry>,
    revoked: watch::Sender<()>,
    gate: Arc<RwLock<()>>,
    idle_unload: Option<Duration>,
    native_storage: bool,
    #[cfg(feature = "native-storage")]
    native_early_document_encoding: bool,
    sqlite_durability: SqliteDurability,
    #[cfg(feature = "native-storage")]
    native_budget: Option<Arc<relay_storage_native::MemoryBudget>>,
    #[cfg(feature = "native-shared-wal")]
    native_domains: Option<Arc<Domains>>,
    // Released after the workers and durability domains close.
    _lock: Arc<File>,
}

/// An authenticated capability for one partition owned by one tenant.
pub struct Tenant<'a> {
    scope: Scope,
    user_id: Option<String>,
    shard_id: ShardId,
    shard: &'a Arc<Slot>,
    ephemeral: &'a Ephemeral,
    db: &'a Database,
    grant: Grant,
    live: Arc<AtomicBool>,
}

impl Database {
    /// Distinguish shared-foreground permit exhaustion from index work refusal.
    pub fn search_admission_metrics(&self) -> crate::SearchAdmissionMetrics {
        let [
            memory_refused,
            graph_refused,
            retrieval_refused,
            maintenance_refused,
            knowledge_context_refused,
        ] = self
            .search_refusals
            .each_ref()
            .map(|n| n.load(Ordering::Relaxed));
        crate::SearchAdmissionMetrics {
            memory_refused,
            graph_refused,
            retrieval_refused,
            maintenance_refused,
            knowledge_context_refused,
        }
    }

    fn search_permit(
        &self,
        work: SearchWork,
        label: PermitWork,
    ) -> Result<TrackedPermit<tokio::sync::OwnedSemaphorePermit>> {
        let counter = match work {
            SearchWork::Memory => 0,
            #[cfg(feature = "native-multimodel")]
            SearchWork::Graph => 1,
            #[cfg(feature = "native-multimodel")]
            SearchWork::Retrieval => 2,
            SearchWork::Maintenance => 3,
        };
        let (slots, trace) = if matches!(work, SearchWork::Maintenance) {
            (&self.index_builds, &self.maintenance_permit_trace)
        } else {
            (&self.memory_searches, &self.foreground_permit_trace)
        };
        trace.try_acquire_owned(slots, label).map_err(|_| {
            self.search_refusals[counter].fetch_add(1, Ordering::Relaxed);
            Error::Overloaded
        })
    }

    pub async fn open(options: Options) -> Result<Self> {
        Self::open_with_idle_unload(options, Some(Duration::from_secs(60))).await
    }

    /// Configure server idle unloading. Embedded hosts can also invoke the reaper explicitly.
    pub async fn open_with_idle_unload(
        options: Options,
        idle_unload: Option<Duration>,
    ) -> Result<Self> {
        options.validate()?;
        if idle_unload.is_some_and(|idle| !(1..=86400).contains(&idle.as_secs())) {
            return Err(Error::Invalid(
                "idle timeout must be disabled or 1 to 86400 seconds",
            ));
        }
        tokio::task::spawn_blocking(move || Self::open_blocking(&options, idle_unload))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }

    fn open_blocking(options: &Options, idle_unload: Option<Duration>) -> Result<Self> {
        create_data_dir(&options.data_dir)?;
        let lock = Arc::new(lock_data_dir(&options.data_dir)?);
        if options.data_dir.join(backup::INCOMPLETE).try_exists()?
            || options.data_dir.join(backup::MANIFEST).try_exists()?
        {
            return Err(Error::Layout(
                "expected a live directory, found a backup or incomplete restore".into(),
            ));
        }
        #[cfg(feature = "sqlite-backend")]
        if !options.native_storage {
            sqlite::verify_capabilities()?;
        }
        let root = options.data_dir.canonicalize()?;
        #[cfg(feature = "native-shared-wal")]
        let wal_segment_bytes = if options.native_durability == NativeDurability::Independent {
            0
        } else {
            options.native_shared_wal.segment_bytes
        };
        #[cfg(not(feature = "native-shared-wal"))]
        let wal_segment_bytes = 0;
        let disk_headroom = crate::disk_headroom::Headroom::new(
            root.clone(),
            options.disk_headroom_bytes,
            wal_segment_bytes,
        );
        let _initial_space = match &disk_headroom {
            Some(budget) if !catalog_exists(&root)? => {
                let bytes = (1u64 << 20)
                    .saturating_add(wal_segment_bytes)
                    .saturating_mul(u64::from(options.initial_shards) + 1);
                Some(budget.reserve(bytes)?)
            }
            _ => None,
        };
        #[cfg(feature = "native-shared-wal")]
        let shared_layout = if options.native_durability == NativeDurability::Independent {
            None
        } else {
            Some(native_durability::Layout::configure(&root, options)?)
        };
        #[cfg(not(feature = "native-shared-wal"))]
        validate_storage_layout(&root, options.native_storage)?;
        #[cfg(feature = "native-shared-wal")]
        if shared_layout.is_none() {
            validate_storage_layout(&root, options.native_storage)?;
        }

        #[cfg(feature = "native-storage")]
        let mut catalog = if options.native_storage {
            Catalog::open_native_with_budget(&root, options.native_config.memory_budget.clone())?
        } else {
            Catalog::open(&root, false)?
        };
        #[cfg(not(feature = "native-storage"))]
        let mut catalog = Catalog::open(&root, false)?;
        #[cfg(feature = "native-storage")]
        if options.native_storage
            && let Some(record) = catalog.pending_moves()?.first()
        {
            return Err(Error::Layout(format!(
                "native catalog has a pending SQLite move for {}/{} ({} to {})",
                record.scope.tenant, record.scope.partition, record.source, record.target
            )));
        }
        let existing = catalog.shard_ids()?;
        if existing.len() > MAX_SHARDS as usize
            || existing.iter().copied().ne(1..=existing.len() as u32)
        {
            return Err(Error::Layout("invalid catalog shard inventory".into()));
        }

        let mut shards = BTreeMap::new();
        let options = Arc::new(Options {
            data_dir: root.clone(),
            ..options.clone()
        });
        let write_bytes = Arc::new(Semaphore::new(QUEUED_WRITE_BYTES));
        let bulk_bytes = Arc::new(Semaphore::new(QUEUED_WRITE_BYTES / 2));
        let voice_bytes = Arc::new(Semaphore::new(QUEUED_VOICE_BYTES));
        #[cfg(feature = "native-shared-wal")]
        let native_domains = shared_layout
            .map(|layout| {
                let mut config = options.native_config.clone();
                let default_checkpoint_bytes =
                    relay_storage_native::Config::default().checkpoint_bytes;
                if cfg!(feature = "native-background-checkpoints")
                    && config.checkpoint_schedule.background_sync
                    && config.checkpoint_schedule.max_wal_bytes.is_none()
                    && config.checkpoint_bytes == default_checkpoint_bytes
                    && config.dirty_cache_pages as u64
                        >= default_checkpoint_bytes / relay_storage_native::PAGE_SIZE as u64
                {
                    // A larger soft interval reduces competing checkpoint barriers.
                    // Keep dirty-cache admission and hard WAL pressure independent.
                    config.checkpoint_bytes += default_checkpoint_bytes / 2;
                }
                Domains::open(&root, layout, &config, options.native_shared_wal, &existing)
                    .map(Arc::new)
            })
            .transpose()?;
        let physical_count = options.initial_shards.max(existing.len() as u32);
        #[cfg(feature = "native-shared-wal")]
        let physical_count = native_domains
            .as_ref()
            .map_or(physical_count, |domains| domains.layout.shard_count);
        for id in 1..=physical_count {
            let create = id as usize > existing.len();
            let path = shard_path(&options.data_dir, id);
            if create {
                fs::create_dir_all(path.parent().expect("shard path has a parent"))?;
            }
            #[cfg(feature = "native-storage")]
            if options.native_storage {
                let path = native_shard_path(&options.data_dir, id);
                if !create && !path.try_exists()? {
                    return Err(Error::Layout("cataloged native shard is missing".into()));
                }
            }
            #[cfg(feature = "native-shared-wal")]
            let shared = native_domains
                .as_ref()
                .map(|domains| domains.shard(id, create))
                .transpose()?;
            #[cfg(feature = "native-storage")]
            if options.native_storage {
                #[cfg(feature = "native-shared-wal")]
                let shared_for_recovery = shared.as_ref();
                #[cfg(not(feature = "native-shared-wal"))]
                let shared_for_recovery: Option<&crate::NativeShard> = None;
                if let Some(shard) = shared_for_recovery {
                    shard.recover_voice()?;
                } else {
                    crate::NativeShard::open_with_config(
                        &native_shard_path(&options.data_dir, id),
                        id,
                        options.native_config_for_shard(id),
                    )?
                    .recover_voice()?;
                }
            }
            #[cfg(feature = "sqlite-backend")]
            if !options.native_storage {
                SqliteWriter::open(&path, id, create, Arc::default(), true)?;
            }
            let shard = Slot::new(
                id,
                options.clone(),
                write_bytes.clone(),
                bulk_bytes.clone(),
                voice_bytes.clone(),
                lock.clone(),
                #[cfg(feature = "native-shared-wal")]
                shared,
            );
            if create {
                catalog.publish_shard(id)?;
            }
            shards.insert(id, shard);
        }
        #[cfg(feature = "sqlite-backend")]
        if !options.native_storage {
            crate::rebalance::recover(&root, &mut catalog)?;
        }
        #[cfg(feature = "native-storage")]
        if options.native_storage {
            crate::native_adapter::purge::resume(&root, &mut catalog, &shards)?;
        }
        let catalog_recovery_required = catalog.recovery_fence();
        let catalog =
            Worker::start_catalog("relaydb-catalog".into(), catalog, options.queue_capacity)?;
        Ok(Self {
            catalog: Arc::new(catalog),
            shards,
            root,
            #[cfg(not(feature = "native-storage"))]
            ephemeral: Ephemeral::default(),
            #[cfg(feature = "native-storage")]
            ephemeral: Ephemeral::with_budget(
                options
                    .native_config
                    .memory_budget
                    .clone()
                    .filter(|_| options.native_storage),
            ),
            voice: Arc::new(SessionCoordinator::new(
                #[cfg(feature = "native-storage")]
                options
                    .native_config
                    .memory_budget
                    .clone()
                    .filter(|_| options.native_storage),
            )),
            active_grants: Arc::default(),
            route_cache: Arc::default(),
            catalog_recovery_required,
            disk_headroom: disk_headroom.clone(),
            write_bytes,
            bulk_bytes,
            voice_bytes,
            memory_searches: Arc::new(Semaphore::new(FOREGROUND_SEARCH_PERMITS)),
            foreground_permit_trace: PermitPoolTrace::new(
                PermitPoolKind::Foreground,
                FOREGROUND_SEARCH_PERMITS,
            ),
            search_refusals: Default::default(),
            index_builds: Arc::new(Semaphore::new(MAINTENANCE_SEARCH_PERMITS)),
            maintenance_permit_trace: PermitPoolTrace::new(
                PermitPoolKind::Maintenance,
                MAINTENANCE_SEARCH_PERMITS,
            ),
            #[cfg(feature = "durable-jobs")]
            job_requests: Semaphore::new(durable_jobs::REQUEST_SLOTS),
            #[cfg(feature = "agent-inbox")]
            inbox_waiters: Semaphore::new(durable_jobs::INBOX_WAIT_SLOTS),
            #[cfg(feature = "durable-jobs")]
            job_worker: Semaphore::new(durable_jobs::WORKER_SLOTS),
            #[cfg(feature = "native-multimodel")]
            knowledge_contexts: Arc::new(Semaphore::new(KNOWLEDGE_CONTEXT_PERMITS)),
            #[cfg(feature = "native-multimodel")]
            context_permit_trace: PermitPoolTrace::new(
                PermitPoolKind::Context,
                KNOWLEDGE_CONTEXT_PERMITS,
            ),
            #[cfg(feature = "native-multimodel")]
            knowledge_prepares: Semaphore::new(1),
            #[cfg(feature = "native-multimodel")]
            retrieval: Arc::new(crate::retrieval::Registry::new(
                options.data_dir.clone(),
                Arc::new(Semaphore::new(128 << 20)),
                disk_headroom,
                options
                    .native_config
                    .memory_budget
                    .clone()
                    .filter(|_| options.native_storage),
            )),
            revoked: watch::channel(()).0,
            _lock: lock,
            gate: Arc::default(),
            idle_unload,
            native_storage: options.native_storage,
            #[cfg(feature = "native-storage")]
            native_early_document_encoding: options.native_early_document_encoding,
            #[cfg(feature = "benchmark-fingerprint")]
            benchmark_reference_fingerprint: options.benchmark_reference_fingerprint,
            sqlite_durability: options.sqlite_durability,
            #[cfg(feature = "native-storage")]
            native_budget: options
                .native_config
                .memory_budget
                .clone()
                .filter(|_| options.native_storage),
            #[cfg(feature = "native-shared-wal")]
            native_domains,
        })
    }

    pub fn shard_ids(&self) -> impl ExactSizeIterator<Item = ShardId> + '_ {
        self.shards.keys().copied()
    }

    pub fn sqlite_durability(&self) -> Option<SqliteDurability> {
        (!self.native_storage).then_some(self.sqlite_durability)
    }

    /// Obtain queue metrics across shards as the trusted runtime owner.
    pub fn write_queue_metrics(&self) -> Vec<(ShardId, WriteQueueMetrics)> {
        self.shards
            .iter()
            .map(|(id, shard)| (*id, shard.metrics()))
            .collect()
    }

    /// Obtain global mutation payload reservations as the trusted runtime owner.
    pub fn write_budget_metrics(&self) -> crate::WriteBudgetMetrics {
        crate::WriteBudgetMetrics {
            regular_limit: QUEUED_WRITE_BYTES,
            regular_reserved: QUEUED_WRITE_BYTES - self.write_bytes.available_permits(),
            bulk_limit: QUEUED_WRITE_BYTES / 2,
            bulk_reserved: QUEUED_WRITE_BYTES / 2 - self.bulk_bytes.available_permits(),
            voice_limit: QUEUED_VOICE_BYTES,
            voice_reserved: QUEUED_VOICE_BYTES - self.voice_bytes.available_permits(),
        }
    }

    /// Read cumulative VFS counters from the selected native shard, including checkpoints.
    #[cfg(feature = "native-storage")]
    pub async fn native_file_io(
        &self,
        shard: ShardId,
    ) -> Result<(
        relay_storage_native::FileIoStats,
        relay_storage_native::FileIoStats,
    )> {
        self.shards
            .get(&shard)
            .ok_or(Error::NotFound)?
            .lease(self.admit()?)
            .await?
            .reader()
            .call(|reader| Ok(reader.native()?.engine().file_io_stats()))
            .await
    }

    /// Inspect the selected shard without querying its WAL or triggering a checkpoint.
    #[cfg(feature = "native-storage")]
    pub async fn native_shard_diagnostics(&self, id: ShardId) -> Result<NativeShardDiagnostics> {
        self.shards
            .get(&id)
            .ok_or(Error::NotFound)?
            .lease(self.admit()?)
            .await?
            .reader()
            .call(|reader| {
                let shard = reader.native()?;
                let engine = shard.engine();
                let (data, wal) = engine.file_io_stats();
                Ok(NativeShardDiagnostics {
                    checkpoints: engine.checkpoint_stats(),
                    working_set: engine.working_set(),
                    data,
                    wal,
                    wal_commits: engine.wal_commit_stats(),
                    execution: engine.group_execution_stats(),
                    document_bytes: shard.document_bytes(),
                })
            })
            .await
    }

    #[cfg(feature = "native-storage")]
    pub fn native_memory_usage(&self) -> Option<(usize, usize, usize)> {
        self.native_budget
            .as_ref()
            .map(|budget| (budget.capacity(), budget.reserved(), budget.peak_reserved()))
    }

    /// Classify the reservations used by this native runtime's single admission budget.
    #[cfg(feature = "native-storage")]
    pub fn native_memory_breakdown(&self) -> Option<relay_storage_native::MemoryBreakdown> {
        self.native_budget.as_ref().map(|budget| budget.breakdown())
    }

    /// Report shared groups by physical shard ID, including durable log positions.
    #[cfg(feature = "native-shared-wal")]
    pub fn native_durability_stats(&self) -> Vec<crate::NativeDurabilityStats> {
        self.native_domains
            .as_ref()
            .map_or_else(Vec::new, |domains| domains.stats())
    }

    /// Inspect shared WAL retention as a trusted local database operator.
    #[cfg(feature = "native-shared-wal")]
    pub async fn native_wal_retention(
        &self,
        group: u32,
        after: Option<u64>,
        limit: usize,
    ) -> Result<crate::NativeWalRetention> {
        let _admission = self.admit()?;
        self.native_domains
            .as_ref()
            .ok_or(Error::Invalid("no shared native WAL"))?
            .retention(group, after, limit)
            .await
    }

    /// Checkpoint the requested native shard while retaining its active lease.
    #[cfg(feature = "native-storage")]
    pub async fn checkpoint_native_shard(&self, id: ShardId) -> Result<()> {
        if !self.native_storage {
            return Err(Error::Invalid("native checkpoint requires native storage"));
        }
        let lease = self
            .shards
            .get(&id)
            .ok_or(Error::NotFound)?
            .lease(self.admit()?)
            .await?;
        let engine = lease
            .reader()
            .call(|reader| Ok(reader.native()?.engine().clone()))
            .await?;
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            engine
                .checkpoint()
                .map_err(crate::native_adapter::map_native)
        })
        .await
        .map_err(|_| Error::WorkerStopped)?
    }

    fn require_catalog_health(&self) -> Result<()> {
        if self
            .catalog_recovery_required
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            return Err(Error::ShardUnavailable);
        }
        Ok(())
    }

    fn admit(&self) -> Result<OwnedRwLockReadGuard<()>> {
        self.require_catalog_health()?;
        self.gate
            .clone()
            .try_read_owned()
            .map_err(|_| Error::ShardUnavailable)
    }

    pub fn shard_status(&self) -> Vec<(ShardId, crate::ShardState, usize)> {
        self.shards
            .values()
            .map(|slot| {
                let (state, leases) = slot.status();
                (slot.id, state, leases)
            })
            .collect()
    }

    pub async fn unload_shard(&self, id: ShardId, timeout: Duration) -> Result<bool> {
        let _admission = self.admit()?;
        if timeout.is_zero() || timeout > Duration::from_secs(60) {
            return Err(Error::Invalid(
                "shard drain timeout must be positive and at most 60 seconds",
            ));
        }
        self.shards
            .get(&id)
            .ok_or(Error::NotFound)?
            .unload(None, timeout)
            .await
    }

    pub fn idle_unload(&self) -> Option<Duration> {
        self.idle_unload
    }

    pub async fn reap_idle_shards(&self, idle: Duration) -> Result<usize> {
        let _admission = self.admit()?;
        let mut unloaded = 0;
        for slot in self.shards.values() {
            unloaded += usize::from(slot.unload(Some(idle), Duration::from_secs(2)).await?);
        }
        Ok(unloaded)
    }

    /// Set a physical shard's relative capacity for future partition assignments.
    pub async fn set_shard_weight(&self, shard: ShardId, weight: u32) -> Result<()> {
        let _admission = self.admit()?;
        if !(1..=100).contains(&weight) {
            return Err(Error::Invalid("shard weight must be 1 to 100"));
        }
        self.catalog
            .call_mutation(move |catalog| catalog.set_weight(shard, weight))
            .await
    }

    pub async fn shard_placement(&self) -> Result<Vec<crate::ShardPlacement>> {
        let _admission = self.admit()?;
        self.catalog.call(|catalog| catalog.placement()).await
    }

    pub async fn audit_entries(&self, after: i64, limit: u32) -> Result<Vec<crate::AuditEntry>> {
        let _admission = self.admit()?;
        validate_limit(limit)?;
        self.catalog
            .call(move |catalog| catalog.audit_entries(after, limit))
            .await
    }

    /// Move one partition and invalidate its existing authenticated sessions.
    pub async fn move_partition(
        &self,
        tenant: String,
        partition: String,
        target: ShardId,
    ) -> Result<()> {
        #[cfg(not(feature = "sqlite-backend"))]
        {
            let _ = (tenant, partition, target);
            Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ))
        }
        #[cfg(feature = "sqlite-backend")]
        {
            self.require_sqlite_maintenance()?;
            validate_name(&tenant)?;
            validate_name(&partition)?;
            if !self.shards.contains_key(&target) {
                return Err(Error::NotFound);
            }
            let grants = self.active_grants.clone();
            let revoked = self.revoked.clone();
            let voice = self.voice.clone();
            let routes = self.route_cache.clone();
            let disk_headroom = self.disk_headroom.clone();
            self.maintenance(move |root, _, catalog| {
                let current = catalog.partition_shard(&tenant, &partition)?;
                if current == target {
                    return Ok(());
                }
                let _space = disk_headroom
                    .as_ref()
                    .map(|headroom| {
                        let source = crate::disk_headroom::tree_bytes(&shard_path(root, current))?;
                        let target = shard_path(root, target);
                        headroom.reserve_at(
                            target.parent().expect("shard parent"),
                            source.saturating_mul(2).saturating_add(1 << 20),
                        )
                    })
                    .transpose()?;
                {
                    let mut grants = grants.lock().expect("active grants mutex poisoned");
                    for id in catalog.credential_ids(&tenant, Some(&partition))? {
                        if let Some(live) = grants.remove(&id).and_then(|grant| grant.upgrade()) {
                            live.store(false, Ordering::Release);
                        }
                    }
                }
                // Credentials stay valid, but their cached routes now point at the
                // source shard and must be resolved again.
                routes.lock().expect("route cache mutex poisoned").clear();
                revoked.send_replace(());
                let scope = Scope { tenant, partition };
                let result = crate::rebalance::relocate(root, catalog, scope.clone(), target);
                if catalog.partition_shard(&scope.tenant, &scope.partition)? == target {
                    voice.interrupt_scope(&scope.tenant, Some(&scope.partition));
                }
                result
            })
            .await
        }
    }

    /// Delete a tenant's live data across all of its partitions. Running purges resume at startup.
    pub async fn purge_tenant(&self, tenant: String) -> Result<()> {
        validate_name(&tenant)?;
        let native = self.native_storage;
        #[cfg(feature = "native-storage")]
        let purge_slots = self.shards.clone();
        let grants = self.active_grants.clone();
        let revoked = self.revoked.clone();
        let ephemeral = self.ephemeral.clone();
        let voice = self.voice.clone();
        let routes = self.route_cache.clone();
        #[cfg(feature = "native-multimodel")]
        let retrieval = self.retrieval.clone();
        self.maintenance(move |root, _, catalog| {
            #[cfg(feature = "sqlite-backend")]
            if !native {
                crate::rebalance::recover_moves(root, catalog)?;
            }
            {
                let mut grants = grants.lock().expect("active grants mutex poisoned");
                let mut active = Vec::new();
                catalog.visit_credential_ids(&tenant, None, |id| {
                    if let Some(live) = grants.get(&id).and_then(Weak::upgrade) {
                        active.push((id, live));
                    }
                })?;
                // Resolve active leases before publishing the intent. A catalog
                // read failure must not leave old leases usable after publication.
                catalog.begin_purge(&tenant)?;
                for (id, live) in active {
                    grants.remove(&id);
                    live.store(false, Ordering::Release);
                }
            }
            routes.lock().expect("route cache mutex poisoned").clear();
            revoked.send_replace(());
            ephemeral.clear_tenant(&tenant);
            voice.interrupt_scope(&tenant, None);
            #[cfg(feature = "native-multimodel")]
            retrieval.clear_tenant(&tenant);
            #[cfg(feature = "native-storage")]
            if native {
                return crate::native_adapter::purge::run(root, catalog, &purge_slots, &tenant);
            }
            #[cfg(feature = "sqlite-backend")]
            return crate::rebalance::recover_purge(root, catalog, &tenant);
            #[cfg(not(feature = "sqlite-backend"))]
            Err(Error::Invalid("this build does not support SQLite storage"))
        })
        .await
    }

    /// Persist a partition's event-count policy and prune older events without changing its head.
    pub async fn set_event_retention(
        &self,
        tenant: String,
        partition: String,
        count: u32,
    ) -> Result<()> {
        #[cfg(not(feature = "sqlite-backend"))]
        {
            let _ = (tenant, partition, count);
            Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ))
        }
        #[cfg(feature = "sqlite-backend")]
        {
            self.require_sqlite_maintenance()?;
            validate_name(&tenant)?;
            validate_name(&partition)?;
            if !(1..=4096).contains(&count) {
                return Err(Error::Invalid("retained events must be 1 to 4096"));
            }
            self.maintenance(move |root, _, catalog| {
                let shard = catalog.partition_shard(&tenant, &partition)?;
                let mut db = sqlite::open_writer(&shard_path(root, shard))?;
                let tx = db.transaction()?;
                let scope = Scope { tenant, partition };
                crate::events::set_retention(&tx, &scope, count)?;
                tx.commit()?;
                catalog.record_admin(
                    "event_retention",
                    &scope.tenant,
                    &scope.partition,
                    &count.to_string(),
                )
            })
            .await
        }
    }

    /// Create a tenant and return its assigned shard and one-time API key.
    pub async fn provision_tenant(&self, tenant: String) -> Result<(ShardId, String)> {
        let _admission = self.admit()?;
        validate_name(&tenant)?;
        let disk_headroom = self.disk_headroom.clone();
        self.catalog
            .call_mutation(move |catalog| {
                let _space = disk_headroom
                    .as_ref()
                    .map(|budget| budget.reserve(1 << 20))
                    .transpose()?;
                catalog.provision(&tenant)
            })
            .await
    }

    /// Provision an additional tenant partition and issue its actor's API key.
    pub async fn provision_partition(
        &self,
        tenant: String,
        partition: String,
        user: String,
    ) -> Result<(ShardId, String)> {
        let _admission = self.admit()?;
        validate_name(&tenant)?;
        validate_name(&partition)?;
        validate_name(&user)?;
        if partition == DEFAULT_PARTITION {
            return Err(Error::Invalid(
                "the default partition is reserved for the tenant",
            ));
        }
        let disk_headroom = self.disk_headroom.clone();
        self.catalog
            .call_mutation(move |catalog| {
                let _space = disk_headroom
                    .as_ref()
                    .map(|budget| budget.reserve(1 << 20))
                    .transpose()?;
                catalog.provision_partition(&tenant, &partition, &user)
            })
            .await
    }

    pub async fn authenticate(&self, token: &str) -> Result<Tenant<'_>> {
        if token.len() != 64 || !token.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Unauthorized);
        }
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        if let Some((route, live)) = self
            .route_cache
            .lock()
            .expect("route cache mutex poisoned")
            .get(&hash)
            .cloned()
        {
            // Keep maintenance admission semantics identical to a catalog hit.
            let _admission = self.admit()?;
            return self.tenant(route, live, None);
        }
        let (route, live) = self
            .resolve(move |catalog| catalog.authenticate(hash))
            .await?;
        let mut cache = self.route_cache.lock().expect("route cache mutex poisoned");
        if cache.len() >= ROUTE_CACHE_ENTRIES {
            cache.clear();
        }
        cache.insert(hash, (route.clone(), live.clone()));
        drop(cache);
        self.tenant(route, live, None)
    }

    /// Resolve a credential from a verified access token in trusted transport code.
    pub async fn authenticate_credential(&self, id: String, expires_at: u64) -> Result<Tenant<'_>> {
        self.authenticate_with(
            move |catalog| catalog.authenticate_id(&id),
            Some(expires_at),
        )
        .await
    }

    /// Resolve an independently authenticated transport identity.
    pub async fn authenticate_transport_identity(
        &self,
        id: String,
        expires_at: Option<u64>,
    ) -> Result<Tenant<'_>> {
        self.authenticate_with(move |catalog| catalog.authenticate_id(&id), expires_at)
            .await
    }

    async fn authenticate_with(
        &self,
        lookup: impl FnOnce(&Catalog) -> Result<Route> + Send + 'static,
        expiry: Option<u64>,
    ) -> Result<Tenant<'_>> {
        let (route, live) = self.resolve(lookup).await?;
        self.tenant(route, live, expiry)
    }

    async fn resolve(
        &self,
        lookup: impl FnOnce(&Catalog) -> Result<Route> + Send + 'static,
    ) -> Result<(Route, Arc<AtomicBool>)> {
        let _admission = self.admit()?;
        let grants = self.active_grants.clone();
        self.catalog
            .call(move |catalog| {
                let route = lookup(catalog)?;
                let mut grants = grants.lock().expect("active grants mutex poisoned");
                if grants.len() >= 2048 {
                    grants.retain(|_, grant| grant.strong_count() > 0);
                }
                let entry = grants.entry(route.grant.id.clone()).or_default();
                let live = entry.upgrade().unwrap_or_else(|| {
                    let live = Arc::new(AtomicBool::new(true));
                    *entry = Arc::downgrade(&live);
                    live
                });
                Ok((route, live))
            })
            .await
    }

    fn tenant(
        &self,
        mut route: Route,
        live: Arc<AtomicBool>,
        expiry: Option<u64>,
    ) -> Result<Tenant<'_>> {
        route.grant.expires_at = match (route.grant.expires_at, expiry) {
            (Some(left), Some(right)) => Some(left.min(right)),
            (left, right) => left.or(right),
        };
        let shard = self.shards.get(&route.shard).ok_or_else(|| {
            Error::Layout(format!(
                "partition routes to unavailable shard {}",
                route.shard
            ))
        })?;
        let tenant = Tenant {
            scope: Scope {
                tenant: route.tenant,
                partition: route.partition,
            },
            user_id: route.user,
            shard_id: route.shard,
            shard,
            ephemeral: &self.ephemeral,
            db: self,
            grant: route.grant,
            live,
        };
        tenant.check_live()?;
        Ok(tenant)
    }

    /// List credential metadata for one partition as the local database owner.
    pub async fn credential_page(
        &self,
        tenant: String,
        partition: String,
        after: Option<String>,
        limit: u32,
    ) -> Result<crate::CredentialPage> {
        let _admission = self.admit()?;
        validate_name(&tenant)?;
        validate_name(&partition)?;
        if let Some(after) = &after {
            validate_name(after)?;
        }
        if !(1..=100).contains(&limit) {
            return Err(Error::Invalid("credential page limit must be 1 to 100"));
        }
        self.catalog
            .call(move |catalog| {
                catalog.credential_page(&tenant, &partition, after.as_deref().unwrap_or(""), limit)
            })
            .await
    }

    pub async fn issue_credential(
        &self,
        tenant: String,
        partition: String,
        role: Role,
        collection: Option<String>,
        ttl_secs: u64,
    ) -> Result<IssuedCredential> {
        let _admission = self.admit()?;
        validate_name(&tenant)?;
        validate_name(&partition)?;
        if let Some(collection) = &collection {
            validate_name(collection)?;
        }
        if !(1..=2_592_000).contains(&ttl_secs) {
            return Err(Error::Invalid("credential TTL must be 1 second to 30 days"));
        }
        let disk_headroom = self.disk_headroom.clone();
        self.catalog
            .call_mutation(move |catalog| {
                let _space = disk_headroom
                    .as_ref()
                    .map(|budget| budget.reserve(1 << 20))
                    .transpose()?;
                catalog.issue(&tenant, &partition, role, collection.as_deref(), ttl_secs)
            })
            .await
    }

    pub async fn revoke_credential(&self, id: String) -> Result<()> {
        let _admission = self.admit()?;
        validate_name(&id)?;
        let grants = self.active_grants.clone();
        let revoked = self.revoked.clone();
        let routes = self.route_cache.clone();
        self.catalog
            .call_mutation(move |catalog| {
                catalog.revoke(&id)?;
                database_agent::invalidate_keys(
                    std::slice::from_ref(&id),
                    &grants,
                    &routes,
                    &revoked,
                );
                Ok(())
            })
            .await
    }

    pub fn revocations(&self) -> watch::Receiver<()> {
        self.revoked.subscribe()
    }

    /// Return secret key material to trusted transport code.
    pub async fn token_signing_key(&self) -> Result<[u8; 32]> {
        let _admission = self.admit()?;
        self.catalog.call(|catalog| catalog.signing_key()).await
    }

    /// Run a bounded, read-only shard-wide SQL query as the local owner.
    pub async fn admin_query(
        &self,
        shard: ShardId,
        sql: String,
        parameters: Vec<SqlValue>,
        limit: u32,
    ) -> Result<SqlRows> {
        validate_limit(limit)?;
        if sql.is_empty() || sql.len() > 8 * 1024 || parameters.len() > 64 {
            return Err(Error::Invalid(
                "SQL must be 1–8192 bytes with at most 64 parameters",
            ));
        }
        let mut total = 0;
        for parameter in &parameters {
            total += match parameter {
                SqlValue::Text(text) => text.len(),
                SqlValue::Blob(bytes) => bytes.len(),
                SqlValue::Real(number) if !number.is_finite() => {
                    return Err(Error::Invalid("non-finite parameter"));
                }
                _ => 0,
            };
            if total > 64 * 1024 {
                return Err(Error::Invalid("SQL parameters exceed 64 KiB"));
            }
        }
        self.shards
            .get(&shard)
            .ok_or(Error::NotFound)?
            .lease(self.admit()?)
            .await?
            .reader()
            .call(move |reader| reader.query(&sql, &parameters, limit))
            .await
    }

    fn require_sqlite_maintenance(&self) -> Result<()> {
        if self.native_storage {
            return Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ));
        }
        Ok(())
    }

    async fn maintenance<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&Path, &[ShardId], &mut Catalog) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let gate = self.gate.clone();
        let slots = self.shards.values().cloned().collect::<Vec<_>>();
        let ids = self.shards.keys().copied().collect::<Vec<_>>();
        let root = self.root.clone();
        let catalog = self.catalog.clone();
        let directory_lock = self._lock.clone();
        tokio::spawn(async move {
            let guard = tokio::time::timeout(Duration::from_secs(5), gate.write_owned())
                .await
                .map_err(|_| Error::DrainTimeout)?;
            // A canceled request can leave work queued on a worker. Wait for that work, too.
            catalog.call(|_| Ok(())).await?;
            let drain = async {
                for slot in slots {
                    slot.unload(None, Duration::from_secs(5)).await?;
                }
                Ok::<_, Error>(())
            };
            tokio::time::timeout(Duration::from_secs(6), drain)
                .await
                .map_err(|_| Error::DrainTimeout)??;
            catalog
                .call(move |catalog| {
                    let _hold = (guard, directory_lock);
                    operation(&root, &ids, catalog)
                })
                .await
        })
        .await
        .map_err(|_| Error::WorkerStopped)?
    }

    /// Quiesce the live runtime while taking and verifying a cross-shard snapshot.
    pub async fn backup_coordinated(&self, destination: PathBuf) -> Result<()> {
        let native = self.native_storage;
        let disk_headroom = self.disk_headroom.clone();
        #[cfg(feature = "native-storage")]
        let purge_slots = self.shards.clone();
        #[cfg(feature = "native-storage")]
        let budget = self.native_budget.clone();
        #[cfg(feature = "native-shared-wal")]
        let domains = self.native_domains.clone();
        self.maintenance(move |root, ids, catalog| {
            #[cfg(feature = "sqlite-backend")]
            if !native {
                crate::rebalance::recover(root, catalog)?;
            }
            #[cfg(feature = "native-storage")]
            if native {
                crate::native_adapter::purge::resume(root, catalog, &purge_slots)?;
            }
            let _destination = disk_headroom
                .as_ref()
                .map(|budget| budget.backup(&destination))
                .transpose()?;
            let _source = disk_headroom
                .as_ref()
                .map(|budget| budget.reserve(1 << 20))
                .transpose()?;
            catalog.record_admin("backup_requested", "", "", "")?;
            backup::snapshot(
                catalog,
                root,
                &destination,
                ids,
                native,
                #[cfg(feature = "native-storage")]
                budget,
                #[cfg(feature = "native-shared-wal")]
                domains.as_deref(),
            )
            .map_err(crate::disk_headroom::storage_full)
        })
        .await
    }

    /// Take a coordinated backup and close the runtime.
    pub async fn backup(self, destination: PathBuf) -> Result<()> {
        let result = self.backup_coordinated(destination).await;
        self.close().await?;
        result
    }

    /// Run a WAL checkpoint. Passive checkpoints allow concurrent application work.
    pub async fn checkpoint(
        &self,
        mode: crate::CheckpointMode,
    ) -> Result<Vec<crate::CheckpointReport>> {
        #[cfg(not(feature = "sqlite-backend"))]
        {
            let _ = mode;
            Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ))
        }
        #[cfg(feature = "sqlite-backend")]
        {
            self.require_sqlite_maintenance()?;
            if mode == crate::CheckpointMode::Passive {
                let _admission = self.admit()?;
                let root = self.root.clone();
                let ids = self.shard_ids().collect::<Vec<_>>();
                let directory_lock = self._lock.clone();
                return tokio::task::spawn_blocking(move || {
                    let _hold = (_admission, directory_lock);
                    crate::maintenance::checkpoint(&root, &ids, mode)
                })
                .await
                .map_err(|_| Error::WorkerStopped)?;
            }
            self.maintenance(move |root, ids, _| crate::maintenance::checkpoint(root, ids, mode))
                .await
        }
    }

    /// Apply a compatible schema migration to all current shards without restarting the runtime.
    pub async fn migrate_online(&self, migration: crate::OnlineMigration) -> Result<Vec<ShardId>> {
        #[cfg(not(feature = "sqlite-backend"))]
        {
            let _ = migration;
            Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ))
        }
        #[cfg(feature = "sqlite-backend")]
        {
            self.require_sqlite_maintenance()?;
            let disk_headroom = self.disk_headroom.clone();
            self.maintenance(move |root, ids, catalog| {
                let mut reservations = Vec::new();
                if let Some(headroom) = &disk_headroom {
                    for &id in ids {
                        let path = shard_path(root, id);
                        let bytes =
                            crate::disk_headroom::tree_bytes(&path)?.saturating_add(1 << 20);
                        reservations.push(
                            headroom.reserve_at(path.parent().expect("shard parent"), bytes)?,
                        );
                    }
                }
                let applied = crate::maintenance::migrate(root, ids, migration)?;
                if !applied.is_empty() {
                    catalog.record_admin("online_migration", "", migration.id(), "")?;
                }
                Ok(applied)
            })
            .await
        }
    }

    /// Verify the catalog and each shard while application requests are quiesced.
    pub async fn doctor(&self) -> Result<()> {
        #[cfg(not(feature = "sqlite-backend"))]
        {
            Err(Error::Invalid(
                "this maintenance operation requires SQLite shards",
            ))
        }
        #[cfg(feature = "sqlite-backend")]
        {
            self.require_sqlite_maintenance()?;
            self.maintenance(|root, ids, _| crate::maintenance::doctor(root, ids))
                .await
        }
    }

    /// Verify a backup and restore it into a new directory.
    pub async fn restore_backup(source: PathBuf, destination: PathBuf) -> Result<()> {
        tokio::task::spawn_blocking(move || backup::restore(&source, &destination))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }

    /// Preserve an interrupted backup or restore under a new name so the same destination can be retried.
    pub async fn quarantine_interrupted_backup(destination: PathBuf) -> Result<PathBuf> {
        tokio::task::spawn_blocking(move || backup::quarantine_incomplete(&destination))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }

    /// Drain queued work and release the data directory off the async executor.
    pub async fn close(self) -> Result<()> {
        let drained = self.maintenance(|_, _, _| Ok(())).await;
        tokio::task::spawn_blocking(move || drop(self))
            .await
            .map_err(|_| Error::WorkerStopped)?;
        drained
    }
}

impl Tenant<'_> {
    async fn lease(&self) -> Result<Lease> {
        let admission = self.db.admit()?;
        self.check_live()?;
        self.shard.lease(admission).await
    }

    pub fn id(&self) -> &str {
        &self.scope.tenant
    }

    pub fn partition_id(&self) -> &str {
        &self.scope.partition
    }

    pub fn user_id(&self) -> Option<&str> {
        self.user_id.as_deref()
    }

    pub fn shard_id(&self) -> ShardId {
        self.shard_id
    }

    pub fn role(&self) -> Role {
        self.grant.role
    }

    pub fn authorized_collection(&self) -> Option<&str> {
        self.grant.collection.as_deref()
    }

    pub fn uses_native_storage(&self) -> bool {
        self.db.native_storage
    }

    /// Record an agent credential exchange in the existing operator audit trail.
    /// Only the credential ID, granted scopes and expiry are retained.
    pub async fn audit_agent_token(&self, scopes: &[String], expiry: u64) -> Result<()> {
        let _admission = self.db.admit()?;
        self.check_live()?;
        if scopes.len() > 16
            || scopes.iter().any(|scope| {
                scope.len() > 32
                    || !scope
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || matches!(c, b':' | b'-'))
            })
        {
            return Err(Error::Invalid("invalid scope names"));
        }
        let credential = self.credential_id().to_owned();
        let scopes = scopes.join(" ");
        self.db
            .catalog
            .call_mutation(move |catalog| catalog.agent_token_issued(&credential, &scopes, expiry))
            .await
    }

    pub fn credential_id(&self) -> &str {
        &self.grant.id
    }

    /// Private memory identity, independent of the current key when registered.
    pub fn agent_identity_id(&self) -> &str {
        self.grant
            .agent_id
            .as_deref()
            .unwrap_or(self.credential_id())
    }

    pub fn credential_expires_at(&self) -> Option<u64> {
        self.grant.expires_at
    }

    pub fn check_live(&self) -> Result<()> {
        self.db.require_catalog_health()?;
        crate::credentials::check_live(&self.live, self.grant.expires_at)
    }

    fn authorize(&self, write: bool, collection: Option<&str>) -> Result<()> {
        self.check_live()?;
        if (write && self.grant.role != Role::Writer)
            || self
                .grant
                .collection
                .as_deref()
                .is_some_and(|allowed| collection != Some(allowed))
        {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    pub async fn subscription_checkpoint(
        &self,
        consumer: String,
        filter_hash: String,
    ) -> Result<Option<StreamCursor>> {
        let _admission = self.db.admit()?;
        self.check_live()?;
        validate_name(&consumer)?;
        let id = self.grant.id.clone();
        self.db
            .catalog
            .call(move |catalog| catalog.checkpoint(&id, &consumer, &filter_hash))
            .await
    }

    pub async fn acknowledge(
        &self,
        consumer: String,
        filter_hash: String,
        cursor: StreamCursor,
        filter: EventFilter,
    ) -> Result<(StreamCursor, String)> {
        self.read_events(Some(cursor.clone()), filter, 1).await?;
        let _admission = self.db.admit()?;
        validate_name(&consumer)?;
        let id = self.grant.id.clone();
        let live = self.live.clone();
        self.db
            .catalog
            .call_mutation(move |catalog| {
                if !live.load(Ordering::Acquire) {
                    return Err(Error::Unauthorized);
                }
                catalog.save_checkpoint(&id, &consumer, &filter_hash, &cursor)
            })
            .await
    }

    pub async fn consume_resume(
        &self,
        consumer: String,
        filter_hash: String,
        nonce: String,
    ) -> Result<()> {
        let _admission = self.db.admit()?;
        self.check_live()?;
        validate_name(&consumer)?;
        let id = self.grant.id.clone();
        let live = self.live.clone();
        self.db
            .catalog
            .call_mutation(move |catalog| {
                if !live.load(Ordering::Acquire) {
                    return Err(Error::Unauthorized);
                }
                catalog.consume_resume(&id, &consumer, &filter_hash, &nonce)
            })
            .await
    }

    pub async fn get(&self, collection: String, id: String) -> Result<Option<Document>> {
        Ok(self
            .get_versioned(collection, id)
            .await?
            .map(|record| record.document))
    }

    pub async fn get_versioned(
        &self,
        collection: String,
        id: String,
    ) -> Result<Option<VersionedDocument>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        validate_name(&id)?;
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| reader.get(&scope, &collection, &id))
            .await
            .map(crate::storage::ReadReply::take)
    }

    /// Diagnostic point read through the authenticated native reader worker.
    #[cfg(feature = "native-storage")]
    pub async fn get_native_profiled(
        &self,
        collection: String,
        id: String,
    ) -> Result<(Option<VersionedDocument>, crate::NativeReadTiming)> {
        let began = std::time::Instant::now();
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        validate_name(&id)?;
        let scope = self.scope.clone();
        let shard = self.lease().await?;
        let queued = std::time::Instant::now();
        let (doc, kernel, decode, dispatch, done) = shard
            .reader()
            .call(move |reader| {
                let dispatch = queued.elapsed();
                let (doc, kernel, decode) =
                    reader
                        .native()?
                        .profiled_document(&scope, &collection, &id)?;
                Ok((doc, kernel, decode, dispatch, std::time::Instant::now()))
            })
            .await?;
        Ok((
            doc.take(),
            crate::NativeReadTiming {
                lease: queued.duration_since(began),
                dispatch,
                kernel,
                decode,
                reply: done.elapsed(),
            },
        ))
    }

    /// Return a page in ascending document ID order. Resume after its final ID.
    pub async fn list(
        &self,
        collection: String,
        after_id: Option<String>,
        limit: u32,
    ) -> Result<Vec<Document>> {
        Ok(self
            .list_versioned(collection, after_id, limit)
            .await?
            .into_iter()
            .map(|record| record.document)
            .collect())
    }

    pub async fn list_versioned(
        &self,
        collection: String,
        after_id: Option<String>,
        limit: u32,
    ) -> Result<Vec<VersionedDocument>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        validate_limit(limit)?;
        if let Some(id) = &after_id {
            validate_name(id)?;
        }
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| {
                reader.list(&scope, &collection, &after_id.unwrap_or_default(), limit)
            })
            .await
            .map(crate::storage::ReadReply::take)
    }

    pub fn ephemeral_get(&self, key: &str) -> Result<Option<EphemeralValue>> {
        let _admission = self.db.admit()?;
        self.authorize(false, None)?;
        validate_name(key)?;
        self.ephemeral.get(&self.scope, key)
    }

    pub fn ephemeral_set(
        &self,
        key: String,
        value: serde_json::Value,
        ttl_ms: u64,
        expected_version: Option<&str>,
    ) -> Result<EphemeralValue> {
        let _admission = self.db.admit()?;
        self.authorize(true, None)?;
        validate_name(&key)?;
        self.ephemeral
            .put(&self.scope, key, value, ttl_ms, expected_version)
    }

    pub fn ephemeral_increment(&self, key: String, by: i64, ttl_ms: u64) -> Result<EphemeralValue> {
        let _admission = self.db.admit()?;
        self.authorize(true, None)?;
        validate_name(&key)?;
        self.ephemeral.increment(&self.scope, key, by, ttl_ms)
    }

    /// Append to an ephemeral text snapshot without accepting gaps or stale deltas.
    pub fn ephemeral_append(
        &self,
        key: String,
        suffix: &str,
        ttl_ms: u64,
        expected_version: &str,
        offset: usize,
    ) -> Result<EphemeralValue> {
        let _admission = self.db.admit()?;
        self.authorize(true, None)?;
        validate_name(&key)?;
        self.ephemeral
            .append(&self.scope, key, suffix, ttl_ms, expected_version, offset)
    }

    pub fn subscribe_ephemeral(&self) -> Result<EphemeralSubscription> {
        let _admission = self.db.admit()?;
        self.authorize(false, None)?;
        self.ephemeral.subscribe(&self.scope)
    }

    /// Discover this tenant's partitions in pages of up to 32.
    pub async fn tenant_partitions(&self, after: Option<String>) -> Result<Vec<(String, ShardId)>> {
        let _admission = self.db.admit()?;
        self.check_live()?;
        if self.grant.role != Role::TenantReader {
            return Err(Error::Forbidden);
        }
        if let Some(after) = &after {
            validate_name(after)?;
        }
        let tenant = self.scope.tenant.clone();
        self.db
            .catalog
            .call(move |catalog| catalog.partitions(&tenant, &after.unwrap_or_default()))
            .await
    }

    /// Read up to 8 explicitly selected partitions. Each has an independent cursor and order.
    pub async fn tenant_events(
        &self,
        partitions: Vec<PartitionOffset>,
        filter: EventFilter,
        tail: bool,
    ) -> Result<Vec<PartitionEvents>> {
        let _admission = self.db.admit()?;
        self.authorize(false, filter.collection.as_deref())?;
        if self.grant.role != Role::TenantReader {
            return Err(Error::Forbidden);
        }
        if !(1..=8).contains(&partitions.len()) {
            return Err(Error::Invalid("select 1 to 8 tenant partitions"));
        }
        validate_filter(&filter)?;
        let mut seen = BTreeSet::new();
        for offset in &partitions {
            validate_name(&offset.partition_id)?;
            if !seen.insert(&offset.partition_id) {
                return Err(Error::Invalid("duplicate partition"));
            }
        }
        let tenant = self.scope.tenant.clone();
        let ids = partitions
            .iter()
            .map(|offset| offset.partition_id.clone())
            .collect::<Vec<_>>();
        let shard_ids = self
            .db
            .catalog
            .call(move |catalog| {
                ids.iter()
                    .map(|id| catalog.partition_shard(&tenant, id))
                    .collect::<Result<Vec<_>>>()
            })
            .await?;
        #[cfg(feature = "native-storage")]
        let mut charges = Vec::with_capacity(partitions.len());
        let mut pages = Vec::with_capacity(partitions.len());
        for (offset, id) in partitions.into_iter().zip(shard_ids) {
            self.check_live()?;
            let shard = self.db.shards.get(&id).ok_or(Error::NotFound)?;
            let partition_id = offset.partition_id.clone();
            let scope = Scope {
                tenant: self.scope.tenant.clone(),
                partition: offset.partition_id.clone(),
            };
            let filter = filter.clone();
            let page = shard
                .lease(self.db.admit()?)
                .await?
                .reader()
                .call(move |reader| {
                    reader.replay(
                        &scope,
                        offset.after.as_ref(),
                        &filter,
                        8,
                        tail && offset.after.is_none(),
                    )
                })
                .await?;
            #[cfg(feature = "native-storage")]
            charges.push(page.charge);
            pages.push(PartitionEvents {
                partition_id,
                page: page.value,
            });
        }
        Ok(pages)
    }

    /// Read one document ID across up to eight explicitly selected tenant partitions.
    pub async fn tenant_documents(
        &self,
        partitions: Vec<String>,
        collection: String,
        id: String,
    ) -> Result<Vec<crate::PartitionDocument>> {
        let _admission = self.db.admit()?;
        self.authorize(false, Some(&collection))?;
        if self.grant.role != Role::TenantReader {
            return Err(Error::Forbidden);
        }
        if !(1..=8).contains(&partitions.len()) {
            return Err(Error::Invalid("select 1 to 8 tenant partitions"));
        }
        validate_name(&collection)?;
        validate_name(&id)?;
        let mut seen = BTreeSet::new();
        for partition in &partitions {
            validate_name(partition)?;
            if !seen.insert(partition) {
                return Err(Error::Invalid("duplicate partition"));
            }
        }
        let tenant = self.scope.tenant.clone();
        let routes = self
            .db
            .catalog
            .call(move |catalog| {
                partitions
                    .into_iter()
                    .map(|partition| {
                        let shard = catalog.partition_shard(&tenant, &partition)?;
                        Ok((partition, shard))
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .await?;
        #[cfg(feature = "native-storage")]
        let mut charges = Vec::with_capacity(routes.len());
        let mut output = Vec::with_capacity(routes.len());
        for (partition, shard) in routes {
            let slot = self.db.shards.get(&shard).ok_or(Error::NotFound)?;
            let lease = slot.lease(self.db.admit()?).await?;
            self.check_live()?;
            let scope = Scope {
                tenant: self.id().into(),
                partition: partition.clone(),
            };
            let (collection, id) = (collection.clone(), id.clone());
            let document = lease
                .reader()
                .call(move |reader| reader.get(&scope, &collection, &id))
                .await?;
            #[cfg(feature = "native-storage")]
            charges.push(document.charge);
            output.push(crate::PartitionDocument {
                partition_id: partition,
                document: document.value,
            });
        }
        Ok(output)
    }

    /// Search or update a tenant-scoped hybrid text/vector collection.
    pub async fn memory(&self, request: MemoryRequest) -> Result<MemoryResult> {
        validate_name(request.collection())?;
        self.authorize(!request.is_read(), Some(request.collection()))?;
        self.run_memory(request).await
    }

    /// Use the existing memory store with an authenticated private or explicitly
    /// shared collection. The physical name cannot enter via public memory requests.
    pub async fn agent_memory(
        &self,
        shared: bool,
        mut request: MemoryRequest,
    ) -> Result<MemoryResult> {
        validate_name(request.collection())?;
        self.authorize(!request.is_read(), Some(request.collection()))?;
        let mut hash = Sha256::new();
        hash.update(if shared {
            b"project".as_slice()
        } else {
            b"private".as_slice()
        });
        hash.update([0]);
        if !shared {
            hash.update(self.agent_identity_id().as_bytes());
            hash.update([0]);
        }
        hash.update(request.collection().as_bytes());
        request.set_collection(format!(
            "{}{}",
            crate::memory::AGENT_MEMORY_PREFIX,
            hex::encode(hash.finalize())
        ));
        #[cfg(feature = "native-storage")]
        if self.uses_native_storage() {
            return self.run_native_agent_memory(request).await;
        }
        self.run_memory(request).await
    }

    async fn run_memory(&self, request: MemoryRequest) -> Result<MemoryResult> {
        let read = request.is_read();
        request.validate_vectors()?;
        let size = encoded_size(&request)?;
        if size > 256 * 1024 {
            return Err(Error::Invalid("memory request exceeds 256 KiB"));
        }
        let size = size.max(request.retained_bytes());
        #[cfg(feature = "native-storage")]
        let charge = self.reserve_native_request(size.saturating_add(1024))?;
        let scope = self.scope.clone();
        let shard = self.lease().await?;
        let live = self.live.clone();
        let expiry = self.grant.expires_at;
        if read {
            let permit = self
                .db
                .search_permit(SearchWork::Memory, PermitWork::LegacyMemory)?;
            let reply = crate::worker::measure_permit_workers(
                permit.span(),
                shard.memory_reader.call(move |reader| {
                    #[cfg(feature = "native-storage")]
                    let _charge = charge;
                    let _permit = permit;
                    crate::credentials::check_live(&live, expiry)?;
                    reader.search_memory(&scope, request)
                }),
            )
            .await?;
            self.check_live()?;
            Ok(reply.take())
        } else {
            let size = u32::try_from(size + 1024).map_err(|_| Error::Overloaded)?;
            let disk = crate::disk_headroom::WriteGrowth::new(
                self.db.disk_headroom.as_ref(),
                self.shard_id,
                size as usize,
                1,
            );
            let bulk = shard
                .bulk_bytes
                .clone()
                .try_acquire_many_owned(size)
                .map_err(|_| shard.writer.reject_byte_budget())?;
            let total = shard
                .write_bytes
                .clone()
                .try_acquire_many_owned(size)
                .map_err(|_| shard.writer.reject_byte_budget())?;
            shard
                .writer
                .call(
                    scope.tenant.clone(),
                    WritePriority::Bulk,
                    total,
                    Some(bulk),
                    move |writer| {
                        #[cfg(feature = "native-storage")]
                        let _charge = charge;
                        crate::credentials::check_live(&live, expiry)?;
                        let _space = disk
                            .as_ref()
                            .map(crate::disk_headroom::WriteGrowth::reserve)
                            .transpose()?;
                        writer.write_memory(&scope, request)
                    },
                )
                .await
        }
    }

    /// Open or recover an active voice session in this authenticated partition.
    pub async fn open_voice_session(
        &self,
        id: String,
        conversation: String,
        ttl_seconds: u64,
    ) -> Result<VoiceSession> {
        self.authorize(true, Some("voice"))?;
        validate_name(&id)?;
        validate_name(&conversation)?;
        if !(1..=3600).contains(&ttl_seconds) {
            return Err(Error::Invalid(
                "voice session TTL must be 1 second to 1 hour",
            ));
        }
        self.voice_call(
            1024 + id.capacity() + conversation.capacity(),
            move |writer, scope| writer.voice_open(&scope, &id, &conversation, ttl_seconds),
        )
        .await
    }

    pub async fn voice_session(&self, id: String) -> Result<VoiceSession> {
        self.authorize(false, Some("voice"))?;
        validate_name(&id)?;
        self.voice_query(id.capacity(), move |reader, scope| {
            reader.voice_session(scope, &id)
        })
        .await
    }

    pub async fn voice_cancellation(&self, fence: SessionFence) -> Result<VoiceCancellation> {
        self.authorize(false, Some("voice"))?;
        validate_fence(&fence)?;
        let gate = self.db.voice.gate(&self.scope, &fence)?;
        let session = self
            .voice_session(fence.session_id.clone())
            .await
            .map_err(crate::voice::stale_if_missing)?;
        if session.fence != fence {
            return Err(Error::StaleFence);
        }
        Ok(gate.subscribe(session.expires_at))
    }

    /// Link provider work to the turn and its current ownership lease.
    pub async fn provider_cancellation(
        &self,
        fence: SessionFence,
        lease: &str,
    ) -> Result<VoiceCancellation> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&fence)?;
        let gate = self.db.voice.gate(&self.scope, &fence)?;
        let expiry = self.voice_frame_lease(fence, lease.into()).await?;
        Ok(gate.subscribe(expiry))
    }

    pub async fn subscribe_voice_frames(&self, fence: SessionFence) -> Result<VoiceFrameReceiver> {
        self.authorize(false, Some("voice"))?;
        validate_fence(&fence)?;
        let gate = self.db.voice.gate(&self.scope, &fence)?;
        let session = self
            .voice_session(fence.session_id.clone())
            .await
            .map_err(crate::voice::stale_if_missing)?;
        if session.fence != fence {
            return Err(Error::StaleFence);
        }
        Ok(gate.frames(session.expires_at))
    }

    pub async fn publish_voice_frame(&self, lease: String, frame: VoiceFrame) -> Result<()> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&frame.fence)?;
        frame.validate_size()?;
        let gate = self.db.voice.gate(&self.scope, &frame.fence)?;
        let expires_at = self.voice_frame_lease(frame.fence.clone(), lease).await?;
        gate.publish(frame, Some(expires_at))
    }

    async fn voice_frame_lease(&self, fence: SessionFence, lease: String) -> Result<u64> {
        self.voice_query(
            fence.retained_bytes() + lease.capacity(),
            move |reader, scope| {
                reader
                    .voice_lease(scope, &fence, Some(&lease))?
                    .ok_or(Error::VoiceLease)
            },
        )
        .await
    }

    /// Signal cancellation immediately, then record the turn transition on the shard.
    pub async fn interrupt_voice_turn(
        &self,
        fence: SessionFence,
        request_id: String,
    ) -> Result<SessionFence> {
        self.transition_voice_turn(fence, request_id, true, None, None)
            .await
    }

    /// Seal the acknowledged playback prefix in the same transaction that advances the epoch.
    pub async fn interrupt_voice_playback(
        &self,
        fence: SessionFence,
        request_id: String,
        played_ms: u32,
    ) -> Result<SessionFence> {
        self.transition_voice_turn(fence, request_id, true, None, Some(played_ms))
            .await
    }

    pub async fn advance_voice_turn(
        &self,
        fence: SessionFence,
        request_id: String,
    ) -> Result<SessionFence> {
        self.transition_voice_turn(fence, request_id, false, None, None)
            .await
    }

    pub async fn advance_owned_voice_turn(
        &self,
        fence: SessionFence,
        request_id: String,
        lease: String,
    ) -> Result<SessionFence> {
        self.transition_voice_turn(fence, request_id, false, Some(lease), None)
            .await
    }

    async fn transition_voice_turn(
        &self,
        fence: SessionFence,
        request_id: String,
        interrupted: bool,
        lease: Option<String>,
        played_ms: Option<u32>,
    ) -> Result<SessionFence> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&fence)?;
        validate_name(&request_id)?;
        let gate = self.db.voice.gate(&self.scope, &fence)?;
        if interrupted {
            let scope = self.scope.clone();
            let requested = fence.clone();
            let id = request_id.clone();
            if let Some(next) = self
                .lease()
                .await?
                .reader()
                .call(move |reader| {
                    reader.voice_check_transition(&scope, &requested, &id, played_ms)
                })
                .await?
            {
                gate.interrupt();
                return Ok(next);
            }
            gate.interrupt();
        }
        let bytes = 1024
            + fence.retained_bytes()
            + request_id.capacity()
            + lease.as_ref().map_or(0, String::capacity);
        self.voice_call(bytes, move |writer, scope| {
            let next = writer.voice_advance(
                &scope,
                &fence,
                &request_id,
                interrupted,
                lease.as_deref(),
                played_ms,
            )?;
            gate.interrupt();
            Ok(next)
        })
        .await
    }

    pub async fn commit_voice_turn(&self, fence: SessionFence, turn: VoiceTurn) -> Result<()> {
        self.finalize_voice_turn(fence, turn, None, None).await
    }

    pub async fn finalize_voice_turn(
        &self,
        fence: SessionFence,
        turn: VoiceTurn,
        lease: Option<String>,
        alignment: Option<Vec<AlignmentPoint>>,
    ) -> Result<()> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&fence)?;
        let bytes = turn.transcript.len().saturating_add(turn.generated.len());
        if bytes > 64 * 1024 {
            return Err(Error::Invalid("voice turn text exceeds 64 KiB"));
        }
        if let Some(alignment) = &alignment {
            if bytes > 32 * 1024 {
                return Err(Error::Invalid("aligned voice turn text exceeds 32 KiB"));
            }
            voice_runtime::validate_alignment(&turn.generated, alignment)?;
        }
        let bytes = turn.transcript.capacity()
            + turn.generated.capacity()
            + fence.retained_bytes()
            + lease.as_ref().map_or(0, String::capacity)
            + alignment
                .as_ref()
                .map_or(0, |points| points.capacity() * size_of::<AlignmentPoint>());
        let gate = self.db.voice.gate(&self.scope, &fence)?;
        self.voice_call(bytes + 1024, move |writer, scope| {
            writer.voice_commit(
                &scope,
                &fence,
                &turn,
                &gate,
                lease.as_deref(),
                alignment.as_deref(),
            )
        })
        .await?;
        self.shard.changes.send_replace(());
        Ok(())
    }

    pub async fn voice_action(&self, action: VoiceAction) -> Result<VoiceResult> {
        let read = action.is_read();
        self.authorize(!read, Some("voice"))?;
        validate_name(action.session_id())?;
        #[cfg(feature = "workflow-event-triggers")]
        if let VoiceAction::SessionLifecycle { fence, .. } = &action {
            validate_fence(fence)?;
        }
        let size = encoded_size(&action)?;
        if size > 32 * 1024 {
            return Err(Error::Invalid("voice action exceeds 32 KiB"));
        }
        let size = size.max(action.retained_bytes()?);
        if read {
            self.voice_query(size, move |reader, scope| reader.voice_read(scope, action))
                .await
                .map(crate::storage::ReadReply::take)
        } else {
            let coordinator = self.db.voice.clone();
            let result = self
                .voice_call(size + 1024, move |writer, scope| {
                    writer.voice_action(&scope, action, &coordinator)
                })
                .await?
                .take();
            #[cfg(feature = "workflow-event-triggers")]
            if matches!(result, VoiceResult::Lifecycle { changed: true }) {
                self.shard.changes.send_replace(());
            }
            Ok(result)
        }
    }

    pub async fn voice_turn(&self, fence: SessionFence) -> Result<Option<VoiceTurn>> {
        self.authorize(false, Some("voice"))?;
        validate_fence(&fence)?;
        self.voice_query(fence.retained_bytes(), move |reader, scope| {
            reader.voice_turn(scope, &fence)
        })
        .await
        .map(crate::storage::ReadReply::take)
    }

    #[cfg(feature = "native-storage")]
    fn reserve_native_request(
        &self,
        bytes: usize,
    ) -> Result<Option<relay_storage_native::MemoryReservation>> {
        self.db
            .native_budget
            .as_ref()
            .map(|budget| budget.reserve_class(MemoryClass::Request, bytes))
            .transpose()
            .map_err(|_| Error::Overloaded)
    }

    async fn voice_query<T: Send + 'static>(
        &self,
        _bytes: usize,
        call: impl FnOnce(&dyn ShardReader, &Scope) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        #[cfg(feature = "native-storage")]
        let charge = self.reserve_native_request(_bytes.saturating_add(1024))?;
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| {
                Ok(crate::storage::ReadReply {
                    value: call(reader.as_ref(), &scope)?,
                    #[cfg(feature = "native-storage")]
                    charge,
                })
            })
            .await
            .map(crate::storage::ReadReply::take)
    }

    async fn voice_call<T: Send + 'static>(
        &self,
        bytes: usize,
        call: impl FnOnce(&mut dyn ShardWriter, Scope) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        #[cfg(feature = "native-storage")]
        let charge = self.reserve_native_request(bytes)?;
        let size = u32::try_from(bytes).map_err(|_| Error::Overloaded)?;
        let shard = self.lease().await?;
        let permit = shard
            .voice_bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| shard.writer.reject_byte_budget())?;
        let scope = self.scope.clone();
        let disk = crate::disk_headroom::WriteGrowth::new(
            self.db.disk_headroom.as_ref(),
            self.shard_id,
            bytes,
            1,
        );
        shard
            .writer
            .call(
                scope.tenant.clone(),
                WritePriority::Voice,
                permit,
                None,
                move |writer| {
                    let _space = disk
                        .as_ref()
                        .map(crate::disk_headroom::WriteGrowth::reserve)
                        .transpose()?;
                    Ok(crate::storage::ReadReply {
                        value: call(writer, scope)?,
                        #[cfg(feature = "native-storage")]
                        charge,
                    })
                },
            )
            .await
            .map(crate::storage::ReadReply::take)
    }

    pub async fn event_head(&self) -> Result<StreamCursor> {
        self.check_live()?;
        let scope = self.scope.clone();
        let cursor = self
            .lease()
            .await?
            .reader()
            .call(move |reader| {
                Ok(reader
                    .replay(&scope, None, &EventFilter::default(), 1, true)?
                    .value
                    .cursor)
            })
            .await?;
        self.check_live()?;
        Ok(cursor)
    }

    /// Page through committed events for this partition and filter.
    pub async fn read_events(
        &self,
        after: Option<StreamCursor>,
        filter: EventFilter,
        limit: u32,
    ) -> Result<EventPage> {
        self.authorize(false, filter.collection.as_deref())?;
        validate_limit(limit)?;
        validate_filter(&filter)?;
        let scope = self.scope.clone();
        let page = self
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.replay(&scope, after.as_ref(), &filter, limit, false))
            .await?;
        self.check_live()?;
        Ok(page.take())
    }

    /// Wait for a committed matching event or a one-second verification poll.
    pub async fn wait_events(
        &self,
        after: StreamCursor,
        filter: EventFilter,
        limit: u32,
    ) -> Result<EventPage> {
        let mut changes = self.shard.changes.subscribe();
        let mut page = self.read_events(Some(after), filter.clone(), limit).await?;
        if page.events.is_empty() {
            let _ = tokio::time::timeout(Duration::from_secs(1), changes.changed()).await;
            page = self.read_events(Some(page.cursor), filter, limit).await?;
        }
        Ok(page)
    }

    /// Apply a nonempty set of mutations atomically in this partition.
    pub async fn transact(&self, mutations: Vec<Mutation>) -> Result<()> {
        self.transact_with_priority(mutations, None, WritePriority::Realtime)
            .await
            .map(|_| ())
    }

    /// Commit a batch and its success receipt atomically with a partition-scoped key.
    pub async fn transact_idempotent(
        &self,
        key: String,
        mutations: Vec<Mutation>,
    ) -> Result<CommitReceipt> {
        self.transact_with_priority(mutations, Some(key), WritePriority::Realtime)
            .await
    }

    pub async fn transact_with_priority(
        &self,
        mutations: Vec<Mutation>,
        key: Option<String>,
        priority: WritePriority,
    ) -> Result<CommitReceipt> {
        self.transact_checked(mutations, key, priority, false, None)
            .await
    }

    fn fingerprint(&self, mutations: &[Mutation]) -> Result<[u8; 32]> {
        use crate::transaction_fingerprint;
        #[cfg(feature = "benchmark-fingerprint")]
        {
            let timing = crate::RequestReadTiming::current();
            let start = timing.as_ref().map(|_| std::time::Instant::now());
            let digest = if self.db.benchmark_reference_fingerprint {
                transaction_fingerprint::reference_fingerprint(mutations)
            } else {
                transaction_fingerprint::fingerprint(mutations)
            };
            if let (Some(timing), Some(start)) = (timing, start) {
                timing.record_fingerprint(start.elapsed());
            }
            digest
        }
        #[cfg(not(feature = "benchmark-fingerprint"))]
        transaction_fingerprint::fingerprint(mutations)
    }

    async fn transact_checked(
        &self,
        mutations: Vec<Mutation>,
        key: Option<String>,
        priority: WritePriority,
        model_namespaces: bool,
        source: Option<CommitSource>,
    ) -> Result<CommitReceipt> {
        let public_collection = |name: &str| -> Result<()> {
            let name = if model_namespaces {
                persistent_memory::public_collection(name).unwrap_or(name)
            } else {
                name
            };
            #[cfg(feature = "optimizer-statistics")]
            let name = if model_namespaces {
                name.strip_prefix(document_query::optimizer_stats::NAMESPACE)
                    .unwrap_or(name)
            } else {
                name
            };
            #[cfg(feature = "materialized-queries")]
            let name = if model_namespaces {
                name.strip_prefix(crate::events::MATERIALIZED_QUERY_NAMESPACE)
                    .unwrap_or(name)
            } else {
                name
            };
            #[cfg(feature = "durable-jobs")]
            let name = if model_namespaces {
                durable_jobs::public_collection(name).unwrap_or(name)
            } else {
                name
            };
            #[cfg(feature = "native-multimodel")]
            let name = if model_namespaces {
                crate::native_adapter::models::public_collection(name)
            } else {
                name
            };
            self.authorize(true, Some(name))?;
            validate_name(name)
        };
        if priority == WritePriority::Voice {
            return Err(Error::Invalid(
                "document transactions cannot use voice priority",
            ));
        }
        self.check_live()?;
        if self.grant.role != Role::Writer {
            return Err(Error::Forbidden);
        }
        if let Some(key) = &key {
            validate_name(key)?;
            if !model_namespaces {
                reject_managed_receipt(key)?;
            }
        }
        if mutations.is_empty() || mutations.len() > 32 {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }

        let retained = crate::native_resources::retained_transaction(&mutations, key.as_ref())?
            + match &source {
                Some(CommitSource::Documents(fence)) => fence.retained_bytes(),
                _ => 0,
            };
        let mut total_body_bytes = 0;
        for mutation in &mutations {
            if let Mutation::CompareAndSwap {
                expected_version, ..
            } = mutation
                && *expected_version <= 0
            {
                return Err(Error::Invalid(
                    "version must be a positive 64-bit signed integer",
                ));
            }
            match mutation {
                Mutation::Insert {
                    collection,
                    document,
                }
                | Mutation::Update {
                    collection,
                    document,
                }
                | Mutation::Upsert {
                    collection,
                    document,
                }
                | Mutation::CompareAndSwap {
                    collection,
                    document,
                    ..
                } => {
                    public_collection(collection)?;
                    validate_name(&document.id)?;
                    if !document.body.is_object() {
                        return Err(Error::Invalid("document body must be a JSON object"));
                    }
                    let bytes = encoded_size(&document.body)?;
                    if bytes > MAX_DOCUMENT_BYTES {
                        return Err(Error::Invalid("document exceeds 32 KiB"));
                    }
                    total_body_bytes += bytes;
                }
                Mutation::Delete { collection, id } => {
                    public_collection(collection)?;
                    validate_name(id)?;
                }
            }
        }
        if total_body_bytes > 128 * 1024 {
            return Err(Error::Invalid("transaction document bodies exceed 128 KiB"));
        }
        let payload_bytes = total_body_bytes + mutations.len() * 64 + 1024;
        let disk = crate::disk_headroom::WriteGrowth::new(
            self.db.disk_headroom.as_ref(),
            self.shard_id,
            payload_bytes,
            mutations.len(),
        );
        #[cfg(feature = "native-storage")]
        let [request_bytes, fingerprint_bytes] =
            crate::native_resources::transaction_charges(retained, payload_bytes, key.is_some());
        #[cfg(feature = "native-storage")]
        let payload_charge = self.reserve_native_request(
            request_bytes
                + if matches!(source, Some(CommitSource::Documents(_))) {
                    8 * MAX_DOCUMENT_BYTES
                } else {
                    0
                },
        )?;
        let idempotency = if let Some(key) = key {
            #[cfg(feature = "native-storage")]
            let _fingerprint = self
                .db
                .native_budget
                .as_ref()
                .map(|budget| budget.reserve_class(MemoryClass::Idempotency, fingerprint_bytes))
                .transpose()
                .map_err(|_| Error::Overloaded)?;
            Some(Idempotency {
                key,
                fingerprint: self.fingerprint(&mutations)?,
            })
        } else {
            None
        };
        let shard = self.lease().await?;
        let size = u32::try_from(payload_bytes.max(retained)).map_err(|_| Error::Overloaded)?;
        let bulk_bytes = if priority == WritePriority::Bulk {
            Some(
                shard
                    .bulk_bytes
                    .clone()
                    .try_acquire_many_owned(size)
                    .map_err(|_| shard.writer.reject_byte_budget())?,
            )
        } else {
            None
        };
        let bytes = shard
            .write_bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| shard.writer.reject_byte_budget())?;
        let scope = self.scope.clone();
        let changes = self.shard.changes.clone();
        let publishes_events = !crate::events::silent_batch(&mutations);
        #[cfg(feature = "native-multimodel")]
        if let Some(CommitSource::Voice(fence)) = source {
            let gate = self.db.voice.gate(&scope, &fence)?;
            let owner = scope.tenant.clone();
            let live = self.live.clone();
            let expires_at = self.grant.expires_at;
            let receipt = shard
                .writer
                .call(owner, priority, bytes, bulk_bytes, move |writer| {
                    let _charge = payload_charge;
                    crate::credentials::check_live(&live, expires_at)?;
                    writer.check_finalized_turn(&scope, &fence)?;
                    let _permit = gate.begin_commit()?;
                    writer.transact_with_space(
                        &scope,
                        &mutations,
                        idempotency.as_ref(),
                        disk.as_ref(),
                    )
                })
                .await?;
            changes.send_replace(());
            return Ok(receipt);
        }
        if let Some(CommitSource::Documents(fence)) = source {
            let owner = scope.tenant.clone();
            let live = self.live.clone();
            let expires_at = self.grant.expires_at;
            let receipt = shard
                .writer
                .call(owner, priority, bytes, bulk_bytes, move |writer| {
                    #[cfg(feature = "native-storage")]
                    let _charge = payload_charge;
                    crate::credentials::check_live(&live, expires_at)?;
                    writer.transact_with_fence(
                        &scope,
                        &mutations,
                        idempotency.as_ref(),
                        disk.as_ref(),
                        Some(&fence),
                    )
                })
                .await?;
            if publishes_events {
                changes.send_replace(());
            }
            return Ok(receipt);
        }
        #[cfg(feature = "native-storage")]
        let encoded = if self.db.native_early_document_encoding && !model_namespaces {
            crate::native_adapter::EncodedDocuments::try_prepare(
                &mutations,
                payload_bytes,
                self.db.native_budget.as_ref(),
            )
            .map(Box::new)
        } else {
            None
        };
        let receipt = shard
            .writer
            .transact(
                priority,
                bytes,
                bulk_bytes,
                model_namespaces.then(|| (self.live.clone(), self.grant.expires_at)),
                crate::storage::GroupEntry {
                    scope,
                    mutations,
                    idempotency,
                    disk: disk.map(Box::new),
                    #[cfg(feature = "native-storage")]
                    priority,
                    #[cfg(feature = "native-storage")]
                    admitted_bytes: payload_bytes,
                    #[cfg(feature = "native-storage")]
                    _payload_charge: payload_charge,
                    #[cfg(feature = "native-storage")]
                    encoded,
                    result: None,
                },
            )
            .await?;
        if publishes_events {
            changes.send_replace(());
        }
        Ok(receipt)
    }
}

/// Count serialized bytes without allocating a second copy of an oversized request.
pub(crate) fn encoded_size(value: &impl serde::Serialize) -> Result<usize> {
    #[derive(Default)]
    struct Size(usize);
    impl std::io::Write for Size {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut size = Size::default();
    serde_json::to_writer(&mut size, value)?;
    Ok(size.0)
}

fn create_data_dir(root: &Path) -> Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(root)?;
    Ok(())
}

#[cfg(feature = "native-storage")]
pub(crate) fn native_shard_path(root: &Path, id: ShardId) -> PathBuf {
    shard_path(root, id).with_file_name("data.native")
}

pub(crate) const NATIVE_LAYOUT: &[u8] = b"relay-native-catalog-v1\n";

pub(crate) fn catalog_exists(root: &Path) -> Result<bool> {
    let native = root
        .join(crate::catalog::CATALOG_NATIVE_FILE)
        .try_exists()?;
    let sqlite = root.join("catalog.db").try_exists()?;
    Ok(native || sqlite)
}

fn validate_storage_layout(root: &Path, native: bool) -> Result<()> {
    let marker = root.join("native-layout");
    if marker.try_exists()? {
        if !native || fs::read(marker)? != NATIVE_LAYOUT {
            return Err(Error::Layout(
                "data root requires experimental native storage".into(),
            ));
        }
    } else if native {
        if catalog_exists(root)? || root.join("shards").try_exists()? {
            return Err(Error::Layout(
                "native storage requires a fresh or native data root".into(),
            ));
        }
        use std::io::Write;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(marker)?;
        file.write_all(NATIVE_LAYOUT)?;
        file.sync_all()?;
        #[cfg(unix)]
        File::open(root)?.sync_all()?;
    }
    Ok(())
}

pub(crate) fn lock_data_dir(root: &Path) -> Result<File> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(root.join("runtime.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|error| {
        if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
            Error::DataDirInUse
        } else {
            Error::Io(error)
        }
    })?;

    Ok(lock)
}

#[cfg(all(test, feature = "native-shared-wal", unix))]
mod shared_backup_tests {
    use super::{Arc, Database, Duration, Options, WritePriority};
    use crate::{NativeDurability, native_adapter::map_native};
    use relay_storage_native::{CommitOptions, PreparedTransaction, Priority, WriteBatch};
    use tokio::sync::oneshot;

    #[tokio::test]
    async fn backup_waits_for_an_admitted_shared_commit_before_taking_its_snapshot() {
        const KEY: &[u8] = b"backup-test-key";
        const VALUE: &[u8] = b"complete transaction";
        const WAIT: Duration = Duration::from_secs(4);

        let temp = tempfile::tempdir().unwrap();
        let global = |dir| {
            let mut options = Options::new(dir);
            options.native_storage = true;
            options.native_durability = NativeDurability::Global;
            options.initial_shards = 2;
            options
        };
        let live = Arc::new(
            Database::open(global(temp.path().join("live")))
                .await
                .unwrap(),
        );
        let (_, key) = live.provision_tenant("backup".into()).await.unwrap();
        let before = live.native_durability_stats()[0].stats.logical_transactions;
        let (notify, started) = oneshot::channel();
        let (release, resume) = std::sync::mpsc::channel();
        let writer = {
            let live = live.clone();
            let key = key.clone();
            tokio::spawn(async move {
                let tenant = live.authenticate(&key).await.unwrap();
                let lease = tenant.lease().await.unwrap();
                let bytes = lease
                    .write_bytes
                    .clone()
                    .try_acquire_many_owned(1024)
                    .unwrap();
                let tenant = tenant.id().to_owned();
                let transaction = PreparedTransaction::new(
                    CommitOptions::new(Priority::Realtime, tenant.clone()),
                    2048,
                    move |_| {
                        notify
                            .send(())
                            .map_err(|()| relay_storage_native::Error::Closed)?;
                        resume
                            .recv_timeout(2 * WAIT)
                            .map_err(|_| relay_storage_native::Error::Closed)?;
                        let mut batch = WriteBatch::new();
                        batch.put(KEY, VALUE);
                        Ok(Some(batch))
                    },
                );
                lease
                    .writer
                    .call(
                        tenant,
                        WritePriority::Realtime,
                        bytes,
                        None,
                        move |storage| {
                            let result = storage
                                .native()?
                                .engine()
                                .commit_prepared_group(vec![transaction]);
                            let outcome = result.into_iter().next().unwrap().map_err(map_native)?;
                            assert!(outcome.is_some());
                            Ok(())
                        },
                    )
                    .await
            })
        };
        tokio::time::timeout(WAIT, started).await.unwrap().unwrap();

        let archive = temp.path().join("archive");
        let backup = {
            let live = live.clone();
            let archive = archive.clone();
            tokio::spawn(async move { live.backup_coordinated(archive).await })
        };
        // A writer queued on the fair gate closes new admissions while the
        // prepared transaction keeps its original authenticated lease.
        let gate_wait = tokio::time::timeout(WAIT, async {
            while live.admit().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let blocked = !writer.is_finished() && !backup.is_finished() && !archive.exists();
        release.send(()).unwrap();
        gate_wait.expect("backup did not request exclusive admission");
        assert!(blocked, "backup overtook a prepared shared commit");
        tokio::time::timeout(WAIT, writer)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(WAIT, backup)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(
            live.native_durability_stats()[0].stats.logical_transactions,
            before + 1
        );
        Arc::into_inner(live).unwrap().close().await.unwrap();

        let destination = temp.path().join("restore");
        Database::restore_backup(archive, destination.clone())
            .await
            .unwrap();
        let restored = Database::open(global(destination)).await.unwrap();
        let tenant = restored.authenticate(&key).await.unwrap();
        let lease = tenant.lease().await.unwrap();
        let stored = lease
            .reader()
            .call(|reader| reader.native()?.engine().get(KEY).map_err(map_native))
            .await
            .unwrap();
        assert_eq!(stored.as_deref(), Some(VALUE));
        drop(lease);
        restored.close().await.unwrap();
    }
}

fn validate_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 128 || name.contains('\0') {
        return Err(Error::Invalid(
            "identifiers must be 1–128 bytes without NUL",
        ));
    }
    Ok(())
}

fn validate_fence(fence: &SessionFence) -> Result<()> {
    validate_name(&fence.session_id)?;
    if fence.turn_epoch < 0
        || fence.generation.len() != 32
        || !fence
            .generation
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(Error::Invalid("invalid voice session fence"));
    }
    Ok(())
}

fn validate_filter(filter: &EventFilter) -> Result<()> {
    for value in [
        &filter.collection,
        &filter.record_id,
        &filter.conversation_id,
        &filter.topic,
    ]
    .into_iter()
    .flatten()
    {
        validate_name(value)?;
    }
    Ok(())
}

fn validate_limit(limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE_ROWS).contains(&limit) {
        return Err(Error::Invalid("page limit must be 1–100"));
    }
    Ok(())
}

#[cfg(all(test, feature = "native-multimodel"))]
#[path = "graph_queued_tests.rs"]
mod graph_queued_tests;
