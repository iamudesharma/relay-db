use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::{self, File, OpenOptions},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use sha2::{Digest, Sha256};
use tokio::sync::{OwnedRwLockReadGuard, RwLock, Semaphore, watch};

use crate::{
    AlignmentPoint, CommitReceipt, DEFAULT_PARTITION, Document, EphemeralSubscription,
    EphemeralValue, Error, EventFilter, EventPage, IssuedCredential, MemoryRequest, MemoryResult,
    Mutation, PartitionEvents, PartitionOffset, Result, Role, SessionFence, ShardId, SqlRows,
    SqlValue, StreamCursor, VersionedDocument, VoiceAction, VoiceCancellation, VoiceFrame,
    VoiceFrameReceiver, VoiceResult, VoiceSession, VoiceTurn, WritePriority, WriteQueueMetrics,
    backup,
    catalog::{Catalog, Route, shard_path},
    credentials::{Grant, unix_seconds},
    ephemeral::Ephemeral,
    events::ChangeRing,
    lifecycle::{Lease, Slot},
    sqlite::{self, SqliteReader, SqliteWriter},
    storage::{Idempotency, MAX_DOCUMENT_BYTES, MAX_PAGE_ROWS, Scope, ShardReader, ShardWriter},
    voice::SessionCoordinator,
    voice_runtime,
    worker::Worker,
    write_worker::WriteWorker,
};

type ActiveGrants = Arc<Mutex<HashMap<String, Weak<AtomicBool>>>>;
type RouteCache = Arc<Mutex<HashMap<[u8; 32], (Route, Arc<AtomicBool>)>>>;

const MAX_SHARDS: u32 = 64;
const QUEUED_WRITE_BYTES: usize = 16 * 1024 * 1024;
/// Bytes reserved for voice transitions so document load cannot exhaust their
/// admission budget.
const QUEUED_VOICE_BYTES: usize = 4 * 1024 * 1024;
const ROUTE_CACHE_ENTRIES: usize = 4096;

#[derive(Clone, Debug)]
pub struct Options {
    pub data_dir: PathBuf,
    pub initial_shards: u32,
    pub readers_per_shard: usize,
    pub queue_capacity: usize,
    /// Opt in to experimental native document shards in a dedicated data root.
    pub native_storage: bool,
}

impl Options {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            initial_shards: 1,
            readers_per_shard: 2,
            queue_capacity: 16,
            native_storage: false,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.native_storage && !cfg!(feature = "native-storage") {
            return Err(Error::Invalid("native storage was not compiled in"));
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
}

pub(crate) struct Shard {
    writer: WriteWorker,
    write_bytes: Arc<Semaphore>,
    bulk_bytes: Arc<Semaphore>,
    voice_bytes: Arc<Semaphore>,
    memory_reader: Worker<Box<dyn ShardReader>>,
    readers: Vec<Worker<Box<dyn ShardReader>>>,
    next_reader: AtomicUsize,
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
    ) -> Result<Self> {
        let path = shard_path(&options.data_dir, id);
        let ring = Arc::new(ChangeRing::default());
        #[cfg(feature = "native-storage")]
        let native = if options.native_storage {
            Some(crate::NativeShard::open(
                &native_shard_path(&options.data_dir, id),
                id,
            )?)
        } else {
            None
        };
        let sqlite_writer = || -> Result<Box<dyn ShardWriter>> {
            Ok(Box::new(SqliteWriter::open(
                &path,
                id,
                false,
                ring.clone(),
                false,
            )?))
        };
        #[cfg(feature = "native-storage")]
        let storage: Box<dyn ShardWriter> = match &native {
            Some(shard) => Box::new(shard.clone()),
            None => sqlite_writer()?,
        };
        #[cfg(not(feature = "native-storage"))]
        let storage = sqlite_writer()?;
        let open_reader = || -> Result<Box<dyn ShardReader>> {
            #[cfg(feature = "native-storage")]
            if let Some(shard) = &native {
                return Ok(Box::new(shard.clone()));
            }
            Ok(Box::new(SqliteReader::open(&path, ring.clone())?))
        };
        let writer = WriteWorker::start(
            format!("relaydb-{id}-writer"),
            storage,
            options.queue_capacity,
        )?;
        let memory_reader = Worker::start(format!("relaydb-{id}-memory"), open_reader()?, 1)?;
        let readers = (0..options.readers_per_shard)
            .map(|index| Worker::start(format!("relaydb-{id}-reader-{index}"), open_reader()?, 2))
            .collect::<Result<_>>()?;
        Ok(Self {
            writer,
            write_bytes,
            bulk_bytes,
            voice_bytes,
            readers,
            memory_reader,
            next_reader: AtomicUsize::new(0),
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
        let start = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        (0..self.readers.len())
            .map(|offset| &self.readers[(start + offset) % self.readers.len()])
            .max_by_key(|worker| worker.capacity())
            .expect("shard has at least one reader")
    }
}

/// Trusted local owner. Share authenticated sessions with application code.
pub struct Database {
    catalog: Arc<Worker<Catalog>>,
    shards: BTreeMap<ShardId, Arc<Slot>>,
    root: PathBuf,
    ephemeral: Ephemeral,
    voice: Arc<SessionCoordinator>,
    active_grants: ActiveGrants,
    route_cache: RouteCache,
    memory_searches: Arc<Semaphore>,
    revoked: watch::Sender<()>,
    // Released after the workers have closed their SQLite connections.
    _lock: Arc<File>,
    gate: Arc<RwLock<()>>,
    idle_unload: Option<Duration>,
    native_storage: bool,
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
        sqlite::verify_capabilities()?;
        let root = options.data_dir.canonicalize()?;
        validate_storage_layout(&root, options.native_storage)?;

        let mut catalog = Catalog::open(&options.data_dir)?;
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
        for id in 1..=options.initial_shards.max(existing.len() as u32) {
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
                crate::NativeShard::open(&path, id)?;
            }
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
            );
            if create {
                catalog.publish_shard(id)?;
            }
            shards.insert(id, shard);
        }
        if !options.native_storage {
            crate::rebalance::recover(&root, &mut catalog)?;
        }
        let catalog = Worker::start("relaydb-catalog".into(), catalog, options.queue_capacity)?;
        Ok(Self {
            catalog: Arc::new(catalog),
            shards,
            root,
            ephemeral: Ephemeral::default(),
            voice: Arc::default(),
            active_grants: Arc::default(),
            route_cache: Arc::default(),
            memory_searches: Arc::new(Semaphore::new(2)),
            revoked: watch::channel(()).0,
            _lock: lock,
            gate: Arc::default(),
            idle_unload,
            native_storage: options.native_storage,
        })
    }

    pub fn shard_ids(&self) -> impl ExactSizeIterator<Item = ShardId> + '_ {
        self.shards.keys().copied()
    }

    /// Obtain queue metrics across shards as the trusted runtime owner.
    pub fn write_queue_metrics(&self) -> Vec<(ShardId, WriteQueueMetrics)> {
        self.shards
            .iter()
            .map(|(id, shard)| (*id, shard.metrics()))
            .collect()
    }

    fn admit(&self) -> Result<OwnedRwLockReadGuard<()>> {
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
            .call(move |catalog| catalog.set_weight(shard, weight))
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
        self.maintenance(move |root, _| {
            let mut catalog = Catalog::open(root)?;
            if catalog.partition_shard(&tenant, &partition)? == target {
                return Ok(());
            }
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
            let result = crate::rebalance::relocate(root, &mut catalog, scope.clone(), target);
            if catalog.partition_shard(&scope.tenant, &scope.partition)? == target {
                voice.interrupt_scope(&scope.tenant, Some(&scope.partition));
            }
            result
        })
        .await
    }

    /// Delete a tenant's live data across all of its partitions. Running purges resume at startup.
    pub async fn purge_tenant(&self, tenant: String) -> Result<()> {
        self.require_sqlite_maintenance()?;
        validate_name(&tenant)?;
        let grants = self.active_grants.clone();
        let revoked = self.revoked.clone();
        let ephemeral = self.ephemeral.clone();
        let voice = self.voice.clone();
        let routes = self.route_cache.clone();
        self.maintenance(move |root, _| {
            let mut catalog = Catalog::open(root)?;
            crate::rebalance::recover(root, &mut catalog)?;
            let ids = catalog.credential_ids(&tenant, None)?;
            catalog.begin_purge(&tenant)?;
            {
                let mut grants = grants.lock().expect("active grants mutex poisoned");
                for id in ids {
                    if let Some(live) = grants.remove(&id).and_then(|grant| grant.upgrade()) {
                        live.store(false, Ordering::Release);
                    }
                }
            }
            routes.lock().expect("route cache mutex poisoned").clear();
            revoked.send_replace(());
            ephemeral.clear_tenant(&tenant);
            voice.interrupt_scope(&tenant, None);
            crate::rebalance::recover(root, &mut catalog)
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
        self.require_sqlite_maintenance()?;
        validate_name(&tenant)?;
        validate_name(&partition)?;
        if !(1..=4096).contains(&count) {
            return Err(Error::Invalid("retained events must be 1 to 4096"));
        }
        self.maintenance(move |root, _| {
            let catalog = Catalog::open(root)?;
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

    /// Create a tenant and return its assigned shard and one-time API key.
    pub async fn provision_tenant(&self, tenant: String) -> Result<(ShardId, String)> {
        let _admission = self.admit()?;
        validate_name(&tenant)?;
        self.catalog
            .call(move |catalog| catalog.provision(&tenant))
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
        self.catalog
            .call(move |catalog| catalog.provision_partition(&tenant, &partition, &user))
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
        self.catalog
            .call(move |catalog| {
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
            .call(move |catalog| {
                catalog.revoke(&id)?;
                if let Some(live) = grants
                    .lock()
                    .expect("active grants mutex poisoned")
                    .remove(&id)
                    .and_then(|grant| grant.upgrade())
                {
                    live.store(false, Ordering::Release);
                }
                routes.lock().expect("route cache mutex poisoned").clear();
                revoked.send_replace(());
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
        operation: impl FnOnce(&Path, &[ShardId]) -> Result<T> + Send + 'static,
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
            tokio::task::spawn_blocking(move || {
                let _hold = (catalog, guard, directory_lock);
                operation(&root, &ids)
            })
            .await
            .map_err(|_| Error::WorkerStopped)?
        })
        .await
        .map_err(|_| Error::WorkerStopped)?
    }

    /// Quiesce the live runtime while taking and verifying a cross-shard snapshot.
    pub async fn backup_coordinated(&self, destination: PathBuf) -> Result<()> {
        self.require_sqlite_maintenance()?;
        self.maintenance(move |root, ids| {
            let mut catalog = Catalog::open(root)?;
            crate::rebalance::recover(root, &mut catalog)?;
            catalog.record_admin("backup_requested", "", "", "")?;
            backup::snapshot(root, &destination, ids)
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
        self.maintenance(move |root, ids| crate::maintenance::checkpoint(root, ids, mode))
            .await
    }

    /// Apply a compatible schema migration to all current shards without restarting the runtime.
    pub async fn migrate_online(&self, migration: crate::OnlineMigration) -> Result<Vec<ShardId>> {
        self.require_sqlite_maintenance()?;
        self.maintenance(move |root, ids| {
            let applied = crate::maintenance::migrate(root, ids, migration)?;
            if !applied.is_empty() {
                Catalog::open(root)?.record_admin("online_migration", "", migration.id(), "")?;
            }
            Ok(applied)
        })
        .await
    }

    /// Verify the catalog and each shard while application requests are quiesced.
    pub async fn doctor(&self) -> Result<()> {
        self.require_sqlite_maintenance()?;
        self.maintenance(crate::maintenance::doctor).await
    }

    /// Verify a backup and restore it into a new directory.
    pub async fn restore_backup(source: PathBuf, destination: PathBuf) -> Result<()> {
        tokio::task::spawn_blocking(move || backup::restore(&source, &destination))
            .await
            .map_err(|_| Error::WorkerStopped)?
    }

    /// Drain queued work and release the data directory off the async executor.
    pub async fn close(self) -> Result<()> {
        let drained = self.maintenance(|_, _| Ok(())).await;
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

    pub fn credential_id(&self) -> &str {
        &self.grant.id
    }

    pub fn credential_expires_at(&self) -> Option<u64> {
        self.grant.expires_at
    }

    pub fn check_live(&self) -> Result<()> {
        if !self.live.load(Ordering::Acquire)
            || self
                .grant
                .expires_at
                .is_some_and(|expiry| unix_seconds().is_ok_and(|now| now >= expiry))
        {
            return Err(Error::Unauthorized);
        }
        Ok(())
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
            .call(move |catalog| {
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
            .call(move |catalog| {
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
            pages.push(PartitionEvents { partition_id, page });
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
            output.push(crate::PartitionDocument {
                partition_id: partition,
                document,
            });
        }
        Ok(output)
    }

    /// Search or update a tenant-scoped hybrid text/vector collection.
    pub async fn memory(&self, request: MemoryRequest) -> Result<MemoryResult> {
        let read = request.is_read();
        self.authorize(!read, Some(request.collection()))?;
        request.validate_vectors()?;
        let encoded = serde_json::to_vec(&request)?;
        if encoded.len() > 256 * 1024 {
            return Err(Error::Invalid("memory request exceeds 256 KiB"));
        }
        let size = encoded.capacity();
        let scope = self.scope.clone();
        let shard = self.lease().await?;
        if read {
            let permit = self
                .db
                .memory_searches
                .clone()
                .try_acquire_owned()
                .map_err(|_| Error::Overloaded)?;
            shard
                .memory_reader
                .call(move |reader| {
                    let _permit = permit;
                    reader.search_memory(&scope, request)
                })
                .await
        } else {
            let size = u32::try_from(size + 1024).map_err(|_| Error::Overloaded)?;
            let bulk = shard
                .bulk_bytes
                .clone()
                .try_acquire_many_owned(size)
                .map_err(|_| Error::Overloaded)?;
            let total = shard
                .write_bytes
                .clone()
                .try_acquire_many_owned(size)
                .map_err(|_| Error::Overloaded)?;
            shard
                .writer
                .call(
                    scope.tenant.clone(),
                    WritePriority::Bulk,
                    total,
                    Some(bulk),
                    move |writer| writer.write_memory(&scope, request),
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
        self.voice_call(1024, move |writer, scope| {
            writer.voice_open(&scope, &id, &conversation, ttl_seconds)
        })
        .await
    }

    pub async fn voice_session(&self, id: String) -> Result<VoiceSession> {
        self.authorize(false, Some("voice"))?;
        validate_name(&id)?;
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| reader.voice_session(&scope, &id))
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
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| {
                reader
                    .voice_lease(&scope, &fence, Some(&lease))?
                    .ok_or(Error::VoiceLease)
            })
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
        self.voice_call(1024, move |writer, scope| {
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
        let bytes = bytes
            + alignment
                .as_ref()
                .map_or(0, |points| points.len() * size_of::<AlignmentPoint>());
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
        .await
    }

    pub async fn voice_action(&self, action: VoiceAction) -> Result<VoiceResult> {
        let read = action.is_read();
        self.authorize(!read, Some("voice"))?;
        validate_name(action.session_id())?;
        let encoded = serde_json::to_vec(&action)?;
        if encoded.len() > 32 * 1024 {
            return Err(Error::Invalid("voice action exceeds 32 KiB"));
        }
        let size = encoded.capacity();
        if read {
            let scope = self.scope.clone();
            self.lease()
                .await?
                .reader()
                .call(move |reader| reader.voice_read(&scope, action))
                .await
        } else {
            let coordinator = self.db.voice.clone();
            self.voice_call(size + 1024, move |writer, scope| {
                writer.voice_action(&scope, action, &coordinator)
            })
            .await
        }
    }

    pub async fn voice_turn(&self, fence: SessionFence) -> Result<Option<VoiceTurn>> {
        self.authorize(false, Some("voice"))?;
        validate_fence(&fence)?;
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| reader.voice_turn(&scope, &fence))
            .await
    }

    async fn voice_call<T: Send + 'static>(
        &self,
        bytes: usize,
        call: impl FnOnce(&mut dyn ShardWriter, Scope) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let shard = self.lease().await?;
        let permit = shard
            .voice_bytes
            .clone()
            .try_acquire_many_owned(bytes as u32)
            .map_err(|_| {
                shard.writer.record_rejection();
                Error::Overloaded
            })?;
        let scope = self.scope.clone();
        shard
            .writer
            .call(
                scope.tenant.clone(),
                WritePriority::Voice,
                permit,
                None,
                move |writer| call(writer, scope),
            )
            .await
    }

    pub async fn event_head(&self) -> Result<StreamCursor> {
        self.check_live()?;
        let scope = self.scope.clone();
        self.lease()
            .await?
            .reader()
            .call(move |reader| {
                Ok(reader
                    .replay(&scope, None, &EventFilter::default(), 1, true)?
                    .cursor)
            })
            .await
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
        self.lease()
            .await?
            .reader()
            .call(move |reader| reader.replay(&scope, after.as_ref(), &filter, limit, false))
            .await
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
        self.check_live()?;
        if self.grant.role != Role::Writer {
            return Err(Error::Forbidden);
        }
        if let Some(key) = &key {
            validate_name(key)?;
        }
        if mutations.is_empty() || mutations.len() > 32 {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }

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
                    self.authorize(true, Some(collection))?;
                    validate_name(collection)?;
                    validate_name(&document.id)?;
                    if !document.body.is_object() {
                        return Err(Error::Invalid("document body must be a JSON object"));
                    }
                    let bytes = serde_json::to_vec(&document.body)?.len();
                    if bytes > MAX_DOCUMENT_BYTES {
                        return Err(Error::Invalid("document exceeds 32 KiB"));
                    }
                    total_body_bytes += bytes;
                }
                Mutation::Delete { collection, id } => {
                    self.authorize(true, Some(collection))?;
                    validate_name(collection)?;
                    validate_name(id)?;
                }
            }
        }
        if total_body_bytes > 128 * 1024 {
            return Err(Error::Invalid("transaction document bodies exceed 128 KiB"));
        }
        let payload_bytes = total_body_bytes + mutations.len() * 64 + 1024;
        let idempotency = if let Some(key) = key {
            let mut canonical = serde_json::to_value(&mutations)?;
            canonical.sort_all_objects();
            let mut digest = Sha256::new();
            digest.update(b"relaydb:transaction:v1\0");
            digest.update(serde_json::to_vec(&canonical)?);
            Some(Idempotency {
                key,
                fingerprint: digest.finalize().into(),
            })
        } else {
            None
        };
        let shard = self.lease().await?;
        let size = payload_bytes as u32;
        let bulk_bytes = if priority == WritePriority::Bulk {
            Some(
                shard
                    .bulk_bytes
                    .clone()
                    .try_acquire_many_owned(size)
                    .map_err(|_| {
                        shard.writer.record_rejection();
                        Error::Overloaded
                    })?,
            )
        } else {
            None
        };
        let bytes = shard
            .write_bytes
            .clone()
            .try_acquire_many_owned(size)
            .map_err(|_| {
                shard.writer.record_rejection();
                Error::Overloaded
            })?;
        let scope = self.scope.clone();
        let changes = self.shard.changes.clone();
        let receipt = shard
            .writer
            .transact(
                scope.tenant.clone(),
                priority,
                bytes,
                bulk_bytes,
                scope,
                mutations,
                idempotency,
                payload_bytes,
            )
            .await?;
        changes.send_replace(());
        Ok(receipt)
    }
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
fn native_shard_path(root: &Path, id: ShardId) -> PathBuf {
    shard_path(root, id).with_file_name("data.native")
}

fn validate_storage_layout(root: &Path, native: bool) -> Result<()> {
    let marker = root.join("native-layout");
    const LAYOUT: &[u8] = b"relay-native-catalog-v1\n";
    if marker.try_exists()? {
        if !native || fs::read(marker)? != LAYOUT {
            return Err(Error::Layout(
                "data root requires experimental native storage".into(),
            ));
        }
    } else if native {
        if root.join("catalog.db").try_exists()? || root.join("shards").try_exists()? {
            return Err(Error::Layout(
                "native storage requires a fresh or native data root".into(),
            ));
        }
        use std::io::Write;
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(marker)?;
        file.write_all(LAYOUT)?;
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
