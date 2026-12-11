//! Experimental `relay-storage-native` adapter for RelayDB's storage traits.
//!
//! The adapter stores documents, revision counters, idempotency receipts and
//! durable change events in one native B+tree. All writes for a partition
//! transaction, including its outbox records, are one native batch commit.
//! Durable voice and memory share the runtime coordinator and admission. The
//! runtime keeps using SQLite unless a caller selects this adapter.

mod document_query;
mod event_codec;
#[cfg(feature = "native-multimodel")]
mod graph;
mod memory_store;
pub(crate) mod purge;
#[cfg(feature = "sqlite-backend")]
pub(crate) mod transfer;
mod voice_store;
use self::{
    event_codec::Operation,
    voice_store::{VOICE_SCRATCH, View},
};

use std::{collections::HashMap, fs::OpenOptions, path::Path, sync::Arc};

use relay_storage_native::{
    CommitOptions, Engine, Error as NativeError, MemoryClass, PreparedTransaction, Priority,
    Snapshot, WriteBatch,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    AlignmentPoint, ChangeEvent, CommitReceipt, Document, Error, EventFilter, EventPage,
    MemoryRequest, MemoryResult, Mutation, Result, SessionFence, ShardId, SqlRows, SqlValue,
    StreamCursor, VersionedDocument, VoiceAction, VoiceResult, VoiceSession, VoiceTurn,
    credentials::unix_seconds,
    storage::{
        DocumentReadFence, DocumentSnapshot, GroupEntry, Idempotency, MemoryDiscovery, ReadReply,
        Scope, ShardReader, ShardWriter,
    },
    voice::Gate,
    voice::SessionCoordinator,
};

#[path = "native_indexes.rs"]
pub(crate) mod indexes;
#[cfg(feature = "native-multimodel")]
#[path = "native_models.rs"]
pub(crate) mod models;

const TAG_DOCUMENT: u8 = 1;
const TAG_EVENT: u8 = 2;
const TAG_HEAD: u8 = 3;
const TAG_FLOOR: u8 = 4;
const TAG_REVISION: u8 = 5;
const TAG_IDEMPOTENCY: u8 = 6;
const TAG_GENERATION: u8 = 7;
const TAG_SHARD_ID: u8 = 0xf1;
const TAG_RETENTION: u8 = 8;
const DEFAULT_RETENTION: u64 = 4096;
const MAX_DOCUMENT_MUTATIONS: usize = 32;
const RANDOM_ID_BYTES: usize = 16;

/// Encoded key and value bytes submitted by acknowledged document batches.
/// A delete counts its key. The pager and WAL have separate physical counters.
#[derive(Clone, Copy, Debug, Default, serde::Serialize)]
pub struct NativeDocumentBytes {
    pub primary: u64,
    pub secondary_index: u64,
    pub event_outbox: u64,
    pub idempotency: u64,
    pub revision: u64,
}

struct PreparedDocuments {
    batch: Option<WriteBatch>,
    receipt: CommitReceipt,
    bytes: NativeDocumentBytes,
    space: Option<crate::disk_headroom::Reservation>,
}

enum DocumentPreparation<'a> {
    CoordinatorView(Option<&'a mut EncodedDocuments>),
    Snapshot(Option<&'a DocumentReadFence>),
}

/// The producer may encode immutable JSON while a predecessor is in its
/// barrier. The storage thread still decides every state-dependent predicate.
pub(crate) struct EncodedDocuments {
    values: Vec<Option<Vec<u8>>>,
    _charge: relay_storage_native::MemoryReservation,
}

impl EncodedDocuments {
    pub(crate) fn try_prepare(
        mutations: &[Mutation],
        payload_bytes: usize,
        budget: Option<&Arc<relay_storage_native::MemoryBudget>>,
    ) -> Option<Self> {
        let charge = budget?
            .reserve_class(MemoryClass::Request, 3 * payload_bytes)
            .ok()?;
        let mut values = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            let value = match mutation {
                Mutation::Insert { document, .. }
                | Mutation::Update { document, .. }
                | Mutation::Upsert { document, .. }
                | Mutation::CompareAndSwap { document, .. } => {
                    let mut bytes = 0_i64.to_le_bytes().to_vec();
                    serde_json::to_writer(&mut bytes, &document.body).ok()?;
                    Some(bytes)
                }
                Mutation::Delete { .. } => None,
            };
            values.push(value);
        }
        Some(Self {
            values,
            _charge: charge,
        })
    }

    fn take(&mut self, index: usize, version: i64) -> Option<Vec<u8>> {
        let mut bytes = self.values[index].take()?;
        bytes[..8].copy_from_slice(&version.to_le_bytes());
        Some(bytes)
    }
}

impl NativeDocumentBytes {
    fn add(&mut self, delta: Self) {
        self.primary += delta.primary;
        self.secondary_index += delta.secondary_index;
        self.event_outbox += delta.event_outbox;
        self.idempotency += delta.idempotency;
        self.revision += delta.revision;
    }
}

/// One native engine acting as a physical RelayDB shard.
#[derive(Clone)]
pub struct NativeShard {
    shard: ShardId,
    engine: Arc<Engine>,
    indexes_defined: Arc<std::sync::atomic::AtomicBool>,
    document_bytes: Arc<std::sync::Mutex<NativeDocumentBytes>>,
    compact_events: bool,
    _lock: Option<Arc<std::fs::File>>,
    #[cfg(feature = "native-shared-wal")]
    _domain: Option<Arc<relay_storage_native::shared_wal::SharedDomain>>,
}

#[derive(Clone, Copy)]
pub(crate) enum RestoredCursorIdentity {
    Rotate,
    #[cfg(feature = "sqlite-backend")]
    Preserve,
}

impl NativeShard {
    pub fn open(path: &Path, shard: ShardId) -> Result<Self> {
        Self::open_with_config(path, shard, relay_storage_native::Config::default())
    }

    pub(crate) fn open_with_config(
        path: &Path,
        shard: ShardId,
        config: relay_storage_native::Config,
    ) -> Result<Self> {
        // Keep the adapter's sibling lock for compatibility with earlier
        // experimental adapters. The kernel also locks the live data handle.
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(std::path::PathBuf::from(lock_path))?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(|error| {
            if error.raw_os_error() == fs2::lock_contended_error().raw_os_error() {
                Error::DataDirInUse
            } else {
                Error::Io(error)
            }
        })?;
        let engine = Arc::new(Engine::open_with_config(path, config).map_err(
            |error| match error {
                NativeError::Io(ref io) if io.kind() == std::io::ErrorKind::WouldBlock => {
                    Error::DataDirInUse
                }
                _ => map_native(error),
            },
        )?);
        let native = Self::with_engine(shard, engine, Some(Arc::new(lock)))?;
        native.validate_identity(true)?;
        Ok(native)
    }

    fn with_engine(
        shard: ShardId,
        engine: Arc<Engine>,
        lock: Option<Arc<std::fs::File>>,
    ) -> Result<Self> {
        let indexes_defined = !engine
            .scan_prefix(&[indexes::SCHEMA_TAG], 1)
            .map_err(map_native)?
            .is_empty();
        Ok(Self {
            indexes_defined: Arc::new(std::sync::atomic::AtomicBool::new(indexes_defined)),
            document_bytes: Arc::default(),
            compact_events: false,
            shard,
            engine,
            _lock: lock,
            #[cfg(feature = "native-shared-wal")]
            _domain: None,
        })
    }

    #[cfg(feature = "native-shared-wal")]
    pub(crate) fn from_shared(
        shard: ShardId,
        engine: Arc<Engine>,
        domain: Arc<relay_storage_native::shared_wal::SharedDomain>,
        initialize: bool,
    ) -> Result<Self> {
        let mut native = Self::with_engine(shard, engine, None)?;
        native._domain = Some(domain);
        native.validate_identity(initialize)?;
        Ok(native)
    }

    fn validate_identity(&self, initialize: bool) -> Result<()> {
        let mut identity = WriteBatch::new();
        let id = self.shard.to_be_bytes();
        match self.engine.get(&[TAG_SHARD_ID]).map_err(map_native)? {
            Some(stored) if stored != id => {
                return Err(Error::Layout("native shard identity mismatch".into()));
            }
            None if initialize => {
                // Older native catalog layouts predate the persisted physical ID.
                identity.expect([TAG_SHARD_ID], None);
                identity.put([TAG_SHARD_ID], id);
            }
            None => return Err(Error::Layout("native shard identity is missing".into())),
            _ => {}
        }
        if self.generation()?.is_none() {
            if !initialize {
                return Err(Error::Layout("native shard generation is missing".into()));
            }
            let key = generation_key();
            identity.expect(key.clone(), None);
            identity.put(key, random_hex()?.into_bytes());
        }
        if !identity.is_empty() {
            self.engine
                .commit(identity, CommitOptions::new(Priority::Bulk, "system"))
                .map_err(map_native)?;
        }
        #[cfg(feature = "native-multimodel")]
        graph::upgrade(self)?;
        Ok(())
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    pub(crate) fn with_compact_events(mut self, enabled: bool) -> Self {
        self.compact_events = enabled;
        self
    }

    pub fn shard_id(&self) -> ShardId {
        self.shard
    }

    pub(crate) fn generation(&self) -> Result<Option<String>> {
        self.engine
            .get(&generation_key())
            .map_err(map_native)?
            .map(Self::decode_generation)
            .transpose()
    }

    fn decode_generation(bytes: Vec<u8>) -> Result<String> {
        if bytes.len() != 32 || !bytes.iter().all(u8::is_ascii_hexdigit) {
            return Err(Error::Layout("invalid native storage generation".into()));
        }
        String::from_utf8(bytes)
            .map_err(|_| Error::Layout("invalid native storage generation".into()))
    }

    /// The restored private staging shard must already carry the manifest identity.
    pub(crate) fn finish_restore(
        path: &Path,
        shard: ShardId,
        generation: &str,
        config: relay_storage_native::Config,
        identity: RestoredCursorIdentity,
    ) -> Result<()> {
        let engine = Engine::open_with_config(path, config).map_err(map_native)?;
        Self::finish_restore_engine(&engine, shard, generation, identity)
    }

    pub(crate) fn finish_restore_engine(
        engine: &Engine,
        shard: ShardId,
        generation: &str,
        identity: RestoredCursorIdentity,
    ) -> Result<()> {
        match identity {
            RestoredCursorIdentity::Rotate => {}
            #[cfg(feature = "sqlite-backend")]
            RestoredCursorIdentity::Preserve => {
                let snapshot = engine.snapshot();
                if generation.len() != 32
                    || !generation.as_bytes().iter().all(u8::is_ascii_hexdigit)
                    || snapshot
                        .get(&[TAG_SHARD_ID])
                        .map_err(map_native)?
                        .as_deref()
                        != Some(shard.to_be_bytes().as_slice())
                    || snapshot
                        .get(&generation_key())
                        .map_err(map_native)?
                        .as_deref()
                        != Some(generation.as_bytes())
                {
                    return Err(Error::Layout(
                        "native archive identity or generation mismatch".into(),
                    ));
                }
                // The archive restore has already checkpointed these exact identities.
                return Ok(());
            }
        }
        let mut batch = WriteBatch::new();
        batch.expect([TAG_SHARD_ID], Some(shard.to_be_bytes().to_vec()));
        batch.expect(generation_key(), Some(generation.as_bytes().to_vec()));
        batch.put(generation_key(), random_hex()?.into_bytes());
        match engine.commit(batch, CommitOptions::default()) {
            Err(NativeError::Conflict) => {
                return Err(Error::Layout(
                    "native archive identity or generation mismatch".into(),
                ));
            }
            result => result.map_err(map_native)?,
        };
        engine.checkpoint().map_err(map_native)
    }

    fn stream_id(&self, scope: &Scope, generation: &str, snapshot: &Snapshot) -> Result<String> {
        let fence = snapshot.get(&purge::fence_key(scope)).map_err(map_native)?;
        if fence
            .as_ref()
            .is_some_and(|fence| fence.len() != purge::FENCE_BYTES)
        {
            return Err(Error::Layout("invalid native purge cursor fence".into()));
        }
        Ok(crate::events::stream_identity(
            scope,
            generation,
            fence.as_deref(),
        ))
    }

    pub fn get(
        &self,
        tenant: &str,
        partition: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Document>> {
        Ok(self
            .get_versioned(tenant, partition, collection, id)?
            .map(|record| record.document))
    }

    pub fn get_versioned(
        &self,
        tenant: &str,
        partition: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<VersionedDocument>> {
        if collection.contains('\0') {
            return Err(Error::Invalid("reserved collection"));
        }
        self.read_versioned(&scope(tenant, partition), collection, id)
            .map(ReadReply::take)
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.engine.checkpoint().map_err(map_native)
    }

    pub fn event_head(&self, tenant: &str, partition: &str) -> Result<StreamCursor> {
        let scope = scope(tenant, partition);
        let generation = self
            .generation()?
            .ok_or_else(|| Error::Layout("native shard has no generation".into()))?;
        let snapshot = self.engine.snapshot();
        let stream_id = self.stream_id(&scope, &generation, &snapshot)?;
        let head = decode_counter(
            snapshot
                .get(&counter_key(TAG_HEAD, &scope))
                .map_err(map_native)?
                .as_deref(),
        )?;
        Ok(StreamCursor {
            shard_id: self.shard,
            generation,
            stream_id,
            sequence: head as i64,
        })
    }

    pub fn list(
        &self,
        tenant: &str,
        partition: &str,
        collection: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<Document>> {
        if collection.contains('\0') {
            return Err(Error::Invalid("reserved collection"));
        }
        Ok(self
            .list_versioned(&scope(tenant, partition), collection, after, limit)?
            .take()
            .into_iter()
            .map(|record| record.document)
            .collect())
    }

    pub fn transact(
        &self,
        tenant: &str,
        partition: &str,
        mutations: Vec<Mutation>,
        idempotency_key: Option<&str>,
    ) -> Result<CommitReceipt> {
        let retained = crate::native_resources::retained_transaction(&mutations, None)?;
        let payload = crate::native_resources::valid_direct_request(&mutations)?;
        let [request, fingerprint] = crate::native_resources::transaction_charges(
            retained,
            payload,
            idempotency_key.is_some(),
        );
        let _request = self
            .engine
            .reserve_memory_class(MemoryClass::Request, request)
            .map_err(map_native)?;
        let idempotency = if let Some(key) = idempotency_key {
            let _fingerprint = self
                .engine
                .reserve_memory_class(MemoryClass::Idempotency, fingerprint)
                .map_err(map_native)?;
            let mut canonical = serde_json::to_value(&mutations).expect("mutations serialize");
            canonical.sort_all_objects();
            let mut digest = Sha256::new();
            digest.update(b"relaydb:transaction:v1\0");
            digest.update(serde_json::to_vec(&canonical).expect("canonical JSON"));
            Some(Idempotency {
                key: key.to_string(),
                fingerprint: digest.finalize().into(),
            })
        } else {
            None
        };
        self.transact_core(&scope(tenant, partition), &mutations, idempotency.as_ref())
    }

    pub fn replay(
        &self,
        tenant: &str,
        partition: &str,
        after: Option<StreamCursor>,
        filter: EventFilter,
        limit: u32,
    ) -> Result<EventPage> {
        self.replay_core(
            &scope(tenant, partition),
            after.as_ref(),
            &filter,
            limit,
            false,
        )
        .map(ReadReply::take)
    }

    fn decode_reply(
        &self,
        bytes: Option<Vec<u8>>,
        id: &str,
    ) -> Result<ReadReply<Option<VersionedDocument>>> {
        let Some(bytes) = bytes else {
            return Ok(ReadReply::unmetered(None));
        };
        let mut charge = self
            .engine
            .reserve_memory_class(
                MemoryClass::DocumentDecode,
                crate::native_resources::decoded_json(bytes.get(8..).unwrap_or_default())
                    + id.len(),
            )
            .map_err(map_native)?;
        let (version, body) = decode_document(&bytes)?;
        if let Some(charge) = &mut charge {
            charge.reclassify(MemoryClass::Response);
        }
        Ok(ReadReply {
            value: Some(VersionedDocument {
                document: Document {
                    id: id.into(),
                    body,
                },
                version,
            }),
            charge,
        })
    }

    pub(crate) fn profiled_document(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<(
        ReadReply<Option<VersionedDocument>>,
        relay_storage_native::ReadProfile,
        std::time::Duration,
    )> {
        let (bytes, profile) = self
            .engine
            .get_profiled(&document_key(scope, collection, id))
            .map_err(map_native)?;
        let began = std::time::Instant::now();
        let doc = self.decode_reply(bytes, id)?;
        Ok((doc, profile, began.elapsed()))
    }

    fn read_versioned(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<VersionedDocument>>> {
        let bytes = self
            .engine
            .get(&document_key(scope, collection, id))
            .map_err(map_native)?;
        self.decode_reply(bytes, id)
    }

    fn list_versioned(
        &self,
        scope: &Scope,
        collection: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<ReadReply<Vec<VersionedDocument>>> {
        self.list_versioned_at(&self.engine.snapshot(), scope, collection, after, limit)
    }

    fn list_versioned_at(
        &self,
        snapshot: &Snapshot,
        scope: &Scope,
        collection: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<ReadReply<Vec<VersionedDocument>>> {
        if !(1..=crate::storage::MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::Invalid("page limit must be 1–100"));
        }
        let prefix = document_prefix(scope, collection);
        let start = match after {
            Some(id) => {
                let mut key = prefix.clone();
                key.extend_from_slice(id.as_bytes());
                key.push(0);
                key
            }
            None => prefix,
        };
        let end = prefix_end(&document_prefix(scope, collection));
        let (rows, _raw) = snapshot
            .range_charged(Some(&start), end.as_deref(), limit as usize)
            .map_err(map_native)?;
        let mut output = Vec::with_capacity(rows.len());
        let mut decoded = self
            .engine
            .reserve_memory_class(MemoryClass::DocumentDecode, 0)
            .map_err(map_native)?;
        for (key, value) in rows {
            if let Some(charge) = &mut decoded {
                charge
                    .grow(
                        crate::native_resources::decoded_json(value.get(8..).unwrap_or_default())
                            + key.len(),
                    )
                    .map_err(map_native)?;
            }
            let id = key[document_prefix(scope, collection).len()..].to_vec();
            let id = String::from_utf8(id)
                .map_err(|_| Error::Layout("stored document id is not UTF-8".into()))?;
            let (version, body) = decode_document(&value)?;
            output.push(VersionedDocument {
                document: Document { id, body },
                version,
            });
        }
        if let Some(charge) = &mut decoded {
            charge.reclassify(MemoryClass::Response);
        }
        Ok(ReadReply {
            value: output,
            charge: decoded,
        })
    }

    fn transact_core(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
    ) -> Result<CommitReceipt> {
        self.transact_core_with_space(scope, mutations, idempotency, None, None)
    }

    fn transact_core_with_space(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        read_fence: Option<&DocumentReadFence>,
    ) -> Result<CommitReceipt> {
        if mutations.is_empty() || mutations.len() > MAX_DOCUMENT_MUTATIONS {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }
        let mut last = Error::Conflict;
        for _ in 0..8 {
            match self.transact_once(scope, mutations, idempotency, disk, read_fence) {
                Ok(receipt) => return Ok(receipt),
                Err(error @ Error::Conflict) => last = error,
                Err(error) => return Err(error),
            }
        }
        Err(last)
    }

    fn transact_once(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        read_fence: Option<&DocumentReadFence>,
    ) -> Result<CommitReceipt> {
        #[cfg(feature = "native-multimodel")]
        let _graph_work = match crate::graph_store::preparation_bytes(mutations) {
            0 => None,
            bytes => self
                .engine
                .reserve_memory_class(MemoryClass::GraphWork, bytes)
                .map_err(map_native)?,
        };
        let snapshot = self.engine.snapshot();
        let PreparedDocuments {
            batch,
            receipt,
            bytes,
            space: _space,
        } = self.prepare(
            scope,
            mutations,
            idempotency,
            |key| snapshot.get(key).map_err(map_native),
            DocumentPreparation::Snapshot(read_fence),
            disk,
        )?;
        if let Some(batch) = batch {
            if let Some(fence) = read_fence {
                fence.check_retained()?;
            }
            self.engine
                .commit(
                    batch,
                    CommitOptions::new(Priority::Realtime, scope.tenant.clone()),
                )
                .map_err(map_native)?;
            self.record_document_bytes(bytes);
        }
        Ok(receipt)
    }

    fn record_document_bytes(&self, bytes: NativeDocumentBytes) {
        self.document_bytes
            .lock()
            .expect("document counters")
            .add(bytes);
    }

    pub(crate) fn document_bytes(&self) -> NativeDocumentBytes {
        *self.document_bytes.lock().expect("document counters")
    }

    fn prepare(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        get: impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
        preparation: DocumentPreparation<'_>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
    ) -> Result<PreparedDocuments> {
        if mutations.is_empty() || mutations.len() > MAX_DOCUMENT_MUTATIONS {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }
        let idem_key = idempotency.map(|request| idempotency_key(scope, &request.key));
        if let (Some(request), Some(key)) = (idempotency, idem_key.as_ref())
            && let Some(bytes) = get(key)?
        {
            let (fingerprint, receipt) = decode_idempotency(&bytes)?;
            if fingerprint != request.fingerprint {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(PreparedDocuments {
                batch: None,
                receipt,
                bytes: NativeDocumentBytes::default(),
                space: None,
            });
        }

        let space = disk
            .map(crate::disk_headroom::WriteGrowth::reserve)
            .transpose()?;
        let revision_key = counter_key(TAG_REVISION, scope);
        let revision_bytes = get(&revision_key)?;
        let revision = revision_bytes
            .as_deref()
            .map(decode_i64)
            .transpose()?
            .unwrap_or(1);
        let head_key = counter_key(TAG_HEAD, scope);
        let floor_key = counter_key(TAG_FLOOR, scope);
        let head_bytes = get(&head_key)?;
        let head = decode_counter(head_bytes.as_deref())?;
        let floor = decode_counter(get(&floor_key)?.as_deref())?;
        let keep = get(&counter_key(TAG_RETENTION, scope))?
            .as_deref()
            .map(decode_u32)
            .transpose()?
            .unwrap_or(DEFAULT_RETENTION as u32) as u64;

        let mut batch = WriteBatch::new();
        let mut written = NativeDocumentBytes::default();
        let check_snapshot = matches!(preparation, DocumentPreparation::Snapshot(_));
        if let DocumentPreparation::Snapshot(Some(fence)) = preparation {
            for (collection, id, expected) in fence.versions() {
                let key = document_key(scope, collection, id);
                let saved = get(&key)?.ok_or(Error::VersionConflict)?;
                let version = saved
                    .get(..8)
                    .ok_or_else(|| Error::Layout("native document value is too short".into()))?;
                if decode_i64(version)? != *expected {
                    return Err(Error::VersionConflict);
                }
                batch.expect(key, Some(saved));
            }
        }
        if check_snapshot {
            batch.expect(revision_key.clone(), revision_bytes);
            batch.expect(head_key.clone(), head_bytes);
            if let Some(key) = &idem_key {
                batch.expect(key.clone(), None);
            }
        }

        let mut encoded = match preparation {
            DocumentPreparation::CoordinatorView(encoded) => encoded,
            DocumentPreparation::Snapshot(_) => None,
        };
        let mut version = revision;
        let mut events = Vec::with_capacity(mutations.len());
        // Outbox records and their transaction have separate secure IDs. Fill
        // the bounded buffer once to amortize operating-system entropy calls.
        let mut random_ids = [[0u8; RANDOM_ID_BYTES]; MAX_DOCUMENT_MUTATIONS + 1];
        let random_ids = &mut random_ids[..mutations.len() + 1];
        getrandom::fill(random_ids.as_flattened_mut()).map_err(|_| Error::Random)?;
        let (transaction_id, event_ids) = random_ids.split_first().expect("transaction ID");
        let occurred_at_ms = unix_seconds()? as i64 * 1000;
        let mut head_next = head;
        let mut working = HashMap::new();
        let check_indexes = check_snapshot
            || self
                .indexes_defined
                .load(std::sync::atomic::Ordering::Acquire);
        let mut schemas = HashMap::new();
        let mut index_changes = indexes::Changes::new();
        #[cfg(feature = "native-multimodel")]
        let mut graph_changes = crate::graph_store::Changes::new();
        for (index, (mutation, event_id)) in mutations.iter().zip(event_ids).enumerate() {
            let (collection, id, operation, body) = match mutation {
                Mutation::Insert {
                    collection,
                    document,
                } => (
                    collection,
                    &document.id,
                    Operation::Insert,
                    Some(&document.body),
                ),
                Mutation::Update {
                    collection,
                    document,
                } => (
                    collection,
                    &document.id,
                    Operation::Update,
                    Some(&document.body),
                ),
                Mutation::Upsert {
                    collection,
                    document,
                } => (
                    collection,
                    &document.id,
                    Operation::Upsert,
                    Some(&document.body),
                ),
                Mutation::CompareAndSwap {
                    collection,
                    document,
                    ..
                } => (
                    collection,
                    &document.id,
                    Operation::Update,
                    Some(&document.body),
                ),
                Mutation::Delete { collection, id } => (collection, id, Operation::Delete, None),
            };
            let key = document_key(scope, collection, id);
            let schema = if check_indexes {
                Some(match schemas.entry(collection.as_str()) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                        indexes::Schema::load(scope, collection, &get, &mut batch, check_snapshot)?,
                    ),
                })
            } else {
                None
            };
            let needs_old =
                schema.as_ref().is_some_and(|s| s.has_indexes()) || collection.starts_with('\0');
            let _prior_decode;
            let current = match working.remove(&key) {
                Some(value) => value,
                None if matches!(mutation, Mutation::Upsert { .. }) && !needs_old => None,
                None => {
                    let saved = get(&key)?;
                    _prior_decode = saved
                        .as_ref()
                        .map(|value| {
                            self.engine
                                .reserve_memory_class(
                                    MemoryClass::DocumentDecode,
                                    crate::native_resources::decoded_json(
                                        value.get(8..).unwrap_or_default(),
                                    ),
                                )
                                .map_err(map_native)
                        })
                        .transpose()?;
                    let current = saved
                        .as_deref()
                        .map(decode_document)
                        .transpose()?
                        .map(|(version, body)| (version, std::borrow::Cow::Owned(body)));
                    if check_snapshot {
                        batch.expect(key.clone(), saved);
                    }
                    current
                }
            };
            match mutation {
                Mutation::Insert { .. } if current.is_some() => return Err(Error::Conflict),
                Mutation::Update { .. } | Mutation::Delete { .. } if current.is_none() => {
                    return Err(Error::NotFound);
                }
                Mutation::CompareAndSwap {
                    expected_version, ..
                } if current.as_ref().map(|(version, _)| *version) != Some(*expected_version) => {
                    return Err(Error::VersionConflict);
                }
                _ => {}
            }
            let before = current
                .as_ref()
                .map(|(_, doc): &(i64, std::borrow::Cow<'_, Value>)| doc.as_ref());
            if let Some(schema) = schema {
                schema.stage(
                    scope,
                    collection,
                    id,
                    before,
                    body,
                    &get,
                    &mut index_changes,
                )?;
            }
            #[cfg(feature = "native-multimodel")]
            {
                let public = models::public_collection(collection);
                crate::graph_store::stage(
                    scope,
                    crate::graph_store::Change {
                        namespace: collection,
                        id,
                        prior: current.as_ref().map(|(v, b)| (*v, b.as_ref())),
                        next: body,
                    },
                    &mut graph_changes,
                    &get,
                    |kind, id| {
                        let key = document_key(scope, &format!("{kind}{public}"), id);
                        match working.get(&key) {
                            Some(value) => Ok(value.is_some()),
                            None => Ok(get(&key)?.is_some()),
                        }
                    },
                )?;
            }
            let mut labels = if let Some(body) = body {
                version += 1;
                let encoded = if let Some(bytes) = encoded
                    .as_deref_mut()
                    .and_then(|values| values.take(index, version))
                {
                    bytes
                } else {
                    #[cfg(feature = "native-multimodel")]
                    let value = models::encode_record(collection, version, body)?;
                    #[cfg(not(feature = "native-multimodel"))]
                    let value = encode_document(version, body)?;
                    value
                };
                written.primary += (key.len() + encoded.len()) as u64;
                batch.put(key.clone(), encoded);
                working.insert(key, Some((version, std::borrow::Cow::Borrowed(body))));
                crate::events::Labels::from_body(body)
            } else {
                let labels = before
                    .map(crate::events::Labels::from_body)
                    .unwrap_or_default();
                written.primary += key.len() as u64;
                batch.delete(key.clone());
                working.insert(key, None);
                labels
            };
            if crate::events::silent_collection(collection) {
                continue;
            }
            let workflow_status = crate::events::workflow_status_collection(collection);
            if workflow_status.is_some() {
                labels.topic = Some(crate::events::WORKFLOW_STATUS_TOPIC.into());
            }
            head_next = head_next.checked_add(1).ok_or(Error::VersionConflict)?;
            let sequence = i64::try_from(head_next).map_err(|_| Error::VersionConflict)?;
            let event = event_codec::Event {
                event_id,
                occurred_at_ms,
                transaction_id,
                #[cfg(feature = "native-multimodel")]
                collection: workflow_status
                    .unwrap_or_else(|| models::public_collection(collection)),
                #[cfg(not(feature = "native-multimodel"))]
                collection: workflow_status.unwrap_or(collection),
                record_id: id,
                operation: if workflow_status.is_some() {
                    Operation::WorkflowStatus
                } else {
                    operation
                },
                conversation_id: labels.conversation_id.as_deref(),
                topic: labels.topic.as_deref(),
            };
            let key = event_key(scope, head_next);
            let value = event.encode(self.compact_events, scope, self.shard, sequence)?;
            written.event_outbox += (key.len() + value.len()) as u64;
            events.push((key, value));
        }
        #[cfg(feature = "native-multimodel")]
        let index_changes = index_changes.into_iter().chain(graph_changes);
        for (key, owner) in index_changes {
            written.secondary_index += (key.len() + owner.as_ref().map_or(0, Vec::len)) as u64;
            if let Some(owner) = owner {
                batch.put(key, owner);
            } else {
                batch.delete(key);
            }
        }
        for (key, value) in events {
            batch.put(key, value);
        }
        written.event_outbox += (head_key.len() + 8) as u64;
        written.revision += (revision_key.len() + 8) as u64;
        batch.put(head_key, head_next.to_be_bytes().to_vec());
        batch.put(revision_key, version.to_le_bytes().to_vec());

        let new_floor = head_next.saturating_sub(keep);
        if floor > head || new_floor.saturating_sub(floor) > DEFAULT_RETENTION {
            return Err(Error::Layout(
                "invalid native event retention frontier".into(),
            ));
        }
        if new_floor > floor {
            for sequence in (floor + 1)..=new_floor {
                let key = event_key(scope, sequence);
                written.event_outbox += key.len() as u64;
                batch.delete(key);
            }
            written.event_outbox += (floor_key.len() + 8) as u64;
            batch.put(floor_key, new_floor.to_be_bytes().to_vec());
        }

        let receipt = CommitReceipt { committed: true };
        if let (Some(key), Some(request)) = (idem_key, idempotency) {
            let mut value = request.fingerprint.to_vec();
            value.extend_from_slice(serde_json::to_vec(&receipt)?.as_slice());
            written.idempotency += (key.len() + value.len()) as u64;
            batch.put(key, value);
        }
        Ok(PreparedDocuments {
            batch: Some(batch),
            receipt,
            bytes: written,
            space,
        })
    }

    fn event_position(&self, scope: &Scope, snapshot: &Snapshot) -> Result<(StreamCursor, u64)> {
        let generation = Self::decode_generation(
            snapshot
                .get(&generation_key())
                .map_err(map_native)?
                .ok_or_else(|| Error::Layout("native shard has no generation".into()))?,
        )?;
        let stream_id = self.stream_id(scope, &generation, snapshot)?;
        let head = decode_counter(
            snapshot
                .get(&counter_key(TAG_HEAD, scope))
                .map_err(map_native)?
                .as_deref(),
        )?;
        let floor = decode_counter(
            snapshot
                .get(&counter_key(TAG_FLOOR, scope))
                .map_err(map_native)?
                .as_deref(),
        )?;
        let cursor = StreamCursor {
            shard_id: self.shard,
            generation,
            stream_id,
            sequence: head as i64,
        };
        Ok((cursor, floor))
    }

    fn replay_core(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<ReadReply<EventPage>> {
        if !(1..=crate::storage::MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::Invalid("page limit must be 1–100"));
        }
        let snapshot = self.engine.snapshot();
        let (mut cursor, floor) = self.event_position(scope, &snapshot)?;
        let head = cursor.sequence as u64;
        if tail {
            return Ok(ReadReply::unmetered(EventPage {
                events: Vec::new(),
                cursor,
                has_more: false,
            }));
        }
        let sequence = cursor.replay_start(after, floor, head)?;
        if sequence >= head {
            return Ok(ReadReply::unmetered(EventPage {
                events: Vec::new(),
                cursor,
                has_more: false,
            }));
        }
        let prefix = event_prefix(scope);
        let mut start = prefix.clone();
        start.extend_from_slice(&(sequence + 1).to_be_bytes());
        let end = prefix_end(&prefix);
        let mut charge = self
            .engine
            .reserve_memory_class(
                MemoryClass::EventReplay,
                (limit as usize + 1) * size_of::<ChangeEvent>() + 512,
            )
            .map_err(map_native)?;
        let mut events = Vec::with_capacity(limit as usize);
        let mut has_more = false;
        'scan: loop {
            let (rows, _raw) = snapshot
                .range_charged(Some(&start), end.as_deref(), 32)
                .map_err(map_native)?;
            let full = rows.len() == 32;
            for (key, value) in rows {
                // A typed event has a fixed field count. Captured strings and
                // scratch are bounded by the encoded value and scoped key lengths.
                let bytes = value
                    .len()
                    .saturating_mul(3)
                    .saturating_add(key.len())
                    .saturating_add(512);
                let scratch = self
                    .engine
                    .reserve_memory_class(MemoryClass::EventReplay, bytes)
                    .map_err(map_native)?;
                let event = event_codec::decode(scope, self.shard, &prefix, &key, &value)?;
                start = key;
                start.push(0);
                if !filter.matches_event(&event) {
                    continue;
                }
                if events.len() == limit as usize {
                    has_more = true;
                    break 'scan;
                }
                if let Some(charge) = &mut charge {
                    charge.grow(bytes).map_err(map_native)?;
                }
                drop(scratch);
                events.push(event);
            }
            if !full {
                break;
            }
        }
        if has_more {
            cursor.sequence = events.last().map_or(head as i64, |event| event.sequence);
        }
        if let Some(charge) = &mut charge {
            charge.reclassify(MemoryClass::Response);
        }
        Ok(ReadReply {
            value: EventPage {
                events,
                cursor,
                has_more,
            },
            charge,
        })
    }
}

struct NativeDocumentView<'a> {
    store: &'a NativeShard,
    snapshot: Snapshot,
    scope: &'a Scope,
}

impl DocumentSnapshot for NativeDocumentView<'_> {
    fn get(&self, collection: &str, id: &str) -> Result<Option<VersionedDocument>> {
        let key = document_key(self.scope, collection, id);
        let raw = self.snapshot.get(&key).map_err(map_native)?;
        self.store.decode_reply(raw, id).map(ReadReply::take)
    }

    fn list(&self, collection: &str, after: &str, limit: u32) -> Result<Vec<VersionedDocument>> {
        self.store
            .list_versioned_at(&self.snapshot, self.scope, collection, Some(after), limit)
            .map(ReadReply::take)
    }
}

impl ShardReader for NativeShard {
    #[cfg(feature = "advanced-document-query")]
    fn join_documents(
        &mut self,
        scope: &Scope,
        query: &crate::document_query::join::DocumentJoin,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::join::DocumentJoinResult>> {
        // Bounded batches may retain up to eight decoded 32 KiB documents
        // while the join builds its scalar projection.
        let _scratch = self
            .engine
            .reserve_memory_class(MemoryClass::DocumentDecode, 16 << 20)
            .map_err(map_native)?;
        let charge = self
            .engine
            .reserve_memory_class(MemoryClass::Response, 128 << 10)
            .map_err(map_native)?;
        let view = NativeDocumentView {
            store: self,
            snapshot: self.engine.snapshot(),
            scope,
        };
        let value = query.execute(&view, deadline.as_ref())?;
        Ok(ReadReply { value, charge })
    }

    fn memory_snapshot(
        &mut self,
        scope: &Scope,
        discover: MemoryDiscovery<'_>,
    ) -> Result<(Vec<VersionedDocument>, bool)> {
        discover(&NativeDocumentView {
            store: self,
            snapshot: self.engine.snapshot(),
            scope,
        })
    }

    #[cfg(feature = "native-multimodel")]
    fn retrieval(
        &mut self,
        scope: &Scope,
        collection: &str,
        registry: &crate::retrieval::Registry,
        request: &crate::retrieval::SearchRequest,
        ctl: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::retrieval::SearchResult>> {
        ctl.check()?;
        let charge = self
            .engine
            .reserve_memory_class(MemoryClass::VectorWork, 4 << 20)
            .map_err(map_native)?;
        let snapshot = self.engine.snapshot();
        let mut view = graph::view(scope, collection, &snapshot);
        view.store.scratch = Some(crate::graph_query::ReadScratch::new(ctl));
        let value = crate::retrieval::handle(&view, registry, request, ctl)?;
        Ok(ReadReply { value, charge })
    }

    #[cfg(feature = "native-multimodel")]
    fn graph_query(
        &mut self,
        scope: &Scope,
        collection: &str,
        query: &crate::GraphQuery,
        control: &crate::graph_query::GraphControl,
    ) -> Result<ReadReply<crate::GraphResult>> {
        let charge = self
            .engine
            .reserve_memory_class(MemoryClass::GraphWork, query.limits.max_memory_bytes)
            .map_err(|err| {
                crate::GraphOverloadReason::GraphReservation.classify(map_native(err))
            })?;
        let snapshot = self.engine.snapshot();
        let mut view = graph::view(scope, collection, &snapshot);
        view.store.scratch = Some(crate::graph_query::ReadScratch::new(control));
        let value = crate::graph_query::execute(&view, query, control)
            .map_err(|err| crate::GraphOverloadReason::StorageReadReservation.classify(err))?;
        Ok(ReadReply { value, charge })
    }
    fn native(&self) -> Result<&NativeShard> {
        Ok(self)
    }

    fn search_memory(
        &self,
        scope: &Scope,
        request: MemoryRequest,
    ) -> Result<ReadReply<MemoryResult>> {
        memory_store::read(self, scope, request)
    }

    fn get(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<ReadReply<Option<VersionedDocument>>> {
        self.read_versioned(scope, collection, id)
    }

    fn list(
        &self,
        scope: &Scope,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<ReadReply<Vec<VersionedDocument>>> {
        self.list_versioned(
            scope,
            collection,
            (!after_id.is_empty()).then_some(after_id),
            limit,
        )
    }

    fn query_documents(
        &mut self,
        scope: &Scope,
        collection: &str,
        plan: &crate::document_query::DocumentPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
        #[cfg(feature = "relayql")] schema: Option<crate::document_query::relayql::SchemaStamp>,
    ) -> Result<ReadReply<crate::document_query::DocumentQueryResult>> {
        #[cfg(feature = "relayql")]
        if let Some(expected) = schema {
            let snapshot = self.engine.snapshot();
            if self.relayql_index_stamp(&snapshot, scope, collection)? != expected {
                return Err(Error::PreparedQueryStale);
            }
            return self.query_document_page_at(
                scope,
                collection,
                plan,
                deadline.as_ref(),
                Some(&snapshot),
            );
        }
        self.query_document_page(scope, collection, plan, deadline.as_ref())
    }

    #[cfg(feature = "relayql")]
    fn relayql_schema_stamp(
        &mut self,
        scope: &Scope,
        collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<crate::document_query::relayql::SchemaStamp> {
        deadline
            .as_ref()
            .map_or(Ok(()), crate::request_deadline::RequestDeadline::check)?;
        self.relayql_index_stamp(&self.engine.snapshot(), scope, collection)
    }

    #[cfg(feature = "optimizer-statistics")]
    fn optimizer_statistics_sample(
        &mut self,
        scope: &Scope,
        collection: &str,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::document_query::optimizer_stats::Sample>> {
        let _scratch = self
            .engine
            .reserve_memory_class(MemoryClass::IndexWork, 3 << 20)
            .map_err(map_native)?;
        let snapshot = self.engine.snapshot();
        let (source, _) = self.event_position(scope, &snapshot)?;
        let declarations = self.optimizer_declarations_at(&snapshot, scope, collection)?;
        let view = NativeDocumentView {
            store: self,
            snapshot,
            scope,
        };
        crate::document_query::optimizer_stats::collect(
            &view,
            collection,
            source,
            declarations,
            deadline.as_ref(),
        )
        .map(ReadReply::unmetered)
    }

    #[cfg(feature = "reactive-subscriptions")]
    fn reactive_snapshot(
        &mut self,
        scope: &Scope,
        collection: &str,
        target: &crate::reactive_documents::TargetPlan,
        deadline: Option<crate::request_deadline::RequestDeadline>,
    ) -> Result<ReadReply<crate::reactive_documents::ReactiveSnapshot>> {
        use crate::reactive_documents::{ReactiveSnapshot, ReactiveSnapshotData, TargetPlan};

        if let Some(deadline) = &deadline {
            deadline.check()?;
        }
        let snapshot = self.engine.snapshot();
        let (cursor, _) = self.event_position(scope, &snapshot)?;
        #[cfg(test)]
        crate::reactive_documents::snapshot_checkpoint(scope);
        let (data, charge) = match target {
            TargetPlan::Key(id) => {
                let bytes = snapshot
                    .get(&document_key(scope, collection, id))
                    .map_err(map_native)?;
                let ReadReply { value, charge } = self.decode_reply(bytes, id)?;
                (ReactiveSnapshotData::Record { record: value }, charge)
            }
            TargetPlan::Query(plan) => {
                let ReadReply { value, charge } = self.query_document_page_at(
                    scope,
                    collection,
                    plan,
                    deadline.as_ref(),
                    Some(&snapshot),
                )?;
                (
                    ReactiveSnapshotData::Page {
                        page: Box::new(value),
                    },
                    charge,
                )
            }
            TargetPlan::Members {
                predicate,
                cursor: expected,
                ids,
            } => {
                let versions = (cursor == *expected)
                    .then(|| {
                        predicate.read_members(ids, deadline.as_ref(), |id| {
                            let raw = snapshot
                                .get(&document_key(scope, collection, id))
                                .map_err(map_native)?;
                            self.decode_reply(raw, id)
                        })
                    })
                    .transpose()?;
                (ReactiveSnapshotData::Members { versions }, None)
            }
        };
        if let Some(deadline) = deadline {
            deadline.check()?;
        }
        Ok(ReadReply {
            value: ReactiveSnapshot { cursor, data },
            charge,
        })
    }

    fn replay(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<ReadReply<EventPage>> {
        self.replay_core(scope, after, filter, limit, tail)
    }

    fn voice_read(&self, scope: &Scope, action: VoiceAction) -> Result<ReadReply<VoiceResult>> {
        View::new(self, scope, VOICE_SCRATCH)?.read(action)
    }
    fn voice_lease(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        lease: Option<&str>,
    ) -> Result<Option<u64>> {
        View::new(self, scope, 8192)?.lease(fence, lease)
    }
    fn voice_session(&self, scope: &Scope, id: &str) -> Result<VoiceSession> {
        View::new(self, scope, 8192)?.session(id)
    }
    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expiry_scan(
        &self,
        scope: &Scope,
        after: &str,
        grace_seconds: u64,
    ) -> Result<crate::database::voice_expiry::ExpiryScan> {
        View::new(self, scope, 8192)?.expiry_scan(after, grace_seconds)
    }
    fn voice_check_transition(
        &self,
        scope: &Scope,
        fence: &SessionFence,
        request: &str,
        played_ms: Option<u32>,
    ) -> Result<Option<SessionFence>> {
        View::new(self, scope, VOICE_SCRATCH)?.check_transition(fence, request, played_ms)
    }
    fn voice_turn(
        &self,
        scope: &Scope,
        fence: &SessionFence,
    ) -> Result<ReadReply<Option<VoiceTurn>>> {
        let view = View::new(self, scope, VOICE_SCRATCH)?;
        Ok(view.reply(view.turn(fence)?))
    }

    fn query(&mut self, _: &str, _: &[SqlValue], _: u32) -> Result<SqlRows> {
        Err(Error::Invalid(
            "SQL is not implemented by the experimental native adapter",
        ))
    }
}

impl ShardWriter for NativeShard {
    #[cfg(feature = "native-multimodel")]
    fn check_finalized_turn(&self, scope: &Scope, fence: &SessionFence) -> Result<()> {
        let view = View::new(self, scope, VOICE_SCRATCH)?;
        if view.session(&fence.session_id)?.fence != *fence {
            return Err(Error::StaleFence);
        }
        if view.turn(fence)?.is_none() {
            return Err(Error::NotFound);
        }
        Ok(())
    }

    fn native(&self) -> Result<&NativeShard> {
        Ok(self)
    }

    fn write_memory(&mut self, scope: &Scope, request: MemoryRequest) -> Result<MemoryResult> {
        memory_store::write(self, scope, request)
    }
    fn voice_action(
        &mut self,
        scope: &Scope,
        action: VoiceAction,
        coordinator: &SessionCoordinator,
    ) -> Result<ReadReply<VoiceResult>> {
        View::new(self, scope, VOICE_SCRATCH)?.action(action, coordinator)
    }
    #[cfg(feature = "workflow-event-triggers")]
    fn voice_expire(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        grace_seconds: u64,
        coordinator: &SessionCoordinator,
    ) -> Result<bool> {
        View::new(self, scope, 8192)?.expire(fence, grace_seconds, coordinator)
    }
    fn voice_open(
        &mut self,
        scope: &Scope,
        id: &str,
        conversation: &str,
        ttl: u64,
    ) -> Result<VoiceSession> {
        View::new(self, scope, 65536)?.open(id, conversation, ttl)
    }
    fn voice_advance(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        request_id: &str,
        interrupted: bool,
        lease: Option<&str>,
        played_ms: Option<u32>,
    ) -> Result<SessionFence> {
        View::new(self, scope, VOICE_SCRATCH)?.advance(
            fence,
            request_id,
            interrupted,
            lease,
            played_ms,
        )
    }
    fn voice_commit(
        &mut self,
        scope: &Scope,
        fence: &SessionFence,
        turn: &VoiceTurn,
        gate: &Gate,
        lease: Option<&str>,
        alignment: Option<&[AlignmentPoint]>,
    ) -> Result<()> {
        View::new(self, scope, VOICE_SCRATCH)?.finalize(fence, turn, gate, lease, alignment)
    }

    fn transact_with_fence(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        disk: Option<&crate::disk_headroom::WriteGrowth>,
        read_fence: Option<&DocumentReadFence>,
    ) -> Result<CommitReceipt> {
        self.transact_core_with_space(scope, mutations, idempotency, disk, read_fence)
    }
    fn native_group_counters(&self) -> [u64; 11] {
        let wal = self.engine.wal_commit_stats();
        let (data, log) = self.engine.file_io_stats();
        let coordination = self.engine.group_execution_stats();
        [
            wal.groups,
            wal.transactions,
            wal.append_time.as_nanos() as u64,
            wal.sync_time.as_nanos() as u64,
            data.syncs,
            log.syncs,
            data.sync_ns,
            coordination.prepare_ns,
            coordination.publish_ns,
            coordination.ambiguous_groups,
            coordination.preparation_rejections,
        ]
    }

    fn transact_group(&mut self, entries: &mut [GroupEntry]) {
        let mut requests = Vec::with_capacity(entries.len());
        let mut results = Vec::with_capacity(entries.len());
        for entry in entries.iter_mut() {
            let (send, receive) = std::sync::mpsc::channel();
            let shard = self.clone();
            let scope = entry.scope.clone();
            let mutations = std::mem::take(&mut entry.mutations);
            let idempotency = entry.idempotency.take();
            let disk = entry.disk.take();
            let mut encoded = entry.encoded.take();
            let estimate = entry
                .admitted_bytes
                .saturating_mul(2)
                .saturating_add(24 * 1024);
            #[cfg(feature = "native-multimodel")]
            let estimate =
                estimate.saturating_add(crate::graph_store::preparation_bytes(&mutations));
            let priority = match entry.priority {
                crate::WritePriority::Voice => Priority::Voice,
                crate::WritePriority::Realtime => Priority::Realtime,
                crate::WritePriority::Bulk => Priority::Bulk,
            };
            let options = CommitOptions::new(priority, scope.tenant.clone());
            requests.push(PreparedTransaction::new(
                options,
                estimate,
                move |view| match shard.prepare(
                    &scope,
                    &mutations,
                    idempotency.as_ref(),
                    |key| view.get(key).map_err(map_native),
                    DocumentPreparation::CoordinatorView(encoded.as_deref_mut()),
                    disk.as_deref(),
                ) {
                    Ok(PreparedDocuments {
                        batch,
                        receipt,
                        bytes,
                        space,
                    }) => {
                        let _ = send.send(Ok((receipt, bytes, space)));
                        Ok(batch)
                    }
                    Err(error) => {
                        let _ = send.send(Err(error));
                        Err(NativeError::Conflict)
                    }
                },
            ));
            results.push(receive);
        }
        let outcomes = self.engine.commit_prepared_group(requests);
        for ((entry, receipt), outcome) in entries.iter_mut().zip(results).zip(outcomes) {
            let prepared = receipt.try_recv().ok();
            entry.result = Some(match (prepared, outcome) {
                (Some(Err(error)), Err(NativeError::Conflict)) => Err(error),
                (_, Err(error)) => Err(map_native(error)),
                (Some(Ok((receipt, bytes, _space))), Ok(result)) => {
                    if result.is_some() {
                        self.record_document_bytes(bytes);
                    }
                    Ok(receipt)
                }
                (Some(Err(error)), Ok(_)) => Err(error),
                (None, Ok(_)) => Err(Error::WorkerStopped),
            });
        }
    }
}

fn scope(tenant: &str, partition: &str) -> Scope {
    Scope {
        tenant: tenant.to_string(),
        partition: partition.to_string(),
    }
}

fn take_text<'a>(bytes: &mut &'a [u8]) -> Result<&'a str> {
    let corrupt = || Error::Layout("inconsistent native key encoding".into());
    let (size, rest) = bytes.split_at_checked(2).ok_or_else(corrupt)?;
    let size = u16::from_le_bytes(size.try_into().expect("two bytes")) as usize;
    let (text, rest) = rest.split_at_checked(size).ok_or_else(corrupt)?;
    *bytes = rest;
    std::str::from_utf8(text).map_err(|_| corrupt())
}

pub(crate) fn push_text(buffer: &mut Vec<u8>, text: &str) {
    buffer.extend_from_slice(&(text.len() as u16).to_le_bytes());
    buffer.extend_from_slice(text.as_bytes());
}

pub(crate) fn scoped(tag: u8, scope: &Scope) -> Vec<u8> {
    let mut key = vec![tag];
    push_text(&mut key, &scope.tenant);
    push_text(&mut key, &scope.partition);
    key
}

fn document_prefix(scope: &Scope, collection: &str) -> Vec<u8> {
    let mut key = scoped(TAG_DOCUMENT, scope);
    push_text(&mut key, collection);
    key
}

pub(crate) fn document_key(scope: &Scope, collection: &str, id: &str) -> Vec<u8> {
    let mut key = document_prefix(scope, collection);
    key.extend_from_slice(id.as_bytes());
    key
}

fn event_prefix(scope: &Scope) -> Vec<u8> {
    scoped(TAG_EVENT, scope)
}

fn event_key(scope: &Scope, sequence: u64) -> Vec<u8> {
    let mut key = event_prefix(scope);
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn counter_key(tag: u8, scope: &Scope) -> Vec<u8> {
    scoped(tag, scope)
}

fn generation_key() -> Vec<u8> {
    vec![TAG_GENERATION]
}

fn idempotency_key(scope: &Scope, key: &str) -> Vec<u8> {
    let mut output = scoped(TAG_IDEMPOTENCY, scope);
    push_text(&mut output, key);
    output
}

pub(crate) fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.last_mut() {
        if *last == 0xFF {
            end.pop();
        } else {
            *last += 1;
            return Some(end);
        }
    }
    None
}

fn encode_document(version: i64, body: &Value) -> Result<Vec<u8>> {
    let mut value = version.to_le_bytes().to_vec();
    value.extend_from_slice(&serde_json::to_vec(body)?);
    Ok(value)
}

fn decode_document(bytes: &[u8]) -> Result<(i64, Value)> {
    #[cfg(feature = "native-multimodel")]
    if bytes.get(8) == Some(&0xff) {
        return models::decode_vector_document(bytes);
    }

    if bytes.len() < 8 {
        return Err(Error::Layout("native document value is too short".into()));
    }
    let version = i64::from_le_bytes(
        bytes[..8]
            .try_into()
            .map_err(|_| Error::Layout("invalid native document version".into()))?,
    );
    Ok((version, serde_json::from_slice(&bytes[8..])?))
}

fn decode_idempotency(bytes: &[u8]) -> Result<([u8; 32], CommitReceipt)> {
    if bytes.len() < 32 {
        return Err(Error::Layout(
            "native idempotency value is too short".into(),
        ));
    }
    let fingerprint = bytes[..32]
        .try_into()
        .map_err(|_| Error::Layout("invalid native idempotency fingerprint".into()))?;
    let receipt = serde_json::from_slice(&bytes[32..])?;
    Ok((fingerprint, receipt))
}

fn decode_i64(bytes: &[u8]) -> Result<i64> {
    Ok(i64::from_le_bytes(bytes.try_into().map_err(|_| {
        Error::Layout("invalid native counter".into())
    })?))
}

fn decode_u32(bytes: &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(bytes.try_into().map_err(|_| {
        Error::Layout("invalid native counter".into())
    })?))
}

fn decode_counter(bytes: Option<&[u8]>) -> Result<u64> {
    match bytes {
        None => Ok(0),
        Some(bytes) => {
            Ok(u64::from_be_bytes(bytes.try_into().map_err(|_| {
                Error::Layout("invalid native event counter".into())
            })?))
        }
    }
}

fn random_hex() -> Result<String> {
    let mut bytes = [0u8; RANDOM_ID_BYTES];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    Ok(hex::encode(bytes))
}

pub(crate) fn map_native(error: NativeError) -> Error {
    match error {
        NativeError::Io(error) => crate::disk_headroom::storage_full(Error::Io(error)),
        NativeError::Corrupt(_) => Error::Layout("native storage corruption detected".into()),
        NativeError::Unsupported(detail) => Error::Layout(format!("native storage: {detail}")),
        NativeError::KeyTooLarge | NativeError::ValueTooLarge => {
            Error::Invalid("record exceeds native storage key or value limits")
        }
        NativeError::Overloaded => Error::Overloaded,
        NativeError::Poisoned | NativeError::Closed => Error::WorkerStopped,
        NativeError::Conflict => Error::Conflict,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_document_batch_preserves_distinct_durable_event_ids() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shard");
        let shard = NativeShard::open(&path, 1).unwrap();
        let mutations = (0..MAX_DOCUMENT_MUTATIONS)
            .map(|index| Mutation::Insert {
                collection: "notes".into(),
                document: Document {
                    id: format!("row-{index}"),
                    body: serde_json::json!({"index": index}),
                },
            })
            .collect::<Vec<_>>();
        shard
            .transact_core(&scope("tenant", "partition"), &mutations, None)
            .unwrap();
        drop(shard);

        let shard = NativeShard::open(&path, 1).unwrap();
        let page = shard
            .replay("tenant", "partition", None, EventFilter::default(), 64)
            .unwrap();
        assert_eq!(page.events.len(), MAX_DOCUMENT_MUTATIONS);
        let transaction = &page.events[0].transaction_id;
        let mut ids = std::collections::HashSet::from([transaction]);
        for (index, event) in page.events.iter().enumerate() {
            assert_eq!(event.record_id, format!("row-{index}"));
            assert_eq!(&event.transaction_id, transaction);
            assert!(ids.insert(&event.event_id));
        }
        for id in ids {
            assert!(hex::decode(id).is_ok_and(|bytes| bytes.len() == RANDOM_ID_BYTES));
        }
    }

    #[test]
    fn mixed_outbox_retains_historical_delete_labels_and_idempotency_across_reopen() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("shard");
        let scope = scope("tenant", "partition");
        let put = |topic: &str| Mutation::Upsert {
            collection: "notes".into(),
            document: Document {
                id: "row".into(),
                body: serde_json::json!({"topic": topic, "conversation_id": "conversation"}),
            },
        };
        let delete = || Mutation::Delete {
            collection: "notes".into(),
            id: "row".into(),
        };
        let shard = NativeShard::open(&path, 1).unwrap();
        let mut retention = WriteBatch::new();
        retention.put(counter_key(TAG_RETENTION, &scope), 2u32.to_le_bytes());
        shard
            .engine
            .commit(retention, CommitOptions::default())
            .unwrap();
        shard
            .transact("tenant", "partition", vec![put("first")], None)
            .unwrap();
        let first = shard.event_head("tenant", "partition").unwrap();
        shard
            .transact("tenant", "partition", vec![put("second")], None)
            .unwrap();
        let legacy = shard.engine.get(&event_key(&scope, 2)).unwrap().unwrap();
        assert_eq!(legacy[0], b'{');
        drop(shard);

        let shard = NativeShard::open(&path, 1)
            .unwrap()
            .with_compact_events(true);
        shard
            .transact("tenant", "partition", vec![delete()], Some("delete"))
            .unwrap();
        let compact = shard.engine.get(&event_key(&scope, 3)).unwrap().unwrap();
        assert_eq!(compact[0], 0);
        assert!(compact.len() * 2 < legacy.len());
        assert!(shard.engine.get(&event_key(&scope, 1)).unwrap().is_none());
        drop(shard);

        let shard = NativeShard::open(&path, 1).unwrap();
        shard
            .transact("tenant", "partition", vec![delete()], Some("delete"))
            .unwrap();
        let page = shard
            .replay(
                "tenant",
                "partition",
                Some(first.clone()),
                EventFilter::default(),
                1,
            )
            .unwrap();
        assert!(page.has_more);
        assert_eq!(page.events[0].operation, "upsert");
        let filter = EventFilter {
            topic: Some("second".into()),
            conversation_id: Some("conversation".into()),
            ..Default::default()
        };
        let page = shard
            .replay("tenant", "partition", Some(page.cursor), filter, 8)
            .unwrap();
        assert_eq!(page.events.len(), 1);
        assert_eq!(page.events[0].operation, "delete");
        assert_eq!(page.events[0].sequence, 3);
        assert!(matches!(
            shard.replay(
                "tenant",
                "other-partition",
                Some(first),
                EventFilter::default(),
                4
            ),
            Err(Error::ResyncRequired)
        ));
        assert!(matches!(
            shard.replay("tenant", "partition", None, EventFilter::default(), 4),
            Err(Error::ResyncRequired)
        ));
    }

    #[test]
    fn page_image_reuse_preserves_pinned_outbox_across_rolling_retention() {
        let root = tempfile::tempdir().unwrap();
        let shard = NativeShard::open_with_config(
            &root.path().join("shard"),
            1,
            relay_storage_native::Config {
                cache_pages: 16,
                ..Default::default()
            },
        )
        .unwrap()
        .with_compact_events(true);
        let scope = scope("tenant", "partition");
        let mut retention = WriteBatch::new();
        retention.put(counter_key(TAG_RETENTION, &scope), 64u32.to_le_bytes());
        shard
            .engine
            .commit(retention, CommitOptions::default())
            .unwrap();
        let mutations = |round| {
            (0..MAX_DOCUMENT_MUTATIONS)
                .map(|row| Mutation::Upsert {
                    collection: "notes".into(),
                    document: Document {
                        id: format!("row-{row}"),
                        body: serde_json::json!({"round": round, "topic": format!("round-{round}"), "text": "t".repeat(128)}),
                    },
                })
                .collect::<Vec<_>>()
        };
        shard.transact_core(&scope, &mutations(0), None).unwrap();
        let pinned = shard.engine.snapshot();
        let event = event_key(&scope, 1);
        let old_event = pinned.get(&event).unwrap().unwrap();
        let before = shard.engine.working_set().page_image_reuses;
        for round in 1..=8 {
            shard
                .transact_core(&scope, &mutations(round), None)
                .unwrap();
        }
        shard.checkpoint().unwrap();
        assert!(shard.engine.get(&event).unwrap().is_none());
        assert_eq!(pinned.get(&event).unwrap(), Some(old_event));
        let page = shard
            .engine
            .scan_prefix(&event_prefix(&scope), 100)
            .unwrap();
        assert_eq!(page.len(), 64);
        assert!(shard.engine.working_set().page_image_reuses > before);
        drop(pinned);
        assert_eq!(shard.engine.working_set().active_snapshots, 0);
    }

    #[test]
    fn scheduler_group_reads_preceding_same_partition_state_and_syncs_once() {
        let root = tempfile::tempdir().unwrap();
        let mut shard = NativeShard::open(&root.path().join("shard"), 1).unwrap();
        let scope = scope("tenant", "partition");
        let first = document_key(&scope, "notes", "row");
        let receipt = || Idempotency {
            key: "same".into(),
            fingerprint: [42; 32],
        };
        let mutation = |value| Document {
            id: "row".into(),
            body: serde_json::json!({"value": value}),
        };
        let mut entries = [
            (
                Mutation::Insert {
                    collection: "notes".into(),
                    document: mutation(1),
                },
                Some(receipt()),
            ),
            (
                Mutation::Insert {
                    collection: "notes".into(),
                    document: mutation(1),
                },
                Some(receipt()),
            ),
            (
                Mutation::Insert {
                    collection: "notes".into(),
                    document: mutation(9),
                },
                None,
            ),
            (
                Mutation::CompareAndSwap {
                    collection: "notes".into(),
                    document: mutation(2),
                    expected_version: 2,
                },
                None,
            ),
        ]
        .map(|(mutation, idempotency)| GroupEntry {
            scope: scope.clone(),
            priority: crate::WritePriority::Realtime,
            admitted_bytes: 1024,
            disk: None,
            _payload_charge: None,
            encoded: None,
            idempotency,
            mutations: vec![mutation],
            result: None,
        });
        let before = shard.engine.wal_commit_stats();
        let before_io = shard.engine.file_io_stats().0;
        shard.transact_group(&mut entries);
        assert!(matches!(entries[0].result, Some(Ok(_))));
        assert!(matches!(entries[1].result, Some(Ok(_))));
        assert!(matches!(entries[2].result, Some(Err(Error::Conflict))));
        assert!(matches!(entries[3].result, Some(Ok(_))));
        let after = shard.engine.wal_commit_stats();
        assert_eq!(after.groups - before.groups, 1);
        assert_eq!(after.transactions - before.transactions, 2);
        assert_eq!(
            shard.engine.file_io_stats().0.write_bytes - before_io.write_bytes,
            relay_storage_native::PAGE_SIZE as u64,
            "only the final root page belongs in the data file"
        );
        let record = shard.engine.get(&first).unwrap().unwrap();
        assert_eq!(decode_document(&record).unwrap().1, mutation(2).body);
        let page = shard
            .replay("tenant", "partition", None, EventFilter::default(), 8)
            .unwrap();
        assert_eq!(page.events.len(), 2);
        assert_ne!(page.events[0].transaction_id, page.events[1].transaction_id);
    }
}
