//! Experimental `relay-storage-native` adapter for RelayDB's storage traits.
//!
//! The adapter stores documents, revision counters, idempotency receipts and
//! durable change events in one native B+tree. All writes for a partition
//! transaction, including its outbox records, are one native batch commit.
//! Voice, memory and SQL methods return an explicit unsupported error; the
//! runtime keeps using SQLite unless a caller selects this adapter.

use std::{collections::HashMap, fs::OpenOptions, path::Path, sync::Arc};

use relay_storage_native::{
    CommitOptions, Engine, Error as NativeError, PreparedTransaction, Priority, WriteBatch,
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    AlignmentPoint, ChangeEvent, CommitReceipt, Document, Error, EventFilter, EventPage,
    MemoryRequest, MemoryResult, Mutation, Result, SessionFence, ShardId, SqlRows, SqlValue,
    StreamCursor, VersionedDocument, VoiceAction, VoiceResult, VoiceSession, VoiceTurn,
    credentials::unix_seconds,
    storage::{GroupEntry, Idempotency, Scope, ShardReader, ShardWriter},
    voice::Gate,
    voice::SessionCoordinator,
};

const TAG_DOCUMENT: u8 = 1;
const TAG_EVENT: u8 = 2;
const TAG_HEAD: u8 = 3;
const TAG_FLOOR: u8 = 4;
const TAG_REVISION: u8 = 5;
const TAG_IDEMPOTENCY: u8 = 6;
const TAG_GENERATION: u8 = 7;
const TAG_RETENTION: u8 = 8;
const DEFAULT_RETENTION: u64 = 4096;

/// One native engine acting as a physical RelayDB shard.
#[derive(Clone)]
pub struct NativeShard {
    shard: ShardId,
    engine: Arc<Engine>,
    _lock: Arc<std::fs::File>,
}

impl NativeShard {
    pub fn open(path: &Path, shard: ShardId) -> Result<Self> {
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
        let engine = Arc::new(Engine::open(path).map_err(|error| match error {
            NativeError::Io(ref io) if io.kind() == std::io::ErrorKind::WouldBlock => {
                Error::DataDirInUse
            }
            _ => map_native(error),
        })?);
        let native = Self {
            shard,
            engine,
            _lock: Arc::new(lock),
        };
        if native.generation()?.is_none() {
            let key = generation_key();
            let mut value = [0u8; 16];
            getrandom::fill(&mut value).map_err(|_| Error::Random)?;
            let mut batch = WriteBatch::new();
            batch.expect(key.clone(), None);
            batch.put(key, hex::encode(value).into_bytes());
            match native
                .engine
                .commit(batch, CommitOptions::new(Priority::Bulk, "system"))
            {
                Ok(_) | Err(NativeError::Conflict) => {}
                Err(error) => return Err(map_native(error)),
            }
        }
        Ok(native)
    }

    pub fn engine(&self) -> &Arc<Engine> {
        &self.engine
    }

    pub fn shard_id(&self) -> ShardId {
        self.shard
    }

    fn generation(&self) -> Result<Option<String>> {
        match self.engine.get(&generation_key()).map_err(map_native)? {
            Some(bytes) => {
                Ok(Some(String::from_utf8(bytes).map_err(|_| {
                    Error::Layout("native generation is not UTF-8".into())
                })?))
            }
            None => Ok(None),
        }
    }

    fn stream_id(&self, scope: &Scope, generation: &str) -> String {
        let mut digest = Sha256::new();
        digest.update(generation.as_bytes());
        digest.update(scope.tenant.as_bytes());
        digest.update([0]);
        digest.update(scope.partition.as_bytes());
        hex::encode(digest.finalize())
    }

    pub fn get(
        &self,
        tenant: &str,
        partition: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Document>> {
        Ok(self
            .read_versioned(&scope(tenant, partition), collection, id)?
            .map(|record| record.document))
    }

    pub fn get_versioned(
        &self,
        tenant: &str,
        partition: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<VersionedDocument>> {
        self.read_versioned(&scope(tenant, partition), collection, id)
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.engine.checkpoint().map_err(map_native)
    }

    pub fn event_head(&self, tenant: &str, partition: &str) -> Result<StreamCursor> {
        let scope = scope(tenant, partition);
        let generation = self
            .generation()?
            .ok_or_else(|| Error::Layout("native shard has no generation".into()))?;
        let stream_id = self.stream_id(&scope, &generation);
        let snapshot = self.engine.snapshot();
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
        Ok(self
            .list_versioned(&scope(tenant, partition), collection, after, limit)?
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
        let idempotency = idempotency_key.map(|key| {
            let mut canonical = serde_json::to_value(&mutations).expect("mutations serialize");
            canonical.sort_all_objects();
            let mut digest = Sha256::new();
            digest.update(b"relaydb:transaction:v1\0");
            digest.update(serde_json::to_vec(&canonical).expect("canonical JSON"));
            Idempotency {
                key: key.to_string(),
                fingerprint: digest.finalize().into(),
            }
        });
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
    }

    fn read_document(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<Option<(i64, Value)>> {
        let snapshot = self.engine.snapshot();
        let Some(bytes) = snapshot
            .get(&document_key(scope, collection, id))
            .map_err(map_native)?
        else {
            return Ok(None);
        };
        decode_document(&bytes).map(Some)
    }

    fn read_versioned(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
    ) -> Result<Option<VersionedDocument>> {
        Ok(self
            .read_document(scope, collection, id)?
            .map(|(version, body)| VersionedDocument {
                document: Document {
                    id: id.to_string(),
                    body,
                },
                version,
            }))
    }

    fn list_versioned(
        &self,
        scope: &Scope,
        collection: &str,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<VersionedDocument>> {
        if !(1..=crate::storage::MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::Invalid("page limit must be 1–100"));
        }
        let snapshot = self.engine.snapshot();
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
        let rows = snapshot
            .range(Some(&start), end.as_deref(), limit as usize)
            .map_err(map_native)?;
        let mut output = Vec::with_capacity(rows.len());
        for (key, value) in rows {
            let id = key[document_prefix(scope, collection).len()..].to_vec();
            let id = String::from_utf8(id)
                .map_err(|_| Error::Layout("stored document id is not UTF-8".into()))?;
            let (version, body) = decode_document(&value)?;
            output.push(VersionedDocument {
                document: Document { id, body },
                version,
            });
        }
        Ok(output)
    }

    fn transact_core(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
    ) -> Result<CommitReceipt> {
        if mutations.is_empty() || mutations.len() > 32 {
            return Err(Error::Invalid("transaction must contain 1–32 mutations"));
        }
        let mut last = Error::Conflict;
        for _ in 0..8 {
            match self.transact_once(scope, mutations, idempotency) {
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
    ) -> Result<CommitReceipt> {
        let snapshot = self.engine.snapshot();
        let (batch, receipt) = self.prepare(
            scope,
            mutations,
            idempotency,
            |key| snapshot.get(key).map_err(map_native),
            true,
        )?;
        if let Some(batch) = batch {
            self.engine
                .commit(
                    batch,
                    CommitOptions::new(Priority::Realtime, scope.tenant.clone()),
                )
                .map_err(map_native)?;
        }
        Ok(receipt)
    }

    fn prepare(
        &self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
        get: impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
        check_snapshot: bool,
    ) -> Result<(Option<WriteBatch>, CommitReceipt)> {
        if mutations.is_empty() || mutations.len() > 32 {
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
            return Ok((None, receipt));
        }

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
        if check_snapshot {
            batch.expect(revision_key.clone(), revision_bytes);
            batch.expect(head_key.clone(), head_bytes);
            if let Some(key) = &idem_key {
                batch.expect(key.clone(), None);
            }
        }

        let mut version = revision;
        let mut events = Vec::with_capacity(mutations.len());
        let transaction_id = random_hex()?;
        let occurred_at_ms = unix_seconds()? as i64 * 1000;
        let mut head_next = head;
        let mut working: HashMap<Vec<u8>, Option<(i64, crate::events::Labels)>> = HashMap::new();
        for mutation in mutations {
            let (collection, id, operation, body) = match mutation {
                Mutation::Insert {
                    collection,
                    document,
                } => (collection, &document.id, "insert", Some(&document.body)),
                Mutation::Update {
                    collection,
                    document,
                } => (collection, &document.id, "update", Some(&document.body)),
                Mutation::Upsert {
                    collection,
                    document,
                } => (collection, &document.id, "upsert", Some(&document.body)),
                Mutation::CompareAndSwap {
                    collection,
                    document,
                    ..
                } => (collection, &document.id, "update", Some(&document.body)),
                Mutation::Delete { collection, id } => (collection, id, "delete", None),
            };
            let key = document_key(scope, collection, id);
            let current =
                match working.remove(&key) {
                    Some(value) => value,
                    None if matches!(mutation, Mutation::Upsert { .. }) => None,
                    None => {
                        let saved = get(&key)?;
                        let current = saved.as_deref().map(decode_document).transpose()?.map(
                            |(version, doc)| (version, crate::events::Labels::from_body(&doc)),
                        );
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
            let labels = if let Some(body) = body {
                version += 1;
                batch.put(key.clone(), encode_document(version, body)?);
                let labels = crate::events::Labels::from_body(body);
                working.insert(key, Some((version, labels.clone())));
                labels
            } else {
                batch.delete(key.clone());
                working.insert(key, None);
                current.map(|(_, labels)| labels).unwrap_or_default()
            };
            head_next += 1;
            let event = ChangeEvent {
                event_id: random_hex()?,
                tenant_id: scope.tenant.clone(),
                partition_id: scope.partition.clone(),
                shard_id: self.shard,
                occurred_at_ms,
                schema_version: 2,
                transaction_id: transaction_id.clone(),
                sequence: head_next as i64,
                collection: collection.clone(),
                record_id: id.clone(),
                operation: operation.into(),
                conversation_id: labels.conversation_id,
                topic: labels.topic,
            };
            events.push(event);
        }
        for event in &events {
            batch.put(
                event_key(scope, event.sequence as u64),
                serde_json::to_vec(event)?,
            );
        }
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
                batch.delete(event_key(scope, sequence));
            }
            batch.put(floor_key, new_floor.to_be_bytes().to_vec());
        }

        let receipt = CommitReceipt { committed: true };
        if let (Some(key), Some(request)) = (idem_key, idempotency) {
            let mut value = request.fingerprint.to_vec();
            value.extend_from_slice(serde_json::to_vec(&receipt)?.as_slice());
            batch.put(key, value);
        }
        Ok((Some(batch), receipt))
    }

    fn replay_core(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<EventPage> {
        if !(1..=crate::storage::MAX_PAGE_ROWS).contains(&limit) {
            return Err(Error::Invalid("page limit must be 1–100"));
        }
        let generation = self
            .generation()?
            .ok_or_else(|| Error::Layout("native shard has no generation".into()))?;
        let stream_id = self.stream_id(scope, &generation);
        let snapshot = self.engine.snapshot();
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
        let mut cursor = StreamCursor {
            shard_id: self.shard,
            generation,
            stream_id,
            sequence: head as i64,
        };
        if tail {
            return Ok(EventPage {
                events: Vec::new(),
                cursor,
                has_more: false,
            });
        }
        let sequence = match after {
            Some(after) => {
                if after.shard_id != cursor.shard_id
                    || after.generation != cursor.generation
                    || after.stream_id != cursor.stream_id
                    || !(floor..=head).contains(&(after.sequence.max(0) as u64))
                    || after.sequence < 0
                {
                    return Err(Error::ResyncRequired);
                }
                after.sequence as u64
            }
            None if floor == 0 => 0,
            None => return Err(Error::ResyncRequired),
        };
        if sequence >= head {
            return Ok(EventPage {
                events: Vec::new(),
                cursor,
                has_more: false,
            });
        }
        let prefix = event_prefix(scope);
        let mut start = prefix.clone();
        start.extend_from_slice(&(sequence + 1).to_be_bytes());
        let end = prefix_end(&prefix);
        let rows = snapshot
            .range(Some(&start), end.as_deref(), 4096)
            .map_err(map_native)?;
        let mut events = Vec::new();
        let mut has_more = false;
        for (_, value) in rows {
            let event: ChangeEvent = serde_json::from_slice(&value)?;
            if filter
                .collection
                .as_ref()
                .is_some_and(|value| *value != event.collection)
                || filter
                    .record_id
                    .as_ref()
                    .is_some_and(|value| *value != event.record_id)
                || filter
                    .conversation_id
                    .as_ref()
                    .is_some_and(|value| Some(value) != event.conversation_id.as_ref())
                || filter
                    .topic
                    .as_ref()
                    .is_some_and(|value| Some(value) != event.topic.as_ref())
            {
                continue;
            }
            if events.len() == limit as usize {
                has_more = true;
                break;
            }
            events.push(event);
        }
        if has_more {
            cursor.sequence = events.last().map_or(head as i64, |event| event.sequence);
        }
        Ok(EventPage {
            events,
            cursor,
            has_more,
        })
    }
}

impl ShardReader for NativeShard {
    fn search_memory(&self, _: &Scope, _: MemoryRequest) -> Result<MemoryResult> {
        Err(Error::Invalid(
            "memory is not implemented by the experimental native adapter",
        ))
    }

    fn get(&self, scope: &Scope, collection: &str, id: &str) -> Result<Option<VersionedDocument>> {
        self.read_versioned(scope, collection, id)
    }

    fn list(
        &self,
        scope: &Scope,
        collection: &str,
        after_id: &str,
        limit: u32,
    ) -> Result<Vec<VersionedDocument>> {
        self.list_versioned(
            scope,
            collection,
            (!after_id.is_empty()).then_some(after_id),
            limit,
        )
    }

    fn replay(
        &self,
        scope: &Scope,
        after: Option<&StreamCursor>,
        filter: &EventFilter,
        limit: u32,
        tail: bool,
    ) -> Result<EventPage> {
        self.replay_core(scope, after, filter, limit, tail)
    }

    fn voice_read(&self, _: &Scope, _: VoiceAction) -> Result<VoiceResult> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_lease(&self, _: &Scope, _: &SessionFence, _: Option<&str>) -> Result<Option<u64>> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_session(&self, _: &Scope, _: &str) -> Result<VoiceSession> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_check_transition(
        &self,
        _: &Scope,
        _: &SessionFence,
        _: &str,
        _: Option<u32>,
    ) -> Result<Option<SessionFence>> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_turn(&self, _: &Scope, _: &SessionFence) -> Result<Option<VoiceTurn>> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn query(&mut self, _: &str, _: &[SqlValue], _: u32) -> Result<SqlRows> {
        Err(Error::Invalid(
            "SQL is not implemented by the experimental native adapter",
        ))
    }
}

impl ShardWriter for NativeShard {
    fn write_memory(&mut self, _: &Scope, _: MemoryRequest) -> Result<MemoryResult> {
        Err(Error::Invalid(
            "memory is not implemented by the experimental native adapter",
        ))
    }

    fn voice_action(
        &mut self,
        _: &Scope,
        _: VoiceAction,
        _: &SessionCoordinator,
    ) -> Result<VoiceResult> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_open(&mut self, _: &Scope, _: &str, _: &str, _: u64) -> Result<VoiceSession> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_advance(
        &mut self,
        _: &Scope,
        _: &SessionFence,
        _: &str,
        _: bool,
        _: Option<&str>,
        _: Option<u32>,
    ) -> Result<SessionFence> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn voice_commit(
        &mut self,
        _: &Scope,
        _: &SessionFence,
        _: &VoiceTurn,
        _: &Gate,
        _: Option<&str>,
        _: Option<&[AlignmentPoint]>,
    ) -> Result<()> {
        Err(Error::Invalid(
            "voice is not implemented by the experimental native adapter",
        ))
    }

    fn transact(
        &mut self,
        scope: &Scope,
        mutations: &[Mutation],
        idempotency: Option<&Idempotency>,
    ) -> Result<CommitReceipt> {
        self.transact_core(scope, mutations, idempotency)
    }
    fn native_group_counters(&self) -> [u64; 10] {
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
            let estimate = entry
                .admitted_bytes
                .saturating_mul(2)
                .saturating_add(24 * 1024);
            let options = CommitOptions::new(Priority::Realtime, scope.tenant.clone());
            requests.push(PreparedTransaction::new(
                options,
                estimate,
                move |view| match shard.prepare(
                    &scope,
                    &mutations,
                    idempotency.as_ref(),
                    |key| view.get(key).map_err(map_native),
                    false,
                ) {
                    Ok((batch, receipt)) => {
                        let _ = send.send(Ok(receipt));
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
                (Some(result), Ok(_)) => result,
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

fn push_text(buffer: &mut Vec<u8>, text: &str) {
    buffer.extend_from_slice(&(text.len() as u16).to_le_bytes());
    buffer.extend_from_slice(text.as_bytes());
}

fn scoped(tag: u8, scope: &Scope) -> Vec<u8> {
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

fn document_key(scope: &Scope, collection: &str, id: &str) -> Vec<u8> {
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

fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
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
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    Ok(hex::encode(bytes))
}

fn map_native(error: NativeError) -> Error {
    match error {
        NativeError::Io(error) => Error::Io(error),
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
            admitted_bytes: 1024,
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
