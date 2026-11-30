//! Isolated Phase 7 storage experiment. This library has no server or catalog integration.
#![forbid(unsafe_code)]

use std::{fs::OpenOptions, ops::Bound, path::Path};

use anyhow::{Result, ensure};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

pub type Scope<'a> = (&'a str, &'a str);
type DocumentKey<'a> = (&'a str, &'a str, &'a str, &'a str);
type ReceiptKey<'a> = (&'a str, &'a str, &'a str);
type EventKey<'a> = (&'a str, &'a str, u64);

const METADATA: TableDefinition<&str, u64> = TableDefinition::new("metadata");
const DOCUMENTS: TableDefinition<DocumentKey<'_>, (i64, &str)> = TableDefinition::new("documents");
const REVISIONS: TableDefinition<Scope<'_>, i64> = TableDefinition::new("revisions");
const RECEIPTS: TableDefinition<ReceiptKey<'_>, &[u8]> = TableDefinition::new("receipts");
const OUTBOX: TableDefinition<EventKey<'_>, &str> = TableDefinition::new("events");
const FORMAT: &str = "relaydb-native-research-format";
const HEAD: &str = "outbox-head";

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Rejection {
    #[error("record already exists")]
    Conflict,
    #[error("record does not exist")]
    NotFound,
    #[error("version is stale or record is missing")]
    VersionConflict,
    #[error("idempotency key was already committed with a different batch")]
    IdempotencyConflict,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Document {
    pub id: String,
    pub body: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Record {
    pub document: Document,
    pub version: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mutation {
    Insert {
        collection: String,
        document: Document,
    },
    Update {
        collection: String,
        document: Document,
    },
    Upsert {
        collection: String,
        document: Document,
    },
    CompareAndSwap {
        collection: String,
        document: Document,
        expected_version: i64,
    },
    Delete {
        collection: String,
        id: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Operation {
    Insert,
    Update,
    Upsert,
    Delete,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    pub sequence: u64,
    pub collection: String,
    pub record_id: String,
    pub operation: Operation,
}

enum Predicate {
    Absent,
    Present,
    Any,
    Version(i64),
}

impl Mutation {
    fn parts(&self) -> (&str, &str, Option<&Value>, Predicate, Operation) {
        match self {
            Self::Insert {
                collection,
                document,
            } => (
                collection,
                &document.id,
                Some(&document.body),
                Predicate::Absent,
                Operation::Insert,
            ),
            Self::Update {
                collection,
                document,
            } => (
                collection,
                &document.id,
                Some(&document.body),
                Predicate::Present,
                Operation::Update,
            ),
            Self::Upsert {
                collection,
                document,
            } => (
                collection,
                &document.id,
                Some(&document.body),
                Predicate::Any,
                Operation::Upsert,
            ),
            Self::CompareAndSwap {
                collection,
                document,
                expected_version,
            } => (
                collection,
                &document.id,
                Some(&document.body),
                Predicate::Version(*expected_version),
                Operation::Update,
            ),
            Self::Delete { collection, id } => {
                (collection, id, None, Predicate::Present, Operation::Delete)
            }
        }
    }
}

pub struct Store(Database);

impl Store {
    /// Initialize a fresh research file, refusing to reuse an existing path.
    pub fn create(path: &Path) -> Result<Self> {
        OpenOptions::new().write(true).create_new(true).open(path)?;
        Self::initialize(Database::create(path)?)
    }

    /// Supply a fresh storage backend for profiling the same transaction path.
    pub fn create_on_empty_backend(backend: impl redb::StorageBackend) -> Result<Self> {
        ensure!(backend.len()? == 0, "the profiling backend must be empty");
        Self::initialize(Database::builder().create_with_backend(backend)?)
    }

    fn initialize(database: Database) -> Result<Self> {
        let store = Self(database);
        let mut tx = store.0.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.set_two_phase_commit(true);
        tx.open_table(METADATA)?.insert(FORMAT, 1)?;
        tx.open_table(DOCUMENTS)?;
        tx.open_table(REVISIONS)?;
        tx.open_table(RECEIPTS)?;
        tx.open_table(OUTBOX)?;
        tx.commit()?;
        Ok(store)
    }

    pub fn open(path: &Path) -> Result<Self> {
        let store = Self(Database::open(path)?);
        let read = store.0.begin_read()?;
        let meta = read.open_table(METADATA)?;
        ensure!(
            meta.get(FORMAT)?.is_some_and(|value| value.value() == 1),
            "unsupported research file format"
        );
        Ok(store)
    }

    /// Extended redb verification under exclusive access. redb can repair metadata.
    pub fn check_integrity(&mut self) -> Result<bool> {
        Ok(self.0.check_integrity()?)
    }

    /// On success the document revisions, event entries and receipt share one durable commit.
    pub fn transact(
        &self,
        scope: Scope<'_>,
        key: Option<&str>,
        mutations: &[Mutation],
    ) -> Result<()> {
        validate_scope(scope)?;
        ensure!(
            (1..=32).contains(&mutations.len()),
            "expected 1–32 mutations"
        );
        let mut prepared = Vec::with_capacity(mutations.len());
        let mut payload_bytes = 0;
        for mutation in mutations {
            let (collection, id, body, predicate, operation) = mutation.parts();
            name(collection)?;
            name(id)?;
            ensure!(
                !matches!(predicate, Predicate::Version(version) if version <= 0),
                "expected a positive record version"
            );
            let body = if let Some(body) = body {
                ensure!(body.is_object(), "document body must be a JSON object");
                let encoded = serde_json::to_string(body)?;
                ensure!(encoded.len() <= 32 * 1024, "document exceeds 32 KiB");
                payload_bytes += encoded.len();
                ensure!(payload_bytes <= 128 * 1024, "batch exceeds 128 KiB");
                Some(encoded)
            } else {
                None
            };
            prepared.push((collection, id, body, predicate, operation));
        }
        let request = if let Some(key) = key {
            name(key)?;
            let mut canonical = serde_json::to_value(mutations)?;
            canonical.sort_all_objects();
            let mut hash = Sha256::new();
            hash.update(b"relaydb:native-research:v1\0");
            hash.update(serde_json::to_vec(&canonical)?);
            Some(((scope.0, scope.1, key), <[u8; 32]>::from(hash.finalize())))
        } else {
            None
        };

        let mut tx = self.0.begin_write()?;
        tx.set_durability(Durability::Immediate)?;
        tx.set_two_phase_commit(true);
        {
            let mut receipts = tx.open_table(RECEIPTS)?;
            if let Some((receipt_key, digest)) = &request
                && let Some(saved) = receipts.get(receipt_key)?
            {
                ensure!(saved.value() == digest, Rejection::IdempotencyConflict);
                return Ok(());
            }

            let mut docs = tx.open_table(DOCUMENTS)?;
            let mut revisions = tx.open_table(REVISIONS)?;
            let mut metadata = tx.open_table(METADATA)?;
            let mut events = tx.open_table(OUTBOX)?;
            let mut revision = revisions.get(scope)?.map_or(1, |value| value.value());
            let mut sequence = metadata.get(HEAD)?.map_or(0, |value| value.value());
            for (collection, id, body, predicate, operation) in prepared {
                let storage_key = (scope.0, scope.1, collection, id);
                let current = docs.get(storage_key)?.map(|value| value.value().0);
                match predicate {
                    Predicate::Absent => ensure!(current.is_none(), Rejection::Conflict),
                    Predicate::Present => ensure!(current.is_some(), Rejection::NotFound),
                    Predicate::Version(version) => {
                        ensure!(current == Some(version), Rejection::VersionConflict)
                    }
                    Predicate::Any => {}
                }
                if let Some(body) = body {
                    revision = revision
                        .checked_add(1)
                        .ok_or_else(|| anyhow::anyhow!("revision exhausted"))?;
                    docs.insert(storage_key, (revision, body.as_str()))?;
                } else {
                    docs.remove(storage_key)?;
                }
                sequence = sequence
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("outbox sequence exhausted"))?;
                let event = Event {
                    sequence,
                    collection: collection.into(),
                    record_id: id.into(),
                    operation,
                };
                events.insert(
                    (scope.0, scope.1, sequence),
                    serde_json::to_string(&event)?.as_str(),
                )?;
            }
            metadata.insert(HEAD, sequence)?;
            revisions.insert(scope, revision)?;
            if let Some((receipt_key, digest)) = request {
                receipts.insert(receipt_key, digest.as_slice())?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    pub fn get(&self, scope: Scope<'_>, collection: &str, id: &str) -> Result<Option<Record>> {
        validate_scope(scope)?;
        name(collection)?;
        name(id)?;
        let tx = self.0.begin_read()?;
        let table = tx.open_table(DOCUMENTS)?;
        table
            .get((scope.0, scope.1, collection, id))?
            .map(|value| record(id, value.value()))
            .transpose()
    }

    pub fn list(
        &self,
        scope: Scope<'_>,
        collection: &str,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<Record>> {
        validate_scope(scope)?;
        name(collection)?;
        if let Some(id) = after {
            name(id)?;
        }
        page_limit(limit)?;
        let tx = self.0.begin_read()?;
        let table = tx.open_table(DOCUMENTS)?;
        let start = Bound::Excluded((scope.0, scope.1, collection, after.unwrap_or("")));
        let mut output = Vec::new();
        for row in table.range((start, Bound::Unbounded))?.take(limit) {
            let (key, value) = row?;
            let (tenant, partition, found_collection, id) = key.value();
            if (tenant, partition, found_collection) != (scope.0, scope.1, collection) {
                break;
            }
            output.push(record(id, value.value())?);
        }
        Ok(output)
    }

    /// Read a bounded page in shard sequence order scoped to one partition.
    pub fn replay(
        &self,
        scope: Scope<'_>,
        after_sequence: u64,
        limit: usize,
    ) -> Result<Vec<Event>> {
        validate_scope(scope)?;
        page_limit(limit)?;
        let tx = self.0.begin_read()?;
        let table = tx.open_table(OUTBOX)?;
        let start = Bound::Excluded((scope.0, scope.1, after_sequence));
        let mut output = Vec::new();
        for row in table.range((start, Bound::Unbounded))?.take(limit) {
            let (key, value) = row?;
            let (tenant, partition, _) = key.value();
            if (tenant, partition) != scope {
                break;
            }
            output.push(serde_json::from_str(value.value())?);
        }
        Ok(output)
    }
}

fn record(id: &str, value: (i64, &str)) -> Result<Record> {
    Ok(Record {
        document: Document {
            id: id.into(),
            body: serde_json::from_str(value.1)?,
        },
        version: value.0,
    })
}

fn validate_scope(scope: Scope<'_>) -> Result<()> {
    name(scope.0)?;
    name(scope.1)
}

fn name(value: &str) -> Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= 128 && !value.contains('\0'),
        "invalid identifier"
    );
    Ok(())
}

fn page_limit(limit: usize) -> Result<()> {
    ensure!((1..=100).contains(&limit), "expected page limit 1–100");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        process::{Command, Stdio},
        sync::{Arc, Barrier, mpsc},
        thread,
        time::{Duration, Instant},
    };

    const SCOPE: Scope<'static> = ("tenant", "default");

    fn insert(id: &str) -> Mutation {
        Mutation::Insert {
            collection: "notes".into(),
            document: Document {
                id: id.into(),
                body: serde_json::json!({"present": true}),
            },
        }
    }

    #[test]
    fn reader_snapshot_stays_stable_and_separate_shards_write_independently() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let first = Store::create(&directory.path().join("first.redb"))?;
        let second = Store::create(&directory.path().join("second.redb"))?;
        let snapshot = first.0.begin_read()?;
        let original = snapshot.open_table(DOCUMENTS)?;
        first.transact(SCOPE, None, &[insert("new")])?;
        assert!(
            original
                .get(("tenant", "default", "notes", "new"))?
                .is_none()
        );
        assert!(first.get(SCOPE, "notes", "new")?.is_some());

        let held = first.0.begin_write()?;
        let (finished, wait) = mpsc::channel();
        let writer = thread::spawn(move || {
            finished.send(second.transact(SCOPE, None, &[insert("independent")]))
        });
        let result = wait.recv_timeout(Duration::from_secs(5));
        held.abort()?;
        writer.join().expect("second writer did not panic").ok();
        result??;
        Ok(())
    }

    #[test]
    fn concurrent_compare_and_swap_has_one_winner() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let store = Arc::new(Store::create(&directory.path().join("shard.redb"))?);
        store.transact(SCOPE, None, &[insert("row")])?;
        let version = store.get(SCOPE, "notes", "row")?.unwrap().version;
        let start = Arc::new(Barrier::new(2));
        let writers = ["left", "right"].map(|value| {
            let start = start.clone();
            let store = store.clone();
            thread::spawn(move || {
                start.wait();
                store.transact(
                    SCOPE,
                    None,
                    &[Mutation::CompareAndSwap {
                        collection: "notes".into(),
                        document: Document {
                            id: "row".into(),
                            body: serde_json::json!({ "winner": value }),
                        },
                        expected_version: version,
                    }],
                )
            })
        });
        let results = writers.map(|worker| worker.join().expect("writer did not panic"));
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        let conflict = results.into_iter().find_map(Result::err).unwrap();
        assert_eq!(
            conflict.downcast::<Rejection>()?,
            Rejection::VersionConflict
        );
        assert_eq!(
            store.get(SCOPE, "notes", "row")?.unwrap().version,
            version + 1
        );
        assert_eq!(store.replay(SCOPE, 0, 10)?.len(), 2);
        Ok(())
    }

    #[test]
    fn killed_writer_recovers_last_commit_and_discards_uncommitted_state() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let database = directory.path().join("shard.redb");
        let ready = directory.path().join("ready");
        drop(Store::create(&database)?);
        let mut child = Command::new(std::env::current_exe()?)
            .args(["--ignored", "--exact", "tests::writer_child"])
            .env("RELAYDB_RESEARCH_DB", &database)
            .env("RELAYDB_RESEARCH_READY", &ready)
            .stdout(Stdio::null())
            .spawn()?;

        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready.is_file() && child.try_wait()?.is_none() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        if child.try_wait()?.is_none() {
            child.kill()?;
        }
        assert!(!child.wait()?.success() && ready.is_file());

        let store = Store::open(&database)?;
        assert!(store.get(SCOPE, "notes", "committed")?.is_some());
        assert!(store.get(SCOPE, "notes", "uncommitted")?.is_none());
        store.transact(SCOPE, Some("one"), &[insert("committed")])?;
        let events = store.replay(SCOPE, 0, 10)?;
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].record_id, "committed");
        Ok(())
    }

    #[test]
    #[ignore = "spawned and killed by the recovery test"]
    fn writer_child() -> Result<()> {
        let path = std::env::var_os("RELAYDB_RESEARCH_DB").unwrap();
        let ready = std::env::var_os("RELAYDB_RESEARCH_READY").unwrap();
        let store = Store::open(Path::new(&path))?;
        store.transact(SCOPE, Some("one"), &[insert("committed")])?;
        let tx = store.0.begin_write()?;
        let mut table = tx.open_table(DOCUMENTS)?;
        table.insert(("tenant", "default", "notes", "uncommitted"), (99, "{}"))?;
        std::fs::write(ready, b"ready")?;
        thread::sleep(Duration::from_secs(15));
        anyhow::bail!("subprocess must be killed before exiting")
    }
}
