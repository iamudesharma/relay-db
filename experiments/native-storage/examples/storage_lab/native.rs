//! Benchmark-only schemas. SQLite and redb store the same logical records in each shard.
use std::{sync::Arc, time::Instant};

use anyhow::{Result, ensure};
use redb::{Database, Durability, ReadableDatabase, ReadableTable, TableDefinition};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use sha2::{Digest, Sha256};

use crate::io::{Counters, MeasuredFile};

pub const PARTITIONS: usize = 8;
pub const ROWS: u64 = 1_024;
pub const RETENTION: u64 = 4_096;
pub const CACHE_BYTES: usize = 8 * 1024 * 1024;
pub const PHASES: [&str; 8] = [
    "serialization",
    "begin",
    "primary",
    "secondary",
    "outbox",
    "idempotency",
    "commit",
    "allocation_probe",
];

type DocumentKey = (u64, u64);
type DocumentValue<'a> = (u8, &'a [u8]);
const DOCS: TableDefinition<DocumentKey, DocumentValue<'_>> = TableDefinition::new("documents");
const LABELS: TableDefinition<(u64, u8, u64), ()> = TableDefinition::new("secondary");
const HEADS: TableDefinition<u64, u64> = TableDefinition::new("heads");
const EVENTS: TableDefinition<(u64, u64), u64> = TableDefinition::new("outbox");
const RECEIPTS: TableDefinition<(u64, u64), &[u8]> = TableDefinition::new("receipts");

#[derive(Clone, Copy)]
pub struct Write {
    pub scope: u64,
    pub key: u64,
    pub first: u64,
    pub count: u64,
}

pub struct Profile {
    pub ns: [u64; PHASES.len()],
    pub payload: u64,
    pub allocated_pages: Option<u64>,
}

fn elapsed(clock: Instant) -> u64 {
    clock.elapsed().as_nanos() as u64
}

struct Batch {
    documents: Vec<(u64, u8, Vec<u8>)>,
    digest: [u8; 32],
    payload: u64,
}

fn prepare(job: Write) -> Result<Batch> {
    let text = "p".repeat(384);
    let mut documents = Vec::with_capacity(job.count as usize);
    let mut hash = Sha256::new();
    hash.update(job.scope.to_le_bytes());
    let mut payload = 0;
    for offset in 0..job.count {
        let id = (job.first + offset) % ROWS;
        let label = (id.wrapping_add(job.key) % 4) as u8;
        let body =
            serde_json::to_vec(&serde_json::json!({"index": id, "label": label, "text": text}))?;
        hash.update((body.len() as u64).to_le_bytes());
        hash.update(&body);
        payload += body.len() as u64;
        documents.push((id, label, body));
    }
    Ok(Batch {
        documents,
        digest: hash.finalize().into(),
        payload,
    })
}

pub enum Writer {
    Sqlite(Connection),
    Redb(Arc<Database>),
}

pub enum Reader {
    Sqlite(Connection),
    Redb(Arc<Database>),
}

pub fn open(kind: &str, dir: &std::path::Path) -> Result<(Writer, Reader, Option<Arc<Counters>>)> {
    match kind {
        "sqlite" => {
            let path = dir.join("shard.sqlite");
            let writer = Connection::open(&path)?;
            ensure!(
                writer.query_row("PRAGMA journal_mode=WAL", [], |row| row.get::<_, String>(0))?
                    == "wal"
            );
            writer.execute_batch(
                "PRAGMA synchronous=FULL;
                 PRAGMA fullfsync=ON;
                 PRAGMA checkpoint_fullfsync=ON;
                 PRAGMA cache_size=-4096;
                 CREATE TABLE documents(scope INTEGER,id INTEGER,label INTEGER,body BLOB,PRIMARY KEY(scope,id)) WITHOUT ROWID;
                 CREATE TABLE secondary(scope INTEGER,label INTEGER,id INTEGER,PRIMARY KEY(scope,label,id)) WITHOUT ROWID;
                 CREATE TABLE heads(scope INTEGER PRIMARY KEY, seq INTEGER);
                 CREATE TABLE outbox(scope INTEGER,seq INTEGER, id INTEGER,PRIMARY KEY(scope,seq)) WITHOUT ROWID;
                 CREATE TABLE receipts(scope INTEGER, key INTEGER, digest BLOB, PRIMARY KEY(scope,key)) WITHOUT ROWID;"
            )?;
            ensure!(writer.query_row("PRAGMA synchronous", [], |row| row.get::<_, i64>(0))? == 2);
            ensure!(writer.query_row("PRAGMA fullfsync", [], |row| row.get::<_, i64>(0))? == 1);
            let read = Connection::open(&path)?;
            read.execute_batch("PRAGMA cache_size=-4096; PRAGMA query_only=ON;")?;
            Ok((Writer::Sqlite(writer), Reader::Sqlite(read), None))
        }
        "redb" => {
            let (file, counters) = MeasuredFile::create(&dir.join("shard.redb"))?;
            let db = Arc::new(
                Database::builder()
                    .set_cache_size(CACHE_BYTES)
                    .create_with_backend(file)?,
            );
            let mut tx = db.begin_write()?;
            tx.set_durability(Durability::Immediate)?;
            tx.set_two_phase_commit(true);
            tx.open_table(DOCS)?;
            tx.open_table(LABELS)?;
            tx.open_table(HEADS)?;
            tx.open_table(EVENTS)?;
            tx.open_table(RECEIPTS)?;
            tx.commit()?;
            Ok((Writer::Redb(db.clone()), Reader::Redb(db), Some(counters)))
        }
        _ => anyhow::bail!("engine must be sqlite or redb"),
    }
}

impl Reader {
    pub fn point(&self, scope: u64, id: u64) -> Result<()> {
        self.record_label(scope, id)?;
        Ok(())
    }

    fn record_label(&self, scope: u64, id: u64) -> Result<u64> {
        let body = match self {
            Self::Sqlite(db) => db.query_row(
                "SELECT body FROM documents WHERE scope=?1 AND id=?2",
                params![scope as i64, id as i64],
                |row| row.get::<_, Vec<u8>>(0),
            )?,
            Self::Redb(db) => {
                let tx = db.begin_read()?;
                let table = tx.open_table(DOCS)?;
                let row = table
                    .get((scope, id))?
                    .ok_or_else(|| anyhow::anyhow!("missing record"))?;
                row.value().1.to_vec()
            }
        };
        let found: serde_json::Value = serde_json::from_slice(&body)?;
        ensure!(found["index"].as_u64() == Some(id));
        found["label"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("missing record label"))
    }

    pub fn tagged_page(&self, scope: u64, label: u8, from: u64, limit: usize) -> Result<usize> {
        let mut previous = None;
        let mut verify = |id, body: &[u8]| -> Result<()> {
            let found: serde_json::Value = serde_json::from_slice(body)?;
            ensure!(id >= from && previous.is_none_or(|last| id > last));
            ensure!(found["index"].as_u64() == Some(id));
            ensure!(found["label"].as_u64() == Some(u64::from(label)));
            previous = Some(id);
            Ok(())
        };
        let mut count = 0;
        match self {
            Self::Sqlite(db) => {
                let mut statement = db.prepare(
                    "SELECT s.id,d.body FROM secondary s JOIN documents d USING (scope,id)
                     WHERE s.scope=?1 AND s.label=?2 AND s.id>=?3 ORDER BY s.id LIMIT ?4",
                )?;
                let mut rows =
                    statement.query(params![scope as i64, label, from as i64, limit as i64])?;
                while let Some(row) = rows.next()? {
                    let id = row.get::<_, i64>(0)? as u64;
                    match row.get_ref(1)? {
                        rusqlite::types::ValueRef::Blob(body) => verify(id, body)?,
                        _ => anyhow::bail!("expected a BLOB document"),
                    }
                    count += 1;
                }
            }
            Self::Redb(db) => {
                let tx = db.begin_read()?;
                let indexes = tx.open_table(LABELS)?;
                let documents = tx.open_table(DOCS)?;
                for row in indexes
                    .range((scope, label, from)..=(scope, label, u64::MAX))?
                    .take(limit)
                {
                    let (key, _) = row?;
                    let (_, _, id) = key.value();
                    let body = documents
                        .get((scope, id))?
                        .ok_or_else(|| anyhow::anyhow!("missing indexed row"))?;
                    verify(id, body.value().1)?;
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    fn event_head(&self, scope: u64) -> Result<u64> {
        match self {
            Self::Sqlite(db) => Ok(db.query_row(
                "SELECT seq FROM heads WHERE scope=?1",
                [scope as i64],
                |row| row.get::<_, i64>(0),
            )? as u64),
            Self::Redb(db) => {
                let tx = db.begin_read()?;
                Ok(tx
                    .open_table(HEADS)?
                    .get(scope)?
                    .expect("seeded scope")
                    .value())
            }
        }
    }

    pub fn verify(&self, scope: u64) -> Result<()> {
        let (docs, indexes, events) = match self {
            Self::Sqlite(db) => {
                let docs = db.query_row(
                    "SELECT count(*) FROM documents WHERE scope=?1",
                    [scope as i64],
                    |row| row.get::<_, i64>(0),
                )?;
                let indexes = db.query_row(
                    "SELECT count(*) FROM secondary s JOIN documents d ON d.scope=s.scope AND d.id=s.id AND d.label=s.label WHERE s.scope=?1",
                    [scope as i64], |row| row.get::<_,i64>(0)
                )?;
                let total = db.query_row(
                    "SELECT count(*) FROM secondary WHERE scope=?1",
                    [scope as i64],
                    |row| row.get::<_, i64>(0),
                )?;
                ensure!(total == indexes, "orphaned secondary entry");
                let (events, min, max, head) = db.query_row(
                    "SELECT count(*), min(seq), max(seq), (SELECT seq FROM heads WHERE scope=?1) FROM outbox WHERE scope=?1",
                    [scope as i64], |row| Ok((row.get::<_,i64>(0)?, row.get::<_,i64>(1)?, row.get::<_,i64>(2)?, row.get::<_,i64>(3)?))
                )?;
                ensure!(head == max && events == max - min + 1);
                ensure!(
                    db.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0))? == "ok"
                );
                (docs as u64, indexes as u64, events as u64)
            }
            Self::Redb(db) => {
                let tx = db.begin_read()?;
                let docs = tx.open_table(DOCS)?;
                let labels = tx.open_table(LABELS)?;
                let mut indexes = 0;
                for row in labels.range((scope, 0, 0)..=(scope, u8::MAX, u64::MAX))? {
                    let (key, _) = row?;
                    let (_, label, id) = key.value();
                    ensure!(
                        docs.get((scope, id))?
                            .is_some_and(|row| row.value().0 == label)
                    );
                    indexes += 1;
                }
                let docs = docs
                    .range((scope, 0)..=(scope, u64::MAX))?
                    .try_fold(0_u64, |n, row| row.map(|_| n + 1))?;
                let head = tx
                    .open_table(HEADS)?
                    .get(scope)?
                    .expect("seeded scope has head")
                    .value();
                let events = tx.open_table(EVENTS)?;
                let mut expected = head.saturating_sub(RETENTION) + 1;
                for event in events.range((scope, 0)..=(scope, u64::MAX))? {
                    let (key, _) = event?;
                    ensure!(key.value().1 == expected, "outbox sequence gap");
                    expected += 1;
                }
                ensure!(expected == head + 1, "outbox tail missing");
                (docs, indexes, head.min(RETENTION))
            }
        };
        ensure!(docs == ROWS && indexes == docs && (ROWS..=RETENTION).contains(&events));
        Ok(())
    }
}

impl Writer {
    pub fn apply(&mut self, job: Write, probe_pages: bool) -> Result<Profile> {
        let clock = Instant::now();
        let batch = prepare(job)?;
        self.apply_encoded(job, &batch, elapsed(clock), probe_pages)
    }

    fn apply_encoded(
        &mut self,
        job: Write,
        batch: &Batch,
        serialization: u64,
        probe: bool,
    ) -> Result<Profile> {
        let mut ns = [0; PHASES.len()];
        let mut allocated_pages = None;
        ns[0] = serialization;
        match self {
            Self::Sqlite(db) => {
                let clock = Instant::now();
                let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
                ns[1] = elapsed(clock);
                let clock = Instant::now();
                let prior = tx
                    .query_row(
                        "SELECT digest FROM receipts WHERE scope=?1 AND key=?2",
                        params![job.scope as i64, job.key as i64],
                        |row| row.get::<_, Vec<u8>>(0),
                    )
                    .optional()?;
                if let Some(prior) = prior {
                    ensure!(prior == batch.digest, "idempotency conflict");
                    ns[5] = elapsed(clock);
                    return Ok(Profile {
                        ns,
                        payload: 0,
                        allocated_pages,
                    });
                }
                tx.execute(
                    "INSERT INTO receipts VALUES (?1,?2,?3)",
                    params![job.scope as i64, job.key as i64, batch.digest.as_slice()],
                )?;
                ns[5] = elapsed(clock);
                let clock = Instant::now();
                let mut head = tx
                    .query_row(
                        "SELECT seq FROM heads WHERE scope=?1",
                        [job.scope as i64],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()?
                    .unwrap_or(0);
                ns[4] += elapsed(clock);
                {
                    let mut existing =
                        tx.prepare("SELECT label FROM documents WHERE scope=?1 AND id=?2")?;
                    let mut insert =
                        tx.prepare("INSERT OR REPLACE INTO documents VALUES (?1,?2,?3,?4)")?;
                    let mut remove =
                        tx.prepare("DELETE FROM secondary WHERE scope=?1 AND label=?2 AND id=?3")?;
                    let mut secondary = tx.prepare("INSERT INTO secondary VALUES (?1,?2,?3)")?;
                    let mut event = tx.prepare("INSERT INTO outbox VALUES (?1,?2,?3)")?;
                    for (id, label, body) in &batch.documents {
                        let clock = Instant::now();
                        let old = existing
                            .query_row(params![job.scope as i64, *id as i64], |row| {
                                row.get::<_, u8>(0)
                            })
                            .optional()?;
                        insert.execute(params![job.scope as i64, *id as i64, label, body])?;
                        ns[2] += elapsed(clock);
                        let clock = Instant::now();
                        if let Some(old) = old {
                            remove.execute(params![job.scope as i64, old, *id as i64])?;
                        }
                        secondary.execute(params![job.scope as i64, label, *id as i64])?;
                        ns[3] += elapsed(clock);
                        let clock = Instant::now();
                        head += 1;
                        event.execute(params![job.scope as i64, head, *id as i64])?;
                        ns[4] += elapsed(clock);
                    }
                }
                let clock = Instant::now();
                tx.execute(
                    "INSERT OR REPLACE INTO heads VALUES (?1,?2)",
                    params![job.scope as i64, head],
                )?;
                tx.execute(
                    "DELETE FROM outbox WHERE scope=?1 AND seq<=?2",
                    params![job.scope as i64, head.saturating_sub(RETENTION as i64)],
                )?;
                ns[4] += elapsed(clock);
                let clock = Instant::now();
                tx.commit()?;
                ns[6] = elapsed(clock);
            }
            Self::Redb(db) => {
                let clock = Instant::now();
                let mut tx = db.begin_write()?;
                tx.set_durability(Durability::Immediate)?;
                tx.set_two_phase_commit(true);
                ns[1] = elapsed(clock);
                {
                    let clock = Instant::now();
                    let mut receipts = tx.open_table(RECEIPTS)?;
                    if let Some(prior) = receipts.get((job.scope, job.key))? {
                        ensure!(prior.value() == batch.digest, "idempotency conflict");
                        ns[5] = elapsed(clock);
                        return Ok(Profile {
                            ns,
                            payload: 0,
                            allocated_pages,
                        });
                    }
                    receipts.insert((job.scope, job.key), batch.digest.as_slice())?;
                    ns[5] = elapsed(clock);
                    let clock = Instant::now();
                    let mut docs = tx.open_table(DOCS)?;
                    ns[2] += elapsed(clock);
                    let clock = Instant::now();
                    let mut labels = tx.open_table(LABELS)?;
                    ns[3] += elapsed(clock);
                    let clock = Instant::now();
                    let mut events = tx.open_table(EVENTS)?;
                    let mut heads = tx.open_table(HEADS)?;
                    let mut head = heads.get(job.scope)?.map_or(0, |row| row.value());
                    let initial_head = head;
                    ns[4] += elapsed(clock);
                    for (id, label, body) in &batch.documents {
                        let clock = Instant::now();
                        let old = docs.get((job.scope, *id))?.map(|row| row.value().0);
                        docs.insert((job.scope, *id), (*label, body.as_slice()))?;
                        ns[2] += elapsed(clock);
                        let clock = Instant::now();
                        if let Some(old) = old {
                            labels.remove((job.scope, old, *id))?;
                        }
                        labels.insert((job.scope, *label, *id), ())?;
                        ns[3] += elapsed(clock);
                        let clock = Instant::now();
                        head += 1;
                        events.insert((job.scope, head), *id)?;
                        ns[4] += elapsed(clock);
                    }
                    let clock = Instant::now();
                    for seq in
                        initial_head.saturating_sub(RETENTION) + 1..=head.saturating_sub(RETENTION)
                    {
                        events.remove((job.scope, seq))?;
                    }
                    heads.insert(job.scope, head)?;
                    ns[4] += elapsed(clock);
                }
                if probe {
                    let clock = Instant::now();
                    allocated_pages = Some(tx.stats()?.allocated_pages());
                    ns[7] = elapsed(clock);
                }
                let clock = Instant::now();
                tx.commit()?;
                ns[6] = elapsed(clock);
            }
        }
        Ok(Profile {
            ns,
            payload: batch.payload,
            allocated_pages,
        })
    }

    pub fn seed(&mut self) -> Result<()> {
        for scope in 0..PARTITIONS as u64 {
            self.apply(
                Write {
                    scope,
                    key: 0,
                    first: 0,
                    count: ROWS,
                },
                false,
            )?;
        }
        Ok(())
    }
}

pub fn correctness(kind: &str) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (mut writer, reader, _) = open(kind, directory.path())?;
    writer.seed()?;
    let request = Write {
        scope: 1,
        key: 1,
        first: 64,
        count: 32,
    };
    ensure!(writer.apply(request, false)?.payload > 0);
    ensure!(writer.apply(request, false)?.payload == 0);
    ensure!(
        writer
            .apply(
                Write {
                    first: 128,
                    ..request
                },
                false
            )
            .is_err()
    );
    for scope in 0..PARTITIONS as u64 {
        reader.verify(scope)?;
        reader.point(scope, 64)?;
        ensure!(reader.tagged_page(scope, 1, 0, 16)? == 16);
    }
    Ok(())
}

pub fn fault(kind: &str) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (mut writer, reader, counters) = open(kind, directory.path())?;
    writer.seed()?;
    let acknowledged = Write {
        scope: 1,
        key: 42,
        first: 64,
        count: 8,
    };
    ensure!(writer.apply(acknowledged, false)?.payload > 0);
    let failed = Write {
        key: 43,
        first: 100,
        ..acknowledged
    };
    let failure = match &writer {
        Writer::Sqlite(db) => {
            let pages = db.query_row("PRAGMA page_count", [], |row| row.get::<_, i64>(0))?;
            db.execute_batch(&format!(
                "PRAGMA max_page_count={};
                 CREATE TABLE filler(data BLOB);
                 CREATE TRIGGER capacity_fault AFTER INSERT ON documents
                 WHEN NEW.scope=1 AND NEW.id=101 BEGIN
                     INSERT INTO filler VALUES (zeroblob(8388608));
                 END;",
                pages + 16
            ))?;
            writer
                .apply(failed, false)
                .err()
                .ok_or_else(|| anyhow::anyhow!("fault commit unexpectedly succeeded"))?
        }
        Writer::Redb(_) => {
            let counters = counters.as_ref().expect("redb has file counters");
            counters
                .fail_writes
                .store(true, std::sync::atomic::Ordering::Relaxed);
            let result = writer.apply(failed, false);
            counters
                .fail_writes
                .store(false, std::sync::atomic::Ordering::Relaxed);
            result
                .err()
                .ok_or_else(|| anyhow::anyhow!("fault commit unexpectedly succeeded"))?
        }
    };
    if kind == "sqlite" {
        let error = failure.downcast_ref::<rusqlite::Error>();
        ensure!(
            error.and_then(rusqlite::Error::sqlite_error_code)
                == Some(rusqlite::ErrorCode::DiskFull)
        );
    } else {
        let io = match (
            failure.downcast_ref::<redb::CommitError>(),
            failure.downcast_ref::<redb::StorageError>(),
        ) {
            (Some(redb::CommitError::Storage(redb::StorageError::Io(io))), _)
            | (_, Some(redb::StorageError::Io(io))) => Some(io),
            _ => None,
        };
        ensure!(
            io.is_some_and(|io| io.kind() == std::io::ErrorKind::StorageFull),
            "{failure:#}"
        );
    }
    drop(reader);
    drop(writer);
    let (mut writer, reader) = match kind {
        "sqlite" => {
            let path = directory.path().join("shard.sqlite");
            let writer = Connection::open(&path)?;
            writer.execute_batch(
                "PRAGMA synchronous=FULL; PRAGMA fullfsync=ON; DROP TRIGGER capacity_fault;",
            )?;
            (
                Writer::Sqlite(writer),
                Reader::Sqlite(Connection::open(path)?),
            )
        }
        "redb" => {
            let db = Arc::new(Database::open(directory.path().join("shard.redb"))?);
            (Writer::Redb(db.clone()), Reader::Redb(db))
        }
        _ => unreachable!(),
    };
    for scope in 0..PARTITIONS as u64 {
        reader.verify(scope)?;
    }
    ensure!(
        writer.apply(acknowledged, false)?.payload == 0,
        "acknowledged receipt did not survive"
    );
    ensure!(reader.event_head(1)? == ROWS + acknowledged.count);
    ensure!(reader.event_head(0)? == ROWS);
    ensure!(reader.record_label(1, 64)? == 2);
    ensure!(reader.record_label(0, 64)? == 0);
    ensure!(
        reader.record_label(1, 100)? == 0,
        "failed payload survived restart"
    );
    ensure!(
        writer.apply(failed, false)?.payload > 0,
        "failed receipt survived restart"
    );
    ensure!(reader.event_head(1)? == ROWS + acknowledged.count + failed.count);
    ensure!(reader.record_label(1, 100)? == 3);
    reader.verify(1)?;
    println!(
        "{}",
        serde_json::json!({
            "type":"fault","engine":kind,"sqlite_version":rusqlite::version(),
            "injection": if kind == "sqlite" {"SQLite pager limit, second row trigger"} else {"redb StorageBackend file write returns StorageFull"},
            "error":failure.to_string(),"acknowledged_receipt_survived":true,"staged_changes_rolled_back":true,
            "reopened_and_retried":true,"index_and_outbox_valid":true,"tenant_scope_isolated":true
        })
    );
    Ok(())
}
