//! Three-engine storage comparison lab: SQLite, redb and RelayDB Native.
//!
//! All engines use a 384-byte value, the same logical key space, durable
//! commits (SQLite WAL/FULL, redb immediate, native WAL sync), an 8 MiB page
//! cache budget and one ordered key/value table.
#[path = "native_lab/phase81.rs"]
mod phase81;

use std::{
    hint::black_box,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Result, ensure};
use redb::{
    Database, Durability, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction,
};
use relay_storage_native::{CommitOptions, Config, Engine, Priority, WriteBatch};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};

const KEY_BYTES: usize = 22;
const VALUE_BYTES: usize = 384;
const KV: TableDefinition<&str, &[u8]> = TableDefinition::new("kv");

#[derive(Clone, Copy, Debug)]
enum Kind {
    Sqlite,
    Redb,
    Native,
}

impl Kind {
    fn parse(value: &str) -> Result<Self> {
        Ok(match value {
            "sqlite" => Self::Sqlite,
            "redb" => Self::Redb,
            "native" => Self::Native,
            _ => anyhow::bail!("unknown engine"),
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            Self::Redb => "redb",
            Self::Native => "native",
        }
    }
}

fn key(index: u64) -> String {
    format!("key-{index:012}")
}

fn value(seed: u64) -> Vec<u8> {
    let mut bytes = vec![b'p'; VALUE_BYTES];
    bytes[..8].copy_from_slice(&seed.to_le_bytes());
    bytes
}

#[derive(Default)]
struct Latencies(Vec<u64>);

impl Latencies {
    fn push(&mut self, elapsed: Duration) {
        self.0.push(elapsed.as_nanos() as u64);
    }

    fn report(mut self, operations: u64, seconds: f64) -> Value {
        self.0.sort_unstable();
        let percentile = |pct: usize| {
            (!self.0.is_empty())
                .then(|| self.0[(self.0.len() * pct).div_ceil(100) - 1] as f64 / 1_000.0)
        };
        json!({
            "operations": operations,
            "operations_per_second": operations as f64 / seconds,
            "p50_us": percentile(50),
            "p95_us": percentile(95),
            "p99_us": percentile(99),
            "max_us": self.0.last().map(|ns| *ns as f64 / 1_000.0),
        })
    }
}

struct Sqlite {
    connection: Connection,
    path: PathBuf,
}

impl Sqlite {
    fn open(directory: &Path) -> Result<Self> {
        let path = directory.join("sqlite.db");
        let connection = Connection::open(&path)?;
        connection.busy_timeout(Duration::from_secs(2))?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.execute_batch(
            "PRAGMA synchronous = FULL; PRAGMA fullfsync = ON;
             PRAGMA checkpoint_fullfsync = ON; PRAGMA cache_size = -8192;
             CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v BLOB NOT NULL) WITHOUT ROWID;",
        )?;
        Ok(Self { connection, path })
    }

    fn seed(&mut self, rows: u64) -> Result<()> {
        let mut index = 0;
        while index < rows {
            let count = (rows - index).min(128);
            let transaction = self.connection.transaction()?;
            {
                let mut statement = transaction.prepare("INSERT INTO kv VALUES (?1, ?2)")?;
                for offset in 0..count {
                    let id = index + offset;
                    statement.execute(params![key(id), value(id)])?;
                }
            }
            transaction.commit()?;
            index += count;
        }
        Ok(())
    }

    fn put_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let transaction = self.connection.transaction()?;
        {
            let mut statement = transaction.prepare("INSERT OR REPLACE INTO kv VALUES (?1, ?2)")?;
            for offset in 0..count {
                statement.execute(params![key(first + offset), value(first + offset)])?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<bool> {
        let mut statement = self
            .connection
            .prepare_cached("SELECT v FROM kv WHERE k = ?1")?;
        let value = statement
            .query_row([key], |row| row.get::<_, Vec<u8>>(0))
            .optional()?;
        Ok(black_box(value).is_some())
    }

    fn range(&self, start: &str, limit: usize) -> Result<usize> {
        let mut statement = self
            .connection
            .prepare_cached("SELECT k,v FROM kv WHERE k >= ?1 ORDER BY k LIMIT ?2")?;
        let rows = statement
            .query_map(params![start, limit as i64], |row| {
                Ok((
                    row.get::<_, String>(0)?.into_bytes(),
                    row.get::<_, Vec<u8>>(1)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(black_box(rows).len())
    }

    fn delete_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let transaction = self.connection.transaction()?;
        {
            let mut statement = transaction.prepare("DELETE FROM kv WHERE k = ?1")?;
            for offset in 0..count {
                statement.execute([key(first + offset)])?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn bytes(&self) -> u64 {
        file_bytes(&self.path)
            + file_bytes(&path_with_suffix(&self.path, "-wal"))
            + file_bytes(&path_with_suffix(&self.path, "-shm"))
    }
}

struct Redb {
    database: Database,
    path: PathBuf,
}

impl Redb {
    fn begin_write(database: &Database) -> Result<WriteTransaction> {
        let mut transaction = database.begin_write()?;
        transaction.set_durability(Durability::Immediate)?;
        transaction.set_two_phase_commit(true);
        Ok(transaction)
    }

    fn open(directory: &Path) -> Result<Self> {
        let path = directory.join("redb.db");
        let database = Database::builder()
            .set_cache_size(8 * 1024 * 1024)
            .create(&path)?;
        {
            let transaction = Self::begin_write(&database)?;
            {
                let _table = transaction.open_table(KV)?;
            }
            transaction.commit()?;
        }
        Ok(Self { database, path })
    }

    fn seed(&mut self, rows: u64) -> Result<()> {
        let mut index = 0;
        while index < rows {
            let count = (rows - index).min(128);
            let transaction = Self::begin_write(&self.database)?;
            {
                let mut table = transaction.open_table(KV)?;
                for offset in 0..count {
                    let id = index + offset;
                    table.insert(key(id).as_str(), value(id).as_slice())?;
                }
            }
            transaction.commit()?;
            index += count;
        }
        Ok(())
    }

    fn put_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let transaction = Self::begin_write(&self.database)?;
        {
            let mut table = transaction.open_table(KV)?;
            for offset in 0..count {
                table.insert(
                    key(first + offset).as_str(),
                    value(first + offset).as_slice(),
                )?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<bool> {
        let read = self.database.begin_read()?;
        let table = read.open_table(KV)?;
        let value = table.get(key)?.map(|entry| entry.value().to_vec());
        Ok(black_box(value).is_some())
    }

    fn range(&self, start: &str, limit: usize) -> Result<usize> {
        let read = self.database.begin_read()?;
        let table = read.open_table(KV)?;
        let mut rows = Vec::with_capacity(limit);
        for entry in table.range(start..)?.take(limit) {
            let (key, value) = entry?;
            rows.push((key.value().as_bytes().to_vec(), value.value().to_vec()));
        }
        Ok(black_box(rows).len())
    }

    fn delete_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let transaction = Self::begin_write(&self.database)?;
        {
            let mut table = transaction.open_table(KV)?;
            for offset in 0..count {
                table.remove(key(first + offset).as_str())?;
            }
        }
        transaction.commit()?;
        Ok(())
    }

    fn bytes(&self) -> u64 {
        file_bytes(&self.path)
    }
}

struct Native {
    engine: Engine,
    path: PathBuf,
}

impl Native {
    fn open(directory: &Path) -> Result<Self> {
        let path = directory.join("native.db");
        let config = Config {
            cache_pages: 2048,
            ..Config::default()
        };
        Ok(Self {
            engine: Engine::open_with_config(&path, config)?,
            path,
        })
    }

    fn seed(&mut self, rows: u64) -> Result<()> {
        let mut index = 0;
        while index < rows {
            let count = (rows - index).min(128);
            let mut batch = WriteBatch::new();
            for offset in 0..count {
                let id = index + offset;
                batch.put(key(id).into_bytes(), value(id));
            }
            self.engine
                .commit(batch, CommitOptions::new(Priority::Bulk, "seed"))?;
            index += count;
        }
        Ok(())
    }

    fn put_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let mut batch = WriteBatch::new();
        for offset in 0..count {
            batch.put(key(first + offset).into_bytes(), value(first + offset));
        }
        self.engine
            .commit(batch, CommitOptions::new(Priority::Realtime, "load"))?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<bool> {
        Ok(black_box(self.engine.get(key.as_bytes())?).is_some())
    }

    fn range(&self, start: &str, limit: usize) -> Result<usize> {
        Ok(black_box(self.engine.range(Some(start.as_bytes()), None, limit)?).len())
    }

    fn delete_batch(&mut self, first: u64, count: u64) -> Result<()> {
        let mut batch = WriteBatch::new();
        for offset in 0..count {
            batch.delete(key(first + offset).into_bytes());
        }
        self.engine
            .commit(batch, CommitOptions::new(Priority::Realtime, "load"))?;
        Ok(())
    }

    fn bytes(&self) -> u64 {
        file_bytes(&self.path) + file_bytes(&path_with_suffix(&self.path, "-wal"))
    }
}

fn path_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_os_string();
    value.push(suffix);
    PathBuf::from(value)
}

fn file_bytes(path: &Path) -> u64 {
    std::fs::metadata(path).map(|meta| meta.len()).unwrap_or(0)
}

fn compare_sqlite(directory: &Path, rows: u64, samples: u64) -> Result<Value> {
    let mut engine = Sqlite::open(directory)?;
    engine.seed(rows)?;
    let (single, single_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let id = rows + index;
            let start = Instant::now();
            engine.put_batch(id, 1)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (batch, batch_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let first = rows + samples + index * 32;
            let start = Instant::now();
            engine.put_batch(first, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (read, read_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let begin = Instant::now();
            ensure!(engine.get(&key((index * 7919) % rows))?);
            latencies.push(begin.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (scan, scan_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 64).max(1) {
            let start = Instant::now();
            let count = engine.range(&key((index * 131) % rows), 100)?;
            ensure!(count > 0);
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (delete, delete_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let start = Instant::now();
            engine.delete_batch(rows + samples + index * 32, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let logical = (rows * (KEY_BYTES + VALUE_BYTES) as u64) as f64;
    Ok(json!({
        "engine":"sqlite",
        "single": single.report(samples, single_seconds),
        "batch_32": batch.report((samples / 32).max(1) * 32, batch_seconds),
        "point_read": read.report(samples, read_seconds),
        "range_100": scan.report((samples / 64).max(1), scan_seconds),
        "delete_32": delete.report((samples / 32).max(1) * 32, delete_seconds),
        "file_bytes": engine.bytes(),
        "logical_bytes": logical,
        "amplification": engine.bytes() as f64 / logical,
    }))
}

fn compare_redb(directory: &Path, rows: u64, samples: u64) -> Result<Value> {
    let mut engine = Redb::open(directory)?;
    engine.seed(rows)?;
    let (single, single_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let id = rows + index;
            let start = Instant::now();
            engine.put_batch(id, 1)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (batch, batch_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let first = rows + samples + index * 32;
            let start = Instant::now();
            engine.put_batch(first, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (read, read_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let start = Instant::now();
            ensure!(engine.get(&key((index * 7919) % rows))?);
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (scan, scan_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 64).max(1) {
            let start = Instant::now();
            let count = engine.range(&key((index * 131) % rows), 100)?;
            ensure!(count > 0);
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (delete, delete_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let start = Instant::now();
            engine.delete_batch(rows + samples + index * 32, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let logical = (rows * (KEY_BYTES + VALUE_BYTES) as u64) as f64;
    Ok(json!({
        "engine":"redb",
        "single": single.report(samples, single_seconds),
        "batch_32": batch.report((samples / 32).max(1) * 32, batch_seconds),
        "point_read": read.report(samples, read_seconds),
        "range_100": scan.report((samples / 64).max(1), scan_seconds),
        "delete_32": delete.report((samples / 32).max(1) * 32, delete_seconds),
        "file_bytes": engine.bytes(),
        "logical_bytes": logical,
        "amplification": engine.bytes() as f64 / logical,
    }))
}

fn compare_native(directory: &Path, rows: u64, samples: u64) -> Result<Value> {
    let mut engine = Native::open(directory)?;
    engine.seed(rows)?;
    let (single, single_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let id = rows + index;
            let start = Instant::now();
            engine.put_batch(id, 1)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (batch, batch_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let first = rows + samples + index * 32;
            let start = Instant::now();
            engine.put_batch(first, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (read, read_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..samples {
            let start = Instant::now();
            let k = key((index * 7919) % rows);
            if !engine.get(&k)? {
                anyhow::bail!(
                    "native missing {k} at seq {} stats {:?}",
                    engine.engine.sequence(),
                    engine.engine.stats()
                );
            }
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (scan, scan_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 64).max(1) {
            let start = Instant::now();
            let count = engine.range(&key((index * 131) % rows), 100)?;
            ensure!(count > 0);
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let (delete, delete_seconds) = {
        let mut latencies = Latencies::default();
        let began = Instant::now();
        for index in 0..(samples / 32).max(1) {
            let start = Instant::now();
            engine.delete_batch(rows + samples + index * 32, 32)?;
            latencies.push(start.elapsed());
        }
        (latencies, began.elapsed().as_secs_f64())
    };
    let logical = (rows * (KEY_BYTES + VALUE_BYTES) as u64) as f64;
    Ok(json!({
        "engine":"native",
        "single": single.report(samples, single_seconds),
        "batch_32": batch.report((samples / 32).max(1) * 32, batch_seconds),
        "point_read": read.report(samples, read_seconds),
        "range_100": scan.report((samples / 64).max(1), scan_seconds),
        "delete_32": delete.report((samples / 32).max(1) * 32, delete_seconds),
        "file_bytes": engine.bytes(),
        "logical_bytes": logical,
        "amplification": engine.bytes() as f64 / logical,
    }))
}

fn compare(rows: u64, samples: u64, engines: &[Kind]) -> Result<()> {
    let root = tempfile::tempdir()?;
    for &kind in engines {
        let directory = root.path().join(kind.name());
        std::fs::create_dir(&directory)?;
        let report = match kind {
            Kind::Sqlite => compare_sqlite(&directory, rows, samples)?,
            Kind::Redb => compare_redb(&directory, rows, samples)?,
            Kind::Native => compare_native(&directory, rows, samples)?,
        };
        println!(
            "{}",
            serde_json::to_string(&json!({
                "type":"native_compare","rows":rows,"samples":samples,"result":report
            }))?
        );
    }
    Ok(())
}

fn group(
    kind: Kind,
    threads: usize,
    per_thread: u64,
    group_limit: Option<usize>,
    group_delay_us: u64,
) -> Result<()> {
    ensure!(threads > 0 && per_thread > 0);
    if let Some(limit) = group_limit {
        ensure!(matches!(kind, Kind::Native) && (1..=128).contains(&limit));
    }
    let root = tempfile::tempdir()?;
    let directory = root.path().join(kind.name());
    std::fs::create_dir(&directory)?;
    let mut handles = Vec::new();
    let mut measured_engine = None;
    let began = Instant::now();
    match kind {
        Kind::Sqlite => {
            let engine = Arc::new(Mutex::new(Sqlite::open(&directory)?));
            for thread in 0..threads {
                let engine = engine.clone();
                handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                    let mut latencies = Vec::new();
                    for index in 0..per_thread {
                        let id = thread as u64 * per_thread + index;
                        let start = Instant::now();
                        let mut guard = engine.lock().unwrap();
                        guard.put_batch(id, 1)?;
                        latencies.push(start.elapsed().as_nanos() as u64);
                    }
                    Ok(latencies)
                }));
            }
        }
        Kind::Redb => {
            let engine = Arc::new(Redb::open(&directory)?);
            for thread in 0..threads {
                let engine = engine.clone();
                handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                    let mut latencies = Vec::new();
                    for index in 0..per_thread {
                        let id = thread as u64 * per_thread + index;
                        let start = Instant::now();
                        let transaction = Redb::begin_write(&engine.database)?;
                        {
                            let mut table = transaction.open_table(KV)?;
                            table.insert(key(id).as_str(), value(id).as_slice())?;
                        }
                        transaction.commit()?;
                        latencies.push(start.elapsed().as_nanos() as u64);
                    }
                    Ok(latencies)
                }));
            }
        }
        Kind::Native => {
            let config = Config {
                cache_pages: 2048,
                max_group_entries: group_limit.unwrap_or(Config::default().max_group_entries),
                max_group_delay: Duration::from_micros(group_delay_us),
                ..Config::default()
            };
            let engine = Arc::new(Engine::open_with_config(
                directory.join("native.db"),
                config,
            )?);
            measured_engine = Some(engine.clone());
            for thread in 0..threads {
                let engine = engine.clone();
                handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                    let mut latencies = Vec::new();
                    for index in 0..per_thread {
                        let id = thread as u64 * per_thread + index;
                        let mut batch = WriteBatch::new();
                        batch.put(key(id).into_bytes(), value(id));
                        let start = Instant::now();
                        engine.commit(
                            batch,
                            CommitOptions::new(Priority::Realtime, format!("tenant-{thread}")),
                        )?;
                        latencies.push(start.elapsed().as_nanos() as u64);
                    }
                    Ok(latencies)
                }));
            }
        }
    }
    let mut all = Vec::new();
    for handle in handles {
        all.extend(handle.join().unwrap()?);
    }
    let seconds = began.elapsed().as_secs_f64();
    let latencies = Latencies(all);
    let report = latencies.report(threads as u64 * per_thread, seconds);
    let wal = measured_engine.map(|engine| {
        let stats = engine.wal_commit_stats();
        let (data, wal) = engine.file_io_stats();
        json!({
            "file_io": {
                "data_bytes_written":data.write_bytes,"wal_bytes_written":wal.write_bytes,
                "data_syncs":data.syncs,"wal_syncs":wal.syncs,"total_syncs":data.syncs+wal.syncs,
                "data_sync_ns":data.sync_ns,"wal_sync_ns":wal.sync_ns
            },
            "groups": stats.groups, "transactions": stats.transactions, "wal_bytes": stats.data_bytes,
            "append_ns": stats.append_time.as_nanos(), "sync_ns": stats.sync_time.as_nanos(),
            "transactions_per_sync": stats.transactions as f64 / stats.groups as f64,
        })
    });
    println!(
        "{}",
        serde_json::to_string(&json!({
            "type":"native_group_commit","engine":kind.name(),"threads":threads,
            "per_thread":per_thread,"group_limit":group_limit,"group_delay_us":group_delay_us,"result":report,"wal":wal
        }))?
    );
    Ok(())
}

fn shards(kind: Kind, shards: u64, threads: usize, per_thread: u64) -> Result<()> {
    ensure!(shards > 0 && threads > 0 && per_thread > 0);
    let root = tempfile::tempdir()?;
    let began = Instant::now();
    let mut handles = Vec::new();
    for shard in 0..shards {
        let directory = root.path().join(format!("{}-{shard}", kind.name()));
        std::fs::create_dir(&directory)?;
        match kind {
            Kind::Sqlite => {
                let engine = Arc::new(Mutex::new(Sqlite::open(&directory)?));
                for thread in 0..threads {
                    let engine = engine.clone();
                    handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                        let mut latencies = Vec::new();
                        for index in 0..per_thread {
                            let id = shard * 1_000_000 + thread as u64 * per_thread + index;
                            let mut guard = engine.lock().unwrap();
                            let start = Instant::now();
                            guard.put_batch(id, 1)?;
                            latencies.push(start.elapsed().as_nanos() as u64);
                        }
                        Ok(latencies)
                    }));
                }
            }
            Kind::Redb => {
                let engine = Arc::new(Redb::open(&directory)?);
                for thread in 0..threads {
                    let engine = engine.clone();
                    handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                        let mut latencies = Vec::new();
                        for index in 0..per_thread {
                            let id = shard * 1_000_000 + thread as u64 * per_thread + index;
                            let start = Instant::now();
                            let transaction = Redb::begin_write(&engine.database)?;
                            {
                                let mut table = transaction.open_table(KV)?;
                                table.insert(key(id).as_str(), value(id).as_slice())?;
                            }
                            transaction.commit()?;
                            latencies.push(start.elapsed().as_nanos() as u64);
                        }
                        Ok(latencies)
                    }));
                }
            }
            Kind::Native => {
                let native = Native::open(&directory)?;
                let engine = Arc::new(native.engine);
                for thread in 0..threads {
                    let engine = engine.clone();
                    handles.push(std::thread::spawn(move || -> Result<Vec<u64>> {
                        let mut latencies = Vec::new();
                        for index in 0..per_thread {
                            let id = shard * 1_000_000 + thread as u64 * per_thread + index;
                            let mut batch = WriteBatch::new();
                            batch.put(key(id).into_bytes(), value(id));
                            let start = Instant::now();
                            engine.commit(
                                batch,
                                CommitOptions::new(Priority::Realtime, format!("shard-{shard}")),
                            )?;
                            latencies.push(start.elapsed().as_nanos() as u64);
                        }
                        Ok(latencies)
                    }));
                }
            }
        }
    }
    let mut all = Vec::new();
    for handle in handles {
        all.extend(handle.join().unwrap()?);
    }
    let seconds = began.elapsed().as_secs_f64();
    let latencies = Latencies(all);
    let report = latencies.report(shards * threads as u64 * per_thread, seconds);
    println!(
        "{}",
        serde_json::to_string(&json!({
            "type":"native_shards","engine":kind.name(),"shards":shards,
            "threads_per_shard":threads,"per_thread":per_thread,"result":report
        }))?
    );
    Ok(())
}

fn voice(kind: Kind, bulk_threads: usize, voice_commits: u64) -> Result<()> {
    ensure!(bulk_threads > 0 && voice_commits > 0);
    let root = tempfile::tempdir()?;
    let directory = root.path().join(kind.name());
    std::fs::create_dir(&directory)?;
    let stop = Arc::new(AtomicBool::new(false));
    let bulk_done = Arc::new(AtomicU64::new(0));
    let mut handles = Vec::new();
    let voice_latencies: Vec<u64> = match kind {
        Kind::Sqlite => {
            let engine = Arc::new(Mutex::new(Sqlite::open(&directory)?));
            for thread in 0..bulk_threads {
                let engine = engine.clone();
                let stop = stop.clone();
                let bulk_done = bulk_done.clone();
                handles.push(std::thread::spawn(move || {
                    let mut index = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let first = 10_000_000 + thread as u64 * 1_000_000 + index * 32;
                        if engine.lock().unwrap().put_batch(first, 32).is_ok() {
                            bulk_done.fetch_add(32, Ordering::Relaxed);
                        }
                        index += 1;
                    }
                }));
            }
            let mut latencies = Vec::new();
            for index in 0..voice_commits {
                let start = Instant::now();
                engine.lock().unwrap().put_batch(20_000_000 + index, 1)?;
                latencies.push(start.elapsed().as_nanos() as u64);
            }
            latencies
        }
        Kind::Redb => {
            let engine = Arc::new(Redb::open(&directory)?);
            for thread in 0..bulk_threads {
                let engine = engine.clone();
                let stop = stop.clone();
                let bulk_done = bulk_done.clone();
                handles.push(std::thread::spawn(move || {
                    let mut index = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let first = 10_000_000 + thread as u64 * 1_000_000 + index * 32;
                        let transaction = match engine.database.begin_write() {
                            Ok(transaction) => transaction,
                            Err(_) => break,
                        };
                        {
                            let mut table = match transaction.open_table(KV) {
                                Ok(table) => table,
                                Err(_) => break,
                            };
                            for offset in 0..32 {
                                let id = first + offset;
                                let _ = table.insert(key(id).as_str(), value(id).as_slice());
                            }
                        }
                        if transaction.commit().is_ok() {
                            bulk_done.fetch_add(32, Ordering::Relaxed);
                        }
                        index += 1;
                    }
                }));
            }
            let mut latencies = Vec::new();
            for index in 0..voice_commits {
                let start = Instant::now();
                let transaction = Redb::begin_write(&engine.database)?;
                {
                    let mut table = transaction.open_table(KV)?;
                    table.insert(key(20_000_000 + index).as_str(), value(index).as_slice())?;
                }
                transaction.commit()?;
                latencies.push(start.elapsed().as_nanos() as u64);
            }
            latencies
        }
        Kind::Native => {
            let engine = Arc::new(Native::open(&directory)?.engine);
            for thread in 0..bulk_threads {
                let engine = engine.clone();
                let stop = stop.clone();
                let bulk_done = bulk_done.clone();
                handles.push(std::thread::spawn(move || {
                    let mut index = 0u64;
                    while !stop.load(Ordering::Relaxed) {
                        let first = 10_000_000 + thread as u64 * 1_000_000 + index * 32;
                        let mut batch = WriteBatch::new();
                        for offset in 0..32 {
                            let id = first + offset;
                            batch.put(key(id).into_bytes(), value(id));
                        }
                        if engine
                            .commit(
                                batch,
                                CommitOptions::new(Priority::Bulk, format!("bulk-{thread}")),
                            )
                            .is_ok()
                        {
                            bulk_done.fetch_add(32, Ordering::Relaxed);
                        }
                        index += 1;
                    }
                }));
            }
            let mut latencies = Vec::new();
            for index in 0..voice_commits {
                let mut batch = WriteBatch::new();
                batch.put(key(20_000_000 + index).into_bytes(), value(index));
                let start = Instant::now();
                engine.commit(
                    batch,
                    CommitOptions::new(Priority::Voice, String::from("voice-tenant")),
                )?;
                latencies.push(start.elapsed().as_nanos() as u64);
            }
            latencies
        }
    };
    stop.store(true, Ordering::Relaxed);
    for handle in handles {
        let _ = handle.join();
    }
    let latencies = Latencies(voice_latencies);
    let report = latencies.report(voice_commits, 1.0);
    println!(
        "{}",
        serde_json::to_string(&json!({
            "type":"native_voice","engine":kind.name(),"bulk_threads":bulk_threads,
            "voice_commits":voice_commits,"result":report
        }))?
    );
    Ok(())
}

fn crash_child(kind: Kind, directory: &Path, rows: u64) -> Result<()> {
    match kind {
        Kind::Sqlite => {
            let mut engine = Sqlite::open(directory)?;
            engine.seed(rows)?;
        }
        Kind::Redb => {
            let mut engine = Redb::open(directory)?;
            engine.seed(rows)?;
        }
        Kind::Native => {
            let mut engine = Native::open(directory)?;
            engine.seed(rows)?;
        }
    }
    std::process::exit(0);
}

fn recover(kind: Kind, rows: u64) -> Result<()> {
    let root = tempfile::tempdir()?;
    let directory = root.path().join(kind.name());
    std::fs::create_dir(&directory)?;
    let status = std::process::Command::new(std::env::current_exe()?)
        .arg("crash-child")
        .arg(kind.name())
        .arg(&directory)
        .arg(rows.to_string())
        .status()?;
    ensure!(status.success(), "crash child failed");
    let began = Instant::now();
    let count = match kind {
        Kind::Sqlite => {
            let connection = Connection::open(directory.join("sqlite.db"))?;
            connection.busy_timeout(Duration::from_secs(2))?;
            let count: i64 =
                connection.query_row("SELECT count(*) FROM kv", [], |row| row.get(0))?;
            count as u64
        }
        Kind::Redb => {
            let database = Database::open(directory.join("redb.db"))?;
            let read = database.begin_read()?;
            let table = read.open_table(KV)?;
            table.len()?
        }
        Kind::Native => {
            let engine = Engine::open(directory.join("native.db"))?;
            engine.range(None, None, rows as usize + 1)?.len() as u64
        }
    };
    let elapsed = began.elapsed().as_secs_f64();
    println!(
        "{}",
        serde_json::to_string(&json!({
            "type":"native_recovery","engine":kind.name(),"rows":rows,
            "reopen_and_verify_seconds":elapsed,"verified_rows":count
        }))?
    );
    Ok(())
}

fn main() -> Result<()> {
    let arguments = std::env::args().skip(1).collect::<Vec<_>>();
    let words = arguments.iter().map(String::as_str).collect::<Vec<_>>();
    match words.as_slice() {
        ["closed81", shards, mode, seconds] => {
            phase81::closed(shards.parse()?, mode, seconds.parse()?)
        }
        ["beyond81", rows] => phase81::beyond_ram(rows.parse()?),
        ["multimodel81"] => phase81::multimodel(),
        ["shared81", shards, group, rounds] => {
            phase81::shared(shards.parse()?, group.parse()?, rounds.parse()?)
        }
        ["profile81", rows, points, ranges, pages] => phase81::profile(
            rows.parse()?,
            points.parse()?,
            ranges.parse()?,
            pages.parse()?,
        ),
        ["paced81", shards, seconds, rate] => {
            phase81::paced(shards.parse()?, seconds.parse()?, rate.parse()?)
        }
        ["compare", rows, samples] => compare(
            rows.parse()?,
            samples.parse()?,
            &[Kind::Sqlite, Kind::Redb, Kind::Native],
        ),
        ["compare", kind, rows, samples] => {
            compare(rows.parse()?, samples.parse()?, &[Kind::parse(kind)?])
        }
        ["group", kind, threads, per_thread] => group(
            Kind::parse(kind)?,
            threads.parse()?,
            per_thread.parse()?,
            None,
            0,
        ),
        ["group", kind, threads, per_thread, limit] => group(
            Kind::parse(kind)?,
            threads.parse()?,
            per_thread.parse()?,
            Some(limit.parse()?),
            0,
        ),
        ["group", kind, threads, per_thread, limit, dwell] => group(
            Kind::parse(kind)?,
            threads.parse()?,
            per_thread.parse()?,
            Some(limit.parse()?),
            dwell.parse()?,
        ),
        ["voice", kind, bulk, commits] => {
            voice(Kind::parse(kind)?, bulk.parse()?, commits.parse()?)
        }
        ["recover", kind, rows] => recover(Kind::parse(kind)?, rows.parse()?),
        ["shards", kind, count, threads, per_thread] => shards(
            Kind::parse(kind)?,
            count.parse()?,
            threads.parse()?,
            per_thread.parse()?,
        ),
        ["crash-child", kind, directory, rows] => crash_child(
            Kind::parse(kind)?,
            std::path::Path::new(directory),
            rows.parse()?,
        ),
        _ => anyhow::bail!(
            "use compare [ENGINE] ROWS SAMPLES | group ENGINE THREADS PER_THREAD [NATIVE_LIMIT] | voice ENGINE BULK COMMITS | recover ENGINE ROWS | shards ENGINE SHARDS THREADS PER_THREAD | crash-child ENGINE DIR ROWS"
        ),
    }
}
