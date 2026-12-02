//! Large-dataset comparison of RelayDB's public SQLite path and the redb prototype.
use std::{path::Path, sync::Barrier, thread, time::Instant};

use anyhow::{Result, ensure};
use relay_core::{Database, Options, Tenant};
use relay_native_storage_research::{Document, Mutation, Record, Store};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::runtime::{Builder, Runtime};

const SCOPE: (&str, &str) = ("benchmark", "default");
const COLLECTION: &str = "notes";
const BATCH: usize = 32;
const PAGE: usize = 100;
const READERS: usize = 4;
const DEFAULT_ROWS: usize = 1_000_000;
const DEFAULT_READS: usize = 100_000;

enum Engine {
    Sqlite { db: Box<Database>, key: String },
    Redb(Store),
}

enum Session<'a> {
    Sqlite(Tenant<'a>),
    Redb(&'a Store),
}

#[derive(Clone, Copy)]
enum Write {
    Insert,
    Update,
    Delete,
}

impl Engine {
    async fn open(implementation: &str, path: &Path) -> Result<Self> {
        if implementation == "sqlite" {
            let mut options = Options::new(path);
            options.readers_per_shard = READERS;
            let db = Database::open(options).await?;
            let (_, key) = db.provision_tenant(SCOPE.0.into()).await?;
            Ok(Self::Sqlite {
                db: Box::new(db),
                key,
            })
        } else {
            Ok(Self::Redb(Store::create(path)?))
        }
    }

    async fn session(&self) -> Result<Session<'_>> {
        Ok(match self {
            Self::Sqlite { db, key } => Session::Sqlite(db.authenticate(key).await?),
            Self::Redb(store) => Session::Redb(store),
        })
    }

    async fn close(self) -> Result<()> {
        if let Self::Sqlite { db, .. } = self {
            db.close().await?;
        }
        Ok(())
    }
}

impl Session<'_> {
    async fn write(
        &self,
        key: String,
        indices: impl Iterator<Item = usize>,
        kind: Write,
        payload: &str,
    ) -> Result<()> {
        let body = |index| json!({ "index": index, "text": payload });
        match self {
            Self::Sqlite(tenant) => {
                let batch = indices
                    .map(|index| {
                        let collection = COLLECTION.into();
                        let id = id(index);
                        if let Write::Delete = kind {
                            return relay_core::Mutation::Delete { collection, id };
                        }
                        let document = relay_core::Document {
                            id,
                            body: body(index),
                        };
                        match kind {
                            Write::Insert => relay_core::Mutation::Insert {
                                collection,
                                document,
                            },
                            Write::Update => relay_core::Mutation::Update {
                                collection,
                                document,
                            },
                            Write::Delete => unreachable!("handled above"),
                        }
                    })
                    .collect();
                ensure!(
                    tenant.transact_idempotent(key, batch).await?.committed,
                    "SQLite did not return a commit receipt"
                );
            }
            Self::Redb(store) => {
                let batch = indices
                    .map(|index| {
                        let collection = COLLECTION.into();
                        let id = id(index);
                        if let Write::Delete = kind {
                            return Mutation::Delete { collection, id };
                        }
                        let document = Document {
                            id,
                            body: body(index),
                        };
                        match kind {
                            Write::Insert => Mutation::Insert {
                                collection,
                                document,
                            },
                            Write::Update => Mutation::Update {
                                collection,
                                document,
                            },
                            Write::Delete => unreachable!("handled above"),
                        }
                    })
                    .collect::<Vec<_>>();
                store.transact(SCOPE, Some(&key), &batch)?;
            }
        }
        Ok(())
    }

    async fn get(&self, id: &str) -> Result<Option<Record>> {
        Ok(match self {
            Self::Sqlite(tenant) => tenant
                .get_versioned(COLLECTION.into(), id.into())
                .await?
                .map(sqlite_record),
            Self::Redb(store) => store.get(SCOPE, COLLECTION, id)?,
        })
    }

    async fn list(&self, after: Option<&str>) -> Result<Vec<Record>> {
        Ok(match self {
            Self::Sqlite(tenant) => tenant
                .list_versioned(COLLECTION.into(), after.map(str::to_owned), PAGE as u32)
                .await?
                .into_iter()
                .map(sqlite_record)
                .collect(),
            Self::Redb(store) => store.list(SCOPE, COLLECTION, after, PAGE)?,
        })
    }
}

fn sqlite_record(record: relay_core::VersionedDocument) -> Record {
    Record {
        document: Document {
            id: record.document.id,
            body: record.document.body,
        },
        version: record.version,
    }
}

fn id(index: usize) -> String {
    format!("record-{index:09}")
}

fn index(row: &Record) -> Result<usize> {
    row.document.body["index"]
        .as_u64()
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| anyhow::anyhow!("document has no index"))
}

fn sampled(seed: usize, bound: usize) -> usize {
    let mut bits = (seed as u64).wrapping_add(0x9e3779b97f4a7c15);
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d049bb133111eb);
    ((bits ^ (bits >> 31)) % bound as u64) as usize
}

#[derive(Default)]
struct Samples {
    nanos: Vec<u64>,
    rows: usize,
}

#[derive(Serialize)]
struct Stats {
    operations: usize,
    rows: usize,
    seconds: f64,
    operations_per_second: f64,
    rows_per_second: f64,
    p50_us: f64,
    p95_us: f64,
    p99_us: f64,
}

impl Samples {
    fn push(&mut self, elapsed: std::time::Duration, rows: usize) {
        self.nanos.push(elapsed.as_nanos() as u64);
        self.rows += rows;
    }

    fn merge(&mut self, other: Self) {
        self.nanos.extend(other.nanos);
        self.rows += other.rows;
    }

    fn finish(mut self, seconds: f64) -> Stats {
        self.nanos.sort_unstable();
        let operations = self.nanos.len();
        let percentile = |p: usize| self.nanos[(operations * p).div_ceil(100) - 1] as f64 / 1_000.;
        Stats {
            operations,
            rows: self.rows,
            seconds,
            operations_per_second: operations as f64 / seconds,
            rows_per_second: self.rows as f64 / seconds,
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
        }
    }
}

async fn measure(
    count: usize,
    mut operation: impl AsyncFnMut(usize) -> Result<(std::time::Duration, usize)>,
) -> Result<Stats> {
    let started = Instant::now();
    let mut samples = Samples::default();
    for i in 0..count {
        let (elapsed, rows) = operation(i).await?;
        samples.push(elapsed, rows);
    }
    Ok(samples.finish(started.elapsed().as_secs_f64()))
}

async fn point_reads(
    session: &Session<'_>,
    start: usize,
    count: usize,
    rows: usize,
) -> Result<Samples> {
    let mut samples = Samples::default();
    for seed in start..start + count {
        let expected = sampled(seed, rows);
        let key = id(expected);
        let began = Instant::now();
        let found = session.get(&key).await?;
        samples.push(began.elapsed(), 1);
        let found = found.ok_or_else(|| anyhow::anyhow!("point read missed {key}"))?;
        ensure!(index(&found)? == expected && found.document.id == key && found.version > 0);
    }
    Ok(samples)
}

async fn write_batches(
    session: &Session<'_>,
    count: usize,
    kind: Write,
    key_prefix: &str,
    label: &str,
) -> Result<Stats> {
    let updated = "u".repeat(384);
    let inserted = "r".repeat(384);
    let payload = if let Write::Update = kind {
        &updated
    } else {
        &inserted
    };
    let mut next_progress = 100_000;
    measure(count.div_ceil(BATCH), async |batch| {
        let start = batch * BATCH;
        let end = (start + BATCH).min(count);
        let key = format!("{key_prefix}-{batch}");
        let began = Instant::now();
        session.write(key, start..end, kind, payload).await?;
        let elapsed = began.elapsed();
        if count >= 100_000 && (end >= next_progress || end == count) {
            eprintln!("{label} {key_prefix} {end}/{count} records");
            next_progress = end + 100_000;
        }
        Ok((elapsed, end - start))
    })
    .await
}

async fn scan(session: &Session<'_>, rows: usize) -> Result<Value> {
    let mut after = None;
    let mut visited = 0;
    let mut sum = 0_u64;
    let mut matched = 0;
    let mut filtered_sum = 0_u64;
    let mut samples = Samples::default();
    let started = Instant::now();
    loop {
        let began = Instant::now();
        let page = session.list(after.as_deref()).await?;
        samples.push(began.elapsed(), page.len());
        if page.is_empty() {
            break;
        }
        for row in &page {
            let value = index(row)?;
            ensure!(
                value == visited,
                "keyset scan skipped or repeated row {visited}"
            );
            sum += value as u64;
            if value.is_multiple_of(10) {
                matched += 1;
                filtered_sum += value as u64;
            }
            visited += 1;
        }
        after = page.last().map(|row| row.document.id.clone());
    }
    let elapsed = started.elapsed().as_secs_f64();
    let expected_sum = (0..rows).map(|value| value as u64).sum::<u64>();
    let expected_filtered_sum = (0..rows).step_by(10).map(|value| value as u64).sum::<u64>();
    ensure!(
        (visited, sum, matched, filtered_sum)
            == (rows, expected_sum, rows.div_ceil(10), expected_filtered_sum)
    );
    Ok(json!({
        "pages": samples.finish(elapsed),
        "rows_visited": visited,
        "index_sum": sum,
        "filtered_rows": matched,
        "filtered_index_sum": filtered_sum,
    }))
}

fn mixed(
    rt: &Runtime,
    engine: &Engine,
    rows: usize,
    reads: usize,
    write_rows: usize,
    label: &str,
) -> Result<Value> {
    let sessions = rt.block_on(async {
        let mut sessions = Vec::new();
        for _ in 0..=READERS {
            sessions.push(engine.session().await?);
        }
        Ok::<_, anyhow::Error>(sessions)
    })?;
    let mut sessions = sessions.into_iter();
    let writer_session = sessions.next().expect("there is a writer session");
    let gate = Barrier::new(READERS + 1);
    let started = Instant::now();
    let (update_stats, read_samples, read_seconds, elapsed) =
        thread::scope(|scope| -> Result<_> {
            let writer = scope.spawn(|| {
                gate.wait();
                rt.block_on(write_batches(
                    &writer_session,
                    write_rows,
                    Write::Update,
                    "mixed_update",
                    label,
                ))
            });
            let mut readers = Vec::new();
            for (lane, reader) in sessions.enumerate() {
                let gate = &gate;
                readers.push(scope.spawn(move || {
                    let first = reads * lane / READERS;
                    let end = reads * (lane + 1) / READERS;
                    gate.wait();
                    let samples =
                        rt.block_on(point_reads(&reader, 2 * reads + first, end - first, rows))?;
                    Ok::<_, anyhow::Error>((samples, started.elapsed().as_secs_f64()))
                }));
            }
            let writes = writer.join().expect("writer panicked")?;
            let mut read_samples = Samples::default();
            let mut read_seconds = 0_f64;
            for reader in readers {
                let (samples, finished_after) = reader.join().expect("reader panicked")?;
                read_samples.merge(samples);
                read_seconds = read_seconds.max(finished_after);
            }
            Ok((
                writes,
                read_samples,
                read_seconds,
                started.elapsed().as_secs_f64(),
            ))
        })?;
    let read_stats = read_samples.finish(read_seconds);
    Ok(json!({
        "configured_readers": READERS,
        "seconds": elapsed,
        "commits": update_stats,
        "point_reads": read_stats,
        "combined_requests_per_second": (update_stats.operations + read_stats.operations) as f64 / elapsed,
    }))
}

async fn measure_reads(session: &Session<'_>, rows: usize, reads: usize) -> Result<Value> {
    let started = Instant::now();
    let hits = point_reads(session, 0, reads, rows).await?;
    let hits = hits.finish(started.elapsed().as_secs_f64());
    let misses = measure((reads / 10).max(1), async |i| {
        let key = id(rows + i);
        let began = Instant::now();
        let found = session.get(&key).await?;
        let elapsed = began.elapsed();
        ensure!(found.is_none(), "missing key unexpectedly found");
        Ok((elapsed, 0))
    })
    .await?;
    let ranges = measure((reads / 10).max(1), async |i| {
        let after = sampled(reads + i, rows - PAGE);
        let key = id(after);
        let began = Instant::now();
        let found = session.list(Some(&key)).await?;
        let elapsed = began.elapsed();
        ensure!(
            found.len() == PAGE
                && index(&found[0])? == after + 1
                && index(&found[PAGE - 1])? == after + PAGE,
            "range returned an unexpected page"
        );
        Ok((elapsed, found.len()))
    })
    .await?;
    let scan = scan(session, rows).await?;
    Ok(json!({
        "point_hits": hits, "point_misses": misses, "random_range_pages": ranges, "full_paged_scan": scan,
    }))
}

async fn delete_and_verify(session: &Session<'_>, count: usize, label: &str) -> Result<Stats> {
    let deletes = write_batches(session, count, Write::Delete, "delete", label).await?;
    let empty = session.list(None).await?;
    ensure!(empty.is_empty(), "deleted collection is not empty");
    Ok(deletes)
}

fn run_engine(rt: &Runtime, label: &str, rows: usize, reads: usize) -> Result<Value> {
    let root = tempfile::tempdir()?;
    let path = root.path().join(label);
    let engine = rt.block_on(Engine::open(label, &path))?;
    let (inserts, read_report) = rt.block_on(async {
        let session = engine.session().await?;
        let inserts = write_batches(&session, rows, Write::Insert, "load", label).await?;
        eprintln!("{label} measuring reads on {rows} records");
        let reads = measure_reads(&session, rows, reads).await?;
        Ok::<_, anyhow::Error>((inserts, reads))
    })?;
    let update_count = rows.min(DEFAULT_READS);
    let mixed_report = mixed(rt, &engine, rows, reads, update_count, label)?;
    let shard = if label == "sqlite" {
        path.join("shards/shard-000001/data.db")
    } else {
        path
    };
    let shard_before_delete_bytes = shard.metadata()?.len();
    let delete_report = rt.block_on(async {
        let session = engine.session().await?;
        for offset in [0, update_count - 1] {
            let updated = session.get(&id(offset)).await?.expect("updated row exists");
            ensure!(
                updated.document.body["text"]
                    .as_str()
                    .is_some_and(|text| text == "u".repeat(384))
            );
        }
        // Remove one bounded range and verify the boundary for a million-row run.
        if update_count == rows {
            return delete_and_verify(&session, update_count, label).await;
        }
        let deletes = write_batches(&session, update_count, Write::Delete, "delete", label).await?;
        ensure!(session.get(&id(0)).await?.is_none());
        ensure!(session.get(&id(update_count - 1)).await?.is_none());
        let first = session
            .list(None)
            .await?
            .into_iter()
            .next()
            .expect("a live row remains");
        ensure!(index(&first)? == update_count);
        Ok::<_, anyhow::Error>(deletes)
    })?;
    rt.block_on(engine.close())?;
    Ok(json!({
        "batch_insert": inserts,
        "indexed_reads": read_report,
        "mixed": mixed_report,
        "batch_delete": delete_report,
        "open_shard_before_delete_bytes": shard_before_delete_bytes,
        "closed_shard_after_delete_bytes": shard.metadata()?.len(),
    }))
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let rows = args
        .next()
        .map(|arg| arg.parse())
        .transpose()?
        .unwrap_or(DEFAULT_ROWS);
    let reads = args
        .next()
        .map(|arg| arg.parse())
        .transpose()?
        .unwrap_or(DEFAULT_READS);
    ensure!(args.next().is_none(), "use scale [rows] [point_reads]");
    ensure!(
        (PAGE + 1..=10_000_000).contains(&rows),
        "rows must be 101–10,000,000"
    );
    ensure!(
        (READERS..=1_000_000).contains(&reads),
        "point reads must be 4–1,000,000"
    );
    let rt = Builder::new_multi_thread()
        .worker_threads(READERS)
        .enable_all()
        .build()?;
    let sqlite = run_engine(&rt, "sqlite", rows, reads)?;
    let redb = run_engine(&rt, "redb", rows, reads)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "rows_per_engine": rows,
            "point_reads_per_stage": reads,
            "documents_per_write": BATCH,
            "rows_per_range_page": PAGE,
            "sqlite": sqlite,
            "redb": redb,
        }))?
    );
    Ok(())
}
