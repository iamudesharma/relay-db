//! Authenticated, durable collection comparison on the pinned 384-dimensional ESCI fixture.
use anyhow::{Context, Result, ensure};
use relay_core::{
    Database, Distance, Embedding, Error, ModelMutation, NativeDurability, Options, Tenant,
    WritePriority,
    retrieval::{SearchDefinition, SearchQuery, SearchRequest, SearchResult, SearchSource},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    fs::File,
    io::{BufReader, Read},
    path::Path,
    time::{Duration, Instant},
};

#[path = "storage_lab/sqlite_sync.rs"]
mod sqlite_sync;
const COLLECTION: &str = "esci_products";
const MODEL: &str = "multilingual-e5-small";
const REVISION: &str = "esci-5bbbfa8b";
fn id(i: usize) -> String {
    format!("p{i:07}")
}
fn number(key: &str) -> Result<u32> {
    key.strip_prefix('p')
        .context("product ID prefix")?
        .parse()
        .context("product ID number")
}
fn read(f: &mut BufReader<File>) -> Result<Vec<f32>> {
    let mut b = [0_u8; 384 * 4];
    f.read_exact(&mut b)?;
    Ok(b.chunks_exact(4)
        .map(|v| f32::from_le_bytes(v.try_into().unwrap()))
        .collect())
}
fn definition(count: usize, bytes: usize) -> SearchDefinition {
    SearchDefinition {
        model: MODEL.into(),
        model_version: REVISION.into(),
        dimensions: 384,
        metric: Distance::Cosine,
        source: SearchSource::Vectors,
        max_records: count + 16,
        max_index_bytes: bytes,
        hnsw: Default::default(),
        vector_storage: Default::default(),
    }
}
fn embedding(slot: usize, values: Vec<f32>) -> ModelMutation {
    ModelMutation::UpsertVector(Embedding {
        id: id(slot),
        values,
        metadata: BTreeMap::from([
            ("model".into(), MODEL.into()),
            ("model_version".into(), REVISION.into()),
            ("bucket".into(), (slot % 100).to_string()),
            ("evidence".into(), format!("esci/{slot}")),
        ]),
    })
}
async fn write(t: &Tenant<'_>, ops: Vec<ModelMutation>, key: &str) -> Result<()> {
    let r = t
        .model_transact_with_priority(
            COLLECTION.into(),
            ops,
            Some(key.into()),
            WritePriority::Bulk,
        )
        .await?;
    ensure!(r.committed, "uncommitted receipt");
    Ok(())
}
fn query(v: &[f32], mode: &str, filter: bool, stamp: Option<&str>) -> Result<SearchRequest> {
    let filter = if filter {
        json!({"equal":{"bucket":"7"}})
    } else {
        json!({})
    };
    let q: SearchQuery = serde_json::from_value(json!({"valid_at":0,"mode":mode,"vector":{
        "model":MODEL,"model_version":REVISION,"embedding":v,"distance":"cosine"},"limit":10,"rank_window":10,
        "ef":96,"max_scan":1_000_000,"filter":filter,"timeout_ms":2000,"expected_watermark":stamp}))?;
    Ok(SearchRequest::Query { query: Box::new(q) })
}
async fn search(t: &Tenant<'_>, request: SearchRequest) -> relay_core::Result<SearchResult> {
    t.search(COLLECTION.into(), request).await
}
async fn state(
    t: &Tenant<'_>,
    req: SearchRequest,
    label: &str,
) -> Result<relay_core::retrieval::SearchState> {
    let t0 = Instant::now();
    let SearchResult::Index { state } = search(t, req).await? else {
        anyhow::bail!("index state expected")
    };
    println!(
        "{}",
        json!({"event":"index","phase":label,"ns":t0.elapsed().as_nanos(),"state":state})
    );
    Ok(state)
}
async fn measure(
    t: &Tenant<'_>,
    q: SearchRequest,
    case: &str,
    qi: usize,
    filter: bool,
) -> Result<(Vec<u32>, String)> {
    let start = Instant::now();
    let resp = search(t, q).await;
    let ns = start.elapsed().as_nanos();
    let answer = match resp {
        Ok(SearchResult::Matches {
            hits,
            eligible,
            plan,
            watermark,
            approximate,
            incomplete,
            ..
        }) => {
            let mut ids = Vec::new();
            for hit in hits {
                let n = number(&hit.id)?;
                ensure!(!filter || n % 100 == 7, "ineligible row");
                ensure!(
                    hit.evidence.as_deref() == Some(format!("esci/{n}").as_str()),
                    "missing evidence"
                );
                ensure!(
                    hit.vector_version.is_some()
                        && hit.created_at_ms.is_some()
                        && hit.modified_at_ms.is_some(),
                    "missing version or timestamp"
                );
                ids.push(n);
            }
            println!(
                "{}",
                json!({"event":"query","case":case,"query":qi,"filter":filter,"ns":ns,
                "plan":plan,"eligible":eligible,"watermark":watermark,"approximate":approximate,"incomplete":incomplete,"ids":ids})
            );
            (ids, watermark)
        }
        Ok(_) => anyhow::bail!("expected matches"),
        Err(e) => {
            println!(
                "{}",
                json!({"event":"query_rejected","case":case,"query":qi,"filter":filter,"ns":ns,"error":e.to_string()})
            );
            return Err(e.into());
        }
    };
    Ok(answer)
}
fn lengths(p: &Path) -> Result<u64> {
    let mut n = 0;
    for e in p.read_dir()? {
        let f = e?;
        if f.file_type()?.is_dir() {
            n += lengths(&f.path())?;
        } else {
            n += f.metadata()?.len();
        }
    }
    Ok(n)
}
async fn storage(
    db: &Database,
    native: bool,
    root: &Path,
    phase: &str,
    start: &sqlite_sync::Snapshot,
) -> Result<()> {
    let mut metrics = json!({"event":"storage","phase":phase,"file_bytes":lengths(root)?});
    if native {
        let mut data = 0;
        for i in db.shard_ids() {
            data += db.native_shard_diagnostics(i).await?.data.write_bytes;
        }
        let w = db
            .native_durability_stats()
            .into_iter()
            .next()
            .context("missing WAL")?
            .stats;
        metrics["native"] = json!({"data_write_bytes":data,"wal_append_bytes":w.appended_bytes,"retained_wal":w.retained_bytes,
           "barriers":w.barriers,"coordinator_busy_ns":w.coordinator_busy_ns,"native_memory":db.native_memory_usage()});
    } else {
        metrics["sqlite_vfs"] = sqlite_sync::Snapshot::now().since(start);
    }
    println!("{metrics}");
    Ok(())
}
#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(args.len() == 4, "backend row_count data_dir");
    let native = match args[1].as_str() {
        "sqlite" => false,
        "native" => true,
        _ => anyhow::bail!("invalid backend"),
    };
    let n = args[2].parse::<usize>()?;
    ensure!((128..=10_000).contains(&n), "invalid row count");
    let path = Path::new(&args[3]);
    let mut corpus = BufReader::new(File::open(path.join("esci-products.f32"))?);
    let mut holdout = BufReader::new(File::open(path.join("esci-heldout.f32"))?);
    let queries = (0..32)
        .map(|_| read(&mut holdout))
        .collect::<Result<Vec<_>>>()?;
    let tmp = tempfile::tempdir()?;
    let mut opt = Options::new(tmp.path());
    opt.initial_shards = 4;
    opt.readers_per_shard = 1;
    opt.native_storage = native;
    opt.native_compact_events = true;
    if native {
        opt.native_durability = NativeDurability::Global;
        opt.native_shared_wal.group_delay = Duration::from_millis(1);
        opt.native_shared_wal.compact_wal = true;
        opt.native_shared_wal.prepare_wal_envelopes = true;
        opt.native_shared_wal.segment_bytes = 64 << 20;
        opt.native_config.checkpoint_bytes = 48 << 20;
        opt.native_config.cache_pages = 1024;
        opt.native_config.dirty_cache_pages = 1024;
        opt.native_config.checkpoint_schedule =
            relay_storage_native::CheckpointSchedule::foreground_aware(0);
        opt.native_config.checkpoint_schedule.background_sync = true;
        opt.native_config.checkpoint_schedule.coalesce_dirty = true;
    } else {
        sqlite_sync::install()?;
    }
    let db = Database::open(opt.clone()).await?;
    let (_, key) = db.provision_tenant("vector-fixture".into()).await?;
    let t = db.authenticate(&key).await?;
    let base = sqlite_sync::Snapshot::now();
    let budget = 92 << 20;
    write(
        &t,
        vec![ModelMutation::DefineSearchIndex(definition(n, budget))],
        "define",
    )
    .await?;
    let begin = t.event_head().await?;
    storage(&db, native, tmp.path(), "before_ingest", &base).await?;
    let mut last_batch = Vec::new();
    let mut last_key = String::new();
    let mut times = Vec::new();
    let start = Instant::now();
    for first in (0..n).step_by(16) {
        let ops = (first..(first + 16).min(n))
            .map(|i| read(&mut corpus).map(|v| embedding(i, v)))
            .collect::<Result<Vec<_>>>()?;
        let k = format!("ingest-{first}");
        let t0 = Instant::now();
        if first + 16 >= n {
            last_batch = ops.clone();
            last_key = k.clone();
        }
        write(&t, ops, &k).await?;
        times.push(t0.elapsed().as_nanos() as u64);
    }
    let ingest_ns = start.elapsed().as_nanos();
    let end = t.event_head().await?;
    write(&t, last_batch.clone(), &last_key).await?;
    ensure!(end == t.event_head().await?, "retry duplicated events");
    println!(
        "{}",
        json!({"event":"ingest","backend":args[1],"rows":n,"dimension":384,"batch":16,"ns":ingest_ns,
        "commit_ns":times,"vector_input_bytes":n*384*4,"event_delta":end.sequence-begin.sequence})
    );
    storage(&db, native, tmp.path(), "after_ingest", &base).await?;
    let ready = state(&t, SearchRequest::Rebuild { timeout_ms: 300000 }, "build").await?;
    ensure!(
        ready.ready && ready.records == n && ready.vectors == n,
        "index cardinality"
    );
    state(&t, SearchRequest::Verify, "verify").await?;
    let mut baseline = Vec::new();
    for (i, v) in queries.iter().enumerate() {
        for filtered in [false, true] {
            let (exact, _) =
                measure(&t, query(v, "exact", filtered, None)?, "exact", i, filtered).await?;
            let (ann, _) =
                measure(&t, query(v, "hnsw", filtered, None)?, "hnsw", i, filtered).await?;
            if !filtered {
                ensure!(exact.len() == 10 && ann.len() == 10, "short broad result");
            }
            if i == 0 && !filtered {
                baseline = exact;
            }
        }
    }
    let victim = baseline[0] as usize;
    let replacement = (victim + 1) % n;
    let ops = vec![
        ModelMutation::DeleteVector(id(victim)),
        embedding(replacement, queries[0].clone()),
    ];
    write(&t, ops.clone(), "mutation").await?;
    let after = t.event_head().await?;
    ensure!(
        matches!(
            search(
                &t,
                query(&queries[0], "exact", false, Some(&ready.source_watermark))?
            )
            .await,
            Err(Error::ResyncRequired)
        ),
        "stale query watermark"
    );
    let (current, stamp) = measure(
        &t,
        query(&queries[0], "exact", false, None)?,
        "after_mutation",
        0,
        false,
    )
    .await?;
    ensure!(
        current.first() == Some(&(replacement as u32)) && !current.contains(&(victim as u32)),
        "stale mutation"
    );
    let indexed = state(&t, SearchRequest::Status, "after_refresh").await?;
    ensure!(
        indexed.ready && indexed.source_watermark == stamp,
        "refresh did not catch up"
    );
    state(&t, SearchRequest::Release, "release").await?;
    storage(&db, native, tmp.path(), "before_close", &base).await?;
    db.close().await?;
    let db = Database::open(opt).await?;
    let t = db.authenticate(&key).await?;
    write(&t, ops, "mutation").await?;
    ensure!(
        after == t.event_head().await?
            && t.embedding(COLLECTION.into(), id(victim)).await?.is_none(),
        "reopen receipt or deletion"
    );
    let cold = state(&t, SearchRequest::Status, "reopen").await?;
    ensure!(
        !cold.ready && cold.source_watermark == stamp,
        "reopen state"
    );
    // The same authoritative collection now exceeds its deliberately small resident-index allowance.
    write(
        &t,
        vec![ModelMutation::DefineSearchIndex(definition(n, 64 << 10))],
        "small-budget",
    )
    .await?;
    let refusal = search(&t, SearchRequest::Rebuild { timeout_ms: 300000 }).await;
    ensure!(
        matches!(refusal, Err(Error::Overloaded)),
        "expected under-budget rebuild refusal"
    );
    let full = measure(
        &t,
        query(&queries[0], "exact", false, None)?,
        "stream_full",
        0,
        false,
    )
    .await;
    match full {
        Ok((ids, _)) => ensure!(ids == current, "streamed exact changed ranking"),
        Err(error)
            if matches!(
                error.downcast_ref::<Error>(),
                Some(Error::Overloaded | Error::GraphOverload(_))
            ) => {}
        Err(error) => return Err(error),
    }
    let mut explicit = query(&queries[0], "exact", false, None)?;
    if let SearchRequest::Query { query } = &mut explicit {
        query.filter.ids = Some(
            (0..32)
                .map(id)
                .chain(std::iter::once(id(replacement)))
                .collect(),
        );
    }
    let (ids, _) = measure(&t, explicit, "stream_explicit", 0, false).await?;
    ensure!(
        ids.first() == Some(&(replacement as u32)) && !ids.contains(&(victim as u32)),
        "bounded fallback returned stale data"
    );
    println!(
        "{}",
        json!({"event":"verified","freshness_rejection":true,"recovered_receipt":true,
        "rebuild_budget_refused":true,"updated":replacement,"deleted":victim})
    );
    db.close().await?;
    Ok(())
}
