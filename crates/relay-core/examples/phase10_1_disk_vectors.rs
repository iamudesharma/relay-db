//! Embedded authenticated benchmark for the persistent scalar vector indexes.
use relay_core::{
    retrieval::{SearchRequest, SearchResult, SearchState},
    *,
};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::Path;
use std::time::Instant;

#[path = "phase10_1_disk_vectors/mutations.rs"]
mod mutations;

const DEFAULT_DIMENSIONS: usize = 384;
const COLLECTION: &str = "products";
const MODEL: &str = "esci-multilingual-e5-small";

fn emit(row: Value) {
    println!("{row}");
}

fn read_vector(file: &mut impl Read, bytes: &mut [u8]) -> std::io::Result<Vec<f32>> {
    file.read_exact(bytes)?;
    Ok(bytes
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes(c.try_into().unwrap()))
        .collect())
}

fn record_id(index: usize) -> String {
    format!("v{index:07}")
}

fn record(index: usize, vector: Vec<f32>, model: &str) -> ModelMutation {
    ModelMutation::UpsertVector(Embedding {
        id: record_id(index),
        values: vector,
        metadata: BTreeMap::from([
            ("model".into(), model.into()),
            ("model_version".into(), "1".into()),
        ]),
    })
}

fn spec(mode: &str, rows: usize, dimensions: usize, model: &str) -> Result<ModelMutation> {
    Ok(serde_json::from_value(
        json!({"op":"define_search_index","value":{
            "source":"vectors","metric":"cosine","model":model,"model_version":"1",
            "dimensions":dimensions,"max_records":rows,
            "max_index_bytes":if mode == "disk_ivf_int8" { 64 << 20 } else { 1 << 20 },
            "vector_storage":mode
        }}),
    )?)
}

fn query(
    vector: &[f32],
    effort: usize,
    exact: bool,
    rows: usize,
    model: &str,
    probes: Option<usize>,
) -> Result<SearchRequest> {
    Ok(serde_json::from_value(json!({"op":"query","query":{
        "valid_at":0,"vector":{"model":model,"model_version":"1","distance":"cosine","embedding":vector},
        "limit":10,"rank_window":10,"ef":effort,"max_scan":rows, "timeout_ms":2_000,"require_complete":exact,
        "disk_probes":probes,
    }}))?)
}

fn ground_truth(
    path: &Path,
    count: usize,
    dimensions: usize,
    queries: &[Vec<f32>],
    changes: &BTreeMap<usize, Option<Vec<f32>>>,
) -> Result<Vec<Vec<String>>> {
    let mut truth = vec![Vec::<(f64, usize)>::new(); queries.len()];
    let mut source = BufReader::new(File::open(path)?);
    let mut bytes = vec![0; dimensions * 4];
    let norms: Vec<_> = queries
        .iter()
        .map(|q| q.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>())
        .collect();
    let mut score_row = |index, row: &[f32]| {
        let norm = row.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>();
        for (q, i_norm, hits) in queries
            .iter()
            .zip(&norms)
            .zip(&mut truth)
            .map(|((q, n), h)| (q, n, h))
        {
            let dot = q
                .iter()
                .zip(row)
                .map(|(a, b)| f64::from(*a) * f64::from(*b))
                .sum::<f64>();
            let score = dot / (i_norm * norm).sqrt();
            let pos = hits.partition_point(|(previous, slot)| {
                *previous > score || *previous == score && *slot < index
            });
            if pos < 10 {
                hits.insert(pos, (score, index));
                hits.truncate(10);
            }
        }
    };
    for index in 0..count {
        let row = read_vector(&mut source, &mut bytes)?;
        if let Some(row) = changes
            .get(&index)
            .map_or(Some(row.as_slice()), |item| item.as_deref())
        {
            score_row(index, row);
        }
    }
    for (&index, row) in changes.range(count..) {
        if let Some(row) = row {
            score_row(index, row);
        }
    }
    Ok(truth
        .into_iter()
        .map(|q| q.into_iter().map(|(_, slot)| record_id(slot)).collect())
        .collect())
}

async fn state(t: &Tenant<'_>, request: SearchRequest) -> Result<SearchState> {
    match t.search(COLLECTION.into(), request).await? {
        SearchResult::Index { state } => Ok(state),
        _ => Err(Error::Invalid("expected index state")),
    }
}

async fn measure_maintenance(t: &Tenant<'_>, codec: &str, expected: &SearchState) -> Result<()> {
    for trial in 0..3 {
        // Alternate the order while keeping the data and source watermark fixed.
        let fresh_first = trial % 2 == 1;
        for fresh in [fresh_first, !fresh_first] {
            if fresh {
                state(t, SearchRequest::Release).await?;
            }
            let started = Instant::now();
            let rebuilt = state(
                t,
                SearchRequest::Rebuild {
                    timeout_ms: 300_000,
                },
            )
            .await?;
            let ms = started.elapsed().as_secs_f64() * 1e3;
            if !rebuilt.ready
                || rebuilt.source_watermark != expected.source_watermark
                || rebuilt.indexed_watermark != expected.indexed_watermark
                || rebuilt.persistent_bytes != expected.persistent_bytes
            {
                return Err(Error::Invalid(
                    "unexpected repeated disk rebuild generation",
                ));
            }
            emit(
                json!({"event":"maintenance_rebuild","codec":codec,"trial":trial,
                "fresh_artifact":fresh,"ms":ms,"persistent_bytes":rebuilt.persistent_bytes}),
            );
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("missing backend: sqlite or native")?;
    if !matches!(backend.as_str(), "sqlite" | "native") {
        return Err("invalid backend".into());
    }
    let count = args.next().ok_or("missing row count")?.parse::<usize>()?;
    let corpus = args.next().ok_or("missing Float32 corpus path")?;
    let holdouts = args.next().ok_or("missing Float32 held-out query path")?;
    let num_queries = args.next().ok_or("missing query count")?.parse::<usize>()?;
    let dimensions = args
        .next()
        .map(|argument| argument.parse::<usize>())
        .transpose()?
        .unwrap_or(DEFAULT_DIMENSIONS);
    let model = args.next().unwrap_or_else(|| MODEL.into());
    let control = args.next();
    let maintenance = args.next();
    let measure_mutations = maintenance.as_deref() == Some("measure-mutations");
    if args.next().is_some()
        || num_queries == 0
        || !matches!(dimensions, 100 | 384 | 768 | 1536 | 3072)
        || !matches!(control.as_deref(), None | Some("ivf-compare" | "ivf-only"))
        || !matches!(
            maintenance.as_deref(),
            None | Some("measure-maintenance" | "measure-mutations")
        )
        || measure_mutations
            && (control.as_deref() != Some("ivf-only") || !(2_000..=999_000).contains(&count))
    {
        return Err(
            "expected optional dimensions, model id, IVF mode and measure-maintenance or measure-mutations (IVF only, 2000..=999000 rows)".into(),
        );
    }
    let modes: &[&str] = match control.as_deref() {
        Some("ivf-compare") => &["disk_int8", "disk_ivf_int8"],
        Some("ivf-only") => &["disk_ivf_int8"],
        _ => &["disk_int8", "disk_float16"],
    };
    if !(100..=1_000_000).contains(&count) || !(1..=128).contains(&num_queries) {
        return Err("need >=100 rows and 1..=128 held-out queries".into());
    }
    // Preserve the 16-row baseline while keeping hex-encoded Float32 bodies
    // and metadata comfortably below the model transaction's 128 KiB limit.
    let batch_rows = (6144 / dimensions).min(32);
    let start = Instant::now();
    let mut query_file = BufReader::new(File::open(holdouts)?);
    let mut bytes = vec![0; dimensions * 4];
    let queries = (0..num_queries)
        .map(|_| read_vector(&mut query_file, &mut bytes))
        .collect::<std::io::Result<Vec<_>>>()?;
    let truth = ground_truth(
        Path::new(&corpus),
        count,
        dimensions,
        &queries,
        &BTreeMap::new(),
    )?;
    emit(
        json!({"event":"reference","seconds":start.elapsed().as_secs_f64(),"backend":backend,"rows":count,"dimensions":dimensions,"model":model,"queries":num_queries,"ids":truth}),
    );

    let tmp = tempfile::tempdir()?;
    let mut options = Options::new(tmp.path().join("db"));
    options.native_storage = backend == "native";
    #[cfg(feature = "native-shared-wal")]
    if options.native_storage {
        options.native_durability = NativeDurability::Global;
    }
    let mut db = Database::open(options.clone()).await?;
    let (_, credential) = db.provision_tenant("benchmark".into()).await?;
    let t = db.authenticate(&credential).await?;
    t.model_transact(
        COLLECTION.into(),
        vec![spec(
            modes[0],
            count + usize::from(measure_mutations) * 1_000,
            dimensions,
            &model,
        )?],
        Some("seed".into()),
    )
    .await?;
    let started = Instant::now();
    let prior = t.event_head().await?;
    let mut data = BufReader::new(File::open(&corpus)?);
    for first in (0..count).step_by(batch_rows) {
        let mut writes = Vec::new();
        for i in first..(first + batch_rows).min(count) {
            writes.push(record(i, read_vector(&mut data, &mut bytes)?, &model));
        }
        t.model_transact(COLLECTION.into(), writes, Some(format!("ingest-{first}")))
            .await?;
    }
    let after = t.event_head().await?;
    emit(
        json!({"event":"ingest","seconds":started.elapsed().as_secs_f64(),"events":after.sequence-prior.sequence,"raw_vector_bytes":count*dimensions*4,"batch_rows":batch_rows}),
    );
    drop(t);

    for (arm, &mode) in modes.iter().enumerate() {
        let t = db.authenticate(&credential).await?;
        if arm != 0 {
            t.model_transact(
                COLLECTION.into(),
                vec![spec(mode, count, dimensions, &model)?],
                Some("switch-mode".into()),
            )
            .await?;
        }
        let request = query(&queries[0], 64, true, count, &model, None)?;
        let now = Instant::now();
        let cold = t.search(COLLECTION.into(), request).await;
        emit(
            json!({"event":"unbuilt_exact","codec":mode,"ms":now.elapsed().as_secs_f64()*1e3,
            "success":cold.is_ok(),"error":cold.err().map(|e|format!("{e:?}"))}),
        );
        let now = Instant::now();
        let built = state(
            &t,
            SearchRequest::Rebuild {
                timeout_ms: 300_000,
            },
        )
        .await?;
        emit(
            json!({"event":"build","codec":mode,"ms":now.elapsed().as_secs_f64()*1e3,"state":built}),
        );
        let now = Instant::now();
        state(&t, SearchRequest::Verify).await?;
        emit(json!({"event":"verify","codec":mode,"ms":now.elapsed().as_secs_f64()*1e3}));
        drop(t);
        db.close().await?;
        let now = Instant::now();
        db = Database::open(options.clone()).await?;
        let t = db.authenticate(&credential).await?;
        let status = state(&t, SearchRequest::Status).await?;
        if !status.ready {
            return Err("ready generation missing after reopen".into());
        }
        emit(
            json!({"event":"reopen_ready","codec":mode,"ms":now.elapsed().as_secs_f64()*1e3,"state":status}),
        );

        let cases: &[(usize, Option<usize>)] = match (control.as_deref(), mode) {
            (_, "disk_ivf_int8") => &[
                (128, Some(1)),
                (128, Some(4)),
                (128, Some(8)),
                (128, Some(16)),
                (128, Some(32)),
                (128, Some(64)),
            ],
            (Some(_), _) => &[(128, None)],
            _ => &[(64, None), (128, None)],
        };
        for (i, (vector, truth)) in queries.iter().zip(&truth).enumerate() {
            for j in 0..cases.len() {
                let offset = if control.is_some() { i } else { 0 };
                let (effort, probes) = cases[(j + offset) % cases.len()];
                let request = query(vector, effort, false, count, &model, probes)?;
                let now = Instant::now();
                let result = t.search(COLLECTION.into(), request).await;
                let latency = now.elapsed().as_secs_f64() * 1e3;
                match result {
                    Ok(SearchResult::Matches {
                        hits,
                        plan,
                        plan_details,
                        eligible,
                        approximate,
                        ..
                    }) => {
                        let ids: Vec<_> = hits.iter().map(|h| h.id.as_str()).collect();
                        let recall = ids
                            .iter()
                            .filter(|&&id| truth.iter().any(|x| x == id))
                            .count() as f64
                            / 10.0;
                        emit(
                            json!({"event":"query","codec":mode,"query":i,"ef":effort,"ms":latency,
                            "disk_probes":probes,"plan":plan,"plan_details":plan_details,"eligible":eligible,"approximate":approximate,
                            "recall_at_10":recall,"ids":ids}),
                        );
                    }
                    Ok(_) => return Err("unexpected result".into()),
                    Err(error) => emit(
                        json!({"event":"query","codec":mode,"query":i,"ef":effort,"disk_probes":probes,"ms":latency,"error":format!("{error:?}")}),
                    ),
                }
            }
        }
        if maintenance.as_deref() == Some("measure-maintenance") {
            measure_maintenance(&t, mode, &status).await?;
        }
        if measure_mutations {
            drop(t);
            db = mutations::run(
                db,
                &options,
                &credential,
                mutations::Fixture {
                    corpus: Path::new(&corpus),
                    rows: count,
                    dimensions,
                    queries: &queries,
                    model: &model,
                },
            )
            .await?;
        }
        if control.is_some()
            && options.native_storage
            && let Some(budget) = &options.native_config.memory_budget
        {
            let usage = budget
                .breakdown()
                .class(relay_storage_native::MemoryClass::IndexWork);
            emit(
                json!({"event":"native_reservations","codec":mode,"peak_bytes":budget.peak_reserved(),
                "index_work_peak_bytes":usage.peak_reserved,"index_work_current_bytes":usage.reserved}),
            );
        }
    }
    db.close().await?;
    Ok(())
}
