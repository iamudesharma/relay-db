//! Query independently selected facts outside the old 64-record prefix.
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use relay_core::persistent_memory::{
    MemoryEmbedding, MemoryInput, MemoryRecall, MemoryScope, PersistentMemoryRequest,
    PersistentMemoryResult,
};
use relay_core::{Database, Options, Result, Tenant};
use serde_json::json;
use tokio::task::JoinSet;

#[path = "phase15_memory_scale/qualification.rs"]
mod qualification;

const COLLECTION: &str = "decisions";
const WORKERS: usize = 8;
const HOLDOUTS: usize = 24;
const SIZES: [usize; 3] = [1_000, 10_000, 100_000];
const EMBEDDING_DIMENSIONS: usize = 51;

fn memory_id(index: usize) -> String {
    format!("memory-{index:06}")
}

fn subject(index: usize) -> String {
    format!("customer-{index:06}")
}

fn term(index: usize) -> String {
    format!("fact{index:06}")
}

fn holdout_index(rows: usize, ordinal: usize) -> usize {
    let start = rows * 2 / 3;
    start + (rows - start) / HOLDOUTS * ordinal
}

fn holdout_embedding(stage: usize, ordinal: usize) -> (Vec<f32>, usize) {
    let mut values = vec![0.0; EMBEDDING_DIMENSIONS];
    let start = ordinal % 4 * 6;
    let sign = if ordinal & 4 == 0 { 1.0 } else { -1.0 };
    for (value, strength) in values[start..start + 6]
        .iter_mut()
        .zip([0.60, 0.59, 0.58, 0.57, 0.56, 0.55])
    {
        *value = sign * strength;
    }
    values[24 + ordinal] = 0.35;
    values[48 + stage] = 0.25;
    (values, start)
}

fn corpus_embedding(index: usize) -> Vec<f32> {
    for (stage, rows) in SIZES.into_iter().enumerate() {
        if let Some(ordinal) = (0..HOLDOUTS).find(|&ordinal| index == holdout_index(rows, ordinal))
        {
            let (mut values, start) = holdout_embedding(stage, ordinal);
            if ordinal % 2 == 1 {
                values[start + 4] = values[start].signum() * 0.66;
            }
            return values;
        }
    }
    let mut seed = (index as u64 + 1).wrapping_mul(0x9e3779b97f4a7c15);
    (0..EMBEDDING_DIMENSIONS)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed >> 40) as f32 / 8_388_608.0 - 1.0
        })
        .collect()
}

fn embedding(values: Vec<f32>) -> MemoryEmbedding {
    MemoryEmbedding {
        model: "heldout-memory".into(),
        version: "1".into(),
        values,
    }
}

fn vector_norm(values: &[f32]) -> f64 {
    values
        .iter()
        .map(|&value| f64::from(value).powi(2))
        .sum::<f64>()
        .sqrt()
}

fn exact_neighbors(stage: usize, rows: usize) -> Vec<Vec<String>> {
    let queries: Vec<_> = (0..HOLDOUTS)
        .map(|ordinal| {
            let (query, _) = holdout_embedding(stage, ordinal);
            let norm = vector_norm(&query);
            (query, norm)
        })
        .collect();
    let mut results: Vec<Vec<(usize, f64)>> =
        (0..HOLDOUTS).map(|_| Vec::with_capacity(11)).collect();
    for index in 0..rows {
        let candidate = corpus_embedding(index);
        let norm = vector_norm(&candidate);
        for ((query, query_norm), top) in queries.iter().zip(&mut results) {
            let dot = query
                .iter()
                .zip(&candidate)
                .map(|(&query, &candidate)| f64::from(query) * f64::from(candidate))
                .sum::<f64>();
            let score = dot / (norm * query_norm);
            let place = top.partition_point(|&(_, previous)| previous >= score);
            if place < 10 {
                top.insert(place, (index, score));
                top.truncate(10);
            }
        }
    }
    results
        .into_iter()
        .map(|top| top.into_iter().map(|(index, _)| memory_id(index)).collect())
        .collect()
}

fn fact(index: usize, revised: bool, semantic: bool) -> MemoryInput {
    let mut input: MemoryInput = serde_json::from_value(json!({
        "category":"preference","key":memory_id(index), "subject":subject(index),
        "text":if revised { format!("Correction {}", term(index)) } else { term(index) },
        "polarity":if revised { "negative" } else { "positive" },
        "valid_from_ms":if semantic && revised { 100 } else { 1 },"properties":{"live":true},
        "source":{"kind":"application","reference":memory_id(index)}
    }))
    .unwrap();
    if semantic {
        input.embedding = Some(embedding(corpus_embedding(index)));
    }
    input
}

async fn call(
    tenant: &Tenant<'_>,
    request: PersistentMemoryRequest,
) -> Result<PersistentMemoryResult> {
    tenant
        .persistent_memory(COLLECTION.to_owned(), MemoryScope::Private, request)
        .await
}

async fn write_range(
    database: &Database,
    key: &str,
    range: std::ops::Range<usize>,
    semantic: bool,
) -> Result<()> {
    let tenant = database.authenticate(key).await?;
    for index in range {
        let request = PersistentMemoryRequest::Remember {
            id: memory_id(index),
            mutation_id: format!("load-{index:06}"),
            input: fact(index, false, semantic),
        };
        let mut attempts = 0;
        loop {
            match call(&tenant, request.clone()).await {
                Ok(PersistentMemoryResult::Applied { version: 1, .. }) => break,
                Ok(reply) => panic!("unexpected acknowledgement {reply:?}"),
                Err(relay_core::Error::Overloaded | relay_core::Error::ShardUnavailable)
                    if attempts < 8 =>
                {
                    attempts += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(2 << attempts)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }
    Ok(())
}

async fn legacy_prefix(tenant: &Tenant<'_>) -> Result<HashSet<String>> {
    let mut ids = HashSet::with_capacity(64);
    let mut after = None;
    for _ in 0..2 {
        let PersistentMemoryResult::Page {
            records,
            next_after,
            ..
        } = call(
            tenant,
            PersistentMemoryRequest::List {
                after,
                limit: Some(32),
                category: None,
            },
        )
        .await?
        else {
            panic!("memory prefix was not pageable");
        };
        ids.extend(records.into_iter().map(|record| record.id));
        after = next_after;
    }
    assert_eq!(ids.len(), 64);
    Ok(ids)
}

async fn measure(tenant: &Tenant<'_>, rows: usize) -> Result<String> {
    let prefix = legacy_prefix(tenant).await?;
    let probes: Vec<_> = (rows / 2..rows)
        .step_by((rows / (3 * HOLDOUTS)).max(1))
        .filter(|&i| !prefix.contains(&memory_id(i)))
        .take(HOLDOUTS)
        .collect();
    assert_eq!(probes.len(), HOLDOUTS);
    for &index in &probes {
        for (kind, query) in [
            (
                "subject",
                MemoryRecall {
                    subject: Some(subject(index)),
                    valid_at_ms: Some(10),
                    ..MemoryRecall::default()
                },
            ),
            (
                "lexical",
                MemoryRecall {
                    text: Some(term(index)),
                    valid_at_ms: Some(10),
                    ..MemoryRecall::default()
                },
            ),
        ] {
            let started = Instant::now();
            let PersistentMemoryResult::Context { context } = call(
                tenant,
                PersistentMemoryRequest::Recall {
                    query: Box::new(query),
                },
            )
            .await?
            else {
                panic!("recall did not produce context");
            };
            let expected = memory_id(index);
            let found = context
                .records
                .iter()
                .position(|record| record.record.id == expected);
            println!(
                "{}",
                json!({"event":"query","rows":rows,"kind":kind,
                "expected":expected,"position":found,"complete":context.complete,
                "context_bytes":context.context_bytes,"ms":started.elapsed().as_secs_f64()*1000.0})
            );
            assert!(
                found.is_some(),
                "relevant fact missing outside legacy prefix: {expected}"
            );
        }
    }
    let PersistentMemoryResult::Context { context } = call(
        tenant,
        PersistentMemoryRequest::Recall {
            query: Box::new(MemoryRecall::default()),
        },
    )
    .await?
    else {
        unreachable!();
    };
    assert!(!context.complete);
    println!(
        "{}",
        json!({"event":"unfiltered","rows":rows,"complete":false,"returned":context.records.len()})
    );
    let index = probes[0];
    let id = memory_id(index);
    let applied = call(
        tenant,
        PersistentMemoryRequest::Correct {
            id: id.clone(),
            expected_version: 1,
            mutation_id: format!("correct-{rows:06}"),
            input: fact(index, true, false),
        },
    )
    .await?;
    assert!(matches!(
        applied,
        PersistentMemoryResult::Applied { version: 2, .. }
    ));
    Ok(id)
}

async fn measure_semantic(tenant: &Tenant<'_>, stage: usize, rows: usize) -> Result<String> {
    let prefix = legacy_prefix(tenant).await?;
    let started = Instant::now();
    let ground_truth = exact_neighbors(stage, rows);
    println!(
        "{}",
        json!({"event":"ground_truth","rows":rows,"queries":HOLDOUTS,
        "seconds":started.elapsed().as_secs_f64()})
    );
    let mut final_id = String::new();
    for (ordinal, exact) in ground_truth.into_iter().enumerate() {
        let index = holdout_index(rows, ordinal);
        let id = memory_id(index);
        assert_eq!(exact[0], id, "held-out target must rank first exactly");
        let result = call(
            tenant,
            PersistentMemoryRequest::Correct {
                id: id.clone(),
                expected_version: 1,
                mutation_id: format!("semantic-correction-{index}"),
                input: fact(index, true, true),
            },
        )
        .await?;
        assert!(matches!(
            result,
            PersistentMemoryResult::Applied { version: 2, .. }
        ));
        let (query, _) = holdout_embedding(stage, ordinal);
        for (kind, query, version) in [
            (
                "broad_semantic",
                MemoryRecall {
                    embedding: Some(embedding(query)),
                    valid_at_ms: Some(110),
                    limit: 10,
                    timeout_ms: 1000,
                    ..MemoryRecall::default()
                },
                2,
            ),
            (
                "historical_lexical",
                MemoryRecall {
                    text: Some(term(index)),
                    valid_at_ms: Some(10),
                    limit: 10,
                    timeout_ms: 1000,
                    ..MemoryRecall::default()
                },
                1,
            ),
        ] {
            let started = Instant::now();
            let PersistentMemoryResult::Context { context } = call(
                tenant,
                PersistentMemoryRequest::Recall {
                    query: Box::new(query),
                },
            )
            .await?
            else {
                panic!("recall did not produce context");
            };
            let ms = started.elapsed().as_secs_f64() * 1000.0;
            let found = context
                .records
                .iter()
                .position(|item| item.record.id == id && item.record.version == version);
            assert!(
                context
                    .records
                    .iter()
                    .all(|item| { item.record.id != id || item.record.version == version })
            );
            if kind == "broad_semantic" {
                assert!(!context.complete);
            } else {
                assert_eq!(found, Some(0));
            }
            println!(
                "{}",
                json!({
                    "event":"query","rows":rows,"kind":kind,
                    "family":if ordinal % 2 == 0 { "aligned" } else { "changed_dominant" },
                    "expected":id,"expected_version":version,"position":found,
                    "beyond_legacy_prefix":!prefix.contains(&id),"complete":context.complete,
                    "context_bytes":context.context_bytes,"ms":ms,
                    "exact_top10":(kind == "broad_semantic").then_some(&exact),
                    "exact_top10_recall":(kind == "broad_semantic").then(||
                        context.records.iter().filter(|item| exact.contains(&item.record.id)).count() as f64 / 10.0),
                    "returned":context.records.iter().map(|item| json!({
                        "id":item.record.id,"version":item.record.version,"similarity":item.similarity
                    })).collect::<Vec<_>>()
                })
            );
        }
        final_id = id;
    }
    Ok(final_id)
}

#[tokio::main]
async fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args.next().ok_or("expected sqlite or native")?;
    if backend == "--qualification" {
        return qualification::run(args).await;
    }
    #[cfg(feature = "native-multimodel")]
    if backend == "--qualification-hnsw" {
        return qualification::hnsw(args);
    }
    let max = args
        .next()
        .ok_or("expected maximum row count")?
        .parse::<usize>()?;
    let semantic = match args.next().as_deref() {
        None => false,
        Some("--semantic") => true,
        Some(_) => return Err("expected optional --semantic".into()),
    };
    if !SIZES.contains(&max) || args.next().is_some() {
        return Err("expected one of 1000, 10000 or 100000 followed by optional --semantic".into());
    }
    let directory = tempfile::tempdir()?;
    let mut options = Options::new(directory.path());
    options.initial_shards = 4;
    match backend.as_str() {
        "sqlite" => (),
        #[cfg(feature = "native-shared-wal")]
        "native" => {
            options.native_storage = true;
            options.native_durability = relay_core::NativeDurability::Global;
        }
        _ => return Err("backend not available".into()),
    }
    let database = Arc::new(Database::open(options.clone()).await?);
    let (_, token) = database.provision_tenant("scale".into()).await?;
    let (_, neighbor) = database.provision_tenant("neighbor".into()).await?;
    write_range(&database, &token, 0..1, semantic).await?;
    println!(
        "{}",
        json!({"event":"configuration","backend":backend,"workers":WORKERS,"max_rows":max,
        "query_holdouts":HOLDOUTS,"storage":"ephemeral test directory","transport":"embedded authenticated",
        "semantic":semantic,"embedding_dimensions":semantic.then_some(EMBEDDING_DIMENSIONS)})
    );

    let mut previous = 1;
    let mut final_id = String::new();
    for (stage, rows) in SIZES.into_iter().enumerate().filter(|&(_, n)| n <= max) {
        let started = Instant::now();
        let mut jobs = JoinSet::new();
        let width = (rows - previous).div_ceil(WORKERS);
        for from in (previous..rows).step_by(width) {
            let database = database.clone();
            let key = token.clone();
            jobs.spawn(async move {
                write_range(&database, &key, from..(from + width).min(rows), semantic).await
            });
        }
        while let Some(outcome) = jobs.join_next().await {
            outcome??;
        }
        println!(
            "{}",
            json!({"event":"insert","rows":rows,"inserted":rows-previous,"seconds":started.elapsed().as_secs_f64()})
        );
        let tenant = database.authenticate(&token).await?;
        final_id = if semantic {
            measure_semantic(&tenant, stage, rows).await?
        } else {
            measure(&tenant, rows).await?
        };
        previous = rows;
    }
    assert!(
        Arc::into_inner(database)
            .unwrap_or_else(|| panic!("workers retained database"))
            .close()
            .await
            .is_ok()
    );
    let database = Database::open(options).await?;
    let owner = database.authenticate(&token).await?;
    let other = database.authenticate(&neighbor).await?;
    let response = call(
        &other,
        PersistentMemoryRequest::Inspect {
            id: final_id.clone(),
        },
    )
    .await?;
    assert!(matches!(
        response,
        PersistentMemoryResult::Record { record: None }
    ));
    let response = call(
        &owner,
        PersistentMemoryRequest::History {
            id: final_id.clone(),
        },
    )
    .await?;
    let PersistentMemoryResult::History { versions } = response else {
        unreachable!()
    };
    assert_eq!(
        versions
            .iter()
            .map(|record| record.version)
            .collect::<Vec<_>>(),
        [2, 1]
    );
    let forgotten = call(
        &owner,
        PersistentMemoryRequest::Forget {
            id: final_id.clone(),
            expected_version: 2,
            mutation_id: "final-forget".into(),
        },
    )
    .await?;
    assert!(matches!(
        forgotten,
        PersistentMemoryResult::Applied { version: 3, .. }
    ));
    let forgotten = call(&owner, PersistentMemoryRequest::History { id: final_id }).await?;
    assert!(
        matches!(forgotten, PersistentMemoryResult::History { versions } if versions.is_empty())
    );
    println!(
        "{}",
        json!({"event":"recovery","authorization":true,"history":[2,1],"forgotten":true})
    );
    database.close().await?;
    Ok(())
}
