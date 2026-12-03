//! Independent benchmark driver. Query results and diagnostic traces stay local.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufReader, Read, Seek};
use std::path::{Path, PathBuf};

use relay_core::{
    PermitTiming, ShardId,
    persistent_memory::{EmbeddingModel, MemoryRevisionRef},
};
use serde::Deserialize;
use serde_json::Value;

use super::*;

const QUALIFICATION_SIZES: [usize; 2] = [10_000, 100_000];
const WARM_REPEATS: usize = 3;
const NEIGHBOR_COLLECTION: &str = "unrelated-project";

#[derive(Clone, Copy)]
enum Budget {
    Default,
    Short,
    Long,
}

impl Budget {
    fn profile(self) -> (&'static str, u64) {
        match self {
            Self::Default => ("default", 250),
            Self::Short => ("short", 1_000),
            Self::Long => ("long", 2_000),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct FixtureRecord {
    text: Option<String>,
    key: Option<String>,
    polarity: Option<String>,
}

#[derive(Deserialize)]
struct FixtureCase {
    id: String,
    family: String,
    rows: usize,
    query: Vec<f32>,
    ground_truth: Vec<usize>,
    labels: BTreeMap<usize, u8>,
    excluded: Option<usize>,
}

#[derive(Deserialize)]
struct Fixture {
    source: String,
    split: String,
    dimensions: usize,
    model: String,
    vectors: PathBuf,
    records: BTreeMap<usize, FixtureRecord>,
    cases: Vec<FixtureCase>,
    synthetic: bool,
}

impl Fixture {
    fn embedding(&self, values: Vec<f32>) -> MemoryEmbedding {
        MemoryEmbedding {
            model: self.model.clone(),
            version: "1".into(),
            values,
        }
    }

    fn fact(&self, row: usize, vector: Vec<f32>, revision: bool) -> MemoryInput {
        let meta = self.records.get(&row);
        let source_text = meta.and_then(|meta| meta.text.as_deref());
        let body = match (source_text, revision) {
            (Some(text), false) => text.to_owned(),
            (Some(text), true) => format!("Corrected record {}. {text}", term(row)),
            (None, false) => format!("Background record {}.", term(row)),
            (None, true) => format!("Corrected record {}.", term(row)),
        };
        let text = if revision || source_text.is_none() {
            body
        } else {
            // This unique term is a historical exact-ID control, not input to ANN.
            format!("{} {body}", term(row))
        };
        let group = meta.and_then(|meta| meta.key.as_deref());
        let polarity = meta.and_then(|meta| meta.polarity.as_deref());
        let id = memory_id(row);
        let mut input: MemoryInput = serde_json::from_value(json!({
            "category":"qualification", "key":group.unwrap_or(&id), "text":text,
            "subject":group, "polarity":polarity.unwrap_or("neutral"),
            "valid_from_ms":if revision {100} else {1},
            "properties":{"project":"selected-project"},
            "source":{"kind":"application","reference":id}
        }))
        .expect("fixture format validated");
        input.embedding = Some(self.embedding(vector));
        input
    }
}

fn read_vector(reader: &mut impl Read, buffer: &mut [u8]) -> std::io::Result<Vec<f32>> {
    reader.read_exact(buffer)?;
    Ok(buffer
        .chunks_exact(4)
        .map(|bytes| f32::from_le_bytes(bytes.try_into().unwrap()))
        .collect())
}

fn read_at(path: &Path, stride: usize, row: usize) -> std::io::Result<BufReader<File>> {
    let mut reader = BufReader::new(File::open(path)?);
    reader.seek(std::io::SeekFrom::Start((stride * row) as u64))?;
    Ok(reader)
}

async fn insert_range(
    database: Arc<Database>,
    token: String,
    fixture: Arc<Fixture>,
    range: std::ops::Range<usize>,
) -> Result<()> {
    let tenant = database.authenticate(&token).await?;
    let stride = fixture.dimensions * 4;
    let mut reader = read_at(&fixture.vectors, stride, range.start)?;
    let mut buffer = vec![0; stride];
    for index in range {
        let vector = read_vector(&mut reader, &mut buffer)?;
        let request = PersistentMemoryRequest::Remember {
            id: memory_id(index),
            mutation_id: format!("fixture-load-{index}"),
            input: fixture.fact(index, vector, false),
        };
        let mut attempts = 0;
        loop {
            match call(&tenant, request.clone()).await {
                Ok(PersistentMemoryResult::Applied { version: 1, .. }) => break,
                Ok(reply) => panic!("unexpected insert acknowledgement {reply:?}"),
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

async fn load(
    database: &Arc<Database>,
    token: &str,
    fixture: &Arc<Fixture>,
    previous: usize,
    rows: usize,
) -> Result<()> {
    let started = Instant::now();
    let width = (rows - previous).div_ceil(WORKERS);
    let mut jobs = JoinSet::new();
    for from in (previous..rows).step_by(width) {
        jobs.spawn(insert_range(
            database.clone(),
            token.to_owned(),
            fixture.clone(),
            from..(from + width).min(rows),
        ));
    }
    while let Some(result) = jobs.join_next().await {
        result.expect("fixture writer completed")?;
    }
    let tenant = database.authenticate(token).await?;
    for case in fixture.cases.iter().filter(|c| c.rows == rows) {
        let Some(row) = case.excluded else {
            continue;
        };
        let mut input = fixture.fact(row, case.query.clone(), false);
        input
            .properties
            .insert("project".into(), json!("unrelated-project"));
        let result = tenant
            .persistent_memory(
                NEIGHBOR_COLLECTION.into(),
                MemoryScope::Private,
                PersistentMemoryRequest::Remember {
                    id: format!("neighbor-{}", memory_id(row)),
                    mutation_id: format!("neighbor-load-{row}"),
                    input,
                },
            )
            .await?;
        assert!(matches!(
            result,
            PersistentMemoryResult::Applied { version: 1, .. }
        ));
    }
    println!(
        "{}",
        json!({"event":"insert","rows":rows,"inserted":rows-previous,
            "seconds":started.elapsed().as_secs_f64()})
    );
    Ok(())
}

fn row_id(id: &str) -> usize {
    id.strip_prefix("memory-")
        .and_then(|digits| digits.parse().ok())
        .unwrap_or_else(|| panic!("unrecognized fixture memory id {id}"))
}

fn labels(case: &FixtureCase, returned: &[usize]) -> Value {
    let gains = returned
        .iter()
        .map(|row| case.labels.get(row).copied().unwrap_or(0));
    let dcg = |grades: &[u8]| {
        grades
            .iter()
            .enumerate()
            .take(10)
            .map(|(rank, grade)| ((1u32 << grade) - 1) as f64 / ((rank + 2) as f64).log2())
            .sum::<f64>()
    };
    let mut ideal: Vec<_> = case.labels.values().copied().collect();
    ideal.sort_unstable_by(|a, b| b.cmp(a));
    let realized: Vec<_> = gains.collect();
    let positive = ideal.iter().filter(|&&grade| grade >= 2).count();
    let found = realized.iter().filter(|&&grade| grade >= 2).count();
    json!({
        "judged_positive":positive, "labeled_positive_returned":found,
        "labeled_precision_at_10":found as f64 / 10.0,
        "labeled_recall_at_10":(positive > 0).then(|| found as f64/positive as f64),
        "labeled_mrr_at_10":realized.iter().position(|&grade| grade >= 2)
            .map_or(0.0, |rank| 1.0/(rank+1) as f64),
        "labeled_ndcg_at_10":(dcg(&ideal) > 0.0).then(|| dcg(&realized) / dcg(&ideal)),
        "unjudged_returned":returned.iter().filter(|id| !case.labels.contains_key(id)).count(),
    })
}

async fn query(
    tenant: &Tenant<'_>,
    fixture: &Fixture,
    case: &FixtureCase,
    phase: &str,
    round: usize,
    budget: Budget,
) -> Result<bool> {
    let (mode, timeout_ms) = budget.profile();
    let request = MemoryRecall {
        embedding: Some(fixture.embedding(case.query.clone())),
        limit: 10,
        timeout_ms,
        ..MemoryRecall::default()
    };
    let permit = PermitTiming::now();
    let started = Instant::now();
    let diagnostic = permit
        .measure(tenant.persistent_memory_recall_diagnostic(
            COLLECTION.to_owned(),
            MemoryScope::Private,
            request,
        ))
        .await;
    let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
    let permit = permit.snapshot();
    let (context, stages) = match diagnostic {
        Ok(value) => value,
        Err(error) => {
            println!(
                "{}",
                json!({"event":"query","fixture":fixture.split,"rows":case.rows,
                    "case":case.id,"family":case.family,"phase":phase,"round":round,"mode":mode,
                    "elapsed_ms":elapsed_ms,"error":format!("{error:?}"),"permit":permit})
            );
            return Ok(false);
        }
    };
    let returned: Vec<_> = context
        .records
        .iter()
        .map(|r| row_id(&r.record.id))
        .collect();
    assert!(context.records.iter().all(|r| {
        r.record.properties.get("project").and_then(Value::as_str) == Some("selected-project")
    }));
    let hit_count = returned
        .iter()
        .filter(|row| case.ground_truth.contains(row))
        .count();
    println!(
        "{}",
        json!({"event":"query","fixture":fixture.split,"rows":case.rows,
            "case":case.id,"family":case.family,"phase":phase,"round":round,"mode":mode,
            "elapsed_ms":elapsed_ms,"exact_recall_at_10":hit_count as f64 / 10.0,
            "ground_truth":case.ground_truth,"complete":context.complete,"empty":returned.is_empty(),
            "conflicts":context.conflicts.len(),"labels":labels(case,&returned),
            "returned":context.records.iter().map(|r| json!({"row":row_id(&r.record.id),
                "version":r.record.version,"exact_cosine":r.similarity})).collect::<Vec<_>>(),
            "diagnostics":stages,"permit":permit})
    );
    Ok(true)
}

async fn storage_sample(
    database: &Database,
    shard: ShardId,
    rows: usize,
    phase: &str,
) -> Result<()> {
    #[cfg(feature = "native-storage")]
    if let Some(memory) = database.native_memory_usage() {
        let view = database.native_shard_diagnostics(shard).await?;
        println!(
            "{}",
            json!({"event":"storage","rows":rows,"phase":phase,
                "vfs_data_reads":view.data.reads,"vfs_data_read_bytes":view.data.read_bytes,
                "vfs_wal_reads":view.wal.reads,"vfs_wal_read_bytes":view.wal.read_bytes,
                "cached_internal_pages":view.working_set.internal_cache_pages,
                "cached_leaf_pages":view.working_set.leaf_cache_pages,
                "cached_overflow_pages":view.working_set.overflow_cache_pages,
                "cached_other_pages":view.working_set.other_cache_pages,
                "page_count_high_water":view.working_set.page_id_high_water,
                "global_budget":memory})
        );
    }
    #[cfg(not(feature = "native-storage"))]
    let _ = (database, shard, rows, phase);
    Ok(())
}

async fn linear_artifact(
    database: &Database,
    root: &Path,
    token: &str,
    fixture: &Fixture,
    rows: usize,
    reuse: bool,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let tenant = database.authenticate(token).await?;
    let started = Instant::now();
    let response = call(
        &tenant,
        PersistentMemoryRequest::ReindexEmbedding {
            embedding: EmbeddingModel {
                model: fixture.model.clone(),
                version: "1".into(),
                dimensions: fixture.dimensions,
            },
        },
    )
    .await?;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let PersistentMemoryResult::Reindexed {
        indexed,
        next_after: None,
        complete: true,
    } = response
    else {
        return Err("Linear Int8 publication did not complete".into());
    };
    let mut files = 0;
    let mut bytes = 0;
    for entry in std::fs::read_dir(root.join("derived-vector-v1"))? {
        let entry = entry?;
        if entry.file_name().to_string_lossy().ends_with(".memory.vq") {
            files += 1;
            bytes += entry.metadata()?.len();
        }
    }
    println!(
        "{}",
        json!({"event":"artifact","rows":rows,"operation":if reuse {"verify_reuse"} else {"build"},
            "indexed":indexed,"files":files,"bytes":bytes,"ms":ms})
    );
    let expected_indexed = if reuse { 0 } else { rows };
    if indexed != expected_indexed || files != 1 || bytes == 0 {
        return Err("unexpected Linear Int8 artifact publication evidence".into());
    }
    Ok(())
}

async fn benchmark_stage(
    database: &Database,
    shard: ShardId,
    token: &str,
    fixture: &Fixture,
    rows: usize,
    repeats: usize,
    linear: bool,
) -> Result<()> {
    let cases: Vec<_> = fixture.cases.iter().filter(|c| c.rows == rows).collect();
    assert!(!cases.is_empty());
    let tenant = database.authenticate(token).await?;
    let mut success = 0;
    let budgets: &[Budget] = if linear {
        &[Budget::Long, Budget::Short, Budget::Default]
    } else {
        &[Budget::Long, Budget::Short]
    };
    for round in 0..repeats {
        for (ordinal, case) in cases
            .iter()
            .cycle()
            .skip(round)
            .take(cases.len())
            .enumerate()
        {
            for &budget in budgets
                .iter()
                .cycle()
                .skip((round + ordinal) % budgets.len())
                .take(budgets.len())
            {
                success += usize::from(query(&tenant, fixture, case, "warm", round, budget).await?);
            }
        }
        storage_sample(database, shard, rows, "after_warm").await?;
    }
    println!(
        "{}",
        json!({"event":"stage","rows":rows,"expected":budgets.len()*repeats*cases.len(),"successful":success})
    );
    Ok(())
}

async fn history_and_isolation(
    database: Database,
    options: Options,
    token: &str,
    neighbor: &str,
    fixture: &Fixture,
    rows: usize,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let row = fixture
        .cases
        .iter()
        .find(|case| case.rows == rows)
        .ok_or("no final-size cases")?
        .ground_truth[0];
    let id = memory_id(row);
    let stride = fixture.dimensions * 4;
    let mut reader = read_at(&fixture.vectors, stride, row)?;
    let vector = read_vector(&mut reader, &mut vec![0; stride])?;
    let owner = database.authenticate(token).await?;
    let corrected = call(
        &owner,
        PersistentMemoryRequest::Correct {
            id: id.clone(),
            expected_version: 1,
            mutation_id: "fixture-correct".into(),
            input: fixture.fact(row, vector, true),
        },
    )
    .await?;
    assert!(matches!(
        corrected,
        PersistentMemoryResult::Applied { version: 2, .. }
    ));
    database.close().await?;
    let database = Database::open(options).await?;
    let owner = database.authenticate(token).await?;
    let other = database.authenticate(neighbor).await?;
    let isolated = call(&other, PersistentMemoryRequest::Inspect { id: id.clone() }).await?;
    assert!(matches!(
        isolated,
        PersistentMemoryResult::Record { record: None }
    ));
    for (valid_at, expected_version) in [(10, 1), (110, 2)] {
        let started = Instant::now();
        let result = call(
            &owner,
            PersistentMemoryRequest::Recall {
                query: Box::new(MemoryRecall {
                    text: Some(term(row)),
                    identities: Some(vec![MemoryRevisionRef {
                        id: id.clone(),
                        version: expected_version,
                    }]),
                    valid_at_ms: Some(valid_at),
                    ..MemoryRecall::default()
                }),
            },
        )
        .await?;
        assert!(matches!(result, PersistentMemoryResult::Context { context }
            if context.records.iter().any(|r| r.record.id == id && r.record.version == expected_version)));
        println!(
            "{}",
            json!({"event":"history_query","rows":rows,"mode":"exact_revision",
                "valid_at_ms":valid_at,"version":expected_version,
                "elapsed_ms":started.elapsed().as_secs_f64()*1000.0})
        );

        let started = Instant::now();
        let (context, diagnostics) = owner
            .persistent_memory_recall_diagnostic(
                COLLECTION.to_owned(),
                MemoryScope::Private,
                MemoryRecall {
                    text: Some(term(row)),
                    valid_at_ms: Some(valid_at),
                    ..MemoryRecall::default()
                },
            )
            .await?;
        let found = context
            .records
            .iter()
            .any(|record| record.record.id == id && record.record.version == expected_version);
        println!(
            "{}",
            json!({"event":"history_query","rows":rows,"mode":"lexical_valid_time",
                "valid_at_ms":valid_at,"version":expected_version,"found":found,
                "complete":context.complete,"elapsed_ms":started.elapsed().as_secs_f64()*1000.0,
                "diagnostics":diagnostics})
        );
        assert!(found);
    }
    let result = call(
        &owner,
        PersistentMemoryRequest::Forget {
            id: id.clone(),
            expected_version: 2,
            mutation_id: "fixture-forget".into(),
        },
    )
    .await?;
    assert!(matches!(
        result,
        PersistentMemoryResult::Applied { version: 3, .. }
    ));
    assert!(
        matches!(call(&owner, PersistentMemoryRequest::History { id }).await?,
        PersistentMemoryResult::History { versions } if versions.is_empty())
    );
    println!(
        "{}",
        json!({"event":"recovery","authorization":true,"prior_and_current":true,"forgotten":true})
    );
    database.close().await?;
    Ok(())
}

pub async fn run(
    mut args: std::iter::Skip<std::env::Args>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let backend = args.next().ok_or("expected sqlite or native")?;
    let fixture: Fixture = serde_json::from_reader(BufReader::new(File::open(
        args.next().ok_or("expected fixture manifest")?,
    )?))?;
    let maximum: usize = args.next().ok_or("expected maximum row count")?.parse()?;
    let repeats = args
        .next()
        .map(|n| n.parse())
        .transpose()?
        .unwrap_or(WARM_REPEATS);
    let index_mode = args.next();
    let linear = index_mode.as_deref() == Some("linear");
    if !QUALIFICATION_SIZES.contains(&maximum)
        || !(1..=5).contains(&repeats)
        || index_mode.is_some() && !linear
        || args.next().is_some()
        || !(1..=1_024).contains(&fixture.dimensions)
        || fixture
            .cases
            .iter()
            .any(|c| c.query.len() != fixture.dimensions || c.ground_truth.len() != 10)
    {
        return Err(
            "invalid qualification fixture size, shape, repeat count, or index mode".into(),
        );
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
    let fixture = Arc::new(fixture);
    let mut database = Arc::new(Database::open(options.clone()).await?);
    let (shard, token) = database.provision_tenant("qualification".into()).await?;
    let (_, neighbor) = database.provision_tenant("isolation".into()).await?;
    println!(
        "{}",
        json!({"event":"configuration","backend":backend,"workers":WORKERS,
        "fixture":fixture.split,"source":fixture.source,"model":fixture.model,"synthetic":fixture.synthetic,
        "dimensions":fixture.dimensions,"max_rows":maximum,"warm_repeats":repeats,
        "linear_artifact":linear,"query_budgets_ms":if linear {vec![250,1_000,2_000]} else {vec![1_000,2_000]},
        "transport":"embedded authenticated","first_after_reopen":"OS file cache not flushed"})
    );
    let mut previous = 0;
    for rows in QUALIFICATION_SIZES
        .into_iter()
        .filter(|&rows| rows <= maximum)
    {
        load(&database, &token, &fixture, previous, rows).await?;
        if linear {
            linear_artifact(&database, directory.path(), &token, &fixture, rows, false).await?;
            storage_sample(&database, shard, rows, "after_build").await?;
        }
        let cases: Vec<_> = fixture.cases.iter().filter(|c| c.rows == rows).collect();
        let first_case = *cases.first().ok_or("no cases")?;
        let (first_budget, second_budget) = if (rows == maximum) == (backend == "native") {
            (Budget::Long, Budget::Short)
        } else {
            (Budget::Short, Budget::Long)
        };
        let probes = if linear {
            let alternate = cases[cases.len() / 2];
            vec![
                (first_case, first_budget),
                (first_case, Budget::Default),
                (first_case, second_budget),
                (alternate, second_budget),
                (alternate, Budget::Default),
                (alternate, first_budget),
            ]
        } else {
            vec![(first_case, first_budget), (first_case, second_budget)]
        };
        for (round, (case, budget)) in probes.into_iter().enumerate() {
            Arc::into_inner(database)
                .expect("fixture workers released database")
                .close()
                .await?;
            let started = Instant::now();
            database = Arc::new(Database::open(options.clone()).await?);
            println!(
                "{}",
                json!({"event":"reopen","rows":rows,"round":round,
                "ms":started.elapsed().as_secs_f64()*1000.0})
            );
            // First database recall after a runtime reopen; the OS cache is not flushed.
            let tenant = database.authenticate(&token).await?;
            query(&tenant, &fixture, case, "first_after_reopen", round, budget).await?;
            storage_sample(&database, shard, rows, "after_first").await?;
        }
        if linear {
            linear_artifact(&database, directory.path(), &token, &fixture, rows, true).await?;
        }
        benchmark_stage(&database, shard, &token, &fixture, rows, repeats, linear).await?;
        previous = rows;
    }
    history_and_isolation(
        Arc::into_inner(database).expect("fixture workers released database"),
        options,
        &token,
        &neighbor,
        &fixture,
        maximum,
    )
    .await
}

#[cfg(feature = "native-multimodel")]
pub fn hnsw(
    mut args: std::iter::Skip<std::env::Args>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    use relay_core::retrieval_vector::{HnswConfig, HnswIndex};
    const COLLECTION_BUDGET: usize = 96 << 20;
    const EF: usize = 128;
    let fixture: Fixture = serde_json::from_reader(BufReader::new(File::open(
        args.next().ok_or("expected fixture manifest")?,
    )?))?;
    if args.next().is_some() || !(1..=384).contains(&fixture.dimensions) {
        return Err("invalid HNSW qualification fixture shape or arguments".into());
    }
    let config = HnswConfig::default();
    // Zero-padding leaves cosine geometry unchanged and matches the existing index's supported spaces.
    let dimension = 384;
    let distance = relay_core::Distance::Cosine;
    for rows in QUALIFICATION_SIZES {
        let estimate = HnswIndex::estimated_bytes(dimension, config, rows)?;
        if estimate > COLLECTION_BUDGET {
            println!(
                "{}",
                json!({"event":"refuse","rows":rows,"method":"resident_hnsw",
                "budget_bytes":COLLECTION_BUDGET,"estimated_bytes":estimate})
            );
            continue;
        }
        let started = Instant::now();
        let mut index = HnswIndex::new(dimension, distance, config, rows, COLLECTION_BUDGET)?;
        let mut reader = read_at(&fixture.vectors, fixture.dimensions * 4, 0)?;
        let mut buffer = vec![0; fixture.dimensions * 4];
        for _ in 0..rows {
            let mut vector = read_vector(&mut reader, &mut buffer)?;
            vector.resize(dimension, 0.0);
            index.insert(&vector, &mut || Ok(()))?;
        }
        println!(
            "{}",
            json!({"event":"build","rows":rows,"method":"resident_hnsw",
            "m":config.m,"ef_construction":config.ef_construction,"retained_bytes":index.retained_bytes(),
            "estimated_bytes":estimate,"seconds":started.elapsed().as_secs_f64()})
        );
        for case in fixture.cases.iter().filter(|c| c.rows == rows) {
            let mut vector = case.query.clone();
            vector.resize(dimension, 0.0);
            let started = Instant::now();
            let hits = index.search(&vector, 10, EF, |_| true, &mut || Ok(()))?;
            let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
            let ids: Vec<_> = hits.iter().map(|hit| hit.slot as usize).collect();
            let found = ids
                .iter()
                .filter(|id| case.ground_truth.contains(id))
                .count();
            println!(
                "{}",
                json!({"event":"query","rows":rows,"method":"resident_hnsw",
                "family":case.family,"case":case.id,"ef":EF,"recall_at_10":found as f64/10.0,
                "returned":ids,"elapsed_ms":elapsed_ms})
            );
        }
    }
    Ok(())
}
