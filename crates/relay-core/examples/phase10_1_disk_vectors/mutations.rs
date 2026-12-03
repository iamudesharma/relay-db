use super::*;
use std::fs;

const REBUILD: SearchRequest = SearchRequest::Rebuild {
    timeout_ms: 300_000,
};

pub(super) struct Fixture<'a> {
    pub corpus: &'a Path,
    pub rows: usize,
    pub dimensions: usize,
    pub queries: &'a [Vec<f32>],
    pub model: &'a str,
}

type Changes = BTreeMap<usize, Option<Vec<f32>>>;

fn derived_files(options: &Options) -> Result<BTreeMap<String, u64>> {
    fs::read_dir(options.data_dir.join("derived-vector-v1"))?
        .map(|entry| {
            let entry = entry?;
            Ok((
                entry.file_name().to_string_lossy().into_owned(),
                entry.metadata()?.len(),
            ))
        })
        .collect()
}

struct Screen<'a> {
    fixture: &'a Fixture<'a>,
    truth: Vec<Vec<String>>,
    deleted: std::collections::BTreeSet<String>,
    watermark: &'a str,
    case: &'a str,
}

struct Concurrent {
    result: Result<SearchResult>,
    query: usize,
    start_ms: f64,
    end_ms: f64,
}

impl Screen<'_> {
    async fn query(&self, t: &Tenant<'_>, arm: &str, index: usize) -> Result<()> {
        let request = query(
            &self.fixture.queries[index],
            128,
            false,
            self.fixture.rows + 1_000,
            self.fixture.model,
            Some(32),
        )?;
        let start = Instant::now();
        let result = t.search(COLLECTION.into(), request).await;
        let ms = start.elapsed().as_secs_f64() * 1e3;
        match result {
            Ok(SearchResult::Matches {
                hits,
                plan,
                plan_details,
                approximate,
                incomplete,
                watermark,
                ..
            }) => {
                if watermark != self.watermark || hits.iter().any(|h| self.deleted.contains(&h.id))
                {
                    return Err(Error::Invalid("stale or deleted mutation benchmark hit"));
                }
                let ids: Vec<_> = hits.iter().map(|h| h.id.as_str()).collect();
                let recall = ids
                    .iter()
                    .filter(|&&id| self.truth[index].iter().any(|candidate| candidate == id))
                    .count() as f64
                    / 10.0;
                emit(
                    json!({"event":"mutation_query","case":self.case,"arm":arm,"query":index,
                    "ms":ms,"watermark":watermark,"plan":plan,"plan_details":plan_details,
                    "approximate":approximate,"incomplete":incomplete,"recall_at_10":recall,"ids":ids}),
                );
            }
            Ok(_) => return Err(Error::Invalid("expected mutation benchmark results")),
            Err(error) => emit(json!({"event":"mutation_query","case":self.case,"arm":arm,
                "query":index,"ms":ms,"error":format!("{error:?}")})),
        }
        Ok(())
    }

    async fn screen(&self, t: &Tenant<'_>, arm: &str) -> Result<()> {
        for index in 0..self.fixture.queries.len() {
            self.query(t, arm, index).await?;
        }
        Ok(())
    }

    fn concurrent(&self, arm: &str, concurrent: Concurrent, publication_ms: f64) -> Result<()> {
        let Concurrent {
            result,
            query,
            start_ms,
            end_ms,
        } = concurrent;
        let ms = end_ms - start_ms;
        let mut row = json!({"event":"mutation_concurrent_query","case":self.case,"arm":arm,"query":query,"ms":ms,
            "query_start_ms":start_ms,"query_end_ms":end_ms,"publication_end_ms":publication_ms});
        match result {
            Ok(SearchResult::Matches {
                hits,
                watermark,
                plan,
                plan_details,
                approximate,
                incomplete,
                ..
            }) => {
                if watermark != self.watermark || hits.iter().any(|h| self.deleted.contains(&h.id))
                {
                    return Err(Error::Invalid("stale concurrent mutation benchmark result"));
                }
                let ids: Vec<_> = hits.iter().map(|h| h.id.as_str()).collect();
                let recall = ids
                    .iter()
                    .filter(|&&id| self.truth[query].iter().any(|candidate| candidate == id))
                    .count() as f64
                    / 10.0;
                row["plan"] = json!(plan);
                row["plan_details"] = json!(plan_details);
                row["watermark"] = json!(watermark);
                row["hits"] = json!(hits.len());
                row["ids"] = json!(ids);
                row["recall_at_10"] = json!(recall);
                row["approximate"] = json!(approximate);
                row["incomplete"] = json!(incomplete);
            }
            Ok(_) => {
                return Err(Error::Invalid(
                    "unexpected concurrent mutation benchmark result",
                ));
            }
            Err(error) => row["error"] = json!(format!("{error:?}")),
        }
        emit(row);
        Ok(())
    }
}

async fn publish(
    t: &Tenant<'_>,
    fixture: &Fixture<'_>,
    probe: usize,
) -> Result<(SearchState, f64, Concurrent)> {
    let request = query(
        &fixture.queries[probe],
        128,
        false,
        fixture.rows + 1_000,
        fixture.model,
        Some(32),
    )?;
    let start = Instant::now();
    let elapsed_ms = || start.elapsed().as_secs_f64() * 1e3;
    let timed_publication = async {
        let patched = state(t, REBUILD).await?;
        Ok::<_, Error>((patched, elapsed_ms()))
    };
    let timed_query = async {
        let start_ms = elapsed_ms();
        let result = t.search(COLLECTION.into(), request).await;
        Concurrent {
            result,
            query: probe,
            start_ms,
            end_ms: elapsed_ms(),
        }
    };
    let (patched, concurrent) = tokio::join!(timed_publication, timed_query);
    let (patched, ms) = patched?;
    Ok((patched, ms, concurrent))
}

pub(super) async fn run(
    mut db: Database,
    options: &Options,
    credential: &str,
    fixture: Fixture<'_>,
) -> Result<Database> {
    let tenant = db.authenticate(credential).await?;
    let mut corpus = BufReader::new(File::open(fixture.corpus)?);
    let mut bytes = vec![0; fixture.dimensions * 4];
    let mut inserted = fixture.rows;
    let mut base = 0;
    let mut changes = Changes::new();
    let mut final_watermark = String::new();
    for (ordinal, (case, count, offset, compare)) in [
        ("insert-1", 1, 0, true),
        ("update-1", 1, 1, true),
        ("delete-1", 1, 2, true),
        ("mixed-10", 10, 0, true),
        ("mixed-100", 100, 0, true),
        ("mixed-1000", 1000, 0, true),
        ("successive-30-a", 30, 0, false),
        ("successive-30-b", 30, 0, false),
        ("successive-30-c", 30, 0, false),
        ("metadata-only", 1, 3, false),
    ]
    .into_iter()
    .enumerate()
    {
        let files_before = derived_files(options)?;
        let mut mutations = Vec::with_capacity(count);
        let mut mutation_counts = [0; 4];
        for index in 0..count {
            let kind = if offset == 3 { 3 } else { (index + offset) % 3 };
            let mut vector = read_vector(&mut corpus, &mut bytes)?;
            let mutation = match kind {
                0 => {
                    vector.rotate_left(3);
                    changes.insert(inserted, Some(vector.clone()));
                    let mutation = record(inserted, vector, fixture.model);
                    inserted += 1;
                    mutation
                }
                1 => {
                    vector.rotate_left(17);
                    changes.insert(base, Some(vector.clone()));
                    record(base, vector, fixture.model)
                }
                2 => {
                    changes.insert(base, None);
                    ModelMutation::DeleteVector(record_id(base))
                }
                _ => {
                    let ModelMutation::UpsertVector(mut embedding) =
                        record(base, vector, fixture.model)
                    else {
                        unreachable!("fixture record is a vector");
                    };
                    embedding
                        .metadata
                        .insert("evidence".into(), "availability/metadata".into());
                    ModelMutation::PutVector {
                        embedding,
                        properties: json!({"review":"published"}),
                    }
                }
            };
            base += 1;
            mutation_counts[kind] += 1;
            mutations.push(mutation);
        }

        let mut ack_ms = Vec::new();
        let batch_rows = 6144 / fixture.dimensions;
        for (batch, writes) in mutations.chunks(batch_rows).enumerate() {
            let writes = writes.to_vec();
            let start = Instant::now();
            tenant
                .model_transact(COLLECTION.into(), writes, Some(format!("{case}-{batch}")))
                .await?;
            ack_ms.push(start.elapsed().as_secs_f64() * 1e3);
        }
        let stale = state(&tenant, SearchRequest::Status).await?;
        if stale.ready {
            return Err(Error::Invalid(
                "expected stale mutation benchmark generation",
            ));
        }
        emit(
            json!({"event":"mutation_ack","case":case,"insertions":mutation_counts[0],
            "updates":mutation_counts[1],"deletions":mutation_counts[2],
            "metadata_updates":mutation_counts[3],"ack_ms":ack_ms,
            "watermark":stale.source_watermark}),
        );

        if offset == 3 {
            let SearchRequest::Query { query: mut target } = query(
                &fixture.queries[0],
                128,
                false,
                fixture.rows + 1_000,
                fixture.model,
                Some(32),
            )?
            else {
                unreachable!("fixture query is a ranking request");
            };
            let id = record_id(base - 1);
            target.filter.ids = Some(vec![id.clone()]);
            target
                .filter
                .equal
                .insert("review".into(), json!("published"));
            let SearchResult::Matches {
                hits,
                watermark,
                approximate,
                ..
            } = tenant
                .search(COLLECTION.into(), SearchRequest::Query { query: target })
                .await?
            else {
                return Err(Error::Invalid("expected filtered metadata result"));
            };
            if approximate
                || watermark != stale.source_watermark
                || hits.len() != 1
                || hits[0].id != id
                || hits[0].evidence.as_deref() != Some("availability/metadata")
            {
                return Err(Error::Invalid(
                    "metadata-only mutation not visible in pinned exact query",
                ));
            }
            emit(json!({"event":"mutation_metadata_check","id":id,
                "version":hits[0].version,"watermark":watermark,"exact":true}));
        }

        // Run the timed publication immediately after obtaining the stale state.
        // Updated ground truth is built outside that timed interval.
        let probe = ordinal % fixture.queries.len();
        let (patched, ms, concurrent) = publish(&tenant, &fixture, probe).await?;
        if !patched.ready || patched.source_watermark != stale.source_watermark {
            return Err(Error::Invalid("unexpected mutation benchmark watermark"));
        }
        let patched_files = derived_files(options)?;
        let sidecar_written = patched_files
            .iter()
            .filter(|(name, _)| name.ends_with(".vq-delta"))
            .map(|(_, &bytes)| bytes)
            .sum::<u64>();
        let total_bytes = patched.persistent_bytes.unwrap_or_default();
        let written_bytes = if sidecar_written > 0 {
            sidecar_written
        } else {
            total_bytes
        };
        emit(
            json!({"event":"mutation_publish","case":case,"arm":"normal","ms":ms,
            "state":patched,"before_files":files_before,"after_files":patched_files,
            "derived_published_bytes":written_bytes,"incremental":sidecar_written>0}),
        );

        let truth = ground_truth(
            fixture.corpus,
            fixture.rows,
            fixture.dimensions,
            fixture.queries,
            &changes,
        )?;
        let deleted = changes
            .iter()
            .filter(|(_, row)| row.is_none())
            .map(|(&id, _)| record_id(id))
            .collect();
        emit(json!({"event":"mutation_reference","case":case,"ids":truth}));
        let screen = Screen {
            fixture: &fixture,
            truth,
            deleted,
            watermark: &stale.source_watermark,
            case,
        };
        screen.concurrent("normal", concurrent, ms)?;
        screen.screen(&tenant, "normal").await?;

        if compare {
            state(&tenant, SearchRequest::Release).await?;
            let (result, ms, concurrent) = publish(&tenant, &fixture, probe).await?;
            if !result.ready || result.source_watermark != screen.watermark {
                return Err(Error::Invalid(
                    "unexpected full mutation benchmark watermark",
                ));
            }
            emit(
                json!({"event":"mutation_publish","case":case,"arm":"release_then_full","ms":ms,
                "state":result,"after_files":derived_files(options)?,
                "derived_published_bytes":result.persistent_bytes,"incremental":false}),
            );
            screen.concurrent("release_then_full", concurrent, ms)?;
            screen.screen(&tenant, "release_then_full").await?;
        }
        final_watermark = stale.source_watermark;
    }
    drop(tenant);
    db.close().await?;
    let start = Instant::now();
    db = Database::open(options.clone()).await?;
    let tenant = db.authenticate(credential).await?;
    let status = state(&tenant, SearchRequest::Status).await?;
    let ready_ms = start.elapsed().as_secs_f64() * 1e3;
    if !status.ready || status.source_watermark != final_watermark {
        return Err(Error::Invalid("mutated source watermark did not recover"));
    }
    let start = Instant::now();
    state(&tenant, SearchRequest::Verify).await?;
    emit(json!({"event":"mutation_reopen","ready_ms":ready_ms,
        "verify_ms":start.elapsed().as_secs_f64()*1e3,"state":status}));
    drop(tenant);
    Ok(db)
}
