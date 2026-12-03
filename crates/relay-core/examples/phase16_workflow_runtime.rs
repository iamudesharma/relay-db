//! Run the same built-in diamond workflow with explicit or automatic advancement.
use relay_core::{
    Database, Document, Error, Mutation, Options, Tenant,
    durable_jobs::{
        JobRequest, JobResponse, JobState, JobTask, WorkflowCursor, WorkflowSpec, WorkflowState,
        WorkflowStepSpec, WorkflowTickOptions,
    },
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

const COLLECTION: &str = "workflows";
const WARM: u32 = 2;
const MAX_RETRIES: u32 = 2_048;

#[derive(Default)]
struct Timings {
    samples: BTreeMap<&'static str, Vec<f64>>,
    overloads: u64,
    conflicts: u64,
    handled_ticks: u64,
    empty_ticks: u64,
}

impl Timings {
    fn add(&mut self, kind: &'static str, start: Instant) {
        self.samples.entry(kind).or_default().push(ms(start));
    }

    fn retry(&mut self, error: Error) -> Result<(), Error> {
        match error {
            Error::Overloaded => self.overloads += 1,
            Error::Conflict | Error::VersionConflict => self.conflicts += 1,
            other => return Err(other),
        }
        Ok(())
    }

    fn merge(&mut self, other: Self) {
        self.overloads += other.overloads;
        self.conflicts += other.conflicts;
        self.handled_ticks += other.handled_ticks;
        self.empty_ticks += other.empty_ticks;
        for (kind, samples) in other.samples {
            self.samples.entry(kind).or_default().extend(samples);
        }
    }
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1e3
}

fn quantiles(values: &[f64]) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let at = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"count": values.len(), "p50": at(50), "p95": at(95), "p99": at(99)})
}

fn bytes(path: &Path) -> std::io::Result<u64> {
    std::fs::read_dir(path)?.try_fold(0, |total, entry| {
        let entry = entry?;
        let meta = entry.metadata()?;
        Ok(total
            + if meta.is_dir() {
                bytes(&entry.path())?
            } else {
                meta.len()
            })
    })
}

fn step(key: &str, deps: &[&str]) -> WorkflowStepSpec {
    WorkflowStepSpec {
        key: key.into(),
        dependencies: deps.iter().map(|dep| (*dep).into()).collect(),
        task: JobTask::Verify {
            payload: json!({"name":key,"payload":"x".repeat(256)}),
        },
        run_at_ms: None,
        priority: 0,
        max_attempts: 2,
        retry_delay_ms: 0,
    }
}

async fn rpc(
    tenant: &Tenant<'_>,
    request: JobRequest,
    kind: &'static str,
    timings: &mut Timings,
) -> relay_core::Result<JobResponse> {
    let start = Instant::now();
    for _ in 0..MAX_RETRIES {
        match tenant.durable_job(COLLECTION.into(), request.clone()).await {
            Ok(response) => {
                timings.add(kind, start);
                return Ok(response);
            }
            Err(error) => timings.retry(error)?,
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Err(Error::Overloaded)
}

async fn complete_manual(
    tenant: &Tenant<'_>,
    id: &str,
    index: u32,
    timings: &mut Timings,
) -> relay_core::Result<()> {
    for handler in 0..4 {
        let response = rpc(
            tenant,
            JobRequest::RunOnce {
                worker_id: "fixture-worker".into(),
                claim_key: format!("run-{index}-{handler}"),
            },
            "manual_handler",
            timings,
        )
        .await?;
        assert!(
            matches!(response, JobResponse::Claim { job: Some(job) } if job.state==JobState::Completed)
        );
        let response = rpc(
            tenant,
            JobRequest::WorkflowAdvance { id: id.into() },
            "manual_advance",
            timings,
        )
        .await?;
        let expected = if handler == 3 {
            WorkflowState::Completed
        } else {
            WorkflowState::Running
        };
        assert!(matches!(response, JobResponse::Workflow { workflow } if workflow.state==expected));
    }
    Ok(())
}

async fn complete_automatic(
    tenant: &Tenant<'_>,
    cursor: &mut WorkflowCursor,
    timings: &mut Timings,
) -> relay_core::Result<()> {
    let options = WorkflowTickOptions::new("fixture-worker".into());
    let mut handled = 0;
    for _ in 0..MAX_RETRIES {
        let start = Instant::now();
        match tenant.advance_workflows(COLLECTION, &options, cursor).await {
            Ok(tick) => {
                assert_eq!(tick.reclaimed_leases, 0);
                if tick.handled_jobs == 0 {
                    timings.empty_ticks += 1;
                    timings.add("automatic_empty_tick", start);
                } else {
                    timings.handled_ticks += 1;
                    timings.add("automatic_handled_tick", start);
                    handled += tick.handled_jobs;
                    if handled == 4 {
                        return Ok(());
                    }
                }
            }
            Err(error) => {
                timings.retry(error)?;
                timings.add("automatic_refused_tick", start);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
    Err(Error::Overloaded)
}

async fn exercise(
    tenant: &Tenant<'_>,
    auto: bool,
    first: u32,
    count: u32,
) -> relay_core::Result<(Timings, String)> {
    let mut timings = Timings::default();
    let mut cursor = WorkflowCursor::default();
    let mut last = String::new();
    for index in first..first + count {
        let start = Instant::now();
        let spec = WorkflowSpec {
            idempotency_key: format!("workflow-{index}"),
            steps: vec![
                step("root", &[]),
                step("left", &["root"]),
                step("right", &["root"]),
                step("join", &["left", "right"]),
            ],
            document: None,
        };
        let response = rpc(
            tenant,
            JobRequest::WorkflowEnqueue { spec },
            "enqueue",
            &mut timings,
        )
        .await?;
        let JobResponse::Workflow { workflow } = response else {
            unreachable!("workflow response")
        };
        if auto {
            complete_automatic(tenant, &mut cursor, &mut timings).await?;
        } else {
            complete_manual(tenant, &workflow.id, index, &mut timings).await?;
        }
        timings.add("workflow", start);
        last = workflow.id.clone();
    }
    Ok((timings, last))
}

async fn inspect_terminal(tenant: &Tenant<'_>, id: String) -> relay_core::Result<()> {
    let reply = tenant
        .durable_job(COLLECTION.into(), JobRequest::WorkflowInspect { id })
        .await?;
    assert!(matches!(reply, JobResponse::Workflow { workflow }
        if workflow.state == WorkflowState::Completed
        && workflow.steps.iter().all(|step| step.state == JobState::Completed)));
    Ok(())
}

async fn diagnostics(db: &Database) -> relay_core::Result<Value> {
    #[cfg(feature = "native-storage")]
    let shards = {
        let mut result = Vec::new();
        if db.sqlite_durability().is_none() {
            for id in db.shard_ids() {
                let s = db.native_shard_diagnostics(id).await?;
                result.push(json!({"shard":id,"prepare_ns":s.execution.prepare_ns,
                    "transaction_stage_ns":s.execution.transaction_stage_ns,
                    "wal_serialize_ns":s.execution.wal_serialize_ns,"publish_ns":s.execution.publish_ns,
                    "data_write_bytes":s.data.write_bytes,"document_bytes":s.document_bytes}));
            }
        }
        result
    };
    #[cfg(not(feature = "native-storage"))]
    let shards: Vec<Value> = Vec::new();
    #[cfg(feature = "native-shared-wal")]
    let domains: Vec<_> = db.native_durability_stats().into_iter().map(|domain| {
        let s = domain.stats;
        json!({"group":domain.group,"barriers":s.barriers,"transactions":s.logical_transactions,
            "prep_ns":s.envelope_prepare_ns,"busy_ns":s.coordinator_busy_ns,"queue_ns":s.queue_wait_ns,
            "sync_ns":s.sync_ns,"append_ns":s.append_ns,"dwell_ns":s.dwell_ns,"checkpoint_ns":s.checkpoint_ns,
            "appended_bytes":s.appended_bytes,"peak_retained_bytes":s.peak_retained_bytes})
    }).collect();
    #[cfg(not(feature = "native-shared-wal"))]
    let domains: Vec<Value> = Vec::new();
    Ok(
        json!({"shards":shards,"durability":domains,"writers":db.write_queue_metrics(),
        "write_budget":db.write_budget_metrics()}),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [backend, mode, cycle_count, shard_count] = args.as_slice() else {
        return Err(
            "usage: phase16_workflow_runtime sqlite|native manual|automatic total_cycles 1|4"
                .into(),
        );
    };
    let (count, shards): (u32, u32) = (cycle_count.parse()?, shard_count.parse()?);
    if !matches!(backend.as_str(), "sqlite" | "native")
        || !matches!(mode.as_str(), "manual" | "automatic")
        || !matches!(shards, 1 | 4)
        || !(16..=128).contains(&count)
        || !count.is_multiple_of(shards)
    {
        return Err("invalid workflow runtime fixture profile".into());
    }
    let automatic = mode == "automatic";
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.initial_shards = shards;
    options.native_storage = backend == "native";
    #[cfg(feature = "native-shared-wal")]
    if options.native_storage {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Arc::new(Database::open(options.clone()).await?);
    let mut placements = Vec::new();
    for scope in 0..shards {
        placements.push(db.provision_tenant(format!("workflow-{scope}")).await?);
    }
    let active = placements
        .iter()
        .map(|(shard, _)| *shard)
        .collect::<BTreeSet<_>>();
    assert_eq!(active.len(), shards as usize);
    for (_, key) in &placements {
        let actor = db.authenticate(key).await?;
        exercise(&actor, automatic, 0, WARM).await?;
    }
    let actor = db.authenticate(&placements[0].1).await?;
    actor
        .transact(vec![Mutation::Insert {
            collection: "foreground".into(),
            document: Document {
                id: "probe".into(),
                body: json!({"probe":true}),
            },
        }])
        .await?;
    let read = async || {
        let now = Instant::now();
        assert!(
            actor
                .get("foreground".into(), "probe".into())
                .await?
                .is_some()
        );
        Ok::<_, Error>(ms(now))
    };
    let mut quiet = Vec::new();
    for _ in 0..40 {
        quiet.push(read().await?);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let native_before = diagnostics(&db).await?;
    let before = bytes(root.path())?;
    let done = AtomicBool::new(false);
    let worker = async {
        let result = async {
            let mut running = tokio::task::JoinSet::new();
            for (scope, (_, key)) in placements.iter().enumerate() {
                let db = db.clone();
                let key = key.clone();
                running.spawn(async move {
                    let actor = db.authenticate(&key).await?;
                    let (metrics, last) = exercise(&actor, automatic, WARM, count / shards).await?;
                    Ok::<_, Error>((scope, metrics, last))
                });
            }
            let mut combined = Timings::default();
            let mut last = vec![String::new(); shards as usize];
            while let Some(r) = running.join_next().await {
                let (scope, metrics, id) = r??;
                combined.merge(metrics);
                last[scope] = id;
            }
            Ok::<_, Box<dyn std::error::Error>>((combined, last))
        }
        .await;
        done.store(true, Ordering::Release);
        result
    };
    let mut foreground = Vec::new();
    let during = async {
        while !done.load(Ordering::Acquire) && foreground.len() < 4096 {
            foreground.push(read().await?);
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        Ok::<_, Error>(())
    };
    let start = Instant::now();
    let (result, reads) = tokio::join!(worker, during);
    let elapsed = start.elapsed().as_secs_f64();
    let (timings, last) = result?;
    reads?;
    let after = bytes(root.path())?;
    let native_after = diagnostics(&db).await?;
    drop(actor);
    Arc::into_inner(db)
        .expect("workers finished")
        .close()
        .await?;
    let reopened = Instant::now();
    let db = Database::open(options).await?;
    for ((_, key), id) in placements.iter().zip(last) {
        let actor = db.authenticate(key).await?;
        inspect_terminal(&actor, id).await?;
    }
    let latency: BTreeMap<_, _> = timings
        .samples
        .iter()
        .map(|(k, v)| (*k, quantiles(v)))
        .collect();
    println!(
        "{}",
        json!({"backend":backend,"mode":mode,"active_shards":active,
        "measured_workflows":count,"completed_jobs":count*4,"workers":shards,
        "elapsed_seconds":elapsed,"jobs_per_second":f64::from(count*4)/elapsed,
        "latency_ms":latency,"samples_ms":timings.samples,"overload_retries":timings.overloads,
        "conflict_retries":timings.conflicts,"handled_ticks":timings.handled_ticks,"empty_ticks":timings.empty_ticks,
        "logical_bytes_before":before,"logical_bytes_after":after,"storage_before":native_before,"storage_after":native_after,
        "foreground_quiet":quantiles(&quiet),"foreground_mixed":quantiles(&foreground),
        "reopen_verify_ms":ms(reopened)})
    );
    db.close().await?;
    Ok(())
}
