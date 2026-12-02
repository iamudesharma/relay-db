//! Compare manual wave dispatch with durable workflow activation on a fresh shard.
use relay_core::durable_jobs::{
    JobCompletion, JobRequest, JobResponse, JobSpec, JobState, JobTask, WorkflowSpec,
    WorkflowState, WorkflowStepSpec,
};
use relay_core::{Database, Options, Tenant};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Instant;

const WAVES: [&[&str]; 3] = [&["root"], &["left", "right"], &["join"]];
const WARMUP: u32 = 8;

type Samples = BTreeMap<&'static str, Vec<f64>>;

fn milliseconds(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

fn quantiles(values: &[f64]) -> Value {
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    let at = |p: usize| values[(values.len() * p).div_ceil(100) - 1];
    json!({"count": values.len(), "p50": at(50), "p95": at(95), "p99": at(99)})
}

fn bytes(path: &Path) -> std::io::Result<u64> {
    std::fs::read_dir(path)?.try_fold(0, |total, entry| {
        let entry = entry?;
        let metadata = entry.metadata()?;
        Ok(total
            + if metadata.is_dir() {
                bytes(&entry.path())?
            } else {
                metadata.len()
            })
    })
}

fn step(key: &str, dependencies: &[&str]) -> WorkflowStepSpec {
    WorkflowStepSpec {
        key: key.into(),
        dependencies: dependencies
            .iter()
            .map(|dependency| (*dependency).into())
            .collect(),
        task: JobTask::Verify {
            payload: json!({"name":key,"payload":"x".repeat(256)}),
        },
        run_at_ms: None,
        priority: 0,
        max_attempts: 2,
        retry_delay_ms: 0,
    }
}

async fn call(
    tenant: &Tenant<'_>,
    request: JobRequest,
    name: &'static str,
    samples: &mut Samples,
) -> relay_core::Result<JobResponse> {
    let start = Instant::now();
    let reply = tenant.durable_job("workflows".into(), request).await?;
    samples.entry(name).or_default().push(milliseconds(start));
    Ok(reply)
}

async fn cycle(
    tenant: &Tenant<'_>,
    index: u32,
    durable: bool,
    samples: &mut Samples,
) -> relay_core::Result<String> {
    let start = Instant::now();
    let mut plan = if durable {
        let spec = WorkflowSpec {
            idempotency_key: format!("flow-{index}"),
            steps: vec![
                step("root", &[]),
                step("left", &["root"]),
                step("right", &["root"]),
                step("join", &["left", "right"]),
            ],
            document: None,
        };
        let JobResponse::Workflow { workflow } = call(
            tenant,
            JobRequest::WorkflowEnqueue { spec },
            "enqueue",
            samples,
        )
        .await?
        else {
            unreachable!("expected workflow")
        };
        Some(workflow)
    } else {
        None
    };
    let mut final_job = String::new();
    for (wave, keys) in WAVES.into_iter().enumerate() {
        let mut expected = if let Some(current) = &mut plan {
            if wave != 0 {
                let JobResponse::Workflow { workflow } = call(
                    tenant,
                    JobRequest::WorkflowAdvance {
                        id: current.id.clone(),
                    },
                    "advance",
                    samples,
                )
                .await?
                else {
                    unreachable!("expected workflow")
                };
                *current = workflow;
            }
            current
                .steps
                .iter()
                .filter(|item| keys.contains(&item.key.as_str()))
                .map(|item| {
                    assert_eq!(item.state, JobState::Queued);
                    item.job_id.clone()
                })
                .collect::<Vec<_>>()
        } else {
            let specs = keys
                .iter()
                .map(|key| JobSpec {
                    idempotency_key: format!("job-{index}-{key}"),
                    task: step(key, &[]).task,
                    run_at_ms: None,
                    priority: 0,
                    max_attempts: 2,
                    retry_delay_ms: 0,
                })
                .collect();
            let JobResponse::Batch { jobs } = call(
                tenant,
                JobRequest::EnqueueMany { specs },
                "enqueue",
                samples,
            )
            .await?
            else {
                unreachable!("expected job batch")
            };
            jobs.into_iter().map(|job| job.id).collect()
        };
        let JobResponse::Batch { jobs } = call(
            tenant,
            JobRequest::ClaimMany {
                worker_id: "fixture-worker".into(),
                claim_key: format!("claim-{index}-{wave}"),
                lease_ms: 30_000,
                limit: keys.len(),
            },
            "claim",
            samples,
        )
        .await?
        else {
            unreachable!("expected lease batch")
        };
        let mut actual = jobs.iter().map(|item| item.id.clone()).collect::<Vec<_>>();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected);
        let completions = jobs
            .into_iter()
            .map(|job| JobCompletion {
                id: job.id,
                generation: job.lease.expect("claimed job has a lease").generation,
                result: json!({"simulated":true}),
            })
            .collect();
        let JobResponse::Batch { jobs } = call(
            tenant,
            JobRequest::CompleteMany { completions },
            "complete",
            samples,
        )
        .await?
        else {
            unreachable!("expected completion batch")
        };
        assert!(jobs.iter().all(|job| job.state == JobState::Completed));
        final_job.clone_from(&jobs[0].id);
    }
    if let Some(current) = plan {
        let JobResponse::Workflow { workflow } = call(
            tenant,
            JobRequest::WorkflowAdvance {
                id: current.id.clone(),
            },
            "advance",
            samples,
        )
        .await?
        else {
            unreachable!("expected workflow")
        };
        assert_eq!(workflow.state, WorkflowState::Completed);
        final_job = workflow.id.clone();
    }
    samples
        .entry("cycle")
        .or_default()
        .push(milliseconds(start));
    Ok(final_job)
}

async fn diagnostics(db: &Database) -> relay_core::Result<Value> {
    #[cfg(feature = "native-storage")]
    if db.sqlite_durability().is_none() {
        let shard_id = db.shard_ids().next().expect("one fixture shard");
        let shard = db.native_shard_diagnostics(shard_id).await?;
        #[cfg(feature = "native-shared-wal")]
        let durability: Vec<_> = db
            .native_durability_stats()
            .into_iter()
            .map(|domain| {
                let sample = domain.stats;
                json!({"domain":domain.group,"transactions":sample.logical_transactions,
                "barriers":sample.barriers,"busy_ns":sample.coordinator_busy_ns,
                "dwell_ns":sample.dwell_ns,"sync_ns":sample.sync_ns,"append_ns":sample.append_ns,
                "checkpoint_ns":sample.checkpoint_ns,"retained_bytes":sample.retained_bytes})
            })
            .collect();
        #[cfg(not(feature = "native-shared-wal"))]
        let durability: Vec<Value> = Vec::new();
        return Ok(
            json!({"document_bytes":shard.document_bytes,"wal_bytes":shard.wal.write_bytes,
            "data_file_bytes":shard.data.write_bytes,"prepare_ns":shard.execution.prepare_ns,
            "publish_ns":shard.execution.publish_ns,"durability":durability,
            "memory_capacity_reserved_peak_bytes":db.native_memory_usage()}),
        );
    }
    let _ = db;
    Ok(Value::Null)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [backend, mode, count] = args.as_slice() else {
        return Err("usage: phase16_workflows sqlite|native manual|workflow count".into());
    };
    let count: u32 = count.parse()?;
    if !(16..=128).contains(&count)
        || !matches!(backend.as_str(), "sqlite" | "native")
        || !matches!(mode.as_str(), "manual" | "workflow")
    {
        return Err("expected sqlite|native manual|workflow and 16 to 128 four-job cycles".into());
    }
    let durable = mode == "workflow";
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = backend == "native";
    #[cfg(feature = "native-shared-wal")]
    if options.native_storage {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options.clone()).await?;
    let (_, key) = db.provision_tenant("bench-workflow".into()).await?;
    let tenant = db.authenticate(&key).await?;
    let mut warm = Samples::new();
    for index in 0..WARMUP {
        cycle(&tenant, index, durable, &mut warm).await?;
    }
    let before = bytes(root.path())?;
    let native_before = diagnostics(&db).await?;
    let mut samples = Samples::new();
    let start = Instant::now();
    let mut last = String::new();
    for index in WARMUP..WARMUP + count {
        last = cycle(&tenant, index, durable, &mut samples).await?;
    }
    let elapsed = start.elapsed().as_secs_f64();
    let after = bytes(root.path())?;
    let native_after = diagnostics(&db).await?;
    let metrics = db.write_budget_metrics();
    db.close().await?;
    let reopen = Instant::now();
    let db = Database::open(options).await?;
    let tenant = db.authenticate(&key).await?;
    let request = if durable {
        JobRequest::WorkflowInspect { id: last }
    } else {
        JobRequest::Inspect { id: last }
    };
    match tenant.durable_job("workflows".into(), request).await? {
        JobResponse::Workflow { workflow } => assert_eq!(workflow.state, WorkflowState::Completed),
        JobResponse::Record { job } => assert_eq!(job.state, JobState::Completed),
        _ => unreachable!("expected persisted terminal status"),
    }
    let latency: BTreeMap<_, _> = samples
        .iter()
        .map(|(key, values)| (*key, quantiles(values)))
        .collect();
    println!(
        "{}",
        json!({"engine":backend,"mode":mode,"transport":"embedded","workers":1,"measured_cycles": count,
        "warm_cycles": WARMUP, "jobs_completed": count * 4, "cycle_waves":[1,2,1], "successful_transition_transactions": if durable { count * 10 } else { count * 9 },
        "elapsed_seconds":elapsed,"jobs_per_second":f64::from(count * 4)/elapsed,"latency_ms":latency,"samples_ms":samples,
        "storage_logical_bytes_before":before,"storage_logical_bytes_after":after,
        "native_before":native_before,"native_after":native_after,"write_budget_reserved_bytes":metrics.regular_reserved,
        "reopen_and_verify_ms":milliseconds(reopen)})
    );
    db.close().await?;
    Ok(())
}
