//! Local simulated job lifecycle with an independent foreground document read.
use relay_core::durable_jobs::{Job, JobRequest, JobResponse, JobSpec, JobState, JobTask};
use relay_core::{Database, Document, Error, Mutation, Options, Tenant};
use serde_json::{Value, json};
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[path = "phase16_jobs/batched.rs"]
mod batched;

fn epoch() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("benchmark needs a valid wall clock")
        .as_millis() as i64
}

fn file_bytes(path: &Path) -> io::Result<u64> {
    let mut size = 0;
    for entry in std::fs::read_dir(path)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        size += if metadata.is_dir() {
            file_bytes(&entry.path())?
        } else {
            metadata.len()
        };
    }
    Ok(size)
}

fn quantiles(samples: &[f64]) -> Value {
    if samples.is_empty() {
        return Value::Null;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_by(f64::total_cmp);
    let rank = |percentile: usize| sorted[(sorted.len() * percentile).div_ceil(100) - 1];
    json!({"count":sorted.len(),"p50":rank(50),"p95":rank(95),"p99":rank(99)})
}

async fn call(actor: &Tenant<'_>, request: JobRequest) -> relay_core::Result<Job> {
    match actor.durable_job("bench-jobs".into(), request).await? {
        JobResponse::Record { job } | JobResponse::Claim { job: Some(job) } => Ok(*job),
        _ => Err(Error::NotFound),
    }
}

fn enqueue(key: String, schedule: i64) -> JobRequest {
    JobRequest::Enqueue {
        spec: job_spec(key, schedule),
    }
}

fn job_spec(key: String, schedule: i64) -> JobSpec {
    JobSpec {
        idempotency_key: key,
        task: JobTask::Verify {
            payload: json!({"fixture": "local-job", "payload": "x".repeat(256)}),
        },
        run_at_ms: Some(schedule),
        priority: 0,
        max_attempts: 2,
        retry_delay_ms: 0,
    }
}

fn claim(key: String, lease_ms: u32) -> JobRequest {
    JobRequest::Claim {
        worker_id: "bench-worker".into(),
        claim_key: key,
        lease_ms,
    }
}

async fn read(actor: &Tenant<'_>) -> relay_core::Result<f64> {
    let start = Instant::now();
    let result = actor.get("foreground".into(), "probe".into()).await?;
    assert_eq!(
        result.expect("foreground seed").body,
        json!({"probe": true})
    );
    Ok(start.elapsed().as_secs_f64() * 1000.0)
}

#[derive(Default)]
struct Samples {
    enqueue: Vec<f64>,
    claim: Vec<f64>,
    complete: Vec<f64>,
    lateness: Vec<f64>,
}

async fn exercise_jobs(
    actor: &Tenant<'_>,
    count: u32,
    done: &AtomicBool,
) -> relay_core::Result<Samples> {
    let result = async {
        let mut samples = Samples::default();
        for index in 0..count {
            let due = epoch();
            let start = Instant::now();
            let enqueued = call(actor, enqueue(format!("job-{index}"), due)).await?;
            samples.enqueue.push(start.elapsed().as_secs_f64() * 1000.0);
            let start = Instant::now();
            let leased = call(actor, claim(format!("claim-{index}"), 30_000)).await?;
            samples.claim.push(start.elapsed().as_secs_f64() * 1000.0);
            samples.lateness.push((epoch() - due).max(0) as f64);
            assert_eq!(leased.id, enqueued.id);
            let start = Instant::now();
            let completed = call(
                actor,
                JobRequest::Complete {
                    id: leased.id,
                    generation: leased.lease.expect("active claim").generation,
                    result: json!({"simulated": true}),
                },
            )
            .await?;
            assert_eq!(completed.state, JobState::Completed);
            samples
                .complete
                .push(start.elapsed().as_secs_f64() * 1000.0);
        }
        Ok(samples)
    }
    .await;
    done.store(true, Ordering::Release);
    result
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let backend = args
        .next()
        .ok_or("usage: phase16_jobs sqlite|native count")?;
    let count = args.next().ok_or("expected job count")?.parse::<u32>()?;
    if !(32..=1024).contains(&count) || !matches!(backend.as_str(), "sqlite" | "native") {
        return Err("expected sqlite|native and 32 to 1024 simulated jobs".into());
    }
    if let Some(option) = args.next() {
        if option != "--batches" {
            return Err("expected optional --batches SIZE WORKERS SHARDS".into());
        }
        return batched::run(backend, count, args).await;
    }
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.native_storage = backend == "native";
    #[cfg(feature = "native-shared-wal")]
    if options.native_storage {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Database::open(options).await?;
    let (_, key) = db.provision_tenant("bench".into()).await?;
    let actor = db.authenticate(&key).await?;
    actor
        .transact(vec![Mutation::Insert {
            collection: "foreground".into(),
            document: Document {
                id: "probe".into(),
                body: json!({"probe": true}),
            },
        }])
        .await?;
    let before = file_bytes(root.path())?;
    let mut quiet = Vec::new();
    for _ in 0..128 {
        quiet.push(read(&actor).await?);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let done = AtomicBool::new(false);
    let foreground = async {
        let mut mixed = Vec::new();
        while !done.load(Ordering::Acquire) && mixed.len() < 4096 {
            mixed.push(read(&actor).await?);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok::<_, Error>(mixed)
    };
    let start = Instant::now();
    let (jobs, mixed) = tokio::join!(exercise_jobs(&actor, count, &done), foreground);
    let samples = jobs?;
    let mixed = mixed?;
    let elapsed = start.elapsed().as_secs_f64();
    let file_bytes_after = file_bytes(root.path())?;

    let original = call(&actor, enqueue("recoverable".into(), epoch())).await?;
    let expired = call(&actor, claim("expiry-probe".into(), 50)).await?;
    let lease = expired.lease.expect("lease");
    tokio::time::sleep(Duration::from_millis(
        lease.expires_at_ms.saturating_sub(epoch()).max(0) as u64 + 5,
    ))
    .await;
    let start = Instant::now();
    let next = call(&actor, claim("recovery-probe".into(), 30_000)).await?;
    let retry_ms = start.elapsed().as_secs_f64() * 1000.0;
    assert_eq!(next.id, original.id);
    assert_eq!(next.attempts, 2);
    #[cfg(feature = "native-storage")]
    let native_usage = db.native_memory_usage();
    #[cfg(not(feature = "native-storage"))]
    let native_usage: Option<(usize, usize, usize)> = None;
    let budget = db.write_budget_metrics();

    println!(
        "{}",
        json!({
            "backend":backend,"transport":"embedded", "fixture":"simulated no-op effects",
            "jobs":count,"elapsed_seconds":elapsed,"completed_per_second":f64::from(count)/elapsed,
            "latency_ms": {
                "enqueue":quantiles(&samples.enqueue),"claim":quantiles(&samples.claim),
                "complete":quantiles(&samples.complete),"scheduled_lateness":quantiles(&samples.lateness),
                "foreground_quiet":quantiles(&quiet),"foreground_jobs":quantiles(&mixed),
            },
            "latency_samples_ms": {
                "enqueue":samples.enqueue,"claim":samples.claim,"complete":samples.complete,
                "scheduled_lateness":samples.lateness,"foreground_quiet":quiet,"foreground_jobs":mixed,
            },
            "retry_after_lease_ms":retry_ms,"retry_generation":next.attempts,
            "storage_logical_bytes_before":before,"storage_logical_bytes_after":file_bytes_after,
            "native_memory_capacity_reserved_peak_bytes":native_usage,
        "queued_write_limit_bytes":budget.regular_limit,
        "queued_write_reserved_at_snapshot_bytes":budget.regular_reserved,
        })
    );
    db.close().await?;
    Ok(())
}
