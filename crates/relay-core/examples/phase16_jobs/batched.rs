//! Matched single and atomic-batch jobs with bounded client contention.
use super::*;
use relay_core::durable_jobs::{JobCompletion, JobRenewal};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::task::JoinSet;

#[derive(Default)]
struct Timings {
    queue: Vec<f64>,
    lease: Vec<f64>,
    renew: Vec<f64>,
    complete: Vec<f64>,
    late: Vec<f64>,
    overloads: u64,
    conflicts: u64,
}

impl Timings {
    fn merge(&mut self, other: Self) {
        self.queue.extend(other.queue);
        self.lease.extend(other.lease);
        self.renew.extend(other.renew);
        self.complete.extend(other.complete);
        self.late.extend(other.late);
        self.overloads += other.overloads;
        self.conflicts += other.conflicts;
    }
}

async fn request(
    tenant: &Tenant<'_>,
    collection: &str,
    request: JobRequest,
    timings: &mut Timings,
) -> relay_core::Result<Vec<Job>> {
    let retries = Instant::now() + Duration::from_secs(10);
    loop {
        match tenant
            .durable_job(collection.to_owned(), request.clone())
            .await
        {
            Ok(JobResponse::Record { job }) => return Ok(vec![*job]),
            Ok(JobResponse::Claim { job }) => return Ok(job.into_iter().map(|job| *job).collect()),
            Ok(JobResponse::Batch { jobs }) => return Ok(jobs),
            Ok(JobResponse::Page { .. }) => return Err(Error::Invalid("unexpected jobs page")),
            Ok(JobResponse::Workflow { .. }) => return Err(Error::Invalid("unexpected workflow")),
            #[cfg(feature = "agent-task-checkpoints")]
            Ok(JobResponse::TaskCheckpoint { .. }) => {
                return Err(Error::Invalid("unexpected agent task checkpoint"));
            }
            #[cfg(feature = "agent-inbox")]
            Ok(JobResponse::AgentInbox { .. }) => {
                return Err(Error::Invalid("unexpected agent inbox result"));
            }
            #[cfg(feature = "agent-tool-execution")]
            Ok(JobResponse::ToolExecution { .. }) => {
                return Err(Error::Invalid("unexpected tool execution result"));
            }
            Err(error @ (Error::Overloaded | Error::VersionConflict))
                if Instant::now() < retries =>
            {
                if matches!(error, Error::Overloaded) {
                    timings.overloads += 1;
                } else {
                    timings.conflicts += 1;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(error) => return Err(error),
        }
    }
}

async fn exercise(
    actor: &Tenant<'_>,
    collection: &str,
    batch_size: u32,
    jobs: u32,
) -> relay_core::Result<Timings> {
    let mut timings = Timings::default();
    for index in (0..jobs).step_by(batch_size as usize) {
        let due = epoch();
        let count = batch_size.min(jobs - index) as usize;
        let specs = (index..index + count as u32)
            .map(|item| job_spec(format!("job-{item}"), due))
            .collect::<Vec<_>>();
        let create = if batch_size == 1 {
            JobRequest::Enqueue {
                spec: specs.into_iter().next().expect("one job"),
            }
        } else {
            JobRequest::EnqueueMany { specs }
        };
        let start = Instant::now();
        let queued = request(actor, collection, create, &mut timings).await?;
        timings.queue.push(ms(start));
        let claim = if batch_size == 1 {
            claim(format!("claim-{index}"), 30_000)
        } else {
            JobRequest::ClaimMany {
                worker_id: "bench-worker".into(),
                claim_key: format!("claim-{index}"),
                lease_ms: 30_000,
                limit: count,
            }
        };
        let start = Instant::now();
        let leased = request(actor, collection, claim, &mut timings).await?;
        timings.lease.push(ms(start));
        let lateness = (epoch() - due).max(0) as f64;
        timings.late.extend(std::iter::repeat_n(lateness, count));
        assert_eq!(leased.len(), count);
        assert_eq!(
            queued.iter().map(|r| &r.id).collect::<BTreeSet<_>>(),
            leased.iter().map(|r| &r.id).collect::<BTreeSet<_>>()
        );

        let renewals = leased
            .iter()
            .map(|job| {
                let lease = job.lease.as_ref().expect("active lease");
                JobRenewal {
                    id: job.id.clone(),
                    generation: lease.generation,
                    expires_at_ms: lease.expires_at_ms + 500,
                }
            })
            .collect::<Vec<_>>();
        let renew = if batch_size == 1 {
            let item = renewals.into_iter().next().expect("one renewal");
            JobRequest::Renew {
                id: item.id,
                generation: item.generation,
                expires_at_ms: item.expires_at_ms,
            }
        } else {
            JobRequest::RenewMany { renewals }
        };
        let start = Instant::now();
        let renewed = request(actor, collection, renew, &mut timings).await?;
        timings.renew.push(ms(start));
        assert_eq!(renewed.len(), count);
        let completions = renewed
            .into_iter()
            .map(|job| JobCompletion {
                id: job.id,
                generation: job.lease.expect("renewed lease").generation,
                result: json!({"simulated": true}),
            })
            .collect::<Vec<_>>();
        let complete = if batch_size == 1 {
            let item = completions.into_iter().next().expect("one completion");
            JobRequest::Complete {
                id: item.id,
                generation: item.generation,
                result: item.result,
            }
        } else {
            JobRequest::CompleteMany { completions }
        };
        let start = Instant::now();
        let done = request(actor, collection, complete, &mut timings).await?;
        timings.complete.push(ms(start));
        assert_eq!(done.len(), count);
        assert!(done.iter().all(|row| row.state == JobState::Completed));
    }
    Ok(timings)
}

fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

async fn observe(db: &Database) -> relay_core::Result<Value> {
    #[cfg(feature = "native-storage")]
    let native = {
        let mut shards = Vec::new();
        if db.sqlite_durability().is_none() {
            for id in db.shard_ids() {
                let item = db.native_shard_diagnostics(id).await?;
                shards.push(json!({
                    "shard": id, "document_bytes": item.document_bytes,
                    "data_file_write_bytes": item.data.write_bytes, "data_file_syncs": item.data.syncs,
                    "wal_bytes": item.wal.write_bytes, "wal_syncs": item.wal.syncs,
                    "prepare_ns": item.execution.prepare_ns,
                    "transaction_stage_ns": item.execution.transaction_stage_ns,
                    "wal_serialize_ns": item.execution.wal_serialize_ns,
                    "publish_ns": item.execution.publish_ns,
                }));
            }
        }
        json!({"memory_capacity_reserved_peak_bytes": db.native_memory_usage(), "shards": shards})
    };
    #[cfg(not(feature = "native-storage"))]
    let native = Value::Null;
    #[cfg(feature = "native-shared-wal")]
    let domains = db
        .native_durability_stats()
        .into_iter()
        .map(|domain| {
            let s = domain.stats;
            json!({
                "group": domain.group, "shards": domain.shards,
                "barriers": s.barriers, "shard_submissions": s.shard_submissions,
                "transactions": s.logical_transactions, "dwell_ns": s.dwell_ns,
                "coordinator_busy_ns": s.coordinator_busy_ns, "queue_wait_ns": s.queue_wait_ns,
                "append_ns": s.append_ns, "sync_ns": s.sync_ns, "bytes": s.appended_bytes,
                "logical_wal_bytes": s.logical_payload_bytes, "retained_bytes": s.retained_bytes,
                "data_file_syncs": s.data_file_syncs, "checkpoint_ns": s.checkpoint_ns,
            })
        })
        .collect::<Vec<_>>();
    #[cfg(not(feature = "native-shared-wal"))]
    let domains = Vec::<Value>::new();
    let budget = db.write_budget_metrics();
    Ok(json!({
        "queue": db.write_queue_metrics(), "native": native, "domains": domains,
        "queued_write_reserved_bytes": budget.regular_reserved,
        "queued_write_limit_bytes": budget.regular_limit,
    }))
}

async fn verify_retry(db: &Database, actor: &Tenant<'_>) -> relay_core::Result<Value> {
    let a = call(actor, enqueue("recoverable".into(), epoch())).await?;
    let b = call(actor, enqueue("cancel-probe".into(), epoch())).await?;
    let cancel = call(actor, JobRequest::Cancel { id: b.id }).await?;
    assert_eq!(cancel.state, JobState::Cancelled);
    let lease = call(actor, claim("expiry-probe".into(), 100))
        .await?
        .lease
        .expect("lease");
    tokio::time::sleep(Duration::from_millis(
        lease.expires_at_ms.saturating_sub(epoch()).max(0) as u64 + 5,
    ))
    .await;
    let start = Instant::now();
    let reclaimed = call(actor, claim("reclaim-probe".into(), 30_000)).await?;
    let elapsed = ms(start);
    assert_eq!(reclaimed.id, a.id);
    assert_eq!(reclaimed.attempts, 2);
    let fenced = actor
        .durable_job(
            "bench-jobs".into(),
            JobRequest::Complete {
                id: a.id,
                generation: lease.generation,
                result: json!({"old": true}),
            },
        )
        .await;
    assert!(matches!(fenced, Err(Error::VersionConflict)));
    Ok(
        json!({"reclaim_ms": elapsed, "generation": reclaimed.attempts,
        "cancelled": true, "old_lease_fenced": true, "shards": db.shard_ids().len()}),
    )
}

pub(super) async fn run(
    backend: String,
    count: u32,
    mut args: impl Iterator<Item = String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let batch_size = args.next().ok_or("missing batch size")?.parse::<u32>()?;
    let workers = args.next().ok_or("missing workers")?.parse::<u32>()?;
    let shards = args.next().ok_or("missing shards")?.parse::<u32>()?;
    if args.next().is_some()
        || !matches!(batch_size, 1 | 4 | 8)
        || !matches!(workers, 1 | 2 | 4 | 8 | 16)
        || !matches!(shards, 1 | 4)
        || !count.is_multiple_of(workers)
    {
        return Err(
            "expected batch size 1|4|8, workers 1|2|4|8|16 dividing jobs, shards 1|4".into(),
        );
    }
    let root = tempfile::tempdir()?;
    let mut options = Options::new(root.path());
    options.initial_shards = shards;
    options.native_storage = backend == "native";
    #[cfg(feature = "native-shared-wal")]
    if options.native_storage {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    let db = Arc::new(Database::open(options).await?);
    let mut placements = Vec::new();
    for shard in 0..shards {
        placements.push(db.provision_tenant(format!("bench-{shard}")).await?);
    }
    assert_eq!(
        placements
            .iter()
            .map(|(shard, _)| *shard)
            .collect::<BTreeSet<_>>()
            .len(),
        shards as usize
    );
    let foreground = db.authenticate(&placements[0].1).await?;
    foreground
        .transact(vec![Mutation::Insert {
            collection: "foreground".into(),
            document: Document {
                id: "probe".into(),
                body: json!({"probe": true}),
            },
        }])
        .await?;
    let before = observe(&db).await?;
    let bytes_before = file_bytes(root.path())?;
    let mut quiet = Vec::new();
    for _ in 0..128 {
        quiet.push(read(&foreground).await?);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let done = AtomicBool::new(false);
    let timed_workers = async {
        let answer = async {
            let mut workers_set = JoinSet::new();
            for i in 0..workers {
                let db = db.clone();
                let token = placements[(i % shards) as usize].1.clone();
                workers_set.spawn(async move {
                    let actor = db.authenticate(&token).await?;
                    exercise(&actor, &format!("worker-{i}"), batch_size, count / workers).await
                });
            }
            let mut timings = Timings::default();
            while let Some(results) = workers_set.join_next().await {
                timings.merge(results??);
            }
            Ok::<_, Box<dyn std::error::Error>>(timings)
        }
        .await;
        done.store(true, Ordering::Release);
        answer
    };
    let foreground_reads = async {
        let mut mixed = Vec::new();
        while !done.load(Ordering::Acquire) && mixed.len() < 4096 {
            mixed.push(read(&foreground).await?);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Ok::<_, Error>(mixed)
    };
    let start = Instant::now();
    let (timings, mixed) = tokio::join!(timed_workers, foreground_reads);
    let elapsed = start.elapsed().as_secs_f64();
    let timings = timings?;
    let mixed = mixed?;
    let after = observe(&db).await?;
    let bytes_after = file_bytes(root.path())?;
    let committed_calls =
        timings.queue.len() + timings.lease.len() + timings.renew.len() + timings.complete.len();
    let recovery = verify_retry(&db, &foreground).await?;
    let active_shards = (0..workers)
        .map(|i| placements[(i % shards) as usize].0)
        .collect::<BTreeSet<_>>();

    println!(
        "{}",
        json!({
            "backend": backend, "sqlite_durability": db.sqlite_durability().map(|v| format!("{v:?}")),
            "transport": "embedded", "fixture": "four durable transitions per job in private worker collections",
            "jobs": count, "workers": workers, "batch_size": batch_size,
            "configured_shards": shards, "active_shards": active_shards,
            "elapsed_seconds": elapsed, "completed_per_second": f64::from(count)/elapsed,
            "job_transitions_per_second": f64::from(count * 4)/elapsed,
            "acknowledged_write_calls": committed_calls, "overload_retries": timings.overloads, "conflict_retries": timings.conflicts,
            "logical_file_bytes_before": bytes_before, "logical_file_bytes_after": bytes_after,
            "before": before, "after": after, "recovery_probe": recovery,
            "latency_ms": {"enqueue": quantiles(&timings.queue), "claim": quantiles(&timings.lease),
                "renew": quantiles(&timings.renew), "complete": quantiles(&timings.complete),
                "scheduled_lateness": quantiles(&timings.late), "foreground_quiet": quantiles(&quiet),
                "foreground_jobs": quantiles(&mixed)},
            "latency_samples_ms": {"enqueue": timings.queue, "claim": timings.lease,
                "renew": timings.renew, "complete": timings.complete, "scheduled_lateness": timings.late,
                "foreground_quiet": quiet, "foreground_jobs": mixed},
        })
    );
    Arc::into_inner(db)
        .expect("workers have exited")
        .close()
        .await?;
    Ok(())
}
