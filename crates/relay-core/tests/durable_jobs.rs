#![cfg(feature = "durable-jobs")]

use relay_core::durable_jobs::{
    Job, JobCompletion, JobFailure, JobLease, JobRenewal, JobRequest, JobResponse, JobSpec,
    JobState, JobTask,
};
use relay_core::persistent_memory::{MemoryScope, PersistentMemoryRequest, PersistentMemoryResult};
use relay_core::{Database, Document, Error, Mutation, Options, Role, Tenant};
use serde_json::json;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn backends() -> impl Iterator<Item = bool> {
    [
        #[cfg(feature = "sqlite-backend")]
        false,
        #[cfg(feature = "native-storage")]
        true,
    ]
    .into_iter()
}

fn options(path: &Path, native: bool) -> Options {
    let mut options = Options::new(path);
    options.native_storage = native;
    #[cfg(feature = "native-shared-wal")]
    if native {
        options.native_durability = relay_core::NativeDurability::Global;
    }
    options
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn enqueue(key: &str) -> JobRequest {
    JobRequest::Enqueue { spec: spec(key) }
}

fn spec(key: &str) -> JobSpec {
    JobSpec {
        idempotency_key: key.into(),
        task: JobTask::Verify {
            payload: json!({"x": 1}),
        },
        run_at_ms: None,
        priority: 0,
        max_attempts: 2,
        retry_delay_ms: 0,
    }
}

async fn issue(tenant: &Tenant<'_>, op: JobRequest) -> relay_core::Result<JobResponse> {
    tenant.durable_job("project".into(), op).await
}

async fn record(tenant: &Tenant<'_>, op: JobRequest) -> Job {
    let JobResponse::Record { job } = issue(tenant, op).await.unwrap() else {
        panic!("expected durable job");
    };
    *job
}

fn claim(key: &str, lease_ms: u32) -> JobRequest {
    JobRequest::Claim {
        worker_id: "worker".into(),
        claim_key: key.into(),
        lease_ms,
    }
}

fn claim_many(key: &str, lease_ms: u32, limit: usize) -> JobRequest {
    JobRequest::ClaimMany {
        worker_id: "worker".into(),
        claim_key: key.into(),
        lease_ms,
        limit,
    }
}

async fn batch(tenant: &Tenant<'_>, request: JobRequest) -> Vec<Job> {
    let JobResponse::Batch { jobs } = issue(tenant, request).await.unwrap() else {
        panic!("expected durable job batch");
    };
    jobs
}

fn completion(job: &Job) -> JobCompletion {
    JobCompletion {
        id: job.id.clone(),
        generation: job.lease.as_ref().unwrap().generation,
        result: json!({"verified": true}),
    }
}

fn claimed(result: JobResponse) -> Option<Job> {
    let JobResponse::Claim { job } = result else {
        panic!("expected claim")
    };
    job.map(|job| *job)
}

fn complete(id: &str, generation: u16) -> JobRequest {
    JobRequest::Complete {
        id: id.into(),
        generation,
        result: json!({"verified": true}),
    }
}

#[tokio::test]
async fn enqueue_and_claim_replay_are_atomic_and_scoped() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, key) = db.provision_tenant("jobs-owner".into()).await.unwrap();
        let (_, other) = db.provision_tenant("jobs-outsider".into()).await.unwrap();
        let scoped = |role, collection: &str| {
            db.issue_credential(
                "jobs-owner".into(),
                "default".into(),
                role,
                Some(collection.to_owned()),
                600,
            )
        };
        let reader = scoped(Role::Reader, "project").await.unwrap();
        let unrelated = scoped(Role::Writer, "other-project").await.unwrap();
        let alternate = scoped(Role::Writer, "project").await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let head = owner.event_head().await.unwrap();
        let (a, b) = tokio::join!(
            issue(&owner, enqueue("repeat")),
            issue(&owner, enqueue("repeat"))
        );
        let JobResponse::Record { job: first } = a.unwrap() else {
            panic!("expected enqueue")
        };
        let JobResponse::Record { job: repeat } = b.unwrap() else {
            panic!("expected replay")
        };
        assert_eq!(first, repeat);
        let mut changed = enqueue("repeat");
        if let JobRequest::Enqueue { spec } = &mut changed {
            spec.priority = 1;
        }
        assert!(matches!(
            issue(&owner, changed).await,
            Err(Error::IdempotencyConflict)
        ));

        let mut future = enqueue("future");
        if let JobRequest::Enqueue { spec } = &mut future {
            spec.run_at_ms = Some(now() + 30_000);
            spec.priority = 3;
        }
        let future = record(&owner, future).await;
        let (a, b) = tokio::join!(
            issue(&owner, claim("claim-a", 30_000)),
            issue(&owner, claim("claim-b", 30_000))
        );
        let claims = [claimed(a.unwrap()), claimed(b.unwrap())];
        let mut wins = claims
            .into_iter()
            .enumerate()
            .filter_map(|(i, job)| job.map(|j| (i, j)));
        let (winner, leased) = wins.next().unwrap();
        assert!(wins.next().is_none());
        assert_eq!(leased.id, first.id);
        let replay = claim(if winner == 0 { "claim-a" } else { "claim-b" }, 30_000);
        assert_eq!(
            claimed(issue(&owner, replay.clone()).await.unwrap()),
            Some(leased.clone())
        );
        let generation = leased.lease.as_ref().unwrap().generation;

        let reader = db.authenticate(&reader.api_key).await.unwrap();
        assert_eq!(
            record(
                &reader,
                JobRequest::Inspect {
                    id: first.id.clone()
                }
            )
            .await
            .state,
            JobState::Leased
        );
        assert!(matches!(
            issue(&reader, claim("no", 30_000)).await,
            Err(Error::Forbidden)
        ));
        let alternate = db.authenticate(&alternate.api_key).await.unwrap();
        assert!(matches!(
            issue(&alternate, complete(&first.id, generation)).await,
            Err(Error::Forbidden)
        ));
        let unrelated = db.authenticate(&unrelated.api_key).await.unwrap();
        assert!(matches!(
            issue(
                &unrelated,
                JobRequest::Inspect {
                    id: first.id.clone()
                }
            )
            .await,
            Err(Error::Forbidden)
        ));
        let outsider = db.authenticate(&other).await.unwrap();
        assert!(matches!(
            issue(
                &outsider,
                JobRequest::Inspect {
                    id: first.id.clone()
                }
            )
            .await,
            Err(Error::NotFound)
        ));

        let expires = leased.lease.unwrap().expires_at_ms + 100;
        let renewal = JobRequest::Renew {
            id: first.id.clone(),
            generation,
            expires_at_ms: expires,
        };
        assert_eq!(
            record(&owner, renewal.clone())
                .await
                .lease
                .unwrap()
                .expires_at_ms,
            expires
        );
        assert_eq!(
            record(&owner, renewal).await.lease.unwrap().expires_at_ms,
            expires
        );
        let completed = record(&owner, complete(&first.id, generation)).await;
        assert_eq!(completed.state, JobState::Completed);
        assert_eq!(
            record(&owner, complete(&first.id, generation)).await,
            completed
        );
        assert_eq!(record(&owner, enqueue("repeat")).await, completed);
        assert!(matches!(
            issue(&owner, replay).await,
            Err(Error::VersionConflict)
        ));
        assert_eq!(
            record(
                &owner,
                JobRequest::Cancel {
                    id: future.id.clone()
                }
            )
            .await
            .state,
            JobState::Cancelled
        );
        let JobResponse::Page { jobs, next_after } = issue(
            &owner,
            JobRequest::List {
                after: None,
                limit: 1,
            },
        )
        .await
        .unwrap() else {
            panic!("expected page")
        };
        assert_eq!(jobs.len(), 1);
        let JobResponse::Page {
            jobs: last,
            next_after: None,
        } = issue(
            &owner,
            JobRequest::List {
                after: next_after,
                limit: 1,
            },
        )
        .await
        .unwrap()
        else {
            panic!("expected final page")
        };
        assert_ne!(jobs[0].id, last[0].id);
        assert_eq!(owner.event_head().await.unwrap(), head);
        assert!(matches!(
            owner
                .transact(vec![Mutation::Insert {
                    collection: "\0relay-jobs/v1/jobs/project".into(),
                    document: Document {
                        id: first.id.clone(),
                        body: json!({})
                    },
                }])
                .await,
            Err(Error::Invalid(_))
        ));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn batch_transitions_are_atomic_scoped_and_retryable() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let options = options(dir.path(), native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("batch-owner".into()).await.unwrap();
        let (_, other) = db.provision_tenant("batch-outsider".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        let head = owner.event_head().await.unwrap();
        let reader = db
            .issue_credential(
                "batch-owner".into(),
                "default".into(),
                Role::Reader,
                Some("project".into()),
                600,
            )
            .await
            .unwrap();
        let alternate = db
            .issue_credential(
                "batch-owner".into(),
                "default".into(),
                Role::Writer,
                Some("project".into()),
                600,
            )
            .await
            .unwrap();
        let reader = db.authenticate(&reader.api_key).await.unwrap();
        let alternate = db.authenticate(&alternate.api_key).await.unwrap();
        let outsider = db.authenticate(&other).await.unwrap();
        let mut earlier = spec("earlier");
        earlier.priority = 3;
        earlier.run_at_ms = Some(now() - 100);
        earlier.task = JobTask::Verify {
            payload: json!("s".repeat(4000)),
        };
        let mut future = earlier.clone();
        future.idempotency_key = "future".into();
        future.run_at_ms = Some(now() + 60_000);
        let setup = JobRequest::EnqueueMany {
            specs: vec![spec("ready"), future, earlier.clone()],
        };
        assert!(matches!(
            issue(&reader, setup.clone()).await,
            Err(Error::Forbidden)
        ));
        let inserted = batch(&owner, setup.clone()).await;
        assert_eq!(inserted, batch(&owner, setup).await);
        assert_eq!(
            record(
                &owner,
                JobRequest::Enqueue {
                    spec: earlier.clone()
                }
            )
            .await,
            inserted[2]
        );
        assert!(matches!(
            issue(
                &owner,
                JobRequest::EnqueueMany {
                    specs: vec![earlier.clone(); 2]
                }
            )
            .await,
            Err(Error::Invalid(_))
        ));
        assert!(matches!(
            issue(&owner, claim_many("oversize", 30_000, 9)).await,
            Err(Error::Invalid(_))
        ));

        earlier.priority = 1;
        assert!(matches!(
            issue(
                &owner,
                JobRequest::EnqueueMany {
                    specs: vec![spec("must-not-insert"), earlier]
                }
            )
            .await,
            Err(Error::IdempotencyConflict)
        ));
        let claim = claim_many("batch-claim", 30_000, 8);
        let leased = batch(&owner, claim.clone()).await;
        assert_eq!(
            leased.iter().map(|job| &job.id).collect::<Vec<_>>(),
            vec![&inserted[2].id, &inserted[0].id]
        );
        assert_eq!(batch(&owner, claim.clone()).await, leased);
        assert!(
            batch(&owner, claim_many("idle", 30_000, 8))
                .await
                .is_empty()
        );
        assert!(matches!(
            issue(&owner, claim_many("batch-claim", 30_000, 1)).await,
            Err(Error::IdempotencyConflict)
        ));
        assert!(matches!(
            issue(&reader, claim_many("denied", 30_000, 8)).await,
            Err(Error::Forbidden)
        ));

        let renewals = leased
            .iter()
            .map(|job| {
                let lease = job.lease.as_ref().unwrap();
                JobRenewal {
                    id: job.id.clone(),
                    generation: lease.generation,
                    expires_at_ms: lease.expires_at_ms + 100,
                }
            })
            .collect::<Vec<_>>();
        let mut invalid = renewals.clone();
        invalid[1].generation += 1;
        assert!(matches!(
            issue(&owner, JobRequest::RenewMany { renewals: invalid }).await,
            Err(Error::VersionConflict)
        ));
        assert_eq!(leased, batch(&owner, claim.clone()).await);
        let renew = JobRequest::RenewMany { renewals };
        let renewed = batch(&owner, renew.clone()).await;
        assert_eq!(renewed, batch(&owner, renew).await);
        assert_eq!(renewed, batch(&owner, claim.clone()).await);

        let completions = renewed.iter().map(completion).collect::<Vec<_>>();
        let mut invalid = completions.clone();
        invalid[1].generation += 1;
        assert!(matches!(
            issue(
                &owner,
                JobRequest::CompleteMany {
                    completions: invalid
                }
            )
            .await,
            Err(Error::VersionConflict)
        ));
        let finish = JobRequest::CompleteMany { completions };
        assert!(matches!(
            issue(&alternate, finish.clone()).await,
            Err(Error::Forbidden)
        ));
        assert!(matches!(
            issue(&outsider, finish.clone()).await,
            Err(Error::NotFound)
        ));
        assert_eq!(renewed, batch(&owner, claim.clone()).await);
        let completed = batch(&owner, finish.clone()).await;
        assert_eq!(completed.len(), 2);
        assert!(completed.iter().all(|job| job.state == JobState::Completed));
        assert_eq!(owner.event_head().await.unwrap(), head);
        db.close().await.unwrap();

        let db = Database::open(options).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        assert_eq!(batch(&owner, finish).await, completed);
        assert!(matches!(
            issue(&owner, claim).await,
            Err(Error::VersionConflict)
        ));
        assert!(
            batch(&owner, claim_many("still-idle", 30_000, 8))
                .await
                .is_empty()
        );
        assert_eq!(
            record(
                &owner,
                JobRequest::Inspect {
                    id: inserted[1].id.clone()
                }
            )
            .await
            .state,
            JobState::Queued
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn competing_batch_claims_commit_distinct_generations() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(dir.path(), native)).await.unwrap();
        let (_, key) = db.provision_tenant("batch-race".into()).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        for page in 0..2 {
            let specs = (0..8)
                .map(|index| spec(&format!("{page}-{index}")))
                .collect();
            assert_eq!(
                batch(&owner, JobRequest::EnqueueMany { specs }).await.len(),
                8
            );
        }
        let a = claim_many("same", 30_000, 8);
        let b = claim_many("other", 30_000, 8);
        let (first, repeat, second) =
            tokio::join!(batch(&owner, a.clone()), batch(&owner, a), batch(&owner, b));
        assert_eq!(first, repeat);
        assert_eq!(first.len(), 8);
        assert_eq!(second.len(), 8);
        assert!(first.iter().all(|a| second.iter().all(|b| a.id != b.id)));
        assert!(first.iter().chain(&second).all(|job| job.attempts == 1));
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn restart_recovers_expired_lease_and_fences_old_worker() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("live");
        let options = options(&root, native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("jobs-recovery".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let first = record(&tenant, enqueue("in-flight")).await;
        let mut delayed = enqueue("queued");
        if let JobRequest::Enqueue { spec } = &mut delayed {
            spec.run_at_ms = Some(now() + 30_000);
        }
        let queued = record(&tenant, delayed).await;
        db.close().await.unwrap();
        let ready = dir.path().join("lease-ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "durable_job_lease_child", "--ignored"])
            .env("RELAYDB_JOB_FIXTURE_ROOT", &root)
            .env("RELAYDB_JOB_FIXTURE_READY", &ready)
            .env("RELAYDB_JOB_FIXTURE_CREDENTIAL", &key)
            .env("RELAYDB_JOB_FIXTURE_NATIVE", if native { "1" } else { "0" })
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let lease: JobLease = read_and_kill_worker(&mut child, &ready).await;
        let wait = lease.expires_at_ms.saturating_sub(now()).max(0) as u64 + 5;
        tokio::time::sleep(Duration::from_millis(wait)).await;

        let db = Database::open(options).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert_eq!(
            record(&tenant, JobRequest::Inspect { id: queued.id })
                .await
                .state,
            JobState::Queued
        );
        let recovered = claimed(issue(&tenant, claim("recovered", 30_000)).await.unwrap()).unwrap();
        assert_eq!(recovered.id, first.id);
        assert_eq!(recovered.attempts, 2);
        assert!(matches!(
            issue(&tenant, complete(&first.id, lease.generation)).await,
            Err(Error::VersionConflict)
        ));
        let second = recovered.lease.unwrap().generation;
        let failure = JobRequest::Fail {
            id: first.id.clone(),
            generation: second,
            failure: JobFailure {
                code: "FIXTURE".into(),
                detail: Some("bounded failure".into()),
            },
            retryable: true,
        };
        let failed = record(&tenant, failure.clone()).await;
        assert_eq!(failed.state, JobState::Failed);
        assert_eq!(record(&tenant, failure).await, failed);
        let retry = JobRequest::Retry {
            id: first.id.clone(),
            failed_attempt: second,
        };
        let requeued = record(&tenant, retry.clone()).await;
        assert_eq!(requeued.state, JobState::Queued);
        assert_eq!(record(&tenant, retry).await, requeued);
        let third = claimed(issue(&tenant, claim("retry", 30_000)).await.unwrap()).unwrap();
        assert_eq!(third.attempts, 3);
        assert_eq!(
            record(
                &tenant,
                JobRequest::Cancel {
                    id: first.id.clone()
                }
            )
            .await
            .state,
            JobState::Cancelled
        );
        assert!(matches!(
            issue(
                &tenant,
                complete(&first.id, third.lease.unwrap().generation)
            )
            .await,
            Err(Error::VersionConflict)
        ));
        db.close().await.unwrap();
    }
}

async fn read_and_kill_worker<T: serde::de::DeserializeOwned>(
    child: &mut Child,
    ready: &Path,
) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    let result = loop {
        if let Ok(data) = std::fs::read(ready)
            && let Ok(result) = serde_json::from_slice::<T>(&data)
        {
            break result;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("worker did not persist a lease");
        }
        assert!(
            child.try_wait().unwrap().is_none(),
            "worker exited before persisting a lease"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    child.kill().unwrap();
    assert!(!child.wait().unwrap().success());
    result
}

#[tokio::test]
async fn worker_loss_recovers_every_batch_lease() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("live");
        let options = options(&root, native);
        let db = Database::open(options.clone()).await.unwrap();
        let (_, key) = db.provision_tenant("batch-recovery".into()).await.unwrap();
        let actor = db.authenticate(&key).await.unwrap();
        let enqueued = batch(
            &actor,
            JobRequest::EnqueueMany {
                specs: vec![spec("first"), spec("second")],
            },
        )
        .await;
        db.close().await.unwrap();
        let ready = dir.path().join("lease-ready");
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "durable_job_lease_child", "--ignored"])
            .env("RELAYDB_JOB_FIXTURE_ROOT", &root)
            .env("RELAYDB_JOB_FIXTURE_READY", &ready)
            .env("RELAYDB_JOB_FIXTURE_CREDENTIAL", &key)
            .env("RELAYDB_JOB_FIXTURE_NATIVE", if native { "1" } else { "0" })
            .env("RELAYDB_JOB_FIXTURE_BATCH", "1")
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let leases: Vec<Job> = read_and_kill_worker(&mut child, &ready).await;
        assert_eq!(leases.len(), 2);
        assert!(
            leases
                .iter()
                .all(|job| enqueued.iter().any(|prior| prior.id == job.id))
        );
        let expires = leases
            .iter()
            .map(|job| job.lease.as_ref().unwrap().expires_at_ms)
            .max()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(
            expires.saturating_sub(now()).max(0) as u64 + 5,
        ))
        .await;
        let db = Database::open(options).await.unwrap();
        let owner = db.authenticate(&key).await.unwrap();
        for previous in &leases {
            assert_eq!(
                record(
                    &owner,
                    JobRequest::Inspect {
                        id: previous.id.clone()
                    }
                )
                .await,
                *previous
            );
        }
        assert!(matches!(
            issue(&owner, claim_many("first", 250, 2)).await,
            Err(Error::VersionConflict)
        ));
        let recovered = batch(&owner, claim_many("reclaimed", 30_000, 2)).await;
        assert_eq!(recovered.len(), 2);
        assert!(recovered.iter().all(|job| job.attempts == 2));
        let stale = JobRequest::CompleteMany {
            completions: leases.iter().map(completion).collect(),
        };
        assert!(matches!(
            issue(&owner, stale).await,
            Err(Error::VersionConflict)
        ));
        assert_eq!(
            recovered,
            batch(&owner, claim_many("reclaimed", 30_000, 2)).await
        );
        db.close().await.unwrap();
    }
}

#[tokio::test]
#[ignore = "isolated worker fixture"]
async fn durable_job_lease_child() {
    let Ok(root) = std::env::var("RELAYDB_JOB_FIXTURE_ROOT") else {
        return;
    };
    let native = std::env::var("RELAYDB_JOB_FIXTURE_NATIVE").unwrap() == "1";
    let db = Database::open(options(Path::new(&root), native))
        .await
        .unwrap();
    let key = std::env::var("RELAYDB_JOB_FIXTURE_CREDENTIAL").unwrap();
    let tenant = db.authenticate(&key).await.unwrap();
    let output = if std::env::var_os("RELAYDB_JOB_FIXTURE_BATCH").is_some() {
        serde_json::to_vec(&batch(&tenant, claim_many("first", 250, 2)).await).unwrap()
    } else {
        let lease = claimed(issue(&tenant, claim("first", 250)).await.unwrap())
            .unwrap()
            .lease
            .unwrap();
        serde_json::to_vec(&lease).unwrap()
    };
    std::fs::write(std::env::var("RELAYDB_JOB_FIXTURE_READY").unwrap(), output).unwrap();
    tokio::time::sleep(Duration::from_secs(30)).await;
}

#[tokio::test]
async fn bounded_internal_worker_and_ordinary_backup_and_purge() {
    for native in backends() {
        let dir = tempfile::tempdir().unwrap();
        let db = Database::open(options(&dir.path().join("live"), native))
            .await
            .unwrap();
        let (_, key) = db.provision_tenant("jobs-worker".into()).await.unwrap();
        let (_, neighbor) = db.provision_tenant("jobs-neighbor".into()).await.unwrap();
        let worker = db
            .issue_credential(
                "jobs-worker".into(),
                "default".into(),
                Role::Writer,
                Some("project".into()),
                600,
            )
            .await
            .unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let neighbor_job = record(
            &db.authenticate(&neighbor).await.unwrap(),
            enqueue("same-scope-key"),
        )
        .await;
        let job = record(&tenant, enqueue("same-scope-key")).await;
        let run = |claim_key: &str| JobRequest::RunOnce {
            worker_id: "worker".into(),
            claim_key: claim_key.into(),
        };
        let verified = claimed(issue(&tenant, run("verify")).await.unwrap()).unwrap();
        assert_eq!(verified.state, JobState::Completed);
        assert_eq!(
            claimed(issue(&tenant, run("verify")).await.unwrap()),
            Some(verified.clone())
        );
        assert_eq!(
            verified.result.unwrap()["sha256"].as_str().unwrap().len(),
            64
        );

        let expiry = now() + 120;
        tenant.persistent_memory("project".into(), MemoryScope::Shared,
            serde_json::from_value::<PersistentMemoryRequest>(json!({
                "op": "remember", "id": "expired", "mutation_id": "remember-expired",
                "input": {"category": "note", "key": "fixture", "text": "expires",
                    "retention_until_ms": expiry, "source": {"kind": "user", "reference": "fixture"}}
            })).unwrap()).await.unwrap();
        let mut maintenance = enqueue("expiry");
        if let JobRequest::Enqueue { spec } = &mut maintenance {
            spec.task = JobTask::PurgeExpiredMemory { limit: 4 };
            spec.run_at_ms = Some(expiry);
        }
        record(&tenant, maintenance).await;
        tokio::time::sleep(Duration::from_millis(
            expiry.saturating_sub(now()).max(0) as u64 + 5,
        ))
        .await;
        let worker = db.authenticate(&worker.api_key).await.unwrap();
        let expired = claimed(issue(&worker, run("sweep")).await.unwrap()).unwrap();
        assert_eq!(expired.state, JobState::Completed);
        assert_eq!(expired.result.unwrap()["purged"], 1);
        assert!(matches!(
            tenant
                .persistent_memory(
                    "project".into(),
                    MemoryScope::Shared,
                    PersistentMemoryRequest::Inspect {
                        id: "expired".into()
                    }
                )
                .await
                .unwrap(),
            PersistentMemoryResult::Record { record: None }
        ));
        let mut oversized = enqueue("oversized");
        if let JobRequest::Enqueue { spec } = &mut oversized {
            spec.task = JobTask::Verify {
                payload: json!("x".repeat(4100)),
            };
        }
        assert!(matches!(
            issue(&tenant, oversized).await,
            Err(Error::Invalid(_))
        ));

        let archive = dir.path().join("archive");
        db.backup(archive.clone()).await.unwrap();
        let restored = dir.path().join("restored");
        Database::restore_backup(archive, restored.clone())
            .await
            .unwrap();
        let db = Database::open(options(&restored, native)).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        assert_eq!(
            record(&tenant, enqueue("same-scope-key")).await.state,
            JobState::Completed
        );
        db.purge_tenant("jobs-worker".into()).await.unwrap();
        assert!(matches!(
            issue(&tenant, JobRequest::Inspect { id: job.id.clone() }).await,
            Err(Error::Unauthorized | Error::Forbidden | Error::NotFound)
        ));
        let (_, replacement) = db.provision_tenant("jobs-worker".into()).await.unwrap();
        let replacement = db.authenticate(&replacement).await.unwrap();
        assert!(matches!(
            issue(&replacement, JobRequest::Inspect { id: job.id }).await,
            Err(Error::NotFound)
        ));
        assert_eq!(
            record(
                &db.authenticate(&neighbor).await.unwrap(),
                JobRequest::Inspect {
                    id: neighbor_job.id
                }
            )
            .await
            .state,
            JobState::Queued
        );
        db.close().await.unwrap();
    }
}
