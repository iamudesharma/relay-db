//! Atomic batches within one authorized durable-job collection.
use super::*;
use crate::request_deadline::RequestDeadline;
use crate::storage::DocumentSnapshot;
use std::collections::{BTreeMap, BTreeSet};

const BATCH_CLAIMS: &str = "batch-claims";

#[derive(Deserialize, Serialize)]
struct BatchClaimReceipt {
    worker: String,
    duration: u32,
    limit: usize,
    leases: Vec<(String, u16)>,
}

fn unique_ids(ids: impl Iterator<Item = String>) -> Result<Vec<String>> {
    let mut seen = BTreeSet::new();
    ids.map(|id| {
        validate_job_id(&id)?;
        if !seen.insert(id.clone()) {
            return Err(Error::Invalid("duplicate durable job in batch"));
        }
        Ok(id)
    })
    .collect()
}

enum Change {
    Renew { generation: u16, expires: i64 },
    Complete { generation: u16, result: Value },
}

impl Store<'_, '_> {
    pub(super) async fn with_job_snapshot<T: Send + 'static>(
        &self,
        load: impl FnOnce(&dyn DocumentSnapshot) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let scope = self.tenant.scope.clone();
        self.tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| {
                // The shared scoped document view is also used by memory discovery.
                let mut output = None;
                reader.memory_snapshot(
                    &scope,
                    Box::new(|snapshot| {
                        output = Some(load(snapshot)?);
                        Ok((Vec::new(), true))
                    }),
                )?;
                output.ok_or_else(|| Error::Layout("durable job snapshot did not run".into()))
            })
            .await
    }

    async fn read_jobs(&self, ids: Vec<String>) -> Result<BTreeMap<String, Row<StoredJob>>> {
        let collection = self.namespace("jobs");
        let deadline = RequestDeadline::current();
        self.with_job_snapshot(move |snapshot| {
            let mut check = || deadline.as_ref().map_or(Ok(()), RequestDeadline::check);
            ids.iter()
                .zip(snapshot.get_many(&collection, &ids, &mut check)?)
                .filter_map(|(id, row)| row.map(|row| (id, row)))
                .map(|(id, row)| {
                    let row: Row<StoredJob> = Row::decode(row)?;
                    if row.body.job.id != *id {
                        return Err(Error::Layout("durable job identity is inconsistent".into()));
                    }
                    Ok((id.clone(), row))
                })
                .collect()
        })
        .await
    }

    pub(super) async fn enqueue_many(&self, specs: Vec<JobSpec>, now: i64) -> Result<Vec<Job>> {
        let jobs = specs
            .into_iter()
            .map(|spec| self.new_job(spec, now))
            .collect::<Result<Vec<_>>>()?;
        let ids = unique_ids(jobs.iter().map(|row| row.job.id.clone()))?;
        for _ in 0..COMPLETION_ATTEMPTS {
            let mut prior = self.read_jobs(ids.clone()).await?;
            let mut writes = Vec::new();
            let mut appended = Vec::new();
            let mut output = Vec::with_capacity(jobs.len());
            for job in &jobs {
                if let Some(existing) = prior.remove(&job.job.id) {
                    if job.fingerprint != existing.body.fingerprint {
                        return Err(Error::IdempotencyConflict);
                    }
                    output.push(existing.body.job);
                } else {
                    self.stage_enqueue(&mut writes, job)?;
                    appended.push(job.task_bytes);
                    output.push(job.job.clone());
                }
            }
            if writes.is_empty() {
                return Ok(output);
            }
            let (version, mut quota) = self
                .quota()
                .await?
                .map(|row| (Some(row.version), row.body))
                .unwrap_or_default();
            for bytes in appended {
                reserve_new(&mut quota, bytes)?;
            }
            writes.push(self.quota_write(quota, version)?);
            match self.commit(writes).await {
                Ok(()) => return Ok(output),
                Err(Error::VersionConflict | Error::Conflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    async fn scan_due_batch(&self, limit: usize, now: i64) -> Result<Vec<Row<StoredJob>>> {
        let jobs = self.namespace("jobs");
        let collections = DUE.map(|kind| self.namespace(kind));
        let deadline = RequestDeadline::current();
        self.with_job_snapshot(move |snapshot| {
            let mut found = Vec::new();
            let mut check = || deadline.as_ref().map_or(Ok(()), RequestDeadline::check);
            for (kind, collection) in DUE.iter().zip(collections.iter()).rev() {
                check()?;
                let mut pointers = Self::due_pointers(snapshot.list(collection, "", SCAN)?, now)?;
                pointers.truncate(limit - found.len());
                let ids = pointers
                    .iter()
                    .map(|(_, id)| id.clone())
                    .collect::<Vec<_>>();
                if ids.is_empty() {
                    continue;
                }
                for ((key, id), row) in pointers
                    .into_iter()
                    .zip(snapshot.get_many(&jobs, &ids, &mut check)?)
                {
                    let Some(row) = row else { continue };
                    let row: Row<StoredJob> = Row::decode(row)?;
                    if row.body.job.id != id {
                        return Err(Error::Layout("durable job identity is inconsistent".into()));
                    }
                    if row
                        .body
                        .pointer()
                        .is_some_and(|current| current.kind == *kind && current.key == key)
                    {
                        found.push(row);
                        if found.len() == limit {
                            return Ok(found);
                        }
                    }
                }
            }
            Ok(found)
        })
        .await
    }

    async fn replay_claims(
        &self,
        prior: BatchClaimReceipt,
        worker: &str,
        duration: u32,
        limit: usize,
    ) -> Result<Vec<Job>> {
        if prior.worker != worker || prior.duration != duration || prior.limit != limit {
            return Err(Error::IdempotencyConflict);
        }
        if prior.leases.is_empty() || prior.leases.len() > limit {
            return Err(Error::Layout("invalid durable job batch receipt".into()));
        }
        let ids = unique_ids(prior.leases.iter().map(|(id, _)| id.clone()))?;
        let mut rows = self.read_jobs(ids).await?;
        let now = now_ms()?;
        prior
            .leases
            .into_iter()
            .map(|(id, generation)| {
                let row = rows.remove(&id).ok_or(Error::VersionConflict)?;
                self.authorize_lease(&row.body, generation, now)?;
                Ok(row.body.job)
            })
            .collect()
    }

    pub(super) async fn claim_many(
        &self,
        worker: String,
        key: String,
        duration: u32,
        limit: usize,
        now: i64,
    ) -> Result<Vec<Job>> {
        validate_claim(&worker, &key, duration)?;
        let credential = self.tenant.credential_id();
        let request = fingerprint(b"relaydb:jobs:claim-many:v1", (credential, key))?;
        for attempt in 0..COMPLETION_ATTEMPTS {
            if let Some(prior) = self
                .get::<BatchClaimReceipt>(BATCH_CLAIMS, request.clone())
                .await?
            {
                return self
                    .replay_claims(prior.body, &worker, duration, limit)
                    .await;
            }
            if attempt == 0 {
                self.reclaim(now).await?;
            }
            let rows = self.scan_due_batch(limit, now_ms()?).await?;
            if rows.is_empty() {
                // The snapshot may be newer than the initial receipt lookup.
                if let Some(prior) = self
                    .get::<BatchClaimReceipt>(BATCH_CLAIMS, request.clone())
                    .await?
                {
                    return self
                        .replay_claims(prior.body, &worker, duration, limit)
                        .await;
                }
                return Ok(Vec::new());
            }
            let mut writes = Vec::new();
            let mut output = Vec::with_capacity(rows.len());
            let mut leases = Vec::with_capacity(rows.len());
            let lease_time = now_ms()?;
            for mut row in rows {
                let old = row.body.pointer();
                let generation =
                    Self::apply_claim(&mut row.body, &worker, credential, duration, lease_time)?;
                leases.push((row.body.job.id.clone(), generation));
                self.stage_update(&mut writes, &row, old)?;
                output.push(row.body.job);
            }
            writes.push(self.insert(
                BATCH_CLAIMS,
                request.clone(),
                BatchClaimReceipt {
                    worker: worker.clone(),
                    duration,
                    limit,
                    leases,
                },
            )?);
            match self.commit(writes).await {
                Ok(()) => return Ok(output),
                Err(Error::Conflict | Error::VersionConflict | Error::NotFound) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }

    pub(super) async fn renew_many(&self, renewals: Vec<JobRenewal>) -> Result<Vec<Job>> {
        let changes = renewals
            .into_iter()
            .map(|item| {
                (
                    item.id,
                    Change::Renew {
                        generation: item.generation,
                        expires: item.expires_at_ms,
                    },
                )
            })
            .collect();
        self.change_many(changes).await
    }

    pub(super) async fn complete_many(&self, completions: Vec<JobCompletion>) -> Result<Vec<Job>> {
        let changes = completions
            .into_iter()
            .map(|item| {
                (
                    item.id,
                    Change::Complete {
                        generation: item.generation,
                        result: item.result,
                    },
                )
            })
            .collect();
        self.change_many(changes).await
    }

    async fn change_many(&self, changes: Vec<(String, Change)>) -> Result<Vec<Job>> {
        let ids = unique_ids(changes.iter().map(|(id, _)| id.clone()))?;
        for _ in 0..COMPLETION_ATTEMPTS {
            let mut prior = self.read_jobs(ids.clone()).await?;
            let mut writes = Vec::new();
            let mut released = Vec::new();
            let mut output = Vec::with_capacity(changes.len());
            for (id, change) in &changes {
                let mut row = prior.remove(id).ok_or(Error::NotFound)?;
                let old = row.body.pointer();
                let now = now_ms()?;
                let changed = match change {
                    Change::Renew {
                        generation,
                        expires,
                    } => self.apply_renewal(&mut row.body, *generation, *expires, now)?,
                    Change::Complete { generation, result } => {
                        let completion = Completion::Success(result.clone());
                        completion.validate()?;
                        self.apply_completion(&mut row.body, *generation, completion, now)?
                    }
                };
                if changed {
                    self.stage_update(&mut writes, &row, old)?;
                    if !row.body.job.state.active() {
                        released.push(row.body.task_bytes);
                    }
                }
                output.push(row.body.job);
            }
            if writes.is_empty() {
                return Ok(output);
            }
            self.stage_active_releases(&mut writes, released).await?;
            match self.commit(writes).await {
                Ok(()) => return Ok(output),
                Err(Error::Conflict | Error::VersionConflict) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::VersionConflict)
    }
}
