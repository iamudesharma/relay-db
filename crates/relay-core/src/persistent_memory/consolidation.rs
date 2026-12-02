//! Versioned, bounded review of exact same-source memory assertions.

use super::{MemoryAuthority, MemoryRecord, MemoryScope, Store, recall::same_context_fact};
use super::{
    index::group_bucket,
    store::{SourceReads, State, hash},
};
use crate::agent_retention::now_ms;
use crate::database::{SearchWork, validate_name};
use crate::{Document, Mutation, PermitWork, Result, Tenant};
use serde::{Deserialize, Serialize};

const KIND: &str = "consolidation-review-v1";
const PAGE: u32 = 4;
const PEERS: u32 = 8;
#[cfg(feature = "native-storage")]
const PAGE_BYTES: usize = (PAGE as usize + 1) * (PEERS as usize + 2) * super::MAX_STATE_BYTES;

/// Durable counts and a chained digest of observed decision pages. A review
/// neither rewrites a memory nor makes its observations into identity aliases.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub struct MemoryConsolidationProgress {
    cursor: Option<String>,
    pub pages: u64,
    pub examined: u64,
    pub exact_repeats: u64,
    pub deferred: u64,
    pub complete: bool,
    pub audit_digest: String,
}

#[derive(Debug)]
pub struct MemoryConsolidationStep {
    pub advanced: bool,
    pub progress: MemoryConsolidationProgress,
}

struct Observation {
    order: String,
    record: Option<MemoryRecord>,
    repeat: Option<(String, u64)>,
    deferred: bool,
}

impl Tenant<'_> {
    /// Advance one page of the explicitly selected exact-same-source review.
    /// The job identity and the authenticated collection/agent scope select its
    /// checkpoint. A completed job is safe to call again, including after reopen.
    pub async fn review_persistent_memory(
        &self,
        collection: &str,
        scope: MemoryScope,
        job: &str,
    ) -> Result<MemoryConsolidationStep> {
        validate_name(collection)?;
        validate_name(job)?;
        self.authorize(true, Some(collection))?;
        let store = Store::new(
            self,
            collection,
            scope,
            MemoryAuthority {
                knowledge: true,
                voice: true,
            },
        );
        let _slot = self
            .db
            .search_permit(SearchWork::Maintenance, PermitWork::MemoryConsolidation)?;
        #[cfg(feature = "native-storage")]
        let _memory = self.reserve_native_request(PAGE_BYTES)?;
        let step = review(&store, job).await?;
        self.check_live()?;
        Ok(step)
    }
}

async fn review(store: &Store<'_, '_>, job: &str) -> Result<MemoryConsolidationStep> {
    let job = hash(KIND, &[job]);
    let previous = store
        .load::<MemoryConsolidationProgress>(KIND, job.clone())
        .await?;
    let (version, mut progress) = previous.map_or(
        (None, MemoryConsolidationProgress::default()),
        |(version, state)| (Some(version), state),
    );
    if progress.complete {
        return Ok(MemoryConsolidationStep {
            advanced: false,
            progress,
        });
    }

    let covered = store
        .coverage()
        .await?
        .is_some_and(|(_, coverage)| coverage.base_ready());
    let now = now_ms()?;
    let prefix = store.namespace("records");
    let collection = store.collection.to_owned();
    let namespace_prefix = format!("{}{}", super::NAMESPACE, store.owner);
    let scope = store.tenant.scope.clone();
    let after = progress.cursor.clone().unwrap_or_default();
    let (observations, complete) = store
        .tenant
        .lease()
        .await?
        .memory_reader
        .call(move |reader| {
            let mut observations = Vec::with_capacity(PAGE as usize);
            let (_, complete) = reader.memory_snapshot(
                &scope,
                Box::new(|view| {
                    let rows = view.list(&prefix, &after, PAGE + 1)?;
                    let complete = rows.len() <= PAGE as usize;
                    for row in rows.into_iter().take(PAGE as usize) {
                        let order = row.document.id;
                        let state: State = serde_json::from_value(row.document.body)?;
                        let mut observation = Observation {
                            order,
                            record: None,
                            repeat: None,
                            deferred: false,
                        };
                        if let Some(current) = state.current
                            && current.record.retained(now)
                            && current.record.valid_at(now)
                        {
                            let record = current.record;
                            let bucket = group_bucket(&record.category, &record.key);
                            let peers = view.list(
                                &format!("{namespace_prefix}/{bucket}/{collection}"),
                                "",
                                PEERS + 1,
                            )?;
                            observation.deferred =
                                !covered || !state.indexed || peers.len() > PEERS as usize;
                            for peer in peers.into_iter().take(PEERS as usize) {
                                let peer = peer.document.id;
                                if peer >= observation.order {
                                    break;
                                }
                                let Some(row) = view.get(&prefix, &peer)? else {
                                    continue;
                                };
                                let state: State = serde_json::from_value(row.document.body)?;
                                if let Some(current) = state.current
                                    && same_context_fact(&record, &current.record)
                                {
                                    observation.repeat = Some((peer, current.record.version));
                                    break;
                                }
                            }
                            observation.record = Some(record);
                        }
                        observations.push(observation);
                    }
                    Ok((Vec::new(), complete))
                }),
            )?;
            Ok((observations, complete))
        })
        .await?;

    let mut sources = SourceReads::default();
    let mut page_digest = progress.audit_digest;
    for observation in observations {
        progress.examined += 1;
        progress.cursor = Some(observation.order.clone());
        let Some(record) = observation.record else {
            continue;
        };
        if store
            .verify_read(&record.source, Some(now), &mut sources)
            .await?
            .is_none()
        {
            continue;
        }
        progress.deferred += u64::from(observation.deferred);
        if let Some((peer, version)) = observation.repeat {
            progress.exact_repeats += 1;
            page_digest = hash(
                KIND,
                &[
                    &page_digest,
                    &observation.order,
                    &record.version.to_string(),
                    &peer,
                    &version.to_string(),
                ],
            );
        }
    }
    store.check_sources(sources).await?;
    progress.complete = complete;
    progress.pages += 1;
    // Chain each committed page, including those with no duplicate findings.
    progress.audit_digest = hash(
        KIND,
        &[
            &job,
            &page_digest,
            &progress.pages.to_string(),
            &progress.examined.to_string(),
            &progress.exact_repeats.to_string(),
            &progress.deferred.to_string(),
        ],
    );
    let collection = store.namespace(KIND);
    let document = Document {
        id: job,
        body: serde_json::to_value(&progress)?,
    };
    let mutation = match version {
        Some(expected_version) => Mutation::CompareAndSwap {
            collection,
            document,
            expected_version,
        },
        None => Mutation::Insert {
            collection,
            document,
        },
    };
    store.commit(vec![mutation]).await?;
    Ok(MemoryConsolidationStep {
        advanced: true,
        progress,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DEFAULT_PARTITION, Database, Options, Role};
    use serde_json::json;

    #[tokio::test]
    async fn exact_source_review_resumes_and_preserves_memory_identity() {
        for native in [
            #[cfg(feature = "sqlite-backend")]
            false,
            #[cfg(feature = "native-storage")]
            true,
        ] {
            let root = tempfile::tempdir().unwrap();
            let options = Options::new(root.path());
            #[cfg(feature = "native-storage")]
            let options = Options {
                native_storage: native,
                ..options
            };
            #[cfg(not(feature = "native-storage"))]
            let _ = native;
            let db = Database::open(options.clone()).await.unwrap();
            let (_, credential) = db.provision_tenant("review".into()).await.unwrap();
            let writer = db.authenticate(&credential).await.unwrap();
            for (id, source, polarity, until) in [
                ("primary", "same", "positive", None),
                ("duplicate", "same", "positive", None),
                ("independent", "independent", "positive", None),
                ("conflict", "same", "negative", None),
                ("expired", "same", "positive", Some(2)),
                ("forgotten", "same", "positive", None),
            ] {
                let request = serde_json::from_value(json!({
                    "op":"remember", "id":id, "mutation_id":format!("create-{id}"), "input":{
                        "category":"reference", "key":"choice", "text":"Consider the selected choice",
                        "polarity":polarity, "valid_from_ms":1, "valid_until_ms":until,
                        "source":{"kind":"user", "reference":source}}
                })).unwrap();
                writer
                    .persistent_memory("notes".into(), MemoryScope::Private, request)
                    .await
                    .unwrap();
            }
            writer
                .persistent_memory(
                    "notes".into(),
                    MemoryScope::Private,
                    super::super::PersistentMemoryRequest::Forget {
                        id: "forgotten".into(),
                        expected_version: 1,
                        mutation_id: "forget-this".into(),
                    },
                )
                .await
                .unwrap();

            let first = writer
                .review_persistent_memory("notes", MemoryScope::Private, "run-v1")
                .await
                .unwrap();
            assert!(first.advanced && !first.progress.complete);
            assert_eq!((first.progress.pages, first.progress.examined), (1, 4));
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&credential).await.unwrap();
            let (step, read) = tokio::join!(
                writer.review_persistent_memory("notes", MemoryScope::Private, "run-v1"),
                writer.persistent_memory(
                    "notes".into(),
                    MemoryScope::Private,
                    super::super::PersistentMemoryRequest::Inspect {
                        id: "duplicate".into()
                    }
                )
            );
            let step = step.unwrap();
            assert!(
                matches!(read, Ok(super::super::PersistentMemoryResult::Record { record: Some(record) }) if record.id == "duplicate" && record.version == 1)
            );
            assert!(step.advanced && step.progress.complete);
            assert_eq!(
                (
                    step.progress.pages,
                    step.progress.examined,
                    step.progress.exact_repeats,
                    step.progress.deferred
                ),
                (2, 6, 1, 0)
            );
            assert_ne!(step.progress.audit_digest, first.progress.audit_digest);

            let replay = writer
                .review_persistent_memory("notes", MemoryScope::Private, "run-v1")
                .await
                .unwrap();
            assert!(!replay.advanced);
            assert_eq!(replay.progress, step.progress);
            let other_scope = writer
                .review_persistent_memory("notes", MemoryScope::Shared, "run-v1")
                .await
                .unwrap();
            assert_eq!(other_scope.progress.examined, 0);
            let denied = db
                .issue_credential(
                    "review".into(),
                    DEFAULT_PARTITION.into(),
                    Role::Reader,
                    None,
                    600,
                )
                .await
                .unwrap();
            let reader = db.authenticate(&denied.api_key).await.unwrap();
            assert!(matches!(
                reader
                    .review_persistent_memory("notes", MemoryScope::Private, "run-v1")
                    .await,
                Err(crate::Error::Forbidden)
            ));
            db.close().await.unwrap();
        }
    }
}
