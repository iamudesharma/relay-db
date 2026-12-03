//! Experimental, partition-local materialization of a bounded document aggregate.

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{
    Document, Error, Mutation, PermitWork, Result, StreamCursor, VersionedDocument, WritePriority,
    agent_retention::now_ms,
    document_query::{DocumentPlan, DocumentQuery, DocumentQueryData, DocumentSelection},
    events::MATERIALIZED_QUERY_NAMESPACE,
    reactive_documents::{ReactiveSnapshotData, TargetPlan},
    request_deadline::RequestDeadline,
};

use super::{SearchWork, Tenant, encoded_size, validate_name};

const FORMAT: u8 = 1;
const RECORD_ID: &str = "aggregate";
const MAX_SOURCE_ROWS: u32 = 4_096;
const MAX_GROUPS: u32 = 16;
const MAX_DEFINITION_BYTES: usize = 8 * 1024;
const MAX_RESULT_BYTES: usize = 12 * 1024;
const REBUILD_LEASE_MS: i64 = 30_000;

#[derive(Debug, Deserialize, Serialize)]
pub struct MaterializedQuery {
    /// Changes when the definition or its durable rebuild state changes.
    pub version: i64,
    pub query: DocumentQuery,
    #[serde(flatten)]
    pub state: MaterializedQueryState,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum MaterializedQueryState {
    Current {
        source: StreamCursor,
        scanned: u32,
        data: DocumentQueryData,
    },
    Stale {
        reason: StaleReason,
    },
    Incomplete {
        source: StreamCursor,
        scanned: u32,
        reason: IncompleteReason,
    },
    Rebuilding {
        retry_after_ms: i64,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StaleReason {
    NeedsRefresh,
    SourceChanged,
    RebuildLeaseExpired,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IncompleteReason {
    QueryBudget,
    ResultBytes,
}

#[derive(Deserialize, Serialize)]
struct Stored {
    format: u8,
    query: DocumentQuery,
    phase: Phase,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Phase {
    Registered,
    Building {
        attempt: String,
        started_ms: i64,
    },
    Built {
        source: StreamCursor,
        outcome: Outcome,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Outcome {
    Complete {
        scanned: u32,
        data: DocumentQueryData,
    },
    Incomplete {
        scanned: u32,
        reason: IncompleteReason,
    },
}

fn namespace(collection: &str) -> String {
    format!("{MATERIALIZED_QUERY_NAMESPACE}{collection}")
}

fn compile(query: &DocumentQuery) -> Result<DocumentPlan> {
    let supported = match &query.select {
        DocumentSelection::FullAggregate { .. } | DocumentSelection::CoveredCount => true,
        DocumentSelection::GroupedAggregate { group_limit, .. } => *group_limit <= MAX_GROUPS,
        _ => false,
    };
    if !supported
        || query.scan_limit > MAX_SOURCE_ROWS
        || encoded_size(query)? > MAX_DEFINITION_BYTES
    {
        return Err(Error::Invalid(
            "materialized aggregate exceeds its definition bounds",
        ));
    }
    DocumentPlan::compile(query.clone())
}

fn rebuild_remaining(started_ms: i64, now: i64) -> Option<i64> {
    let elapsed = now.saturating_sub(started_ms);
    (0..REBUILD_LEASE_MS)
        .contains(&elapsed)
        .then(|| REBUILD_LEASE_MS - elapsed)
}

impl Tenant<'_> {
    /// Register one bounded aggregate per authorized collection. A replacement
    /// must supply the version it observed.
    pub async fn define_materialized_query(
        &self,
        collection: &str,
        query: DocumentQuery,
        expected_version: Option<i64>,
    ) -> Result<MaterializedQuery> {
        validate_name(collection)?;
        self.authorize(true, Some(collection))?;
        compile(&query)?;
        let stored = Stored {
            format: FORMAT,
            query,
            phase: Phase::Registered,
        };
        self.save_materialized(collection, stored, expected_version)
            .await?;
        self.inspect_materialized_query(collection).await
    }

    /// Return an authorized view. Only a current result includes aggregate data.
    pub async fn inspect_materialized_query(&self, collection: &str) -> Result<MaterializedQuery> {
        validate_name(collection)?;
        self.authorize(false, Some(collection))?;
        let (stored, version) = self.load_materialized(collection).await?;
        let state = match stored.phase {
            Phase::Registered => MaterializedQueryState::Stale {
                reason: StaleReason::NeedsRefresh,
            },
            Phase::Building { started_ms, .. } => match rebuild_remaining(started_ms, now_ms()?) {
                Some(retry_after_ms) => MaterializedQueryState::Rebuilding { retry_after_ms },
                None => MaterializedQueryState::Stale {
                    reason: StaleReason::RebuildLeaseExpired,
                },
            },
            Phase::Built { source, outcome } => {
                if self.event_head().await? != source {
                    MaterializedQueryState::Stale {
                        reason: StaleReason::SourceChanged,
                    }
                } else {
                    match outcome {
                        Outcome::Complete { scanned, data } => MaterializedQueryState::Current {
                            source,
                            scanned,
                            data,
                        },
                        Outcome::Incomplete { scanned, reason } => {
                            MaterializedQueryState::Incomplete {
                                source,
                                scanned,
                                reason,
                            }
                        }
                    }
                }
            }
        };
        self.check_live()?;
        Ok(MaterializedQuery {
            version,
            query: stored.query,
            state,
        })
    }

    /// Rebuild in one pinned source snapshot and publish against the durable
    /// claim version. Another writer may invalidate the claim by replacing it.
    pub async fn rebuild_materialized_query(&self, collection: &str) -> Result<MaterializedQuery> {
        validate_name(collection)?;
        self.authorize(true, Some(collection))?;
        let (mut stored, version) = self.load_materialized(collection).await?;
        let now = now_ms()?;
        if matches!(stored.phase, Phase::Building { started_ms, .. }
            if rebuild_remaining(started_ms, now).is_some())
        {
            return self.inspect_materialized_query(collection).await;
        }

        let plan = compile(&stored.query)?;
        let permit = self
            .db
            .search_permit(SearchWork::Maintenance, PermitWork::DocumentAggregate)?;
        let mut random = [0; 16];
        getrandom::fill(&mut random).map_err(|_| Error::Random)?;
        let token = hex::encode(random);
        stored.phase = Phase::Building {
            attempt: token.clone(),
            started_ms: now,
        };
        self.save_materialized(collection, stored, Some(version))
            .await?;
        let (mut claimed, claim_version) = self.load_materialized(collection).await?;
        if !matches!(&claimed.phase, Phase::Building { attempt, .. } if attempt == &token) {
            return Err(Error::VersionConflict);
        }

        let scope = self.scope.clone();
        let collection_name = collection.to_owned();
        let target = TargetPlan::Query(Arc::new(plan));
        let deadline = RequestDeadline::current();
        let lease = self.lease().await?;
        let snapshot = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _permit = permit;
                reader.reactive_snapshot(&scope, &collection_name, &target, deadline)
            }),
        )
        .await?
        .take();
        #[cfg(test)]
        tests::before_publish(self.id()).await;
        let ReactiveSnapshotData::Page { page } = snapshot.data else {
            return Err(Error::Invalid(
                "materialized aggregate requires a query snapshot",
            ));
        };
        let outcome = if !page.complete {
            Outcome::Incomplete {
                scanned: page.scanned,
                reason: IncompleteReason::QueryBudget,
            }
        } else if encoded_size(&page.data)? > MAX_RESULT_BYTES {
            Outcome::Incomplete {
                scanned: page.scanned,
                reason: IncompleteReason::ResultBytes,
            }
        } else {
            Outcome::Complete {
                scanned: page.scanned,
                data: page.data,
            }
        };

        if rebuild_remaining(now, now_ms()?).is_none() {
            return self.inspect_materialized_query(collection).await;
        }
        claimed.phase = Phase::Built {
            source: snapshot.cursor,
            outcome,
        };
        self.save_materialized(collection, claimed, Some(claim_version))
            .await?;
        self.inspect_materialized_query(collection).await
    }

    async fn load_materialized(&self, collection: &str) -> Result<(Stored, i64)> {
        let scope = self.scope.clone();
        let namespace = namespace(collection);
        let reply = self
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.get(&scope, &namespace, RECORD_ID))
            .await?;
        self.check_live()?;
        let VersionedDocument { document, version } = reply.take().ok_or(Error::NotFound)?;
        let stored: Stored = serde_json::from_value(document.body)?;
        if stored.format != FORMAT {
            return Err(Error::Invalid("unsupported materialized query format"));
        }
        Ok((stored, version))
    }

    async fn save_materialized(
        &self,
        collection: &str,
        stored: Stored,
        expected_version: Option<i64>,
    ) -> Result<()> {
        let document = Document {
            id: RECORD_ID.to_owned(),
            body: serde_json::to_value(stored)?,
        };
        let collection = namespace(collection);
        let mutation = match expected_version {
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
        self.transact_checked(vec![mutation], None, WritePriority::Bulk, true, None)
            .await?;
        self.check_live()
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, time::Duration};

    use serde_json::json;
    use tokio::sync::oneshot;

    use crate::{Database, Options, Role};

    use super::*;

    struct Pause {
        tenant: String,
        entered: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    static PAUSE: Mutex<Option<Pause>> = Mutex::new(None);

    pub(super) async fn before_publish(tenant: &str) {
        let pause = {
            let mut slot = PAUSE.lock().unwrap();
            if slot.as_ref().is_some_and(|pause| pause.tenant == tenant) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            tokio::time::timeout(Duration::from_secs(10), pause.release)
                .await
                .unwrap()
                .unwrap();
        }
    }

    fn engines() -> impl Iterator<Item = bool> {
        [
            #[cfg(feature = "sqlite-backend")]
            false,
            #[cfg(feature = "native-storage")]
            true,
        ]
        .into_iter()
    }

    fn options(root: &std::path::Path, native: bool) -> Options {
        let mut options = Options::new(root);
        options.initial_shards = 1;
        options.native_storage = native;
        #[cfg(feature = "native-shared-wal")]
        if native {
            options.native_durability = crate::NativeDurability::Global;
        }
        options
    }

    fn query(scan_limit: u32) -> DocumentQuery {
        serde_json::from_value(json!({
            "scan_limit": scan_limit,
            "filters": [{"field":"source","value":"voice"}],
            "select": {"kind":"grouped_aggregate", "group_by":["status"], "group_limit":4, "field":"duration_ms"}
        }))
        .unwrap()
    }

    fn row(id: &str, status: &str, duration_ms: u32) -> Mutation {
        Mutation::Upsert {
            collection: "calls".into(),
            document: Document {
                id: id.into(),
                body: json!({"source":"voice","status":status,"duration_ms":duration_ms}),
            },
        }
    }

    #[tokio::test]
    async fn persisted_definition_enforces_access_and_exposes_only_current_aggregates() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("view".into()).await.unwrap();
            let (_, other_key) = db.provision_tenant("other".into()).await.unwrap();
            let reader_key = db
                .issue_credential(
                    "view".into(),
                    "default".into(),
                    Role::Reader,
                    Some("calls".into()),
                    60,
                )
                .await
                .unwrap()
                .api_key;
            let unrelated_key = db
                .issue_credential(
                    "view".into(),
                    "default".into(),
                    Role::Writer,
                    Some("unrelated".into()),
                    60,
                )
                .await
                .unwrap()
                .api_key;
            let writer = db.authenticate(&key).await.unwrap();
            let reader = db.authenticate(&reader_key).await.unwrap();
            let unrelated = db.authenticate(&unrelated_key).await.unwrap();
            let other = db.authenticate(&other_key).await.unwrap();
            assert!(matches!(
                reader
                    .define_materialized_query("calls", query(32), None)
                    .await,
                Err(Error::Forbidden)
            ));
            assert!(matches!(
                unrelated.inspect_materialized_query("calls").await,
                Err(Error::Forbidden)
            ));
            assert!(matches!(
                other.inspect_materialized_query("calls").await,
                Err(Error::NotFound)
            ));
            assert!(matches!(
                writer
                    .define_materialized_query("calls", query(4_097), None)
                    .await,
                Err(Error::Invalid(_))
            ));
            writer
                .transact(vec![
                    row("a", "completed", 8),
                    row("b", "completed", 12),
                    row("c", "failed", 3),
                ])
                .await
                .unwrap();
            let before = writer.event_head().await.unwrap();
            let defined = writer
                .define_materialized_query("calls", query(32), None)
                .await
                .unwrap();
            assert!(matches!(
                defined.state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::NeedsRefresh
                }
            ));
            assert!(matches!(
                writer
                    .define_materialized_query("calls", query(32), Some(defined.version + 1))
                    .await,
                Err(Error::VersionConflict)
            ));
            assert!(matches!(
                reader.rebuild_materialized_query("calls").await,
                Err(Error::Forbidden)
            ));
            let current = writer.rebuild_materialized_query("calls").await.unwrap();
            let MaterializedQueryState::Current {
                source,
                data:
                    DocumentQueryData::GroupedAggregate {
                        groups: Some(groups),
                        ..
                    },
                ..
            } = current.state
            else {
                panic!("expected current grouped aggregate");
            };
            assert_eq!(source, before);
            assert_eq!(groups.len(), 2);
            assert_eq!(groups[0].values.count, 2);
            assert_eq!(groups[0].values.sum, Some(20.0));
            assert!(matches!(
                writer
                    .get("\0relay-materialized/v1/calls".into(), RECORD_ID.into())
                    .await,
                Err(Error::Invalid(_))
            ));
            assert!(matches!(
                reader
                    .inspect_materialized_query("calls")
                    .await
                    .unwrap()
                    .state,
                MaterializedQueryState::Current { .. }
            ));
            db.close().await.unwrap();
            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            assert!(matches!(
                writer
                    .inspect_materialized_query("calls")
                    .await
                    .unwrap()
                    .state,
                MaterializedQueryState::Current { .. }
            ));
            writer.transact(vec![row("a", "failed", 16)]).await.unwrap();
            let stale = writer.inspect_materialized_query("calls").await.unwrap();
            assert!(matches!(
                stale.state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::SourceChanged
                }
            ));
            assert!(
                !serde_json::to_value(&stale)
                    .unwrap()
                    .as_object()
                    .unwrap()
                    .contains_key("data")
            );
            writer
                .define_materialized_query("calls", query(1), Some(stale.version))
                .await
                .unwrap();
            let brief = writer.rebuild_materialized_query("calls").await.unwrap();
            assert!(matches!(
                brief.state,
                MaterializedQueryState::Incomplete {
                    reason: IncompleteReason::QueryBudget,
                    ..
                }
            ));
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn concurrent_source_change_stays_stale_and_abandoned_claim_recovers_after_reopen() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("view-race".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            writer
                .transact(vec![row("a", "completed", 7)])
                .await
                .unwrap();
            writer
                .define_materialized_query("calls", query(32), None)
                .await
                .unwrap();
            let (entered, at_publish) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            *PAUSE.lock().unwrap() = Some(Pause {
                tenant: writer.id().into(),
                entered,
                release,
            });
            let (built, ()) = tokio::join!(writer.rebuild_materialized_query("calls"), async {
                tokio::time::timeout(Duration::from_secs(10), at_publish)
                    .await
                    .unwrap()
                    .unwrap();
                assert!(matches!(
                    writer
                        .inspect_materialized_query("calls")
                        .await
                        .unwrap()
                        .state,
                    MaterializedQueryState::Rebuilding { .. }
                ));
                writer.transact(vec![row("a", "failed", 3)]).await.unwrap();
                resume.send(()).unwrap();
            });
            assert!(matches!(
                built.unwrap().state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::SourceChanged
                }
            ));
            let (mut stored, version) = writer.load_materialized("calls").await.unwrap();
            stored.phase = Phase::Building {
                attempt: "abandoned".into(),
                started_ms: now_ms().unwrap() - REBUILD_LEASE_MS,
            };
            writer
                .save_materialized("calls", stored, Some(version))
                .await
                .unwrap();
            db.close().await.unwrap();
            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            assert!(matches!(
                writer
                    .inspect_materialized_query("calls")
                    .await
                    .unwrap()
                    .state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::RebuildLeaseExpired
                }
            ));
            assert!(matches!(
                writer
                    .rebuild_materialized_query("calls")
                    .await
                    .unwrap()
                    .state,
                MaterializedQueryState::Current { .. }
            ));
            db.close().await.unwrap();
        }
    }

    #[cfg(all(feature = "sqlite-backend", feature = "native-storage"))]
    #[tokio::test]
    async fn archive_restore_preserves_definition_and_checks_the_restored_stream_identity() {
        for native in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let live = root.path().join("live");
            let db = Database::open(options(&live, native)).await.unwrap();
            let (_, key) = db.provision_tenant("view-archive".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            writer
                .transact(vec![row("a", "completed", 7)])
                .await
                .unwrap();
            writer
                .define_materialized_query("calls", query(32), None)
                .await
                .unwrap();
            let saved = writer.rebuild_materialized_query("calls").await.unwrap();
            let MaterializedQueryState::Current { source, .. } = saved.state else {
                panic!("expected a current aggregate before backup");
            };
            let archive = root.path().join("archive");
            db.backup(archive.clone()).await.unwrap();

            let restored_path = root.path().join("restored");
            Database::restore_backup(archive.clone(), restored_path.clone())
                .await
                .unwrap();
            let restored = Database::open(options(&restored_path, native))
                .await
                .unwrap();
            let writer = restored.authenticate(&key).await.unwrap();
            let state = writer.inspect_materialized_query("calls").await.unwrap();
            assert_eq!(state.version, saved.version);
            if writer.event_head().await.unwrap() == source {
                assert!(matches!(
                    state.state,
                    MaterializedQueryState::Current { .. }
                ));
            } else {
                assert!(matches!(
                    state.state,
                    MaterializedQueryState::Stale {
                        reason: StaleReason::SourceChanged
                    }
                ));
                assert!(matches!(
                    writer
                        .rebuild_materialized_query("calls")
                        .await
                        .unwrap()
                        .state,
                    MaterializedQueryState::Current { .. }
                ));
            }
            restored.close().await.unwrap();

            let converted_options = options(&root.path().join("converted"), !native);
            Database::convert_storage_backup(archive, converted_options.clone())
                .await
                .unwrap();
            let converted = Database::open(converted_options).await.unwrap();
            let writer = converted.authenticate(&key).await.unwrap();
            let state = writer.inspect_materialized_query("calls").await.unwrap();
            assert_eq!(state.version, saved.version);
            assert!(matches!(
                state.state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::SourceChanged
                }
            ));
            assert!(matches!(
                writer
                    .rebuild_materialized_query("calls")
                    .await
                    .unwrap()
                    .state,
                MaterializedQueryState::Current { .. }
            ));
            converted.close().await.unwrap();
        }
    }
}
