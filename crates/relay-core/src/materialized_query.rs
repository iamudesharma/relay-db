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

#[path = "materialized_query/incremental.rs"]
mod incremental;
#[path = "materialized_query/stored_json.rs"]
mod stored_json;
use incremental::{Delta, Membership, ReplayState};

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
pub struct MaterializedRefresh {
    pub path: RefreshPath,
    pub view: MaterializedQuery,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RefreshPath {
    Unchanged,
    Incremental {
        /// Relevant change events inspected in the authorized ID interval.
        events: u32,
        /// Distinct authoritative document lookups.
        documents: u32,
    },
    FullRebuild,
    SourceAdvanced,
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
    #[serde(with = "stored_json")]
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
        #[serde(default, skip_serializing_if = "Option::is_none")]
        membership: Option<String>,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Outcome {
    Complete {
        scanned: u32,
        #[serde(with = "stored_json")]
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
            Phase::Built {
                source, outcome, ..
            } => {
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
        self.rebuild_materialization(collection, false).await
    }

    /// Refresh an opted-in count using bounded retained events and durable
    /// before-images. Unsupported definitions or gaps take the full path.
    pub async fn refresh_materialized_query(
        &self,
        collection: &str,
    ) -> Result<MaterializedRefresh> {
        self.refresh_materialization(collection, false).await
    }

    /// Opt in to bounded, backend-aware planning for an aggregate refresh.
    /// Both plans retain the same freshness and exactness checks.
    pub async fn refresh_materialized_query_adaptive(
        &self,
        collection: &str,
    ) -> Result<MaterializedRefresh> {
        self.refresh_materialization(collection, true).await
    }

    async fn refresh_materialization(
        &self,
        collection: &str,
        adaptive: bool,
    ) -> Result<MaterializedRefresh> {
        validate_name(collection)?;
        self.authorize(true, Some(collection))?;
        let (mut stored, version) = self.load_materialized(collection).await?;
        let plan = compile(&stored.query)?;
        let delta = if let Phase::Built {
            source,
            membership,
            outcome: Outcome::Complete { scanned, .. },
        } = &stored.phase
            && incremental::supported(&plan)
            && (adaptive || membership.is_some())
        {
            let source = source.clone();
            let token = membership.clone();
            let sqlite_covered_rows = (adaptive && !self.uses_native_storage()).then_some(*scanned);
            let permit = self
                .db
                .search_permit(SearchWork::Maintenance, PermitWork::DocumentAggregate)?;
            let scope = self.scope.clone();
            let collection_name = collection.to_owned();
            let private = namespace(collection);
            let deadline = RequestDeadline::current();
            let lease = self.lease().await?;
            crate::worker::measure_permit_workers(
                permit.span(),
                lease.memory_reader.call(move |reader| {
                    let _permit = permit;
                    let load_membership = || -> Result<Option<Membership>> {
                        let Some(token) = &token else {
                            return Ok(None);
                        };
                        let row = reader.get(&scope, &private, incremental::RECORD_ID)?;
                        Ok(row
                            .take()
                            .and_then(|record| {
                                serde_json::from_value::<Membership>(record.document.body).ok()
                            })
                            .filter(|membership| {
                                &membership.token == token && membership.source == source
                            }))
                    };
                    let membership = if adaptive {
                        // Stop at planning before decoding membership for a full refresh.
                        None
                    } else {
                        let Some(membership) = load_membership()? else {
                            return Ok(Delta::Rebuild);
                        };
                        Some(membership)
                    };
                    incremental::replay(
                        reader.as_ref(),
                        &scope,
                        &collection_name,
                        &plan,
                        ReplayState {
                            source: &source,
                            sqlite_covered_rows,
                        },
                        || match membership {
                            Some(membership) => Ok(Some(membership)),
                            None => load_membership(),
                        },
                        deadline.as_ref(),
                    )
                }),
            )
            .await?
        } else {
            Delta::Rebuild
        };
        let path = match delta {
            Delta::NoChange => RefreshPath::Unchanged,
            choice @ (Delta::Rebuild | Delta::RebuildWithoutMembership) => {
                return Ok(MaterializedRefresh {
                    path: RefreshPath::FullRebuild,
                    view: self
                        .rebuild_materialization(collection, matches!(choice, Delta::Rebuild))
                        .await?,
                });
            }
            Delta::SourceAdvanced => RefreshPath::SourceAdvanced,
            Delta::Ready {
                membership,
                outcome,
                events,
                documents,
            } => {
                stored.phase = Phase::Built {
                    source: membership.source.clone(),
                    outcome,
                    membership: Some(membership.token.clone()),
                };
                #[cfg(test)]
                tests::before_publish(self.id()).await;
                self.publish_materialized(collection, stored, Some(version), Some(*membership))
                    .await?;
                RefreshPath::Incremental { events, documents }
            }
        };
        Ok(MaterializedRefresh {
            path,
            view: self.inspect_materialized_query(collection).await?,
        })
    }

    async fn rebuild_materialization(
        &self,
        collection: &str,
        track_membership: bool,
    ) -> Result<MaterializedQuery> {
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
        let plan = Arc::new(plan);
        let target = TargetPlan::Query(Arc::clone(&plan));
        let seed_token = token;
        let deadline = RequestDeadline::current();
        let lease = self.lease().await?;
        let (snapshot, membership) = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _permit = permit;
                let snapshot = reader.reactive_snapshot(
                    &scope,
                    &collection_name,
                    &target,
                    deadline.clone(),
                )?;
                let membership = if track_membership
                    && incremental::supported(&plan)
                    && matches!(&snapshot.value.data, ReactiveSnapshotData::Page { page }
                        if page.complete)
                {
                    incremental::seed(
                        reader.as_ref(),
                        &scope,
                        &collection_name,
                        &plan,
                        snapshot.value.cursor.clone(),
                        seed_token,
                        deadline.as_ref(),
                    )?
                } else {
                    None
                };
                Ok((snapshot.take(), membership))
            }),
        )
        .await?;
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
        let membership = membership.filter(|_| matches!(&outcome, Outcome::Complete { .. }));
        claimed.phase = Phase::Built {
            source: snapshot.cursor,
            outcome,
            membership: membership.as_ref().map(|seed| seed.token.clone()),
        };
        self.publish_materialized(collection, claimed, Some(claim_version), membership)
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
        self.publish_materialized(collection, stored, expected_version, None)
            .await
    }

    async fn publish_materialized(
        &self,
        collection: &str,
        stored: Stored,
        expected_version: Option<i64>,
        membership: Option<Membership>,
    ) -> Result<()> {
        let document = Document {
            id: RECORD_ID.to_owned(),
            body: serde_json::to_value(stored)?,
        };
        let collection = namespace(collection);
        let mutation = match expected_version {
            Some(expected_version) => Mutation::CompareAndSwap {
                collection: collection.clone(),
                document,
                expected_version,
            },
            None => Mutation::Insert {
                collection: collection.clone(),
                document,
            },
        };
        let mut mutations = vec![mutation];
        if let Some(membership) = membership {
            mutations.push(Mutation::Upsert {
                collection,
                document: Document {
                    id: incremental::RECORD_ID.to_owned(),
                    body: serde_json::to_value(membership)?,
                },
            });
        }
        self.transact_checked(mutations, None, WritePriority::Bulk, true, None)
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

    static PAUSES: Mutex<Vec<Pause>> = Mutex::new(Vec::new());

    pub(super) async fn before_publish(tenant: &str) {
        let pause = {
            let mut slots = PAUSES.lock().unwrap();
            slots
                .iter()
                .position(|pause| pause.tenant == tenant)
                .map(|index| slots.swap_remove(index))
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

    fn count_query(scan_limit: u32, selection: serde_json::Value) -> DocumentQuery {
        serde_json::from_value(json!({
            "scan_limit":scan_limit, "after_id":"0", "through_id":"z",
            "filters":[{"field":"source","value":"voice"}],
            "select":selection
        }))
        .unwrap()
    }

    fn projection_row(id: &str, source: &str, status: serde_json::Value) -> Mutation {
        Mutation::Upsert {
            collection: "calls".into(),
            document: Document {
                id: id.into(),
                body: json!({"source":source,"status":status}),
            },
        }
    }

    async fn assert_matches_live(writer: &Tenant<'_>, view: MaterializedQuery) {
        let live = writer
            .query_documents("calls".into(), view.query)
            .await
            .unwrap();
        assert!(live.complete);
        let MaterializedQueryState::Current { data, .. } = view.state else {
            panic!("expected a current materialized aggregate");
        };
        assert_eq!(
            serde_json::to_value(data).unwrap(),
            serde_json::to_value(live.data).unwrap(),
        );
    }

    fn sample_rows(count: u32, status: &str, offset: u32) -> Vec<Mutation> {
        (0..count)
            .map(|id| row(&format!("call-{id:03}"), status, id + offset))
            .collect()
    }

    #[tokio::test]
    async fn adaptive_refresh_selects_measured_paths_and_reseeds_after_sparse_writes() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db
                .provision_tenant("adaptive-numeric-view".into())
                .await
                .unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            writer
                .transact(sample_rows(32, "pending", 0))
                .await
                .unwrap();
            writer
                .define_materialized_query("calls", query(64), None)
                .await
                .unwrap();
            let seeded = writer
                .refresh_materialized_query_adaptive("calls")
                .await
                .unwrap();
            assert!(matches!(seeded.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, seeded.view).await;

            writer
                .transact(sample_rows(16, "completed", 1))
                .await
                .unwrap();
            let dense = writer
                .refresh_materialized_query_adaptive("calls")
                .await
                .unwrap();
            if native {
                assert!(matches!(
                    dense.path,
                    RefreshPath::Incremental { documents: 16, .. }
                ));
            } else {
                assert!(matches!(dense.path, RefreshPath::FullRebuild));
            }
            let (stored, _) = writer.load_materialized("calls").await.unwrap();
            assert!(
                matches!(stored.phase, Phase::Built { membership, .. } if membership.is_some() == native)
            );
            assert_matches_live(&writer, dense.view).await;
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let unchanged = writer
                .refresh_materialized_query_adaptive("calls")
                .await
                .unwrap();
            assert!(matches!(unchanged.path, RefreshPath::Unchanged));
            assert_matches_live(&writer, unchanged.view).await;

            writer.transact(sample_rows(1, "failed", 2)).await.unwrap();
            let sparse = writer
                .refresh_materialized_query_adaptive("calls")
                .await
                .unwrap();
            if native {
                assert!(matches!(
                    sparse.path,
                    RefreshPath::Incremental { documents: 1, .. }
                ));
            } else {
                assert!(matches!(sparse.path, RefreshPath::FullRebuild));
            }
            assert_matches_live(&writer, sparse.view).await;

            writer.transact(sample_rows(1, "failed", 3)).await.unwrap();
            let sparse = writer
                .refresh_materialized_query_adaptive("calls")
                .await
                .unwrap();
            assert!(matches!(
                sparse.path,
                RefreshPath::Incremental { documents: 1, .. }
            ));
            assert_matches_live(&writer, sparse.view).await;

            writer
                .transact(sample_rows(16, "completed", 4))
                .await
                .unwrap();
            let legacy = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(
                legacy.path,
                RefreshPath::Incremental { documents: 16, .. }
            ));
            assert_matches_live(&writer, legacy.view).await;
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn count_group_membership_handles_moves_deduplication_reopen_and_purge() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("view-deltas".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            writer
                .transact(vec![
                    projection_row("a", "voice", json!(1)),
                    projection_row("b", "voice", json!(1.0)),
                    projection_row("c", "other", json!("waiting")),
                    projection_row("d", "voice", json!("forward")),
                ])
                .await
                .unwrap();
            writer
                .define_materialized_query(
                    "calls",
                    count_query(
                        32,
                        json!({"kind":"grouped_aggregate","group_by":["status"],"group_limit":4}),
                    ),
                    None,
                )
                .await
                .unwrap();
            let initial = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(initial.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, initial.view).await;
            let before = writer.event_head().await.unwrap();
            let changed = vec![
                Mutation::Delete {
                    collection: "calls".into(),
                    id: "a".into(),
                },
                projection_row("c", "voice", json!(null)),
                projection_row("d", "other", json!(false)),
                projection_row("e", "voice", json!("forward")),
            ];
            let first = writer
                .transact_idempotent("same-work".into(), changed.clone())
                .await
                .unwrap();
            let repeated = writer
                .transact_idempotent("same-work".into(), changed)
                .await
                .unwrap();
            assert!(first.committed && repeated.committed);
            writer
                .transact(vec![projection_row("e", "voice", json!("complete"))])
                .await
                .unwrap();
            let changed_head = writer.event_head().await.unwrap();
            assert_ne!(before, changed_head);
            let updated = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(
                updated.path,
                RefreshPath::Incremental {
                    events: 5,
                    documents: 4
                }
            ));
            assert_matches_live(&writer, updated.view).await;
            assert_eq!(writer.event_head().await.unwrap(), changed_head);
            let no_change = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(no_change.path, RefreshPath::Unchanged));
            let version = no_change.view.version;
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let reopened = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(reopened.path, RefreshPath::Unchanged));
            assert_eq!(reopened.view.version, version);
            assert_matches_live(&writer, reopened.view).await;
            writer
                .transact(vec![projection_row("b", "voice", json!(true))])
                .await
                .unwrap();
            let replayed = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(
                replayed.path,
                RefreshPath::Incremental {
                    events: 1,
                    documents: 1
                }
            ));
            assert_matches_live(&writer, replayed.view).await;
            writer
                .transact(vec![
                    projection_row("f", "voice", json!("exceeds")),
                    projection_row("g", "voice", json!("group limit")),
                ])
                .await
                .unwrap();
            let incomplete = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(incomplete.path, RefreshPath::FullRebuild));
            assert!(matches!(
                incomplete.view.state,
                MaterializedQueryState::Incomplete {
                    reason: IncompleteReason::QueryBudget,
                    ..
                }
            ));
            db.purge_tenant("view-deltas".into()).await.unwrap();
            assert!(writer.refresh_materialized_query("calls").await.is_err());
            let (_, new_key) = db.provision_tenant("view-deltas".into()).await.unwrap();
            let replacement = db.authenticate(&new_key).await.unwrap();
            assert!(matches!(
                replacement.inspect_materialized_query("calls").await,
                Err(Error::NotFound)
            ));
            assert!(
                replacement
                    .lease()
                    .await
                    .unwrap()
                    .reader()
                    .call({
                        let scope = replacement.scope.clone();
                        move |reader| {
                            reader.get(&scope, &namespace("calls"), incremental::RECORD_ID)
                        }
                    })
                    .await
                    .unwrap()
                    .value
                    .is_none()
            );
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn exact_integer_materialization_preserves_numeric_and_fallback_semantics() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let options = options(root.path(), native);
            let db = Database::open(options.clone()).await.unwrap();
            let (_, key) = db.provision_tenant("numeric-view".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let value = |id: &str, status: &str, duration: serde_json::Value| Mutation::Upsert {
                collection: "calls".into(),
                document: Document {
                    id: id.into(),
                    body: json!({"source":"voice","status":status,"duration_ms":duration}),
                },
            };
            writer
                .transact(vec![
                    row("a", "completed", 7),
                    value("b", "completed", json!(-2)),
                    value("c", "failed", json!(null)),
                    projection_row("d", "voice", json!("failed")),
                ])
                .await
                .unwrap();
            writer
                .define_materialized_query("calls", query(32), None)
                .await
                .unwrap();
            let seeded = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(seeded.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, seeded.view).await;
            db.close().await.unwrap();

            let db = Database::open(options).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let batch = vec![
                Mutation::Delete {
                    collection: "calls".into(),
                    id: "a".into(),
                },
                value("b", "failed", json!(-6)),
                value("c", "failed", json!(4)),
                value("e", "failed", json!("missing numeric")),
            ];
            for _ in 0..2 {
                writer
                    .transact_idempotent("numeric-update".into(), batch.clone())
                    .await
                    .unwrap();
            }
            let refreshed = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(
                refreshed.path,
                RefreshPath::Incremental {
                    events: 4,
                    documents: 4
                }
            ));
            let MaterializedQueryState::Current {
                data:
                    DocumentQueryData::GroupedAggregate {
                        groups: Some(groups),
                        ..
                    },
                ..
            } = &refreshed.view.state
            else {
                panic!("expected a complete numeric materialization");
            };
            assert_eq!(groups.len(), 1);
            assert_eq!(groups[0].values.count, 4);
            assert_eq!(groups[0].values.numeric_count, 2);
            assert_eq!(groups[0].values.sum, Some(-2.0));
            assert_eq!(groups[0].values.min, Some((-6).into()));
            assert_eq!(groups[0].values.max, Some(4.into()));
            assert_eq!(groups[0].values.avg, Some(-1.0));
            assert_matches_live(&writer, refreshed.view).await;
            writer
                .transact(vec![value("c", "failed", json!(4.5))])
                .await
                .unwrap();
            let fallback = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(fallback.path, RefreshPath::FullRebuild));
            let version = fallback.view.version;
            assert_matches_live(&writer, fallback.view).await;

            writer
                .define_materialized_query(
                    "calls",
                    count_query(32, json!({"kind":"full_aggregate","field":"duration_ms"})),
                    Some(version),
                )
                .await
                .unwrap();
            writer
                .transact(vec![
                    value("a", "active", json!(1_u64 << 53)),
                    value("b", "active", json!(0)),
                    value("c", "active", json!(-1)),
                ])
                .await
                .unwrap();
            let reseeded = writer.refresh_materialized_query("calls").await.unwrap();
            assert_matches_live(&writer, reseeded.view).await;
            writer
                .transact(vec![value("b", "active", json!(1))])
                .await
                .unwrap();
            // The final mathematical sum is exact, but the live addition at
            // ID b rounds 2^53 + 1. The incremental path must fall back.
            let rounded = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(rounded.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, rounded.view).await;
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn incremental_publication_is_fenced_by_competing_rebuild_and_replay_budget() {
        for native in engines() {
            let root = tempfile::tempdir().unwrap();
            let db = Database::open(options(root.path(), native)).await.unwrap();
            let (_, key) = db.provision_tenant("view-delta-race".into()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            writer
                .define_materialized_query(
                    "calls",
                    count_query(32, json!({"kind":"full_aggregate"})),
                    None,
                )
                .await
                .unwrap();
            writer.refresh_materialized_query("calls").await.unwrap();
            writer
                .transact(vec![row("a", "completed", 7)])
                .await
                .unwrap();
            let (entered, at_publish) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            PAUSES.lock().unwrap().push(Pause {
                tenant: writer.id().into(),
                entered,
                release,
            });
            let (incremental, ()) =
                tokio::join!(writer.refresh_materialized_query("calls"), async {
                    tokio::time::timeout(Duration::from_secs(10), at_publish)
                        .await
                        .unwrap()
                        .unwrap();
                    writer.rebuild_materialized_query("calls").await.unwrap();
                    resume.send(()).unwrap();
                });
            assert!(matches!(incremental, Err(Error::VersionConflict)));
            let seeded = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(seeded.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, seeded.view).await;
            for round in 0..3 {
                let batch = (0..24)
                    .map(|n| row(&format!("z-{n}"), "ignored", round))
                    .collect();
                writer.transact(batch).await.unwrap();
            }
            let fallback = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(fallback.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, fallback.view).await;
            // A second source commit immediately before CAS must leave the
            // installed result unservable until a new refresh catches up.
            writer
                .transact(vec![row("b", "completed", 7)])
                .await
                .unwrap();
            let (entered, at_publish) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            PAUSES.lock().unwrap().push(Pause {
                tenant: writer.id().into(),
                entered,
                release,
            });
            let (advanced, ()) = tokio::join!(writer.refresh_materialized_query("calls"), async {
                tokio::time::timeout(Duration::from_secs(10), at_publish)
                    .await
                    .unwrap()
                    .unwrap();
                writer
                    .transact(vec![row("c", "completed", 7)])
                    .await
                    .unwrap();
                resume.send(()).unwrap();
            });
            assert!(matches!(
                advanced.unwrap().view.state,
                MaterializedQueryState::Stale {
                    reason: StaleReason::SourceChanged
                }
            ));
            assert_matches_live(
                &writer,
                writer
                    .refresh_materialized_query("calls")
                    .await
                    .unwrap()
                    .view,
            )
            .await;
            let expired = writer.event_head().await.unwrap();
            for round in 0..129 {
                let batch = (0..32)
                    .map(|n| row(&format!("z-{n}"), "ignored", round))
                    .collect();
                writer.transact(batch).await.unwrap();
            }
            assert!(matches!(
                writer
                    .read_events(Some(expired), crate::EventFilter::default(), 64)
                    .await,
                Err(Error::ResyncRequired)
            ));
            let fallback = writer.refresh_materialized_query("calls").await.unwrap();
            assert!(matches!(fallback.path, RefreshPath::FullRebuild));
            assert_matches_live(&writer, fallback.view).await;
            db.close().await.unwrap();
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
            PAUSES.lock().unwrap().push(Pause {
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
