//! Snapshot and registration semantics for one experimental document watch.
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{
    Error, EventFilter, PermitWork, Result, StreamCursor, VersionedDocument,
    document_query::{DocumentPlan, DocumentQuery, DocumentQueryResult, DocumentSelection},
    request_deadline::RequestDeadline,
    storage::ReadReply,
};

use super::{SearchWork, Tenant, validate_name};

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReactiveQuery {
    pub collection: String,
    pub target: ReactiveTarget,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "by", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReactiveTarget {
    Key { id: String },
    Query { query: Box<DocumentQuery> },
    Predicate { query: Box<DocumentQuery> },
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ReactiveSnapshot {
    /// This position and the returned documents come from the same shard snapshot.
    pub cursor: StreamCursor,
    #[serde(flatten)]
    pub data: ReactiveSnapshotData,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ReactiveSnapshotData {
    Record {
        record: Option<VersionedDocument>,
    },
    Page {
        page: Box<DocumentQueryResult>,
    },
    #[serde(skip)]
    Members {
        versions: Option<Vec<Option<i64>>>,
    },
}

pub(crate) enum TargetPlan {
    Key(String),
    Query(Arc<DocumentPlan>),
    Members {
        predicate: ReactivePredicate,
        cursor: StreamCursor,
        ids: Vec<String>,
    },
}

/// A validated predicate with an explicit bound on tracked query members.
#[derive(Clone)]
pub struct ReactivePredicate {
    plan: Arc<DocumentPlan>,
    limit: u32,
}

impl ReactivePredicate {
    pub fn limit(&self) -> usize {
        self.limit as usize
    }

    pub fn covers(&self, id: &str) -> bool {
        id > self.plan.after() && self.plan.through().is_none_or(|end| id <= end)
    }

    pub(crate) fn read_members(
        &self,
        ids: &[String],
        deadline: Option<&RequestDeadline>,
        mut get: impl FnMut(&str) -> Result<ReadReply<Option<VersionedDocument>>>,
    ) -> Result<Vec<Option<i64>>> {
        let mut versions = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(deadline) = deadline {
                deadline.check()?;
            }
            // Keep at most one decoded record and its reservation alive.
            let row = get(id)?;
            versions.push(
                row.value
                    .as_ref()
                    .filter(|record| self.plan.matches(&record.document.body))
                    .map(|record| record.version),
            );
        }
        Ok(versions)
    }
}

/// Validated subscription scope and identity.
pub struct ReactivePlan {
    filter: EventFilter,
    fingerprint: String,
    target: TargetPlan,
    predicate: Option<ReactivePredicate>,
}

impl ReactiveQuery {
    pub fn prepare(self) -> Result<ReactivePlan> {
        validate_name(&self.collection)?;
        let bytes = serde_json::to_vec(&self)?;
        if bytes.len() > 16 * 1024 {
            return Err(Error::Invalid("reactive query exceeds 16 KiB"));
        }
        let mut hash = Sha256::new();
        hash.update(b"relaydb:reactive-documents:v1\0");
        hash.update(bytes);
        let fingerprint = hex::encode(hash.finalize());
        let mut filter = EventFilter {
            collection: Some(self.collection),
            ..Default::default()
        };
        let wants_predicate = matches!(&self.target, ReactiveTarget::Predicate { .. });
        let (target, predicate) = match self.target {
            ReactiveTarget::Key { id } => {
                validate_name(&id)?;
                filter.record_id = Some(id.clone());
                (TargetPlan::Key(id), None)
            }
            ReactiveTarget::Query { query } | ReactiveTarget::Predicate { query } => {
                let limit = match query.select {
                    DocumentSelection::Records { limit }
                    | DocumentSelection::IndexedRecords { limit } => limit,
                    _ => return Err(Error::Invalid("reactive queries must select records")),
                };
                let plan = Arc::new(DocumentPlan::compile(*query)?);
                let predicate = wants_predicate.then(|| ReactivePredicate {
                    plan: Arc::clone(&plan),
                    limit,
                });
                (TargetPlan::Query(plan), predicate)
            }
        };
        Ok(ReactivePlan {
            filter,
            fingerprint,
            target,
            predicate,
        })
    }
}

impl ReactivePlan {
    pub fn filter(&self) -> &EventFilter {
        &self.filter
    }

    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    pub fn predicate(&self) -> Option<ReactivePredicate> {
        self.predicate.clone()
    }
}

impl Tenant<'_> {
    /// Revalidate the live read grant before using a shared document projection.
    pub fn authorize_reactive_collection(&self, collection: &str) -> Result<()> {
        self.authorize(false, Some(collection))
    }

    /// Register an authorized snapshot strictly before any follow-on replay.
    pub async fn reactive_snapshot(&self, plan: ReactivePlan) -> Result<ReactiveSnapshot> {
        let collection = plan.filter.collection.expect("validated collection scope");
        self.reactive_read(collection, plan.target).await
    }

    /// Check changed IDs only when their records can be read at the replay head.
    pub async fn reactive_versions(
        &self,
        collection: String,
        predicate: ReactivePredicate,
        cursor: StreamCursor,
        ids: Vec<String>,
    ) -> Result<Option<Vec<Option<i64>>>> {
        validate_name(&collection)?;
        if ids.len() > 32 || ids.iter().any(|id| !predicate.covers(id)) {
            return Err(Error::Invalid("invalid reactive membership batch"));
        }
        for id in &ids {
            validate_name(id)?;
        }
        let snapshot = self
            .reactive_read(
                collection,
                TargetPlan::Members {
                    predicate,
                    cursor,
                    ids,
                },
            )
            .await?;
        match snapshot.data {
            ReactiveSnapshotData::Members { versions } => Ok(versions),
            _ => unreachable!("membership target returns checked versions"),
        }
    }

    async fn reactive_read(
        &self,
        collection: String,
        target: TargetPlan,
    ) -> Result<ReactiveSnapshot> {
        self.authorize(false, Some(&collection))?;
        let work = if matches!(&target, TargetPlan::Members { .. }) {
            PermitWork::ReactivePredicateCheck
        } else {
            PermitWork::DocumentRecords
        };
        let permit = self.db.search_permit(SearchWork::Memory, work)?;
        let scope = self.scope.clone();
        let deadline = RequestDeadline::current();
        let lease = self.lease().await?;
        let reply = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _permit = permit;
                reader.reactive_snapshot(&scope, &collection, &target, deadline)
            }),
        )
        .await?;
        self.check_live()?;
        Ok(reply.take())
    }
}

#[cfg(test)]
pub(crate) use tests::snapshot_checkpoint;

#[cfg(test)]
mod tests {
    use std::{sync::Mutex, sync::mpsc, time::Duration};

    use crate::{Database, Document, Mutation, Options, storage::Scope};
    use serde_json::json;
    use tokio::sync::oneshot;

    use super::*;

    struct Pause {
        tenant: String,
        entered: oneshot::Sender<()>,
        release: mpsc::Receiver<()>,
    }

    static PAUSE: Mutex<Option<Pause>> = Mutex::new(None);

    pub(crate) fn snapshot_checkpoint(scope: &Scope) {
        let pause = {
            let mut slot = PAUSE.lock().unwrap();
            if slot
                .as_ref()
                .is_some_and(|pause| pause.tenant == scope.tenant)
            {
                slot.take()
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.entered.send(()).unwrap();
            pause.release.recv_timeout(Duration::from_secs(8)).unwrap();
        }
    }

    #[tokio::test]
    async fn a_write_between_cursor_and_page_is_replayed_after_consistent_snapshot() {
        for (backend, native) in [
            #[cfg(feature = "sqlite-backend")]
            ("sqlite", false),
            #[cfg(feature = "native-storage")]
            ("native", true),
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut options = Options::new(root.path());
            options.initial_shards = 1;
            options.native_storage = native;
            #[cfg(feature = "native-shared-wal")]
            if native {
                options.native_durability = crate::NativeDurability::Global;
            }
            let db = Database::open(options).await.unwrap();
            let tenant = format!("atomic-reactive-{backend}");
            let (_, key) = db.provision_tenant(tenant.clone()).await.unwrap();
            let writer = db.authenticate(&key).await.unwrap();
            let starting = writer.event_head().await.unwrap();
            let plan: ReactiveQuery = serde_json::from_value(json!({
                "collection": "items",
                "target": {"by":"predicate", "query":{
                    "scan_limit":32, "filters":[{"field":"open", "value":true}],
                    "select":{"kind":"indexed_records", "limit":4}
                }}
            }))
            .unwrap();
            let plan = plan.prepare().unwrap();
            let filter = plan.filter().clone();
            let predicate = plan.predicate().unwrap();
            let (entered, ready) = oneshot::channel();
            let (release, hold) = mpsc::channel();
            *PAUSE.lock().unwrap() = Some(Pause {
                tenant,
                entered,
                release: hold,
            });
            let snapshot = writer.reactive_snapshot(plan);
            let mutate = async {
                tokio::time::timeout(Duration::from_secs(5), ready)
                    .await
                    .unwrap()
                    .unwrap();
                writer
                    .transact(vec![Mutation::Insert {
                        collection: "items".into(),
                        document: Document {
                            id: "between".into(),
                            body: json!({"open":true}),
                        },
                    }])
                    .await
                    .unwrap();
                release.send(()).unwrap();
            };
            let (snapshot, ()) = tokio::join!(snapshot, mutate);
            let snapshot = snapshot.unwrap();
            assert_eq!(snapshot.cursor, starting);
            let ReactiveSnapshotData::Page { page } = snapshot.data else {
                panic!("expected query page")
            };
            assert!(matches!(
                page.data,
                crate::document_query::DocumentQueryData::Records { records } if records.is_empty()
            ));
            let page = writer
                .read_events(Some(snapshot.cursor), filter, 32)
                .await
                .unwrap();
            assert_eq!(page.events.len(), 1);
            assert_eq!(page.events[0].record_id, "between");
            assert!(
                writer
                    .reactive_versions(
                        "items".into(),
                        predicate.clone(),
                        starting,
                        vec!["between".into()],
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(matches!(writer.reactive_versions(
                "items".into(), predicate, page.cursor, vec!["between".into(), "missing".into()],
            ).await.unwrap().as_deref(), Some([Some(version), None]) if *version > 0));
            db.close().await.unwrap();
        }
    }
}
