use super::*;
use crate::graph_query::{GraphControl, GraphOperation, GraphQuery, GraphResult};

struct CancelGraph(Arc<AtomicBool>);
impl Drop for CancelGraph {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl Tenant<'_> {
    /// Execute a typed plan on one scoped, read-only graph snapshot. Dropping the
    /// caller signals queued and running graph work to release its search slot.
    pub async fn graph_query(&self, collection: String, query: GraphQuery) -> Result<GraphResult> {
        self.graph_query_detailed(collection, query)
            .await
            .map_err(|error| match error {
                Error::GraphOverload(_) => Error::Overloaded,
                other => other,
            })
    }

    /// Same authenticated operation with a precise reason for resource rejections.
    pub async fn graph_query_detailed(
        &self,
        collection: String,
        query: GraphQuery,
    ) -> Result<GraphResult> {
        use crate::GraphOverloadReason;
        let began = tokio::time::Instant::now();
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        query.validate()?;
        let bytes = encoded_size(&query)?;
        if bytes > 128 << 10 {
            return Err(Error::Invalid("graph request exceeds 128 KiB"));
        }
        let timeout = Duration::from_millis(query.limits.timeout_ms);
        let deadline = began + timeout;
        let result = tokio::time::timeout_at(deadline, async {
            let fence = match &query.operation {
                GraphOperation::ProductContext {
                    voice_fence: Some(fence),
                    ..
                } => Some(fence.clone()),
                _ => None,
            };
            let mut voice = match fence {
                Some(f) => Some(self.voice_cancellation(f).await?),
                None => None,
            };
            let work = self.execute_graph(collection, query, bytes, deadline.into_std());
            let result = if let Some(signal) = &mut voice {
                let result = signal.run(work).await.ok_or(Error::StaleFence)??;
                if signal.is_cancelled() {
                    return Err(Error::StaleFence);
                }
                result
            } else {
                work.await?
            };
            Ok(result)
        })
        .await
        .map_err(|_| Error::GraphOverload(GraphOverloadReason::Deadline))?;
        self.check_live()?;
        result
    }

    async fn execute_graph(
        &self,
        collection: String,
        query: GraphQuery,
        bytes: usize,
        deadline: std::time::Instant,
    ) -> Result<GraphResult> {
        use crate::GraphOverloadReason as Reason;
        let charge = self
            .reserve_native_request(bytes.saturating_mul(4).saturating_add(2048))
            .map_err(|e| Reason::RequestReservation.classify(e))?;
        let label = match &query.operation {
            GraphOperation::GetNode { .. } => PermitWork::GraphGetNode,
            GraphOperation::GetEdge { .. } => PermitWork::GraphGetEdge,
            GraphOperation::NodeHistory { .. } => PermitWork::GraphNodeHistory,
            GraphOperation::EdgeHistory { .. } => PermitWork::GraphEdgeHistory,
            GraphOperation::Resolve { .. } => PermitWork::GraphResolve,
            GraphOperation::ResolveEvidence { .. } => PermitWork::GraphResolveEvidence,
            GraphOperation::IdentityAudit { .. } => PermitWork::GraphIdentityAudit,
            GraphOperation::FindNodes { .. } => PermitWork::GraphFindNodes,
            GraphOperation::DetectDuplicates { .. } => PermitWork::GraphDetectDuplicates,
            GraphOperation::Neighbors { .. } => PermitWork::GraphNeighbors,
            GraphOperation::Traverse { .. } => PermitWork::GraphTraverse,
            GraphOperation::MatchPattern { .. } => PermitWork::GraphMatchPattern,
            GraphOperation::ShortestPath { .. } => PermitWork::GraphShortestPath,
            GraphOperation::CurrentPreferences { .. } => PermitWork::GraphCurrentPreferences,
            GraphOperation::RankEntities { .. } => PermitWork::GraphRankEntities,
            GraphOperation::RankEdges { .. } => PermitWork::GraphRankEdges,
            GraphOperation::VectorExpand { .. } => PermitWork::GraphVectorExpand,
            GraphOperation::ProductContext { .. } => PermitWork::GraphProductContext,
        };
        let permit = self
            .db
            .search_permit(SearchWork::Graph, label)
            .map_err(|error| Reason::SearchSlots.classify(error))?;
        let scope = self.scope.clone();
        let lease = self
            .lease()
            .await
            .map_err(|e| Reason::ShardLoad.classify(e))?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let guard = CancelGraph(cancelled.clone());
        let control = GraphControl {
            cancelled,
            authorized: self.live.clone(),
            expires_at: self.grant.expires_at,
            deadline,
        };
        // Keep the read lease through worker completion, including when the caller
        // times out. The worker checks the drop signal before and during execution.
        let worker = crate::worker::spawn_timed_reader(permit.span(), async move {
            lease
                .memory_reader
                .call(move |reader| {
                    let _permit = permit;
                    let _charge = charge;
                    control.check()?;
                    reader.graph_query(&scope, &collection, &query, &control)
                })
                .await
                .map_err(|e| Reason::ReaderQueue.classify(e))
        });
        let output = worker.await.map_err(|_| Error::WorkerStopped)??;
        drop(guard);
        Ok(output.take())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retrieval::SearchRequest;

    #[tokio::test]
    async fn spawned_graph_and_retrieval_readers_keep_request_and_permit_timing() {
        let backends = [false, true]
            .into_iter()
            .filter(|native| *native || cfg!(feature = "sqlite-backend"));
        for native in backends {
            let temp = tempfile::tempdir().unwrap();
            let mut options = Options::new(temp.path());
            options.native_storage = native;
            let db = Database::open(options).await.unwrap();
            let (_, key) = db.provision_tenant("test".into()).await.unwrap();
            let tenant = db.authenticate(&key).await.unwrap();
            let definition = serde_json::from_value(serde_json::json!({
                "model": "test", "model_version": "v1", "dimensions": 384, "max_records": 16
            }))
            .unwrap();
            tenant
                .model_transact(
                    "kb".into(),
                    vec![crate::ModelMutation::DefineSearchIndex(definition)],
                    None,
                )
                .await
                .unwrap();

            for graph in [true, false] {
                let timing = crate::RequestReadTiming::default();
                let permit = crate::PermitTiming::now();
                let work = async {
                    if graph {
                        let query = serde_json::from_value(serde_json::json!({
                            "valid_at": 0, "operation": {"op": "get_node", "id": "a"}
                        }))
                        .unwrap();
                        tenant.graph_query_detailed("kb".into(), query).await?;
                    } else {
                        tenant.search("kb".into(), SearchRequest::Status).await?;
                    }
                    Ok::<_, Error>(())
                };
                permit.measure(timing.measure(work)).await.unwrap();
                assert_eq!(timing.reads(), 1);
                assert!(timing.service_time() > Duration::ZERO);

                let trace = serde_json::to_value(permit.snapshot()).unwrap();
                assert_eq!(trace["lost"], false);
                assert_eq!(trace["in_flight"], 0);
                let events = trace["events"].as_array().unwrap();
                assert_eq!(events.len(), 2);
                assert_eq!(events[0][3], 1);
                assert_eq!(events[1][3], 3);
                assert_eq!(events[0][7], events[1][7]);
                let mut previous = events[0][0].as_u64().unwrap();
                let stages = trace["stages"].as_array().unwrap();
                assert_eq!(stages.len(), 5);
                for (index, span) in stages.iter().enumerate() {
                    assert_eq!(span[1], events[0][1]);
                    assert_eq!(span[2], events[0][7]);
                    assert_eq!(span[3], index);
                    let timestamp = span[0].as_u64().unwrap();
                    assert!(previous <= timestamp);
                    previous = timestamp;
                }
            }
            db.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn shared_foreground_graph_and_retrieval_refusals_are_counted_separately() {
        let temp = tempfile::tempdir().unwrap();
        let db = Database::open(Options::new(temp.path())).await.unwrap();
        let (_, key) = db.provision_tenant("test".into()).await.unwrap();
        let tenant = db.authenticate(&key).await.unwrap();
        let foreground = db
            .memory_searches
            .clone()
            .try_acquire_many_owned(2)
            .unwrap();
        let index = db.index_builds.clone().try_acquire_owned().unwrap();
        let query = serde_json::from_value(serde_json::json!({
            "valid_at": 0, "operation": {"op": "get_node", "id": "a"}
        }))
        .unwrap();
        assert!(matches!(
            tenant.graph_query_detailed("kb".into(), query).await,
            Err(Error::GraphOverload(
                crate::GraphOverloadReason::SearchSlots
            ))
        ));
        assert!(matches!(
            tenant.search("kb".into(), SearchRequest::Status).await,
            Err(Error::Overloaded)
        ));
        assert!(matches!(
            tenant.search("kb".into(), SearchRequest::Verify).await,
            Err(Error::Overloaded)
        ));
        let counts = db.search_admission_metrics();
        assert_eq!(
            (
                counts.graph_refused,
                counts.retrieval_refused,
                counts.maintenance_refused,
                counts.memory_refused
            ),
            (1, 1, 1, 0)
        );
        drop(index);
        drop(foreground);
        db.close().await.unwrap();
    }
}
