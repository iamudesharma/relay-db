use super::*;
use crate::graph_query::GraphControl;
use crate::retrieval::{SearchRequest, SearchResult};

struct Cancel(Arc<AtomicBool>);
impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release)
    }
}

impl Tenant<'_> {
    /// Run one authorized search request against one pinned shard snapshot.
    pub async fn search(&self, collection: String, request: SearchRequest) -> Result<SearchResult> {
        self.authorize(request.maintenance(), Some(&collection))?;
        validate_name(&collection)?;
        if let SearchRequest::IndexTurn {
            fence,
            embedding_id,
            valid_from,
            idempotency_key,
        } = request
        {
            // A transcript projection may only be read with the same voice collection grant.
            if collection != "voice" {
                return Err(Error::Forbidden);
            }
            return self
                .index_finalized_turn(fence, embedding_id, valid_from, idempotency_key)
                .await;
        }
        let ms = request.timeout()?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(ms);
        let bytes = encoded_size(&request)?;
        if bytes > 128 << 10 {
            return Err(Error::Invalid("retrieval request exceeds 128 KiB"));
        }
        let req_charge = self.reserve_native_request(bytes * 4 + 2048)?;
        let index_work = request.maintenance();
        let label = match &request {
            SearchRequest::Status => PermitWork::SearchStatus,
            SearchRequest::GetVector { .. } => PermitWork::SearchGetVector,
            SearchRequest::Rebuild { .. } => PermitWork::SearchRebuild,
            SearchRequest::Verify => PermitWork::SearchVerify,
            SearchRequest::Release => PermitWork::SearchRelease,
            SearchRequest::Query { query } => match (&query.text, &query.vector) {
                (Some(_), Some(_)) => PermitWork::SearchHybrid,
                (Some(_), None) => PermitWork::SearchLexical,
                (None, Some(_)) if matches!(query.mode, crate::retrieval::SearchMode::Hnsw) => {
                    PermitWork::SearchHnsw
                }
                (None, Some(_)) => PermitWork::SearchVector,
                (None, None) => PermitWork::SearchQuery,
            },
            SearchRequest::IndexTurn { .. } => unreachable!("voice indexing returned above"),
        };
        let permit = self.db.search_permit(
            if index_work {
                SearchWork::Maintenance
            } else {
                SearchWork::Retrieval
            },
            label,
        )?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel = Cancel(cancelled.clone());
        let control = GraphControl {
            cancelled,
            authorized: self.live.clone(),
            expires_at: self.grant.expires_at,
            deadline: deadline.into_std(),
        };
        let registry = self.db.retrieval.clone();
        let scope = self.scope.clone();
        let work = async {
            let fence = match &request {
                SearchRequest::Query { query } => query.voice_fence.clone(),
                _ => None,
            };
            let mut voice = match fence {
                Some(f) => Some(self.voice_cancellation(f).await?),
                None => None,
            };
            let lease = self.lease().await?;
            let job = crate::worker::spawn_timed_reader(permit.span(), async move {
                let worker = if index_work {
                    &lease.index_reader
                } else {
                    &lease.memory_reader
                };
                worker
                    .call(move |reader| {
                        let _permit = permit;
                        let _charge = req_charge;
                        reader.retrieval(&scope, &collection, &registry, &request, &control)
                    })
                    .await
            });
            let work = async { job.await.map_err(|_| Error::WorkerStopped)? };
            let reply = if let Some(signal) = &mut voice {
                let r = signal.run(work).await.ok_or(Error::StaleFence)??;
                if signal.is_cancelled() {
                    return Err(Error::StaleFence);
                }
                r
            } else {
                work.await?
            };
            self.check_live()?;
            Ok(reply.take())
        };
        tokio::time::timeout_at(deadline, work)
            .await
            .map_err(|_| Error::Overloaded)?
    }
}
