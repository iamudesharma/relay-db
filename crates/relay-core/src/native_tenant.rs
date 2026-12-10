use super::*;
use crate::native_adapter::indexes::{IndexDefinition, IndexPredicate, Scan};

/// An authorized, pinned snapshot. Drop the scan to release the shard lease and read slot.
pub struct IndexScan<'a, 'db> {
    tenant: &'a Tenant<'db>,
    lease: Lease,
    scan: Option<Scan>,
    _slot: TrackedPermit<tokio::sync::OwnedSemaphorePermit>,
}

impl IndexScan<'_, '_> {
    pub async fn next_page(&mut self, limit: u32) -> Result<Vec<VersionedDocument>> {
        self.tenant.check_live()?;
        validate_limit(limit)?;
        let Some(mut scan) = self.scan.clone() else {
            return Ok(vec![]);
        };
        let (rows, next) = self
            .lease
            .reader()
            .call(move |reader| {
                let (rows, after) = scan.page(limit as usize, reader.native()?.engine())?;
                Ok((
                    rows,
                    after.map(|key| {
                        scan.start = key;
                        scan
                    }),
                ))
            })
            .await?;
        self.tenant.check_live()?;
        self.scan = next;
        Ok(rows.take())
    }
}

impl<'db> Tenant<'db> {
    async fn model_read<T: Send + 'static>(
        &self,
        collection: &str,
        request_bytes: usize,
        label: PermitWork,
        work: impl FnOnce(
            &dyn crate::storage::ShardReader,
            &Scope,
        ) -> Result<crate::storage::ReadReply<T>>
        + Send
        + 'static,
    ) -> Result<T> {
        self.authorize(false, Some(collection))?;
        validate_name(collection)?;
        let charge = self.reserve_native_request(request_bytes.saturating_add(1024))?;
        let permit = self
            .db
            .foreground_permit_trace
            .try_acquire_owned(&self.db.memory_searches, label)
            .map_err(|_| Error::Overloaded)?;
        let scope = self.scope.clone();
        let lease = self.lease().await?;
        let output = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _charge = charge;
                let _permit = permit;
                work(reader.as_ref(), &scope)
            }),
        )
        .await?;
        self.check_live()?;
        Ok(output.take())
    }

    /// Create a sparse typed index, or rebuild its current definition into an alternate generation.
    pub async fn define_index(
        &self,
        collection: String,
        definition: IndexDefinition,
        rebuild: bool,
    ) -> Result<()> {
        self.authorize(true, Some(&collection))?;
        validate_name(&collection)?;
        definition.validate()?;
        let definition_bytes = definition.fields.iter().fold(
            definition
                .fields
                .capacity()
                .saturating_mul(size_of::<crate::IndexField>()),
            |n, f| n.saturating_add(f.field.capacity()),
        );
        let _definition = self.reserve_native_request(
            collection
                .capacity()
                .saturating_add(definition.name.capacity())
                .saturating_add(definition_bytes)
                .saturating_mul(2),
        )?;
        let shard = self.lease().await?;
        loop {
            self.check_live()?;
            let bytes = shard
                .write_bytes
                .clone()
                .try_acquire_many_owned(64 * 1024)
                .map_err(|_| shard.writer.reject_byte_budget())?;
            let bulk = shard
                .bulk_bytes
                .clone()
                .try_acquire_many_owned(64 * 1024)
                .map_err(|_| shard.writer.reject_byte_budget())?;
            let (scope, collection, definition) =
                (self.scope.clone(), collection.clone(), definition.clone());
            let disk_headroom = self.db.disk_headroom.clone();
            if shard
                .writer
                .call(
                    scope.tenant.clone(),
                    WritePriority::Bulk,
                    bytes,
                    Some(bulk),
                    move |w| {
                        let _space = disk_headroom
                            .as_ref()
                            .map(|budget| budget.reserve(4 << 20))
                            .transpose()?;
                        w.native()?
                            .index_build_step(&scope, &collection, &definition, rebuild)
                    },
                )
                .await?
            {
                return Ok(());
            }
        }
    }

    pub async fn verify_index(&self, collection: String, name: String) -> Result<usize> {
        validate_name(&name)?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(name.capacity()),
            PermitWork::NativeIndexVerify,
            move |shard, scope| {
                shard
                    .native()?
                    .verify_index(scope, &target, &name)
                    .map(crate::storage::ReadReply::unmetered)
            },
        )
        .await
    }

    pub async fn scan_index<'a>(
        &'a self,
        collection: String,
        name: String,
        predicate: IndexPredicate,
    ) -> Result<IndexScan<'a, 'db>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        validate_name(&name)?;
        predicate.validate()?;
        let request = self.reserve_native_request(
            collection
                .capacity()
                .saturating_add(name.capacity())
                .saturating_add(predicate.retained_bytes()),
        )?;
        let slot = self
            .db
            .foreground_permit_trace
            .try_acquire_owned(&self.db.memory_searches, PermitWork::NativeIndexScan)
            .map_err(|_| Error::Overloaded)?;
        let lease = self.lease().await?;
        let scope = self.scope.clone();
        let scan = crate::worker::measure_permit_workers(
            slot.span(),
            lease.reader().call(move |r| {
                let _request = request;
                r.native()?
                    .start_index_scan(&scope, &collection, &name, predicate)
            }),
        )
        .await?;
        Ok(IndexScan {
            tenant: self,
            lease,
            scan: Some(scan),
            _slot: slot,
        })
    }
}

#[cfg(feature = "native-multimodel")]
impl Tenant<'_> {
    pub async fn model_transact(
        &self,
        collection: String,
        ops: Vec<crate::ModelMutation>,
        idempotency: Option<String>,
    ) -> Result<CommitReceipt> {
        self.model_transact_with_priority(collection, ops, idempotency, WritePriority::Realtime)
            .await
    }

    /// Submit model updates through realtime or bounded bulk admission.
    pub async fn model_transact_with_priority(
        &self,
        collection: String,
        ops: Vec<crate::ModelMutation>,
        idempotency: Option<String>,
        priority: WritePriority,
    ) -> Result<CommitReceipt> {
        self.write_models(collection, ops, idempotency, priority, None)
            .await
    }

    /// Ingest structured facts from a committed turn while its generation and epoch are live.
    pub async fn ingest_voice_facts(
        &self,
        collection: String,
        fence: SessionFence,
        facts: Vec<crate::ModelMutation>,
        idempotency_key: String,
    ) -> Result<CommitReceipt> {
        self.authorize(false, Some("voice"))?;
        validate_fence(&fence)?;
        self.write_models(
            collection,
            facts,
            Some(idempotency_key),
            WritePriority::Bulk,
            Some(fence),
        )
        .await
    }

    fn voice_evidence_id(&self, fence: &SessionFence) -> Result<String> {
        let mut digest = Sha256::new();
        serde_json::to_writer(&mut digest, &(self.id(), self.partition_id(), fence))?;
        Ok(format!(
            "relaydb:voice-turn:v1:{}",
            hex::encode(digest.finalize())
        ))
    }

    pub(super) async fn index_finalized_turn(
        &self,
        fence: SessionFence,
        embedding_id: Option<String>,
        valid_from: i64,
        key: String,
    ) -> Result<crate::retrieval::SearchResult> {
        self.authorize(true, Some("voice"))?;
        validate_fence(&fence)?;
        if let Some(id) = &embedding_id {
            validate_name(id)?;
        }
        let turn = self
            .voice_turn(fence.clone())
            .await?
            .ok_or(Error::NotFound)?;
        let id = self.voice_evidence_id(&fence)?;
        let session = self.voice_session(fence.session_id.clone()).await?;
        if session.fence != fence {
            return Err(Error::StaleFence);
        }
        let mut properties = serde_json::json!({
            "text": turn.transcript, "conversation_id": session.conversation_id,
            "session_id": fence.session_id, "generation": fence.generation, "turn_epoch": fence.turn_epoch
        });
        if let Some(embedding_id) = embedding_id {
            properties["embedding_id"] = embedding_id.into();
        }
        let fact = crate::Fact {
            valid_from,
            valid_until: None,
            evidence: id.clone(),
            inferred: false,
        };
        let node = crate::Node {
            id: id.clone(),
            properties,
            fact,
        };
        let receipt = self
            .ingest_voice_facts(
                "voice".into(),
                fence,
                vec![crate::ModelMutation::PutNode {
                    node,
                    labels: vec!["ConversationTurn".into()],
                }],
                key,
            )
            .await?;
        Ok(crate::retrieval::SearchResult::IndexedTurn { id, receipt })
    }

    /// Resolve a graph evidence reference when the caller also knows the original turn fence.
    pub async fn graph_voice_evidence(
        &self,
        collection: String,
        fence: SessionFence,
        reference: String,
    ) -> Result<Option<VoiceTurn>> {
        self.authorize(false, Some(&collection))?;
        self.authorize(false, Some("voice"))?;
        validate_name(&collection)?;
        validate_fence(&fence)?;
        if self.voice_evidence_id(&fence)? != reference {
            return Ok(None);
        }
        let turn = self.voice_turn(fence).await?;
        self.check_live()?;
        Ok(turn)
    }

    async fn write_models(
        &self,
        collection: String,
        mut ops: Vec<crate::ModelMutation>,
        idempotency: Option<String>,
        priority: WritePriority,
        voice_source: Option<SessionFence>,
    ) -> Result<CommitReceipt> {
        self.authorize(true, Some(&collection))?;
        validate_name(&collection)?;
        if let Some(key) = &idempotency {
            reject_managed_receipt(key)?;
        }
        if priority == WritePriority::Voice {
            return Err(Error::Invalid(
                "model transactions cannot use voice priority",
            ));
        }
        if !(1..=32).contains(&ops.len()) {
            return Err(Error::Invalid(
                "model transaction requires 1 to 32 operations",
            ));
        }
        let verified_source = voice_source
            .as_ref()
            .map(|fence| self.voice_evidence_id(fence))
            .transpose()?;
        for op in &mut ops {
            crate::graphrag::reject_managed_ids(op)?;
            use crate::ModelMutation::*;
            let fact = match op {
                CreateNode(n) | UpdateNode(n) | PutNode { node: n, .. } => Some(&mut n.fact),
                CreateEdge(e) | UpdateEdge(e) | PutEdge { edge: e, .. } => Some(&mut e.fact),
                _ => None,
            };
            match (fact, &verified_source) {
                (Some(fact), Some(source)) => fact.evidence.clone_from(source),
                (None, Some(_)) => {
                    return Err(Error::Invalid(
                        "voice ingestion accepts node and edge facts",
                    ));
                }
                (Some(fact), None) if fact.evidence.starts_with("relaydb:voice-turn:") => {
                    return Err(Error::Invalid(
                        "verified turn evidence requires voice ingestion",
                    ));
                }
                _ => {}
            }
        }
        let decoded = ops.iter().try_fold(
            ops.capacity()
                .saturating_mul(size_of::<crate::ModelMutation>()),
            |total, op| Ok::<_, Error>(total.saturating_add(op.retained_bytes()?)),
        )?;
        // Conversion can duplicate JSON or expand Float32 into a temporary hex document.
        let _preparation = self.reserve_native_request(
            decoded
                .saturating_mul(4)
                .saturating_add(collection.capacity())
                .saturating_add(4096),
        )?;
        let mutations = ops
            .into_iter()
            .map(|op| op.into_mutation(&collection))
            .collect::<Result<Vec<_>>>()?;
        self.transact_checked(
            mutations,
            idempotency,
            priority,
            true,
            voice_source.map(CommitSource::Voice),
        )
        .await
    }

    pub async fn graph_node(&self, collection: String, id: String) -> Result<Option<crate::Node>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&id)?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(id.capacity()),
            PermitWork::NativeModelNode,
            move |s, scope| s.model_node(scope, &target, &id),
        )
        .await
    }
    pub async fn graph_edge(&self, collection: String, id: String) -> Result<Option<crate::Edge>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&id)?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(id.capacity()),
            PermitWork::NativeModelEdge,
            move |s, scope| s.model_edge(scope, &target, &id),
        )
        .await
    }
    pub async fn traverse(
        &self,
        collection: String,
        query: crate::Traversal,
    ) -> Result<Vec<crate::Edge>> {
        self.authorize(false, Some(&collection))?;
        query.validate()?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(
                query
                    .start
                    .capacity()
                    .saturating_add(query.relationship.as_ref().map_or(0, String::capacity)),
            ),
            PermitWork::NativeModelTraverse,
            move |s, scope| s.model_traverse(scope, &target, query),
        )
        .await
    }
    pub async fn embedding(
        &self,
        collection: String,
        id: String,
    ) -> Result<Option<crate::Embedding>> {
        self.authorize(false, Some(&collection))?;
        validate_name(&id)?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(id.capacity()),
            PermitWork::NativeModelEmbedding,
            move |s, scope| s.model_embedding(scope, &target, &id),
        )
        .await
    }
    pub async fn nearest(
        &self,
        collection: String,
        values: Vec<f32>,
        distance: crate::Distance,
        filter: BTreeMap<String, String>,
        k: usize,
    ) -> Result<Vec<crate::Neighbor>> {
        self.authorize(false, Some(&collection))?;
        crate::native_adapter::models::validate_search(&values, distance, &filter, k)?;
        let target = collection.clone();
        self.model_read(
            &collection,
            collection.capacity().saturating_add(
                values
                    .capacity()
                    .saturating_mul(size_of::<f32>())
                    .saturating_add(crate::native_adapter::models::metadata_bytes(&filter)),
            ),
            PermitWork::NativeModelNearest,
            move |s, scope| s.model_nearest(scope, &target, &values, distance, &filter, k),
        )
        .await
    }
}
