use super::*;
use crate::retrieval::{SearchSource, SearchState};
use crate::{Edge, Embedding, Fact, ModelMutation, Node};

#[derive(Clone, Default, Serialize, Deserialize)]
struct Head {
    last_version: u64,
    active: Option<Published>,
    pending: Option<Draft>,
    history: Vec<PastVersion>,
}

#[derive(Clone, Serialize, Deserialize)]
struct Draft {
    request: BeginIngestion,
    received: BTreeSet<u8>,
    embedding_space: EmbeddingSpace,
}

#[derive(Clone, PartialEq, Serialize, Deserialize)]
struct EmbeddingSpace {
    model: ModelRevision,
    dimensions: usize,
    metric: Value,
}
impl EmbeddingSpace {
    fn definition(definition: &SearchDefinition) -> Result<Self> {
        Ok(Self {
            model: model_revision(definition),
            dimensions: definition.dimensions,
            metric: serde_json::to_value(definition.metric)?,
        })
    }

    fn check(&self, definition: &SearchDefinition) -> Result<()> {
        if *self != Self::definition(definition)? {
            return Err(Error::Invalid(
                "embedding space changed while knowledge was staged",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Published {
    request: BeginIngestion,
    chunks: Vec<String>,
    edges: Vec<String>,
    vectors: Vec<String>,
    embedding_model: Option<ModelRevision>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct StoredChunk {
    pub source_id: String,
    pub job_id: String,
    pub version: u64,
    pub part: u8,
    pub data: ChunkInput,
}

impl Published {
    fn public(&self) -> PublishedSource {
        let request = &self.request;
        PublishedSource {
            source_id: request.source_id.clone(),
            version: request.version,
            job_id: request.job_id.clone(),
            title: request.title.clone(),
            locator: request.locator.clone(),
            valid_from: request.valid_from,
            valid_until: request.valid_until,
            extractor: request.extractor.clone(),
            embedding_model: self.embedding_model.clone(),
            chunk_ids: self.chunks.clone(),
        }
    }

    fn is_job(&self, job_id: &str) -> bool {
        self.request.job_id == job_id
    }
}

impl Head {
    fn result(&self, source_id: String) -> GraphRagResult {
        GraphRagResult::Source {
            state: Box::new(SourceState {
                source_id,
                last_version: self.last_version,
                published: self.active.as_ref().map(Published::public),
                job: self.pending.as_ref().map(|p| JobProgress {
                    job_id: p.request.job_id.clone(),
                    version: p.request.version,
                    parts: p.request.parts,
                    received: p.received.iter().copied().collect(),
                }),
                history: self.history.clone(),
            }),
        }
    }

    fn draft(&self, job: &str) -> Result<&Draft> {
        let Some(draft) = &self.pending else {
            return Err(Error::NotFound);
        };
        if draft.request.job_id != job {
            return Err(Error::VersionConflict);
        }
        Ok(draft)
    }

    fn retire(&mut self, request: BeginIngestion, state: PastVersionState) {
        if self.history.len() == HISTORY {
            self.history.remove(0);
        }
        self.history.push(PastVersion {
            version: request.version,
            job_id: request.job_id,
            state,
        });
    }
}

fn head_id(source_id: &str) -> String {
    identity("head", &[source_id])
}
fn chunk_id(draft: &BeginIngestion, part: u8) -> String {
    identity(
        "chunk",
        &[
            &draft.source_id,
            &draft.version.to_string(),
            &draft.job_id,
            &part.to_string(),
        ],
    )
}

pub(super) fn entity_id(entity: &str) -> String {
    identity("entity", &[entity])
}

pub(super) fn model_revision(definition: &SearchDefinition) -> ModelRevision {
    ModelRevision {
        model: definition.model.clone(),
        version: definition.model_version.clone(),
    }
}

fn mint_edge(
    chunk: &str,
    from: String,
    to: String,
    relationship: String,
    pos: usize,
    fact: Fact,
) -> Edge {
    Edge {
        id: identity("edge", &[chunk, &pos.to_string()]),
        from,
        to,
        relationship,
        fact,
    }
}

fn validate_job(begin: &BeginIngestion) -> Result<()> {
    validate_name(&begin.source_id)?;
    validate_name(&begin.job_id)?;
    if begin.version == 0 || !(1..=MAX_PARTS).contains(&begin.parts) {
        return Err(Error::Invalid(
            "positive version and one to six source chunks required",
        ));
    }
    if let Some(title) = &begin.title {
        validate_text(title, 256)?;
    }
    if let Some(locator) = &begin.locator {
        validate_text(locator, 1024)?;
    }
    for extractor in begin.extractor.iter().chain(&begin.embedder) {
        validate_name(&extractor.model)?;
        validate_name(&extractor.version)?;
    }
    validate_interval(begin.valid_from, begin.valid_until)
}

impl ChunkInput {
    fn validate(&self, definition: &SearchDefinition) -> Result<()> {
        if self.text.is_empty() || self.text.len() > MAX_TEXT_BYTES || self.text.contains('\0') {
            return Err(Error::Invalid(
                "source chunk must be 1 to 4096 UTF-8 bytes without NUL",
            ));
        }
        if let Some(summary) = &self.summary {
            validate_text(summary, 1024)?;
        }
        if self.properties.len() > 12 || encoded_size(&self.properties)? > 4096 {
            return Err(Error::Invalid(
                "structured knowledge properties exceed their bounds",
            ));
        }
        for property in self.properties.keys() {
            validate_name(property)?;
            if matches!(
                property.as_str(),
                "source_id"
                    | "source_version"
                    | "text"
                    | "identifiers"
                    | "knowledge_chunk"
                    | "embedding_id"
                    | "evidence"
                    | "valid_from"
                    | "valid_until"
            ) {
                return Err(Error::Invalid(
                    "structured knowledge property uses a reserved name",
                ));
            }
        }
        if self.identifiers.len() > 8 || self.entities.len() > 6 || self.relationships.len() > 6 {
            return Err(Error::Invalid(
                "too many identifiers, entities, or relationships in a chunk",
            ));
        }
        for id in self.identifiers.iter().chain(&self.entities) {
            validate_name(id)?;
        }
        if let Some(vector) = &self.embedding {
            if vector.len() != definition.dimensions {
                return Err(Error::Invalid(
                    "knowledge vector differs from the collection embedding space",
                ));
            }
            crate::retrieval_vector::validate_values(
                vector,
                definition.dimensions,
                definition.metric,
            )?;
        }
        for relation in &self.relationships {
            validate_name(&relation.from)?;
            validate_name(&relation.to)?;
            validate_name(&relation.relationship)?;
            if relation.relationship == "MENTIONS" {
                return Err(Error::Invalid("MENTIONS is reserved for source evidence"));
            }
            validate_interval(relation.valid_from, relation.valid_until)?;
            if relation
                .confidence
                .is_some_and(|c| !c.is_finite() || !(0.0..=1.0).contains(&c))
            {
                return Err(Error::Invalid("invalid relationship confidence"));
            }
            if relation.properties.len() > 8
                || relation.properties.contains_key("classification")
                || relation.properties.contains_key("embedding_id")
                || encoded_size(&relation.properties)? > 2048
            {
                return Err(Error::Invalid("invalid knowledge relationship properties"));
            }
        }
        if encoded_size(self)? > MAX_STAGE_BYTES {
            return Err(Error::Invalid("staged knowledge chunk exceeds 28 KiB"));
        }
        Ok(())
    }
}

pub(super) struct Store<'a, 'db> {
    tenant: &'a Tenant<'db>,
    collection: &'a str,
}

impl<'a, 'db> Store<'a, 'db> {
    pub(super) fn new(tenant: &'a Tenant<'db>, collection: &'a str) -> Self {
        Self { tenant, collection }
    }

    fn namespace(&self) -> String {
        format!("{METADATA}{}", self.collection)
    }

    async fn model_document(
        &self,
        namespace: String,
        id: String,
    ) -> Result<Option<VersionedDocument>> {
        let scope = self.tenant.scope.clone();
        self.tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.get(&scope, &namespace, &id))
            .await
            .map(crate::storage::ReadReply::take)
    }

    async fn load<T: serde::de::DeserializeOwned>(&self, id: String) -> Result<Option<(i64, T)>> {
        self.model_document(self.namespace(), id)
            .await?
            .map(|doc| Ok((doc.version, serde_json::from_value(doc.document.body)?)))
            .transpose()
    }

    async fn head(&self, source_id: &str) -> Result<(Option<i64>, Head)> {
        validate_name(source_id)?;
        let value = self.load(head_id(source_id)).await?;
        Ok(value.map_or_else(
            || (None, Head::default()),
            |(version, head)| (Some(version), head),
        ))
    }

    pub(super) async fn job(&self, source: &str, job: &str) -> Result<BeginIngestion> {
        Ok(self.head(source).await?.1.draft(job)?.request.clone())
    }

    pub(super) async fn source_state(
        &self,
        source: &str,
    ) -> Result<Option<(PublishedSource, Vec<String>)>> {
        let (_, head) = self.head(source).await?;
        Ok(head.active.map(|source| (source.public(), source.edges)))
    }

    pub(super) async fn stored_chunk(&self, chunk: &str) -> Result<Option<StoredChunk>> {
        self.load(chunk.to_owned())
            .await
            .map(|row| row.map(|(_, chunk)| chunk))
    }

    fn put_head(&self, source: &str, rev: Option<i64>, head: &Head) -> Result<Mutation> {
        let document = Document {
            id: head_id(source),
            body: serde_json::to_value(head)?,
        };
        Ok(match rev {
            Some(expected_version) => Mutation::CompareAndSwap {
                collection: self.namespace(),
                document,
                expected_version,
            },
            None => Mutation::Insert {
                collection: self.namespace(),
                document,
            },
        })
    }

    fn remove_document(&self, id: String) -> Mutation {
        Mutation::Delete {
            collection: self.namespace(),
            id,
        }
    }

    async fn commit(&self, mutations: Vec<Mutation>, op: &str, labels: &[&str]) -> Result<()> {
        let mut scoped = vec![self.collection];
        scoped.extend_from_slice(labels);
        let key = identity(op, &scoped);
        self.tenant
            .transact_checked(mutations, Some(key), WritePriority::Bulk, true, None)
            .await?;
        Ok(())
    }

    async fn config(&self) -> Result<SearchDefinition> {
        let namespace = format!("{}{}", crate::retrieval::DEFINITION, self.collection);
        let doc = self
            .model_document(namespace, crate::retrieval::DEFINITION_ID.to_owned())
            .await?
            .ok_or(Error::NotFound)?;
        let definition: SearchDefinition = serde_json::from_value(doc.document.body)?;
        if !matches!(definition.source, SearchSource::Nodes) {
            return Err(Error::Invalid(
                "knowledge requires a graph-node search definition",
            ));
        }
        Ok(definition)
    }

    pub(super) async fn watermark(&self) -> Result<SearchState> {
        let result = self
            .tenant
            .search(
                self.collection.to_owned(),
                crate::retrieval::SearchRequest::Status,
            )
            .await?;
        let crate::retrieval::SearchResult::Index { state } = result else {
            return Err(Error::Layout(
                "knowledge collection has no search state".into(),
            ));
        };
        if !matches!(state.definition.source, SearchSource::Nodes) {
            return Err(Error::Invalid(
                "knowledge requires a graph-node search definition",
            ));
        }
        Ok(state)
    }

    async fn configure(&self, definition: SearchDefinition) -> Result<GraphRagResult> {
        definition.validate()?;
        if !matches!(definition.source, SearchSource::Nodes) {
            return Err(Error::Invalid(
                "knowledge requires a graph-node search definition",
            ));
        }
        match self.config().await {
            Ok(current)
                if serde_json::to_value(current.clone())? == serde_json::to_value(&definition)? => {
            }
            Ok(_) => return Err(Error::Conflict),
            Err(Error::NotFound) => {
                let mutation =
                    ModelMutation::DefineSearchIndex(definition).into_mutation(self.collection)?;
                let Mutation::Upsert {
                    collection,
                    document,
                } = mutation
                else {
                    return Err(Error::Layout("unexpected knowledge index operation".into()));
                };
                let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&document.body)?));
                self.commit(
                    vec![Mutation::Insert {
                        collection,
                        document,
                    }],
                    "configure",
                    &[&fingerprint],
                )
                .await?;
            }
            Err(e) => return Err(e),
        }
        Ok(GraphRagResult::Configured {
            source_watermark: self.watermark().await?.source_watermark,
        })
    }

    async fn begin(&self, request: BeginIngestion) -> Result<GraphRagResult> {
        validate_job(&request)?;
        let definition = self.config().await?;
        let embedding_space = EmbeddingSpace::definition(&definition)?;
        if request
            .embedder
            .as_ref()
            .is_some_and(|model| *model != embedding_space.model)
        {
            return Err(Error::Invalid(
                "knowledge model differs from the configured embedding space",
            ));
        }
        let (version, mut head) = self.head(&request.source_id).await?;
        if let Some(draft) = &head.pending {
            if draft.request == request {
                return Ok(head.result(request.source_id));
            }
            return Err(Error::Conflict);
        }
        if head.active.as_ref().is_some_and(|a| a.request == request) {
            return Ok(head.result(request.source_id));
        }
        if request.version <= head.last_version
            || head
                .active
                .as_ref()
                .is_some_and(|a| a.is_job(&request.job_id))
            || head
                .history
                .iter()
                .any(|version| version.job_id == request.job_id)
        {
            return Err(Error::VersionConflict);
        }
        head.last_version = request.version;
        head.pending = Some(Draft {
            request: request.clone(),
            received: BTreeSet::new(),
            embedding_space,
        });
        let mutation = self.put_head(&request.source_id, version, &head)?;
        let job_marker = Mutation::Insert {
            collection: self.namespace(),
            document: Document {
                id: identity("job", &[&request.source_id, &request.job_id]),
                body: serde_json::json!({"version":request.version}),
            },
        };
        self.commit(
            vec![mutation, job_marker],
            "begin",
            &[
                &request.source_id,
                &request.job_id,
                &request.version.to_string(),
            ],
        )
        .await?;
        Ok(head.result(request.source_id))
    }

    async fn stage(
        &self,
        source: String,
        job: String,
        part: u8,
        data: ChunkInput,
    ) -> Result<GraphRagResult> {
        validate_name(&job)?;
        let definition = self.config().await?;
        data.validate(&definition)?;
        let (revision, mut head) = self.head(&source).await?;
        let draft = if let Some(active) = &head.active
            && active.is_job(&job)
        {
            &active.request
        } else {
            &head.draft(&job)?.request
        };
        if part >= draft.parts {
            return Err(Error::Invalid(
                "knowledge chunk number exceeds the expected source version",
            ));
        }
        let id = chunk_id(draft, part);
        if let Some(staged) = self.stored_chunk(&id).await? {
            if staged.data != data {
                return Err(Error::IdempotencyConflict);
            }
            return Ok(head.result(source));
        }
        let pending = head.draft(&job)?;
        pending.embedding_space.check(&definition)?;
        let version = pending.request.version;
        let chunk = StoredChunk {
            source_id: source.clone(),
            job_id: job.clone(),
            version,
            part,
            data,
        };
        head.pending
            .as_mut()
            .expect("confirmed pending job")
            .received
            .insert(part);
        let insert = Mutation::Insert {
            collection: self.namespace(),
            document: Document {
                id,
                body: serde_json::to_value(chunk)?,
            },
        };
        let advance = self.put_head(&source, revision, &head)?;
        self.commit(
            vec![advance, insert],
            "stage",
            &[&source, &job, &version.to_string(), &part.to_string()],
        )
        .await?;
        Ok(head.result(source))
    }

    async fn cancel(&self, source: String, job: String) -> Result<GraphRagResult> {
        validate_name(&job)?;
        let (revision, mut head) = self.head(&source).await?;
        if head
            .history
            .iter()
            .any(|record| record.job_id == job && record.state == PastVersionState::Cancelled)
        {
            return Ok(head.result(source));
        }
        head.draft(&job)?;
        let pending = head.pending.take().expect("confirmed pending job");
        let mut mutations = pending
            .received
            .iter()
            .map(|&part| self.remove_document(chunk_id(&pending.request, part)))
            .collect::<Vec<_>>();
        let version = pending.request.version.to_string();
        head.retire(pending.request, PastVersionState::Cancelled);
        mutations.insert(0, self.put_head(&source, revision, &head)?);
        self.commit(mutations, "cancel", &[&source, &job, &version])
            .await?;
        Ok(head.result(source))
    }

    fn remove_publication(&self, active: &Published) -> Result<Vec<Mutation>> {
        let graph = active
            .edges
            .iter()
            .cloned()
            .map(ModelMutation::DeleteEdge)
            .chain(active.chunks.iter().cloned().map(ModelMutation::DeleteNode))
            .chain(
                active
                    .vectors
                    .iter()
                    .cloned()
                    .map(ModelMutation::DeleteVector),
            );
        let mut operations = self.model_ops(graph)?;
        operations.extend(
            active
                .chunks
                .iter()
                .cloned()
                .map(|id| self.remove_document(id)),
        );
        Ok(operations)
    }

    fn model_ops(&self, graph: impl IntoIterator<Item = ModelMutation>) -> Result<Vec<Mutation>> {
        graph
            .into_iter()
            .map(|op| op.into_mutation(self.collection))
            .collect()
    }

    async fn delete(&self, source: String, expected_version: u64) -> Result<GraphRagResult> {
        if expected_version == 0 {
            return Err(Error::Invalid("source version must be positive"));
        }
        let (revision, mut head) = self.head(&source).await?;
        if head.history.iter().any(|record| {
            record.version == expected_version && record.state == PastVersionState::Deleted
        }) {
            return Ok(head.result(source));
        }
        if head.pending.is_some() {
            return Err(Error::Conflict);
        }
        let active = head.active.take().ok_or(Error::NotFound)?;
        if active.request.version != expected_version {
            return Err(Error::VersionConflict);
        }
        let mut mutations = self.remove_publication(&active)?;
        head.retire(active.request, PastVersionState::Deleted);
        mutations.insert(0, self.put_head(&source, revision, &head)?);
        self.commit(
            mutations,
            "delete",
            &[&source, &expected_version.to_string()],
        )
        .await?;
        crate::PermitTiming::record_knowledge(|| {
            crate::permit_timing::KnowledgeTraceEvent::SourceDeleteAcknowledged {
                version: expected_version,
            }
        });
        Ok(head.result(source))
    }

    async fn publish(&self, source: String, job: String) -> Result<GraphRagResult> {
        validate_name(&job)?;
        let (revision, mut head) = self.head(&source).await?;
        if head.active.as_ref().is_some_and(|a| a.is_job(&job)) {
            return Ok(head.result(source));
        }
        let draft = head.draft(&job)?;
        let request = draft.request.clone();
        if draft.received.len() != usize::from(request.parts) {
            return Err(Error::Conflict);
        }
        let definition = self.config().await?;
        draft.embedding_space.check(&definition)?;
        let mut batch = PublicationBatch::new(request.clone());
        for part in 0..request.parts {
            let id = chunk_id(&request, part);
            let stored = self
                .stored_chunk(&id)
                .await?
                .ok_or_else(|| Error::Layout("acknowledged knowledge chunk is missing".into()))?;
            if stored.source_id != source
                || stored.version != request.version
                || stored.job_id != job
                || stored.part != part
            {
                return Err(Error::Layout(
                    "staged knowledge chunk does not match its job".into(),
                ));
            }
            stored.data.validate(&definition)?;
            batch.chunk(id, stored.data, &definition)?;
        }
        let mut ops = match head.active.take() {
            Some(old) => {
                let retire = self.remove_publication(&old)?;
                head.retire(old.request, PastVersionState::Superseded);
                retire
            }
            None => vec![],
        };
        // Stable explicit anchors are shared by documents. Only create missing
        // anchors so another publication never overwrites source-owned facts.
        for name in batch.anchors {
            if self
                .tenant
                .graph_node(self.collection.to_owned(), entity_id(&name))
                .await?
                .is_none()
            {
                ops.push(
                    ModelMutation::PutNode {
                        node: anchor(&name),
                        labels: vec![ENTITY_LABEL.into()],
                    }
                    .into_mutation(self.collection)?,
                );
            }
        }
        ops.extend(self.model_ops(batch.nodes.into_iter().chain(batch.edges))?);
        head.active = Some(batch.result);
        head.pending = None;
        ops.insert(0, self.put_head(&source, revision, &head)?);
        if ops.len() > 32 {
            return Err(Error::Invalid(
                "knowledge publication exceeds the atomic shard mutation budget",
            ));
        }
        self.commit(
            ops,
            "publish",
            &[&source, &job, &request.version.to_string()],
        )
        .await?;
        crate::PermitTiming::record_knowledge(|| {
            crate::permit_timing::KnowledgeTraceEvent::SourcePublishAcknowledged {
                version: request.version,
            }
        });
        Ok(head.result(source))
    }
}

fn anchor(name: &str) -> Node {
    let id = entity_id(name);
    Node {
        id: id.clone(),
        properties: serde_json::json!({"entity_id":name}),
        fact: Fact {
            valid_from: i64::MIN,
            valid_until: None,
            evidence: id,
            inferred: false,
        },
    }
}

struct PublicationBatch {
    result: Published,
    anchors: BTreeSet<String>,
    nodes: Vec<ModelMutation>,
    edges: Vec<ModelMutation>,
}
impl PublicationBatch {
    fn new(request: BeginIngestion) -> Self {
        Self {
            result: Published {
                request,
                chunks: vec![],
                vectors: vec![],
                edges: vec![],
                embedding_model: None,
            },
            anchors: BTreeSet::new(),
            nodes: vec![],
            edges: vec![],
        }
    }

    fn chunk(
        &mut self,
        id: String,
        chunk: ChunkInput,
        definition: &SearchDefinition,
    ) -> Result<()> {
        let request = &self.result.request;
        let evidence = id.clone();
        let fact = Fact {
            evidence,
            valid_from: request.valid_from,
            valid_until: request.valid_until,
            inferred: false,
        };
        let mut properties = serde_json::json!({
            "source_id": request.source_id, "source_version": request.version,
            "text": chunk.text, "identifiers": chunk.identifiers, "knowledge_chunk": true,
        });
        properties
            .as_object_mut()
            .expect("knowledge properties object")
            .extend(chunk.properties);
        if let Some(values) = chunk.embedding {
            let vector = identity("vector", &[&id]);
            self.nodes.push(ModelMutation::UpsertVector(Embedding {
                id: vector.clone(),
                values,
                metadata: BTreeMap::from([
                    ("model".into(), definition.model.clone()),
                    ("model_version".into(), definition.model_version.clone()),
                    ("evidence".into(), id.clone()),
                ]),
            }));
            self.result.embedding_model = Some(model_revision(definition));
            properties["embedding_id"] = Value::String(vector.clone());
            self.result.vectors.push(vector);
        }
        let entities = chunk.entities.into_iter().collect::<BTreeSet<_>>();
        for (pos, entity) in entities.into_iter().enumerate() {
            let edge = mint_edge(
                &id,
                id.clone(),
                entity_id(&entity),
                "MENTIONS".into(),
                pos,
                fact.clone(),
            );
            self.result.edges.push(edge.id.clone());
            self.edges.push(ModelMutation::CreateEdge(edge));
            self.anchors.insert(entity);
        }
        for (pos, relation) in chunk.relationships.into_iter().enumerate() {
            self.relationship(&id, pos + 8, relation, &fact)?;
        }
        self.result.chunks.push(id.clone());
        self.nodes.push(ModelMutation::PutNode {
            node: Node {
                id,
                properties,
                fact,
            },
            labels: vec![CHUNK_LABEL.into()],
        });
        if self.nodes.len() + self.edges.len() > MAX_OWNED_MUTATIONS {
            return Err(Error::Invalid(
                "source exceeds the 12 owned graph and vector mutation limit",
            ));
        }
        Ok(())
    }

    fn relationship(
        &mut self,
        id: &str,
        pos: usize,
        relation: ProposedRelationship,
        source: &Fact,
    ) -> Result<()> {
        let from = source.valid_from.max(relation.valid_from);
        let until = source
            .valid_until
            .into_iter()
            .chain(relation.valid_until)
            .min();
        validate_interval(from, until)?;
        let fact = Fact {
            valid_from: from,
            valid_until: until,
            evidence: id.to_owned(),
            inferred: relation.classification == ClaimClass::Inferred,
        };
        let edge = mint_edge(
            id,
            entity_id(&relation.from),
            entity_id(&relation.to),
            relation.relationship,
            pos,
            fact,
        );
        self.anchors.extend([relation.from, relation.to]);
        self.result.edges.push(edge.id.clone());
        let mut properties = relation.properties;
        properties.insert(
            "classification".into(),
            serde_json::to_value(relation.classification)?,
        );
        self.edges.push(ModelMutation::PutEdge {
            edge,
            properties: serde_json::to_value(properties)?,
            confidence: relation.confidence,
        });
        Ok(())
    }
}

pub(super) async fn run(
    tenant: &Tenant<'_>,
    collection: &str,
    request: GraphRagRequest,
) -> Result<GraphRagResult> {
    use GraphRagRequest::*;
    let store = Store::new(tenant, collection);
    match request {
        Configure { definition } => store.configure(definition).await,
        Begin(request) => store.begin(request).await,
        Stage {
            source_id,
            job_id,
            part,
            data,
        } => store.stage(source_id, job_id, part, *data).await,
        Publish { source_id, job_id } => store.publish(source_id, job_id).await,
        Status { source_id } => Ok(store.head(&source_id).await?.1.result(source_id)),
        Cancel { source_id, job_id } => store.cancel(source_id, job_id).await,
        Delete { source_id, version } => store.delete(source_id, version).await,
        Context { .. } => Err(Error::Invalid("not a knowledge ingestion request")),
    }
}
