use super::index::{Coverage, IndexKeys};
use super::*;
use crate::agent_retention::now_ms;
use crate::storage::ReadReply;

pub(super) struct Store<'a, 'db> {
    pub(super) tenant: &'a Tenant<'db>,
    pub(super) authority: MemoryAuthority,
    pub(super) collection: &'a str,
    pub(super) owner: String,
    pub(super) context_plan: Option<ContextRecallPlan>,
}

#[derive(Default)]
pub(super) struct SourceReads {
    pub(super) event_head: Option<StreamCursor>,
    verified: HashMap<MemorySource, Option<SourceVerification>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Current {
    pub(super) record: MemoryRecord,
    pub(super) embedding: Option<MemoryEmbedding>,
}

#[derive(Default, Deserialize, Serialize)]
pub(super) struct State {
    version: u64,
    #[serde(default)]
    pub(super) indexed: bool,
    #[serde(default)]
    pub(super) search_enriched: bool,
    #[serde(default)]
    pub(super) scalar_projection: bool,
    pub(super) current: Option<Current>,
    pub(super) history: Vec<MemoryRecord>,
}

#[derive(Deserialize, Serialize)]
struct Receipt {
    fingerprint: String,
    version: u64,
}

#[derive(Deserialize, Serialize)]
pub(super) struct Pointer {
    pub(super) order_key: String,
}

#[derive(Clone, Copy, Serialize)]
enum Change {
    Remember,
    Correct(u64),
    Supersede(u64),
    Forget(u64),
}

impl Change {
    fn expected(self) -> Option<u64> {
        match self {
            Self::Remember => None,
            Self::Correct(version) | Self::Supersede(version) | Self::Forget(version) => {
                Some(version)
            }
        }
    }

    fn reason(self) -> RevisionReason {
        match self {
            Self::Remember => RevisionReason::Remembered,
            Self::Correct(_) => RevisionReason::Corrected,
            Self::Supersede(_) | Self::Forget(_) => RevisionReason::Superseded,
        }
    }
}

pub(super) fn hash(kind: &str, parts: &[&str]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"relaydb:persistent-memory:v1\0");
    digest.update(kind.as_bytes());
    for part in parts {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    hex::encode(digest.finalize())
}

fn order_key() -> Result<String> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| Error::Random)?;
    Ok(hex::encode(bytes))
}

pub(super) fn validate_after(after: Option<&str>) -> Result<String> {
    if after.is_some_and(|v| v.len() != 32 || !v.bytes().all(|b| b.is_ascii_hexdigit())) {
        return Err(Error::Invalid("invalid persistent memory cursor"));
    }
    Ok(after.unwrap_or_default().to_string())
}

pub(super) fn validate_page_limit(limit: u32) -> Result<()> {
    if !(1..=MAX_PAGE).contains(&limit) {
        return Err(Error::Invalid(
            "persistent memory page limit must be 1 to 32",
        ));
    }
    Ok(())
}

pub(super) fn validate_embedding(embedding: &MemoryEmbedding) -> Result<()> {
    validate_name(&embedding.model)?;
    validate_name(&embedding.version)?;
    crate::memory::validate_vector(&embedding.values, crate::Distance::Cosine)
}

pub(super) fn validate_properties(properties: &BTreeMap<String, Value>) -> Result<()> {
    if properties.len() > 12
        || encoded_size(properties)? > 2048
        || properties
            .values()
            .any(|value| value.is_array() || value.is_object())
    {
        return Err(Error::Invalid(
            "persistent memory properties require up to 12 JSON scalars and 2 KiB",
        ));
    }
    for name in properties.keys() {
        validate_name(name)?;
    }
    Ok(())
}

impl MemoryRecord {
    pub(super) fn retained(&self, now: i64) -> bool {
        self.retention_until_ms.is_none_or(|until| now < until)
    }

    pub(super) fn valid_at(&self, at: i64) -> bool {
        self.valid_from_ms <= at && self.valid_until_ms.is_none_or(|until| at < until)
    }
}

impl<'a, 'db> Store<'a, 'db> {
    pub(super) fn new(
        tenant: &'a Tenant<'db>,
        collection: &'a str,
        scope: MemoryScope,
        authority: MemoryAuthority,
    ) -> Self {
        let owner = match scope {
            MemoryScope::Private => hash("private", &[tenant.agent_identity_id()]),
            MemoryScope::Shared => hash("shared", &[]),
        };
        Self {
            tenant,
            authority,
            collection,
            owner,
            context_plan: None,
        }
    }

    pub(super) fn namespace(&self, kind: &str) -> String {
        format!("{NAMESPACE}{}/{kind}/{}", self.owner, self.collection)
    }

    pub(super) async fn load<T: serde::de::DeserializeOwned>(
        &self,
        kind: &str,
        id: String,
    ) -> Result<Option<(i64, T)>> {
        let scope = self.tenant.scope.clone();
        let namespace = self.namespace(kind);
        let row = self
            .tenant
            .lease()
            .await?
            .reader()
            .call(move |reader| reader.get(&scope, &namespace, &id))
            .await?;
        row.take()
            .map(|row| Ok((row.version, serde_json::from_value(row.document.body)?)))
            .transpose()
    }

    async fn locate(&self, id: &str) -> Result<Option<(String, i64, State)>> {
        let Some((_, pointer)) = self.load::<Pointer>("identity", hash("id", &[id])).await? else {
            return Ok(None);
        };
        let order = pointer.order_key;
        let Some((revision, state)) = self.load("records", order.clone()).await? else {
            return Err(Error::Layout("missing persistent memory record".into()));
        };
        Ok(Some((order, revision, state)))
    }

    pub(super) fn insert(&self, kind: &str, id: String, body: impl Serialize) -> Result<Mutation> {
        Ok(Mutation::Insert {
            collection: self.namespace(kind),
            document: Document {
                id,
                body: serde_json::to_value(body)?,
            },
        })
    }

    pub(super) fn update(
        &self,
        id: String,
        expected_version: i64,
        state: State,
    ) -> Result<Mutation> {
        Ok(Mutation::CompareAndSwap {
            collection: self.namespace("records"),
            document: Document {
                id,
                body: serde_json::to_value(state)?,
            },
            expected_version,
        })
    }

    pub(super) async fn commit(&self, writes: Vec<Mutation>) -> Result<()> {
        self.commit_with_source(writes, None).await
    }

    async fn commit_with_source(
        &self,
        writes: Vec<Mutation>,
        source: Option<DocumentReadFence>,
    ) -> Result<()> {
        self.tenant
            .transact_checked(
                writes,
                None,
                WritePriority::Bulk,
                true,
                source.map(CommitSource::Documents),
            )
            .await?;
        Ok(())
    }

    pub(super) fn source_allowed(&self, source: &MemorySource) -> bool {
        match source {
            MemorySource::User { .. } | MemorySource::Application { .. } => true,
            MemorySource::Knowledge { collection, .. } => {
                self.authority.knowledge && self.tenant.authorize(false, Some(collection)).is_ok()
            }
            MemorySource::Conversation { .. } => {
                self.authority.voice && self.tenant.authorize(false, Some("voice")).is_ok()
            }
            MemorySource::ReviewedTranscript(source) => {
                self.authority.voice && source.allowed(self.tenant, self.collection)
            }
        }
    }

    async fn verify(
        &self,
        source: &MemorySource,
        valid_at: Option<i64>,
    ) -> Result<Option<SourceVerification>> {
        if !self.source_allowed(source) {
            return Ok(None);
        }
        match source {
            MemorySource::User { .. } | MemorySource::Application { .. } => {
                Ok(Some(SourceVerification::Supplied))
            }
            MemorySource::Conversation { fence } => Ok(self
                .tenant
                .voice_turn(fence.clone())
                .await?
                .map(|_| SourceVerification::VerifiedFinalizedTurn)),
            MemorySource::ReviewedTranscript(source) => Ok(source
                .read(self.tenant, false)
                .await?
                .map(|_| SourceVerification::VerifiedReviewedTranscript)),
            MemorySource::Knowledge {
                collection,
                source_id,
                source_version,
            } => {
                #[cfg(feature = "native-multimodel")]
                {
                    use crate::graphrag::{GraphRagRequest, GraphRagResult};
                    let result = self
                        .tenant
                        .graphrag(
                            collection.clone(),
                            GraphRagRequest::Status {
                                source_id: source_id.clone(),
                            },
                        )
                        .await?;
                    let GraphRagResult::Source { state } = result else {
                        return Err(Error::Layout("unexpected knowledge source result".into()));
                    };
                    let verified = state.published.is_some_and(|source| {
                        source.version == *source_version
                            && valid_at.is_none_or(|at| {
                                source.valid_from <= at
                                    && source.valid_until.is_none_or(|until| at < until)
                            })
                    });
                    Ok(verified.then_some(SourceVerification::VerifiedKnowledgeVersion))
                }
                #[cfg(not(feature = "native-multimodel"))]
                {
                    let _ = (collection, source_id, source_version, valid_at);
                    Ok(None)
                }
            }
        }
    }

    pub(super) async fn verify_read(
        &self,
        source: &MemorySource,
        valid_at: Option<i64>,
        reads: &mut SourceReads,
    ) -> Result<Option<SourceVerification>> {
        if matches!(
            source,
            MemorySource::User { .. } | MemorySource::Application { .. }
        ) {
            return Ok(Some(SourceVerification::Supplied));
        }
        if !self.source_allowed(source) {
            return Ok(None);
        }
        if let Some(verification) = reads.verified.get(source) {
            return Ok(*verification);
        }
        if reads.event_head.is_none() {
            reads.event_head = Some(self.tenant.event_head().await?);
        }
        let result = self.verify(source, valid_at).await?;
        reads.verified.insert(source.clone(), result);
        Ok(result)
    }

    pub(super) async fn check_sources(&self, reads: SourceReads) -> Result<()> {
        if let Some(epoch) = reads.event_head
            && self.tenant.event_head().await? != epoch
        {
            return Err(Error::ResyncRequired);
        }
        Ok(())
    }

    async fn validate_input(
        &self,
        input: MemoryInput,
        id: String,
        version: u64,
        now: i64,
        change: Change,
    ) -> Result<(Current, Option<DocumentReadFence>)> {
        validate_name(&input.category)?;
        validate_name(&input.key)?;
        if let Some(subject) = &input.subject {
            validate_name(subject)?;
        }
        if input.related_entities.len() > 8
            || input.related_entities.iter().collect::<BTreeSet<_>>().len()
                != input.related_entities.len()
        {
            return Err(Error::Invalid(
                "persistent memory allows up to eight distinct related entities",
            ));
        }
        for entity in &input.related_entities {
            validate_name(entity)?;
        }
        validate_properties(&input.properties)?;
        if input.text.trim().is_empty()
            || input.text.len() > MAX_TEXT_BYTES
            || input.text.contains('\0')
        {
            return Err(Error::Invalid(
                "persistent memory text must contain 1 to 4096 bytes without NUL",
            ));
        }
        let valid_from = input.valid_from_ms.unwrap_or(now);
        if valid_from < 0
            || input
                .valid_until_ms
                .is_some_and(|until| until <= valid_from)
            || input.retention_until_ms.is_some_and(|until| until <= now)
        {
            return Err(Error::Invalid(
                "invalid persistent memory validity or retention interval",
            ));
        }
        match input.lifecycle {
            Some(MemoryLifecycle::Working) if input.retention_until_ms.is_none() => {
                return Err(Error::Invalid(
                    "working memory requires a retention deadline",
                ));
            }
            Some(MemoryLifecycle::Procedural)
                if input.classification == MemoryClassification::Inferred =>
            {
                return Err(Error::Invalid(
                    "procedural memory requires explicit confirmation",
                ));
            }
            _ => {}
        }
        if let Some(embedding) = &input.embedding {
            validate_embedding(embedding)?;
        }
        match &input.source {
            MemorySource::User { reference } | MemorySource::Application { reference } => {
                validate_name(reference)?;
            }
            MemorySource::Knowledge {
                collection,
                source_id,
                source_version,
            } => {
                validate_name(collection)?;
                validate_name(source_id)?;
                if *source_version == 0 {
                    return Err(Error::Invalid("knowledge source version must be positive"));
                }
                if !cfg!(feature = "native-multimodel") {
                    return Err(Error::Invalid(
                        "knowledge source verification requires graph support",
                    ));
                }
            }
            MemorySource::Conversation { fence } => validate_fence(fence)?,
            MemorySource::ReviewedTranscript(source) => source.validate()?,
        }
        if !self.source_allowed(&input.source) {
            return Err(Error::Forbidden);
        }
        let (source_verification, read_fence) =
            if let MemorySource::ReviewedTranscript(source) = &input.source {
                let evidence = source
                    .read(self.tenant, true)
                    .await?
                    .ok_or(Error::NotFound)?;
                (
                    SourceVerification::VerifiedReviewedTranscript,
                    Some(evidence.publish(&input)?),
                )
            } else {
                (
                    self.verify(&input.source, None)
                        .await?
                        .ok_or(Error::NotFound)?,
                    None,
                )
            };
        let classification = if matches!(change, Change::Correct(_)) {
            MemoryClassification::Correction
        } else {
            input.classification
        };
        let record = MemoryRecord {
            id,
            version,
            category: input.category,
            lifecycle: input.lifecycle,
            key: input.key,
            text: input.text,
            subject: input.subject,
            related_entities: input.related_entities,
            properties: input.properties,
            embedding_model: input.embedding.as_ref().map(|entry| EmbeddingModel {
                model: entry.model.clone(),
                version: entry.version.clone(),
                dimensions: entry.values.len(),
            }),
            classification,
            polarity: input.polarity,
            valid_from_ms: valid_from,
            valid_until_ms: input.valid_until_ms,
            recorded_at_ms: now,
            superseded_at_ms: None,
            retention_until_ms: input.retention_until_ms,
            source: input.source,
            source_verification,
            revision_reason: change.reason(),
        };
        Ok((
            Current {
                record,
                embedding: input.embedding,
            },
            read_fence,
        ))
    }

    async fn receipt(
        &self,
        key: &str,
        fingerprint: &str,
        id: &str,
    ) -> Result<Option<PersistentMemoryResult>> {
        let Some((_, saved)) = self.load::<Receipt>("receipts", key.to_owned()).await? else {
            return Ok(None);
        };
        if saved.fingerprint != fingerprint {
            return Err(Error::IdempotencyConflict);
        }
        Ok(Some(PersistentMemoryResult::Applied {
            id: id.to_owned(),
            version: saved.version,
        }))
    }

    async fn write(
        &self,
        id: String,
        mutation_id: String,
        mut input: Option<MemoryInput>,
        change: Change,
    ) -> Result<PersistentMemoryResult> {
        validate_name(&id)?;
        validate_name(&mutation_id)?;
        if let Some(MemoryInput {
            source: MemorySource::ReviewedTranscript(source),
            ..
        }) = &input
            && matches!(change, Change::Remember)
            && (id != format!("postcall-{}", source.proposal_id) || mutation_id != id)
        {
            return Err(Error::Invalid(
                "reviewed transcript requires its stable proposal identity",
            ));
        }
        let key = hash("receipt", &[&mutation_id]);
        let mut digest = Sha256::new();
        serde_json::to_writer(&mut digest, &(&id, change, &input))?;
        let fingerprint = hex::encode(digest.finalize());
        if let Some(result) = self.receipt(&key, &fingerprint, &id).await? {
            return Ok(result);
        }

        let existing = self.locate(&id).await?;
        let (location, mut state) = match existing {
            None => (None, State::default()),
            Some((order, revision, state)) => (Some((order, revision)), state),
        };
        let before = IndexKeys::from_indexed(&state)?;
        let now = now_ms()?;
        match change.expected() {
            None if state.current.is_some() => {
                return self
                    .receipt(&key, &fingerprint, &id)
                    .await?
                    .ok_or(Error::Conflict);
            }
            Some(expected) if expected != state.version || state.current.is_none() => {
                return self
                    .receipt(&key, &fingerprint, &id)
                    .await?
                    .ok_or(Error::VersionConflict);
            }
            _ => {}
        }
        if state
            .current
            .as_ref()
            .is_some_and(|cur| !self.source_allowed(&cur.record.source))
        {
            return Err(Error::Forbidden);
        }
        if let (Some(input), Some(active)) = (&mut input, &state.current) {
            if input.category != active.record.category || input.key != active.record.key {
                return Err(Error::Invalid(
                    "a memory revision must preserve its category and conflict key",
                ));
            }
            match (active.record.lifecycle, input.lifecycle) {
                (Some(existing), Some(requested)) if existing != requested => {
                    return Err(Error::Invalid(
                        "a memory revision must preserve its lifecycle",
                    ));
                }
                (Some(existing), None) => input.lifecycle = Some(existing),
                _ => {}
            }
            if input.lifecycle == Some(MemoryLifecycle::Working)
                && input.retention_until_ms.is_none()
            {
                input.retention_until_ms = active.record.retention_until_ms;
            }
        }
        let version = state.version.checked_add(1).ok_or(Error::VersionConflict)?;
        let (replacement, read_fence) = match input {
            Some(input) => {
                let (replacement, fence) = self
                    .validate_input(input, id.clone(), version, now, change)
                    .await?;
                (Some(replacement), fence)
            }
            None => (None, None),
        };
        if replacement.is_none() {
            state.history.clear();
        } else if let Some(active) = state.current.take() {
            let mut prior = active.record;
            prior.superseded_at_ms = Some(now);
            state.history.push(prior);
            state.history.retain(|entry| entry.retained(now));
        }
        state.current = replacement;
        state.version = version;
        state.indexed = true;
        state.search_enriched = true;
        state.scalar_projection = true;
        while state.history.len() > MAX_HISTORY
            || (!state.history.is_empty() && encoded_size(&state)? > MAX_STATE_BYTES)
        {
            state.history.remove(0);
        }
        if encoded_size(&state)? > MAX_STATE_BYTES {
            return Err(Error::Invalid(
                "persistent memory value exceeds its storage limit",
            ));
        }

        let mut writes = Vec::new();
        let after = IndexKeys::from_indexed(&state)?;
        let seed = location.is_none()
            && self.coverage().await?.is_none()
            && self.page(None, 1).await?.is_empty();
        match location {
            Some((order, revision)) => {
                self.change_postings(&before, &after, &order, &mut writes)?;
                writes.push(self.update(order, revision, state)?);
            }
            None => {
                let order = order_key()?;
                self.change_postings(&before, &after, &order, &mut writes)?;
                writes.push(self.insert(
                    "identity",
                    hash("id", &[&id]),
                    Pointer {
                        order_key: order.clone(),
                    },
                )?);
                writes.push(self.insert("records", order, state)?);
            }
        }
        writes.push(self.insert(
            "receipts",
            key.clone(),
            Receipt {
                fingerprint: fingerprint.clone(),
                version,
            },
        )?);
        if before.changes_projection(&after) {
            writes.push(self.linear_generation());
        }
        let committed = if seed {
            let mut initial = writes.clone();
            initial.push(self.insert_coverage(Coverage::ready())?);
            match self.commit_with_source(initial, read_fence.clone()).await {
                Err(Error::Conflict) if self.coverage().await?.is_some() => {
                    self.commit_with_source(writes, read_fence).await
                }
                result => result,
            }
        } else {
            self.commit_with_source(writes, read_fence).await
        };
        match committed {
            Ok(()) => Ok(PersistentMemoryResult::Applied { id, version }),
            Err(error @ (Error::Conflict | Error::VersionConflict)) => {
                self.receipt(&key, &fingerprint, &id).await?.ok_or(error)
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn page(
        &self,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<VersionedDocument>> {
        let after = validate_after(after)?;
        let collection = self.namespace("records");
        let scope = self.tenant.scope.clone();
        self.tenant
            .lease()
            .await?
            .memory_reader
            .call(move |reader| reader.list(&scope, &collection, &after, limit))
            .await
            .map(ReadReply::take)
    }

    async fn inspect(&self, id: String, history: bool) -> Result<PersistentMemoryResult> {
        validate_name(&id)?;
        let state = self
            .locate(&id)
            .await?
            .map_or_else(State::default, |(_, _, state)| state);
        let now = now_ms()?;
        let mut sources = SourceReads::default();
        let mut entries = Vec::with_capacity(MAX_HISTORY + 1);
        let live = state
            .current
            .as_ref()
            .is_some_and(|cur| cur.record.retained(now));
        let current = state
            .current
            .into_iter()
            .filter(|_| live)
            .map(|cur| cur.record);
        let prior =
            state
                .history
                .into_iter()
                .rev()
                .take(if history && live { MAX_HISTORY } else { 0 });
        for mut record in current.chain(prior) {
            if record.retained(now)
                && let Some(verification) =
                    self.verify_read(&record.source, None, &mut sources).await?
            {
                record.source_verification = verification;
                entries.push(record);
            }
        }
        self.check_sources(sources).await?;
        if history {
            Ok(PersistentMemoryResult::History { versions: entries })
        } else {
            Ok(PersistentMemoryResult::Record {
                record: entries.pop(),
            })
        }
    }

    async fn list(
        &self,
        after: Option<String>,
        limit: u32,
        category: Option<String>,
    ) -> Result<PersistentMemoryResult> {
        validate_page_limit(limit)?;
        if let Some(category) = &category {
            validate_name(category)?;
        }
        let now = now_ms()?;
        let mut sources = SourceReads::default();
        #[cfg(feature = "native-storage")]
        let _budget = self
            .tenant
            .reserve_native_request((MAX_SCAN as usize + 1) * MAX_STATE_BYTES * 2)?;
        let rows = self.page(after.as_deref(), MAX_SCAN + 1).await?;
        let length = rows.len();
        let mut processed = 0;
        let mut last = None;
        let mut records = Vec::new();
        let mut bytes = 1024;
        for row in rows.into_iter().take(MAX_SCAN as usize) {
            let state: State = serde_json::from_value(row.document.body)?;
            if let Some(Current { mut record, .. }) = state.current
                && record.retained(now)
                && category.as_ref().is_none_or(|c| *c == record.category)
                && let Some(verification) =
                    self.verify_read(&record.source, None, &mut sources).await?
            {
                record.source_verification = verification;
                bytes += encoded_size(&record)? + 1;
                if bytes > 64 << 10 {
                    break;
                }
                records.push(record);
            }
            processed += 1;
            last = Some(row.document.id);
            if records.len() == limit as usize {
                break;
            }
        }
        self.check_sources(sources).await?;
        let complete = processed == length;
        Ok(PersistentMemoryResult::Page {
            records,
            next_after: if complete { None } else { last },
            complete,
        })
    }

    /// Include tombstones and every retained state row, even when ordinary
    /// recall excludes it. A forget changes the stored revision permanently.
    async fn dependency_digest(&self) -> Result<PersistentMemoryResult> {
        const MAX_DEPENDENCIES: u32 = 32;
        #[cfg(feature = "native-storage")]
        let _budget = self
            .tenant
            .reserve_native_request((MAX_DEPENDENCIES as usize + 1) * MAX_STATE_BYTES * 2)?;
        let rows = self.page(None, MAX_DEPENDENCIES + 1).await?;
        if rows.len() > MAX_DEPENDENCIES as usize {
            return Ok(PersistentMemoryResult::DependencyDigest { digest: None });
        }
        let now = now_ms()?;
        let mut digest = Sha256::new();
        digest.update(hash("dependency-v1", &[&self.owner, self.collection]));
        for row in rows {
            digest.update((row.document.id.len() as u64).to_le_bytes());
            digest.update(row.document.id.as_bytes());
            digest.update(row.version.to_le_bytes());
            let state: State = serde_json::from_value(row.document.body)?;
            for record in state
                .current
                .iter()
                .map(|row| &row.record)
                .chain(&state.history)
            {
                digest.update([
                    u8::from(record.retained(now)),
                    u8::from(record.valid_at(now)),
                ]);
            }
        }
        Ok(PersistentMemoryResult::DependencyDigest {
            digest: Some(hex::encode(digest.finalize())),
        })
    }

    async fn purge(&self, after: Option<String>, limit: u32) -> Result<PersistentMemoryResult> {
        validate_page_limit(limit)?;
        // A bounded writer batch can retain an updated current value and history for each row.
        let limit = limit.min(4) as usize;
        let now = now_ms()?;
        let _slot = self
            .tenant
            .db
            .search_permit(SearchWork::Maintenance, PermitWork::MemoryPurgeExpired)?;
        let (rows, mut complete) = self.expiring_rows(after.as_deref(), limit, now).await?;
        let mut last = after;
        let mut removed = 0;
        let mut writes = Vec::new();
        let mut changes_projection = false;
        for (cursor, row) in rows {
            let id = row.document.id;
            let mut state: State = serde_json::from_value(row.document.body)?;
            if state
                .current
                .iter()
                .map(|cur| &cur.record)
                .chain(&state.history)
                .any(|record| !self.source_allowed(&record.source))
            {
                last = Some(cursor);
                continue;
            }
            let before = IndexKeys::from_indexed(&state)?;
            let history_before = state.history.len();
            state.history.retain(|record| record.retained(now));
            let expired = state
                .current
                .as_ref()
                .is_some_and(|cur| !cur.record.retained(now));
            if expired {
                state.current = None;
                state.history.clear();
            }
            let count = history_before - state.history.len() + usize::from(expired);
            if count > 0 {
                let after = IndexKeys::from_indexed(&state)?;
                let mut step = Vec::new();
                self.change_postings(&before, &after, &id, &mut step)?;
                step.push(self.update(id, row.version, state)?);
                let changes = changes_projection || before.changes_projection(&after);
                if writes.len() + step.len() + usize::from(changes) > 32 {
                    complete = false;
                    break;
                }
                changes_projection = changes;
                removed += count;
                writes.extend(step);
            }
            last = Some(cursor);
        }
        if !writes.is_empty() {
            if changes_projection {
                writes.push(self.linear_generation());
            }
            self.commit(writes).await?;
        }
        Ok(PersistentMemoryResult::Purged {
            count: removed,
            next_after: if complete { None } else { last },
            complete,
        })
    }

    pub(super) async fn run(
        &self,
        request: PersistentMemoryRequest,
        diagnostics: Option<&mut MemoryRecallDiagnostics>,
        projection: Option<Arc<TrackedPermit<tokio::sync::OwnedSemaphorePermit>>>,
    ) -> Result<PersistentMemoryResult> {
        use PersistentMemoryRequest::*;
        match request {
            Remember {
                id,
                mutation_id,
                input,
            } => {
                self.write(id, mutation_id, Some(input), Change::Remember)
                    .await
            }
            Correct {
                id,
                expected_version,
                mutation_id,
                input,
            } => {
                self.write(
                    id,
                    mutation_id,
                    Some(input),
                    Change::Correct(expected_version),
                )
                .await
            }
            Supersede {
                id,
                expected_version,
                mutation_id,
                input,
            } => {
                self.write(
                    id,
                    mutation_id,
                    Some(input),
                    Change::Supersede(expected_version),
                )
                .await
            }
            Forget {
                id,
                expected_version,
                mutation_id,
            } => {
                self.write(id, mutation_id, None, Change::Forget(expected_version))
                    .await
            }
            Inspect { id } => self.inspect(id, false).await,
            History { id } => self.inspect(id, true).await,
            DependencyDigest {} => self.dependency_digest().await,
            List {
                after,
                limit,
                category,
            } => self.list(after, limit.unwrap_or(16), category).await,
            Recall { query } => recall::run(self, *query, diagnostics, projection).await,
            PurgeExpired { after, limit } => self.purge(after, limit.unwrap_or(4)).await,
            Reindex { after } => self.reindex(after).await,
            ReindexEmbedding { embedding } => self.reindex_linear(embedding).await,
        }
    }
}
