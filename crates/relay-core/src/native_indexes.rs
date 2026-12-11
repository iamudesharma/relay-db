//! Declared document indexes share their document's commit record and snapshot.
use super::*;
#[cfg(feature = "optimizer-statistics")]
use crate::document_query::optimizer_stats::{
    Declaration, RECORD_ID, ScalarType, StatisticsRead, candidate_preference, namespace,
};
use crate::document_query::{
    DocumentPlan, FieldCondition, IndexCandidates, QueryPage, choose_index_candidates,
};
use crate::request_deadline::RequestDeadline;
use relay_storage_native::{
    Snapshot,
    secondary::{Component, SecondaryIndex},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(super) const SCHEMA_TAG: u8 = 0x40;
const BUILD_PAGE: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum IndexKind {
    Bool,
    Signed,
    Unsigned,
    Float,
    Text,
    Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IndexField {
    pub field: String,
    pub kind: IndexKind,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub name: String,
    pub fields: Vec<IndexField>,
    pub unique: bool,
}

#[derive(Debug)]
pub enum IndexPredicate {
    Prefix(Vec<Value>),
    Range {
        lower: Vec<Value>,
        upper: Vec<Value>,
    },
}

impl IndexPredicate {
    pub(crate) fn retained_bytes(&self) -> usize {
        let size = |values: &Vec<Value>| {
            values.iter().fold(
                values.capacity().saturating_mul(size_of::<Value>()),
                |n, value| {
                    n.saturating_add(match value {
                        Value::String(s) => s.capacity(),
                        _ => 0,
                    })
                },
            )
        };
        match self {
            Self::Prefix(values) => size(values),
            Self::Range { lower, upper } => size(lower).saturating_add(size(upper)),
        }
    }
    pub(crate) fn validate(&self) -> Result<()> {
        let check = |parts: &[Value]| {
            if parts.len() > 8
                || parts.iter().any(|p| {
                    matches!(p, Value::Array(_) | Value::Object(_) | Value::Null)
                        || p.as_str().is_some_and(|s| s.len() > 2048)
                })
            {
                Err(Error::Invalid("invalid index query component"))
            } else {
                Ok(())
            }
        };
        match self {
            Self::Prefix(parts) => check(parts),
            Self::Range { lower, upper } => {
                check(lower)?;
                check(upper)
            }
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct Active {
    definition: IndexDefinition,
    alternate: bool,
}

#[derive(Clone, Serialize, Deserialize)]
enum Phase {
    Clear,
    Fill(Vec<u8>),
    Abort,
}

#[derive(Clone, Serialize, Deserialize)]
struct Build {
    target: Active,
    phase: Phase,
}

#[derive(Default, Serialize, Deserialize)]
pub(super) struct Schema {
    active: Vec<Active>,
    build: Option<Build>,
}

fn schema_key(scope: &Scope, collection: &str) -> Vec<u8> {
    let mut key = scoped(SCHEMA_TAG, scope);
    push_text(&mut key, collection);
    key
}

fn decode_schema(bytes: Option<&[u8]>) -> Result<Schema> {
    Ok(match bytes {
        Some(bytes) => serde_json::from_slice(bytes)?,
        None => Schema::default(),
    })
}

#[cfg(feature = "optimizer-statistics")]
fn optimizer_declarations(schema: &Schema) -> Result<Vec<Declaration>> {
    let mut declarations = Vec::new();
    for active in &schema.active {
        if active.definition.fields.len() > 2 {
            continue;
        }
        let fields = active
            .definition
            .fields
            .iter()
            .map(|field| {
                let kind = match field.kind {
                    IndexKind::Bool => ScalarType::Bool,
                    IndexKind::Signed => ScalarType::Signed,
                    IndexKind::Unsigned => ScalarType::Unsigned,
                    IndexKind::Float => ScalarType::Number,
                    IndexKind::Text => ScalarType::Text,
                    IndexKind::Bytes => return None,
                };
                Some((field.field.clone(), kind))
            })
            .collect::<Option<Vec<_>>>();
        if let Some(fields) = fields {
            declarations.push(Declaration::new(
                active.definition.name.clone(),
                fields,
                &serde_json::to_vec(active)?,
            ));
        }
    }
    declarations.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    declarations.truncate(crate::document_query::optimizer_stats::MAX_INDEXES);
    Ok(declarations)
}

impl IndexDefinition {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.name.is_empty()
            || self.name.len() > 64
            || self.name.contains('\0')
            || !(1..=8).contains(&self.fields.len())
            || self
                .fields
                .iter()
                .any(|f| f.field.is_empty() || f.field.len() > 128 || f.field.contains('\0'))
        {
            return Err(Error::Invalid("invalid index name or fields"));
        }
        Ok(())
    }
}

impl Active {
    fn index(&self, scope: &Scope, collection: &str) -> Result<SecondaryIndex> {
        let mut namespace = schema_key(scope, collection);
        namespace.push(u8::from(self.alternate));
        let digest = Sha256::digest(namespace);
        SecondaryIndex::new(&digest, &self.definition.name, self.definition.unique)
            .map_err(map_native)
    }

    fn encoded<T>(
        &self,
        values: &[&Value],
        f: impl FnOnce(&[Component<'_>]) -> relay_storage_native::Result<T>,
    ) -> Result<T> {
        if values.len() > self.definition.fields.len() {
            return Err(Error::Invalid("too many index components"));
        }
        let mut binary = Vec::with_capacity(values.len());
        for (value, field) in values.iter().zip(&self.definition.fields) {
            let bytes = if field.kind == IndexKind::Bytes {
                let string = value
                    .as_str()
                    .filter(|s| s.len() <= 2048)
                    .ok_or(Error::Invalid("binary index field requires a hex string"))?;
                Some(hex::decode(string).map_err(|_| Error::Invalid("invalid hex index field"))?)
            } else {
                None
            };
            binary.push(bytes);
        }
        let mut parts = Vec::with_capacity(values.len());
        for ((value, field), bytes) in values.iter().zip(&self.definition.fields).zip(&binary) {
            let component = match field.kind {
                IndexKind::Bool => value.as_bool().map(Component::Bool),
                IndexKind::Signed => value.as_i64().map(Component::Signed),
                IndexKind::Unsigned => value.as_u64().map(Component::Unsigned),
                IndexKind::Float => value.as_f64().map(Component::Float),
                IndexKind::Text => value.as_str().map(Component::Text),
                IndexKind::Bytes => bytes.as_deref().map(Component::Bytes),
            }
            .ok_or(Error::Invalid(
                "value does not match the declared index type",
            ))?;
            parts.push(component);
        }
        f(&parts).map_err(map_native)
    }

    fn record(
        &self,
        index: &SecondaryIndex,
        body: Option<&Value>,
        id: &str,
    ) -> Result<Option<Vec<u8>>> {
        let Some(body) = body else { return Ok(None) };
        let mut values = Vec::with_capacity(self.definition.fields.len());
        for field in &self.definition.fields {
            match body.get(&field.field) {
                Some(value) if !value.is_null() => values.push(value),
                _ => return Ok(None),
            }
        }
        self.encoded(&values, |parts| index.record_key(parts, id.as_bytes()))
            .map(Some)
    }

    fn typed_bounds(
        &self,
        index: &SecondaryIndex,
        leading: &[&Value],
        condition: &FieldCondition<'_>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let kind = self.definition.fields[leading.len()].kind;
        let pair = match (kind, condition) {
            (IndexKind::Bool, FieldCondition::Bool(value)) => {
                let value = Value::Bool(*value);
                (Some(value.clone()), Some(value))
            }
            (IndexKind::Text, FieldCondition::Text(value)) => {
                let value = Value::String((*value).to_owned());
                (Some(value.clone()), Some(value))
            }
            (
                IndexKind::Signed | IndexKind::Unsigned | IndexKind::Float,
                FieldCondition::Number { min, max },
            ) => {
                let bound = |number: &serde_json::Number, upper: bool| {
                    let number_real = number.as_f64().expect("finite JSON number");
                    let rounded = if upper {
                        number_real.ceil()
                    } else {
                        number_real.floor()
                    };
                    let value = match kind {
                        IndexKind::Signed => Value::from(number.as_i64().unwrap_or(rounded as i64)),
                        IndexKind::Unsigned => {
                            Value::from(number.as_u64().unwrap_or(rounded as u64))
                        }
                        IndexKind::Float => {
                            let endpoint = if upper {
                                number_real.next_up().next_up()
                            } else {
                                number_real.next_down().next_down()
                            };
                            return endpoint.is_finite().then(|| Value::from(endpoint));
                        }
                        _ => unreachable!("checked numeric index type"),
                    };
                    Some(value)
                };
                // Rounding is outward and bounded in the index type. The
                // original exact numeric bounds remain residual predicates.
                (
                    min.and_then(|n| bound(n, false)),
                    max.and_then(|n| bound(n, true)),
                )
            }
            _ => return Ok(None),
        };
        let prefix = |value: &Option<Value>| {
            let mut parts = leading.to_vec();
            parts.extend(value);
            self.encoded(&parts, |parts| index.key_prefix(parts))
        };
        match (prefix(&pair.0), prefix(&pair.1)) {
            (Ok(start), Ok(end)) => {
                Ok(Some((start, prefix_end(&end).expect("fixed index prefix"))))
            }
            (Err(Error::Invalid(_)), _) | (_, Err(Error::Invalid(_))) => Ok(None),
            (Err(error), _) | (_, Err(error)) => Err(error),
        }
    }
}

pub(super) type Changes = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

impl Schema {
    pub(super) fn load(
        scope: &Scope,
        collection: &str,
        get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
        batch: &mut WriteBatch,
        check: bool,
    ) -> Result<Self> {
        let key = schema_key(scope, collection);
        let bytes = get(&key)?;
        let schema = decode_schema(bytes.as_deref())?;
        if schema.build.is_some() {
            return Err(Error::Overloaded);
        }
        if check {
            batch.expect(key, bytes);
        }
        Ok(schema)
    }
    pub(super) fn has_indexes(&self) -> bool {
        !self.active.is_empty()
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn stage(
        &self,
        scope: &Scope,
        collection: &str,
        id: &str,
        before: Option<&Value>,
        after: Option<&Value>,
        get: &impl Fn(&[u8]) -> Result<Option<Vec<u8>>>,
        changes: &mut Changes,
    ) -> Result<()> {
        for active in &self.active {
            let index = active.index(scope, collection)?;
            let old = active.record(&index, before, id)?;
            let new = active.record(&index, after, id)?;
            if old == new {
                continue;
            }
            if let Some(key) = old {
                let owner = match changes.get(&key) {
                    Some(v) => v.clone(),
                    None => get(&key)?,
                };
                if owner.as_deref() != Some(id.as_bytes()) {
                    return Err(Error::Layout("index owner missing or inconsistent".into()));
                }
                changes.insert(key, None);
            }
            if let Some(key) = new {
                let owner = match changes.get(&key) {
                    Some(v) => v.clone(),
                    None => get(&key)?,
                };
                if owner.is_some() {
                    return Err(Error::Conflict);
                }
                changes.insert(key, Some(id.as_bytes().to_vec()));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct Scan {
    pub(crate) snapshot: Arc<Snapshot>,
    prefix: Vec<u8>,
    pub(crate) start: Vec<u8>,
    pub(crate) end: Vec<u8>,
}
type ScanPage = (ReadReply<Vec<VersionedDocument>>, Option<Vec<u8>>);

impl Scan {
    pub(crate) fn page(&self, limit: usize, engine: &Engine) -> Result<ScanPage> {
        let (records, _raw) = self
            .snapshot
            .range_charged(Some(&self.start), Some(&self.end), limit + 1)
            .map_err(map_native)?;
        let next = (records.len() > limit).then(|| after_key(&records[limit - 1].0));
        let mut charge = engine
            .reserve_memory_class(
                MemoryClass::IndexWork,
                limit * size_of::<VersionedDocument>(),
            )
            .map_err(map_native)?;
        let mut output = Vec::with_capacity(records.len().min(limit));
        for (_, row) in records.into_iter().take(limit) {
            let id = String::from_utf8(row)
                .map_err(|_| Error::Layout("invalid indexed document ID".into()))?;
            let mut key = self.prefix.clone();
            key.extend_from_slice(id.as_bytes());
            let bytes = self
                .snapshot
                .get(&key)
                .map_err(map_native)?
                .ok_or_else(|| Error::Layout("dangling index record".into()))?;
            if let Some(charge) = &mut charge {
                charge
                    .grow(
                        crate::native_resources::decoded_json(bytes.get(8..).unwrap_or_default())
                            + id.capacity(),
                    )
                    .map_err(map_native)?;
            }
            let (version, body) = decode_document(&bytes)?;
            output.push(VersionedDocument {
                document: Document { id, body },
                version,
            });
        }
        if let Some(charge) = &mut charge {
            charge.reclassify(MemoryClass::Response);
        }
        Ok((
            ReadReply {
                value: output,
                charge,
            },
            next,
        ))
    }
}

fn after_key(key: &[u8]) -> Vec<u8> {
    let mut after = key.to_vec();
    after.push(0);
    after
}

impl NativeShard {
    #[cfg(feature = "optimizer-statistics")]
    pub(super) fn optimizer_declarations_at(
        &self,
        snapshot: &Snapshot,
        scope: &Scope,
        collection: &str,
    ) -> Result<Vec<Declaration>> {
        let schema = decode_schema(
            snapshot
                .get(&schema_key(scope, collection))
                .map_err(map_native)?
                .as_deref(),
        )?;
        optimizer_declarations(&schema)
    }

    #[cfg(feature = "relayql")]
    pub(super) fn relayql_index_stamp(
        &self,
        snapshot: &Snapshot,
        scope: &Scope,
        collection: &str,
    ) -> Result<crate::document_query::relayql::SchemaStamp> {
        use sha2::{Digest, Sha256};
        let bytes = snapshot
            .get(&schema_key(scope, collection))
            .map_err(map_native)?;
        Ok(crate::document_query::relayql::SchemaStamp::Native(
            Sha256::digest(bytes.as_deref().unwrap_or_default()).into(),
        ))
    }

    pub(super) fn document_index_candidates(
        &self,
        snapshot: &Snapshot,
        scope: &Scope,
        collection: &str,
        plan: &DocumentPlan,
        deadline: Option<&RequestDeadline>,
        _page: &mut QueryPage<'_>,
    ) -> Result<Option<IndexCandidates>> {
        if !plan.uses_indexes() || plan.field_conditions().next().is_none() {
            return Ok(None);
        }
        let schema = decode_schema(
            snapshot
                .get(&schema_key(scope, collection))
                .map_err(map_native)?
                .as_deref(),
        )?;
        #[cfg(feature = "optimizer-statistics")]
        let mut statistics = StatisticsRead::at(
            self.decode_reply(
                snapshot
                    .get(&document_key(scope, &namespace(collection), RECORD_ID))
                    .map_err(map_native)?,
                RECORD_ID,
            )?
            .take(),
            || {
                self.event_position(scope, snapshot)
                    .map(|(cursor, _)| cursor)
            },
            || optimizer_declarations(&schema),
        )?;
        let scan = |start: Vec<u8>, end: Vec<u8>, limit| -> Result<Vec<String>> {
            deadline.map_or(Ok(()), RequestDeadline::check)?;
            let (rows, _charge) = snapshot
                .range_charged(Some(&start), Some(&end), limit as usize)
                .map_err(map_native)?;
            rows.into_iter()
                .map(|(_, id)| {
                    deadline.map_or(Ok(()), RequestDeadline::check)?;
                    String::from_utf8(id)
                        .map_err(|_| Error::Layout("invalid indexed document ID".into()))
                })
                .collect()
        };
        let mut composite = None;
        if plan.composite_enabled() {
            for active in &schema.active {
                let [first, last] = active.definition.fields.as_slice() else {
                    continue;
                };
                if first.field == last.field {
                    continue;
                }
                let Some(leading) = plan.field_conditions().find_map(|(name, condition)| {
                    (name == first.field)
                        .then_some(condition)
                        .and_then(FieldCondition::exact_component)
                }) else {
                    continue;
                };
                let index = active.index(scope, collection)?;
                for (_, condition) in plan
                    .field_conditions()
                    .filter(|(name, _)| *name == last.field)
                {
                    // Every component is constrained to a compatible non-null
                    // type. Sparse rows cannot satisfy the residual predicates.
                    if let Some((start, end)) =
                        active.typed_bounds(&index, &[&leading], &condition)?
                    {
                        let ids = scan(start, end, plan.index_candidate_budget())?;
                        composite = Some((
                            active.definition.name.clone(),
                            ids,
                            vec![first.field.clone(), last.field.clone()],
                        ));
                        break;
                    }
                }
                if composite.is_some() {
                    break;
                }
            }
        }
        #[cfg(not(feature = "optimizer-statistics"))]
        let preferred = None;
        #[cfg(feature = "optimizer-statistics")]
        let preferred = candidate_preference(plan, &mut statistics, composite.is_some());
        let result = choose_index_candidates(
            plan,
            composite,
            preferred,
            |field, condition, limit| {
                for active in &schema.active {
                    // An index omits any document with a missing/null component.
                    // A prefix on a sparse composite does not prove full coverage.
                    if !matches!(active.definition.fields.as_slice(), [indexed] if indexed.field == field)
                    {
                        continue;
                    }
                    deadline.map_or(Ok(()), RequestDeadline::check)?;
                    let index = active.index(scope, collection)?;
                    let Some((start, end)) = active.typed_bounds(&index, &[], &condition)? else {
                        continue;
                    };
                    let ids = scan(start, end, limit)?;
                    return Ok(Some((
                        active.definition.name.clone(),
                        ids,
                        vec![field.to_owned()],
                    )));
                }
                Ok(None)
            },
        );
        #[cfg(feature = "optimizer-statistics")]
        _page.note_optimizer_statistics(statistics.diagnostic());
        result
    }

    pub(super) fn purge_declared_indexes(&self, scope: &Scope) -> Result<()> {
        let prefix = scoped(SCHEMA_TAG, scope);
        let end = prefix_end(&prefix).expect("index schema prefix begins with a fixed tag");
        loop {
            let (rows, _charge) = self
                .engine
                .snapshot()
                .range_charged(Some(&prefix), Some(&end), 1)
                .map_err(map_native)?;
            let Some((key, value)) = rows.into_iter().next() else {
                return Ok(());
            };
            let mut tail = &key[prefix.len()..];
            let collection = take_text(&mut tail)?;
            if !tail.is_empty() {
                return Err(Error::Layout("invalid native index schema key".into()));
            }
            let schema = decode_schema(Some(&value))?;
            for mut index in schema
                .active
                .into_iter()
                .chain(schema.build.map(|b| b.target))
            {
                // Rebuilding switches generations and can leave records in the
                // previous posting namespace under the same index definition.
                for alternate in [false, true] {
                    index.alternate = alternate;
                    let postings = index
                        .index(scope, collection)?
                        .key_prefix(&[])
                        .map_err(map_native)?;
                    self.delete_purge_prefix(&postings, &scope.tenant)?;
                }
            }
            let mut batch = WriteBatch::new();
            batch.delete(key);
            self.engine
                .commit(batch, CommitOptions::new(Priority::Bulk, &scope.tenant))
                .map_err(map_native)?;
        }
    }

    pub(crate) fn start_index_scan(
        &self,
        scope: &Scope,
        collection: &str,
        name: &str,
        predicate: IndexPredicate,
    ) -> Result<Scan> {
        let snapshot = Arc::new(self.engine.snapshot());
        let schema = decode_schema(
            snapshot
                .get(&schema_key(scope, collection))
                .map_err(map_native)?
                .as_deref(),
        )?;
        let active = schema
            .active
            .iter()
            .find(|a| a.definition.name == name)
            .ok_or(Error::NotFound)?;
        let index = active.index(scope, collection)?;
        let encode = |values: &[Value]| {
            if values.len() > active.definition.fields.len() {
                return Err(Error::Invalid("too many query fields"));
            }
            active.encoded(&values.iter().collect::<Vec<_>>(), |parts| {
                index.key_prefix(parts)
            })
        };
        let (start, end) = match predicate {
            IndexPredicate::Prefix(parts) => {
                let start = encode(&parts)?;
                let end = prefix_end(&start).expect("nonempty index prefix");
                (start, end)
            }
            IndexPredicate::Range { lower, upper } => {
                let (start, end) = (encode(&lower)?, encode(&upper)?);
                if start > end {
                    return Err(Error::Invalid("inverted index range"));
                }
                (start, end)
            }
        };
        Ok(Scan {
            snapshot,
            prefix: document_prefix(scope, collection),
            start,
            end,
        })
    }

    // Freeze this collection while a new index generation is built in bounded pages.
    // Each cursor transition is committed with its records and can be resumed after restart.
    pub(crate) fn index_build_step(
        &self,
        scope: &Scope,
        collection: &str,
        definition: &IndexDefinition,
        rebuild: bool,
    ) -> Result<bool> {
        self.indexes_defined
            .store(true, std::sync::atomic::Ordering::Release);
        let _scratch = self
            .engine
            .reserve_memory_class(MemoryClass::IndexWork, 2 * 1024 * 1024)
            .map_err(map_native)?;
        let snapshot = self.engine.snapshot();
        let key = schema_key(scope, collection);
        let bytes = snapshot.get(&key).map_err(map_native)?;
        let mut schema = decode_schema(bytes.as_deref())?;
        let mut batch = WriteBatch::new();
        batch.expect(key.clone(), bytes);
        let mut done = false;
        let mut failure = None;
        match schema.build.take() {
            None => {
                let prior = schema
                    .active
                    .iter()
                    .find(|a| a.definition.name == definition.name);
                if let Some(prior) = prior {
                    if &prior.definition != definition {
                        return Err(Error::Conflict);
                    }
                    if !rebuild {
                        return Ok(true);
                    }
                } else if rebuild {
                    return Err(Error::NotFound);
                } else if schema.active.len() >= 8 {
                    return Err(Error::Overloaded);
                }
                let target = Active {
                    definition: definition.clone(),
                    alternate: prior.is_some_and(|a| !a.alternate),
                };
                schema.build = Some(Build {
                    target,
                    phase: Phase::Clear,
                });
            }
            Some(mut build) => {
                if &build.target.definition != definition {
                    return Err(Error::Conflict);
                }
                let index = build.target.index(scope, collection)?;
                match &build.phase {
                    Phase::Clear | Phase::Abort => {
                        let prefix = index.key_prefix(&[]).map_err(map_native)?;
                        let rows = snapshot
                            .scan_prefix(&prefix, BUILD_PAGE)
                            .map_err(map_native)?;
                        let finished = rows.len() < BUILD_PAGE;
                        for (key, _) in rows {
                            batch.delete(key);
                        }
                        if finished && matches!(build.phase, Phase::Abort) {
                            failure =
                                Some(Error::Invalid("index build failed on existing documents"));
                        } else {
                            if finished {
                                build.phase = Phase::Fill(document_prefix(scope, collection));
                            }
                            schema.build = Some(build);
                        }
                    }
                    Phase::Fill(start) => {
                        let prefix = document_prefix(scope, collection);
                        let (rows, _raw) = snapshot
                            .range_charged(Some(start), prefix_end(&prefix).as_deref(), BUILD_PAGE)
                            .map_err(map_native)?;
                        let mut staged = BTreeMap::new();
                        let fill = (|| -> Result<()> {
                            for (key, value) in &rows {
                                let id = std::str::from_utf8(&key[prefix.len()..])
                                    .map_err(|_| Error::Layout("invalid document ID".into()))?;
                                let _decode = self
                                    .engine
                                    .reserve_memory_class(
                                        MemoryClass::DocumentDecode,
                                        crate::native_resources::decoded_json(
                                            value.get(8..).unwrap_or_default(),
                                        ),
                                    )
                                    .map_err(map_native)?;
                                let (_, body) = decode_document(value)?;
                                let Some(record) = build.target.record(&index, Some(&body), id)?
                                else {
                                    continue;
                                };
                                if staged
                                    .insert(record.clone(), id.as_bytes().to_vec())
                                    .is_some()
                                    || snapshot.get(&record).map_err(map_native)?.is_some()
                                {
                                    return Err(Error::Conflict);
                                }
                            }
                            Ok(())
                        })();
                        match fill {
                            Ok(()) => {
                                for (key, id) in staged {
                                    batch.put(key, id);
                                }
                                if rows.len() < BUILD_PAGE {
                                    schema
                                        .active
                                        .retain(|a| a.definition.name != definition.name);
                                    schema.active.push(build.target);
                                    done = true;
                                } else {
                                    build.phase =
                                        Phase::Fill(after_key(&rows.last().expect("full page").0));
                                    schema.build = Some(build);
                                }
                            }
                            Err(Error::Invalid(_) | Error::Conflict) => {
                                build.phase = Phase::Abort;
                                schema.build = Some(build);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                }
            }
        }
        batch.put(key, serde_json::to_vec(&schema)?);
        self.engine
            .commit(
                batch,
                CommitOptions::new(Priority::Bulk, scope.tenant.clone()),
            )
            .map_err(map_native)?;
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(done)
    }

    pub(crate) fn verify_index(
        &self,
        scope: &Scope,
        collection: &str,
        name: &str,
    ) -> Result<usize> {
        let _scratch = self
            .engine
            .reserve_memory_class(MemoryClass::IndexWork, 2 * 1024 * 1024)
            .map_err(map_native)?;
        let snapshot = self.engine.snapshot();
        let schema = decode_schema(
            snapshot
                .get(&schema_key(scope, collection))
                .map_err(map_native)?
                .as_deref(),
        )?;
        let active = schema
            .active
            .iter()
            .find(|a| a.definition.name == name)
            .ok_or(Error::NotFound)?;
        let index = active.index(scope, collection)?;
        let docs = document_prefix(scope, collection);
        let index_prefix = index.key_prefix(&[]).map_err(map_native)?;
        let mut counts = [0usize; 2];
        for (i, prefix) in [&docs, &index_prefix].into_iter().enumerate() {
            let mut start = prefix.clone();
            let end = prefix_end(prefix);
            loop {
                let (rows, _raw) = snapshot
                    .range_charged(Some(&start), end.as_deref(), BUILD_PAGE)
                    .map_err(map_native)?;
                let Some((last, _)) = rows.last() else { break };
                start = after_key(last);
                for (key, value) in rows {
                    if i == 0 {
                        let id = std::str::from_utf8(&key[prefix.len()..])
                            .map_err(|_| Error::Layout("invalid document ID".into()))?;
                        let _decode = self
                            .engine
                            .reserve_memory_class(
                                MemoryClass::DocumentDecode,
                                crate::native_resources::decoded_json(
                                    value.get(8..).unwrap_or_default(),
                                ),
                            )
                            .map_err(map_native)?;
                        let (_, body) = decode_document(&value)?;
                        let Some(key) = active.record(&index, Some(&body), id)? else {
                            continue;
                        };
                        if snapshot.get(&key).map_err(map_native)?.as_deref() != Some(id.as_bytes())
                        {
                            return Err(Error::Layout("index verification failed".into()));
                        }
                    }
                    counts[i] += 1;
                }
            }
        }
        if counts[0] != counts[1] {
            return Err(Error::Layout("index contains extra records".into()));
        }
        Ok(counts[0])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interrupted_build_resumes_and_group_members_share_ordered_unique_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("native");
        let scope = scope("tenant", "p");
        let def = IndexDefinition {
            name: "code".into(),
            fields: vec![IndexField {
                field: "code".into(),
                kind: IndexKind::Signed,
            }],
            unique: true,
        };
        let row = |id: &str, code| Mutation::Upsert {
            collection: "docs".into(),
            document: Document {
                id: id.into(),
                body: serde_json::json!({"code":code}),
            },
        };
        {
            let shard = NativeShard::open(&path, 1).unwrap();
            let seed = (0..20)
                .map(|i| row(&format!("d{i}"), i))
                .collect::<Vec<_>>();
            shard.transact("tenant", "p", seed, None).unwrap();
            // Claim the build, clear the target generation, then persist the first fill cursor.
            for _ in 0..3 {
                assert!(!shard.index_build_step(&scope, "docs", &def, false).unwrap());
            }
            assert!(matches!(
                shard.transact("tenant", "p", vec![row("fenced", 98)], None),
                Err(Error::Overloaded)
            ));
        }
        let mut shard = NativeShard::open(&path, 1).unwrap();
        assert!(shard.index_build_step(&scope, "docs", &def, false).unwrap());
        let mut entries = [
            vec![row("a", 99)],
            vec![row("b", 100), row("duplicate", 99)],
            vec![row("b", 100)],
        ]
        .map(|mutations| GroupEntry {
            scope: scope.clone(),
            priority: crate::WritePriority::Realtime,
            idempotency: None,
            disk: None,
            admitted_bytes: 2048,
            _payload_charge: None,
            encoded: None,
            mutations,
            result: None,
        });
        let before = shard.engine.wal_commit_stats();
        shard.transact_group(&mut entries);
        assert!(matches!(entries[0].result, Some(Ok(_))));
        assert!(matches!(entries[1].result, Some(Err(Error::Conflict))));
        assert!(matches!(entries[2].result, Some(Ok(_))));
        let after = shard.engine.wal_commit_stats();
        assert_eq!(after.groups - before.groups, 1);
        assert_eq!(after.transactions - before.transactions, 2);
        assert_eq!(shard.verify_index(&scope, "docs", "code").unwrap(), 22);
        assert!(
            shard
                .get("tenant", "p", "docs", "duplicate")
                .unwrap()
                .is_none()
        );
    }
}
