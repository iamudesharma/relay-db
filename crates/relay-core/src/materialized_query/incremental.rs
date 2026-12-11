use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

use crate::{
    Error, EventFilter, Result, StreamCursor,
    document_query::{
        DocumentAggregateGroup, DocumentGroupKey, DocumentPlan, DocumentQueryData,
        DocumentSelection, FullDocumentAggregate,
    },
    request_deadline::RequestDeadline,
    storage::{Scope, ShardReader},
};

use super::{Outcome, encoded_size, stored_json};

pub(super) const RECORD_ID: &str = "membership";
const MAX_EVENTS: u32 = 64;
const MAX_KEY_ENCODINGS: usize = 32;
const MAX_MEMBERSHIP_BYTES: usize = 24 * 1024;
const MAX_IDENTIFIER_BYTES: usize = 16 * 1024;
const SEED_PAGE_ROWS: u32 = 8;
const MAX_EXACT_INTEGER: u64 = 1 << 53;

/// Keep the existing scalar encoding for count-only and nonnumeric rows.
#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(untagged)]
enum Contribution {
    Count(u8),
    Integer(u8, i64),
}

impl Contribution {
    fn parts(self) -> (u8, Option<i64>) {
        match self {
            Self::Count(key) => (key, None),
            Self::Integer(key, value) => (key, Some(value)),
        }
    }
}

/// One compact before-image per covered ID. Slot zero marks a non-matching
/// live row, so insertions and deletions also update the physical scan bound.
#[derive(Deserialize, Serialize)]
pub(super) struct Membership {
    pub(super) token: String,
    pub(super) source: StreamCursor,
    rows: BTreeMap<String, Contribution>,
    // Use an exact encoding here so equal numeric keys such as 1 and 1.0
    // retain the representation of the first matching primary ID.
    keys: Vec<String>,
}

pub(super) enum Delta {
    NoChange,
    Rebuild,
    RebuildWithoutMembership,
    SourceAdvanced,
    Ready {
        membership: Box<Membership>,
        outcome: Outcome,
        events: u32,
        documents: u32,
    },
}

pub(super) struct ReplayState<'a> {
    pub(super) source: &'a StreamCursor,
    pub(super) sqlite_covered_rows: Option<u32>,
}

pub(super) fn supported(plan: &DocumentPlan) -> bool {
    matches!(
        plan.selection(),
        DocumentSelection::FullAggregate { .. }
            | DocumentSelection::GroupedAggregate { .. }
            | DocumentSelection::CoveredCount
    )
}

fn numeric_field(plan: &DocumentPlan) -> Option<&str> {
    match plan.selection() {
        DocumentSelection::FullAggregate { field }
        | DocumentSelection::GroupedAggregate { field, .. } => field.as_deref(),
        _ => None,
    }
}

fn covers(plan: &DocumentPlan, id: &str) -> bool {
    id > plan.after() && plan.through().is_none_or(|last| id <= last)
}

fn head(reader: &dyn ShardReader, scope: &Scope) -> Result<StreamCursor> {
    Ok(reader
        .replay(scope, None, &EventFilter::default(), 1, true)?
        .value
        .cursor)
}

fn check(deadline: Option<&RequestDeadline>) -> Result<()> {
    deadline.map_or(Ok(()), RequestDeadline::check)
}

impl Membership {
    fn insert(&mut self, plan: &DocumentPlan, id: String, body: &Value) -> Result<bool> {
        let projection = if !plan.matches(body) {
            0
        } else if let DocumentSelection::GroupedAggregate { group_by, .. } = plan.selection() {
            let Some(key): Option<Vec<_>> = group_by
                .iter()
                .map(|field| DocumentGroupKey::from_value(body.get(field)))
                .collect()
            else {
                return Ok(false);
            };
            let encoding = serde_json::to_string(&stored_json::encode(&key)?)?;
            let index = if let Some(index) = self.keys.iter().position(|key| *key == encoding) {
                index
            } else {
                if self.keys.len() == MAX_KEY_ENCODINGS {
                    return Ok(false);
                }
                self.keys.push(encoding);
                self.keys.len() - 1
            };
            (index + 1) as u8
        } else {
            1
        };
        let contribution = match numeric_field(plan).and_then(|field| body.get(field)) {
            Some(Value::Number(number)) if projection != 0 => {
                let Some(value) = number
                    .as_i64()
                    .filter(|value| value.unsigned_abs() <= MAX_EXACT_INTEGER)
                else {
                    return Ok(false);
                };
                Contribution::Integer(projection, value)
            }
            _ => Contribution::Count(projection),
        };
        self.rows.insert(id, contribution);
        Ok(true)
    }

    fn outcome(&self, plan: &DocumentPlan) -> Result<Option<Outcome>> {
        let scanned = self.rows.len() as u32;
        if scanned > plan.scan_limit() {
            return Ok(None);
        }
        let data = match plan.selection() {
            DocumentSelection::GroupedAggregate { group_limit, .. } => {
                let keys = self
                    .keys
                    .iter()
                    .map(|key| {
                        stored_json::decode::<Vec<DocumentGroupKey>>(serde_json::from_str(key)?)
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut groups = BTreeMap::<_, ExactAggregate>::new();
                for (projection, value) in self.contributions() {
                    let key = keys.get(usize::from(projection - 1)).ok_or_else(|| {
                        Error::Layout("materialized membership references an unknown key".into())
                    })?;
                    if !groups.entry(key).or_default().add(value) {
                        return Ok(None);
                    }
                }
                if groups.len() > *group_limit as usize {
                    return Ok(None);
                }
                DocumentQueryData::GroupedAggregate {
                    groups: Some(
                        groups
                            .into_iter()
                            .map(|(key, aggregate)| DocumentAggregateGroup {
                                key: key.clone(),
                                values: aggregate.values(),
                            })
                            .collect(),
                    ),
                    incomplete_reason: None,
                }
            }
            DocumentSelection::FullAggregate { .. } => {
                let mut aggregate = ExactAggregate::default();
                for (_, value) in self.contributions() {
                    if !aggregate.add(value) {
                        return Ok(None);
                    }
                }
                DocumentQueryData::FullAggregate {
                    values: Some(aggregate.values()),
                }
            }
            DocumentSelection::CoveredCount => DocumentQueryData::CoveredCount {
                count: Some(self.contributions().count() as u32),
            },
            _ => unreachable!("membership is limited to aggregate queries"),
        };
        if encoded_size(&data)? > super::MAX_RESULT_BYTES {
            return Ok(None);
        }
        Ok(Some(Outcome::Complete { scanned, data }))
    }

    fn contributions(&self) -> impl Iterator<Item = (u8, Option<i64>)> + '_ {
        self.rows
            .values()
            .map(|row| row.parts())
            .filter(|(slot, _)| *slot != 0)
    }

    fn fits(&self) -> Result<bool> {
        Ok(
            self.rows.keys().map(String::len).sum::<usize>() <= MAX_IDENTIFIER_BYTES
                && encoded_size(self)? <= MAX_MEMBERSHIP_BYTES,
        )
    }
}

#[derive(Default)]
struct ExactAggregate {
    count: u32,
    numeric_count: u32,
    sum: i64,
    min: Option<i64>,
    max: Option<i64>,
}

impl ExactAggregate {
    fn add(&mut self, value: Option<i64>) -> bool {
        self.count += 1;
        if let Some(value) = value {
            // The live engine sums Float64 values in primary-key order.
            // Every intermediate result must be representable exactly to
            // publish independently from that engine.
            let Some(sum) = self.sum.checked_add(value) else {
                return false;
            };
            if sum.unsigned_abs() > MAX_EXACT_INTEGER {
                return false;
            }
            self.sum = sum;
            self.numeric_count += 1;
            self.min = Some(self.min.map_or(value, |minimum| minimum.min(value)));
            self.max = Some(self.max.map_or(value, |maximum| maximum.max(value)));
        }
        true
    }

    fn values(self) -> FullDocumentAggregate {
        let sum = (self.numeric_count != 0).then_some(self.sum as f64);
        FullDocumentAggregate {
            count: self.count,
            numeric_count: self.numeric_count,
            sum,
            min: self.min.map(Number::from),
            max: self.max.map(Number::from),
            avg: sum.map(|sum| sum / f64::from(self.numeric_count)),
        }
    }
}

/// Capture the before-images for the authoritative full rebuild. The existing
/// source snapshot was taken immediately before this bounded scan. An equal
/// partition head after the scan proves no public source mutations intervened.
pub(super) fn seed(
    reader: &dyn ShardReader,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    source: StreamCursor,
    token: String,
    deadline: Option<&RequestDeadline>,
) -> Result<Option<Membership>> {
    let mut result = Membership {
        token,
        source,
        rows: BTreeMap::new(),
        keys: Vec::new(),
    };
    let mut after = plan.after().to_owned();
    let mut identifier_bytes = 0;
    'scan: loop {
        check(deadline)?;
        let page = reader.list(scope, collection, &after, SEED_PAGE_ROWS)?;
        for record in &page.value {
            let document = &record.document;
            if !covers(plan, &document.id) {
                break 'scan;
            }
            identifier_bytes += document.id.len();
            if result.rows.len() == plan.scan_limit() as usize
                || identifier_bytes > MAX_IDENTIFIER_BYTES
                || !result.insert(plan, document.id.clone(), &document.body)?
            {
                return Ok(None);
            }
            after.clone_from(&document.id);
        }
        if page.value.len() < SEED_PAGE_ROWS as usize {
            break;
        }
    }
    check(deadline)?;
    Ok((result.fits()?
        && (numeric_field(plan).is_none() || result.outcome(plan)?.is_some())
        && head(reader, scope)? == result.source)
        .then_some(result))
}

/// Resolve the final projection once per changed ID. The replay cursor is a
/// complete partition head, not an intermediate page that may split a commit.
pub(super) fn replay(
    reader: &dyn ShardReader,
    scope: &Scope,
    collection: &str,
    plan: &DocumentPlan,
    previous: ReplayState<'_>,
    load_membership: impl FnOnce() -> Result<Option<Membership>>,
    deadline: Option<&RequestDeadline>,
) -> Result<Delta> {
    check(deadline)?;
    let page = match reader.replay(
        scope,
        Some(previous.source),
        &EventFilter::default(),
        MAX_EVENTS,
        false,
    ) {
        Ok(page) if !page.value.has_more => page,
        Ok(_) | Err(Error::ResyncRequired) => return Ok(Delta::Rebuild),
        Err(error) => return Err(error),
    };
    if &page.value.cursor == previous.source {
        return Ok(Delta::NoChange);
    }
    let mut changed = BTreeSet::new();
    let mut events = 0;
    for event in &page.value.events {
        if event.collection == collection && covers(plan, &event.record_id) {
            // The partition feed also includes model and system events. A
            // same-name record is harmless because only the document reader
            // can establish its new contribution.
            changed.insert(event.record_id.as_str());
            events += 1;
        }
    }
    // In the local grouped-numeric comparison, SQLite favored incremental
    // refresh at one changed ID and a full scan at 16 changed IDs in 1,024
    // covered rows. Keep this rule scoped to that aggregate type and density.
    if previous.sqlite_covered_rows.is_some_and(|rows| {
        changed.len() >= 16
            && changed.len() * 64 >= rows as usize
            && matches!(
                plan.selection(),
                DocumentSelection::GroupedAggregate { field: Some(_), .. }
            )
    }) {
        return Ok(Delta::RebuildWithoutMembership);
    }
    check(deadline)?;
    let Some(mut membership) = load_membership()? else {
        return Ok(Delta::Rebuild);
    };
    for id in &changed {
        membership.rows.remove(*id);
    }
    for &id in &changed {
        check(deadline)?;
        let row = reader.get(scope, collection, id)?;
        if let Some(record) = &row.value
            && !membership.insert(plan, id.to_owned(), &record.document.body)?
        {
            return Ok(Delta::Rebuild);
        }
    }
    check(deadline)?;
    if head(reader, scope)? != page.value.cursor {
        return Ok(Delta::SourceAdvanced);
    }
    let documents = changed.len() as u32;
    membership.source = page.value.cursor.clone();
    if !membership.fits()? {
        return Ok(Delta::Rebuild);
    }
    if let Some(outcome) = membership.outcome(plan)? {
        Ok(Delta::Ready {
            membership: Box::new(membership),
            outcome,
            events,
            documents,
        })
    } else {
        Ok(Delta::Rebuild)
    }
}
