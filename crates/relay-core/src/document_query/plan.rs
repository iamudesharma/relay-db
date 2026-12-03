//! Validated document representation and backend-neutral access planning.

use std::{cmp::Ordering, collections::BTreeSet};

use serde_json::{Number, Value};

use super::{
    DocumentAccess, DocumentEquality, DocumentQuery, DocumentQueryExplanation, DocumentRange,
    DocumentSelection, validate_name,
};
use crate::{Error, Result};

const MAX_FILTERS: usize = 8;
pub(super) const MAX_FILTER_TEXT_BYTES: usize = 1024;
const MAX_SCAN: u32 = 1024;
const MAX_AGGREGATE_SCAN: u32 = 16_384;
const MAX_RESULTS: u32 = 8;
const MAX_INDEX_CANDIDATES: u32 = 1024;
const ALTERNATIVE_PROBE_LIMIT: u32 = 9;
pub(super) const MAX_GROUPS: u32 = 128;
const MAX_GROUP_FIELDS: usize = 2;
const MAX_STAT_FIELDS: usize = 4;

enum Scalar {
    Null,
    Boolean(bool),
    Text(String),
    Number(Number),
}

impl Scalar {
    fn parse(value: Value) -> Result<Self> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Bool(value) => Ok(Self::Boolean(value)),
            Value::String(value) if value.len() <= MAX_FILTER_TEXT_BYTES => Ok(Self::Text(value)),
            Value::Number(value) if supported_number(&value) => Ok(Self::Number(value)),
            _ => Err(Error::Invalid("expected a bounded scalar document filter")),
        }
    }

    fn matches(&self, value: &Value) -> bool {
        match (self, value) {
            (Self::Null, Value::Null) => true,
            (Self::Boolean(expected), Value::Bool(actual)) => expected == actual,
            (Self::Text(expected), Value::String(actual)) => expected == actual,
            (Self::Number(expected), Value::Number(actual)) => {
                compare_number(actual, expected).is_eq()
            }
            _ => false,
        }
    }
}

enum Predicate {
    Equal { field: String, operand: Scalar },
    NumericRange(DocumentRange),
}

impl Predicate {
    fn field(&self) -> &str {
        match self {
            Self::Equal { field, .. } => field,
            Self::NumericRange(range) => &range.field,
        }
    }

    fn matches(&self, body: &Value) -> bool {
        match self {
            Self::Equal { field, operand } => body.get(field).is_some_and(|v| operand.matches(v)),
            Self::NumericRange(range) => {
                let Some(Value::Number(value)) = body.get(&range.field) else {
                    return false;
                };
                range
                    .min
                    .as_ref()
                    .is_none_or(|min| !compare_number(value, min).is_lt())
                    && range
                        .max
                        .as_ref()
                        .is_none_or(|max| !compare_number(value, max).is_gt())
            }
        }
    }
}

/// A field search is a safe superset of an authoritative typed predicate.
/// The shared executor still evaluates every predicate on each result.
#[derive(Clone, Copy)]
pub(crate) enum FieldCondition<'a> {
    Bool(bool),
    Text(&'a str),
    Number {
        min: Option<&'a Number>,
        max: Option<&'a Number>,
    },
}

#[cfg(feature = "native-storage")]
impl FieldCondition<'_> {
    pub(crate) fn exact_component(self) -> Option<Value> {
        match self {
            Self::Bool(value) => Some(Value::Bool(value)),
            Self::Text(value) => Some(Value::String(value.to_owned())),
            _ => None,
        }
    }
}

pub(crate) struct IndexCandidates {
    pub(crate) name: String,
    pub(crate) ids: Vec<String>,
    pub(crate) inspected: u32,
    pub(crate) composite_probe: bool,
    pub(crate) covered_fields: Vec<String>,
}

pub(super) struct IndexWork {
    pub(super) name: String,
    pub(super) inspected: u32,
    pub(super) exhausted: bool,
    pub(super) interval_count: u32,
    pub(super) composite_probe: bool,
}

/// Use the admitted statistics hint to order predicate discovery. Alternatives
/// can replace the first interval only with a provably smaller complete probe.
pub(crate) fn choose_index_candidates(
    plan: &DocumentPlan,
    first: Option<(String, Vec<String>, Vec<String>)>,
    preferred: Option<usize>,
    mut probe: impl FnMut(
        &str,
        FieldCondition<'_>,
        u32,
    ) -> Result<Option<(String, Vec<String>, Vec<String>)>>,
) -> Result<Option<IndexCandidates>> {
    let composite_probe = first.is_some();
    let mut selected = first.map(|(name, ids, covered_fields)| IndexCandidates {
        name,
        ids,
        inspected: 0,
        composite_probe,
        covered_fields,
    });
    let mut inspected = selected.as_ref().map_or(0, |best| best.ids.len() as u32);
    let preferred_condition = preferred.and_then(|position| plan.field_conditions().nth(position));
    for (field, condition) in preferred_condition.into_iter().chain(
        plan.field_conditions()
            .enumerate()
            .filter_map(|(position, condition)| (Some(position) != preferred).then_some(condition)),
    ) {
        let limit = selected
            .as_ref()
            .map_or(plan.index_candidate_budget(), |best| {
                (best.ids.len() as u32).min(ALTERNATIVE_PROBE_LIMIT)
            });
        if limit == 0 {
            break;
        }
        let Some((name, ids, covered_fields)) = probe(field, condition, limit)? else {
            continue;
        };
        inspected += ids.len() as u32;
        if selected.is_none() || ids.len() < limit as usize {
            selected = Some(IndexCandidates {
                name,
                ids,
                inspected: 0,
                composite_probe,
                covered_fields,
            });
        }
    }
    Ok(selected.map(|mut candidates| {
        candidates.inspected = inspected;
        candidates
    }))
}

struct DocumentIr {
    after: Option<String>,
    through: Option<String>,
    scan_limit: u32,
    predicates: Vec<Predicate>,
    selection: DocumentSelection,
}

impl DocumentIr {
    fn lower(query: DocumentQuery) -> Result<Self> {
        for id in [&query.after_id, &query.through_id].into_iter().flatten() {
            validate_name(id)?;
        }
        let predicate_count = query.filters.len().saturating_add(query.ranges.len());
        let max_scan = match query.select {
            DocumentSelection::GroupedAggregate { .. }
            | DocumentSelection::Statistics { .. }
            | DocumentSelection::ProjectedRecords { .. }
            | DocumentSelection::CoveredCount
                if !cfg!(feature = "advanced-document-query") =>
            {
                return Err(Error::Invalid("advanced document queries are disabled"));
            }
            DocumentSelection::FullAggregate { .. }
            | DocumentSelection::GroupedAggregate { .. }
            | DocumentSelection::Statistics { .. }
            | DocumentSelection::CoveredCount => MAX_AGGREGATE_SCAN,
            _ => MAX_SCAN,
        };
        if !(1..=max_scan).contains(&query.scan_limit) || predicate_count > MAX_FILTERS {
            return Err(Error::Invalid(
                "document query exceeds scan or filter limits",
            ));
        }

        let mut predicates = Vec::with_capacity(predicate_count);
        for DocumentEquality { field, value } in query.filters {
            validate_field(&field)?;
            predicates.push(Predicate::Equal {
                field,
                operand: Scalar::parse(value)?,
            });
        }
        for range in query.ranges {
            validate_field(&range.field)?;
            if range
                .min
                .iter()
                .chain(&range.max)
                .any(|n| !supported_number(n))
                || matches!((&range.min, &range.max), (None, None))
                || matches!((&range.min, &range.max), (Some(min), Some(max)) if compare_number(min, max).is_gt())
            {
                return Err(Error::Invalid("expected an ordered numeric document range"));
            }
            predicates.push(Predicate::NumericRange(range));
        }
        match &query.select {
            DocumentSelection::Records { limit }
            | DocumentSelection::IndexedRecords { limit }
            | DocumentSelection::ProjectedRecords { limit, .. }
                if !(1..=MAX_RESULTS).contains(limit) =>
            {
                return Err(Error::Invalid(
                    "document query returns one to eight records",
                ));
            }
            DocumentSelection::Aggregate {
                sum_field: Some(field),
            }
            | DocumentSelection::FullAggregate { field: Some(field) } => validate_field(field)?,
            DocumentSelection::GroupedAggregate {
                group_by,
                field,
                group_limit,
            } => {
                if group_by.is_empty() || !(1..=MAX_GROUPS).contains(group_limit) {
                    return Err(Error::Invalid("document grouping exceeds limits"));
                }
                validate_field_list(group_by, MAX_GROUP_FIELDS)?;
                if let Some(field) = field {
                    validate_field(field)?;
                }
            }
            DocumentSelection::Statistics { fields } => {
                validate_field_list(fields, MAX_STAT_FIELDS)?
            }
            DocumentSelection::ProjectedRecords { fields, .. } => {
                validate_field_list(fields, MAX_STAT_FIELDS)?
            }
            _ => {}
        }

        Ok(Self {
            after: query.after_id,
            through: query.through_id,
            scan_limit: query.scan_limit,
            predicates,
            selection: query.select,
        })
    }
}

/// Exact resource bounds from the selected plan. The scan bound includes its
/// one lookahead candidate and makes no estimate about collection cardinality.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct DocumentPlanDetails {
    pub(crate) access: DocumentAccess,
    pub(crate) max_candidates: u32,
}

pub(crate) struct DocumentPlan {
    query: DocumentIr,
    details: DocumentPlanDetails,
}

impl DocumentPlan {
    pub(crate) fn compile(query: DocumentQuery) -> Result<Self> {
        let query = DocumentIr::lower(query)?;
        let access = if matches!(
            (&query.after, &query.through),
            (Some(after), Some(through)) if after >= through
        ) {
            DocumentAccess::Empty
        } else if query.predicates.is_empty()
            && (matches!(
                query.selection,
                DocumentSelection::Aggregate { sum_field: None }
                    | DocumentSelection::FullAggregate { field: None }
                    | DocumentSelection::CoveredCount
            ) || matches!(&query.selection, DocumentSelection::Statistics { fields } if fields.is_empty()))
        {
            DocumentAccess::Keys
        } else {
            DocumentAccess::Documents
        };
        let max_candidates = if access == DocumentAccess::Empty {
            0
        } else {
            query.scan_limit + 1
        };
        Ok(Self {
            query,
            details: DocumentPlanDetails {
                access,
                max_candidates,
            },
        })
    }

    pub(crate) fn explain(&self) -> DocumentPlanDetails {
        self.details
    }

    pub(crate) fn after(&self) -> &str {
        self.query.after.as_deref().unwrap_or_default()
    }

    pub(crate) fn through(&self) -> Option<&str> {
        self.query.through.as_deref()
    }

    pub(crate) fn uses_indexes(&self) -> bool {
        matches!(
            self.query.selection,
            DocumentSelection::IndexedRecords { .. }
                | DocumentSelection::FullAggregate { .. }
                | DocumentSelection::GroupedAggregate { .. }
                | DocumentSelection::Statistics { .. }
                | DocumentSelection::ProjectedRecords { .. }
                | DocumentSelection::CoveredCount
        )
    }

    /// Prove every filter and every returned field from exact index keys.
    /// JSON numeric coercion, sparse nulls, and unconstrained values use the
    /// authoritative document path instead.
    pub(super) fn covered_projection(
        &self,
        indexed_fields: &[String],
    ) -> Option<serde_json::Map<String, Value>> {
        let fields: &[String] = match self.selection() {
            DocumentSelection::CoveredCount => &[],
            DocumentSelection::ProjectedRecords { fields, .. } => fields,
            _ => return None,
        };
        if self.query.predicates.len() != indexed_fields.len() {
            return None;
        }
        let mut values = serde_json::Map::new();
        for predicate in &self.query.predicates {
            let Predicate::Equal { field, operand } = predicate else {
                return None;
            };
            if !indexed_fields.contains(field) || values.contains_key(field) {
                return None;
            }
            let value = match operand {
                Scalar::Boolean(value) => Value::Bool(*value),
                Scalar::Text(value) => Value::String(value.clone()),
                _ => return None,
            };
            values.insert(field.clone(), value);
        }
        if fields.iter().any(|field| !values.contains_key(field)) {
            return None;
        }
        values.retain(|field, _| fields.contains(field));
        Some(values)
    }

    pub(crate) fn field_conditions(&self) -> impl Iterator<Item = (&str, FieldCondition<'_>)> {
        // A point lookup is a better starting hypothesis than a numeric
        // interval. Within each class retain request order.
        let points = self.query.predicates.iter().filter_map(|predicate| {
            let Predicate::Equal { field, operand } = predicate else {
                return None;
            };
            let condition = match operand {
                Scalar::Boolean(equality) => FieldCondition::Bool(*equality),
                Scalar::Text(equality) => FieldCondition::Text(equality),
                Scalar::Number(equality) => FieldCondition::Number {
                    min: Some(equality),
                    max: Some(equality),
                },
                Scalar::Null => return None,
            };
            Some((field.as_str(), condition))
        });
        let numeric = self.query.predicates.iter().filter_map(|predicate| {
            let Predicate::NumericRange(range) = predicate else {
                return None;
            };
            Some((
                range.field.as_str(),
                FieldCondition::Number {
                    min: range.min.as_ref(),
                    max: range.max.as_ref(),
                },
            ))
        });
        points.chain(numeric)
    }

    pub(crate) fn index_candidate_budget(&self) -> u32 {
        self.scan_limit().min(MAX_INDEX_CANDIDATES) + 1
    }

    fn total_index_candidate_budget(&self, composite_probe: bool) -> u32 {
        let first_is_composite = usize::from(composite_probe);
        self.index_candidate_budget()
            + (self.field_conditions().count() + first_is_composite).saturating_sub(1) as u32
                * ALTERNATIVE_PROBE_LIMIT.min(self.index_candidate_budget())
    }

    pub(crate) fn composite_enabled(&self) -> bool {
        cfg!(feature = "advanced-document-query") && self.query.predicates.len() >= 2
    }

    #[cfg(feature = "native-storage")]
    pub(crate) fn result_scratch_bytes(&self) -> usize {
        match self.selection() {
            DocumentSelection::ProjectedRecords { fields, limit } => {
                *limit as usize * (256 + fields.len() * 1280)
            }
            DocumentSelection::GroupedAggregate { group_limit, .. } => *group_limit as usize * 3072,
            DocumentSelection::Statistics { fields } => fields.len() * MAX_GROUPS as usize * 1536,
            _ => 0,
        }
    }

    pub(super) fn response_explanation(
        &self,
        inspected: u32,
        document_batches: u32,
        decoded_bytes: u64,
        complete: bool,
        index: Option<IndexWork>,
    ) -> Option<DocumentQueryExplanation> {
        if !self.uses_indexes() {
            return None;
        }
        let accessed_index = index.as_ref().is_some_and(|work| !work.exhausted);
        let fallback_reason = match &index {
            Some(work) if work.exhausted => Some("index_candidate_budget".into()),
            None if self.details.access != DocumentAccess::Empty
                && self.field_conditions().next().is_some() =>
            {
                Some("no_compatible_index".into())
            }
            _ => None,
        };
        let index_candidates = index.as_ref().map_or(0, |work| work.inspected);
        let composite_probe = index.as_ref().is_some_and(|work| work.composite_probe);
        Some(DocumentQueryExplanation {
            access: if accessed_index {
                DocumentAccess::FieldIndex
            } else {
                self.details.access
            },
            estimated_candidates: index
                .as_ref()
                .filter(|work| !work.exhausted)
                .map(|work| work.interval_count),
            index: index.map(|work| work.name),
            actual_candidates: inspected,
            candidate_budget: self.details.max_candidates,
            index_candidates,
            index_candidate_budget: if self.details.access != DocumentAccess::Empty
                && self.field_conditions().next().is_some()
            {
                self.total_index_candidate_budget(composite_probe)
            } else {
                0
            },
            document_batches,
            decoded_bytes,
            residual_predicates: self
                .query
                .predicates
                .iter()
                .map(|predicate| predicate.field().to_owned())
                .collect(),
            fallback_reason,
            optimizer_statistics: None,
            complete,
        })
    }

    pub(super) fn scan_limit(&self) -> u32 {
        self.query.scan_limit
    }

    pub(super) fn selection(&self) -> &DocumentSelection {
        &self.query.selection
    }

    pub(crate) fn matches(&self, body: &Value) -> bool {
        self.query.predicates.iter().all(|p| p.matches(body))
    }
}

pub(super) fn validate_field_list(fields: &[String], max: usize) -> Result<()> {
    if fields.len() > max || fields.iter().collect::<BTreeSet<_>>().len() != fields.len() {
        return Err(Error::Invalid(
            "document field list exceeds limits or repeats a field",
        ));
    }
    fields.iter().try_for_each(|field| validate_field(field))
}

fn supported_number(number: &Number) -> bool {
    number.is_i64() || number.is_f64()
}

pub(crate) fn validate_field(field: &str) -> Result<()> {
    if field.is_empty()
        || field.len() > 64
        || !field
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return Err(Error::Invalid("expected a simple top-level JSON field"));
    }
    Ok(())
}

pub(super) fn compare_number(a: &Number, b: &Number) -> Ordering {
    fn integer(number: &Number) -> Option<i128> {
        number
            .as_i64()
            .map(i128::from)
            .or_else(|| number.as_u64().map(i128::from))
    }

    fn integer_to_real(integer: i128, real: f64) -> Ordering {
        // Comparing an integer to the truncated real avoids rounding the integer
        // to Float64. Finite JSON document integers fit i64 or u64. Saturation at
        // the i128 limits still orders every such integer correctly.
        integer.cmp(&(real as i128)).then_with(|| {
            0.0_f64
                .partial_cmp(&real.fract())
                .expect("finite JSON number")
        })
    }

    match (integer(a), integer(b)) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(a), None) => integer_to_real(a, b.as_f64().expect("JSON real")),
        (None, Some(b)) => integer_to_real(b, a.as_f64().expect("JSON real")).reverse(),
        (None, None) => a
            .as_f64()
            .expect("JSON real")
            .partial_cmp(&b.as_f64().expect("JSON real"))
            .expect("finite JSON numbers"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn compile(query: Value) -> Result<DocumentPlan> {
        DocumentPlan::compile(serde_json::from_value(query).unwrap())
    }

    #[test]
    fn selects_empty_keys_or_documents_with_one_bounded_lookahead() {
        let empty = compile(json!({
            "after_id": "last",
            "through_id": "last",
            "scan_limit": 10,
            "select": {"kind": "records", "limit": 2}
        }))
        .unwrap();
        assert_eq!(
            empty.explain(),
            DocumentPlanDetails {
                access: DocumentAccess::Empty,
                max_candidates: 0,
            }
        );
        let keys = compile(json!({
            "after_id": "first",
            "through_id": "last",
            "scan_limit": 1024,
            "select": {"kind": "aggregate"}
        }))
        .unwrap();
        assert_eq!(keys.after(), "first");
        assert_eq!(keys.through(), Some("last"));
        assert_eq!(
            keys.explain(),
            DocumentPlanDetails {
                access: DocumentAccess::Keys,
                max_candidates: 1025,
            }
        );
        let documents = compile(json!({
            "scan_limit": 8,
            "filters": [{"field": "done", "value": true}],
            "select": {"kind": "aggregate"}
        }))
        .unwrap();
        assert_eq!(
            documents.explain(),
            DocumentPlanDetails {
                access: DocumentAccess::Documents,
                max_candidates: 9,
            }
        );
    }

    #[test]
    fn typed_predicates_preserve_null_and_exact_integer_real_boundaries() {
        let plan = compile(json!({
            "scan_limit": 8,
            "filters": [{"field": "nullable", "value": null}],
            "ranges": [{"field": "amount", "min": 9_007_199_254_740_993_i64}],
            "select": {"kind": "aggregate", "sum_field": "amount"}
        }))
        .unwrap();
        assert!(plan.matches(&json!({"nullable": null, "amount": 9_007_199_254_740_993_i64})));
        assert!(!plan.matches(&json!({"amount": 9_007_199_254_740_993_i64})));
        assert!(!plan.matches(&json!({"nullable": false, "amount": 9_007_199_254_740_993_i64})));
        assert!(!plan.matches(&json!({"nullable": null, "amount": 9_007_199_254_740_992.0})));
        assert!(matches!(
            compile(json!({
                "after_id": "last",
                "through_id": "last",
                "scan_limit": 8,
                "filters": [{"field": "nullable", "value": []}],
                "select": {"kind": "aggregate"}
            })),
            Err(Error::Invalid("expected a bounded scalar document filter"))
        ));
    }
}
