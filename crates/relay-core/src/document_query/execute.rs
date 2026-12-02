//! Accumulate one ordered page under the plan's scan and result bounds.

use std::collections::{BTreeMap, btree_map::Entry};

use super::{
    DocumentAccess, DocumentAggregateGroup, DocumentGroupKey, DocumentPlan, DocumentProjection,
    DocumentQueryData, DocumentQueryResult, DocumentSelection, IndexCandidates,
    plan::IndexWork,
    summary::{Aggregate, FieldSample},
    validate_name,
};
use crate::{Document, Error, Result, VersionedDocument, request_deadline::RequestDeadline};
use serde_json::Value;

pub(super) fn project_fields(
    body: &Value,
    fields: &[String],
) -> Result<serde_json::Map<String, Value>> {
    fields
        .iter()
        .filter_map(|name| body.get(name).map(|value| (name, value)))
        .map(|(name, value)| {
            if value.is_array()
                || value.is_object()
                || value.as_str().is_some_and(|s| s.len() > 1024)
            {
                return Err(Error::Invalid("projection requires bounded scalar fields"));
            }
            Ok((name.clone(), value.clone()))
        })
        .collect()
}

/// Consume the same ordered candidate sequence on either backend. The first
/// candidate past a page budget is a lookahead and never advances the cursor.
pub(crate) struct QueryPage<'a> {
    plan: &'a DocumentPlan,
    deadline: Option<&'a RequestDeadline>,
    scanned: u32,
    last: Option<String>,
    records: Vec<VersionedDocument>,
    projections: Vec<DocumentProjection>,
    cover: Option<serde_json::Map<String, Value>>,
    aggregate: Aggregate,
    groups: BTreeMap<Vec<DocumentGroupKey>, Aggregate>,
    group_incomplete: Option<&'static str>,
    samples: Vec<FieldSample>,
    document_batches: u32,
    decoded_bytes: u64,
    index: Option<IndexWork>,
    #[cfg(feature = "optimizer-statistics")]
    optimizer_statistics: Option<super::optimizer_stats::OptimizerStatisticsPlan>,
}

impl<'a> QueryPage<'a> {
    pub(crate) fn new(plan: &'a DocumentPlan, deadline: Option<&'a RequestDeadline>) -> Self {
        Self {
            plan,
            deadline,
            scanned: 0,
            last: None,
            records: Vec::new(),
            projections: Vec::new(),
            cover: None,
            aggregate: Aggregate::default(),
            groups: BTreeMap::new(),
            group_incomplete: None,
            samples: match plan.selection() {
                DocumentSelection::Statistics { fields } => {
                    fields.iter().map(|_| FieldSample::default()).collect()
                }
                _ => Vec::new(),
            },
            document_batches: 0,
            decoded_bytes: 0,
            index: None,
            #[cfg(feature = "optimizer-statistics")]
            optimizer_statistics: None,
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
        self.deadline.map_or(Ok(()), RequestDeadline::check)
    }

    pub(crate) fn needs_candidate(&self) -> bool {
        self.group_incomplete.is_none()
            && self.scanned < self.plan.scan_limit()
            && !matches!(
                self.plan.selection(),
                DocumentSelection::Records { limit } | DocumentSelection::IndexedRecords { limit }
                    if self.records.len() == *limit as usize
            )
            && !matches!(self.plan.selection(), DocumentSelection::ProjectedRecords { limit, .. }
                if self.projections.len() == *limit as usize)
    }

    #[cfg(feature = "native-storage")]
    pub(crate) fn fetch_count(&self, chunk: usize) -> usize {
        if self.needs_candidate() {
            ((self.plan.scan_limit() - self.scanned) as usize + 1).min(chunk)
        } else {
            1
        }
    }

    pub(crate) fn use_index(
        &mut self,
        mut candidates: IndexCandidates,
    ) -> Result<Option<Vec<String>>> {
        self.check()?;
        let exhausted = candidates.ids.len() as u32 >= self.plan.index_candidate_budget();
        self.index = Some(IndexWork {
            name: candidates.name,
            inspected: candidates.inspected,
            exhausted,
            interval_count: candidates.ids.len() as u32,
            composite_probe: candidates.composite_probe,
        });
        if exhausted {
            // Index order is by field value first. Only a fully inspected
            // interval can safely yield a primary-ID cursor.
            return Ok(None);
        }
        for id in &candidates.ids {
            validate_name(id).map_err(|_| Error::Layout("invalid indexed document ID".into()))?;
        }
        candidates.ids.retain(|id| {
            id.as_str() > self.plan.after()
                && self.plan.through().is_none_or(|end| id.as_str() <= end)
        });
        candidates.ids.sort_unstable();
        if candidates.ids.windows(2).any(|ids| ids[0] == ids[1]) {
            return Err(Error::Layout("duplicate field-index posting".into()));
        }
        self.cover = self.plan.covered_projection(&candidates.covered_fields);
        Ok(Some(candidates.ids))
    }

    pub(crate) fn consume_index_only(&mut self, ids: &[String]) -> Result<Option<bool>> {
        let Some(fields) = &self.cover else {
            return Ok(None);
        };
        for id in ids {
            self.check()?;
            if !self.needs_candidate() {
                return Ok(Some(false));
            }
            self.scanned += 1;
            self.last = Some(id.clone());
            if matches!(
                self.plan.selection(),
                DocumentSelection::ProjectedRecords { .. }
            ) {
                self.projections.push(DocumentProjection {
                    id: id.clone(),
                    fields: fields.clone(),
                });
            } else {
                self.aggregate.count += 1;
            }
        }
        Ok(Some(true))
    }

    pub(crate) fn note_document_batch(&mut self) {
        self.document_batches += 1;
    }

    #[cfg(feature = "optimizer-statistics")]
    pub(crate) fn note_optimizer_statistics(
        &mut self,
        statistics: super::optimizer_stats::OptimizerStatisticsPlan,
    ) {
        self.optimizer_statistics = Some(statistics);
    }

    /// Returns whether the decoded candidate is kept in the response.
    pub(crate) fn push(
        &mut self,
        id: &str,
        decode: impl FnOnce() -> Result<(i64, Value, usize)>,
    ) -> Result<bool> {
        self.scanned += 1;
        self.last = Some(id.to_owned());
        if self.plan.explain().access == DocumentAccess::Keys {
            self.aggregate.count += 1;
            return Ok(false);
        }
        let (version, body, bytes) = decode()?;
        self.decoded_bytes += bytes as u64;
        if !self.plan.matches(&body) {
            return Ok(false);
        }
        match self.plan.selection() {
            DocumentSelection::Records { .. } | DocumentSelection::IndexedRecords { .. } => {
                self.records.push(VersionedDocument {
                    document: Document {
                        id: id.to_owned(),
                        body,
                    },
                    version,
                });
                Ok(true)
            }
            DocumentSelection::Aggregate { sum_field }
            | DocumentSelection::FullAggregate { field: sum_field } => {
                self.aggregate.add(
                    sum_field.as_ref().and_then(|field| body.get(field)),
                    matches!(
                        self.plan.selection(),
                        DocumentSelection::FullAggregate { .. }
                    ),
                )?;
                Ok(false)
            }
            DocumentSelection::GroupedAggregate {
                group_by,
                field,
                group_limit,
            } => {
                let key: Option<Vec<_>> = group_by
                    .iter()
                    .map(|name| DocumentGroupKey::from_value(body.get(name)))
                    .collect();
                let Some(key) = key else {
                    self.group_incomplete = Some("group_key_outside_scalar_budget");
                    return Ok(false);
                };
                let at_limit = self.groups.len() >= *group_limit as usize;
                match self.groups.entry(key) {
                    Entry::Vacant(_) if at_limit => self.group_incomplete = Some("group_limit"),
                    entry => entry
                        .or_default()
                        .add(field.as_ref().and_then(|name| body.get(name)), true)?,
                }
                Ok(false)
            }
            DocumentSelection::Statistics { fields } => {
                self.aggregate.count += 1;
                for (field, sample) in fields.iter().zip(&mut self.samples) {
                    sample.add(body.get(field));
                }
                Ok(false)
            }
            DocumentSelection::ProjectedRecords { fields, .. } => {
                self.projections.push(DocumentProjection {
                    id: id.to_owned(),
                    fields: project_fields(&body, fields)?,
                });
                Ok(false)
            }
            DocumentSelection::CoveredCount => {
                self.aggregate.count += 1;
                Ok(false)
            }
        }
    }

    pub(crate) fn finish(self, complete: bool) -> Result<DocumentQueryResult> {
        self.check()?;
        let complete = complete && self.group_incomplete.is_none();
        let full = matches!(
            self.plan.selection(),
            DocumentSelection::FullAggregate { .. }
                | DocumentSelection::GroupedAggregate { .. }
                | DocumentSelection::Statistics { .. }
                | DocumentSelection::CoveredCount
        );
        let explanation = self
            .plan
            .response_explanation(
                self.scanned,
                self.document_batches,
                self.decoded_bytes,
                complete,
                self.index,
            )
            .map(|mut explanation| {
                if self.cover.is_some() {
                    explanation.access = DocumentAccess::CoveringIndex;
                    explanation.residual_predicates.clear();
                }
                explanation
            });
        #[cfg(feature = "optimizer-statistics")]
        let explanation = explanation.map(|mut explanation| {
            explanation.optimizer_statistics = self.optimizer_statistics;
            explanation
        });
        Ok(DocumentQueryResult {
            scanned: self.scanned,
            complete,
            next_after: if complete || full { None } else { self.last },
            plan: explanation,
            data: match self.plan.selection() {
                DocumentSelection::Records { .. } | DocumentSelection::IndexedRecords { .. } => {
                    DocumentQueryData::Records {
                        records: self.records,
                    }
                }
                DocumentSelection::Aggregate { .. } => DocumentQueryData::Aggregate {
                    count: self.aggregate.count,
                    sum: (self.aggregate.numeric_count != 0).then_some(self.aggregate.sum),
                    sum_values: self.aggregate.numeric_count,
                },
                DocumentSelection::FullAggregate { .. } => DocumentQueryData::FullAggregate {
                    values: complete.then(|| self.aggregate.values()),
                },
                DocumentSelection::GroupedAggregate { .. } => DocumentQueryData::GroupedAggregate {
                    groups: complete.then(|| {
                        self.groups
                            .into_iter()
                            .map(|(key, aggregate)| DocumentAggregateGroup {
                                key,
                                values: aggregate.values(),
                            })
                            .collect()
                    }),
                    incomplete_reason: (!complete)
                        .then(|| self.group_incomplete.unwrap_or("scan_limit").to_owned()),
                },
                DocumentSelection::Statistics { fields } => DocumentQueryData::Statistics {
                    version: 1,
                    sampled_rows: self.aggregate.count,
                    row_count: complete.then_some(self.aggregate.count),
                    fields: fields
                        .iter()
                        .cloned()
                        .zip(self.samples)
                        .map(|(field, sample)| sample.values(field))
                        .collect(),
                },
                DocumentSelection::ProjectedRecords { .. } => DocumentQueryData::ProjectedRecords {
                    records: self.projections,
                },
                DocumentSelection::CoveredCount => DocumentQueryData::CoveredCount {
                    count: complete.then_some(self.aggregate.count),
                },
            },
        })
    }
}
