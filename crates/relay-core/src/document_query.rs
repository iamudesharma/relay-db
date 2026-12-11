//! Bounded, partition-scoped document queries shared by both storage backends.

use serde::{Deserialize, Serialize};
use serde_json::{Number, Value};

use crate::{PermitWork, Result, VersionedDocument, request_deadline::RequestDeadline};

use super::{SearchWork, Tenant, validate_name};

#[path = "document_query/execute.rs"]
mod execute;
#[cfg(feature = "advanced-document-query")]
#[path = "document_query/join.rs"]
pub mod join;
#[path = "document_query/optimizer_stats.rs"]
pub mod optimizer_stats;
#[path = "document_query/plan.rs"]
mod plan;
#[cfg(feature = "relayql")]
#[path = "document_query/relayql.rs"]
pub mod relayql;
#[path = "document_query/summary.rs"]
mod summary;

pub(crate) use execute::QueryPage;
#[cfg(all(feature = "sqlite-backend", feature = "optimizer-statistics"))]
pub(crate) use plan::validate_field;
pub(crate) use plan::{DocumentPlan, FieldCondition, IndexCandidates, choose_index_candidates};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentQuery {
    pub after_id: Option<String>,
    pub through_id: Option<String>,
    pub scan_limit: u32,
    #[serde(default)]
    pub filters: Vec<DocumentEquality>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ranges: Vec<DocumentRange>,
    pub select: DocumentSelection,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentEquality {
    pub field: String,
    pub value: Value,
}

/// Inclusive numeric interval. At least one endpoint must be supplied.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DocumentRange {
    pub field: String,
    pub min: Option<Number>,
    pub max: Option<Number>,
}

/// Wire types for named scalar bindings in prepared RelayQL predicates.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RelayQlParameterType {
    Null,
    Boolean,
    Number,
    Text,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DocumentSelection {
    Records {
        limit: u32,
    },
    Aggregate {
        sum_field: Option<String>,
    },
    IndexedRecords {
        limit: u32,
    },
    FullAggregate {
        field: Option<String>,
    },
    GroupedAggregate {
        group_by: Vec<String>,
        field: Option<String>,
        group_limit: u32,
    },
    Statistics {
        #[serde(default)]
        fields: Vec<String>,
    },
    ProjectedRecords {
        fields: Vec<String>,
        limit: u32,
    },
    CoveredCount,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DocumentQueryResult {
    pub scanned: u32,
    pub complete: bool,
    pub next_after: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan: Option<DocumentQueryExplanation>,
    #[serde(flatten)]
    pub data: DocumentQueryData,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DocumentAccess {
    Empty,
    Keys,
    Documents,
    FieldIndex,
    CoveringIndex,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DocumentQueryExplanation {
    pub access: DocumentAccess,
    pub index: Option<String>,
    pub estimated_candidates: Option<u32>,
    pub actual_candidates: u32,
    pub candidate_budget: u32,
    pub index_candidates: u32,
    pub index_candidate_budget: u32,
    pub document_batches: u32,
    pub decoded_bytes: u64,
    pub residual_predicates: Vec<String>,
    pub fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub optimizer_statistics: Option<optimizer_stats::OptimizerStatisticsPlan>,
    pub complete: bool,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct FullDocumentAggregate {
    pub count: u32,
    pub numeric_count: u32,
    pub sum: Option<f64>,
    pub min: Option<Number>,
    pub max: Option<Number>,
    pub avg: Option<f64>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
pub struct DocumentProjection {
    pub id: String,
    pub fields: serde_json::Map<String, Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum DocumentGroupKey {
    Missing,
    Null,
    Boolean(bool),
    Number(Number),
    Text(String),
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DocumentAggregateGroup {
    pub key: Vec<DocumentGroupKey>,
    pub values: FullDocumentAggregate,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DocumentFieldStatistics {
    pub field: String,
    pub scalar_rows: u32,
    pub missing_rows: u32,
    pub null_rows: u32,
    pub unsupported_rows: u32,
    pub distinct_scalars: u32,
    pub distinct_capped: bool,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DocumentQueryData {
    Records {
        records: Vec<VersionedDocument>,
    },
    Aggregate {
        count: u32,
        sum: Option<f64>,
        sum_values: u32,
    },
    FullAggregate {
        values: Option<FullDocumentAggregate>,
    },
    GroupedAggregate {
        groups: Option<Vec<DocumentAggregateGroup>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        incomplete_reason: Option<String>,
    },
    Statistics {
        version: u32,
        sampled_rows: u32,
        row_count: Option<u32>,
        fields: Vec<DocumentFieldStatistics>,
    },
    ProjectedRecords {
        records: Vec<DocumentProjection>,
    },
    CoveredCount {
        count: Option<u32>,
    },
}

impl Tenant<'_> {
    /// Read one bounded document page in ID order. Each call has its own shard snapshot.
    pub async fn query_documents(
        &self,
        collection: String,
        query: DocumentQuery,
    ) -> Result<DocumentQueryResult> {
        self.query_documents_guarded(
            collection,
            query,
            #[cfg(feature = "relayql")]
            None,
        )
        .await
    }

    async fn query_documents_guarded(
        &self,
        collection: String,
        query: DocumentQuery,
        #[cfg(feature = "relayql")] schema: Option<relayql::SchemaStamp>,
    ) -> Result<DocumentQueryResult> {
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        let plan = DocumentPlan::compile(query)?;
        let label = match plan.selection() {
            DocumentSelection::Records { .. }
            | DocumentSelection::IndexedRecords { .. }
            | DocumentSelection::ProjectedRecords { .. } => PermitWork::DocumentRecords,
            DocumentSelection::Aggregate { .. }
            | DocumentSelection::FullAggregate { .. }
            | DocumentSelection::GroupedAggregate { .. }
            | DocumentSelection::Statistics { .. }
            | DocumentSelection::CoveredCount => PermitWork::DocumentAggregate,
        };
        let permit = self.db.search_permit(SearchWork::Memory, label)?;
        let scope = self.scope.clone();
        let deadline = RequestDeadline::current();
        let lease = self.lease().await?;
        let reply = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _permit = permit;
                reader.query_documents(
                    &scope,
                    &collection,
                    &plan,
                    deadline,
                    #[cfg(feature = "relayql")]
                    schema,
                )
            }),
        )
        .await?;
        self.check_live()?;
        Ok(reply.take())
    }

    #[cfg(feature = "relayql")]
    pub async fn relayql_schema_stamp(&self, collection: String) -> Result<relayql::SchemaStamp> {
        self.authorize(false, Some(&collection))?;
        validate_name(&collection)?;
        let permit = self
            .db
            .search_permit(SearchWork::Memory, PermitWork::DocumentRecords)?;
        let scope = self.scope.clone();
        let deadline = RequestDeadline::current();
        let lease = self.lease().await?;
        let stamp = crate::worker::measure_permit_workers(
            permit.span(),
            lease.memory_reader.call(move |reader| {
                let _permit = permit;
                reader.relayql_schema_stamp(&scope, &collection, deadline)
            }),
        )
        .await?;
        self.check_live()?;
        Ok(stamp)
    }
}
