use serde::{Deserialize, Serialize};
use std::time::Instant;

/// Local embedded observations from a persistent-memory recall. The service
/// protocol does not serialize these diagnostics.
#[derive(Debug, Default, Serialize)]
pub struct MemoryRecallDiagnostics {
    pub discovery: MemoryDiscoveryDiagnostics,
    pub decode_ms: f64,
    pub eligibility_ms: f64,
    pub evidence_ms: f64,
    pub similarity_ms: f64,
    pub ranking_ms: f64,
    pub response_ms: f64,
    pub assemble_ms: f64,
    pub revision_rejected: usize,
    pub filter_rejected: usize,
    pub source_rejected: usize,
    pub candidates: Vec<MemoryCandidateDiagnostic>,
    #[serde(skip)]
    pub(crate) context_source_epoch: Option<crate::StreamCursor>,
}

#[derive(Debug, Default, Serialize)]
pub struct MemoryDiscoveryDiagnostics {
    pub plan: &'static str,
    pub posting_lists: usize,
    pub posting_rows: usize,
    pub storage_reads: usize,
    pub storage_ms: f64,
    pub worker_queue_ms: f64,
    pub snapshot_open_ms: f64,
    pub discovery_ms: f64,
    pub hydrate_ms: f64,
    pub hydrated_rows: usize,
    pub hydration_keys: usize,
    pub hydration_batches: usize,
    pub coordinate_probes: usize,
    pub projected_rows: usize,
    pub compact_rows_scored: usize,
    pub compact_encoded_bytes: usize,
    pub compact_covered: bool,
    pub compact_cutoff: Option<&'static str>,
    pub disk_index: Option<&'static str>,
    pub disk_rows_scored: usize,
    pub disk_bytes_read: u64,
    pub disk_scan_ms: f64,
    pub disk_frame_bytes: u64,
    pub disk_read_ms: f64,
    pub disk_integrity_ms: f64,
    pub disk_candidate_work_ms: f64,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub context_sources: Vec<ContextSourceDiagnostics>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextCandidateSource {
    Graph,
    Semantic,
    Lexical,
    Structured,
}

impl ContextCandidateSource {
    pub(super) const fn bit(self) -> u8 {
        1 << self as u8
    }
}

/// Discovery plans and counts after temporal, source and collection checks.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ContextSourceDiagnostics {
    pub source: ContextCandidateSource,
    pub plan: String,
    pub candidate_budget: usize,
    pub eligible_candidates: usize,
    pub discovery_complete: bool,
    pub discovery_ms: f64,
}

/// Rejected revisions, filters and evidence contribute counts only. Candidate
/// IDs appear here after authenticated source and visibility checks.
#[derive(Debug, Serialize)]
pub struct MemoryCandidateDiagnostic {
    pub id: String,
    pub version: u64,
    pub similarity: Option<f64>,
    pub fate: &'static str,
}

pub(super) fn millis(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}
