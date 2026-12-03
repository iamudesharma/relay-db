use std::time::Duration;

use serde::Serialize;

const BOUNDS: [u64; 13] = [
    10, 25, 50, 100, 250, 500, 1_000, 2_000, 5_000, 10_000, 50_000, 250_000, 1_000_000,
];

/// Lifetime refusals at the shared foreground and isolated build permits.
#[derive(Clone, Copy, Debug, Default, Serialize)]
pub struct SearchAdmissionMetrics {
    pub memory_refused: u64,
    pub graph_refused: u64,
    pub retrieval_refused: u64,
    pub maintenance_refused: u64,
    pub knowledge_context_refused: u64,
}

/// Charged payload held by the queued or running shard writers across the database.
#[derive(Clone, Copy, Debug, Serialize)]
pub struct WriteBudgetMetrics {
    pub regular_limit: usize,
    pub regular_reserved: usize,
    /// Bulk writes consume both this quota and the regular quota.
    pub bulk_limit: usize,
    pub bulk_reserved: usize,
    pub voice_limit: usize,
    pub voice_reserved: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct LatencyHistogram {
    counts: [u64; BOUNDS.len() + 1],
    samples: u64,
    max_us: u64,
}

impl LatencyHistogram {
    pub fn record(&mut self, elapsed: Duration) {
        let us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        self.counts[BOUNDS.partition_point(|&bound| bound < us)] += 1;
        self.samples += 1;
        self.max_us = self.max_us.max(us);
    }

    pub fn samples(&self) -> u64 {
        self.samples
    }

    pub fn percentile_upper_us(&self, percentile: u64) -> Option<u64> {
        if self.samples == 0 || !(1..=100).contains(&percentile) {
            return None;
        }
        let rank = (u128::from(self.samples) * u128::from(percentile)).div_ceil(100) as u64;
        let mut seen = 0;
        for (index, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return Some(
                    BOUNDS
                        .get(index)
                        .copied()
                        .unwrap_or(self.max_us)
                        .min(self.max_us),
                );
            }
        }
        None
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct DocumentGroupMetrics {
    pub scheduler_groups: u64,
    pub scheduler_requests: u64,
    pub failed_requests: u64,
    pub wall_ns: u64,
    pub native_barriers: u64,
    pub native_transactions: u64,
    pub native_wal_append_ns: u64,
    pub native_wal_sync_ns: u64,
    pub native_data_syncs: u64,
    pub native_total_wal_syncs: u64,
    pub native_data_sync_ns: u64,
    pub native_prepare_ns: u64,
    pub native_publish_ns: u64,
    pub native_ambiguous_groups: u64,
    pub native_preparation_rejections: u64,
}

impl DocumentGroupMetrics {
    pub(crate) fn merge(&mut self, other: &Self) {
        self.scheduler_groups += other.scheduler_groups;
        self.scheduler_requests += other.scheduler_requests;
        self.failed_requests += other.failed_requests;
        self.wall_ns += other.wall_ns;
        self.native_barriers += other.native_barriers;
        self.native_transactions += other.native_transactions;
        self.native_wal_append_ns += other.native_wal_append_ns;
        self.native_wal_sync_ns += other.native_wal_sync_ns;
        self.native_data_syncs += other.native_data_syncs;
        self.native_total_wal_syncs += other.native_total_wal_syncs;
        self.native_data_sync_ns += other.native_data_sync_ns;
        self.native_prepare_ns += other.native_prepare_ns;
        self.native_publish_ns += other.native_publish_ns;
        self.native_ambiguous_groups += other.native_ambiguous_groups;
        self.native_preparation_rejections += other.native_preparation_rejections;
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct WriteQueueMetrics {
    pub admitted: u64,
    pub rejected: u64,
    pub byte_budget_rejected: u64,
    pub expired_before_execution: u64,
    pub realtime_depth: usize,
    pub bulk_depth: usize,
    pub voice_depth: usize,
    pub wait: LatencyHistogram,
    pub document_groups: DocumentGroupMetrics,
    /// Times measured together for the slowest scheduler group in this shard.
    pub slowest_document_group: DocumentGroupMetrics,
    pub acknowledgement: LatencyHistogram,
}

impl WriteQueueMetrics {
    pub(crate) fn add_previous(&mut self, previous: &Self) {
        self.document_groups.merge(&previous.document_groups);
        if previous.slowest_document_group.wall_ns > self.slowest_document_group.wall_ns {
            self.slowest_document_group
                .clone_from(&previous.slowest_document_group);
        }
        self.acknowledgement.samples += previous.acknowledgement.samples;
        self.acknowledgement.max_us = self
            .acknowledgement
            .max_us
            .max(previous.acknowledgement.max_us);
        for (count, prior) in self
            .acknowledgement
            .counts
            .iter_mut()
            .zip(previous.acknowledgement.counts)
        {
            *count += prior;
        }
        self.admitted += previous.admitted;
        self.rejected += previous.rejected;
        self.byte_budget_rejected += previous.byte_budget_rejected;
        self.expired_before_execution += previous.expired_before_execution;
        self.wait.samples += previous.wait.samples;
        self.wait.max_us = self.wait.max_us.max(previous.wait.max_us);
        for (count, prior) in self.wait.counts.iter_mut().zip(previous.wait.counts) {
            *count += prior;
        }
    }
}

/// Durations from one authenticated native point read, including worker dispatch and reply.
#[cfg(feature = "native-storage")]
#[derive(Clone, Copy, Debug)]
pub struct NativeReadTiming {
    pub lease: Duration,
    pub dispatch: Duration,
    pub kernel: relay_storage_native::ReadProfile,
    pub decode: Duration,
    pub reply: Duration,
}
