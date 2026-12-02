//! Bounded coalescing for live document watches on one database server.

use std::{
    collections::HashMap,
    hash::Hash,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use relay_core::{
    Error, EventFilter, EventPage, Result, StreamCursor, Tenant,
    reactive_documents::ReactivePredicate,
};
use serde::Serialize;
use tokio::sync::OnceCell;

const MAX_KEYS: usize = 128;
const PROJECTION_REUSE: Duration = Duration::from_secs(1);

#[derive(Default)]
pub(crate) struct Counters {
    replay_reads: AtomicU64,
    replay_reuses: AtomicU64,
    replay_capacity_fallbacks: AtomicU64,
    projection_reads: AtomicU64,
    projection_reuses: AtomicU64,
    projection_capacity_fallbacks: AtomicU64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReactiveSharingMetrics {
    pub replay_reads: u64,
    pub replay_reuses: u64,
    pub replay_capacity_fallbacks: u64,
    pub projection_reads: u64,
    pub projection_reuses: u64,
    pub projection_capacity_fallbacks: u64,
}

impl Counters {
    pub(crate) fn snapshot(&self) -> ReactiveSharingMetrics {
        ReactiveSharingMetrics {
            replay_reads: self.replay_reads.load(Relaxed),
            replay_reuses: self.replay_reuses.load(Relaxed),
            replay_capacity_fallbacks: self.replay_capacity_fallbacks.load(Relaxed),
            projection_reads: self.projection_reads.load(Relaxed),
            projection_reuses: self.projection_reuses.load(Relaxed),
            projection_capacity_fallbacks: self.projection_capacity_fallbacks.load(Relaxed),
        }
    }
}

#[derive(Hash, PartialEq, Eq)]
struct Boundary {
    tenant: String,
    partition: String,
    collection: String,
    shard: relay_core::ShardId,
    route_shard: relay_core::ShardId,
    generation: String,
    stream: String,
    sequence: i64,
}

impl Boundary {
    fn new(tenant: &Tenant<'_>, collection: &str, cursor: &StreamCursor) -> Self {
        Self {
            tenant: tenant.id().into(),
            partition: tenant.partition_id().into(),
            collection: collection.into(),
            shard: cursor.shard_id,
            route_shard: tenant.shard_id(),
            generation: cursor.generation.clone(),
            stream: cursor.stream_id.clone(),
            sequence: cursor.sequence,
        }
    }
}

#[derive(Hash, PartialEq, Eq)]
struct ProjectionKey {
    at: Boundary,
    query: String,
    ordered_ids: Vec<String>,
}

pub(super) struct ProjectionProbe<'a> {
    pub(super) collection: &'a str,
    pub(super) predicate: &'a ReactivePredicate,
    pub(super) fingerprint: &'a str,
    pub(super) cursor: StreamCursor,
    pub(super) ids: Vec<String>,
}

struct Completed<T> {
    at: Instant,
    value: T,
}

impl<T> Completed<T> {
    fn new(value: T) -> Self {
        Self {
            at: Instant::now(),
            value,
        }
    }
}

type Flight<T> = Arc<OnceCell<Completed<T>>>;

struct Flights<K, T>(Mutex<HashMap<K, Flight<T>>>);

impl<K, T> Default for Flights<K, T> {
    fn default() -> Self {
        Self(Mutex::new(HashMap::new()))
    }
}

impl<K: Eq + Hash, T> Flights<K, T> {
    fn enter(&self, key: K, reuse_for: Duration, reuses: &AtomicU64) -> Option<Flight<T>> {
        let reusable = |flight: &Flight<T>| match flight.get() {
            Some(done) => done.at.elapsed() < reuse_for,
            None => Arc::strong_count(flight) > 1,
        };
        let mut entries = self.0.lock().expect("reactive flight registry poisoned");
        if let Some(active) = entries.get(&key).filter(|entry| reusable(entry)) {
            reuses.fetch_add(1, Relaxed);
            return Some(Arc::clone(active));
        }
        entries.retain(|_, entry| reusable(entry));
        if entries.len() >= MAX_KEYS {
            return None;
        }
        Some(Arc::clone(entries.entry(key).or_default()))
    }
}

#[derive(Default)]
pub(crate) struct Evaluation {
    replays: Flights<(Boundary, String, u32), EventPage>,
    projections: Flights<ProjectionKey, Option<Vec<Option<i64>>>>,
}

impl Evaluation {
    pub(super) async fn wait_page(
        &self,
        stats: &Counters,
        tenant: &Tenant<'_>,
        collection: &str,
        cursor: StreamCursor,
        page_size: u32,
    ) -> Result<EventPage> {
        self.wait_filtered_page(
            stats,
            tenant,
            EventFilter {
                collection: Some(collection.into()),
                ..EventFilter::default()
            },
            cursor,
            page_size,
        )
        .await
    }

    /// Share only a fully specified filter at the same admitted replay boundary.
    pub(crate) async fn wait_filtered_page(
        &self,
        stats: &Counters,
        tenant: &Tenant<'_>,
        filter: EventFilter,
        cursor: StreamCursor,
        page_size: u32,
    ) -> Result<EventPage> {
        let collection = filter
            .collection
            .as_deref()
            .ok_or(Error::Invalid("shared replay requires a collection"))?;
        tenant.authorize_reactive_collection(collection)?;
        let key = (
            Boundary::new(tenant, collection, &cursor),
            filter.fingerprint()?,
            page_size,
        );
        let read = || {
            stats.replay_reads.fetch_add(1, Relaxed);
            tenant.wait_events(cursor, filter.clone(), page_size)
        };
        // A future replay call must run the live retention check again. Each
        // joined caller retains only the result of the flight it entered.
        let Some(active) = self
            .replays
            .enter(key, Duration::ZERO, &stats.replay_reuses)
        else {
            stats.replay_capacity_fallbacks.fetch_add(1, Relaxed);
            return read().await;
        };
        let result = active
            .get_or_try_init(|| async { read().await.map(Completed::new) })
            .await?;
        tenant.authorize_reactive_collection(collection)?;
        Ok(result.value.clone())
    }

    pub(super) async fn versions(
        &self,
        stats: &Counters,
        tenant: &Tenant<'_>,
        probe: ProjectionProbe<'_>,
    ) -> Result<Option<Vec<Option<i64>>>> {
        let ProjectionProbe {
            collection,
            predicate,
            fingerprint,
            cursor,
            ids,
        } = probe;
        tenant.authorize_reactive_collection(collection)?;
        let key = ProjectionKey {
            at: Boundary::new(tenant, collection, &cursor),
            query: fingerprint.into(),
            ordered_ids: ids.clone(),
        };
        let Some(active) = self
            .projections
            .enter(key, PROJECTION_REUSE, &stats.projection_reuses)
        else {
            stats.projection_capacity_fallbacks.fetch_add(1, Relaxed);
            return Ok(None);
        };
        // A failing or cancelled initializer leaves the cell empty. Another
        // watcher can then use its own credential and deadline to finish it.
        let result = active
            .get_or_try_init(|| async {
                stats.projection_reads.fetch_add(1, Relaxed);
                match tenant
                    .reactive_versions(collection.into(), predicate.clone(), cursor, ids)
                    .await
                {
                    Ok(value) => Ok(Completed::new(value)),
                    Err(Error::Overloaded) => Ok(Completed::new(None)),
                    Err(error) => Err(error),
                }
            })
            .await?;
        tenant.authorize_reactive_collection(collection)?;
        Ok(result.value.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_flights_reclaim_abandoned_and_completed_entries() {
        let flights = Flights::<usize, u8>::default();
        let reused = AtomicU64::new(0);
        let mut active: Vec<_> = (0..MAX_KEYS)
            .map(|key| flights.enter(key, Duration::ZERO, &reused).unwrap())
            .collect();
        assert!(flights.enter(MAX_KEYS, Duration::ZERO, &reused).is_none());
        let first = flights.enter(0, Duration::ZERO, &reused).unwrap();
        assert!(Arc::ptr_eq(&first, &active[0]));
        assert_eq!(reused.load(Relaxed), 1);
        assert!(first.set(Completed::new(42)).is_ok());
        let refreshed = flights.enter(0, Duration::ZERO, &reused).unwrap();
        assert!(!Arc::ptr_eq(&first, &refreshed));
        drop(active.pop());
        assert!(flights.enter(MAX_KEYS, Duration::ZERO, &reused).is_some());
    }

    #[tokio::test]
    async fn a_failed_initializer_does_not_publish_its_error_to_other_waiters() {
        let flights = Flights::<u8, u8>::default();
        let reused = AtomicU64::new(0);
        let first = flights.enter(0, PROJECTION_REUSE, &reused).unwrap();
        let joined = flights.enter(0, PROJECTION_REUSE, &reused).unwrap();
        let failure = first
            .get_or_try_init(|| async { Err(Error::Unauthorized) })
            .await;
        assert!(matches!(failure, Err(Error::Unauthorized)));
        assert!(joined.get().is_none());
        let repaired = joined.get_or_init(|| async { Completed::new(55) }).await;
        let reused_entry = flights.enter(0, PROJECTION_REUSE, &reused).unwrap();
        assert_eq!(repaired.value, 55);
        assert!(Arc::ptr_eq(&reused_entry, &joined));
        assert_eq!(reused.load(Relaxed), 2);
    }
}
