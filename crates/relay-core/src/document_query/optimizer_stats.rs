//! Bounded optimizer statistics for one authorized collection snapshot.

use serde::{Deserialize, Serialize};

pub(crate) const NAMESPACE: &str = "\0relay-optimizer/v1/";

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizerStatisticsStatus {
    Unavailable,
    Stale,
    Ready,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OptimizerStatisticsReason {
    Missing,
    Invalid,
    UnsupportedFormat,
    SourceWatermarkChanged,
    IndexDeclarationsChanged,
    BoundedSample,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct OptimizerStatisticsPlan {
    pub status: OptimizerStatisticsStatus,
    pub generation: Option<i64>,
    pub row_count: Option<u32>,
    pub sampled_rows: Option<u32>,
    pub suggested_first_index: Option<String>,
    pub first_probe_estimated_rows: Option<u32>,
    pub reason: Option<OptimizerStatisticsReason>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct OptimizerIndexStatistics {
    pub index: String,
    pub fields: Vec<String>,
    pub sampled_entries: u32,
    pub entries: Option<u32>,
    pub prefix_distinct_estimates: Vec<u32>,
    pub coverage: Option<f64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct OptimizerStatistics {
    /// The persisted document revision of this collection's statistics.
    pub generation: i64,
    pub format: u8,
    pub source_sequence: i64,
    pub sampled_rows: u32,
    pub row_count: Option<u32>,
    pub indexes: Vec<OptimizerIndexStatistics>,
}

#[cfg(feature = "optimizer-statistics")]
pub(crate) use enabled::{
    Declaration, MAX_INDEXES, Sample, ScalarType, StatisticsRead, candidate_preference, collect,
};

#[cfg(feature = "optimizer-statistics")]
pub(crate) fn namespace(collection: &str) -> String {
    format!("{NAMESPACE}{collection}")
}

#[cfg(feature = "optimizer-statistics")]
pub(crate) const RECORD_ID: &str = "statistics";

#[cfg(feature = "optimizer-statistics")]
mod enabled {
    use std::collections::BTreeMap;

    use serde_json::{Number, Value};
    use sha2::{Digest, Sha256};

    use super::*;
    use crate::database::{SearchWork, Tenant, validate_name};
    use crate::document_query::{DocumentPlan, FieldCondition};
    use crate::{
        Document, Error, Mutation, PermitWork, Result, StreamCursor, VersionedDocument,
        WritePriority, request_deadline::RequestDeadline, storage::DocumentSnapshot,
    };

    const FORMAT: u8 = 1;
    const MAX_ROWS: u32 = 4_096;
    const PAGE_ROWS: u32 = 16;
    pub(crate) const MAX_INDEXES: usize = 8;
    const MAX_DISTINCT: usize = 128;
    const MAX_FREQUENCIES: usize = 16;

    #[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
    pub(crate) enum ScalarType {
        Bool,
        Text,
        Number,
        Signed,
        Unsigned,
    }

    impl ScalarType {
        fn numeric(self, number: &Number) -> Option<u64> {
            let value = match self {
                Self::Number => number.as_f64()?,
                Self::Signed => number.as_i64()? as f64,
                Self::Unsigned => number.as_u64()? as f64,
                _ => return None,
            };
            Some(if value == 0.0 { 0 } else { value.to_bits() })
        }

        fn encode(self, value: &Value) -> Option<u64> {
            match (self, value) {
                (Self::Bool, Value::Bool(value)) => Some(u64::from(*value)),
                (Self::Text, Value::String(value)) => Some(hash(value.as_bytes())),
                (_, Value::Number(value)) => self.numeric(value),
                _ => None,
            }
        }

        fn estimate_key(self, condition: FieldCondition<'_>) -> Option<u64> {
            match (self, condition) {
                (Self::Bool, FieldCondition::Bool(value)) => Some(u64::from(value)),
                (Self::Text, FieldCondition::Text(value)) => Some(hash(value.as_bytes())),
                (
                    _,
                    FieldCondition::Number {
                        min: Some(min),
                        max: Some(max),
                    },
                ) if min == max => self.numeric(min),
                _ => None,
            }
        }
    }

    fn hash(bytes: &[u8]) -> u64 {
        let digest = Sha256::digest(bytes);
        u64::from_le_bytes(digest[..8].try_into().expect("fixed digest prefix"))
    }

    #[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
    pub(crate) struct Declaration {
        pub(crate) name: String,
        pub(crate) fields: Vec<(String, ScalarType)>,
        pub(crate) identity: u64,
    }

    impl Declaration {
        pub(crate) fn new(
            name: String,
            fields: Vec<(String, ScalarType)>,
            identity: &[u8],
        ) -> Self {
            Self {
                name,
                fields,
                identity: hash(identity),
            }
        }
    }

    #[derive(Default)]
    struct FrequencySample {
        counts: BTreeMap<u64, u32>,
        bitmap: [u64; 8],
        capped: bool,
    }

    impl FrequencySample {
        fn add(&mut self, key: u64) {
            let bit = hash(&key.to_le_bytes()) as usize % 512;
            self.bitmap[bit / 64] |= 1 << (bit % 64);
            if let Some(count) = self.counts.get_mut(&key) {
                *count += 1;
            } else if self.counts.len() < MAX_DISTINCT {
                self.counts.insert(key, 1);
            } else {
                self.capped = true;
            }
        }

        fn finish(self, entries: u32) -> Prefix {
            let occupied: u32 = self.bitmap.iter().map(|word| word.count_ones()).sum();
            let distinct = if self.capped && occupied < 512 {
                (-512.0 * ((512.0 - f64::from(occupied)) / 512.0).ln()).round() as u32
            } else if self.capped {
                entries
            } else {
                self.counts.len() as u32
            };
            let mut frequencies: Vec<_> = self.counts.into_iter().collect();
            frequencies.sort_unstable_by_key(|(key, count)| (std::cmp::Reverse(*count), *key));
            frequencies.truncate(MAX_FREQUENCIES);
            Prefix {
                distinct: distinct.min(entries),
                frequencies,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    struct Prefix {
        distinct: u32,
        frequencies: Vec<(u64, u32)>,
    }

    struct IndexSample {
        declared: Declaration,
        entries: u32,
        prefixes: Vec<FrequencySample>,
    }

    impl IndexSample {
        fn new(declared: Declaration) -> Self {
            let prefixes = declared
                .fields
                .iter()
                .map(|_| FrequencySample::default())
                .collect();
            Self {
                declared,
                entries: 0,
                prefixes,
            }
        }

        fn add(&mut self, body: &Value) {
            let mut components = [0; 2];
            for ((field, kind), component) in self.declared.fields.iter().zip(&mut components) {
                let Some(key) = body.get(field).and_then(|value| kind.encode(value)) else {
                    return;
                };
                *component = key;
            }
            self.entries += 1;
            self.prefixes[0].add(components[0]);
            if let [_, pair] = self.prefixes.as_mut_slice() {
                let mut encoded = [0; 16];
                encoded[..8].copy_from_slice(&components[0].to_le_bytes());
                encoded[8..].copy_from_slice(&components[1].to_le_bytes());
                pair.add(hash(&encoded));
            }
        }

        fn finish(self) -> Index {
            let prefixes = self
                .prefixes
                .into_iter()
                .map(|prefix| prefix.finish(self.entries))
                .collect();
            Index {
                declared: self.declared,
                entries: self.entries,
                prefixes,
            }
        }
    }

    #[derive(Deserialize, Serialize)]
    struct Index {
        declared: Declaration,
        entries: u32,
        prefixes: Vec<Prefix>,
    }

    #[derive(Deserialize, Serialize)]
    struct Stored {
        format: u8,
        source: StreamCursor,
        sampled_rows: u32,
        complete: bool,
        indexes: Vec<Index>,
    }

    impl Stored {
        fn report(&self, generation: i64) -> OptimizerStatistics {
            OptimizerStatistics {
                generation,
                format: self.format,
                source_sequence: self.source.sequence,
                sampled_rows: self.sampled_rows,
                row_count: self.complete.then_some(self.sampled_rows),
                indexes: self
                    .indexes
                    .iter()
                    .map(|index| OptimizerIndexStatistics {
                        index: index.declared.name.clone(),
                        fields: index
                            .declared
                            .fields
                            .iter()
                            .map(|(field, _)| field.clone())
                            .collect(),
                        sampled_entries: index.entries,
                        entries: self.complete.then_some(index.entries),
                        prefix_distinct_estimates: index
                            .prefixes
                            .iter()
                            .map(|prefix| prefix.distinct)
                            .collect(),
                        coverage: (self.sampled_rows != 0)
                            .then(|| f64::from(index.entries) / f64::from(self.sampled_rows)),
                    })
                    .collect(),
            }
        }
    }

    pub(crate) struct Sample {
        stored: Stored,
        prior_version: Option<i64>,
    }

    /// Count logical compatible postings in one bounded primary-key prefix.
    pub(crate) fn collect(
        view: &dyn DocumentSnapshot,
        collection: &str,
        source: StreamCursor,
        declarations: Vec<Declaration>,
        deadline: Option<&RequestDeadline>,
    ) -> Result<Sample> {
        let mut indexes: Vec<_> = declarations
            .into_iter()
            .take(MAX_INDEXES)
            .map(IndexSample::new)
            .collect();
        let mut sampled_rows = 0;
        let mut after = String::new();
        let complete = loop {
            deadline.map_or(Ok(()), RequestDeadline::check)?;
            let take = PAGE_ROWS.min(MAX_ROWS + 1 - sampled_rows);
            let page = view.list(collection, &after, take)?;
            if sampled_rows == MAX_ROWS {
                break page.is_empty();
            }
            let count = page.len() as u32;
            for record in page {
                for index in &mut indexes {
                    index.add(&record.document.body);
                }
                after = record.document.id;
            }
            sampled_rows += count;
            if count < take {
                break true;
            }
        };
        let prior_version = view
            .get(&namespace(collection), RECORD_ID)?
            .map(|row| row.version);
        Ok(Sample {
            stored: Stored {
                format: FORMAT,
                source,
                sampled_rows,
                complete,
                indexes: indexes.into_iter().map(IndexSample::finish).collect(),
            },
            prior_version,
        })
    }

    impl Tenant<'_> {
        /// Refresh optimizer statistics inside one authorized shard snapshot.
        /// Concurrent writers can supersede the sampled watermark immediately.
        pub async fn refresh_optimizer_statistics(
            &self,
            collection: String,
        ) -> Result<OptimizerStatistics> {
            validate_name(&collection)?;
            self.authorize(true, Some(&collection))?;
            let permit = self
                .db
                .search_permit(SearchWork::Maintenance, PermitWork::DocumentAggregate)?;
            let deadline = RequestDeadline::current();
            let scope = self.scope.clone();
            let requested = collection.clone();
            let lease = self.lease().await?;
            let sample = crate::worker::measure_permit_workers(
                permit.span(),
                lease.memory_reader.call(move |reader| {
                    let _permit = permit;
                    reader.optimizer_statistics_sample(&scope, &requested, deadline)
                }),
            )
            .await?
            .take();
            let body = serde_json::to_value(&sample.stored)?;
            let storage_collection = namespace(&collection);
            let document = Document {
                id: RECORD_ID.into(),
                body,
            };
            let mutation = match sample.prior_version {
                Some(expected_version) => Mutation::CompareAndSwap {
                    collection: storage_collection,
                    document,
                    expected_version,
                },
                None => Mutation::Insert {
                    collection: storage_collection,
                    document,
                },
            };
            self.transact_checked(vec![mutation], None, WritePriority::Bulk, true, None)
                .await?;
            self.check_live()?;
            // Versions are scope-wide document revisions. Read the committed
            // record rather than predicting a revision across concurrent writes.
            let scope = self.scope.clone();
            let storage_collection = namespace(&collection);
            let versioned = lease
                .reader()
                .call(move |reader| reader.get(&scope, &storage_collection, RECORD_ID))
                .await?
                .take()
                .ok_or(Error::NotFound)?;
            let stored: Stored = serde_json::from_value(versioned.document.body)?;
            self.check_live()?;
            Ok(stored.report(versioned.version))
        }
    }

    pub(crate) struct StatisticsRead {
        stored: Option<Stored>,
        diagnostic: OptimizerStatisticsPlan,
    }

    impl StatisticsRead {
        pub(crate) fn at(
            row: Option<VersionedDocument>,
            source: impl FnOnce() -> Result<StreamCursor>,
            declarations: impl FnOnce() -> Result<Vec<Declaration>>,
        ) -> Result<Self> {
            let mut diagnostic = OptimizerStatisticsPlan {
                status: OptimizerStatisticsStatus::Unavailable,
                generation: None,
                row_count: None,
                sampled_rows: None,
                suggested_first_index: None,
                first_probe_estimated_rows: None,
                reason: Some(OptimizerStatisticsReason::Missing),
            };
            let Some(row) = row else {
                return Ok(Self {
                    stored: None,
                    diagnostic,
                });
            };
            let Ok(stored) = serde_json::from_value::<Stored>(row.document.body) else {
                diagnostic.reason = Some(OptimizerStatisticsReason::Invalid);
                return Ok(Self {
                    stored: None,
                    diagnostic,
                });
            };
            if stored.format != FORMAT {
                diagnostic.reason = Some(OptimizerStatisticsReason::UnsupportedFormat);
                return Ok(Self {
                    stored: None,
                    diagnostic,
                });
            }
            diagnostic.generation = Some(row.version);
            diagnostic.sampled_rows = Some(stored.sampled_rows);
            diagnostic.row_count = stored.complete.then_some(stored.sampled_rows);
            let stale_reason = if stored.source != source()? {
                Some(OptimizerStatisticsReason::SourceWatermarkChanged)
            } else if !stored
                .indexes
                .iter()
                .map(|index| &index.declared)
                .eq(declarations()?.iter())
            {
                Some(OptimizerStatisticsReason::IndexDeclarationsChanged)
            } else {
                None
            };
            if let Some(reason) = stale_reason {
                diagnostic.status = OptimizerStatisticsStatus::Stale;
                diagnostic.reason = Some(reason);
                return Ok(Self {
                    stored: None,
                    diagnostic,
                });
            }
            diagnostic.status = OptimizerStatisticsStatus::Ready;
            diagnostic.reason =
                (!stored.complete).then_some(OptimizerStatisticsReason::BoundedSample);
            Ok(Self {
                stored: Some(stored),
                diagnostic,
            })
        }

        pub(crate) fn diagnostic(self) -> OptimizerStatisticsPlan {
            self.diagnostic
        }
    }

    /// Move a lower-cost single-field equality probe first only when a complete
    /// sample assigns known counts to at least two applicable alternatives.
    /// Composite plans and the existing bounded fallback retain their policies.
    pub(crate) fn candidate_preference(
        plan: &DocumentPlan,
        statistics: &mut StatisticsRead,
        first_composite: bool,
    ) -> Option<usize> {
        let stored = statistics
            .stored
            .as_ref()
            .filter(|stored| stored.complete && !first_composite)?;
        let scores =
            plan.field_conditions()
                .enumerate()
                .filter_map(|(position, (field, condition))| {
                    stored.indexes.iter().find_map(|index| {
                        let ([(indexed, kind)], [prefix]) =
                            (index.declared.fields.as_slice(), index.prefixes.as_slice())
                        else {
                            return None;
                        };
                        if indexed != field {
                            return None;
                        }
                        let key = kind.estimate_key(condition)?;
                        let (_, estimated) =
                            prefix.frequencies.iter().find(|(value, _)| *value == key)?;
                        Some((position, &index.declared.name, *estimated))
                    })
                });
        let mut count = 0;
        let best = scores
            .inspect(|_| count += 1)
            .min_by_key(|(position, _, rows)| (*rows, *position))?;
        if count < 2 {
            return None;
        }
        statistics.diagnostic.suggested_first_index = Some(best.1.clone());
        statistics.diagnostic.first_probe_estimated_rows = Some(best.2);
        Some(best.0)
    }

    #[cfg(test)]
    mod tests {
        use std::cell::Cell;

        use super::*;

        struct PrefixFixture {
            visits: Cell<u32>,
        }

        impl DocumentSnapshot for PrefixFixture {
            fn get(&self, _: &str, _: &str) -> Result<Option<VersionedDocument>> {
                Ok(None)
            }

            fn list(&self, _: &str, after: &str, limit: u32) -> Result<Vec<VersionedDocument>> {
                assert!(limit <= PAGE_ROWS);
                let first = if after.is_empty() {
                    0
                } else {
                    after.parse::<u32>().unwrap() + 1
                };
                let rows = (first..(first + limit).min(5_000))
                    .map(|i| VersionedDocument {
                        document: Document {
                            id: format!("{i:04}"),
                            body: serde_json::json!({"count":i}),
                        },
                        version: i64::from(i) + 1,
                    })
                    .collect::<Vec<_>>();
                self.visits.set(self.visits.get() + rows.len() as u32);
                Ok(rows)
            }
        }

        #[test]
        fn bounded_sample_withholds_counts_and_cannot_reorder() {
            let fixture = PrefixFixture {
                visits: Cell::new(0),
            };
            let source = StreamCursor {
                shard_id: 1,
                sequence: 0,
                generation: "generation".into(),
                stream_id: "scope".into(),
            };
            let declaration = Declaration::new(
                "count".into(),
                vec![("count".into(), ScalarType::Number)],
                b"definition",
            );
            let sample = collect(
                &fixture,
                "documents",
                source.clone(),
                vec![declaration.clone()],
                None,
            )
            .unwrap();
            assert_eq!(fixture.visits.get(), MAX_ROWS + 1);
            let report = sample.stored.report(1);
            assert_eq!(report.row_count, None);
            assert_eq!(report.indexes[0].entries, None);
            assert_eq!(report.indexes[0].sampled_entries, MAX_ROWS);
            let record = VersionedDocument {
                document: Document {
                    id: RECORD_ID.into(),
                    body: serde_json::to_value(&sample.stored).unwrap(),
                },
                version: 1,
            };
            let plan = DocumentPlan::compile(serde_json::from_value(serde_json::json!({
                "scan_limit":16,"filters":[{"field":"count","value":1}],"select":{"kind":"full_aggregate"}
            })).unwrap()).unwrap();
            let mut state =
                StatisticsRead::at(Some(record), || Ok(source), || Ok(vec![declaration])).unwrap();
            assert!(candidate_preference(&plan, &mut state, false).is_none());
            assert_eq!(
                state.diagnostic().reason,
                Some(OptimizerStatisticsReason::BoundedSample)
            );
        }
    }
}
