//! Current reads need recording timestamps. Validate archived metadata without
//! collecting a second in-memory representation of the history.
use super::*;
use serde::de::{self, SeqAccess, Visitor};
use std::fmt;

struct CheckedHistory;

impl<'de> Deserialize<'de> for CheckedHistory {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct HistoryVisitor;
        impl<'de> Visitor<'de> for HistoryVisitor {
            type Value = CheckedHistory;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bounded sequence of graph revisions")
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<CheckedHistory, A::Error> {
                // Use the same row schema as historical reads. Each decoded row
                // is dropped before asking for the next, including its strings.
                for _ in 0..MAX_HISTORY {
                    if seq.next_element::<HistoricalVersion>()?.is_none() {
                        return Ok(CheckedHistory);
                    }
                }
                if seq.next_element::<de::IgnoredAny>()?.is_some() {
                    return Err(de::Error::custom(
                        "graph history exceeds retained-version limit",
                    ));
                }
                Ok(CheckedHistory)
            }
        }
        deserializer.deserialize_seq(HistoryVisitor)
    }
}

fn timestamps(raw: &[u8]) -> Result<(Option<i64>, Option<i64>)> {
    let header: RecordMetadata<CheckedHistory> = serde_json::from_slice(raw)?;
    Ok((header.created, header.modified))
}

impl<S: ReadStore> View<'_, S> {
    pub(super) fn current_times(&self, kind: &str, id: &str) -> Result<(Option<i64>, Option<i64>)> {
        let Some(raw) = self.store.key(&self.space.key(META, &[kind, id]))? else {
            return Ok((None, None));
        };
        if let Some(s) = self.store.scratch() {
            // The store has charged the raw buffer. This typed streaming decode
            // owns at most the header, one revision's strings and the parser's
            // reusable escape/skip buffer. Their capacities grow with input
            // bytes. The fixed allowance covers the small string allocations
            // and record headers. No JSON Value maps or history Vec are built.
            s.take(raw.len().saturating_mul(4).saturating_add(2048))?;
        }
        timestamps(&raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn current_metadata_preserves_unknown_creation_and_rejects_malformed_required_fields() {
        let revision = json!({"version":12,"from":2,"until":4,"endpoints":{"from":"a\"x","to":"b","relationship":"knows"},"vector":"v"});
        let valid = json!({"created":null,"modified":4,"history":[revision.clone()],"discarded_through":null});
        let decode = |v: &Value| timestamps(&serde_json::to_vec(v).unwrap());
        assert_eq!(decode(&valid).unwrap(), (None, Some(4)));
        for (path, bad) in [
            ("/modified", json!("yesterday")),
            ("/history", json!(false)),
            ("/history/0/until", json!([])),
            ("/history/0/version", json!("invalid")),
            ("/history/0/endpoints/from", json!(17)),
            ("/history/0/vector", json!({})),
            ("/history", json!(vec![revision; MAX_HISTORY + 1])),
        ] {
            let mut v = valid.clone();
            *v.pointer_mut(path).unwrap() = bad;
            assert!(decode(&v).is_err(), "accepted malformed field {path}");
        }
        assert!(decode(&json!({"created":2,"modified":4})).is_err());
    }
}
