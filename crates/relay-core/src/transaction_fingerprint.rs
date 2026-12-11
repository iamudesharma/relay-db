//! Stream the durable v1 digest without materializing a second JSON tree.
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{Document, Mutation, Result};

pub(crate) fn fingerprint(mutations: &[Mutation]) -> Result<[u8; 32]> {
    let mut digest = Sha256::new();
    digest.update(b"relaydb:transaction:v1\0");
    serde_json::to_writer(&mut digest, &CanonicalMutations(mutations))?;
    Ok(digest.finalize().into())
}

#[cfg(any(test, feature = "benchmark-fingerprint"))]
pub(crate) fn reference_fingerprint(mutations: &[Mutation]) -> Result<[u8; 32]> {
    let mut canonical = serde_json::to_value(mutations)?;
    canonical.sort_all_objects();
    let mut digest = Sha256::new();
    digest.update(b"relaydb:transaction:v1\0");
    serde_json::to_writer(&mut digest, &canonical)?;
    Ok(digest.finalize().into())
}

struct CanonicalMutations<'a>(&'a [Mutation]);

impl Serialize for CanonicalMutations<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for mutation in self.0 {
            sequence.serialize_element(&CanonicalMutation(mutation))?;
        }
        sequence.end()
    }
}

struct CanonicalMutation<'a>(&'a Mutation);

impl Serialize for CanonicalMutation<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let (collection, document, expected, op) = match self.0 {
            Mutation::Insert {
                collection,
                document,
            } => (collection, document, None, "insert"),
            Mutation::Update {
                collection,
                document,
            } => (collection, document, None, "update"),
            Mutation::Upsert {
                collection,
                document,
            } => (collection, document, None, "upsert"),
            Mutation::CompareAndSwap {
                collection,
                document,
                expected_version,
            } => (
                collection,
                document,
                Some(expected_version),
                "compare_and_swap",
            ),
            Mutation::Delete { collection, id } => {
                let mut map = serializer.serialize_map(Some(3))?;
                map.serialize_entry("collection", collection)?;
                map.serialize_entry("id", id)?;
                map.serialize_entry("op", "delete")?;
                return map.end();
            }
        };
        let mut map = serializer.serialize_map(Some(3 + usize::from(expected.is_some())))?;
        map.serialize_entry("collection", collection)?;
        map.serialize_entry("document", &CanonicalDocument::from(document))?;
        if let Some(expected) = expected {
            map.serialize_entry("expected_version", expected)?;
        }
        map.serialize_entry("op", op)?;
        map.end()
    }
}

#[derive(Serialize)]
struct CanonicalDocument<'a> {
    body: CanonicalValue<'a>,
    id: &'a str,
}

impl<'a> From<&'a Document> for CanonicalDocument<'a> {
    fn from(document: &'a Document) -> Self {
        Self {
            body: CanonicalValue(&document.body),
            id: &document.id,
        }
    }
}

struct CanonicalValue<'a>(&'a Value);

impl Serialize for CanonicalValue<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            Value::Object(fields) => {
                let mut map = serializer.serialize_map(Some(fields.len()))?;
                // Downstream builds can enable serde_json's insertion-ordered map.
                if fields.keys().is_sorted() {
                    for (key, value) in fields {
                        map.serialize_entry(key, &CanonicalValue(value))?;
                    }
                } else {
                    let mut ordered: Vec<_> = fields.iter().collect();
                    ordered.sort_unstable_by_key(|(key, _)| *key);
                    for (key, value) in ordered {
                        map.serialize_entry(key, &CanonicalValue(value))?;
                    }
                }
                map.end()
            }
            Value::Array(items) => {
                let mut sequence = serializer.serialize_seq(Some(items.len()))?;
                for item in items {
                    sequence.serialize_element(&CanonicalValue(item))?;
                }
                sequence.end()
            }
            scalar => scalar.serialize(serializer),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{hint::black_box, time::Instant};

    use serde_json::json;

    use super::*;

    fn reference(mutations: &[Mutation]) -> [u8; 32] {
        reference_fingerprint(mutations).unwrap()
    }

    fn fixture(value: Value) -> Vec<Mutation> {
        let document = Document {
            id: "a-b_0".into(),
            body: value,
        };
        let collection = "messages".to_owned();
        vec![
            Mutation::Insert {
                collection: collection.clone(),
                document: document.clone(),
            },
            Mutation::Update {
                collection: collection.clone(),
                document: document.clone(),
            },
            Mutation::Upsert {
                collection: collection.clone(),
                document: document.clone(),
            },
            Mutation::CompareAndSwap {
                collection: collection.clone(),
                document,
                expected_version: i64::MAX,
            },
            Mutation::Delete {
                collection,
                id: "a-b_0".into(),
            },
        ]
    }

    #[test]
    fn streamed_digest_matches_the_persisted_v1_algorithm() {
        let mut state = 0x63a2_d047_c3eb_1927_u64;
        for depth in 0..=48 {
            for width in [0, 1, 7, 19] {
                let mut leaf = json!({"z": -0.0, "a": [null, false, "\"\\\t雪"], "f": 1e-27});
                for _ in 0..depth {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    leaf = json!({"z": [leaf, state], "a": -3});
                }
                let mut input = serde_json::Map::new();
                input.insert("nested".into(), leaf);
                for index in (0..width).rev() {
                    input.insert(format!("key-{index}"), json!([index, true]));
                }
                let mutations = fixture(Value::Object(input));
                for count in 1..=mutations.len() {
                    let mutations = &mutations[..count];
                    assert_eq!(fingerprint(mutations).unwrap(), reference(mutations));
                }
            }
        }
    }

    #[test]
    #[ignore = "isolated comparative timing"]
    fn measure_canonical_fingerprints() {
        let small = fixture(json!({ "text": "hello" }));
        let nested = fixture(json!({ "items":
            (0..100).map(|i| json!({"item": i, "properties": {"available": true, "text": "hello"}}))
                .collect::<Vec<_>>() }));
        let large = fixture(json!({ "text": "é\\\"".repeat(3000) }));
        for (name, mutations) in [("small", small), ("nested", nested), ("large", large)] {
            let mut timings = [Vec::new(), Vec::new()];
            for pair in 0..16 {
                for arm in [pair % 2, (pair + 1) % 2] {
                    let began = Instant::now();
                    for _ in 0..101 {
                        let mutations = black_box(&mutations);
                        black_box(if arm == 0 {
                            reference(mutations)
                        } else {
                            fingerprint(mutations).unwrap()
                        });
                    }
                    timings[arm].push(began.elapsed().as_nanos() / 101);
                }
            }
            for values in &mut timings {
                values.sort_unstable();
            }
            println!(
                "{name} reference_median_ns={} streaming_median_ns={}",
                timings[0][8], timings[1][8]
            );
        }
    }
}
