//! Conservative charges for runtime-owned JSON allocations.
//! serde_json's default Map uses BTreeMap. A non-root node has at least five
//! entries; 1 KiB covers the keys, inline Values, pointers and node header.
#[cfg(feature = "native-storage")]
use crate::storage::MAX_DOCUMENT_BYTES;
use crate::{Error, Mutation, Result};
use serde_json::Value;

const MAP_NODE: usize = 1024;
const VALUE: usize = size_of::<Value>();

pub(crate) fn retained_json(value: &Value, depth: usize) -> Result<usize> {
    if depth >= 128 {
        return Err(Error::Invalid(
            "document nesting exceeds the JSON decoder limit",
        ));
    }
    match value {
        Value::String(s) => Ok(s.capacity()),
        Value::Array(array) => array
            .iter()
            .try_fold(array.capacity().saturating_mul(VALUE), |bytes, item| {
                Ok(bytes.saturating_add(retained_json(item, depth + 1)?))
            }),
        Value::Object(map) => map.iter().try_fold(
            (map.len() / 5 + 1).saturating_mul(MAP_NODE),
            |bytes, (key, item)| {
                Ok(bytes
                    .saturating_add(key.capacity())
                    .saturating_add(retained_json(item, depth + 1)?))
            },
        ),
        _ => Ok(0),
    }
}

/// Estimate capacity before decoding, using structural tokens outside strings.
/// String buffers and unescape scratch use the encoded length. Vec growth may
/// round up to twice its elements, with a minimum allocation of four elements.
#[cfg(feature = "native-storage")]
pub(crate) fn decoded_json(bytes: &[u8]) -> usize {
    let (mut objects, mut keys, mut arrays, mut commas) = (0usize, 0usize, 0usize, 0usize);
    let (mut string, mut escape) = (false, false);
    for &byte in bytes {
        if string {
            if escape {
                escape = false;
            } else if byte == b'\\' {
                escape = true;
            } else if byte == b'"' {
                string = false;
            }
        } else {
            match byte {
                b'"' => string = true,
                b'{' => objects += 1,
                b':' => keys += 1,
                b'[' => arrays += 1,
                b',' => commas += 1,
                _ => {}
            }
        }
    }
    bytes
        .len()
        .saturating_mul(4)
        .saturating_add((objects + keys / 5).saturating_mul(MAP_NODE))
        .saturating_add((arrays.saturating_mul(4) + commas.saturating_mul(2)).saturating_mul(VALUE))
        .saturating_add(256)
}

pub(crate) fn retained_transaction(
    mutations: &Vec<Mutation>,
    key: Option<&String>,
) -> Result<usize> {
    if !(1..=32).contains(&mutations.len()) {
        return Err(Error::Invalid("transaction must contain 1–32 mutations"));
    }
    let mut retained = mutations
        .capacity()
        .saturating_mul(size_of::<Mutation>())
        .saturating_add(key.map_or(0, String::capacity))
        .saturating_add(512);
    for mutation in mutations {
        retained = retained.saturating_add(retained_mutation(mutation)?);
    }
    Ok(retained)
}

pub(crate) fn retained_mutation(mutation: &Mutation) -> Result<usize> {
    let (collection, document) = match mutation {
        Mutation::Insert {
            collection,
            document,
        }
        | Mutation::Upsert {
            collection,
            document,
        }
        | Mutation::CompareAndSwap {
            collection,
            document,
            ..
        }
        | Mutation::Update {
            collection,
            document,
        } => (collection, document),
        Mutation::Delete { collection, id } => {
            return Ok(collection.capacity().saturating_add(id.capacity()));
        }
    };
    Ok(collection
        .capacity()
        .saturating_add(document.id.capacity())
        .saturating_add(retained_json(&document.body, 0)?))
}

#[cfg(feature = "native-storage")]
pub(crate) fn transaction_charges(retained: usize, payload: usize, idempotent: bool) -> [usize; 2] {
    // Preserve the v1 admission envelope while bounding canonicalization scratch.
    let canonical = if idempotent {
        retained
            .saturating_add(payload.saturating_mul(4))
            .saturating_add(64 * 1024)
    } else {
        0
    };
    [retained.saturating_add(payload), canonical]
}

#[cfg(feature = "native-storage")]
pub(crate) fn valid_direct_request(mutations: &[Mutation]) -> Result<usize> {
    if !(1..=32).contains(&mutations.len()) {
        return Err(Error::Invalid("transaction must contain 1–32 mutations"));
    }
    let mut total = 0usize;
    for mutation in mutations {
        let (collection, body) = match mutation {
            Mutation::Insert {
                collection,
                document,
            }
            | Mutation::Update {
                collection,
                document,
            }
            | Mutation::Upsert {
                collection,
                document,
            }
            | Mutation::CompareAndSwap {
                collection,
                document,
                ..
            } => (collection, Some(&document.body)),
            Mutation::Delete { collection, .. } => (collection, None),
        };
        if collection.contains('\0') {
            return Err(Error::Invalid("reserved collection"));
        }
        let Some(body) = body else { continue };
        let bytes = crate::database::encoded_size(body)?;
        if bytes > MAX_DOCUMENT_BYTES {
            return Err(Error::Invalid("document exceeds 32 KiB"));
        }
        total += bytes;
    }
    if total > 128 * 1024 {
        return Err(Error::Invalid("transaction document bodies exceed 128 KiB"));
    }
    Ok(total + mutations.len() * 64 + 1024)
}

#[cfg(all(test, feature = "native-storage"))]
mod tests {
    use super::*;
    use crate::{
        Document, NativeShard,
        storage::{Scope, ShardReader},
        worker::Worker,
    };
    use relay_storage_native::{Config, MemoryBudget, MemoryClass};
    use std::sync::{Arc, mpsc};

    #[tokio::test]
    async fn completed_and_cancelled_worker_replies_release_decoded_memory() {
        let dir = tempfile::tempdir().unwrap();
        let budget = Arc::new(MemoryBudget::new(16 * 1024 * 1024));
        let shard = NativeShard::open_with_config(
            &dir.path().join("shard"),
            1,
            Config {
                cache_pages: 32,
                memory_budget: Some(budget.clone()),
                ..Default::default()
            },
        )
        .unwrap();
        let scope = Scope {
            tenant: "a".into(),
            partition: "p".into(),
        };
        let body = serde_json::json!({"items":(0..400).map(|i|serde_json::json!({"i":i})).collect::<Vec<_>>()});
        let write = Mutation::Insert {
            collection: "n".into(),
            document: Document {
                id: "id".into(),
                body,
            },
        };
        shard.transact("a", "p", vec![write], None).unwrap();
        let before = budget.reserved();
        let worker = Worker::start("charged-reader".into(), shard, 2).unwrap();
        let scope2 = scope.clone();
        let reply = worker
            .call(move |r| ShardReader::get(r, &scope2, "n", "id"))
            .await
            .unwrap();
        assert!(budget.reserved() > before + 400_000);
        assert!(budget.breakdown().class(MemoryClass::Response).reserved > 400_000);
        assert!(
            budget
                .breakdown()
                .class(MemoryClass::DocumentDecode)
                .peak_reserved
                > 400_000
        );
        drop(reply);
        assert_eq!(budget.reserved(), before);
        assert_eq!(budget.breakdown().class(MemoryClass::Response).reserved, 0);
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, wait) = mpsc::channel();
        {
            let request = worker.call(move |r| {
                let reply = ShardReader::get(r, &scope, "n", "id")?;
                let _ = entered.send(());
                let _ = wait.recv_timeout(std::time::Duration::from_secs(5));
                Ok(reply)
            });
            tokio::pin!(request);
            tokio::select! {
                _=started=>{},
                _=&mut request=>panic!("reply must remain in worker")
            }
            assert!(budget.reserved() > before + 400_000);
        }
        release.send(()).unwrap();
        worker.call(|_| Ok(())).await.unwrap();
        assert_eq!(budget.reserved(), before);
    }
}
