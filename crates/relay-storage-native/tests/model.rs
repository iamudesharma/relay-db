use std::collections::BTreeMap;

use proptest::prelude::*;
use relay_storage_native::{CommitOptions, Engine, Priority, WriteBatch};

fn options() -> CommitOptions {
    CommitOptions::new(Priority::Realtime, "model")
}

#[derive(Clone, Debug)]
enum Operation {
    Put(u8, u16),
    Delete(u8),
}

fn operation() -> impl Strategy<Value = Operation> {
    prop_oneof![
        (0u8..40, 0u16..500).prop_map(|(key, value)| Operation::Put(key, value)),
        (0u8..40).prop_map(Operation::Delete),
    ]
}

fn apply(engine: &Engine, model: &mut BTreeMap<Vec<u8>, Vec<u8>>, operations: &[Operation]) {
    let mut batch = WriteBatch::new();
    for operation in operations {
        match operation {
            Operation::Put(key, value) => {
                let key = vec![*key];
                let value = value.to_be_bytes().to_vec();
                batch.put(key.clone(), value.clone());
                model.insert(key, value);
            }
            Operation::Delete(key) => {
                let key = vec![*key];
                batch.delete(key.clone());
                model.remove(&key);
            }
        }
    }
    engine.commit(batch, options()).unwrap();
}

fn assert_matches(engine: &Engine, model: &BTreeMap<Vec<u8>, Vec<u8>>) {
    let rows = engine.range(None, None, 1000).unwrap();
    let expected = model
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    assert_eq!(rows, expected);
    for key in 0..40u8 {
        assert_eq!(engine.get(&[key]).unwrap(), model.get(&[key][..]).cloned());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    #[test]
    fn sequential_operations_match_a_btreemap(
        rounds in proptest::collection::vec(proptest::collection::vec(operation(), 1..12), 1..12)
    ) {
        let directory = tempfile::tempdir().unwrap();
        let engine = Engine::open(directory.path().join("data.relay")).unwrap();
        let mut model = BTreeMap::new();
        for operations in &rounds {
            apply(&engine, &mut model, operations);
            assert_matches(&engine, &model);
        }
        engine.checkpoint().unwrap();
        assert_matches(&engine, &model);
        drop(engine);
        let engine = Engine::open(directory.path().join("data.relay")).unwrap();
        assert_matches(&engine, &model);
    }

    #[test]
    fn snapshots_match_the_model_at_capture_time(
        first in proptest::collection::vec(operation(), 1..20),
        second in proptest::collection::vec(operation(), 1..20),
        third in proptest::collection::vec(operation(), 1..20),
    ) {
        let directory = tempfile::tempdir().unwrap();
        let engine = Engine::open(directory.path().join("data.relay")).unwrap();
        let mut model = BTreeMap::new();
        apply(&engine, &mut model, &first);
        let snapshot_one = engine.snapshot();
        let expected_one = model.clone();
        apply(&engine, &mut model, &second);
        let snapshot_two = engine.snapshot();
        let expected_two = model.clone();
        apply(&engine, &mut model, &third);
        engine.checkpoint().unwrap();

        for (key, value) in &expected_one {
            prop_assert_eq!(snapshot_one.get(key).unwrap(), Some(value.clone()));
        }
        for (key, value) in &expected_two {
            prop_assert_eq!(snapshot_two.get(key).unwrap(), Some(value.clone()));
        }
        for key in 0..40u8 {
            prop_assert_eq!(
                snapshot_one.get(&[key]).unwrap(),
                expected_one.get(&[key][..]).cloned()
            );
        }
        assert_matches(&engine, &model);
        drop((snapshot_one, snapshot_two, engine));
        let engine = Engine::open(directory.path().join("data.relay")).unwrap();
        assert_matches(&engine, &model);
    }
}

/// Secondary index entries live in the same keyspace and commit atomically with
/// the document that produced them.
#[test]
fn secondary_index_stays_consistent_with_documents() {
    use std::collections::BTreeMap;
    let directory = tempfile::tempdir().unwrap();
    let engine = Engine::open(directory.path().join("data.relay")).unwrap();
    let mut documents: BTreeMap<u32, u8> = BTreeMap::new();
    let mut state = 0x1234_5678u64;
    for round in 0..300u32 {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let id = (state >> 33) as u32 % 120;
        let label = (state >> 17) as u8 % 8;
        let mut batch = WriteBatch::new();
        if let Some(previous) = documents.remove(&id) {
            batch.delete(format!("idx/{previous}/{id}").into_bytes());
        }
        if state.is_multiple_of(5) {
            batch.delete(format!("doc/{id}").into_bytes());
        } else {
            batch.put(
                format!("doc/{id}").into_bytes(),
                format!("round-{round}").into_bytes(),
            );
            batch.put(format!("idx/{label}/{id}").into_bytes(), Vec::new());
            documents.insert(id, label);
        }
        engine
            .commit(batch, CommitOptions::new(Priority::Realtime, "index"))
            .unwrap();
        if round % 37 == 0 {
            engine.checkpoint().unwrap();
        }
    }
    let rows = engine.range(Some(b"idx/"), Some(b"idx0"), 10_000).unwrap();
    let mut seen = BTreeMap::new();
    for (key, _) in rows {
        let text = String::from_utf8(key).unwrap();
        let mut parts = text.split('/');
        assert_eq!(parts.next(), Some("idx"));
        let label = parts.next().unwrap().parse::<u8>().unwrap();
        let id = parts.next().unwrap().parse::<u32>().unwrap();
        assert!(seen.insert(id, label).is_none(), "duplicate index entry");
    }
    assert_eq!(seen, documents);
    for (id, label) in &documents {
        assert!(
            engine
                .get(format!("idx/{label}/{id}").as_bytes())
                .unwrap()
                .is_some()
        );
    }
}
