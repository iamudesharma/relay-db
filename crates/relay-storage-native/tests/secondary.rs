#![cfg(feature = "secondary-index-research")]

use relay_storage_native::{
    CommitOptions, Engine, Error, PreparedTransaction, WriteBatch,
    secondary::{Component, IndexChange, SecondaryIndex},
};

#[test]
fn unique_index_conflict_leaves_documents_and_other_requests_independent() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path().join("data")).unwrap();
    let request = |row: &'static [u8], score| {
        PreparedTransaction::new(CommitOptions::default(), 4096, move |view| {
            let index = SecondaryIndex::new(b"tenant/partition", "score", true)?;
            let mut batch = WriteBatch::new();
            index.stage(
                view,
                &[IndexChange {
                    row,
                    before: None,
                    after: Some(&[Component::Signed(score)]),
                }],
                &mut batch,
            )?;
            batch.put(row, b"document");
            Ok(Some(batch))
        })
    };
    let result = engine.commit_prepared_group(vec![
        request(b"doc-a", -10),
        request(b"doc-b", -10),
        request(b"doc-c", 20),
    ]);
    assert!(result[0].is_ok());
    assert!(matches!(result[1], Err(Error::Conflict)));
    assert!(result[2].is_ok());
    assert!(engine.get(b"doc-b").unwrap().is_none());
    let snapshot = engine.snapshot();
    let index = SecondaryIndex::new(b"tenant/partition", "score", true).unwrap();
    let first = index.scan_prefix(&snapshot, &[], None, 1).unwrap();
    assert_eq!(first.rows, [b"doc-a".to_vec()]);
    let second = index
        .scan_prefix(&snapshot, &[], first.next.as_ref(), 1)
        .unwrap();
    assert_eq!(second.rows, [b"doc-c".to_vec()]);
    let range = index
        .scan_range(
            &snapshot,
            &[Component::Signed(-10)],
            &[Component::Signed(20)],
            None,
            10,
        )
        .unwrap();
    assert_eq!(range.rows, [b"doc-a".to_vec()]);
    let unrelated = engine.snapshot();
    assert!(matches!(
        index.scan_prefix(&unrelated, &[], first.next.as_ref(), 1),
        Err(Error::Conflict)
    ));
    let other = SecondaryIndex::new(b"other/partition", "score", true).unwrap();
    assert!(
        other
            .scan_prefix(&snapshot, &[], None, 10)
            .unwrap()
            .rows
            .is_empty()
    );
}

#[test]
fn nonunique_composite_prefix_paginates_stable_row_ties() {
    let dir = tempfile::tempdir().unwrap();
    let engine = Engine::open(dir.path().join("data")).unwrap();
    let request = PreparedTransaction::new(CommitOptions::default(), 4096, |view| {
        let index = SecondaryIndex::new(b"tenant/partition", "tag-score", false)?;
        let mut batch = WriteBatch::new();
        let values = [Component::Text("a\0b"), Component::Float(-2.5)];
        index.stage(
            view,
            &[
                IndexChange {
                    row: b"id-2",
                    before: None,
                    after: Some(&values),
                },
                IndexChange {
                    row: b"id-1",
                    before: None,
                    after: Some(&values),
                },
            ],
            &mut batch,
        )?;
        Ok(Some(batch))
    });
    engine
        .commit_prepared_group(vec![request])
        .remove(0)
        .unwrap();
    let snapshot = engine.snapshot();
    let index = SecondaryIndex::new(b"tenant/partition", "tag-score", false).unwrap();
    let prefix = [Component::Text("a\0b")];
    let first = index.scan_prefix(&snapshot, &prefix, None, 1).unwrap();
    assert_eq!(first.rows, [b"id-1".to_vec()]);
    let second = index
        .scan_prefix(&snapshot, &prefix, first.next.as_ref(), 1)
        .unwrap();
    assert_eq!(second.rows, [b"id-2".to_vec()]);
}
