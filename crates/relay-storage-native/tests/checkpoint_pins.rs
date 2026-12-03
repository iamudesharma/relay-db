use relay_storage_native::{CommitOptions, Config, Engine, WriteBatch};

fn update(db: &Engine, value: u8) {
    let mut batch = WriteBatch::new();
    batch.put(b"k", [value]);
    db.commit(batch, CommitOptions::default()).unwrap();
}

#[test]
fn checkpoint_retains_old_snapshots_and_recovers_all_pinned_ids() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let cfg = Config {
        dirty_cache_pages: 16,
        ..Default::default()
    };
    let db = Engine::open_with_config(&path, cfg.clone()).unwrap();
    update(&db, 255);
    db.checkpoint().unwrap();
    let first = db.snapshot();
    for i in 0..20 {
        update(&db, i);
    }
    let pinned = db.stats().snapshot_retained_pages;
    assert_eq!(pinned, 20);
    db.checkpoint().unwrap();
    assert_eq!(db.stats().free_pages, 0);
    assert_eq!(first.get(b"k").unwrap().unwrap(), [255]);
    let high = db.stats().next_page;
    drop(first);
    assert_eq!(db.stats().free_pages, pinned);
    drop(db);
    let db = Engine::open_with_config(path, cfg).unwrap();
    assert_eq!(db.stats().free_pages, pinned);
    assert_eq!(db.get(b"k").unwrap().unwrap(), [19]);
    for i in 20..40 {
        update(&db, i);
    }
    assert_eq!(db.stats().next_page, high);
}

#[test]
fn a_single_retired_id_remains_accounted_as_freelist_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let db = Engine::open(&path).unwrap();
    update(&db, 0);
    update(&db, 1);
    assert_eq!(db.stats().free_pages, 1);
    let high = db.stats().next_page;
    db.checkpoint().unwrap();
    drop(db);
    let db = Engine::open(path).unwrap();
    // With no other free ID, the old single page is the freelist root.
    // A second checkpoint can rotate it and recover it as a usable data page.
    db.checkpoint().unwrap();
    assert_eq!(db.stats().free_pages, 1);
    assert_eq!(db.stats().next_page, high + 1);
}

#[test]
fn page_images_recycle_while_snapshots_pin_older_overflow_versions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data");
    let db = Engine::open_with_config(
        path,
        Config {
            cache_pages: 16,
            dirty_cache_pages: 16,
            ..Config::default()
        },
    )
    .unwrap();
    let write = |marker| {
        let mut batch = WriteBatch::new();
        for key in 0..24u8 {
            let mut value = vec![marker; 6 * 1024];
            value[0] = key;
            batch.put([key], value);
        }
        db.commit(batch, CommitOptions::default()).unwrap();
    };
    let verify = |view: &relay_storage_native::Snapshot, marker| {
        for key in 0..24u8 {
            let mut expected = vec![marker; 6 * 1024];
            expected[0] = key;
            assert_eq!(view.get(&[key]).unwrap(), Some(expected));
        }
    };
    write(1);
    db.checkpoint().unwrap();
    let oldest = db.snapshot();
    write(2);
    let intermediate = db.snapshot();
    write(3);
    let before = db.working_set().page_image_reuses;
    for _ in 0..2 {
        verify(&oldest, 1);
        verify(&intermediate, 2);
        verify(&db.snapshot(), 3);
    }
    assert!(db.working_set().page_image_reuses > before);
    assert!(db.stats().snapshot_retained_pages > 0);
    drop(oldest);
    drop(intermediate);
    assert_eq!(db.stats().snapshot_retained_pages, 0);
    let high_water = db.stats().next_page;
    write(4);
    verify(&db.snapshot(), 4);
    assert_eq!(db.stats().next_page, high_water);
}
