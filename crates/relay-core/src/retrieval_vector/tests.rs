use super::*;

fn data(i: usize) -> Vec<f32> {
    (0..384)
        .map(|j| (((i * 37 + j * 41 + i * j * 17) % 137) as f32 - 68.) / 70.)
        .collect()
}

fn built(metric: Distance) -> HnswIndex {
    let mut idx = HnswIndex::new(
        384,
        metric,
        HnswConfig {
            m: 8,
            ef_construction: 24,
        },
        180,
        1 << 20,
    )
    .unwrap();
    for i in 0..120 {
        assert_eq!(idx.insert(&data(i), &mut || Ok(())).unwrap() as usize, i);
    }
    idx
}

#[test]
fn exact_metric_order_matches_reference_and_selective_posting_list() {
    for metric in [Distance::Dot, Distance::Cosine, Distance::Euclidean] {
        let idx = built(metric);
        let q = data(245);
        let mut expected: Vec<_> = (0..120)
            .filter(|i| i % 3 == 0)
            .map(|i| VectorHit {
                slot: i,
                score: crate::memory::score(&q, &data(i as usize), metric),
            })
            .collect();
        expected.sort_by(best_first);
        expected.truncate(10);
        assert_eq!(
            idx.search_exact(&q, 10, |i| i % 3 == 0, &mut || Ok(()))
                .unwrap(),
            expected
        );
        assert_eq!(
            idx.exact_slots(
                &q,
                10,
                &(0..120).step_by(3).collect::<Vec<_>>(),
                &mut || Ok(())
            )
            .unwrap(),
            expected
        );
        assert_eq!(
            idx.search(&q, 10, 150, |i| i % 3 == 0, &mut || Ok(()))
                .unwrap(),
            expected
        );
        assert!(idx.exact_slots(&q, 10, &[2, 2], &mut || Ok(())).is_err());
        assert!(idx.exact_slots(&q, 10, &[120], &mut || Ok(())).is_err());
    }
}

#[test]
fn mutation_cancellation_deletion_and_compact_snapshot_integrity() {
    let mut idx = built(Distance::Cosine);
    let mut calls = 0;
    let mut cancel = || {
        calls += 1;
        if calls >= 4 {
            Err(Error::Overloaded)
        } else {
            Ok(())
        }
    };
    assert!(idx.replace(2, &data(122), &mut cancel).is_err());
    assert_eq!((idx.len(), idx.slots()), (120, 120));
    let new = idx.replace(2, &data(122), &mut || Ok(())).unwrap();
    idx.delete(0).unwrap();
    assert_eq!((idx.len(), idx.slots()), (119, 121));
    let q = data(122);
    let hits = idx.search(&q, 100, 140, |_| true, &mut || Ok(())).unwrap();
    assert_eq!(hits[0].slot, new);
    assert!(hits.iter().all(|h| h.slot != 0 && h.slot != 2));
    let mut bytes = Vec::new();
    idx.write_snapshot(&mut bytes, &[2; 32], 9, &mut || Ok(()))
        .unwrap();
    let load = |buf: &[u8], tag: u8, wm: u64, budget: usize| {
        HnswIndex::read_snapshot(buf, &[tag; 32], wm, budget, &mut || Ok(()))
    };
    let mut copy = load(&bytes, 2, 9, 1 << 20).unwrap();
    copy.verify(&mut || Ok(())).unwrap();
    assert!(matches!(copy.exact_score(2, &q), Err(Error::NotFound)));
    assert_eq!(copy.exact_score(new, &q).unwrap(), hits[0].score);
    assert_eq!(
        copy.search(&q, 100, 140, |_| true, &mut || Ok(())).unwrap(),
        hits
    );
    assert_eq!(copy.insert(&data(121), &mut || Ok(())).unwrap(), 121);
    assert!(load(&bytes, 3, 9, 1 << 20).is_err());
    assert!(load(&bytes, 2, 10, 1 << 20).is_err());
    assert!(load(&bytes, 2, 9, 128).is_err());
    assert!(load(&bytes[..bytes.len() - 1], 2, 9, 1 << 20).is_err());
    bytes[80] ^= 1;
    assert!(load(&bytes, 2, 9, 1 << 20).is_err());
}

#[test]
fn incompatible_inputs_and_capacity_fail_before_publication() {
    let cfg = HnswConfig::default();
    let bytes = HnswIndex::estimated_bytes(384, cfg, 2).unwrap();
    assert!(HnswIndex::new(384, Distance::Cosine, cfg, 2, bytes - 1).is_err());
    let mut i = HnswIndex::new(384, Distance::Cosine, cfg, 2, bytes).unwrap();
    for bad in [vec![0.; 384], vec![f32::NAN; 384], vec![1.; 768]] {
        assert!(i.insert(&bad, &mut || Ok(())).is_err());
    }
    assert!(i.is_empty());
    i.insert(&data(2), &mut || Ok(())).unwrap();
    i.insert(&data(2), &mut || Ok(())).unwrap();
    assert!(i.insert(&data(3), &mut || Ok(())).is_err());
    let hits = i.search(&data(2), 2, 4, |_| true, &mut || Ok(())).unwrap();
    assert_eq!((hits[0].slot, hits[1].slot), (0, 1));
    assert!(i.retained_bytes() < bytes);
}
