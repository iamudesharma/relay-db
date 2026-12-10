//! Release benchmark for phrase queries with frequent and rare terms.
use relay_core::retrieval_text::{TextIndex, TextMode, TextQuery};
use std::{hint::black_box, time::Instant};

fn main() {
    const DOCUMENTS: usize = 128;
    const SAMPLES: usize = 101;
    let mut index = TextIndex::new(64 * 1024 * 1024);
    for id in 0..DOCUMENTS {
        let tail = if id % 2 == 0 { "rare" } else { "gap rare" };
        index
            .upsert(&format!("{id:03}"), &format!("common {tail}"), &[])
            .unwrap();
    }
    let mut dense = TextIndex::new(64 * 1024 * 1024);
    let mut max_size = TextIndex::new(64 * 1024 * 1024);
    for id in 0..DOCUMENTS {
        let body = if id % 2 == 0 {
            "common ".repeat(4095) + "rare"
        } else {
            "common ".repeat(4095) + "gap rare"
        };
        dense.upsert(&format!("{id:03}"), &body, &[]).unwrap();
        let tail = if id % 2 == 0 { "r" } else { "g r" };
        let body = "a ".repeat(16_382) + tail;
        max_size.upsert(&format!("{id:03}"), &body, &[]).unwrap();
    }
    for (workload, index, phrase, expected) in [
        ("near-limit-common-first", &max_size, "a r", 64),
        ("dense-common-first", &dense, "common rare", 64),
        ("dense-rare-first", &dense, "rare common", 0),
        ("short-common-first", &index, "common rare", 64),
        ("dense-equal-frequency", &dense, "common common", 128),
    ] {
        let query = TextQuery {
            text: phrase.into(),
            mode: TextMode::Phrase,
        };
        let run = || {
            let hits = index
                .search(black_box(&query), DOCUMENTS, |_| true, || Ok(()))
                .unwrap();
            assert_eq!(hits.len(), expected);
            black_box(hits)
        };
        for _ in 0..10 {
            run();
        }
        let mut times: Vec<_> = (0..SAMPLES)
            .map(|_| {
                let start = Instant::now();
                let hits = run();
                let time = start.elapsed().as_nanos();
                assert!(hits.iter().all(|hit| expected == DOCUMENTS
                    || hit.id.parse::<usize>().unwrap().is_multiple_of(2)));
                time
            })
            .collect();
        times.sort_unstable();
        println!(
            "{workload} docs={DOCUMENTS} samples={SAMPLES} p50_ns={} p95_ns={}",
            times[SAMPLES / 2],
            times[SAMPLES * 95 / 100]
        );
    }
}
