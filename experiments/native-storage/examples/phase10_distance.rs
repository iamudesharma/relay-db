//! Numerical screen for portable reassociation on the qualification CPU.
use std::{hint::black_box, time::Instant};

fn scalar(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| f64::from(x) * f64::from(y))
        .sum()
}
fn four_lanes(a: &[f32], b: &[f32]) -> f64 {
    let mut lanes = [0.0; 4];
    for (left, right) in a.chunks_exact(4).zip(b.chunks_exact(4)) {
        for i in 0..4 {
            lanes[i] += f64::from(left[i]) * f64::from(right[i]);
        }
    }
    lanes.into_iter().sum()
}
fn main() {
    for d in [384, 768, 1536, 3072] {
        let a: Vec<f32> = (0..d)
            .map(|i| ((i * 13 % 107) as f32 - 53.0) / 63.0)
            .collect();
        let b: Vec<f32> = (0..d)
            .map(|i| ((i * 37 % 97) as f32 - 48.0) / 51.0)
            .collect();
        for rep in 0..6 {
            for test in [rep % 2, (rep + 1) % 2] {
                let f = if test == 0 { scalar } else { four_lanes };
                let t = Instant::now();
                for _ in 0..4096 {
                    black_box(f(black_box(&a), black_box(&b)));
                }
                println!(
                    "{{\"dimensions\":{d},\"repeat\":{rep},\"implementation\":\"{}\",\"calls\":4096,\"ns\":{},\"score\":{:.17e}}}",
                    if test == 0 { "scalar" } else { "four_lanes" },
                    t.elapsed().as_nanos(),
                    f(&a, &b)
                );
            }
        }
    }
    // Exactly finite f32 inputs encode a case where reassociation changes the
    // canonical f64 dot ordering, independent of the sampling loop.
    let a = [1e20, 1., -1e20, 0., 0., 0., 0., 0.];
    let b = [1.; 8];
    let c = [1e20, 1., 0., 0., -1e20, 0., 0., 0.];
    println!(
        "{{\"cancellation_case\":true,\"scalar_a\":{},\"lanes_a\":{},\"scalar_c\":{},\"lanes_c\":{}}}",
        scalar(&a, &b),
        four_lanes(&a, &b),
        scalar(&c, &b),
        four_lanes(&c, &b)
    );
}
