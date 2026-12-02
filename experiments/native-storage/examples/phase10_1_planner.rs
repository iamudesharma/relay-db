//! Exact and HNSW crossover control against stable E5 and synthetic holdouts.
use anyhow::{Result, ensure};
use relay_core::{
    Distance,
    retrieval_vector::{HnswConfig, HnswIndex, VectorHit},
};
use serde_json::json;
use std::{
    fs::File,
    io::{BufReader, BufWriter, Read, Seek},
    path::Path,
    time::Instant,
};

fn read_row(file: &mut BufReader<File>, dim: usize) -> Result<Vec<f32>> {
    let mut bytes = vec![0; dim * 4];
    file.read_exact(&mut bytes)?;
    Ok(bytes
        .chunks_exact(4)
        .map(|v| f32::from_le_bytes(v.try_into().unwrap()))
        .collect())
}

fn hit_ids(hits: &[VectorHit]) -> Vec<u32> {
    hits.iter().map(|h| h.slot).collect()
}

fn selected(slot: u32, basis_points: u32) -> bool {
    (slot * 391 + 659) % 10000 < basis_points
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        args.len() == 12,
        "usage: count dim corpus.f32 queries.f32 first_query query_count m ef_construction scan|broad ascending|reverse snapshot_path"
    );
    let count: usize = args[1].parse()?;
    let dim: usize = args[2].parse()?;
    let mut file = BufReader::new(File::open(&args[3])?);
    let mut query_file = BufReader::new(File::open(&args[4])?);
    let first_query: usize = args[5].parse()?;
    let queries: usize = args[6].parse()?;
    let config = HnswConfig {
        m: args[7].parse()?,
        ef_construction: args[8].parse()?,
    };
    let mut index = HnswIndex::new(dim, Distance::Cosine, config, count, 256 << 20)?;
    let reverse = args[10] == "reverse";
    ensure!(args[10] == "ascending" || reverse, "invalid order");
    let original = |slot: u32| {
        if reverse {
            count as u32 - 1 - slot
        } else {
            slot
        }
    };
    let started = Instant::now();
    for slot in 0..count {
        if reverse {
            file.seek(std::io::SeekFrom::Start(
                u64::from(original(slot as u32)) * (dim as u64) * 4,
            ))?;
        }
        index.insert(&read_row(&mut file, dim)?, &mut || Ok(()))?;
    }
    println!(
        "{}",
        json!({"stage":"build","records":count,"dim":dim,"query_start":first_query,"query_count":queries,"m":config.m,"ef_construction":config.ef_construction,"build_ns":started.elapsed().as_nanos(),"retained":index.retained_bytes(),"order":args[10]})
    );
    let path = Path::new(&args[11]);
    index.write_snapshot(
        BufWriter::new(File::create(path)?),
        &[1; 32],
        1,
        &mut || Ok(()),
    )?;
    println!(
        "{}",
        json!({"stage":"snapshot","bytes":path.metadata()?.len()})
    );

    let fractions: &[u32] = if args[9] == "scan" {
        &[1, 10, 100, 500, 1000, 2500, 5000, 10000]
    } else {
        &[10000]
    };
    let candidates: Vec<_> = fractions
        .iter()
        .map(|&p| {
            (
                p,
                (0..count as u32)
                    .filter(|&slot| selected(original(slot), p))
                    .collect::<Vec<_>>(),
            )
        })
        .collect();
    query_file.seek(std::io::SeekFrom::Start((first_query * dim * 4) as u64))?;
    for q in first_query..first_query + queries {
        let query = read_row(&mut query_file, dim)?;
        for (p, slots) in &candidates {
            let start = Instant::now();
            let mut exact = index.exact_slots(&query, 10, slots, &mut || Ok(()))?;
            let ns = start.elapsed().as_nanos();
            for hit in &mut exact {
                hit.slot = original(hit.slot);
            }
            println!(
                "{}",
                json!({"stage":"query","kind":"exact","q":q,"basis_points":p,"eligible":slots.len(),"ns":ns,"ids":hit_ids(&exact)})
            );
            for ef in [32, 96, 512, 1024] {
                let start = Instant::now();
                let mut approximate = index.search(
                    &query,
                    10,
                    ef,
                    |slot| selected(original(slot), *p),
                    &mut || Ok(()),
                )?;
                let ns = start.elapsed().as_nanos();
                for hit in &mut approximate {
                    hit.slot = original(hit.slot);
                }
                ensure!(
                    approximate.iter().all(|hit| selected(hit.slot, *p)),
                    "ineligible result"
                );
                println!(
                    "{}",
                    json!({"stage":"query","kind":"ann","q":q,"basis_points":p,"eligible":slots.len(),"ef":ef,"ns":ns,"ids":hit_ids(&approximate)})
                );
            }
        }
    }
    Ok(())
}
