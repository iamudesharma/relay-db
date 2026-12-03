//! Derived index measurement. Database admission and durable writes run in the
//! separate authenticated mixed-workload fixture.
use anyhow::{Context, Result};
use relay_core::{
    Distance,
    retrieval_vector::{HnswConfig, HnswIndex, VectorHit},
};
use serde_json::json;
use std::{
    fs::File,
    io::{BufReader, BufWriter, Read},
    path::PathBuf,
    time::Instant,
};

fn synthetic(id: u64, dim: usize) -> Vec<f32> {
    let mut state = id.wrapping_add(1).wrapping_mul(0x9e3779b97f4a7c15);
    (0..dim)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let bits = (state.wrapping_mul(0x2545f4914f6cdd1d) >> 40) as i32;
            (bits - (1 << 23)) as f32 / (1 << 23) as f32
        })
        .collect()
}
fn row(input: &mut Option<BufReader<File>>, slot: u64, dim: usize) -> Result<Vec<f32>> {
    if let Some(f) = input {
        let mut bytes = vec![0; dim * 4];
        f.read_exact(&mut bytes)?;
        Ok(bytes
            .chunks_exact(4)
            .map(|b| f32::from_le_bytes(b.try_into().unwrap()))
            .collect())
    } else {
        Ok(synthetic(slot, dim))
    }
}
fn ids(v: &[VectorHit]) -> Vec<u32> {
    v.iter().map(|h| h.slot).collect()
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    anyhow::ensure!(
        args.len() == 5 || args.len() == 7,
        "count dim queries budget_mib [corpus.f32 holdout.f32]"
    );
    let count = args[1].parse::<usize>()?;
    let dim = args[2].parse::<usize>()?;
    let queries = args[3].parse::<usize>()?;
    let budget = args[4].parse::<usize>()? << 20;
    let mut corpus = args.get(5).map(File::open).transpose()?.map(BufReader::new);
    let mut heldout = args.get(6).map(File::open).transpose()?.map(BufReader::new);
    let name = if corpus.is_some() {
        "esci-e5"
    } else {
        "uniform-synthetic"
    };
    let config = HnswConfig::default();
    let bytes = HnswIndex::estimated_bytes(dim, config, count)?;
    println!(
        "{}",
        json!({"event":"configuration","corpus":name,"count":count,"dim":dim,"queries":queries,"budget":budget,"reservation":bytes,"m":config.m,"ef_construction":config.ef_construction})
    );
    if bytes > budget {
        anyhow::ensure!(
            matches!(
                HnswIndex::new(dim, Distance::Cosine, config, count, budget),
                Err(relay_core::Error::Overloaded)
            ),
            "expected bounded rejection"
        );
        println!(
            "{}",
            json!({"event":"admission","admitted":false,"reason":"index memory budget","reservation":bytes,"budget":budget})
        );
        return Ok(());
    }
    let mut idx = HnswIndex::new(dim, Distance::Cosine, config, count, budget)?;
    let start = Instant::now();
    for i in 0..count {
        let v = row(&mut corpus, i as u64, dim)?;
        idx.insert(&v, &mut || Ok(()))?;
        if (i + 1) % 10000 == 0 {
            println!(
                "{}",
                json!({"event":"ingest","rows":i+1,"elapsed_ns":start.elapsed().as_nanos()})
            );
        }
    }
    let build_ns = start.elapsed().as_nanos();
    println!(
        "{}",
        json!({"event":"built","rows":count,"build_ns":build_ns,"retained_bytes":idx.retained_bytes(),"peak_search_prediction":HnswIndex::query_bytes(count,512)?})
    );
    let snapshot = tempfile::tempdir()?;
    let path: PathBuf = snapshot.path().join("index");
    let start = Instant::now();
    idx.write_snapshot(
        BufWriter::new(File::create(&path)?),
        &[12; 32],
        41,
        &mut || Ok(()),
    )?;
    File::open(&path)?.sync_all()?;
    let write_ns = start.elapsed().as_nanos();
    drop(idx);
    let start = Instant::now();
    let mut idx = HnswIndex::read_snapshot(
        BufReader::new(File::open(&path)?),
        &[12; 32],
        41,
        budget,
        &mut || Ok(()),
    )?;
    println!(
        "{}",
        json!({"event":"snapshot","disk_bytes":path.metadata()?.len(),"write_sync_ns":write_ns,"reopen_verify_ns":start.elapsed().as_nanos()})
    );
    let selective: Vec<_> = (0..count as u32).filter(|i| i % 100 == 7).collect();
    for i in 0..queries {
        let q = row(&mut heldout, 0x1_0000_0000 + i as u64, dim)?;
        for filter in [false, true] {
            let st = Instant::now();
            let ground = if filter {
                idx.exact_slots(&q, 100, &selective, &mut || Ok(()))?
            } else {
                idx.search_exact(&q, 100, |_| true, &mut || Ok(()))?
            };
            println!(
                "{}",
                json!({"event":"exact","query":i,"filter":filter,"ns":st.elapsed().as_nanos(),"ids":ids(&ground)})
            );
            for ef in [32, 96, 192, 512] {
                let k = if ef < 100 { 10 } else { 100 };
                let st = Instant::now();
                let hits = idx.search(&q, k, ef, |s| !filter || s % 100 == 7, &mut || Ok(()))?;
                let ns = st.elapsed().as_nanos();
                anyhow::ensure!(
                    hits.iter().all(|h| !filter || h.slot % 100 == 7),
                    "hard filter violation"
                );
                println!(
                    "{}",
                    json!({"event":"ann","query":i,"filter":filter,"ns":ns,"ef":ef,"k":k,"ids":ids(&hits)})
                );
            }
        }
    }
    let st = Instant::now();
    for slot in 0..count.min(100) as u32 {
        idx.delete(slot)?;
    }
    let deletion_ns = st.elapsed().as_nanos();
    let q = synthetic(719, dim);
    let check = idx.search(&q, 10, 64, |_| true, &mut || Ok(()))?;
    anyhow::ensure!(check.iter().all(|h| h.slot >= 100), "stale deleted slot");
    println!(
        "{}",
        json!({"event":"mutations","deletes":count.min(100),"deletion_ns":deletion_ns,"hits":ids(&check),"live":idx.len()})
    );
    std::io::Write::flush(&mut std::io::stdout()).context("flushing vector capture")?;
    Ok(())
}
