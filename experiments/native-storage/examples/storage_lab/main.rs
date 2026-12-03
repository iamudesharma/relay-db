#[cfg(feature = "http-qualification")]
mod http;
mod io;
mod native;
mod phase72;
mod phase83;
mod queue;
mod runtime;
mod sqlite_sync;
mod voice;
use std::time::Instant;

use anyhow::Result;
use relay_native_storage_research::{Document, Mutation, Store};
use serde_json::json;

fn legacy() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let (file, counters) = io::MeasuredFile::create(&directory.path().join("profile.redb"))?;
    let store = Store::create_on_empty_backend(file)?;
    let mut results = Vec::new();
    for trial in 0..3 {
        for batch in [1, 8, 16, 32] {
            let payload = "p".repeat(384);
            let count = 80;
            for sample in 0..count {
                let key = format!("{trial}-{batch}-{sample}");
                let batch = (0..batch)
                    .map(|row| Mutation::Insert {
                        collection: "notes".into(),
                        document: Document {
                            id: format!("{key}-{row}"),
                            body: json!({"text": payload, "i": row}),
                        },
                    })
                    .collect::<Vec<_>>();
                let baseline = counters.snapshot();
                let began = Instant::now();
                store.transact(("bench", "local"), Some(&key), &batch)?;
                let elapsed = began.elapsed().as_nanos() as u64;
                results.push(json!({"trial":trial,"batch":batch.len(),"transaction_ns":elapsed,"io":counters.snapshot().since(baseline)}));
            }
        }
    }
    println!(
        "{}",
        serde_json::to_string(&json!({"type":"legacy_redb","samples":results}))?
    );
    Ok(())
}

fn batch(kind: &str, samples: usize, seed: u64) -> Result<()> {
    anyhow::ensure!(samples > 0 && samples <= 10_000);
    let directory = tempfile::tempdir()?;
    let (mut writer, _, counters) = native::open(kind, directory.path())?;
    writer.seed()?;
    let mut rows = Vec::new();
    for count in [1, 8, 16, 32, 64, 128, 256, 512, 1024] {
        for i in 0..samples {
            let baseline = counters.as_ref().map(|io| io.snapshot());
            let began = Instant::now();
            let profile = writer.apply(
                native::Write {
                    scope: i as u64 % native::PARTITIONS as u64,
                    key: count * 10_001 + i as u64,
                    first: (i as u64 * 113 + seed) % native::ROWS,
                    count,
                },
                true,
            )?;
            let elapsed = began.elapsed().as_nanos() as u64;
            let io = counters
                .as_ref()
                .zip(baseline)
                .map(|(io, start)| io.snapshot().since(start));
            rows.push(json!({"batch":count,"transaction_ns":elapsed,"queue_ns":0,
                "payload_bytes":profile.payload,"phase_ns":profile.ns,
                "allocated_pages":profile.allocated_pages,"io":io}));
        }
    }
    println!(
        "{}",
        serde_json::to_string(&json!({"type":"direct_batch", "engine":kind,
        "seed":seed,"phase_labels":native::PHASES,"samples":rows}))?
    );
    Ok(())
}

fn direct_reads(kind: &str, queries: usize, seed: u64) -> Result<()> {
    anyhow::ensure!((1..=1_000_000).contains(&queries));
    let root = tempfile::tempdir()?;
    let (mut writer, reader, _) = native::open(kind, root.path())?;
    writer.seed()?;
    let mut state = seed;
    let mut collect = |page: bool| -> Result<serde_json::Value> {
        let mut samples = Vec::with_capacity(queries);
        let mut rows = 0;
        let phase = Instant::now();
        for _ in 0..queries {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let shard_scope = (state >> 32) % native::PARTITIONS as u64;
            let id = (state >> 47) % native::ROWS;
            let began = Instant::now();
            if page {
                rows += reader.tagged_page(shard_scope, ((state >> 24) % 4) as u8, id / 2, 16)?;
            } else {
                reader.point(shard_scope, id)?;
                rows += 1;
            }
            samples.push(began.elapsed().as_nanos() as u64);
        }
        let total = phase.elapsed().as_secs_f64();
        samples.sort_unstable();
        let rank = |pct: usize| samples[(queries * pct).div_ceil(100) - 1];
        Ok(
            json!({"queries":queries,"returned_rows":rows,"queries_per_second":queries as f64/total,
            "wall_seconds":total,"p50_ns":rank(50),"p95_ns":rank(95),"p99_ns":rank(99),"samples_ns":samples}),
        )
    };
    let point = collect(false)?;
    let indexed = collect(true)?;
    println!(
        "{}",
        json!({"type":"direct_read","engine":kind,"seed":seed,"point":point,"secondary_16":indexed})
    );
    Ok(())
}

fn run_native(kind: &str, shards: usize, config: queue::Config) -> Result<serde_json::Value> {
    let root = tempfile::tempdir()?;
    let mut workers = Vec::new();
    for id in 0..shards {
        let path = root.path().join(format!("shard-{id}"));
        std::fs::create_dir(&path)?;
        let (mut writer, reader, counters) = native::open(kind, &path)?;
        writer.seed()?;
        workers.push(queue::Shard {
            read: Box::new(move |scope, id, _| reader.point(scope, id).map(|()| None)),
            write: vec![Box::new(move |job| writer.apply(job, false))],
            counters,
        });
    }
    queue::run(workers, config, root.path())
}

fn main() -> Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let words = args.iter().map(String::as_str).collect::<Vec<_>>();
    match words.as_slice() {
        #[cfg(feature = "http-qualification")]
        ["http-server", profile] => runtime::executor()?.block_on(http::serve(profile)),
        ["legacy"] => legacy(),
        ["voice", clients] => voice::run(clients.parse()?, false),
        ["voice", backend @ ("native" | "sqlite"), clients] => {
            voice::run(clients.parse()?, *backend == "native")
        }
        [
            "phase72",
            mode @ ("concurrency" | "native-concurrency"),
            shards,
            clients,
            seconds,
            read_pct,
            readers,
            queue_capacity,
            tenants_per_shard,
        ] => {
            println!(
                "{}",
                serde_json::to_string(&phase72::concurrency(
                    shards.parse()?,
                    clients.parse()?,
                    seconds.parse()?,
                    read_pct.parse()?,
                    readers.parse()?,
                    queue_capacity.parse()?,
                    tenants_per_shard.parse()?,
                    *mode == "native-concurrency",
                )?)?
            );
            Ok(())
        }
        [
            "phase72",
            "isolation",
            shards,
            voice,
            bulk,
            realtime,
            seconds,
            backend @ ..,
        ] => {
            let native = match backend {
                [] | ["sqlite"] => false,
                ["native"] => true,
                _ => anyhow::bail!("expected sqlite or native backend"),
            };
            println!(
                "{}",
                serde_json::to_string(&phase72::isolation(
                    shards.parse()?,
                    voice.parse()?,
                    bulk.parse()?,
                    realtime.parse()?,
                    seconds.parse()?,
                    native,
                )?)?
            );
            Ok(())
        }
        ["read", kind, samples, seed] => direct_reads(kind, samples.parse()?, seed.parse()?),
        ["batch", kind, samples, seed] => batch(kind, samples.parse()?, seed.parse()?),
        ["verify", kind] => native::correctness(kind),
        ["fault", kind] => native::fault(kind),
        ["versions"] => {
            println!(
                "{}",
                json!({"redb":"5.0.0", "rusqlite":"0.42.0", "sqlite":rusqlite::version()})
            );
            Ok(())
        }
        [
            "mixed",
            path,
            kind,
            shards,
            seconds,
            millis,
            rate,
            ratio,
            pattern,
            records,
            seed,
        ] => {
            let shards = shards.parse()?;
            anyhow::ensure!(
                [1, 2, 4, 8, 16, 32].contains(&shards),
                "invalid shard count"
            );
            let read_pct = ratio.parse()?;
            anyhow::ensure!(
                [100, 99, 95, 90, 80, 50, 20, 0].contains(&read_pct),
                "invalid read ratio"
            );
            let pattern = match *pattern {
                "uniform" => "uniform",
                "hot-key" => "hot-key",
                "skewed-tenant" => "skewed-tenant",
                _ => anyhow::bail!("invalid access pattern"),
            };
            let config = queue::Config {
                seconds: seconds.parse()?,
                millis: millis.parse()?,
                rate: rate.parse()?,
                read_pct,
                pattern,
                batch: records.parse()?,
                seed: seed.parse()?,
            };
            anyhow::ensure!(
                config.seconds <= 7200 && config.millis < 1000,
                "mixed benchmark accepts up to 7200 seconds and a millisecond remainder below 1000"
            );
            anyhow::ensure!(
                (1..=100_000).contains(&config.rate) && (1..=1024).contains(&config.batch)
            );
            let report = match (*path, *kind) {
                ("native", _) => run_native(kind, shards, config)?,
                ("runtime", "sqlite" | "native") => runtime::run(kind, shards, config, 1, path)?,
                (
                    "runtime-concurrent" | "runtime-checkpoint" | "runtime-overflow"
                    | "runtime-fullfsync",
                    "sqlite" | "native",
                ) => runtime::run(kind, shards, config, 4, path)?,
                (path, "sqlite" | "native") if phase83::is_scenario(path) => {
                    runtime::run(kind, shards, config, phase83::submitters()?, path)?
                }
                _ => anyhow::bail!("unsupported embedded runtime engine"),
            };
            println!(
                "{}",
                serde_json::to_string(
                    &json!({"type":"mixed","path":path,"engine":kind,"result":report})
                )?
            );
            Ok(())
        }
        _ => anyhow::bail!(
            "use legacy, batch ENGINE SAMPLES SEED, read ENGINE SAMPLES SEED, verify ENGINE, fault ENGINE, voice CLIENTS, or mixed PATH ENGINE SHARDS SECONDS MILLIS RATE READ_PCT PATTERN RECORDS SEED"
        ),
    }
}
