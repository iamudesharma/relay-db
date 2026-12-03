//! Compare actual shared WAL frames for reproducible synthetic application payloads.

use std::{
    fs,
    io::{self, Write},
    path::Path,
    process::{self, Command},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use miniz_oxide::deflate::compress_to_vec_zlib;
use relay_storage_native::{
    CheckpointSchedule, CommitOptions, Config, FileIoStats, MAX_VALUE_BYTES, MemoryBudget,
    WriteBatch,
    shared_wal::{DomainConfig, SharedDomain, SharedWal},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const KEYS: usize = 64;
const BATCH: usize = 8;
const BINARY_BYTES: usize = 11_520;
const CACHE_PAGES: usize = 512;
const DIRTY_PAGES: usize = 256;
const BUDGET_BYTES: usize = 64 << 20;
const CHECKPOINT_BYTES: u64 = 48 << 20;
const SEGMENT_BYTES: u64 = 64 << 20;
const RETAINED_BYTES: u64 = 128 << 20;
const SEGMENT_NAME: &str = "segment-0000000000000000";

#[derive(Clone, Copy)]
enum Corpus {
    RepetitiveJson,
    StructuredJson,
    Voice,
    Product,
    Graph,
    Embedding(usize),
    RandomBinary,
    Compressed,
}

impl Corpus {
    fn parse(name: &str) -> Result<Self> {
        Ok(match name {
            "repetitive-json" => Self::RepetitiveJson,
            "structured-json" => Self::StructuredJson,
            "voice-transcript" => Self::Voice,
            "product-description" => Self::Product,
            "graph-records" => Self::Graph,
            "embedding-384" => Self::Embedding(384),
            "embedding-768" => Self::Embedding(768),
            "embedding-1536" => Self::Embedding(1536),
            "embedding-3072" => Self::Embedding(3072),
            "random-binary" => Self::RandomBinary,
            "precompressed-zlib" => Self::Compressed,
            _ => bail!("unknown compression corpus {name}"),
        })
    }

    fn value(self, seed: u64, id: usize, revision: usize) -> Result<Vec<u8>> {
        let mut random =
            Random(seed ^ (id as u64).rotate_left(25) ^ (revision as u64).rotate_left(43));
        let data = match self {
            Self::RepetitiveJson => json!({
                "customer_id": id, "revision": revision, "status": "delivered",
                "notes": "Leave by the side entrance. Confirm delivery before closing. ".repeat(28),
            }),
            Self::StructuredJson => structured(&mut random, id, revision),
            Self::Voice => transcript(&mut random, id, revision),
            Self::Product => product(&mut random, id, revision),
            Self::Graph => graph(id, revision),
            Self::Embedding(dimensions) => return Ok(embedding(&mut random, dimensions)),
            Self::RandomBinary => return Ok(random.bytes()),
            Self::Compressed => return Ok(compressed_value(&mut random)),
        };
        Ok(serde_json::to_vec(&data)?)
    }
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = self.0;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        value ^ (value >> 31)
    }

    fn choose<'a>(&mut self, values: &[&'a str]) -> &'a str {
        values[self.next() as usize % values.len()]
    }

    fn bytes(&mut self) -> Vec<u8> {
        (0..BINARY_BYTES / 8)
            .flat_map(|_| self.next().to_le_bytes())
            .collect()
    }
}

fn structured(random: &mut Random, id: usize, revision: usize) -> Value {
    let mut lines = Vec::new();
    for _ in 0..3 + random.next() % 8 {
        lines.push(json!({
            "sku": format!("{}-{:016x}", random.choose(&["KT", "BT", "CL", "SP"]), random.next()),
            "units": 1 + random.next() % 8,
            "unit_cents": 40 + random.next() % 120_000,
            "tax_exempt": random.next().is_multiple_of(7),
            "discounts": [random.next() % 80, random.next() % 14],
            "fulfillment": {"zone": random.choose(&["north", "metro", "southwest"]), "tracking": format!("{:016x}", random.next())},
        }));
    }
    json!({
        "order_id": format!("ORD-{id:06}"), "revision": revision,
        "currency": random.choose(&["USD", "GBP", "EUR"]),
        "state": random.choose(&["pending", "fulfilled", "partial", "returned"]),
        "shipping": {"town": random.choose(&["Portland", "Leeds", "Bilbao", "Austin"]), "postal": random.next() % 100_000},
        "lines": lines,
    })
}

fn transcript(random: &mut Random, id: usize, revision: usize) -> Value {
    let issue = random.choose(&[
        "shipment arrived without the mounting bracket",
        "tracking shows delivered but the parcel is missing",
        "spare filter does not fit the new model",
        "refund was split across two transactions",
    ]);
    let item = random.choose(&[
        "portable lamp",
        "air purifier",
        "camping stove",
        "water filter",
    ]);
    let location = random.choose(&[
        "parcel locker",
        "side entrance",
        "reception desk",
        "covered porch",
    ]);
    let deadline = random.choose(&[
        "Thursday morning",
        "Monday evening",
        "tomorrow at noon",
        "Friday afternoon",
    ]);
    let turns = [
        ("customer", format!("I need help with the {item} I ordered. The {issue}.")),
        ("agent", "I can review the order notes and the carrier updates with you. Which delivery location should I look for?".into()),
        ("customer", format!("Please check the {location}. The earlier confirmation used that location, and I need a resolution by {deadline}.")),
        ("agent", format!("I found the original delivery instruction for the {location}. I can submit an investigation with the order details and request a status update by {deadline}.")),
        ("customer", "That works. Please add a written summary to the account so I can refer to it without repeating this conversation.".into()),
        ("agent", "I saved the delivery note and the preferred follow-up time. The account timeline will show the case number and the next available action.".into()),
    ];
    let utterances: Vec<_> = turns.into_iter().enumerate().map(|(turn, (speaker, text))| {
        let start = turn as u64 * 4200;
        json!({"speaker": speaker, "text": text, "start_ms": start, "end_ms": start + 980 + random.next() % 2500, "confidence_permille": 880 + random.next() % 120})
    }).collect();
    json!({"session": format!("CALL-{id:06}"), "revision": revision, "utterances": utterances})
}

fn product(random: &mut Random, id: usize, revision: usize) -> Value {
    let (category, use_case, feature) = [
        (
            "trail lantern",
            "camp lighting",
            "dimmable panel and hanging loop",
        ),
        (
            "compact air purifier",
            "bedroom filtration",
            "replaceable two-stage filter",
        ),
        (
            "ridge hiking pack",
            "day trips",
            "adjustable chest strap and bottle pockets",
        ),
        (
            "field repair stand",
            "bicycle maintenance",
            "folding legs and rotating clamp",
        ),
        (
            "pour-over kettle",
            "temperature-controlled brewing",
            "graduated fill line and balanced handle",
        ),
    ][id % 5];
    let finish = random.choose(&["graphite", "sandstone", "forest green", "slate blue"]);
    let size = random.choose(&["compact", "standard", "extended"]);
    let location = random.choose(&["entry shelf", "workbench", "camp table", "utility cabinet"]);
    json!({
        "sku": format!("SKU-{id:06}"), "revision": revision, "title": format!("{size} {category}"),
        "summary": format!("This {finish} {category} is designed for {use_case}. It includes a {feature}. The {size} configuration stores on a {location}; check the size chart before selecting accessories."),
        "care": "Wipe the exterior with a clean cloth. Review the user guide before replacing removable parts. Store the included parts together for future servicing.",
        "details": {"finish": finish, "size": size, "mass_g": 320 + random.next() % 4900, "price_cents": 3500 + random.next() % 18000},
        "availability": [{"warehouse": "east", "quantity": random.next() % 120}, {"warehouse": "west", "quantity": random.next() % 120}],
        "accessories": [format!("KIT-{id:06}"), format!("CASE-{id:06}")],
    })
}

fn graph(id: usize, revision: usize) -> Value {
    let cluster = id / 4;
    let customer = format!("customer:{cluster:06}");
    let product = format!("product:{cluster:06}");
    match id % 4 {
        0 => {
            json!({"kind": "node", "label": "customer", "tenant": "demo", "id": customer, "revision": revision, "properties": {"segment": "frequent-buyer", "country": "US", "preferred_channel": "chat"}})
        }
        1 => {
            let size = ["medium", "large"][cluster % 2];
            json!({"kind": "node", "label": "product", "tenant": "demo", "id": product, "revision": revision, "properties": {"category": "outdoor", "active": true, "size": size}})
        }
        2 | 3 => {
            let label = if id % 4 == 2 { "prefers" } else { "purchased" };
            json!({"kind": "edge", "tenant": "demo", "label": label, "from": customer, "to": product,
                "valid_from_ms": 1_730_000_000_000u64 + revision as u64 * 86_400_000,
                "valid_to_ms": null,
                "evidence": {"source": "conversation", "id": format!("call-{cluster}-r{revision}"), "span": [2, 4]},
                "properties": {"confidence_milli": 750 + cluster * 7, "channel": "voice"}})
        }
        _ => unreachable!(),
    }
}

fn embedding(random: &mut Random, dimensions: usize) -> Vec<u8> {
    let values: Vec<_> = (0..dimensions)
        .map(|_| (random.next() >> 40) as f32 / (1 << 23) as f32 - 1.0)
        .collect();
    let norm = values.iter().map(|value| value * value).sum::<f32>().sqrt();
    values
        .into_iter()
        .flat_map(|value| (value / norm).to_le_bytes())
        .collect()
}

fn compressed_value(random: &mut Random) -> Vec<u8> {
    let block = random.bytes();
    compress_to_vec_zlib(&block.repeat(3), 6)
}

fn domain_config(compact: bool) -> DomainConfig {
    DomainConfig {
        shards: 1,
        segment_bytes: SEGMENT_BYTES,
        retained_bytes: RETAINED_BYTES,
        group_delay: Duration::from_millis(1),
        prepare_wal_envelopes: true,
        compact_wal: compact,
        adaptive_groups: false,
        ..DomainConfig::default()
    }
}

fn engine_config(budget: Arc<MemoryBudget>) -> Config {
    Config {
        cache_pages: CACHE_PAGES,
        dirty_cache_pages: DIRTY_PAGES,
        memory_budget: Some(budget),
        checkpoint_bytes: CHECKPOINT_BYTES,
        checkpoint_schedule: CheckpointSchedule {
            coalesce_dirty: true,
            background_sync: true,
            ..CheckpointSchedule::foreground_aware(0)
        },
        ..Config::default()
    }
}

#[cfg(any(target_vendor = "apple", target_os = "linux"))]
fn process_cpu_ns() -> Option<u64> {
    use rustix::time::{ClockId, clock_gettime};
    let time = clock_gettime(ClockId::ProcessCPUTime);
    Some(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
}

#[cfg(not(any(target_vendor = "apple", target_os = "linux")))]
fn process_cpu_ns() -> Option<u64> {
    None
}

#[derive(Serialize, Deserialize)]
struct Timing {
    wall_ns: u64,
    process_cpu_ns: Option<u64>,
}

struct Timer {
    wall: Instant,
    cpu_ns: Option<u64>,
}

impl Timer {
    fn start() -> Self {
        Self {
            wall: Instant::now(),
            cpu_ns: process_cpu_ns(),
        }
    }

    fn stop(self) -> Timing {
        Timing {
            wall_ns: self.wall.elapsed().as_nanos() as u64,
            process_cpu_ns: process_cpu_ns()
                .zip(self.cpu_ns)
                .map(|(after, before)| after - before),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct WalUsage {
    decoded_bytes: u64,
    decoded_layout: Value,
    stored_payload_bytes: u64,
    appended_bytes: u64,
    retained_bytes: u64,
    peak_retained_bytes: u64,
    barriers: u64,
    compact_frames: u64,
    raw_frames: u64,
    producer_prepare_ns: u64,
    append_ns: u64,
    sync_ns: u64,
}

#[derive(Serialize, Deserialize)]
struct Written {
    sequence: u64,
    input_bytes: u64,
    input_sha256: String,
    write_samples: Vec<Timing>,
    read_samples_ns: Vec<u64>,
    wal: WalUsage,
    data_io: Value,
    writeback: Value,
    reservations: Value,
}

fn reservations(budget: &MemoryBudget) -> Value {
    let usage = budget.breakdown();
    let classes: serde_json::Map<String, Value> = usage
        .classes
        .into_iter()
        .map(|item| {
            (
                item.class.name().into(),
                json!({"reserved": item.reserved, "peak_reserved": item.peak_reserved}),
            )
        })
        .collect();
    json!({"capacity": usage.capacity, "live": usage.reserved, "peak": usage.peak_reserved, "classes": classes})
}

fn file_io(after: FileIoStats, before: FileIoStats) -> Value {
    json!({
        "reads": after.reads - before.reads, "read_bytes": after.read_bytes - before.read_bytes,
        "writes": after.writes - before.writes, "write_bytes": after.write_bytes - before.write_bytes,
        "syncs": after.syncs - before.syncs, "sync_ns": after.sync_ns - before.sync_ns,
        "resizes": after.resizes - before.resizes,
    })
}

fn key(id: usize) -> [u8; 4] {
    (id as u32).to_be_bytes()
}

fn write(root: &Path, corpus: Corpus, compact: bool, batches: usize, seed: u64) -> Result<()> {
    let budget = Arc::new(MemoryBudget::new(BUDGET_BYTES));
    let domain = SharedDomain::open(
        root,
        domain_config(compact),
        engine_config(Arc::clone(&budget)),
    )?;
    let engine = domain.shard(1)?;
    let before = engine.file_io_stats().0;
    let mut input_digest = Sha256::new();
    let mut input_bytes = 0;
    let mut write_samples = Vec::with_capacity(batches);
    let mut read_samples_ns = Vec::with_capacity(batches);
    for batch_id in 0..batches {
        let start = batch_id * BATCH % KEYS;
        let revision = batch_id / (KEYS / BATCH);
        let mut writes = WriteBatch::new();
        for id in start..start + BATCH {
            let value = corpus.value(seed, id, revision)?;
            ensure!(value.len() <= MAX_VALUE_BYTES);
            input_digest.update(key(id));
            input_digest.update((value.len() as u64).to_le_bytes());
            input_digest.update(&value);
            input_bytes += value.len() as u64;
            writes.put(key(id), value);
        }
        let began = Timer::start();
        engine.commit(writes, CommitOptions::default())?;
        write_samples.push(began.stop());
        let selected = start + batch_id % BATCH;
        let began = Instant::now();
        let found = engine.get(&key(selected))?;
        read_samples_ns.push(began.elapsed().as_nanos() as u64);
        ensure!(found == Some(corpus.value(seed, selected, revision)?));
    }
    let stats = domain.stats();
    let after = engine.file_io_stats().0;
    let checkpoints = engine.checkpoint_stats();
    let working_set = engine.working_set();
    let frames = engine.wal_commit_stats().frames;
    ensure!(stats.active_segment == 0 && stats.segment_rotations == 0);
    ensure!(checkpoints.completed == 0);
    ensure!(
        stats.logical_transactions == batches as u64 && stats.shard_submissions == batches as u64
    );
    ensure!(!stats.recovery_required && stats.rejected_groups == 0 && stats.failed_groups == 0);
    let written = Written {
        sequence: engine.sequence(),
        input_bytes,
        input_sha256: format!("{:x}", input_digest.finalize()),
        write_samples,
        read_samples_ns,
        wal: WalUsage {
            decoded_bytes: stats.logical_payload_bytes,
            decoded_layout: json!({
                "leaf_image_bytes": frames.leaf_image_bytes,
                "internal_image_bytes": frames.internal_image_bytes,
                "overflow_image_bytes": frames.overflow_image_bytes,
                "page_id_bytes": frames.page_id_bytes,
                "frame_header_bytes": frames.frame_header_bytes,
                "checksum_bytes": frames.checksum_bytes,
                "commit_body_bytes": frames.commit_body_bytes,
                "retirement_bytes": frames.retirement_bytes,
            }),
            stored_payload_bytes: stats.appended_bytes - stats.envelope_overhead_bytes,
            appended_bytes: stats.appended_bytes,
            retained_bytes: stats.retained_bytes,
            peak_retained_bytes: stats.peak_retained_bytes,
            barriers: stats.barriers,
            compact_frames: stats.compact_submissions,
            raw_frames: stats.shard_submissions - stats.compact_submissions,
            producer_prepare_ns: stats.envelope_prepare_ns,
            append_ns: stats.append_ns,
            sync_ns: stats.sync_ns,
        },
        data_io: file_io(after, before),
        writeback: json!({
            "pressure_pages": checkpoints.pressure_writeback_pages,
            "pressure_internal_pages": checkpoints.pressure_writeback_internal_pages,
            "pressure_ns": checkpoints.pressure_writeback_ns,
            "idle_pages": checkpoints.idle_writeback_pages,
            "retired_dirty_images": working_set.retired_dirty_images,
            "dirty_pages": working_set.dirty_cache_pages,
        }),
        reservations: reservations(&budget),
    };
    // A normal Engine drop checkpoints. Leave acknowledged frames for the parent.
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &written)?;
    writeln!(stdout)?;
    stdout.flush()?;
    process::exit(0)
}

fn frame_scan(root: &Path, bytes: u64, batches: usize, decoded_bytes: u64) -> Result<Timing> {
    let segment = root.join(SEGMENT_NAME);
    ensure!(fs::metadata(&segment)?.len() == bytes);
    let timer = Timer::start();
    let (_, frames) = SharedWal::open(&segment)?;
    let timing = timer.stop();
    ensure!(frames.len() == batches);
    ensure!(
        frames
            .iter()
            .map(|frame| frame.commit.payload.len() as u64)
            .sum::<u64>()
            == decoded_bytes
    );
    ensure!(
        fs::metadata(segment)?.len() == bytes,
        "frame scan altered segment tail"
    );
    Ok(timing)
}

fn recover(root: &Path, corpus: Corpus, batches: usize, seed: u64, sequence: u64) -> Result<Value> {
    let budget = Arc::new(MemoryBudget::new(BUDGET_BYTES));
    let timer = Timer::start();
    // Use the current reader with compact writing off in both arms.
    let domain = SharedDomain::open(
        root,
        domain_config(false),
        engine_config(Arc::clone(&budget)),
    )?;
    let timing = timer.stop();
    let engine = domain.shard(1)?;
    ensure!(engine.sequence() == sequence && sequence == batches as u64);
    let data_io = file_io(engine.file_io_stats().0, FileIoStats::default());
    let batches_per_pass = KEYS / BATCH;
    for id in 0..KEYS {
        let revision = (batches - 1 - id / BATCH) / batches_per_pass;
        ensure!(engine.get(&key(id))? == Some(corpus.value(seed, id, revision)?));
    }
    Ok(json!({
        "timing": timing, "verified_keys": KEYS, "recovered_sequence": engine.sequence(),
        "data_io": data_io, "reservations": reservations(&budget),
    }))
}

fn run(name: &str, mode: &str, batches: usize, seed: u64, corpus: Corpus) -> Result<()> {
    let root = tempfile::tempdir()?;
    let output = Command::new(std::env::current_exe()?)
        .args([
            "--write",
            name,
            mode,
            &batches.to_string(),
            &seed.to_string(),
        ])
        .arg(root.path())
        .output()?;
    ensure!(
        output.status.success(),
        "writer {}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let written: Written =
        serde_json::from_slice(&output.stdout).context("decoding writer counters")?;
    let decode = frame_scan(
        root.path(),
        written.wal.appended_bytes,
        batches,
        written.wal.decoded_bytes,
    )?;
    let recovery = recover(root.path(), corpus, batches, seed, written.sequence)?;
    println!(
        "{}",
        json!({
            "type": "compression_workload", "corpus": name, "mode": mode,
            "configuration": {"seed": seed, "batches": batches, "keys": KEYS, "mutations_per_batch": BATCH,
                "shards": 1, "dwell_micros": 1000, "segment_bytes": SEGMENT_BYTES,
                "retained_limit_bytes": RETAINED_BYTES, "checkpoint_bytes": CHECKPOINT_BYTES,
                "cache_pages": CACHE_PAGES, "dirty_pages": DIRTY_PAGES, "budget_bytes": BUDGET_BYTES,
                "adaptive_groups": false, "coalesced_checkpoints": true, "background_sync": true,
                "producer_preparation": true,
                "sync": "File::sync_all"},
            "foreground": written, "frame_validation_and_decode": decode,
            "recovery": recovery,
        })
    );
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let (name, mode, batches, seed, root) = match args.as_slice() {
        [name, mode, batches, seed] => (name, mode, batches, seed, None),
        [flag, name, mode, batches, seed, root] if flag == "--write" => {
            (name, mode, batches, seed, Some(root))
        }
        _ => bail!("usage: phase85_compression <corpus> <raw|compact> <batches> <seed>"),
    };
    let corpus = Corpus::parse(name)?;
    let compact = match mode.as_str() {
        "raw" => false,
        "compact" => true,
        _ => bail!("WAL mode must be raw or compact"),
    };
    let batches = batches.parse()?;
    let seed = seed.parse()?;
    ensure!((KEYS / BATCH..=128).contains(&batches));
    if let Some(root) = root {
        return write(Path::new(root), corpus, compact, batches, seed);
    }
    run(name, mode, batches, seed, corpus)
}

#[cfg(test)]
mod tests {
    use super::*;
    use miniz_oxide::inflate::decompress_to_vec_zlib;

    #[test]
    fn embedding_fixtures_are_dense_finite_float32_at_requested_dimensions() -> Result<()> {
        for dimensions in [384, 768, 1536, 3072] {
            let corpus = Corpus::Embedding(dimensions);
            let bytes = corpus.value(73, 9, 2)?;
            assert_eq!(bytes.len(), dimensions * 4);
            let norm = bytes
                .chunks_exact(4)
                .map(|bytes| {
                    let value = f32::from_le_bytes(bytes.try_into().unwrap());
                    value * value
                })
                .sum::<f32>();
            assert!((norm - 1.0).abs() < 1e-5);
            assert_eq!(bytes, corpus.value(73, 9, 2)?);
            assert_ne!(bytes, corpus.value(73, 9, 3)?);
        }
        Ok(())
    }

    #[test]
    fn compressed_fixture_contains_independent_zlib_streams() -> Result<()> {
        let payload = Corpus::Compressed.value(7, 1, 2)?;
        let raw = Corpus::RandomBinary.value(7, 1, 2)?;
        assert_eq!(decompress_to_vec_zlib(&payload).unwrap(), raw.repeat(3));
        assert_ne!(payload, Corpus::Compressed.value(7, 2, 2)?);
        Ok(())
    }
}
