//! Seed 64 KiB values, then sample, replace, checkpoint, reopen and verify them.
use std::{
    collections::BTreeMap,
    error::Error,
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

use relay_storage_native::{
    CommitOptions, Config, Engine, FileVfs, MAX_VALUE_BYTES, PAGE_SIZE, Vfs, WriteBatch,
};

struct DataFile {
    file: FileVfs,
    pages: [AtomicU64; 6],
}

impl Vfs for DataFile {
    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        self.file.write_at(offset, data)?;
        for page in data.chunks_exact(PAGE_SIZE) {
            self.pages[usize::from(page[4])].fetch_add(1, Relaxed);
        }
        Ok(())
    }
    fn read_at(&self, offset: u64, data: &mut [u8]) -> io::Result<()> {
        self.file.read_at(offset, data)
    }
    fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }
    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
    fn truncate(&self, len: u64) -> io::Result<()> {
        self.file.truncate(len)
    }
}

fn open(root: &Path) -> Result<(Engine, Arc<DataFile>), Box<dyn Error>> {
    let data = Arc::new(DataFile {
        file: FileVfs::open(&root.join("data"))?,
        pages: Default::default(),
    });
    let wal = Arc::new(FileVfs::open(&root.join("wal"))?);
    let config = Config {
        cache_pages: 2048,
        ..Config::default()
    };
    let engine = Engine::open_with_vfs(data.clone(), wal, config)?;
    Ok((engine, data))
}

fn value(id: u64, version: u64) -> Vec<u8> {
    let mut value = vec![((id ^ version) % 251) as u8; MAX_VALUE_BYTES];
    value[..8].copy_from_slice(&id.to_le_bytes());
    value[8..16].copy_from_slice(&version.to_le_bytes());
    value
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut arguments = std::env::args().skip(1).peekable();
    let stream = arguments.next_if(|arg| arg == "--stream").is_some();
    let args = arguments
        .map(|arg| arg.parse::<u64>())
        .collect::<Result<Vec<_>, _>>()?;
    let [rows, operations, seed] = args[..] else {
        return Err("usage: overflow_random [--stream] ROWS OPERATIONS SEED".into());
    };
    if !(1..=1_000_000).contains(&rows) || !(1..=1_000_000).contains(&operations) {
        return Err("workload outside example limits".into());
    }
    // Isolated scalar CRC throughput for the same 4 KiB checksummed page size.
    // Integrated page decode also checks structure and traverses slot ranges.
    let page = [0x52; PAGE_SIZE];
    let crc = crc::Crc::<u32, crc::Table<16>>::new(&crc::CRC_32_ISCSI);
    let started = Instant::now();
    for _ in 0..8192 {
        let page = std::hint::black_box(&page);
        let mut checksum = crc.digest();
        checksum.update(&page[..32]);
        checksum.update(&[0; 4]);
        checksum.update(&page[36..]);
        std::hint::black_box(checksum.finalize());
    }
    let crc_ns = started.elapsed().as_nanos() as f64 / 8192.0;
    println!(
        "{}",
        serde_json::json!({
            "phase": "crc32c", "bytes_per_checksum": PAGE_SIZE,
            "repetitions": 8192, "ns_per_checksum": crc_ns,
        })
    );
    let temp = tempfile::tempdir()?;
    let (engine, file) = open(temp.path())?;
    let start = Instant::now();
    for first in (0..rows).step_by(16) {
        let mut batch = WriteBatch::new();
        for id in first..(first + 16).min(rows) {
            batch.put(id.to_be_bytes(), value(id, 0));
        }
        engine.commit(batch, CommitOptions::default())?;
    }
    engine.checkpoint()?;
    let (data, wal) = engine.file_io_stats();
    let pages = file.pages.each_ref().map(|value| value.load(Relaxed));
    println!(
        "{}",
        serde_json::json!({
            "phase": "seed", "rows": rows, "seed": seed, "logical_bytes": rows * MAX_VALUE_BYTES as u64,
            "data_file_bytes": file.len()?, "seconds": start.elapsed().as_secs_f64(), "pager_bytes": 8 << 20,
            "data_bytes_written": data.write_bytes, "wal_bytes_written": wal.write_bytes,
            "meta_pages_written": pages[1], "freelist_pages_written": pages[2],
            "leaf_pages_written": pages[3], "internal_pages_written": pages[4], "overflow_pages_written": pages[5],
            "data_syncs": data.syncs, "wal_syncs": wal.syncs,
        })
    );
    drop((engine, file));
    let (engine, _) = open(temp.path())?;
    let mut state = seed;
    let start = Instant::now();
    let mut changed = BTreeMap::new();
    let mut latency = Vec::with_capacity(operations as usize);
    // Both modes deliver identical contiguous bytes. The streaming case reuses its
    // caller-owned destination; applications may also consume chunks directly.
    let mut reusable = Vec::with_capacity(MAX_VALUE_BYTES);
    for i in 1..=operations {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let id = ((u128::from(state) * u128::from(rows)) >> 64) as u64;
        let key = id.to_be_bytes();
        let began = Instant::now();
        let snapshot = engine.snapshot();
        let owned;
        let got = if stream {
            reusable.clear();
            let n = snapshot.copy_value_to(&key, &mut reusable)?;
            n.map(|_| reusable.as_slice())
        } else {
            owned = snapshot.get(&key)?;
            owned.as_deref()
        };
        latency.push(began.elapsed().as_micros());
        let previous = value(id, *changed.get(&id).unwrap_or(&0));
        if got != Some(previous.as_slice()) {
            return Err("random read mismatch".into());
        }
        if i % 4 == 0 {
            let mut batch = WriteBatch::new();
            batch.put(key, value(id, i));
            engine.commit(batch, CommitOptions::default())?;
            if snapshot.get(&key)? != Some(previous) {
                return Err("pinned value changed".into());
            }
            changed.insert(id, i);
        }
    }
    engine.checkpoint()?;
    let (data, wal) = engine.file_io_stats();
    let seconds = start.elapsed().as_secs_f64();
    drop(engine);
    let (engine, _) = open(temp.path())?;
    for (id, v) in &changed {
        if engine.get(&id.to_be_bytes())? != Some(value(*id, *v)) {
            return Err("reopen mismatch".into());
        }
    }
    latency.sort_unstable();
    let q = |p| latency[(latency.len() - 1) * p / 100];
    println!(
        "{}",
        serde_json::json!({
            "phase": "random", "stream_to_reusable_buffer": stream, "reads": operations,
            "updates": operations/4, "unique_reopened_updates": changed.len(), "seed": seed, "seconds": seconds,
            "read_p50_us": q(50), "read_p95_us": q(95), "read_p99_us": q(99),
            "data_read_bytes": data.read_bytes, "data_write_bytes": data.write_bytes,
            "wal_write_bytes": wal.write_bytes, "data_syncs": data.syncs, "wal_syncs": wal.syncs,
        })
    );
    Ok(())
}
