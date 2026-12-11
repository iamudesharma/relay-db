//! Compare shared WAL frontier handling with a VFS that only counts written bytes.
use relay_storage_native::{
    Vfs,
    shared_wal::{ShardCommit, SharedWal},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

struct CountingAllocator;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

// The probe is single-threaded and delegates allocation to the system allocator.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        unsafe { System.realloc(pointer, layout, size) }
    }
}

#[derive(Default)]
struct CountingFile(AtomicU64);

impl Vfs for CountingFile {
    fn read_at(&self, _: u64, _: &mut [u8]) -> io::Result<()> {
        Err(io::ErrorKind::UnexpectedEof.into())
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        assert_eq!(self.0.load(Relaxed), offset);
        self.0
            .store(offset + black_box(bytes).len() as u64, Relaxed);
        Ok(())
    }

    fn sync_all(&self) -> io::Result<()> {
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.0.load(Relaxed))
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.0.store(length, Relaxed);
        Ok(())
    }
}

fn main() {
    const ITERATIONS: u64 = 60_000;
    let mut args = std::env::args().skip(1);
    let shards: u32 = args.next().unwrap().parse().unwrap();
    let frames: usize = args.next().unwrap().parse().unwrap();
    assert!(frames == 1 || frames == 4);
    let (mut wal, _) = SharedWal::open_with_vfs(Arc::new(CountingFile::default())).unwrap();
    for shard in 1..=shards {
        wal.append(&[ShardCommit {
            shard,
            sequence: 1,
            payload: vec![3; 128],
        }])
        .unwrap();
    }
    let mut entries: Vec<_> = (1..=frames as u32)
        .map(|shard| ShardCommit {
            shard,
            sequence: 1,
            payload: vec![3; 128],
        })
        .collect();
    assert!(entries.len() <= shards as usize);
    ALLOCATIONS.store(0, Relaxed);
    let began = Instant::now();
    for sequence in 2..=ITERATIONS + 1 {
        for entry in &mut entries {
            entry.sequence = sequence;
        }
        black_box(wal.append(&entries).unwrap());
    }
    let elapsed = began.elapsed().as_nanos();
    let allocations = ALLOCATIONS.load(Relaxed);
    println!(
        "{{\"shards\":{shards},\"frames\":{frames},\"appends\":{ITERATIONS},\"allocations\":{allocations},\"elapsed_ns\":{elapsed}}}"
    );
}
