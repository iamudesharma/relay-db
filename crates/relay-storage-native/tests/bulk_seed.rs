use relay_storage_native::{CommitOptions, Engine, Priority, WriteBatch};
#[test]
fn bulk_seed_2000() {
    let d = tempfile::tempdir().unwrap();
    let e = Engine::open(d.path().join("x")).unwrap();
    let rows = 2000u64;
    let mut index = 0;
    while index < rows {
        let count = (rows - index).min(128);
        let mut b = WriteBatch::new();
        for off in 0..count {
            let id = index + off;
            b.put(format!("key-{id:012}").into_bytes(), vec![b'p'; 384]);
        }
        let r = e
            .commit(b, CommitOptions::new(Priority::Bulk, "seed"))
            .unwrap();
        println!("batch {index} seq {}", r.sequence);
        index += count;
    }
    println!("stats {:?}", e.stats());
    for i in 0..rows {
        if e.get(format!("key-{i:012}").as_bytes()).unwrap().is_none() {
            panic!("missing {i}");
        }
    }
}

#[test]
fn workload_sequence() {
    let d = tempfile::tempdir().unwrap();
    let e = Engine::open(d.path().join("x")).unwrap();
    let rows = 2000u64;
    let samples = 200u64;
    let mut index = 0;
    while index < rows {
        let count = (rows - index).min(128);
        let mut b = WriteBatch::new();
        for off in 0..count {
            let id = index + off;
            b.put(format!("key-{id:012}").into_bytes(), vec![b'p'; 384]);
        }
        e.commit(b, CommitOptions::new(Priority::Bulk, "seed"))
            .unwrap();
        index += count;
    }
    for i in 0..samples {
        let id = rows + i;
        let mut b = WriteBatch::new();
        b.put(format!("key-{id:012}").into_bytes(), vec![b'p'; 384]);
        e.commit(b, CommitOptions::new(Priority::Realtime, "load"))
            .unwrap();
    }
    for i in 0..(samples / 32).max(1) {
        let first = rows + samples + i * 32;
        let mut b = WriteBatch::new();
        for off in 0..32 {
            let id = first + off;
            b.put(format!("key-{id:012}").into_bytes(), vec![b'p'; 384]);
        }
        e.commit(b, CommitOptions::new(Priority::Realtime, "load"))
            .unwrap();
    }
    println!("stats {:?}", e.stats());
    for i in 0..samples {
        let k = format!("key-{:012}", (i * 7919) % rows);
        if e.get(k.as_bytes()).unwrap().is_none() {
            panic!("missing {k}");
        }
    }
}
