use relay_storage_native::{CommitOptions, Engine, PAGE_SIZE, Page, Priority, WriteBatch};
#[test]
fn debug_reopen() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("data.relay");
    {
        let e = Engine::open(&p).unwrap();
        let mut b = WriteBatch::new();
        b.put(b"a".to_vec(), b"b".to_vec());
        e.commit(b, CommitOptions::new(Priority::Realtime, "t"))
            .unwrap();
        println!("stats {:?}", e.stats());
    }
    let bytes = std::fs::read(&p).unwrap();
    println!("len {} pages {}", bytes.len(), bytes.len() / PAGE_SIZE);
    for slot in 0..2 {
        let mut page = [0u8; PAGE_SIZE];
        page.copy_from_slice(&bytes[slot * PAGE_SIZE..(slot + 1) * PAGE_SIZE]);
        println!(
            "slot {slot} magic {:x?} type {} valid {:?}",
            &page[0..4],
            page[4],
            Page::from_bytes(page).map(|p| (p.cell_count(), p.cell_count()))
        );
    }
    let _ = Engine::open(&p).unwrap();
}
