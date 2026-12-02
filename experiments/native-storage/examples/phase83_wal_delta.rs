//! Research-only physical page run deltas. The native runtime never reads this format.
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{Arc, Mutex},
    time::Instant,
};

use anyhow::{Result, bail, ensure};
use relay_storage_native::{CommitOptions, Config, Engine, PAGE_SIZE, Page, Vfs, WriteBatch};
use serde::Serialize;
use serde_json::json;

const WAL_HEADER: usize = 32;
const PAGE_PREFIX: usize = WAL_HEADER + 4;
const SEGMENT_MAGIC: &[u8; 8] = b"RLDLT001";
const SEGMENT_HEADER: usize = 12;
const RECORD_HEADER: usize = 9;
const FULL: u8 = 1;
const DELTA: u8 = 2;
const COMMIT: u8 = 3;
const WRITES: usize = 192;
type Key = [u8; 4];

#[derive(Default)]
struct MemoryFile(Mutex<Vec<u8>>);

impl MemoryFile {
    fn snapshot(&self) -> Vec<u8> {
        self.0.lock().unwrap().clone()
    }
}

impl Vfs for MemoryFile {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> io::Result<()> {
        let bytes = self.0.lock().unwrap();
        let start = offset as usize;
        let source = bytes
            .get(start..start + buffer.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        buffer.copy_from_slice(source);
        Ok(())
    }

    fn write_at(&self, offset: u64, buffer: &[u8]) -> io::Result<()> {
        let mut bytes = self.0.lock().unwrap();
        let start = offset as usize;
        let end = start + buffer.len();
        if end > bytes.len() {
            bytes.resize(end, 0);
        }
        bytes[start..end].copy_from_slice(buffer);
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        Ok(self.0.lock().unwrap().len() as u64)
    }

    fn sync_all(&self) -> io::Result<()> {
        Ok(())
    }

    fn truncate(&self, length: u64) -> io::Result<()> {
        self.0.lock().unwrap().resize(length as usize, 0);
        Ok(())
    }
}

const fn crc_table() -> [u32; 256] {
    let mut table = [0; 256];
    let mut index = 0;
    while index < table.len() {
        let mut crc = index as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = (crc >> 1) ^ if crc & 1 == 1 { 0x82f63b78 } else { 0 };
            bit += 1;
        }
        table[index] = crc;
        index += 1;
    }
    table
}

fn crc32c(parts: &[&[u8]]) -> u32 {
    const TABLE: [u32; 256] = crc_table();
    let mut crc = !0;
    for &part in parts {
        for &byte in part {
            crc = (crc >> 8) ^ TABLE[(crc as u8 ^ byte) as usize];
        }
    }
    !crc
}

fn u16_le(bytes: &[u8]) -> usize {
    u16::from_le_bytes(bytes.try_into().expect("two bytes")) as usize
}

fn u32_le(bytes: &[u8]) -> u32 {
    u32::from_le_bytes(bytes.try_into().expect("four bytes"))
}

fn native_record(bytes: &[u8]) -> Result<&[u8]> {
    ensure!(bytes.len() >= WAL_HEADER, "short native WAL header");
    let length = u32_le(&bytes[..4]) as usize + WAL_HEADER;
    let record = bytes
        .get(..length)
        .ok_or_else(|| anyhow::anyhow!("short native WAL record"))?;
    ensure!(
        u32_le(&record[4..8]) == crc32c(&[&record[8..]]),
        "native WAL checksum"
    );
    ensure!(
        (record[8] == 1 && length == PAGE_PREFIX + PAGE_SIZE)
            || (record[8] == 2
                && (WAL_HEADER + 16..=WAL_HEADER + PAGE_SIZE + 64).contains(&length)),
        "unknown native WAL record"
    );
    Ok(record)
}

#[derive(Default, Serialize)]
struct Counts {
    anchors: usize,
    delta_pages: usize,
    delta_runs: usize,
    full_fallbacks: usize,
    commit_frames: usize,
    peak_anchor_image_bytes_per_segment: usize,
}

fn encode_runs(previous: &[u8], next: &[u8], body: &mut Vec<u8>) -> usize {
    let mut runs = 0;
    let mut index = 0;
    while index < PAGE_SIZE {
        if previous[index] == next[index] {
            index += 1;
            continue;
        }
        let start = index;
        while index < PAGE_SIZE && previous[index] != next[index] {
            index += 1;
        }
        body.extend((start as u16).to_le_bytes());
        body.extend(((index - start) as u16).to_le_bytes());
        body.extend(&next[start..index]);
        runs += 1;
    }
    runs
}

fn push(target: &mut Vec<u8>, kind: u8, body: &[u8]) {
    let length = (body.len() as u32).to_le_bytes();
    let tag = [kind];
    target.extend(tag);
    target.extend(length);
    target.extend(crc32c(&[&tag, &length, body]).to_le_bytes());
    target.extend(body);
}

fn encode(mut wal: &[u8], counts: &mut Counts) -> Result<Vec<u8>> {
    let mut compact = SEGMENT_MAGIC.to_vec();
    compact.extend((wal.len() as u32).to_le_bytes());
    let mut previous = BTreeMap::<u32, &[u8]>::new();
    let mut delta = Vec::new();
    while !wal.is_empty() {
        let record = native_record(wal)?;
        wal = &wal[record.len()..];
        if record[8] == 2 {
            push(&mut compact, COMMIT, record);
            counts.commit_frames += 1;
            continue;
        }
        let id = u32_le(&record[WAL_HEADER..PAGE_PREFIX]);
        let image = &record[PAGE_PREFIX..];
        if let Some(anchor) = previous.insert(id, image) {
            delta.clear();
            delta.extend(&record[..PAGE_PREFIX]);
            delta.extend(crc32c(&[anchor]).to_le_bytes());
            let runs = encode_runs(anchor, image, &mut delta);
            if delta.len() < record.len() {
                counts.delta_pages += 1;
                counts.delta_runs += runs;
                push(&mut compact, DELTA, &delta);
                continue;
            }
            counts.full_fallbacks += 1;
        } else {
            counts.anchors += 1;
        }
        push(&mut compact, FULL, record);
    }
    counts.peak_anchor_image_bytes_per_segment = counts
        .peak_anchor_image_bytes_per_segment
        .max(previous.len() * PAGE_SIZE);
    compact.extend(crc32c(&[&compact]).to_le_bytes());
    Ok(compact)
}

fn compact_record(bytes: &[u8]) -> Result<(u8, &[u8], usize)> {
    ensure!(bytes.len() >= RECORD_HEADER, "short delta record header");
    let end = RECORD_HEADER + u32_le(&bytes[1..5]) as usize;
    let body = bytes
        .get(RECORD_HEADER..end)
        .ok_or_else(|| anyhow::anyhow!("short delta record"))?;
    ensure!(
        u32_le(&bytes[5..9]) == crc32c(&[&bytes[..5], body]),
        "delta record checksum"
    );
    Ok((bytes[0], body, end))
}

fn apply_runs(base: &mut [u8], mut runs: &[u8]) -> Result<()> {
    let mut prior_end = 0;
    while !runs.is_empty() {
        ensure!(runs.len() >= 4, "short changed run");
        let start = u16_le(&runs[..2]);
        let length = u16_le(&runs[2..4]);
        let end = start + length;
        ensure!(
            start >= prior_end && length > 0 && end <= PAGE_SIZE && length <= runs.len() - 4,
            "invalid changed run"
        );
        base[start..end].copy_from_slice(&runs[4..4 + length]);
        runs = &runs[4 + length..];
        prior_end = end;
    }
    Ok(())
}

fn decode(compact: &[u8]) -> Result<Vec<u8>> {
    ensure!(
        compact.len() >= SEGMENT_HEADER + 4 && &compact[..8] == SEGMENT_MAGIC,
        "invalid delta segment"
    );
    let end = compact.len() - 4;
    ensure!(
        u32_le(&compact[end..]) == crc32c(&[&compact[..end]]),
        "delta segment checksum"
    );
    let expected = u32_le(&compact[8..12]) as usize;
    let mut input = &compact[SEGMENT_HEADER..end];
    let mut raw = Vec::<u8>::new();
    // Offsets point to previously verified image bytes in this reconstructed segment.
    let mut anchors = BTreeMap::<u32, usize>::new();
    while !input.is_empty() {
        let (kind, body, consumed) = compact_record(input)?;
        input = &input[consumed..];
        let start = raw.len();
        match kind {
            FULL | COMMIT => {
                let record = native_record(body)?;
                ensure!(
                    record.len() == body.len() && record[8] == if kind == FULL { 1 } else { 2 },
                    "incorrect full record kind"
                );
                raw.extend(body);
            }
            DELTA => {
                ensure!(
                    body.len() >= PAGE_PREFIX + 4 && body[8] == 1,
                    "invalid page delta"
                );
                let id = u32_le(&body[WAL_HEADER..PAGE_PREFIX]);
                let anchor = *anchors
                    .get(&id)
                    .ok_or_else(|| anyhow::anyhow!("delta without segment-local anchor"))?;
                let source = &raw[anchor..anchor + PAGE_SIZE];
                ensure!(
                    u32_le(&body[PAGE_PREFIX..PAGE_PREFIX + 4]) == crc32c(&[source]),
                    "delta base checksum"
                );
                let mut image = [0; PAGE_SIZE];
                image.copy_from_slice(source);
                apply_runs(&mut image, &body[PAGE_PREFIX + 4..])?;
                raw.extend(&body[..PAGE_PREFIX]);
                raw.extend(image);
                native_record(&raw[start..])?;
            }
            _ => bail!("unknown delta record kind"),
        }
        ensure!(
            raw.len() <= expected,
            "decoded segment exceeds expected native bytes"
        );
        if kind != COMMIT {
            let id = u32_le(&raw[start + WAL_HEADER..start + PAGE_PREFIX]);
            anchors.insert(id, start + PAGE_PREFIX);
        }
    }
    ensure!(raw.len() == expected, "decoded segment length mismatch");
    Ok(raw)
}

fn native_config() -> Config {
    Config {
        cache_pages: 128,
        dirty_cache_pages: 64,
        checkpoint_bytes: u64::MAX,
        checkpoint_transactions: u64::MAX,
        ..Default::default()
    }
}

struct Capture {
    data: Vec<u8>,
    wal: Vec<u8>,
    ends: Vec<usize>,
    expected: BTreeMap<Key, Vec<u8>>,
    sequence: u64,
    logical_bytes: usize,
}

fn capture() -> Result<Capture> {
    let data = Arc::new(MemoryFile::default());
    let wal = Arc::new(MemoryFile::default());
    let db = Engine::open_with_vfs(data.clone(), wal.clone(), native_config())?;
    let mut expected = BTreeMap::new();
    for id in 0u32..136 {
        let size = if id < 128 { 384 } else { 12 * 1024 };
        expected.insert(
            id.to_be_bytes(),
            (0..size)
                .map(|i| (i as u32 ^ (id * 13)) as u8)
                .collect::<Vec<_>>(),
        );
    }
    for chunk in expected.iter().collect::<Vec<_>>().chunks(8) {
        let mut batch = WriteBatch::new();
        for &(key, value) in chunk {
            batch.put(*key, value.clone());
        }
        db.commit(batch, CommitOptions::default())?;
    }
    db.checkpoint()?;
    let baseline = data.snapshot();
    let mut ends = Vec::new();
    let mut logical_bytes = 0;
    let mut draw = 83u64;
    for turn in 0..WRITES {
        draw = draw.wrapping_mul(6364136223846793005).wrapping_add(1);
        let mut keys = vec![(turn % 8) as u32, 8 + ((draw >> 24) % 120) as u32];
        if turn % 5 == 0 {
            keys.push(128 + ((draw >> 32) % 8) as u32);
        }
        let mut batch = WriteBatch::new();
        for id in keys {
            let key = id.to_be_bytes();
            let value = expected.get_mut(&key).unwrap();
            let at = ((draw >> 16) as usize + turn * 37) % (value.len() - 8);
            value[at..at + 8].copy_from_slice(&draw.to_le_bytes());
            logical_bytes += key.len() + value.len();
            batch.put(key, value.clone());
        }
        db.commit(batch, CommitOptions::default())?;
        ends.push(wal.len()? as usize);
    }
    ensure!(db.wal_commit_stats().transactions == WRITES as u64 + 17);
    Ok(Capture {
        data: baseline,
        wal: wal.snapshot(),
        ends,
        expected,
        sequence: db.sequence(),
        logical_bytes,
    })
}

fn torn_data(fixture: &Capture) -> Result<(Vec<u8>, usize)> {
    let mut torn = fixture.data.clone();
    let mut touched = BTreeSet::new();
    let mut rest = fixture.wal.as_slice();
    while !rest.is_empty() {
        let record = native_record(rest)?;
        rest = &rest[record.len()..];
        if record[8] == 1 {
            let id = u32_le(&record[WAL_HEADER..PAGE_PREFIX]) as usize;
            if (id + 1) * PAGE_SIZE <= torn.len() && touched.insert(id) {
                let page = &mut torn[id * PAGE_SIZE..(id + 1) * PAGE_SIZE];
                page[PAGE_SIZE / 2..].fill(0xa5);
                ensure!(Page::from_bytes(page.try_into().expect("page")).is_err());
            }
        }
    }
    ensure!(
        !touched.is_empty(),
        "fixture must revisit checkpointed physical pages"
    );
    Ok((torn, touched.len()))
}

fn verify(fixture: &Capture, torn: Vec<u8>, raw: Vec<u8>) -> Result<()> {
    let db = Engine::open_with_vfs(
        Arc::new(MemoryFile(Mutex::new(torn))),
        Arc::new(MemoryFile(Mutex::new(raw))),
        native_config(),
    )?;
    ensure!(db.sequence() == fixture.sequence, "recovered sequence");
    ensure!(
        db.range(None, None, fixture.expected.len() + 1)?
            == fixture
                .expected
                .iter()
                .map(|(k, v)| (k.to_vec(), v.clone()))
                .collect::<Vec<_>>(),
        "recovered values"
    );
    Ok(())
}

fn compare(fixture: &Capture, groups_per_segment: usize) -> Result<()> {
    let mut counts = Counts::default();
    let mut segments = Vec::new();
    let encode_at = Instant::now();
    let mut offset = 0;
    for ends in fixture.ends.chunks(groups_per_segment) {
        let end = *ends.last().expect("nonempty chunk");
        segments.push(encode(&fixture.wal[offset..end], &mut counts)?);
        offset = end;
    }
    let encode_ns = encode_at.elapsed().as_nanos();
    let decode_at = Instant::now();
    let mut raw = Vec::new();
    for segment in &segments {
        raw.extend(decode(segment)?);
    }
    let decode_ns = decode_at.elapsed().as_nanos();
    ensure!(raw == fixture.wal, "WAL must round-trip byte for byte");
    ensure!(counts.delta_pages > 0, "fixture must exercise changed runs");
    let (torn, torn_count) = torn_data(fixture)?;
    let replay_at = Instant::now();
    verify(fixture, torn, raw)?;
    let replay_ns = replay_at.elapsed().as_nanos();
    let compact_bytes: usize = segments.iter().map(Vec::len).sum();
    println!(
        "{}",
        json!({
            "commit_groups": fixture.ends.len(), "groups_per_segment": groups_per_segment, "segment_count": segments.len(),
            "native_wal_bytes": fixture.wal.len(), "compact_wal_bytes": compact_bytes,
            "logical_key_and_value_bytes": fixture.logical_bytes, "compact_to_native_ratio": compact_bytes as f64 / fixture.wal.len() as f64,
            "torn_data_pages_replayed": torn_count, "verified_records": fixture.expected.len(), "recovered_sequence": fixture.sequence,
            "encode_ns": encode_ns, "decode_ns": decode_ns, "native_replay_ns": replay_ns, "records": counts,
        })
    );
    Ok(())
}

fn main() -> Result<()> {
    ensure!(crc32c(&[b"123456789"]) == 0xe3069283);
    let fixture = capture()?;
    for groups in [8, 32, WRITES] {
        compare(&fixture, groups)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_fixture() -> Result<Vec<u8>> {
        fn page(value: u8) -> [u8; PAGE_PREFIX + PAGE_SIZE] {
            let mut raw = [0; PAGE_PREFIX + PAGE_SIZE];
            raw[..4].copy_from_slice(&((PAGE_SIZE + 4) as u32).to_le_bytes());
            raw[8] = 1;
            raw[WAL_HEADER..PAGE_PREFIX].copy_from_slice(&8u32.to_le_bytes());
            raw[PAGE_PREFIX + 96] = value;
            let crc = crc32c(&[&raw[8..]]);
            raw[4..8].copy_from_slice(&crc.to_le_bytes());
            raw
        }
        let raw = [page(1), page(2)].concat();
        let mut counts = Counts::default();
        let segment = encode(&raw, &mut counts)?;
        assert_eq!(counts.anchors, 1);
        assert_eq!(counts.delta_pages, 1);
        assert_eq!(decode(&segment)?, raw);
        Ok(segment)
    }

    #[test]
    fn corrupted_delta_is_rejected_at_segment_record_and_base_boundaries() -> Result<()> {
        let mut bytes = tiny_fixture()?;
        let (tag, _, first_length) = compact_record(&bytes[SEGMENT_HEADER..])?;
        assert_eq!(tag, FULL);
        let offset = SEGMENT_HEADER + first_length;
        let (tag, _, delta_length) = compact_record(&bytes[offset..])?;
        assert_eq!(tag, DELTA);
        // Alter the base checksum in the body while keeping the image run intact.
        bytes[offset + RECORD_HEADER + PAGE_PREFIX] ^= 1;
        assert!(
            decode(&bytes)
                .unwrap_err()
                .to_string()
                .contains("segment checksum")
        );
        let resign_segment = |bytes: &mut [u8]| {
            let end = bytes.len() - 4;
            let crc = crc32c(&[&bytes[..end]]);
            bytes[end..].copy_from_slice(&crc.to_le_bytes());
        };
        resign_segment(&mut bytes);
        assert!(
            decode(&bytes)
                .unwrap_err()
                .to_string()
                .contains("record checksum")
        );
        let crc = crc32c(&[
            &bytes[offset..offset + 5],
            &bytes[offset + RECORD_HEADER..offset + delta_length],
        ]);
        bytes[offset + 5..offset + RECORD_HEADER].copy_from_slice(&crc.to_le_bytes());
        resign_segment(&mut bytes);
        assert!(
            decode(&bytes)
                .unwrap_err()
                .to_string()
                .contains("base checksum")
        );
        Ok(())
    }

    #[test]
    fn run_rejects_out_of_bounds_and_record_requires_same_segment_anchor() -> Result<()> {
        let mut page = [0; PAGE_SIZE];
        assert!(apply_runs(&mut page, &[255, 255, 1, 0, 1]).is_err());
        let bytes = tiny_fixture()?;
        let (_, _, first) = compact_record(&bytes[SEGMENT_HEADER..])?;
        let mut independent = bytes[..SEGMENT_HEADER].to_vec();
        independent.extend(&bytes[SEGMENT_HEADER + first..bytes.len() - 4]);
        independent.extend(crc32c(&[&independent]).to_le_bytes());
        assert!(
            decode(&independent)
                .unwrap_err()
                .to_string()
                .contains("segment-local anchor")
        );
        Ok(())
    }
}
