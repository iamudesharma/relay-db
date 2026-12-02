//! Streaming, checksummed, derived index snapshot v1. A caller may discard this
//! cache at any time and rebuild it from the authenticated database snapshot.
use super::*;
use sha2::{Digest, Sha256};
use std::io::{Read, Write};

const MAGIC: &[u8; 8] = b"RLYHNS01";
const INVALID: Error = Error::Invalid("invalid or stale HNSW snapshot");

fn metric_code(metric: Distance) -> u8 {
    match metric {
        Distance::Cosine => 0,
        Distance::Dot => 1,
        Distance::Euclidean => 2,
    }
}

impl HnswIndex {
    pub fn write_snapshot(
        &self,
        mut output: impl Write,
        scope_tag: &[u8; 32],
        watermark: u64,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<()> {
        let mut digest = Sha256::new();
        let mut write = |bytes: &[u8]| -> Result<()> {
            output.write_all(bytes)?;
            digest.update(bytes);
            Ok(())
        };
        write(MAGIC)?;
        write(scope_tag)?;
        write(&watermark.to_le_bytes())?;
        write(&[metric_code(self.metric)])?;
        for n in [
            self.dim,
            self.config.m,
            self.config.ef_construction,
            self.capacity,
            self.slots(),
        ] {
            write(&(n as u32).to_le_bytes())?;
        }
        for (i, node) in self.nodes.iter().enumerate() {
            check()?;
            write(&[u8::from(node.deleted)])?;
            for chunk in self.row(i as u32).chunks(256) {
                let mut bytes = [0u8; 1024];
                for (dst, n) in bytes.chunks_exact_mut(4).zip(chunk) {
                    dst.copy_from_slice(&n.to_le_bytes());
                }
                write(&bytes[..chunk.len() * 4])?;
            }
            let end = node.edge_offset + (2 + usize::from(node.level)) * self.config.m;
            for &other in &self.links[node.edge_offset..end] {
                write(&other.to_le_bytes())?;
            }
        }
        output.write_all(&digest.finalize())?;
        output.flush()?;
        Ok(())
    }
    /// The owner supplies a digest of the tenant, partition, collection, model
    /// and configuration and the watermark read from the authorized transaction.
    /// Rust's bound on caller-supplied budget applies even to hostile headers.
    pub fn read_snapshot(
        mut input: impl Read,
        scope_tag: &[u8; 32],
        watermark: u64,
        budget: usize,
        check: &mut impl FnMut() -> Result<()>,
    ) -> Result<Self> {
        let mut digest = Sha256::new();
        let mut read = |bytes: &mut [u8]| -> Result<()> {
            input.read_exact(bytes)?;
            digest.update(&*bytes);
            Ok(())
        };
        let mut header = [0u8; 69];
        read(&mut header)?;
        if &header[..8] != MAGIC
            || &header[8..40] != scope_tag
            || header[40..48] != watermark.to_le_bytes()
        {
            return Err(INVALID);
        }
        let metric = match header[48] {
            0 => Distance::Cosine,
            1 => Distance::Dot,
            2 => Distance::Euclidean,
            _ => return Err(INVALID),
        };
        let arg = |i: usize| {
            u32::from_le_bytes(header[49 + i * 4..53 + i * 4].try_into().unwrap()) as usize
        };
        let dim = arg(0);
        let config = HnswConfig {
            m: arg(1),
            ef_construction: arg(2),
        };
        let capacity = arg(3);
        let count = arg(4);
        if count > capacity {
            return Err(INVALID);
        }
        let mut index = Self::new(dim, metric, config, capacity, budget)?;
        for slot in 0..count {
            check()?;
            let mut flag = [0];
            read(&mut flag)?;
            if flag[0] > 1 {
                return Err(INVALID);
            }
            let start = index.vectors.len();
            for n in (0..dim).step_by(256) {
                let mut bytes = [0u8; 1024];
                let chunk = &mut bytes[..4 * (dim - n).min(256)];
                read(chunk)?;
                for value in chunk.chunks_exact(4) {
                    index
                        .vectors
                        .push(f32::from_le_bytes(value.try_into().unwrap()));
                }
            }
            let row = &index.vectors[start..];
            validate_values(row, dim, metric)?;
            let level = config.level(slot as u32);
            let offset = index.links.len();
            for l in 0..=level {
                let width = if l == 0 { 2 * config.m } else { config.m };
                let begin = index.links.len();
                let mut tail = false;
                for _ in 0..width {
                    let mut bytes = [0; 4];
                    read(&mut bytes)?;
                    let v = u32::from_le_bytes(bytes);
                    if v == EMPTY {
                        tail = true;
                    } else if tail
                        || v as usize >= count
                        || v as usize == slot
                        || config.level(v) < l
                        || index.links[begin..].contains(&v)
                    {
                        return Err(INVALID);
                    }
                    index.links.push(v);
                }
            }
            let deleted = flag[0] != 0;
            index.nodes.push(Node {
                edge_offset: offset,
                norm_squared: norm_squared(row),
                level: level as u8,
                deleted,
            });
            if !deleted {
                index.live += 1;
            }
            if index
                .entry
                .is_none_or(|e| usize::from(index.nodes[e as usize].level) < level)
            {
                index.entry = Some(slot as u32);
            }
        }
        let mut stored = [0; 32];
        input.read_exact(&mut stored)?;
        if stored[..] != digest.finalize()[..] || input.read(&mut [0; 1])? != 0 {
            return Err(INVALID);
        }
        check()?;
        Ok(index)
    }
}
