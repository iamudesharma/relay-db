//! Self-contained compression of an unchanged shard-local redo stream.
use std::sync::Arc;

use miniz_oxide::{
    deflate::core::{
        CompressorOxide, TDEFLFlush, TDEFLStatus, compress_to_output,
        create_comp_flags_from_zip_params,
    },
    inflate::{
        TINFLStatus,
        core::{
            DecompressorOxide, decompress, inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF,
        },
    },
};

use super::{MAX_BYTES, decode_u32};
use crate::{Error, MemoryBudget, MemoryClass, MemoryReservation, Result};

const LENGTH_BYTES: usize = 4;
const MIN_INPUT_BYTES: usize = 1024;
const INITIAL_OUTPUT_BYTES: usize = 16 * 1024;
// Conservative charge for the pinned encoder's fixed dictionary, hash tables,
// symbol, output and Huffman state, including temporary initialization.
const ENCODE_WORKSPACE_BYTES: usize = 384 * 1024;

pub(super) fn encode(
    raw: &[u8],
    budget: Option<&Arc<MemoryBudget>>,
) -> Option<(Vec<u8>, Option<MemoryReservation>)> {
    if !(MIN_INPUT_BYTES..=MAX_BYTES).contains(&raw.len()) {
        return None;
    }
    // Require at least a 12.5% byte reduction, including the decoded length.
    let limit = raw.len() - raw.len() / 8;
    let mut workspace = budget
        .map(|budget| budget.reserve_class(MemoryClass::WalStaging, ENCODE_WORKSPACE_BYTES + limit))
        .transpose()
        .ok()?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(limit.min(INITIAL_OUTPUT_BYTES))
        .ok()?;
    output.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    let flags = create_comp_flags_from_zip_params(1, 0, 0);
    let (status, consumed) = compress_to_output(
        &mut CompressorOxide::new(flags),
        raw,
        TDEFLFlush::Finish,
        |chunk| {
            let required = output.len() + chunk.len();
            if required > limit {
                return false;
            }
            if required > output.capacity() {
                let capacity = required.max(output.capacity() * 2).min(limit);
                if output.try_reserve_exact(capacity - output.len()).is_err() {
                    return false;
                }
            }
            output.extend_from_slice(chunk);
            true
        },
    );
    if status != TDEFLStatus::Done || consumed != raw.len() {
        return None;
    }
    if let Some(workspace) = &mut workspace {
        workspace
            .grow(output.capacity().saturating_sub(limit))
            .ok()?;
    }
    let reservation = workspace
        .as_mut()
        .map(|workspace| workspace.split_off(MemoryClass::WalStaging, output.capacity()));
    Some((output, reservation))
}

pub(super) fn decode(
    encoded: &[u8],
    budget: Option<&Arc<MemoryBudget>>,
) -> Result<(Vec<u8>, Option<MemoryReservation>)> {
    let Some((length, body)) = encoded.split_at_checked(LENGTH_BYTES) else {
        return Err(Error::Corrupt("incomplete compact shared WAL length"));
    };
    let length = decode_u32(length) as usize;
    if length > MAX_BYTES || length <= encoded.len() {
        return Err(Error::Corrupt("invalid compact shared WAL length"));
    }
    let reservation = budget
        .map(|budget| budget.reserve_class(MemoryClass::Recovery, length))
        .transpose()?;
    let mut decoded = Vec::new();
    decoded
        .try_reserve_exact(length)
        .map_err(|_| Error::Overloaded)?;
    decoded.resize(length, 0);
    let (status, consumed, produced) = decompress(
        &mut DecompressorOxide::new(),
        body,
        &mut decoded,
        0,
        TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF,
    );
    if status != TINFLStatus::Done || consumed != body.len() || produced != length {
        return Err(Error::Corrupt("invalid compact shared WAL stream"));
    }
    Ok((decoded, reservation))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_stream_round_trips_exact_bytes() {
        for size in [1024, 4096, 120_000, 2 << 20] {
            let raw: Vec<u8> = (0..size).map(|i| (i * 43) as u8).collect();
            let (encoded, _) = encode(&raw, None).unwrap();
            assert!(encoded.len() < raw.len() / 2);
            assert_eq!(decode(&encoded, None).unwrap().0, raw);
        }
    }

    #[test]
    fn compact_payload_retains_small_capacity_for_compressible_redo() {
        let raw = vec![0x24; 2 << 20];
        let budget = Arc::new(MemoryBudget::new(4 << 20));
        let (encoded, reservation) = encode(&raw, Some(&budget)).unwrap();
        assert!(encoded.capacity() <= INITIAL_OUTPUT_BYTES);
        assert_eq!(budget.reserved(), encoded.capacity());
        assert_eq!(decode(&encoded, None).unwrap().0, raw);
        drop(reservation);
        assert_eq!(budget.reserved(), 0);
    }

    #[test]
    fn compact_stream_rejects_corruption_trailing_bytes_and_wrong_lengths() {
        let raw = vec![0x24; 4096];
        let (encoded, _) = encode(&raw, None).unwrap();
        let mut bad = encoded.clone();
        bad[LENGTH_BYTES] = (bad[LENGTH_BYTES] & !0b110) | 0b110; // Invalid DEFLATE block type.
        assert!(matches!(decode(&bad, None), Err(Error::Corrupt(_))));
        assert!(matches!(
            decode(&encoded[..encoded.len() - 1], None),
            Err(Error::Corrupt(_))
        ));
        bad = encoded.clone();
        bad.push(0);
        assert!(matches!(decode(&bad, None), Err(Error::Corrupt(_))));
        for length in [0, 4095, 4097, MAX_BYTES as u32 + 1] {
            bad = encoded.clone();
            bad[..LENGTH_BYTES].copy_from_slice(&length.to_le_bytes());
            assert!(matches!(decode(&bad, None), Err(Error::Corrupt(_))));
        }
    }

    #[test]
    fn compact_stream_falls_back_for_entropy_or_unavailable_memory() {
        let mut state = 107u64;
        let raw: Vec<u8> = (0..8192)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state as u8
            })
            .collect();
        let adequate_budget = Arc::new(MemoryBudget::new(1 << 20));
        assert!(encode(&raw, Some(&adequate_budget)).is_none());
        assert!(adequate_budget.peak_reserved() >= ENCODE_WORKSPACE_BYTES);
        assert_eq!(adequate_budget.reserved(), 0);
        let compressible = vec![0; 8192];
        let budget = Arc::new(MemoryBudget::new(4096));
        assert!(encode(&compressible, Some(&budget)).is_none());
        let (encoded, _) = encode(&compressible, None).unwrap();
        assert!(matches!(
            decode(&encoded, Some(&budget)),
            Err(Error::Overloaded)
        ));
        assert_eq!(budget.reserved(), 0);
    }
}
