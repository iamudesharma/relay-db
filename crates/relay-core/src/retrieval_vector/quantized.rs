//! Version-one scalar encodings for approximate candidate selection. Authoritative
//! vectors are kept independently and only their scores are returned to callers.

use crate::Distance;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VectorStorage {
    #[default]
    Resident,
    DiskInt8,
    DiskFloat16,
    DiskIvfInt8,
}

impl VectorStorage {
    #[cfg(feature = "native-multimodel")]
    pub fn is_resident(&self) -> bool {
        *self == Self::Resident
    }

    #[cfg(feature = "native-multimodel")]
    pub(crate) fn is_ivf(self) -> bool {
        self == Self::DiskIvfInt8
    }

    #[cfg(feature = "native-multimodel")]
    pub(crate) fn code_bytes(self, dimensions: usize) -> usize {
        match self {
            Self::DiskInt8 | Self::DiskIvfInt8 => dimensions,
            Self::DiskFloat16 => dimensions * 2,
            Self::Resident => unreachable!("resident vectors have no scalar code"),
        }
    }

    /// Both encodings normalize by the largest magnitude of each vector.
    /// Keeping the scale in Float32 preserves its full dynamic range, including
    /// subnormal inputs and values above the IEEE Float16 finite maximum.
    pub(crate) fn append_code(self, values: &[f32], output: &mut Vec<u8>) {
        let scale = values.iter().map(|x| x.abs()).fold(0.0, f32::max);
        output.extend_from_slice(&scale.to_le_bytes());
        let divisor = if scale == 0.0 { 1.0 } else { f64::from(scale) };
        match self {
            Self::DiskInt8 | Self::DiskIvfInt8 => output.extend(
                values
                    .iter()
                    .map(|&n| ((f64::from(n) / divisor * 127.0).round_ties_even() as i8) as u8),
            ),
            Self::DiskFloat16 => {
                for &n in values {
                    let unit = (f64::from(n) / divisor) as f32;
                    output.extend_from_slice(&encode_half(unit).to_le_bytes());
                }
            }
            Self::Resident => unreachable!("resident vectors have no scalar code"),
        }
    }
}

pub(crate) struct ScalarQuery {
    components: Vec<f64>,
    norm_squared: f64,
    metric: Distance,
}

impl ScalarQuery {
    pub(crate) fn new(vector: &[f32], metric: Distance) -> Self {
        let components: Vec<_> = vector.iter().map(|&x| f64::from(x)).collect();
        let norm_squared = components.iter().map(|x| x * x).sum();
        Self {
            components,
            norm_squared,
            metric,
        }
    }

    /// Approximate scores only determine candidate inclusion. Float32 scoring
    /// after loading the authoritative row determines all displayed ranks.
    pub(crate) fn score(&self, storage: VectorStorage, scale: f32, code: &[u8]) -> Option<f64> {
        if scale == 0.0 && matches!(self.metric, Distance::Cosine) {
            return None;
        }
        match storage {
            VectorStorage::DiskInt8 | VectorStorage::DiskIvfInt8
                if matches!(self.metric, Distance::Cosine) =>
            {
                Some(self.int8_cosine(code))
            }
            VectorStorage::DiskInt8 | VectorStorage::DiskIvfInt8 => Some(self.compare(
                f64::from(scale) / 127.0,
                code.iter().map(|&c| f64::from(c as i8)),
            )),
            VectorStorage::DiskFloat16 => Some(
                self.compare(
                    f64::from(scale),
                    code.chunks_exact(2)
                        .map(|c| decode_half(u16::from_le_bytes([c[0], c[1]]))),
                ),
            ),
            VectorStorage::Resident => unreachable!("resident vectors have no scalar code"),
        }
    }

    fn int8_cosine(&self, code: &[u8]) -> f64 {
        let len = self.components.len().min(code.len());
        let query = &self.components[..len];
        let code = &code[..len];
        // Independent lanes let LLVM vectorize the portable kernel. Norms
        // are integral through the reduction for every supported dimension.
        let mut dot = [0.0; 4];
        let mut norm = [0u32; 4];
        for (q, row) in query.chunks_exact(4).zip(code.chunks_exact(4)) {
            for lane in 0..4 {
                let x = i32::from(row[lane] as i8);
                dot[lane] += q[lane] * f64::from(x);
                norm[lane] += (x * x) as u32;
            }
        }
        let offset = len / 4 * 4;
        let mut dot = dot.into_iter().sum::<f64>();
        let mut norm = norm.into_iter().sum::<u32>();
        for (&q, &x) in query[offset..].iter().zip(&code[offset..]) {
            let x = i32::from(x as i8);
            dot += q * f64::from(x);
            norm += (x * x) as u32;
        }
        if norm == 0 {
            0.0
        } else {
            dot / (self.norm_squared * f64::from(norm)).sqrt()
        }
    }

    fn compare(&self, scale: f64, code: impl Iterator<Item = f64>) -> f64 {
        let pairs = self.components.iter().copied().zip(code);
        match self.metric {
            Distance::Dot => pairs.map(|(q, x)| q * x).sum::<f64>() * scale,
            Distance::Euclidean => -pairs
                .map(|(q, x)| {
                    let delta = q - x * scale;
                    delta * delta
                })
                .sum::<f64>()
                .sqrt(),
            Distance::Cosine => {
                let (dot, norm) = pairs.fold((0.0, 0.0), |(dot, norm), (q, x)| {
                    (dot + q * x, norm + x * x)
                });
                if norm == 0.0 {
                    0.0
                } else {
                    dot / (self.norm_squared * norm).sqrt()
                }
            }
        }
    }
}

// IEEE 754 binary16 encoding of a finite number in [-1, 1]. The discarded
// bits are rounded to the nearest representable value, with ties to even.
fn encode_half(unit: f32) -> u16 {
    let bits = unit.to_bits();
    let sign = ((bits >> 16) as u16) & 0x8000;
    let exp = (bits >> 23) & 0xff;
    let fraction = bits & 0x7fffff;
    let round = |value: u32, shift: u32| {
        let retained = value >> shift;
        let halfway = 1 << (shift - 1);
        let discarded = value & ((1 << shift) - 1);
        retained + u32::from(discarded > halfway || discarded == halfway && retained & 1 == 1)
    };
    let magnitude = match exp {
        0..=101 => 0,
        102..=112 => round(fraction | 0x800000, 126 - exp),
        _ => ((exp - 112) << 10) + round(fraction, 13),
    };
    sign | magnitude as u16
}

fn decode_half(code: u16) -> f64 {
    let exp = u32::from((code >> 10) & 31);
    let fraction = u32::from(code & 1023);
    let magnitude = if exp == 0 {
        f64::from(fraction) * (1.0 / 16_777_216.0)
    } else {
        f64::from(f32::from_bits(((exp + 112) << 23) | (fraction << 13)))
    };
    if code & 0x8000 == 0 {
        magnitude
    } else {
        -magnitude
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn portable_int8_cosine_matches_sequential_reference() {
        let mut state = 127u32;
        let mut next = || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            state
        };
        for size in [1, 3, 4, 67, 100, 384, 768, 1536, 3072] {
            for _ in 0..16 {
                let query = (0..size)
                    .map(|_| {
                        let sample = next();
                        f32::from((sample >> 16) as i16) * 2.0f32.powi((sample % 128) as i32 - 64)
                    })
                    .collect::<Vec<_>>();
                let codes = (0..size).map(|_| (next() >> 24) as u8).collect::<Vec<_>>();
                let query = ScalarQuery::new(&query, Distance::Cosine);
                let reference = query.compare(1.0, codes.iter().map(|&c| f64::from(c as i8)));
                let actual = query.score(VectorStorage::DiskInt8, 1.0, &codes).unwrap();
                assert!((reference - actual).abs() < 1e-12);
            }
        }
    }

    #[test]
    fn binary16_boundary_rounding() {
        for (x, expected) in [
            (1.0, 0x3c00),
            (-1.0, 0xbc00),
            (0.5, 0x3800),
            (2.0f32.powi(-14), 0x0400),
            (2.0f32.powi(-24), 1),
            (2.0f32.powi(-25), 0),
            (3.0 * 2.0f32.powi(-25), 2),
            (1.0 - 2.0f32.powi(-12), 0x3c00),
        ] {
            assert_eq!(encode_half(x), expected);
        }
        for magnitude in 0..=0x3c00 {
            assert_eq!(encode_half(decode_half(magnitude) as f32), magnitude);
        }
    }

    #[test]
    fn code_dynamic_range_and_metric() {
        let vector = [f32::MAX, -f32::MAX, f32::MIN_POSITIVE];
        for codec in [VectorStorage::DiskFloat16, VectorStorage::DiskInt8] {
            let mut bytes = vec![];
            codec.append_code(&vector, &mut bytes);
            let scale = f32::from_le_bytes(bytes[..4].try_into().unwrap());
            assert_eq!(scale, f32::MAX);
            for distance in [Distance::Cosine, Distance::Dot, Distance::Euclidean] {
                let query = ScalarQuery::new(&vector, distance);
                let approximate = query.score(codec, scale, &bytes[4..]).unwrap();
                let exact = crate::memory::score(&vector, &vector, distance);
                assert!((approximate - exact).abs() <= f64::from(f32::MIN_POSITIVE));
            }
        }
    }
}
