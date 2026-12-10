//! Preserve exact Float64 encodings in private materialization records.

use serde::{Deserialize, Deserializer, Serialize, Serializer, de::DeserializeOwned};
use serde_json::{Number, Value, json};

use crate::{Error, Result};

// Materialization definitions, results and group keys have typed schemas.
// Keep the marker exclusive to the private records and leave JSON on the
// public query interface unchanged.
const FLOAT_BITS: &str = "\0relay-f64-v1";

pub(super) fn encode<T: Serialize>(value: T) -> Result<Value> {
    let mut value = serde_json::to_value(value)?;
    fn preserve(value: &mut Value) {
        match value {
            Value::Array(items) => items.iter_mut().for_each(preserve),
            Value::Object(fields) => fields.values_mut().for_each(preserve),
            Value::Number(number) if number.is_f64() => {
                let bits = number.as_f64().expect("finite JSON float").to_bits();
                *value = json!({ FLOAT_BITS: bits });
            }
            _ => {}
        }
    }
    preserve(&mut value);
    Ok(value)
}

pub(super) fn decode<T: DeserializeOwned>(mut value: Value) -> Result<T> {
    fn restore(value: &mut Value) -> Result<()> {
        match value {
            Value::Array(items) => items.iter_mut().try_for_each(restore)?,
            Value::Object(fields) if fields.len() == 1 && fields.contains_key(FLOAT_BITS) => {
                let number = fields[FLOAT_BITS]
                    .as_u64()
                    .and_then(|bits| Number::from_f64(f64::from_bits(bits)))
                    .ok_or_else(|| Error::Layout("invalid materialized Float64 encoding".into()))?;
                *value = Value::Number(number);
            }
            Value::Object(fields) => fields.values_mut().try_for_each(restore)?,
            _ => {}
        }
        Ok(())
    }
    restore(&mut value)?;
    Ok(serde_json::from_value(value)?)
}

pub(super) fn serialize<T: Serialize, S: Serializer>(
    value: &T,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    encode(value)
        .map_err(serde::ser::Error::custom)?
        .serialize(serializer)
}

pub(super) fn deserialize<'de, T: DeserializeOwned, D: Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<T, D::Error> {
    decode(Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_bits_survive_json_reparse_and_legacy_values_remain_readable() {
        let original = [9_007_199_254_740_991.0_f64, -0.0, 1.125];
        let bytes = serde_json::to_vec(&encode(original).unwrap()).unwrap();
        let recovered = decode::<[f64; 3]>(serde_json::from_slice(&bytes).unwrap()).unwrap();
        assert_eq!(original.map(f64::to_bits), recovered.map(f64::to_bits));
        assert_eq!(
            decode::<Vec<f64>>(serde_json::from_str("[1.125,-2.5]").unwrap()).unwrap(),
            vec![1.125, -2.5]
        );
        assert!(matches!(
            decode::<f64>(json!({FLOAT_BITS: f64::NAN.to_bits()})),
            Err(Error::Layout(_))
        ));
    }
}
