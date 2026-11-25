//! Iceberg single-value binary encoding for manifest bounds.
//!
//! String and binary bounds follow the usual writer default of 16 bytes:
//! a lower bound keeps a prefix, and an upper bound increments that prefix
//! so the stored bytes still compare above every original value.

use vortex::extension::datetime::Date;
use vortex::extension::datetime::Time;
use vortex::extension::datetime::TimeUnit;
use vortex::extension::datetime::Timestamp;
use vortex::scalar::DecimalValue;
use vortex::scalar::PValue;
use vortex::scalar::Scalar;

use crate::iceberg::schema::IceType;

pub const METRIC_TRUNCATE_LEN: usize = 16;

#[derive(Clone, Debug, Default)]
pub struct EncodedBound {
    pub bytes: Vec<u8>,
    pub i64: Option<i64>,
    pub f64: Option<f64>,
    pub utf8: Option<String>,
    /// True when string/binary truncation widened the bound.
    pub truncated: bool,
}

pub fn encode_bound(scalar: &Scalar, ty: &IceType, upper: bool) -> Option<EncodedBound> {
    if scalar.is_null() {
        return None;
    }
    match ty {
        IceType::Boolean => {
            let value = scalar.as_bool_opt()?.value()?;
            Some(EncodedBound {
                bytes: vec![u8::from(value)],
                i64: Some(i64::from(value)),
                ..EncodedBound::default()
            })
        }
        IceType::Int | IceType::Date => encode_i32(scalar_i32(scalar, ty)?, ty),
        IceType::Long | IceType::Time | IceType::Timestamp | IceType::Timestamptz => {
            encode_i64(scalar_i64(scalar, ty, upper)?, ty)
        }
        IceType::Float => {
            let value = scalar_f64(scalar)?;
            if value.is_nan() {
                return None;
            }
            let narrow = value as f32;
            if narrow.is_nan() {
                return None;
            }
            Some(EncodedBound {
                bytes: narrow.to_le_bytes().to_vec(),
                f64: Some(f64::from(narrow)),
                ..EncodedBound::default()
            })
        }
        IceType::Double => {
            let value = scalar_f64(scalar)?;
            if value.is_nan() {
                return None;
            }
            Some(EncodedBound {
                bytes: value.to_le_bytes().to_vec(),
                f64: Some(value),
                ..EncodedBound::default()
            })
        }
        IceType::String => encode_bytes(scalar_utf8(scalar)?.as_bytes(), true, upper),
        IceType::Binary => encode_bytes(&scalar_binary(scalar)?, false, upper),
        IceType::Decimal { .. } => {
            let unscaled = decimal_unscaled(scalar)?;
            Some(EncodedBound {
                bytes: minimal_signed_be(&unscaled.to_be_bytes()),
                ..EncodedBound::default()
            })
        }
        IceType::List { .. } | IceType::Map { .. } | IceType::Struct(_) => None,
    }
}

fn encode_i32(value: i32, ty: &IceType) -> Option<EncodedBound> {
    Some(EncodedBound {
        bytes: value.to_le_bytes().to_vec(),
        i64: Some(i64::from(value)),
        utf8: matches!(ty, IceType::Date).then(|| days_to_iso(value)),
        ..EncodedBound::default()
    })
}

fn encode_i64(value: i64, ty: &IceType) -> Option<EncodedBound> {
    Some(EncodedBound {
        bytes: value.to_le_bytes().to_vec(),
        i64: Some(value),
        utf8: match ty {
            IceType::Timestamp | IceType::Timestamptz => {
                Some(micros_to_iso(value, matches!(ty, IceType::Timestamptz)))
            }
            _ => None,
        },
        ..EncodedBound::default()
    })
}

fn encode_bytes(bytes: &[u8], utf8: bool, upper: bool) -> Option<EncodedBound> {
    let truncated = bytes.len() > METRIC_TRUNCATE_LEN;
    let stored = if !truncated {
        bytes.to_vec()
    } else if upper {
        truncate_upper(bytes)?
    } else {
        bytes[..METRIC_TRUNCATE_LEN].to_vec()
    };
    let text = utf8
        .then(|| String::from_utf8(stored.clone()).ok())
        .flatten();
    Some(EncodedBound {
        bytes: stored,
        utf8: text,
        truncated,
        ..EncodedBound::default()
    })
}

fn truncate_upper(bytes: &[u8]) -> Option<Vec<u8>> {
    let mut out = bytes[..METRIC_TRUNCATE_LEN].to_vec();
    for index in (0..out.len()).rev() {
        if out[index] != 0xFF {
            out[index] += 1;
            for byte in &mut out[index + 1..] {
                *byte = 0;
            }
            return Some(out);
        }
    }
    None
}

fn scalar_i32(scalar: &Scalar, ty: &IceType) -> Option<i32> {
    if let Some(ext) = scalar.as_extension_opt() {
        if matches!(ty, IceType::Date) {
            return date_days(ext.ext_dtype(), &ext.to_storage_scalar(), false);
        }
    }
    match scalar.as_primitive_opt()?.pvalue()? {
        PValue::I8(value) => Some(i32::from(value)),
        PValue::I16(value) => Some(i32::from(value)),
        PValue::I32(value) => Some(value),
        PValue::U8(value) => Some(i32::from(value)),
        PValue::U16(value) => Some(i32::from(value)),
        PValue::U32(value) => i32::try_from(value).ok(),
        _ => None,
    }
}

fn scalar_i64(scalar: &Scalar, ty: &IceType, upper: bool) -> Option<i64> {
    if let Some(ext) = scalar.as_extension_opt() {
        let storage = ext.to_storage_scalar();
        let dtype = ext.ext_dtype().clone();
        return match ty {
            IceType::Date => date_days(&dtype, &storage, upper).map(i64::from),
            IceType::Time => time_micros(&dtype, &storage, upper),
            IceType::Timestamp | IceType::Timestamptz => timestamp_micros(&dtype, &storage, upper),
            _ => primitive_i64(&storage),
        };
    }
    primitive_i64(scalar)
}

fn primitive_i64(scalar: &Scalar) -> Option<i64> {
    match scalar.as_primitive_opt()?.pvalue()? {
        PValue::I8(value) => Some(i64::from(value)),
        PValue::I16(value) => Some(i64::from(value)),
        PValue::I32(value) => Some(i64::from(value)),
        PValue::I64(value) => Some(value),
        PValue::U8(value) => Some(i64::from(value)),
        PValue::U16(value) => Some(i64::from(value)),
        PValue::U32(value) => Some(i64::from(value)),
        PValue::U64(value) => i64::try_from(value).ok(),
        _ => None,
    }
}

fn scalar_f64(scalar: &Scalar) -> Option<f64> {
    match scalar.as_primitive_opt()?.pvalue()? {
        PValue::F32(value) => Some(f64::from(value)),
        PValue::F64(value) => Some(value),
        PValue::F16(value) => Some(f64::from(value.to_f32())),
        PValue::I64(value) => Some(value as f64),
        PValue::I32(value) => Some(f64::from(value)),
        _ => None,
    }
}

fn scalar_utf8(scalar: &Scalar) -> Option<String> {
    let view = scalar.as_utf8_opt()?;
    let value = view.value()?;
    Some(value.as_str().to_string())
}

fn scalar_binary(scalar: &Scalar) -> Option<Vec<u8>> {
    let view = scalar.as_binary_opt()?;
    let value = view.value()?;
    Some(value.as_slice().to_vec())
}

fn decimal_unscaled(scalar: &Scalar) -> Option<i128> {
    if let Some(value) = scalar
        .as_decimal_opt()
        .and_then(|view| view.decimal_value())
    {
        return match value {
            DecimalValue::I8(value) => Some(i128::from(value)),
            DecimalValue::I16(value) => Some(i128::from(value)),
            DecimalValue::I32(value) => Some(i128::from(value)),
            DecimalValue::I64(value) => Some(i128::from(value)),
            DecimalValue::I128(value) => Some(value),
            DecimalValue::I256(value) => value.maybe_i128(),
        };
    }
    // u64 columns are published as decimal(20, 0).
    match scalar.as_primitive_opt()?.pvalue()? {
        PValue::U64(value) => Some(i128::from(value)),
        PValue::I64(value) => Some(i128::from(value)),
        PValue::I32(value) => Some(i128::from(value)),
        PValue::U32(value) => Some(i128::from(value)),
        _ => None,
    }
}

fn date_days(
    dtype: &vortex::dtype::extension::ExtDTypeRef,
    storage: &Scalar,
    upper: bool,
) -> Option<i32> {
    let date = dtype.clone().try_downcast::<Date>().ok()?;
    // Date storage is i32 days in the usual writer. typed_value panics on a
    // width mismatch, so read the primitive through the pvalue match.
    let raw = primitive_i64(storage)?;
    let days = match date.metadata() {
        TimeUnit::Days => raw,
        TimeUnit::Milliseconds => div_out(raw, 86_400_000, upper),
        _ => return None,
    };
    i32::try_from(days).ok()
}

fn time_micros(
    dtype: &vortex::dtype::extension::ExtDTypeRef,
    storage: &Scalar,
    upper: bool,
) -> Option<i64> {
    let time = dtype.clone().try_downcast::<Time>().ok()?;
    let raw = primitive_i64(storage)?;
    Some(match time.metadata() {
        TimeUnit::Seconds => raw.saturating_mul(1_000_000),
        TimeUnit::Milliseconds => raw.saturating_mul(1_000),
        TimeUnit::Microseconds => raw,
        TimeUnit::Nanoseconds => div_out(raw, 1_000, upper),
        TimeUnit::Days => return None,
    })
}

fn timestamp_micros(
    dtype: &vortex::dtype::extension::ExtDTypeRef,
    storage: &Scalar,
    upper: bool,
) -> Option<i64> {
    let timestamp = dtype.clone().try_downcast::<Timestamp>().ok()?;
    let raw = primitive_i64(storage)?;
    Some(match timestamp.metadata().unit {
        TimeUnit::Seconds => raw.saturating_mul(1_000_000),
        TimeUnit::Milliseconds => raw.saturating_mul(1_000),
        TimeUnit::Microseconds => raw,
        TimeUnit::Nanoseconds => div_out(raw, 1_000, upper),
        TimeUnit::Days => raw.saturating_mul(86_400_000_000),
    })
}

/// Floor for a lower bound and ceil for an upper bound, so a coarser unit
/// still contains every original value.
fn div_out(value: i64, divisor: i64, upper: bool) -> i64 {
    let quotient = value / divisor;
    let remainder = value % divisor;
    if remainder == 0 {
        quotient
    } else if upper {
        if value > 0 { quotient + 1 } else { quotient }
    } else if value < 0 {
        quotient - 1
    } else {
        quotient
    }
}

fn minimal_signed_be(bytes: &[u8]) -> Vec<u8> {
    let mut start = 0;
    while start + 1 < bytes.len() {
        let sign_extend = (bytes[start] == 0x00 && bytes[start + 1] & 0x80 == 0)
            || (bytes[start] == 0xFF && bytes[start + 1] & 0x80 != 0);
        if sign_extend {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

fn days_to_iso(days: i32) -> String {
    chrono::NaiveDate::from_ymd_opt(1970, 1, 1)
        .and_then(|epoch| epoch.checked_add_signed(chrono::Duration::days(i64::from(days))))
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| days.to_string())
}

fn micros_to_iso(micros: i64, utc: bool) -> String {
    let seconds = micros.div_euclid(1_000_000);
    let sub = micros.rem_euclid(1_000_000);
    let Some(dt) = chrono::DateTime::from_timestamp(seconds, (sub as u32) * 1000) else {
        return micros.to_string();
    };
    if utc {
        dt.format("%Y-%m-%dT%H:%M:%S%.6f+00:00").to_string()
    } else {
        dt.format("%Y-%m-%dT%H:%M:%S%.6f").to_string()
    }
}

/// Count stats are exact `u64` scalars. Inexact counts are not published:
/// an overstated null count would let `IS NOT NULL` skip a file that has values.
pub fn exact_count(scalar: &Scalar) -> Option<i64> {
    match scalar.as_primitive_opt()?.pvalue()? {
        PValue::U64(value) => i64::try_from(value).ok(),
        PValue::I64(value) => Some(value),
        PValue::U32(value) => Some(i64::from(value)),
        PValue::I32(value) => Some(i64::from(value)),
        _ => None,
    }
}

pub fn exact_bool(scalar: &Scalar) -> Option<bool> {
    scalar.as_bool_opt()?.value()
}

#[cfg(test)]
mod tests {
    use super::minimal_signed_be;
    use super::truncate_upper;

    #[test]
    fn strips_sign_extension_but_keeps_the_sign_bit() {
        assert_eq!(minimal_signed_be(&1i128.to_be_bytes()), vec![1]);
        assert_eq!(minimal_signed_be(&(-1i128).to_be_bytes()), vec![0xFF]);
        assert_eq!(minimal_signed_be(&128i128.to_be_bytes()), vec![0x00, 0x80]);
    }

    #[test]
    fn upper_truncation_increments_the_prefix() {
        let bytes = b"abcdefghijklmnopqrstuvwxyz";
        let upper = truncate_upper(bytes).unwrap();
        assert_eq!(upper.len(), 16);
        assert!(upper.as_slice() > &bytes[..16]);
        assert!(truncate_upper(&[0xFF; 20]).is_none());
    }
}
