//! Iceberg v2 manifest list and data manifest writer.
//!
//! Field ids are stored on the Avro schema. Readers resolve columns by id, so
//! the names follow the current spec (`added_files_count`, not the older
//! `added_data_files_count` spelling).

use std::collections::BTreeMap;

use apache_avro::Schema;
use apache_avro::Writer;
use apache_avro::types::Value;
use serde_json::json;

use crate::error::Error;
use crate::error::Result;
use crate::iceberg::schema::IceType;
use crate::iceberg::schema::PartitionField;
use crate::iceberg::schema::PartitionSpec;
use crate::iceberg::schema::SchemaModel;
use crate::iceberg::schema::decimal_fixed_len;
use crate::iceberg::schema::partitionable;
use crate::model::ColumnRec;
use crate::model::FileRec;

pub const FILE_FORMAT_VORTEX: &str = "VORTEX";

const STATUS_EXISTING: i32 = 0;
const STATUS_ADDED: i32 = 1;
const STATUS_DELETED: i32 = 2;

pub struct ManifestWrite {
    pub manifest: Vec<u8>,
    pub manifest_list: Vec<u8>,
}

#[derive(Clone, Copy)]
struct EntryStatus {
    status: i32,
    snapshot_id: i64,
    sequence_number: i64,
}

pub fn write_manifests(
    schema: &SchemaModel,
    spec: &PartitionSpec,
    manifest_uri: &str,
    files: &[FileRec],
    columns: &[ColumnRec],
    deleted: &[FileRec],
    added_snapshot_id: i64,
    sequence_number: i64,
) -> Result<ManifestWrite> {
    let manifest_schema = Schema::parse_str(&manifest_schema_json(spec, schema)?)?;
    let mut manifest = Writer::new(&manifest_schema, Vec::new());
    manifest.add_user_metadata("schema".to_string(), schema.to_json().to_string())?;
    manifest.add_user_metadata("schema-id".to_string(), schema.schema_id.to_string())?;
    manifest.add_user_metadata("partition-spec".to_string(), spec.fields_json().to_string())?;
    manifest.add_user_metadata("partition-spec-id".to_string(), spec.spec_id.to_string())?;
    manifest.add_user_metadata("format-version".to_string(), "2")?;
    manifest.add_user_metadata("content".to_string(), "data")?;

    let mut summaries = vec![PartSummary::default(); spec.fields.len()];
    let mut added_files = 0i32;
    let mut existing_files = 0i32;
    let mut deleted_files = 0i32;
    let mut added_rows = 0i64;
    let mut existing_rows = 0i64;
    let mut deleted_rows = 0i64;
    let mut min_sequence = i64::MAX;

    let mut emit = |file: &FileRec, status: EntryStatus| -> Result<()> {
        if status.status != STATUS_DELETED {
            min_sequence = min_sequence.min(status.sequence_number);
        }
        match status.status {
            STATUS_ADDED => {
                added_files += 1;
                added_rows += file.record_count;
            }
            STATUS_EXISTING => {
                existing_files += 1;
                existing_rows += file.record_count;
            }
            _ => {
                deleted_files += 1;
                deleted_rows += file.record_count;
            }
        }
        let partition = partition_record(schema, spec, &file.partition, &mut summaries)?;
        let metrics = column_metrics(file, columns);
        manifest.append(manifest_entry(file, status, partition, &metrics)?)?;
        Ok(())
    };

    for file in files {
        let status = if file.added_snapshot_id == added_snapshot_id {
            STATUS_ADDED
        } else {
            STATUS_EXISTING
        };
        emit(
            file,
            EntryStatus {
                status,
                snapshot_id: file.added_snapshot_id,
                sequence_number: file.sequence_number,
            },
        )?;
    }
    for file in deleted {
        emit(
            file,
            EntryStatus {
                status: STATUS_DELETED,
                snapshot_id: added_snapshot_id,
                sequence_number: file.sequence_number,
            },
        )?;
    }
    if min_sequence == i64::MAX {
        min_sequence = sequence_number;
    }
    let manifest_bytes = manifest.into_inner()?;

    let list_schema = Schema::parse_str(MANIFEST_LIST_SCHEMA)?;
    let mut list = Writer::new(&list_schema, Vec::new());
    list.add_user_metadata("format-version".to_string(), "2")?;
    list.append(manifest_list_entry(
        manifest_uri,
        manifest_bytes.len() as i64,
        spec,
        sequence_number,
        added_snapshot_id,
        added_files,
        existing_files,
        deleted_files,
        added_rows,
        existing_rows,
        deleted_rows,
        min_sequence,
        &summaries,
    )?)?;
    let list_bytes = list.into_inner()?;
    Ok(ManifestWrite {
        manifest: manifest_bytes,
        manifest_list: list_bytes,
    })
}

struct FileMetrics {
    sizes: Vec<(i32, i64)>,
    values: Vec<(i32, i64)>,
    nulls: Vec<(i32, i64)>,
    nans: Vec<(i32, i64)>,
    lowers: Vec<(i32, Vec<u8>)>,
    uppers: Vec<(i32, Vec<u8>)>,
}

fn column_metrics(file: &FileRec, columns: &[ColumnRec]) -> FileMetrics {
    let mut metrics = FileMetrics {
        sizes: Vec::new(),
        values: Vec::new(),
        nulls: Vec::new(),
        nans: Vec::new(),
        lowers: Vec::new(),
        uppers: Vec::new(),
    };
    let mut rows: Vec<&ColumnRec> = columns
        .iter()
        .filter(|column| column.file_path == file.file_path)
        .collect();
    rows.sort_by_key(|column| column.column_id);
    for column in rows {
        if let Some(size) = column.compressed_size {
            metrics.sizes.push((column.column_id, size));
        }
        if let Some(count) = column.value_count {
            metrics.values.push((column.column_id, count));
        }
        if let Some(count) = column.null_count {
            metrics.nulls.push((column.column_id, count));
        }
        if let Some(count) = column.nan_count {
            metrics.nans.push((column.column_id, count));
        }
        if let Some(bytes) = &column.lower_bytes {
            metrics.lowers.push((column.column_id, bytes.clone()));
        }
        if let Some(bytes) = &column.upper_bytes {
            metrics.uppers.push((column.column_id, bytes.clone()));
        }
    }
    metrics
}

fn manifest_entry(
    file: &FileRec,
    status: EntryStatus,
    partition: Value,
    metrics: &FileMetrics,
) -> Result<Value> {
    Ok(record(&[
        ("status", Value::Int(status.status)),
        ("snapshot_id", opt_long(Some(status.snapshot_id))),
        ("sequence_number", opt_long(Some(status.sequence_number))),
        (
            "file_sequence_number",
            opt_long(Some(status.sequence_number)),
        ),
        (
            "data_file",
            record(&[
                ("content", Value::Int(0)),
                ("file_path", Value::String(file.file_path.clone())),
                ("file_format", Value::String(FILE_FORMAT_VORTEX.to_string())),
                ("partition", partition),
                ("record_count", Value::Long(file.record_count)),
                ("file_size_in_bytes", Value::Long(file.file_size_in_bytes)),
                ("column_sizes", long_map(&metrics.sizes)),
                ("value_counts", long_map(&metrics.values)),
                ("null_value_counts", long_map(&metrics.nulls)),
                ("nan_value_counts", long_map(&metrics.nans)),
                ("lower_bounds", bytes_map(&metrics.lowers)),
                ("upper_bounds", bytes_map(&metrics.uppers)),
                ("key_metadata", opt_bytes(None)),
                ("split_offsets", opt_long_array(None)),
                ("equality_ids", opt_int_array(None)),
                ("sort_order_id", opt_int(Some(0))),
            ]),
        ),
    ]))
}

#[derive(Clone)]
struct PartSummary {
    contains_null: bool,
    contains_nan: bool,
    lower: Option<PartVal>,
    upper: Option<PartVal>,
    saw_value: bool,
}

impl Default for PartSummary {
    fn default() -> Self {
        Self {
            contains_null: false,
            contains_nan: false,
            lower: None,
            upper: None,
            saw_value: false,
        }
    }
}

fn partition_record(
    schema: &SchemaModel,
    spec: &PartitionSpec,
    values: &BTreeMap<String, String>,
    summaries: &mut [PartSummary],
) -> Result<Value> {
    let mut fields = Vec::new();
    for (index, field) in spec.fields.iter().enumerate() {
        let column = schema.find_id(field.source_id);
        let parsed = column.and_then(|column| {
            values
                .get(&field.name)
                .and_then(|raw| parse_partition_value(&column.ty, raw))
        });
        match &parsed {
            None => summaries[index].contains_null = true,
            Some(value) if value.is_nan() => summaries[index].contains_nan = true,
            Some(value) => {
                summaries[index].saw_value = true;
                tighten_part(&mut summaries[index].lower, value, true);
                tighten_part(&mut summaries[index].upper, value, false);
            }
        }
        fields.push((
            field.name.clone(),
            partition_avro(column.map(|column| &column.ty), parsed),
        ));
    }
    Ok(Value::Record(fields))
}

fn tighten_part(slot: &mut Option<PartVal>, value: &PartVal, lower: bool) {
    let replace = match slot {
        None => true,
        Some(current) => {
            let ordering = partition_cmp(value, current);
            if lower {
                ordering.is_lt()
            } else {
                ordering.is_gt()
            }
        }
    };
    if replace {
        *slot = Some(value.clone());
    }
}

/// Numeric and boolean order, not the little-endian byte order stored in the manifest.
fn partition_cmp(left: &PartVal, right: &PartVal) -> std::cmp::Ordering {
    match (left, right) {
        (PartVal::Bool(left), PartVal::Bool(right)) => left.cmp(right),
        (PartVal::Int(left), PartVal::Int(right)) => left.cmp(right),
        (PartVal::Long(left), PartVal::Long(right)) => left.cmp(right),
        (PartVal::Float(left), PartVal::Float(right)) => left.total_cmp(right),
        (PartVal::Double(left), PartVal::Double(right)) => left.total_cmp(right),
        (PartVal::String(left), PartVal::String(right)) => left.as_bytes().cmp(right.as_bytes()),
        (PartVal::Decimal(left), PartVal::Decimal(right)) => left.cmp(right),
        _ => std::cmp::Ordering::Equal,
    }
}

#[derive(Clone)]
enum PartVal {
    Bool(bool),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    String(String),
    Decimal(i128),
}

impl PartVal {
    fn is_nan(&self) -> bool {
        match self {
            Self::Float(value) => value.is_nan(),
            Self::Double(value) => value.is_nan(),
            _ => false,
        }
    }

    fn bound_bytes(&self) -> Option<Vec<u8>> {
        if self.is_nan() {
            return None;
        }
        Some(match self {
            Self::Bool(value) => vec![u8::from(*value)],
            Self::Int(value) => value.to_le_bytes().to_vec(),
            Self::Long(value) => value.to_le_bytes().to_vec(),
            Self::Float(value) => value.to_le_bytes().to_vec(),
            Self::Double(value) => value.to_le_bytes().to_vec(),
            Self::String(value) => value.as_bytes().to_vec(),
            Self::Decimal(value) => minimal_i128(*value),
        })
    }
}

fn parse_partition_value(ty: &IceType, raw: &str) -> Option<PartVal> {
    if !partitionable(ty) {
        return None;
    }
    match ty {
        IceType::Boolean => match raw {
            "true" | "TRUE" | "1" => Some(PartVal::Bool(true)),
            "false" | "FALSE" | "0" => Some(PartVal::Bool(false)),
            _ => None,
        },
        IceType::Int => raw.parse::<i32>().ok().map(PartVal::Int),
        IceType::Long => raw.parse::<i64>().ok().map(PartVal::Long),
        IceType::Float => raw.parse::<f32>().ok().map(PartVal::Float),
        IceType::Double => raw.parse::<f64>().ok().map(PartVal::Double),
        IceType::String => Some(PartVal::String(raw.to_string())),
        IceType::Date => parse_date(raw).map(PartVal::Int),
        IceType::Time | IceType::Timestamp | IceType::Timestamptz => {
            parse_micros(raw).map(PartVal::Long)
        }
        IceType::Decimal { scale, .. } => parse_decimal_unscaled(raw, *scale).map(PartVal::Decimal),
        _ => None,
    }
}

fn parse_date(raw: &str) -> Option<i32> {
    if let Ok(days) = raw.parse::<i32>()
        && !raw.contains('-')
    {
        return Some(days);
    }
    let date = chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").ok()?;
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?;
    i32::try_from((date - epoch).num_days()).ok()
}

fn parse_micros(raw: &str) -> Option<i64> {
    if let Ok(micros) = raw.parse::<i64>()
        && !raw.contains('-')
        && !raw.contains(':')
    {
        return Some(micros);
    }
    let parsed = chrono::DateTime::parse_from_rfc3339(raw)
        .ok()
        .map(|dt| dt.timestamp_micros())
        .or_else(|| {
            chrono::NaiveDateTime::parse_from_str(raw, "%Y-%m-%dT%H:%M:%S")
                .ok()
                .map(|dt| dt.and_utc().timestamp_micros())
        })?;
    Some(parsed)
}

fn parse_decimal_unscaled(raw: &str, scale: i8) -> Option<i128> {
    let negative = raw.starts_with('-');
    let raw = raw.trim_start_matches(['+', '-']);
    let (whole, frac) = raw.split_once('.').unwrap_or((raw, ""));
    if !whole.chars().all(|ch| ch.is_ascii_digit()) || !frac.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    let scale = i32::from(scale).max(0) as usize;
    let mut digits = format!("{whole}{frac}");
    if frac.len() < scale {
        digits.push_str(&"0".repeat(scale - frac.len()));
    } else {
        digits.truncate(whole.len() + scale);
    }
    digits = digits.trim_start_matches('0').to_string();
    if digits.is_empty() {
        digits.push('0');
    }
    let mut value: i128 = digits.parse().ok()?;
    if negative {
        value = -value;
    }
    Some(value)
}

fn sign_extended_be(value: i128, width: usize) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let width = width.min(bytes.len());
    bytes[bytes.len() - width..].to_vec()
}

fn minimal_i128(value: i128) -> Vec<u8> {
    let bytes = value.to_be_bytes();
    let mut start = 0;
    while start + 1 < bytes.len() {
        let extend = (bytes[start] == 0x00 && bytes[start + 1] & 0x80 == 0)
            || (bytes[start] == 0xFF && bytes[start + 1] & 0x80 != 0);
        if extend {
            start += 1;
        } else {
            break;
        }
    }
    bytes[start..].to_vec()
}

fn partition_avro(ty: Option<&IceType>, value: Option<PartVal>) -> Value {
    let Some(value) = value else {
        return Value::Union(0, Box::new(Value::Null));
    };
    let inner = match value {
        PartVal::Bool(value) => Value::Boolean(value),
        PartVal::Int(value) => Value::Int(value),
        PartVal::Long(value) => Value::Long(value),
        PartVal::Float(value) => Value::Float(value),
        PartVal::Double(value) => Value::Double(value),
        PartVal::String(value) => Value::String(value),
        PartVal::Decimal(value) => match ty {
            Some(IceType::Decimal { precision, .. }) => {
                let width = decimal_fixed_len(*precision);
                Value::Fixed(width, sign_extended_be(value, width))
            }
            _ => Value::Bytes(minimal_i128(value)),
        },
    };
    Value::Union(1, Box::new(inner))
}

fn manifest_list_entry(
    manifest_uri: &str,
    manifest_length: i64,
    spec: &PartitionSpec,
    sequence_number: i64,
    added_snapshot_id: i64,
    added_files: i32,
    existing_files: i32,
    deleted_files: i32,
    added_rows: i64,
    existing_rows: i64,
    deleted_rows: i64,
    min_sequence: i64,
    summaries: &[PartSummary],
) -> Result<Value> {
    let partitions = if spec.fields.is_empty() {
        Value::Union(1, Box::new(Value::Array(Vec::new())))
    } else {
        let rows = summaries
            .iter()
            .map(|summary| {
                record(&[
                    (
                        "contains_null",
                        Value::Boolean(summary.contains_null || !summary.saw_value),
                    ),
                    ("contains_nan", opt_bool(Some(summary.contains_nan))),
                    (
                        "lower_bound",
                        opt_bytes(summary.lower.as_ref().and_then(PartVal::bound_bytes)),
                    ),
                    (
                        "upper_bound",
                        opt_bytes(summary.upper.as_ref().and_then(PartVal::bound_bytes)),
                    ),
                ])
            })
            .collect();
        Value::Union(1, Box::new(Value::Array(rows)))
    };
    Ok(record(&[
        ("manifest_path", Value::String(manifest_uri.to_string())),
        ("manifest_length", Value::Long(manifest_length)),
        ("partition_spec_id", Value::Int(spec.spec_id)),
        ("content", Value::Int(0)),
        ("sequence_number", Value::Long(sequence_number)),
        ("min_sequence_number", Value::Long(min_sequence)),
        ("added_snapshot_id", Value::Long(added_snapshot_id)),
        ("added_files_count", Value::Int(added_files)),
        ("existing_files_count", Value::Int(existing_files)),
        ("deleted_files_count", Value::Int(deleted_files)),
        ("added_rows_count", Value::Long(added_rows)),
        ("existing_rows_count", Value::Long(existing_rows)),
        ("deleted_rows_count", Value::Long(deleted_rows)),
        ("partitions", partitions),
        ("key_metadata", opt_bytes(None)),
    ]))
}

fn manifest_schema_json(spec: &PartitionSpec, schema: &SchemaModel) -> Result<String> {
    let partition_fields = spec
        .fields
        .iter()
        .map(|field| partition_field_schema(field, schema))
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({
        "type": "record",
        "name": "manifest_entry",
        "fields": [
            {"name": "status", "type": "int", "field-id": 0},
            {"name": "snapshot_id", "type": ["null", "long"], "default": null, "field-id": 1},
            {"name": "sequence_number", "type": ["null", "long"], "default": null, "field-id": 3},
            {"name": "file_sequence_number", "type": ["null", "long"], "default": null, "field-id": 4},
            {"name": "data_file", "field-id": 2, "type": {
                "type": "record",
                "name": "r2",
                "fields": [
                    {"name": "content", "type": "int", "field-id": 134, "doc": "0=DATA, 1=POSITION DELETES, 2=EQUALITY DELETES"},
                    {"name": "file_path", "type": "string", "field-id": 100},
                    {"name": "file_format", "type": "string", "field-id": 101, "doc": "VORTEX data files. Planners use column metrics without reading payloads."},
                    {"name": "partition", "field-id": 102, "type": {
                        "type": "record",
                        "name": "r102",
                        "fields": partition_fields
                    }},
                    {"name": "record_count", "type": "long", "field-id": 103},
                    {"name": "file_size_in_bytes", "type": "long", "field-id": 104},
                    {"name": "column_sizes", "field-id": 108, "default": null, "type": nullable_map("k117_v118", "long", 117, 118)},
                    {"name": "value_counts", "field-id": 109, "default": null, "type": nullable_map("k119_v120", "long", 119, 120)},
                    {"name": "null_value_counts", "field-id": 110, "default": null, "type": nullable_map("k121_v122", "long", 121, 122)},
                    {"name": "nan_value_counts", "field-id": 137, "default": null, "type": nullable_map("k138_v139", "long", 138, 139)},
                    {"name": "lower_bounds", "field-id": 125, "default": null, "type": nullable_map("k126_v127", "bytes", 126, 127)},
                    {"name": "upper_bounds", "field-id": 128, "default": null, "type": nullable_map("k129_v130", "bytes", 129, 130)},
                    {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 131},
                    {"name": "split_offsets", "field-id": 132, "default": null, "type": ["null", {"type": "array", "items": "long", "element-id": 133}]},
                    {"name": "equality_ids", "field-id": 135, "default": null, "type": ["null", {"type": "array", "items": "int", "element-id": 136}]},
                    {"name": "sort_order_id", "type": ["null", "int"], "default": null, "field-id": 140}
                ]
            }}
        ]
    })
    .to_string())
}

fn partition_field_schema(
    field: &PartitionField,
    schema: &SchemaModel,
) -> Result<serde_json::Value> {
    let ty = schema
        .find_id(field.source_id)
        .map(|column| &column.ty)
        .ok_or_else(|| Error::msg(format!("partition {} has no source column", field.name)))?;
    Ok(json!({
        "name": field.name,
        "type": ["null", ty.avro_type()?],
        "default": null,
        "field-id": field.field_id,
    }))
}

fn nullable_map(name: &str, value_type: &str, key_id: i32, value_id: i32) -> serde_json::Value {
    json!([
        "null",
        {
            "type": "array",
            "logicalType": "map",
            "items": {
                "type": "record",
                "name": name,
                "fields": [
                    {"name": "key", "type": "int", "field-id": key_id},
                    {"name": "value", "type": value_type, "field-id": value_id}
                ]
            }
        }
    ])
}

const MANIFEST_LIST_SCHEMA: &str = r#"{
  "type": "record",
  "name": "manifest_file",
  "fields": [
    {"name": "manifest_path", "type": "string", "field-id": 500},
    {"name": "manifest_length", "type": "long", "field-id": 501},
    {"name": "partition_spec_id", "type": "int", "field-id": 502},
    {"name": "content", "type": "int", "field-id": 517, "doc": "0=data, 1=deletes"},
    {"name": "sequence_number", "type": "long", "field-id": 515},
    {"name": "min_sequence_number", "type": "long", "field-id": 516},
    {"name": "added_snapshot_id", "type": "long", "field-id": 503},
    {"name": "added_files_count", "type": "int", "field-id": 504},
    {"name": "existing_files_count", "type": "int", "field-id": 505},
    {"name": "deleted_files_count", "type": "int", "field-id": 506},
    {"name": "added_rows_count", "type": "long", "field-id": 512},
    {"name": "existing_rows_count", "type": "long", "field-id": 513},
    {"name": "deleted_rows_count", "type": "long", "field-id": 514},
    {"name": "partitions", "field-id": 507, "default": null, "type": ["null", {
      "type": "array",
      "items": {
        "type": "record",
        "name": "field_summary",
        "fields": [
          {"name": "contains_null", "type": "boolean", "field-id": 509},
          {"name": "contains_nan", "type": ["null", "boolean"], "default": null, "field-id": 518},
          {"name": "lower_bound", "type": ["null", "bytes"], "default": null, "field-id": 510},
          {"name": "upper_bound", "type": ["null", "bytes"], "default": null, "field-id": 511}
        ]
      },
      "element-id": 508
    }]},
    {"name": "key_metadata", "type": ["null", "bytes"], "default": null, "field-id": 519}
  ]
}"#;

fn record(fields: &[(&str, Value)]) -> Value {
    Value::Record(
        fields
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect(),
    )
}

fn opt_long(value: Option<i64>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Long(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_int(value: Option<i32>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Int(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_bool(value: Option<bool>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Boolean(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_bytes(value: Option<Vec<u8>>) -> Value {
    match value {
        Some(value) => Value::Union(1, Box::new(Value::Bytes(value))),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_long_array(value: Option<Vec<i64>>) -> Value {
    match value {
        Some(values) => Value::Union(
            1,
            Box::new(Value::Array(values.into_iter().map(Value::Long).collect())),
        ),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn opt_int_array(value: Option<Vec<i32>>) -> Value {
    match value {
        Some(values) => Value::Union(
            1,
            Box::new(Value::Array(values.into_iter().map(Value::Int).collect())),
        ),
        None => Value::Union(0, Box::new(Value::Null)),
    }
}

fn long_map(entries: &[(i32, i64)]) -> Value {
    if entries.is_empty() {
        return Value::Union(0, Box::new(Value::Null));
    }
    Value::Union(
        1,
        Box::new(Value::Array(
            entries
                .iter()
                .map(|(key, value)| {
                    record(&[("key", Value::Int(*key)), ("value", Value::Long(*value))])
                })
                .collect(),
        )),
    )
}

fn bytes_map(entries: &[(i32, Vec<u8>)]) -> Value {
    if entries.is_empty() {
        return Value::Union(0, Box::new(Value::Null));
    }
    Value::Union(
        1,
        Box::new(Value::Array(
            entries
                .iter()
                .map(|(key, value)| {
                    record(&[
                        ("key", Value::Int(*key)),
                        ("value", Value::Bytes(value.clone())),
                    ])
                })
                .collect(),
        )),
    )
}
