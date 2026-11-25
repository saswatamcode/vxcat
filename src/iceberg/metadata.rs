//! Iceberg table metadata JSON and the `catalog/current.json` pointer.
//!
//! `metadata/version-hint.text` is the Hadoop-catalog commit pointer. Query
//! engines that want a single object can also open `catalog/current.json`,
//! which names the immutable metadata and columnar catalog files.

use std::collections::BTreeMap;

use serde_json::Value;
use serde_json::json;

use crate::error::Error;
use crate::error::Result;
use crate::iceberg::schema::IdAlloc;
use crate::iceberg::schema::PartitionSpec;
use crate::iceberg::schema::SchemaModel;
use crate::location::StoreRoot;
use crate::model::ColumnRec;
use crate::model::FileRec;

pub const WRITER: &str = "vxcat";

#[derive(Clone, Debug)]
pub struct TableState {
    pub uuid: String,
    pub schema: SchemaModel,
    pub schemas: Vec<Value>,
    pub spec: PartitionSpec,
    pub specs: Vec<Value>,
    pub ids: IdAlloc,
    pub last_sequence: i64,
    pub snapshots: Vec<Value>,
    pub snapshot_log: Vec<Value>,
    pub metadata_log: Vec<Value>,
    pub properties: BTreeMap<String, String>,
    pub version: i32,
    /// `None` when `metadata/version-hint.text` is absent. `Some(None)` when
    /// the object exists but the store returned no etag.
    pub hint_etag: Option<Option<String>>,
    pub current_present: bool,
    pub current_etag: Option<String>,
    pub files: Vec<FileRec>,
    pub columns: Vec<ColumnRec>,
}

impl TableState {
    pub fn empty() -> Self {
        Self {
            uuid: uuid::Uuid::new_v4().to_string(),
            schema: SchemaModel::empty(),
            schemas: Vec::new(),
            spec: PartitionSpec::unpartitioned(),
            specs: Vec::new(),
            ids: IdAlloc::fresh(),
            last_sequence: 0,
            snapshots: Vec::new(),
            snapshot_log: Vec::new(),
            metadata_log: Vec::new(),
            properties: BTreeMap::new(),
            version: 0,
            hint_etag: None,
            current_present: false,
            current_etag: None,
            files: Vec::new(),
            columns: Vec::new(),
        }
    }
}

pub async fn load_table(table: &StoreRoot) -> Result<TableState> {
    let Some(hint) = table.get("metadata/version-hint.text").await? else {
        let current = table.get("catalog/current.json").await?;
        let mut state = TableState::empty();
        state.current_present = current.is_some();
        state.current_etag = current.and_then(|got| got.e_tag);
        return Ok(state);
    };
    let version: i32 = std::str::from_utf8(&hint.bytes)
        .map_err(|_| Error::msg("version-hint.text is not utf-8"))?
        .trim()
        .parse()
        .map_err(|_| Error::msg("version-hint.text is not an integer"))?;
    let meta_rel = format!("metadata/v{version}.metadata.json");
    let Some(meta) = table.get(&meta_rel).await? else {
        return Err(Error::msg(format!(
            "version-hint.text points at {meta_rel}, which is missing"
        )));
    };
    let value: Value = serde_json::from_slice(&meta.bytes)?;
    let writer = value
        .pointer("/properties/vxcat.writer")
        .and_then(Value::as_str);
    if writer != Some(WRITER) {
        return Err(Error::msg(format!(
            "{} is an Iceberg table that vxcat did not create; choose a different --table prefix",
            table.url
        )));
    }
    let current_schema_id = json_i32(&value, "current-schema-id")?;
    let schema_json = value
        .get("schemas")
        .and_then(Value::as_array)
        .and_then(|schemas| {
            schemas.iter().find(|schema| {
                schema.get("schema-id").and_then(Value::as_i64)
                    == Some(i64::from(current_schema_id))
            })
        })
        .ok_or_else(|| Error::msg("table metadata is missing the current schema"))?;
    let schema = SchemaModel::from_json(schema_json)?;
    let default_spec = json_i32(&value, "default-spec-id")?;
    let spec_json = value
        .get("partition-specs")
        .and_then(Value::as_array)
        .and_then(|specs| {
            specs.iter().find(|spec| {
                spec.get("spec-id").and_then(Value::as_i64) == Some(i64::from(default_spec))
            })
        })
        .ok_or_else(|| Error::msg("table metadata is missing the current partition spec"))?;
    let spec = PartitionSpec::from_json(spec_json)?;
    if spec
        .fields
        .iter()
        .any(|field| field.transform != "identity")
    {
        return Err(Error::msg(
            "vxcat only updates identity partition specs; this table has another transform",
        ));
    }
    let properties = value
        .get("properties")
        .and_then(Value::as_object)
        .ok_or_else(|| Error::msg("table metadata is missing properties"))?
        .iter()
        .filter_map(|(key, value)| value.as_str().map(|text| (key.clone(), text.to_string())))
        .collect::<BTreeMap<_, _>>();
    let files_rel = properties
        .get("vxcat.files-parquet")
        .ok_or_else(|| Error::msg("table metadata is missing vxcat.files-parquet"))?;
    let columns_rel = properties
        .get("vxcat.columns-parquet")
        .ok_or_else(|| Error::msg("table metadata is missing vxcat.columns-parquet"))?;
    let files_bytes = table
        .get(files_rel)
        .await?
        .ok_or_else(|| Error::msg(format!("missing file index {files_rel}")))?;
    let column_bytes = table
        .get(columns_rel)
        .await?
        .ok_or_else(|| Error::msg(format!("missing column catalog {columns_rel}")))?;
    let current = table.get("catalog/current.json").await?;
    let last_column = json_i32(&value, "last-column-id")?;
    let last_partition = json_i32(&value, "last-partition-id")?;
    Ok(TableState {
        uuid: value
            .get("table-uuid")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::msg("table metadata is missing table-uuid"))?
            .to_string(),
        schema,
        schemas: value
            .get("schemas")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        spec,
        specs: value
            .get("partition-specs")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default(),
        ids: IdAlloc {
            next_column: last_column + 1,
            next_partition: last_partition + 1,
        },
        last_sequence: value
            .get("last-sequence-number")
            .and_then(Value::as_i64)
            .unwrap_or(0),
        snapshots: array_of(&value, "snapshots"),
        snapshot_log: array_of(&value, "snapshot-log"),
        metadata_log: array_of(&value, "metadata-log"),
        properties,
        version,
        hint_etag: Some(hint.e_tag),
        current_present: current.is_some(),
        current_etag: current.and_then(|got| got.e_tag),
        files: crate::catalog_file::read_files_parquet(&files_bytes.bytes)?,
        columns: crate::catalog_file::read_columns_parquet(&column_bytes.bytes)?,
    })
}

pub fn metadata_document(
    table: &StoreRoot,
    state: &TableState,
    schema: &SchemaModel,
    schemas: &[Value],
    spec: &PartitionSpec,
    specs: &[Value],
    ids: &IdAlloc,
    sequence: i64,
    snapshot: Value,
    snapshots: &[Value],
    snapshot_log: &[Value],
    metadata_log: &[Value],
    properties: &BTreeMap<String, String>,
    updated_ms: i64,
) -> Value {
    let snapshot_id = snapshot.get("snapshot-id").and_then(Value::as_i64);
    json!({
        "format-version": 2,
        "table-uuid": state.uuid,
        "location": table.url,
        "last-sequence-number": sequence,
        "last-updated-ms": updated_ms,
        "last-column-id": ids.last_column_id().max(0),
        "current-schema-id": schema.schema_id,
        "schemas": schemas,
        "default-spec-id": spec.spec_id,
        "partition-specs": specs,
        "last-partition-id": ids.last_partition_id(),
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": properties,
        "current-snapshot-id": snapshot_id,
        "refs": {
            "main": {"snapshot-id": snapshot_id, "type": "branch"}
        },
        "snapshots": snapshots,
        "snapshot-log": snapshot_log,
        "metadata-log": metadata_log,
    })
}

pub fn current_document(
    table: &StoreRoot,
    state: &TableState,
    version: i32,
    snapshot_id: i64,
    sequence: i64,
    columns_parquet: &str,
    columns_vortex: &str,
    files_parquet: &str,
    data_files: usize,
    updated_ms: i64,
) -> Value {
    json!({
        "vxcat": 1,
        "table_uuid": state.uuid,
        "metadata_version": version,
        "iceberg_metadata": format!("metadata/v{version}.metadata.json"),
        "iceberg_metadata_uri": table.uri(&format!("metadata/v{version}.metadata.json")),
        "snapshot_id": snapshot_id,
        "sequence_number": sequence,
        "catalog_parquet": columns_parquet,
        "catalog_parquet_uri": table.uri(columns_parquet),
        "catalog_vortex": columns_vortex,
        "catalog_vortex_uri": table.uri(columns_vortex),
        "files_parquet": files_parquet,
        "files_parquet_uri": table.uri(files_parquet),
        "data_files": data_files,
        "file_format": "VORTEX",
        "updated_at_ms": updated_ms,
    })
}

fn array_of(value: &Value, key: &str) -> Vec<Value> {
    value
        .get(key)
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn json_i32(value: &Value, key: &str) -> Result<i32> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .map(|number| number as i32)
        .ok_or_else(|| Error::msg(format!("table metadata is missing {key}")))
}

pub fn push_capped(items: &mut Vec<Value>, item: Value) {
    items.push(item);
    if items.len() > 100 {
        let extra = items.len() - 100;
        items.drain(0..extra);
    }
}
