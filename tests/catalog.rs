//! A file:// bucket, two hive-partitioned Vortex files, and the Iceberg table
//! a querier would open with no vxcat process running.

use std::path::Path;

use apache_avro::Reader;
use apache_avro::types::Value;
use arrow_array::Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::StringArray;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use vortex::VortexSessionDefault;
use vortex::array::IntoArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinViewArray;
use vortex::buffer::ByteBufferMut;
use vortex::file::WriteOptionsSessionExt;
use vortex::session::VortexSession;
use vxcat::ScanOptions;

#[tokio::test(flavor = "multi_thread")]
async fn publishes_iceberg_metadata_and_a_column_catalog() {
    let dir = scratch_dir();
    std::fs::create_dir_all(dir.join("region=us")).unwrap();
    std::fs::create_dir_all(dir.join("region=eu")).unwrap();
    let url = format!("file://{}", dir.display());

    write_vortex(
        &dir.join("region=us/a.vortex"),
        &[10, 20, 30, 40],
        &[Some("alice"), None, Some("maya"), Some("zoe")],
        &[Some(1.5), Some(f64::NAN), None, Some(4.0)],
    )
    .await;
    write_vortex(
        &dir.join("region=eu/b.vortex"),
        &[1, 2],
        &[Some("bob"), Some("cara")],
        &[Some(8.0), Some(9.0)],
    )
    .await;

    let first = vxcat::scan(options(&url)).await.expect("first scan");
    assert!(first.committed, "skipped: {:?}", first.skipped);
    assert_eq!(first.added, 2);
    assert_eq!(first.data_files, 2);
    assert_eq!(first.version, 1);
    assert_eq!(
        std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap(),
        "1\n"
    );

    let metadata: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.join("metadata/v1.metadata.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["properties"]["vxcat.writer"], "vxcat");
    assert_eq!(metadata["properties"]["write.format.default"], "vortex");
    assert_eq!(metadata["refs"]["main"]["type"], "branch");
    assert_eq!(metadata["snapshots"].as_array().unwrap().len(), 1);
    let names = field_names(&metadata["schemas"][0]);
    for name in ["id", "name", "amount", "region"] {
        assert!(
            names.contains(&name.to_string()),
            "schema missing {name}: {names:?}"
        );
    }
    let region = metadata["schemas"][0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "region")
        .unwrap();
    assert_eq!(region["required"], false);
    assert_eq!(region["type"], "string");
    assert_eq!(
        metadata["partition-specs"][0]["fields"][0]["transform"],
        "identity"
    );

    let current: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("catalog/current.json")).unwrap()).unwrap();
    assert_eq!(current["snapshot_id"], metadata["current-snapshot-id"]);
    assert!(
        dir.join(current["catalog_parquet"].as_str().unwrap())
            .is_file()
    );
    assert!(
        dir.join(current["catalog_vortex"].as_str().unwrap())
            .is_file()
    );

    let manifest = manifest_entries(&dir);
    assert_eq!(manifest.len(), 2);
    let us = manifest
        .iter()
        .find(|entry| record_str(entry, "file_path").contains("region=us/a.vortex"))
        .expect("us file");
    assert_eq!(record_str(us, "file_format"), "VORTEX");
    assert_eq!(record_i64(us, "record_count"), 4);
    let partition = record_field(us, "partition");
    assert_eq!(union_string(record_field(partition, "region")), "us");

    let id = column_id(&metadata, "id");
    let lower = map_bytes(record_field(us, "lower_bounds"), id).expect("id lower bound");
    let upper = map_bytes(record_field(us, "upper_bounds"), id).expect("id upper bound");
    assert!(le_i64(&lower) <= 10, "lower {lower:?}");
    assert!(le_i64(&upper) >= 40, "upper {upper:?}");
    let nulls = map_i64(
        record_field(us, "null_value_counts"),
        column_id(&metadata, "name"),
    );
    assert_eq!(nulls, Some(1));
    let nans = map_i64(
        record_field(us, "nan_value_counts"),
        column_id(&metadata, "amount"),
    );
    assert_eq!(nans, Some(1));

    let catalog = read_column_rows(&dir.join(current["catalog_parquet"].as_str().unwrap()));
    let us_id = catalog
        .iter()
        .find(|row| row.file.contains("region=us/a.vortex") && row.name == "id")
        .unwrap();
    assert_eq!(us_id.lower_i64, Some(le_i64(&lower)));
    assert_eq!(us_id.upper_i64, Some(le_i64(&upper)));
    assert!(us_id.partition.contains("us"));

    let again = vxcat::scan(options(&url)).await.unwrap();
    assert!(!again.committed);
    assert_eq!(again.unchanged, 2);
    assert_eq!(again.version, 1);
    assert_eq!(
        std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap(),
        "1\n"
    );

    write_vortex(
        &dir.join("region=us/c.vortex"),
        &[100],
        &[Some("nia")],
        &[Some(0.5)],
    )
    .await;
    let third = vxcat::scan(options(&url)).await.unwrap();
    assert!(third.committed, "skipped: {:?}", third.skipped);
    assert_eq!(third.added, 1);
    assert_eq!(third.unchanged, 2);
    assert_eq!(third.version, 2);
    assert_eq!(third.data_files, 3);
    assert_eq!(
        std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap(),
        "2\n"
    );
    let metadata: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.join("metadata/v2.metadata.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(metadata["snapshots"].as_array().unwrap().len(), 2);
    assert!(
        metadata["metadata-log"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| {
                entry["metadata-file"]
                    .as_str()
                    .unwrap()
                    .ends_with("v1.metadata.json")
            })
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn no_op_scan_rebuilds_current_json_from_the_version_hint() {
    let dir = scratch_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("file://{}", dir.display());
    write_vortex(
        &dir.join("a.vortex"),
        &[1, 2],
        &[Some("a"), Some("b")],
        &[Some(1.0), Some(2.0)],
    )
    .await;
    let first = vxcat::scan(options(&url)).await.unwrap();
    assert!(first.committed, "skipped: {:?}", first.skipped);
    let hint = std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap();
    let version: i64 = hint.trim().parse().unwrap();
    let metadata: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(dir.join(format!("metadata/v{version}.metadata.json"))).unwrap(),
    )
    .unwrap();
    let snapshot = metadata["current-snapshot-id"].clone();

    std::fs::remove_file(dir.join("catalog/current.json")).unwrap();
    let restored = vxcat::scan(options(&url)).await.unwrap();
    assert!(!restored.committed);
    let current = read_current(&dir);
    assert_eq!(current["snapshot_id"], snapshot);
    assert_eq!(current["metadata_version"], version);
    assert!(
        dir.join(current["catalog_parquet"].as_str().unwrap())
            .is_file()
    );

    std::fs::write(
        dir.join("catalog/current.json"),
        r#"{"vxcat":1,"snapshot_id":1,"metadata_version":0}"#,
    )
    .unwrap();
    let repaired = vxcat::scan(options(&url)).await.unwrap();
    assert!(!repaired.committed);
    let current = read_current(&dir);
    assert_eq!(current["snapshot_id"], snapshot);
    assert_eq!(current["metadata_version"], version);

    let _ = std::fs::remove_dir_all(&dir);
}

fn read_current(dir: &Path) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(dir.join("catalog/current.json")).unwrap()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn integer_partition_summary_keeps_numeric_order() {
    let dir = scratch_dir();
    std::fs::create_dir_all(dir.join("id=-1")).unwrap();
    std::fs::create_dir_all(dir.join("id=1")).unwrap();
    let url = format!("file://{}", dir.display());
    write_vortex(
        &dir.join("id=-1/a.vortex"),
        &[-1],
        &[Some("a")],
        &[Some(1.0)],
    )
    .await;
    write_vortex(&dir.join("id=1/b.vortex"), &[1], &[Some("b")], &[Some(2.0)]).await;
    let report = vxcat::scan(options(&url)).await.unwrap();
    assert!(report.committed, "skipped: {:?}", report.skipped);

    let (lower_bytes, upper_bytes) = manifest_list_bounds(&dir);
    let lower = le_i64(&lower_bytes);
    let upper = le_i64(&upper_bytes);
    assert!(
        lower <= -1 && upper >= 1,
        "partition summary lower {lower} upper {upper}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread")]
async fn decimal_hive_partition_keeps_its_value_and_row_count() {
    let dir = scratch_dir();
    std::fs::create_dir_all(dir.join("n=1")).unwrap();
    std::fs::create_dir_all(dir.join("n=-1")).unwrap();
    let url = format!("file://{}", dir.display());
    write_u64(&dir.join("n=1/a.vortex"), &[1, 2]).await;
    write_u64(&dir.join("n=-1/b.vortex"), &[3]).await;

    let report = vxcat::scan(options(&url)).await.unwrap();
    assert!(report.committed, "skipped: {:?}", report.skipped);
    let entries = manifest_entries(&dir);
    assert_eq!(entries.len(), 2);
    for (suffix, rows, partition_value) in [("n=1/", 2, 1i128), ("n=-1/", 1, -1)] {
        let entry = entries
            .iter()
            .find(|entry| record_str(entry, "file_path").contains(suffix))
            .unwrap();
        assert_eq!(record_i64(entry, "record_count"), rows);
        let partition = unwrap_union(record_field(record_field(entry, "partition"), "n"));
        let raw = match partition {
            Value::Decimal(decimal) => Vec::<u8>::try_from(decimal).unwrap(),
            Value::Fixed(_, bytes) => bytes.clone(),
            other => panic!("partition is {other:?}"),
        };
        assert_eq!(raw.len(), 9, "decimal(20, 0) is a 9-byte fixed");
        assert_eq!(signed_be(&raw), partition_value);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

async fn write_u64(path: &Path, values: &[u64]) {
    let session = VortexSession::default();
    let array = StructArray::from_fields(&[(
        "n",
        PrimitiveArray::from_iter(values.iter().copied()).into_array(),
    )])
    .unwrap()
    .into_array();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    std::fs::write(path, bytes.freeze().as_ref()).unwrap();
}

fn signed_be(bytes: &[u8]) -> i128 {
    let mut buf = [0u8; 16];
    let start = buf.len() - bytes.len();
    if bytes.first().is_some_and(|byte| byte & 0x80 != 0) {
        buf.fill(0xFF);
    }
    buf[start..].copy_from_slice(bytes);
    i128::from_be_bytes(buf)
}

fn manifest_list_bounds(dir: &Path) -> (Vec<u8>, Vec<u8>) {
    let path = std::fs::read_dir(dir.join("metadata"))
        .unwrap()
        .filter_map(|entry| entry.ok())
        .find(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            name.starts_with("snap-") && name.ends_with(".avro")
        })
        .unwrap();
    let entry = Reader::new(std::fs::File::open(path.path()).unwrap())
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let partitions = unwrap_union(record_field(&entry, "partitions"));
    let Value::Array(rows) = partitions else {
        panic!("partitions are {partitions:?}");
    };
    let row = &rows[0];
    (
        bound_bytes(record_field(row, "lower_bound")),
        bound_bytes(record_field(row, "upper_bound")),
    )
}

fn bound_bytes(value: &Value) -> Vec<u8> {
    match unwrap_union(value) {
        Value::Bytes(bytes) => bytes.clone(),
        other => panic!("bound is {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn type_conflict_skips_the_file_and_keeps_the_table() {
    let dir = scratch_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("file://{}", dir.display());
    write_vortex(&dir.join("a.vortex"), &[1], &[Some("a")], &[Some(1.0)]).await;
    vxcat::scan(options(&url)).await.unwrap();

    let session = VortexSession::default();
    let bad = StructArray::from_fields(&[(
        "id",
        VarBinViewArray::from_iter_nullable_str([Some("not-a-long")]).into_array(),
    )])
    .unwrap()
    .into_array();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .write(&mut bytes, bad.to_array_stream())
        .await
        .unwrap();
    std::fs::write(dir.join("b.vortex"), bytes.freeze().as_ref()).unwrap();

    let report = vxcat::scan(options(&url)).await.unwrap();
    assert!(!report.committed);
    assert_eq!(report.unchanged, 1);
    assert!(report.skipped.iter().any(|line| line.contains("b.vortex")));
    assert_eq!(
        std::fs::read_to_string(dir.join("metadata/version-hint.text")).unwrap(),
        "1\n"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn scratch_dir() -> std::path::PathBuf {
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("vxcat-{nanos}-{n}"))
}

fn options(url: &str) -> ScanOptions {
    ScanOptions::new(url).compute_missing_stats(true)
}

async fn write_vortex(path: &Path, ids: &[i64], names: &[Option<&str>], amounts: &[Option<f64>]) {
    let session = VortexSession::default();
    let array = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_iter(ids.iter().copied()).into_array(),
        ),
        (
            "name",
            VarBinViewArray::from_iter_nullable_str(names.iter().copied()).into_array(),
        ),
        (
            "amount",
            PrimitiveArray::from_option_iter(amounts.iter().copied()).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    std::fs::write(path, bytes.freeze().as_ref()).unwrap();
}

fn field_names(schema: &serde_json::Value) -> Vec<String> {
    schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field["name"].as_str().unwrap().to_string())
        .collect()
}

fn column_id(metadata: &serde_json::Value, name: &str) -> i32 {
    metadata["schemas"][0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == name)
        .unwrap()["id"]
        .as_i64()
        .unwrap() as i32
}

fn manifest_entries(dir: &Path) -> Vec<Value> {
    let list = std::fs::read_dir(dir.join("metadata"))
        .unwrap()
        .filter_map(|entry| entry.ok())
        .find(|entry| entry.file_name().to_string_lossy().ends_with("-m0.avro"))
        .unwrap();
    Reader::new(std::fs::File::open(list.path()).unwrap())
        .unwrap()
        .map(|value| value.unwrap())
        .map(|entry| unwrap_union(record_field(&entry, "data_file")).clone())
        .collect()
}

fn record_field<'a>(value: &'a Value, name: &str) -> &'a Value {
    let Value::Record(fields) = value else {
        panic!("expected record, got {value:?}");
    };
    &fields.iter().find(|(key, _)| key == name).unwrap().1
}

fn unwrap_union(value: &Value) -> &Value {
    match value {
        Value::Union(_, inner) => unwrap_union(inner),
        other => other,
    }
}

fn record_str(value: &Value, name: &str) -> String {
    match unwrap_union(record_field(value, name)) {
        Value::String(text) => text.clone(),
        other => panic!("{name} is {other:?}"),
    }
}

fn record_i64(value: &Value, name: &str) -> i64 {
    match unwrap_union(record_field(value, name)) {
        Value::Long(number) => *number,
        Value::Int(number) => i64::from(*number),
        other => panic!("{name} is {other:?}"),
    }
}

fn union_string(value: &Value) -> String {
    match unwrap_union(value) {
        Value::String(text) => text.clone(),
        other => panic!("string union is {other:?}"),
    }
}

fn map_bytes(value: &Value, key: i32) -> Option<Vec<u8>> {
    map_value(value, key).map(|found| match unwrap_union(found) {
        Value::Bytes(bytes) => bytes.clone(),
        other => panic!("bound is {other:?}"),
    })
}

fn map_i64(value: &Value, key: i32) -> Option<i64> {
    map_value(value, key).map(|found| match unwrap_union(found) {
        Value::Long(number) => *number,
        Value::Int(number) => i64::from(*number),
        other => panic!("count is {other:?}"),
    })
}

fn map_value<'a>(value: &'a Value, key: i32) -> Option<&'a Value> {
    let Value::Array(items) = unwrap_union(value) else {
        return None;
    };
    items.iter().find_map(|item| {
        let found = record_i64(item, "key");
        (found == i64::from(key)).then(|| record_field(item, "value"))
    })
}

fn le_i64(bytes: &[u8]) -> i64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(bytes);
    i64::from_le_bytes(buf)
}

struct CatalogRow {
    file: String,
    name: String,
    lower_i64: Option<i64>,
    upper_i64: Option<i64>,
    partition: String,
}

fn read_column_rows(path: &Path) -> Vec<CatalogRow> {
    let bytes = std::fs::read(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let file = batch
            .column_by_name("file_path")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let name = batch
            .column_by_name("column_name")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let lower = batch
            .column_by_name("lower_i64")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let upper = batch
            .column_by_name("upper_i64")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let partition = batch
            .column_by_name("partition_json")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let _ids = batch
            .column_by_name("column_id")
            .unwrap()
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        for row in 0..batch.num_rows() {
            rows.push(CatalogRow {
                file: file.value(row).to_string(),
                name: name.value(row).to_string(),
                lower_i64: (!lower.is_null(row)).then(|| lower.value(row)),
                upper_i64: (!upper.is_null(row)).then(|| upper.value(row)),
                partition: partition.value(row).to_string(),
            });
        }
    }
    rows
}
