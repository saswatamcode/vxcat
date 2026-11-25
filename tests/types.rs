//! Logical Vortex types, and files written with the built-in layout pipeline.
//!
//! vxcat does not decode each compression scheme itself. It opens the file
//! with the default Vortex session and reads the dtype plus file-level
//! statistics. These files exercise that path: the default zoned, dictionary,
//! and BtrBlocks pipeline, the compact compressor, a flat leaf layout, and a
//! chunked array.

use std::path::Path;
use std::sync::Arc;

use arrow_array::Array as _;
use arrow_array::BinaryArray;
use arrow_array::Float64Array;
use arrow_array::Int64Array;
use arrow_array::StringArray;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use vortex::VortexSessionDefault;
use vortex::array::ArrayRef;
use vortex::array::IntoArray;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::BoolArray;
use vortex::array::arrays::ChunkedArray;
use vortex::array::arrays::DecimalArray;
use vortex::array::arrays::ExtensionArray;
use vortex::array::arrays::ListArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::validity::Validity;
use vortex::buffer::ByteBufferMut;
use vortex::compressor::BtrBlocksCompressorBuilder;
use vortex::dtype::DecimalDType;
use vortex::dtype::Nullability;
use vortex::dtype::half::f16;
use vortex::extension::datetime::Date;
use vortex::extension::datetime::Time;
use vortex::extension::datetime::TimeUnit;
use vortex::extension::datetime::Timestamp;
use vortex::file::WriteOptionsSessionExt;
use vortex::file::WriteStrategyBuilder;
use vortex::layout::LayoutStrategy;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::session::VortexSession;
use vxcat::ScanOptions;

#[tokio::test(flavor = "multi_thread")]
async fn catalogs_logical_types_across_builtin_layouts() {
    let dir = scratch_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let session = VortexSession::default();
    let wide = wide_file(&session);

    write_file(
        &dir.join("default.vortex"),
        &wide,
        session
            .write_options()
            .include_nested_statistics()
            .with_strategy(WriteStrategyBuilder::from_session(&session).build()),
    )
    .await;
    write_file(
        &dir.join("compact.vortex"),
        &wide,
        session.write_options().with_strategy(
            WriteStrategyBuilder::from_session(&session)
                .with_btrblocks_builder(
                    BtrBlocksCompressorBuilder::from_session(&session).with_compact(),
                )
                .build(),
        ),
    )
    .await;
    write_file(
        &dir.join("flat.vortex"),
        &wide,
        session
            .write_options()
            .with_strategy(Arc::new(FlatLayoutStrategy::default()) as Arc<dyn LayoutStrategy>),
    )
    .await;
    let chunked = ChunkedArray::try_new([wide.clone(), wide.clone()], wide.dtype().clone())
        .unwrap()
        .into_array();
    write_file(
        &dir.join("chunked.vortex"),
        &chunked,
        session.write_options().with_strategy(
            WriteStrategyBuilder::from_session(&session)
                .with_row_block_size(2)
                .with_data_block_target_bytes(None)
                .build(),
        ),
    )
    .await;

    let url = format!("file://{}", dir.display());
    let report = vxcat::scan(ScanOptions::new(&url)).await.expect("scan");
    assert!(report.committed, "skipped: {:?}", report.skipped);
    assert!(report.skipped.is_empty(), "{:?}", report.skipped);
    assert_eq!(report.added, 4);

    let rows = read_column_rows(
        &dir.join("catalog").join(
            std::fs::read_dir(dir.join("catalog"))
                .unwrap()
                .filter_map(|entry| entry.ok())
                .find(|entry| {
                    entry.file_name().to_string_lossy().starts_with("columns-")
                        && entry.file_name().to_string_lossy().ends_with(".parquet")
                })
                .unwrap()
                .path(),
        ),
    );

    for file in [
        "default.vortex",
        "compact.vortex",
        "flat.vortex",
        "chunked.vortex",
    ] {
        let kind = rows
            .iter()
            .filter(|row| row.file.contains(file))
            .collect::<Vec<_>>();
        assert_eq!(kind.len(), 23, "{file} column rows");
        expect_i64(&kind, "flag", 0, 1);
        expect_i64(&kind, "i8", -8, 8);
        expect_i64(&kind, "i16", -16, 16);
        expect_i64(&kind, "i32", -32, 32);
        expect_i64(&kind, "i64", -2, 40);
        expect_i64(&kind, "u8", 1, 8);
        expect_i64(&kind, "u16", 1, 16);
        expect_i64(&kind, "u32", 1, 32);
        expect_i64(&kind, "date", 0, 20);
        expect_i64(&kind, "time", 0, 1_000_000);
        expect_i64(&kind, "ts", 0, 2_000_000);
        expect_i64(&kind, "tstz", 0, 2_000_000);
        expect_utf8(&kind, "name", "amy", "zoe");
        expect_f64(&kind, "f16", 1.0, 3.0);
        expect_f64(&kind, "f32", 1.25, 3.5);
        expect_f64(&kind, "f64", 1.5, 4.0);
        let decimal = column(&kind, "dec");
        assert_eq!(decimal.iceberg_type, "decimal(10,2)");
        assert_eq!(decimal.lower.as_deref(), Some([100].as_slice()));
        assert_eq!(decimal.upper.as_deref(), Some([0x00, 0xFA].as_slice()));
        let binary = column(&kind, "bin");
        assert_eq!(binary.iceberg_type, "binary");
        assert_eq!(binary.lower.as_deref(), Some(b"aa".as_slice()));
        assert_eq!(binary.upper.as_deref(), Some(b"zz".as_slice()));
        let wide = column(&kind, "u64");
        assert_eq!(wide.iceberg_type, "decimal(20,0)");
        assert_eq!(wide.lower.as_deref(), Some([1].as_slice()));
        assert_eq!(wide.upper.as_deref(), Some([64].as_slice()));
        assert_eq!(column(&kind, "tags").iceberg_type, "list<long>");
        // Vortex file statistics treat a list as an opaque leaf, so the element
        // column is typed but has no footer bounds to copy.
        let element = column(&kind, "tags.element");
        assert_eq!(element.iceberg_type, "long");
        assert!(element.lower_i64.is_none() && element.upper_i64.is_none());
        assert_eq!(column(&kind, "nested").iceberg_type, "struct<inner:long>");
        if file == "default.vortex" {
            expect_i64(&kind, "nested.inner", 5, 9);
        } else {
            assert!(column(&kind, "nested.inner").lower_i64.is_none());
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

fn wide_file(session: &VortexSession) -> ArrayRef {
    let mut ctx = session.create_execution_ctx();
    let tags = ListArray::try_new(
        PrimitiveArray::from_iter([1i64, 2, 3, 4]).into_array(),
        PrimitiveArray::from_iter([0i64, 2, 4]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )
    .unwrap()
    .into_array();
    let nested =
        StructArray::from_fields(&[("inner", PrimitiveArray::from_iter([5i64, 9]).into_array())])
            .unwrap()
            .into_array();
    StructArray::from_fields(&[
        ("flag", BoolArray::from_iter([false, true]).into_array()),
        ("i8", PrimitiveArray::from_iter([-8i8, 8]).into_array()),
        ("i16", PrimitiveArray::from_iter([-16i16, 16]).into_array()),
        ("i32", PrimitiveArray::from_iter([-32i32, 32]).into_array()),
        ("i64", PrimitiveArray::from_iter([-2i64, 40]).into_array()),
        ("u8", PrimitiveArray::from_iter([1u8, 8]).into_array()),
        ("u16", PrimitiveArray::from_iter([1u16, 16]).into_array()),
        ("u32", PrimitiveArray::from_iter([1u32, 32]).into_array()),
        ("u64", PrimitiveArray::from_iter([1u64, 64]).into_array()),
        (
            "f16",
            PrimitiveArray::from_iter([f16::from_f32(1.0), f16::from_f32(3.0)]).into_array(),
        ),
        (
            "f32",
            PrimitiveArray::from_iter([1.25f32, 3.5]).into_array(),
        ),
        ("f64", PrimitiveArray::from_iter([1.5f64, 4.0]).into_array()),
        (
            "dec",
            DecimalArray::from_iter([100i128, 250], DecimalDType::try_new(10, 2).unwrap())
                .into_array(),
        ),
        (
            "name",
            VarBinViewArray::from_iter_str(["amy", "zoe"]).into_array(),
        ),
        (
            "bin",
            VarBinViewArray::from_iter_bin([b"aa".as_slice(), b"zz".as_slice()]).into_array(),
        ),
        (
            "date",
            ExtensionArray::new(
                Date::new(TimeUnit::Days, Nullability::NonNullable).erased(),
                PrimitiveArray::from_iter([0i32, 20]).into_array(),
            )
            .into_array(),
        ),
        (
            "time",
            ExtensionArray::new(
                Time::new(TimeUnit::Microseconds, Nullability::NonNullable).erased(),
                PrimitiveArray::from_iter([0i64, 1_000_000]).into_array(),
            )
            .into_array(),
        ),
        (
            "ts",
            ExtensionArray::new(
                Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased(),
                PrimitiveArray::from_iter([0i64, 2_000_000]).into_array(),
            )
            .into_array(),
        ),
        (
            "tstz",
            ExtensionArray::new(
                Timestamp::new_with_tz(
                    TimeUnit::Microseconds,
                    Some(Arc::<str>::from("UTC")),
                    Nullability::NonNullable,
                )
                .erased(),
                PrimitiveArray::from_iter([0i64, 2_000_000]).into_array(),
            )
            .into_array(),
        ),
        ("tags", tags),
        ("nested", nested),
    ])
    .unwrap()
    .into_array()
}

async fn write_file(path: &Path, array: &ArrayRef, options: vortex::file::VortexWriteOptions) {
    let mut bytes = ByteBufferMut::empty();
    options
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    std::fs::write(path, bytes.freeze().as_ref()).unwrap();
}

fn scratch_dir() -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    std::env::temp_dir().join(format!("vxcat-types-{nanos}"))
}

struct Row {
    file: String,
    name: String,
    iceberg_type: String,
    lower_i64: Option<i64>,
    upper_i64: Option<i64>,
    lower_f64: Option<f64>,
    upper_f64: Option<f64>,
    lower_utf8: Option<String>,
    upper_utf8: Option<String>,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
}

fn column<'a>(rows: &[&'a Row], name: &str) -> &'a Row {
    rows.iter()
        .copied()
        .find(|row| row.name == name)
        .unwrap_or_else(|| panic!("missing column {name}"))
}

fn expect_i64(rows: &[&Row], name: &str, lower: i64, upper: i64) {
    let row = column(rows, name);
    let low = row.lower_i64.expect(name);
    let high = row.upper_i64.expect(name);
    assert!(low <= lower, "{name} lower {low} above {lower}");
    assert!(high >= upper, "{name} upper {high} below {upper}");
}

fn expect_f64(rows: &[&Row], name: &str, lower: f64, upper: f64) {
    let row = column(rows, name);
    let low = row.lower_f64.expect(name);
    let high = row.upper_f64.expect(name);
    assert!(low <= lower, "{name} lower {low}");
    assert!(high >= upper, "{name} upper {high}");
}

fn expect_utf8(rows: &[&Row], name: &str, lower: &str, upper: &str) {
    let row = column(rows, name);
    assert!(row.lower_utf8.as_deref().unwrap() <= lower);
    assert!(row.upper_utf8.as_deref().unwrap() >= upper);
}

fn read_column_rows(path: &Path) -> Vec<Row> {
    let bytes = std::fs::read(path).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.unwrap();
        let file = col::<StringArray>(&batch, "file_path");
        let name = col::<StringArray>(&batch, "column_name");
        let ty = col::<StringArray>(&batch, "iceberg_type");
        let lower_i64 = col::<Int64Array>(&batch, "lower_i64");
        let upper_i64 = col::<Int64Array>(&batch, "upper_i64");
        let lower_f64 = col::<Float64Array>(&batch, "lower_f64");
        let upper_f64 = col::<Float64Array>(&batch, "upper_f64");
        let lower_utf8 = col::<StringArray>(&batch, "lower_utf8");
        let upper_utf8 = col::<StringArray>(&batch, "upper_utf8");
        let lower = col::<BinaryArray>(&batch, "lower_bytes");
        let upper = col::<BinaryArray>(&batch, "upper_bytes");
        for row in 0..batch.num_rows() {
            rows.push(Row {
                file: file.value(row).to_string(),
                name: name.value(row).to_string(),
                iceberg_type: ty.value(row).to_string(),
                lower_i64: (!lower_i64.is_null(row)).then(|| lower_i64.value(row)),
                upper_i64: (!upper_i64.is_null(row)).then(|| upper_i64.value(row)),
                lower_f64: (!lower_f64.is_null(row)).then(|| lower_f64.value(row)),
                upper_f64: (!upper_f64.is_null(row)).then(|| upper_f64.value(row)),
                lower_utf8: (!lower_utf8.is_null(row)).then(|| lower_utf8.value(row).to_string()),
                upper_utf8: (!upper_utf8.is_null(row)).then(|| upper_utf8.value(row).to_string()),
                lower: (!lower.is_null(row)).then(|| lower.value(row).to_vec()),
                upper: (!upper.is_null(row)).then(|| upper.value(row).to_vec()),
            });
        }
    }
    rows
}

fn col<'a, T: arrow_array::Array + 'static>(
    batch: &'a arrow_array::RecordBatch,
    name: &str,
) -> &'a T {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<T>()
        .unwrap()
}
