//! Shared columnar catalog.
//!
//! `columns-*.parquet` is the portable file: DuckDB, DataFusion, and anything
//! else that reads Parquet can prune Vortex objects from it without an Iceberg
//! library. `columns-*.vortex` is the same rows in Vortex for engines that
//! already speak that format. `files-*.parquet` is the scanner's resume index.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::BinaryArray;
use arrow_array::BooleanArray;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBufferMut;
use vortex::file::WriteOptionsSessionExt;
use vortex::session::VortexSession;

use crate::error::Error;
use crate::error::Result;
use crate::model::ColumnRec;
use crate::model::FileRec;

pub fn write_files_parquet(files: &[FileRec]) -> Result<Vec<u8>> {
    let batch = files_batch(files)?;
    write_parquet(&batch)
}

pub async fn write_columns(
    session: &VortexSession,
    files: &[FileRec],
    columns: &[ColumnRec],
) -> Result<(Vec<u8>, Vec<u8>)> {
    let batch = columns_batch(files, columns)?;
    let parquet = write_parquet(&batch)?;
    let vortex = write_vortex(session, &batch).await?;
    Ok((parquet, vortex))
}

pub fn read_files_parquet(bytes: &[u8]) -> Result<Vec<FileRec>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let path = utf8(&batch, "file_path")?;
        let size = i64s(&batch, "file_size_in_bytes")?;
        let rows = i64s(&batch, "record_count")?;
        let fingerprint = utf8(&batch, "fingerprint")?;
        let partition = utf8(&batch, "partition_json")?;
        let snapshot = i64s(&batch, "added_snapshot_id")?;
        let sequence = i64s(&batch, "sequence_number")?;
        for row in 0..batch.num_rows() {
            out.push(FileRec {
                file_path: path.value(row).to_string(),
                file_size_in_bytes: size.value(row),
                record_count: rows.value(row),
                fingerprint: fingerprint.value(row).to_string(),
                partition: serde_json::from_str(partition.value(row))?,
                added_snapshot_id: snapshot.value(row),
                sequence_number: sequence.value(row),
            });
        }
    }
    Ok(out)
}

pub fn read_columns_parquet(bytes: &[u8]) -> Result<Vec<ColumnRec>> {
    let mut out = Vec::new();
    for batch in read_batches(bytes)? {
        let path = utf8(&batch, "file_path")?;
        let id = i32s(&batch, "column_id")?;
        let name = utf8(&batch, "column_name")?;
        let ty = utf8(&batch, "iceberg_type")?;
        let value_count = opt_i64(&batch, "value_count")?;
        let null_count = opt_i64(&batch, "null_count")?;
        let nan_count = opt_i64(&batch, "nan_count")?;
        let lower = opt_bytes(&batch, "lower_bytes")?;
        let upper = opt_bytes(&batch, "upper_bytes")?;
        let lower_i64 = opt_i64(&batch, "lower_i64")?;
        let upper_i64 = opt_i64(&batch, "upper_i64")?;
        let lower_f64 = opt_f64(&batch, "lower_f64")?;
        let upper_f64 = opt_f64(&batch, "upper_f64")?;
        let lower_utf8 = opt_utf8(&batch, "lower_utf8")?;
        let upper_utf8 = opt_utf8(&batch, "upper_utf8")?;
        let compressed = opt_i64(&batch, "compressed_size")?;
        let exact = bools(&batch, "bounds_exact")?;
        let sorted = opt_bool(&batch, "is_sorted")?;
        for row in 0..batch.num_rows() {
            out.push(ColumnRec {
                file_path: path.value(row).to_string(),
                column_id: id.value(row),
                column_name: name.value(row).to_string(),
                iceberg_type: ty.value(row).to_string(),
                value_count: opt(value_count, row),
                null_count: opt(null_count, row),
                nan_count: opt(nan_count, row),
                lower_bytes: opt_vec(lower, row),
                upper_bytes: opt_vec(upper, row),
                lower_i64: opt(lower_i64, row),
                upper_i64: opt(upper_i64, row),
                lower_f64: opt(lower_f64, row),
                upper_f64: opt(upper_f64, row),
                lower_utf8: opt_string(lower_utf8, row),
                upper_utf8: opt_string(upper_utf8, row),
                compressed_size: opt(compressed, row),
                bounds_exact: exact.value(row),
                is_sorted: opt(sorted, row),
            });
        }
    }
    Ok(out)
}

fn files_batch(files: &[FileRec]) -> Result<RecordBatch> {
    let schema = files_schema();
    let partition: Vec<String> = files
        .iter()
        .map(|file| serde_json::to_string(&file.partition))
        .collect::<std::result::Result<_, _>>()?;
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.file_path.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.file_size_in_bytes)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.record_count)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                files
                    .iter()
                    .map(|file| file.fingerprint.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(partition)),
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.added_snapshot_id)
                    .collect::<Vec<_>>(),
            )),
            Arc::new(Int64Array::from(
                files
                    .iter()
                    .map(|file| file.sequence_number)
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .map_err(Into::into)
}

fn columns_batch(files: &[FileRec], columns: &[ColumnRec]) -> Result<RecordBatch> {
    let by_path: BTreeMap<&str, &FileRec> = files
        .iter()
        .map(|file| (file.file_path.as_str(), file))
        .collect();
    let schema = columns_schema();
    let mut file_path = Vec::new();
    let mut file_size = Vec::new();
    let mut record_count = Vec::new();
    let mut partition = Vec::new();
    let mut sequence = Vec::new();
    let mut column_id = Vec::new();
    let mut column_name = Vec::new();
    let mut iceberg_type = Vec::new();
    let mut value_count = Vec::new();
    let mut null_count = Vec::new();
    let mut nan_count = Vec::new();
    let mut lower_bytes = Vec::new();
    let mut upper_bytes = Vec::new();
    let mut lower_i64 = Vec::new();
    let mut upper_i64 = Vec::new();
    let mut lower_f64 = Vec::new();
    let mut upper_f64 = Vec::new();
    let mut lower_utf8 = Vec::new();
    let mut upper_utf8 = Vec::new();
    let mut compressed = Vec::new();
    let mut bounds_exact = Vec::new();
    let mut is_sorted = Vec::new();

    for column in columns {
        let Some(file) = by_path.get(column.file_path.as_str()) else {
            continue;
        };
        file_path.push(column.file_path.as_str());
        file_size.push(file.file_size_in_bytes);
        record_count.push(file.record_count);
        partition.push(serde_json::to_string(&file.partition)?);
        sequence.push(file.sequence_number);
        column_id.push(column.column_id);
        column_name.push(column.column_name.as_str());
        iceberg_type.push(column.iceberg_type.as_str());
        value_count.push(column.value_count);
        null_count.push(column.null_count);
        nan_count.push(column.nan_count);
        lower_bytes.push(column.lower_bytes.as_deref());
        upper_bytes.push(column.upper_bytes.as_deref());
        lower_i64.push(column.lower_i64);
        upper_i64.push(column.upper_i64);
        lower_f64.push(column.lower_f64);
        upper_f64.push(column.upper_f64);
        lower_utf8.push(column.lower_utf8.as_deref());
        upper_utf8.push(column.upper_utf8.as_deref());
        compressed.push(column.compressed_size);
        bounds_exact.push(column.bounds_exact);
        is_sorted.push(column.is_sorted);
    }

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(file_path)),
            Arc::new(Int64Array::from(file_size)),
            Arc::new(Int64Array::from(record_count)),
            Arc::new(StringArray::from(partition)),
            Arc::new(Int64Array::from(sequence)),
            Arc::new(Int32Array::from(column_id)),
            Arc::new(StringArray::from(column_name)),
            Arc::new(StringArray::from(iceberg_type)),
            Arc::new(Int64Array::from(value_count)),
            Arc::new(Int64Array::from(null_count)),
            Arc::new(Int64Array::from(nan_count)),
            Arc::new(BinaryArray::from(lower_bytes)),
            Arc::new(BinaryArray::from(upper_bytes)),
            Arc::new(Int64Array::from(lower_i64)),
            Arc::new(Int64Array::from(upper_i64)),
            Arc::new(Float64Array::from(lower_f64)),
            Arc::new(Float64Array::from(upper_f64)),
            Arc::new(StringArray::from(lower_utf8)),
            Arc::new(StringArray::from(upper_utf8)),
            Arc::new(Int64Array::from(compressed)),
            Arc::new(BooleanArray::from(bounds_exact)),
            Arc::new(BooleanArray::from(is_sorted)),
        ],
    )
    .map_err(Into::into)
}

fn files_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("record_count", DataType::Int64, false),
        Field::new("fingerprint", DataType::Utf8, false),
        Field::new("partition_json", DataType::Utf8, false),
        Field::new("added_snapshot_id", DataType::Int64, false),
        Field::new("sequence_number", DataType::Int64, false),
    ]))
}

fn columns_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("record_count", DataType::Int64, false),
        Field::new("partition_json", DataType::Utf8, false),
        Field::new("sequence_number", DataType::Int64, false),
        Field::new("column_id", DataType::Int32, false),
        Field::new("column_name", DataType::Utf8, false),
        Field::new("iceberg_type", DataType::Utf8, false),
        Field::new("value_count", DataType::Int64, true),
        Field::new("null_count", DataType::Int64, true),
        Field::new("nan_count", DataType::Int64, true),
        Field::new("lower_bytes", DataType::Binary, true),
        Field::new("upper_bytes", DataType::Binary, true),
        Field::new("lower_i64", DataType::Int64, true),
        Field::new("upper_i64", DataType::Int64, true),
        Field::new("lower_f64", DataType::Float64, true),
        Field::new("upper_f64", DataType::Float64, true),
        Field::new("lower_utf8", DataType::Utf8, true),
        Field::new("upper_utf8", DataType::Utf8, true),
        Field::new("compressed_size", DataType::Int64, true),
        Field::new("bounds_exact", DataType::Boolean, false),
        Field::new("is_sorted", DataType::Boolean, true),
    ]))
}

fn write_parquet(batch: &RecordBatch) -> Result<Vec<u8>> {
    let props = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))?;
    writer.write(batch)?;
    writer.close()?;
    Ok(buf)
}

async fn write_vortex(session: &VortexSession, batch: &RecordBatch) -> Result<Vec<u8>> {
    let array = session
        .arrow()
        .from_arrow_record_batch(batch.clone(), batch.schema().as_ref())?;
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .write(&mut bytes, array.to_array_stream())
        .await?;
    let frozen = bytes.freeze();
    Ok(frozen.as_ref().to_vec())
}

fn read_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::copy_from_slice(bytes))?.build()?;
    reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(Into::into)
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    let index = batch
        .schema()
        .index_of(name)
        .map_err(|err| Error::msg(err.to_string()))?;
    batch
        .column(index)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| Error::msg(format!("column {name} has an unexpected type")))
}

fn utf8<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    column(batch, name)
}

fn i64s<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    column(batch, name)
}

fn i32s<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int32Array> {
    column(batch, name)
}

fn bools<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BooleanArray> {
    column(batch, name)
}

fn opt_i64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    column(batch, name)
}

fn opt_f64<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Float64Array> {
    column(batch, name)
}

fn opt_utf8<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    column(batch, name)
}

fn opt_bytes<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BinaryArray> {
    column(batch, name)
}

fn opt_bool<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BooleanArray> {
    column(batch, name)
}

fn opt<T>(array: &impl OptValue<T>, row: usize) -> Option<T> {
    array.at(row)
}

trait OptValue<T> {
    fn at(&self, row: usize) -> Option<T>;
}

impl OptValue<i64> for Int64Array {
    fn at(&self, row: usize) -> Option<i64> {
        (!self.is_null(row)).then(|| self.value(row))
    }
}

impl OptValue<f64> for Float64Array {
    fn at(&self, row: usize) -> Option<f64> {
        (!self.is_null(row)).then(|| self.value(row))
    }
}

impl OptValue<bool> for BooleanArray {
    fn at(&self, row: usize) -> Option<bool> {
        (!self.is_null(row)).then(|| self.value(row))
    }
}

fn opt_string(array: &StringArray, row: usize) -> Option<String> {
    (!array.is_null(row)).then(|| array.value(row).to_string())
}

fn opt_vec(array: &BinaryArray, row: usize) -> Option<Vec<u8>> {
    (!array.is_null(row)).then(|| array.value(row).to_vec())
}
