use std::collections::BTreeMap;

use serde::Serialize;

/// One live Vortex data file tracked by the catalog.
#[derive(Clone, Debug)]
pub struct FileRec {
    pub file_path: String,
    pub file_size_in_bytes: i64,
    pub record_count: i64,
    pub fingerprint: String,
    pub partition: BTreeMap<String, String>,
    pub added_snapshot_id: i64,
    pub sequence_number: i64,
}

/// Column-level metrics for one field of one data file.
///
/// Bounds use Iceberg's single-value binary encoding. The typed companions
/// (`lower_i64`, `lower_f64`, `lower_utf8`, and their upper twins) are a
/// convenience for SQL engines that read the shared catalog file directly.
#[derive(Clone, Debug)]
pub struct ColumnRec {
    pub file_path: String,
    pub column_id: i32,
    pub column_name: String,
    pub iceberg_type: String,
    pub value_count: Option<i64>,
    pub null_count: Option<i64>,
    pub nan_count: Option<i64>,
    pub lower_bytes: Option<Vec<u8>>,
    pub upper_bytes: Option<Vec<u8>>,
    pub lower_i64: Option<i64>,
    pub upper_i64: Option<i64>,
    pub lower_f64: Option<f64>,
    pub upper_f64: Option<f64>,
    pub lower_utf8: Option<String>,
    pub upper_utf8: Option<String>,
    pub compressed_size: Option<i64>,
    /// False when a bound was widened (inexact Vortex stat, or a truncated string).
    pub bounds_exact: bool,
    pub is_sorted: Option<bool>,
}

/// What one scan did. `committed` is false when the listing matched the catalog.
#[derive(Clone, Debug, Serialize)]
pub struct ScanReport {
    pub committed: bool,
    pub added: usize,
    pub updated: usize,
    pub removed: usize,
    pub unchanged: usize,
    pub skipped: Vec<String>,
    pub data_files: usize,
    pub version: i32,
    pub snapshot_id: Option<i64>,
    pub sequence_number: Option<i64>,
    pub metadata_uri: Option<String>,
    pub catalog_parquet_uri: Option<String>,
    pub catalog_vortex_uri: Option<String>,
    pub files_parquet_uri: Option<String>,
    pub current_uri: Option<String>,
}

/// Options for one scan of a source prefix into a table prefix.
#[derive(Clone, Debug)]
pub struct ScanOptions {
    /// Object-store URL whose keys are scanned for `*.vortex` data files.
    pub source: String,
    /// Object-store URL of the Iceberg table root. Defaults to `source` when empty.
    pub table: String,
    /// Read column data to fill min/max/null/NaN when the Vortex footer has no stat.
    pub compute_missing_stats: bool,
    /// Drop catalog entries whose objects are gone from the source listing.
    pub prune_missing: bool,
}

impl ScanOptions {
    pub fn new(source: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            table: String::new(),
            compute_missing_stats: false,
            prune_missing: false,
        }
    }

    pub fn table(mut self, table: impl Into<String>) -> Self {
        self.table = table.into();
        self
    }

    pub fn compute_missing_stats(mut self, enabled: bool) -> Self {
        self.compute_missing_stats = enabled;
        self
    }

    pub fn prune_missing(mut self, enabled: bool) -> Self {
        self.prune_missing = enabled;
        self
    }

    pub(crate) fn table_url(&self) -> &str {
        if self.table.is_empty() {
            &self.source
        } else {
            &self.table
        }
    }
}
