# vxcat

vxcat is a background indexer for [Vortex](https://docs.vortex.dev) files that already live in an object store. It writes an [Apache Iceberg](https://iceberg.apache.org/spec/) v2 table and a denormalized column catalog into the same bucket. Query engines read those objects directly. Nothing in vxcat sits on the query path.

```mermaid
flowchart LR
  writers["Anything that writes .vortex"] --> bucket["Object store"]
  bucket --> vxcat["vxcat scan / watch"]
  vxcat --> meta["Iceberg metadata, manifest, column catalog"]
  meta --> bucket
  duck["DuckDB"] --> bucket
  fusion["DataFusion"] --> bucket
  iceberg["Iceberg readers"] --> bucket
```

`vxcat scan` commits once and exits. `vxcat watch` repeats (default every 30 seconds) until interrupted. The library entry point is `vxcat::scan(ScanOptions) -> Result<ScanReport>`.

## Bucket layout

Data and metadata can share a prefix, or `--table` can point the Iceberg root somewhere else. Keys under `metadata/` and `catalog/` are never treated as data, so the column catalog's own `.vortex` copy is not indexed as a data file.

```text
s3://bucket/events/
  region=us/a.vortex                 data, any Vortex writer
  region=eu/b.vortex
  metadata/version-hint.text         integer + newline; Iceberg source of truth
  metadata/v1.metadata.json          Iceberg table metadata
  metadata/<snapshot>-m0.avro        one data manifest, rewritten each commit
  metadata/snap-<snapshot>-<seq>.avro
  catalog/current.json               convenience pointer, written last
  catalog/columns-<snapshot>.parquet one row per live file per column
  catalog/columns-<snapshot>.vortex  the same rows
  catalog/files-<snapshot>.parquet   scanner resume index
```

```mermaid
flowchart TD
  hint["metadata/version-hint.text"] --> json["metadata/vN.metadata.json"]
  json --> list["metadata/snap-id-seq.avro"]
  list --> man["metadata/snapshot-m0.avro"]
  man --> data["region=us/a.vortex and the other data files"]
  current["catalog/current.json"] --> json
  current --> cols["catalog/columns-snapshot.parquet"]
  current --> vx["catalog/columns-snapshot.vortex"]
```

A reader that speaks Iceberg starts at `metadata/version-hint.text` (Hadoop catalog style) and then opens `metadata/vN.metadata.json`, the manifest list, and the data manifest. A reader that only speaks Parquet or Vortex starts at `catalog/current.json` and opens `catalog_parquet_uri` or `catalog_vortex_uri`. If `current.json` lags the version hint, the next load trusts the hint.

`current.json` carries `vxcat: 1`, the table uuid, metadata version, snapshot id, sequence number, `file_format: VORTEX`, the data-file count, and both relative and absolute URIs for the metadata and catalog objects.

## What one scan does

```mermaid
flowchart TD
  list["List the source prefix"] --> name{"Name ends in .vortex and is outside metadata/ and catalog/?"}
  name -->|no| skipName["Leave it alone"]
  name -->|yes| fp{"Fingerprint etag:size:mtime matches the resume index?"}
  fp -->|yes| keep["Keep the old snapshot id and sequence. Do not reopen the file."]
  fp -->|no| open["Ranged read of the Vortex footer"]
  open --> bad{"Open failed, or the dtype conflicts with the table?"}
  bad -->|yes| skipped["Report the file in skipped. Do not publish its rows."]
  bad -->|no| fresh["Plan an ADDED entry. A same-path replacement drops the old entry."]
  keep --> live["Live file set"]
  fresh --> live
  gone{"Object missing, and --prune-missing is set?"}
  gone -->|yes| deleted["DELETED entry. It is not also live."]
  gone -->|no| retain["Keep the old entry. A partial listing cannot drop files."]
  live --> commit{"Any add, replace, or delete?"}
  commit -->|no| pointer["Repair current.json if needed. committed: false"]
  commit -->|yes| write["Write the new snapshot"]
```

The fingerprint is `{etag}:{size}:{modified_ms}`. An empty etag still changes when size or mtime changes. Unchanged files stay `EXISTING` (manifest status 0) under their original snapshot id and sequence. New and replaced files become `ADDED` (status 1) on the new snapshot. Deletes are status 2 and exist only with `--prune-missing`. One manifest is rewritten per commit and contains every live file. A replaced path appears once, as the new file.

Inspection is a footer read sized from the listed object, so the payload is not scanned by default. File statistics are copied as published by Vortex:

- min and max are kept even when inexact, because Vortex defines those as true bounds
- null count and NaN count are kept only when exact, because an overstated null count would let `IS NOT NULL` skip a file that still has values
- NaN bounds are omitted
- compressed size and exact `is_sorted` are copied when present
- `split_offsets` stays null
- string and binary bounds are truncated to 16 bytes: the lower bound keeps the prefix, the upper bound increments that prefix, and an all-`0xFF` upper prefix is omitted
- truncation or an inexact Vortex stat sets `bounds_exact` false

`--compute-missing-stats` projects each top-level column whose footer is missing min, max, or null count and computes an exact stat. Paths that contain `.` are left alone, so nested fields and list elements are not filled this way.

A non-struct root becomes one column named `value`.

### Hive partitions

A directory segment `key=value` is an identity partition. The key must be ASCII letters, digits, or `_`. The value is percent-decoded. `region=a%2Fb/part.vortex` yields `region = a/b`. The value is not stored inside the Vortex file. A key that is not already a column becomes an optional string. Only identity transforms are written. Partition field ids start at 1000.

A filter such as `region = 'us'` is path pruning against `partition_json` or the Iceberg partition tuple. It is not a Vortex predicate pushdown.

### Schema evolution

Field ids start at 1 and stay stable. A later file may add a column, or widen a field from required to optional. A type change skips that file with `Error::Schema` and leaves the table unchanged. A schema or partition-spec change appends a new id. The table sort order is 0 (unsorted).

vxcat refuses to adopt a table whose metadata lacks `vxcat.writer=vxcat`.

### Commit

```mermaid
sequenceDiagram
  participant scan as vxcat
  participant bucket as bucket
  scan->>bucket: manifest, manifest list, columns parquet, columns vortex, files parquet
  scan->>bucket: metadata/vN.metadata.json via create-if-absent
  scan->>bucket: version-hint.text compare-and-swap on etag
  scan->>bucket: catalog/current.json
```

Immutable files are written first. `metadata/vN.metadata.json` uses create-if-absent and bumps `N` when the name exists, up to 8 times. `version-hint.text` is then swapped with `PutMode::Update` on the previous etag, or created if it is absent. A store that returns `NotImplemented` for conditional update, including `file://`, gets an unconditional put, so concurrent writers are not detected there. `current.json` is last; a failure there is ignored and repaired on the next no-op scan. A crash before the hint moves leaves orphan immutable files and the previous commit intact.

The snapshot id is `updated_ms * 1024 + 10 random bits`, at least 1. An id that is already in the snapshot log is not reused. The operation is `append` when nothing was replaced or deleted, and `overwrite` otherwise. Snapshot history is capped at 100. A conflict reloads and retries the whole prepare up to 4 times.

Table properties on each commit:

| Property | Value |
|---|---|
| `vxcat.writer` | `vxcat` |
| `vxcat.files-parquet` | relative path of the resume index |
| `vxcat.columns-parquet` | relative path of the column catalog |
| `vxcat.columns-vortex` | relative path of the Vortex copy |
| `write.format.default` | `vortex` |
| `write.metadata.metrics.default` | `truncate(16)` |

The manifest `file_format` is the string `VORTEX`. Data files stay Vortex. vxcat does not relabel them as Parquet.

Each scan prints a `ScanReport` as JSON. `committed: false` means the listing matched the catalog and no snapshot was written. `skipped` lists files that failed to open or whose types conflict.

## Column catalog

`catalog/columns-<snapshot>.parquet` (Snappy) and the sibling `.vortex` contain the same rows: one row per live file per column. The file-level fields are repeated on every row so a single scan can prune without joining back to a file list. `catalog/files-<snapshot>.parquet` is the resume index (path, size, row count, fingerprint, partition JSON, snapshot id, sequence) and is not the query catalog.

| Column | Meaning |
|---|---|
| `file_path` | absolute URI of the Vortex object |
| `file_size_in_bytes`, `record_count`, `sequence_number` | file facts |
| `partition_json` | hive pairs, for example `{"region":"us"}` |
| `column_id`, `column_name`, `iceberg_type` | stable id, dotted path, Iceberg signature |
| `value_count` | row count for a once-per-row column; empty for a list element |
| `null_count`, `nan_count` | present only when the stat is exact |
| `lower_bytes`, `upper_bytes` | Iceberg single-value encoding |
| `lower_i64`, `upper_i64`, `lower_f64`, `upper_f64`, `lower_utf8`, `upper_utf8` | the same bound for SQL engines |
| `compressed_size` | from the footer, when recorded |
| `bounds_exact` | false when a bound was widened |
| `is_sorted` | exact footer flag, when present |

Nested paths such as `address.city` are included. A hive-only column such as `region` has no row of its own; the value is in `partition_json`. Bounds are whole-file bounds. Zone maps stay inside the Vortex file.

A skipped file (read error or type conflict) contributes no rows.

## Vortex types

vxcat does not decode encodings. The default Vortex session opens the file and reads the dtype plus file statistics. The default, compact BtrBlocks, flat, and chunked writers were cataloged end to end. Individual BtrBlocks schemes are covered only as far as that session can reopen the file the writer produced.

| Vortex | Iceberg column | Bounds |
|---|---|---|
| `bool` | `boolean` | `lower_i64` / `upper_i64` of 0 or 1, plus the Iceberg byte |
| `i8`, `i16`, `i32`, `u8`, `u16` | `int` | little-endian `i32` bytes and `*_i64` |
| `i64`, `u32` | `long` | little-endian `i64` bytes and `*_i64` |
| `u64` | `decimal(20,0)` | minimal signed big-endian unscaled bytes |
| `f16`, `f32` | `float` | `f32` bytes and `*_f64` |
| `f64` | `double` | `f64` bytes and `*_f64` |
| `decimal(p,s)` with `p <= 38` | `decimal(p,s)` | minimal signed big-endian unscaled bytes |
| `utf8` | `string` | `*_utf8`, truncated at 16 bytes |
| `binary` | `binary` | truncated at 16 bytes |
| date extension | `date` | days since 1970-01-01, plus an ISO `*_utf8` |
| time extension | `time` | microseconds, widened from coarser units |
| timestamp extension | `timestamp` or `timestamptz` when a zone is set | microseconds, plus an ISO `*_utf8` |
| list, fixed-size list | `list<...>`, plus a `.element` column | the list column has no bound; the element column has a bound only when the footer stored one |
| struct | `struct<...>`, plus dotted child paths | a child bound exists when the footer stored nested stats |
| unknown extension | the storage type | follows the storage type |

Date storage is commonly `i32` days. Millisecond dates convert to days, flooring the lower bound and ceiling the upper. Time and timestamp values in seconds or milliseconds scale up; nanoseconds convert to microseconds with the same floor/ceil rule. A date unit other than days or milliseconds, and a time unit of days, leaves that bound empty.

Decimal precision above 38 fails that file. `null`, `variant`, `union`, and `map` have no Iceberg v2 type: those columns are omitted and the rest of the file is still cataloged.

`--compute-missing-stats` and a writer that did not call `include_nested_statistics()` leave dotted paths without bounds. Vortex file statistics treat a list as an opaque leaf, so a list element is typed and usually has no min or max even when nested stats were requested.

## What a querier can do

```mermaid
flowchart TD
  pred["SQL predicate"] --> cat["Read columns parquet or the manifest"]
  cat --> files["File list that can match"]
  files --> vx["Open those Vortex objects"]
  vx --> footer["Footer min/max can drop a file"]
  footer --> zone["Zone maps drop row groups"]
  zone --> engine["Projection is pushed. Joins and aggregates stay in the engine."]
```

The catalog prunes whole files. Vortex pushdown (footer bounds, zone maps, projection) happens only after a Vortex reader receives the predicate: DuckDB `read_vortex` with `WHERE`, or a DataFusion `VortexSource` / listing. vxcat's bounds are a copy of the footer bounds. Those scans do not consult the catalog on their own. `read_vortex(glob)` and `CREATE EXTERNAL TABLE ... STORED AS vortex` list the prefix and use each footer. Point that location at the data prefix. A location that is the table root also lists `catalog/columns-*.vortex`.

| Engine | What works against this bucket |
|---|---|
| DuckDB | `read_parquet` of `catalog_parquet_uri` prunes files. `read_vortex` of a surviving `s3://` URI reads the rows. `iceberg_scan` of `iceberg_metadata_uri` loads the table and then stops: DuckDB 2.0.1 reports `File format 'VORTEX' not supported, only supports 'parquet' currently`. The same function pointed at the table root misses the metadata file, because it keeps the trailing newline from `version-hint.text` in the version number. |
| DataFusion | `register_parquet` on `catalog_parquet_uri`, filter the typed bounds, then a `VortexFormat` listing of the surviving objects. `vortex-datafusion` pushes filters into the Vortex scan of those objects. A listing of the whole prefix does not consult this catalog. |
| Spark, Trino, pyiceberg, iceberg-rust | A Hadoop catalog rooted at the table URL can read `version-hint.text` and plan from the manifest. The Java `FileFormat` enum rejects `VORTEX` while reading the manifest, so the payload scan does not start. The Parquet column catalog is an ordinary Parquet file. |

```sql
-- DuckDB. httpfs settings point at the bucket; the URI comes from current.json.
SELECT file_path
FROM read_parquet('s3://bucket/events/catalog/columns-<snapshot>.parquet')
WHERE column_name = 'id' AND upper_i64 < 50;

SELECT sum(id) FROM read_vortex('s3://bucket/events/region=us/low.vortex');
```

`tests/s3_e2e.rs` runs this against SeaweedFS (`weed mini`, path-style HTTP) with DuckDB 2.0.1 and DataFusion 55. The test is ignored by default. `weed` and `duckdb` need to be on `PATH`, or set `VXCAT_WEED` and `VXCAT_DUCKDB`:

```bash
cargo test --test s3_e2e -- --ignored --test-threads=1
```

`tests/types.rs` is the logical-type and layout check.

## Limitations

- There is no query-path service, and no engine plugin that turns a SQL `WHERE` into a catalog lookup. The caller reads the column catalog, then opens the surviving Vortex files.
- Stock Iceberg scans do not read `file_format = VORTEX`. Spark and Trino reject it in the manifest. DuckDB rejects it after loading metadata.
- Zone maps, row-group stats, and dictionary encodings stay inside the Vortex file. The catalog has whole-file bounds only.
- List-element bounds are absent unless the footer stored them, which the current Vortex file statistics do not. Nested field bounds require `include_nested_statistics()` on the writer. `--compute-missing-stats` does not walk dotted paths.
- `null`, `variant`, `union`, and `map` are omitted. Decimal precision above 38 fails the file.
- Hive values live in the path, not in the Vortex payload. A Vortex scan of the file does not see `region`.
- Only identity partitions are written. The sort order is unsorted. `split_offsets` is null.
- Deletes require `--prune-missing`. Without it, a missing object stays in the catalog so a partial listing cannot drop files.
- Commits assume one writer. `file://` cannot compare-and-swap the version hint. A conditional-update failure falls back to an unconditional put.
- Snapshot history keeps the latest 100 entries. Older metadata JSON is unreferenced, and the immutable manifest and catalog objects from those commits are left in the bucket.
- Orphan files from a crash before the version hint moves are left in place.
- Physical layout is visible only through the default Vortex session. A file that session cannot open is skipped.

## Scan

```bash
# one pass
vxcat scan --source s3://bucket/events

# another prefix for the table, if data and metadata should not share a root
vxcat scan --source s3://bucket/events --table s3://bucket/catalogs/events

# keep running; default interval is 30 seconds
vxcat watch --source s3://bucket/events --interval-secs 30
```

`--compute-missing-stats` reads a top-level column only when its footer has no min, max, or null count. `--prune-missing` drops files that disappeared from the listing.

Credentials come from the environment, never from arguments: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, `AWS_ENDPOINT`, `AWS_ALLOW_HTTP`, plus the usual Google and Azure variables read by the object-store crates. S3 requests are path-style unless `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true`. URL schemes are `file`, `s3`/`s3a`, `gs`, and `az`/`azure`.

```rust
let report = vxcat::scan(
    vxcat::ScanOptions::new("s3://bucket/events").compute_missing_stats(false),
)
.await?;
```
