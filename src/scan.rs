//! One catalog commit: list new Vortex objects, merge their schemas, and
//! publish an Iceberg snapshot plus the shared Parquet and Vortex catalogs.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use serde_json::Value;
use serde_json::json;
use vortex::VortexSessionDefault;
use vortex::session::VortexSession;

use crate::catalog_file;
use crate::error::Error;
use crate::error::Result;
use crate::iceberg::bounds::encode_bound;
use crate::iceberg::manifest::write_manifests;
use crate::iceberg::metadata::TableState;
use crate::iceberg::metadata::WRITER;
use crate::iceberg::metadata::current_document;
use crate::iceberg::metadata::load_table;
use crate::iceberg::metadata::metadata_document;
use crate::iceberg::metadata::push_capped;
use crate::iceberg::schema::PartitionSpec;
use crate::iceberg::schema::SchemaModel;
use crate::iceberg::schema::data_paths;
use crate::iceberg::schema::index_columns;
use crate::iceberg::schema::merge_dtype;
use crate::iceberg::schema::merge_partitions;
use crate::inspect::InspectedFile;
use crate::inspect::inspect_object;
use crate::location::StoreRoot;
use crate::location::fingerprint;
use crate::location::is_vortex_data;
use crate::model::ColumnRec;
use crate::model::FileRec;
use crate::model::ScanOptions;
use crate::model::ScanReport;

struct FreshFile {
    inspected: InspectedFile,
    replaces: Option<FileRec>,
}

struct Prepared {
    state: TableState,
    schema: SchemaModel,
    schemas: Vec<Value>,
    spec: PartitionSpec,
    specs: Vec<Value>,
    ids: crate::iceberg::schema::IdAlloc,
    files: Vec<FileRec>,
    columns: Vec<ColumnRec>,
    fresh: Vec<FreshFile>,
    deleted: Vec<FileRec>,
    added: usize,
    updated: usize,
    removed: usize,
    unchanged: usize,
    skipped: Vec<String>,
}

pub async fn scan(options: ScanOptions) -> Result<ScanReport> {
    let source = StoreRoot::parse(&options.source)?;
    let table = StoreRoot::parse(options.table_url())?;
    let session = VortexSession::default();
    for _ in 0..4 {
        let state = load_table(&table).await?;
        let prepared = prepare(&source, &state, &session, &options).await?;
        if prepared.fresh.is_empty() && prepared.deleted.is_empty() {
            match repair_pointer(&table, &prepared).await {
                Ok(()) => return Ok(report_from(&table, &prepared, false, None)),
                Err(Error::Conflict) => continue,
                Err(err) => return Err(err),
            }
        }
        match commit(&table, &session, prepared).await {
            Ok(report) => return Ok(report),
            Err(Error::Conflict) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(Error::Conflict)
}

async fn prepare(
    source: &StoreRoot,
    state: &TableState,
    session: &VortexSession,
    options: &ScanOptions,
) -> Result<Prepared> {
    let mut skipped = Vec::new();
    let mut fresh = Vec::new();
    let mut unchanged = 0usize;
    let indexed: HashMap<&str, &FileRec> = state
        .files
        .iter()
        .map(|file| (file.file_path.as_str(), file))
        .collect();
    let mut seen = HashSet::new();

    for object in source.list().await? {
        if !is_vortex_data(&object.rel) {
            continue;
        }
        let uri = source.uri(&object.rel);
        seen.insert(uri.clone());
        let fp = fingerprint(&object.meta);
        if indexed
            .get(uri.as_str())
            .is_some_and(|file| file.fingerprint == fp)
        {
            unchanged += 1;
            continue;
        }
        match inspect_object(session, source, &object, options.compute_missing_stats).await {
            Ok(inspected) => fresh.push(FreshFile {
                replaces: indexed.get(uri.as_str()).map(|file| (*file).clone()),
                inspected,
            }),
            Err(err) => skipped.push(format!("{}: {err}", object.rel)),
        }
    }

    let mut schema = state.schema.clone();
    let mut ids = state.ids.clone();
    let mut accepted = Vec::new();
    for file in fresh {
        let mut trial = schema.clone();
        let mut trial_ids = ids.clone();
        match merge_dtype(
            &mut trial,
            &file.inspected.dtype,
            &mut trial_ids,
            &file.inspected.uri,
        ) {
            Ok(()) => {
                schema = trial;
                ids = trial_ids;
                accepted.push(file);
            }
            Err(Error::Schema { path, detail }) => skipped.push(format!("{path}: {detail}")),
            Err(err) => skipped.push(format!("{}: {err}", file.inspected.uri)),
        }
    }

    let mut hive = BTreeMap::new();
    for file in &state.files {
        if seen.contains(&file.file_path) {
            for key in file.partition.keys() {
                hive.insert(key.clone(), String::new());
            }
        }
    }
    for file in &accepted {
        for key in file.inspected.hive.keys() {
            hive.insert(key.clone(), String::new());
        }
    }
    let spec = merge_partitions(&mut schema, &state.spec, &hive, &mut ids);
    let (schemas, schema) = evolve_schema(&state.schemas, schema);
    let (specs, spec) = evolve_spec(&state.specs, spec);

    let mut deleted = Vec::new();
    let mut kept = Vec::new();
    for file in &state.files {
        if accepted
            .iter()
            .any(|fresh| fresh.inspected.uri == file.file_path)
        {
            continue;
        }
        if !seen.contains(&file.file_path)
            && options.prune_missing
            && under_source(&file.file_path, &source.url)
        {
            deleted.push(file.clone());
        } else {
            kept.push(file.clone());
        }
    }

    let columns_index = index_columns(&schema);
    let mut columns = Vec::new();
    for column in &state.columns {
        if kept.iter().any(|file| file.file_path == column.file_path) {
            columns.push(column.clone());
        }
    }
    let mut added = 0usize;
    let mut updated = 0usize;
    let mut files = kept;
    for file in &accepted {
        if file.replaces.is_some() {
            updated += 1;
        } else {
            added += 1;
        }
        // Snapshot ids are filled in at commit time.
        files.push(FileRec {
            file_path: file.inspected.uri.clone(),
            file_size_in_bytes: file.inspected.size,
            record_count: file.inspected.rows,
            fingerprint: file.inspected.fingerprint.clone(),
            partition: file.inspected.hive.clone(),
            added_snapshot_id: 0,
            sequence_number: 0,
        });
        for path in data_paths(&file.inspected.dtype) {
            let Some(column) = columns_index.get(&path) else {
                continue;
            };
            columns.push(column_rec(&file.inspected, path, column));
        }
    }

    Ok(Prepared {
        state: state.clone(),
        schema,
        schemas,
        spec,
        specs,
        ids,
        files,
        columns,
        added,
        updated,
        removed: deleted.len(),
        unchanged,
        skipped,
        deleted,
        fresh: accepted,
    })
}

fn column_rec(
    file: &InspectedFile,
    path: String,
    column: &crate::iceberg::schema::CatalogColumn,
) -> ColumnRec {
    let stat = file.stats.get(&path);
    let mut rec = ColumnRec {
        file_path: file.uri.clone(),
        column_id: column.id,
        column_name: column.name.clone(),
        iceberg_type: column.ty.signature(),
        value_count: column.once_per_row.then_some(file.rows),
        null_count: stat.and_then(|stat| stat.null_count),
        nan_count: stat.and_then(|stat| stat.nan_count),
        lower_bytes: None,
        upper_bytes: None,
        lower_i64: None,
        upper_i64: None,
        lower_f64: None,
        upper_f64: None,
        lower_utf8: None,
        upper_utf8: None,
        compressed_size: stat.and_then(|stat| stat.compressed_size),
        bounds_exact: true,
        is_sorted: stat.and_then(|stat| stat.is_sorted),
    };
    if let Some(stat) = stat {
        apply_bound(&mut rec, stat.min.as_ref(), &column.ty, false);
        apply_bound(&mut rec, stat.max.as_ref(), &column.ty, true);
    }
    rec
}

fn apply_bound(
    rec: &mut ColumnRec,
    bound: Option<&crate::inspect::BoundStat>,
    ty: &crate::iceberg::schema::IceType,
    upper: bool,
) {
    let Some(bound) = bound else {
        return;
    };
    let Some(encoded) = encode_bound(&bound.scalar, ty, upper) else {
        return;
    };
    if !bound.exact || encoded.truncated {
        rec.bounds_exact = false;
    }
    if upper {
        rec.upper_bytes = Some(encoded.bytes);
        rec.upper_i64 = encoded.i64;
        rec.upper_f64 = encoded.f64;
        rec.upper_utf8 = encoded.utf8;
    } else {
        rec.lower_bytes = Some(encoded.bytes);
        rec.lower_i64 = encoded.i64;
        rec.lower_f64 = encoded.f64;
        rec.lower_utf8 = encoded.utf8;
    }
}

fn evolve_schema(history: &[Value], mut schema: SchemaModel) -> (Vec<Value>, SchemaModel) {
    let mut schemas = history.to_vec();
    let encoded = schema.to_json();
    let changed = match schemas.iter().find(|existing| {
        existing.get("schema-id").and_then(Value::as_i64) == Some(i64::from(schema.schema_id))
    }) {
        None => true,
        Some(existing) => existing.get("fields") != encoded.get("fields"),
    };
    if changed {
        let next = schemas
            .iter()
            .filter_map(|schema| schema.get("schema-id").and_then(Value::as_i64))
            .max()
            .map(|id| id as i32 + 1)
            .unwrap_or(0);
        schema.schema_id = next;
        schemas.push(schema.to_json());
    }
    (schemas, schema)
}

fn evolve_spec(history: &[Value], mut spec: PartitionSpec) -> (Vec<Value>, PartitionSpec) {
    let mut specs = history.to_vec();
    let current = spec.to_json();
    let same = specs.iter().any(|existing| {
        existing.get("spec-id").and_then(Value::as_i64) == Some(i64::from(spec.spec_id))
            && existing.get("fields") == current.get("fields")
    });
    if !same {
        let next = specs
            .iter()
            .filter_map(|spec| spec.get("spec-id").and_then(Value::as_i64))
            .max()
            .map(|id| id as i32 + 1)
            .unwrap_or(0);
        spec.spec_id = next;
        specs.push(spec.to_json());
    }
    (specs, spec)
}

async fn commit(
    table: &StoreRoot,
    session: &VortexSession,
    mut prepared: Prepared,
) -> Result<ScanReport> {
    let updated_ms = chrono::Utc::now().timestamp_millis();
    let taken = prepared
        .state
        .snapshots
        .iter()
        .filter_map(|snapshot| snapshot.get("snapshot-id").and_then(Value::as_i64))
        .collect::<HashSet<_>>();
    let snapshot_id = snapshot_id(updated_ms, &taken);
    let sequence = prepared.state.last_sequence + 1;
    for file in &mut prepared.files {
        if file.added_snapshot_id == 0 {
            file.added_snapshot_id = snapshot_id;
            file.sequence_number = sequence;
        }
    }

    let manifest_rel = format!("metadata/{snapshot_id}-m0.avro");
    let list_rel = format!("metadata/snap-{snapshot_id}-{sequence}.avro");
    let files_rel = format!("catalog/files-{snapshot_id}.parquet");
    let columns_rel = format!("catalog/columns-{snapshot_id}.parquet");
    let vortex_rel = format!("catalog/columns-{snapshot_id}.vortex");
    let manifests = write_manifests(
        &prepared.schema,
        &prepared.spec,
        &table.uri(&manifest_rel),
        &prepared.files,
        &prepared.columns,
        &prepared.deleted,
        snapshot_id,
        sequence,
    )?;
    table.put(&manifest_rel, manifests.manifest).await?;
    table.put(&list_rel, manifests.manifest_list).await?;
    let files_parquet = catalog_file::write_files_parquet(&prepared.files)?;
    let (columns_parquet, columns_vortex) =
        catalog_file::write_columns(session, &prepared.files, &prepared.columns).await?;
    table.put(&files_rel, files_parquet).await?;
    table.put(&columns_rel, columns_parquet).await?;
    table.put(&vortex_rel, columns_vortex).await?;

    let mut properties = prepared.state.properties.clone();
    properties.insert("vxcat.writer".to_string(), WRITER.to_string());
    properties.insert("vxcat.files-parquet".to_string(), files_rel.clone());
    properties.insert("vxcat.columns-parquet".to_string(), columns_rel.clone());
    properties.insert("vxcat.columns-vortex".to_string(), vortex_rel.clone());
    properties.insert("write.format.default".to_string(), "vortex".to_string());
    properties.insert(
        "write.metadata.metrics.default".to_string(),
        "truncate(16)".to_string(),
    );

    let added_rows: i64 = prepared.fresh.iter().map(|file| file.inspected.rows).sum();
    let total_rows: i64 = prepared.files.iter().map(|file| file.record_count).sum();
    let total_size: i64 = prepared
        .files
        .iter()
        .map(|file| file.file_size_in_bytes)
        .sum();
    let deleted_rows: i64 = prepared
        .deleted
        .iter()
        .map(|file| file.record_count)
        .sum::<i64>()
        + prepared
            .fresh
            .iter()
            .filter_map(|file| file.replaces.as_ref().map(|old| old.record_count))
            .sum::<i64>();
    let operation = if prepared.updated == 0 && prepared.removed == 0 {
        "append"
    } else {
        "overwrite"
    };
    let mut snapshot = json!({
        "snapshot-id": snapshot_id,
        "sequence-number": sequence,
        "timestamp-ms": updated_ms,
        "manifest-list": table.uri(&list_rel),
        "summary": {
            "operation": operation,
            "added-data-files": prepared.fresh.len().to_string(),
            "deleted-data-files": (prepared.removed + prepared.updated).to_string(),
            "total-data-files": prepared.files.len().to_string(),
            "added-records": added_rows.to_string(),
            "deleted-records": deleted_rows.to_string(),
            "total-records": total_rows.to_string(),
            "total-files-size": total_size.to_string(),
            "total-delete-files": "0",
            "total-equality-deletes": "0",
            "total-position-deletes": "0",
        },
        "schema-id": prepared.schema.schema_id,
    });
    if let Some(parent) = prepared
        .state
        .snapshots
        .last()
        .and_then(|snapshot| snapshot.get("snapshot-id").cloned())
    {
        snapshot
            .as_object_mut()
            .expect("snapshot object")
            .insert("parent-snapshot-id".to_string(), parent);
    }

    let mut snapshots = prepared.state.snapshots.clone();
    push_capped(&mut snapshots, snapshot.clone());
    let mut snapshot_log = prepared.state.snapshot_log.clone();
    push_capped(
        &mut snapshot_log,
        json!({"snapshot-id": snapshot_id, "timestamp-ms": updated_ms}),
    );
    let mut metadata_log = prepared.state.metadata_log.clone();
    if prepared.state.version > 0 {
        push_capped(
            &mut metadata_log,
            json!({
                "timestamp-ms": updated_ms,
                "metadata-file": table.uri(&format!("metadata/v{}.metadata.json", prepared.state.version)),
            }),
        );
    }
    let document = metadata_document(
        table,
        &prepared.state,
        &prepared.schema,
        &prepared.schemas,
        &prepared.spec,
        &prepared.specs,
        &prepared.ids,
        sequence,
        snapshot,
        &snapshots,
        &snapshot_log,
        &metadata_log,
        &properties,
        updated_ms,
    );
    let bytes = serde_json::to_vec_pretty(&document)?;
    let version = publish_metadata(table, prepared.state.version, bytes).await?;
    publish_pointer(
        table,
        "metadata/version-hint.text",
        format!("{version}\n").into_bytes(),
        prepared.state.hint_etag.is_some(),
        prepared.state.hint_etag.clone().flatten(),
    )
    .await?;
    let current = current_document(
        table,
        &prepared.state,
        version,
        snapshot_id,
        sequence,
        &columns_rel,
        &vortex_rel,
        &files_rel,
        prepared.files.len(),
        updated_ms,
    );
    // The version hint is the commit. A racing current.json write is repaired
    // on the next scan, so it must not fail this commit.
    let _ = publish_pointer(
        table,
        "catalog/current.json",
        serde_json::to_vec_pretty(&current)?,
        prepared.state.current_present,
        prepared.state.current_etag.clone(),
    )
    .await;
    Ok(ScanReport {
        committed: true,
        added: prepared.added,
        updated: prepared.updated,
        removed: prepared.removed,
        unchanged: prepared.unchanged,
        skipped: prepared.skipped,
        data_files: prepared.files.len(),
        version,
        snapshot_id: Some(snapshot_id),
        sequence_number: Some(sequence),
        metadata_uri: Some(table.uri(&format!("metadata/v{version}.metadata.json"))),
        catalog_parquet_uri: Some(table.uri(&columns_rel)),
        catalog_vortex_uri: Some(table.uri(&vortex_rel)),
        files_parquet_uri: Some(table.uri(&files_rel)),
        current_uri: Some(table.uri("catalog/current.json")),
    })
}

async fn publish_pointer(
    table: &StoreRoot,
    rel: &str,
    bytes: Vec<u8>,
    present: bool,
    e_tag: Option<String>,
) -> Result<()> {
    if !present {
        return table.put_create(rel, bytes).await;
    }
    if e_tag.is_some() {
        return table.put_update(rel, bytes, e_tag).await;
    }
    // The object exists, but this store did not return an etag (common for
    // file://). Overwrite it. Concurrent writers are not detected in that case.
    table.put(rel, bytes).await
}

async fn publish_metadata(table: &StoreRoot, current: i32, bytes: Vec<u8>) -> Result<i32> {
    let mut version = current;
    for _ in 0..8 {
        version += 1;
        match table
            .put_create(&format!("metadata/v{version}.metadata.json"), bytes.clone())
            .await
        {
            Ok(()) => return Ok(version),
            Err(Error::Conflict) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(Error::msg(
        "could not allocate a free metadata version; too many crashed commits",
    ))
}

async fn repair_pointer(table: &StoreRoot, prepared: &Prepared) -> Result<()> {
    let Some(snapshot) = prepared.state.snapshots.last() else {
        return Ok(());
    };
    let Some(snapshot_id) = snapshot.get("snapshot-id").and_then(Value::as_i64) else {
        return Err(Error::msg("current snapshot is missing snapshot-id"));
    };
    // The hint is the commit. Re-read it so a scan that loaded an older
    // table does not publish that older snapshot as current.json.
    let Some(hint) = table.get("metadata/version-hint.text").await? else {
        return Ok(());
    };
    let disk_version: i32 = std::str::from_utf8(&hint.bytes)
        .map_err(|_| Error::msg("version-hint.text is not utf-8"))?
        .trim()
        .parse()
        .map_err(|_| Error::msg("version-hint.text is not an integer"))?;
    if disk_version != prepared.state.version {
        return Err(Error::Conflict);
    }
    let current = table.get("catalog/current.json").await?;
    let (present, e_tag) = match &current {
        Some(got) => {
            let parsed: Value = serde_json::from_slice(&got.bytes).unwrap_or(Value::Null);
            let same_snapshot =
                parsed.get("snapshot_id").and_then(Value::as_i64) == Some(snapshot_id);
            let same_version = parsed.get("metadata_version").and_then(Value::as_i64)
                == Some(i64::from(prepared.state.version));
            if same_snapshot && same_version {
                return Ok(());
            }
            (true, got.e_tag.clone())
        }
        None => (false, None),
    };
    let files_rel = prepared
        .state
        .properties
        .get("vxcat.files-parquet")
        .cloned()
        .unwrap_or_default();
    let columns_rel = prepared
        .state
        .properties
        .get("vxcat.columns-parquet")
        .cloned()
        .unwrap_or_default();
    let vortex_rel = prepared
        .state
        .properties
        .get("vxcat.columns-vortex")
        .cloned()
        .unwrap_or_default();
    let document = current_document(
        table,
        &prepared.state,
        prepared.state.version,
        snapshot_id,
        prepared.state.last_sequence,
        &columns_rel,
        &vortex_rel,
        &files_rel,
        prepared.state.files.len(),
        chrono::Utc::now().timestamp_millis(),
    );
    publish_pointer(
        table,
        "catalog/current.json",
        serde_json::to_vec_pretty(&document)?,
        present,
        e_tag,
    )
    .await
}

fn report_from(
    table: &StoreRoot,
    prepared: &Prepared,
    committed: bool,
    snapshot: Option<i64>,
) -> ScanReport {
    let properties = &prepared.state.properties;
    ScanReport {
        committed,
        added: prepared.added,
        updated: prepared.updated,
        removed: prepared.removed,
        unchanged: prepared.unchanged,
        skipped: prepared.skipped.clone(),
        data_files: prepared.state.files.len(),
        version: prepared.state.version,
        snapshot_id: snapshot.or_else(|| {
            prepared
                .state
                .snapshots
                .last()
                .and_then(|snapshot| snapshot.get("snapshot-id").and_then(Value::as_i64))
        }),
        sequence_number: (prepared.state.last_sequence > 0).then_some(prepared.state.last_sequence),
        metadata_uri: (prepared.state.version > 0).then(|| {
            table.uri(&format!(
                "metadata/v{}.metadata.json",
                prepared.state.version
            ))
        }),
        catalog_parquet_uri: properties
            .get("vxcat.columns-parquet")
            .map(|rel| table.uri(rel)),
        catalog_vortex_uri: properties
            .get("vxcat.columns-vortex")
            .map(|rel| table.uri(rel)),
        files_parquet_uri: properties
            .get("vxcat.files-parquet")
            .map(|rel| table.uri(rel)),
        current_uri: (prepared.state.version > 0).then(|| table.uri("catalog/current.json")),
    }
}

fn under_source(file_path: &str, source_url: &str) -> bool {
    file_path.starts_with(&(source_url.trim_end_matches('/').to_string() + "/"))
}

fn snapshot_id(updated_ms: i64, taken: &HashSet<i64>) -> i64 {
    for _ in 0..16 {
        let mix = (uuid::Uuid::new_v4().as_u128() as u64 & 0x3FF) as i64;
        let id = updated_ms.saturating_mul(1024).saturating_add(mix).max(1);
        if !taken.contains(&id) {
            return id;
        }
    }
    loop {
        let id = (uuid::Uuid::new_v4().as_u128() as u64 & i64::MAX as u64) as i64;
        if id > 0 && !taken.contains(&id) {
            return id;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::snapshot_id;

    #[test]
    fn snapshot_id_avoids_ids_already_in_the_log() {
        let updated_ms = 1_700_000_000_000_i64;
        let taken: HashSet<i64> = (0..1024)
            .map(|bits| updated_ms.saturating_mul(1024).saturating_add(bits))
            .collect();
        let id = snapshot_id(updated_ms, &taken);
        assert!(id > 0);
        assert!(!taken.contains(&id), "reused snapshot id {id}");
    }
}
