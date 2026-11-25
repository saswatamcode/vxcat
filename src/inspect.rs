//! Footer-first extraction of Vortex column statistics.
//!
//! Opening a file reads the tail (postscript and footer) and, when the caller
//! passes the listed size, skips the extra size request. Column payloads are
//! read only for fields whose footer has no min, max, or null count, and only
//! when [`crate::ScanOptions::compute_missing_stats`] is set.

use std::collections::BTreeMap;
use std::collections::HashMap;

use vortex::array::VortexSessionExecute;
use vortex::array::expr::get_item;
use vortex::array::expr::root;
use vortex::array::expr::stats::Precision;
use vortex::array::expr::stats::Stat;
use vortex::array::stream::ArrayStreamExt;
use vortex::dtype::DType;
use vortex::dtype::Field;
use vortex::dtype::FieldPath;
use vortex::file::OpenOptionsSessionExt;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use crate::error::Result;
use crate::iceberg::bounds::exact_bool;
use crate::iceberg::bounds::exact_count;
use crate::location::ListedObject;
use crate::location::StoreRoot;
use crate::location::fingerprint;

#[derive(Clone, Debug)]
pub struct InspectedFile {
    pub uri: String,
    pub fingerprint: String,
    pub size: i64,
    pub rows: i64,
    pub dtype: DType,
    pub hive: BTreeMap<String, String>,
    pub stats: HashMap<String, RawStat>,
}

#[derive(Clone, Debug, Default)]
pub struct RawStat {
    pub min: Option<BoundStat>,
    pub max: Option<BoundStat>,
    pub null_count: Option<i64>,
    pub nan_count: Option<i64>,
    pub compressed_size: Option<i64>,
    pub is_sorted: Option<bool>,
}

#[derive(Clone, Debug)]
pub struct BoundStat {
    pub scalar: Scalar,
    pub exact: bool,
}

pub async fn inspect_object(
    session: &VortexSession,
    source: &StoreRoot,
    object: &ListedObject,
    compute_missing_stats: bool,
) -> Result<InspectedFile> {
    let key = source.key(&object.rel)?;
    let file = session
        .open_options()
        .with_file_size(object.meta.size)
        .open_object_store(&source.store, key)
        .await?;
    let rows = i64::try_from(file.row_count()).map_err(|_| {
        crate::error::Error::msg(format!("{} has more than i64::MAX rows", object.rel))
    })?;
    let size = i64::try_from(object.meta.size).unwrap_or(i64::MAX);
    let dtype = file.dtype().clone();
    let root_is_struct = matches!(dtype, DType::Struct(_, _));
    let mut stats: HashMap<String, RawStat> = HashMap::new();

    if let Some(file_stats) = file.file_stats() {
        let compressed = file.footer().compressed_field_sizes().ok();
        for index in 0..file_stats.paths().len() {
            let path = &file_stats.paths()[index];
            let Some(key) = path_key(path, root_is_struct) else {
                continue;
            };
            let (aggregates, stat_dtype) = file_stats.get(index);
            let set = aggregates.to_stats_set();
            let raw = RawStat {
                min: bound_from(&set, Stat::Min, stat_dtype),
                max: bound_from(&set, Stat::Max, stat_dtype),
                null_count: exact_from(&set, Stat::NullCount, stat_dtype)
                    .and_then(|scalar| exact_count(&scalar)),
                nan_count: exact_from(&set, Stat::NaNCount, stat_dtype)
                    .and_then(|scalar| exact_count(&scalar)),
                compressed_size: compressed
                    .as_ref()
                    .and_then(|sizes| sizes.get(path))
                    .and_then(|size| i64::try_from(size).ok()),
                is_sorted: exact_from(&set, Stat::IsSorted, stat_dtype)
                    .and_then(|scalar| exact_bool(&scalar)),
            };
            stats.insert(key, raw);
        }
    }

    if compute_missing_stats {
        let mut ctx = session.create_execution_ctx();
        let paths: Vec<String> = crate::iceberg::schema::data_paths(&dtype)
            .into_iter()
            .filter(|path| !path.contains('.'))
            .filter(|path| {
                let entry = stats.get(path);
                entry.is_none_or(|entry| {
                    entry.min.is_none() || entry.max.is_none() || entry.null_count.is_none()
                })
            })
            .collect();
        for path in paths {
            let projected = if root_is_struct {
                get_item(path.as_str(), root())
            } else {
                root()
            };
            let bound = match projected.bind(file.dtype()) {
                Ok(bound) => match bound.optimize_recursive() {
                    Ok(bound) => bound,
                    Err(_) => continue,
                },
                Err(_) => continue,
            };
            let scanned = match file
                .scan()?
                .with_projection(bound)
                .into_array_stream()?
                .read_all()
                .await
            {
                Ok(array) => array,
                Err(_) => continue,
            };
            let mut patch = RawStat::default();
            {
                let stats_ref = scanned.statistics();
                if let Ok(Some(scalar)) = stats_ref.compute_stat(Stat::Min, &mut ctx) {
                    patch.min = Some(BoundStat {
                        scalar,
                        exact: true,
                    });
                }
                if let Ok(Some(scalar)) = stats_ref.compute_stat(Stat::Max, &mut ctx) {
                    patch.max = Some(BoundStat {
                        scalar,
                        exact: true,
                    });
                }
                if let Ok(Some(scalar)) = stats_ref.compute_stat(Stat::NullCount, &mut ctx) {
                    patch.null_count = exact_count(&scalar);
                }
                if let Ok(Some(scalar)) = stats_ref.compute_stat(Stat::NaNCount, &mut ctx) {
                    patch.nan_count = exact_count(&scalar);
                }
                if let Ok(Some(scalar)) = stats_ref.compute_stat(Stat::IsSorted, &mut ctx) {
                    patch.is_sorted = exact_bool(&scalar);
                }
            }
            let entry = stats.entry(path).or_default();
            if entry.min.is_none() {
                entry.min = patch.min;
            }
            if entry.max.is_none() {
                entry.max = patch.max;
            }
            if entry.null_count.is_none() {
                entry.null_count = patch.null_count;
            }
            if entry.nan_count.is_none() {
                entry.nan_count = patch.nan_count;
            }
            if entry.is_sorted.is_none() {
                entry.is_sorted = patch.is_sorted;
            }
        }
    }

    Ok(InspectedFile {
        uri: source.uri(&object.rel),
        fingerprint: fingerprint(&object.meta),
        size,
        rows,
        dtype,
        hive: crate::location::hive_partitions(&object.rel),
        stats,
    })
}

fn path_key(path: &FieldPath, root_is_struct: bool) -> Option<String> {
    if path.parts().is_empty() {
        return (!root_is_struct).then(|| "value".to_string());
    }
    let mut parts = Vec::new();
    for field in path.parts() {
        match field {
            Field::Name(name) => parts.push(name.as_ref().to_string()),
            Field::ElementType => parts.push("element".to_string()),
        }
    }
    Some(parts.join("."))
}

fn bound_from(
    set: &vortex::array::stats::StatsSet,
    stat: Stat,
    dtype: &DType,
) -> Option<BoundStat> {
    let (value, exact) = match set.get(stat) {
        Precision::Exact(value) => (value, true),
        Precision::Inexact(value) => (value, false),
        Precision::Absent => return None,
    };
    let stat_dtype = stat.dtype(dtype)?;
    let scalar = Scalar::try_new(stat_dtype, Some(value)).ok()?;
    Some(BoundStat { scalar, exact })
}

fn exact_from(set: &vortex::array::stats::StatsSet, stat: Stat, dtype: &DType) -> Option<Scalar> {
    let Precision::Exact(value) = set.get(stat) else {
        return None;
    };
    let stat_dtype = stat.dtype(dtype)?;
    Scalar::try_new(stat_dtype, Some(value)).ok()
}
