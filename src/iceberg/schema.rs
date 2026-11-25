//! Iceberg schema and identity partition spec derived from Vortex dtypes.
//!
//! Field ids are assigned once and kept in table metadata. Later files may add
//! columns or widen a field from required to optional. A type change is a
//! conflict: publishing it would make existing bounds compare as the wrong type.

use std::collections::BTreeMap;
use std::collections::HashMap;

use serde_json::Value;
use serde_json::json;
use vortex::dtype::DType;
use vortex::dtype::DecimalDType;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::dtype::StructFields;
use vortex::extension::datetime::Date;
use vortex::extension::datetime::Time;
use vortex::extension::datetime::Timestamp;

use crate::error::Error;
use crate::error::Result;

#[derive(Clone, Debug, PartialEq)]
pub struct SchemaModel {
    pub schema_id: i32,
    pub fields: Vec<FieldDef>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct FieldDef {
    pub id: i32,
    pub name: String,
    pub required: bool,
    pub ty: IceType,
}

#[derive(Clone, Debug, PartialEq)]
pub enum IceType {
    Boolean,
    Int,
    Long,
    Float,
    Double,
    String,
    Binary,
    Decimal {
        precision: u8,
        scale: i8,
    },
    Date,
    Time,
    Timestamp,
    Timestamptz,
    List {
        element_id: i32,
        element_required: bool,
        element: Box<IceType>,
    },
    Map {
        key_id: i32,
        key: Box<IceType>,
        value_id: i32,
        value_required: bool,
        value: Box<IceType>,
    },
    Struct(Vec<FieldDef>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct PartitionSpec {
    pub spec_id: i32,
    pub fields: Vec<PartitionField>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PartitionField {
    pub source_id: i32,
    pub field_id: i32,
    pub name: String,
    pub transform: String,
}

#[derive(Clone, Debug)]
pub struct IdAlloc {
    pub next_column: i32,
    pub next_partition: i32,
}

impl IdAlloc {
    pub fn fresh() -> Self {
        Self {
            next_column: 1,
            next_partition: 1000,
        }
    }

    pub fn column(&mut self) -> i32 {
        let id = self.next_column;
        self.next_column += 1;
        id
    }

    pub fn partition(&mut self) -> i32 {
        let id = self.next_partition;
        self.next_partition += 1;
        id
    }

    pub fn last_column_id(&self) -> i32 {
        self.next_column - 1
    }

    pub fn last_partition_id(&self) -> i32 {
        self.next_partition - 1
    }
}

impl SchemaModel {
    pub fn empty() -> Self {
        Self {
            schema_id: 0,
            fields: Vec::new(),
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "type": "struct",
            "schema-id": self.schema_id,
            "fields": self.fields.iter().map(FieldDef::to_json).collect::<Vec<_>>(),
        })
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        let schema_id = value
            .get("schema-id")
            .and_then(Value::as_i64)
            .ok_or_else(|| Error::msg("schema is missing schema-id"))?
            as i32;
        let fields = value
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::msg("schema is missing fields"))?
            .iter()
            .map(FieldDef::from_json)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { schema_id, fields })
    }

    pub fn field(&self, name: &str) -> Option<&FieldDef> {
        self.fields.iter().find(|field| field.name == name)
    }

    pub fn find_id(&self, id: i32) -> Option<&FieldDef> {
        fn walk<'a>(fields: &'a [FieldDef], id: i32) -> Option<&'a FieldDef> {
            for field in fields {
                if field.id == id {
                    return Some(field);
                }
                if let IceType::Struct(children) = &field.ty
                    && let Some(found) = walk(children, id)
                {
                    return Some(found);
                }
            }
            None
        }
        walk(&self.fields, id)
    }
}

impl FieldDef {
    pub fn to_json(&self) -> Value {
        json!({
            "id": self.id,
            "name": self.name,
            "required": self.required,
            "type": self.ty.to_json(),
        })
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        let id = json_i32(value, "id")?;
        let name = value
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::msg("field is missing name"))?
            .to_string();
        let required = value
            .get("required")
            .and_then(Value::as_bool)
            .ok_or_else(|| Error::msg(format!("field {name} is missing required")))?;
        let ty = IceType::from_json(
            value
                .get("type")
                .ok_or_else(|| Error::msg(format!("field {name} is missing type")))?,
        )?;
        Ok(Self {
            id,
            name,
            required,
            ty,
        })
    }
}

impl IceType {
    pub fn to_json(&self) -> Value {
        match self {
            Self::Boolean => json!("boolean"),
            Self::Int => json!("int"),
            Self::Long => json!("long"),
            Self::Float => json!("float"),
            Self::Double => json!("double"),
            Self::String => json!("string"),
            Self::Binary => json!("binary"),
            Self::Date => json!("date"),
            Self::Time => json!("time"),
            Self::Timestamp => json!("timestamp"),
            Self::Timestamptz => json!("timestamptz"),
            Self::Decimal { precision, scale } => json!(format!("decimal({precision},{scale})")),
            Self::List {
                element_id,
                element_required,
                element,
            } => json!({
                "type": "list",
                "element-id": element_id,
                "element-required": element_required,
                "element": element.to_json(),
            }),
            Self::Map {
                key_id,
                key,
                value_id,
                value_required,
                value,
            } => json!({
                "type": "map",
                "key-id": key_id,
                "key": key.to_json(),
                "value-id": value_id,
                "value-required": value_required,
                "value": value.to_json(),
            }),
            Self::Struct(fields) => json!({
                "type": "struct",
                "fields": fields.iter().map(FieldDef::to_json).collect::<Vec<_>>(),
            }),
        }
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        if let Some(name) = value.as_str() {
            return Ok(match name {
                "boolean" => Self::Boolean,
                "int" => Self::Int,
                "long" => Self::Long,
                "float" => Self::Float,
                "double" => Self::Double,
                "string" => Self::String,
                "binary" => Self::Binary,
                "date" => Self::Date,
                "time" => Self::Time,
                "timestamp" => Self::Timestamp,
                "timestamptz" => Self::Timestamptz,
                other if other.starts_with("decimal(") => parse_decimal(other)?,
                other => return Err(Error::msg(format!("unsupported iceberg type {other}"))),
            });
        }
        let kind = value.get("type").and_then(Value::as_str).ok_or_else(|| {
            Error::msg(format!("iceberg type is not a string or struct: {value}"))
        })?;
        match kind {
            "list" => Ok(Self::List {
                element_id: json_i32(value, "element-id")?,
                element_required: value
                    .get("element-required")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                element: Box::new(Self::from_json(
                    value
                        .get("element")
                        .ok_or_else(|| Error::msg("list is missing element"))?,
                )?),
            }),
            "map" => Ok(Self::Map {
                key_id: json_i32(value, "key-id")?,
                key: Box::new(Self::from_json(
                    value
                        .get("key")
                        .ok_or_else(|| Error::msg("map is missing key"))?,
                )?),
                value_id: json_i32(value, "value-id")?,
                value_required: value
                    .get("value-required")
                    .and_then(Value::as_bool)
                    .unwrap_or(false),
                value: Box::new(Self::from_json(
                    value
                        .get("value")
                        .ok_or_else(|| Error::msg("map is missing value"))?,
                )?),
            }),
            "struct" => {
                let fields = value
                    .get("fields")
                    .and_then(Value::as_array)
                    .ok_or_else(|| Error::msg("struct type is missing fields"))?
                    .iter()
                    .map(FieldDef::from_json)
                    .collect::<Result<Vec<_>>>()?;
                Ok(Self::Struct(fields))
            }
            other => Err(Error::msg(format!("unsupported iceberg type {other}"))),
        }
    }

    pub fn key(&self) -> String {
        match self.to_json() {
            Value::String(text) => text,
            other => other.to_string(),
        }
    }

    /// Structural identity used for compatibility checks. Field ids are ignored
    /// so a newly inferred type can be compared with the stored schema.
    pub fn signature(&self) -> String {
        match self {
            Self::List { element, .. } => format!("list<{}>", element.signature()),
            Self::Map { key, value, .. } => {
                format!("map<{},{}>", key.signature(), value.signature())
            }
            Self::Struct(fields) => {
                let body = fields
                    .iter()
                    .map(|field| format!("{}:{}", field.name, field.ty.signature()))
                    .collect::<Vec<_>>()
                    .join(",");
                format!("struct<{body}>")
            }
            other => other.key(),
        }
    }

    /// Avro type of a partition value. Optional values are wrapped by the caller.
    pub fn avro_type(&self) -> Result<Value> {
        Ok(match self {
            Self::Boolean => json!("boolean"),
            Self::Int => json!("int"),
            Self::Long => json!("long"),
            Self::Float => json!("float"),
            Self::Double => json!("double"),
            Self::String => json!("string"),
            Self::Binary => json!("bytes"),
            Self::Date => json!({"type": "int", "logicalType": "date"}),
            Self::Time => json!({"type": "long", "logicalType": "time-micros"}),
            Self::Timestamp => json!({
                "type": "long",
                "logicalType": "timestamp-micros",
                "adjust-to-utc": false
            }),
            Self::Timestamptz => json!({
                "type": "long",
                "logicalType": "timestamp-micros",
                "adjust-to-utc": true
            }),
            Self::Decimal { precision, scale } => json!({
                "type": "fixed",
                "name": format!("decimal_{precision}_{scale}"),
                "size": decimal_fixed_len(*precision),
                "logicalType": "decimal",
                "precision": precision,
                "scale": scale
            }),
            Self::List { .. } | Self::Map { .. } | Self::Struct(_) => {
                return Err(Error::msg(
                    "identity partitions are supported for scalar columns only",
                ));
            }
        })
    }
}

impl PartitionSpec {
    pub fn unpartitioned() -> Self {
        Self {
            spec_id: 0,
            fields: Vec::new(),
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "spec-id": self.spec_id,
            "fields": self.fields.iter().map(PartitionField::to_json).collect::<Vec<_>>(),
        })
    }

    pub fn fields_json(&self) -> Value {
        Value::Array(self.fields.iter().map(PartitionField::to_json).collect())
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        let spec_id = json_i32(value, "spec-id")?;
        let fields = value
            .get("fields")
            .and_then(Value::as_array)
            .ok_or_else(|| Error::msg("partition spec is missing fields"))?
            .iter()
            .map(PartitionField::from_json)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { spec_id, fields })
    }
}

impl PartitionField {
    pub fn to_json(&self) -> Value {
        json!({
            "source-id": self.source_id,
            "field-id": self.field_id,
            "name": self.name,
            "transform": self.transform,
        })
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        Ok(Self {
            source_id: json_i32(value, "source-id")?,
            field_id: json_i32(value, "field-id")?,
            name: value
                .get("name")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::msg("partition field is missing name"))?
                .to_string(),
            transform: value
                .get("transform")
                .and_then(Value::as_str)
                .unwrap_or("identity")
                .to_string(),
        })
    }
}

/// A column the catalog can attach metrics to.
#[derive(Clone, Debug)]
pub struct CatalogColumn {
    pub id: i32,
    pub name: String,
    pub ty: IceType,
    /// False for list elements: one file row can hold many values.
    pub once_per_row: bool,
}

pub fn index_columns(schema: &SchemaModel) -> HashMap<String, CatalogColumn> {
    let mut out = HashMap::new();
    for field in &schema.fields {
        index_field(&field.name, field.id, &field.ty, true, &mut out);
    }
    out
}

fn index_field(
    path: &str,
    id: i32,
    ty: &IceType,
    once_per_row: bool,
    out: &mut HashMap<String, CatalogColumn>,
) {
    out.insert(
        path.to_string(),
        CatalogColumn {
            id,
            name: path.to_string(),
            ty: ty.clone(),
            once_per_row,
        },
    );
    match ty {
        IceType::Struct(fields) => {
            for field in fields {
                let child = format!("{path}.{}", field.name);
                index_field(&child, field.id, &field.ty, once_per_row, out);
            }
        }
        IceType::List {
            element_id,
            element,
            ..
        } => {
            let child = format!("{path}.element");
            index_field(&child, *element_id, element, false, out);
        }
        IceType::Map {
            key_id,
            key,
            value_id,
            value,
            ..
        } => {
            index_field(&format!("{path}.key"), *key_id, key, false, out);
            index_field(&format!("{path}.value"), *value_id, value, false, out);
        }
        _ => {}
    }
}

/// Paths of columns physically present in `dtype`. Partition-only fields are absent.
pub fn data_paths(dtype: &DType) -> Vec<String> {
    let mut out = Vec::new();
    match dtype {
        DType::Struct(fields, _) => collect_struct(fields, "", &mut out),
        other => {
            out.push("value".to_string());
            collect_nested(other, "value", &mut out);
        }
    }
    out
}

fn collect_struct(fields: &StructFields, prefix: &str, out: &mut Vec<String>) {
    for (name, child) in fields.names().iter().zip(fields.fields()) {
        let name = name.as_ref();
        if name == "$__vortex_validity" {
            continue;
        }
        let path = if prefix.is_empty() {
            name.to_string()
        } else {
            format!("{prefix}.{name}")
        };
        out.push(path.clone());
        collect_nested(&child, &path, out);
    }
}

fn collect_nested(dtype: &DType, path: &str, out: &mut Vec<String>) {
    match dtype {
        DType::Struct(fields, _) => collect_struct(fields, path, out),
        DType::List(element, _) | DType::FixedSizeList(element, _, _) => {
            let child = format!("{path}.element");
            out.push(child.clone());
            collect_nested(element, &child, out);
        }
        DType::Extension(ext) => collect_nested(ext.storage_dtype(), path, out),
        _ => {}
    }
}

/// Merge `dtype` into `schema`, allocating ids for new fields.
pub fn merge_dtype(
    schema: &mut SchemaModel,
    dtype: &DType,
    ids: &mut IdAlloc,
    file: &str,
) -> Result<()> {
    match dtype {
        DType::Struct(fields, _) => merge_struct(&mut schema.fields, fields, ids, file),
        other => merge_named(&mut schema.fields, "value", other, true, ids, file),
    }
}

fn merge_struct(
    dest: &mut Vec<FieldDef>,
    fields: &StructFields,
    ids: &mut IdAlloc,
    file: &str,
) -> Result<()> {
    for (name, child) in fields.names().iter().zip(fields.fields()) {
        let name = name.as_ref();
        if name == "$__vortex_validity" {
            continue;
        }
        merge_named(dest, name, &child, false, ids, file)?;
    }
    Ok(())
}

fn merge_named(
    dest: &mut Vec<FieldDef>,
    name: &str,
    dtype: &DType,
    _top_level_value: bool,
    ids: &mut IdAlloc,
    file: &str,
) -> Result<()> {
    if dtype_signature(dtype).is_none() {
        return Ok(());
    }
    let required = !is_nullable(dtype);
    if let Some(existing) = dest.iter_mut().find(|field| field.name == name) {
        if !compatible(&existing.ty, dtype) {
            return Err(Error::Schema {
                path: file.to_string(),
                detail: format!(
                    "column {name} is {} in the table and {} in this file",
                    existing.ty.signature(),
                    dtype_signature(dtype).unwrap_or_else(|| "unsupported".to_string())
                ),
            });
        }
        existing.required = existing.required && required;
        return merge_nested(&mut existing.ty, dtype, ids, file);
    }
    let Some(incoming) = ice_type(dtype, ids)? else {
        return Ok(());
    };
    dest.push(FieldDef {
        id: ids.column(),
        name: name.to_string(),
        required,
        ty: incoming,
    });
    Ok(())
}

fn compatible(existing: &IceType, dtype: &DType) -> bool {
    match (existing, dtype) {
        (IceType::Struct(_), DType::Struct(_, _)) => true,
        (
            IceType::List { element, .. },
            DType::List(child, _) | DType::FixedSizeList(child, _, _),
        ) => compatible(element, child),
        _ => dtype_signature(dtype).is_some_and(|sig| sig == existing.signature()),
    }
}

fn merge_nested(
    existing: &mut IceType,
    dtype: &DType,
    ids: &mut IdAlloc,
    file: &str,
) -> Result<()> {
    match (existing, dtype) {
        (IceType::Struct(dest), DType::Struct(fields, _)) => merge_struct(dest, fields, ids, file),
        (
            IceType::List {
                element,
                element_required,
                ..
            },
            DType::List(child, _) | DType::FixedSizeList(child, _, _),
        ) => {
            if !compatible(element, child) {
                return Err(Error::Schema {
                    path: file.to_string(),
                    detail: format!(
                        "list element changed from {} to {}",
                        element.signature(),
                        dtype_signature(child).unwrap_or_else(|| "unsupported".to_string())
                    ),
                });
            }
            *element_required = *element_required && !is_nullable(child);
            merge_nested(element, child, ids, file)
        }
        _ => Ok(()),
    }
}

fn dtype_signature(dtype: &DType) -> Option<String> {
    Some(match dtype {
        DType::Null | DType::Variant(_) | DType::Union(_, _) | DType::Map(_, _) => return None,
        DType::Bool(_) => "boolean".to_string(),
        DType::Primitive(ptype, _) => primitive_type(*ptype).ok()?.signature(),
        DType::Decimal(decimal, _) => decimal_type(*decimal).ok()?.signature(),
        DType::Utf8(_) => "string".to_string(),
        DType::Binary(_) => "binary".to_string(),
        DType::List(element, _) | DType::FixedSizeList(element, _, _) => {
            format!("list<{}>", dtype_signature(element)?)
        }
        DType::Struct(fields, _) => {
            let mut body = Vec::new();
            for (name, child) in fields.names().iter().zip(fields.fields()) {
                let name = name.as_ref();
                if name == "$__vortex_validity" {
                    continue;
                }
                let Some(sig) = dtype_signature(&child) else {
                    continue;
                };
                body.push(format!("{name}:{sig}"));
            }
            format!("struct<{}>", body.join(","))
        }
        DType::Extension(ext) => {
            if ext.clone().try_downcast::<Timestamp>().is_ok() {
                let ts = ext.clone().try_downcast::<Timestamp>().ok()?;
                if ts.metadata().tz.is_some() {
                    "timestamptz".to_string()
                } else {
                    "timestamp".to_string()
                }
            } else if ext.clone().try_downcast::<Date>().is_ok() {
                "date".to_string()
            } else if ext.clone().try_downcast::<Time>().is_ok() {
                "time".to_string()
            } else {
                return dtype_signature(ext.storage_dtype());
            }
        }
    })
}

fn is_nullable(dtype: &DType) -> bool {
    match dtype {
        DType::Null => true,
        DType::Bool(null)
        | DType::Primitive(_, null)
        | DType::Decimal(_, null)
        | DType::Utf8(null)
        | DType::Binary(null)
        | DType::List(_, null)
        | DType::FixedSizeList(_, _, null)
        | DType::Map(_, null)
        | DType::Struct(_, null)
        | DType::Union(_, null)
        | DType::Variant(null) => *null == Nullability::Nullable,
        DType::Extension(ext) => ext.is_nullable(),
    }
}

fn ice_type(dtype: &DType, ids: &mut IdAlloc) -> Result<Option<IceType>> {
    Ok(Some(match dtype {
        DType::Null | DType::Variant(_) | DType::Union(_, _) => return Ok(None),
        DType::Bool(_) => IceType::Boolean,
        DType::Primitive(ptype, _) => primitive_type(*ptype)?,
        DType::Decimal(decimal, _) => decimal_type(*decimal)?,
        DType::Utf8(_) => IceType::String,
        DType::Binary(_) => IceType::Binary,
        DType::List(element, nullability) | DType::FixedSizeList(element, _, nullability) => {
            let Some(child) = ice_type(element, ids)? else {
                return Ok(None);
            };
            IceType::List {
                element_id: ids.column(),
                element_required: !nullability.is_nullable() && !is_nullable(element),
                element: Box::new(child),
            }
        }
        DType::Map(_, _) => return Ok(None),
        DType::Struct(fields, _) => {
            let mut children = Vec::new();
            merge_struct(&mut children, fields, ids, "<schema>")?;
            IceType::Struct(children)
        }
        DType::Extension(ext) => {
            if ext.clone().try_downcast::<Timestamp>().is_ok() {
                let ts = ext.clone().try_downcast::<Timestamp>().ok().unwrap();
                if ts.metadata().tz.is_some() {
                    IceType::Timestamptz
                } else {
                    IceType::Timestamp
                }
            } else if ext.clone().try_downcast::<Date>().is_ok() {
                IceType::Date
            } else if ext.clone().try_downcast::<Time>().is_ok() {
                IceType::Time
            } else if let Some(storage) = ice_type(ext.storage_dtype(), ids)? {
                storage
            } else {
                return Ok(None);
            }
        }
    }))
}

fn primitive_type(ptype: PType) -> Result<IceType> {
    Ok(match ptype {
        PType::I8 | PType::I16 | PType::I32 | PType::U8 | PType::U16 => IceType::Int,
        PType::I64 | PType::U32 => IceType::Long,
        PType::U64 => IceType::Decimal {
            precision: 20,
            scale: 0,
        },
        PType::F16 | PType::F32 => IceType::Float,
        PType::F64 => IceType::Double,
    })
}

fn decimal_type(decimal: DecimalDType) -> Result<IceType> {
    if decimal.precision() > 38 {
        return Err(Error::msg(format!(
            "decimal precision {} is above Iceberg's maximum of 38",
            decimal.precision()
        )));
    }
    Ok(IceType::Decimal {
        precision: decimal.precision(),
        scale: decimal.scale(),
    })
}

/// Add identity partitions for hive keys. Missing columns become optional strings.
pub fn merge_partitions(
    schema: &mut SchemaModel,
    spec: &PartitionSpec,
    hive_keys: &BTreeMap<String, String>,
    ids: &mut IdAlloc,
) -> PartitionSpec {
    let mut fields = spec.fields.clone();
    for key in hive_keys.keys() {
        if fields.iter().any(|field| field.name == key.as_str()) {
            continue;
        }
        let source = if let Some(existing) = schema.field(key) {
            if !partitionable(&existing.ty) {
                continue;
            }
            existing.id
        } else {
            let id = ids.column();
            schema.fields.push(FieldDef {
                id,
                name: key.clone(),
                required: false,
                ty: IceType::String,
            });
            id
        };
        fields.push(PartitionField {
            source_id: source,
            field_id: ids.partition(),
            name: key.clone(),
            transform: "identity".to_string(),
        });
    }
    PartitionSpec {
        spec_id: spec.spec_id,
        fields,
    }
}

pub fn partitionable(ty: &IceType) -> bool {
    matches!(
        ty,
        IceType::Boolean
            | IceType::Int
            | IceType::Long
            | IceType::Float
            | IceType::Double
            | IceType::String
            | IceType::Date
            | IceType::Time
            | IceType::Timestamp
            | IceType::Timestamptz
            | IceType::Decimal { .. }
    )
}

fn parse_decimal(text: &str) -> Result<IceType> {
    let inner = text.trim_start_matches("decimal(").trim_end_matches(')');
    let (precision, scale) = inner
        .split_once(',')
        .ok_or_else(|| Error::msg(format!("bad decimal type {text}")))?;
    Ok(IceType::Decimal {
        precision: precision
            .trim()
            .parse()
            .map_err(|_| Error::msg(format!("bad decimal precision in {text}")))?,
        scale: scale
            .trim()
            .parse()
            .map_err(|_| Error::msg(format!("bad decimal scale in {text}")))?,
    })
}

fn json_i32(value: &Value, key: &str) -> Result<i32> {
    value
        .get(key)
        .and_then(Value::as_i64)
        .map(|number| number as i32)
        .ok_or_else(|| Error::msg(format!("missing integer field {key}")))
}

pub fn decimal_fixed_len(precision: u8) -> usize {
    let mut bytes = 1usize;
    while bytes < 16 {
        let max = 1i128 << (8 * bytes - 1);
        let mut limit = 1i128;
        for _ in 0..precision {
            limit = limit.saturating_mul(10);
        }
        if max >= limit {
            return bytes;
        }
        bytes += 1;
    }
    bytes
}

#[cfg(test)]
mod tests {
    use super::SchemaModel;

    #[test]
    fn schema_json_round_trip() {
        let raw = serde_json::json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "region", "required": false, "type": "string"}
            ]
        });
        let schema = SchemaModel::from_json(&raw).unwrap();
        assert_eq!(schema.to_json(), raw);
    }
}
