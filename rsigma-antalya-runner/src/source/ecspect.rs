//! Contract-aware projections of retained ECSpect analytical rows.
//!
//! The SELECT can project an immutable source or feed host-governed
//! materialization. It supplies no authorization or retention. Bind the original
//! descriptor/mapping identity and physical snapshot through SourceSpec or a
//! hot-copy plan before preparing dependent execution.
use super::{SourceError, identifier};
use rsigma_convert::backends::clickhouse::{quote_ident, str_literal};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt};

mod binding;
mod contract;
mod json;
pub mod native;
mod timestamp;
pub(super) use binding::{ProjectionBinding, compatible_raw_types};

const MAX_DESCRIPTOR: usize = 4 * 1024 * 1024;
const MAX_FIELDS: usize = 61; // Three mandatory columns in the 64-column source contract.
const MAX_SQL: usize = 128 * 1024;

#[derive(thiserror::Error)]
pub enum ProjectionError {
    #[error("canonical data projection compilation failed")]
    Data(#[from] rsigma_data::Error),
    #[error("ECSpect projection exceeds its resource bounds")]
    Limit,
    #[error("ECSpect descriptor identity mismatch")]
    Identity,
    #[error("unsupported ECSpect descriptor or storage recipe")]
    Descriptor,
    #[error("ECSpect field has no supported projection")]
    Field,
    #[error("ambiguous ECSpect projection column")]
    Column,
    #[error("ECSpect descriptor decoding failed")]
    Json(#[from] serde_json::Error),
    #[error("invalid ECSpect source identifier")]
    Source(#[from] SourceError),
    #[error("ECSpect SQL identifier encoding failed")]
    Sql(#[from] rsigma_convert::ConvertError),
}
impl fmt::Debug for ProjectionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Components are logical object properties, not dotted SQL identifiers. The
/// alias is the physical flat column to which the Sigma pipeline maps a field.
#[derive(Clone, Copy)]
pub struct Field<'a> {
    pub path: &'a [&'a str],
    pub name: &'a str,
}

pub struct Projection {
    dataset: String,
    id: [u8; 32],
    columns: Vec<(String, String)>,
    expressions: Vec<String>,
    contract: Option<contract::ContractProjection>,
    native: Option<native::SourceProjection>,
}

impl Projection {
    /// `descriptor` must be the exact canonical bytes whose SHA-256 is the
    /// host-retained ECSpect schema ID. The current v1 storage recipe is required;
    /// old descriptors are not implicitly recompiled. No source data is read.
    pub fn compile(
        descriptor: &[u8],
        schema_id: [u8; 32],
        fields: &[Field<'_>],
    ) -> Result<Self, ProjectionError> {
        if descriptor.len() > MAX_DESCRIPTOR || fields.len() > MAX_FIELDS {
            return Err(ProjectionError::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(descriptor)) != schema_id {
            return Err(ProjectionError::Identity);
        }
        let descriptor: Value = serde_json::from_slice(descriptor)?;
        let storage = serde_json::json!({
            "tree_fragments":"shared_by_unsigned_policy", "minimum_tree_locations":2,
            "scalar_variants":"nonnull_typed_payload"
        });
        if descriptor.get("mapping_version").and_then(Value::as_str) != Some("ecspect.parquet.v1")
            || descriptor.get("finding").and_then(Value::as_bool) != Some(false)
            || descriptor.get("storage") != Some(&storage)
        {
            return Err(ProjectionError::Descriptor);
        }
        let dataset = descriptor
            .get("dataset")
            .and_then(Value::as_str)
            .ok_or(ProjectionError::Descriptor)?;
        identifier(dataset)?;
        let layout = descriptor
            .get("layout")
            .ok_or(ProjectionError::Descriptor)?;
        if !matches!(
            kind(resolve(layout, &["@timestamp"])?)?,
            "string" | "timestamp_ns"
        ) || kind(resolve(layout, &["event", "dataset"])?)? != "string"
            || kind(resolve(layout, &["event", "id"])?)? != "string"
        {
            return Err(ProjectionError::Descriptor);
        }
        let mut selected = BTreeMap::new();
        for field in fields {
            identifier(field.name)?;
            if ["tenant", "event_id", "ts"].contains(&field.name)
                || selected.insert(field.name, field.path).is_some()
            {
                return Err(ProjectionError::Column);
            }
        }
        let mut columns = vec![
            ("tenant".into(), "String".into()),
            ("event_id".into(), "String".into()),
            ("ts".into(), "DateTime64(6, 'UTC')".into()),
        ];
        // Encode identity components separately: equal event contents and equal
        // producer-local IDs from different producers remain distinct. Hex is
        // injective over UTF-8 bytes, and ':' cannot occur inside a component.
        let identity = "concat(hex(`tenant`), ':', hex(`producer`), ':', hex(`occurrence_id`))";
        let invalid = format!(
            "isNull(`tenant`) OR empty(ifNull(`tenant`, '')) OR length(ifNull(`tenant`, '')) > 128 \
             OR isNull(`producer`) OR empty(ifNull(`producer`, '')) OR length(ifNull(`producer`, '')) > 128 \
             OR isNull(`occurrence_id`) OR empty(ifNull(`occurrence_id`, '')) OR length(ifNull(`occurrence_id`, '')) > 128 \
             OR ifNull(tupleElement(tupleElement(`document`, 'event'), 'dataset') != {}, true) \
             OR ifNull(tupleElement(tupleElement(`document`, 'event'), 'id') != `occurrence_id`, true)",
            str_literal(dataset)
        );
        let mut expressions = vec![
            "accurateCast(`tenant`, 'String') AS `tenant`".into(),
            format!(
                "arrayElement([{identity}], 1 + throwIf({invalid}, 'RSigma: invalid ECSpect publication identity')) AS `event_id`"
            ),
            format!(
                "{} AS `ts`",
                clock_value(layout, "tupleElement(`document`, '@timestamp')")?
            ),
        ];
        let mut hash = Sha256::new();
        hash.update(b"rsigma.ecspect.scalar-projection.v1\0");
        hash.update(schema_id);
        let mut sql_bytes = expressions.iter().map(String::len).sum::<usize>();
        for (name, path) in selected {
            let node = resolve(layout, path)?;
            let scalar = match kind(node)? {
                "string" | "timestamp_ns" => "String",
                "bool" => "Bool",
                "int64" => "Int64",
                "uint64" | "uint64_decimal" => "UInt64",
                "float64" => "Float64",
                _ => return Err(ProjectionError::Field),
            };
            let ty = format!("Nullable({scalar})");
            let expression = expression(path);
            let expression = if kind(node)? == "timestamp_ns" {
                timestamp::logical(
                    &expression,
                    &format!(
                        "if(isNull(tupleElement({expression},'instant')) AND isNull(tupleElement({expression},'original')),0,2)"
                    ),
                )
            } else {
                expression
            };
            expressions.push(format!(
                "accurateCast({expression}, {}) AS {}",
                str_literal(&ty),
                quote_ident(name)?
            ));
            sql_bytes = sql_bytes
                .checked_add(expressions.last().map_or(0, String::len))
                .ok_or(ProjectionError::Limit)?;
            // Reserve space for separators and two independently quoted names.
            if sql_bytes > MAX_SQL - 1024 {
                return Err(ProjectionError::Limit);
            }
            columns.push((name.to_owned(), ty));
            // Unambiguous bounded mapping encoding; no second descriptor copy.
            hash.update(serde_json::to_vec(&(name, path))?);
            hash.update([0]);
        }
        Ok(Self {
            dataset: dataset.to_owned(),
            id: hash.finalize().into(),
            columns,
            expressions,
            contract: None,
            native: None,
        })
    }

    pub fn dataset(&self) -> &str {
        &self.dataset
    }
    pub fn id(&self) -> &[u8; 32] {
        &self.id
    }
    pub fn columns(&self) -> &[(String, String)] {
        &self.columns
    }

    /// Read from the host-selected table. This does not pin its snapshot, set
    /// tenant grants, create a table or schedule materialization.
    pub fn select(&self, database: &str, table: &str) -> Result<String, ProjectionError> {
        identifier(database)?;
        identifier(table)?;
        self.select_relation(&format!(
            "{}.{}",
            quote_ident(database)?,
            quote_ident(table)?
        ))
    }

    // Only source preparation constructs these relations from quoted identifiers.
    pub(in crate::source) fn select_relation(
        &self,
        relation: &str,
    ) -> Result<String, ProjectionError> {
        if let Some(native) = &self.native {
            return native.select(relation, &self.columns);
        }
        if let Some(contract) = &self.contract {
            return contract.select(relation, &self.columns);
        }
        Ok(format!(
            "SELECT {} FROM {relation}",
            self.expressions.join(", ")
        ))
    }
}

fn kind(node: &Value) -> Result<&str, ProjectionError> {
    node.get("type")
        .and_then(Value::as_str)
        .ok_or(ProjectionError::Field)
}

fn resolve<'a>(mut node: &'a Value, path: &[&str]) -> Result<&'a Value, ProjectionError> {
    if path.is_empty() || path.len() > 16 {
        return Err(ProjectionError::Field);
    }
    for component in path {
        identifier(component)?;
        if component.contains('.') || kind(node)? != "object" {
            return Err(ProjectionError::Field);
        }
        node = node
            .get("properties")
            .and_then(|v| v.get(*component))
            .ok_or(ProjectionError::Field)?;
    }
    Ok(node)
}

fn expression(path: &[&str]) -> String {
    path.iter().fold("`document`".into(), |sql, component| {
        format!("tupleElement({sql}, {})", str_literal(component))
    })
}

fn clock_value(layout: &Value, raw: &str) -> Result<String, ProjectionError> {
    match kind(resolve(layout, &["@timestamp"])?)? {
        "string" => Ok(timestamp_value(raw)),
        "timestamp_ns" => Ok(timestamp::clock(raw)),
        _ => Err(ProjectionError::Descriptor),
    }
}

fn timestamp_value(raw: &str) -> String {
    let parsed = format!("parseDateTime64BestEffortOrNull({raw}, 6, 'UTC')");
    // Reject precision loss, noncanonical UTC input, invalid dates normalized by
    // the engine, and missing timestamps. No OrNull filter can hide a bad row.
    let pattern =
        str_literal("^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\\.[0-9]{1,6})?Z$");
    format!(
        "arrayElement([assumeNotNull({parsed})], 1 + throwIf(\
        isNull({parsed}) OR NOT ifNull(match({raw}, {pattern}), false) \
        OR ifNull(formatDateTime({parsed}, '%Y-%m-%dT%H:%i:%S', 'UTC') != substring({raw}, 1, 19), true), \
        'RSigma: invalid ECSpect microsecond timestamp'))"
    )
}
