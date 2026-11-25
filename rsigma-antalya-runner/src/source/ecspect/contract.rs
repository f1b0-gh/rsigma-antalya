//! Scalar values and presence decoded from the retained ECSpect storage recipe.
use super::{MAX_SQL, Projection, ProjectionError, kind, resolve, timestamp_value};
use rsigma_convert::backends::clickhouse::{quote_ident, str_literal};
use rsigma_data::{Contract, ScalarType};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

const INPUT: &str = "__rsigma_ecspect_input";
pub(super) struct ContractProjection {
    pub(super) id: String,
    values: Vec<String>,
    invalid: String,
}
fn raw(name: &str) -> String {
    format!("{INPUT}.`{name}`")
}
fn path_expression(path: &[&str]) -> String {
    path.iter().fold(raw("document"), |sql, key| {
        format!("tupleElement({sql}, {})", str_literal(key))
    })
}
fn pointers(path: &[&str]) -> Vec<String> {
    let mut result = vec![String::new()];
    let mut current = String::new();
    for part in path {
        current.push('/');
        current.push_str(&part.replace('~', "~0").replace('/', "~1"));
        result.push(current.clone());
    }
    result
}
fn list(values: &[String]) -> String {
    format!(
        "[{}]",
        values
            .iter()
            .map(|v| str_literal(v))
            .collect::<Vec<_>>()
            .join(",")
    )
}

impl Projection {
    /// Compile scalar contract fields with exact physical types and presence
    /// sidecars. The host must retain validated SDK publication provenance.
    ///
    /// # Errors
    /// Rejects descriptor/contract disagreement, unsupported shapes, duplicate
    /// output names and projections exceeding the existing source/SQL bounds.
    pub fn compile_contract(
        descriptor: &[u8],
        schema_id: [u8; 32],
        contract: &Contract,
    ) -> Result<Self, ProjectionError> {
        let mut projection = Self::compile(descriptor, schema_id, &[])?;
        if contract.dataset() != projection.dataset
            || contract.json_string_column().is_some()
            || contract.tagged_json_column().is_some()
        {
            return Err(ProjectionError::Descriptor);
        }
        let descriptor: Value = serde_json::from_slice(descriptor)?;
        let layout = descriptor
            .get("layout")
            .ok_or(ProjectionError::Descriptor)?;
        let tenant = raw("tenant");
        let producer = raw("producer");
        let occurrence = raw("occurrence_id");
        let timestamp = path_expression(&["@timestamp"]);
        let mut values = vec![
            format!("accurateCast({tenant}, 'String')"),
            format!("concat(hex({tenant}), ':', hex({producer}), ':', hex({occurrence}))"),
            timestamp_value(&timestamp),
        ];
        let mut invalid = Vec::new();
        for name in ["tenant", "producer", "occurrence_id"] {
            let value = raw(name);
            invalid.push(format!(
                "isNull({value}) OR empty(ifNull({value},'')) OR length(ifNull({value},'')) > 128"
            ));
        }
        invalid.push(format!(
            "ifNull({} != {}, true) OR ifNull({} != {occurrence},true)",
            path_expression(&["event", "dataset"]),
            str_literal(contract.dataset()),
            path_expression(&["event", "id"])
        ));
        let nulls = raw("null_paths");
        let absents = raw("absent_paths");
        let scalars = raw("scalar_paths");
        for side in [&nulls, &absents, &scalars] {
            invalid.push(format!("toTypeName({side}) != 'Array(String)' OR length(arrayDistinct({side})) != length({side}) OR has({side},'')"));
        }
        invalid.push(format!("hasAny({nulls},{absents})"));
        // Identity and clock paths are always selected by the adapter, even
        // when no Sigma field declares them. They cannot be absent, null or
        // scalar-wrapped lists, and their scalar leaves have no descendants.
        let mandatory = "['/@timestamp','/event','/event/id','/event/dataset']";
        let markers = format!("arrayConcat({nulls},{absents},{scalars})");
        invalid.push(format!("hasAny({markers},{mandatory})"));
        for path in ["/@timestamp/", "/event/id/", "/event/dataset/"] {
            invalid.push(format!(
                "arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{}),{markers})",
                str_literal(path)
            ));
        }
        let mut names: BTreeSet<String> =
            projection.columns.iter().map(|(n, _)| n.clone()).collect();
        for field in contract.fields().values() {
            if field.array || field.kind == ScalarType::Object {
                return Err(ProjectionError::Field);
            }
            let path: Vec<_> = field.path.iter().map(String::as_str).collect();
            let physical = kind(resolve(layout, &path)?)?;
            let sql_type = match (physical, field.kind) {
                ("string", ScalarType::String) => "String",
                ("bool", ScalarType::Bool) => "Bool",
                ("int64", ScalarType::Int64) => "Int64",
                ("uint64", ScalarType::UInt64) => "UInt64",
                ("uint64_decimal", ScalarType::UInt64) => "Decimal(20, 0)",
                ("float64", ScalarType::Float64) => "Float64",
                _ => return Err(ProjectionError::Field),
            };
            if !names.insert(field.column.clone()) {
                return Err(ProjectionError::Column);
            }
            let value = path_expression(&path);
            let pointers = pointers(&path);
            let (leaf, ancestors) = pointers.split_last().ok_or(ProjectionError::Field)?;
            let leaf_sql = str_literal(leaf);
            let ancestry = list(ancestors);
            let ancestor_absent =
                format!("hasAny({nulls},{ancestry}) OR hasAny({absents},{ancestry})");
            let state = format!(
                "toUInt8(multiIf({ancestor_absent} OR has({absents},{leaf_sql}),0,has({nulls},{leaf_sql}),1,2))"
            );
            invalid.push(format!(
                "toTypeName({value}) NOT IN ({}, {})",
                str_literal(sql_type),
                str_literal(&format!("Nullable({sql_type})"))
            ));
            invalid.push(format!("isNull({value}) != ({state} != 2)"));
            invalid.push(format!("hasAny({scalars},{}) OR arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{}), arrayConcat({nulls},{absents},{scalars}))",list(&pointers),str_literal(&format!("{leaf}/"))));
            // A marker at an ancestor excludes every marker below that ancestor.
            for ancestor in ancestors.iter().filter(|p| !p.is_empty()) {
                let ancestor_sql = str_literal(ancestor);
                invalid.push(format!("(has({nulls},{ancestor_sql}) OR has({absents},{ancestor_sql})) AND arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{}),arrayConcat({nulls},{absents},{scalars}))",str_literal(&format!("{ancestor}/"))));
            }
            if !field.optional {
                invalid.push(format!("{state} = 0"));
            }
            if !field.nullable {
                invalid.push(format!("{state} = 1"));
            }
            if field.kind == ScalarType::Float64 {
                invalid.push(format!("ifNull(NOT isFinite({value}),false)"));
            }
            if physical == "uint64_decimal" {
                invalid.push(format!(
                    "ifNull({value} < 0 OR {value} > toDecimal128('18446744073709551615',0),false)"
                ));
            }
            projection
                .columns
                .push((field.column.clone(), field.sql_type()));
            values.push(format!(
                "accurateCast({value},{})",
                str_literal(&field.sql_type())
            ));
            if let Some(name) = &field.state_column {
                if !names.insert(name.clone()) {
                    return Err(ProjectionError::Column);
                }
                projection.columns.push((name.clone(), "UInt8".into()));
                values.push(state);
            }
        }
        if projection.columns.len() > 64 {
            return Err(ProjectionError::Limit);
        }
        let id = contract.id();
        let mut hash = Sha256::new();
        hash.update(b"rsigma.ecspect.contract-projection.v1\0");
        hash.update(schema_id);
        hash.update(id.as_bytes());
        projection.id = hash.finalize().into();
        projection.contract = Some(ContractProjection {
            id,
            values,
            invalid: invalid
                .iter()
                .map(|v| format!("({v})"))
                .collect::<Vec<_>>()
                .join(" OR "),
        });
        // Check the generated representation, including quoting and row guards.
        projection.select("placeholder", "placeholder")?;
        Ok(projection)
    }
    pub(in crate::source) fn contract_id(&self) -> Option<&str> {
        self.contract.as_ref().map(|c| c.id.as_str())
    }
}
impl ContractProjection {
    pub(super) fn select(
        &self,
        database: &str,
        table: &str,
        columns: &[(String, String)],
    ) -> Result<String, ProjectionError> {
        let outputs = columns
            .iter()
            .enumerate()
            .map(|(index, (name, _))| {
                Ok(format!(
                    "tupleElement(__rsigma_ecspect_row,{}) AS {}",
                    index + 1,
                    quote_ident(name)?
                ))
            })
            .collect::<Result<Vec<_>, ProjectionError>>()?;
        let sql = format!(
            "WITH arrayElement([tuple({})],1+throwIf({}, 'RSigma: invalid ECSpect contract row')) AS __rsigma_ecspect_row SELECT {} FROM {}.{} AS {INPUT}",
            self.values.join(","),
            self.invalid,
            outputs.join(","),
            quote_ident(database)?,
            quote_ident(table)?
        );
        if sql.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(sql)
    }
}
