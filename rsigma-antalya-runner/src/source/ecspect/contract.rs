//! Contract values and presence decoded from the retained ECSpect storage recipe.
use super::{MAX_SQL, Projection, ProjectionError, clock_value, kind, resolve, timestamp};
use rsigma_convert::backends::clickhouse::{quote_ident, str_literal};
use rsigma_data::{Contract, ScalarType};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

mod tagged;

const INPUT: &str = "__rsigma_ecspect_input";
pub(super) struct ContractProjection {
    pub(super) id: String,
    values: Vec<String>,
    invalid: String,
    tagged: Option<String>,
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
    /// Compile flat scalar/array fields or a version 3 tagged object/list payload,
    /// preserving physical types and presence sidecars. The host must retain
    /// validated SDK publication provenance.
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
        if contract.dataset() != projection.dataset || contract.json_string_column().is_some() {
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
            clock_value(layout, &timestamp)?,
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
            invalid.push(format!("toTypeName({side}) != 'Array(String)' OR length(arrayDistinct({side})) != length({side}) OR arrayExists(__rsigma_marker -> NOT startsWith(__rsigma_marker,'/'),{side})"));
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
        let mut tagged = None;
        if let Some(column) = contract.tagged_json_column() {
            if !names.insert(column.into()) {
                return Err(ProjectionError::Column);
            }
            tagged = Some(tagged::payload(layout, contract)?);
            projection.columns.push((column.into(), "String".into()));
            values.push("tupleElement(__rsigma_ecspect_payload,1)".into());
            invalid.push("tupleElement(__rsigma_ecspect_payload,2)".into());
        } else {
            for field in contract.fields().values() {
                if field.kind == ScalarType::Object {
                    return Err(ProjectionError::Field);
                }
                let path: Vec<_> = field.path.iter().map(String::as_str).collect();
                let node = resolve(layout, &path)?;
                let physical = if field.array {
                    if kind(node)? != "list" {
                        return Err(ProjectionError::Field);
                    }
                    kind(node.get("items").ok_or(ProjectionError::Field)?)?
                } else {
                    kind(node)?
                };
                let sql_type = match (physical, field.kind) {
                    ("string" | "timestamp_ns", ScalarType::String) => "String",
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
                let value = if physical == "timestamp_ns" {
                    let item = if field.array {
                        format!("arrayElement({value},1)")
                    } else {
                        value.clone()
                    };
                    invalid.push(timestamp::type_invalid(&item));
                    if field.array {
                        let item_state = format!(
                            "if(has({nulls},concat({leaf_sql},'/',toString(__rs_ts_index-1))),1,2)"
                        );
                        format!(
                            "arrayMap((__rs_ts_item,__rs_ts_index) -> {},{value},arrayEnumerate({value}))",
                            timestamp::logical("__rs_ts_item", &item_state)
                        )
                    } else {
                        timestamp::logical(&value, &state)
                    }
                } else {
                    value
                };
                if field.array {
                    // Like Contract::native_row, a flat array without a state
                    // column cannot represent absent/null as []. Required,
                    // nonnullable arrays already reject both states below.
                    if field.state_column.is_none() && (field.optional || field.nullable) {
                        invalid.push(format!("{state} != 2"));
                    }
                    array_guards(
                        &mut invalid,
                        &value,
                        &state,
                        leaf,
                        sql_type,
                        field.element_nullable,
                    );
                    // A scalar-or-list storage descriptor may also carry logical
                    // scalars. Those rows cannot satisfy a pure array contract.
                    invalid.push(format!("hasAny({scalars},{})", list(&pointers)));
                } else {
                    invalid.push(format!(
                        "toTypeName({value}) NOT IN ({}, {})",
                        str_literal(sql_type),
                        str_literal(&format!("Nullable({sql_type})"))
                    ));
                    invalid.push(format!("isNull({value}) != ({state} != 2)"));
                    invalid.push(format!("hasAny({scalars},{}) OR arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{}), arrayConcat({nulls},{absents},{scalars}))",list(&pointers),str_literal(&format!("{leaf}/"))));
                }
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
                let scalar = if field.array { "__rsigma_item" } else { &value };
                let numeric_guard = if field.kind == ScalarType::Float64 {
                    Some(format!("ifNull(NOT isFinite({scalar}),false)"))
                } else if physical == "uint64_decimal" {
                    Some(format!(
                        "ifNull({scalar} < 0 OR {scalar} > toDecimal128('18446744073709551615',0),false)"
                    ))
                } else {
                    None
                };
                if let Some(guard) = numeric_guard {
                    invalid.push(if field.array {
                        format!("arrayExists(__rsigma_item -> {guard}, {value})")
                    } else {
                        guard
                    });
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
            tagged,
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
        self.contract
            .as_ref()
            .map(|c| c.id.as_str())
            .or_else(|| self.native.as_ref().and_then(|n| n.contract_id()))
    }
}
impl ContractProjection {
    pub(super) fn select(
        &self,
        relation: &str,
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
        let mut row = format!(
            "arrayElement([tuple({})],1+throwIf({}, 'RSigma: invalid ECSpect contract row'))",
            self.values.join(","),
            self.invalid
        );
        if let Some(tagged) = &self.tagged {
            // Bind value and validation together; duplicating the recursive
            // encoder in both halves amplifies every downstream field read.
            row = format!("arrayElement(arrayMap(__rsigma_ecspect_payload -> {row},[{tagged}]),1)");
        }
        let relation = format!("{relation} AS {INPUT}");
        let outputs = outputs.join(",");
        let sql = if self.tagged.is_some() {
            // A singleton ARRAY JOIN preserves one output per publication and
            // makes the checked row a pipeline column. A scalar WITH alias is
            // inlined into each downstream tagged-field read by the analyzer.
            format!("SELECT {outputs} FROM {relation} ARRAY JOIN [{row}] AS __rsigma_ecspect_row")
        } else {
            format!("WITH {row} AS __rsigma_ecspect_row SELECT {outputs} FROM {relation}")
        };
        if sql.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(sql)
    }
}

// List null bitmaps may be flattened to [] by Parquet/Iceberg readers. Root
// markers retain that distinction; element null bitmaps and indexed markers
// must still agree. Compare canonical pointer strings, never parse/coerce an
// arbitrary marker index ("00", overflow and child paths are invalid).
fn array_guards(
    invalid: &mut Vec<String>,
    value: &str,
    state: &str,
    leaf: &str,
    sql_type: &str,
    nullable_elements: bool,
) {
    let nulls = raw("null_paths");
    let absents = raw("absent_paths");
    let scalars = raw("scalar_paths");
    let prefix = str_literal(&format!("{leaf}/"));
    let indices = format!("arrayEnumerate({value})");
    let path = format!("concat({prefix},toString(__rsigma_index-1))");
    let paths = format!("arrayMap(__rsigma_index -> {path},{indices})");
    invalid.push(format!(
        "toTypeName({value}) NOT IN ({}, {})",
        str_literal(&format!("Array({sql_type})")),
        str_literal(&format!("Array(Nullable({sql_type}))"))
    ));
    invalid.push(format!("({state} != 2) AND notEmpty({value})"));
    invalid.push(format!("arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}),arrayConcat({absents},{scalars}))"));
    invalid.push(format!("arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({paths},__rsigma_marker),{nulls})"));
    invalid.push(format!("arrayExists((__rsigma_item,__rsigma_index) -> isNull(__rsigma_item) != has({nulls},{path}),{value},{indices})"));
    if !nullable_elements {
        invalid.push(format!(
            "arrayExists(__rsigma_item -> isNull(__rsigma_item),{value})"
        ));
    }
}
