//! SQL-only equivalent of typed projection and physical row construction.
use crate::{Contract, Error, Result, ScalarType};
use rsigma_convert::backends::clickhouse::{JsonProjectionMode, str_literal};

/// One evaluated tuple and its ordered physical columns.
/// Use short_circuit_function_evaluation=disable and
/// output_format_json_quote_64bit_integers=0 when executing the expression.
pub struct SqlProjection {
    columns: Vec<(String, String)>,
    expression: String,
}
impl SqlProjection {
    pub fn columns(&self) -> &[(String, String)] {
        &self.columns
    }
    pub fn expression(&self) -> &str {
        &self.expression
    }
}
impl Contract {
    /// Compile original event JSON in a required String column into a tuple
    /// matching `native_row`. This validates rows; it does not attest source
    /// admission, metadata provenance or rule compatibility.
    ///
    /// # Errors
    /// Rejects invalid SQL identifiers or unsupported generated schema shapes.
    /// Invalid rows, values and exceeded budgets are rejected by the SQL engine.
    pub fn sql_projection(&self, column: &str) -> Result<SqlProjection> {
        let schema = crate::tagged_json::schema(self);
        let paths = self
            .fields()
            .iter()
            .map(|(n, f)| (n.clone(), f.path.clone()))
            .collect();
        let mode = if self.tagged_json_column().is_some() {
            JsonProjectionMode::Tagged
        } else if self.json_string_column().is_some() {
            JsonProjectionMode::Logical
        } else {
            JsonProjectionMode::Flat
        };
        let encoded = schema.project_column(column, &paths, mode)?;
        if let Some(name) = self.tagged_json_column().or(self.json_string_column()) {
            return Ok(SqlProjection {
                columns: vec![(name.into(), "String".into())],
                expression: format!("tuple({encoded})"),
            });
        }
        let mut columns = Vec::new();
        let mut values = Vec::new();
        for (name, field) in self.fields() {
            let key = format!(
                "k{}",
                name.bytes().map(|b| format!("{b:02x}")).collect::<String>()
            );
            let node = format!(
                "JSONExtractRaw(__rsigma_projected_envelope,'o',{})",
                str_literal(&key)
            );
            let state = "JSONExtractUInt(__rsigma_projected_cell,'t')";
            let typed = if field.array {
                let member = scalar("__rsigma_projected_member", field.kind)?;
                let member = if field.element_nullable {
                    format!(
                        "if(JSONExtractUInt(__rsigma_projected_member,'t')=1,CAST(NULL,{}),{member})",
                        str_literal(&format!("Nullable({})", field.kind.sql()))
                    )
                } else {
                    member
                };
                let array = format!(
                    "arrayMap(__rsigma_projected_member -> {member},JSONExtractArrayRaw(__rsigma_projected_cell,'a'))"
                );
                if field.state_column.is_none() {
                    format!(
                        "if(throwIf({state} IN (0,1),'RSigma: flat array cannot represent missing or null')=0,{array},CAST([],{}))",
                        str_literal(&field.sql_type())
                    )
                } else {
                    array
                }
            } else {
                let value = scalar("__rsigma_projected_cell", field.kind)?;
                if field.optional || field.nullable {
                    format!(
                        "if({state} IN (0,1),CAST(NULL,{}),{value})",
                        str_literal(&field.sql_type())
                    )
                } else {
                    value
                }
            };
            let typed = format!("accurateCast({typed},{})", str_literal(&field.sql_type()));
            values.push(bind("__rsigma_projected_cell", &node, &typed));
            columns.push((field.column.clone(), field.sql_type()));
            if let Some(name) = &field.state_column {
                values.push(bind(
                    "__rsigma_projected_cell",
                    &node,
                    &format!("toUInt8(if({state}<2,{state},2))"),
                ));
                columns.push((name.clone(), "UInt8".into()));
            }
        }
        Ok(SqlProjection {
            columns,
            expression: bind(
                "__rsigma_projected_envelope",
                &encoded,
                &format!("tuple({})", values.join(",")),
            ),
        })
    }
}
fn bind(name: &str, value: &str, body: &str) -> String {
    format!("arrayElement(arrayMap({name} -> {body},[{value}]),1)")
}
fn scalar(node: &str, kind: ScalarType) -> Result<String> {
    Ok(match kind {
        ScalarType::String => format!("substring(JSONExtractString({node},'s'),3)"),
        ScalarType::Bool => format!("JSONExtractBool({node},'b')"),
        ScalarType::Int64 => format!("JSONExtractInt({node},'i')"),
        ScalarType::UInt64 => format!("JSONExtractUInt({node},'u')"),
        ScalarType::Float64 => format!("reinterpretAsFloat64(JSONExtractUInt({node},'f'))"),
        ScalarType::Number
        | ScalarType::Object
        | ScalarType::Array
        | ScalarType::Tuple
        | ScalarType::Union => {
            return Err(Error::Contract);
        }
    })
}
