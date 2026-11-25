//! Type validation when an empty logical tuple selects no physical members.
use super::{ProjectionError, Value, kind, object, sql_budget, str_literal, tuple};

pub(super) fn types(
    layout: &Value,
    value: &str,
    out: &mut Vec<String>,
    depth: usize,
) -> Result<(), ProjectionError> {
    if depth > 16 {
        return Err(ProjectionError::Limit);
    }
    match kind(layout)? {
        "list" => {
            out.extend(tuple::types(layout, value)?);
            types(
                layout.get("items").ok_or(ProjectionError::Field)?,
                &format!("arrayElement({value},1)"),
                out,
                depth + 1,
            )?;
        }
        "tuple" => {
            out.extend(tuple::types(layout, value)?);
            for index in 0..tuple::slots(layout)?.len() {
                let (child, value) = tuple::element(layout, value, index)?;
                types(child, &value, out, depth + 1)?;
            }
            if let Some(tail) = layout.get("tail") {
                types(
                    tail,
                    &format!("arrayElement({},1)", tuple::field(value, "tail")),
                    out,
                    depth + 1,
                )?;
            }
        }
        "object" | "mixed_object" | "map" => {
            out.extend(object::types(layout, value)?);
            if kind(layout)? != "map" {
                let properties = layout
                    .get("properties")
                    .and_then(Value::as_object)
                    .ok_or(ProjectionError::Field)?;
                for (key, child) in properties {
                    let property = object::property(layout, value, key)?;
                    types(child, &property.value, out, depth + 1)?;
                }
            }
            if kind(layout)? != "object" {
                let entries = if kind(layout)? == "map" {
                    value.to_owned()
                } else {
                    tuple::field(value, "extras")
                };
                types(
                    layout.get("values").ok_or(ProjectionError::Field)?,
                    &format!("tupleElement(arrayElement({entries},1),'value')"),
                    out,
                    depth + 1,
                )?;
            }
        }
        scalar => {
            let ty = match scalar {
                "string" => "String",
                "bool" => "Bool",
                "int64" => "Int64",
                "uint64" => "UInt64",
                "uint64_decimal" => "Decimal(20, 0)",
                "float64" => "Float64",
                _ => return Err(ProjectionError::Field),
            };
            out.push(format!(
                "toTypeName({value}) NOT IN ({},{})",
                str_literal(ty),
                str_literal(&format!("Nullable({ty})"))
            ));
        }
    }
    sql_budget(out)
}
