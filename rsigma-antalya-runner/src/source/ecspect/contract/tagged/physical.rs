//! Type validation when an empty logical tuple selects no physical members.
use super::{
    ProjectionError, Value, kind, list, object, original, sql_budget, storage::Storage,
    str_literal, tree, tuple,
};

pub(super) fn types(
    layout: &Value,
    value: &str,
    out: &mut Vec<String>,
    depth: usize,
) -> Result<(), ProjectionError> {
    types_with(layout, value, out, depth, &Storage::default())
}
pub(super) fn types_with(
    layout: &Value,
    value: &str,
    out: &mut Vec<String>,
    depth: usize,
    storage: &Storage,
) -> Result<(), ProjectionError> {
    if depth > 16 {
        return Err(ProjectionError::Limit);
    }
    match kind(layout)? {
        "list" => {
            out.extend(tuple::types(layout, value)?);
            types_with(
                layout.get("items").ok_or(ProjectionError::Field)?,
                &format!("arrayElement({value},1)"),
                out,
                depth + 1,
                storage,
            )?;
        }
        "tuple" => {
            out.extend(tuple::types(layout, value)?);
            for index in 0..tuple::slots(layout)?.len() {
                let (child, value) = tuple::element(layout, value, index)?;
                types_with(child, &value, out, depth + 1, storage)?;
            }
            if let Some(tail) = layout.get("tail") {
                types_with(
                    tail,
                    &format!("arrayElement({},1)", tuple::field(value, "tail")),
                    out,
                    depth + 1,
                    storage,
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
                let fields = if kind(layout)? == "mixed_object" {
                    tuple::field(value, "fields")
                } else {
                    value.to_owned()
                };
                out.push(format!(
                    "arraySort(tupleNames({fields}))!=arraySort({})",
                    list(&properties.keys().cloned().collect::<Vec<_>>())
                ));
                for (key, child) in properties {
                    let property = object::property(layout, value, key)?;
                    types_with(child, &property.value, out, depth + 1, storage)?;
                }
            }
            if kind(layout)? != "object" {
                let entries = if kind(layout)? == "map" {
                    value.to_owned()
                } else {
                    tuple::field(value, "extras")
                };
                types_with(
                    layout.get("values").ok_or(ProjectionError::Field)?,
                    &format!("tupleElement(arrayElement({entries},1),'value')"),
                    out,
                    depth + 1,
                    storage,
                )?;
            }
        }
        "variant" => {
            let (arms, compact) = original::arms(layout)?;
            let mut names = Vec::new();
            if !compact {
                names.push("tag".to_owned());
                out.push(format!(
                    "toTypeName({}) NOT IN ('String','Nullable(String)')",
                    tuple::field(value, "tag")
                ));
            }
            for (name, arm) in arms {
                let key = if compact { kind(arm)? } else { name };
                names.push(key.to_owned());
                types_with(arm, &tuple::field(value, key), out, depth + 1, storage)?;
            }
            out.push(format!(
                "arraySort(tupleNames({value}))!=arraySort({})",
                list(&names)
            ));
        }
        "timestamp_ns" => out.push(super::super::super::timestamp::type_invalid(value)),
        "tree" => {
            if storage.policy(layout)?.is_some() {
                out.push(format!(
                    "toTypeName({value}) NOT IN ('Int64','Nullable(Int64)')"
                ));
            } else {
                tree::types(layout, value, out)?;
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
