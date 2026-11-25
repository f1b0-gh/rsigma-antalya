//! Logical property lookup for the SDK's fixed, dictionary and mixed objects.
use super::{ProjectionError, Value, kind, list, pointer_part, raw, str_literal};

pub(super) struct Property<'a> {
    pub layout: &'a Value,
    pub value: String,
    pub present: String,
}

fn member(value: &str, key: &str) -> String {
    format!("tupleElement({value},{})", str_literal(key))
}
fn keys(value: &str) -> String {
    format!("arrayMap(__rsigma_entry -> tupleElement(__rsigma_entry,'key'),{value})")
}
pub(super) fn property<'a>(
    layout: &'a Value,
    value: &str,
    key: &str,
) -> Result<Property<'a>, ProjectionError> {
    match kind(layout)? {
        "object" | "mixed_object"
            if layout.get("properties").and_then(|p| p.get(key)).is_some() =>
        {
            let fields = if kind(layout)? == "mixed_object" {
                member(value, "fields")
            } else {
                value.into()
            };
            Ok(Property {
                layout: layout
                    .get("properties")
                    .and_then(|p| p.get(key))
                    .ok_or(ProjectionError::Field)?,
                value: member(&fields, key),
                present: "true".into(),
            })
        }
        "map" | "mixed_object" => {
            let entries = if kind(layout)? == "mixed_object" {
                member(value, "extras")
            } else {
                value.into()
            };
            let index = format!("indexOf({},{})", keys(&entries), str_literal(key));
            Ok(Property {
                layout: layout.get("values").ok_or(ProjectionError::Field)?,
                value: member(&format!("arrayElement({entries},{index})"), "value"),
                present: format!("{index}>0"),
            })
        }
        _ => Err(ProjectionError::Field),
    }
}

fn entries(layout: &Value, value: &str) -> Result<Option<String>, ProjectionError> {
    Ok(match kind(layout)? {
        "object" => None,
        "map" => Some(value.into()),
        "mixed_object" => Some(member(value, "extras")),
        _ => return Err(ProjectionError::Field),
    })
}
fn declared(layout: &Value) -> Result<Vec<String>, ProjectionError> {
    if kind(layout)? == "map" {
        return Ok(Vec::new());
    }
    Ok(layout
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(ProjectionError::Field)?
        .keys()
        .cloned()
        .collect())
}

pub(super) fn types(layout: &Value, value: &str) -> Result<Vec<String>, ProjectionError> {
    let mut checks = Vec::new();
    if kind(layout)? != "map" {
        checks.push(format!("NOT startsWith(toTypeName({value}),'Tuple(')"));
    }
    if kind(layout)? == "mixed_object" {
        checks.push(format!(
            "NOT startsWith(toTypeName({}),'Tuple(')",
            member(value, "fields")
        ));
    }
    if let Some(entries) = entries(layout, value)? {
        checks.push(format!("NOT startsWith(toTypeName({entries}),'Array(')"));
        checks.push(format!(
            "NOT startsWith(toTypeName(arrayElement({entries},1)),'Tuple(')"
        ));
        checks.push(format!(
            "toTypeName(tupleElement(arrayElement({entries},1),'key')) NOT IN ('String','Nullable(String)')"
        ));
    }
    Ok(checks)
}

pub(super) fn guards(
    layout: &Value,
    value: &str,
    path: &str,
) -> Result<Vec<String>, ProjectionError> {
    let mut checks = Vec::new();
    let declared = declared(layout)?;
    let prefix = format!("concat({path},'/')");
    let mut allowed = list(&declared.iter().map(|k| pointer_part(k)).collect::<Vec<_>>());
    if let Some(entries) = entries(layout, value)? {
        let keys = keys(&entries);
        checks.push(format!(
            "length(arrayDistinct({keys})) != length({entries})"
        ));
        checks.push(format!(
            "arrayExists(__rsigma_key -> isNull(__rsigma_key) OR NOT ifNull(isValidUTF8(__rsigma_key),true),{keys})"
        ));
        if !declared.is_empty() {
            checks.push(format!("hasAny({keys},{})", list(&declared)));
        }
        let escaped = format!(
            "arrayMap(__rsigma_key -> replaceAll(replaceAll(__rsigma_key,'~','~0'),'/','~1'),{keys})"
        );
        // Entries encode existing keys; an absent-key marker cannot accompany
        // one, even if the contract declares the corresponding field optional.
        checks.push(format!(
            "hasAny({},arrayMap(__rsigma_key -> concat({prefix},__rsigma_key),{escaped}))",
            raw("absent_paths")
        ));
        allowed = format!("arrayConcat({allowed},{escaped})");
    }
    let markers = format!(
        "arrayConcat({},{},{})",
        raw("null_paths"),
        raw("absent_paths"),
        raw("scalar_paths")
    );
    let component =
        format!("arrayElement(splitByChar('/',substring(__rsigma_marker,length({path})+2)),1)");
    checks.push(format!("arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({allowed},{component}),{markers})"));
    Ok(checks)
}
