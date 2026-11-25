//! The retained SDK stores positional values in fixed slots and an optional tail.
use super::{ProjectionError, Value, joined, kind, list, physical_empty, str_literal};

fn slots(layout: &Value) -> Result<&[Value], ProjectionError> {
    if kind(layout)? != "tuple" {
        return Err(ProjectionError::Field);
    }
    layout
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(ProjectionError::Field)
}
fn field(value: &str, name: &str) -> String {
    format!("tupleElement({value},{})", str_literal(name))
}
pub(super) fn element<'a>(
    layout: &'a Value,
    value: &str,
    index: usize,
) -> Result<(&'a Value, String), ProjectionError> {
    let slots = slots(layout)?;
    if let Some(slot) = slots.get(index) {
        Ok((slot, field(value, &format!("slot_{index}"))))
    } else {
        Ok((
            layout.get("tail").ok_or(ProjectionError::Field)?,
            format!(
                "arrayElement({},{})",
                field(value, "tail"),
                index - slots.len() + 1
            ),
        ))
    }
}
pub(super) fn types(layout: &Value, value: &str) -> Result<Vec<String>, ProjectionError> {
    let slots = slots(layout)?;
    let mut names = vec!["length".to_owned()];
    names.extend((0..slots.len()).map(|i| format!("slot_{i}")));
    let mut checks = vec![
        format!("NOT startsWith(toTypeName({value}),'Tuple(')"),
        format!(
            "toTypeName({}) NOT IN ('Int64','Nullable(Int64)')",
            field(value, "length")
        ),
    ];
    if layout.get("tail").is_some() {
        names.push("tail".into());
        checks.push(format!(
            "NOT startsWith(toTypeName({}),'Array(')",
            field(value, "tail")
        ));
    }
    checks.push(format!(
        "arraySort(tupleNames({value})) != arraySort({})",
        list(&names)
    ));
    Ok(checks)
}
pub(super) fn empty(layout: &Value, value: &str, depth: usize) -> Result<String, ProjectionError> {
    // A flattened nullable parent can expose the nonnullable length leaf as zero.
    let mut checks = vec![format!("ifNull({},0)=0", field(value, "length"))];
    for (index, slot) in slots(layout)?.iter().enumerate() {
        checks.push(physical_empty(
            slot,
            &field(value, &format!("slot_{index}")),
            depth + 1,
        )?);
    }
    if layout.get("tail").is_some() {
        checks.push(format!("empty({})", field(value, "tail")));
    }
    Ok(joined(&checks, " AND ", "true"))
}
pub(super) fn guards(
    layout: &Value,
    value: &str,
    length: usize,
) -> Result<Vec<String>, ProjectionError> {
    let slots = slots(layout)?;
    let size = field(value, "length");
    let mut checks = vec![format!("isNull({size}) OR ifNull({size},-1)!={length}")];
    // Canonical tuples have a fixed logical length. Extra physical slots are
    // valid only as unused null placeholders, never hidden payload.
    for (index, slot) in slots.iter().enumerate().skip(length) {
        checks.push(format!(
            "NOT ({})",
            physical_empty(slot, &field(value, &format!("slot_{index}")), 0)?
        ));
    }
    if layout.get("tail").is_some() {
        checks.push(format!(
            "length({})!={}",
            field(value, "tail"),
            length.saturating_sub(slots.len())
        ));
    } else if length > slots.len() {
        return Err(ProjectionError::Field);
    }
    Ok(checks)
}
