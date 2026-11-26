//! The retained SDK stores positional values in fixed slots and an optional tail.
use super::{
    MAX_SQL, ProjectionError, Value, joined, kind, list, physical_empty, physical_empty_with,
    sql_budget, storage::Storage, str_literal,
};

pub(super) fn slots(layout: &Value) -> Result<&[Value], ProjectionError> {
    if kind(layout)? != "tuple" {
        return Err(ProjectionError::Field);
    }
    let slots = layout
        .get("items")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(ProjectionError::Field)?;
    // Even the required physical-name check emits at least nine bytes per
    // slot (quoted "slot_0" plus separator). Reject before allocating guards.
    if slots.len() > MAX_SQL / 9 {
        return Err(ProjectionError::Limit);
    }
    Ok(slots)
}
pub(super) fn field(value: &str, name: &str) -> String {
    format!("tupleElement({value},{})", str_literal(name))
}
pub(super) fn element<'a>(
    layout: &'a Value,
    value: &str,
    index: usize,
) -> Result<(&'a Value, String), ProjectionError> {
    if kind(layout)? == "list" {
        return Ok((
            layout.get("items").ok_or(ProjectionError::Field)?,
            format!("arrayElement({value},{})", index + 1),
        ));
    }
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
    if kind(layout)? == "list" {
        return Ok(vec![format!(
            "NOT startsWith(toTypeName({value}),'Array(')"
        )]);
    }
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
    sql_budget(&checks)?;
    Ok(checks)
}
pub(super) fn empty_with(
    layout: &Value,
    value: &str,
    depth: usize,
    storage: &Storage,
) -> Result<String, ProjectionError> {
    // A flattened nullable parent can expose the nonnullable length leaf as zero.
    let mut checks = vec![format!("ifNull({},0)=0", field(value, "length"))];
    for (index, slot) in slots(layout)?.iter().enumerate() {
        checks.push(physical_empty_with(
            slot,
            &field(value, &format!("slot_{index}")),
            depth + 1,
            storage,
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
    if kind(layout)? == "list" {
        return Ok(vec![format!("length({value})!={length}")]);
    }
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

/// Validate variable logical lengths without allocating a range from that length.
pub(super) fn variable_guards(layout: &Value, value: &str) -> Result<Vec<String>, ProjectionError> {
    variable_guards_with(layout, value, &Storage::default())
}
pub(super) fn variable_guards_with(
    layout: &Value,
    value: &str,
    storage: &Storage,
) -> Result<Vec<String>, ProjectionError> {
    let slots = slots(layout)?;
    let raw_size = field(value, "length");
    // A nullable guard would make the checked row's array index nullable,
    // widening its String carrier and breaking downstream JSON decoding.
    let size = format!("ifNull({raw_size},0)");
    let mut checks = vec![format!("isNull({raw_size}) OR {size}<0 OR {size}>4096")];
    for (index, slot) in slots.iter().enumerate() {
        checks.push(format!(
            "{size}<={index} AND NOT ({})",
            physical_empty_with(slot, &field(value, &format!("slot_{index}")), 0, storage)?
        ));
        sql_budget(&checks)?;
    }
    if layout.get("tail").is_some() {
        checks.push(format!(
            "length({})!=greatest({size}-{},0)",
            field(value, "tail"),
            slots.len()
        ));
    } else {
        checks.push(format!("{size}>{}", slots.len()));
    }
    sql_budget(&checks)?;
    Ok(checks)
}
