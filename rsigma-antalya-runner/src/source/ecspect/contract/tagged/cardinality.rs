//! Physical scalar/list wrappers and logical cardinality are independent.
use super::{ProjectionError, ScalarType, Shape, Value, kind};

pub(super) fn sequence(layout: &Value) -> Result<bool, ProjectionError> {
    Ok(matches!(kind(layout)?, "list" | "tuple"))
}

pub(super) fn wrapped(layout: &Value, shape: &Shape) -> Result<bool, ProjectionError> {
    if kind(layout)? != "list" {
        return Ok(false);
    }
    let enabled = match layout.get("scalar_or_list") {
        None => false,
        Some(Value::Bool(value)) => *value,
        Some(_) => return Err(ProjectionError::Field),
    };
    if enabled && sequence(layout.get("items").ok_or(ProjectionError::Field)?)? {
        return Err(ProjectionError::Field);
    }
    Ok(enabled
        && !shape.array
        && !matches!(
            shape.kind,
            ScalarType::Array | ScalarType::Tuple | ScalarType::Union
        ))
}

#[derive(Clone, Copy)]
pub(super) struct Presence<'a> {
    pub ancestor_missing: &'a str,
    pub physical_present: &'a str,
    /// The outer scalar/list wrapper consumed this node's exact scalar marker.
    /// Descendant markers are handled independently by their own nodes.
    pub scalar_consumed: &'a str,
}

#[derive(Clone, Copy)]
pub(super) struct Path<'a> {
    pub parent: &'a str,
    pub prefix: &'a str,
    pub scalar: &'a str,
}
