//! Native JSON cannot retain missing/null/empty containers or mixed numeric
//! arrays directly. Encode states and scalar types as non-null object members.
//! Hex keys keep literal dots and percent escapes distinct in native paths.
use crate::{CanonicalEvent, Cell, Error, Result, TypedValue};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(crate) fn schema(
    contract: &crate::Contract,
) -> rsigma_convert::backends::clickhouse::TaggedJsonSchema {
    use crate::{ScalarType, shape::View};
    use rsigma_convert::backends::clickhouse::{TaggedJsonField, TaggedJsonKind, TaggedJsonSchema};
    fn field(shape: View<'_>) -> TaggedJsonField {
        TaggedJsonField {
            alternatives: shape.alternatives.iter().map(|s| field(s.into())).collect(),
            items: shape.items.map(|item| Box::new(field(item.into()))),
            elements: shape
                .elements
                .iter()
                .map(|item| field(item.into()))
                .collect(),
            kind: match shape.kind {
                ScalarType::String => TaggedJsonKind::String,
                ScalarType::Bool => TaggedJsonKind::Bool,
                ScalarType::Int64 => TaggedJsonKind::Int64,
                ScalarType::UInt64 => TaggedJsonKind::UInt64,
                ScalarType::Float64 => TaggedJsonKind::Float64,
                ScalarType::Number => TaggedJsonKind::Number,
                ScalarType::Object => TaggedJsonKind::Object,
                ScalarType::Array => TaggedJsonKind::Array,
                ScalarType::Tuple => TaggedJsonKind::Tuple,
                ScalarType::Union => TaggedJsonKind::Union,
            },
            array: shape.array,
            scalar_or_array: shape.scalar_or_array,
            optional: shape.optional,
            nullable: shape.nullable,
            element_nullable: shape.element_nullable,
            properties: shape
                .properties
                .iter()
                .map(|(name, shape)| (name.clone(), field(shape.into())))
                .collect(),
        }
    }
    TaggedJsonSchema {
        contract_id: contract.id(),
        fields: contract
            .fields()
            .iter()
            .map(|(name, shape)| (name.clone(), field(shape.into())))
            .collect(),
    }
}

fn key(name: &str) -> String {
    let mut encoded = String::with_capacity(1 + name.len() * 2);
    encoded.push('k');
    for byte in name.bytes() {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 15)]));
    }
    encoded
}

fn object(fields: &BTreeMap<String, Cell>) -> Value {
    Value::Object(
        fields
            .iter()
            .map(|(name, cell)| (key(name), node(cell)))
            .collect(),
    )
}

fn node(cell: &Cell) -> Value {
    match cell {
        Cell::Missing => json!({"t":0}),
        Cell::Null => json!({"t":1}),
        Cell::Value(value) => value_node(value),
    }
}

fn value_node(value: &TypedValue) -> Value {
    match value {
        // Prevent native inference from changing date-looking strings.
        TypedValue::String(value) => json!({"t":2,"s":format!("s:{value}")}),
        TypedValue::Int64(value) => json!({"t":3,"i":value}),
        TypedValue::UInt64(value) => json!({"t":4,"u":value}),
        // JSON-to-JSON casts can serialize/reparse decimal values, erasing
        // negative zero and whole-float types. Native unsigned bits survive.
        TypedValue::Float64(value) => json!({"t":5,"f":value.to_bits()}),
        TypedValue::Object(fields) => json!({"t":6,"o":object(fields)}),
        TypedValue::Array(values) => json!({"t":7,"a":values.iter().map(|value| {
            value.as_ref().map_or_else(|| json!({"t":1}), value_node)
        }).collect::<Vec<_>>()}),
        TypedValue::Union { alternative, value } => {
            json!({"t":9,"i":format!("u:{alternative}"),"v":value_node(value)})
        }
        TypedValue::Bool(value) => json!({"t":8,"b":value}),
    }
}

pub(crate) fn row(column: &str, event: &CanonicalEvent) -> Result<Value> {
    let payload = json!({"v":1,"c":event.contract_id(),"o":object(event.fields())});
    if serde_json::to_vec(&payload)?.len() > 1024 * 1024 {
        return Err(Error::Limit);
    }
    Ok(json!({column:payload}))
}
