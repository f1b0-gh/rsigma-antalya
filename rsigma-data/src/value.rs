use crate::{Contract, Error, Field, Result, ScalarType};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "type", content = "value", rename_all = "snake_case")]
pub enum TypedValue {
    String(String),
    Bool(bool),
    Int64(i64),
    #[serde(rename = "uint64")]
    UInt64(u64),
    Float64(f64),
    Array(Vec<Option<TypedValue>>),
}
impl TypedValue {
    fn json(&self) -> Value {
        match self {
            Self::String(v) => Value::String(v.clone()),
            Self::Bool(v) => Value::Bool(*v),
            Self::Int64(v) => Value::from(*v),
            Self::UInt64(v) => Value::from(*v),
            Self::Float64(v) => Value::from(*v),
            Self::Array(v) => Value::Array(
                v.iter()
                    .map(|v| v.as_ref().map_or(Value::Null, Self::json))
                    .collect(),
            ),
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "state", content = "value", rename_all = "snake_case")]
pub enum Cell {
    Missing,
    Null,
    Value(TypedValue),
}
#[derive(Debug, Clone, Serialize)]
pub struct CanonicalEvent {
    contract_id: String,
    fields: BTreeMap<String, Cell>,
}
impl CanonicalEvent {
    pub fn fields(&self) -> &BTreeMap<String, Cell> {
        &self.fields
    }
    pub fn contract_id(&self) -> &str {
        &self.contract_id
    }
    /// Sigma field names become literal keys, matching JsonEvent's exact-key lookup.
    pub fn to_sigma_json(&self) -> Value {
        Value::Object(
            self.fields
                .iter()
                .filter_map(|(k, c)| match c {
                    Cell::Missing => None,
                    Cell::Null => Some((k.clone(), Value::Null)),
                    Cell::Value(v) => Some((k.clone(), v.json())),
                })
                .collect(),
        )
    }
}
impl Contract {
    /// Parse original JSON numbers without first rounding oversized integers or
    /// using a lossy float parser. Prefer this entry point for ingestion bytes.
    pub fn project_json(&self, bytes: &[u8]) -> Result<CanonicalEvent> {
        if bytes.len() > 4 * 1024 * 1024 {
            return Err(Error::Limit);
        }
        let raw: &serde_json::value::RawValue = serde_json::from_slice(bytes)?;
        self.project(&parse_raw(raw, 0)?)
    }

    /// Project already parsed input. No string/number coercion or array flattening.
    pub fn project(&self, event: &Value) -> Result<CanonicalEvent> {
        if !event.is_object() {
            return Err(Error::Event);
        }
        let mut budget = 0;
        measure(event, 0, &mut budget)?;
        let mut fields = BTreeMap::new();
        let mut projected_budget = 0;
        for (name, f) in self.fields() {
            let bad = || Error::Value {
                field: name.clone(),
            };
            let mut value = Some(event);
            for part in &f.path {
                value = match value {
                    Some(Value::Object(map)) => map.get(part),
                    None | Some(Value::Null) => None,
                    _ => return Err(bad()),
                };
            }
            let cell = match value {
                None if f.optional => Cell::Missing,
                Some(Value::Null) if f.nullable => Cell::Null,
                None | Some(Value::Null) => return Err(bad()),
                Some(v) => {
                    measure(v, 0, &mut projected_budget)?;
                    Cell::Value(typed(v, f).ok_or_else(bad)?)
                }
            };
            fields.insert(name.clone(), cell);
        }
        Ok(CanonicalEvent {
            contract_id: self.id(),
            fields,
        })
    }
    /// Legacy flat-column encoding. Missing/null become SQL NULL for scalar
    /// columns. Qualification must reject operations needing that distinction.
    /// Absent/null arrays cannot be represented and are rejected, never made empty.
    pub fn native_row(&self, event: &CanonicalEvent) -> Result<Value> {
        if event.contract_id != self.id() {
            return Err(Error::Contract);
        }
        let mut row = serde_json::Map::new();
        for (name, field) in self.fields() {
            let cell = event.fields.get(name).ok_or(Error::Contract)?;
            let value = match cell {
                Cell::Missing | Cell::Null if field.array => {
                    return Err(Error::Value {
                        field: name.clone(),
                    });
                }
                Cell::Missing | Cell::Null => Value::Null,
                Cell::Value(v) => v.json(),
            };
            row.insert(field.column.clone(), value);
        }
        Ok(Value::Object(row))
    }
}
fn scalar(v: &Value, t: ScalarType) -> Option<TypedValue> {
    match t {
        ScalarType::String => v.as_str().map(|v| TypedValue::String(v.into())),
        ScalarType::Bool => v.as_bool().map(TypedValue::Bool),
        ScalarType::Int64 => v.as_i64().map(TypedValue::Int64),
        ScalarType::UInt64 => v.as_u64().map(TypedValue::UInt64),
        ScalarType::Float64 if v.is_f64() => v
            .as_f64()
            .filter(|v| v.is_finite())
            .map(TypedValue::Float64),
        _ => None,
    }
}
fn typed(v: &Value, f: &Field) -> Option<TypedValue> {
    if f.array {
        v.as_array()?
            .iter()
            .map(|v| {
                if v.is_null() && f.element_nullable {
                    Some(None)
                } else {
                    scalar(v, f.kind).map(Some)
                }
            })
            .collect::<Option<Vec<_>>>()
            .map(TypedValue::Array)
    } else {
        scalar(v, f.kind)
    }
}
fn measure(v: &Value, depth: usize, budget: &mut usize) -> Result<()> {
    if depth > 32 {
        return Err(Error::Limit);
    }
    *budget = budget.saturating_add(16);
    match v {
        Value::String(s) => *budget = budget.saturating_add(s.len()),
        Value::Array(a) => {
            for v in a {
                measure(v, depth + 1, budget)?;
            }
        }
        Value::Object(m) => {
            for (k, v) in m {
                *budget = budget.saturating_add(k.len());
                measure(v, depth + 1, budget)?;
            }
        }
        _ => {}
    }
    if *budget > 4 * 1024 * 1024 {
        return Err(Error::Limit);
    }
    Ok(())
}

// RawValue keeps numeric lexemes intact. Rust's f64 parser gives correctly
// rounded binary64; integer tokens must fit an integer, never fall back to f64.
fn parse_raw(raw: &serde_json::value::RawValue, depth: usize) -> Result<Value> {
    if depth > 32 {
        return Err(Error::Limit);
    }
    let s = raw.get();
    match s.as_bytes().first() {
        Some(b'{') => {
            let map: BTreeMap<String, &serde_json::value::RawValue> = serde_json::from_str(s)?;
            map.into_iter()
                .map(|(k, v)| Ok((k, parse_raw(v, depth + 1)?)))
                .collect::<Result<serde_json::Map<_, _>>>()
                .map(Value::Object)
        }
        Some(b'[') => {
            let array: Vec<&serde_json::value::RawValue> = serde_json::from_str(s)?;
            array
                .into_iter()
                .map(|v| parse_raw(v, depth + 1))
                .collect::<Result<Vec<_>>>()
                .map(Value::Array)
        }
        Some(b'-' | b'0'..=b'9') => {
            if s.contains(['.', 'e', 'E']) {
                let f: f64 = s.parse().map_err(Error::Float)?;
                serde_json::Number::from_f64(f)
                    .map(Value::Number)
                    .ok_or(Error::NonFiniteNumber)
            } else if s.starts_with('-') {
                s.parse::<i64>().map(Value::from).map_err(Error::Integer)
            } else {
                s.parse::<u64>().map(Value::from).map_err(Error::Integer)
            }
        }
        _ => Ok(serde_json::from_str(s)?),
    }
}
