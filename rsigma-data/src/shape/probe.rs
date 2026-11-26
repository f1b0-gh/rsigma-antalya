//! Match original values without allocating projected alternatives. Probe work
//! shares the canonical budget and visits all children of a compatible container.
use super::{View, charge};
use crate::{Error, Result, ScalarType};
use serde_json::Value;

pub(super) fn select(
    value: &Value,
    shape: View<'_>,
    field: &str,
    budget: &mut usize,
) -> Result<usize> {
    let mut selected = 0;
    let mut matched = 0;
    for (index, alternative) in shape.alternatives.iter().enumerate() {
        if accepts(Some(value), alternative.into(), budget)? {
            selected = index;
            matched += 1;
        }
    }
    if matched != 1 {
        return Err(Error::Union {
            field: field.into(),
            matched,
        });
    }
    Ok(selected)
}

fn accepts(value: Option<&Value>, shape: View<'_>, budget: &mut usize) -> Result<bool> {
    charge(budget, 16)?;
    let value = match value {
        None => return Ok(shape.optional),
        Some(Value::Null) => return Ok(shape.nullable),
        Some(value) => value,
    };
    if shape.is_array() || (shape.scalar_or_array && value.is_array()) {
        let Some(items) = value.as_array() else {
            return Ok(false);
        };
        if shape.kind == ScalarType::Tuple {
            if items.len() != shape.elements.len() {
                return Ok(false);
            }
            let mut valid = true;
            for (item, element) in items.iter().zip(shape.elements) {
                valid &= accepts(Some(item), element.into(), budget)?;
            }
            return Ok(valid);
        }
        if items.len() > 4096 {
            return Ok(false);
        }
        let member = shape.member();
        let mut valid = true;
        for item in items {
            valid &= accepts(Some(item), member, budget)?;
        }
        return Ok(valid);
    }
    Ok(match shape.kind {
        ScalarType::String => value.is_string(),
        ScalarType::Bool => value.is_boolean(),
        ScalarType::Int64 => value.as_i64().is_some(),
        ScalarType::UInt64 => value.as_u64().is_some(),
        ScalarType::Float64 => value.is_f64() && value.as_f64().is_some_and(f64::is_finite),
        ScalarType::Number => value.is_number(),
        ScalarType::Object => {
            let Some(object) = value.as_object() else {
                return Ok(false);
            };
            let mut valid = true;
            for (name, child) in shape.properties {
                valid &= accepts(object.get(name), child.into(), budget)?;
            }
            valid
        }
        ScalarType::Union => {
            let mut matched = 0;
            for alternative in shape.alternatives {
                matched += usize::from(accepts(Some(value), alternative.into(), budget)?);
            }
            matched == 1
        }
        ScalarType::Array | ScalarType::Tuple => false,
    })
}
