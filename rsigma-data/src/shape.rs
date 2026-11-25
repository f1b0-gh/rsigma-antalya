//! Bounded schemas and typed projection for JSON-text contracts.
use crate::{Cell, Contract, Error, Field, Result, ScalarType, TypedValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Shape {
    #[serde(rename = "type")]
    pub kind: ScalarType,
    #[serde(default)]
    pub array: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scalar_or_array: bool,
    #[serde(default)]
    pub optional: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub element_nullable: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, Shape>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<Shape>>,
}
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    // A path can collect several terminal values without changing their shape.
    collected: bool,
    pub kind: ScalarType,
    pub array: bool,
    pub scalar_or_array: bool,
    pub optional: bool,
    pub nullable: bool,
    pub element_nullable: bool,
    pub properties: &'a BTreeMap<String, Shape>,
    pub items: Option<&'a Shape>,
}
impl<'a> From<&'a Field> for View<'a> {
    fn from(f: &'a Field) -> Self {
        Self {
            collected: false,
            kind: f.kind,
            array: f.array,
            scalar_or_array: f.scalar_or_array,
            optional: f.optional,
            nullable: f.nullable,
            element_nullable: f.element_nullable,
            properties: &f.properties,
            items: f.items.as_deref(),
        }
    }
}
impl<'a> From<&'a Shape> for View<'a> {
    fn from(f: &'a Shape) -> Self {
        Self {
            collected: false,
            kind: f.kind,
            array: f.array,
            scalar_or_array: f.scalar_or_array,
            optional: f.optional,
            nullable: f.nullable,
            element_nullable: f.element_nullable,
            properties: &f.properties,
            items: f.items.as_deref(),
        }
    }
}
impl View<'_> {
    pub(crate) fn is_array(&self) -> bool {
        self.array || self.kind == ScalarType::Array
    }

    pub(crate) fn scalar_kind(mut self) -> ScalarType {
        while self.kind == ScalarType::Array {
            let Some(items) = self.items else { break };
            self = items.into();
        }
        self.kind
    }

    pub(crate) fn member(mut self) -> Self {
        if self.collected {
            // With one hit, a terminal array supplies its elements; with several
            // hits, each terminal array itself is a member of the collected value.
            self.collected = false;
            if self.kind == ScalarType::Array
                && let Some(items) = self.items
            {
                let mut member: Self = items.into();
                // One terminal hit supplies an item, several hits supply the
                // whole terminal array. Retain both possible scope shapes.
                member.scalar_or_array = true;
                member.nullable |= self.nullable;
                return member;
            }
            self.scalar_or_array |= self.is_array();
            self.array = false;
            self.nullable |= self.element_nullable;
            self.optional = false;
            return self;
        }
        if self.kind == ScalarType::Array
            && let Some(items) = self.items
        {
            let mut member: Self = items.into();
            // An internal collected-path union may include one extra array
            // layer. Successive scopes must retain that alternative.
            member.scalar_or_array |= self.scalar_or_array;
            return member;
        }
        if self.array || self.scalar_or_array {
            self.nullable = self.element_nullable;
        }
        self.array = false;
        self.scalar_or_array = false;
        self.optional = false;
        self.element_nullable = false;
        self
    }
}
pub(crate) fn validate(shape: View<'_>, depth: usize, nodes: &mut usize) -> Result<()> {
    *nodes = nodes.saturating_add(1);
    if depth > 10 || *nodes > 1024 || shape.properties.len() > 64 {
        return Err(Error::Limit);
    }
    if (!shape.array && !shape.scalar_or_array && shape.element_nullable)
        || (shape.array && shape.scalar_or_array)
        || (shape.kind != ScalarType::Object && !shape.properties.is_empty())
    {
        return Err(Error::Contract);
    }
    if (shape.kind == ScalarType::Array) != shape.items.is_some()
        || (shape.kind == ScalarType::Array
            && (shape.array || shape.scalar_or_array || shape.element_nullable))
        || shape.items.is_some_and(|item| item.optional)
    {
        return Err(Error::Contract);
    }
    if let Some(items) = shape.items {
        validate(items.into(), depth + 1, nodes)?;
    }
    for (name, child) in shape.properties {
        if !crate::contract::identifier(name) {
            return Err(Error::Contract);
        }
        validate(child.into(), depth + 1, nodes)?;
    }
    Ok(())
}
pub(crate) fn project_cell(
    value: Option<&Value>,
    shape: View<'_>,
    field: &str,
    budget: &mut usize,
) -> Result<Cell> {
    charge(budget, 128)?;
    let bad = || Error::Value {
        field: field.into(),
    };
    match value {
        None if shape.optional => Ok(Cell::Missing),
        Some(Value::Null) if shape.nullable => Ok(Cell::Null),
        None | Some(Value::Null) => Err(bad()),
        Some(v) if shape.is_array() || (shape.scalar_or_array && v.is_array()) => {
            let items = v.as_array().ok_or_else(bad)?;
            if items.len() > 4096 {
                return Err(Error::Limit);
            }
            let mut values = Vec::with_capacity(items.len());
            let member = shape.member();
            for item in items {
                if item.is_null() && member.nullable {
                    charge(budget, 128)?;
                    values.push(None);
                } else if member.is_array() || member.scalar_or_array {
                    match project_cell(Some(item), member, field, budget)? {
                        Cell::Value(value) => values.push(Some(value)),
                        Cell::Null => values.push(None),
                        Cell::Missing => return Err(bad()),
                    }
                } else {
                    values.push(Some(project_value(item, member, field, budget)?));
                }
            }
            Ok(Cell::Value(TypedValue::Array(values)))
        }
        Some(v) => Ok(Cell::Value(project_value(v, shape, field, budget)?)),
    }
}
fn project_value(
    value: &Value,
    shape: View<'_>,
    field: &str,
    budget: &mut usize,
) -> Result<TypedValue> {
    charge(budget, 128)?;
    if shape.kind != ScalarType::Object {
        return crate::value::scalar(value, shape.kind).ok_or_else(|| Error::Value {
            field: field.into(),
        });
    }
    let object = value.as_object().ok_or_else(|| Error::Value {
        field: field.into(),
    })?;
    let mut fields = BTreeMap::new();
    for (name, child) in shape.properties {
        charge(budget, name.len())?;
        fields.insert(
            name.clone(),
            project_cell(object.get(name), child.into(), field, budget)?,
        );
    }
    Ok(TypedValue::Object(fields))
}

fn charge(budget: &mut usize, bytes: usize) -> Result<()> {
    *budget = budget.checked_add(bytes).ok_or(Error::Limit)?;
    if *budget > 4 * 1024 * 1024 {
        return Err(Error::Limit);
    }
    Ok(())
}

enum Op {
    Key(String),
    Index,
}
fn path_ops(path: &str) -> Option<Vec<Op>> {
    use rsigma_parser::fieldpath::{first_unescaped, unescape_brackets};
    let mut ops = Vec::new();
    for part in path.split('.') {
        let parsed = first_unescaped(part, b'[').and_then(|start| {
            let mut rest = &part[start..];
            let mut count = 0;
            while !rest.is_empty() {
                rest = rest.strip_prefix('[')?;
                let end = rest.find(']')?;
                rest[..end].parse::<i64>().ok()?;
                count += 1;
                rest = &rest[end + 1..];
            }
            Some((start, count))
        });
        if let Some((start, count)) = parsed {
            if start > 0 {
                ops.push(Op::Key(unescape_brackets(&part[..start]).into_owned()));
            }
            ops.extend((0..count).map(|_| Op::Index));
        } else {
            ops.push(Op::Key(unescape_brackets(part).into_owned()));
        }
    }
    (ops.len() <= 32).then_some(ops)
}
/// Resolve key/index paths, including implicit key traversal through arrays.
/// Keep terminal cardinality separate from multiplicity collected along the path.
pub(crate) fn lookup<'a>(
    contract: &'a Contract,
    scope: Option<View<'a>>,
    path: &str,
) -> Option<View<'a>> {
    let get = |name: &str| -> Option<View<'a>> {
        match scope {
            Some(v) if !v.is_array() && v.kind == ScalarType::Object => {
                v.properties.get(name).map(Into::into)
            }
            Some(_) => None,
            None => contract.fields().get(name).map(Into::into),
        }
    };
    let exact = get(path);
    let ops = path_ops(path)?;
    let mut current = scope;
    let mut first = true;
    let mut absent = false;
    let mut collected = false;
    let navigated = (|| {
        for op in ops {
            match op {
                Op::Key(key) => {
                    let next = if first && scope.is_none() {
                        get(&key)
                    } else {
                        let mut parent: View<'a> = current?;
                        while parent.kind == ScalarType::Array {
                            collected = true;
                            absent |= parent.optional || parent.nullable;
                            parent = parent.items.map(Into::into)?;
                        }
                        if parent.kind != ScalarType::Object {
                            return None;
                        }
                        collected |= parent.array || parent.scalar_or_array || parent.collected;
                        absent |= parent.optional || parent.nullable || collected;
                        parent.properties.get(&key).map(Into::into)
                    }?;
                    current = Some(next);
                }
                Op::Index => {
                    let array = current?;
                    if !array.is_array() && !array.scalar_or_array {
                        return None;
                    }
                    current = Some(array.member());
                    absent = true;
                }
            }
            first = false;
        }
        let mut result = current?;
        result.optional |= absent;
        // Scoped member lookup returns the first hit; root lookup collects all.
        result.collected |= collected && scope.is_none();
        Some(result)
    })();
    match exact {
        // Optional literal dotted/indexed keys can fall through to a differently
        // typed navigated field. Refuse this ambiguous schema instead of guessing.
        Some(v) if v.optional && path.contains(['.', '[']) && navigated.is_some() => None,
        Some(v) => Some(v),
        None => navigated,
    }
}
