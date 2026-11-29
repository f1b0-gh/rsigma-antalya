//! Bounded schemas and typed projection for JSON-text contracts.
use crate::{Cell, Contract, Error, Field, Result, ScalarType, TypedValue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
mod probe;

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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub elements: Vec<Shape>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alternatives: Vec<Shape>,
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
    pub elements: &'a [Shape],
    pub alternatives: &'a [Shape],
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
            elements: &f.elements,
            alternatives: &f.alternatives,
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
            elements: &f.elements,
            alternatives: &f.alternatives,
        }
    }
}
impl View<'_> {
    pub(crate) fn expanded(self) -> Vec<Self> {
        if self.kind != ScalarType::Union {
            return vec![self];
        }
        self.alternatives
            .iter()
            .flat_map(|alternative| {
                let mut child: Self = alternative.into();
                child.optional |= self.optional;
                child.nullable |= self.nullable;
                child.collected |= self.collected;
                child.scalar_or_array |= self.scalar_or_array;
                child.expanded()
            })
            .collect()
    }

    pub(crate) fn is_array(&self) -> bool {
        self.array || matches!(self.kind, ScalarType::Array | ScalarType::Tuple)
    }

    pub(crate) fn object_only(self) -> bool {
        match self.kind {
            ScalarType::Array => self.items.is_some_and(|s| View::from(s).object_only()),
            ScalarType::Tuple => {
                !self.elements.is_empty()
                    && self.elements.iter().all(|s| View::from(s).object_only())
            }
            ScalarType::Union => self
                .alternatives
                .iter()
                .all(|s| View::from(s).object_only()),
            ScalarType::Object => true,
            _ => false,
        }
    }

    pub(crate) fn members(self) -> Vec<Self> {
        if self.kind == ScalarType::Union {
            return self
                .expanded()
                .into_iter()
                .flat_map(Self::members)
                .collect();
        }
        if self.kind == ScalarType::Tuple {
            let mut result: Vec<_> = self.elements.iter().map(Into::into).collect();
            if self.collected {
                result.push(Self {
                    collected: false,
                    ..self
                });
            }
            result
        } else {
            vec![self.member()]
        }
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
    if depth > 10
        || *nodes > 1024
        || shape.properties.len() > 64
        || shape.elements.len() > 64
        || shape.alternatives.len() > 16
    {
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
    if (shape.kind != ScalarType::Tuple && !shape.elements.is_empty())
        || (shape.kind == ScalarType::Tuple
            && (shape.array || shape.scalar_or_array || shape.element_nullable))
        || shape.elements.iter().any(|element| element.optional)
    {
        return Err(Error::Contract);
    }
    if (shape.kind == ScalarType::Union
        && (shape.alternatives.len() < 2
            || shape.array
            || shape.scalar_or_array
            || shape.element_nullable))
        || (shape.kind != ScalarType::Union && !shape.alternatives.is_empty())
        || shape.alternatives.iter().any(|a| a.optional || a.nullable)
    {
        return Err(Error::Contract);
    }
    for alternative in shape.alternatives {
        validate(alternative.into(), depth + 1, nodes)?;
    }
    for element in shape.elements {
        validate(element.into(), depth + 1, nodes)?;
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
        Some(v) if shape.kind == ScalarType::Union => {
            let alternative = probe::select(v, shape, field, budget)?;
            let branch = shape.alternatives.get(alternative).ok_or(Error::Contract)?;
            let Cell::Value(value) = project_cell(Some(v), branch.into(), field, budget)? else {
                return Err(bad());
            };
            Ok(Cell::Value(TypedValue::Union {
                alternative,
                value: Box::new(value),
            }))
        }
        Some(v) if shape.kind == ScalarType::Tuple => {
            let items = v.as_array().ok_or_else(bad)?;
            if items.len() != shape.elements.len() {
                return Err(bad());
            }
            let values = items
                .iter()
                .zip(shape.elements)
                .map(|(item, element)| {
                    match project_cell(Some(item), element.into(), field, budget)? {
                        Cell::Value(value) => Ok(Some(value)),
                        Cell::Null => Ok(None),
                        Cell::Missing => Err(bad()),
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Cell::Value(TypedValue::Array(values)))
        }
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
                } else if member.is_array()
                    || member.scalar_or_array
                    || member.kind == ScalarType::Union
                {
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
    Index(i64),
}
fn path_ops(path: &str) -> Option<Vec<Op>> {
    use rsigma_parser::fieldpath::{first_unescaped, unescape_brackets};
    let mut ops = Vec::new();
    for part in path.split('.') {
        let parsed = first_unescaped(part, b'[').and_then(|start| {
            let mut rest = &part[start..];
            let mut indices = Vec::new();
            while !rest.is_empty() {
                rest = rest.strip_prefix('[')?;
                let end = rest.find(']')?;
                indices.push(rest[..end].parse::<i64>().ok()?);
                if indices.len() > 32 {
                    // Preserve the parsed classification so the outer operation
                    // budget refuses it instead of treating it as a literal key.
                    return Some((start, indices));
                }
                rest = &rest[end + 1..];
            }
            Some((start, indices))
        });
        if let Some((start, indices)) = parsed {
            if start > 0 {
                ops.push(Op::Key(unescape_brackets(&part[..start]).into_owned()));
            }
            ops.extend(indices.into_iter().map(Op::Index));
        } else {
            ops.push(Op::Key(unescape_brackets(part).into_owned()));
        }
        if ops.len() > 32 {
            return None;
        }
    }
    Some(ops)
}

fn key_children<'a>(
    parent: View<'a>,
    key: &str,
    collected: bool,
    absent: bool,
    result: &mut Vec<View<'a>>,
    work: &mut usize,
) -> Option<()> {
    *work = work.checked_add(1)?;
    if *work > 65536 {
        return None;
    }
    let collected = collected || parent.is_array() || parent.scalar_or_array || parent.collected;
    let absent = absent || parent.optional || parent.nullable || collected;
    match parent.kind {
        ScalarType::Array => {
            key_children(parent.items?.into(), key, collected, absent, result, work)?;
        }
        ScalarType::Union => {
            for child in parent.expanded() {
                key_children(child, key, collected, absent, result, work)?;
            }
        }
        ScalarType::Tuple => {
            for element in parent.elements {
                key_children(element.into(), key, collected, absent, result, work)?;
            }
        }
        ScalarType::Object => {
            if let Some(child) = parent.properties.get(key) {
                let mut child: View<'a> = child.into();
                child.optional |= absent;
                child.collected |= collected;
                result.push(child);
            }
        }
        _ => {}
    }
    Some(())
}

/// Resolve bounded shape alternatives. An empty result denotes known absence
/// (an out-of-range tuple index); None denotes an undeclared path.
pub(crate) fn lookup<'a>(
    contract: &'a Contract,
    scope: Option<&[View<'a>]>,
    path: &str,
) -> Option<Vec<View<'a>>> {
    let mut work = 0;
    let Some(scopes) = scope else {
        return lookup_one(contract, None, path, &mut work).ok()?;
    };
    let mut result = Vec::new();
    let mut known = scopes.is_empty();
    for scope in scopes.iter().flat_map(|v| v.expanded()) {
        if let Some(mut shapes) = lookup_one(
            contract,
            Some(std::slice::from_ref(&scope)),
            path,
            &mut work,
        )
        .ok()?
        {
            known = true;
            result.append(&mut shapes);
        }
        if result.len() > 65536 {
            return None;
        }
    }
    known.then_some(result)
}

// Resolve literal precedence independently in each alternative. Ambiguous
// fallbacks must refuse the whole lookup, unlike an absent alternative.
fn lookup_one<'a>(
    contract: &'a Contract,
    scope: Option<&[View<'a>]>,
    path: &str,
    work: &mut usize,
) -> std::result::Result<Option<Vec<View<'a>>>, LookupError> {
    let get = |name: &str| -> Vec<View<'a>> {
        match scope {
            Some(values) => values
                .iter()
                .filter(|v| !v.is_array() && v.kind == ScalarType::Object)
                .filter_map(|v| v.properties.get(name))
                .flat_map(|v| View::from(v).expanded())
                .collect(),
            None => contract
                .fields()
                .get(name)
                .map(|f| View::from(f).expanded())
                .unwrap_or_default(),
        }
    };
    let exact = get(path);
    let ops = path_ops(path).ok_or(LookupError::Limit)?;
    let navigated = (|| {
        let mut current = scope.map(<[View<'a>]>::to_vec);
        for (position, op) in ops.into_iter().enumerate() {
            let mut next = Vec::new();
            match op {
                Op::Key(key) if position == 0 && scope.is_none() => {
                    next = get(&key);
                    if next.is_empty() {
                        return None;
                    }
                }
                Op::Key(key) => {
                    let parents = current.as_ref()?;
                    for parent in parents {
                        key_children(*parent, &key, false, false, &mut next, work)?;
                    }
                    if !parents.is_empty() && next.is_empty() {
                        return None;
                    }
                }
                Op::Index(index) => {
                    let parents = current.as_ref()?;
                    let mut indexable = parents.is_empty();
                    for parent in parents {
                        *work = work.checked_add(1)?;
                        if *work > 65536 {
                            return None;
                        }
                        if !parent.is_array() && !parent.scalar_or_array {
                            continue;
                        }
                        indexable = true;
                        if parent.kind == ScalarType::Tuple {
                            let length = i64::try_from(parent.elements.len()).ok()?;
                            let position = if index < 0 {
                                length.checked_add(index)
                            } else {
                                Some(index)
                            };
                            if let Some(element) = position
                                .and_then(|p| usize::try_from(p).ok())
                                .and_then(|p| parent.elements.get(p))
                            {
                                let mut child: View<'a> = element.into();
                                child.optional = true;
                                child.collected |= parent.collected;
                                next.push(child);
                            }
                        } else {
                            let mut child = parent.member();
                            child.optional = true;
                            child.collected |= parent.collected;
                            next.push(child);
                        }
                    }
                    if !indexable {
                        return None;
                    }
                }
            }
            next = next.into_iter().flat_map(View::expanded).collect();
            if next.len() > 65536 {
                return None;
            }
            current = Some(next);
        }
        let mut result = current?;
        if scope.is_some() {
            // A scoped path returns its first hit, while root paths collect hits.
            for value in &mut result {
                value.collected = false;
            }
        }
        Some(result)
    })();
    if *work > 65536 {
        return Err(LookupError::Limit);
    }
    if exact.is_empty() {
        Ok(navigated)
    } else if exact.iter().any(|v| v.optional)
        && path.contains(['.', '['])
        && navigated.as_ref().is_some_and(|v| !v.is_empty())
    {
        Err(LookupError::Ambiguous)
    } else {
        Ok(Some(exact))
    }
}

#[derive(Debug)]
enum LookupError {
    Limit,
    Ambiguous,
}

#[cfg(test)]
mod tests {
    use super::path_ops;

    #[test]
    fn consecutive_indices_obey_path_operation_budget() {
        assert!(path_ops(&format!("T{}", "[0]".repeat(33))).is_none());
        assert!(path_ops(&format!("T{}", "[0]".repeat(31))).is_some());
    }
}
