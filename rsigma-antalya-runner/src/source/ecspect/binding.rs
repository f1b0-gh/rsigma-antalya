//! Shared bounded evidence binding for hot acquisition and snapshot scans.
use super::Projection;
use crate::source::{LogicalType, Scalar, SourceError, identifier};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::source) struct ProjectionBinding<S = String> {
    pub id: [u8; 32],
    pub reference: S,
    pub dataset: S,
    pub columns: Vec<(S, S)>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native: bool,
}
impl ProjectionBinding {
    pub fn new(projection: &Projection, reference: String) -> Self {
        Self {
            id: *projection.id(),
            reference,
            dataset: projection.dataset().into(),
            columns: projection.columns().to_vec(),
            native: projection.native.is_some(),
        }
    }
    pub fn matches(&self, projection: &Projection) -> bool {
        self.id == *projection.id()
            && self.dataset == projection.dataset()
            && self.columns == projection.columns()
            && self.native == projection.native.is_some()
    }
}
impl<S: AsRef<str>> ProjectionBinding<S> {
    pub(in crate::source) fn validate_raw_columns<'a>(
        &self,
        columns: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Result<(), SourceError> {
        if self.native {
            validate_column_bounds(columns)
        } else {
            validate_raw_columns(columns)
        }
    }
    pub fn logical(&self) -> Result<BTreeMap<&str, LogicalType>, SourceError> {
        identifier(self.dataset.as_ref())?;
        let reference = self.reference.as_ref();
        if reference.trim().is_empty()
            || reference.len() > 256
            || reference.chars().any(char::is_control)
        {
            return Err(SourceError::Identity);
        }
        if self.columns.len() < 3 || self.columns.len() > 64 {
            return Err(SourceError::Limit);
        }
        let mut logical = BTreeMap::new();
        for (name, ty) in &self.columns {
            let (name, ty) = (name.as_ref(), ty.as_ref());
            identifier(name)?;
            let parsed = LogicalType::parse(ty)?;
            if logical.insert(name, parsed).is_some() {
                return Err(SourceError::Schema);
            }
        }
        for (name, scalar) in [
            ("tenant", Scalar::Text),
            ("event_id", Scalar::Text),
            ("ts", Scalar::Time),
        ] {
            let (_, ty) = self
                .columns
                .iter()
                .find(|(n, _)| n.as_ref() == name)
                .ok_or(SourceError::Schema)?;
            if logical.get(name)
                != Some(&LogicalType {
                    scalar,
                    array: false,
                })
                || ty.as_ref().contains("Nullable(")
            {
                return Err(SourceError::Schema);
            }
        }
        Ok(logical)
    }
}
impl ProjectionBinding<&str> {
    pub fn into_owned(self) -> ProjectionBinding {
        ProjectionBinding {
            id: self.id,
            reference: self.reference.into(),
            dataset: self.dataset.into(),
            columns: self
                .columns
                .into_iter()
                .map(|(n, t)| (n.into(), t.into()))
                .collect(),
            native: self.native,
        }
    }
}

pub(in crate::source::ecspect) fn validate_column_bounds<'a>(
    columns: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<(), SourceError> {
    let mut names = BTreeSet::new();
    for (name, ty) in columns {
        identifier(name)?;
        if ty.is_empty() || ty.len() > 8192 || ty.chars().any(|c| c.is_control() && c != '\n') {
            return Err(SourceError::ColumnType);
        }
        if !names.insert(name) {
            return Err(SourceError::Schema);
        }
        if names.len() > 64 {
            return Err(SourceError::Limit);
        }
    }
    if names.is_empty() {
        return Err(SourceError::Schema);
    }
    Ok(())
}

pub(in crate::source) fn validate_raw_columns<'a>(
    columns: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<(), SourceError> {
    let mut names = BTreeSet::new();
    let mut envelope = 0u8;
    for (name, ty) in columns {
        identifier(name)?;
        // DESCRIBE formats nested types with line feeds. Keep the exact observed
        // bytes for comparison; these descriptions are data, never SQL type expressions.
        if ty.is_empty() || ty.len() > 8192 || ty.chars().any(|c| c.is_control() && c != '\n') {
            return Err(SourceError::ColumnType);
        }
        if !names.insert(name) {
            return Err(SourceError::Schema);
        }
        if names.len() > 64 {
            return Err(SourceError::Limit);
        }
        if let Some(index) = ["tenant", "producer", "occurrence_id", "document"]
            .iter()
            .position(|n| *n == name)
        {
            let valid = if name == "document" {
                ty.starts_with("Tuple(") && ty.ends_with(')')
            } else {
                matches!(
                    ty,
                    "String"
                        | "Nullable(String)"
                        | "LowCardinality(String)"
                        | "LowCardinality(Nullable(String))"
                )
            };
            if !valid {
                return Err(SourceError::Schema);
            }
            envelope |= 1 << index;
        }
    }
    if envelope != 15 {
        return Err(SourceError::Schema);
    }
    Ok(())
}

// Parquet and Iceberg can disagree on String and Int64 nullability.
// Widening these exact types preserves every value and presence bit.
// Other type changes must keep independent projections. Quoted field names
// are preserved literally, so a name resembling a type is never normalized.
fn source_nullability_key(mut input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut quote = None;
    let mut escaped = false;
    let mut in_identifier = false;
    while let Some(ch) = input.chars().next() {
        if quote.is_none()
            && !in_identifier
            && let Some((rest, scalar)) = input
                .strip_prefix("Nullable(String)")
                .map(|rest| (rest, "String"))
                .or_else(|| {
                    input
                        .strip_prefix("Nullable(Int64)")
                        .map(|rest| (rest, "Int64"))
                })
        {
            output.push_str(scalar);
            input = rest;
            in_identifier = false;
            continue;
        }
        input = &input[ch.len_utf8()..];
        output.push(ch);
        if let Some(delimiter) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == delimiter {
                quote = None;
            }
        } else if matches!(ch, '\'' | '"' | '`') {
            quote = Some(ch);
        }
        in_identifier = ch.is_alphanumeric() || ch == '_';
    }
    output
}

pub(in crate::source) fn compatible_raw_types(
    left: &BTreeMap<String, String>,
    right: &BTreeMap<String, String>,
) -> bool {
    left.len() == right.len()
        && left.iter().all(|(name, ty)| {
            right.get(name).is_some_and(|other| {
                ty == other || source_nullability_key(ty) == source_nullability_key(other)
            })
        })
}

#[cfg(test)]
mod type_tests {
    use super::source_nullability_key;
    #[test]
    fn scalar_widening_preserves_names_and_numeric_type_distinctions() {
        assert_eq!(
            source_nullability_key("Array(Tuple(key Nullable(String), value Nullable(Int64)))"),
            "Array(Tuple(key String, value Int64))"
        );
        for quoted in [
            "`Nullable(String)`",
            "'Nullable(String)'",
            "\"Nullable(String)\"",
            "`a\\`Nullable(String)`",
            "NotNullable(String)",
            "`Nullable(Int64)`",
            "'Nullable(Int64)'",
            "NotNullable(Int64)",
        ] {
            assert_eq!(source_nullability_key(quoted), quoted);
        }
        assert_eq!(
            source_nullability_key("Array(Tuple(id Nullable(Int64),kind Nullable(String)))"),
            source_nullability_key("Array(Tuple(id Int64,kind String))")
        );
        assert_ne!(
            source_nullability_key("Tuple(n UInt64)"),
            source_nullability_key("Tuple(n Int64)")
        );
        assert_ne!(
            source_nullability_key("Tuple(n Int64)"),
            source_nullability_key("Tuple(n Float64)")
        );
        assert_ne!(
            source_nullability_key("Tuple(`Nullable(String)` String)"),
            source_nullability_key("Tuple(`String` String)")
        );
    }
}
