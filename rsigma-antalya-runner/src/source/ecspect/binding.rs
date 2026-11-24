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
}
impl ProjectionBinding {
    pub fn new(projection: &Projection, reference: String) -> Self {
        Self {
            id: *projection.id(),
            reference,
            dataset: projection.dataset().into(),
            columns: projection.columns().to_vec(),
        }
    }
    pub fn matches(&self, projection: &Projection) -> bool {
        self.id == *projection.id()
            && self.dataset == projection.dataset()
            && self.columns == projection.columns()
    }
}
impl<S: AsRef<str>> ProjectionBinding<S> {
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
        }
    }
}

pub(in crate::source) fn validate_raw_columns<'a>(
    columns: impl Iterator<Item = (&'a str, &'a str)>,
) -> Result<(), SourceError> {
    let mut names = BTreeSet::new();
    let mut envelope = 0u8;
    for (name, ty) in columns {
        identifier(name)?;
        // DESCRIBE formats nested types with line feeds. Keep the exact observed
        // bytes for comparison; these descriptions are never inserted into SQL.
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
