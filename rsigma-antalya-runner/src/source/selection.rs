//! Exact, host-authorized metadata predicates, applied before identity checks.
use super::{Scalar, SourceError, SourceManifest, identifier, quote_ident, str_literal};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RowSelection {
    pub(super) reference: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) equals: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) any_of: Vec<BTreeMap<String, String>>,
}

impl SourceManifest {
    /// Pin a bounded exact selection before deduplication and Sigma predicates.
    /// The host owns semantic admission of the referenced selection. This is not
    /// an SQL expression interface or an authorization grant. Selected sources
    /// currently exclude mapping/projection/swarm/lease/session variants.
    pub fn with_row_selection(
        mut self,
        reference: String,
        equals: BTreeMap<String, String>,
    ) -> Result<Self, SourceError> {
        if self.row_selection.is_some()
            || reference.len() != 64
            || !reference
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            || equals.is_empty()
            || equals.len() > 8
        {
            return Err(SourceError::Manifest);
        }
        self.selection_features()?;
        for (name, value) in &equals {
            identifier(name)?;
            if value.is_empty()
                || value.len() > 1024
                || value.chars().any(char::is_control)
                || [
                    self.tenant_field.as_str(),
                    self.event_id.as_str(),
                    self.timestamp.as_str(),
                ]
                .contains(&name.as_str())
            {
                return Err(SourceError::Identity);
            }
            for source in &self.sources {
                if !matches!(
                    source.query_type(name),
                    Some("String" | "LowCardinality(String)")
                ) {
                    return Err(SourceError::ColumnType);
                }
            }
        }
        self.row_selection = Some(RowSelection {
            reference,
            equals,
            any_of: Vec::new(),
        });
        Ok(self)
    }
    /// Admit a bounded disjunction of exact metadata scopes before identity checks.
    /// This does not assign Sigma rules or semantic roles; those belong to the caller.
    pub fn with_row_selections(
        mut self,
        reference: String,
        scopes: Vec<BTreeMap<String, String>>,
    ) -> Result<Self, SourceError> {
        if self.row_selection.is_some() || scopes.len() < 2 || scopes.len() > 8 {
            return Err(SourceError::Manifest);
        }
        let mut unique = std::collections::BTreeSet::new();
        for scope in &scopes {
            if !unique.insert(scope) {
                return Err(SourceError::Manifest);
            }
            self = self.with_row_selection(reference.clone(), scope.clone())?;
            self.row_selection = None;
        }
        self.row_selection = Some(RowSelection {
            reference,
            equals: BTreeMap::new(),
            any_of: scopes,
        });
        Ok(self)
    }
    pub(super) fn selection_features(&self) -> Result<(), SourceError> {
        if self.sources.iter().any(|source| {
            source
                .logical
                .values()
                .any(|ty| ty.array || ty.scalar == Scalar::Json)
        }) {
            return Err(SourceError::ColumnType);
        }
        if self.swarm.is_some()
            || self.lease.is_some()
            || self
                .sources
                .iter()
                .any(|s| s.projection.is_some() || s.column_mapping.is_some())
        {
            return Err(SourceError::Manifest);
        }
        Ok(())
    }
    pub(super) fn selection_predicate(&self) -> Result<String, SourceError> {
        let Some(selection) = &self.row_selection else {
            return Ok(String::new());
        };
        let predicate = |scope: &BTreeMap<String, String>| -> Result<String, SourceError> {
            let predicates = scope
                .iter()
                .map(|(name, value)| Ok(format!("{} = {}", quote_ident(name)?, str_literal(value))))
                .collect::<Result<Vec<_>, SourceError>>()?;
            Ok(format!("({})", predicates.join(" AND ")))
        };
        if selection.any_of.is_empty() {
            Ok(format!(" AND {}", predicate(&selection.equals)?))
        } else {
            let branches = selection
                .any_of
                .iter()
                .map(predicate)
                .collect::<Result<Vec<_>, _>>()?;
            Ok(format!(" AND ({})", branches.join(" OR ")))
        }
    }
}
