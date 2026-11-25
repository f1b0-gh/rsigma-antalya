//! Literal per-source selections; retain physical metadata independently.
use super::{LogicalType, SourceError, SourceSpec, SourceVersion, identifier, quote_ident};
use std::collections::BTreeMap;

impl SourceSpec {
    /// Create a selected physical source. Unselected column types need not have
    /// a rule representation; their exact metadata is still bound and checked.
    /// `columns` must come from metadata read under the host-approved identity.
    /// Keys in `mapping` name outputs; values name literal physical columns.
    ///
    /// # Errors
    /// Rejects malformed metadata, unknown selections and unsupported selected types.
    pub fn mapped(
        database: String,
        table: String,
        version: SourceVersion,
        columns: Vec<(String, String)>,
        mapping: BTreeMap<String, String>,
    ) -> Result<Self, SourceError> {
        identifier(&database)?;
        identifier(&table)?;
        version.validate()?;
        if columns.is_empty() || columns.len() > 64 {
            return Err(SourceError::Limit);
        }
        let mut physical = BTreeMap::new();
        for (name, ty) in columns {
            identifier(&name)?;
            if ty.is_empty() || ty.len() > 8192 || ty.chars().any(|c| c.is_control() && c != '\n') {
                return Err(SourceError::ColumnType);
            }
            if physical.insert(name, ty).is_some() {
                return Err(SourceError::Schema);
            }
        }
        Self {
            database,
            table,
            version,
            columns: physical,
            logical: BTreeMap::new(),
            column_mapping: None,
            projection: None,
            compiled: None,
        }
        .with_column_mapping(mapping)
    }

    /// Select and rename input columns. Keys are output names; values are exact
    /// physical names, or output names of this source's ECSpect projection.
    /// Types and values are unchanged. Calling again replaces the mapping.
    /// Original physical metadata remains bound for runtime preflight.
    ///
    /// # Errors
    /// Rejects empty/oversized mappings, invalid names and unknown input columns.
    pub fn with_column_mapping(
        mut self,
        mapping: BTreeMap<String, String>,
    ) -> Result<Self, SourceError> {
        if mapping.is_empty() || mapping.len() > 64 {
            return Err(SourceError::Limit);
        }
        let mut logical = BTreeMap::new();
        for (name, physical) in &mapping {
            identifier(name)?;
            identifier(physical)?;
            let ty = self.input_type(physical).ok_or(SourceError::Schema)?;
            logical.insert(name.clone(), LogicalType::parse(ty)?);
        }
        self.logical = logical;
        self.column_mapping = Some(mapping);
        Ok(self)
    }

    fn input_type(&self, name: &str) -> Option<&str> {
        if let Some(projection) = &self.projection {
            projection
                .columns
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, ty)| ty.as_str())
        } else {
            self.columns.get(name).map(String::as_str)
        }
    }
    pub(super) fn input_name<'a>(&'a self, name: &'a str) -> Option<&'a str> {
        self.column_mapping
            .as_ref()
            .map_or(Some(name), |mapping| mapping.get(name).map(String::as_str))
    }
    pub(super) fn query_type(&self, name: &str) -> Option<&str> {
        self.input_type(self.input_name(name)?)
    }
    pub(super) fn query_columns(&self) -> Result<BTreeMap<String, String>, SourceError> {
        self.logical
            .keys()
            .map(|name| {
                Ok((
                    name.clone(),
                    self.query_type(name).ok_or(SourceError::Schema)?.to_owned(),
                ))
            })
            .collect()
    }
    pub(super) fn mapped_relation(&self, relation: String) -> Result<String, SourceError> {
        let Some(mapping) = &self.column_mapping else {
            return Ok(relation);
        };
        let columns = mapping
            .iter()
            .map(|(name, physical)| {
                Ok(format!(
                    "__rsigma_column_source.{} AS {}",
                    quote_ident(physical)?,
                    quote_ident(name)?
                ))
            })
            .collect::<Result<Vec<_>, SourceError>>()?;
        Ok(format!(
            "(SELECT {} FROM {relation} AS __rsigma_column_source)",
            columns.join(", ")
        ))
    }
}
