//! Stable processing contract for governed normalized-site queries.
use super::{SourceError, SourceManifest};

impl SourceManifest {
    /// Describe field access, independent of an individual retained snapshot.
    /// Current governance admits literal normalized columns only. An arbitrary
    /// ECSpect projection must not relabel an untrusted field as trusted site.
    pub(crate) fn registry_processing_material(&self) -> Result<Vec<u8>, SourceError> {
        for source in &self.sources {
            if source.projection.is_some()
                || source.input_name("site.id") != Some("ecspect.target.ingestion_site.id")
                || !matches!(
                    source.query_type("site.id"),
                    Some(
                        "String"
                            | "Nullable(String)"
                            | "LowCardinality(String)"
                            | "LowCardinality(Nullable(String))"
                    )
                )
            {
                return Err(SourceError::RegistrySite);
            }
        }
        let layouts = self
            .sources
            .iter()
            .map(|source| (&source.columns, &source.column_mapping))
            .collect::<Vec<_>>();
        Ok(serde_json::to_vec(&(
            "normalizr-site-sql/1;site.id=ecspect.target.ingestion_site.id;no-fallback",
            &self.tenant_field,
            &self.event_id,
            &self.timestamp,
            &self.clock_fallback,
            layouts,
        ))?)
    }
}
