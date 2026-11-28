//! Governed v2 package admission. The host owns refresh and replacement; every
//! query carries an exclusive wall-clock lease through actual transport admission.
use crate::{
    PreparedSelect,
    source::{ScanWindow, SourceManifest},
};
use rsigma_data::registry::{Context, PreparedPackage, Scope};
use serde::{Deserialize, Serialize};
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("governed execution requires a v2 registry package")]
    Version,
    #[error("registry package is outside its admission lease")]
    Expired,
    #[error("registry execution context differs from the prepared package")]
    Context,
    #[error("unknown observation revision or target")]
    Observation,
    #[error("registry query preparation exceeds its aggregate limits")]
    Limit,
    #[error("registry source preparation failed")]
    Source(#[source] Box<crate::source::SourceError>),
    #[error("invalid wall clock")]
    Clock(#[from] std::time::SystemTimeError),
    #[error("wall clock exceeds the supported range")]
    Integer(#[from] std::num::TryFromIntError),
}
impl From<crate::source::SourceError> for RegistryError {
    fn from(error: crate::source::SourceError) -> Self {
        Self::Source(Box::new(error))
    }
}

/// Stable normalized field-access qualification, excluding physical snapshot IDs
/// and query windows. The host freezes this digest in Context.processing.
pub fn processing_digest(source: &SourceManifest) -> Result<String, RegistryError> {
    use sha2::{Digest, Sha256};
    Ok(Sha256::digest(source.registry_processing_material()?)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

/// Stable per-occurrence provenance. Exact package/generation/lease evidence
/// remains in the run descriptor, allowing a lease renewal to deduplicate safely.
#[derive(Serialize)]
pub struct RegistryOutputIdentity<'a> {
    scope: &'a Scope,
    context: &'a Context,
    #[serde(skip_serializing_if = "Option::is_none")]
    observation: Option<&'a ObservationIdentity>,
}

/// Observation counts target matches before all operational enforced exclusions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationIdentity {
    pub exception_id: String,
    pub revision: i64,
}

/// Retained evidence; constructing a binding grants no execution authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RegistryBinding {
    package_id: String,
    scope: Scope,
    context: Context,
    generation: i64,
    valid_from: i64,
    valid_until: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    observation: Option<ObservationIdentity>,
}
impl RegistryBinding {
    pub fn from_package(package: &PreparedPackage) -> Result<Self, RegistryError> {
        if package.version() != 2 {
            return Err(RegistryError::Version);
        }
        Ok(Self {
            package_id: package.package_id().into(),
            scope: package.scope().clone(),
            context: package.context().clone(),
            generation: package.generation(),
            valid_from: package.valid_from(),
            valid_until: package.valid_until(),
            observation: None,
        })
    }
    pub fn output_identity(&self) -> RegistryOutputIdentity<'_> {
        RegistryOutputIdentity {
            scope: &self.scope,
            context: &self.context,
            observation: self.observation.as_ref(),
        }
    }
    pub(crate) fn validate_source(&self, source: &SourceManifest) -> Result<(), RegistryError> {
        if self.context.processing != processing_digest(source)? {
            return Err(RegistryError::Context);
        }
        Ok(())
    }
    pub fn package_id(&self) -> &str {
        &self.package_id
    }
    pub fn scope(&self) -> &Scope {
        &self.scope
    }
    pub fn context(&self) -> &Context {
        &self.context
    }
    pub fn generation(&self) -> i64 {
        self.generation
    }
    pub fn valid_from(&self) -> i64 {
        self.valid_from
    }
    pub fn valid_until(&self) -> i64 {
        self.valid_until
    }
    pub fn observation(&self) -> Option<&ObservationIdentity> {
        self.observation.as_ref()
    }
    pub fn validate_at(&self, now: i64) -> Result<(), RegistryError> {
        if now < self.valid_from || now >= self.valid_until {
            return Err(RegistryError::Expired);
        }
        Ok(())
    }
    pub fn validate_now(&self) -> Result<(), RegistryError> {
        self.validate_at(i64::try_from(
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        )?)
    }
    pub fn deadline(&self) -> Result<u64, RegistryError> {
        Ok(u64::try_from(self.valid_until)?)
    }
    pub(crate) fn observing(
        mut self,
        package: &PreparedPackage,
        identity: ObservationIdentity,
    ) -> Result<Self, RegistryError> {
        if !package
            .observations()
            .iter()
            .any(|o| o.id == identity.exception_id && o.revision == identity.revision)
        {
            return Err(RegistryError::Observation);
        }
        self.observation = Some(identity);
        Ok(self)
    }
    pub(crate) fn bind(self: &Arc<Self>, draft: &mut PreparedSelect) -> Result<(), RegistryError> {
        self.validate_now()?;
        let source = draft.source.as_ref().ok_or(RegistryError::Context)?;
        if source.tenant != self.scope.tenant {
            return Err(RegistryError::Context);
        }
        draft.registry = Some(Arc::clone(self));
        Ok(())
    }
}

pub struct RegistryQueries {
    pub enforced: Vec<PreparedSelect>,
    pub observations: Vec<ObservationQueries>,
}
pub struct ObservationQueries {
    pub exception_id: String,
    pub revision: i64,
    pub queries: Vec<PreparedSelect>,
}
/// An immutable compiled generation. Failed refresh cannot extend its lease or
/// replace it with ungoverned YAML; install a complete replacement through the host.
pub struct RegistryDeployment {
    package: PreparedPackage,
    binding: Arc<RegistryBinding>,
}
impl RegistryDeployment {
    pub fn new(package: PreparedPackage) -> Result<Self, RegistryError> {
        let binding = Arc::new(RegistryBinding::from_package(&package)?);
        Ok(Self { package, binding })
    }
    pub fn binding(&self) -> &RegistryBinding {
        &self.binding
    }
    pub fn package(&self) -> &PreparedPackage {
        &self.package
    }
    pub fn prepare_scan(
        &self,
        source: &SourceManifest,
        window: ScanWindow,
    ) -> Result<RegistryQueries, RegistryError> {
        self.prepare_scan_with_output(source, window, crate::CorrelationOutput::WindowAggregates)
    }
    pub fn prepare_scan_with_output(
        &self,
        source: &SourceManifest,
        window: ScanWindow,
        output: crate::CorrelationOutput,
    ) -> Result<RegistryQueries, RegistryError> {
        self.binding.validate_now()?;
        self.binding.validate_source(source)?;
        let mut enforced = crate::source::prepare_scan_backend_with_output(
            self.package.collection(),
            source,
            window,
            rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
            output,
        )?;
        let limits = crate::PreparationLimits::default();
        let mut count = 0usize;
        let mut bytes = 0usize;
        let mut account = |queries: &mut [PreparedSelect],
                           binding: &Arc<RegistryBinding>|
         -> Result<(), RegistryError> {
            for query in queries {
                count = count.checked_add(1).ok_or(RegistryError::Limit)?;
                bytes = bytes
                    .checked_add(query.sql().len())
                    .ok_or(RegistryError::Limit)?;
                if count > limits.max_rules || bytes > limits.max_total_sql_bytes {
                    return Err(RegistryError::Limit);
                }
                binding.bind(query)?;
            }
            Ok(())
        };
        account(&mut enforced, &self.binding)?;
        let mut observations = Vec::new();
        for candidate in self.package.observations() {
            let binding = Arc::new((*self.binding).clone().observing(
                &self.package,
                ObservationIdentity {
                    exception_id: candidate.id.clone(),
                    revision: candidate.revision,
                },
            )?);
            let mut queries = crate::source::prepare_scan(&candidate.collection, source, window)?;
            account(&mut queries, &binding)?;
            observations.push(ObservationQueries {
                exception_id: candidate.id.clone(),
                revision: candidate.revision,
                queries,
            });
        }
        Ok(RegistryQueries {
            enforced,
            observations,
        })
    }
}
