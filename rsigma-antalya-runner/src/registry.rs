//! Prepare an entire immutable registry package before requesting activation.
//! PostgreSQL, Git, authorization and acknowledgement remain host responsibilities.
use crate::{
    PreparedSelect,
    deployment::{Deployment, DeploymentConfig, DeploymentError},
    scheduler::{Schedule, ScheduledInterval},
    source::SourceManifest,
};
use rsigma_data::registry::{Context, PreparedPackage, Scope, package_digest};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, thiserror::Error)]
pub enum AdmissionError {
    #[error("registry package is outside its admission validity interval")]
    Validity,
    #[error("system clock precedes the Unix epoch")]
    Clock(#[from] std::time::SystemTimeError),
    #[error("system clock exceeds the supported range")]
    Integer(#[from] std::num::TryFromIntError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct AdmissionValidity {
    pub(crate) from: i64,
    pub(crate) until: i64,
}
impl AdmissionValidity {
    pub(crate) fn check(self) -> Result<(), AdmissionError> {
        let now = unix_now()?;
        if now < self.from || now >= self.until {
            return Err(AdmissionError::Validity);
        }
        Ok(())
    }
    pub(crate) fn intersection(self, other: Self) -> Result<Self, AdmissionError> {
        let result = Self {
            from: self.from.max(other.from),
            until: self.until.min(other.until),
        };
        if result.from >= result.until {
            return Err(AdmissionError::Validity);
        }
        Ok(result)
    }
}
fn unix_now() -> Result<i64, AdmissionError> {
    Ok(i64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
    )?)
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("registry package differs from the retained desired identity")]
    Identity,
    #[error("registry output context failed")]
    Output(#[from] crate::output::OutputError),
    #[error("registry package validation failed")]
    Package(#[from] rsigma_data::registry::RegistryError),
    #[error("registry deployment compilation failed")]
    Deployment(#[from] DeploymentError),
    #[error("registry context encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("registry query admission failed")]
    Admission(#[from] AdmissionError),
    #[error("registry source or settings differ from the prepared package")]
    Context,
    #[error("registry package does not contain the selected rule")]
    Rule,
    #[error("registry schedule cannot produce a qualification interval")]
    Schedule(#[from] crate::scheduler::ScheduleError),
}

/// Schedule times are Unix microseconds, independently of the package lease's
/// operational Unix seconds. These settings are included in `Context.processing`.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrySettings {
    pub compiler: [u8; 32],
    pub origin: i64,
    pub cadence: i64,
    pub allowed_lateness: i64,
    pub page_limit: u16,
    pub session_history: Option<i64>,
}

/// All rule deployments compiled and source-qualified, or no deployment returned.
/// The inner deployments cannot be extracted without their admission lease.
pub struct RegistryDeployment {
    package: PreparedPackage,
    settings: RegistrySettings,
    deployments: BTreeMap<String, Deployment>,
    validity: AdmissionValidity,
    state_compatibility: String,
}
impl RegistryDeployment {
    /// The trusted launcher supplies the actual compiler and loaded MITRE digest.
    /// Hash the actual source, mappings, clock and schedule; labels from the
    /// package are never accepted as evidence of the running configuration.
    pub fn context(
        source: &SourceManifest,
        settings: &RegistrySettings,
        catalogue: &str,
    ) -> Result<Context, RegistryError> {
        let bytes = serde_json::to_vec(&(
            "rsigma-registry-processing-v1",
            source,
            source.registry_clock(),
            settings,
        ))?;
        Ok(Context {
            compiler: settings
                .compiler
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            processing: package_digest(&bytes),
            catalogue: catalogue.to_owned(),
        })
    }

    pub fn compile(
        bytes: &[u8],
        expected_package_id: &str,
        scope: &Scope,
        settings: RegistrySettings,
        source: &SourceManifest,
        catalogue: &str,
    ) -> Result<Self, RegistryError> {
        if bytes.len() > rsigma_data::registry::MAX_PACKAGE_BYTES {
            return Err(rsigma_data::registry::RegistryError::Limit.into());
        }
        if package_digest(bytes) != expected_package_id {
            return Err(RegistryError::Identity);
        }
        let context = Self::context(source, &settings, catalogue)?;
        let package = PreparedPackage::decode(bytes, scope, &context, unix_now()?)?;
        let validity = AdmissionValidity {
            from: package.valid_from(),
            until: package.valid_until(),
        };
        let mut deployments: BTreeMap<String, Deployment> = BTreeMap::new();
        for id in package.rule_ids() {
            let config = DeploymentConfig {
                tenant: scope.tenant.clone(),
                stream: scope.pipeline.clone(),
                release: package.package_id().to_owned(),
                rule_id: id.clone(),
                compiler: settings.compiler,
                origin: settings.origin,
                cadence: settings.cadence,
                allowed_lateness: settings.allowed_lateness,
                page_limit: settings.page_limit,
                session_history: settings.session_history,
            };
            let deployment = match deployments.values().next() {
                Some(first) => first.compile_sibling(config)?,
                None => Deployment::compile_managed(config, package.yaml(), validity)?,
            };
            deployments.insert(id.clone(), deployment);
        }
        // Each Deployment contains the entire collection. Preparing its source
        // compiles/validates every query before selecting its own rule, so one
        // source qualification is sufficient after all schedules were checked.
        let first = deployments.values().next().ok_or(RegistryError::Rule)?;
        let end = settings
            .origin
            .checked_add(settings.cadence)
            .ok_or(RegistryError::Context)?;
        let interval = first
            .schedule()
            .backfill(settings.origin, end, end)?
            .next()
            .ok_or(RegistryError::Context)??;
        let prepared = first.prepare_collection(source, interval)?;
        let emitted = prepared
            .iter()
            .map(|draft| draft.rule_id().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        if emitted.is_empty()
            || emitted.len() != prepared.len()
            || emitted.iter().any(|id| !deployments.contains_key(id))
        {
            return Err(RegistryError::Rule);
        }
        for draft in prepared {
            let selected = deployments
                .get(draft.rule_id())
                .ok_or(RegistryError::Rule)?;
            let _ = selected.bind(draft)?;
        }
        deployments.retain(|id, _| emitted.contains(id.as_str()));
        validity.check()?;
        let state_compatibility = package_digest(&serde_json::to_vec(&(
            "rsigma-registry-state-v1",
            package.scope(),
            package.context(),
            package.yaml(),
        ))?);
        Ok(Self {
            package,
            settings,
            deployments,
            validity,
            state_compatibility,
        })
    }

    pub fn package_id(&self) -> &str {
        self.package.package_id()
    }
    pub fn generation(&self) -> i64 {
        self.package.generation()
    }
    pub fn valid_until(&self) -> i64 {
        self.validity.until
    }
    /// Lease renewal changes package/revision audit identities. State may transfer
    /// only when this identity is unchanged; otherwise start fresh or replay.
    /// It binds the entire effective collection, scope, source and schedule.
    pub fn state_compatibility_id(&self) -> &str {
        &self.state_compatibility
    }

    pub fn match_run(
        &self,
        approved: &crate::ApprovedSelect,
        logical_run: &str,
        contracts: Option<crate::output::ContractBinding>,
    ) -> Result<crate::output::MatchRun, RegistryError> {
        Ok(crate::output::MatchRun::new(
            self.selected(approved.rule_id())?,
            approved,
            logical_run,
            contracts,
        )?)
    }

    pub fn batch_match_run(
        &self,
        approved: &crate::batch::ApprovedDetectionBatch,
        logical_batch: &str,
        members: &[(&str, &str, Option<crate::output::ContractBinding>)],
    ) -> Result<crate::output::BatchMatchRun, RegistryError> {
        let contexts = members
            .iter()
            .map(|(rule, run, contracts)| {
                Ok(crate::output::BatchMemberRun {
                    deployment: self.selected(rule)?,
                    logical_run: run,
                    contracts: *contracts,
                })
            })
            .collect::<Result<Vec<_>, RegistryError>>()?;
        Ok(crate::output::BatchMatchRun::new(
            approved,
            logical_batch,
            &contexts,
        )?)
    }
    pub fn rule_ids(&self) -> impl Iterator<Item = &str> {
        self.deployments.keys().map(String::as_str)
    }
    pub fn revision(&self, rule_id: &str) -> Result<&str, RegistryError> {
        Ok(self.selected(rule_id)?.revision())
    }
    pub fn schedule(&self, rule_id: &str) -> Result<Schedule, RegistryError> {
        Ok(self.selected(rule_id)?.schedule())
    }
    fn selected(&self, rule_id: &str) -> Result<&Deployment, RegistryError> {
        self.deployments.get(rule_id).ok_or(RegistryError::Rule)
    }
    /// Revalidate source identity and validity at query preparation. Queued and
    /// detached requests are checked again by Runner at actual network admission.
    pub fn prepare(
        &self,
        rule_id: &str,
        source: &SourceManifest,
        interval: ScheduledInterval,
    ) -> Result<PreparedSelect, RegistryError> {
        self.selected(rule_id)?;
        self.prepare_all(source, interval)?
            .into_iter()
            .find(|draft| draft.rule_id() == rule_id)
            .ok_or(RegistryError::Rule)
    }

    /// Compile one source scan collection for all emitted rules. This avoids
    /// repeating the complete conversion for every member of a detection batch.
    pub fn prepare_all(
        &self,
        source: &SourceManifest,
        interval: ScheduledInterval,
    ) -> Result<Vec<PreparedSelect>, RegistryError> {
        self.validity.check()?;
        if Self::context(source, &self.settings, &self.package.context().catalogue)?
            != *self.package.context()
        {
            return Err(RegistryError::Context);
        }
        let first = self
            .deployments
            .values()
            .next()
            .ok_or(RegistryError::Rule)?;
        let prepared = first.prepare_collection(source, interval)?;
        prepared
            .into_iter()
            .map(|draft| Ok(self.selected(draft.rule_id())?.bind(draft)?))
            .collect()
    }
}
