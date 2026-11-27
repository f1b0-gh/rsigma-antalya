//! Immutable retained rule bundles and content-bound scheduled revisions.
//! The host retains encoded bundles and supplies the trusted running compiler's
//! artifact digest. This module does not discover binaries or authorize requests.
use crate::{
    ApprovedSelect, CorrelationOutput, DistinctMode, PreparedSelect,
    scheduler::{Schedule, ScheduleError, ScheduledInterval},
    source::{ScanWindow, SourceManifest},
};
use rsigma_parser::SigmaCollection;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fmt::{self, Write},
    sync::Arc,
};

pub(crate) const REVISION_PREFIX: &str = "artifact-v1:";
/// Maximum UTF-8 rule input, checked before copying or YAML parsing.
pub const MAX_YAML_BYTES: usize = 262_144;
/// Bound reads to this size plus one sentinel byte before calling `restore`.
pub const MAX_BUNDLE_BYTES: usize = 2_097_152;

#[derive(thiserror::Error)]
pub enum DeploymentError {
    #[error(
        "exact confirmation requires the original estimated deployment, rule, source and window"
    )]
    ConfirmationContext,
    #[error("deployment input exceeds its byte or document limit")]
    Limit,
    #[error("invalid deployment identity")]
    Identity,
    #[error("deployment must select one uniquely identified rule")]
    Rule,
    #[error("deployment filter validation failed")]
    Filters(#[from] rsigma_data::FilterError),
    #[error("deployment contains parsing diagnostics")]
    Diagnostics(Vec<rsigma_parser::CollectionDiagnostic>),
    #[error("retained deployment does not match its revision")]
    Mismatch,
    #[error("retained deployment requires another compiler artifact")]
    Compiler,
    #[error("unsupported deployment bundle version")]
    Version,
    #[error("deployment YAML parsing failed")]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error("deployment scheduling failed")]
    Schedule(#[from] ScheduleError),
    #[error("deployment source preparation failed")]
    Source(#[from] crate::source::SourceError),
    #[error("deployment bundle encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("deployment digest encoding failed")]
    Encoding(#[from] fmt::Error),
    #[error("deployment field length exceeds supported integer range")]
    Integer(#[from] std::num::TryFromIntError),
}
impl fmt::Debug for DeploymentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Host-reviewed deployment inputs. `compiler` is the SHA-256 of the retained
/// executable/build artifact, supplied by the trusted launcher, not rule authors.
/// A different stream or policy is a different effective revision.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentConfig {
    pub tenant: String,
    pub stream: String,
    pub release: String,
    pub rule_id: String,
    pub compiler: [u8; 32],
    pub origin: i64,
    pub cadence: i64,
    pub allowed_lateness: i64,
    pub page_limit: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_history: Option<i64>,
}
pub(crate) struct Binding {
    pub(crate) admission: Option<crate::registry::AdmissionValidity>,
    pub(crate) tenant: String,
    pub(crate) stream: String,
    pub(crate) revision: String,
}
pub struct Deployment {
    distinct_mode: DistinctMode,
    output: CorrelationOutput,
    config: DeploymentConfig,
    yaml: Arc<str>,
    rules: Arc<SigmaCollection>,
    schedule: Schedule,
    binding: Arc<Binding>,
}
#[derive(Serialize)]
struct Encoded<'a> {
    #[serde(skip_serializing_if = "DistinctMode::is_exact")]
    distinct_mode: DistinctMode,
    #[serde(skip_serializing_if = "CorrelationOutput::is_default")]
    output: CorrelationOutput,
    version: u8,
    config: &'a DeploymentConfig,
    yaml: &'a str,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    #[serde(default = "DistinctMode::exact")]
    distinct_mode: DistinctMode,
    #[serde(default)]
    output: CorrelationOutput,
    version: u8,
    config: DeploymentConfig,
    yaml: String,
}
impl Deployment {
    pub fn compile(config: DeploymentConfig, yaml: &str) -> Result<Self, DeploymentError> {
        Self::compile_with_output(config, yaml, CorrelationOutput::WindowAggregates)
    }
    /// Select output semantics as part of the immutable deployment revision.
    pub fn compile_with_output(
        config: DeploymentConfig,
        yaml: &str,
        output: CorrelationOutput,
    ) -> Result<Self, DeploymentError> {
        Self::compile_with_distinct_mode(config, yaml, output, DistinctMode::default())
    }
    /// Bind the configured cardinality policy to the retained revision.
    pub fn compile_with_distinct_mode(
        config: DeploymentConfig,
        yaml: &str,
        output: CorrelationOutput,
        distinct_mode: DistinctMode,
    ) -> Result<Self, DeploymentError> {
        if yaml.len() > MAX_YAML_BYTES {
            return Err(DeploymentError::Limit);
        }
        Self::build(config, yaml.into(), None, output, distinct_mode)
    }
    fn build(
        config: DeploymentConfig,
        yaml: Arc<str>,
        expected: Option<&str>,
        output: CorrelationOutput,
        distinct_mode: DistinctMode,
    ) -> Result<Self, DeploymentError> {
        Self::build_shared(config, yaml, expected, output, distinct_mode, None, None)
    }
    /// Share validated immutable rule data across a registry package's selections.
    pub(crate) fn compile_managed(
        config: DeploymentConfig,
        yaml: &str,
        admission: crate::registry::AdmissionValidity,
    ) -> Result<Self, DeploymentError> {
        if yaml.len() > MAX_YAML_BYTES {
            return Err(DeploymentError::Limit);
        }
        Self::build_shared(
            config,
            yaml.into(),
            None,
            CorrelationOutput::WindowAggregates,
            DistinctMode::Exact,
            None,
            Some(admission),
        )
    }
    pub(crate) fn compile_sibling(
        &self,
        config: DeploymentConfig,
    ) -> Result<Self, DeploymentError> {
        Self::build_shared(
            config,
            Arc::clone(&self.yaml),
            None,
            self.output,
            self.distinct_mode,
            Some(Arc::clone(&self.rules)),
            self.binding.admission,
        )
    }
    fn build_shared(
        config: DeploymentConfig,
        yaml: Arc<str>,
        expected: Option<&str>,
        output: CorrelationOutput,
        distinct_mode: DistinctMode,
        shared: Option<Arc<SigmaCollection>>,
        admission: Option<crate::registry::AdmissionValidity>,
    ) -> Result<Self, DeploymentError> {
        if yaml.len() > MAX_YAML_BYTES {
            return Err(DeploymentError::Limit);
        }
        for (value, max) in [
            (&config.tenant, 1024),
            (&config.stream, 256),
            (&config.release, 1024),
            (&config.rule_id, 1024),
        ] {
            if value.trim().is_empty() || value.len() > max || value.chars().any(char::is_control) {
                return Err(DeploymentError::Identity);
            }
        }
        let mut hash = Sha256::new();
        hash.update(b"rsigma-deployment-v1");
        for field in [
            &config.tenant,
            &config.stream,
            &config.release,
            &config.rule_id,
            yaml.as_ref(),
        ] {
            hash.update(u64::try_from(field.len())?.to_be_bytes());
            hash.update(field.as_bytes());
        }
        hash.update(config.compiler);
        hash.update(config.origin.to_be_bytes());
        hash.update(config.cadence.to_be_bytes());
        hash.update(config.allowed_lateness.to_be_bytes());
        hash.update(config.page_limit.to_be_bytes());
        if let Some(origin) = config.session_history {
            hash.update(b"session-history-v1");
            hash.update(origin.to_be_bytes());
        }
        if output == CorrelationOutput::Events {
            hash.update(b"correlation-events-v1");
        }
        if distinct_mode == DistinctMode::Hll {
            hash.update(b"distinct-combined64-17-v1");
        }
        if let Some(validity) = admission {
            hash.update(b"registry-managed-admission-v1");
            hash.update(validity.from.to_be_bytes());
            hash.update(validity.until.to_be_bytes());
        }
        let mut revision = String::with_capacity(REVISION_PREFIX.len() + 64);
        revision.push_str(REVISION_PREFIX);
        for byte in hash.finalize() {
            write!(&mut revision, "{byte:02x}")?;
        }
        if expected.is_some_and(|expected| expected != revision) {
            return Err(DeploymentError::Mismatch);
        }
        let rules = match shared {
            Some(rules) => rules,
            None => {
                let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
                if rules.len().saturating_add(rules.diagnostics.len())
                    > crate::PreparationLimits::default().max_rules
                {
                    return Err(DeploymentError::Limit);
                }
                if !rules.diagnostics.is_empty() {
                    return Err(DeploymentError::Diagnostics(rules.diagnostics));
                }
                Arc::new(rsigma_data::expand_filters(&rules)?)
            }
        };
        let selected = rules
            .rules
            .iter()
            .map(|r| r.id.as_deref())
            .chain(rules.correlations.iter().map(|r| r.id.as_deref()))
            .filter(|id| *id == Some(config.rule_id.as_str()))
            .count();
        if selected != 1 {
            return Err(DeploymentError::Rule);
        }
        if output == CorrelationOutput::Events
            && !rules.correlations.is_empty()
            && config.session_history.is_none()
        {
            return Err(crate::source::SourceError::InsufficientHistory.into());
        }
        let schedule = match config.session_history {
            Some(origin) if output == CorrelationOutput::Events => Schedule::with_event_history(
                config.origin,
                config.cadence,
                config.allowed_lateness,
                config.page_limit,
                &rules,
                origin,
            )?,
            Some(origin) => Schedule::with_session_history(
                config.origin,
                config.cadence,
                config.allowed_lateness,
                config.page_limit,
                &rules,
                origin,
            )?,
            None => Schedule::new(
                config.origin,
                config.cadence,
                config.allowed_lateness,
                config.page_limit,
                &rules,
            )?,
        };
        let binding = Arc::new(Binding {
            admission,
            tenant: config.tenant.clone(),
            stream: config.stream.clone(),
            revision,
        });
        Ok(Self {
            distinct_mode,
            output,
            config,
            yaml,
            rules,
            schedule,
            binding,
        })
    }
    pub fn distinct_mode(&self) -> DistinctMode {
        self.distinct_mode
    }
    pub fn correlation_output(&self) -> CorrelationOutput {
        self.output
    }
    pub fn revision(&self) -> &str {
        &self.binding.revision
    }
    pub fn release(&self) -> &str {
        &self.config.release
    }
    pub fn stream(&self) -> &str {
        &self.config.stream
    }
    pub fn tenant(&self) -> &str {
        &self.config.tenant
    }
    pub fn rule_id(&self) -> &str {
        &self.config.rule_id
    }
    /// Digest of the exact retained rule bundle, including referenced rules.
    /// Distinct from the deployment identity, which also pins compiler/policy.
    pub fn rule_bundle_digest(&self) -> [u8; 32] {
        Sha256::digest(self.yaml.as_bytes()).into()
    }
    pub(crate) fn correlation_rule(&self) -> Option<&rsigma_parser::CorrelationRule> {
        self.rules
            .correlations
            .iter()
            .find(|rule| rule.id.as_deref() == Some(self.rule_id()))
    }
    pub(crate) fn correlation_type(&self) -> Option<rsigma_parser::CorrelationType> {
        self.correlation_rule().map(|rule| rule.correlation_type)
    }
    pub fn schedule(&self) -> Schedule {
        self.schedule
    }
    pub fn origin(&self) -> i64 {
        self.config.origin
    }
    pub fn page_limit(&self) -> u16 {
        self.config.page_limit
    }
    /// Retain these bytes durably before admitting this deployment. The bundle
    /// contains rule literals: it is confidential deployment data, not a log.
    pub fn encode(&self) -> Result<Vec<u8>, DeploymentError> {
        if self.binding.admission.is_some() {
            return Err(DeploymentError::Mismatch);
        }
        let bytes = serde_json::to_vec(&Encoded {
            distinct_mode: self.distinct_mode,
            output: self.output,
            version: if self.distinct_mode == DistinctMode::Hll {
                4
            } else if self.output == CorrelationOutput::Events {
                3
            } else if self.config.session_history.is_some() {
                2
            } else {
                1
            },
            config: &self.config,
            yaml: &self.yaml,
        })?;
        if bytes.len() > MAX_BUNDLE_BYTES {
            return Err(DeploymentError::Limit);
        }
        Ok(bytes)
    }
    /// Size is checked before JSON decoding; exact identity is checked before
    /// accepting the bundle. The caller must also bound file/network reads.
    pub fn restore(
        bytes: &[u8],
        revision: &str,
        running_compiler: [u8; 32],
    ) -> Result<Self, DeploymentError> {
        if bytes.len() > MAX_BUNDLE_BYTES {
            return Err(DeploymentError::Limit);
        }
        let saved: Saved = serde_json::from_slice(bytes)?;
        if !matches!(
            (
                saved.version,
                saved.config.session_history.is_some(),
                saved.output,
                saved.distinct_mode,
            ),
            (
                1,
                false,
                CorrelationOutput::WindowAggregates,
                DistinctMode::Exact
            ) | (
                2,
                true,
                CorrelationOutput::WindowAggregates,
                DistinctMode::Exact
            ) | (3, _, CorrelationOutput::Events, DistinctMode::Exact)
                | (4, _, _, DistinctMode::Hll)
        ) {
            return Err(DeploymentError::Version);
        }
        if saved.config.compiler != running_compiler {
            return Err(DeploymentError::Compiler);
        }
        Self::build(
            saved.config,
            saved.yaml.into(),
            Some(revision),
            saved.output,
            saved.distinct_mode,
        )
    }
    pub(crate) fn bind(
        &self,
        mut draft: PreparedSelect,
    ) -> Result<PreparedSelect, DeploymentError> {
        let source = draft.source.as_ref().ok_or(DeploymentError::Mismatch)?;
        if draft.rule_id() != self.config.rule_id || source.tenant != self.config.tenant {
            return Err(DeploymentError::Mismatch);
        }
        self.validate_window(source.window)?;
        draft.admission = self.binding.admission;
        draft.deployment = Some(Arc::clone(&self.binding));
        Ok(draft)
    }
    pub(crate) fn validate_window(&self, window: ScanWindow) -> Result<(), DeploymentError> {
        let expected = self
            .schedule
            .backfill(window.from_micros(), window.to_micros(), window.to_micros())?
            .next()
            .ok_or(DeploymentError::Mismatch)??;
        if expected.window() != window {
            return Err(DeploymentError::Mismatch);
        }
        Ok(())
    }
    /// Prepare display events using an authoritative original JSON-text column.
    /// The source must declare exact non-null String storage in every tier.
    /// Column selection is bound by the prepared query fingerprint.
    pub fn prepare_with_originals(
        &self,
        source: &SourceManifest,
        interval: ScheduledInterval,
        original_event_column: &str,
    ) -> Result<PreparedSelect, DeploymentError> {
        self.prepare_mode(
            source,
            interval,
            self.distinct_mode,
            Some(original_event_column),
        )
    }
    pub fn prepare(
        &self,
        source: &SourceManifest,
        interval: ScheduledInterval,
    ) -> Result<PreparedSelect, DeploymentError> {
        self.prepare_mode(source, interval, self.distinct_mode, None)
    }
    fn prepare_mode(
        &self,
        source: &SourceManifest,
        interval: ScheduledInterval,
        distinct_mode: DistinctMode,
        original: Option<&str>,
    ) -> Result<PreparedSelect, DeploymentError> {
        self.validate_window(interval.window())?;
        let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
        backend.distinct_mode = distinct_mode;
        backend.correlation_event_field = original.map(str::to_owned);
        let queries = crate::source::prepare_scan_backend_with_output(
            &self.rules,
            source,
            interval.window(),
            backend,
            self.output,
        )?;
        self.bind(
            queries
                .into_iter()
                .find(|draft| draft.rule_id() == self.config.rule_id)
                .ok_or(DeploymentError::Rule)?,
        )
    }
    /// Compile the complete collection once, preserving converter `generate`
    /// semantics. Registry binds each emitted query to its selected deployment.
    pub(crate) fn prepare_collection(
        &self,
        source: &SourceManifest,
        interval: ScheduledInterval,
    ) -> Result<Vec<PreparedSelect>, DeploymentError> {
        self.validate_window(interval.window())?;
        let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
        backend.distinct_mode = self.distinct_mode;
        Ok(crate::source::prepare_scan_backend_with_output(
            &self.rules,
            source,
            interval.window(),
            backend,
            self.output,
        )?)
    }
    /// Prepare full exact replay of an estimated request against its retained source.
    /// The host must keep that source immutable and use fresh authorization and
    /// a separate logical invocation. This does not recheck only positive matches.
    pub fn prepare_exact_confirmation(
        &self,
        estimated: &ApprovedSelect,
        source: &SourceManifest,
        interval: ScheduledInterval,
    ) -> Result<PreparedSelect, DeploymentError> {
        if self.distinct_mode != DistinctMode::Hll
            || estimated.distinct_mode() != DistinctMode::Hll
            || estimated.deployment_revision() != Some(self.revision())
            || estimated.rule_id() != self.rule_id()
            || estimated
                .source
                .as_ref()
                .is_none_or(|s| s.window != interval.window())
        {
            return Err(DeploymentError::ConfirmationContext);
        }
        let mut draft = self.prepare_mode(
            source,
            interval,
            DistinctMode::Exact,
            estimated.original_event_column.as_deref(),
        )?;
        if draft.source_id() != estimated.source_id()
            || draft.evaluation_time_micros != estimated.evaluation_time_micros()
        {
            return Err(DeploymentError::ConfirmationContext);
        }
        draft.confirmation_of = Some(*estimated.fingerprint());
        Ok(draft)
    }
}
