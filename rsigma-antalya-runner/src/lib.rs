//! Bounded Antalya execution adapter. The host retains durable intent and
//! accepts results. References to LO describe this contract for hosts using
//! the separate `rsigma-antalya-lo` dispatch adapter.
//! SQL conversion requires no I/O. This crate has no persistence backend.
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::unimplemented
)]

pub mod alerts;
pub mod batch;
pub mod catalog;
pub mod data;
pub mod deployment;
pub mod execution;
pub mod output;
pub mod registry;
pub mod scheduler;
pub mod source;
mod statement;
#[cfg(feature = "iceberg-wildcard")]
pub mod wildcard;

use antalya_rs::{AuthorizationContext, AuthorizedRequest, Endpoint, Format, Parameter, Query};
use rsigma_convert::backends::clickhouse::{CORRELATION_PLANNING_DEFAULTS, ClickHouseBackend};
use rsigma_parser::SigmaCollection;
use std::{
    collections::{BTreeMap, btree_map::Entry},
    fmt,
    sync::Arc,
};

#[derive(thiserror::Error)]
pub enum Error {
    #[error("registry admission failed")]
    Registry(#[from] registry::RegistryError),
    #[error("Sigma filter validation failed")]
    Filter(#[from] rsigma_data::FilterError),
    #[error("unsupported execution profile")]
    UnsupportedProfile,
    #[error("fixed evaluation time is required")]
    MissingEvaluationTime,
    #[error("stable event identity column is required")]
    MissingEventIdentity,
    #[error("stable rule identity is required")]
    MissingRuleIdentity,
    #[error("snapshot identity proof does not cover the authorized reader")]
    SnapshotIdentityAuthority,
    #[error("conflicting query settings")]
    SettingConflict,
    #[error("invalid client request")]
    Client(#[source] antalya_rs::Error),
    #[error("rule conversion failed")]
    Conversion(#[source] Box<rsigma_convert::ConvertError>),
    #[error("conversion requires unsupported approximation")]
    ConversionWarning,
    #[error("expected one SELECT for each emitted rule")]
    QueryCount,
    #[error("collection contains parsing diagnostics")]
    CollectionDiagnostics,
    #[error("statement is outside the supported SELECT profile")]
    Statement,
    #[error("preparation limit exceeded: {0:?}")]
    Limit(Resource),
    #[error("request metadata serialization failed")]
    Serialization(#[from] serde_json::Error),
    #[error("invalid preparation limits")]
    InvalidLimits,
    #[error("invalid query parser byte limit")]
    QueryParserLimit(#[source] std::num::ParseIntError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Resource {
    Rules,
    Settings,
    SettingBytes,
    QueryBytes,
    TotalSqlBytes,
}

#[derive(Debug, Clone, Copy)]
pub struct PreparationLimits {
    pub max_rules: usize,
    pub max_settings: usize,
    pub max_setting_bytes: usize,
    pub max_query_bytes: usize,
    pub max_total_sql_bytes: usize,
}

impl Default for PreparationLimits {
    fn default() -> Self {
        Self {
            max_rules: 1024,
            max_settings: 64,
            max_setting_bytes: 8192,
            max_query_bytes: 1_048_576,
            max_total_sql_bytes: 16 * 1024 * 1024,
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Converter sources may contain confidential rule literals. Preserve
        // them for explicit inspection, not implicit error/debug logging.
        fmt::Display::fmt(self, f)
    }
}

impl From<rsigma_convert::ConvertError> for Error {
    fn from(source: rsigma_convert::ConvertError) -> Self {
        Self::Conversion(Box::new(source))
    }
}

impl From<antalya_rs::Error> for Error {
    fn from(source: antalya_rs::Error) -> Self {
        Self::Client(source)
    }
}

pub use rsigma_convert::backends::clickhouse::DistinctMode;

pub struct PreparedSelect {
    registry: Option<Arc<registry::RegistryBinding>>,
    detection_plan: Option<batch::DetectionPlan>,
    json_value_ranges: Vec<std::ops::Range<usize>>,
    correlation_plan: Option<batch::CorrelationPlan>,
    distinct_mode: DistinctMode,
    confirmation_of: Option<[u8; 32]>,
    original_event_column: Option<String>,
    deployment: Option<Arc<deployment::Binding>>,
    sql: String,
    query_id: String,
    rule_id: String,
    evaluation_time_micros: i64,
    evaluation_time_nanos: Option<i64>,
    source: Option<Arc<source::SourceBinding>>,
    profile: Option<alerts::HitProfile>,
    settings: Arc<BTreeMap<String, String>>,
    parameters: Arc<BTreeMap<String, Parameter>>,
    database: Option<String>,
}

/// Immutable approved SELECT, with the rule identity retained for its result.
pub struct ApprovedSelect {
    registry: Option<Arc<registry::RegistryBinding>>,
    distinct_mode: DistinctMode,
    confirmation_of: Option<[u8; 32]>,
    original_event_column: Option<String>,
    deployment: Option<Arc<deployment::Binding>>,
    request: AuthorizedRequest,
    endpoint: Endpoint,
    rule_id: String,
    evaluation_time_micros: i64,
    evaluation_time_nanos: Option<i64>,
    source: Option<Arc<source::SourceBinding>>,
    profile: Option<alerts::HitProfile>,
    fingerprint: [u8; 32],
}

impl ApprovedSelect {
    pub fn registry_binding(&self) -> Option<&registry::RegistryBinding> {
        self.registry.as_deref()
    }
    pub fn validate_registry(&self) -> Result<(), registry::RegistryError> {
        self.registry
            .as_ref()
            .map_or(Ok(()), |binding| binding.validate_now())
    }
    /// Actual output accuracy, including estimated dependencies.
    pub fn distinct_mode(&self) -> DistinctMode {
        self.distinct_mode
    }
    pub fn confirmation_of(&self) -> Option<&[u8; 32]> {
        self.confirmation_of.as_ref()
    }
    pub fn deployment_revision(&self) -> Option<&str> {
        self.deployment.as_ref().map(|d| d.revision.as_str())
    }
    pub fn source_manifest(&self) -> Option<&serde_json::Value> {
        self.source.as_ref().map(|s| &s.manifest)
    }
    pub fn source_id(&self) -> Option<&str> {
        self.source.as_ref().map(|s| s.id.as_str())
    }
    pub fn hit_profile(&self) -> Option<&alerts::HitProfile> {
        self.profile.as_ref()
    }
    pub fn evaluation_time_micros(&self) -> i64 {
        self.evaluation_time_micros
    }
    pub fn evaluation_time_nanos(&self) -> Option<i64> {
        self.evaluation_time_nanos
    }
    pub fn fingerprint(&self) -> &[u8; 32] {
        &self.fingerprint
    }
    pub fn query_id(&self) -> &str {
        self.request.query_id()
    }
    pub fn receipt_id(&self) -> &str {
        self.request.receipt_id()
    }
    pub fn rule_id(&self) -> &str {
        &self.rule_id
    }
}

impl fmt::Debug for PreparedSelect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedSelect")
            .field("sql_bytes", &self.sql.len())
            .field("settings_count", &self.settings.len())
            .finish_non_exhaustive()
    }
}

impl PreparedSelect {
    pub fn registry_binding(&self) -> Option<&registry::RegistryBinding> {
        self.registry.as_deref()
    }
    pub fn validate_registry(&self) -> Result<(), registry::RegistryError> {
        self.registry
            .as_ref()
            .map_or(Ok(()), |binding| binding.validate_now())
    }
    /// Actual output accuracy, including estimated dependencies.
    pub fn distinct_mode(&self) -> DistinctMode {
        self.distinct_mode
    }
    pub fn confirmation_of(&self) -> Option<&[u8; 32]> {
        self.confirmation_of.as_ref()
    }
    pub fn deployment_revision(&self) -> Option<&str> {
        self.deployment.as_ref().map(|d| d.revision.as_str())
    }
    pub fn parameters(&self) -> &BTreeMap<String, Parameter> {
        &self.parameters
    }
    pub fn source_manifest(&self) -> Option<&serde_json::Value> {
        self.source.as_ref().map(|s| &s.manifest)
    }
    pub fn source_id(&self) -> Option<&str> {
        self.source.as_ref().map(|s| s.id.as_str())
    }
    pub fn hit_profile(&self) -> Option<&alerts::HitProfile> {
        self.profile.as_ref()
    }
    pub fn sql(&self) -> &str {
        &self.sql
    }
    pub fn query_id(&self) -> &str {
        &self.query_id
    }
    pub fn rule_id(&self) -> &str {
        &self.rule_id
    }
    pub fn database(&self) -> Option<&str> {
        self.database.as_deref()
    }
    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.settings
    }
    /// Freeze a host-approved request. The caller owns the authorization decision.
    pub fn authorize(
        self,
        endpoint: Endpoint,
        authorization: AuthorizationContext,
    ) -> Result<ApprovedSelect, Error> {
        self.validate_registry()?;
        if let Some(proof) = self
            .source
            .as_ref()
            .and_then(|source| source.identity_proof.as_ref())
            && !proof.matches_authority(&endpoint, &authorization.expected_principal)
        {
            return Err(Error::SnapshotIdentityAuthority);
        }
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        fn field(hash: &mut Sha256, value: &[u8]) -> Result<(), Error> {
            let len = u64::try_from(value.len()).map_err(|_| Error::Limit(Resource::QueryBytes))?;
            hash.update(len.to_be_bytes());
            hash.update(value);
            Ok(())
        }
        if let Some(nanos) = self.evaluation_time_nanos {
            hash.update(b"rsigma-approved-select-nanos-v1");
            hash.update(nanos.to_be_bytes());
        } else {
            hash.update(b"rsigma-approved-select-v2");
        }
        hash.update(self.evaluation_time_micros.to_be_bytes());
        field(&mut hash, self.rule_id.as_bytes())?;
        field(&mut hash, self.sql.as_bytes())?;
        field(&mut hash, self.database.as_deref().unwrap_or("").as_bytes())?;
        hash.update(
            u64::try_from(self.settings.len())
                .map_err(|_| Error::Limit(Resource::Settings))?
                .to_be_bytes(),
        );
        for (name, value) in self.settings.iter() {
            field(&mut hash, name.as_bytes())?;
            field(&mut hash, value.as_bytes())?;
        }
        hash.update(
            u64::try_from(self.parameters.len())
                .map_err(|_| Error::Limit(Resource::Settings))?
                .to_be_bytes(),
        );
        for (name, value) in self.parameters.iter() {
            field(&mut hash, name.as_bytes())?;
            match value {
                Parameter::String(value) => {
                    hash.update([0]);
                    field(&mut hash, value.as_bytes())?;
                }
                Parameter::Int64(value) => {
                    hash.update([1]);
                    hash.update(value.to_be_bytes());
                }
                Parameter::UInt64(value) => {
                    hash.update([2]);
                    hash.update(value.to_be_bytes());
                }
                Parameter::Bool(value) => {
                    hash.update([3, u8::from(*value)]);
                }
                Parameter::Null => {
                    hash.update([4]);
                }
            }
        }
        field(
            &mut hash,
            self.source
                .as_ref()
                .map_or("", |s| s.id.as_str())
                .as_bytes(),
        )?;
        field(&mut hash, &serde_json::to_vec(&self.profile)?)?;
        if let Some(binding) = &self.deployment {
            hash.update(b"deployment-v1");
            for value in [&binding.tenant, &binding.stream, &binding.revision] {
                field(&mut hash, value.as_bytes())?;
            }
        }
        if self.distinct_mode == DistinctMode::Hll {
            hash.update(b"distinct-combined64-17-v1");
        }
        if let Some(original) = self.confirmation_of {
            hash.update(b"exact-confirmation-v1");
            hash.update(original);
        }
        if let Some(binding) = &self.registry {
            hash.update(b"registry-v2");
            field(&mut hash, &serde_json::to_vec(binding.as_ref())?)?;
        }
        let fingerprint = hash.finalize().into();
        let mut query = Query::new(self.sql, self.query_id)?;
        if let Some(database) = self.database {
            query = query.database(&database)?;
        }
        let settings = Arc::try_unwrap(self.settings).unwrap_or_else(|shared| (*shared).clone());
        for (name, value) in settings {
            query = query.setting(&name, value)?;
        }
        let parameters =
            Arc::try_unwrap(self.parameters).unwrap_or_else(|shared| (*shared).clone());
        for (name, value) in parameters {
            query = query.parameter(&name, value)?;
        }
        Ok(ApprovedSelect {
            registry: self.registry,
            distinct_mode: self.distinct_mode,
            confirmation_of: self.confirmation_of,
            original_event_column: self.original_event_column,
            deployment: self.deployment,
            endpoint: endpoint.clone(),
            source: self.source,
            profile: self.profile,
            evaluation_time_micros: self.evaluation_time_micros,
            evaluation_time_nanos: self.evaluation_time_nanos,
            fingerprint,
            rule_id: self.rule_id,
            request: AuthorizedRequest::new(query, endpoint, Format::ArrowStream, authorization)?,
        })
    }
}

/// Prepare individual converter results for review before authorization.
/// Source metadata and the bounded source interval remain host responsibilities.
pub fn prepare(
    collection: &SigmaCollection,
    backend: ClickHouseBackend,
    host_settings: BTreeMap<String, String>,
) -> Result<Vec<PreparedSelect>, Error> {
    prepare_with_limits(
        collection,
        backend,
        host_settings,
        PreparationLimits::default(),
    )
}

/// Correlation result semantics; both modes execute SQL on the admitted source.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CorrelationOutput {
    #[default]
    WindowAggregates,
    Events,
}
impl CorrelationOutput {
    pub(crate) fn is_default(&self) -> bool {
        *self == Self::WindowAggregates
    }
    fn format(self) -> &'static str {
        match self {
            Self::WindowAggregates => "default",
            Self::Events => "correlation_events",
        }
    }
}

pub fn prepare_with_limits(
    collection: &SigmaCollection,
    backend: ClickHouseBackend,
    host_settings: BTreeMap<String, String>,
    limits: PreparationLimits,
) -> Result<Vec<PreparedSelect>, Error> {
    prepare_with_output(
        collection,
        backend,
        host_settings,
        limits,
        CorrelationOutput::WindowAggregates,
    )
}

/// Prepare exact per-trigger alerts or checkpoint aggregates under the same
/// resource/settings/authorization contract. Event replay needs complete history.
pub fn prepare_with_output(
    collection: &SigmaCollection,
    mut backend: ClickHouseBackend,
    mut host_settings: BTreeMap<String, String>,
    limits: PreparationLimits,
    output_mode: CorrelationOutput,
) -> Result<Vec<PreparedSelect>, Error> {
    if limits.max_query_bytes == 0 || limits.max_query_bytes > 1_048_576 {
        return Err(Error::InvalidLimits);
    }
    if !collection.diagnostics.is_empty() {
        return Err(Error::CollectionDiagnostics);
    }
    let rules = collection
        .rules
        .len()
        .checked_add(collection.correlations.len())
        .and_then(|count| count.checked_add(collection.filters.len()))
        .ok_or(Error::Limit(Resource::Rules))?;
    check_limit(rules, limits.max_rules, Resource::Rules)?;
    let expanded;
    let collection = if collection.filters.is_empty() {
        collection
    } else {
        expanded = rsigma_data::expand_filters(collection)?;
        &expanded
    };
    backend.validate_options()?;
    let evaluation_time_micros = backend
        .as_of_unix_nanos
        .map(|v| v.div_euclid(1000))
        .or(backend.as_of_unix_micros)
        .ok_or(Error::MissingEvaluationTime)?;
    if backend.event_id_field.as_deref().is_none_or(str::is_empty) {
        return Err(Error::MissingEventIdentity);
    }
    if backend.allow_approximate_session || backend.json_field.is_some() {
        return Err(Error::UnsupportedProfile);
    }
    check_limit(
        backend.settings.len(),
        limits.max_settings,
        Resource::Settings,
    )?;
    check_limit(host_settings.len(), limits.max_settings, Resource::Settings)?;
    // Retain which planning values were explicit: host options may override
    // implicit defaults, but two disagreeing explicit declarations still fail.
    let explicit_planning_settings = CORRELATION_PLANNING_DEFAULTS
        .map(|(name, _)| (name, backend.settings.iter().any(|(key, _)| key == name)));
    // Bound caller-owned settings before adding semantic/planning defaults,
    // then account for all effective settings as well.
    let backend_settings = if collection.correlations.is_empty() {
        backend.take_query_settings()?
    } else {
        backend.take_correlation_query_settings()?
    };
    check_limit(
        backend_settings.len(),
        limits.max_settings,
        Resource::Settings,
    )?;
    let mut setting_bytes = 0_usize;
    for (name, value) in backend_settings
        .iter()
        .map(|(name, value)| (name, value))
        .chain(host_settings.iter())
    {
        setting_bytes = setting_bytes
            .checked_add(name.len())
            .and_then(|n| n.checked_add(value.len()))
            .ok_or(Error::Limit(Resource::SettingBytes))?;
        check_limit(
            setting_bytes,
            limits.max_setting_bytes,
            Resource::SettingBytes,
        )?;
    }
    for (name, value) in backend_settings {
        match host_settings.entry(name) {
            Entry::Vacant(slot) => {
                slot.insert(value);
            }
            Entry::Occupied(slot) if slot.get() != &value => {
                let implicit_planning_default = !collection.correlations.is_empty()
                    && explicit_planning_settings
                        .iter()
                        .any(|(name, explicit)| *name == slot.key().as_str() && !*explicit);
                if !implicit_planning_default {
                    return Err(Error::SettingConflict);
                }
            }
            Entry::Occupied(_) => {}
        }
    }
    // The HTTP parser reads this setting before SQL, including source prefixes.
    // Match the already-enforced preparation ceiling and reserve the client's
    // fixed format suffix; do not rely on the smaller server default.
    if let Entry::Vacant(slot) = host_settings.entry("max_query_size".into()) {
        let value = limits
            .max_query_bytes
            .checked_add(FORMAT_SUFFIX_BYTES)
            .ok_or(Error::Limit(Resource::QueryBytes))?
            .to_string();
        setting_bytes = setting_bytes
            .checked_add(slot.key().len())
            .and_then(|bytes| bytes.checked_add(value.len()))
            .ok_or(Error::Limit(Resource::SettingBytes))?;
        check_limit(
            setting_bytes,
            limits.max_setting_bytes,
            Resource::SettingBytes,
        )?;
        slot.insert(value);
    }
    let query_byte_limit = effective_query_limit(&host_settings, limits.max_query_bytes)?;
    check_limit(host_settings.len(), limits.max_settings, Resource::Settings)?;
    // Delegate reserved-setting checks to the client, before exposing a draft
    // to host authorization. The real SQL is moved into Query only at freeze.
    let mut validator = Query::new("SELECT 1", "setting-validation")?;
    for (name, value) in &host_settings {
        validator = validator.setting(name, value.clone())?;
    }
    let settings = Arc::new(host_settings);
    let output =
        rsigma_convert::convert_collection(&backend, collection, &[], output_mode.format())?;
    if let Some((_, source)) = output.errors.into_iter().next() {
        return Err(source.into());
    }
    let mut prepared = Vec::with_capacity(output.queries.len());
    let mut total_sql_bytes = 0_usize;
    for mut result in output.queries {
        let mut distinct_mode = DistinctMode::Exact;
        for warning in &result.warnings {
            if backend.distinct_mode == DistinctMode::Hll
                && warning == rsigma_convert::backends::clickhouse::DISTINCT_ESTIMATE_WARNING
            {
                distinct_mode = DistinctMode::Hll;
            } else {
                return Err(Error::ConversionWarning);
            }
        }
        let rule_id = result
            .rule_id
            .filter(|id| !id.is_empty())
            .ok_or(Error::MissingRuleIdentity)?;
        if result.queries.len() != 1 {
            return Err(Error::QueryCount);
        }
        let sql = result.queries.pop().ok_or(Error::QueryCount)?;
        check_limit(sql.len(), query_byte_limit, Resource::QueryBytes)?;
        total_sql_bytes = total_sql_bytes
            .checked_add(sql.len())
            .ok_or(Error::Limit(Resource::TotalSqlBytes))?;
        check_limit(
            total_sql_bytes,
            limits.max_total_sql_bytes,
            Resource::TotalSqlBytes,
        )?;
        statement::validate(&sql)?;
        let correlation_plan = if output_mode == CorrelationOutput::WindowAggregates {
            if let Some(rule) = collection
                .correlations
                .iter()
                .find(|r| r.id.as_deref() == Some(&rule_id))
            {
                if let [reference] = rule.rules.as_slice() {
                    if let Some(detection) = collection.rules.iter().find(|d| {
                        d.id.as_ref() == Some(reference) || d.name.as_ref() == Some(reference)
                    }) {
                        backend
                            .plan_shared_tumbling_member(detection, rule)?
                            .map(batch::CorrelationPlan::new)
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };
        let json_value_ranges =
            if backend.json_string_field.is_some() && sql.starts_with(batch::DETECTION_HEAD) {
                collection
                    .rules
                    .iter()
                    .find(|rule| rule.id.as_deref() == Some(&rule_id))
                    .map(|rule| backend.shared_json_value_ranges(rule, output_mode.format(), &sql))
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
        prepared.push(PreparedSelect {
            json_value_ranges,
            registry: None,
            detection_plan: None,
            correlation_plan,
            distinct_mode,
            confirmation_of: None,
            original_event_column: backend.correlation_event_field.clone(),
            deployment: None,
            source: None,
            profile: None,
            parameters: Arc::new(BTreeMap::new()),
            evaluation_time_micros,
            evaluation_time_nanos: backend.as_of_unix_nanos,
            sql,
            rule_id,
            query_id: uuid::Uuid::new_v4().to_string(),
            settings: Arc::clone(&settings),
            database: backend.database.clone(),
        });
    }
    // Optional sharing metadata shares the preparation byte ceiling with SQL.
    let retained = prepared.iter().try_fold(total_sql_bytes, |bytes, draft| {
        let correlation_bytes = draft
            .correlation_plan
            .as_ref()
            .map_or(0, |p| p.member.retained_bytes());
        let range_bytes = std::mem::size_of::<std::ops::Range<usize>>()
            .checked_mul(draft.json_value_ranges.capacity())?;
        bytes
            .checked_add(correlation_bytes)?
            .checked_add(range_bytes)
    });
    if retained.is_none_or(|n| n > limits.max_total_sql_bytes) {
        for draft in &mut prepared {
            draft.correlation_plan = None;
            draft.json_value_ranges = Vec::new();
        }
    }
    Ok(prepared)
}

// ApprovedSelect fixes ArrowStream; the HTTP client may append this suffix.
const FORMAT_SUFFIX_BYTES: usize = "\nFORMAT ".len() + Format::ArrowStream.as_str().len();

fn effective_query_limit(
    settings: &BTreeMap<String, String>,
    requested: usize,
) -> Result<usize, Error> {
    let Some(value) = settings.get("max_query_size") else {
        return Ok(requested);
    };
    let parser = value.parse::<usize>().map_err(Error::QueryParserLimit)?;
    if parser == 0 {
        return Err(Error::InvalidLimits);
    }
    let sql = parser
        .checked_sub(FORMAT_SUFFIX_BYTES)
        .ok_or(Error::Limit(Resource::QueryBytes))?;
    Ok(requested.min(sql))
}

fn check_limit(actual: usize, limit: usize, resource: Resource) -> Result<(), Error> {
    if actual > limit {
        Err(Error::Limit(resource))
    } else {
        Ok(())
    }
}
