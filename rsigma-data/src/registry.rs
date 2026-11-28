//! Decode immutable Git rule packages and a tenant exception snapshot at preparation time.

use crate::{FilterError, expand_filters};
use rsigma_parser::{
    CollectionDiagnostic, ConditionExpr, FilterRule, FilterRuleTarget, SigmaCollection,
    SigmaParserError, parse_sigma_yaml,
};
use serde::{Deserialize, Deserializer, Serialize, de};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fmt, marker::PhantomData};

mod site;
mod yaml_budget;
pub use site::{
    ExceptionMode, PreparedObservation, RawPackageV2, SiteExceptionRevision, SnapshotV2,
};

/// Maximum size of the exact retained JSON bytes.
pub const MAX_PACKAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_YAML_BYTES: usize = 262_144;
const MAX_ITEMS: usize = 128;
const MAX_DOCUMENTS: usize = 1_024;
const MAX_IDENTIFIER_BYTES: usize = 128;
const MAX_PATH_BYTES: usize = 1_024;
const MAX_REASON_BYTES: usize = 8_192;
const MAX_LEASE_SECONDS: i64 = 300;

/// Exact execution scope selected by the trusted host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub tenant: String,
    pub environment: String,
    pub pipeline: String,
}

/// Lowercase SHA-256 identities for the host's retained compilation inputs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub compiler: String,
    pub processing: String,
    pub catalogue: String,
}

/// An approved exception revision in a tenant snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExceptionRevision {
    pub id: String,
    pub revision: i64,
    pub tenant: String,
    #[serde(deserialize_with = "required_nullable")]
    pub environment: Option<String>,
    #[serde(deserialize_with = "required_nullable")]
    pub pipeline: Option<String>,
    pub rule_commit: String,
    pub rule_ids: Vec<String>,
    pub filter_yaml: String,
    pub valid_from: i64,
    pub valid_until: i64,
    pub reason: String,
}

/// The approved revisions visible to a tenant during a bounded lease.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub version: u32,
    pub tenant: String,
    pub generation: i64,
    pub issued_at: i64,
    pub valid_until: i64,
    #[serde(deserialize_with = "object_list")]
    pub exceptions: Vec<ExceptionRevision>,
}

/// One regular file from an immutable Git commit, with exact UTF-8 contents.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleFile {
    pub path: String,
    pub content: String,
}

/// Transport format for a package. Use [`PreparedPackage::decode`] before use.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RawPackage {
    pub version: u32,
    pub commit: String,
    #[serde(deserialize_with = "object")]
    pub scope: Scope,
    #[serde(deserialize_with = "object")]
    pub context: Context,
    #[serde(deserialize_with = "object_list")]
    pub rules: Vec<RuleFile>,
    #[serde(deserialize_with = "object")]
    pub snapshot: Snapshot,
}

/// A package qualified for a particular scope, context and validity interval.
#[derive(Debug)]
pub struct PreparedPackage {
    version: u32,
    bytes: Vec<u8>,
    collection: SigmaCollection,
    original_collection: SigmaCollection,
    observations: Vec<PreparedObservation>,
    package_id: String,
    scope: Scope,
    context: Context,
    generation: i64,
    valid_from: i64,
    valid_until: i64,
    yaml: String,
    rule_ids: Vec<String>,
}

/// Errors validating a package's wire format, identity, lease or Sigma content.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("registry package exceeds an input or collection limit")]
    Limit,
    #[error("invalid registry package JSON")]
    Json(#[from] serde_json::Error),
    #[error("unsupported registry package or snapshot version")]
    Version,
    #[error("registry scope does not match the expected scope")]
    Scope,
    #[error("registry context does not match the expected digests")]
    Context,
    #[error("invalid registry Git commit identity")]
    Commit,
    #[error("registry paths must be unique sorted relative Git paths")]
    Paths,
    #[error("invalid tenant snapshot generation or lease")]
    Snapshot,
    #[error("registry package is outside its validity interval")]
    Validity,
    #[error("invalid exception revision metadata or duplicate exception ID")]
    Exception,
    #[error("active exception {id} is pinned to a different Git commit")]
    StaleCommit { id: String },
    #[error("exception {id} must contain one exclusion filter for its exact detection IDs")]
    ExceptionFilter { id: String },
    #[error(
        "exception {id} must positively guard every candidate branch with exact site.id|cased IDs"
    )]
    SiteGuard { id: String },
    #[error("exception {id} contains invalid YAML")]
    ExceptionYaml {
        id: String,
        #[source]
        source: yaml_serde::Error,
    },
    #[error("invalid Sigma YAML in rule file {path}")]
    RuleYaml {
        path: String,
        #[source]
        source: yaml_serde::Error,
    },
    #[error("Sigma repeat action in {path} has no preceding document in its file")]
    CollectionBoundary { path: String },
    #[error("registry Sigma collection failed to parse")]
    Parse(#[from] SigmaParserError),
    #[error("registry Sigma collection contains parser diagnostics")]
    Diagnostics(Vec<CollectionDiagnostic>),
    #[error("registry collection has a missing or duplicate ID or an alias shadowing an ID")]
    RuleIdentity,
    #[error("registry Sigma filter expansion failed")]
    Filter(#[from] FilterError),
}

/// Return the lowercase SHA-256 of the exact supplied bytes.
pub fn package_digest(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

impl PreparedPackage {
    /// Decode and validate an exact retained package for the trusted launch inputs.
    ///
    /// Filters are selected at the snapshot's issue time. A matching future start
    /// or active end requires a new snapshot when that boundary is reached.
    ///
    /// # Errors
    ///
    /// Refuses malformed packages, scope or context mismatches, invalid leases,
    /// stale exception pins, and collections that cannot be safely expanded.
    pub fn decode(
        bytes: &[u8],
        expected_scope: &Scope,
        expected_context: &Context,
        now: i64,
    ) -> Result<Self, RegistryError> {
        if bytes.len() > MAX_PACKAGE_BYTES {
            return Err(RegistryError::Limit);
        }
        #[derive(Deserialize)]
        struct Version {
            version: u32,
        }
        let Object(header) = serde_json::from_slice::<Object<Version>>(bytes)?;
        match header.version {
            2 => return site::decode(bytes, expected_scope, expected_context, now),
            1 => {}
            _ => return Err(RegistryError::Version),
        }
        let Object(raw) = serde_json::from_slice::<Object<RawPackage>>(bytes)?;
        raw.validate(expected_scope, expected_context)?;
        let (active, valid_until) = raw.active_exceptions()?;
        let valid_from = raw.snapshot.issued_at;
        if now < valid_from || now >= valid_until {
            return Err(RegistryError::Validity);
        }
        let yaml = combine_yaml(&raw.rules, &active)?;
        let collection = parse_sigma_yaml(&yaml)?;
        if !collection.diagnostics.is_empty() {
            return Err(RegistryError::Diagnostics(collection.diagnostics));
        }
        let rule_ids = validate_rules(&collection, &active)?;
        let mut original = collection.clone();
        original
            .filters
            .truncate(collection.filters.len() - active.len());
        let original_collection = expand_filters(&original)?;
        let collection = expand_filters(&collection)?;
        Ok(Self {
            version: 1,
            bytes: bytes.to_vec(),
            collection,
            original_collection,
            observations: Vec::new(),
            package_id: package_digest(bytes),
            scope: raw.scope,
            context: raw.context,
            generation: raw.snapshot.generation,
            valid_from,
            valid_until,
            yaml,
            rule_ids,
        })
    }

    /// Wire version retained without an implicit legacy migration.
    pub fn version(&self) -> u32 {
        self.version
    }

    /// Exact retained transport bytes, including operational governance.
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    /// Effective detection and correlation collection, filters expanded once.
    pub fn collection(&self) -> &SigmaCollection {
        &self.collection
    }

    /// Original detections with shared Git filters, before operational exceptions.
    pub fn original_collection(&self) -> &SigmaCollection {
        &self.original_collection
    }

    /// Observe candidates measured before operational enforced exceptions.
    pub fn observations(&self) -> &[PreparedObservation] {
        &self.observations
    }

    /// Check wall-clock admission; the exclusive deadline never extends by reuse.
    pub fn check_valid_at(&self, now: i64) -> Result<(), RegistryError> {
        if now < self.valid_from || now >= self.valid_until {
            Err(RegistryError::Validity)
        } else {
            Ok(())
        }
    }

    /// Identity of the exact input JSON bytes.
    pub fn package_id(&self) -> &str {
        &self.package_id
    }

    /// Scope verified at preparation.
    pub fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Context verified at preparation.
    pub fn context(&self) -> &Context {
        &self.context
    }

    /// Tenant exception snapshot generation.
    pub fn generation(&self) -> i64 {
        self.generation
    }

    /// Inclusive lower bound for execution in epoch seconds.
    pub fn valid_from(&self) -> i64 {
        self.valid_from
    }

    /// Exclusive upper bound for execution in epoch seconds.
    pub fn valid_until(&self) -> i64 {
        self.valid_until
    }

    /// Original source documents and active filters joined into one YAML stream.
    pub fn yaml(&self) -> &str {
        &self.yaml
    }

    /// Stable detection and correlation IDs in collection order.
    pub fn rule_ids(&self) -> &[String] {
        &self.rule_ids
    }
}

impl RawPackage {
    fn validate(
        &self,
        expected_scope: &Scope,
        expected_context: &Context,
    ) -> Result<(), RegistryError> {
        if self.version != 1 || self.snapshot.version != 1 {
            return Err(RegistryError::Version);
        }
        let scope = &self.scope;
        if scope != expected_scope
            || ![&scope.tenant, &scope.environment, &scope.pipeline]
                .into_iter()
                .all(|part| identifier(part))
            || self.snapshot.tenant != scope.tenant
        {
            return Err(RegistryError::Scope);
        }
        let context = &self.context;
        if context != expected_context
            || ![&context.compiler, &context.processing, &context.catalogue]
                .into_iter()
                .all(|part| hex(part, 64))
        {
            return Err(RegistryError::Context);
        }
        if !git_commit(&self.commit) {
            return Err(RegistryError::Commit);
        }
        if self.rules.is_empty()
            || self.rules.len() > MAX_ITEMS
            || self.snapshot.exceptions.len() > MAX_ITEMS
        {
            return Err(RegistryError::Limit);
        }
        if self.rules.iter().any(|entry| !relative_path(&entry.path))
            || self
                .rules
                .windows(2)
                .any(|pair| pair[0].path >= pair[1].path)
        {
            return Err(RegistryError::Paths);
        }
        let snapshot = &self.snapshot;
        if snapshot.generation < 0
            || snapshot.issued_at < 0
            || !matches!(
                snapshot.valid_until.checked_sub(snapshot.issued_at),
                Some(1..=MAX_LEASE_SECONDS)
            )
        {
            return Err(RegistryError::Snapshot);
        }
        let yaml = self.rules.iter().map(|file| file.content.as_str()).chain(
            snapshot
                .exceptions
                .iter()
                .map(|revision| revision.filter_yaml.as_str()),
        );
        let mut remaining = MAX_YAML_BYTES;
        for content in yaml {
            remaining = remaining
                .checked_sub(content.len())
                .ok_or(RegistryError::Limit)?;
            if content.trim().is_empty() || content.contains('\0') {
                return Err(RegistryError::Limit);
            }
        }
        let mut exception_ids = BTreeSet::new();
        for revision in &snapshot.exceptions {
            if !revision.has_valid_metadata(scope) || !exception_ids.insert(revision.id.as_str()) {
                return Err(RegistryError::Exception);
            }
        }
        Ok(())
    }

    fn active_exceptions(&self) -> Result<(Vec<&ExceptionRevision>, i64), RegistryError> {
        let snapshot = &self.snapshot;
        let mut valid_until = snapshot.valid_until;
        let mut active = Vec::new();
        for revision in &snapshot.exceptions {
            if !revision.matches(&self.scope) || revision.valid_until <= snapshot.issued_at {
                continue;
            }
            if snapshot.issued_at < revision.valid_from {
                valid_until = valid_until.min(revision.valid_from);
                continue;
            }
            if self.commit != revision.rule_commit {
                return Err(RegistryError::StaleCommit {
                    id: revision.id.clone(),
                });
            }
            valid_until = valid_until.min(revision.valid_until);
            active.push(revision);
        }
        Ok((active, valid_until))
    }
}

impl ExceptionRevision {
    fn has_valid_metadata(&self, scope: &Scope) -> bool {
        identifier(&self.id)
            && self.tenant == scope.tenant
            && self.environment.as_deref().is_none_or(identifier)
            && self.pipeline.as_deref().is_none_or(identifier)
            && self.revision > 0
            && git_commit(&self.rule_commit)
            && self.valid_from >= 0
            && self.valid_from < self.valid_until
            && self.reason.len() <= MAX_REASON_BYTES
            && !self.reason.trim().is_empty()
            && !self.reason.contains('\0')
            && !self.rule_ids.is_empty()
            && self.rule_ids.len() <= MAX_ITEMS
            && self.rule_ids.iter().all(|id| stable_id(id))
            && self.rule_ids.iter().collect::<BTreeSet<_>>().len() == self.rule_ids.len()
    }

    fn matches(&self, scope: &Scope) -> bool {
        self.environment
            .as_ref()
            .is_none_or(|value| value == &scope.environment)
            && self
                .pipeline
                .as_ref()
                .is_none_or(|value| value == &scope.pipeline)
    }

    fn invalid_filter(&self) -> RegistryError {
        RegistryError::ExceptionFilter {
            id: self.id.clone(),
        }
    }
}

fn printable(value: &str, max: usize) -> bool {
    !value.trim().is_empty()
        && value.len() <= max
        && value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
}

fn identifier(value: &str) -> bool {
    printable(value, MAX_IDENTIFIER_BYTES)
}

fn stable_id(value: &str) -> bool {
    identifier(value) && !value.contains(['*', '?'])
}

fn relative_path(value: &str) -> bool {
    printable(value, MAX_PATH_BYTES)
        && !value.contains('\\')
        && value
            .split('/')
            .all(|part| !matches!(part, "" | "." | ".."))
}

fn hex(value: &str, len: usize) -> bool {
    value.len() == len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn git_commit(value: &str) -> bool {
    hex(value, 40) || hex(value, 64)
}

fn combine_yaml(
    rules: &[RuleFile],
    active: &[&ExceptionRevision],
) -> Result<String, RegistryError> {
    let mut yaml = String::new();
    let mut documents = 0;
    let mut remaining = yaml_budget::MAX_EXPANDED_YAML;
    for (index, file) in rules.iter().enumerate() {
        let has_global = inspect_rule_file(file, &mut documents, &mut remaining)?;
        append_yaml(&mut yaml, &file.content)?;
        if has_global && (index + 1 < rules.len() || !active.is_empty()) {
            append_yaml(&mut yaml, "action: reset\n")?;
        }
    }
    for revision in active {
        let source_error = |source| RegistryError::ExceptionYaml {
            id: revision.id.clone(),
            source,
        };
        let mut documents = yaml_serde::Deserializer::from_str(&revision.filter_yaml);
        let document = documents.next().ok_or_else(|| revision.invalid_filter())?;
        if documents.next().is_some() {
            return Err(revision.invalid_filter());
        }
        yaml_budget::measure(document, &mut remaining, source_error)?;
        let value: yaml_serde::Value =
            yaml_serde::from_str(&revision.filter_yaml).map_err(source_error)?;
        if value.get("filter").is_none()
            || value.get("action").is_some()
            || value.get("correlation").is_some()
            || value.get("detection").is_some()
        {
            return Err(revision.invalid_filter());
        }
        append_yaml(&mut yaml, &revision.filter_yaml)?;
    }
    Ok(yaml)
}

fn inspect_rule_file(
    file: &RuleFile,
    documents: &mut usize,
    remaining: &mut usize,
) -> Result<bool, RegistryError> {
    let mut previous = None;
    let mut global = 0;
    let source_error = |source| RegistryError::RuleYaml {
        path: file.path.clone(),
        source,
    };
    let preflight = yaml_serde::Deserializer::from_str(&file.content);
    let values = yaml_serde::Deserializer::from_str(&file.content);
    for (document, value) in preflight.zip(values) {
        *documents += 1;
        if *documents > MAX_DOCUMENTS {
            return Err(RegistryError::Limit);
        }
        let size = yaml_budget::measure(document, remaining, source_error)?;
        let value = yaml_serde::Value::deserialize(value).map_err(source_error)?;
        match value.get("action").and_then(yaml_serde::Value::as_str) {
            Some("global") => global = size,
            Some("reset") => global = 0,
            action => {
                let inherited = if action == Some("repeat") {
                    let prior = previous.ok_or_else(|| RegistryError::CollectionBoundary {
                        path: file.path.clone(),
                    })?;
                    prior + global
                } else {
                    global
                };
                // Deep merge drops overwritten entries. Charging both sides
                // bounds the parser's working copies without performing a merge.
                yaml_budget::charge(remaining, inherited)?;
                previous = Some(size + inherited);
            }
        }
    }
    Ok(global != 0)
}

fn append_yaml(output: &mut String, content: &str) -> Result<(), RegistryError> {
    let first = content
        .strip_prefix('\u{feff}')
        .unwrap_or(content)
        .lines()
        .find(|line| !line.trim_start().is_empty() && !line.trim_start().starts_with('#'));
    let explicit = first.is_some_and(|line| {
        line.starts_with('%')
            || line
                .strip_prefix("---")
                .is_some_and(|rest| rest.is_empty() || rest.starts_with([' ', '\t']))
    });
    let separator = if output.is_empty() {
        ""
    } else if explicit {
        "\n"
    } else {
        "\n---\n"
    };
    if output.len() + separator.len() + content.len() > MAX_YAML_BYTES {
        return Err(RegistryError::Limit);
    }
    output.push_str(separator);
    output.push_str(content);
    Ok(())
}

fn validate_rules(
    collection: &SigmaCollection,
    active: &[&ExceptionRevision],
) -> Result<Vec<String>, RegistryError> {
    let count = collection.rules.len() + collection.correlations.len();
    if count == 0 || count > MAX_ITEMS {
        return Err(RegistryError::Limit);
    }
    let mut ids = BTreeSet::new();
    let mut rule_ids = Vec::with_capacity(count);
    let rules = collection
        .rules
        .iter()
        .map(|rule| (&rule.id, &rule.name))
        .chain(
            collection
                .correlations
                .iter()
                .map(|rule| (&rule.id, &rule.name)),
        );
    for (id, _) in rules.clone() {
        let id = id
            .as_deref()
            .filter(|value| stable_id(value))
            .ok_or(RegistryError::RuleIdentity)?;
        if !ids.insert(id) {
            return Err(RegistryError::RuleIdentity);
        }
        rule_ids.push(id.to_owned());
    }
    for (id, alias) in rules {
        if alias
            .as_deref()
            .is_some_and(|name| Some(name) != id.as_deref() && ids.contains(name))
        {
            return Err(RegistryError::RuleIdentity);
        }
    }
    for filter in &collection.filters {
        if filter
            .id
            .as_deref()
            .is_some_and(|id| !stable_id(id) || !ids.insert(id))
        {
            return Err(RegistryError::RuleIdentity);
        }
    }

    let detection_ids = collection
        .rules
        .iter()
        .filter_map(|rule| rule.id.as_deref())
        .collect::<BTreeSet<_>>();
    let shared_count = collection
        .filters
        .len()
        .checked_sub(active.len())
        .ok_or(RegistryError::RuleIdentity)?;
    for (revision, filter) in active
        .iter()
        .zip(collection.filters.iter().skip(shared_count))
    {
        validate_exception(revision, filter, &detection_ids)?;
    }
    Ok(rule_ids)
}

fn validate_exception(
    revision: &ExceptionRevision,
    filter: &FilterRule,
    detection_ids: &BTreeSet<&str>,
) -> Result<(), RegistryError> {
    let FilterRuleTarget::Specific(ref targets) = filter.rules else {
        return Err(revision.invalid_filter());
    };
    let declared = revision
        .rule_ids
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if targets.len() != declared.len()
        || declared != targets.iter().map(String::as_str).collect()
        || !declared.is_subset(detection_ids)
        || !matches!(filter.detection.conditions.as_slice(), [ConditionExpr::Not(condition)] if !matches!(**condition, ConditionExpr::Not(_)))
    {
        return Err(revision.invalid_filter());
    }
    Ok(())
}

fn required_nullable<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    Option::deserialize(deserializer)
}

// A Serde struct normally accepts a positional sequence. Registry records are
// JSON objects, including when they occur inside an inventory array.
struct Object<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectVisitor<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> de::Visitor<'de> for ObjectVisitor<T> {
            type Value = Object<T>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a registry JSON object")
            }

            fn visit_map<M: de::MapAccess<'de>>(self, map: M) -> Result<Self::Value, M::Error> {
                T::deserialize(de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(ObjectVisitor(PhantomData))
    }
}

fn object<'de, T: Deserialize<'de>, D: Deserializer<'de>>(deserializer: D) -> Result<T, D::Error> {
    Object::deserialize(deserializer).map(|Object(value)| value)
}

fn object_list<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<T>, D::Error> {
    Vec::<Object<T>>::deserialize(deserializer)
        .map(|list| list.into_iter().map(|Object(value)| value).collect())
}
