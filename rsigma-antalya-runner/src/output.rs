//! Bounded detection-output identities and immutable run provenance.
//! These values grant no execution/publication authority. LO retains and checks
//! the original descriptor before dependent work; this module owns no journal.
use crate::{
    ApprovedSelect,
    alerts::{AlertError, CorrelationAnchor, HitIdentity, HitScope},
    deployment::Deployment,
    source::{ScanWindow, SourceBinding},
};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::{collections::TryReserveError, fmt, sync::Arc};
mod batch;
mod contributions;
pub use batch::{BatchMatchRun, BatchMemberRun, BatchRunDescriptor};
mod display;
pub use display::{CorrelationDisplay, DisplayReference};
mod stream;
pub use contributions::{ContributionDigest, ContributionManifest};
#[cfg(test)]
mod contribution_tests;
pub use stream::batch::{BatchOccurrenceCursor, BatchOutputCompletion};
pub use stream::{
    EvidenceKind, EvidenceRef, EvidenceScope, MatchEnvelope, OccurrenceCursor, OccurrenceDraft,
    OutputCompletion,
};

#[derive(thiserror::Error)]
pub enum OutputError {
    #[error("result does not match the original approved attempt and recovery receipt")]
    Receipt,
    #[error("output decoding has not completed successfully")]
    Incomplete,
    #[error("evidence reference does not match this occurrence or required evidence kind")]
    Evidence,
    #[error("correlation output has invalid aggregate bounds")]
    Aggregate,
    #[error("output JSON encoding failed")]
    Encoding(#[from] serde_json::Error),
    #[error("contribution manifest write failed")]
    Write(#[source] std::io::Error),
    #[error("correlation display policy is invalid")]
    DisplayPolicy(#[source] rsigma_convert::ConvertError),
    #[error("correlation display output has an invalid schema or value")]
    Display,
    #[error("output context is invalid or differs from the approved deployment")]
    Context,
    #[error("output intent differs from the original retained context")]
    Conflict,
    #[error("invalid occurrence identity")]
    Identity,
    #[error("output exceeds its resource limits")]
    Limit,
    #[error("output allocation failed")]
    Allocation(#[from] TryReserveError),
    #[error("output hit scope is invalid")]
    Hit(#[from] AlertError),
}
impl fmt::Debug for OutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Host-selected immutable data-contract and mapping content identities.
/// Their existence does not prove contract conformance or authority.
#[derive(Clone, Copy, Serialize)]
pub struct ContractBinding {
    pub data_contract: [u8; 32],
    pub mapping: [u8; 32],
}

/// Identity of a logical match, independent of query attempts and source tiers.
/// Reobserving the same event with the same rule content preserves the ID.
/// New run/evidence provenance and triage evaluation revisions remain separate;
/// equal payloads do not merge independently identified events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
pub struct OccurrenceId([u8; 32]);
impl OccurrenceId {
    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

/// Frozen output context prepared while the host still owns the approved query.
/// The source manifest is shared, not copied for every result. Rule content is
/// hashed from the retained YAML bundle; the compiler/deployment revision remains
/// separate. The logical run ID must come from LO's retained invocation.
pub struct MatchRun {
    registry: Option<Arc<crate::registry::RegistryBinding>>,
    batch_member: bool,
    distinct_mode: crate::DistinctMode,
    confirmation_of: Option<[u8; 32]>,
    scope: HitScope,
    dataset: String,
    source: Arc<SourceBinding>,
    rule_bundle_digest: [u8; 32],
    fingerprint: [u8; 32],
    contracts: Option<ContractBinding>,
    profile: crate::alerts::HitProfile,
    metric: Option<rsigma_parser::CorrelationType>,
    display: rsigma_convert::backends::clickhouse::CorrelationDisplayPolicy,
    output: crate::CorrelationOutput,
    query_id: String,
    authorization_receipt: String,
    principal: String,
}
/// Borrowed dispatch identity for one physical query. The original authorization
/// and fingerprint stay private and can only be compared with an owned attempt.
pub struct DispatchBinding<'a> {
    pub logical_run: &'a str,
    pub tenant: &'a str,
    pub dataset: &'a str,
    pub query_id: &'a str,
    pub principal: &'a str,
    fingerprint: &'a [u8; 32],
    rule_id: &'a str,
    authorization_receipt: &'a str,
}

impl DispatchBinding<'_> {
    pub fn matches(
        &self,
        owner: &crate::execution::OwnedAttempt,
    ) -> Result<bool, crate::execution::RunError> {
        owner.matches_binding(self.fingerprint, self.rule_id, self.authorization_receipt)
    }
}

impl MatchRun {
    /// A batch member cannot be dispatched as an independent SELECT.
    pub fn dispatch_binding(&self) -> Option<DispatchBinding<'_>> {
        (!self.batch_member).then(|| DispatchBinding {
            logical_run: self.scope.run_id(),
            tenant: self.scope.tenant(),
            dataset: &self.dataset,
            query_id: &self.query_id,
            principal: &self.principal,
            fingerprint: &self.fingerprint,
            rule_id: self.scope.rule_id(),
            authorization_receipt: &self.authorization_receipt,
        })
    }

    pub fn registry_binding(&self) -> Option<&crate::registry::RegistryBinding> {
        self.registry.as_deref()
    }
    pub fn new(
        deployment: &Deployment,
        approved: &ApprovedSelect,
        logical_run: &str,
        contracts: Option<ContractBinding>,
    ) -> Result<Self, OutputError> {
        label(logical_run)?;
        let binding = approved.deployment.as_ref().ok_or(OutputError::Context)?;
        let profile = approved.hit_profile().ok_or(OutputError::Context)?;
        if approved.rule_id() != deployment.rule_id() {
            return Err(OutputError::Context);
        }
        Self::from_binding(
            deployment,
            approved,
            logical_run,
            contracts,
            binding,
            profile,
            false,
        )
    }

    fn from_binding(
        deployment: &Deployment,
        approved: &ApprovedSelect,
        logical_run: &str,
        contracts: Option<ContractBinding>,
        binding: &crate::deployment::Binding,
        profile: &crate::alerts::HitProfile,
        batch_member: bool,
    ) -> Result<Self, OutputError> {
        label(logical_run)?;
        let source = approved.source.as_ref().ok_or(OutputError::Context)?;
        if binding.revision != deployment.revision()
            || binding.tenant != deployment.tenant()
            || binding.stream != deployment.stream()
            || source.tenant != deployment.tenant()
            || approved.evaluation_time_micros() != source.window.as_of_micros()
            || approved.evaluation_time_nanos() != source.window.as_of_nanos()
        {
            return Err(OutputError::Context);
        }
        let dataset = source
            .manifest
            .get("source")
            .and_then(|s| s.get("dataset"))
            .and_then(serde_json::Value::as_str)
            .ok_or(OutputError::Context)?;
        label(dataset)?;
        Ok(Self {
            registry: approved.registry.clone(),
            batch_member,
            distinct_mode: approved.distinct_mode(),
            confirmation_of: approved.confirmation_of().copied(),
            scope: (if source.window.is_nanoseconds() {
                HitScope::new_nanos
            } else {
                HitScope::new
            })(
                copy(deployment.tenant())?,
                copy(deployment.rule_id())?,
                copy(deployment.revision())?,
                copy(&source.id)?,
                copy(logical_run)?,
                source.window.from_ticks(),
                source.window.to_ticks(),
            )?,
            dataset: copy(dataset)?,
            source: Arc::clone(source),
            rule_bundle_digest: deployment.rule_bundle_digest(),
            fingerprint: *approved.fingerprint(),
            contracts,
            profile: profile.clone(),
            metric: deployment.correlation_type(),
            display: deployment
                .correlation_rule()
                .map(rsigma_convert::backends::clickhouse::CorrelationDisplayPolicy::from_rule)
                .transpose()
                .map_err(OutputError::DisplayPolicy)?
                .unwrap_or_default(),
            output: deployment.correlation_output(),
            query_id: copy(approved.query_id())?,
            authorization_receipt: copy(approved.receipt_id())?,
            principal: copy(approved.request.expected_principal())?,
        })
    }

    /// Stable across fresh transport attempts of the same original invocation.
    /// LO must retain the referenced source manifest before accepting matches.
    pub fn descriptor(&self) -> RunDescriptor<'_> {
        RunDescriptor {
            registry: self.registry_binding(),
            version: if self.registry.is_some() {
                3
            } else if self.distinct_mode.is_exact() && self.confirmation_of.is_none() {
                1
            } else {
                2
            },
            distinct_mode: if self.distinct_mode.is_exact() && self.confirmation_of.is_none() {
                None
            } else {
                Some(self.distinct_mode)
            },
            confirmation_of: self.confirmation_of.as_ref(),
            logical_run: self.scope.run_id(),
            tenant: self.scope.tenant(),
            dataset: &self.dataset,
            rule_id: self.scope.rule_id(),
            deployment_revision: self.scope.revision(),
            rule_bundle_digest: &self.rule_bundle_digest,
            query_fingerprint: &self.fingerprint,
            source_id: self.scope.source(),
            source_manifest: &self.source.manifest,
            window: self.source.window,
            evaluation_time_micros: self.source.window.as_of_micros(),
            evaluation_time_nanos: self.source.window.as_of_nanos(),
            contracts: self.contracts,
        }
    }

    /// Fixed-size binding for LO's immutable intent comparison. It is not an
    /// authorization capability, retained record or independent recovery engine.
    pub fn intent_digest(&self) -> Result<[u8; 32], OutputError> {
        let mut hash = self.namespace(b"rsigma-match-intent-v1")?;
        frame(&mut hash, self.scope.run_id().as_bytes())?;
        for value in [self.scope.revision(), self.scope.source()] {
            frame(&mut hash, value.as_bytes())?;
        }
        hash.update(self.rule_bundle_digest);
        hash.update(self.fingerprint);
        match self.contracts {
            None => hash.update([0]),
            Some(binding) => {
                hash.update([1]);
                hash.update(binding.data_contract);
                hash.update(binding.mapping);
            }
        }
        Ok(hash.finalize().into())
    }
    pub fn validate_intent(&self, retained: &[u8; 32]) -> Result<(), OutputError> {
        if &self.intent_digest()? != retained {
            return Err(OutputError::Conflict);
        }
        Ok(())
    }

    /// Compute an identifier from logical event identity or correlation anchor.
    /// This is effect-free naming, not proof that a query produced this identity.
    /// Actual output still needs verified completion and scoped retained evidence.
    pub fn occurrence_id(&self, identity: &HitIdentity) -> Result<OccurrenceId, OutputError> {
        let mut hash = self.namespace(b"rsigma-match-occurrence-v1")?;
        if let Some(binding) = &self.registry {
            frame(&mut hash, b"registry-output-context-v2")?;
            frame(&mut hash, &serde_json::to_vec(&binding.output_identity())?)?;
        }
        hash.update(self.rule_bundle_digest);
        match identity {
            HitIdentity::Detection { event_id } => {
                event_identity(event_id, crate::alerts::MAX_EVENT_ID_BYTES)?;
                hash.update([0]);
                frame(&mut hash, event_id.as_bytes())?;
            }
            HitIdentity::Correlation { groups, anchor } => {
                if groups.len() > 32 {
                    return Err(OutputError::Limit);
                }
                let mut bytes = 0_usize;
                for (key, value) in groups {
                    if key.is_empty() || key.len() > 128 || key.chars().any(char::is_control) {
                        return Err(OutputError::Identity);
                    }
                    bytes = bytes
                        .checked_add(key.len())
                        .and_then(|n| n.checked_add(value.len()))
                        .ok_or(OutputError::Limit)?;
                    if value.len() > 4096 || bytes > 32 * 1024 {
                        return Err(OutputError::Limit);
                    }
                }
                hash.update([1]);
                hash.update(
                    u64::try_from(groups.len())
                        .map_err(|_| OutputError::Limit)?
                        .to_be_bytes(),
                );
                for (key, value) in groups {
                    frame(&mut hash, key.as_bytes())?;
                    frame(&mut hash, value.as_bytes())?;
                }
                let nanos = matches!(
                    anchor,
                    CorrelationAnchor::SessionNanos { .. }
                        | CorrelationAnchor::EventNanos { .. }
                        | CorrelationAnchor::BucketNanos { .. }
                        | CorrelationAnchor::EvaluationNanos { .. }
                );
                if nanos != self.scope.is_nanoseconds() {
                    return Err(OutputError::Identity);
                }
                match anchor {
                    CorrelationAnchor::Session {
                        start_micros: start,
                        closed_micros: end,
                    }
                    | CorrelationAnchor::SessionNanos {
                        start_nanos: start,
                        closed_nanos: end,
                    } if end <= start => return Err(OutputError::Identity),
                    CorrelationAnchor::Event {
                        event_id,
                        detection,
                        ..
                    }
                    | CorrelationAnchor::EventNanos {
                        event_id,
                        detection,
                        ..
                    } => {
                        event_identity(event_id, crate::alerts::MAX_EVENT_ID_BYTES)?;
                        event_identity(detection, crate::alerts::MAX_DETECTION_NAME_BYTES)?;
                    }
                    _ => {}
                }
                anchor.hash_identity(&mut hash)?;
            }
        }
        Ok(OccurrenceId(hash.finalize().into()))
    }
    fn namespace(&self, domain: &[u8]) -> Result<Sha256, OutputError> {
        let mut hash = Sha256::new();
        hash.update(domain);
        for value in [
            self.scope.tenant(),
            self.dataset.as_str(),
            self.scope.rule_id(),
        ] {
            frame(&mut hash, value.as_bytes())?;
        }
        Ok(hash)
    }
}

/// Bounded provenance record, separate from a transport attempt or analyst state.
/// Serialize once per logical run; individual occurrences refer to its identity.
#[derive(Serialize)]
pub struct RunDescriptor<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    registry: Option<&'a crate::registry::RegistryBinding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    distinct_mode: Option<crate::DistinctMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    confirmation_of: Option<&'a [u8; 32]>,
    version: u8,
    logical_run: &'a str,
    tenant: &'a str,
    dataset: &'a str,
    rule_id: &'a str,
    deployment_revision: &'a str,
    rule_bundle_digest: &'a [u8; 32],
    query_fingerprint: &'a [u8; 32],
    source_id: &'a str,
    source_manifest: &'a serde_json::Value,
    window: ScanWindow,
    evaluation_time_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    evaluation_time_nanos: Option<i64>,
    contracts: Option<ContractBinding>,
}
fn label(value: &str) -> Result<(), OutputError> {
    if value.trim().is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(OutputError::Context);
    }
    Ok(())
}
pub(crate) fn copy(value: &str) -> Result<String, OutputError> {
    label(value)?;
    let mut owned = String::new();
    owned.try_reserve_exact(value.len())?;
    owned.push_str(value);
    Ok(owned)
}
fn event_identity(value: &str, limit: usize) -> Result<(), OutputError> {
    if value.is_empty() || value.len() > limit {
        return Err(OutputError::Identity);
    }
    Ok(())
}
fn frame(hash: &mut Sha256, value: &[u8]) -> Result<(), OutputError> {
    hash.update(
        u64::try_from(value.len())
            .map_err(|_| OutputError::Limit)?
            .to_be_bytes(),
    );
    hash.update(value);
    Ok(())
}
