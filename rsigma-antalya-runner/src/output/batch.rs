use super::*;
use crate::batch::ApprovedDetectionBatch;
use serde::ser::SerializeSeq;

/// Host-owned logical context for one member of an approved physical scan.
pub struct BatchMemberRun<'a> {
    pub deployment: &'a Deployment,
    pub logical_run: &'a str,
    pub contracts: Option<ContractBinding>,
}

/// All member contexts frozen before the shared attempt leaves host custody.
pub struct BatchMatchRun {
    pub(super) logical_run: String,
    pub(super) transport_id: String,
    pub(super) fingerprint: [u8; 32],
    pub(super) query_id: String,
    pub(super) authorization_receipt: String,
    pub(super) principal: String,
    pub(super) source: Arc<SourceBinding>,
    pub(super) dataset: String,
    pub(super) members: Vec<MatchRun>,
}
impl BatchMatchRun {
    pub fn dispatch_binding(&self) -> DispatchBinding<'_> {
        DispatchBinding {
            logical_run: &self.logical_run,
            tenant: &self.source.tenant,
            dataset: &self.dataset,
            query_id: &self.query_id,
            principal: &self.principal,
            fingerprint: &self.fingerprint,
            rule_id: &self.transport_id,
            authorization_receipt: &self.authorization_receipt,
        }
    }

    pub fn new(
        approved: &ApprovedDetectionBatch,
        logical_run: &str,
        contexts: &[BatchMemberRun<'_>],
    ) -> Result<Self, OutputError> {
        label(logical_run)?;
        if contexts.len() != approved.members.len() {
            return Err(OutputError::Context);
        }
        for (index, context) in contexts.iter().enumerate() {
            label(context.logical_run)?;
            if context.logical_run == logical_run
                || contexts.iter().take(index).any(|earlier| {
                    earlier.logical_run == context.logical_run
                        || earlier.deployment.rule_id() == context.deployment.rule_id()
                })
            {
                return Err(OutputError::Context);
            }
        }
        let physical = &approved.inner;
        let source = physical.source.as_ref().ok_or(OutputError::Context)?;
        let mut members = Vec::new();
        members.try_reserve_exact(contexts.len())?;
        for member in approved.members.iter() {
            let context = contexts
                .iter()
                .find(|c| c.deployment.rule_id() == member.rule_id)
                .ok_or(OutputError::Context)?;
            let binding = member.deployment.as_ref().ok_or(OutputError::Context)?;
            let mut run = MatchRun::from_binding(
                context.deployment,
                physical,
                context.logical_run,
                context.contracts,
                binding,
                &member.profile,
                true,
            )?;
            if let Some(metric) = run.metric
                && (!matches!(
                    metric,
                    rsigma_parser::CorrelationType::EventCount
                        | rsigma_parser::CorrelationType::ValueCount
                ) || run.output != crate::CorrelationOutput::WindowAggregates
                    || run.display.mode
                        != rsigma_convert::backends::clickhouse::CorrelationDisplayMode::None)
            {
                return Err(OutputError::Context);
            }
            run.distinct_mode = member.distinct_mode;
            members.push(run);
        }
        let dataset = copy(&members.first().ok_or(OutputError::Context)?.dataset)?;
        Ok(Self {
            logical_run: copy(logical_run)?,
            transport_id: copy(physical.rule_id())?,
            fingerprint: *physical.fingerprint(),
            query_id: copy(physical.query_id())?,
            authorization_receipt: copy(physical.receipt_id())?,
            principal: copy(physical.request.expected_principal())?,
            source: Arc::clone(source),
            dataset,
            members,
        })
    }
    /// Member contexts support identities and evidence; their single-rule decode
    /// and LO intake paths refuse dispatch/completion for this physical batch.
    pub fn members(&self) -> &[MatchRun] {
        &self.members
    }
    pub fn intent_digest(&self) -> Result<[u8; 32], OutputError> {
        let mut hash = Sha256::new();
        hash.update(b"rsigma-batch-match-intent-v1");
        frame(&mut hash, self.logical_run.as_bytes())?;
        frame(&mut hash, self.transport_id.as_bytes())?;
        hash.update(self.fingerprint);
        for member in &self.members {
            hash.update(member.intent_digest()?);
        }
        Ok(hash.finalize().into())
    }
    /// Serialize the shared source manifest once, with every member's provenance.
    pub fn descriptor(&self) -> BatchRunDescriptor<'_> {
        BatchRunDescriptor {
            version: if self.members.iter().any(|m| m.registry_binding().is_some()) {
                2
            } else {
                1
            },
            logical_run: &self.logical_run,
            tenant: &self.source.tenant,
            dataset: &self.dataset,
            batch_id: &self.transport_id,
            query_fingerprint: &self.fingerprint,
            source_id: &self.source.id,
            source_manifest: &self.source.manifest,
            window: self.source.window,
            evaluation_time_micros: self.source.window.as_of_micros(),
            evaluation_time_nanos: self.source.window.as_of_nanos(),
            members: MemberDescriptors(&self.members),
        }
    }
}

#[derive(Serialize)]
pub struct BatchRunDescriptor<'a> {
    version: u8,
    logical_run: &'a str,
    tenant: &'a str,
    dataset: &'a str,
    batch_id: &'a str,
    query_fingerprint: &'a [u8; 32],
    source_id: &'a str,
    source_manifest: &'a serde_json::Value,
    window: ScanWindow,
    evaluation_time_micros: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    evaluation_time_nanos: Option<i64>,
    members: MemberDescriptors<'a>,
}
struct MemberDescriptors<'a>(&'a [MatchRun]);
impl Serialize for MemberDescriptors<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct Member<'a> {
            logical_run: &'a str,
            rule_id: &'a str,
            deployment_revision: &'a str,
            rule_bundle_digest: &'a [u8; 32],
            contracts: Option<ContractBinding>,
            #[serde(skip_serializing_if = "Option::is_none")]
            registry: Option<&'a crate::registry::RegistryBinding>,
        }
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for member in self.0 {
            sequence.serialize_element(&Member {
                logical_run: member.scope.run_id(),
                rule_id: member.scope.rule_id(),
                deployment_revision: member.scope.revision(),
                rule_bundle_digest: &member.rule_bundle_digest,
                contracts: member.contracts,
                registry: member.registry_binding(),
            })?;
        }
        sequence.end()
    }
}
