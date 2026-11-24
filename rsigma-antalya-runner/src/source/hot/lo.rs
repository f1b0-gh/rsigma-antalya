//! Compact source-operation intake through LO, not a source controller.
use super::HotCopyPlan;
use crate::output::{
    copy,
    lo::{ARGUMENT_BYTES, Error, digest, retain_intent, text},
};
use antalya_rs::{Endpoint, RecoveryReceipt};
use lo_tasks::domain_task::{DomainProfile, Engine, Provider, RuntimeHost, model::Claim};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::fmt::Write;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceOperation {
    Copy,
    Release,
}
impl SourceOperation {
    pub fn name(self) -> &'static str {
        match self {
            Self::Copy => "antalya.source.copy",
            Self::Release => "antalya.source.release",
        }
    }
    fn query_id(self, uuid: Uuid) -> String {
        match self {
            Self::Copy => format!("rsigma-hot-{}", uuid.simple()),
            Self::Release => format!("rsigma-hot-release-{}", uuid.simple()),
        }
    }
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record<S> {
    version: u8,
    operation: SourceOperation,
    logical_run: Uuid,
    source_slot: S,
    copy_uuid: Uuid,
    tenant: S,
    dataset: S,
    plan_digest: [u8; 32],
    plan_reference: S,
    endpoint: S,
    query_id: S,
    marker: S,
    principal: S,
}

/// One original command receipt and source choice. `source_slot` is a stable,
/// host-selected logical input (e.g. "primary-hot"), not the generated copy UUID.
/// Choosing another copy/receipt on retry conflicts under the same LO intent ID.
/// Plan publication, integrity, current authority and retention policy remain
/// host obligations. This metadata alone does not verify an evidence store.
pub struct SourceIntent {
    record: Record<String>,
}
impl SourceIntent {
    pub fn new(
        plan: &HotCopyPlan,
        dataset: &str,
        source_slot: &str,
        operation: SourceOperation,
        receipt: &RecoveryReceipt,
        plan_reference: &str,
    ) -> Result<Self, Error> {
        if receipt.endpoint() != plan.saved.endpoint || plan.dataset().is_some_and(|d| d != dataset)
        {
            return Err(Error::Conflict);
        }
        let record = Record {
            version: 1,
            operation,
            logical_run: plan.saved.logical_run,
            source_slot,
            copy_uuid: plan.table_uuid(),
            tenant: plan.saved.tenant.as_str(),
            dataset,
            plan_digest: Sha256::digest(plan.encode()?).into(),
            plan_reference,
            endpoint: receipt.endpoint(),
            query_id: receipt.query_id(),
            marker: receipt.marker(),
            principal: receipt.principal(),
        };
        // Scope and digest come directly from this plan; do not encode it again
        // for validation. Recovery validates independently supplied plan bytes.
        Self::owned(record)
    }
    fn owned(record: Record<&str>) -> Result<Self, Error> {
        if record.version != 1 || record.logical_run.is_nil() || record.copy_uuid.is_nil() {
            return Err(Error::Record);
        }
        for (value, max) in [
            (record.tenant, 128),
            (record.dataset, 128),
            (record.source_slot, 64),
            (record.plan_reference, 256),
            (record.endpoint, 1024),
            (record.principal, 1024),
            (record.query_id, 128),
            (record.marker, 36),
        ] {
            text(value, max)?;
        }
        if record.marker.len() != 36 {
            return Err(Error::Record);
        }
        Uuid::parse_str(record.marker)?;
        let endpoint = Endpoint::parse(record.endpoint)?;
        if record.query_id != record.operation.query_id(record.copy_uuid) {
            return Err(Error::Conflict);
        }
        // Hash/count borrowed fields before allocating owned strings or JSON.
        digest(&record, ARGUMENT_BYTES)?;
        let receipt = RecoveryReceipt::restore(
            endpoint,
            copy(record.query_id)?,
            copy(record.marker)?,
            copy(record.principal)?,
        )?;
        if receipt.endpoint() != record.endpoint {
            return Err(Error::Record);
        }
        Ok(Self {
            record: Record {
                version: record.version,
                operation: record.operation,
                logical_run: record.logical_run,
                source_slot: copy(record.source_slot)?,
                copy_uuid: record.copy_uuid,
                tenant: copy(record.tenant)?,
                dataset: copy(record.dataset)?,
                plan_digest: record.plan_digest,
                plan_reference: copy(record.plan_reference)?,
                endpoint: copy(record.endpoint)?,
                query_id: copy(record.query_id)?,
                marker: copy(record.marker)?,
                principal: copy(record.principal)?,
            },
        })
    }
    /// Decode only from the original host-selected LO record. Preflight the flat
    /// wire shape before serde so nested or oversized values are not cloned or
    /// recursively traversed. The caller must bound its own JSON reads/parsing.
    pub fn restore(arguments: &Value) -> Result<Self, Error> {
        let fields = arguments.as_object().ok_or(Error::Record)?;
        if fields.len() != 13 {
            return Err(Error::Record);
        }
        for (name, value) in fields {
            match name.as_str() {
                "version" if value.as_u64() == Some(1) => {}
                "plan_digest" => {
                    let bytes = value.as_array().ok_or(Error::Record)?;
                    if bytes.len() != 32 || bytes.iter().any(|v| v.as_u64().is_none_or(|v| v > 255))
                    {
                        return Err(Error::Record);
                    }
                }
                "logical_run" | "copy_uuid" | "marker" => {
                    text(value.as_str().ok_or(Error::Record)?, 36)?
                }
                "operation" | "source_slot" => text(value.as_str().ok_or(Error::Record)?, 64)?,
                "tenant" | "dataset" | "query_id" => {
                    text(value.as_str().ok_or(Error::Record)?, 128)?
                }
                "plan_reference" => text(value.as_str().ok_or(Error::Record)?, 256)?,
                "endpoint" | "principal" => text(value.as_str().ok_or(Error::Record)?, 1024)?,
                _ => return Err(Error::Record),
            }
        }
        Self::owned(Record::<&str>::deserialize(arguments)?)
    }
    pub fn arguments(&self) -> Result<Value, Error> {
        Ok(serde_json::to_value(&self.record)?)
    }
    pub fn operation(&self) -> SourceOperation {
        self.record.operation
    }
    pub fn plan_digest(&self) -> [u8; 32] {
        self.record.plan_digest
    }
    pub fn plan_reference(&self) -> &str {
        &self.record.plan_reference
    }
    pub fn recovery_receipt(&self) -> Result<RecoveryReceipt, Error> {
        Ok(RecoveryReceipt::restore(
            Endpoint::parse(&self.record.endpoint)?,
            copy(&self.record.query_id)?,
            copy(&self.record.marker)?,
            copy(&self.record.principal)?,
        )?)
    }
    pub fn validate(
        &self,
        plan: &HotCopyPlan,
        dataset: &str,
        source_slot: &str,
    ) -> Result<(), Error> {
        let record = &self.record;
        if record.tenant != plan.saved.tenant
            || plan.dataset().is_some_and(|d| d != dataset)
            || record.logical_run != plan.saved.logical_run
            || record.dataset != dataset
            || record.source_slot != source_slot
            || record.copy_uuid != plan.table_uuid()
            || record.endpoint != plan.saved.endpoint
            || record.plan_digest != <[u8; 32]>::from(Sha256::digest(plan.encode()?))
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub fn intent_id(&self) -> Result<String, Error> {
        self.id_for(self.record.operation)
    }
    fn id_for(&self, operation: SourceOperation) -> Result<String, Error> {
        let mut hash = Sha256::new();
        hash.update(b"rsigma-source-intent-v1");
        hash.update([match operation {
            SourceOperation::Copy => 0,
            SourceOperation::Release => 1,
        }]);
        hash.update(self.record.logical_run.as_bytes());
        // The remaining field has a fixed position and is bounded to 64 bytes.
        hash.update(self.record.source_slot.as_bytes());
        // LO labels allow 64 bytes. Domain separation is already in the hash;
        // keep all 256 bits rather than truncating it to make room for a prefix.
        let mut id = String::new();
        id.try_reserve_exact(64)
            .map_err(crate::output::OutputError::Allocation)?;
        for byte in hash.finalize() {
            write!(&mut id, "{byte:02x}")?;
        }
        Ok(id)
    }
    /// Retain through the installed LO domain under the current claim, without
    /// dispatch. A release obligation must reference the original acquisition's
    /// exact plan. This does NOT check acquisition success, dependent work or the
    /// retention horizon: the LO host must enforce those before actual release.
    /// Duplicate intake preserves the original invocation and evidence revision.
    pub fn retain<D: DomainProfile, P: Provider, H: RuntimeHost>(
        &self,
        engine: &mut Engine<D, P, H>,
        claim: &Claim,
        now: u64,
    ) -> Result<(), Error> {
        if self.operation() == SourceOperation::Release {
            let copy_id = self.id_for(SourceOperation::Copy)?;
            let state = engine.admission_snapshot()?;
            let original = state
                .jobs
                .iter()
                .find(|job| job.invocation.intent == copy_id)
                .ok_or(Error::OriginalSource)?;
            if original.invocation.operation != SourceOperation::Copy.name() {
                return Err(Error::Conflict);
            }
            let original = Self::restore(&original.invocation.arguments)?;
            let a = &original.record;
            let b = &self.record;
            if a.operation != SourceOperation::Copy
                || a.logical_run != b.logical_run
                || a.source_slot != b.source_slot
                || a.tenant != b.tenant
                || a.dataset != b.dataset
                || a.copy_uuid != b.copy_uuid
                || a.plan_digest != b.plan_digest
                || a.plan_reference != b.plan_reference
                || a.endpoint != b.endpoint
            {
                return Err(Error::Conflict);
            }
        }
        retain_intent(
            engine,
            claim,
            now,
            &self.intent_id()?,
            self.operation().name(),
            self.arguments()?,
            (&self.record.tenant, &self.record.dataset),
        )
    }
}
