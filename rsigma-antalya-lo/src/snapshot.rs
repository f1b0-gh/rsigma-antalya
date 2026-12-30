//! Compact original Iceberg source intake. LO owns all durable transitions.
use crate::{ARGUMENT_BYTES, Error, copy, digest, retain_intent, text};
use lo_tasks::domain_task::{DomainProfile, Engine, Provider, RuntimeHost, model::Claim};
use rsigma_antalya_runner::catalog::retention::{Change, MAX_PLAN_BYTES, SnapshotPlan};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt::Write;
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record<S> {
    version: u8,
    change: Change,
    logical_run: Uuid,
    source_slot: S,
    tenant: S,
    dataset: S,
    plan_digest: [u8; 32],
    plan_reference: S,
}

/// A compact binding to the exact original snapshot plan. The plan's digest
/// covers route, table UUID, snapshot, tag, deployment and window. Before intake,
/// the host must retain and verify those bytes in its governed evidence store.
/// This metadata does not authenticate that store, grant dispatch authority or
/// establish a remote POST outcome. Credentials are deliberately not retained.
pub struct SnapshotIntent {
    record: Record<String>,
}
impl SnapshotIntent {
    /// `source_slot` is the host's stable logical input, not a generated tag or
    /// current snapshot ID. Replacing those physical choices conflicts on retry.
    pub fn new(
        plan: &SnapshotPlan,
        dataset: &str,
        source_slot: &str,
        change: Change,
        plan_reference: &str,
    ) -> Result<Self, Error> {
        Self::owned(Record {
            version: 1,
            change,
            logical_run: plan.logical_run(),
            source_slot,
            tenant: plan.tenant(),
            dataset,
            // Same canonical struct encoding as SnapshotPlan::encode, without
            // allocating another encoded plan just to obtain its digest.
            plan_digest: digest(plan.descriptor(), MAX_PLAN_BYTES)?,
            plan_reference,
        })
    }
    fn owned(record: Record<&str>) -> Result<Self, Error> {
        if record.version != 1 || record.logical_run.is_nil() {
            return Err(Error::Record);
        }
        for (value, max) in [
            (record.source_slot, 64),
            (record.tenant, 128),
            (record.dataset, 128),
            (record.plan_reference, 256),
        ] {
            text(value, max)?;
        }
        // Refuse before owned strings or a JSON tree are allocated.
        digest(&record, ARGUMENT_BYTES)?;
        Ok(Self {
            record: Record {
                version: record.version,
                change: record.change,
                logical_run: record.logical_run,
                source_slot: copy(record.source_slot)?,
                tenant: copy(record.tenant)?,
                dataset: copy(record.dataset)?,
                plan_digest: record.plan_digest,
                plan_reference: copy(record.plan_reference)?,
            },
        })
    }
    /// Restore only from the host-selected original LO record. The caller must
    /// bound JSON reads/parsing; this flat preflight avoids recursive traversal
    /// and cloning of an externally supplied Value before checking its shape.
    pub fn restore(arguments: &Value) -> Result<Self, Error> {
        let fields = arguments.as_object().ok_or(Error::Record)?;
        if fields.len() != 8 {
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
                "logical_run" => text(value.as_str().ok_or(Error::Record)?, 36)?,
                "change" | "source_slot" => text(value.as_str().ok_or(Error::Record)?, 64)?,
                "tenant" | "dataset" => text(value.as_str().ok_or(Error::Record)?, 128)?,
                "plan_reference" => text(value.as_str().ok_or(Error::Record)?, 256)?,
                _ => return Err(Error::Record),
            }
        }
        Self::owned(Record::<&str>::deserialize(arguments)?)
    }
    pub fn arguments(&self) -> Result<Value, Error> {
        Ok(serde_json::to_value(&self.record)?)
    }
    pub fn change(&self) -> Change {
        self.record.change
    }
    pub fn operation_name(&self) -> &'static str {
        name(self.change())
    }
    pub fn plan_digest(&self) -> [u8; 32] {
        self.record.plan_digest
    }
    pub fn plan_reference(&self) -> &str {
        &self.record.plan_reference
    }
    pub fn validate(
        &self,
        plan: &SnapshotPlan,
        dataset: &str,
        source_slot: &str,
    ) -> Result<(), Error> {
        let record = &self.record;
        if record.logical_run != plan.logical_run()
            || record.tenant != plan.tenant()
            || record.dataset != dataset
            || record.source_slot != source_slot
            || record.plan_digest != digest(plan.descriptor(), MAX_PLAN_BYTES)?
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub(super) fn validate_invocation(
        &self,
        plan: &SnapshotPlan,
        invocation: &lo_tasks::domain_task::model::Invocation,
        binding: &lo_tasks::domain_task::model::Binding,
    ) -> Result<(), Error> {
        self.validate(plan, &self.record.dataset, &self.record.source_slot)?;
        if invocation.operation != self.operation_name()
            || invocation.intent != self.intent_id()?
            || invocation.target != binding.target
            || invocation.target.tenant != self.record.tenant
            || invocation.target.subject != self.record.dataset
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    pub fn intent_id(&self) -> Result<String, Error> {
        self.id_for(self.change())
    }
    fn id_for(&self, change: Change) -> Result<String, Error> {
        let hash = digest(
            &(
                "rsigma-snapshot-intent-v1",
                change,
                self.record.logical_run,
                &self.record.source_slot,
            ),
            ARGUMENT_BYTES,
        )?;
        let mut id = String::new();
        id.try_reserve_exact(64)
            .map_err(rsigma_antalya_runner::output::OutputError::Allocation)?;
        for byte in hash {
            write!(&mut id, "{byte:02x}")?;
        }
        Ok(id)
    }
    /// Retain under current LO admission without sending catalog requests.
    /// Release must reference the exact retained acquisition. The host still
    /// checks acquisition acceptance, dependent publications and retention policy
    /// before release dispatch. Duplicate intake keeps the original invocation.
    pub fn retain<D: DomainProfile, P: Provider, H: RuntimeHost>(
        &self,
        engine: &mut Engine<D, P, H>,
        claim: &Claim,
        now: u64,
    ) -> Result<(), Error> {
        if self.change() == Change::Release {
            let acquire_id = self.id_for(Change::Acquire)?;
            let state = engine.admission_snapshot()?;
            let original = state
                .jobs
                .iter()
                .find(|job| job.invocation.intent == acquire_id)
                .ok_or(Error::OriginalSource)?;
            if original.invocation.operation != name(Change::Acquire) {
                return Err(Error::Conflict);
            }
            let original = Self::restore(&original.invocation.arguments)?;
            let a = &original.record;
            let b = &self.record;
            if a.change != Change::Acquire
                || a.logical_run != b.logical_run
                || a.source_slot != b.source_slot
                || a.tenant != b.tenant
                || a.dataset != b.dataset
                || a.plan_digest != b.plan_digest
                || a.plan_reference != b.plan_reference
            {
                return Err(Error::Conflict);
            }
        }
        retain_intent(
            engine,
            claim,
            now,
            &self.intent_id()?,
            self.operation_name(),
            self.arguments()?,
            (&self.record.tenant, &self.record.dataset),
        )
    }
}
fn name(change: Change) -> &'static str {
    match change {
        Change::Acquire => "antalya.snapshot.acquire",
        Change::Release => "antalya.snapshot.release",
    }
}
