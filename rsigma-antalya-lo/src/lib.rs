//! Original prepared-run intake and permit-bound emission through LO.
//! No journal, provider, retry loop, publication or progress ownership lives
//! here. The host selects custody, domain policy and the actual provider.
#![forbid(unsafe_code)]
#![deny(clippy::panic, clippy::unreachable, clippy::unimplemented)]
use rsigma_antalya_runner::output::{MatchRun, OutputError};
mod hot;
pub mod retention;
mod snapshot;
use antalya_rs::{Endpoint, RecoveryReceipt};
pub use hot::{SourceIntent, SourceOperation};
use lo_tasks::domain_task::{DomainProfile, Engine, Provider, RuntimeHost, model::Claim};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
pub use snapshot::SnapshotIntent;
use std::{fmt, io};
mod batch;
mod dispatch;
pub use batch::BatchRunIntent;

pub const OPERATION: &str = "antalya.query";
pub(crate) const ARGUMENT_BYTES: usize = 2048; // LO Engine::propose's existing bound.

#[derive(thiserror::Error)]
pub enum Error {
    #[error("query emission requires a current supported LO dispatch permit")]
    Permit,
    #[error("query dispatch failed; consult the original attempt state and receipt")]
    Runner(#[from] rsigma_antalya_runner::execution::RunError),
    #[error("query dispatch clock is before Unix epoch")]
    Clock(#[from] std::time::SystemTimeError),
    #[error("invalid retained intent record or unsupported version")]
    Record,
    #[error("intent record exceeds LO intake limits")]
    Limit,
    #[error("intent differs from the original retained choice or task target")]
    Conflict,
    #[error("source release requires its original retained acquisition")]
    OriginalSource,
    #[error("source plan binding failed")]
    Source(#[from] rsigma_antalya_runner::source::hot::HotCopyError),
    #[error("intent identifier encoding failed")]
    Encoding(#[from] fmt::Error),
    #[error("intent UUID is invalid")]
    Uuid(#[from] uuid::Error),
    #[error("run output binding failed")]
    Output(#[from] OutputError),
    #[error("run record serialization failed")]
    Json(#[from] serde_json::Error),
    #[error("run recovery receipt is invalid")]
    Client(#[from] antalya_rs::Error),
    // Preserve the upstream source; never classify its text as retry permission.
    #[error("LO retained intake failed; consult original task state")]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
}
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Compact immutable metadata for one original remote attempt. The descriptor
/// reference is a host claim: the host must retain and verify its exact bytes,
/// source/rule dependencies and access/retention policy before dispatch. Intake
/// alone neither verifies that store nor grants permission to execute a query.
#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    version: u8,
    logical_run: String,
    tenant: String,
    dataset: String,
    intent_digest: [u8; 32],
    descriptor_digest: [u8; 32],
    descriptor_reference: String,
    endpoint: String,
    query_id: String,
    marker: String,
    principal: String,
}
impl RunIntent {
    /// Supply the actual receipt returned by Runner::prepare. Its destination
    /// still requires host authorization; receipt-shaped metadata grants none.
    pub fn new(
        run: &MatchRun,
        receipt: &RecoveryReceipt,
        descriptor_reference: &str,
    ) -> Result<Self, Error> {
        let binding = run.dispatch_binding().ok_or(Error::Conflict)?;
        text(descriptor_reference, 256)?;
        let value = Self {
            version: 1,
            logical_run: copy(binding.logical_run)?,
            tenant: copy(binding.tenant)?,
            dataset: copy(binding.dataset)?,
            intent_digest: run.intent_digest()?,
            descriptor_digest: descriptor_digest(run)?,
            descriptor_reference: copy(descriptor_reference)?,
            endpoint: copy(receipt.endpoint())?,
            query_id: copy(receipt.query_id())?,
            marker: copy(receipt.marker())?,
            principal: copy(receipt.principal())?,
        };
        value.validate(run)?;
        Ok(value)
    }
    /// Decode only from the original host-selected LO task. The caller bounds
    /// JSON reads/parsing. Refuse nested fields before recursive serialization
    /// or owned decoding; shape and hashes do not authenticate the task or store.
    pub fn restore(arguments: &Value) -> Result<Self, Error> {
        Self::restore_version(arguments, 1)
    }
    fn restore_version(arguments: &Value, version: u8) -> Result<Self, Error> {
        let fields = arguments.as_object().ok_or(Error::Record)?;
        if fields.len() != 11 {
            return Err(Error::Record);
        }
        for (name, value) in fields {
            match name.as_str() {
                "version" if value.as_u64() == Some(u64::from(version)) => {}
                "intent_digest" | "descriptor_digest" => {
                    let bytes = value.as_array().ok_or(Error::Record)?;
                    if bytes.len() != 32 || bytes.iter().any(|v| v.as_u64().is_none_or(|v| v > 255))
                    {
                        return Err(Error::Record);
                    }
                }
                "logical_run"
                | "tenant"
                | "dataset"
                | "descriptor_reference"
                | "endpoint"
                | "query_id"
                | "marker"
                | "principal" => {
                    if value.as_str().ok_or(Error::Record)?.len() > ARGUMENT_BYTES {
                        return Err(Error::Limit);
                    }
                }
                _ => return Err(Error::Record),
            }
        }
        digest(arguments, ARGUMENT_BYTES)?;
        let value = Self::deserialize(arguments)?;
        value.check_version(version)?;
        Ok(value)
    }
    pub fn arguments(&self) -> Result<Value, Error> {
        self.check()?;
        Ok(serde_json::to_value(self)?)
    }
    pub fn recovery_receipt(&self) -> Result<RecoveryReceipt, Error> {
        self.check()?;
        self.decode_receipt()
    }
    fn decode_receipt(&self) -> Result<RecoveryReceipt, Error> {
        Ok(RecoveryReceipt::restore(
            Endpoint::parse(&self.endpoint)?,
            copy(&self.query_id)?,
            copy(&self.marker)?,
            copy(&self.principal)?,
        )?)
    }
    pub fn validate(&self, run: &MatchRun) -> Result<(), Error> {
        self.check()?;
        let binding = run.dispatch_binding().ok_or(Error::Conflict)?;
        if self.logical_run != binding.logical_run
            || self.tenant != binding.tenant
            || self.dataset != binding.dataset
            || self.intent_digest != run.intent_digest()?
            || self.descriptor_digest != descriptor_digest(run)?
            || self.query_id != binding.query_id
            || self.principal != binding.principal
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    /// Retain metadata under the installed domain and current LO worker claim.
    /// An exact duplicate reenters LO admission using its original invocation;
    /// it cannot acquire a new evidence revision or replace the original receipt.
    /// Success is durable intake, not a dispatch permit or accepted result.
    pub fn retain<D: DomainProfile, P: Provider, H: RuntimeHost>(
        &self,
        engine: &mut Engine<D, P, H>,
        claim: &Claim,
        now: u64,
    ) -> Result<(), Error> {
        retain_intent(
            engine,
            claim,
            now,
            &self.logical_run,
            OPERATION,
            self.arguments()?,
            (&self.tenant, &self.dataset),
        )
    }
    fn check(&self) -> Result<(), Error> {
        self.check_version(1)
    }
    fn check_version(&self, version: u8) -> Result<(), Error> {
        if self.version != version || !lo_tasks::domain_task::validation::label(&self.logical_run) {
            return Err(Error::Record);
        }
        text(&self.tenant, 128)?;
        text(&self.dataset, 128)?;
        text(&self.descriptor_reference, 256)?;
        digest(self, ARGUMENT_BYTES)?;
        self.decode_receipt()?;
        Ok(())
    }
}
fn copy(value: &str) -> Result<String, OutputError> {
    if value.trim().is_empty() || value.len() > 1024 || value.chars().any(char::is_control) {
        return Err(OutputError::Context);
    }
    let mut owned = String::new();
    owned.try_reserve_exact(value.len())?;
    owned.push_str(value);
    Ok(owned)
}
pub(crate) fn text(value: &str, max: usize) -> Result<(), Error> {
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(Error::Record);
    }
    if value.len() > max {
        return Err(Error::Limit);
    }
    Ok(())
}
fn descriptor_digest(run: &MatchRun) -> Result<[u8; 32], Error> {
    digest(&run.descriptor(), 16 * 1024 * 1024)
}

// Count and hash serialization without retaining another copy of the source
// manifest or allocating an oversized encoded buffer before refusing it.
struct DigestWriter {
    hash: Sha256,
    bytes: usize,
    limit: usize,
    exceeded: bool,
}
impl io::Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let next = self
            .bytes
            .checked_add(bytes.len())
            .filter(|n| *n <= self.limit);
        let Some(next) = next else {
            self.exceeded = true;
            return Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                "run metadata limit",
            ));
        };
        self.bytes = next;
        self.hash.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(crate) fn digest(value: &impl Serialize, limit: usize) -> Result<[u8; 32], Error> {
    let mut writer = DigestWriter {
        hash: Sha256::new(),
        bytes: 0,
        limit,
        exceeded: false,
    };
    let encoded = serde_json::to_writer(&mut writer, value);
    if writer.exceeded {
        return Err(Error::Limit);
    }
    encoded?;
    Ok(writer.hash.finalize().into())
}

// Both query and source intake use the actual LO engine and its original
// invocation. No adapter-owned persistence or reconstructed authority lives here.
pub(crate) fn retain_intent<D: DomainProfile, P: Provider, H: RuntimeHost>(
    engine: &mut Engine<D, P, H>,
    claim: &Claim,
    now: u64,
    logical: &str,
    operation: &str,
    arguments: Value,
    target: (&str, &str),
) -> Result<(), Error> {
    let state = engine.admission_snapshot()?;
    if state.spec.target.tenant != target.0 || state.spec.target.subject != target.1 {
        return Err(Error::Conflict);
    }
    let original = state
        .jobs
        .iter()
        .find(|job| job.invocation.intent == logical);
    let invocation = if let Some(job) = original {
        if job.invocation.operation != operation || job.invocation.arguments != arguments {
            return Err(Error::Conflict);
        }
        // LO mutates the engine through initiate; this bounded owned copy keeps
        // the original invocation and evidence revision across that mutation.
        job.invocation.clone()
    } else {
        engine.propose(&claim.worker, None, logical, operation, arguments, now)?
    };
    engine.initiate(&invocation, claim, now)?;
    Ok(())
}
