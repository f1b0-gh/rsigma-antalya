use super::*;
use lo_tasks::domain_task::{
    DispatchPermit,
    model::{Binding, Invocation},
};
use rsigma_antalya_runner::{execution::OwnedAttempt, output::BatchMatchRun};
use std::time::{SystemTime, UNIX_EPOCH};

/// Versioned retained intent for all members of one physical detection scan.
/// Single-rule RunIntent restoration and emission explicitly refuse this shape.
#[derive(PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct BatchRunIntent(RunIntent);
impl BatchRunIntent {
    pub fn new(
        run: &BatchMatchRun,
        receipt: &RecoveryReceipt,
        descriptor_reference: &str,
    ) -> Result<Self, Error> {
        text(descriptor_reference, 256)?;
        let binding = run.dispatch_binding();
        let value = Self(RunIntent {
            version: 2,
            logical_run: copy(binding.logical_run)?,
            tenant: copy(binding.tenant)?,
            dataset: copy(binding.dataset)?,
            intent_digest: run.intent_digest()?,
            descriptor_digest: digest(&run.descriptor(), 16 * 1024 * 1024)?,
            descriptor_reference: copy(descriptor_reference)?,
            endpoint: copy(receipt.endpoint())?,
            query_id: copy(receipt.query_id())?,
            marker: copy(receipt.marker())?,
            principal: copy(receipt.principal())?,
        });
        value.validate(run)?;
        Ok(value)
    }
    pub fn restore(arguments: &Value) -> Result<Self, Error> {
        Ok(Self(RunIntent::restore_version(arguments, 2)?))
    }
    pub fn arguments(&self) -> Result<Value, Error> {
        self.0.check_version(2)?;
        Ok(serde_json::to_value(self)?)
    }
    pub fn recovery_receipt(&self) -> Result<RecoveryReceipt, Error> {
        self.0.check_version(2)?;
        self.0.decode_receipt()
    }
    pub fn validate(&self, run: &BatchMatchRun) -> Result<(), Error> {
        self.0.check_version(2)?;
        let value = &self.0;
        let binding = run.dispatch_binding();
        if value.logical_run != binding.logical_run
            || value.tenant != binding.tenant
            || value.dataset != binding.dataset
            || value.intent_digest != run.intent_digest()?
            || value.descriptor_digest != digest(&run.descriptor(), 16 * 1024 * 1024)?
            || value.query_id != binding.query_id
            || value.principal != binding.principal
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
    /// Retention is LO intake, not a dispatch permit or downstream acceptance.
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
            &self.0.logical_run,
            OPERATION,
            self.arguments()?,
            (&self.0.tenant, &self.0.dataset),
        )
    }
    /// Emit exactly the approved shared scan under its original retained batch
    /// invocation. The host must retain the descriptor and all member dependencies
    /// before dispatch; this adapter does not own their custody or publication.
    pub fn start_admitted(
        &self,
        run: &BatchMatchRun,
        owner: &mut OwnedAttempt,
        original: &Invocation,
        binding: &Binding,
        permit: DispatchPermit<'_>,
    ) -> Result<(), Error> {
        self.validate(run)?;
        let value = &self.0;
        let invocation = permit.invocation();
        if invocation != original
            || permit.binding() != binding
            || invocation.operation != OPERATION
            || invocation.intent != value.logical_run
            || permit.spec().target.tenant != value.tenant
            || permit.spec().target.subject != value.dataset
            || permit.binding().target != permit.spec().target
            || self != &Self::restore(&invocation.arguments)?
            || !run.dispatch_binding().matches(owner)?
        {
            return Err(Error::Conflict);
        }
        let actual = owner.recovery_receipt()?;
        if actual.query_id() != value.query_id
            || actual.marker() != value.marker
            || actual.endpoint() != value.endpoint
            || actual.principal() != value.principal
        {
            return Err(Error::Conflict);
        }
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let before = permit.admit_before().ok_or(Error::Permit)?;
        if permit.owner_fence().is_some()
            || permit.delay() != 0
            || permit.now() > now
            || now >= before
        {
            return Err(Error::Permit);
        }
        owner.start_before(before)?;
        Ok(())
    }
}
