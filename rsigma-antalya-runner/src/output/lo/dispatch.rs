//! One physical SELECT emission under its original retained LO intent.
use super::{Error, OPERATION, RunIntent};
use crate::{execution::OwnedAttempt, output::MatchRun};
use lo_tasks::domain_task::{
    DispatchPermit,
    model::{Binding, Invocation},
};
use std::time::{SystemTime, UNIX_EPOCH};

impl RunIntent {
    /// Send the original prepared SELECT synchronously within `NetworkProvider::emit`.
    /// The receiver refusal bound of its frozen credential must fit the actual
    /// permit. Missing bounds, delayed and owner-fenced profiles are refused.
    /// After success, the provider's wait may call only `poll_response`; remote
    /// completion observations and LO result acceptance remain separate actions.
    ///
    /// The host must already have accepted the original descriptor/source
    /// publications and selected the reviewed receiver policy. This operation
    /// checks binding and emission, not that publication or receiver deployment.
    /// `original` and `binding` must be the invocation and provider selected at
    /// original preparation, retained by the host across connection waits.
    ///
    /// # Errors
    /// Refuses substituted intent, source/run binding, prepared query or receipt,
    /// unsupported/stale permits and insufficient receiver bounds. Transport
    /// failure preserves the SDK error and original attempt state; it grants no
    /// permission to replace the attempt or replay a SELECT.
    pub fn start_admitted(
        &self,
        run: &MatchRun,
        owner: &mut OwnedAttempt,
        original: &Invocation,
        binding: &Binding,
        permit: DispatchPermit<'_>,
    ) -> Result<(), Error> {
        self.validate(run)?;
        let invocation = permit.invocation();
        if invocation != original
            || permit.binding() != binding
            || invocation.operation != OPERATION
            || invocation.intent != self.logical_run
            || permit.spec().target.tenant != self.tenant
            || permit.spec().target.subject != self.dataset
            || permit.binding().target != permit.spec().target
            || self != &Self::restore(&invocation.arguments)?
            || !owner.matches_binding(
                &run.fingerprint,
                run.scope.rule_id(),
                &run.authorization_receipt,
            )?
        {
            return Err(Error::Conflict);
        }
        let actual = owner.recovery_receipt()?;
        if actual.query_id() != self.query_id
            || actual.marker() != self.marker
            || actual.endpoint() != self.endpoint
            || actual.principal() != self.principal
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
