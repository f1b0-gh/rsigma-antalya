//! Physical HTTPS emission under the original LO network dispatch permit.
//! No provider, journal, retry or source-retention policy is implemented here.
use crate::{Error as IntentError, SnapshotIntent, digest};
use lo_gnap_client::{
    HttpsEmissionTransport, PreparedHttpsEmission, PreparedRequest, SoftwareSigner,
};
use lo_tasks::domain_task::{
    DispatchPermit,
    model::{Binding, Invocation},
};
use rsigma_antalya_runner::catalog::retention::{
    Change, ChangeResponse, MAX_PLAN_BYTES, RetentionError, SnapshotPlan,
};
use std::{
    fmt,
    future::Future,
    net::SocketAddr,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[derive(thiserror::Error)]
pub enum DispatchError {
    #[error("snapshot dispatch does not match its original invocation or provider")]
    Mismatch,
    #[error("snapshot dispatch requires a current supported LO permit")]
    Permit,
    #[error("snapshot dispatch requires a GNAP possession proof")]
    Proof,
    #[error("snapshot intent validation failed")]
    Intent(#[from] IntentError),
    #[error("snapshot plan validation failed")]
    Plan(#[from] RetentionError),
    #[error("snapshot HTTPS preparation failed")]
    Preparation(#[source] lo_gnap_client::Error),
    #[error("snapshot HTTPS outcome is uncertain; reconcile the original intent")]
    Uncertain(#[source] lo_gnap_client::Error),
    #[error("snapshot response did not prove the original change; outcome remains uncertain")]
    Response(#[source] RetentionError),
    #[error("snapshot dispatch clock is before Unix epoch")]
    Clock(#[from] std::time::SystemTimeError),
}
impl fmt::Debug for DispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// A checked original request, not authorization. The host resolves `plan`
/// through the original LO intent's evidence reference and supplies fresh GNAP
/// credentials. Never reconstruct this to retry an uncertain mutation.
pub struct SnapshotRequest {
    plan: Arc<SnapshotPlan>,
    change: Change,
    invocation: [u8; 32],
    binding: [u8; 32],
    request: PreparedRequest,
}
impl SnapshotRequest {
    pub fn new(
        plan: Arc<SnapshotPlan>,
        invocation: &Invocation,
        binding: &Binding,
        request: PreparedRequest,
    ) -> Result<Self, DispatchError> {
        let intent = SnapshotIntent::restore(&invocation.arguments)?;
        intent.validate_invocation(&plan, invocation, binding)?;
        if !request.requires_proof() {
            return Err(DispatchError::Proof);
        }
        let envelope = request.envelope();
        plan.validate_change_request(
            intent.change(),
            &envelope.method,
            &envelope.uri,
            &envelope.body,
        )?;
        Ok(Self {
            plan,
            change: intent.change(),
            invocation: digest(invocation, MAX_PLAN_BYTES)?,
            binding: digest(binding, MAX_PLAN_BYTES)?,
            request,
        })
    }

    /// Sign the exact original body using LO's existing application-key client,
    /// then prepare TLS only. Signature expiry must also fit the actual permit
    /// at `emit`; preparation cannot extend an earlier task/claim deadline.
    /// Configure the transport's response limit to the catalogue document bound
    /// (262144 bytes); LO additionally enforces its own hard exchange ceilings.
    pub async fn sign_and_connect(
        self,
        transport: &HttpsEmissionTransport,
        address: SocketAddr,
        signer: &SoftwareSigner,
        created: u64,
        expires: u64,
        nonce: &str,
    ) -> Result<ReadySnapshotChange, DispatchError> {
        if created >= expires || expires > self.request.valid_until() {
            return Err(DispatchError::Permit);
        }
        let request = self
            .request
            .sign(signer, created, expires, nonce)
            .map_err(DispatchError::Preparation)?;
        let prepared = transport
            .prepare_tcp(address, request)
            .await
            .map_err(DispatchError::Preparation)?;
        Ok(ReadySnapshotChange {
            plan: self.plan,
            change: self.change,
            invocation: self.invocation,
            binding: self.binding,
            created,
            expires,
            prepared,
        })
    }
}

/// One prepared connection, consumed synchronously inside NetworkProvider::emit.
/// The selected single-owner profile does not claim receiver owner fencing.
pub struct ReadySnapshotChange {
    plan: Arc<SnapshotPlan>,
    change: Change,
    invocation: [u8; 32],
    binding: [u8; 32],
    created: u64,
    expires: u64,
    prepared: PreparedHttpsEmission,
}
/// Response-only waiting. A successful response still needs LO acceptance;
/// dropping or failing this wait never authorizes another POST.
pub type ChangeWait = Pin<Box<dyn Future<Output = Result<ChangeResponse, DispatchError>> + Send>>;
impl ReadySnapshotChange {
    pub fn emit(self, permit: DispatchPermit<'_>) -> Result<ChangeWait, DispatchError> {
        if digest(permit.invocation(), MAX_PLAN_BYTES)? != self.invocation
            || digest(permit.binding(), MAX_PLAN_BYTES)? != self.binding
        {
            return Err(DispatchError::Mismatch);
        }
        // Sample monotonic time before wall time, so conversion cannot extend
        // the absolute Unix expiry by time spent sampling or validating.
        let monotonic = Instant::now();
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
        let before = permit.admit_before().ok_or(DispatchError::Permit)?;
        if permit.owner_fence().is_some()
            || permit.delay() != 0
            || permit.now() > now.as_secs()
            || now.as_secs() < self.created
            || self.expires > before
            || now >= Duration::from_secs(self.expires)
        {
            return Err(DispatchError::Permit);
        }
        let remaining = Duration::from_secs(self.expires)
            .checked_sub(now)
            .ok_or(DispatchError::Permit)?;
        let deadline = monotonic
            .checked_add(remaining)
            .ok_or(DispatchError::Permit)?;
        let response = self
            .prepared
            .emit_until(deadline.into())
            .map_err(DispatchError::Uncertain)?;
        Ok(Box::pin(async move {
            let response = response.await.map_err(DispatchError::Uncertain)?;
            if response.status != 200 {
                return Err(DispatchError::Uncertain(lo_gnap_client::Error::HttpStatus(
                    response.status,
                )));
            }
            self.plan
                .verify_change_response(self.change, reqwest::StatusCode::OK, &response.body)
                .map_err(DispatchError::Response)
        }))
    }
}
