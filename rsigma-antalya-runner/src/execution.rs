//! Completion-gated, bounded execution of approved converter output.
use crate::ApprovedSelect;
use antalya_rs::{
    AdmittedArrow, AntalyaClient, AuthorizedRequest, BudgetedBatch, Config, ExecutionLimits,
    Outcome, PreparedExecution, ReadyExecution, RecoveryReceipt, ResourceLimits,
    TerminalObservation,
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("registry admission failed")]
    Registry(#[from] crate::registry::RegistryError),
    #[error("execution capacity exhausted")]
    Capacity,
    #[error("attempt does not exist")]
    MissingAttempt,
    #[error("attempt has no verified complete result")]
    NotPublishable,
    #[error("remote execution is not confirmed stopped")]
    NotStopped,
    #[error("invalid runner limits")]
    InvalidLimits,
    #[error("staged results exceed the runner byte budget")]
    StagingLimit,
    #[error("client execution failed")]
    Client(#[from] antalya_rs::Error),
    #[error("receiver credential selection failed")]
    Receiver(#[from] antalya_rs::ReceiverError),
    #[error("prepared transport failed")]
    Transport(#[from] antalya_rs::TransportError),
    #[error("admitted Arrow execution failed")]
    Decode(#[from] antalya_rs::DecodeError),
    #[error("invalid attempt identifier")]
    AttemptId(#[from] uuid::Error),
    #[error("admission was interrupted before a data execution was returned")]
    InterruptedAdmission,
    #[error("attempt is not prepared for dispatch")]
    NotPrepared,
    #[error("scheduled source validation failed")]
    Source(#[from] crate::source::SourceError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AttemptId(uuid::Uuid);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunState {
    Ready,
    Opening,
    Prepared,
    Connecting,
    TransportReady,
    Running,
    ResponseComplete,
    Succeeded,
    Failed,
    Cancelled,
    Discarded,
    Unknown,
    Rejected,
}

#[derive(Debug, Clone, Copy)]
pub struct RunnerLimits {
    pub max_attempts: usize,
    pub max_buffered_bytes: usize,
    pub max_attempt_bytes: usize,
    pub max_batch_bytes: usize,
    pub max_rows: u64,
    pub max_batches: u64,
}

impl Default for RunnerLimits {
    fn default() -> Self {
        Self {
            max_attempts: 8,
            max_buffered_bytes: 32 * 1024 * 1024,
            max_attempt_bytes: 8 * 1024 * 1024,
            max_batch_bytes: 4 * 1024 * 1024,
            max_rows: 100_000,
            max_batches: 1024,
        }
    }
}

struct Budget {
    used: AtomicUsize,
    limit: usize,
}
struct Charge {
    budget: Arc<Budget>,
    bytes: usize,
}
impl Charge {
    fn new(budget: Arc<Budget>) -> Self {
        Self { budget, bytes: 0 }
    }
    fn add(&mut self, bytes: usize) -> Result<(), RunError> {
        let next = self
            .bytes
            .checked_add(bytes)
            .ok_or(RunError::StagingLimit)?;
        self.budget
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(bytes)
                    .filter(|total| *total <= self.budget.limit)
            })
            .map_err(|_| RunError::StagingLimit)?;
        self.bytes = next;
        Ok(())
    }
}

// The logical attempt slot follows ownership out of the Runner. A lost admitted
// owner leaves its slot unavailable, matching the client's remote quarantine.
struct Slots {
    used: AtomicUsize,
    quarantined: AtomicUsize,
    limit: usize,
}

struct Slot {
    budget: Arc<Slots>,
    uncertain: bool,
}
impl Slot {
    fn acquire(budget: Arc<Slots>) -> Result<Self, RunError> {
        budget
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(1).filter(|next| *next <= budget.limit)
            })
            .map_err(|_| RunError::Capacity)?;
        Ok(Self {
            budget,
            uncertain: false,
        })
    }
}
impl Drop for Slot {
    fn drop(&mut self) {
        if self.uncertain {
            // Each slot can be lost only once and stays charged against limit.
            self.budget.quarantined.fetch_add(1, Ordering::Release);
        } else {
            let _ = self
                .budget
                .used
                .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                    used.checked_sub(1)
                });
        }
    }
}
impl Drop for Charge {
    fn drop(&mut self) {
        // Private, non-cloneable ownership balances every successful add. On
        // an invariant violation keep capacity reserved rather than wrapping.
        let _ = self
            .budget
            .used
            .try_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_sub(self.bytes)
            });
    }
}

/// Complete, verified data. Retain this owner while using its batch arrays.
/// Cloning arrays out of the borrowed view bypasses the host lifetime budget.
pub struct VerifiedResult {
    kind: ResultKind,
    id: AttemptId,
    fingerprint: [u8; 32],
    recovery_receipt: RecoveryReceipt,
    rule_id: String,
    receipt_id: String,
    rows: u64,
    batches: Vec<BudgetedBatch>,
    schema: Option<arrow_schema::SchemaRef>,
    charge: Charge,
}
impl VerifiedResult {
    pub(crate) fn is_detection_batch(&self) -> bool {
        self.kind == ResultKind::DetectionBatch
    }
    pub fn attempt_id(&self) -> AttemptId {
        self.id
    }
    /// Approved query-content fingerprint, preserved through completion and
    /// ownership transfer, including an empty result. The LO host must also
    /// match the original attempt and its endpoint/principal/recovery receipt:
    /// those authorization fields are not part of this content hash. This is
    /// provenance, not publication authority or an occurrence identity.
    pub fn fingerprint(&self) -> &[u8; 32] {
        &self.fingerprint
    }
    /// Original Antalya receipt from preparation, retained through verified
    /// completion. Its marker identifies the remote attempt, independently of
    /// the host authorization receipt returned by `receipt_id()`.
    pub fn recovery_receipt(&self) -> &RecoveryReceipt {
        &self.recovery_receipt
    }
    pub fn rule_id(&self) -> &str {
        &self.rule_id
    }
    pub fn receipt_id(&self) -> &str {
        &self.receipt_id
    }
    pub fn rows(&self) -> u64 {
        self.rows
    }
    pub fn charged_bytes(&self) -> usize {
        self.charge.bytes
    }
    pub fn schema(&self) -> Option<&arrow_schema::Schema> {
        self.schema.as_deref()
    }
    pub fn batches(&self) -> &[BudgetedBatch] {
        &self.batches
    }
}
impl fmt::Debug for VerifiedResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedResult")
            .field("rows", &self.rows)
            .field("bytes", &self.charge.bytes)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ResultKind {
    SingleRule,
    DetectionBatch,
}

struct Attempt {
    registry: Option<Arc<crate::registry::RegistryBinding>>,
    kind: ResultKind,
    id: AttemptId,
    fingerprint: [u8; 32],
    recovery_receipt: Option<RecoveryReceipt>,
    rule_id: String,
    receipt_id: String,
    request: Option<AuthorizedRequest>,
    source: Option<Arc<crate::source::SourceBinding>>,
    endpoint: antalya_rs::Endpoint,
    principal: String,
    execution: Option<AdmittedArrow>,
    prepared: Option<PreparedExecution>,
    ready: Option<ReadyExecution>,
    state: RunState,
    rows: u64,
    batches: Vec<BudgetedBatch>,
    charge: Charge,
    // Release local execution/buffer owners before the logical admission slot.
    slot: Slot,
}
impl Attempt {
    fn registry_deadline(&mut self) -> Result<Option<u64>, RunError> {
        let result = self
            .registry
            .as_ref()
            .map(|b| {
                b.validate_now()?;
                b.deadline()
            })
            .transpose();
        if result.is_err() {
            self.ready = None;
            self.prepared = None;
            self.request = None;
            self.state = RunState::Rejected;
        }
        Ok(result?)
    }
    fn discard_data(&mut self) {
        self.batches.clear();
        self.charge = Charge::new(Arc::clone(&self.charge.budget));
    }

    async fn prepare(
        &mut self,
        client: &AntalyaClient,
        catalogs: Option<&crate::catalog::Catalogs>,
    ) -> Result<(), RunError> {
        if matches!(
            self.state,
            RunState::Ready | RunState::Opening | RunState::Prepared
        ) {
            self.registry_deadline()?;
        }
        if self.state == RunState::Opening {
            self.state = RunState::Rejected;
            return Err(RunError::InterruptedAdmission);
        }
        if self.state == RunState::Ready {
            let request = self.request.take().ok_or(RunError::MissingAttempt)?;
            self.state = RunState::Opening;
            if let Some(source) = &self.source
                && let Err(error) = source
                    .validate(
                        client,
                        &self.endpoint,
                        &self.receipt_id,
                        &self.principal,
                        catalogs,
                    )
                    .await
            {
                self.state = RunState::Rejected;
                return Err(error.into());
            }
            match client.prepare_authorized_arrow(request).await {
                Ok(prepared) => {
                    self.recovery_receipt = Some(prepared.recovery_receipt()?);
                    self.prepared = Some(prepared);
                    self.state = RunState::Prepared;
                }
                Err(error) => {
                    self.state = RunState::Rejected;
                    return Err(error.into());
                }
            }
        }
        if self.state != RunState::Prepared {
            return Err(RunError::NotPrepared);
        }
        Ok(())
    }

    async fn poll(
        &mut self,
        client: &AntalyaClient,
        catalogs: Option<&crate::catalog::Catalogs>,
    ) -> Result<RunState, RunError> {
        if matches!(self.state, RunState::Ready | RunState::Opening) {
            self.prepare(client, catalogs).await?;
        }
        if matches!(self.state, RunState::Prepared | RunState::Connecting) {
            self.ready_transport().await?;
        }
        if self.state == RunState::TransportReady {
            self.start()?;
        }
        if self.state == RunState::Running {
            self.poll_response().await?;
        }
        if self.state == RunState::ResponseComplete {
            self.confirm_completion().await?;
        }
        Ok(self.state)
    }

    async fn ready_transport(&mut self) -> Result<(), RunError> {
        if self.state == RunState::Connecting {
            self.state = RunState::Rejected;
            return Err(RunError::InterruptedAdmission);
        }
        if self.state != RunState::Prepared {
            return Err(RunError::NotPrepared);
        }
        self.registry_deadline()?;
        let prepared = self.prepared.take().ok_or(RunError::NotPrepared)?;
        // No SELECT has been admitted. A dropped preparation future consumes
        // the one-shot prepared object, so this state cannot be blindly retried.
        self.state = RunState::Connecting;
        match prepared.ready_transport().await {
            Ok(ready) => {
                self.ready = Some(ready);
                self.state = RunState::TransportReady;
                Ok(())
            }
            Err(error) => {
                self.state = RunState::Rejected;
                Err(error.into())
            }
        }
    }

    fn start(&mut self) -> Result<(), RunError> {
        self.start_with_deadline(None)
    }

    fn start_with_deadline(&mut self, before: Option<u64>) -> Result<(), RunError> {
        if self.state != RunState::TransportReady {
            return Err(RunError::NotPrepared);
        }
        let before = match (before, self.registry_deadline()?) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let ready = self.ready.take().ok_or(RunError::NotPrepared)?;
        let admitted = match before {
            Some(before) => ready.admit_arrow_before(before),
            None => ready.admit_arrow(),
        };
        match admitted {
            Ok(execution) => {
                self.execution = Some(execution);
                self.slot.uncertain = true;
                self.state = RunState::Running;
                Ok(())
            }
            Err(error) => {
                self.state = RunState::Rejected;
                Err(error.into())
            }
        }
    }

    async fn poll_response(&mut self) -> Result<RunState, RunError> {
        if self.state == RunState::ResponseComplete {
            return Ok(self.state);
        }
        if self.state != RunState::Running {
            return Err(RunError::NotPrepared);
        }
        let execution = self.execution.as_mut().ok_or(RunError::MissingAttempt)?;
        match execution.next_batch().await {
            Ok(Some(batch)) => {
                self.rows = execution.rows_decoded();
                if let Err(error) = self.charge.add(batch.charged_bytes()) {
                    self.state = RunState::Unknown;
                    self.discard_data();
                    return Err(error);
                }
                self.batches.push(batch);
                Ok(self.state)
            }
            Ok(None) => {
                // Retain the standalone schema even for an empty result. It
                // will outlive the decoder after take_verified, so charge it
                // before transferring the shared Arc (no schema deep copy).
                if let Err(error) = self.charge.add(execution.schema_bytes()) {
                    self.state = RunState::Unknown;
                    self.discard_data();
                    return Err(error);
                }
                self.state = RunState::ResponseComplete;
                Ok(self.state)
            }
            Err(error) => {
                self.state = map_outcome(execution.outcome());
                self.discard_data();
                Err(error.into())
            }
        }
    }

    async fn confirm_completion(&mut self) -> Result<RunState, RunError> {
        if self.state == RunState::Succeeded {
            return Ok(self.state);
        }
        if self.state != RunState::ResponseComplete {
            return Err(RunError::NotPublishable);
        }
        let execution = self.execution.as_mut().ok_or(RunError::MissingAttempt)?;
        let result = execution.confirm_completion().await;
        self.finish_completion(result)
    }

    fn accept_completion(
        &mut self,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        if !matches!(self.state, RunState::ResponseComplete | RunState::Succeeded) {
            return Err(RunError::NotPublishable);
        }
        let execution = self.execution.as_mut().ok_or(RunError::MissingAttempt)?;
        let result = execution.accept_completion(observation);
        self.finish_completion(result)
    }

    fn finish_completion(
        &mut self,
        result: Result<(), antalya_rs::DecodeError>,
    ) -> Result<RunState, RunError> {
        match result {
            Ok(()) => {
                self.slot.uncertain = false;
                self.state = RunState::Succeeded;
                Ok(self.state)
            }
            Err(error) => {
                let outcome = self
                    .execution
                    .as_ref()
                    .ok_or(RunError::MissingAttempt)?
                    .outcome();
                // A foreign observation or a local preflight error has not
                // invalidated delivery. Preserve the original owner and data.
                if matches!(outcome, Outcome::Running | Outcome::Succeeded) {
                    return Err(error.into());
                }
                self.state = map_outcome(outcome);
                self.slot.uncertain = self.state == RunState::Unknown;
                self.discard_data();
                Err(error.into())
            }
        }
    }

    async fn cancel(&mut self) -> Result<RunState, RunError> {
        self.discard_data();
        match self.state {
            RunState::Ready
            | RunState::Opening
            | RunState::Prepared
            | RunState::Connecting
            | RunState::TransportReady => {
                self.request = None;
                self.prepared = None;
                self.ready = None;
                self.state = RunState::Cancelled;
                return Ok(self.state);
            }
            RunState::Succeeded => {
                self.state = RunState::Discarded;
                return Ok(self.state);
            }
            RunState::Failed | RunState::Cancelled | RunState::Discarded | RunState::Rejected => {
                return Ok(self.state);
            }
            RunState::Running | RunState::ResponseComplete | RunState::Unknown => {}
        }
        // Mark first: dropping this await cannot make discarded data publishable
        // or release admission. The Execution remains owned by this attempt.
        self.state = RunState::Unknown;
        let execution = self.execution.as_mut().ok_or(RunError::NotStopped)?;
        match execution.cancel().await {
            Ok(outcome) => {
                self.state = match outcome {
                    Outcome::Succeeded => RunState::Discarded,
                    other => map_outcome(other),
                };
                self.slot.uncertain = self.state == RunState::Unknown;
                Ok(self.state)
            }
            Err(error) => Err(error.into()),
        }
    }

    async fn reconcile(&mut self) -> Result<RunState, RunError> {
        if self.state != RunState::Unknown {
            return Err(RunError::NotStopped);
        }
        let execution = self.execution.as_mut().ok_or(RunError::NotStopped)?;
        let stopped = execution.confirm_termination().await?;
        Ok(self.finish_termination(stopped))
    }

    fn accept_termination(
        &mut self,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        if self.state != RunState::Unknown {
            return Err(RunError::NotStopped);
        }
        let execution = self.execution.as_mut().ok_or(RunError::NotStopped)?;
        let stopped = execution.accept_termination(observation)?;
        Ok(self.finish_termination(stopped))
    }

    fn finish_termination(&mut self, stopped: antalya_rs::RemoteTermination) -> RunState {
        self.state = match stopped {
            antalya_rs::RemoteTermination::Succeeded => RunState::Discarded,
            antalya_rs::RemoteTermination::Failed => RunState::Failed,
            antalya_rs::RemoteTermination::Cancelled => RunState::Cancelled,
        };
        self.slot.uncertain = false;
        self.discard_data();
        self.state
    }

    fn into_verified(self) -> Result<VerifiedResult, RunError> {
        let schema = self
            .execution
            .as_ref()
            .and_then(AdmittedArrow::shared_schema);
        Ok(VerifiedResult {
            kind: self.kind,
            schema,
            id: self.id,
            fingerprint: self.fingerprint,
            recovery_receipt: self.recovery_receipt.ok_or(RunError::NotPrepared)?,
            rule_id: self.rule_id,
            receipt_id: self.receipt_id,
            rows: self.rows,
            batches: self.batches,
            charge: self.charge,
        })
    }
}

/// One prepared attempt moved out of a Runner, retaining the same shared client,
/// admission slot and staging budget. This handle is neither durable metadata
/// nor dispatch authority. LO must retain the receipt before calling start.
///
/// Move it into an owned response future after synchronous start. Use only
/// poll_response inside a response-only wait; confirm_completion, cancel and
/// reconcile send controls and need separate host admission. The accept methods
/// only validate observations locally. Dropping an
/// admitted, unproved owner permanently quarantines its original local slot.
#[must_use]
pub struct OwnedAttempt {
    attempt: Option<Attempt>,
}
impl OwnedAttempt {
    fn attempt(&self) -> Result<&Attempt, RunError> {
        self.attempt.as_ref().ok_or(RunError::MissingAttempt)
    }
    fn attempt_mut(&mut self) -> Result<&mut Attempt, RunError> {
        self.attempt.as_mut().ok_or(RunError::MissingAttempt)
    }
    pub fn attempt_id(&self) -> Result<AttemptId, RunError> {
        Ok(self.attempt()?.id)
    }
    pub fn state(&self) -> Result<RunState, RunError> {
        Ok(self.attempt()?.state)
    }
    pub(crate) fn matches_binding(
        &self,
        fingerprint: &[u8; 32],
        rule: &str,
        authorization_receipt: &str,
    ) -> Result<bool, RunError> {
        let attempt = self.attempt()?;
        Ok(&attempt.fingerprint == fingerprint
            && attempt.rule_id == rule
            && attempt.receipt_id == authorization_receipt)
    }
    pub fn recovery_receipt(&self) -> Result<&RecoveryReceipt, RunError> {
        self.attempt()?
            .recovery_receipt
            .as_ref()
            .ok_or(RunError::NotPrepared)
    }
    pub fn start(&mut self) -> Result<(), RunError> {
        self.attempt_mut()?.start()
    }
    /// Require the frozen credential's reviewed receiver refusal bound to be no
    /// later than the host's Unix-second admission deadline. This does not
    /// supply current LO authority, revocation or ownership fencing.
    pub fn start_before(&mut self, before: u64) -> Result<(), RunError> {
        self.attempt_mut()?.start_with_deadline(Some(before))
    }
    pub async fn poll_response(&mut self) -> Result<RunState, RunError> {
        self.attempt_mut()?.poll_response().await
    }
    pub async fn confirm_completion(&mut self) -> Result<RunState, RunError> {
        self.attempt_mut()?.confirm_completion().await
    }
    /// Locally validate independently admitted observations of the original
    /// attempt. No control request is sent by this method.
    pub fn accept_completion(
        &mut self,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        self.attempt_mut()?.accept_completion(observation)
    }
    /// Reconcile uncertain execution locally; discarded output stays discarded.
    pub fn accept_termination(
        &mut self,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        self.attempt_mut()?.accept_termination(observation)
    }
    pub async fn cancel(&mut self) -> Result<RunState, RunError> {
        self.attempt_mut()?.cancel().await
    }
    pub async fn reconcile(&mut self) -> Result<RunState, RunError> {
        self.attempt_mut()?.reconcile().await
    }
    /// Move verified results out exactly once. A premature call leaves the
    /// original execution owned here for further reading or reconciliation.
    pub fn take_verified(&mut self) -> Result<VerifiedResult, RunError> {
        if self.state()? != RunState::Succeeded {
            return Err(RunError::NotPublishable);
        }
        self.attempt
            .take()
            .ok_or(RunError::MissingAttempt)?
            .into_verified()
    }
}

fn map_outcome(outcome: Outcome) -> RunState {
    match outcome {
        Outcome::Succeeded => RunState::Succeeded,
        Outcome::Failed => RunState::Failed,
        Outcome::Cancelled => RunState::Cancelled,
        Outcome::Running | Outcome::Unknown => RunState::Unknown,
    }
}

/// A bounded queue and attempt registry driven by its owner, without background
/// retry tasks or locks across awaits. Dropping a poll leaves its state here.
pub struct Runner {
    client: AntalyaClient,
    catalogs: Option<crate::catalog::Catalogs>,
    budget: Arc<Budget>,
    slots: Arc<Slots>,
    attempts: Vec<Attempt>,
}
impl Runner {
    pub fn with_catalogs(
        config: Config,
        limits: RunnerLimits,
        catalogs: crate::catalog::Catalogs,
    ) -> Result<Self, RunError> {
        let mut runner = Self::new(config, limits)?;
        runner.catalogs = Some(catalogs);
        Ok(runner)
    }
    pub fn new(config: Config, limits: RunnerLimits) -> Result<Self, RunError> {
        if limits.max_attempts == 0
            || limits.max_attempts > 4096
            || limits.max_buffered_bytes == 0
            || limits.max_batch_bytes == 0
            || limits.max_attempt_bytes < limits.max_batch_bytes
            || limits.max_rows == 0
            || limits.max_batches == 0
        {
            return Err(RunError::InvalidLimits);
        }
        // The admitted decoder separately charges shared encoded frames and
        // decoded values. Provide bounded working space for schema, dictionary,
        // frame and delta decoding plus 64 KiB each of metadata/wire payload.
        // This is a byte-semaphore capacity, not an allocation/RSS measurement.
        let retained = limits
            .max_batch_bytes
            .checked_mul(5)
            .and_then(|bytes| bytes.checked_add(128 * 1024 + 8))
            .and_then(|bytes| bytes.checked_mul(limits.max_attempts))
            .and_then(|bytes| {
                limits
                    .max_buffered_bytes
                    .checked_mul(2)
                    .and_then(|staged| bytes.checked_add(staged))
            })
            .ok_or(RunError::InvalidLimits)?;
        let total = u64::try_from(limits.max_attempt_bytes).map_err(|_| RunError::InvalidLimits)?;
        let config = config
            .resources(ResourceLimits {
                max_active_queries: limits.max_attempts,
                max_queued_queries: 0,
                max_control_queries: 1,
                max_export_tasks: 1,
                max_retained_bytes: retained,
            })
            .execution_limits(ExecutionLimits {
                max_rows: limits.max_rows,
                max_batches: limits.max_batches,
                max_total_bytes: total,
                max_batch_bytes: limits.max_batch_bytes,
            });
        Ok(Self {
            client: AntalyaClient::new(config)?,
            catalogs: None,
            budget: Arc::new(Budget {
                used: AtomicUsize::new(0),
                limit: limits.max_buffered_bytes,
            }),
            slots: Arc::new(Slots {
                quarantined: AtomicUsize::new(0),
                used: AtomicUsize::new(0),
                limit: limits.max_attempts,
            }),
            attempts: Vec::new(),
        })
    }

    /// Admit one physical request for the complete immutable detection batch.
    /// Its verified result retains one memory charge until the owner is dropped.
    pub fn admit_batch(
        &mut self,
        approved: crate::batch::ApprovedDetectionBatch,
    ) -> Result<AttemptId, RunError> {
        self.admit_with_kind(approved.inner, ResultKind::DetectionBatch)
    }

    pub fn admit(&mut self, approved: ApprovedSelect) -> Result<AttemptId, RunError> {
        self.admit_with_kind(approved, ResultKind::SingleRule)
    }

    fn admit_with_kind(
        &mut self,
        approved: ApprovedSelect,
        kind: ResultKind,
    ) -> Result<AttemptId, RunError> {
        approved.validate_registry()?;
        let slot = Slot::acquire(Arc::clone(&self.slots))?;
        let id = AttemptId(uuid::Uuid::parse_str(approved.query_id())?);
        let receipt_id = approved.receipt_id().to_owned();
        let principal = approved.request.expected_principal().to_owned();
        self.attempts.push(Attempt {
            registry: approved.registry,
            kind,
            fingerprint: approved.fingerprint,
            recovery_receipt: None,
            source: approved.source,
            endpoint: approved.endpoint,
            principal,
            id,
            rule_id: approved.rule_id,
            receipt_id,
            request: Some(approved.request),
            execution: None,
            prepared: None,
            ready: None,
            state: RunState::Ready,
            rows: 0,
            batches: Vec::new(),
            charge: Charge::new(Arc::clone(&self.budget)),
            slot,
        });
        Ok(id)
    }
    pub fn buffered_bytes(&self) -> usize {
        self.budget.used.load(Ordering::Acquire)
    }
    /// Includes detached owners and permanently quarantined slots.
    pub fn occupied_slots(&self) -> usize {
        self.slots.used.load(Ordering::Acquire)
    }
    /// Slots lost when an admitted attempt was dropped without terminal proof.
    /// This count cannot decrease for this runner. Alert on any increase and
    /// reconcile the retained receipts before replacing the runner.
    pub fn quarantined_slots(&self) -> usize {
        self.slots.quarantined.load(Ordering::Acquire)
    }
    pub fn state(&self, id: AttemptId) -> Result<RunState, RunError> {
        Ok(self
            .attempts
            .iter()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)?
            .state)
    }
    /// Obtain durable recovery metadata before a data request can start. The
    /// LO host must commit it before driving poll/complete on this attempt.
    pub async fn prepare(&mut self, id: AttemptId) -> Result<RecoveryReceipt, RunError> {
        let attempt = self
            .attempts
            .iter_mut()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)?;
        attempt
            .prepare(&self.client, self.catalogs.as_ref())
            .await?;
        Ok(attempt
            .recovery_receipt
            .as_ref()
            .ok_or(RunError::NotPrepared)?
            .clone())
    }
    /// Freeze host-selected short-lived credentials for this unprepared attempt.
    /// This shares the Runner's client capacity, pools and result budgets. It
    /// cannot replace credentials on an existing preparation or reset uncertain
    /// work. Selection performs the same source/identity checks as `prepare`.
    /// Retain the returned receipt before connecting and calling `start_before`
    /// with the actual LO permit deadline. This method supplies no authority.
    pub async fn prepare_with_receiver(
        &mut self,
        id: AttemptId,
        profile: antalya_rs::JwtReceiverProfile,
        bearer: &str,
    ) -> Result<RecoveryReceipt, RunError> {
        if self.state(id)? != RunState::Ready {
            return Err(RunError::NotPrepared);
        }
        let client = self.client.with_jwt_receiver(profile, bearer)?;
        let attempt = self
            .attempts
            .iter_mut()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)?;
        attempt.prepare(&client, self.catalogs.as_ref()).await?;
        Ok(attempt
            .recovery_receipt
            .as_ref()
            .ok_or(RunError::NotPrepared)?
            .clone())
    }
    /// Convenience poll that may prepare, dispatch or observe completion. Use
    /// poll_response for a response-only phase in a governed composition.
    pub async fn poll(&mut self, id: AttemptId) -> Result<RunState, RunError> {
        self.attempts
            .iter_mut()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)?
            .poll(&self.client, self.catalogs.as_ref())
            .await
    }
    /// Establish the prepared connection without dispatching the SELECT. The
    /// original receipt returned by prepare must already be retained by LO.
    pub async fn ready_transport(&mut self, id: AttemptId) -> Result<(), RunError> {
        self.attempt_mut(id)?.ready_transport().await
    }
    /// Transfer one prepared connection into an independently owned handle.
    /// This does not dispatch, clone a request, or release its shared slot.
    /// Runner methods no longer address the detached attempt; its owner drives
    /// response, explicit controls and verified-result transfer from here on.
    pub fn detach_ready(&mut self, id: AttemptId) -> Result<OwnedAttempt, RunError> {
        if self.state(id)? != RunState::TransportReady {
            return Err(RunError::NotPrepared);
        }
        let attempt = self
            .attempts
            .extract_if(.., |a| a.id == id)
            .next()
            .ok_or(RunError::MissingAttempt)?;
        Ok(OwnedAttempt {
            attempt: Some(attempt),
        })
    }
    /// Synchronously admit the prepared SELECT exactly once. Current authority
    /// must be checked by the host immediately before this call.
    pub fn start(&mut self, id: AttemptId) -> Result<(), RunError> {
        self.attempt_mut(id)?.start()
    }
    /// Synchronously admit with the same receiver-expiry constraint as
    /// [`OwnedAttempt::start_before`]. A refusal consumes the prepared request.
    pub fn start_before(&mut self, id: AttemptId, before: u64) -> Result<(), RunError> {
        self.attempt_mut(id)?.start_with_deadline(Some(before))
    }
    /// Consume one response batch, without sending any control request. Clean
    /// EOF yields ResponseComplete and cannot make the result publishable.
    pub async fn poll_response(&mut self, id: AttemptId) -> Result<RunState, RunError> {
        self.attempt_mut(id)?.poll_response().await
    }
    /// Explicit control I/O to verify original-deadline completion and row count.
    /// The LO host must independently admit these observations.
    pub async fn confirm_completion(&mut self, id: AttemptId) -> Result<RunState, RunError> {
        self.attempt_mut(id)?.confirm_completion().await
    }
    /// Validate a separate terminal observation locally against the original
    /// response, without network I/O or extending its completion deadline.
    pub fn accept_completion(
        &mut self,
        id: AttemptId,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        self.attempt_mut(id)?.accept_completion(observation)
    }
    /// Reconcile an unknown attempt using separately admitted terminal proof.
    /// This cannot turn discarded results into publishable output.
    pub fn accept_termination(
        &mut self,
        id: AttemptId,
        observation: &TerminalObservation,
    ) -> Result<RunState, RunError> {
        self.attempt_mut(id)?.accept_termination(observation)
    }
    fn attempt_mut(&mut self, id: AttemptId) -> Result<&mut Attempt, RunError> {
        self.attempts
            .iter_mut()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)
    }
    /// Convenience driver, including preparation, dispatch and control I/O.
    /// This future does not satisfy LO's response-only NetworkProvider::Wait.
    pub async fn complete(&mut self, id: AttemptId) -> Result<(), RunError> {
        loop {
            match self.poll(id).await? {
                RunState::Running => {}
                RunState::Succeeded => return Ok(()),
                _ => return Err(RunError::NotPublishable),
            }
        }
    }
    pub fn take_verified(&mut self, id: AttemptId) -> Result<VerifiedResult, RunError> {
        if self.state(id)? != RunState::Succeeded {
            return Err(RunError::NotPublishable);
        }
        let attempt = self
            .attempts
            .extract_if(.., |a| a.id == id)
            .next()
            .ok_or(RunError::MissingAttempt)?;
        attempt.into_verified()
    }
    pub async fn cancel(&mut self, id: AttemptId) -> Result<RunState, RunError> {
        self.attempts
            .iter_mut()
            .find(|a| a.id == id)
            .ok_or(RunError::MissingAttempt)?
            .cancel()
            .await
    }
    pub async fn reconcile(&mut self, id: AttemptId) -> Result<RunState, RunError> {
        self.attempt_mut(id)?.reconcile().await
    }
    pub fn retire(&mut self, id: AttemptId) -> Result<(), RunError> {
        if !matches!(
            self.state(id)?,
            RunState::Failed | RunState::Cancelled | RunState::Discarded | RunState::Rejected
        ) {
            return Err(RunError::NotStopped);
        }
        self.attempts
            .extract_if(.., |a| a.id == id)
            .next()
            .ok_or(RunError::MissingAttempt)?;
        Ok(())
    }
    /// Cancel registry-owned attempts. Detached owners must be stopped and
    /// released separately; their presence or abandoned uncertainty is reported.
    pub async fn shutdown(&mut self) -> Result<(), RunError> {
        let mut first_error = None;
        for attempt in &mut self.attempts {
            if let Err(error) = attempt.cancel().await {
                first_error.get_or_insert(error);
            }
        }
        if let Some(error) = first_error {
            Err(error)
        } else if self.occupied_slots() > self.attempts.len()
            || self.attempts.iter().any(|a| a.state == RunState::Unknown)
        {
            Err(RunError::NotStopped)
        } else {
            Ok(())
        }
    }
}
