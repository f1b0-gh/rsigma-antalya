//! Original Iceberg reference plans and conditional REST request preparation.
//! LO owns durable intent, admission, observation acceptance and release policy.
use super::{CatalogError, CatalogTarget, Catalogs, catalog_url};
use crate::{
    deployment::{Deployment, DeploymentError},
    source::{ScanWindow, SourceError},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::TryReserveError, fmt, io};
use uuid::Uuid;

/// Bound host reads to this size plus one sentinel byte before restoration.
pub const MAX_PLAN_BYTES: usize = 8192;

#[derive(thiserror::Error)]
pub enum RetentionError {
    #[error("invalid or unsupported snapshot retention plan")]
    Input,
    #[error("snapshot retention plan exceeds its byte or field limit")]
    Limit,
    #[error("snapshot retention scope or original catalog route changed")]
    Mismatch,
    #[error("snapshot mutation does not match the original method, route or body")]
    RequestMismatch,
    #[error("snapshot retention buffer reservation failed")]
    Allocation(#[from] TryReserveError),
    #[error("snapshot retention plan encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("snapshot retention catalog validation failed")]
    Catalog(#[from] CatalogError),
    #[error("snapshot mutation outcome is uncertain; reconcile the original operation")]
    Uncertain(#[source] CatalogError),
    #[error("snapshot retention deployment window is invalid")]
    Deployment(#[from] DeploymentError),
    #[error("snapshot retention source window is invalid")]
    Source(#[from] SourceError),
}
impl fmt::Debug for RetentionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    database: String,
    table: String,
    table_uuid: Uuid,
    snapshot_id: i64,
}
impl Input {
    fn validate(&self) -> Result<(), RetentionError> {
        text(&self.database, 128)?;
        text(&self.table, 128)?;
        if self.table_uuid.is_nil() || self.snapshot_id <= 0 {
            return Err(RetentionError::Input);
        }
        Ok(())
    }
}
/// A snapshot selected for a new logical run. Retries restore its original plan;
/// they must not select the current head again. An empty table has no snapshot
/// and needs an explicit host policy, not a fabricated snapshot ID.
pub struct SnapshotInput(Input);
impl SnapshotInput {
    pub fn new(
        database: &str,
        table: &str,
        table_uuid: Uuid,
        snapshot_id: i64,
    ) -> Result<Self, RetentionError> {
        text(database, 128)?;
        text(table, 128)?;
        if table_uuid.is_nil() || snapshot_id <= 0 {
            return Err(RetentionError::Input);
        }
        Ok(Self(Input {
            database: copy(database)?,
            table: copy(table)?,
            table_uuid,
            snapshot_id,
        }))
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    Acquire,
    Release,
}

/// A matching successful HTTP response. Not LO acceptance, an authorization
/// grant, or a permanent non-application tombstone. Restored metadata must be
/// accepted through the original LO record, not deserialized as fresh proof.
#[derive(Serialize)]
pub struct ChangeResponse {
    plan_digest: [u8; 32],
    change: Change,
    response_digest: [u8; 32],
}
impl ChangeResponse {
    pub fn plan_digest(&self) -> [u8; 32] {
        self.plan_digest
    }
    pub fn change(&self) -> Change {
        self.change
    }
    pub fn response_digest(&self) -> [u8; 32] {
        self.response_digest
    }
}

/// One prepared POST with immutable plan/route and the selected current client.
/// No Clone or mutable request access. LO still owns durable one-attempt admission:
/// reconstructing another preparation is not permission to retry uncertain work.
pub struct PreparedChange<'a> {
    plan: &'a SnapshotPlan,
    catalogs: &'a Catalogs,
    request: reqwest::Request,
    plan_digest: [u8; 32],
    change: Change,
}
impl std::ops::Deref for PreparedChange<'_> {
    type Target = reqwest::Request;
    fn deref(&self) -> &Self::Target {
        &self.request
    }
}
impl fmt::Debug for PreparedChange<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PreparedChange")
            .field("change", &self.change)
            .finish_non_exhaustive()
    }
}
impl PreparedChange<'_> {
    /// Consume one POST and its bounded reply. No implicit observation, retry,
    /// redirect or destination change. Dropping this future after polling leaves
    /// the outcome uncertain; the host must retain original intent before polling.
    /// This asynchronous convenience path is NOT a NetworkProvider::Wait: it
    /// sends the request. Actual LO admission/receiver expiry remain host duties.
    pub async fn send_once(self) -> Result<ChangeResponse, RetentionError> {
        let response = self
            .catalogs
            .client
            .execute(self.request)
            .await
            .map_err(CatalogError::from)
            .map_err(RetentionError::Uncertain)?;
        if response.status() != reqwest::StatusCode::OK {
            // Even a refusal does not supply the permanent exact-intent
            // tombstone required to tell LO that replay is safe.
            return Err(RetentionError::Uncertain(CatalogError::Status(
                response.status(),
            )));
        }
        let bytes = super::response_bytes(response)
            .await
            .map_err(RetentionError::Uncertain)?;
        self.plan
            .verify_success(self.change, &bytes, self.plan_digest)
    }
}

/// Current reference observation, not the outcome of a particular POST. Absence
/// neither proves a request terminated nor permits replay of uncertain work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotState {
    Retained,
    Absent,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    version: u8,
    logical_run: Uuid,
    tenant: String,
    revision: String,
    from: i64,
    to: i64,
    history: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    session_history: Option<i64>,
    input: Input,
    catalog_url: String,
    tag_uuid: Uuid,
}
/// Immutable source choice, with no credentials, journal or retry state. The host
/// retains its exact encoded bytes/digest before dispatch and prevents other
/// writers from replacing or deleting its reference while dependent work lives.
pub struct SnapshotPlan {
    saved: Saved,
    tag: String,
}
impl SnapshotPlan {
    pub fn new(
        deployment: &Deployment,
        logical_run: Uuid,
        window: ScanWindow,
        catalogs: &Catalogs,
        input: SnapshotInput,
    ) -> Result<Self, RetentionError> {
        let target = catalogs.target(&input.0.database, &input.0.table)?;
        Self::new_for_route(deployment, logical_run, window, target.url.as_str(), input)
    }
    /// Select the original host-approved route without static bearer credentials.
    /// The LO host retains this plan and supplies current signed-request authority
    /// separately. This constructor authenticates neither the route nor a peer.
    pub fn new_for_route(
        deployment: &Deployment,
        logical_run: Uuid,
        window: ScanWindow,
        metadata_url: &str,
        input: SnapshotInput,
    ) -> Result<Self, RetentionError> {
        let url = catalog_url(metadata_url)?;
        Self::checked(
            Saved {
                version: if window.is_nanoseconds() {
                    3
                } else if window.session_history_origin().is_some() {
                    2
                } else {
                    1
                },
                logical_run,
                tenant: copy(deployment.tenant())?,
                revision: copy(deployment.revision())?,
                from: window.from_ticks(),
                to: window.to_ticks(),
                history: window.history_ticks(),
                session_history: window.session_history_origin(),
                input: input.0,
                catalog_url: copy(url.as_str())?,
                tag_uuid: Uuid::new_v4(),
            },
            deployment,
            logical_run,
        )
    }
    fn checked(
        saved: Saved,
        deployment: &Deployment,
        logical_run: Uuid,
    ) -> Result<Self, RetentionError> {
        if !matches!(
            (saved.version, saved.session_history.is_some()),
            (1, false) | (2, true) | (3, _)
        ) || saved.logical_run.is_nil()
            || saved.tag_uuid.is_nil()
        {
            return Err(RetentionError::Input);
        }
        if saved.logical_run != logical_run
            || saved.tenant != deployment.tenant()
            || saved.revision != deployment.revision()
        {
            return Err(RetentionError::Mismatch);
        }
        saved.input.validate()?;
        if catalog_url(&saved.catalog_url)?.as_str() != saved.catalog_url {
            return Err(RetentionError::Input);
        }
        let mut window = match saved.session_history {
            Some(origin) => {
                ScanWindow::with_session_history(saved.from, saved.to, saved.history, origin)?
            }
            None => ScanWindow::new(saved.from, saved.to, saved.history)?,
        };
        if saved.version == 3 {
            window = window.into_nanos();
        }
        deployment.validate_window(window)?;
        let tag = format!("rsigma_{}", saved.tag_uuid.simple());
        let plan = Self { saved, tag };
        plan.encode()?;
        Ok(plan)
    }
    pub fn encode(&self) -> Result<Vec<u8>, RetentionError> {
        encode(&self.saved)
    }
    /// The digest and scope come from the original trusted LO record. This does
    /// not fetch current metadata or select a replacement reference on recovery.
    pub fn restore(
        bytes: &[u8],
        expected_digest: [u8; 32],
        deployment: &Deployment,
        logical_run: Uuid,
    ) -> Result<Self, RetentionError> {
        if bytes.len() > MAX_PLAN_BYTES {
            return Err(RetentionError::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(bytes)) != expected_digest {
            return Err(RetentionError::Mismatch);
        }
        Self::checked(serde_json::from_slice(bytes)?, deployment, logical_run)
    }
    pub fn logical_run(&self) -> Uuid {
        self.saved.logical_run
    }
    pub fn tenant(&self) -> &str {
        &self.saved.tenant
    }
    /// The canonical plan used by encode(), for streaming a bounded digest.
    pub fn descriptor(&self) -> &impl Serialize {
        &self.saved
    }
    pub fn tag(&self) -> &str {
        &self.tag
    }
    pub fn table_uuid(&self) -> Uuid {
        self.saved.input.table_uuid
    }
    pub fn snapshot_id(&self) -> i64 {
        self.saved.input.snapshot_id
    }
    /// The exact retained external route, for the selected LO signing transport.
    pub fn catalog_uri(&self) -> &str {
        &self.saved.catalog_url
    }
    fn target<'a>(&self, catalogs: &'a Catalogs) -> Result<&'a CatalogTarget, RetentionError> {
        let target = catalogs.target(&self.saved.input.database, &self.saved.input.table)?;
        if target.url.as_str() != self.saved.catalog_url {
            return Err(RetentionError::Mismatch);
        }
        Ok(target)
    }
    /// Read the exact original route using current host-supplied credentials.
    /// LO must independently authorize this control request and retain/accept
    /// its result. Neither metadata nor a surviving reference proves object
    /// immutability or permission to release dependent evidence.
    pub async fn observe(&self, catalogs: &Catalogs) -> Result<SnapshotState, RetentionError> {
        let bytes = catalogs.observe(self.target(catalogs)?).await?;
        Ok(self.observed(&bytes)?)
    }
    fn observed(&self, bytes: &[u8]) -> Result<SnapshotState, CatalogError> {
        let metadata = super::read_metadata(bytes, self.table_uuid(), self.snapshot_id())?;
        let Some(reference) = metadata.refs.get(self.tag()) else {
            return Ok(SnapshotState::Absent);
        };
        super::check_reference(reference, self.snapshot_id())?;
        if !metadata
            .snapshots
            .iter()
            .any(|s| s.id == self.snapshot_id())
        {
            return Err(CatalogError::SnapshotUnavailable);
        }
        Ok(SnapshotState::Retained)
    }
    /// Check exact mutation bytes after the receiver has authenticated the
    /// request and resolved this original plan through LO. This is not an
    /// authorization check, deadline check or proof of release eligibility.
    /// Semantically equivalent re-encodings are deliberately refused: sign and
    /// transmit the original bytes returned by `change_body`.
    pub fn validate_change_request(
        &self,
        change: Change,
        method: &str,
        uri: &str,
        body: &[u8],
    ) -> Result<(), RetentionError> {
        if body.len() > MAX_PLAN_BYTES {
            return Err(RetentionError::Limit);
        }
        if method != "POST" || uri != self.catalog_uri() || body != self.change_body(change)? {
            return Err(RetentionError::RequestMismatch);
        }
        Ok(())
    }
    /// Validate a complete authenticated response supplied by the LO transport.
    /// Every non-200 or invalid response remains uncertain. This cannot establish
    /// transport authenticity or LO acceptance from arbitrary response bytes.
    pub fn verify_change_response(
        &self,
        change: Change,
        status: reqwest::StatusCode,
        bytes: &[u8],
    ) -> Result<ChangeResponse, RetentionError> {
        if status != reqwest::StatusCode::OK {
            return Err(RetentionError::Uncertain(CatalogError::Status(status)));
        }
        self.verify_success(change, bytes, Sha256::digest(self.encode()?).into())
    }
    fn verify_success(
        &self,
        change: Change,
        bytes: &[u8],
        plan_digest: [u8; 32],
    ) -> Result<ChangeResponse, RetentionError> {
        let state = self.observed(bytes).map_err(RetentionError::Uncertain)?;
        let expected = match change {
            Change::Acquire => SnapshotState::Retained,
            Change::Release => SnapshotState::Absent,
        };
        if state != expected {
            return Err(RetentionError::Uncertain(CatalogError::Metadata));
        }
        Ok(ChangeResponse {
            plan_digest,
            change,
            response_digest: Sha256::digest(bytes).into(),
        })
    }
    /// Prepare a conditional POST without I/O. This is NOT transport admission
    /// or a NetworkProvider response wait. The LO host must retain the exact
    /// original request identity, verify current authority and enforce receiver
    /// expiry/fencing at its actual transport boundary. Never replay an uncertain
    /// POST merely because this method can reconstruct its body.
    ///
    /// Release additionally requires the host's accepted dependent publications
    /// and retention horizon. The CAS checks prevent removing a different
    /// snapshot/table; they do not establish release eligibility.
    pub fn prepare_change<'a>(
        &'a self,
        catalogs: &'a Catalogs,
        change: Change,
    ) -> Result<PreparedChange<'a>, RetentionError> {
        let target = self.target(catalogs)?;
        let request = catalogs
            .client
            .post(target.url.clone())
            .header(reqwest::header::AUTHORIZATION, target.authorization.clone())
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .body(self.change_body(change)?)
            .build()
            .map_err(CatalogError::from)
            .map_err(RetentionError::from)?;
        // Compute all fallible plan metadata before any remote effect.
        Ok(PreparedChange {
            plan: self,
            catalogs,
            request,
            plan_digest: Sha256::digest(self.encode()?).into(),
            change,
        })
    }
    /// Bounded conditional body for the existing LO GNAP client. Transferring
    /// this Vec into `ClientFlow::resource` avoids a second adapter-owned copy.
    /// Preparation is effect-free and never grants permission to replay.
    pub fn change_body(&self, change: Change) -> Result<Vec<u8>, RetentionError> {
        let requirement = match change {
            Change::Acquire => None,
            Change::Release => Some(self.snapshot_id()),
        };
        let update = match change {
            Change::Acquire => {
                serde_json::json!({"action":"set-snapshot-ref","ref-name":self.tag,"type":"tag","snapshot-id":self.snapshot_id(),"max-ref-age-ms":i64::MAX})
            }
            Change::Release => {
                serde_json::json!({"action":"remove-snapshot-ref","ref-name":self.tag})
            }
        };
        encode(&serde_json::json!({
            "requirements":[{"type":"assert-table-uuid","uuid":self.table_uuid()},
                {"type":"assert-ref-snapshot-id","ref":self.tag,"snapshot-id":requirement}],
            "updates":[update]
        }))
    }
}
fn text(value: &str, max: usize) -> Result<(), RetentionError> {
    if value.len() > max {
        return Err(RetentionError::Limit);
    }
    if value.trim().is_empty() || value.chars().any(char::is_control) {
        return Err(RetentionError::Input);
    }
    Ok(())
}
fn copy(value: &str) -> Result<String, RetentionError> {
    let mut result = String::new();
    result.try_reserve_exact(value.len())?;
    result.push_str(value);
    Ok(result)
}
struct Bounded {
    bytes: Vec<u8>,
    refusal: Option<RetentionError>,
}
impl io::Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self
            .bytes
            .len()
            .checked_add(bytes.len())
            .is_none_or(|n| n > MAX_PLAN_BYTES)
        {
            self.refusal = Some(RetentionError::Limit);
            return Err(io::Error::other("snapshot encoding limit"));
        }
        if let Err(error) = self.bytes.try_reserve(bytes.len()) {
            self.refusal = Some(RetentionError::Allocation(error));
            return Err(io::Error::other("snapshot buffer reservation failed"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn encode(value: &impl Serialize) -> Result<Vec<u8>, RetentionError> {
    let mut output = Bounded {
        bytes: Vec::new(),
        refusal: None,
    };
    let encoded = serde_json::to_writer(&mut output, value);
    if let Some(error) = output.refusal {
        return Err(error);
    }
    encoded?;
    Ok(output.bytes)
}
