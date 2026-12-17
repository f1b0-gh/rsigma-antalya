//! Physical hot-copy operations; LO owns intent, dispatch, recovery and retention.
//! A plan is neither an acquisition proof nor permission to replay a command.
use super::ecspect::{Projection, ProjectionBinding, ProjectionError};
use super::{
    ScanWindow, SourceCheck, SourceError, SourceSpec, SourceVersion, identifier, validate_manifest,
};
use crate::deployment::{Deployment, DeploymentError};
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Endpoint, Format, PreparedCommand,
    Query, RecoveryReceipt, RemoteTermination, TerminalObservation,
};
use rsigma_convert::backends::clickhouse::{quote_ident, str_literal};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt::{self, Write};
use uuid::Uuid;

mod wire;
/// Bound host reads to this size plus one sentinel byte before restoration.
pub const MAX_PLAN_BYTES: usize = 32768;

#[derive(thiserror::Error)]
pub enum HotCopyError {
    #[error("hot-copy plan exceeds its byte or field limit")]
    Limit,
    #[error("invalid or unsupported hot-copy plan")]
    Plan,
    #[error("hot-copy scope or original receipt does not match")]
    Mismatch,
    #[error("hot-copy command has no matching success observation")]
    NotAcquired,
    #[error("the original ECSpect projection is required for this copy")]
    ProjectionRequired,
    #[error("hot-copy projection preparation failed")]
    Projection(#[from] ProjectionError),
    #[error("hot-copy source validation failed")]
    Source(#[from] SourceError),
    #[error("hot-copy deployment window is invalid")]
    Deployment(#[from] DeploymentError),
    #[error("hot-copy client operation failed")]
    Client(#[from] antalya_rs::Error),
    #[error("hot-copy plan encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("hot-copy endpoint is invalid")]
    Url(#[from] url::ParseError),
    #[error("hot-copy SQL conversion failed")]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error("hot-copy SQL encoding failed")]
    Encoding(#[from] fmt::Error),
    #[error("hot-copy buffer reservation failed")]
    Allocation(#[from] std::collections::TryReserveError),
}
impl fmt::Debug for HotCopyError {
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
    columns: Vec<(String, String)>,
    tenant_field: String,
    event_id: String,
    timestamp: String,
    destination: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projection: Option<ProjectionBinding>,
}
/// Host-selected live MergeTree input. Exclude replacement/schema changes during
/// the copy; observations do not lock DDL. Destination writers and TTL must be
/// excluded for the entire LO-governed retention period.
pub struct HotCopyInput(Input);
impl HotCopyInput {
    #[expect(
        clippy::too_many_arguments,
        reason = "one checked physical schema and field-mapping boundary"
    )]
    pub fn new(
        database: String,
        table: String,
        table_uuid: Uuid,
        columns: Vec<(String, String)>,
        tenant_field: String,
        event_id: String,
        timestamp: String,
        destination: String,
    ) -> Result<Self, HotCopyError> {
        let input = Input {
            database,
            table,
            table_uuid,
            columns,
            tenant_field,
            event_id,
            timestamp,
            destination,
            projection: None,
        };
        input.validate()?;
        Ok(Self(input))
    }

    /// Select a validated ECSpect input and its original descriptor/mapping
    /// evidence. `columns` are the observed raw physical schema, including
    /// structural columns. The host must establish agreement with the SDK's
    /// retained schema and publication validation before constructing this input.
    /// The plan retains the projection ID/reference, never arbitrary SQL.
    pub fn projected(
        database: String,
        table: String,
        table_uuid: Uuid,
        columns: Vec<(String, String)>,
        destination: String,
        projection: &Projection,
        reference: String,
    ) -> Result<Self, HotCopyError> {
        projection.validate_raw_schema(columns.iter().map(|(n, t)| (n.as_str(), t.as_str())))?;
        let input = Input {
            database,
            table,
            table_uuid,
            columns,
            destination,
            tenant_field: "tenant".into(),
            event_id: "event_id".into(),
            timestamp: "ts".into(),
            projection: Some(ProjectionBinding::new(projection, reference)),
        };
        input.validate()?;
        Ok(Self(input))
    }
}
impl Input {
    fn output_columns(&self) -> &[(String, String)] {
        self.projection
            .as_ref()
            .map_or(&self.columns, |p| &p.columns)
    }
    fn validate(&self) -> Result<(), SourceError> {
        use super::{LogicalType, Scalar};
        for name in [
            &self.database,
            &self.table,
            &self.destination,
            &self.tenant_field,
            &self.event_id,
            &self.timestamp,
        ] {
            identifier(name)?;
        }
        if self.table_uuid.is_nil() {
            return Err(SourceError::Identity);
        }
        if self.columns.is_empty() || self.columns.len() > 64 {
            return Err(SourceError::Limit);
        }
        if self.tenant_field == self.event_id
            || self.tenant_field == self.timestamp
            || self.event_id == self.timestamp
        {
            return Err(SourceError::Schema);
        }
        let mut seen = std::collections::BTreeSet::new();
        for (name, ty) in &self.columns {
            identifier(name)?;
            if self.projection.is_none() {
                LogicalType::parse(ty)?;
            }
            if !seen.insert(name) {
                return Err(SourceError::Schema);
            }
        }
        if let Some(projection) = &self.projection {
            projection
                .validate_raw_columns(self.columns.iter().map(|(n, t)| (n.as_str(), t.as_str())))?;
            projection.logical()?;
            if self.tenant_field != "tenant"
                || self.event_id != "event_id"
                || self.timestamp != "ts"
            {
                return Err(SourceError::Schema);
            }
        }
        for (name, scalar) in [
            (&self.tenant_field, Scalar::Text),
            (&self.event_id, Scalar::Text),
            (&self.timestamp, Scalar::Time),
        ] {
            let (_, ty) = self
                .output_columns()
                .iter()
                .find(|(field, _)| field == name)
                .ok_or(SourceError::Schema)?;
            if LogicalType::parse(ty)?
                != (LogicalType {
                    scalar,
                    array: false,
                })
                || (name == &self.timestamp && ty.contains("Nullable("))
            {
                return Err(SourceError::Schema);
            }
        }
        Ok(())
    }
    fn spec(
        &self,
        database: &str,
        table: &str,
        table_uuid: Uuid,
    ) -> Result<SourceSpec, SourceError> {
        SourceSpec::new(
            database.into(),
            table.into(),
            SourceVersion::SealedHot { table_uuid },
            self.output_columns().to_vec(),
        )
    }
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
    endpoint: String,
    input: Input,
    copy_uuid: Uuid,
}

/// Immutable physical choice for one LO-owned logical run. Retain its encoded
/// bytes and digest before preparation/dispatch. Recovery restores those exact
/// bytes: calling `new` again chooses another resource and is not recovery.
pub struct HotCopyPlan {
    saved: Saved,
    window: ScanWindow,
    table: String,
}
impl HotCopyPlan {
    pub fn new(
        deployment: &Deployment,
        logical_run: Uuid,
        window: ScanWindow,
        endpoint: &str,
        input: HotCopyInput,
    ) -> Result<Self, HotCopyError> {
        // HotCopyInput admits only microsecond clocks; its CTAS predicate and
        // persisted plan share that unit.
        if window.is_nanoseconds() {
            return Err(HotCopyError::Mismatch);
        }
        if endpoint.len() > 4096 {
            return Err(HotCopyError::Limit);
        }
        Endpoint::parse(endpoint)?;
        let saved = Saved {
            version: if input.0.projection.as_ref().is_some_and(|p| p.native) {
                4
            } else if window.session_history.is_some() {
                3
            } else if input.0.projection.is_some() {
                2
            } else {
                1
            },
            logical_run,
            tenant: deployment.tenant().into(),
            revision: deployment.revision().into(),
            from: window.from,
            to: window.to,
            history: window.history,
            session_history: window.session_history,
            endpoint: url::Url::parse(endpoint)?.into(),
            input: input.0,
            copy_uuid: Uuid::new_v4(),
        };
        Self::checked(saved, deployment, logical_run)
    }
    fn checked(
        saved: Saved,
        deployment: &Deployment,
        logical_run: Uuid,
    ) -> Result<Self, HotCopyError> {
        if saved.version
            != (if saved.input.projection.as_ref().is_some_and(|p| p.native) {
                4
            } else if saved.session_history.is_some() {
                3
            } else if saved.input.projection.is_some() {
                2
            } else {
                1
            })
            || saved.copy_uuid.is_nil()
            || saved.logical_run.is_nil()
        {
            return Err(HotCopyError::Plan);
        }
        if saved.logical_run != logical_run
            || saved.tenant != deployment.tenant()
            || saved.revision != deployment.revision()
        {
            return Err(HotCopyError::Mismatch);
        }
        if saved.endpoint.len() > 4096 {
            return Err(HotCopyError::Limit);
        }
        Endpoint::parse(&saved.endpoint)?;
        if url::Url::parse(&saved.endpoint)?.as_str() != saved.endpoint {
            return Err(HotCopyError::Plan);
        }
        saved.input.validate()?;
        let window = match saved.session_history {
            Some(origin) => {
                ScanWindow::with_session_history(saved.from, saved.to, saved.history, origin)?
            }
            None => ScanWindow::new(saved.from, saved.to, saved.history)?,
        };
        deployment.validate_window(window)?;
        let table = format!("rsigma_hot_{}", saved.copy_uuid.simple());
        let plan = Self {
            saved,
            window,
            table,
        };
        // Check escaped wire size, not only logical field lengths.
        plan.encode()?;
        Ok(plan)
    }
    pub fn encode(&self) -> Result<Vec<u8>, HotCopyError> {
        wire::encode(&self.saved)
    }
    /// `expected_digest` and scope must come from the original trusted LO intent,
    /// not the supplied payload. No current input table/catalog is selected here.
    pub fn restore(
        bytes: &[u8],
        expected_digest: [u8; 32],
        deployment: &Deployment,
        logical_run: Uuid,
    ) -> Result<Self, HotCopyError> {
        if bytes.len() > MAX_PLAN_BYTES {
            return Err(HotCopyError::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(bytes)) != expected_digest {
            return Err(HotCopyError::Mismatch);
        }
        Self::checked(serde_json::from_slice(bytes)?, deployment, logical_run)
    }
    pub fn logical_run(&self) -> Uuid {
        self.saved.logical_run
    }
    pub fn tenant(&self) -> &str {
        &self.saved.tenant
    }
    pub fn endpoint(&self) -> &str {
        &self.saved.endpoint
    }
    pub fn table_name(&self) -> &str {
        &self.table
    }
    pub fn projection_reference(&self) -> Option<&str> {
        self.saved
            .input
            .projection
            .as_ref()
            .map(|p| p.reference.as_str())
    }
    pub fn projection_id(&self) -> Option<&[u8; 32]> {
        self.saved.input.projection.as_ref().map(|p| &p.id)
    }
    /// The source dataset for a projected copy. Legacy flat inputs leave this
    /// selection to their existing host intake contract.
    pub fn dataset(&self) -> Option<&str> {
        self.saved
            .input
            .projection
            .as_ref()
            .map(|p| p.dataset.as_str())
    }
    pub fn destination_database(&self) -> &str {
        &self.saved.input.destination
    }
    pub fn table_uuid(&self) -> Uuid {
        self.saved.copy_uuid
    }
    pub fn query_id(&self) -> String {
        format!("rsigma-hot-{}", self.saved.copy_uuid.simple())
    }
    pub fn release_query_id(&self) -> String {
        format!("rsigma-hot-release-{}", self.saved.copy_uuid.simple())
    }
    pub fn release_sql(&self) -> Result<String, HotCopyError> {
        Ok(format!(
            "DROP TABLE {}.{} SYNC",
            quote_ident(self.destination_database())?,
            quote_ident(&self.table)?
        ))
    }

    /// Observe the original copy and prepare its removal without dispatching it.
    /// Call only after LO has durably closed all dependent obligations and the
    /// policy retention horizon. The grant is not proof of that durable decision.
    /// Exclude table replacement across this check and dispatch. Retain the DROP
    /// receipt before admission; reconcile uncertainty with that original receipt.
    /// Absence alone does not prove this release succeeded. Use the prepared
    /// command's ready transport and guarded admission, then independently admit
    /// terminal observations. Its convenience `run` driver is not an LO Wait.
    pub async fn prepare_release(
        &self,
        client: &AntalyaClient,
        grant: AuthorizationContext,
    ) -> Result<PreparedCommand, HotCopyError> {
        let spec = self.saved.input.spec(
            self.destination_database(),
            &self.table,
            self.saved.copy_uuid,
        )?;
        self.validate_spec(client, &grant, &spec).await?;
        Ok(client
            .prepare_authorized_command(AuthorizedRequest::new(
                Query::new(self.release_sql()?, self.release_query_id())?
                    .database(self.destination_database())?,
                Endpoint::parse(&self.saved.endpoint)?,
                Format::Json,
                grant,
            )?)
            .await?)
    }

    /// A reviewable statement, with fixed resource bounds. Existing tables are
    /// failures, never evidence that this acquisition succeeded.
    pub fn copy_sql(&self) -> Result<String, HotCopyError> {
        self.copy_statement(None)
    }
    /// Recompile the original descriptor/mapping from its retained evidence
    /// reference before calling. A current/latest selection cannot replace it.
    pub fn copy_sql_projected(&self, projection: &Projection) -> Result<String, HotCopyError> {
        self.copy_statement(Some(projection))
    }
    fn copy_statement(&self, selected: Option<&Projection>) -> Result<String, HotCopyError> {
        let input = &self.saved.input;
        match (&input.projection, selected) {
            (None, None) => {}
            (Some(binding), Some(selected)) if binding.matches(selected) => {
                selected.validate_raw_schema(
                    input.columns.iter().map(|(n, t)| (n.as_str(), t.as_str())),
                )?;
            }
            (Some(_), None) => return Err(HotCopyError::ProjectionRequired),
            _ => return Err(HotCopyError::Mismatch),
        }
        let mut sql = format!(
            "CREATE TABLE {}.{} UUID {} ENGINE=MergeTree ORDER BY tuple() AS SELECT ",
            quote_ident(&input.destination)?,
            quote_ident(&self.table)?,
            str_literal(&self.saved.copy_uuid.to_string())
        );
        if let Some(selected) = selected {
            write!(
                &mut sql,
                "* FROM ({})",
                selected.select(&input.database, &input.table)?
            )?;
        } else {
            for (index, (name, _)) in input.columns.iter().enumerate() {
                if index != 0 {
                    sql.push_str(", ");
                }
                sql.push_str(&quote_ident(name)?);
            }
            write!(
                &mut sql,
                " FROM {}.{}",
                quote_ident(&input.database)?,
                quote_ident(&input.table)?
            )?;
        }
        write!(
            &mut sql,
            " WHERE toString({})={} AND toUnixTimestamp64Micro(toDateTime64({},6,'UTC'))>={} AND toUnixTimestamp64Micro(toDateTime64({},6,'UTC'))<{} SETTINGS max_rows_to_read=1000000,max_bytes_to_read=268435456,read_overflow_mode='throw',max_memory_usage=536870912,max_execution_time=30,timeout_overflow_mode='throw',max_threads=2",
            quote_ident(&input.tenant_field)?,
            str_literal(&self.saved.tenant),
            quote_ident(&input.timestamp)?,
            self.window.scan_from,
            quote_ident(&input.timestamp)?,
            self.window.to
        )?;
        Ok(sql)
    }
    /// Performs authorized metadata/identity reads but does not dispatch CTAS.
    /// LO must retain the returned original receipt before command admission.
    /// Use `ready_transport().await` then synchronous `admit_before` under the
    /// current LO permit. Response consumption sends no controls; observations
    /// require separate authorization. This is not a complete LO provider.
    /// The convenience `run` driver sends controls and is not response-only.
    /// After uncertainty, observe the original receipt; never prepare a replay.
    pub async fn prepare(
        &self,
        client: &AntalyaClient,
        grant: AuthorizationContext,
    ) -> Result<PreparedCommand, HotCopyError> {
        self.prepare_sql(client, grant, self.copy_sql()?).await
    }
    /// Same original-receipt/current-admission obligations as `prepare`, with
    /// the frozen ECSpect selection checked before any metadata/network action.
    pub async fn prepare_projected(
        &self,
        client: &AntalyaClient,
        grant: AuthorizationContext,
        projection: &Projection,
    ) -> Result<PreparedCommand, HotCopyError> {
        self.prepare_sql(client, grant, self.copy_sql_projected(projection)?)
            .await
    }
    async fn prepare_sql(
        &self,
        client: &AntalyaClient,
        grant: AuthorizationContext,
        sql: String,
    ) -> Result<PreparedCommand, HotCopyError> {
        let endpoint = Endpoint::parse(&self.saved.endpoint)?;
        let input = &self.saved.input;
        // Preserve every original raw column (including nested reconstruction
        // data). Output columns are checked separately after successful copy.
        let columns: std::collections::BTreeMap<_, _> =
            input.columns.iter().map(|(n, t)| (n, t)).collect();
        validate_manifest(
            &serde_json::json!({"sources":[{
                "database":input.database,"table":input.table,"columns":columns,
                "version":SourceVersion::SealedHot { table_uuid:input.table_uuid }
            }]}),
            client,
            &endpoint,
            &grant.receipt_id,
            &grant.expected_principal,
            None,
            SourceCheck::LiveHot,
        )
        .await?;
        Ok(client
            .prepare_authorized_command(AuthorizedRequest::new(
                Query::new(sql, self.query_id())?.database(&input.destination)?,
                endpoint,
                Format::Json,
                grant,
            )?)
            .await?)
    }
    /// Validate trusted retained receipt shape against the original plan. This
    /// does not prove that the receipt was retained or that dispatch occurred.
    pub fn validate_receipt(&self, receipt: &RecoveryReceipt) -> Result<(), HotCopyError> {
        if receipt.endpoint() != self.saved.endpoint || receipt.query_id() != self.query_id() {
            return Err(HotCopyError::Mismatch);
        }
        Ok(())
    }
    /// Require a separately authorized success observation for the exact original
    /// receipt, then verify destination UUID/schema/plain MergeTree/no TTL.
    /// LO must retain acceptance; this check grants neither writer isolation nor
    /// retention. A different metadata-read principal is allowed at the same endpoint.
    pub async fn verify_copy(
        &self,
        client: &AntalyaClient,
        receipt: &RecoveryReceipt,
        observation: &TerminalObservation,
        grant: &AuthorizationContext,
    ) -> Result<SourceSpec, HotCopyError> {
        self.validate_receipt(receipt)?;
        let observed = observation.receipt();
        if receipt.endpoint() != observed.endpoint()
            || receipt.query_id() != observed.query_id()
            || receipt.marker() != observed.marker()
            || receipt.principal() != observed.principal()
            || observation.termination() != RemoteTermination::Succeeded
        {
            return Err(HotCopyError::NotAcquired);
        }
        let spec = self.saved.input.spec(
            self.destination_database(),
            &self.table,
            self.saved.copy_uuid,
        )?;
        self.validate_spec(client, grant, &spec).await?;
        Ok(spec)
    }
    async fn validate_spec(
        &self,
        client: &AntalyaClient,
        grant: &AuthorizationContext,
        spec: &SourceSpec,
    ) -> Result<(), HotCopyError> {
        validate_manifest(
            &serde_json::json!({"sources":[spec]}),
            client,
            &Endpoint::parse(&self.saved.endpoint)?,
            &grant.receipt_id,
            &grant.expected_principal,
            None,
            SourceCheck::Frozen,
        )
        .await?;
        Ok(())
    }
}
