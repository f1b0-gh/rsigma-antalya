//! Bounded deduplication before predicates/correlation. A SealedHot reference
//! requires a host-owned immutable copy retained for the run; a live mutable
//! MergeTree table is not a replay snapshot. LO owns acquisition intent, writer
//! isolation and publication-linked retention; this module validates references.
use crate::{
    PreparationLimits, PreparedSelect,
    alerts::{HitAnchor, HitProfile},
};
use antalya_rs::Parameter;
use rsigma_convert::backends::clickhouse::{
    ClickHouseBackend, CorrelationClock, TaggedJsonStorage, TimestampFallback,
    quote_literal_ident as quote_ident, str_literal,
};
use rsigma_parser::{SigmaCollection, WindowMode};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Write},
    sync::Arc,
};

pub mod ecspect;
pub mod hot;
pub mod identity;
mod mapping;
mod metadata;
#[cfg(test)]
mod planning_tests;
mod registry;
mod restore;
mod selection;
#[cfg(feature = "iceberg-wildcard")]
mod wildcard;

#[derive(thiserror::Error)]
pub enum SourceError {
    #[error("registry site requires an exact physical Normalizr ingestion-site mapping")]
    RegistrySite,
    #[error("restored source clock differs from the effective rule clock")]
    ClockMismatch,
    #[error("the original ECSpect projection must be bound before preparing a scan")]
    ProjectionRequired,
    #[error("ECSpect projection does not match the retained source selection")]
    ProjectionMismatch,
    #[error("ECSpect source projection failed")]
    Projection(#[source] Box<ecspect::ProjectionError>),
    #[error("invalid or unsupported saved source manifest")]
    Manifest,
    #[error("source metadata or physical identity changed")]
    ChangedSource,
    #[error("source metadata query failed")]
    Client(#[from] antalya_rs::Error),
    #[error("Iceberg catalog verification failed")]
    Catalog(#[from] crate::catalog::CatalogError),
    #[error("invalid source scan bounds")]
    Bounds,
    #[error("source scan does not include required correlation history")]
    InsufficientHistory,
    #[error("tumbling source interval must contain complete epoch-aligned buckets")]
    PartialBucket,
    #[error("source schemas do not describe the same logical fields")]
    Schema,
    #[error("unsupported source column type")]
    ColumnType,
    #[error("source plan exceeds resource limits")]
    Limit,
    #[error("invalid source identity or scope")]
    Identity,
    #[error("source overrides are not allowed in scheduled rules")]
    SourceOverride,
    #[error("one independently pinned Iceberg source is supported per SELECT")]
    MultipleIcebergSources,
    #[error("source SQL conversion failed")]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error("source output profile cannot produce bounded alerts")]
    Profile(#[from] crate::alerts::AlertError),
    #[error("source preparation failed")]
    Prepare(#[from] crate::Error),
    #[error("source manifest serialization failed")]
    Json(#[from] serde_json::Error),
    #[error("source identity encoding failed")]
    Encoding(#[from] fmt::Error),
}
impl fmt::Debug for SourceError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
#[derive(Clone, Copy, Serialize, serde::Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TimeUnit {
    #[default]
    Microseconds,
    Nanoseconds,
}
impl TimeUnit {
    pub(crate) fn is_micros(&self) -> bool {
        *self == Self::Microseconds
    }
    pub(crate) fn micros(self, ticks: i64) -> i64 {
        if self.is_micros() {
            ticks
        } else {
            ticks.div_euclid(1000)
        }
    }
    fn per_second(self) -> u64 {
        if self.is_micros() {
            1_000_000
        } else {
            1_000_000_000
        }
    }
}
#[derive(Clone, Copy, Serialize, PartialEq, Eq)]
pub struct ScanWindow {
    #[serde(skip_serializing_if = "TimeUnit::is_micros")]
    unit: TimeUnit,
    from: i64,
    to: i64,
    scan_from: i64,
    as_of: i64,
    history: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_history: Option<i64>,
}
impl ScanWindow {
    pub fn new(from: i64, to: i64, history: i64) -> Result<Self, SourceError> {
        if from >= to || history < 0 {
            return Err(SourceError::Bounds);
        }
        Ok(Self {
            unit: TimeUnit::Microseconds,
            from,
            to,
            history,
            session_history: None,
            scan_from: from.checked_sub(history).ok_or(SourceError::Bounds)?,
            as_of: to.checked_sub(1).ok_or(SourceError::Bounds)?,
        })
    }
    /// All five interval and history values use Unix nanosecond ticks.
    pub fn new_nanos(from: i64, to: i64, history: i64) -> Result<Self, SourceError> {
        Ok(Self {
            unit: TimeUnit::Nanoseconds,
            ..Self::new(from, to, history)?
        })
    }
    pub(crate) fn into_nanos(self) -> Self {
        Self {
            unit: TimeUnit::Nanoseconds,
            ..self
        }
    }
    pub fn is_nanoseconds(&self) -> bool {
        self.unit == TimeUnit::Nanoseconds
    }
    pub fn from_ticks(&self) -> i64 {
        self.from
    }
    pub fn to_ticks(&self) -> i64 {
        self.to
    }
    pub fn scan_from_ticks(&self) -> i64 {
        self.scan_from
    }
    pub fn as_of_ticks(&self) -> i64 {
        self.as_of
    }
    pub fn with_session_history(
        from: i64,
        to: i64,
        history: i64,
        origin: i64,
    ) -> Result<Self, SourceError> {
        let mut window = Self::new(from, to, history)?;
        if origin > window.scan_from {
            return Err(SourceError::InsufficientHistory);
        }
        window.scan_from = origin;
        window.session_history = Some(origin);
        Ok(window)
    }
    pub fn with_session_history_nanos(
        from: i64,
        to: i64,
        history: i64,
        origin: i64,
    ) -> Result<Self, SourceError> {
        Ok(Self::with_session_history(from, to, history, origin)?.into_nanos())
    }
    pub(crate) fn history_ticks(&self) -> i64 {
        self.history
    }
    pub(crate) fn session_history_origin(&self) -> Option<i64> {
        self.session_history
    }
    pub fn scan_from_micros(&self) -> i64 {
        self.unit.micros(self.scan_from)
    }
    pub(crate) fn as_of_nanos(&self) -> Option<i64> {
        self.is_nanoseconds().then_some(self.as_of)
    }
    pub fn as_of_micros(&self) -> i64 {
        self.unit.micros(self.as_of)
    }
    pub fn from_micros(&self) -> i64 {
        self.unit.micros(self.from)
    }
    /// Exclusive upper endpoint of the enclosing microsecond interval.
    pub fn to_micros(&self) -> i64 {
        self.unit.micros(self.to)
            + i64::from(self.is_nanoseconds() && self.to.rem_euclid(1000) != 0)
    }
}
#[derive(Clone, Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SourceVersion {
    SealedHot {
        table_uuid: uuid::Uuid,
    },
    Iceberg {
        table_uuid: uuid::Uuid,
        snapshot_id: i64,
    },
}
impl SourceVersion {
    fn validate(&self) -> Result<(), SourceError> {
        match self {
            Self::SealedHot { table_uuid } if table_uuid.is_nil() => Err(SourceError::Identity),
            Self::Iceberg {
                table_uuid,
                snapshot_id,
            } if table_uuid.is_nil() || *snapshot_id <= 0 => Err(SourceError::Identity),
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum Scalar {
    Text,
    Bool,
    Int,
    UInt,
    Float,
    Time,
    TimeNanos,
    Json,
}
#[derive(Clone, Copy, PartialEq, Eq)]
struct LogicalType {
    scalar: Scalar,
    array: bool,
}
impl LogicalType {
    // Only a later tagged-contract preparation may normalize these carriers.
    fn carrier_compatible(self, other: Self) -> bool {
        self == other
            || (!self.array
                && !other.array
                && matches!(
                    (self.scalar, other.scalar),
                    (Scalar::Json, Scalar::Text) | (Scalar::Text, Scalar::Json)
                ))
    }
    fn parse(input: &str) -> Result<Self, SourceError> {
        if input == "JSON" {
            return Ok(Self {
                scalar: Scalar::Json,
                array: false,
            });
        }
        if input.len() > 256 {
            return Err(SourceError::Limit);
        }
        let mut value = input;
        let mut array = false;
        for _ in 0..5 {
            if let Some(inner) = value
                .strip_prefix("Nullable(")
                .and_then(|v| v.strip_suffix(')'))
            {
                value = inner;
            } else if let Some(inner) = value
                .strip_prefix("LowCardinality(")
                .and_then(|v| v.strip_suffix(')'))
            {
                value = inner;
            } else if let Some(inner) = value
                .strip_prefix("Array(")
                .and_then(|v| v.strip_suffix(')'))
            {
                if array {
                    return Err(SourceError::ColumnType);
                }
                array = true;
                value = inner;
            } else {
                break;
            }
        }
        let scalar = match value {
            "String" | "UUID" | "IPv4" | "IPv6" => Scalar::Text,
            "Bool" => Scalar::Bool,
            "Int8" | "Int16" | "Int32" | "Int64" => Scalar::Int,
            "UInt8" | "UInt16" | "UInt32" | "UInt64" => Scalar::UInt,
            "Float32" | "Float64" => Scalar::Float,
            "DateTime" => Scalar::Time,
            v if v.starts_with("DateTime(") && v.ends_with(')') => Scalar::Time,
            v if v.starts_with("DateTime64(") && v.ends_with(')') => {
                let body = v
                    .strip_prefix("DateTime64(")
                    .and_then(|v| v.strip_suffix(')'))
                    .ok_or(SourceError::ColumnType)?;
                let precision = body
                    .split(',')
                    .next()
                    .ok_or(SourceError::ColumnType)?
                    .trim();
                match precision {
                    "0" | "1" | "2" | "3" | "4" | "5" | "6" => Scalar::Time,
                    "9" => Scalar::TimeNanos,
                    _ => return Err(SourceError::ColumnType),
                }
            }
            _ => return Err(SourceError::ColumnType),
        };
        if array && matches!(scalar, Scalar::Time | Scalar::TimeNanos) {
            return Err(SourceError::ColumnType);
        }
        Ok(Self { scalar, array })
    }
    fn sql(self, required: bool) -> String {
        let scalar = match self.scalar {
            Scalar::Text => "String",
            Scalar::Bool => "Bool",
            Scalar::Int => "Int64",
            Scalar::UInt => "UInt64",
            Scalar::Float => "Float64",
            Scalar::Time => "DateTime64(6, 'UTC')",
            Scalar::TimeNanos => "DateTime64(9, 'UTC')",
            Scalar::Json => "JSON",
        };
        if self.array {
            format!("Array(Nullable({scalar}))")
        } else if required || self.scalar == Scalar::Json {
            scalar.into()
        } else {
            format!("Nullable({scalar})")
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ContractPayload<'a> {
    Text(&'a str),
    Tagged(&'a str),
}
impl<'a> ContractPayload<'a> {
    fn column(self) -> &'a str {
        match self {
            Self::Text(column) | Self::Tagged(column) => column,
        }
    }
    fn accepts(self, physical: &str) -> bool {
        match self {
            Self::Text(_) => physical == "String",
            Self::Tagged(_) => matches!(physical, "String" | "JSON"),
        }
    }
}
#[derive(Serialize)]
pub struct SourceSpec {
    database: String,
    table: String,
    version: SourceVersion,
    columns: BTreeMap<String, String>,
    #[serde(skip)]
    logical: BTreeMap<String, LogicalType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    column_mapping: Option<BTreeMap<String, String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    projection: Option<ecspect::ProjectionBinding>,
    #[serde(skip)]
    compiled: Option<Arc<ecspect::Projection>>,
}
pub(crate) fn identifier(value: &str) -> Result<(), SourceError> {
    if value.is_empty()
        || value.len() > 128
        || value.chars().any(char::is_control)
        || value.starts_with("__rsigma_")
    {
        return Err(SourceError::Identity);
    }
    Ok(())
}
pub(crate) fn swarm_name(value: &str) -> Result<(), SourceError> {
    if value.trim().is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
        return Err(SourceError::Identity);
    }
    Ok(())
}
impl SourceSpec {
    /// `columns` must come from metadata read under the host-approved identity.
    /// A sealed source's writer/retention contract remains the host's obligation.
    pub fn new(
        database: String,
        table: String,
        version: SourceVersion,
        columns: Vec<(String, String)>,
    ) -> Result<Self, SourceError> {
        identifier(&database)?;
        identifier(&table)?;
        version.validate()?;
        if columns.is_empty() || columns.len() > 64 {
            return Err(SourceError::Limit);
        }
        let mut native = BTreeMap::new();
        let mut logical = BTreeMap::new();
        for (name, ty) in columns {
            identifier(&name)?;
            let kind = LogicalType::parse(&ty)?;
            if logical.insert(name.clone(), kind).is_some() {
                return Err(SourceError::Schema);
            }
            native.insert(name, ty);
        }
        Ok(Self {
            database,
            table,
            version,
            columns: native,
            logical,
            column_mapping: None,
            projection: None,
            compiled: None,
        })
    }

    /// Bind an explicitly compiled ECSpect selection to the original physical
    /// schema and immutable table/snapshot identity. The host must validate SDK
    /// publication provenance and retain the descriptor/mapping at `reference`.
    pub fn projected(
        database: String,
        table: String,
        version: SourceVersion,
        columns: Vec<(String, String)>,
        projection: Arc<ecspect::Projection>,
        reference: String,
    ) -> Result<Self, SourceError> {
        projection.validate_raw_schema(columns.iter().map(|(n, t)| (n.as_str(), t.as_str())))?;
        let binding = ecspect::ProjectionBinding::new(&projection, reference);
        let mut source = Self::detached(database, table, version, columns, binding)?;
        source.compiled = Some(projection);
        Ok(source)
    }
    fn detached(
        database: String,
        table: String,
        version: SourceVersion,
        columns: Vec<(String, String)>,
        projection: ecspect::ProjectionBinding,
    ) -> Result<Self, SourceError> {
        projection.validate_raw_columns(columns.iter().map(|(n, t)| (n.as_str(), t.as_str())))?;
        identifier(&database)?;
        identifier(&table)?;
        version.validate()?;
        let logical = projection
            .logical()?
            .into_iter()
            .map(|(name, ty)| (name.to_owned(), ty))
            .collect();
        Ok(Self {
            database,
            table,
            version,
            logical,
            column_mapping: None,
            columns: columns.into_iter().collect(),
            projection: Some(projection),
            compiled: None,
        })
    }
}
#[derive(Serialize)]
pub struct SourceManifest {
    dataset: String,
    tenant: String,
    tenant_field: String,
    event_id: String,
    timestamp: String,
    sources: Vec<SourceSpec>,
    #[serde(skip_serializing_if = "Option::is_none")]
    swarm: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) lease: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    row_selection: Option<selection::RowSelection>,
    #[serde(skip)]
    identity_proof: Option<Arc<identity::SnapshotIdentityProof>>,
    #[serde(skip)]
    #[cfg(feature = "iceberg-wildcard")]
    wildcard_index: Option<Arc<crate::wildcard::AuthenticatedFileIndex>>,
    #[serde(skip)]
    restored_clock: Option<CorrelationClock>,
    #[serde(skip)]
    clock_fallback: TimestampFallback,
}
impl SourceManifest {
    /// Choose missing-clock behavior for rule metadata extraction. Recorded
    /// processing clocks must be nonnullable and use a supported DateTime precision
    /// in every retained source. A restored clock policy cannot be relabelled.
    pub fn with_timestamp_fallback(
        mut self,
        fallback: TimestampFallback,
    ) -> Result<Self, SourceError> {
        if self
            .restored_clock
            .as_ref()
            .is_some_and(|clock| clock.fallback() != &fallback)
        {
            return Err(SourceError::ClockMismatch);
        }
        if let TimestampFallback::Recorded(field) = &fallback {
            identifier(field)?;
            let mut backend = ClickHouseBackend::new();
            backend.timestamp_field = field.clone();
            for source in &self.sources {
                let columns = source.query_columns()?;
                backend.as_of_unix_nanos = source
                    .logical
                    .get(&self.timestamp)
                    .filter(|ty| ty.scalar == Scalar::TimeNanos)
                    .map(|_| 0);
                backend.validate_clock_candidate(
                    columns.iter().map(|(n, t)| (n.as_str(), t.as_str())),
                )?;
            }
        }
        self.clock_fallback = fallback;
        Ok(self)
    }
    pub(crate) fn dataset(&self) -> &str {
        &self.dataset
    }
    fn binding_with_clock(
        &self,
        window: ScanWindow,
        clock: Option<&CorrelationClock>,
    ) -> Result<SourceBinding, SourceError> {
        if self.row_selection.is_some() {
            self.selection_features()?;
            if window.session_history.is_some() {
                return Err(SourceError::Manifest);
            }
        }
        let source = self;
        #[derive(Serialize)]
        struct Manifest<'a> {
            version: u8,
            source: &'a SourceManifest,
            window: ScanWindow,
            #[serde(skip_serializing_if = "Option::is_none")]
            clock: Option<&'a CorrelationClock>,
        }
        let manifest = serde_json::to_value(Manifest {
            version: if source.row_selection.is_some() {
                9
            } else if clock.is_some() {
                8
            } else if source
                .sources
                .iter()
                .any(|s| s.projection.as_ref().is_some_and(|p| p.native))
            {
                7
            } else if source.sources.iter().any(|s| s.column_mapping.is_some()) {
                6
            } else if window.session_history.is_some() {
                5
            } else if source.sources.iter().any(|s| s.projection.is_some()) {
                4
            } else if source.lease.is_some() {
                3
            } else if source.swarm.is_some() {
                2
            } else {
                1
            },
            source,
            window,
            clock,
        })?;
        let encoded = serde_json::to_vec(&manifest)?;
        if encoded.len() > 32768 {
            return Err(SourceError::Limit);
        }
        let mut id = String::with_capacity(64);
        for byte in Sha256::digest(&encoded) {
            write!(&mut id, "{byte:02x}")?;
        }
        Ok(SourceBinding {
            identity_proof: None,
            manifest,
            id,
            tenant: source.tenant.clone(),
            window,
        })
    }
    pub fn new(
        dataset: String,
        tenant: String,
        tenant_field: String,
        event_id: String,
        timestamp: String,
        mut sources: Vec<SourceSpec>,
    ) -> Result<Self, SourceError> {
        identifier(&dataset)?;
        identifier(&tenant_field)?;
        identifier(&event_id)?;
        identifier(&timestamp)?;
        if tenant.is_empty() || tenant.len() > 1024 || tenant.chars().any(char::is_control) {
            return Err(SourceError::Identity);
        }
        if sources.is_empty() || sources.len() > 2 {
            return Err(SourceError::Limit);
        }
        if sources
            .iter()
            .filter(|s| matches!(s.version, SourceVersion::Iceberg { .. }))
            .count()
            > 1
        {
            return Err(SourceError::MultipleIcebergSources);
        }
        if tenant_field == event_id || tenant_field == timestamp || event_id == timestamp {
            return Err(SourceError::Schema);
        }
        let first = sources.first().ok_or(SourceError::Schema)?;
        for source in &sources {
            if let Some(binding) = &source.projection
                && (binding.dataset != dataset
                    || source.input_name(&tenant_field) != Some("tenant")
                    || source.input_name(&event_id) != Some("event_id")
                    || source.input_name(&timestamp) != Some("ts"))
            {
                return Err(SourceError::Schema);
            }
            if source.projection.is_none()
                && source
                    .query_type(&timestamp)
                    .is_some_and(|ty| ty.contains("Nullable("))
            {
                return Err(SourceError::Schema);
            }
            if source.logical.len() != first.logical.len()
                || source.logical.iter().any(|(name, ty)| {
                    first.logical.get(name).is_none_or(|other| {
                        if name == &event_id || name == &tenant_field || name == &timestamp {
                            ty != other
                        } else {
                            !ty.carrier_compatible(*other)
                        }
                    })
                })
            {
                return Err(SourceError::Schema);
            }
        }
        let clock = first
            .logical
            .get(&timestamp)
            .ok_or(SourceError::Schema)?
            .scalar;
        if !matches!(clock, Scalar::Time | Scalar::TimeNanos) {
            return Err(SourceError::Schema);
        }
        for (name, scalar) in [
            (&event_id, Scalar::Text),
            (&tenant_field, Scalar::Text),
            (&timestamp, clock),
        ] {
            if first.logical.get(name)
                != Some(&LogicalType {
                    scalar,
                    array: false,
                })
            {
                return Err(SourceError::Schema);
            }
        }
        sources.sort_by(|a, b| (&a.database, &a.table).cmp(&(&b.database, &b.table)));
        if sources.windows(2).any(|p| {
            p.first()
                .zip(p.get(1))
                .is_some_and(|(a, b)| a.database == b.database && a.table == b.table)
        }) {
            return Err(SourceError::Identity);
        }
        Ok(Self {
            dataset,
            tenant,
            tenant_field,
            event_id,
            timestamp,
            sources,
            row_selection: None,
            swarm: None,
            lease: None,
            identity_proof: None,
            #[cfg(feature = "iceberg-wildcard")]
            wildcard_index: None,
            restored_clock: None,
            clock_fallback: TimestampFallback::default(),
        })
    }
    /// Opt in to the direct source plan before submitting drafts for approval.
    /// A proof for a different source, read pin or reader leaves planning
    /// canonical. Authorization and transport failures during the fresh checks
    /// are returned to the host. Restoring a manifest requires a fresh opt-in.
    pub async fn with_checked_identity(
        mut self,
        proof: Arc<identity::SnapshotIdentityProof>,
        client: &antalya_rs::AntalyaClient,
        endpoint: &antalya_rs::Endpoint,
        authorization: &antalya_rs::AuthorizationContext,
        catalogs: &crate::catalog::Catalogs,
    ) -> Result<Self, SourceError> {
        self.identity_proof = None;
        if proof.matches_source(&self, endpoint, &authorization.expected_principal, catalogs) {
            match self
                .validate_identity_source(
                    client,
                    endpoint,
                    authorization,
                    catalogs,
                    SourceCheck::Proven(&proof),
                )
                .await
            {
                Ok(()) => self.identity_proof = Some(proof),
                Err(
                    SourceError::ChangedSource
                    | SourceError::Catalog(
                        crate::catalog::CatalogError::ReadPin
                        | crate::catalog::CatalogError::TableChanged
                        | crate::catalog::CatalogError::SnapshotUnavailable,
                    ),
                ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(self)
    }

    async fn validate_identity_source(
        &self,
        client: &antalya_rs::AntalyaClient,
        endpoint: &antalya_rs::Endpoint,
        grant: &antalya_rs::AuthorizationContext,
        catalogs: &crate::catalog::Catalogs,
        check: SourceCheck<'_>,
    ) -> Result<(), SourceError> {
        let manifest = serde_json::to_value(self)?;
        validate_manifest(
            &manifest,
            client,
            endpoint,
            &grant.receipt_id,
            &grant.expected_principal,
            Some(catalogs),
            check,
        )
        .await
    }

    /// Freeze an explicit object-storage swarm route with this source manifest.
    /// Cluster membership, worker grants and identical engine builds remain
    /// host deployment obligations. Hot MergeTree scans stay on the initiator.
    pub fn with_swarm(mut self, cluster: String) -> Result<Self, SourceError> {
        swarm_name(&cluster)?;
        self.swarm = Some(cluster);
        Ok(self)
    }
    /// Original evidence references to resolve through the host's retained store.
    /// No current/latest descriptor selection is performed during restoration.
    pub fn projection_references(&self) -> impl Iterator<Item = (&str, &[u8; 32])> {
        self.sources
            .iter()
            .filter_map(|s| s.projection.as_ref())
            .map(|p| (p.reference.as_str(), &p.id))
    }
    /// Attach a recompiled original mapping. Every matching source is checked
    /// before mutation; an unknown reference or changed mapping is refused.
    pub fn bind_projection(
        &mut self,
        reference: &str,
        projection: Arc<ecspect::Projection>,
    ) -> Result<(), SourceError> {
        let mut found = false;
        for binding in self
            .sources
            .iter()
            .filter_map(|s| s.projection.as_ref())
            .filter(|p| p.reference == reference)
        {
            if !binding.matches(&projection) {
                return Err(SourceError::ProjectionMismatch);
            }
            found = true;
        }
        if !found {
            return Err(SourceError::ProjectionMismatch);
        }
        for source in &self.sources {
            if source
                .projection
                .as_ref()
                .is_some_and(|p| p.reference == reference)
            {
                projection.validate_raw_schema(
                    source.columns.iter().map(|(n, t)| (n.as_str(), t.as_str())),
                )?;
            }
        }
        for source in &mut self.sources {
            if source
                .projection
                .as_ref()
                .is_some_and(|p| p.reference == reference)
            {
                source.compiled = Some(Arc::clone(&projection));
            }
        }
        Ok(())
    }
    pub(crate) fn validate_original_column(&self, column: &str) -> Result<(), SourceError> {
        identifier(column)?;
        if self
            .sources
            .iter()
            .any(|s| s.query_type(column) != Some("String"))
        {
            return Err(SourceError::ColumnType);
        }
        Ok(())
    }
    pub(crate) fn contract_backend(
        &self,
        payload: Option<ContractPayload<'_>>,
        contract: Option<&rsigma_data::Contract>,
    ) -> Result<(ClickHouseBackend, BTreeMap<String, String>), SourceError> {
        let first = self.sources.first().ok_or(SourceError::Schema)?;
        self.validate_carriers(payload.and_then(|payload| match payload {
            ContractPayload::Tagged(column) => Some(column),
            _ => None,
        }))?;
        for source in &self.sources {
            if source.projection.is_some() {
                let selected = source
                    .compiled
                    .as_ref()
                    .ok_or(SourceError::ProjectionRequired)?;
                if selected.contract_id().is_none()
                    || contract.is_some_and(|c| selected.contract_id() != Some(c.id().as_str()))
                {
                    return Err(SourceError::ProjectionMismatch);
                }
                if let Some(payload) = payload {
                    if source.input_name(payload.column()) != Some(payload.column()) {
                        return Err(SourceError::ProjectionMismatch);
                    }
                } else {
                    for field in contract.into_iter().flat_map(|c| c.fields().values()) {
                        for name in std::iter::once(&field.column).chain(field.state_column.iter())
                        {
                            if source.input_name(name) != Some(name.as_str()) {
                                return Err(SourceError::ProjectionMismatch);
                            }
                        }
                    }
                }
            }
        }
        if let Some(payload) = payload {
            let column = payload.column();
            if matches!(payload, ContractPayload::Tagged(_))
                && [
                    self.event_id.as_str(),
                    self.timestamp.as_str(),
                    self.tenant_field.as_str(),
                ]
                .contains(&column)
            {
                return Err(SourceError::Schema);
            }
            for source in &self.sources {
                if source
                    .query_type(column)
                    .is_none_or(|ty| !payload.accepts(ty))
                {
                    return Err(SourceError::ColumnType);
                }
            }
        }
        let columns = if payload.is_none() {
            let columns = first.query_columns()?;
            for source in &self.sources {
                if source.query_columns()? != columns {
                    return Err(SourceError::Schema);
                }
            }
            columns
        } else {
            first
                .logical
                .iter()
                .map(|(name, ty)| {
                    if payload.is_some_and(|p| p.column() == name) {
                        // Tagged sources are decoded before union and identity checks.
                        return (name.clone(), "String".into());
                    }
                    let required = name == &self.event_id
                        || name == &self.timestamp
                        || name == &self.tenant_field
                        || matches!(&self.clock_fallback, TimestampFallback::Recorded(field) if field == name);
                    (name.clone(), ty.sql(required))
                })
                .collect()
        };
        let mut backend = ClickHouseBackend::new();
        backend.timestamp_field = self.timestamp.clone();
        backend.timestamp_fallback = self.clock_fallback.clone();
        backend.event_id_field = Some(self.event_id.clone());
        Ok((backend, columns))
    }
    fn validate_carriers(&self, tagged_payload: Option<&str>) -> Result<(), SourceError> {
        let first = &self.sources.first().ok_or(SourceError::Schema)?.logical;
        for source in &self.sources {
            for (name, ty) in &source.logical {
                if first.get(name) != Some(ty) && tagged_payload != Some(name.as_str()) {
                    return Err(SourceError::Schema);
                }
            }
        }
        Ok(())
    }
    fn shared_projected_relation(&self, enabled: bool) -> Result<Option<String>, SourceError> {
        let [first, second] = self.sources.as_slice() else {
            return Ok(None);
        };
        let (Some(left), Some(right)) = (&first.compiled, &second.compiled) else {
            return Ok(None);
        };
        if !enabled
            || left.id() != right.id()
            || !ecspect::compatible_raw_types(&first.columns, &second.columns)
            || first.column_mapping != second.column_mapping
        {
            return Ok(None);
        }
        // Decode the same physical recipe once. Check each branch before UNION
        // can widen its types and conceal drift in one frozen source.
        let inputs = self.sources.iter().map(|source| {
            let columns = source.columns.iter().map(|(name, ty)| {
                let column = quote_ident(name)?;
                Ok(format!("arrayElement([{column}],1+throwIf(toTypeName({column}) != {}, 'RSigma: projected source physical column type mismatch')) AS {column}", str_literal(ty)))
            }).collect::<Result<Vec<_>, SourceError>>()?;
            Ok(format!("SELECT {} FROM {}.{}", columns.join(","), quote_ident(&source.database)?, quote_ident(&source.table)?))
        }).collect::<Result<Vec<_>, SourceError>>()?;
        let sql = left
            .select_relation(&format!("({})", inputs.join(" UNION ALL ")))
            .map_err(|e| SourceError::Projection(Box::new(e)))?;
        Ok(Some(format!("({sql})")))
    }
    fn prefix(
        &self,
        backend: &ClickHouseBackend,
        identity_proof: Option<&identity::SnapshotIdentityProof>,
        file_guard: Option<&str>,
    ) -> Result<String, SourceError> {
        let nanos = backend.as_of_unix_nanos.is_some();
        let from_ticks = if nanos {
            "fromUnixTimestamp64Nano"
        } else {
            "fromUnixTimestamp64Micro"
        };
        let to_ticks = if nanos {
            "toUnixTimestamp64Nano"
        } else {
            "toUnixTimestamp64Micro"
        };
        let digits = if nanos { 9 } else { 6 };
        let per_second = if nanos { 1_000_000_000 } else { 1_000_000 };
        let payload = backend.json_string_field.as_deref();
        let clock_fields = backend
            .timestamp_clock
            .as_ref()
            .map(|clock| backend.timestamp_source_fields(clock))
            .transpose()?
            .unwrap_or_default();
        let schema = &self.sources.first().ok_or(SourceError::Schema)?.logical;
        let mut branches = Vec::with_capacity(self.sources.len());
        let mut names = schema
            .keys()
            .map(|n| quote_ident(n))
            .collect::<Result<Vec<_>, _>>()?;
        let shared = self.shared_projected_relation(backend.tagged_json.is_some())?;
        let count = if shared.is_some() {
            1
        } else {
            self.sources.len()
        };
        for source in self.sources.iter().take(count) {
            let relation = if let Some(relation) = &shared {
                relation.clone()
            } else {
                match &source.projection {
                    Some(_) => {
                        let projection = source
                            .compiled
                            .as_ref()
                            .ok_or(SourceError::ProjectionRequired)?;
                        format!(
                            "({})",
                            projection
                                .select(&source.database, &source.table)
                                .map_err(|e| SourceError::Projection(Box::new(e)))?
                        )
                    }
                    None => format!(
                        "{}.{}",
                        quote_ident(&source.database)?,
                        quote_ident(&source.table)?
                    ),
                }
            };
            let relation = source.mapped_relation(relation)?;
            let projected = schema
                .iter()
                .map(|(name, ty)| {
                    let required = name == &self.event_id
                        || name == &self.timestamp
                        || name == &self.tenant_field
                        || payload == Some(name.as_str())
                        || backend.correlation_event_field.as_deref() == Some(name.as_str());
                    let recorded = matches!(backend.timestamp_clock.as_ref().map(CorrelationClock::fallback), Some(TimestampFallback::Recorded(field)) if field == name);
                    let required = required || recorded;
                    let state = backend.state_fields.values().any(|s| s.column == *name);
                    let expected = backend.keyword_fields.as_ref()
                        .and_then(|fields| fields.get(name)).map(String::as_str)
                        .or_else(|| clock_fields.contains(name).then_some(()).and(backend.timestamp_schema.as_ref()).and_then(|fields| fields.get(name)).map(String::as_str))
                        .or_else(|| recorded.then(|| source.query_type(name)).flatten())
                        .or_else(|| state.then_some("UInt8"))
                        .or_else(|| (backend.correlation_event_field.as_deref() == Some(name.as_str())).then_some("String"));
                    let column = quote_ident(name)?;
                    if backend.tagged_json.is_some()
                        && payload == Some(name.as_str()) {
                        let physical = source.query_type(name).ok_or(SourceError::Schema)?;
                        let storage = TaggedJsonStorage::from_physical_type(physical)
                            .map_err(rsigma_convert::ConvertError::from)?;
                        let value = match storage {
                            TaggedJsonStorage::Json => format!("toJSONString({column})"),
                            TaggedJsonStorage::Text => column.clone(),
                        };
                        return Ok(format!("if(throwIf(toTypeName({column}) != {}, 'RSigma: tagged JSON physical column type mismatch') = 0, {value}, '') AS {column}", str_literal(storage.physical_type())));
                    }
                    // Native JSON casts can serialize/reparse nested Dynamic values.
                    // Preserve the original payload and refuse physical type drift.
                    if ty.scalar == Scalar::Json {
                        return Ok(format!("tupleElement(({column}, throwIf(toTypeName({column}) != 'JSON', 'RSigma: native JSON column type mismatch')), 1) AS {column}"));
                    }
                    // A contract qualifies physical metadata. Validate that type
                    // before casts can conceal drift, including empty arrays.
                    let expected = expected.or_else(|| (ty.scalar == Scalar::TimeNanos).then(|| source.query_type(name)).flatten());
                    let value = match expected {
                        Some(ty) if nanos => format!("arrayElement([{column}], 1 + throwIf(replaceAll(toTypeName({column}), ' ', '') != replaceAll({}, ' ', ''), 'RSigma: qualified column type mismatch'))", str_literal(ty)),
                        Some(ty) => format!("tupleElement(({column}, throwIf(replaceAll(toTypeName({column}), ' ', '') != replaceAll({}, ' ', ''), 'RSigma: qualified column type mismatch')), 1)", str_literal(ty)),
                        None => column.clone(),
                    };
                    let target = expected.map(str::to_owned).unwrap_or_else(|| ty.sql(required));
                    Ok(format!("accurateCast({value}, {}) AS {column}", str_literal(&target)))
                })
                .collect::<Result<Vec<_>, SourceError>>()?;
            let time_filter = if backend.timestamp_clock.is_some() {
                String::new()
            } else if nanos {
                // A native DateTime64 bound can incorrectly prune the hour before
                // the epoch in Antalya. Evaluate signed ticks on the snapshot.
                let timestamp = quote_ident(&self.timestamp)?;
                format!(
                    " AND toUnixTimestamp64Nano({timestamp}) >= {{rsigma_scan_from:Int64}} AND toUnixTimestamp64Nano({timestamp}) <= {{rsigma_as_of:Int64}}"
                )
            } else if source.projection.is_none() {
                // Keep the admitted native timestamp visible to Iceberg/Parquet
                // range pruning. Cast the bound, not each row. The SELECT still
                // normalizes values and preflight still checks physical types.
                // Derived ECSpect timestamps retain their validation expression.
                format!(
                    " AND {} >= {from_ticks}({{rsigma_scan_from:Int64}}) AND {} <= {from_ticks}({{rsigma_as_of:Int64}})",
                    quote_ident(&self.timestamp)?,
                    quote_ident(&self.timestamp)?
                )
            } else {
                format!(
                    " AND {to_ticks}(toDateTime64({},{digits},'UTC')) >= {{rsigma_scan_from:Int64}} AND {to_ticks}(toDateTime64({},{digits},'UTC')) <= {{rsigma_as_of:Int64}}",
                    quote_ident(&self.timestamp)?,
                    quote_ident(&self.timestamp)?
                )
            };
            let mut branch = format!(
                "SELECT {} FROM {relation} WHERE toString({}) = {{rsigma_tenant:String}}{time_filter}{}",
                projected.join(", "),
                quote_ident(&self.tenant_field)?,
                self.selection_predicate()?
            );
            if let Some(guard) = file_guard {
                write!(&mut branch, " AND ({guard})")?;
            }
            branches.push(branch);
        }
        // Normalize physical carriers per source, then decode their shared
        // contract once. Deduplication must still compare canonical documents,
        // so JSON and String carriers of one event have identical identities.
        let raw = if let (Some(decoder), Some(payload)) = (&backend.tagged_json, payload) {
            let canonical = schema
                .keys()
                .map(|name| {
                    let column = quote_ident(name)?;
                    if name == payload {
                        Ok(format!(
                            "{} AS {column}",
                            decoder.decode_column(name, TaggedJsonStorage::Text)?
                        ))
                    } else {
                        Ok(column)
                    }
                })
                .collect::<Result<Vec<_>, SourceError>>()?;
            format!(
                "SELECT {} FROM ({})",
                canonical.join(", "),
                branches.join(" UNION ALL ")
            )
        } else {
            branches.join(" UNION ALL ")
        };
        let raw = if let Some(clock) = &backend.timestamp_clock {
            let column = backend
                .timestamp_clock_column
                .as_deref()
                .ok_or(SourceError::Schema)?;
            let column = quote_ident(column)?;
            let mut reader = backend.clone();
            reader.tagged_json = None;
            let seconds = reader.timestamp_clock_seconds(clock, None)?;
            let original = names.join(", ");
            names.push(column.clone());
            if !nanos {
                format!(
                    "SELECT {original},fromUnixTimestamp64Micro(assumeNotNull(__rsigma_extracted_seconds)*toInt64(1000000)) AS {column} FROM (SELECT *,{seconds} AS __rsigma_extracted_seconds FROM ({raw})) WHERE isNotNull(__rsigma_extracted_seconds) AND __rsigma_extracted_seconds*toInt64(1000000) >= {{rsigma_scan_from:Int64}} AND __rsigma_extracted_seconds*toInt64(1000000) <= {{rsigma_as_of:Int64}}"
                )
            } else {
                format!(
                    "SELECT {original},{from_ticks}(accurateCast(toInt128(assumeNotNull(__rsigma_extracted_seconds))*{per_second},'Int64')) AS {column} FROM (SELECT *,{seconds} AS __rsigma_extracted_seconds FROM ({raw})) WHERE isNotNull(__rsigma_extracted_seconds) AND toInt128(__rsigma_extracted_seconds)*{per_second} >= {{rsigma_scan_from:Int64}} AND toInt128(__rsigma_extracted_seconds)*{per_second} <= {{rsigma_as_of:Int64}}"
                )
            }
        } else {
            raw
        };
        if identity_proof.is_some() {
            return Ok(format!("WITH __rsigma_input AS ({raw}) SELECT * FROM ("));
        }
        let id = quote_ident(&self.event_id)?;
        // Two distinct canonical values suffice to reject a conflicting identity.
        // One bounded exact set also supplies the accepted row. Restrict this to
        // qualified discrete canonical scalars;
        // floating/NaN, arrays and document/projection equality retain the
        // general path. The tuple keeps NULL distinct from every scalar value.
        let discrete = backend.json_string_field.is_none()
            && backend.tagged_json.is_none()
            && backend.timestamp_clock.is_none()
            && self.sources.iter().all(|source| {
                source.projection.is_none()
                    && source.logical.values().all(|ty| {
                        !ty.array
                            && matches!(
                                ty.scalar,
                                Scalar::Text
                                    | Scalar::Bool
                                    | Scalar::Int
                                    | Scalar::UInt
                                    | Scalar::Time
                                    | Scalar::TimeNanos
                            )
                    })
            });
        let (values, conflict, key_position) = if discrete {
            // GROUP BY already retains the exact canonical ID. Keep the guard
            // on the reconstructed row so an ID-only projection checks it too.
            let position = names
                .iter()
                .position(|name| name == &id)
                .ok_or(SourceError::Schema)?;
            names.remove(position);
            let state = format!("groupUniqArray(2)(tuple({}))", names.join(", "));
            (
                format!("[tupleConcat(tuple({id}), arrayElement({state}, 1))]"),
                format!("length({state}) != 1"),
                Some(position),
            )
        } else {
            let tuple = format!("tuple({})", names.join(", "));
            (
                format!("[any({tuple})]"),
                format!("uniqExact({tuple}) != 1"),
                None,
            )
        };
        let first = if key_position.is_some() { 2 } else { 1 };
        let mut fields = names
            .iter()
            .enumerate()
            .map(|(i, name)| format!("tupleElement(__rsigma_row, {}) AS {name}", i + first))
            .collect::<Vec<_>>();
        if let Some(position) = key_position {
            fields.insert(position, format!("tupleElement(__rsigma_row, 1) AS {id}"));
        }
        let fields = fields.join(", ");
        Ok(format!(
            "WITH __rsigma_raw AS ({raw}), __rsigma_input AS (SELECT {fields} FROM (SELECT arrayElement({values}, toUInt64(1) + throwIf({conflict} OR empty({id}), 'RSigma: conflicting or empty event identity')) AS __rsigma_row FROM __rsigma_raw GROUP BY {id})) SELECT * FROM ("
        ))
    }
}
pub(crate) struct SourceBinding {
    pub(crate) identity_proof: Option<Arc<identity::SnapshotIdentityProof>>,
    pub(crate) manifest: Value,
    pub(crate) id: String,
    pub(crate) tenant: String,
    pub(crate) window: ScanWindow,
}

/// Prepare one SELECT per rule using a shared bounded, deduplicated source.
/// Only declared immutable hot copies and one Iceberg snapshot are accepted.
pub fn prepare_scan(
    collection: &SigmaCollection,
    source: &SourceManifest,
    window: ScanWindow,
) -> Result<Vec<PreparedSelect>, SourceError> {
    prepare_scan_backend(collection, source, window, ClickHouseBackend::new())
}

/// Replay all root alerts from an explicit retained history origin and publish
/// only dispatches within the scan's emit interval. Frozen-source checks apply.
pub fn prepare_scan_events(
    collection: &SigmaCollection,
    source: &SourceManifest,
    window: ScanWindow,
) -> Result<Vec<PreparedSelect>, SourceError> {
    prepare_scan_backend_with_output(
        collection,
        source,
        window,
        ClickHouseBackend::new(),
        crate::CorrelationOutput::Events,
    )
}

pub(crate) fn prepare_scan_backend(
    collection: &SigmaCollection,
    source: &SourceManifest,
    window: ScanWindow,
    backend: ClickHouseBackend,
) -> Result<Vec<PreparedSelect>, SourceError> {
    prepare_scan_backend_with_output(
        collection,
        source,
        window,
        backend,
        crate::CorrelationOutput::WindowAggregates,
    )
}

pub(crate) fn prepare_scan_backend_with_output(
    collection: &SigmaCollection,
    source: &SourceManifest,
    window: ScanWindow,
    mut backend: ClickHouseBackend,
    output: crate::CorrelationOutput,
) -> Result<Vec<PreparedSelect>, SourceError> {
    let physical = source.sources.first().ok_or(SourceError::Schema)?;
    let ns_clock = physical
        .logical
        .get(&source.timestamp)
        .is_some_and(|ty| ty.scalar == Scalar::TimeNanos);
    if window.is_nanoseconds() != ns_clock {
        return Err(SourceError::ColumnType);
    }
    if let Some(column) = &backend.correlation_event_field {
        source.validate_original_column(column)?;
    }
    let events = output == crate::CorrelationOutput::Events;
    if events && !collection.correlations.is_empty() && window.session_history.is_none() {
        return Err(SourceError::InsufficientHistory);
    }
    source.validate_carriers(
        backend
            .tagged_json
            .as_ref()
            .and(backend.json_string_field.as_deref()),
    )?;
    let limits = PreparationLimits::default();
    if collection
        .rules
        .len()
        .saturating_add(collection.correlations.len())
        > limits.max_rules
    {
        return Err(crate::Error::Limit(crate::Resource::Rules).into());
    }
    for attrs in collection
        .rules
        .iter()
        .map(|r| &r.custom_attributes)
        .chain(collection.correlations.iter().map(|r| &r.custom_attributes))
    {
        if attrs.keys().any(|k| k.starts_with("clickhouse.")) {
            return Err(SourceError::SourceOverride);
        }
    }
    let mut ids = BTreeSet::new();
    for id in collection
        .rules
        .iter()
        .filter_map(|r| r.id.as_deref())
        .chain(
            collection
                .correlations
                .iter()
                .filter_map(|r| r.id.as_deref()),
        )
    {
        if !ids.insert(id) {
            return Err(SourceError::Identity);
        }
    }
    for correlation in &collection.correlations {
        // Reject before copying group names or expanding the correlation SQL.
        if correlation.group_by.len() > crate::alerts::MAX_GROUPS {
            return Err(crate::alerts::AlertError::Limit.into());
        }
        for group in &correlation.group_by {
            identifier(group)?;
        }
        let ticks = correlation
            .timespan
            .seconds
            .checked_mul(window.unit.per_second())
            .ok_or(SourceError::Bounds)?;
        let history = i64::try_from(ticks).map_err(|_| SourceError::Bounds)?;
        if !events
            && correlation.window == WindowMode::Tumbling
            && (history <= 0
                || window.from.rem_euclid(history) != 0
                || window.to.rem_euclid(history) != 0)
        {
            return Err(SourceError::PartialBucket);
        }
        if correlation.window == WindowMode::Session && window.session_history.is_none() {
            return Err(SourceError::InsufficientHistory);
        }
        if history > window.history {
            return Err(SourceError::InsufficientHistory);
        }
    }
    backend.timestamp_fallback = source.clock_fallback.clone();
    if backend.timestamp_clock.is_none() {
        backend.timestamp_clock =
            CorrelationClock::from_collection(collection, backend.timestamp_fallback.clone())?;
    }
    if source
        .restored_clock
        .as_ref()
        .is_some_and(|clock| Some(clock) != backend.timestamp_clock.as_ref())
    {
        return Err(SourceError::ClockMismatch);
    }
    if backend.timestamp_clock.is_some() {
        let schema = &source.sources.first().ok_or(SourceError::Schema)?.logical;
        for name in ["__rsigma_effective_timestamp", "__rsigma_extracted_seconds"] {
            if schema.contains_key(name) {
                return Err(SourceError::Schema);
            }
        }
        if backend.timestamp_schema.is_none()
            && backend.json_string_field.is_none()
            && backend.json_field.is_none()
        {
            backend.timestamp_schema = Some(
                source
                    .sources
                    .first()
                    .ok_or(SourceError::Schema)?
                    .query_columns()?,
            );
        }
        // A JSON logical clock still falls back to a real typed column. Carry
        // its precision even when the JSON contract has no flat-field schema.
        if window.is_nanoseconds()
            && let TimestampFallback::Recorded(field) = &source.clock_fallback
        {
            let ty = physical.query_type(field).ok_or(SourceError::Schema)?;
            backend
                .timestamp_schema
                .get_or_insert_with(BTreeMap::new)
                .insert(field.clone(), ty.to_owned());
        }
        backend.timestamp_clock_column = Some("__rsigma_effective_timestamp".into());
    }
    backend.table = "__rsigma_input".into();
    backend.timestamp_field = source.timestamp.clone();
    backend.event_id_field = Some(source.event_id.clone());
    // A correlation is publishable only with its complete bounded input set.
    // The SQL rejects larger sets instead of emitting a truncated proof.
    backend.correlation_evidence_limit = Some(4096);
    if window.is_nanoseconds() {
        backend.as_of_unix_micros = None;
        backend.as_of_unix_nanos = Some(window.as_of);
    } else {
        backend.as_of_unix_micros = Some(window.as_of);
    }
    backend.session_history_start = window.session_history;
    let schema = &source.sources.first().ok_or(SourceError::Schema)?.logical;
    backend.array_fields = schema
        .iter()
        .filter(|(_, ty)| ty.array && backend.json_string_field.is_none())
        .map(|(name, _)| name.clone())
        .collect();
    let mut settings = BTreeMap::from([
        ("max_rows_to_read".into(), "1000000".into()),
        ("max_bytes_to_read".into(), "268435456".into()),
        ("read_overflow_mode".into(), "throw".into()),
        ("max_memory_usage".into(), "536870912".into()),
        // Bound aggregation against this query's budget. An engine-relative
        // spill threshold alone can exceed it on a larger server. Reserve the
        // other half for merge/output work; a lower engine ratio still applies.
        (
            "max_bytes_before_external_group_by".into(),
            "268435456".into(),
        ),
        ("max_execution_time".into(), "30".into()),
        ("timeout_overflow_mode".into(), "throw".into()),
        ("max_result_rows".into(), "100000".into()),
        ("result_overflow_mode".into(), "throw".into()),
        ("max_threads".into(), "2".into()),
        ("enable_global_with_statement".into(), "1".into()),
    ]);
    if let Some(cluster) = &source.swarm {
        settings.insert("object_storage_cluster".into(), cluster.clone());
    }
    for spec in &source.sources {
        if let SourceVersion::Iceberg { snapshot_id, .. } = spec.version {
            settings.insert("iceberg_snapshot_id".into(), snapshot_id.to_string());
            // On Antalya 26.6.8.20004, PREWHERE movement can lose timestamp
            // expressions when the selected Iceberg snapshot has equality deletes.
            settings.insert("optimize_move_to_prewhere".into(), "0".into());
        }
    }
    // Qualification and extracted clocks can add throwing expressions to the
    // projected row. Keep their canonical evaluation before rule predicates.
    let proof = source.identity_proof.as_ref().filter(|proof| {
        backend.timestamp_clock.is_none()
            && !backend.canonical_field_refs
            && backend.json_field.is_none()
            && backend.json_string_field.is_none()
            && backend.tagged_json.is_none()
            && backend.keyword_fields.is_none()
            && backend.state_fields.is_empty()
            && backend.correlation_event_field.is_none()
            && proof.matches_manifest(source)
    });
    let mut binding = source.binding_with_clock(window, None)?;
    binding.identity_proof = proof.cloned();
    let binding = Arc::new(binding);
    let clock_binding = match &backend.timestamp_clock {
        Some(clock) => Arc::new(source.binding_with_clock(window, Some(clock))?),
        None => Arc::clone(&binding),
    };
    let parameters = Arc::new(BTreeMap::from([
        (
            "rsigma_tenant".into(),
            Parameter::String(source.tenant.clone()),
        ),
        (
            "rsigma_scan_from".into(),
            Parameter::Int64(window.scan_from),
        ),
        ("rsigma_as_of".into(), Parameter::Int64(window.as_of)),
        ("rsigma_emit_from".into(), Parameter::Int64(window.from)),
    ]));
    if backend.json_string_field.is_some() || !backend.state_fields.is_empty() {
        source.contract_backend(
            backend.json_string_field.as_deref().map(|column| {
                if backend.tagged_json.is_some() {
                    ContractPayload::Tagged(column)
                } else {
                    ContractPayload::Text(column)
                }
            }),
            None,
        )?;
    }
    let clock_prefix = source.prefix(&backend, proof.map(Arc::as_ref), None)?;
    #[cfg(feature = "iceberg-wildcard")]
    let wildcard = if let Some(proof) = proof
        && let Some((predicate, guard)) = source.wildcard_guard(collection)
    {
        Some((
            predicate,
            source.prefix(&backend, Some(proof), Some(&guard))?,
        ))
    } else {
        None
    };
    let prefix = if backend.timestamp_clock.is_some() {
        let mut physical = backend.clone();
        physical.timestamp_clock = None;
        physical.timestamp_clock_column = None;
        source.prefix(&physical, None, None)?
    } else {
        clock_prefix.clone()
    };
    // The prefix already decoded each carrier before canonical deduplication.
    // Retain its settings and scalar proofs without decoding the envelope twice.
    backend.use_decoded_tagged_json()?;
    let mut prepared = crate::prepare_with_output(collection, backend, settings, limits, output)?;
    let read_clock = if window.is_nanoseconds() {
        "toUnixTimestamp64Nano"
    } else {
        "toUnixTimestamp64Micro"
    };
    // Correlations need the left history margin. A sibling detection emits
    // only this interval after canonicalization has checked conflicting IDs.
    let detection_suffix = if window.is_nanoseconds() && window.scan_from < window.from {
        format!(
            ") WHERE toUnixTimestamp64Nano({}) >= {{rsigma_emit_from:Int64}}",
            quote_ident(&source.timestamp)?
        )
    } else {
        ")".to_owned()
    };
    let mut total = 0_usize;
    for draft in &mut prepared {
        let correlation = collection
            .correlations
            .iter()
            .find(|r| r.id.as_deref() == Some(draft.rule_id.as_str()));
        if let Some(rule) = correlation.filter(|r| !events && r.window == WindowMode::Session) {
            let gap = rule
                .gap
                .as_ref()
                .map(|g| g.seconds)
                .unwrap_or(rule.timespan.seconds);
            let gap = i64::try_from(
                gap.checked_mul(window.unit.per_second())
                    .ok_or(SourceError::Bounds)?,
            )
            .map_err(|_| SourceError::Bounds)?;
            let span = i64::try_from(
                rule.timespan
                    .seconds
                    .checked_mul(window.unit.per_second())
                    .ok_or(SourceError::Bounds)?,
            )
            .map_err(|_| SourceError::Bounds)?;
            // Inclusive session boundaries close on the next representable tick.
            // Empty accumulator epochs have no anchors and cannot be finalized.
            // Use safe operands even when the engine evaluates before filtering;
            // the outer predicate excludes these rows, never publishes zero dates.
            // A session closing past i64::MAX remains open at every admitted cutoff.
            let close_cast = if window.is_nanoseconds() {
                "accurateCastOrNull"
            } else {
                "accurateCast"
            };
            draft.sql = format!(
                "SELECT *, {close_cast}(least(toInt128(ifNull({read_clock}(last_seen), toInt64(0))) + {gap}, toInt128(ifNull({read_clock}(first_seen), toInt64(0))) + {span}) + 1, 'Int64') AS __rsigma_session_closed FROM ({})",
                draft.sql
            );
        }
        let suffix = if events && correlation.is_some() {
            if window.is_nanoseconds() {
                ") WHERE toUnixTimestamp64Nano(correlation_timestamp) >= {rsigma_emit_from:Int64} AND toUnixTimestamp64Nano(correlation_timestamp) <= {rsigma_as_of:Int64}"
            } else {
                ") WHERE toUnixTimestamp64Micro(correlation_timestamp) >= {rsigma_emit_from:Int64} AND toUnixTimestamp64Micro(correlation_timestamp) <= {rsigma_as_of:Int64}"
            }
        } else if correlation.is_some_and(|r| r.window == WindowMode::Session) {
            ") WHERE isNotNull(first_seen) AND isNotNull(last_seen) AND __rsigma_session_closed >= {rsigma_emit_from:Int64} AND __rsigma_session_closed <= {rsigma_as_of:Int64}"
        } else if correlation.is_some_and(|r| r.window == WindowMode::Tumbling) {
            ") WHERE correlation_bucket >= {rsigma_emit_from:Int64} AND correlation_bucket <= {rsigma_as_of:Int64}"
        } else if correlation.is_none() {
            detection_suffix.as_str()
        } else {
            ")"
        };
        let prefix = if correlation.is_some() {
            &clock_prefix
        } else {
            &prefix
        };
        #[cfg(feature = "iceberg-wildcard")]
        let prefix = if let Some((predicate, guarded)) = &wildcard
            && draft
                .sql
                .strip_prefix("SELECT * FROM __rsigma_input WHERE ")
                == Some(predicate)
            && guarded
                .len()
                .saturating_add(draft.sql.len())
                .saturating_add(suffix.len())
                <= crate::effective_query_limit(&draft.settings, limits.max_query_bytes)?
                    .min(limits.max_total_sql_bytes.saturating_sub(total))
        {
            guarded
        } else {
            prefix
        };
        let size = prefix
            .len()
            .checked_add(draft.sql.len())
            .and_then(|v| v.checked_add(suffix.len()))
            .ok_or(SourceError::Limit)?;
        total = total.checked_add(size).ok_or(SourceError::Limit)?;
        if size > crate::effective_query_limit(&draft.settings, limits.max_query_bytes)?
            || total > limits.max_total_sql_bytes
        {
            return Err(SourceError::Limit);
        }
        let mut sql = String::with_capacity(size);
        if correlation.is_none() {
            draft.detection_plan = crate::batch::DetectionPlan::capture(
                prefix,
                &draft.sql,
                std::mem::take(&mut draft.json_value_ranges),
            );
        }
        if let Some(plan) = &mut draft.correlation_plan {
            plan.capture(prefix.len(), draft.sql.len())?;
        }
        sql.push_str(prefix);
        sql.push_str(&draft.sql);
        sql.push_str(suffix);
        crate::statement::validate(&sql)?;
        draft.sql = sql;
        draft.database = Some("system".into());
        draft.parameters = Arc::clone(&parameters);
        draft.source = Some(Arc::clone(if correlation.is_some() {
            &clock_binding
        } else {
            &binding
        }));
        draft.profile = Some(if let Some(rule) = correlation {
            HitProfile::Correlation {
                groups: rule.group_by.clone(),
                anchor: if events {
                    HitAnchor::Event {
                        timestamp: "correlation_timestamp".into(),
                        event_id: "correlation_event_id".into(),
                        detection: "correlation_dispatch".into(),
                    }
                } else {
                    match rule.window {
                        WindowMode::Tumbling => HitAnchor::Bucket {
                            column: "correlation_bucket".into(),
                        },
                        WindowMode::Sliding => HitAnchor::Evaluation,
                        WindowMode::Session => HitAnchor::Session {
                            start: "first_seen".into(),
                            closed: "__rsigma_session_closed".into(),
                        },
                    }
                },
            }
        } else {
            HitProfile::Detection {
                event_id: source.event_id.clone(),
                timestamp: source.timestamp.clone(),
            }
        });
        if let Some(profile) = &draft.profile {
            profile.validate()?;
        }
    }
    let retained = prepared
        .iter()
        .filter_map(|d| d.correlation_plan.as_ref())
        .try_fold(total, |n, p| n.checked_add(p.member.retained_bytes()));
    if retained.is_none_or(|n| n > limits.max_total_sql_bytes) {
        for draft in &mut prepared {
            draft.correlation_plan = None;
        }
    }
    Ok(prepared)
}

impl SourceBinding {
    pub(crate) fn shares_identity_proof(&self, other: &Self) -> bool {
        match (&self.identity_proof, &other.identity_proof) {
            (None, None) => true,
            (Some(left), Some(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    /// Bounded metadata observations under the same reviewed destination and
    /// principal. The host still must retain immutable snapshots until the run
    /// ends; this check is not a transaction spanning subsequent data reads.
    pub(crate) async fn validate(
        &self,
        client: &antalya_rs::AntalyaClient,
        endpoint: &antalya_rs::Endpoint,
        receipt: &str,
        principal: &str,
        catalogs: Option<&crate::catalog::Catalogs>,
    ) -> Result<(), SourceError> {
        if let Some(proof) = &self.identity_proof
            && !proof.matches_authority(endpoint, principal)
        {
            return Err(SourceError::ChangedSource);
        }
        validate_manifest(
            self.manifest.get("source").ok_or(SourceError::Schema)?,
            client,
            endpoint,
            receipt,
            principal,
            catalogs,
            self.identity_proof
                .as_deref()
                .map_or(SourceCheck::Frozen, SourceCheck::Proven),
        )
        .await
    }
}

enum SourceCheck<'a> {
    LiveHot,
    Frozen,
    Issuing(&'a crate::catalog::read_pin::ReadPin),
    Proven(&'a identity::SnapshotIdentityProof),
}

async fn validate_manifest(
    manifest: &Value,
    client: &antalya_rs::AntalyaClient,
    endpoint: &antalya_rs::Endpoint,
    receipt: &str,
    principal: &str,
    catalogs: Option<&crate::catalog::Catalogs>,
    check: SourceCheck<'_>,
) -> Result<(), SourceError> {
    use antalya_rs::{AuthorizationContext, AuthorizedRequest, Format, Outcome, Query};
    use arrow_array::{Array, StringArray};
    let sources = manifest
        .get("sources")
        .and_then(Value::as_array)
        .ok_or(SourceError::Schema)?;
    for source in sources {
        let database = source
            .get("database")
            .and_then(Value::as_str)
            .ok_or(SourceError::Schema)?;
        let table = source
            .get("table")
            .and_then(Value::as_str)
            .ok_or(SourceError::Schema)?;
        let expected = source
            .get("columns")
            .and_then(Value::as_object)
            .ok_or(SourceError::Schema)?;
        let version = source.get("version").ok_or(SourceError::Schema)?;
        let hot = version.get("kind").and_then(Value::as_str) == Some("sealed_hot");
        let expected_id = version
            .get("table_uuid")
            .and_then(Value::as_str)
            .ok_or(SourceError::Schema)?;
        let pin = if hot {
            None
        } else {
            let catalog = catalogs.ok_or(crate::catalog::CatalogError::MissingBinding)?;
            let pin = catalog.read_pin(database, table)?;
            match check {
                SourceCheck::Issuing(observed) => {
                    // The issuer just validated the catalog observation and inventories.
                    // Check the physical table under the same pin before the full scan.
                    if pin != Some(observed) {
                        return Err(SourceError::ChangedSource);
                    }
                }
                SourceCheck::Proven(proof) => {
                    if !proof.current_snapshot(catalog).await? {
                        return Err(SourceError::ChangedSource);
                    }
                }
                SourceCheck::Frozen | SourceCheck::LiveHot => {
                    catalog
                        .verify_source(
                            database,
                            table,
                            uuid::Uuid::parse_str(expected_id)
                                .map_err(crate::catalog::CatalogError::Uuid)?,
                            version
                                .get("snapshot_id")
                                .and_then(Value::as_i64)
                                .ok_or(SourceError::Schema)?,
                        )
                        .await?;
                }
            }
            pin
        };
        let physical = hot || pin.is_some();
        // A pinned IcebergS3 table is physical: verify its UUID, exact engine
        // definition and schema. DataLakeCatalog tables are not enumerated in system.tables or
        // system.columns on the qualified Antalya version. DESCRIBE resolves
        // their catalog schema under the same principal and snapshot setting.
        let sql = if physical {
            "SELECT toString(t.uuid) AS source_uuid,t.engine AS source_engine,t.engine_full AS engine_definition,toString(match(t.create_table_query,'(?i)(^|[[:space:]])TTL([[:space:]]|$)')) AS has_ttl,c.name AS column_name,c.type AS column_type FROM system.tables t INNER JOIN system.columns c ON t.database=c.database AND t.name=c.table WHERE t.database={db:String} AND t.name={table:String} ORDER BY c.position LIMIT 65".into()
        } else {
            format!(
                "DESCRIBE TABLE {}.{}",
                quote_ident(database)?,
                quote_ident(table)?
            )
        };
        let mut query = Query::new(sql, format!("rsigma-source-check-{}", uuid::Uuid::new_v4()))?
            .database("system")?
            .setting("max_execution_time", "1")?
            .setting("timeout_overflow_mode", "throw")?
            .setting("max_result_rows", "65")?
            .setting("result_overflow_mode", "throw")?
            .setting("max_memory_usage", "67108864")?
            .setting("max_threads", "1")?;
        if physical {
            query = query
                .parameter("db", Parameter::String(database.into()))?
                .parameter("table", Parameter::String(table.into()))?;
        }
        if !hot {
            query = query.iceberg_snapshot(
                version
                    .get("snapshot_id")
                    .and_then(Value::as_i64)
                    .ok_or(SourceError::Schema)?,
            )?;
        }
        let request = AuthorizedRequest::new(
            query,
            endpoint.clone(),
            Format::ArrowStream,
            AuthorizationContext {
                receipt_id: receipt.into(),
                expected_principal: principal.into(),
            },
        )?;
        let mut execution = client.fetch_authorized_arrow(request).await?;
        let mut seen = BTreeSet::new();
        while let Some(batch) = execution.next_batch().await? {
            let column = |name| {
                batch
                    .column_by_name(name)
                    .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                    .ok_or(SourceError::ChangedSource)
            };
            let names = column(if physical { "column_name" } else { "name" })?;
            let types = column(if physical { "column_type" } else { "type" })?;
            if types.len() != names.len() {
                return Err(SourceError::ChangedSource);
            }
            for (name, ty) in names.iter().zip(types.iter()) {
                let name = name.ok_or(SourceError::ChangedSource)?;
                if name.len() > 128
                    || seen.len() >= 64
                    || !expected
                        .get(name)
                        .and_then(Value::as_str)
                        .zip(ty)
                        .is_some_and(|(expected, actual)| {
                            metadata::equivalent_types(expected, actual)
                        })
                    || !seen.insert(name.to_owned())
                {
                    return Err(SourceError::ChangedSource);
                }
            }
            if let Some(pin) = pin {
                let identities = column("source_uuid")?;
                let engines = column("source_engine")?;
                let definitions = column("engine_definition")?;
                if [identities.len(), engines.len(), definitions.len()]
                    .iter()
                    .any(|n| *n != names.len())
                {
                    return Err(SourceError::ChangedSource);
                }
                for ((identity, engine), definition) in identities
                    .iter()
                    .zip(engines.iter())
                    .zip(definitions.iter())
                {
                    pin.verify_physical(
                        identity.ok_or(SourceError::ChangedSource)?,
                        engine.ok_or(SourceError::ChangedSource)?,
                        definition.ok_or(SourceError::ChangedSource)?,
                    )?;
                }
            } else if hot {
                let identities = column("source_uuid")?;
                let engines = column("source_engine")?;
                let ttls = column("has_ttl")?;
                if [identities.len(), engines.len(), ttls.len()]
                    .iter()
                    .any(|len| *len != names.len())
                {
                    return Err(SourceError::ChangedSource);
                }
                for ((identity, engine), ttl) in
                    identities.iter().zip(engines.iter()).zip(ttls.iter())
                {
                    if identity != Some(expected_id)
                        || engine != Some("MergeTree")
                        || (!matches!(check, SourceCheck::LiveHot) && ttl != Some("0"))
                    {
                        return Err(SourceError::ChangedSource);
                    }
                }
            }
        }
        if execution.outcome() != Outcome::Succeeded || seen.len() != expected.len() {
            return Err(SourceError::ChangedSource);
        }
    }
    Ok(())
}
