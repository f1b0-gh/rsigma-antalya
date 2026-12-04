//! Process-local proof of globally unique, nonempty canonical event IDs in one
//! protected direct Iceberg snapshot. Issuance scans the complete authorized
//! relation before runner tenant, time and rule filters.

use super::{SourceError, SourceManifest, SourceSpec, SourceVersion, metadata::equivalent_types};
use crate::catalog::{CatalogError, Catalogs, read_pin::ReadPin};
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Endpoint, Format, Outcome,
    PreparedExecution, Query, RecoveryReceipt,
};
use arrow_array::{Array, UInt64Array};
use rsigma_convert::backends::clickhouse::{TimestampFallback, quote_literal_ident};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

mod metadata;

const MAX_ROWS: u64 = 1_000_000;

/// A host-owned storage and DDL fence for exactly one read pin.
///
/// Implementors must walk the pinned manifest list and its manifests, verify
/// all live files are distinct data-only Parquet files with no delete entries,
/// and sum their record counts within the host's inventory limits. Protect all
/// those objects and the metadata, named collection and table on the issuing
/// endpoint against mutation
/// from before inspection through confirmed termination of every covered read.
/// A lost attempt, cancelled future or process restart can outlive a Rust
/// owner. The host must retain protection for those remote operations too.
pub trait ProtectedSnapshot: Send + Sync {
    fn read_pin(&self) -> &ReadPin;
    fn live_data_rows(&self) -> u64;
}

/// An issued proof can be shared with `Arc`. Only successful terminal evidence
/// for the complete pinned aggregate can expose one to the host.
pub struct SnapshotIdentityProof {
    source_digest: [u8; 32],
    metadata_digest: [u8; 32],
    database: String,
    table: String,
    catalog_url: String,
    source_uuid: Uuid,
    event_id: String,
    pin: ReadPin,
    reader: String,
    issuance: RecoveryReceipt,
    protection: Arc<dyn ProtectedSnapshot>,
}

/// A bounded identity check whose data query has not been dispatched.
pub struct PreparedIdentityCheck {
    request: PreparedExecution,
    candidate: SnapshotIdentityProof,
    records: u64,
}

impl SnapshotIdentityProof {
    /// The host authorizes an independent full scan by `issuer` and subsequent
    /// reuse by `reader_principal`. Unsupported profiles return `Ok(None)`.
    /// Persist the prepared recovery receipt before dispatching the check.
    pub async fn prepare(
        source: &SourceManifest,
        client: &AntalyaClient,
        endpoint: &Endpoint,
        issuer: &AuthorizationContext,
        reader_principal: &str,
        catalogs: &Catalogs,
        protection: Arc<dyn ProtectedSnapshot>,
    ) -> Result<Option<PreparedIdentityCheck>, SourceError> {
        let Some((spec, source_uuid, snapshot)) = candidate(source) else {
            return Ok(None);
        };
        if reader_principal.trim().is_empty()
            || reader_principal.len() > 1024
            || reader_principal.chars().any(char::is_control)
            || issuer.expected_principal.len() > 1024
            || issuer.receipt_id.len() > 4096
        {
            return Err(SourceError::Identity);
        }
        let Some(pin) = configured_pin(catalogs, &spec.database, &spec.table)? else {
            return Ok(None);
        };
        let records = protection.live_data_rows();
        if pin != protection.read_pin() || pin.snapshot_id() != snapshot || records > MAX_ROWS {
            return Ok(None);
        }

        let bytes = catalogs.observe_table(&spec.database, &spec.table).await?;
        let Some(metadata_digest) =
            metadata_digest(&bytes, pin, source_uuid, &source.event_id, records)?
        else {
            return Ok(None);
        };
        source
            .validate_identity_source(
                client,
                endpoint,
                issuer,
                catalogs,
                super::SourceCheck::Issuing(pin),
            )
            .await?;
        let query = aggregate_query(spec, &source.event_id, snapshot)?;
        let request = AuthorizedRequest::new(
            query,
            endpoint.clone(),
            Format::ArrowStream,
            AuthorizationContext {
                receipt_id: issuer.receipt_id.clone(),
                expected_principal: issuer.expected_principal.clone(),
            },
        )?;
        let prepared = client.prepare_authorized_arrow(request).await?;
        let issuance = prepared.recovery_receipt()?;
        let candidate = Self {
            source_digest: source_digest(source)?,
            metadata_digest,
            database: spec.database.clone(),
            table: spec.table.clone(),
            catalog_url: catalogs
                .observation_url(&spec.database, &spec.table)?
                .to_owned(),
            event_id: source.event_id.clone(),
            source_uuid,
            reader: reader_principal.to_owned(),
            pin: pin.clone(),
            issuance,
            protection,
        };
        Ok(Some(PreparedIdentityCheck {
            request: prepared,
            candidate,
            records,
        }))
    }

    pub(crate) fn matches_manifest(&self, source: &SourceManifest) -> bool {
        candidate(source).is_some()
            && source_digest(source).is_ok_and(|digest| digest == self.source_digest)
    }

    pub(crate) fn matches_authority(&self, endpoint: &Endpoint, principal: &str) -> bool {
        // Endpoint is opaque in antalya-rs. Use its validated canonical URL
        // representation from the actual issuer's prepared execution.
        self.reader == principal
            && RecoveryReceipt::restore(
                endpoint.clone(),
                self.issuance.query_id().to_owned(),
                self.issuance.marker().to_owned(),
                self.issuance.principal().to_owned(),
            )
            .is_ok_and(|candidate| candidate.endpoint() == self.issuance.endpoint())
    }

    pub(crate) fn matches_catalogs(&self, catalogs: &Catalogs) -> bool {
        self.pin == *self.protection.read_pin()
            && catalogs
                .observation_url(&self.database, &self.table)
                .is_ok_and(|url| url == self.catalog_url)
            && catalogs
                .read_pin(&self.database, &self.table)
                .is_ok_and(|pin| pin == Some(&self.pin))
    }

    pub(crate) fn matches_source(
        &self,
        source: &SourceManifest,
        endpoint: &Endpoint,
        principal: &str,
        catalogs: &Catalogs,
    ) -> bool {
        self.matches_authority(endpoint, principal)
            && self.matches_catalogs(catalogs)
            && self.matches_manifest(source)
    }

    pub(crate) async fn current_snapshot(&self, catalogs: &Catalogs) -> Result<bool, SourceError> {
        if !self.matches_catalogs(catalogs) {
            return Ok(false);
        }
        let bytes = catalogs.observe_table(&self.database, &self.table).await?;
        Ok(metadata_digest(
            &bytes,
            &self.pin,
            self.source_uuid,
            &self.event_id,
            self.protection.live_data_rows(),
        )? == Some(self.metadata_digest))
    }
}

impl PreparedIdentityCheck {
    /// Journal this receipt with the host's storage guard before calling `issue`.
    pub fn recovery_receipt(&self) -> &RecoveryReceipt {
        &self.candidate.issuance
    }

    /// Check every authorized row and issue only after confirmed query completion.
    pub async fn issue(self) -> Result<Option<SnapshotIdentityProof>, SourceError> {
        let mut execution = self.request.start()?;
        let mut counts = None;
        while let Some(batch) = execution.next_batch().await? {
            for index in 0..batch.num_rows() {
                if counts.is_some() {
                    return Err(SourceError::ChangedSource);
                }
                let count = |name| {
                    batch
                        .column_by_name(name)
                        .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                        .filter(|array| array.is_valid(index))
                        .map(|array| array.value(index))
                        .ok_or(SourceError::ChangedSource)
                };
                counts = Some([count("rows")?, count("invalid")?, count("ids")?]);
            }
        }
        if execution.outcome() != Outcome::Succeeded {
            return Err(SourceError::ChangedSource);
        }
        if counts != Some([self.records, 0, self.records]) {
            return Ok(None);
        }
        Ok(Some(self.candidate))
    }
}

fn configured_pin<'a>(
    catalogs: &'a Catalogs,
    db: &str,
    table: &str,
) -> Result<Option<&'a ReadPin>, SourceError> {
    match catalogs.read_pin(db, table) {
        Err(CatalogError::MissingBinding) => Ok(None),
        pin => Ok(pin?),
    }
}

fn metadata_digest(
    bytes: &[u8],
    pin: &ReadPin,
    uuid: Uuid,
    id: &str,
    rows: u64,
) -> Result<Option<[u8; 32]>, SourceError> {
    match pin.verify_observation(bytes, uuid, pin.snapshot_id()) {
        Ok(()) => {}
        Err(
            CatalogError::ReadPin | CatalogError::TableChanged | CatalogError::SnapshotUnavailable,
        ) => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    if crate::catalog::read_head(bytes, uuid)? != Some(pin.snapshot_id()) {
        return Ok(None);
    }
    let Some(raw) =
        metadata::qualified_metadata(bytes, pin.metadata_location(), pin.snapshot_id(), id, rows)?
    else {
        return Ok(None);
    };
    // Compare the immutable metadata document, including extension fields.
    // REST serializers may reorder object keys or change whitespace between reads.
    let mut document: serde_json::Value = serde_json::from_str(raw)?;
    document.sort_all_objects();
    Ok(Some(Sha256::digest(serde_json::to_vec(&document)?).into()))
}

fn source_digest(source: &SourceManifest) -> Result<[u8; 32], SourceError> {
    Ok(Sha256::digest(serde_json::to_vec(source)?).into())
}

fn candidate(source: &SourceManifest) -> Option<(&SourceSpec, Uuid, i64)> {
    let [spec] = source.sources.as_slice() else {
        return None;
    };
    let SourceVersion::Iceberg {
        table_uuid,
        snapshot_id,
    } = spec.version
    else {
        return None;
    };
    if spec.column_mapping.is_some()
        || spec.projection.is_some()
        || source.swarm.is_some()
        || source.row_selection.is_some()
        || source.restored_clock.is_some()
        || source.clock_fallback != TimestampFallback::default()
    {
        return None;
    }
    let safe = spec.columns.iter().all(|(name, ty)| {
        if *name == source.event_id || *name == source.tenant_field {
            return ty == "String";
        }
        if *name == source.timestamp {
            return [
                "DateTime64(6,'UTC')",
                "DateTime64(6)",
                "DateTime64(9,'UTC')",
                "DateTime64(9)",
            ]
            .iter()
            .any(|expected| equivalent_types(ty, expected));
        }
        let scalar = ty
            .strip_prefix("Nullable(")
            .and_then(|ty| ty.strip_suffix(')'))
            .unwrap_or(ty);
        matches!(
            scalar,
            "String"
                | "Bool"
                | "Int8"
                | "Int16"
                | "Int32"
                | "Int64"
                | "UInt8"
                | "UInt16"
                | "UInt32"
                | "UInt64"
                | "Float32"
                | "Float64"
        )
    });
    safe.then_some((spec, table_uuid, snapshot_id))
}

fn aggregate_query(spec: &SourceSpec, id: &str, snapshot: i64) -> Result<Query, SourceError> {
    // Qualify the ID to prevent a physical column named rows, ids or invalid
    // from resolving to an aggregate alias in ClickHouse.
    let id = format!("src.{}", quote_literal_ident(id)?);
    let sql = format!(
        "SELECT count() AS rows, countIf(isNull({id}) OR empty(ifNull({id},''))) AS invalid, \
         uniqExact(accurateCast({id},'String')) AS ids FROM {}.{} AS src",
        quote_literal_ident(&spec.database)?,
        quote_literal_ident(&spec.table)?,
    );
    let mut query = Query::new(sql, format!("rsigma-identity-{}", Uuid::new_v4()))?
        .database(&spec.database)?
        .iceberg_snapshot(snapshot)?;
    for (name, value) in [
        ("max_rows_to_read", "1000000"),
        ("max_bytes_to_read", "268435456"),
        ("read_overflow_mode", "throw"),
        ("max_memory_usage", "536870912"),
        ("max_execution_time", "30"),
        ("timeout_overflow_mode", "throw"),
        ("max_threads", "2"),
        ("max_result_rows", "1"),
        ("result_overflow_mode", "throw"),
        ("use_query_cache", "0"),
    ] {
        query = query.setting(name, value)?;
    }
    Ok(query)
}

#[cfg(test)]
mod tests;
