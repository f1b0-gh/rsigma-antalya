//! Opt-in emergency detections on an externally sealed, contract-projected MergeTree batch.
//! The sealing host supplies trusted provenance, complete coverage and authority.
use super::{Deployment, DeploymentError};
use crate::{
    PreparedSelect,
    data::{QualifiedError, prepare_qualified_scan},
    scheduler::ScheduledInterval,
    source::{SourceError, SourceManifest, SourceSpec, SourceVersion},
};
use rsigma_data::{Contract, Report};
use rsigma_parser::SigmaCollection;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use uuid::Uuid;

pub const MAX_DOCUMENT: usize = 1 << 20;
// ClickHouse DateTime64(6) calendar in UTC, with an exclusive upper bound.
const MIN_US: i64 = -2_208_988_800_000_000;
const END_US: i64 = 10_413_792_000_000_000;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("emergency hot requires a v2 JSON-text contract on rule_payload")]
    Profile,
    #[error("expected a source, mapping, schema and implementation from trusted ingestion context")]
    Provenance,
    #[error("invalid occurrence identity, raw reference or timestamp for the declared clock")]
    Envelope,
    #[error("original JSON exceeds 1 MiB")]
    DocumentLimit,
    #[error("sealed hot coverage belongs to a different tenant")]
    TenantMismatch,
    #[error("ingestion and evaluation contracts differ")]
    ContractMismatch,
    #[error("sealed hot coverage does not cover the complete scan interval and required history")]
    Coverage,
    #[error("emergency hot requires a stateless deployment rule without registry site governance")]
    Rule,
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Qualified(#[from] QualifiedError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeBasis {
    Source,
    Ingestion,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Stream {
    pub tenant: String,
    pub source: String,
    pub time_basis: TimeBasis,
    pub mapping_sha256: String,
    pub schema_sha256: String,
    pub implementation_sha256: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    pub event_id: String,
    pub raw_ref: String,
    pub event_time_us: Option<i64>,
    pub ingested_at_us: i64,
}

fn label(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 1024 && !value.chars().any(char::is_control)
}

fn digest(value: &impl Serialize) -> Result<String, Error> {
    let hash = Sha256::digest(serde_json::to_vec(value)?);
    Ok(hash.iter().map(|byte| format!("{byte:02x}")).collect())
}

impl Envelope {
    /// Validate trusted metadata even when only a retained VARIANT reference is available.
    ///
    /// # Errors
    /// Returns [Error::Envelope] for an invalid identifier, a clock mismatch, or a
    /// timestamp outside the supported UTC calendar.
    pub fn validate(&self, time_basis: TimeBasis) -> Result<i64, Error> {
        let event_time = match (time_basis, self.event_time_us) {
            (TimeBasis::Source, Some(time)) => time,
            (TimeBasis::Ingestion, None) => self.ingested_at_us,
            _ => return Err(Error::Envelope),
        };
        if !label(&self.event_id)
            || !label(&self.raw_ref)
            || ![event_time, self.ingested_at_us]
                .iter()
                .all(|t| (MIN_US..END_US).contains(t))
        {
            return Err(Error::Envelope);
        }
        Ok(event_time)
    }
}

impl Stream {
    fn generation(&self, contract: &Contract) -> Result<String, Error> {
        if contract.json_string_column() != Some("rule_payload") {
            return Err(Error::Profile);
        }
        if !label(&self.tenant)
            || !label(&self.source)
            || [
                &self.mapping_sha256,
                &self.schema_sha256,
                &self.implementation_sha256,
            ]
            .iter()
            .any(|s| {
                s.len() != 64
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
        {
            return Err(Error::Provenance);
        }
        digest(&("emergency-hot-generation/1", self, contract.id()))
    }

    /// Prepare a JSONEachRow input row for insert.sql. Read the JSON as supplied by
    /// ingestion, independently of its envelope. Preserve whitespace and lexical spelling.
    ///
    /// # Errors
    /// Rejects malformed or oversized documents and invalid host metadata before
    /// returning a row. [Error::Data] preserves the contract projection failure.
    pub fn row(
        &self,
        contract: &Contract,
        envelope: &Envelope,
        document: &str,
    ) -> Result<Value, Error> {
        if document.len() > MAX_DOCUMENT {
            return Err(Error::DocumentLimit);
        }
        let generation = self.generation(contract)?;
        let event_time = envelope.validate(self.time_basis)?;
        let projected = contract.native_row(&contract.project_json(document.as_bytes())?)?;
        let text = projected
            .get("rule_payload")
            .and_then(Value::as_str)
            .ok_or(Error::Profile)?;
        Ok(json!({
            "tenant":self.tenant, "source":self.source, "time_basis":self.time_basis,
            "event_id":envelope.event_id, "raw_ref":envelope.raw_ref,
            "event_time_us":event_time, "ingested_at_us":envelope.ingested_at_us,
            "generation":generation, "payload":document, "rule_payload":text
        }))
    }
}

/// A host attestation. Writers must be excluded and the same table retained for recovery.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Coverage {
    pub stream: Stream,
    pub contract_id: String,
    pub database: String,
    pub table_uuid: Uuid,
    pub from_us: i64,
    pub to_us: i64,
}

/// Use the same manifest for host admission, retained recovery and preparation.
pub struct SelectedHot<'a> {
    coverage: &'a Coverage,
    contract: &'a Contract,
    source: SourceManifest,
}

impl SelectedHot<'_> {
    pub fn into_manifest(self) -> SourceManifest {
        self.source
    }

    pub fn manifest(&self) -> &SourceManifest {
        &self.source
    }
}

impl Coverage {
    /// Bind the attested ingestion generation and physical table to the contract.
    ///
    /// # Errors
    /// Returns [Error::ContractMismatch] on a changed contract, [Error::Coverage]
    /// for invalid bounds, or the specific provenance, profile or source error.
    pub fn select<'a>(&'a self, contract: &'a Contract) -> Result<SelectedHot<'a>, Error> {
        if self.contract_id != contract.id() {
            return Err(Error::ContractMismatch);
        }
        if self.from_us < MIN_US || self.to_us > END_US || self.from_us >= self.to_us {
            return Err(Error::Coverage);
        }
        let generation = self.stream.generation(contract)?;
        let columns = [
            ("tenant", "String"),
            ("source", "String"),
            ("event_id", "String"),
            ("raw_ref", "String"),
            ("time_basis", "String"),
            ("event_time", "DateTime64(6,'UTC')"),
            ("ingested_at", "DateTime64(6,'UTC')"),
            ("generation", "String"),
            ("payload", "String"),
            ("rule_payload", "String"),
        ];
        let table = SourceSpec::new(
            self.database.clone(),
            "emergency_logs".into(),
            SourceVersion::SealedHot {
                table_uuid: self.table_uuid,
            },
            columns
                .into_iter()
                .map(|(n, t)| (n.into(), t.into()))
                .collect(),
        )?;
        let source = SourceManifest::new(
            contract.dataset().into(),
            self.stream.tenant.clone(),
            "tenant".into(),
            "event_id".into(),
            "event_time".into(),
            vec![table],
        )?;
        let source = source.with_row_selection(
            digest(&("emergency-hot-coverage/1", self))?,
            BTreeMap::from([
                ("source".into(), self.stream.source.clone()),
                ("generation".into(), generation),
            ]),
        )?;
        Ok(SelectedHot {
            coverage: self,
            contract,
            source,
        })
    }
}

impl Deployment {
    /// Qualify only the deployed detection on the attested source. Retain the returned
    /// report with its bound query before ordinary LO authorization and dispatch.
    ///
    /// # Errors
    /// Tenant and coverage errors prevent preparation. Incompatibility preserves
    /// the [Report] in [QualifiedError::Incompatible], including missing fields.
    /// Unsupported target rules return [Error::Rule].
    pub fn prepare_emergency_hot(
        &self,
        hot: &SelectedHot<'_>,
        interval: ScheduledInterval,
    ) -> Result<(Report, PreparedSelect), Error> {
        let window = interval.window();
        self.validate_window(window)?;
        let coverage = hot.coverage;
        if self.tenant() != coverage.stream.tenant {
            return Err(Error::TenantMismatch);
        }
        if window.is_nanoseconds()
            || coverage.from_us > window.scan_from_micros()
            || coverage.to_us < window.to_micros()
        {
            return Err(Error::Coverage);
        }
        // The registry's trusted Normalizr site column cannot be inferred from raw JSON.
        if self.registry_binding().is_some() {
            return Err(Error::Rule);
        }
        let rule = self
            .rules
            .rules
            .iter()
            .find(|rule| rule.id.as_deref() == Some(self.rule_id()))
            .ok_or(Error::Rule)?;
        let mut selected = SigmaCollection::new();
        selected.rules.push(rule.clone());
        let qualified = prepare_qualified_scan(hot.contract, &selected, hot.manifest(), window)?;
        let [query] = qualified.queries.try_into().map_err(|_| Error::Rule)?;
        Ok((qualified.report, self.bind(query)?))
    }
}
