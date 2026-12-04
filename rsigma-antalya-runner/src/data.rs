//! Opt-in schema and rule applicability check before ordinary bounded preparation.
//! The host supplies authoritative source metadata and retains the returned report
//! with execution evidence. This gate does not replace source binding or row checks.
use crate::{PreparedSelect, prepare};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
pub use rsigma_data::{Contract, Report};
use rsigma_parser::SigmaCollection;
use std::collections::BTreeMap;

#[derive(Debug, thiserror::Error)]
pub enum QualifiedError {
    #[error("invalid data contract or qualification input")]
    Contract(#[from] rsigma_data::Error),
    #[error("rules are incompatible with the declared data contract")]
    Incompatible(Box<Report>),
    #[error("qualified rule preparation failed")]
    Preparation(#[from] crate::Error),
    #[error("qualified frozen-source preparation failed")]
    Source(#[from] crate::source::SourceError),
}
#[derive(Debug)]
pub struct QualifiedPreparation {
    pub report: Report,
    pub queries: Vec<PreparedSelect>,
}
/// Use the exact mapped rules/backend returned by qualification. Failed
/// qualification never produces prepared SQL. Existing preparation constraints,
/// clocks, identities, settings and authorization requirements still apply.
pub fn prepare_qualified(
    contract: &Contract,
    collection: &SigmaCollection,
    columns: &BTreeMap<String, String>,
    backend: ClickHouseBackend,
    host_settings: BTreeMap<String, String>,
) -> Result<QualifiedPreparation, QualifiedError> {
    let qualified = rsigma_data::qualify(contract, collection, columns, backend)?;
    let report = qualified.report().clone();
    let (mapped, backend) = qualified
        .into_executable()
        .map_err(|report| QualifiedError::Incompatible(Box::new(report)))?;
    let queries = prepare(&mapped, backend, host_settings)?;
    Ok(QualifiedPreparation { report, queries })
}

/// Qualify against the source's actual normalized schema, then retain the same
/// immutable source/snapshot binding as ordinary scans. JSON payloads must be
/// required String or tagged JSON in every input, according to the contract;
/// ECSpect-derived payloads require a separate adapter. Literal per-source
/// column mappings are applied before these checks. Bound contract-aware ECSpect
/// projections compiled against this contract preserve explicit presence states.
pub fn prepare_qualified_scan(
    contract: &Contract,
    collection: &SigmaCollection,
    source: &crate::source::SourceManifest,
    window: crate::source::ScanWindow,
) -> Result<QualifiedPreparation, QualifiedError> {
    prepare_qualified_scan_with_output(
        contract,
        collection,
        source,
        window,
        crate::CorrelationOutput::WindowAggregates,
        None,
    )
}

/// Qualified event replay retains the same source/contract evidence and requires
/// an explicit history origin, including for sliding and tumbling roots.
pub fn prepare_qualified_scan_events(
    contract: &Contract,
    collection: &SigmaCollection,
    source: &crate::source::SourceManifest,
    window: crate::source::ScanWindow,
) -> Result<QualifiedPreparation, QualifiedError> {
    prepare_qualified_scan_with_output(
        contract,
        collection,
        source,
        window,
        crate::CorrelationOutput::Events,
        None,
    )
}

/// Qualify event replay with a separately retained original JSON-text column.
/// The declared physical field must be exact String in every source; lossy
/// tagged carriers cannot stand in for original bytes.
pub fn prepare_qualified_scan_events_with_originals(
    contract: &Contract,
    collection: &SigmaCollection,
    source: &crate::source::SourceManifest,
    window: crate::source::ScanWindow,
    original_event_column: &str,
) -> Result<QualifiedPreparation, QualifiedError> {
    prepare_qualified_scan_with_output(
        contract,
        collection,
        source,
        window,
        crate::CorrelationOutput::Events,
        Some(original_event_column),
    )
}

fn prepare_qualified_scan_with_output(
    contract: &Contract,
    collection: &SigmaCollection,
    source: &crate::source::SourceManifest,
    window: crate::source::ScanWindow,
    output: crate::CorrelationOutput,
    original_event_column: Option<&str>,
) -> Result<QualifiedPreparation, QualifiedError> {
    if source.dataset() != contract.dataset() {
        return Err(crate::source::SourceError::Schema.into());
    }
    let payload = contract
        .json_string_column()
        .map(crate::source::ContractPayload::Text)
        .or_else(|| {
            contract
                .tagged_json_column()
                .map(crate::source::ContractPayload::Tagged)
        });
    let (mut backend, mut columns) = source.contract_backend(payload, Some(contract))?;
    if let Some(column) = original_event_column {
        source.validate_original_column(column)?;
        columns.insert(column.into(), "String".into());
    }
    backend.correlation_event_field = original_event_column.map(str::to_owned);
    if window.is_nanoseconds() {
        backend.as_of_unix_nanos = Some(window.as_of_ticks());
    } else {
        backend.as_of_unix_micros = Some(window.as_of_ticks());
    }
    let qualified = match output {
        crate::CorrelationOutput::WindowAggregates => {
            rsigma_data::qualify(contract, collection, &columns, backend)?
        }
        crate::CorrelationOutput::Events => {
            rsigma_data::qualify_events(contract, collection, &columns, backend)?
        }
    };
    let report = qualified.report().clone();
    let (mapped, backend) = qualified
        .into_executable()
        .map_err(|report| QualifiedError::Incompatible(Box::new(report)))?;
    let queries =
        crate::source::prepare_scan_backend_with_output(&mapped, source, window, backend, output)?;
    Ok(QualifiedPreparation { report, queries })
}
