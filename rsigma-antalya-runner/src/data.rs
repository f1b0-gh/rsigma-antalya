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
