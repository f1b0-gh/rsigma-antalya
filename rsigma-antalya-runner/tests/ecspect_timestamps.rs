//! Retained timestamp companions preserve original strings and exact clock precision.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::{Field, Projection, ProjectionError};
use rsigma_data::Contract;
use sha2::{Digest, Sha256};
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Projection(#[from] ProjectionError),
}
#[test]
fn retained_timestamp_fields_and_clocks_compile() -> Result<(), Error> {
    for descriptor in [
        include_bytes!("fixtures/ecspect-timestamps/fields/descriptor.json").as_slice(),
        include_bytes!("fixtures/ecspect-timestamps/clock/descriptor.json").as_slice(),
    ] {
        for contract in [
            include_bytes!("fixtures/ecspect-timestamps/flat-contract.json").as_slice(),
            include_bytes!("fixtures/ecspect-timestamps/tagged-contract.json").as_slice(),
        ] {
            let contract = Contract::from_json(contract)?;
            Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
        }
        Projection::compile(
            descriptor,
            Sha256::digest(descriptor).into(),
            &[Field {
                path: &["when"],
                name: "when",
            }],
        )?;
    }
    Ok(())
}

#[test]
fn retained_timestamp_nested_values_match_canonical_contract() -> Result<(), Error> {
    let descriptor = include_bytes!("fixtures/ecspect-timestamps/nested/descriptor.json");
    let contract = Contract::from_json(include_bytes!(
        "fixtures/ecspect-timestamps/nested-contract.json"
    ))?;
    Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
    let events: Vec<serde_json::Value> = serde_json::from_slice(include_bytes!(
        "fixtures/ecspect-timestamps/nested/events.json"
    ))?;
    assert_eq!(events.len(), 10);
    for event in events {
        contract.native_row(&contract.project(&event["document"])?)?;
    }
    Ok(())
}
