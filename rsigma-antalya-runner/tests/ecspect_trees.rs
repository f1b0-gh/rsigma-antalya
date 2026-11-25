//! Original SDK trees must retain their logical values through SQL projection.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::{Projection, ProjectionError};
use rsigma_data::Contract;
use serde_json::Value;
use sha2::{Digest, Sha256};

#[allow(dead_code)]
#[path = "support/ecspect_tuples.rs"]
mod oracle;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Oracle(#[from] oracle::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Projection(#[from] ProjectionError),
}

#[test]
fn original_trees_have_canonical_projection_oracles() -> Result<(), Error> {
    let contract = Contract::from_json(include_bytes!("fixtures/ecspect-trees/contract.json"))?;
    for bytes in [
        include_bytes!("fixtures/ecspect-trees/unpooled/events.json").as_slice(),
        include_bytes!("fixtures/ecspect-trees/pooled/events.json").as_slice(),
    ] {
        let events: Vec<Value> = serde_json::from_slice(bytes)?;
        assert_eq!(events.len(), 8);
        for event in events {
            contract.native_row(&contract.project(&event["document"])?)?;
        }
    }
    Ok(())
}

#[test]
fn retained_unpooled_trees_compile() -> Result<(), Error> {
    let bytes = include_bytes!("fixtures/ecspect-trees/unpooled/descriptor.json");
    let contract = Contract::from_json(include_bytes!("fixtures/ecspect-trees/contract.json"))?;
    Projection::compile_contract(bytes, Sha256::digest(bytes).into(), &contract)?;
    Ok(())
}

#[test]
fn retained_pooled_trees_compile() -> Result<(), Error> {
    let bytes = include_bytes!("fixtures/ecspect-trees/pooled/descriptor.json");
    let contract = Contract::from_json(include_bytes!("fixtures/ecspect-trees/contract.json"))?;
    Projection::compile_contract(bytes, Sha256::digest(bytes).into(), &contract)?;
    Ok(())
}

#[test]
fn tree_rules_have_exact_detection_and_correlation_oracles() -> Result<(), Error> {
    for appended in [false, true] {
        let expected = oracle::expected_for(
            include_bytes!("fixtures/ecspect-trees/contract.json"),
            include_str!("fixtures/ecspect-trees/rules.yml"),
            include_bytes!("fixtures/ecspect-trees/pooled/events.json"),
            6,
            appended,
        )?;
        assert_eq!(
            expected.get("65000003-3333-4333-8333-333333333333"),
            Some(&vec![if appended { "2" } else { "1" }.to_owned()])
        );
        assert_eq!(
            expected
                .get("65000002-3333-4333-8333-333333333333")
                .map(Vec::len),
            Some(if appended { 2 } else { 1 })
        );
    }
    Ok(())
}
