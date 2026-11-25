//! Retained physical numeric types follow canonical original-value semantics.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::{Projection, ProjectionError};
use rsigma_data::Contract;
use serde_json::{Value, json};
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

fn compile(layout: Value, shape: Value) -> Result<Projection, Error> {
    let mut descriptor: Value =
        serde_json::from_slice(include_bytes!("fixtures/ecspect-scalar/descriptor.json"))?;
    descriptor["layout"]["properties"]["tuple"] = layout;
    let descriptor = serde_json::to_vec(&descriptor)?;
    let mut field = shape;
    field["path"] = json!(["tuple"]);
    field["optional"] = json!(true);
    field["nullable"] = json!(true);
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":field}
    }))?)?;
    Ok(Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        &contract,
    )?)
}

#[test]
fn retained_numeric_supports_number_and_checked_integer_domains() -> Result<(), Error> {
    for physical in ["int64", "uint64", "uint64_decimal", "float64"] {
        assert!(
            compile(json!({"type":physical}), json!({"type":"number"}))?
                .select("fixture", "raw")?
                .len()
                < 128 * 1024
        );
    }
    for (physical, logical) in [
        ("int64", "uint64"),
        ("uint64", "int64"),
        ("uint64_decimal", "int64"),
    ] {
        compile(json!({"type":physical}), json!({"type":logical}))?;
    }
    Ok(())
}

#[test]
fn retained_numeric_refuses_coercions_from_strings_bools_and_floats() -> Result<(), Error> {
    for (physical, logical) in [
        ("string", "number"),
        ("bool", "number"),
        ("float64", "int64"),
        ("float64", "uint64"),
        ("int64", "float64"),
        ("uint64", "float64"),
    ] {
        assert!(matches!(
            compile(json!({"type":physical}), json!({"type":logical})),
            Err(Error::Projection(ProjectionError::Field))
        ));
    }
    Ok(())
}
