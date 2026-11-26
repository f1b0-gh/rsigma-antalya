//! Retained SDK positional tuples must project into the canonical tuple carrier.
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
fn retained_tuple_projection_accepts_fixed_slots_short_values_and_tails() -> Result<(), Error> {
    for (layout, shape) in [
        (
            json!({"type":"tuple","items":[]}),
            json!({"type":"tuple","elements":[]}),
        ),
        (
            json!({"type":"tuple","items":[{"type":"string"},{"type":"int64"}]}),
            json!({"type":"tuple","elements":[{"type":"string","nullable":true},{"type":"int64"}]}),
        ),
        (
            json!({"type":"tuple","items":[{"type":"int64"},{"type":"string"}]}),
            json!({"type":"tuple","elements":[{"type":"int64"}]}),
        ),
        (
            json!({"type":"tuple","items":[{"type":"string"}],"tail":{"type":"bool"}}),
            json!({"type":"tuple","elements":[{"type":"string"},{"type":"bool"},{"type":"bool","nullable":true}]}),
        ),
        (
            json!({"type":"list","items":{"type":"tuple","items":[{"type":"list","items":{"type":"int64"}}]}}),
            json!({"type":"array","items":{"type":"tuple","nullable":true,"elements":[{"type":"array","items":{"type":"int64","nullable":true}}]}}),
        ),
    ] {
        let selected = compile(layout, shape)?;
        assert_eq!(
            selected.columns().last(),
            Some(&("payload".into(), "String".into()))
        );
        assert!(selected.select("fixture", "raw")?.len() < 128 * 1024);
    }
    Ok(())
}

#[test]
fn retained_sequences_allow_physical_and_logical_representations_to_differ() -> Result<(), Error> {
    for (layout, shape) in [
        (
            json!({"type":"tuple","items":[{"type":"int64"},{"type":"int64"}],"tail":{"type":"int64"}}),
            json!({"type":"array","items":{"type":"int64","nullable":true}}),
        ),
        (
            json!({"type":"tuple","items":[],"tail":{"type":"string"}}),
            json!({"type":"string","array":true,"element_nullable":true}),
        ),
        (
            json!({"type":"tuple","items":[]}),
            json!({"type":"array","items":{"type":"bool"}}),
        ),
        (
            json!({"type":"list","items":{"type":"int64"}}),
            json!({"type":"tuple","elements":[{"type":"int64"},{"type":"int64","nullable":true}]}),
        ),
        (
            json!({"type":"list","items":{"type":"string"}}),
            json!({"type":"tuple","elements":[]}),
        ),
    ] {
        let selected = compile(layout, shape)?;
        assert!(selected.select("fixture", "raw")?.len() < 128 * 1024);
    }
    Ok(())
}

#[test]
fn retained_empty_tuple_requires_a_supported_list_item_descriptor() {
    for layout in [
        json!({"type":"list"}),
        json!({"type":"list","items":{"type":"unknown"}}),
    ] {
        assert!(matches!(
            compile(layout, json!({"type":"tuple","elements":[]})),
            Err(Error::Projection(ProjectionError::Field))
        ));
    }
}

#[test]
fn retained_wide_tuple_is_refused_with_a_typed_budget_error() {
    let layout = json!({"type":"tuple","items":vec![json!({"type":"int64"});65_000]});
    assert!(matches!(
        compile(layout, json!({"type":"array","items":{"type":"int64"}})),
        Err(Error::Projection(ProjectionError::Limit))
    ));
}
