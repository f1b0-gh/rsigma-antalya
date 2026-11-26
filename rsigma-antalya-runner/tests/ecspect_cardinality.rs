//! Retained SDK scalar/list wrappers preserve logical cardinality.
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
fn retained_cardinality_accepts_scalars_lists_and_wrapped_members() -> Result<(), Error> {
    for (layout, shape) in [
        (
            json!({"type":"list","scalar_or_list":true,"items":{"type":"string"}}),
            json!({"type":"string","scalar_or_array":true,"element_nullable":true}),
        ),
        (
            json!({"type":"list","scalar_or_list":true,"items":{"type":"int64"}}),
            json!({"type":"int64"}),
        ),
        (
            json!({"type":"string"}),
            json!({"type":"string","scalar_or_array":true}),
        ),
        (
            json!({"type":"list","items":{"type":"bool"}}),
            json!({"type":"bool","scalar_or_array":true}),
        ),
        (
            json!({"type":"tuple","items":[{"type":"string"}]}),
            json!({"type":"string","scalar_or_array":true}),
        ),
        (
            json!({"type":"list","items":{"type":"list","scalar_or_list":true,"items":{"type":"string"}}}),
            json!({"type":"array","items":{"type":"string","scalar_or_array":true,"element_nullable":true}}),
        ),
        (
            json!({"type":"list","scalar_or_list":true,"items":{"type":"object","properties":{"name":{"type":"string"},"tags":{"type":"list","scalar_or_list":true,"items":{"type":"string"}}}}}),
            json!({"type":"object","scalar_or_array":true,"properties":{"name":{"type":"string"},"tags":{"type":"string","scalar_or_array":true}}}),
        ),
    ] {
        assert!(compile(layout, shape)?.select("fixture", "raw")?.len() < 128 * 1024);
    }
    Ok(())
}

#[test]
fn retained_cardinality_refuses_malformed_or_ambiguous_wrappers() -> Result<(), Error> {
    for layout in [
        json!({"type":"list","scalar_or_list":"true","items":{"type":"string"}}),
        json!({"type":"list","scalar_or_list":1,"items":{"type":"string"}}),
        json!({"type":"list","scalar_or_list":true,"items":{"type":"list","items":{"type":"string"}}}),
        json!({"type":"list","scalar_or_list":true,"items":{"type":"tuple","items":[{"type":"string"}]}}),
    ] {
        assert!(matches!(
            compile(layout, json!({"type":"string","scalar_or_array":true})),
            Err(Error::Projection(ProjectionError::Field))
        ));
    }
    Ok(())
}
