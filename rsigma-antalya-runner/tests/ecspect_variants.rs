//! Retained SDK variants must be probed as original values by the data contract.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::{Projection, ProjectionError};
use rsigma_data::Contract;
use serde_json::json;
use sha2::{Digest, Sha256};
// This fixture uses the shared oracle with its own descriptor and rules.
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
fn variant_rules_have_exact_detection_and_correlation_oracles() -> Result<(), Error> {
    for appended in [false, true] {
        let expected = oracle::expected_for(
            include_bytes!("fixtures/ecspect-variants/contract.json"),
            include_str!("fixtures/ecspect-variants/rules.yml"),
            include_bytes!("fixtures/ecspect-variants/events.json"),
            7,
            appended,
        )?;
        assert_eq!(
            expected.get("64000003-3333-4333-8333-333333333333"),
            Some(&vec![if appended { "2" } else { "1" }.to_owned()])
        );
        assert_eq!(
            expected
                .get("64000002-3333-4333-8333-333333333333")
                .map(Vec::len),
            Some(if appended { 2 } else { 1 })
        );
    }
    Ok(())
}

#[test]
fn retained_variants_compile_with_original_value_union_selection() -> Result<(), Error> {
    let descriptor = include_bytes!("fixtures/ecspect-variants/descriptor.json");
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["compact"],"type":"union","optional":true,"nullable":true,
            "alternatives":[{"type":"string"},{"type":"bool"},{"type":"number"}]
        }}
    }))?)?;
    let projection =
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
    assert!(projection.select("fixture", "raw")?.len() < 128 * 1024);
    Ok(())
}

#[test]
fn unselected_variant_does_not_force_reconstruction_of_unrelated_layouts() -> Result<(), Error> {
    let mut descriptor: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/ecspect-variants/descriptor.json"))?;
    descriptor["layout"]["properties"]["unselected_tree"] =
        json!({"type":"tree","unsigned":"uint64"});
    let descriptor = serde_json::to_vec(&descriptor)?;
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"User":{
            "path":["user","id"],"type":"string"
        }}
    }))?)?;
    Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    Ok(())
}

#[test]
fn retained_variant_arm_identity_is_authenticated() -> Result<(), Error> {
    let mut descriptor: serde_json::Value =
        serde_json::from_slice(include_bytes!("fixtures/ecspect-variants/descriptor.json"))?;
    descriptor["layout"]["properties"]["compact"]["arms"] = json!({"v_invalid":{"type":"string"}});
    let descriptor = serde_json::to_vec(&descriptor)?;
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["compact"],"type":"string","optional":true,"nullable":true
        }}
    }))?)?;
    assert!(matches!(
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract),
        Err(ProjectionError::Descriptor)
    ));
    Ok(())
}

#[test]
fn retained_structural_variants_compile_with_union_probing() -> Result<(), Error> {
    let descriptor = include_bytes!("fixtures/ecspect-variants/descriptor.json");
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["complex"],"type":"union","optional":true,"nullable":true,
            "alternatives":[
                {"type":"string"},
                {"type":"object","properties":{"name":{"type":"string","optional":true},"score":{"type":"int64","optional":true}}},
                {"type":"array","items":{"type":"string","nullable":true}},
                {"type":"tuple","elements":[{"type":"int64","nullable":true},{"type":"string"}]}
            ]
        }}
    }))?)?;
    Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
    Ok(())
}
