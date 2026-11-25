//! Native payload reconstruction is separate from original-file SDK admission.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::native::Decoder;
use sha2::{Digest, Sha256};

const DESCRIPTOR: &[u8] = include_bytes!("fixtures/ecspect-native/descriptor.json");

#[test]
fn actual_sdk_descriptor_compiles_without_losing_numeric_tokens()
-> Result<(), rsigma_antalya_runner::source::ecspect::ProjectionError> {
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    assert_eq!(decoder.dataset(), "test.raw");
    assert_eq!(
        decoder.columns(),
        [
            "@timestamp",
            "container",
            "dns",
            "entity",
            "event",
            "process"
        ]
    );
    let sql = decoder.expression();
    assert!(sql.contains("token"));
    assert!(!sql.contains("toFloat64"));
    assert!(sql.len() < 128 * 1024);
    Ok(())
}

#[test]
fn a_literal_constraint_retains_the_complete_flattened_owner()
-> Result<(), rsigma_antalya_runner::source::ecspect::ProjectionError> {
    let bytes = br#"{"format":"ecspect-native-dataset-descriptor-v1","dataset":"test.raw","fields":{"dll.pe.go_imports.known":{"native_type":"keyword","cardinality":"scalar","boundary":"leaf","literal_parent":true,"representations":["native"]}}}"#;
    let decoder = Decoder::compile(bytes, Sha256::digest(bytes).into())?;
    assert_eq!(decoder.columns(), ["dll"]);
    assert!(!decoder.expression().contains("'known'"));
    Ok(())
}

#[test]
fn actual_sdk_date_geo_and_dictionary_representations_compile()
-> Result<(), rsigma_antalya_runner::source::ecspect::ProjectionError> {
    let bytes = include_bytes!("fixtures/ecspect-native/representations/descriptor.json");
    let decoder = Decoder::compile(bytes, Sha256::digest(bytes).into())?;
    assert!(decoder.columns().iter().any(|c| c == "dll"));
    Ok(())
}

#[test]
fn identity_and_mapping_failures_are_typed_and_preserve_json_causes() {
    use rsigma_antalya_runner::source::ecspect::ProjectionError;
    use std::error::Error;
    assert!(matches!(
        Decoder::compile(DESCRIPTOR, [0; 32]),
        Err(ProjectionError::Identity)
    ));
    let broken = b"{";
    match Decoder::compile(broken, Sha256::digest(broken).into()) {
        Err(error @ ProjectionError::Json(_)) => assert!(error.source().is_some()),
        _ => panic!("malformed descriptor must retain the JSON cause"),
    }
    let unsupported = br#"{"format":"ecspect-native-dataset-descriptor-v1","dataset":"test.raw","fields":{"field":{"native_type":"object","cardinality":"scalar","boundary":"leaf","literal_parent":false,"representations":["native"]}}}"#;
    assert!(matches!(
        Decoder::compile(unsupported, Sha256::digest(unsupported).into()),
        Err(ProjectionError::Descriptor)
    ));
    let crossing = br#"{"format":"ecspect-native-dataset-descriptor-v1","dataset":"test.raw","fields":{"field":{"native_type":"keyword","cardinality":"scalar","boundary":"leaf","literal_parent":false,"representations":["native"]},"field.child":{"native_type":"keyword","cardinality":"scalar","boundary":"leaf","literal_parent":false,"representations":["native"]}}}"#;
    assert!(matches!(
        Decoder::compile(crossing, Sha256::digest(crossing).into()),
        Err(ProjectionError::Descriptor)
    ));
}
