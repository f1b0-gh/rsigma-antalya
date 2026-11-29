#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::{
    ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion,
    ecspect::{Projection, ProjectionError, native::MetadataColumns},
};
use sha2::{Digest, Sha256};
use std::sync::Arc;
const DESCRIPTOR: &[u8] = include_bytes!("fixtures/ecspect-native/descriptor.json");
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Qualified(#[from] rsigma_antalya_runner::data::QualifiedError),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error("missing prepared native source manifest")]
    Missing,
    #[error(transparent)]
    Projection(#[from] ProjectionError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
fn columns() -> Result<Vec<(String, String)>, Error> {
    Ok(serde_json::from_slice(include_bytes!(
        "fixtures/ecspect-native/columns.json"
    ))?)
}
fn projection() -> Result<Arc<Projection>, Error> {
    Ok(Arc::new(Projection::compile_native(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &columns()?,
        MetadataColumns {
            tenant: "host_tenant",
            event_id: "host_event_id",
            timestamp: "host_time",
        },
        "payload",
    )?))
}
fn source(
    selected: Arc<Projection>,
    cols: Vec<(String, String)>,
) -> Result<SourceSpec, SourceError> {
    SourceSpec::projected(
        "fixture".into(),
        "native".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        cols,
        selected,
        "sdk:original-publication".into(),
    )
}
#[test]
fn native_sources_require_exact_retained_physical_schema() -> Result<(), Error> {
    let selected = projection()?;
    source(Arc::clone(&selected), columns()?)?;
    let mut drift = columns()?;
    for (name, ty) in &mut drift {
        if name == "process" {
            *ty = "Tuple(state Int32,value String)".into();
        }
    }
    assert!(matches!(
        source(selected, drift),
        Err(SourceError::ChangedSource)
    ));
    Ok(())
}
#[test]
fn restoring_native_sources_requires_original_projection_and_schema() -> Result<(), Error> {
    let selected = projection()?;
    let manifest = SourceManifest::new(
        "test.raw".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![source(Arc::clone(&selected), columns()?)?],
    )?;
    let collection = rsigma_parser::parse_sigma_yaml(
        "title: native host scope\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {tenant: a}, condition: s}",
    )?;
    let prepared = rsigma_antalya_runner::source::prepare_scan(
        &collection,
        &manifest,
        ScanWindow::new(0, 10, 0)?,
    )?;
    let saved = prepared
        .first()
        .and_then(|query| query.source_manifest())
        .ok_or(Error::Missing)?
        .clone();
    assert_eq!(saved["version"], 7);
    let (mut restored, _) = SourceManifest::restore(&saved)?;
    assert!(matches!(
        rsigma_antalya_runner::source::prepare_scan(
            &collection,
            &restored,
            ScanWindow::new(0, 10, 0)?
        ),
        Err(SourceError::ProjectionRequired)
    ));
    restored.bind_projection("sdk:original-publication", Arc::clone(&selected))?;
    let mut drift = saved.clone();
    drift["source"]["sources"][0]["columns"]["process"] =
        serde_json::json!("Tuple(state Int32,value String)");
    let (mut restored, _) = SourceManifest::restore(&drift)?;
    assert!(matches!(
        restored.bind_projection("sdk:original-publication", selected),
        Err(SourceError::ChangedSource)
    ));
    let mut old = saved;
    old["version"] = serde_json::json!(4);
    assert!(SourceManifest::restore(&old).is_err());
    Ok(())
}

#[test]
fn raw_native_payload_cannot_claim_a_canonical_data_contract() -> Result<(), Error> {
    let selected = projection()?;
    let source = SourceManifest::new(
        "test.raw".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![source(selected, columns()?)?],
    )?;
    let contract=rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"test.raw","logsource":{"category":"test"},"json_string_column":"payload","fields":{"Name":{"path":["process","name"],"type":"string","optional":true,"scalar_or_array":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native name\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {Name: alice}, condition: s}",
    )?;
    assert!(matches!(
        rsigma_antalya_runner::data::prepare_qualified_scan(
            &contract,
            &rules,
            &source,
            ScanWindow::new(0, 10, 0)?
        ),
        Err(rsigma_antalya_runner::data::QualifiedError::Source(
            SourceError::ProjectionMismatch
        ))
    ));
    Ok(())
}

#[test]
fn native_projection_identity_includes_host_mapping_and_physical_columns() -> Result<(), Error> {
    let original = projection()?;
    let swapped = Projection::compile_native(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &columns()?,
        MetadataColumns {
            tenant: "host_event_id",
            event_id: "host_tenant",
            timestamp: "host_time",
        },
        "payload",
    )?;
    assert_ne!(original.id(), swapped.id());
    let mut extended = columns()?;
    extended.push(("extra".into(), "String".into()));
    let with_extra = Projection::compile_native(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &extended,
        MetadataColumns {
            tenant: "host_tenant",
            event_id: "host_event_id",
            timestamp: "host_time",
        },
        "payload",
    )?;
    assert_ne!(original.id(), with_extra.id());
    Ok(())
}

#[test]
fn one_changed_native_source_cannot_partially_attach_a_shared_projection() -> Result<(), Error> {
    let selected = projection()?;
    let second = SourceSpec::projected(
        "fixture".into(),
        "native2".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(2),
        },
        columns()?,
        Arc::clone(&selected),
        "sdk:original-publication".into(),
    )?;
    let manifest = SourceManifest::new(
        "test.raw".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![source(Arc::clone(&selected), columns()?)?, second],
    )?;
    let mut saved =
        serde_json::json!({"version":7,"source":manifest,"window":ScanWindow::new(0,10,0)?});
    saved["source"]["sources"][1]["columns"]["process"] =
        serde_json::json!("Tuple(state Int32,value String)");
    let (mut restored, window) = SourceManifest::restore(&saved)?;
    assert!(matches!(
        restored.bind_projection("sdk:original-publication", selected),
        Err(SourceError::ChangedSource)
    ));
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native host scope\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {tenant: a}, condition: s}",
    )?;
    assert!(matches!(
        rsigma_antalya_runner::source::prepare_scan(&rules, &restored, window),
        Err(SourceError::ProjectionRequired)
    ));
    Ok(())
}

#[test]
fn native_contract_projection_qualifies_all_carriers_and_retains_identity() -> Result<(), Error> {
    use serde_json::json;
    for carrier in [3, 2, 1] {
        let mut spec = json!({"version":carrier,"dataset":"test.raw","logsource":{"category":"test"},"fields":{"Action":{"path":["event","action"],"type":"string","column":"Action"}}});
        if carrier == 3 {
            spec["tagged_json_column"] = json!("payload");
        }
        if carrier == 2 {
            spec["json_string_column"] = json!("payload");
        }
        let c = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let selected = Arc::new(Projection::compile_native_contract(
            DESCRIPTOR,
            Sha256::digest(DESCRIPTOR).into(),
            "ecspect-native-typed-v1",
            &columns()?,
            MetadataColumns {
                tenant: "host_tenant",
                event_id: "host_event_id",
                timestamp: "host_time",
            },
            &c,
        )?);
        assert_ne!(selected.id(), projection()?.id());
        let manifest = SourceManifest::new(
            "test.raw".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![source(Arc::clone(&selected), columns()?)?],
        )?;
        let rules = rsigma_parser::parse_sigma_yaml(
            "title: native action\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {Action: a}, condition: s}",
        )?;
        let prepared = rsigma_antalya_runner::data::prepare_qualified_scan(
            &c,
            &rules,
            &manifest,
            ScanWindow::new(0, 10, 0)?,
        )
        .inspect_err(|error| {
            let mut cause = std::error::Error::source(error);
            while let Some(error) = cause {
                eprintln!("carrier {carrier}: {error}");
                cause = error.source();
            }
        })?;
        let saved = prepared
            .queries
            .first()
            .and_then(|p| p.source_manifest())
            .ok_or(Error::Missing)?;
        let (mut restored, _) = SourceManifest::restore(saved)?;
        restored.bind_projection("sdk:original-publication", selected)?;
        rsigma_antalya_runner::data::prepare_qualified_scan(
            &c,
            &rules,
            &restored,
            ScanWindow::new(0, 10, 0)?,
        )?;
    }
    Ok(())
}

#[test]
fn immutable_native_files_bind_declared_document_metadata() -> Result<(), Error> {
    use rsigma_antalya_runner::source::ecspect::native::DocumentMetadata;
    let raw: Vec<_> = columns()?
        .into_iter()
        .filter(|(n, _)| !n.starts_with("host_"))
        .collect();
    let c=rsigma_data::Contract::from_json(br#"{"version":3,"dataset":"test.raw","tagged_json_column":"payload","fields":{"Action":{"path":["event","action"],"type":"string"}}}"#)?;
    let original = Projection::compile_native_contract(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &raw,
        DocumentMetadata {
            tenant: "a",
            event_namespace: "sdk",
            event_id_path: &["event", "id"],
            utc_timestamp_path: &["@timestamp"],
        },
        &c,
    )?;
    source(Arc::new(original), raw.clone())?;
    let other = Projection::compile_native_contract(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &raw,
        DocumentMetadata {
            tenant: "a",
            event_namespace: "sdk-other",
            event_id_path: &["event", "id"],
            utc_timestamp_path: &["@timestamp"],
        },
        &c,
    )?;
    let same = Projection::compile_native_contract(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &raw,
        DocumentMetadata {
            tenant: "a",
            event_namespace: "sdk",
            event_id_path: &["event", "id"],
            utc_timestamp_path: &["@timestamp"],
        },
        &c,
    )?;
    assert_ne!(same.id(), other.id());
    Ok(())
}
