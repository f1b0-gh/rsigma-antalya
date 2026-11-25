//! Contract qualification must depend on a verified, reattached ECSpect decoder.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::{
    data::{QualifiedError, prepare_qualified_scan},
    source::{
        ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion, ecspect::Projection,
    },
};
use rsigma_data::Contract;
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Projection(#[from] rsigma_antalya_runner::source::ecspect::ProjectionError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Qualified(#[from] QualifiedError),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("missing test query")]
    Missing,
}
const DESCRIPTOR: &[u8] = include_bytes!("fixtures/ecspect-scalar/descriptor.json");
fn contract(path: &str) -> Result<Contract, Error> {
    Ok(Contract::from_json(&serde_json::to_vec(
        &serde_json::json!({
            "version":2,"dataset":"identity.events","logsource":{"category":"test"},
            "fields":{"User":{"path":["user",path],"column":"user_name","type":"string",
                "optional":true,"nullable":true,"state_column":"user_state"}}
        }),
    )?)?)
}
fn projection(contract: &Contract) -> Result<Arc<Projection>, Error> {
    Ok(Arc::new(Projection::compile_contract(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        contract,
    )?))
}
fn source(projection: Arc<Projection>) -> Result<SourceManifest, Error> {
    let raw = [
        ("tenant", "String"), ("producer", "String"), ("occurrence_id", "String"),
        ("document", "Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String), id Nullable(String)), user Tuple(name Nullable(String)))"),
        ("null_paths", "Array(String)"), ("scalar_paths", "Array(String)"), ("absent_paths", "Array(String)"),
    ].into_iter().map(|(n,t)| (n.into(),t.into())).collect();
    let hot = SourceSpec::new(
        "fixture".into(),
        "flat".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        projection.columns().to_vec(),
    )?;
    let cold = SourceSpec::projected(
        "fixture".into(),
        "raw".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(2),
            snapshot_id: 123,
        },
        raw,
        projection,
        "evidence:states".into(),
    )?;
    Ok(SourceManifest::new(
        "identity.events".into(),
        "team".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![hot, cold],
    )?)
}

#[test]
fn qualified_projection_restores_only_with_its_original_contract() -> Result<(), Error> {
    let contract = contract("name")?;
    let selected = projection(&contract)?;
    let source = source(Arc::clone(&selected))?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: user\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {User: null, 'User|exists': true}, condition: sel}",
    )?;
    let prepared = prepare_qualified_scan(&contract, &rules, &source, ScanWindow::new(0, 100, 0)?)
        .inspect_err(|error| {
            let mut cause = std::error::Error::source(error);
            while let Some(error) = cause {
                eprintln!("qualification cause: {error}");
                cause = error.source();
            }
        })?;
    let query = prepared.queries.first().ok_or(Error::Missing)?;
    let saved = query.source_manifest().ok_or(Error::Missing)?;
    let (mut restored, window) = SourceManifest::restore(saved)?;
    assert!(matches!(
        prepare_qualified_scan(&contract, &rules, &restored, window),
        Err(QualifiedError::Source(SourceError::ProjectionRequired))
    ));
    restored.bind_projection("evidence:states", Arc::clone(&selected))?;
    let replay = prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(
        query.sql(),
        replay.queries.first().ok_or(Error::Missing)?.sql()
    );
    let other = self::contract("id")?;
    assert!(prepare_qualified_scan(&other, &rules, &restored, window).is_err());
    assert!(
        restored
            .bind_projection("evidence:states", projection(&other)?)
            .is_err()
    );
    let mut remapped = saved.clone();
    remapped["version"] = serde_json::json!(6);
    remapped["source"]["sources"][1]["column_mapping"] = serde_json::json!({
        "tenant":"tenant","event_id":"event_id","ts":"ts",
        "user_name":"tenant","user_state":"user_state"
    });
    let (mut redirected, window) = SourceManifest::restore(&remapped)?;
    redirected.bind_projection("evidence:states", selected)?;
    assert!(matches!(
        prepare_qualified_scan(&contract, &rules, &redirected, window),
        Err(QualifiedError::Source(SourceError::ProjectionMismatch))
    ));
    Ok(())
}

#[test]
fn declared_scalar_type_must_match_the_ecspect_layout() -> Result<(), Error> {
    let wrong = Contract::from_json(br#"{"version":2,"dataset":"identity.events","fields":{"User":{"path":["user","name"],"column":"user_name","type":"int64","optional":true,"nullable":true,"state_column":"user_state"}}}"#)?;
    assert!(projection(&wrong).is_err());
    Ok(())
}
