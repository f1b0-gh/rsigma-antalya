use super::*;

#[derive(Debug, thiserror::Error)]
pub(crate) enum PlanningTestError {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Catalog(#[from] crate::catalog::CatalogError),
}

pub(super) fn check_proof_replay(
    mut source: SourceManifest,
    proof: Arc<identity::SnapshotIdentityProof>,
) -> Result<(), PlanningTestError> {
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}",
    )?;
    let window = ScanWindow::new(2, 10, 1)?;
    let draft = |source: &SourceManifest| {
        prepare_scan(&rules, source, window)?
            .pop()
            .ok_or(SourceError::Schema)
    };
    let baseline = draft(&source)?;
    source.identity_proof = Some(proof);
    let specialized = draft(&source)?;
    assert!(specialized.sql().starts_with("WITH __rsigma_input AS"));
    assert!(specialized.parameters() == baseline.parameters());
    assert_eq!(specialized.settings(), baseline.settings());
    assert_eq!(specialized.source_manifest(), baseline.source_manifest());
    assert_eq!(specialized.source_id(), baseline.source_id());
    let saved = specialized.source_manifest().ok_or(SourceError::Manifest)?;
    let (restored, restored_window) = SourceManifest::restore(saved)?;
    assert!(restored_window == window);
    assert_eq!(draft(&restored)?.sql(), baseline.sql());
    let mut forged = saved.clone();
    forged["source"]["identity_proof"] = true.into();
    assert!(matches!(
        SourceManifest::restore(&forged),
        Err(SourceError::Manifest) | Err(SourceError::Json(_))
    ));

    let mut qualified = ClickHouseBackend::new();
    qualified.canonical_field_refs = true;
    let qualified = prepare_scan_backend(&rules, &source, window, qualified)?
        .pop()
        .ok_or(SourceError::Schema)?;
    assert!(qualified.sql().starts_with("WITH __rsigma_raw AS"));
    let swarm = source.with_swarm("workers".into())?;
    assert!(draft(&swarm)?.sql().starts_with("WITH __rsigma_raw AS"));
    Ok(())
}
