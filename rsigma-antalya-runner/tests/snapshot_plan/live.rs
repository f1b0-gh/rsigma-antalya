//! Real catalog mutations; this does not supply LO admission or native custody.
use super::*;
use rsigma_antalya_runner::catalog::{CatalogError, retention::SnapshotState};
use std::io::Read;
#[path = "../support/catalog_fault.rs"]
mod fault;

#[derive(Debug, thiserror::Error)]
enum LiveError {
    #[error(transparent)]
    Fixture(#[from] Box<Error>),
    #[error(transparent)]
    Retention(#[from] RetentionError),
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error("fixture environment missing")]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error(transparent)]
    Fault(#[from] fault::FaultError),
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
}
impl From<Error> for LiveError {
    fn from(error: Error) -> Self {
        Self::Fixture(Box::new(error))
    }
}
fn catalogs(url: &str, token: &str) -> Result<Catalogs, LiveError> {
    Ok(Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.events_cold",
        url,
        token,
    )?])?)
}
fn plan(
    deployment: &Deployment,
    catalogs: &Catalogs,
    uuid: Uuid,
    snapshot: i64,
) -> Result<SnapshotPlan, LiveError> {
    Ok(SnapshotPlan::new(
        deployment,
        Uuid::from_u128(2),
        ScanWindow::new(20, 30, 0)?,
        catalogs,
        SnapshotInput::new("rsigma_ice", "logs.events_cold", uuid, snapshot)?,
    )?)
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture and scripts/iceberg_fixture.py"]
async fn live_conditional_mutations_restore_original_snapshot_and_reconcile_lost_replies()
-> Result<(), LiveError> {
    let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?;
    let token = std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?;
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture.into());
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let original = &metadata["initial"]["metadata"];
    let uuid = Uuid::parse_str(original["table-uuid"].as_str().ok_or(Error::Fixture)?)?;
    let snapshot = original["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(
        Some(snapshot),
        metadata["current"]["metadata"]["current-snapshot-id"].as_i64()
    );
    let deployment = deployment("tenant-a")?;
    let direct = catalogs(&url, &token)?;
    let original = plan(&deployment, &direct, uuid, snapshot)?;
    let saved = original.encode()?;
    let digest = Sha256::digest(&saved).into();
    assert_eq!(original.observe(&direct).await?, SnapshotState::Absent);
    let reply = original
        .prepare_change(&direct, Change::Acquire)?
        .send_once()
        .await?;
    assert_eq!(reply.plan_digest(), digest);
    assert_eq!(reply.change(), Change::Acquire);
    drop(original);
    let recovered = SnapshotPlan::restore(&saved, digest, &deployment, Uuid::from_u128(2))?;
    assert_eq!(recovered.snapshot_id(), snapshot);
    assert_eq!(recovered.observe(&direct).await?, SnapshotState::Retained);
    // Deliberate conflict probe in the disposable fixture, not a recovery retry.
    assert!(matches!(
        recovered
            .prepare_change(&direct, Change::Acquire)?
            .send_once()
            .await,
        Err(RetentionError::Uncertain(CatalogError::Status(
            reqwest::StatusCode::CONFLICT
        )))
    ));
    let reply = recovered
        .prepare_change(&direct, Change::Release)?
        .send_once()
        .await?;
    assert_eq!(reply.plan_digest(), digest);
    assert_eq!(reply.change(), Change::Release);
    assert_eq!(recovered.observe(&direct).await?, SnapshotState::Absent);

    // The forwarding fixture commits against the actual REST catalog, then
    // loses each reply. Its finite sequence rejects hidden replay/control I/O.
    let (proxy, server) = fault::catalog_reply_fault(
        url,
        token.clone(),
        &[
            ("POST", true),
            ("GET", false),
            ("POST", true),
            ("GET", false),
        ],
    )
    .await?;
    let proxied = catalogs(&proxy, &token)?;
    let original = plan(&deployment, &proxied, uuid, snapshot)?;
    let saved = original.encode()?;
    let digest = Sha256::digest(&saved).into();
    assert!(matches!(
        original
            .prepare_change(&proxied, Change::Acquire)?
            .send_once()
            .await,
        Err(RetentionError::Uncertain(CatalogError::Transport(_)))
    ));
    drop(original);
    let recovered = SnapshotPlan::restore(&saved, digest, &deployment, Uuid::from_u128(2))?;
    assert_eq!(recovered.observe(&proxied).await?, SnapshotState::Retained);
    assert!(matches!(
        recovered
            .prepare_change(&proxied, Change::Release)?
            .send_once()
            .await,
        Err(RetentionError::Uncertain(CatalogError::Transport(_)))
    ));
    assert_eq!(recovered.observe(&proxied).await?, SnapshotState::Absent);
    server.await??;
    Ok(())
}
