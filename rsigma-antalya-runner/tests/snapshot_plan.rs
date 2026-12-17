#![deny(clippy::unwrap_used, clippy::expect_used)]
#![forbid(unsafe_code)]
use rsigma_antalya_runner::{
    catalog::{
        CatalogTarget, Catalogs,
        retention::{Change, MAX_PLAN_BYTES, RetentionError, SnapshotInput, SnapshotPlan},
    },
    deployment::{Deployment, DeploymentConfig},
    source::ScanWindow,
};
use sha2::{Digest, Sha256};
use uuid::Uuid;
#[cfg(feature = "lo-test")]
#[path = "snapshot_plan/dispatch.rs"]
mod dispatch;
#[cfg(feature = "lo-test")]
#[path = "snapshot_plan/gnap.rs"]
mod gnap;
#[path = "snapshot_plan/live.rs"]
mod live;
#[cfg(feature = "lo-test")]
#[path = "snapshot_plan/lo.rs"]
mod lo;
#[path = "snapshot_plan/mutation.rs"]
mod mutation;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[cfg(feature = "lo-test")]
    #[error(transparent)]
    Dispatch(#[from] rsigma_antalya_lo::retention::DispatchError),
    #[cfg(feature = "lo-test")]
    #[error("GNAP preparation failed")]
    Gnap(#[from] lo_gnap_client::Error),
    #[cfg(feature = "lo-test")]
    #[error("application key fixture failed")]
    AppKey(#[from] lo_appkey::Error),
    #[cfg(feature = "lo-test")]
    #[error("LO source intake failed")]
    Lo(#[from] rsigma_antalya_lo::Error),
    #[cfg(feature = "lo-test")]
    #[error("LO engine failed")]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Retention(#[from] RetentionError),
    #[error(transparent)]
    Catalog(#[from] rsigma_antalya_runner::catalog::CatalogError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("invalid test request")]
    Fixture,
}

#[tokio::test]
async fn observations_bind_original_reference_and_distinguish_absence_from_drift()
-> Result<(), Error> {
    use rsigma_antalya_runner::catalog::{CatalogError, retention::SnapshotState};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let catalogs = catalogs(
        &format!("http://{}/v1/tables/events", listener.local_addr()?),
        "fixture",
    )?;
    let plan = plan(&deployment("tenant-a")?, &catalogs)?;
    let tag = plan.tag().to_owned();
    let absent = serde_json::json!({"metadata":{"format-version":2,"table-uuid":plan.table_uuid(),"snapshots":[{"snapshot-id":42}],"refs":{}}});
    let mut retained = absent.clone();
    retained["metadata"]["refs"][&tag] =
        serde_json::json!({"snapshot-id":42,"type":"tag","max-ref-age-ms":i64::MAX});
    let mut collected = absent.clone();
    collected["metadata"]["snapshots"] = serde_json::json!([]);
    let mut changed = retained.clone();
    changed["metadata"]["refs"][&tag]["snapshot-id"] = serde_json::json!(43);
    let server = tokio::spawn(async move {
        for document in [absent, retained, collected, changed] {
            let (mut stream, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                let mut buffer = [0_u8; 512];
                let count = stream.read(&mut buffer).await?;
                if count == 0 || request.len() + count > 4096 {
                    return Err(Error::Fixture);
                }
                request.extend_from_slice(buffer.get(..count).ok_or(Error::Fixture)?);
            }
            if !request.starts_with(b"GET /v1/tables/events ") {
                return Err(Error::Fixture);
            }
            let bytes = serde_json::to_vec(&document)?;
            stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",bytes.len()).as_bytes()).await?;
            stream.write_all(&bytes).await?;
        }
        Ok::<(), Error>(())
    });
    assert_eq!(plan.observe(&catalogs).await?, SnapshotState::Absent);
    assert_eq!(plan.observe(&catalogs).await?, SnapshotState::Retained);
    assert_eq!(plan.observe(&catalogs).await?, SnapshotState::Absent);
    assert!(matches!(
        plan.observe(&catalogs).await,
        Err(RetentionError::Catalog(CatalogError::ReferenceChanged))
    ));
    server.await??;
    Ok(())
}
fn deployment(tenant: &str) -> Result<Deployment, Error> {
    Ok(Deployment::compile(
        DeploymentConfig {
            tenant: tenant.into(),
            stream: "events".into(),
            release: "v1".into(),
            rule_id: "49f487da-7466-4025-9ee0-55ac847e418c".into(),
            compiler: [7; 32],
            origin: 0,
            cadence: 10,
            allowed_lateness: 0,
            page_limit: 2,
            session_history: None,
        },
        "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}",
    )?)
}
fn catalogs(url: &str, token: &str) -> Result<Catalogs, Error> {
    Ok(Catalogs::new(vec![CatalogTarget::new(
        "ice",
        "security.events",
        url,
        token,
    )?])?)
}
fn plan(deployment: &Deployment, catalogs: &Catalogs) -> Result<SnapshotPlan, Error> {
    Ok(SnapshotPlan::new(
        deployment,
        Uuid::from_u128(2),
        ScanWindow::new(20, 30, 0)?,
        catalogs,
        SnapshotInput::new("ice", "security.events", Uuid::from_u128(1), 42)?,
    )?)
}
fn body(request: &reqwest::Request) -> Result<serde_json::Value, Error> {
    Ok(serde_json::from_slice(
        request
            .body()
            .and_then(|b| b.as_bytes())
            .ok_or(Error::Fixture)?,
    )?)
}

#[test]
fn restored_plan_keeps_original_tag_route_and_conditional_updates() -> Result<(), Error> {
    let deployment = deployment("tenant-a")?;
    // A non-routable endpoint establishes that preparation performs no I/O.
    let first = catalogs(
        "http://127.0.0.1:1/v1/namespaces/security/tables/events",
        "old-secret",
    )?;
    let original = plan(&deployment, &first)?;
    let bytes = original.encode()?;
    assert!(bytes.len() <= MAX_PLAN_BYTES);
    assert!(!String::from_utf8_lossy(&bytes).contains("secret"));
    let restored = SnapshotPlan::restore(
        &bytes,
        Sha256::digest(&bytes).into(),
        &deployment,
        Uuid::from_u128(2),
    )?;
    assert_eq!(original.tag(), restored.tag());
    assert_eq!(original.encode()?, restored.encode()?);
    let fresh = catalogs(
        "http://127.0.0.1:1/v1/namespaces/security/tables/events",
        "fresh-secret",
    )?;
    let acquire = restored.prepare_change(&fresh, Change::Acquire)?;
    let release = restored.prepare_change(&fresh, Change::Release)?;
    assert_eq!(acquire.method(), reqwest::Method::POST);
    assert_eq!(acquire.url(), release.url());
    assert_eq!(
        acquire.headers().get(reqwest::header::AUTHORIZATION),
        Some(&reqwest::header::HeaderValue::from_static(
            "Bearer fresh-secret"
        ))
    );
    assert!(!format!("{acquire:?}").contains("fresh-secret"));
    assert!(
        acquire
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .is_some_and(|h| h.is_sensitive())
    );
    let common = serde_json::json!({"type":"assert-table-uuid", "uuid":Uuid::from_u128(1)});
    assert_eq!(
        body(&acquire)?,
        serde_json::json!({
            "requirements":[common, {"type":"assert-ref-snapshot-id","ref":restored.tag(),"snapshot-id":null}],
            "updates":[{"action":"set-snapshot-ref","ref-name":restored.tag(),"type":"tag","snapshot-id":42,"max-ref-age-ms":i64::MAX}]
        })
    );
    assert_eq!(
        body(&release)?,
        serde_json::json!({
            "requirements":[common, {"type":"assert-ref-snapshot-id","ref":restored.tag(),"snapshot-id":42}],
            "updates":[{"action":"remove-snapshot-ref","ref-name":restored.tag()}]
        })
    );
    let moved = catalogs(
        "http://127.0.0.1:1/v1/namespaces/security/tables/replacement",
        "fresh-secret",
    )?;
    assert!(matches!(
        restored.prepare_change(&moved, Change::Acquire),
        Err(RetentionError::Mismatch)
    ));
    assert_ne!(plan(&deployment, &fresh)?.tag(), restored.tag());
    Ok(())
}

#[test]
fn restoration_refuses_changed_scope_bytes_and_unbounded_input() -> Result<(), Error> {
    let deployed = deployment("tenant-a")?;
    let catalogs = catalogs("http://127.0.0.1:1/v1/tables/events", "secret")?;
    let original = plan(&deployed, &catalogs)?;
    let bytes = original.encode()?;
    let digest = Sha256::digest(&bytes).into();
    assert!(matches!(
        SnapshotPlan::restore(&bytes, digest, &deployment("other")?, Uuid::from_u128(2)),
        Err(RetentionError::Mismatch)
    ));
    assert!(matches!(
        SnapshotPlan::restore(&bytes, digest, &deployed, Uuid::from_u128(3)),
        Err(RetentionError::Mismatch)
    ));
    assert!(matches!(
        SnapshotPlan::restore(&bytes, [0; 32], &deployed, Uuid::from_u128(2)),
        Err(RetentionError::Mismatch)
    ));
    assert!(matches!(
        SnapshotPlan::restore(
            &vec![b' '; MAX_PLAN_BYTES + 1],
            [0; 32],
            &deployed,
            Uuid::from_u128(2)
        ),
        Err(RetentionError::Limit)
    ));
    assert!(matches!(
        SnapshotInput::new("ice", "events", Uuid::nil(), 42),
        Err(RetentionError::Input)
    ));
    assert!(matches!(
        SnapshotInput::new("ice", "events", Uuid::from_u128(1), 0),
        Err(RetentionError::Input)
    ));
    Ok(())
}

#[test]
fn correctly_hashed_malformed_plans_keep_typed_causes_and_reject_invalid_invariants()
-> Result<(), Error> {
    use rsigma_antalya_runner::catalog::CatalogError;
    use std::error::Error as _;
    let deployed = deployment("tenant-a")?;
    let catalogs = catalogs("http://127.0.0.1:1/v1/tables/events", "secret")?;
    let bytes = plan(&deployed, &catalogs)?.encode()?;
    let original: serde_json::Value = serde_json::from_slice(&bytes)?;
    for (field, value) in [
        ("version", serde_json::json!(2)),
        ("tag_uuid", serde_json::json!(Uuid::nil())),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        let bytes = serde_json::to_vec(&changed)?;
        assert!(matches!(
            SnapshotPlan::restore(
                &bytes,
                Sha256::digest(&bytes).into(),
                &deployed,
                Uuid::from_u128(2)
            ),
            Err(RetentionError::Input)
        ));
    }
    let mut changed = original;
    changed["catalog_url"] = serde_json::json!("http://user:secret@127.0.0.1/v1/table");
    let bytes = serde_json::to_vec(&changed)?;
    assert!(matches!(
        SnapshotPlan::restore(
            &bytes,
            Sha256::digest(&bytes).into(),
            &deployed,
            Uuid::from_u128(2)
        ),
        Err(RetentionError::Catalog(CatalogError::Configuration))
    ));
    let bytes = br#"{"version":"sensitive-test-value"}"#;
    let error = SnapshotPlan::restore(
        bytes,
        Sha256::digest(bytes).into(),
        &deployed,
        Uuid::from_u128(2),
    )
    .err()
    .ok_or(Error::Fixture)?;
    assert!(matches!(error, RetentionError::Json(_)));
    assert!(
        error
            .source()
            .is_some_and(|source| source.is::<serde_json::Error>())
    );
    assert!(!format!("{error:?}").contains("sensitive-test-value"));
    Ok(())
}

#[test]
fn session_history_survives_retained_plan_restore() -> Result<(), Error> {
    let deployment = Deployment::compile(
        DeploymentConfig {
            tenant: "dmz".into(),
            stream: "sessions".into(),
            release: "v1".into(),
            rule_id: "22222222-2222-4222-8222-222222222222".into(),
            compiler: [7; 32],
            origin: 20_000_000,
            cadence: 5_000_000,
            allowed_lateness: 0,
            page_limit: 2,
            session_history: Some(0),
        },
        "title: input\nname: input\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: session\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [input], timespan: 10s, window: session, gap: 3s, condition: {gte: 2}}",
    )?;
    let window = ScanWindow::with_session_history(20_000_000, 25_000_000, 10_000_000, 0)?;
    let run = Uuid::from_u128(2);
    let plan = SnapshotPlan::new_for_route(
        &deployment,
        run,
        window,
        "http://127.0.0.1:1/v1/namespaces/security/tables/events",
        SnapshotInput::new("ice", "security.events", Uuid::from_u128(1), 42)?,
    )?;
    let bytes = plan.encode()?;
    let restored = SnapshotPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    assert_eq!(restored.encode()?, bytes);
    let saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(saved["session_history"], 0);
    assert_eq!(saved["history"], 10_000_000);
    assert_eq!(saved["version"], 2);
    Ok(())
}

#[test]
fn retained_nanosecond_plan_replays_the_same_tag_and_interval() -> Result<(), Error> {
    let deployment = deployment("tenant-a")?;
    let run = Uuid::from_u128(2);
    let original = SnapshotPlan::new_for_route(
        &deployment,
        run,
        ScanWindow::new_nanos(20_000, 30_000, 0)?,
        "http://127.0.0.1:1/v1/namespaces/security/tables/events",
        SnapshotInput::new("ice", "security.events", Uuid::from_u128(1), 42)?,
    )?;
    let bytes = original.encode()?;
    let saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(saved["version"], 3);
    assert_eq!(saved["from"], 20_000);
    assert_eq!(saved["to"], 30_000);
    let restored = SnapshotPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    assert_eq!(original.tag(), restored.tag());
    assert_eq!(original.encode()?, restored.encode()?);
    Ok(())
}
