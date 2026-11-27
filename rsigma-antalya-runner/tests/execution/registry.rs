use super::*;
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    batch::PreparedDetectionBatch,
    registry::{AdmissionError, RegistryDeployment, RegistrySettings},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
use rsigma_data::registry::Scope;
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

#[tokio::test]
async fn registry_expiry_refuses_single_batch_and_detached_dispatch() -> TestResult {
    let columns: Vec<(String, String)> = vec![
        ("id".into(), "String".into()),
        ("ts".into(), "DateTime64(6,'UTC')".into()),
        ("tenant".into(), "String".into()),
        ("E".into(), "String".into()),
    ];
    let strings = |values: Vec<String>| Arc::new(StringArray::from(values)) as ArrayRef;
    let uuid = uuid::Uuid::from_u128(1);
    let metadata = RecordBatch::try_from_iter(vec![
        ("source_uuid", strings(vec![uuid.to_string(); 4])),
        ("source_engine", strings(vec!["MergeTree".into(); 4])),
        ("has_ttl", strings(vec!["0".into(); 4])),
        (
            "column_name",
            strings(columns.iter().map(|(n, _)| n.clone()).collect()),
        ),
        (
            "column_type",
            strings(columns.iter().map(|(_, t)| t.clone()).collect()),
        ),
    ])?;
    let batch = RecordBatch::try_from_iter(vec![(
        "value",
        Arc::new(Int32Array::from(vec![1])) as ArrayRef,
    )])?;
    let server = Server::with_batch(
        0,
        200,
        false,
        "fixture",
        Duration::ZERO,
        batch,
        Some(metadata),
    )
    .await?;
    let source = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "sealed".into(),
            SourceVersion::SealedHot { table_uuid: uuid },
            columns,
        )?],
    )?;
    let scope = Scope {
        tenant: "a".into(),
        environment: "production".into(),
        pipeline: "syslog".into(),
    };
    let settings = RegistrySettings {
        compiler: [7; 32],
        origin: 0,
        cadence: 100,
        allowed_lateness: 0,
        page_limit: 1,
        session_history: None,
    };
    let catalogue = "b".repeat(64);
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
        .map_err(|_| TestError::Fixture)?;
    let until = now + 5;
    let ids = [
        "11111111-1111-4111-8111-111111111111",
        "22222222-2222-4222-8222-222222222222",
    ];
    let yaml=ids.iter().map(|id|format!("title: test\nid: {id}\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n")).collect::<Vec<_>>().join("---\n");
    let package = serde_json::to_vec(&json!({"version":1,"commit":"a".repeat(40),"scope":scope,
        "context":RegistryDeployment::context(&source,&settings,&catalogue)?,
        "rules":[{"path":"rules.yml","content":yaml}],
        "snapshot":{"version":1,"tenant":"a","generation":0,"issued_at":now,"valid_until":until,"exceptions":[]}
    }))?;
    let registry = RegistryDeployment::compile(
        &package,
        &rsigma_data::registry::package_digest(&package),
        &scope,
        settings,
        &source,
        &catalogue,
    )?;
    let interval = registry
        .schedule(ids[0])?
        .due(0, 100)?
        .next()
        .ok_or(TestError::Fixture)??;
    let auth = || AuthorizationContext {
        receipt_id: "registry-grant".into(),
        expected_principal: "fixture".into(),
    };
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let mut attached = Vec::new();
    let mut detached = Vec::new();
    for batch in [false, true] {
        for detach in [false, true] {
            let id = if batch {
                let approved = PreparedDetectionBatch::new(
                    vec![
                        registry.prepare(ids[0], &source, interval)?,
                        registry.prepare(ids[1], &source, interval)?,
                    ],
                    Default::default(),
                )?
                .authorize(server.endpoint.clone(), auth())?;
                let _ = registry.batch_match_run(
                    &approved,
                    "logical-batch",
                    &[(ids[0], "run-1", None), (ids[1], "run-2", None)],
                )?;
                runner.admit_batch(approved)?
            } else {
                let approved = registry
                    .prepare(ids[0], &source, interval)?
                    .authorize(server.endpoint.clone(), auth())?;
                let _ = registry.match_run(&approved, "logical-single", None)?;
                runner.admit(approved)?
            };
            runner.prepare(id).await?;
            runner.ready_transport(id).await?;
            if detach {
                detached.push(runner.detach_ready(id)?);
            } else {
                attached.push(id);
            }
        }
    }
    let deadline =
        UNIX_EPOCH + Duration::from_secs(u64::try_from(until).map_err(|_| TestError::Fixture)?);
    if let Ok(remaining) = deadline.duration_since(SystemTime::now()) {
        tokio::time::sleep(remaining).await;
    }
    for id in attached {
        assert!(matches!(
            runner.start(id),
            Err(RunError::Registry(AdmissionError::Validity))
        ));
        assert_eq!(runner.state(id)?, RunState::Rejected);
        assert!(matches!(runner.start(id), Err(RunError::NotPrepared)));
        runner.retire(id)?;
    }
    for mut owned in detached {
        assert!(matches!(
            owned.start(),
            Err(RunError::Registry(AdmissionError::Validity))
        ));
        assert_eq!(owned.state()?, RunState::Rejected);
        assert!(matches!(owned.start(), Err(RunError::NotPrepared)));
    }
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    assert_eq!(runner.occupied_slots(), 0);
    server.finish().await?;
    Ok(())
}
