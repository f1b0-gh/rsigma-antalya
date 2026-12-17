use super::*;
#[path = "detection_batch/correlation.rs"]
mod correlation;
#[cfg(feature = "lo-test")]
#[path = "detection_batch/dispatch.rs"]
mod dispatch;
use arrow_array::{StringArray, TimestampMicrosecondArray, UInt16Array};
use rsigma_antalya_runner::{
    alerts::HitIdentity,
    batch::{ApprovedDetectionBatch, BatchLimits, PreparedDetectionBatch},
    deployment::{Deployment, DeploymentConfig},
    output::{BatchMatchRun, BatchMemberRun, EvidenceKind, EvidenceRef, OutputError},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
const IDS: [&str; 3] = [
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
];
fn columns() -> Vec<(String, String)> {
    vec![
        ("id".into(), "String".into()),
        ("ts".into(), "DateTime64(6,'UTC')".into()),
        ("tenant".into(), "String".into()),
        ("E".into(), "String".into()),
    ]
}
fn metadata() -> TestResult<RecordBatch> {
    let identity = uuid::Uuid::from_u128(1).to_string();
    let columns = columns();
    Ok(RecordBatch::try_from_iter(vec![
        (
            "source_uuid",
            Arc::new(StringArray::from(vec![identity.as_str(); 4])) as ArrayRef,
        ),
        (
            "source_engine",
            Arc::new(StringArray::from(vec!["MergeTree"; 4])) as ArrayRef,
        ),
        (
            "has_ttl",
            Arc::new(StringArray::from(vec!["0"; 4])) as ArrayRef,
        ),
        (
            "column_name",
            Arc::new(StringArray::from_iter_values(
                columns.iter().map(|(n, _)| n.as_str()),
            )) as ArrayRef,
        ),
        (
            "column_type",
            Arc::new(StringArray::from_iter_values(
                columns.iter().map(|(_, t)| t.as_str()),
            )) as ArrayRef,
        ),
    ])?)
}
fn response(tags: ArrayRef) -> TestResult<RecordBatch> {
    let rows = tags.len();
    Ok(RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(StringArray::from(vec!["event-a"; rows])) as ArrayRef,
        ),
        (
            "ts",
            Arc::new(TimestampMicrosecondArray::from(vec![10; rows]).with_timezone("UTC"))
                as ArrayRef,
        ),
        (
            "tenant",
            Arc::new(StringArray::from(vec!["a"; rows])) as ArrayRef,
        ),
        (
            "E",
            Arc::new(StringArray::from(vec!["a"; rows])) as ArrayRef,
        ),
        ("__rsigma_batch_rule", tags),
    ])?)
}
fn fixture(
    endpoint: &Endpoint,
    release: &str,
) -> TestResult<(ApprovedDetectionBatch, Vec<Deployment>)> {
    fixture_for_ids(endpoint, release, &IDS)
}
fn fixture_for_ids(
    endpoint: &Endpoint,
    release: &str,
    ids: &[&str],
) -> TestResult<(ApprovedDetectionBatch, Vec<Deployment>)> {
    fixture_with_output(
        endpoint,
        release,
        ids,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
    )
}
fn fixture_with_output(
    endpoint: &Endpoint,
    release: &str,
    ids: &[&str],
    output: rsigma_antalya_runner::CorrelationOutput,
) -> TestResult<(ApprovedDetectionBatch, Vec<Deployment>)> {
    let manifest = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "sealed".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            columns(),
        )?],
    )?;
    let mut deployments = Vec::new();
    let mut drafts = Vec::new();
    for (index, id) in ids.iter().enumerate() {
        let value = if index == 2 { "absent" } else { "a" };
        let yaml = format!(
            "title: batch\nid: {id}\nlogsource: {{category: test}}\ndetection: {{s: {{E: {value}}}, condition: s}}\n"
        );
        let deployment = Deployment::compile_with_output(
            DeploymentConfig {
                tenant: "a".into(),
                stream: "events".into(),
                release: release.into(),
                rule_id: (*id).into(),
                compiler: [7; 32],
                origin: 0,
                cadence: 100,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            &yaml,
            output,
        )?;
        let interval = deployment
            .schedule()
            .due(0, 100)?
            .next()
            .ok_or(TestError::Fixture)??;
        drafts.push(deployment.prepare(&manifest, interval)?);
        deployments.push(deployment);
    }
    let approved = PreparedDetectionBatch::new(
        drafts,
        BatchLimits {
            max_rules: ids.len(),
            ..Default::default()
        },
    )?
    .authorize(
        endpoint.clone(),
        AuthorizationContext {
            receipt_id: "batch-grant".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    Ok((approved, deployments))
}
fn prepared(endpoint: &Endpoint) -> TestResult<(ApprovedDetectionBatch, BatchMatchRun)> {
    let (approved, deployments) = fixture(endpoint, "v1")?;
    let contexts = deployments
        .iter()
        .zip(["run-a", "run-b", "run-c"])
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    let run = BatchMatchRun::new(&approved, "batch-run", &contexts)?;
    Ok((approved, run))
}

#[tokio::test]
async fn overlapping_members_and_empty_member_keep_identity_completion_and_budget() -> TestResult {
    let server = Server::with_batch(
        0,
        200,
        false,
        "fixture",
        Duration::ZERO,
        response(Arc::new(UInt16Array::from(vec![0, 1])))?,
        Some(metadata()?),
    )
    .await?;
    let mut runner = Runner::new(
        server.config()?.timeout(Duration::from_secs(3)),
        RunnerLimits::default(),
    )?;
    let (approved, run) = prepared(&server.endpoint)?;
    let expected_ids = run
        .members()
        .iter()
        .take(2)
        .map(|m| {
            m.occurrence_id(&HitIdentity::Detection {
                event_id: "event-a".into(),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let id = runner.admit_batch(approved)?;
    let receipt = runner.prepare(id).await?;
    let binding = run.dispatch_binding();
    assert_eq!(binding.logical_run, "batch-run");
    assert_eq!(binding.query_id, receipt.query_id());
    assert_eq!(binding.principal, receipt.principal());
    for member in run.members() {
        assert!(member.dispatch_binding().is_none());
    }
    #[cfg(feature = "lo-test")]
    {
        let intent = rsigma_antalya_lo::BatchRunIntent::new(&run, &receipt, "fixture:batch")?;
        let arguments = intent.arguments()?;
        assert!(rsigma_antalya_lo::RunIntent::restore(&arguments).is_err());
        let restored = rsigma_antalya_lo::BatchRunIntent::restore(&arguments)?;
        restored.validate(&run)?;
        assert_eq!(restored.recovery_receipt()?.marker(), receipt.marker());
        for member in run.members() {
            assert!(rsigma_antalya_lo::RunIntent::new(member, &receipt, "fixture:member").is_err());
        }
        let mut substituted = arguments;
        let byte = substituted["intent_digest"][0]
            .as_u64()
            .ok_or(TestError::Fixture)?;
        substituted["intent_digest"][0] = serde_json::json!(byte ^ 255);
        let substituted = rsigma_antalya_lo::BatchRunIntent::restore(&substituted)?;
        assert!(substituted.validate(&run).is_err());
    }
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    let wrong_receipt = antalya_rs::RecoveryReceipt::restore(
        server.endpoint.clone(),
        receipt.query_id().into(),
        uuid::Uuid::from_u128(42).to_string(),
        "fixture".into(),
    )?;
    assert!(run.decode(&result, &wrong_receipt).is_err());
    let charged = result.charged_bytes();
    assert!(charged > 0);
    assert_eq!(runner.buffered_bytes(), charged);
    for member in run.members() {
        assert!(member.decode(&result, &receipt).is_err());
    }
    // Legacy callers must not reinterpret the physical batch transport identity
    // as a single rule and collapse overlapping matches into that identity.
    let synthetic_scope = rsigma_antalya_runner::alerts::HitScope::new(
        "a".into(),
        result.rule_id().to_owned(),
        "v1".into(),
        "events".into(),
        "legacy-batch".into(),
        0,
        100,
    )
    .map_err(OutputError::from)?;
    let profile = rsigma_antalya_runner::alerts::HitProfile::Detection {
        event_id: "id".into(),
        timestamp: "ts".into(),
    };
    assert!(matches!(
        rsigma_antalya_runner::alerts::decode_verified(&result, &profile, &synthetic_scope),
        Err(rsigma_antalya_runner::alerts::AlertError::BatchResult)
    ));
    let mut cursor = run.decode(&result, &receipt)?;
    assert!(matches!(cursor.completion(), Err(OutputError::Incomplete)));
    let mut identities = Vec::new();
    let mut rule_ids = Vec::new();
    while let Some(draft) = cursor.next_draft()? {
        identities.push(draft.id());
        let evidence = EvidenceRef::new(
            draft.evidence_scope(),
            "fixture:event-a",
            [3; 32],
            128,
            EvidenceKind::Event,
        )?;
        let value = serde_json::to_value(draft.attach(evidence)?)?;
        rule_ids.push(
            value["scope"]["rule_id"]
                .as_str()
                .ok_or(TestError::Fixture)?
                .to_owned(),
        );
    }
    assert_eq!(identities, expected_ids);
    assert_eq!(rule_ids, vec![IDS[0], IDS[1]]);
    let completion = serde_json::to_value(cursor.completion()?.members().collect::<Vec<_>>())?;
    assert_eq!(completion[0]["matches"], 1);
    assert_eq!(completion[1]["matches"], 1);
    assert_eq!(completion[2]["matches"], 0);
    assert_eq!(completion[0]["result_rows"], 1);
    assert_eq!(completion[2]["result_rows"], 0);
    drop(cursor);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn malformed_tags_and_late_member_failure_poison_the_whole_batch() -> TestResult {
    for tags in [
        Arc::new(Int32Array::from(vec![0, 1])) as ArrayRef,
        Arc::new(UInt16Array::from(vec![Some(0), None])) as ArrayRef,
        Arc::new(UInt16Array::from(vec![0, 99])) as ArrayRef,
    ] {
        let server = Server::with_batch(
            0,
            200,
            false,
            "fixture",
            Duration::ZERO,
            response(tags)?,
            Some(metadata()?),
        )
        .await?;
        let mut runner = Runner::new(
            server.config()?.timeout(Duration::from_secs(3)),
            RunnerLimits::default(),
        )?;
        let (approved, run) = prepared(&server.endpoint)?;
        let id = runner.admit_batch(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        if let Ok(mut cursor) = run.decode(&result, &receipt) {
            let failed = loop {
                match cursor.next_draft() {
                    Ok(Some(_)) => {}
                    Ok(None) => break false,
                    Err(_) => break true,
                }
            };
            assert!(failed);
            assert!(matches!(cursor.completion(), Err(OutputError::Incomplete)));
            assert!(cursor.next_draft().is_err());
        }
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        server.finish().await?;
    }
    Ok(())
}

#[test]
fn context_requires_complete_unique_and_original_deployments() -> TestResult {
    let endpoint = Endpoint::parse("http://localhost:8123")?;
    let (approved, deployments) = fixture(&endpoint, "v1")?;
    let (different, changed) = fixture(&endpoint, "v2")?;
    assert_ne!(approved.fingerprint(), different.fingerprint());
    fn contexts(values: &[Deployment]) -> Vec<BatchMemberRun<'_>> {
        values
            .iter()
            .zip(["run-a", "run-b", "run-c"])
            .map(|(deployment, logical_run)| BatchMemberRun {
                deployment,
                logical_run,
                contracts: None,
            })
            .collect()
    }
    let original = contexts(&deployments);
    let run = BatchMatchRun::new(&approved, "batch-run", &original)?;
    let descriptor = serde_json::to_value(run.descriptor())?;
    assert!(descriptor.get("source_manifest").is_some());
    assert_eq!(
        descriptor["members"]
            .as_array()
            .ok_or(TestError::Fixture)?
            .len(),
        3
    );
    assert!(descriptor["members"][0].get("source_manifest").is_none());
    assert!(BatchMatchRun::new(&approved, "batch-run", &original[..2]).is_err());
    assert!(BatchMatchRun::new(&approved, "run-a", &original).is_err());
    assert!(BatchMatchRun::new(&approved, "batch-run", &contexts(&changed)).is_err());
    let duplicate = deployments
        .iter()
        .map(|deployment| BatchMemberRun {
            deployment,
            logical_run: "duplicate",
            contracts: None,
        })
        .collect::<Vec<_>>();
    assert!(BatchMatchRun::new(&approved, "batch-run", &duplicate).is_err());
    Ok(())
}

#[tokio::test]
async fn empty_batch_completes_every_member_only_after_exhaustion() -> TestResult {
    let server = Server::with_batch(
        0,
        200,
        false,
        "fixture",
        Duration::ZERO,
        response(Arc::new(UInt16Array::from(Vec::<u16>::new())))?,
        Some(metadata()?),
    )
    .await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let (approved, run) = prepared(&server.endpoint)?;
    let id = runner.admit_batch(approved)?;
    let receipt = runner.prepare(id).await?;
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    let mut cursor = run.decode(&result, &receipt)?;
    assert!(cursor.completion().is_err());
    assert!(cursor.next_draft()?.is_none());
    let summary = serde_json::to_value(cursor.completion()?)?;
    assert_eq!(summary["result_rows"], 0);
    for member in summary["members"].as_array().ok_or(TestError::Fixture)? {
        assert_eq!(member["matches"], 0);
        assert_eq!(member["result_rows"], 0);
    }
    drop(cursor);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[tokio::test]
async fn failed_or_cancelled_batch_never_publishes() -> TestResult {
    for terminal in [2, 3] {
        let server = Server::with_batch(
            terminal,
            200,
            false,
            "fixture",
            Duration::ZERO,
            response(Arc::new(UInt16Array::from(vec![0, 1])))?,
            Some(metadata()?),
        )
        .await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let (approved, _) = prepared(&server.endpoint)?;
        let id = runner.admit_batch(approved)?;
        runner.prepare(id).await?;
        assert!(runner.complete(id).await.is_err());
        assert!(runner.take_verified(id).is_err());
        assert_eq!(runner.buffered_bytes(), 0);
        runner.retire(id)?;
        server.finish().await?;
    }
    let server = Server::with_batch(
        0,
        200,
        false,
        "fixture",
        Duration::ZERO,
        response(Arc::new(UInt16Array::from(vec![0, 1])))?,
        Some(metadata()?),
    )
    .await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let (approved, _) = prepared(&server.endpoint)?;
    let id = runner.admit_batch(approved)?;
    runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
    assert!(runner.take_verified(id).is_err());
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn explicit_64_members_keep_ordinals() -> TestResult {
    let tags = (0_u16..64).filter(|index| *index != 2).collect::<Vec<_>>();
    let server = Server::with_batch(
        0,
        200,
        false,
        "fixture",
        Duration::ZERO,
        response(Arc::new(UInt16Array::from(tags)))?,
        Some(metadata()?),
    )
    .await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let ids = (1..=64)
        .map(|index| uuid::Uuid::from_u128(index).to_string())
        .collect::<Vec<_>>();
    let names = (0..64)
        .map(|index| format!("member-{index}"))
        .collect::<Vec<_>>();
    let (approved, deployments) = fixture_for_ids(
        &server.endpoint,
        "v1",
        &ids.iter().map(String::as_str).collect::<Vec<_>>(),
    )?;
    let contexts = deployments
        .iter()
        .zip(&names)
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    let run = BatchMatchRun::new(&approved, "all-rules", &contexts)?;
    let id = runner.admit_batch(approved)?;
    let receipt = runner.prepare(id).await?;
    #[cfg(feature = "lo-test")]
    {
        let intent = rsigma_antalya_lo::BatchRunIntent::new(&run, &receipt, "fixture:64-members")?;
        assert!(serde_json::to_vec(&intent.arguments()?)?.len() <= 2048);
    }
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    let mut cursor = run.decode(&result, &receipt)?;
    let mut actual = Vec::new();
    while let Some(draft) = cursor.next_draft()? {
        let evidence = EvidenceRef::new(
            draft.evidence_scope(),
            "fixture:event",
            [3; 32],
            1,
            EvidenceKind::Event,
        )?;
        let envelope = serde_json::to_value(draft.attach(evidence)?)?;
        actual.push(
            envelope["scope"]["rule_id"]
                .as_str()
                .ok_or(TestError::Fixture)?
                .to_owned(),
        );
    }
    assert_eq!(
        actual,
        ids.into_iter()
            .enumerate()
            .filter(|(index, _)| *index != 2)
            .map(|(_, id)| id)
            .collect::<Vec<_>>()
    );
    let completion = serde_json::to_value(cursor.completion()?)?;
    assert_eq!(
        completion["members"]
            .as_array()
            .ok_or(TestError::Fixture)?
            .len(),
        64
    );
    assert_eq!(completion["members"][2]["matches"], 0);
    assert_eq!(completion["members"][63]["matches"], 1);
    drop(cursor);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[test]
fn flat_detection_events_output_remains_batchable() -> TestResult {
    let endpoint = Endpoint::parse("http://localhost:8123")?;
    let (approved, deployments) = fixture_with_output(
        &endpoint,
        "v1",
        &IDS,
        rsigma_antalya_runner::CorrelationOutput::Events,
    )?;
    let contexts = deployments
        .iter()
        .zip(["run-a", "run-b", "run-c"])
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    BatchMatchRun::new(&approved, "batch-run", &contexts)?;
    Ok(())
}
