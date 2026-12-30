use super::*;
use arrow_array::{
    Int64Array, UInt64Array,
    builder::{Int64Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};
use rsigma_antalya_runner::{
    CorrelationOutput, DistinctMode,
    batch::{PreparedScan, prepare_catalog},
};

fn correlation_fixture(
    endpoint: &Endpoint,
) -> TestResult<(ApprovedDetectionBatch, Vec<Deployment>, SourceManifest)> {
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
    for (index, id) in IDS.iter().enumerate() {
        let (kind, condition) = if index == 0 {
            ("event_count", "gte: 1")
        } else if index == 2 {
            ("event_count", "gte: 100")
        } else {
            ("value_count", "field: E, gte: 1")
        };
        let yaml = format!(
            "title: source\nname: selected\nid: 99999999-9999-4999-8999-999999999999\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n---\ntitle: member\nid: {id}\ncorrelation: {{type: {kind}, rules: [selected], group-by: [tenant], timespan: 1s, window: tumbling, condition: {{{condition}}}}}\n"
        );
        let deployment = Deployment::compile_with_distinct_mode(
            DeploymentConfig {
                tenant: "a".into(),
                stream: "events".into(),
                release: "v1".into(),
                rule_id: (*id).into(),
                compiler: [7; 32],
                origin: 0,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            &yaml,
            CorrelationOutput::WindowAggregates,
            if index == 1 {
                DistinctMode::Hll
            } else {
                DistinctMode::Exact
            },
        )?;
        deployments.push(deployment);
    }
    let intervals = deployments
        .iter()
        .map(|deployment| {
            let interval = deployment
                .schedule()
                .due(0, 1_000_000)?
                .next()
                .ok_or(TestError::Fixture)??;
            Ok((deployment, interval))
        })
        .collect::<TestResult<Vec<_>>>()?;
    let mut planned = prepare_catalog(&intervals, &manifest)?;
    assert_eq!(planned.len(), 1);
    let PreparedScan::Shared(batch) = planned.pop().ok_or(TestError::Fixture)? else {
        return Err(TestError::Fixture);
    };
    let approved = batch.authorize(
        endpoint.clone(),
        AuthorizationContext {
            receipt_id: "batch-grant".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    Ok((approved, deployments, manifest))
}
fn prepared_correlations(
    endpoint: &Endpoint,
) -> TestResult<(ApprovedDetectionBatch, BatchMatchRun)> {
    let (approved, deployments, _) = correlation_fixture(endpoint)?;
    let contexts = deployments
        .iter()
        .zip(["run-a", "run-b", "run-empty"])
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    let run = BatchMatchRun::new(&approved, "batch-run", &contexts)?;
    Ok((approved, run))
}
fn correlation_response(bad: bool) -> TestResult<RecordBatch> {
    let fields = vec![
        Field::new("detection", DataType::Utf8, false),
        Field::new("event_id", DataType::Utf8, false),
        Field::new("timestamp", DataType::Int64, false),
    ];
    let mut list = ListBuilder::new(StructBuilder::from_fields(fields, 4));
    for row in 0..2 {
        for event in ["event-a", "event-b"] {
            let values = list.values();
            values
                .field_builder::<StringBuilder>(0)
                .ok_or(TestError::Fixture)?
                .append_value("selected");
            values
                .field_builder::<StringBuilder>(1)
                .ok_or(TestError::Fixture)?
                .append_value(if bad && row == 1 { "event-a" } else { event });
            values
                .field_builder::<Int64Builder>(2)
                .ok_or(TestError::Fixture)?
                .append_value(10);
            values.append(true);
        }
        list.append(true);
    }
    Ok(RecordBatch::try_from_iter(vec![
        (
            "correlation_bucket",
            Arc::new(Int64Array::from(vec![0, 0])) as ArrayRef,
        ),
        (
            "tenant",
            Arc::new(StringArray::from(vec!["a", "a"])) as ArrayRef,
        ),
        (
            "__rsigma_batch_rule",
            Arc::new(UInt16Array::from(vec![0, 1])) as ArrayRef,
        ),
        (
            "event_count",
            Arc::new(UInt64Array::from(vec![2, 1])) as ArrayRef,
        ),
        (
            "value_count",
            Arc::new(UInt64Array::from(vec![2, 1])) as ArrayRef,
        ),
        (
            "__rsigma_contributions",
            Arc::new(list.finish()) as ArrayRef,
        ),
    ])?)
}
#[tokio::test]
async fn correlation_metrics_evidence_accuracy_and_whole_batch_failure() -> TestResult {
    for bad in [false, true] {
        let server = Server::with_batch(
            0,
            200,
            false,
            "fixture",
            Duration::ZERO,
            correlation_response(bad)?,
            Some(metadata()?),
        )
        .await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let (approved, run) = prepared_correlations(&server.endpoint)?;
        let id = runner.admit_batch(approved)?;
        let receipt = runner.prepare(id).await?;
        #[cfg(feature = "lo-test")]
        {
            let intent =
                rsigma_antalya_lo::BatchRunIntent::new(&run, &receipt, "fixture:correlations")?;
            rsigma_antalya_lo::BatchRunIntent::restore(&intent.arguments()?)?.validate(&run)?;
        }
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        let mut cursor = run.decode(&result, &receipt)?;
        let first = cursor.next_draft()?.ok_or(TestError::Fixture)?;
        let digest = first
            .contribution_manifest()
            .ok_or(TestError::Fixture)?
            .digest()?;
        assert_eq!(digest.events(), 2);
        let evidence = EvidenceRef::new(
            first.evidence_scope(),
            "fixture:contributions",
            digest.digest(),
            digest.bytes(),
            EvidenceKind::Contributions { events: 2 },
        )?;
        let json = serde_json::to_value(first.attach(evidence)?)?;
        assert_eq!(json["aggregate"]["value"], 2);
        assert!(cursor.completion().is_err());
        if bad {
            assert!(cursor.next_draft().is_err());
            assert!(cursor.completion().is_err());
            assert!(cursor.next_draft().is_err());
        } else {
            let second = cursor.next_draft()?.ok_or(TestError::Fixture)?;
            let digest = second
                .contribution_manifest()
                .ok_or(TestError::Fixture)?
                .digest()?;
            let evidence = EvidenceRef::new(
                second.evidence_scope(),
                "fixture:contributions",
                digest.digest(),
                digest.bytes(),
                EvidenceKind::Contributions { events: 2 },
            )?;
            let json = serde_json::to_value(second.attach(evidence)?)?;
            assert_eq!(json["aggregate"]["value"], 1);
            assert_eq!(
                serde_json::to_value(run.members()[1].descriptor())?["distinct_mode"],
                "hll"
            );
            assert!(cursor.next_draft()?.is_none());
            let summary = serde_json::to_value(cursor.completion()?)?;
            assert_eq!(summary["members"][2]["matches"], 0);
        }
        drop(cursor);
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn empty_correlation_batch_requires_complete_evidence_schema() -> TestResult {
    let valid = correlation_response(false)?.slice(0, 0);
    let missing = valid.project(&[0, 1, 2, 3, 4])?;
    let mut fields = valid
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect::<Vec<_>>();
    let mut arrays = valid.columns().to_vec();
    fields.push(Field::new("__rsigma_contributions", DataType::Int32, false));
    arrays.push(Arc::new(Int32Array::from(Vec::<i32>::new())));
    let duplicate = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), arrays)?;
    let mut columns = missing
        .schema()
        .fields()
        .iter()
        .zip(missing.columns())
        .map(|(f, a)| (f.name().clone(), Arc::clone(a)))
        .collect::<Vec<_>>();
    columns.push((
        "__rsigma_contributions".into(),
        Arc::new(Int32Array::from(Vec::<i32>::new())) as ArrayRef,
    ));
    let malformed = RecordBatch::try_from_iter(columns)?;
    for response in [missing, duplicate, malformed] {
        let server = Server::with_batch(
            0,
            200,
            false,
            "fixture",
            Duration::ZERO,
            response,
            Some(metadata()?),
        )
        .await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let (approved, run) = prepared_correlations(&server.endpoint)?;
        let id = runner.admit_batch(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        assert!(matches!(
            run.decode(&result, &receipt),
            Err(OutputError::Evidence)
        ));
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        server.finish().await?;
    }
    Ok(())
}

#[test]
fn approximate_member_confirmation_binds_original_batch_and_full_source() -> TestResult {
    let endpoint = Endpoint::parse("http://localhost:8123")?;
    let (approved, deployments, source) = correlation_fixture(&endpoint)?;
    let member = deployments.get(1).ok_or(TestError::Fixture)?;
    let interval = member
        .schedule()
        .due(0, 1_000_000)?
        .next()
        .ok_or(TestError::Fixture)??;
    let confirmation = member.prepare_batch_exact_confirmation(&approved, &source, interval)?;
    assert_eq!(confirmation.rule_id(), IDS[1]);
    assert_eq!(confirmation.distinct_mode(), DistinctMode::Exact);
    assert_eq!(confirmation.confirmation_of(), Some(approved.fingerprint()));
    assert!(confirmation.sql().contains("uniqExact("));
    assert!(!confirmation.sql().contains("uniqCombined64("));
    let later = member
        .schedule()
        .due(1_000_000, 2_000_000)?
        .next()
        .ok_or(TestError::Fixture)??;
    assert!(
        member
            .prepare_batch_exact_confirmation(&approved, &source, later)
            .is_err()
    );
    assert!(
        deployments
            .first()
            .ok_or(TestError::Fixture)?
            .prepare_batch_exact_confirmation(&approved, &source, interval)
            .is_err()
    );
    let changed = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "sealed".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(2),
            },
            columns(),
        )?],
    )?;
    assert!(
        member
            .prepare_batch_exact_confirmation(&approved, &changed, interval)
            .is_err()
    );
    Ok(())
}
