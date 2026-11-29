//! Actual runner timing, including preparation, source admission, Arrow,
//! completion verification, occurrence decoding and full contribution validation.
use super::*;
use rsigma_antalya_runner::{
    CorrelationOutput, DistinctMode,
    alerts::HitIdentity,
    batch::prepare_catalog,
    execution::{AttemptId, RunState},
};
use sha2::{Digest, Sha256};
use std::time::Instant;

#[derive(Default, serde::Serialize)]
pub(super) struct Phases {
    pub(super) planning_ns: u128,
    pub(super) admission_ns: u128,
    pub(super) execution_and_completion_ns: u128,
    pub(super) response_ns: u128,
    pub(super) terminal_proof_ns: u128,
    pub(super) decode_ns: u128,
    pub(super) evidence_encoding_ns: u128,
}

#[derive(Debug, PartialEq, serde::Serialize)]
pub(super) struct Semantic {
    pub(super) id: [u8; 32],
    pub(super) aggregate: serde_json::Value,
    pub(super) evidence: Vec<u8>,
    pub(super) group: u64,
    pub(super) is_event_count: bool,
}

pub(super) fn deployments(mixed: bool) -> Result<Vec<Deployment>, Error> {
    let mut deployments = Vec::new();
    for (index, id) in IDS.iter().take(3).enumerate() {
        let (kind, condition) = if mixed && index == 0 {
            ("event_count", "gte: 32")
        } else if mixed && index == 1 {
            ("value_count", "field: Value, gte: 3")
        } else if index == 0 {
            ("event_count", "gte: 1")
        } else {
            ("value_count", "field: Value, gte: 1")
        };
        let yaml = format!(
            "title: source\nname: selected\nid: 99999999-9999-4999-8999-999999999999\nlogsource: {{category: test}}\ndetection: {{s: {{E: attack}}, condition: s}}\n---\ntitle: member\nid: {id}\ncorrelation: {{type: {kind}, rules: [selected], group-by: [User], timespan: 10s, window: tumbling, condition: {{{condition}}}}}\n"
        );
        deployments.push(Deployment::compile_with_distinct_mode(
            DeploymentConfig {
                tenant: "a".into(),
                stream: "benchmark".into(),
                release: "v1".into(),
                rule_id: (*id).into(),
                compiler: [7; 32],
                origin: 100_000_000,
                cadence: 10_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            &yaml,
            CorrelationOutput::WindowAggregates,
            if index == 2 {
                DistinctMode::Hll
            } else {
                DistinctMode::Exact
            },
        )?);
    }
    Ok(deployments)
}

#[tokio::test]
#[ignore = "requires owned million-event Iceberg benchmark fixture and report path"]
async fn complete_runner_shared_scan_benchmark() -> Result<(), Error> {
    let report_path = std::env::var("RSIGMA_CORRELATION_BENCH_REPORT")?;
    let report_file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(report_path)?;
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let fixture = &metadata["benchmark"];
    let rows = fixture["rows"].as_u64().ok_or(Error::Fixture)?;
    if !(1024..=1_000_000).contains(&rows) {
        return Err(Error::Fixture);
    }
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(60));
    let client = AntalyaClient::new(config.clone())?;
    let deployments = deployments(false)?;
    let contexts = deployments
        .iter()
        .zip(["bench-count", "bench-exact", "bench-approx"])
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    let intervals = deployments
        .iter()
        .map(|d| {
            Ok((
                d,
                d.schedule()
                    .due(100_000_000, 110_000_000)?
                    .next()
                    .ok_or(Error::Fixture)??,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let variants = std::env::var("RSIGMA_CORRELATION_BENCH_VARIANTS").ok();
    if variants
        .as_deref()
        .is_some_and(|v| !matches!(v, "shared" | "both"))
    {
        return Err(Error::Fixture);
    }
    let mut samples = Vec::new();
    let mut plans = serde_json::Map::new();
    for tier in ["iceberg", "hot"] {
        let document = &fixture["current"]["metadata"];
        let snapshot = document["current-snapshot-id"]
            .as_i64()
            .ok_or(Error::Fixture)?;
        let (database, table, version) = if tier == "iceberg" {
            (
                "rsigma_ice",
                "logs.correlation_bench",
                SourceVersion::Iceberg {
                    table_uuid: uuid::Uuid::parse_str(
                        document["table-uuid"].as_str().ok_or(Error::Fixture)?,
                    )?,
                    snapshot_id: snapshot,
                },
            )
        } else {
            (
                "rsigma_ice_fixture",
                "correlation_bench_hot",
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::parse_str(
                        fixture["hot_uuid"].as_str().ok_or(Error::Fixture)?,
                    )?,
                },
            )
        };
        let mut query = Query::new(
            format!("DESCRIBE TABLE `{database}`.`{table}`"),
            uuid::Uuid::new_v4().to_string(),
        )?;
        if tier == "iceberg" {
            query = query.iceberg_snapshot(snapshot)?;
        }
        let mut read = client
            .fetch_authorized_arrow(AuthorizedRequest::new(
                query,
                endpoint.clone(),
                Format::ArrowStream,
                grant(),
            )?)
            .await?;
        let mut columns = Vec::new();
        while let Some(batch) = read.next_batch().await? {
            let names = batch
                .column_by_name("name")
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)?;
            let types = batch
                .column_by_name("type")
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)?;
            for (name, ty) in names.iter().zip(types.iter()) {
                columns.push((
                    name.ok_or(Error::Fixture)?.into(),
                    ty.ok_or(Error::Fixture)?.into(),
                ));
            }
        }
        assert_eq!(read.outcome(), antalya_rs::Outcome::Succeeded);
        let manifest = SourceManifest::new(
            "benchmark".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                database.into(),
                table.into(),
                version,
                columns,
            )?],
        )?;
        let mut runner = if tier == "iceberg" {
            let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?;
            let base = url.strip_suffix("events_cold").ok_or(Error::Fixture)?;
            let catalogs = Catalogs::new(vec![CatalogTarget::new(
                database,
                table,
                &format!("{base}correlation_bench"),
                &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
            )?])?;
            Runner::with_catalogs(config.clone(), RunnerLimits::default(), catalogs)?
        } else {
            Runner::new(config.clone(), RunnerLimits::default())?
        };
        let mut expected = None;
        let mut sql = serde_json::Map::new();
        for iteration in 0..5 {
            let order = if iteration % 2 == 0 {
                ["separate", "shared"]
            } else {
                ["shared", "separate"]
            };
            for variant in order {
                if variants.as_deref() == Some("shared") && variant != "shared" {
                    continue;
                }
                let start = Instant::now();
                let mut actual = Vec::new();
                let mut phases = Phases::default();
                let mut query_ids = Vec::new();
                if variant == "separate" {
                    for ((deployment, interval), context) in intervals.iter().zip(&contexts) {
                        let phase = Instant::now();
                        let draft = deployment.prepare(&manifest, *interval)?;
                        if iteration == 0 {
                            sql.insert(
                                deployment.rule_id().into(),
                                serde_json::json!({"sql":draft.sql(),"settings":draft.settings(),"parameters":parameter_values(draft.parameters())}),
                            );
                        }
                        let approved = draft.authorize(endpoint.clone(), grant())?;
                        query_ids.push(approved.query_id().to_owned());
                        let run = MatchRun::new(deployment, &approved, context.logical_run, None)?;
                        let id = runner.admit(approved)?;
                        phases.planning_ns += phase.elapsed().as_nanos();
                        let phase = Instant::now();
                        let receipt = runner.prepare(id).await?;
                        phases.admission_ns += phase.elapsed().as_nanos();
                        complete_phases(&mut runner, id, &mut phases).await?;
                        let phase = Instant::now();
                        let result = runner.take_verified(id)?;
                        let mut cursor = run.decode(&result, &receipt)?;
                        phases.decode_ns += phase.elapsed().as_nanos();
                        loop {
                            let phase = Instant::now();
                            let next = cursor.next_draft()?;
                            phases.decode_ns += phase.elapsed().as_nanos();
                            let Some(draft) = next else { break };
                            let phase = Instant::now();
                            actual.push(encode_semantic(draft)?);
                            phases.evidence_encoding_ns += phase.elapsed().as_nanos();
                        }
                        cursor.completion()?;
                    }
                } else {
                    let phase = Instant::now();
                    let mut prepared = prepare_catalog(&intervals, &manifest)?;
                    assert_eq!(prepared.len(), 1);
                    let PreparedScan::Shared(batch) = prepared.pop().ok_or(Error::Fixture)? else {
                        return Err(Error::Fixture);
                    };
                    if iteration == 0 {
                        sql.insert(
                            "shared".into(),
                            serde_json::json!({"sql":batch.sql(),"settings":batch.settings(),"parameters":parameter_values(batch.parameters())}),
                        );
                    }
                    let approved = batch.authorize(endpoint.clone(), grant())?;
                    query_ids.push(approved.query_id().to_owned());
                    let run = BatchMatchRun::new(&approved, "bench-batch", &contexts)?;
                    let id = runner.admit_batch(approved)?;
                    phases.planning_ns += phase.elapsed().as_nanos();
                    let phase = Instant::now();
                    let receipt = runner.prepare(id).await?;
                    phases.admission_ns += phase.elapsed().as_nanos();
                    complete_phases(&mut runner, id, &mut phases).await?;
                    let phase = Instant::now();
                    let result = runner.take_verified(id)?;
                    let mut cursor = run.decode(&result, &receipt)?;
                    phases.decode_ns += phase.elapsed().as_nanos();
                    loop {
                        let phase = Instant::now();
                        let next = cursor.next_draft()?;
                        phases.decode_ns += phase.elapsed().as_nanos();
                        let Some(draft) = next else { break };
                        let phase = Instant::now();
                        actual.push(encode_semantic(draft)?);
                        phases.evidence_encoding_ns += phase.elapsed().as_nanos();
                    }
                    cursor.completion()?;
                }
                let wall_ns = start.elapsed().as_nanos();
                assert_eq!(runner.buffered_bytes(), 0);
                let oracle_start = Instant::now();
                for result in &actual {
                    verify_semantic(result, rows)?;
                }
                actual.sort_by_key(|v| v.id);
                assert_eq!(actual.len() as u64, 3 * rows.div_ceil(1024));
                assert!(actual.windows(2).all(|p| p[0].id != p[1].id));
                if let Some(reference) = &expected {
                    assert_eq!(&actual, reference);
                } else {
                    expected = Some(actual);
                }
                samples.push(serde_json::json!({"tier":tier,"variant":variant,"iteration":iteration,"warmup":iteration<2,"wall_ns":wall_ns,"phases":phases,"oracle_ns":oracle_start.elapsed().as_nanos(),"query_ids":query_ids}));
                eprintln!("{tier} {variant} {iteration}: {} ms", wall_ns / 1_000_000);
            }
        }
        let digest = Sha256::digest(serde_json::to_vec(&expected)?);
        plans.insert(tier.into(),serde_json::json!({"queries":sql,"semantic_sha256":digest.as_slice(),"source":manifest}));
    }
    serde_json::to_writer_pretty(
        report_file,
        &serde_json::json!({"complete":true,"build":{"debug_assertions":cfg!(debug_assertions)},"rows":rows,"samples":samples,"plans":plans}),
    )?;
    Ok(())
}

pub(super) async fn complete_phases(
    runner: &mut Runner,
    id: AttemptId,
    phases: &mut Phases,
) -> Result<(), Error> {
    let execution = Instant::now();
    runner.ready_transport(id).await?;
    runner.start(id)?;
    loop {
        match runner.poll_response(id).await? {
            RunState::Running => {}
            RunState::ResponseComplete => break,
            _ => return Err(Error::Fixture),
        }
    }
    phases.response_ns += execution.elapsed().as_nanos();
    let proof = Instant::now();
    assert_eq!(runner.confirm_completion(id).await?, RunState::Succeeded);
    phases.terminal_proof_ns += proof.elapsed().as_nanos();
    phases.execution_and_completion_ns += execution.elapsed().as_nanos();
    Ok(())
}

fn encode_semantic(draft: OccurrenceDraft<'_>) -> Result<Semantic, Error> {
    Ok(encode_finding(draft)?.0)
}

pub(super) fn encode_finding(
    draft: OccurrenceDraft<'_>,
) -> Result<(Semantic, serde_json::Value), Error> {
    let HitIdentity::Correlation { groups, .. } = draft.identity() else {
        return Err(Error::Fixture);
    };
    let group = groups
        .get("User")
        .and_then(|g| g.strip_prefix('g'))
        .ok_or(Error::Fixture)?
        .parse::<u64>()?;
    let id = *draft.id().as_bytes();
    let mut evidence = Vec::new();
    let digest = draft
        .contribution_manifest()
        .ok_or(Error::Fixture)?
        .write(&mut evidence)?;
    let reference = EvidenceRef::new(
        draft.evidence_scope(),
        "fixture:bench-evidence",
        digest.digest(),
        digest.bytes(),
        EvidenceKind::Contributions {
            events: digest.events(),
        },
    )?;
    let envelope = serde_json::to_value(draft.attach(reference)?)?;
    Ok((
        Semantic {
            id,
            aggregate: envelope["aggregate"].clone(),
            evidence,
            group,
            is_event_count: envelope["scope"]["rule_id"] == IDS[0],
        },
        envelope,
    ))
}

pub(super) fn verify_semantic(result: &Semantic, rows: u64) -> Result<(), Error> {
    if result.group >= rows.div_ceil(1024) {
        return Err(Error::Fixture);
    }
    let evidence: serde_json::Value = serde_json::from_slice(&result.evidence)?;
    let expected = (result.group * 1024..((result.group + 1) * 1024).min(rows))
        .step_by(32).map(|event| serde_json::json!({"detection":"selected", "event_id":format!("{event:08}"), "timestamp":100_000_000}))
        .collect::<Vec<_>>();
    let count = if result.is_event_count {
        expected.len()
    } else {
        expected.len().min(2)
    };
    assert_eq!(evidence["events"], serde_json::Value::Array(expected));
    assert_eq!(result.aggregate["value"], count);
    Ok(())
}

fn parameter_values(
    values: &std::collections::BTreeMap<String, antalya_rs::Parameter>,
) -> std::collections::BTreeMap<&str, serde_json::Value> {
    values
        .iter()
        .map(|(key, value)| {
            let value = match value {
                antalya_rs::Parameter::String(v) => serde_json::json!(v),
                antalya_rs::Parameter::Int64(v) => serde_json::json!(v),
                antalya_rs::Parameter::UInt64(v) => serde_json::json!(v),
                antalya_rs::Parameter::Bool(v) => serde_json::json!(v),
                antalya_rs::Parameter::Null => serde_json::Value::Null,
            };
            (key.as_str(), value)
        })
        .collect()
}
