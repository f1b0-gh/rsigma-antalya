//! Actual runner timing, including preparation, source admission, Arrow,
//! completion verification, occurrence decoding and full contribution validation.
use super::*;
use rsigma_antalya_runner::{
    CorrelationOutput, DistinctMode, alerts::HitIdentity, batch::prepare_catalog,
};
use sha2::{Digest, Sha256};
use std::time::Instant;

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
    let mut deployments = Vec::new();
    for (index, id) in IDS.iter().take(3).enumerate() {
        let (kind, condition) = if index == 0 {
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
                let start = Instant::now();
                let mut actual = Vec::new();
                let mut query_ids = Vec::new();
                if variant == "separate" {
                    for ((deployment, interval), context) in intervals.iter().zip(&contexts) {
                        let draft = deployment.prepare(&manifest, *interval)?;
                        if iteration == 0 {
                            sql.insert(
                                deployment.rule_id().into(),
                                serde_json::json!({"sql":draft.sql(),"settings":draft.settings()}),
                            );
                        }
                        let approved = draft.authorize(endpoint.clone(), grant())?;
                        query_ids.push(approved.query_id().to_owned());
                        let run = MatchRun::new(deployment, &approved, context.logical_run, None)?;
                        let id = runner.admit(approved)?;
                        let receipt = runner.prepare(id).await?;
                        runner.complete(id).await?;
                        let result = runner.take_verified(id)?;
                        let mut cursor = run.decode(&result, &receipt)?;
                        while let Some(draft) = cursor.next_draft()? {
                            actual.push(semantic_large(draft, rows)?);
                        }
                        cursor.completion()?;
                    }
                } else {
                    let mut prepared = prepare_catalog(&intervals, &manifest)?;
                    assert_eq!(prepared.len(), 1);
                    let PreparedScan::Shared(batch) = prepared.pop().ok_or(Error::Fixture)? else {
                        return Err(Error::Fixture);
                    };
                    if iteration == 0 {
                        sql.insert(
                            "shared".into(),
                            serde_json::json!({"sql":batch.sql(),"settings":batch.settings()}),
                        );
                    }
                    let approved = batch.authorize(endpoint.clone(), grant())?;
                    query_ids.push(approved.query_id().to_owned());
                    let run = BatchMatchRun::new(&approved, "bench-batch", &contexts)?;
                    let id = runner.admit_batch(approved)?;
                    let receipt = runner.prepare(id).await?;
                    runner.complete(id).await?;
                    let result = runner.take_verified(id)?;
                    let mut cursor = run.decode(&result, &receipt)?;
                    while let Some(draft) = cursor.next_draft()? {
                        actual.push(semantic_large(draft, rows)?);
                    }
                    cursor.completion()?;
                }
                let wall_ns = start.elapsed().as_nanos();
                assert_eq!(runner.buffered_bytes(), 0);
                actual.sort_by_key(|v| v.0);
                assert_eq!(actual.len() as u64, 3 * rows.div_ceil(1024));
                assert!(actual.windows(2).all(|p| p[0].0 != p[1].0));
                if let Some(reference) = &expected {
                    assert_eq!(&actual, reference);
                } else {
                    expected = Some(actual);
                }
                samples.push(serde_json::json!({"tier":tier,"variant":variant,"iteration":iteration,"warmup":iteration<2,"wall_ns":wall_ns,"query_ids":query_ids}));
                eprintln!("{tier} {variant} {iteration}: {} ms", wall_ns / 1_000_000);
            }
        }
        let digest = Sha256::digest(serde_json::to_vec(&expected)?);
        plans.insert(tier.into(),serde_json::json!({"queries":sql,"semantic_sha256":digest.as_slice(),"source":manifest}));
    }
    serde_json::to_writer_pretty(
        report_file,
        &serde_json::json!({"complete":true,"rows":rows,"samples":samples,"plans":plans}),
    )?;
    Ok(())
}

fn semantic_large(
    draft: OccurrenceDraft<'_>,
    rows: u64,
) -> Result<([u8; 32], serde_json::Value, Vec<u8>), Error> {
    let HitIdentity::Correlation { groups, .. } = draft.identity() else {
        return Err(Error::Fixture);
    };
    let group = groups
        .get("User")
        .and_then(|g| g.strip_prefix('g'))
        .ok_or(Error::Fixture)?
        .parse::<u64>()?;
    if group >= rows.div_ceil(1024) {
        return Err(Error::Fixture);
    }
    let id = *draft.id().as_bytes();
    let mut bytes = Vec::new();
    let digest = draft
        .contribution_manifest()
        .ok_or(Error::Fixture)?
        .write(&mut bytes)?;
    let evidence = serde_json::from_slice::<serde_json::Value>(&bytes)?;
    let expected=(group*1024..((group+1)*1024).min(rows)).step_by(32).map(|event|serde_json::json!({"detection":"selected","event_id":format!("{event:08}"),"timestamp":100_000_000})).collect::<Vec<_>>();
    assert_eq!(
        evidence["events"],
        serde_json::Value::Array(expected.clone())
    );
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
    let count = if envelope["scope"]["rule_id"] == IDS[0] {
        expected.len()
    } else {
        expected.len().min(2)
    };
    assert_eq!(envelope["aggregate"]["value"], count);
    Ok((id, envelope["aggregate"].clone(), bytes))
}
