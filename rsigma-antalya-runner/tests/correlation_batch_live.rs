//! Native Iceberg qualification through real Arrow transport and completion proof.
#![deny(clippy::unwrap_used, clippy::expect_used)]
#[path = "correlation_batch_live/benchmark.rs"]
mod benchmark;
#[path = "correlation_batch_live/identity.rs"]
mod identity;
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint, Format,
    Query,
};
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    batch::{PreparedScan, plan_scans},
    catalog::{CatalogTarget, Catalogs},
    deployment::{Deployment, DeploymentConfig},
    execution::{Runner, RunnerLimits},
    output::{BatchMatchRun, BatchMemberRun, EvidenceKind, EvidenceRef, MatchRun, OccurrenceDraft},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
use std::{io::Read, time::Duration};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[cfg(feature = "iceberg-wildcard")]
    #[error(transparent)]
    Puffin(#[from] libwildcard::puffin::Error),
    #[cfg(feature = "iceberg-wildcard")]
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Integer(#[from] std::num::ParseIntError),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Catalog(#[from] rsigma_antalya_runner::catalog::CatalogError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error(transparent)]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error("fixture host command exited with {0}")]
    Host(std::process::ExitStatus),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("invalid native batch fixture")]
    Fixture,
}
const FROM: i64 = 1_794_312_000_000_000;
const IDS: [&str; 4] = [
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
    "44444444-4444-4444-8444-444444444444",
];
fn grant() -> AuthorizationContext {
    AuthorizationContext {
        receipt_id: "batch-fixture".into(),
        expected_principal: "fixture".into(),
    }
}
async fn columns(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    snapshot: i64,
) -> Result<Vec<(String, String)>, Error> {
    let query = Query::new(
        "DESCRIBE TABLE rsigma_ice.`logs.events_cold`",
        uuid::Uuid::new_v4().to_string(),
    )?
    .iceberg_snapshot(snapshot)?;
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
    Ok(columns)
}

#[tokio::test]
#[ignore = "requires owned Antalya bearer and native Iceberg fixtures"]
async fn shared_correlations_preserve_metrics_and_complete_evidence_on_both_snapshots()
-> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(30));
    let client = AntalyaClient::new(config.clone())?;
    let mut deployments = Vec::new();
    for (index, id) in IDS.iter().enumerate() {
        let (kind, condition) = if index == 0 {
            ("event_count", "gte: 1")
        } else if index == 3 {
            ("event_count", "gte: 100")
        } else {
            ("value_count", "field: E, gte: 1")
        };
        let yaml = format!(
            "title: source\nname: selected\nid: 99999999-9999-4999-8999-999999999999\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n---\ntitle: member\nid: {id}\ncorrelation: {{type: {kind}, rules: [selected], group-by: [host_group], timespan: 1s, window: tumbling, condition: {{{condition}}}}}\n"
        );
        deployments.push(Deployment::compile_with_distinct_mode(
            DeploymentConfig {
                tenant: "dmz".into(),
                stream: "batch-fixture".into(),
                release: "v1".into(),
                rule_id: (*id).into(),
                compiler: [7; 32],
                origin: FROM,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            &yaml,
            rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
            if index == 2 {
                rsigma_antalya_runner::DistinctMode::Hll
            } else {
                rsigma_antalya_runner::DistinctMode::Exact
            },
        )?);
    }
    let initial = metadata["initial"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    let current = metadata["current"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(initial, current);
    for (version, expected_events) in [("initial", 2), ("current", 4), ("initial", 2)] {
        let record = &metadata[version]["metadata"];
        let snapshot = record["current-snapshot-id"]
            .as_i64()
            .ok_or(Error::Fixture)?;
        let manifest = SourceManifest::new(
            "events".into(),
            "dmz".into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "rsigma_ice".into(),
                "logs.events_cold".into(),
                SourceVersion::Iceberg {
                    table_uuid: uuid::Uuid::parse_str(
                        record["table-uuid"].as_str().ok_or(Error::Fixture)?,
                    )?,
                    snapshot_id: snapshot,
                },
                columns(&client, &endpoint, snapshot).await?,
            )?],
        )?;
        let catalogs = Catalogs::new(vec![CatalogTarget::new(
            "rsigma_ice",
            "logs.events_cold",
            &std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?,
            &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
        )?])?;
        let mut runner = Runner::with_catalogs(config.clone(), RunnerLimits::default(), catalogs)?;
        let contexts = deployments
            .iter()
            .zip(["member-a", "member-b", "member-c", "member-empty"])
            .map(|(deployment, logical_run)| BatchMemberRun {
                deployment,
                logical_run,
                contracts: None,
            })
            .collect::<Vec<_>>();
        let mut drafts = Vec::new();
        let mut expected = Vec::new();
        for context in &contexts {
            let interval = context
                .deployment
                .schedule()
                .due(FROM, FROM + 1_000_000)?
                .next()
                .ok_or(Error::Fixture)??;
            drafts.push(context.deployment.prepare(&manifest, interval)?);
            let individual = context
                .deployment
                .prepare(&manifest, interval)?
                .authorize(endpoint.clone(), grant())?;
            let run = MatchRun::new(context.deployment, &individual, context.logical_run, None)?;
            let id = runner.admit(individual)?;
            let receipt = runner.prepare(id).await?;
            runner.complete(id).await?;
            let result = runner.take_verified(id)?;
            let mut cursor = run.decode(&result, &receipt)?;
            while let Some(draft) = cursor.next_draft()? {
                expected.push(semantic(draft, expected_events)?);
            }
            cursor.completion()?;
        }
        expected.sort_by_key(|v| v.0);
        assert_eq!(expected.len(), 3);
        let mut planned = plan_scans(drafts)?;
        assert_eq!(planned.len(), 1);
        let PreparedScan::Shared(batch) = planned.pop().ok_or(Error::Fixture)? else {
            return Err(Error::Fixture);
        };
        let approved = batch.authorize(endpoint.clone(), grant())?;
        let run = BatchMatchRun::new(&approved, "batch-run", &contexts)?;
        for (index, member) in run.members().iter().enumerate() {
            let descriptor = serde_json::to_value(member.descriptor())?;
            if index == 2 {
                assert_eq!(descriptor["distinct_mode"], "hll");
            } else {
                assert!(descriptor["distinct_mode"].is_null());
            }
        }
        let approximate = deployments.get(2).ok_or(Error::Fixture)?;
        let interval = approximate
            .schedule()
            .due(FROM, FROM + 1_000_000)?
            .next()
            .ok_or(Error::Fixture)??;
        let confirmation =
            approximate.prepare_batch_exact_confirmation(&approved, &manifest, interval)?;
        assert_eq!(confirmation.confirmation_of(), Some(approved.fingerprint()));
        assert_eq!(
            confirmation.distinct_mode(),
            rsigma_antalya_runner::DistinctMode::Exact
        );
        let confirmation = confirmation.authorize(endpoint.clone(), grant())?;
        let exact_run = MatchRun::new(approximate, &confirmation, "confirm-approx", None)?;
        let id = runner.admit_batch(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        assert!(result.charged_bytes() > 0);
        assert_eq!(result.charged_bytes(), runner.buffered_bytes());
        let mut cursor = run.decode(&result, &receipt)?;
        let mut actual = Vec::new();
        while let Some(draft) = cursor.next_draft()? {
            actual.push(semantic(draft, expected_events)?);
        }
        actual.sort_by_key(|v| v.0);
        assert_eq!(actual, expected);
        let completion = serde_json::to_value(cursor.completion()?)?;
        assert_eq!(completion["result_rows"], 3);
        assert_eq!(completion["members"][3]["matches"], 0);
        drop(cursor);
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        let id = runner.admit(confirmation)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        let mut cursor = exact_run.decode(&result, &receipt)?;
        let exact = semantic(cursor.next_draft()?.ok_or(Error::Fixture)?, expected_events)?;
        assert_eq!(exact.1["aggregate"]["value"], 1);
        assert!(cursor.next_draft()?.is_none());
        cursor.completion()?;
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        eprintln!(
            "{version}: {expected_events} events, matching complete individual/batch occurrences and full exact confirmation"
        );
    }
    Ok(())
}

fn semantic(
    draft: OccurrenceDraft<'_>,
    events: usize,
) -> Result<([u8; 32], serde_json::Value, Vec<u8>), Error> {
    let id = *draft.id().as_bytes();
    let manifest = draft.contribution_manifest().ok_or(Error::Fixture)?;
    let mut bytes = Vec::new();
    let digest = manifest.write(&mut bytes)?;
    assert_eq!(digest.events(), events as u64);
    let evidence = EvidenceRef::new(
        draft.evidence_scope(),
        "fixture:contributions",
        digest.digest(),
        digest.bytes(),
        EvidenceKind::Contributions {
            events: digest.events(),
        },
    )?;
    let envelope = serde_json::to_value(draft.attach(evidence)?)?;
    // The physical query fingerprint and intent deliberately differ; these are
    // the semantic identity, complete evidence and per-member accuracy contract.
    let value =
        serde_json::json!({"aggregate": envelope["aggregate"], "identity": envelope["identity"]});
    Ok((id, value, bytes))
}
