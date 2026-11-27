//! Native Iceberg qualification through real Arrow transport and completion proof.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint, Format,
    Query,
};
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    batch::{BatchLimits, PreparedDetectionBatch},
    catalog::{CatalogTarget, Catalogs},
    deployment::{Deployment, DeploymentConfig},
    execution::{Runner, RunnerLimits},
    output::{BatchMatchRun, BatchMemberRun, EvidenceKind, EvidenceRef, MatchRun},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
use std::{io::Read, time::Duration};

#[derive(Debug, thiserror::Error)]
enum Error {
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
    #[error("invalid native batch fixture")]
    Fixture,
}
const FROM: i64 = 1_794_312_000_000_000;
const IDS: [&str; 3] = [
    "11111111-1111-4111-8111-111111111111",
    "22222222-2222-4222-8222-222222222222",
    "33333333-3333-4333-8333-333333333333",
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
async fn shared_arrow_matches_individual_occurrences_on_both_pinned_snapshots() -> Result<(), Error>
{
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
        let value = if index == 2 { "absent" } else { "a" };
        deployments.push(Deployment::compile(DeploymentConfig {
            tenant: "dmz".into(), stream: "batch-fixture".into(), release: "v1".into(), rule_id: (*id).into(),
            compiler: [7; 32], origin: FROM, cadence: 1_000_000, allowed_lateness: 0, page_limit: 1, session_history: None,
        }, &format!("title: batch fixture\nid: {id}\nlogsource: {{category: test}}\ndetection: {{s: {{E: {value}}}, condition: s}}"))?);
    }
    let initial = metadata["initial"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    let current = metadata["current"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(initial, current);
    for (version, expected_events) in [("initial", 2), ("current", 4)] {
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
            .zip(["member-a", "member-b", "member-c"])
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
                expected.push(*draft.id().as_bytes());
            }
            cursor.completion()?;
        }
        expected.sort();
        assert_eq!(expected.len(), expected_events * 2);
        let approved = PreparedDetectionBatch::new(drafts, BatchLimits::default())?
            .authorize(endpoint.clone(), grant())?;
        let run = BatchMatchRun::new(&approved, "batch-run", &contexts)?;
        let id = runner.admit_batch(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        assert!(result.charged_bytes() > 0);
        assert_eq!(result.charged_bytes(), runner.buffered_bytes());
        let mut cursor = run.decode(&result, &receipt)?;
        let mut actual = Vec::new();
        let mut counts = [0; 3];
        while let Some(draft) = cursor.next_draft()? {
            actual.push(*draft.id().as_bytes());
            let evidence = EvidenceRef::new(
                draft.evidence_scope(),
                "fixture:event",
                [3; 32],
                1,
                EvidenceKind::Event,
            )?;
            let envelope = serde_json::to_value(draft.attach(evidence)?)?;
            let index = IDS
                .iter()
                .position(|id| Some(*id) == envelope["scope"]["rule_id"].as_str())
                .ok_or(Error::Fixture)?;
            *counts.get_mut(index).ok_or(Error::Fixture)? += 1;
        }
        actual.sort();
        assert_eq!(actual, expected);
        assert_eq!(counts, [expected_events, expected_events, 0]);
        let completion = serde_json::to_value(cursor.completion()?)?;
        assert_eq!(completion["result_rows"], expected_events * 2);
        assert_eq!(completion["members"][2]["matches"], 0);
        drop(cursor);
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
        eprintln!(
            "{version}: {expected_events} events, matching complete individual/batch occurrences"
        );
        qualify_wide(&endpoint, &manifest, &mut runner, expected_events).await?;
    }
    Ok(())
}

async fn qualify_wide(
    endpoint: &Endpoint,
    manifest: &SourceManifest,
    runner: &mut Runner,
    events: usize,
) -> Result<(), Error> {
    let mut deployments = Vec::new();
    let mut drafts = Vec::new();
    let mut expected = Vec::new();
    let mut names = Vec::new();
    for index in 0..64 {
        let id = uuid::Uuid::from_u128(1000 + index as u128).to_string();
        let value = if index == 2 { "absent" } else { "a" };
        let deployment = Deployment::compile(
            DeploymentConfig {
                tenant: "dmz".into(),
                stream: "batch-fixture".into(),
                release: "v1".into(),
                rule_id: id.clone(),
                compiler: [7; 32],
                origin: FROM,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            &format!(
                "title: wide member
id: {id}
logsource: {{category: test}}
detection: {{s: {{E: {value}}}, condition: s}}"
            ),
        )?;
        let interval = deployment
            .schedule()
            .due(FROM, FROM + 1_000_000)?
            .next()
            .ok_or(Error::Fixture)??;
        drafts.push(deployment.prepare(manifest, interval)?);
        deployments.push(deployment);
        names.push(format!("wide-{index}"));
        if index != 2 {
            for event in if events == 2 {
                vec![1, 3]
            } else {
                vec![1, 2, 3, 4]
            } {
                expected.push((id.clone(), uuid::Uuid::from_u128(event).to_string()));
            }
        }
    }
    let approved = PreparedDetectionBatch::new(
        drafts,
        BatchLimits {
            max_rules: 64,
            ..Default::default()
        },
    )?
    .authorize(endpoint.clone(), grant())?;
    let contexts = deployments
        .iter()
        .zip(&names)
        .map(|(deployment, logical_run)| BatchMemberRun {
            deployment,
            logical_run,
            contracts: None,
        })
        .collect::<Vec<_>>();
    let run = BatchMatchRun::new(&approved, "wide-batch", &contexts)?;
    let id = runner.admit_batch(approved)?;
    let receipt = runner.prepare(id).await?;
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    let mut cursor = run.decode(&result, &receipt)?;
    let mut actual = Vec::new();
    while let Some(draft) = cursor.next_draft()? {
        let event = match draft.identity() {
            rsigma_antalya_runner::alerts::HitIdentity::Detection { event_id } => event_id.clone(),
            _ => return Err(Error::Fixture),
        };
        let evidence = EvidenceRef::new(
            draft.evidence_scope(),
            "fixture:wide-event",
            [3; 32],
            1,
            EvidenceKind::Event,
        )?;
        let envelope = serde_json::to_value(draft.attach(evidence)?)?;
        actual.push((
            envelope["scope"]["rule_id"]
                .as_str()
                .ok_or(Error::Fixture)?
                .to_owned(),
            event,
        ));
    }
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
    let completion = serde_json::to_value(cursor.completion()?)?;
    assert_eq!(
        completion["members"]
            .as_array()
            .ok_or(Error::Fixture)?
            .len(),
        64
    );
    assert_eq!(completion["members"][2]["matches"], 0);
    assert_eq!(completion["members"][63]["matches"], events);
    drop(cursor);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    eprintln!(
        "64 explicit members: {} complete rule/event pairs",
        actual.len()
    );
    Ok(())
}
