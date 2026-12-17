//! Run with the bundled Antalya bearer fixture described in docs/runner.md.
//! Never read ambient credentials.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint, Format,
    Outcome, Parameter, Query,
};
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    alerts::{AlertError, HitAnchor, HitIdentity, HitProfile, HitScope, decode_verified},
    execution::{RunState, Runner, RunnerLimits},
    prepare,
};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use std::{collections::BTreeMap, process::Command, time::Duration};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
    #[cfg(feature = "lo-test")]
    #[error("LO test engine failed")]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
    #[cfg(feature = "lo-test")]
    #[error(transparent)]
    Intake(#[from] rsigma_antalya_lo::Error),
    #[error(transparent)]
    Receiver(#[from] antalya_rs::ReceiverError),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error(transparent)]
    Profile(#[from] rsigma_convert::backends::clickhouse::ArrayProfileError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error(transparent)]
    Alert(#[from] AlertError),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error("fixture setup or schema did not satisfy the required contract")]
    Fixture,
}
type TestResult<T = ()> = Result<T, TestError>;
#[cfg(feature = "lo-test")]
#[path = "live_antalya/dispatch.rs"]
mod dispatch;
#[path = "live_antalya/output.rs"]
mod output;
#[path = "live_antalya/views.rs"]
mod views;

fn query(sql: String) -> TestResult<Query> {
    Ok(Query::new(sql, uuid::Uuid::new_v4().to_string())?)
}

fn backend(database: &str) -> ClickHouseBackend {
    let mut backend = ClickHouseBackend::new();
    backend.database = Some(database.into());
    backend.table = "events".into();
    backend.timestamp_field = "ts".into();
    backend.event_id_field = Some("event_id".into());
    backend.as_of_unix_micros = Some(1_794_312_000_900_000);
    backend
}

async fn metadata(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    database: &str,
    table: &str,
) -> TestResult<Vec<(String, String)>> {
    let query = query("SELECT name,type FROM system.columns WHERE database={db:String} AND table={table:String} ORDER BY position".into())?
        .parameter("db", Parameter::String(database.into()))?
        .parameter("table", Parameter::String(table.into()))?;
    let request = AuthorizedRequest::new(
        query,
        endpoint.clone(),
        Format::ArrowStream,
        AuthorizationContext {
            receipt_id: "source-schema".into(),
            expected_principal: "team_dmz".into(),
        },
    )?;
    let mut execution = client.fetch_authorized_arrow(request).await?;
    let mut columns = Vec::new();
    while let Some(batch) = execution.next_batch().await? {
        let names = batch
            .column_by_name("name")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        let types = batch
            .column_by_name("type")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        for (name, ty) in names.iter().zip(types.iter()) {
            columns.push((
                name.ok_or(TestError::Fixture)?.to_owned(),
                ty.ok_or(TestError::Fixture)?.to_owned(),
            ));
        }
    }
    if execution.outcome() != Outcome::Succeeded || columns.is_empty() {
        return Err(TestError::Fixture);
    }
    Ok(columns)
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn converted_hot_queries_execute_as_a_separate_read_principal() -> TestResult {
    qualify_hot().await
}

#[tokio::test]
#[ignore = "requires the pinned Antalya bearer fixture"]
async fn converted_hot_view_lifecycle() -> TestResult {
    views::qualify().await
}

async fn qualify_hot() -> TestResult {
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let token = std::env::var("ANTALYA_TEST_TOKEN")?;
    let reader_token = std::env::var("ANTALYA_TEST_DMZ_TOKEN")?;
    let container = std::env::var("ANTALYA_TEST_CONTAINER")?;
    if !container.starts_with("antalya-rs-")
        || !container
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(TestError::Fixture);
    }
    let deployment = AntalyaClient::new(
        Config::new(endpoint.clone(), Credentials::bearer(&token)?)
            .timeout(Duration::from_secs(20)),
    )?;
    let database = format!("rsigma_{}", uuid::Uuid::new_v4().simple());
    for sql in [
        format!("CREATE DATABASE {database}"),
        format!(
            "CREATE TABLE {database}.events (event_id UUID, ts DateTime64(6,'UTC'), E String, User LowCardinality(String)) ENGINE=MergeTree ORDER BY (ts,event_id)"
        ),
        format!(
            "INSERT INTO {database}.events VALUES ('00000000-0000-0000-0000-000000000001','2026-11-10 12:00:00.100000','a','alice'),('00000000-0000-0000-0000-000000000002','2026-11-10 12:00:00.900000','a','alice'),('00000000-0000-0000-0000-000000000003','2026-11-10 12:00:00.500000','b','bob')"
        ),
    ] {
        assert_eq!(
            deployment.execute_command(query(sql)?).await?.outcome,
            Outcome::Succeeded
        );
    }
    // Only this disposable fixture's local administrator creates the read role.
    // The bearer used by Runner has SELECT and lifecycle-control permissions,
    // with no CREATE/INSERT/DROP data privileges.
    let grant = format!(
        "CREATE USER IF NOT EXISTS team_dmz IDENTIFIED WITH jwt SETTINGS max_threads=1, max_memory_usage=200000000; GRANT SELECT ON {database}.* TO team_dmz; GRANT SELECT ON system.columns TO team_dmz; GRANT SELECT ON system.tables TO team_dmz; GRANT SELECT ON system.query_log TO team_dmz; GRANT KILL QUERY, SYSTEM FLUSH LOGS ON *.* TO team_dmz;"
    );
    let admin = Command::new("docker")
        .args([
            "exec",
            &container,
            "clickhouse-client",
            "--multiquery",
            "--query",
            &grant,
        ])
        .output()?;
    if !admin.status.success() {
        return Err(TestError::Fixture);
    }
    let config = Config::new(endpoint.clone(), Credentials::bearer(&reader_token)?)
        .timeout(Duration::from_secs(20));
    let reader = AntalyaClient::new(config.clone())?;
    let denied = reader
        .execute_command(query(format!(
            "INSERT INTO {database}.events SELECT * FROM {database}.events"
        ))?)
        .await?;
    // The client reports pre-execution refusals without claiming terminal proof.
    // Require the exact privilege refusal; an arbitrary Unknown is not enough.
    assert_eq!(denied.outcome, Outcome::Unknown);
    assert_eq!(
        denied.metrics.last_error,
        Some(antalya_rs::Error::at(
            antalya_rs::Phase::Data,
            antalya_rs::Cause::ServerResponse(Some(497)),
        ))
    );
    // The exact row assertions below also detect any unintended insertion.
    let columns = metadata(&reader, &endpoint, &database, "events").await?;
    let mut runner = Runner::new(config, RunnerLimits::default())?;
    let detection = "title: selected events\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";
    let correlation = format!(
        "{detection}\n---\ntitle: repeated selected events\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  group-by: [User]\n  condition: {{gte: 2}}\n"
    );
    let empty = detection.replace("E: a", "E: z");
    for (yaml, expected_rows) in [
        (detection, 2),
        (correlation.as_str(), 1),
        (empty.as_str(), 0),
    ] {
        let selected_backend = backend(&database);
        selected_backend.validate_schema(
            columns
                .iter()
                .map(|(name, ty)| (name.as_str(), ty.as_str())),
        )?;
        selected_backend.validate_correlation_timestamp(
            columns
                .iter()
                .map(|(name, ty)| (name.as_str(), ty.as_str())),
        )?;
        let mut drafts = prepare(
            &rsigma_parser::parse_sigma_yaml(yaml)?,
            selected_backend,
            BTreeMap::new(),
        )?;
        let draft = drafts.pop().ok_or(TestError::Fixture)?;
        assert!(drafts.is_empty());
        let request = draft.authorize(
            endpoint.clone(),
            AuthorizationContext {
                receipt_id: "live-hot-read".into(),
                expected_principal: "team_dmz".into(),
            },
        )?;
        let fingerprint = *request.fingerprint();
        let id = runner.admit(request)?;
        let receipt = runner.prepare(id).await?;
        let restored = antalya_rs::RecoveryReceipt::restore(
            Endpoint::parse(receipt.endpoint())?,
            receipt.query_id().into(),
            receipt.marker().into(),
            receipt.principal().into(),
        )?;
        runner.ready_transport(id).await?;
        let mut owned = runner.detach_ready(id)?;
        owned.start()?;
        while owned.poll_response().await? == RunState::Running {}
        assert_eq!(owned.state()?, RunState::ResponseComplete);
        assert!(owned.take_verified().is_err());
        let observed = reader.observe_terminal(owned.recovery_receipt()?).await?;
        assert_eq!(owned.accept_completion(&observed)?, RunState::Succeeded);
        assert_eq!(
            reader.confirm_termination(&restored).await?,
            antalya_rs::RemoteTermination::Succeeded
        );
        let result = owned.take_verified()?;
        assert_eq!(runner.occupied_slots(), 0);
        assert_eq!(result.fingerprint(), &fingerprint);
        assert_eq!(result.rows(), expected_rows);
        assert_eq!(result.receipt_id(), "live-hot-read");
        assert!(result.charged_bytes() > 0);
        let profile = if expected_rows == 1 {
            HitProfile::Correlation {
                groups: vec!["User".into()],
                anchor: HitAnchor::Evaluation,
            }
        } else {
            HitProfile::Detection {
                event_id: "event_id".into(),
                timestamp: "ts".into(),
            }
        };
        let scope = HitScope::new(
            "dmz".into(),
            result.rule_id().into(),
            "revision-1".into(),
            "hot-fixture".into(),
            "run-fixture".into(),
            1_794_312_000_000_000,
            1_794_312_000_900_001,
        )?;
        let mut hits = decode_verified(&result, &profile, &scope)?;
        let mut count = 0;
        while let Some(hit) = hits.next_hit()? {
            match hit.identity {
                HitIdentity::Detection { event_id } => assert!(
                    [
                        "00000000-0000-0000-0000-000000000001",
                        "00000000-0000-0000-0000-000000000002"
                    ]
                    .contains(&event_id.as_str())
                ),
                HitIdentity::Correlation { groups, .. } => {
                    assert_eq!(groups.get("User").map(String::as_str), Some("alice"))
                }
            }
            count += 1;
        }
        assert_eq!(count, expected_rows);
        if expected_rows == 0 {
            let invalid = HitProfile::Detection {
                event_id: "absent".into(),
                timestamp: "ts".into(),
            };
            assert!(matches!(
                decode_verified(&result, &invalid, &scope),
                Err(AlertError::MissingField)
            ));
        }
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
    }
    // Poll the large output/dispatch fixture separately from this debug frame.
    // Move and return the same owners; keep the default stack and client bounds.
    let (mut runner, _reader, endpoint, database, deployment) = tokio::spawn(async move {
        output::qualify(&mut runner, &reader, &endpoint, &database, &deployment).await?;
        Ok::<_, TestError>((runner, reader, endpoint, database, deployment))
    })
    .await??;
    // The converter omits inline SETTINGS in this integration. A subnormal
    // string must still match, proving that the client forwards its required
    // precise parsing setting to the bearer server.
    assert_eq!(
        deployment
            .execute_command(query(format!(
                "INSERT INTO {database}.events VALUES ('00000000-0000-0000-0000-000000000004','2026-11-10 12:00:00.500000','5e-324','alice'),('00000000-0000-0000-0000-000000000005','2026-11-10 12:00:00.500000','0','alice')"
            ))?)
            .await?.outcome,
        Outcome::Succeeded
    );
    let numeric = detection.replace("E: a", "E|gt: 0");
    let draft = prepare(
        &rsigma_parser::parse_sigma_yaml(&numeric)?,
        backend(&database),
        BTreeMap::new(),
    )?
    .pop()
    .ok_or(TestError::Fixture)?;
    let request = draft.authorize(
        endpoint.clone(),
        AuthorizationContext {
            receipt_id: "live-precise-numeric-read".into(),
            expected_principal: "team_dmz".into(),
        },
    )?;
    let id = runner.admit(request)?;
    runner.prepare(id).await?;
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    assert_eq!(result.rows(), 1);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    runner.shutdown().await?;
    assert_eq!(
        deployment
            .execute_command(query(format!("DROP DATABASE {database}"))?)
            .await?
            .outcome,
        Outcome::Succeeded
    );
    Ok(())
}
