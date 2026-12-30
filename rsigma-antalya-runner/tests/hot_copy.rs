#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::{
    deployment::{Deployment, DeploymentConfig, DeploymentError},
    source::{
        ScanWindow, SourceError,
        hot::{HotCopyError, HotCopyInput, HotCopyPlan, MAX_PLAN_BYTES},
    },
};
use sha2::{Digest, Sha256};
use uuid::Uuid;
#[cfg(feature = "lo-test")]
#[path = "hot_copy/lo.rs"]
mod lo;
#[path = "hot_copy/native.rs"]
mod native;
#[path = "hot_copy/projection.rs"]
mod projection;

const RULE: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[cfg(feature = "lo-test")]
    #[error("LO source intake failed")]
    Lo(#[from] rsigma_antalya_lo::Error),
    #[cfg(feature = "lo-test")]
    #[error("LO engine failed")]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
    #[error("fixture I/O failed")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Transport(#[from] antalya_rs::TransportError),
    #[error(transparent)]
    Receiver(#[from] antalya_rs::ReceiverError),
    #[error("fixture environment unavailable")]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error("unexpected fixture result")]
    Fixture,
    #[error(transparent)]
    Hot(#[from] HotCopyError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Projection(#[from] rsigma_antalya_runner::source::ecspect::ProjectionError),
}

#[test]
fn malformed_saved_data_preserves_typed_source_without_echoing_input() -> Result<(), TestError> {
    use std::error::Error;
    let bytes = br#"{"version":"sensitive-test-value"}"#;
    let error = HotCopyPlan::restore(
        bytes,
        Sha256::digest(bytes).into(),
        &deployment("dmz")?,
        Uuid::from_u128(2),
    )
    .err()
    .ok_or(TestError::Fixture)?;
    assert!(matches!(error, HotCopyError::Json(_)));
    assert!(
        error
            .source()
            .is_some_and(|source| source.is::<serde_json::Error>())
    );
    assert!(!format!("{error:?}").contains("sensitive-test-value"));
    Ok(())
}

#[test]
fn input_schema_rejects_duplicates_missing_fields_and_nullable_time() {
    let valid = vec![
        ("tenant".to_owned(), "String".to_owned()),
        ("id".into(), "String".into()),
        ("ts".into(), "DateTime64(6, 'UTC')".into()),
    ];
    let mut duplicate = valid.clone();
    duplicate.push(("tenant".into(), "String".into()));
    let mut nullable_time = valid.clone();
    if let Some((_, ty)) = nullable_time.last_mut() {
        *ty = "Nullable(DateTime64(6, 'UTC'))".into();
    }
    let mut array_identity = valid.clone();
    if let Some((_, ty)) = array_identity.get_mut(1) {
        *ty = "Array(String)".into();
    }
    for columns in [
        Vec::new(),
        duplicate,
        nullable_time,
        array_identity,
        vec![("id".into(), "String".into())],
        valid.iter().cycle().take(66).cloned().collect(),
    ] {
        assert!(
            HotCopyInput::new(
                "live".into(),
                "events".into(),
                Uuid::from_u128(1),
                columns,
                "tenant".into(),
                "id".into(),
                "ts".into(),
                "copies".into()
            )
            .is_err()
        );
    }
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_copy_restores_original_identity_and_checks_proof_and_replacement()
-> Result<(), TestError> {
    use antalya_rs::{
        AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint,
        Format, JwtReceiverProfile, Outcome, Query, RecoveryReceipt, RemoteTermination,
    };
    use arrow_array::StringArray;
    let address = std::env::var("ANTALYA_TEST_URL")?;
    let endpoint = Endpoint::parse(&address)?;
    let token = std::env::var("ANTALYA_TEST_TOKEN")?;
    let control = AntalyaClient::new(
        Config::new(endpoint.clone(), Credentials::bearer(&token)?)
            .timeout(std::time::Duration::from_secs(30)),
    )?;
    // The fixture qualifies signature/issuer/audience, required exp and zero
    // leeway/cache. Its lifetime is not an actual LO dispatch permit.
    let config = Config::jwt_receiver(
        JwtReceiverProfile::new(
            endpoint.clone(),
            "antalya-rs-fixture",
            "antalya-rs",
            "fixture",
            0,
        )?,
        &token,
    )?
    .timeout(std::time::Duration::from_secs(30));
    let admit_before = config.receiver_refuses_by().ok_or(TestError::Fixture)?;
    let client = AntalyaClient::new(config)?;
    let database = format!("rsigma_hot_{}", Uuid::new_v4().simple());
    let input_uuid = Uuid::new_v4();
    for sql in [
        format!("CREATE DATABASE {database}"),
        format!(
            "CREATE TABLE {database}.events UUID '{input_uuid}' (tenant String,id String,ts DateTime64(6,'UTC'),E Nullable(String)) ENGINE=MergeTree ORDER BY tuple()"
        ),
        format!(
            "INSERT INTO {database}.events SELECT tenant,id,fromUnixTimestamp64Micro(ts),E FROM values('tenant String,id String,ts Int64,E Nullable(String)',('dmz','first',20,'a'),('dmz','last',29,NULL),('dmz','before',19,'a'),('dmz','after',30,'a'),('other','wrong-tenant',25,'a'))"
        ),
    ] {
        assert_eq!(
            client
                .execute_command(Query::new(sql, Uuid::new_v4().to_string())?)
                .await?
                .outcome,
            Outcome::Succeeded
        );
    }
    let grant = || AuthorizationContext {
        receipt_id: "fixture-hot-copy".into(),
        expected_principal: "fixture".into(),
    };
    let deployment = deployment("dmz")?;
    let run = Uuid::new_v4();
    let columns = || {
        vec![
            ("tenant".into(), "String".into()),
            ("id".into(), "String".into()),
            ("ts".into(), "DateTime64(6, 'UTC')".into()),
            ("E".into(), "Nullable(String)".into()),
        ]
    };
    for (from, expected) in [(20, vec!["first", "last"]), (40, vec![])] {
        let input = HotCopyInput::new(
            database.clone(),
            "events".into(),
            input_uuid,
            columns(),
            "tenant".into(),
            "id".into(),
            "ts".into(),
            database.clone(),
        )?;
        let plan = HotCopyPlan::new(
            &deployment,
            run,
            ScanWindow::new(from, from + 10, 0)?,
            &address,
            input,
        )?;
        let saved = plan.encode()?;
        let pending = plan.prepare(&client, grant()).await?;
        let receipt = pending.recovery_receipt()?;
        plan.validate_receipt(&receipt)?;
        // Test the physical adapter boundary only. A production host must retain
        // this intent/receipt with LO and recheck authority at admission.
        let mut execution = pending
            .ready_transport()
            .await?
            .admit_before(admit_before)?;
        if expected.is_empty() {
            assert!(execution.next_chunk().await?.is_none());
        }
        // For the nonempty copy, deliberately do not read the command reply.
        // Exact remote termination plus physical identity can establish a DDL
        // effect; this must never be used to reconstruct lost SELECT bytes.
        let observation = control.observe_terminal(&receipt).await?;
        assert_eq!(
            execution.accept_termination(&observation)?,
            RemoteTermination::Succeeded
        );
        drop(execution);
        drop(plan);
        let restored =
            HotCopyPlan::restore(&saved, Sha256::digest(&saved).into(), &deployment, run)?;
        restored
            .verify_copy(&client, &receipt, &observation, &grant())
            .await?;
        let foreign = RecoveryReceipt::restore(
            endpoint.clone(),
            receipt.query_id().into(),
            Uuid::new_v4().to_string(),
            receipt.principal().into(),
        )?;
        assert!(matches!(
            restored
                .verify_copy(&client, &foreign, &observation, &grant())
                .await,
            Err(HotCopyError::NotAcquired)
        ));
        let sql = format!(
            "SELECT id FROM {database}.{} ORDER BY id",
            restored.table_name()
        );
        let request = AuthorizedRequest::new(
            Query::new(sql, Uuid::new_v4().to_string())?,
            endpoint.clone(),
            Format::ArrowStream,
            grant(),
        )?;
        let mut read = client.fetch_authorized_arrow(request).await?;
        let mut actual = Vec::new();
        while let Some(batch) = read.next_batch().await? {
            let ids = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or(TestError::Fixture)?;
            for id in ids.iter() {
                actual.push(id.ok_or(TestError::Fixture)?.to_owned());
            }
        }
        assert_eq!(read.outcome(), Outcome::Succeeded);
        assert_eq!(actual, expected);
        if expected.is_empty() {
            // The physical operation follows a host retention decision. This
            // fixture does not claim to implement or qualify that LO decision.
            let pending = restored.prepare_release(&client, grant()).await?;
            let release_receipt = pending.recovery_receipt()?;
            assert_eq!(release_receipt.query_id(), restored.release_query_id());
            let mut release = pending
                .ready_transport()
                .await?
                .admit_before(admit_before)?;
            assert!(release.next_chunk().await?.is_none());
            assert_eq!(
                release.accept_termination(&control.observe_terminal(&release_receipt).await?)?,
                RemoteTermination::Succeeded
            );
            assert!(matches!(
                restored.prepare_release(&client, grant()).await,
                Err(HotCopyError::Source(SourceError::ChangedSource))
            ));
            continue;
        }
        // Same name/schema, another UUID: original command success cannot bless it.
        for sql in [
            format!("DROP TABLE {database}.{} SYNC", restored.table_name()),
            format!(
                "CREATE TABLE {database}.{} AS {database}.events",
                restored.table_name()
            ),
        ] {
            assert_eq!(
                client
                    .execute_command(Query::new(sql, Uuid::new_v4().to_string())?)
                    .await?
                    .outcome,
                Outcome::Succeeded
            );
        }
        assert!(matches!(
            restored
                .verify_copy(&client, &receipt, &observation, &grant())
                .await,
            Err(HotCopyError::Source(SourceError::ChangedSource))
        ));
        assert!(matches!(
            restored.prepare_release(&client, grant()).await,
            Err(HotCopyError::Source(SourceError::ChangedSource))
        ));
    }
    let wrong = HotCopyInput::new(
        database.clone(),
        "events".into(),
        Uuid::new_v4(),
        columns(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        database,
    )?;
    let wrong = HotCopyPlan::new(
        &deployment,
        run,
        ScanWindow::new(20, 30, 0)?,
        &address,
        wrong,
    )?;
    assert!(matches!(
        wrong.prepare(&client, grant()).await,
        Err(HotCopyError::Source(SourceError::ChangedSource))
    ));
    Ok(())
}
fn deployment(tenant: &str) -> Result<Deployment, DeploymentError> {
    Deployment::compile(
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
        RULE,
    )
}
fn input() -> Result<HotCopyInput, HotCopyError> {
    HotCopyInput::new(
        "live".into(),
        "security.events".into(),
        Uuid::from_u128(1),
        vec![
            ("tenant".into(), "String".into()),
            ("id".into(), "String".into()),
            ("ts".into(), "DateTime64(6, 'UTC')".into()),
            ("E".into(), "Nullable(String)".into()),
        ],
        "tenant".into(),
        "id".into(),
        "ts".into(),
        "copies".into(),
    )
}
fn plan(deployment: &Deployment, run: Uuid) -> Result<HotCopyPlan, TestError> {
    Ok(HotCopyPlan::new(
        deployment,
        run,
        ScanWindow::new(20, 30, 0)?,
        "http://127.0.0.1:8123",
        input()?,
    )?)
}

#[test]
fn restores_original_copy_and_refuses_changed_scope_or_bytes() -> Result<(), TestError> {
    let deployment = deployment("dmz")?;
    let run = Uuid::from_u128(2);
    let original = plan(&deployment, run)?;
    let bytes = original.encode()?;
    let digest = Sha256::digest(&bytes).into();
    let restored = HotCopyPlan::restore(&bytes, digest, &deployment, run)?;
    assert_eq!(restored.encode()?, bytes);
    assert_eq!(restored.copy_sql()?, original.copy_sql()?);
    assert_eq!(restored.table_uuid(), original.table_uuid());
    assert_ne!(plan(&deployment, run)?.table_uuid(), original.table_uuid());
    assert!(matches!(
        HotCopyPlan::restore(&bytes, digest, &deployment, Uuid::from_u128(3)),
        Err(HotCopyError::Mismatch)
    ));
    assert!(matches!(
        HotCopyPlan::restore(&bytes, [0; 32], &deployment, run),
        Err(HotCopyError::Mismatch)
    ));
    let other = self::deployment("other")?;
    assert!(matches!(
        HotCopyPlan::restore(&bytes, digest, &other, run),
        Err(HotCopyError::Mismatch)
    ));
    Ok(())
}

#[test]
fn copy_is_scoped_bounded_and_does_not_treat_existing_tables_as_success() -> Result<(), TestError> {
    let plan = plan(&deployment("dmz'quoted")?, Uuid::from_u128(2))?;
    let sql = plan.copy_sql()?;
    assert!(sql.starts_with("CREATE TABLE copies.rsigma_hot_"));
    assert!(sql.contains(" FROM live.`security.events` WHERE toString(tenant)='dmz\\'quoted'"));
    assert!(sql.contains("toUnixTimestamp64Micro(toDateTime64(ts,6,'UTC'))>=20"));
    assert!(sql.contains("toUnixTimestamp64Micro(toDateTime64(ts,6,'UTC'))<30"));
    assert!(sql.contains("max_rows_to_read=1000000"));
    assert!(!sql.contains("IF NOT EXISTS"));
    assert!(!sql.contains("SELECT *"));
    assert!(sql.contains(&plan.table_uuid().to_string()));
    assert_eq!(
        plan.release_sql()?,
        format!("DROP TABLE copies.{} SYNC", plan.table_name())
    );
    Ok(())
}

#[test]
fn restore_checks_bounds_versions_and_constructor_invariants() -> Result<(), TestError> {
    let deployment = deployment("dmz")?;
    let run = Uuid::from_u128(2);
    let bytes = plan(&deployment, run)?.encode()?;
    for (field, value) in [
        ("version", serde_json::json!(2)),
        ("copy_uuid", serde_json::json!(Uuid::nil())),
        (
            "endpoint",
            serde_json::json!("http://user:password@localhost"),
        ),
    ] {
        let mut changed: serde_json::Value = serde_json::from_slice(&bytes)?;
        changed[field] = value;
        let changed = serde_json::to_vec(&changed)?;
        assert!(
            HotCopyPlan::restore(&changed, Sha256::digest(&changed).into(), &deployment, run)
                .is_err()
        );
    }
    let oversized = vec![b' '; MAX_PLAN_BYTES + 1];
    assert!(matches!(
        HotCopyPlan::restore(&oversized, [0; 32], &deployment, run),
        Err(HotCopyError::Limit)
    ));
    assert!(
        HotCopyPlan::new(
            &deployment,
            Uuid::nil(),
            ScanWindow::new(20, 30, 0)?,
            "http://localhost",
            input()?
        )
        .is_err()
    );
    assert!(
        HotCopyPlan::new(
            &deployment,
            run,
            ScanWindow::new(21, 30, 0)?,
            "http://localhost",
            input()?
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn session_history_survives_retained_plan_restore() -> Result<(), TestError> {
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
    let plan = HotCopyPlan::new(&deployment, run, window, "http://127.0.0.1:8123", input()?)?;
    let bytes = plan.encode()?;
    let restored = HotCopyPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    assert_eq!(restored.encode()?, bytes);
    assert_eq!(restored.copy_sql()?, plan.copy_sql()?);
    assert!(plan.copy_sql()?.contains(">=0 AND"));
    let saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(saved["session_history"], 0);
    assert_eq!(saved["history"], 10_000_000);
    assert_eq!(saved["version"], 3);
    Ok(())
}
