use super::*;
use rsigma_antalya_runner::source::ecspect::{Field, Projection};

pub(super) fn projection(path: &[&str]) -> Result<Projection, TestError> {
    let bytes = include_bytes!("../fixtures/ecspect-scalar/descriptor.json");
    Ok(Projection::compile(
        bytes,
        Sha256::digest(bytes).into(),
        &[Field { path, name: "E" }],
    )?)
}

pub(super) fn projected_plan(
    deployment: &Deployment,
    run: Uuid,
    selected: &Projection,
) -> Result<HotCopyPlan, TestError> {
    let input = HotCopyInput::projected(
        "live".into(), "security.events".into(), Uuid::from_u128(1),
        vec![("tenant".into(), "String".into()), ("producer".into(), "String".into()),
             ("occurrence_id".into(), "String".into()),
             ("document".into(), "Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String), id Nullable(String)), user Tuple(name Nullable(String)))".into())],
        "copies".into(), selected, "evidence:ecspect-selection/1".into())?;
    Ok(HotCopyPlan::new(
        deployment,
        run,
        ScanWindow::new(20, 30, 0)?,
        "http://127.0.0.1:8123",
        input,
    )?)
}

#[test]
fn projected_plan_restores_original_mapping_and_refuses_reselection() -> Result<(), TestError> {
    let selected = projection(&["user", "name"])?;
    let deployment = deployment("team")?;
    let run = Uuid::from_u128(2);
    let original = projected_plan(&deployment, run, &selected)?;
    let bytes = original.encode()?;
    assert!(bytes.len() <= MAX_PLAN_BYTES);
    assert_eq!(
        original.projection_reference(),
        Some("evidence:ecspect-selection/1")
    );
    assert_eq!(original.projection_id(), Some(selected.id()));
    assert_eq!(original.dataset(), Some("identity.events"));
    assert!(matches!(
        original.copy_sql(),
        Err(HotCopyError::ProjectionRequired)
    ));
    let sql = original.copy_sql_projected(&selected)?;
    assert!(sql.contains("FROM live.`security.events`"));
    assert!(sql.contains("tupleElement(tupleElement(`document`, 'user'), 'name')"));
    assert!(sql.contains("max_rows_to_read=1000000"));
    let restored = HotCopyPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    assert_eq!(restored.encode()?, bytes);
    assert_eq!(restored.copy_sql_projected(&selected)?, sql);
    assert_eq!(restored.table_uuid(), original.table_uuid());
    let changed = projection(&["user", "id"])?;
    assert!(matches!(
        restored.copy_sql_projected(&changed),
        Err(HotCopyError::Mismatch)
    ));
    for pointer in [
        "/version",
        "/input/projection/id",
        "/input/projection/columns",
    ] {
        let mut changed: serde_json::Value = serde_json::from_slice(&bytes)?;
        *changed.pointer_mut(pointer).ok_or(TestError::Fixture)? = serde_json::json!(1);
        let changed = serde_json::to_vec(&changed)?;
        assert!(
            HotCopyPlan::restore(&changed, Sha256::digest(&changed).into(), &deployment, run)
                .is_err()
        );
    }
    Ok(())
}

#[cfg(feature = "lo-test")]
#[test]
fn projected_intake_binds_dataset_and_original_selection() -> Result<(), TestError> {
    use rsigma_antalya_lo::{SourceIntent, SourceOperation};
    let selected = projection(&["user", "name"])?;
    let plan = projected_plan(&deployment("team")?, Uuid::from_u128(2), &selected)?;
    let receipt = antalya_rs::RecoveryReceipt::restore(
        antalya_rs::Endpoint::parse("http://127.0.0.1:8123")?,
        plan.query_id(),
        Uuid::from_u128(3).to_string(),
        "fixture".into(),
    )?;
    assert!(matches!(
        SourceIntent::new(
            &plan,
            "other",
            "hot",
            SourceOperation::Copy,
            &receipt,
            "evidence:plan/1"
        ),
        Err(rsigma_antalya_lo::Error::Conflict)
    ));
    let intent = SourceIntent::new(
        &plan,
        "identity.events",
        "hot",
        SourceOperation::Copy,
        &receipt,
        "evidence:plan/1",
    )?;
    let restored = SourceIntent::restore(&intent.arguments()?)?;
    restored.validate(&plan, "identity.events", "hot")?;
    assert_eq!(
        restored.plan_digest(),
        <[u8; 32]>::from(Sha256::digest(plan.encode()?))
    );
    Ok(())
}

#[test]
fn projected_input_requires_the_physical_publication_envelope() -> Result<(), TestError> {
    let selected = projection(&["user", "name"])?;
    let valid: Vec<(String, String)> = vec![
        ("tenant".into(), "String".into()),
        ("producer".into(), "String".into()),
        ("occurrence_id".into(), "String".into()),
        ("document".into(), "Tuple(name String)".into()),
    ];
    for (field, replacement) in [
        ("document", None),
        ("producer", None),
        ("tenant", Some("UUID")),
        ("document", Some("String")),
    ] {
        let mut columns = valid.clone();
        columns.retain(|(name, _)| name != field);
        if let Some(ty) = replacement {
            columns.push((field.into(), ty.into()));
        }
        assert!(
            HotCopyInput::projected(
                "fixture".into(),
                "raw".into(),
                Uuid::from_u128(1),
                columns,
                "copies".into(),
                &selected,
                "evidence:selection/1".into()
            )
            .is_err()
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_projected_copy_checks_original_schema_receipt_and_release() -> Result<(), TestError> {
    live_copy(CopyFixture::Legacy).await
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_contract_copy_preserves_states_through_receipt_recovery() -> Result<(), TestError> {
    live_copy(CopyFixture::Scalars).await
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_array_copy_preserves_states_elements_and_receipt_recovery() -> Result<(), TestError> {
    live_copy(CopyFixture::Arrays).await
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_nested_copy_preserves_canonical_payload_and_receipt_recovery() -> Result<(), TestError>
{
    live_copy(CopyFixture::Nested).await
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_maps_copy_preserves_canonical_payload_and_receipt_recovery() -> Result<(), TestError>
{
    live_copy(CopyFixture::Maps).await
}

#[tokio::test]
#[ignore = "requires the bundled Antalya bearer fixture"]
async fn live_native_copy_preserves_exact_payload_and_receipt_recovery() -> Result<(), TestError> {
    live_copy(CopyFixture::Native).await
}

enum CopyFixture {
    Native,
    Legacy,
    Scalars,
    Arrays,
    Nested,
    Maps,
}

async fn live_copy(fixture: CopyFixture) -> Result<(), TestError> {
    let native = matches!(fixture, CopyFixture::Native);
    let states = !matches!(fixture, CopyFixture::Legacy | CopyFixture::Native);
    let arrays = matches!(fixture, CopyFixture::Arrays);
    let maps = matches!(fixture, CopyFixture::Maps);
    let nested = matches!(fixture, CopyFixture::Nested | CopyFixture::Maps);
    use antalya_rs::{
        AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint,
        Format, JwtReceiverProfile, Outcome, Query, RemoteTermination,
    };
    use arrow_array::StringArray;
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let container = std::env::var("ANTALYA_TEST_CONTAINER")?;
    if !container.starts_with("antalya-rs-")
        || !container
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(TestError::Fixture);
    }
    let address = std::env::var("ANTALYA_TEST_URL")?;
    let endpoint = Endpoint::parse(&address)?;
    let token = std::env::var("ANTALYA_TEST_TOKEN")?;
    let control = AntalyaClient::new(
        Config::new(endpoint.clone(), Credentials::bearer(&token)?)
            .timeout(std::time::Duration::from_secs(30)),
    )?;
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
    let database = format!("rsigma_projected_{}", Uuid::new_v4().simple());
    let filename = format!("{database}.parquet");
    let parquet = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../rsigma-antalya-runner")
        .join(if native {
            "tests/fixtures/ecspect-native/native.parquet"
        } else if maps {
            "tests/fixtures/ecspect-maps/native.parquet"
        } else if nested {
            "tests/fixtures/ecspect-nested/native.parquet"
        } else if arrays {
            "tests/fixtures/ecspect-arrays/native.parquet"
        } else if states {
            "tests/fixtures/ecspect-states/native.parquet"
        } else {
            "tests/fixtures/ecspect-scalar/native.parquet"
        });
    if !Command::new("docker")
        .arg("cp")
        .arg(parquet)
        .arg(format!(
            "{container}:/var/lib/clickhouse/user_files/{filename}"
        ))
        .status()?
        .success()
    {
        return Err(TestError::Fixture);
    }
    let input_uuid = Uuid::new_v4();
    // Administrative fixture setup only; source operations below use the SDK.
    let mut setup = Command::new("docker")
        .args([
            "exec",
            "-i",
            &container,
            "clickhouse-client",
            "--multiquery",
        ])
        .stdin(Stdio::piped())
        .spawn()?;
    write!(
        setup.stdin.take().ok_or(TestError::Fixture)?,
        "CREATE DATABASE {database}; CREATE TABLE {database}.events UUID '{input_uuid}' ENGINE=MergeTree ORDER BY tuple() AS SELECT * FROM file('{filename}', Parquet); {}",
        if native {
            String::new()
        } else {
            format!(
                "INSERT INTO {database}.events SELECT * REPLACE('other' AS tenant) FROM {database}.events;"
            )
        }
    )?;
    if !setup.wait()?.success() {
        return Err(TestError::Fixture);
    }
    let grant = || AuthorizationContext {
        receipt_id: "fixture-projected-copy".into(),
        expected_principal: "fixture".into(),
    };
    let request = AuthorizedRequest::new(
        Query::new(
            format!(
                "SELECT name,type FROM system.columns WHERE database='{database}' AND table='events' ORDER BY position"
            ),
            Uuid::new_v4().to_string(),
        )?,
        endpoint.clone(),
        Format::ArrowStream,
        grant(),
    )?;
    let mut read = client.fetch_authorized_arrow(request).await?;
    let mut columns = Vec::new();
    while let Some(batch) = read.next_batch().await? {
        let names = batch
            .column_by_name("name")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        let types = batch
            .column_by_name("type")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        for (name, ty) in names.iter().zip(types.iter()) {
            columns.push((
                name.ok_or(TestError::Fixture)?.into(),
                ty.ok_or(TestError::Fixture)?.into(),
            ));
        }
    }
    assert_eq!(read.outcome(), Outcome::Succeeded);
    let selected = if native {
        let descriptor = include_bytes!("../fixtures/ecspect-native/descriptor.json");
        let contract = rsigma_data::Contract::from_json(include_bytes!(
            "../fixtures/ecspect-native/contract.json"
        ))?;
        Projection::compile_native_contract(
            descriptor,
            Sha256::digest(descriptor).into(),
            "ecspect-native-typed-v1",
            &columns,
            rsigma_antalya_runner::source::ecspect::native::DocumentMetadata {
                tenant: "a",
                event_namespace: "p",
                event_id_path: &["event", "id"],
                utc_timestamp_path: &["@timestamp"],
            },
            &contract,
        )?
    } else if maps {
        let descriptor = include_bytes!("../fixtures/ecspect-maps/descriptor.json");
        let contract = rsigma_data::Contract::from_json(include_bytes!(
            "../fixtures/ecspect-maps/contract.json"
        ))?;
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?
    } else if nested {
        let descriptor = include_bytes!("../fixtures/ecspect-nested/descriptor.json");
        let contract = rsigma_data::Contract::from_json(include_bytes!(
            "../fixtures/ecspect-nested/contract.json"
        ))?;
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?
    } else if arrays {
        let descriptor = include_bytes!("../fixtures/ecspect-arrays/descriptor.json");
        let contract = rsigma_data::Contract::from_json(include_bytes!(
            "../fixtures/ecspect-arrays/contract.json"
        ))?;
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?
    } else if states {
        let descriptor = include_bytes!("../fixtures/ecspect-states/descriptor.json");
        let contract=rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"identity.events","fields":{"E":{"path":["optional","name"],"column":"E","type":"string","optional":true,"nullable":true,"state_column":"E_state"}}}"#)?;
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?
    } else {
        projection(&["user", "name"])?
    };
    let input = HotCopyInput::projected(
        database.clone(),
        "events".into(),
        input_uuid,
        columns.clone(),
        database.clone(),
        &selected,
        "evidence:fixture-selection/1".into(),
    )?;
    let deployment = if native {
        Deployment::compile(
            DeploymentConfig {
                tenant: "a".into(),
                stream: "test.raw".into(),
                release: "v1".into(),
                rule_id: "49f487da-7466-4025-9ee0-55ac847e418c".into(),
                compiler: [7; 32],
                origin: 0,
                cadence: 10_000_000,
                allowed_lateness: 0,
                page_limit: 2,
                session_history: None,
            },
            RULE,
        )?
    } else {
        deployment(if states { "a" } else { "team" })?
    };
    let span = if native { 10_000_000 } else { 10 };
    let start = if native {
        0
    } else if states {
        1_000_000
    } else {
        1_794_916_800_000_000
    };
    let run = Uuid::new_v4();
    let plan = HotCopyPlan::new(
        &deployment,
        run,
        ScanWindow::new(start, start + span, 0)?,
        &address,
        input,
    )?;
    let bytes = plan.encode()?;
    let changed = projection(&["user", "id"])?;
    assert!(matches!(
        plan.prepare_projected(&client, grant(), &changed).await,
        Err(HotCopyError::Mismatch)
    ));
    let pending = plan.prepare_projected(&client, grant(), &selected).await?;
    let receipt = pending.recovery_receipt()?;
    // Physical command admission; this token deadline is not an LO task permit.
    let mut execution = pending
        .ready_transport()
        .await?
        .admit_before(admit_before)?;
    // Deliberately ignore the reply; recover with the original remote receipt.
    let observation = control.observe_terminal(&receipt).await?;
    assert_eq!(
        execution.accept_termination(&observation)?,
        RemoteTermination::Succeeded
    );
    drop(execution);
    drop(plan);
    let restored = HotCopyPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    restored
        .verify_copy(&client, &receipt, &observation, &grant())
        .await?;
    let state = if maps {
        "multiIf(JSONExtractUInt(payload,'o','k4d6170','t')=0,0,JSONExtractUInt(payload,'o','k4d6170','t')=1,1,2)"
    } else if nested {
        "multiIf(JSONExtractUInt(payload,'o','k4f626a656374','t')=0,0,JSONExtractUInt(payload,'o','k4f626a656374','t')=1,1,2)"
    } else {
        "E_state"
    };
    let extra = if states {
        format!(
            ",toString(countIf({state}=0)) AS missing,toString(countIf({state}=1)) AS nulls,toString(countIf({state}=2)) AS present"
        )
    } else {
        String::new()
    };
    let matches = if native {
        "1"
    } else if maps {
        "JSONExtractString(payload,'o','k53656c6563746564','s')='s:alice'"
    } else if nested {
        "JSONExtractString(payload,'o','k4f626a656374','o','k6c6162656c','s')='s:alice'"
    } else if arrays {
        "has(E,'alice')"
    } else {
        "E='alice'"
    };
    let request = AuthorizedRequest::new(
        Query::new(
            format!(
                "SELECT toString(count()) AS rows,toString(uniqExact(event_id)) AS occurrences,toString(countIf({matches})) AS matches{extra} FROM {database}.{}",
                restored.table_name()
            ),
            Uuid::new_v4().to_string(),
        )?,
        endpoint.clone(),
        Format::ArrowStream,
        grant(),
    )?;
    let mut result = client.fetch_authorized_arrow(request).await?;
    let batch = result.next_batch().await?.ok_or(TestError::Fixture)?;
    let expected = if native {
        vec![("rows", "4"), ("occurrences", "4"), ("matches", "4")]
    } else if nested {
        vec![
            ("rows", "6"),
            ("occurrences", "6"),
            ("matches", "1"),
            ("missing", "1"),
            ("nulls", "1"),
            ("present", "4"),
        ]
    } else if arrays {
        vec![
            ("rows", "8"),
            ("occurrences", "8"),
            ("matches", "2"),
            ("missing", "3"),
            ("nulls", "1"),
            ("present", "4"),
        ]
    } else if states {
        vec![
            ("rows", "6"),
            ("occurrences", "6"),
            ("matches", "1"),
            ("missing", "3"),
            ("nulls", "1"),
            ("present", "2"),
        ]
    } else {
        vec![("rows", "4"), ("occurrences", "3"), ("matches", "4")]
    };
    for (name, expected) in expected {
        let values = batch
            .column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        assert_eq!(values.iter().collect::<Vec<_>>(), vec![Some(expected)]);
    }
    drop(batch);
    assert!(result.next_batch().await?.is_none());
    assert_eq!(result.outcome(), Outcome::Succeeded);
    if native {
        super::native::verify_native_rows(
            &client,
            &endpoint,
            grant(),
            &database,
            restored.table_name(),
        )
        .await?;
    }
    let empty = HotCopyPlan::new(
        &deployment,
        Uuid::new_v4(),
        ScanWindow::new(start + span, start + 2 * span, 0)?,
        &address,
        HotCopyInput::projected(
            database.clone(),
            "events".into(),
            input_uuid,
            columns,
            database.clone(),
            &selected,
            "evidence:fixture-selection/1".into(),
        )?,
    )?;
    let pending = empty.prepare_projected(&client, grant(), &selected).await?;
    let empty_receipt = pending.recovery_receipt()?;
    let mut empty_run = pending
        .ready_transport()
        .await?
        .admit_before(admit_before)?;
    assert!(empty_run.next_chunk().await?.is_none());
    let empty_proof = control.observe_terminal(&empty_receipt).await?;
    assert_eq!(
        empty_run.accept_termination(&empty_proof)?,
        RemoteTermination::Succeeded
    );
    empty
        .verify_copy(&client, &empty_receipt, &empty_proof, &grant())
        .await?;
    let empty_query = AuthorizedRequest::new(
        Query::new(
            format!(
                "SELECT toString(count()) AS rows FROM {database}.{}",
                empty.table_name()
            ),
            Uuid::new_v4().to_string(),
        )?,
        Endpoint::parse(&address)?,
        Format::ArrowStream,
        grant(),
    )?;
    let mut result = client.fetch_authorized_arrow(empty_query).await?;
    let batch = result.next_batch().await?.ok_or(TestError::Fixture)?;
    let rows = batch
        .column_by_name("rows")
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .ok_or(TestError::Fixture)?;
    assert_eq!(rows.iter().collect::<Vec<_>>(), vec![Some("0")]);
    drop(batch);
    assert!(result.next_batch().await?.is_none());
    assert_eq!(result.outcome(), Outcome::Succeeded);
    // A fresh input column invalidates original metadata preparation.
    assert_eq!(
        control
            .execute_command(Query::new(
                format!("ALTER TABLE {database}.events ADD COLUMN unrelated UInt8"),
                Uuid::new_v4().to_string()
            )?)
            .await?
            .outcome,
        Outcome::Succeeded
    );
    assert!(matches!(
        restored
            .prepare_projected(&client, grant(), &selected)
            .await,
        Err(HotCopyError::Source(SourceError::ChangedSource))
    ));
    // Release eligibility is a host obligation; this exercises the physical
    // path using the frozen projected output schema, not the raw input schema.
    let pending = restored.prepare_release(&client, grant()).await?;
    let receipt = pending.recovery_receipt()?;
    let mut release = pending
        .ready_transport()
        .await?
        .admit_before(admit_before)?;
    assert!(release.next_chunk().await?.is_none());
    assert_eq!(
        release.accept_termination(&control.observe_terminal(&receipt).await?)?,
        RemoteTermination::Succeeded
    );
    Ok(())
}
