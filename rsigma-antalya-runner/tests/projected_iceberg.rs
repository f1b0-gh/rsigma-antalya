//! Physical SDK Parquet / Iceberg qualification, not production LO admission.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint, Format,
    Outcome, Query,
};
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    PreparedSelect,
    catalog::{CatalogTarget, Catalogs},
    execution::{RunState, Runner, RunnerLimits},
    source::{
        ScanWindow, SourceManifest, SourceSpec, SourceVersion,
        ecspect::{Field, Projection},
        prepare_scan,
    },
};
use sha2::{Digest, Sha256};
use std::{io::Read, process::Command, sync::Arc, time::Duration};
use uuid::Uuid;
#[path = "projected_iceberg/contributions.rs"]
mod contributions;
#[path = "projected_iceberg/ecspect_arrays.rs"]
mod ecspect_arrays;
#[path = "projected_iceberg/ecspect_cardinality.rs"]
mod ecspect_cardinality;
#[path = "projected_iceberg/ecspect_maps.rs"]
mod ecspect_maps;
#[path = "projected_iceberg/ecspect_native.rs"]
mod ecspect_native;
#[path = "projected_iceberg/ecspect_nested.rs"]
mod ecspect_nested;
#[path = "projected_iceberg/ecspect_numeric.rs"]
mod ecspect_numeric;
#[path = "projected_iceberg/ecspect_sequences.rs"]
mod ecspect_sequences;
#[path = "projected_iceberg/ecspect_states.rs"]
mod ecspect_states;
#[path = "projected_iceberg/ecspect_trees.rs"]
mod ecspect_trees;
#[path = "projected_iceberg/ecspect_tuples.rs"]
mod ecspect_tuples;
#[path = "projected_iceberg/ecspect_variants.rs"]
mod ecspect_variants;
#[path = "projected_iceberg/native_json.rs"]
mod native_json;
#[path = "projected_iceberg/scheduled.rs"]
mod scheduled;

#[path = "support/ecspect_arrays.rs"]
mod ecspect_arrays_fixture;
#[path = "support/ecspect_maps.rs"]
mod ecspect_maps_fixture;
#[path = "support/ecspect_native.rs"]
mod ecspect_native_fixture;
#[path = "support/ecspect_nested.rs"]
mod ecspect_nested_fixture;

#[path = "support/ecspect_tuples.rs"]
mod ecspect_tuples_fixture;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    TupleOracle(#[from] ecspect_tuples_fixture::Error),
    #[error(transparent)]
    Journal(#[from] scheduled::JournalError),
    #[error(transparent)]
    NativeOracle(#[from] ecspect_native_fixture::Error),
    #[error(transparent)]
    MapOracle(#[from] ecspect_maps_fixture::Error),
    #[error(transparent)]
    NestedOracle(#[from] ecspect_nested_fixture::Error),
    #[error(transparent)]
    ArrayOracle(#[from] ecspect_arrays_fixture::Error),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Qualified(#[from] rsigma_antalya_runner::data::QualifiedError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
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
    Catalog(#[from] rsigma_antalya_runner::catalog::CatalogError),
    #[error(transparent)]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Projection(#[from] rsigma_antalya_runner::source::ecspect::ProjectionError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error("native fixture contract not satisfied")]
    Fixture,
}
fn grant() -> AuthorizationContext {
    AuthorizationContext {
        receipt_id: "ecspect-cold-fixture".into(),
        expected_principal: "fixture".into(),
    }
}
async fn columns(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    snapshot: i64,
) -> Result<Vec<(String, String)>, Error> {
    table_columns(client, endpoint, snapshot, "logs.ecspect").await
}
async fn table_columns(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    snapshot: i64,
    table: &str,
) -> Result<Vec<(String, String)>, Error> {
    table_columns_at(client, endpoint, "rsigma_ice", table, Some(snapshot)).await
}
async fn table_columns_at(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    database: &str,
    table: &str,
    snapshot: Option<i64>,
) -> Result<Vec<(String, String)>, Error> {
    let mut query = Query::new(
        format!(
            "DESCRIBE TABLE {}.{}",
            rsigma_convert::backends::clickhouse::quote_literal_ident(database)?,
            rsigma_convert::backends::clickhouse::quote_literal_ident(table)?
        ),
        Uuid::new_v4().to_string(),
    )?;
    if let Some(snapshot) = snapshot {
        query = query.iceberg_snapshot(snapshot)?;
    }
    let request = AuthorizedRequest::new(query, endpoint.clone(), Format::ArrowStream, grant())?;
    let mut read = client.fetch_authorized_arrow(request).await?;
    let mut columns = Vec::new();
    while let Some(batch) = read.next_batch().await? {
        let names = batch
            .column_by_name("name")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        let types = batch
            .column_by_name("type")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        for (name, ty) in names.iter().zip(types.iter()) {
            if columns.len() >= 64 {
                return Err(Error::Fixture);
            }
            columns.push((
                name.ok_or(Error::Fixture)?.into(),
                ty.ok_or(Error::Fixture)?.into(),
            ));
        }
    }
    assert_eq!(read.outcome(), Outcome::Succeeded);
    Ok(columns)
}
async fn execute(
    runner: &mut Runner,
    client: &AntalyaClient,
    endpoint: &Endpoint,
    draft: PreparedSelect,
) -> Result<Vec<String>, Error> {
    let (result, _) =
        execute_verified(runner, client, draft.authorize(endpoint.clone(), grant())?).await?;
    let mut ids = Vec::new();
    for batch in result.batches() {
        let values = batch
            .column_by_name("event_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        for value in values.iter() {
            ids.push(value.ok_or(Error::Fixture)?.to_owned());
        }
    }
    ids.sort();
    Ok(ids)
}
async fn execute_verified(
    runner: &mut Runner,
    client: &AntalyaClient,
    approved: rsigma_antalya_runner::ApprovedSelect,
) -> Result<
    (
        rsigma_antalya_runner::execution::VerifiedResult,
        antalya_rs::RecoveryReceipt,
    ),
    Error,
> {
    let id = runner.admit(approved)?;
    let receipt = runner.prepare(id).await?; // REST UUID/snapshot and raw schema checks.
    runner.ready_transport(id).await?;
    let mut owned = runner.detach_ready(id)?;
    owned.start()?; // Fixture only: no claim of an LO dispatch permit.
    while owned.poll_response().await? == RunState::Running {}
    assert_eq!(owned.state()?, RunState::ResponseComplete);
    let observation = client.observe_terminal(owned.recovery_receipt()?).await?;
    assert_eq!(owned.accept_completion(&observation)?, RunState::Succeeded);
    Ok((owned.take_verified()?, receipt))
}

#[tokio::test]
#[ignore = "requires Antalya fixture + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT=1"]
async fn original_sdk_snapshot_survives_append_and_deduplicates_hot_overlap() -> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let original = &metadata["ecspect"]["initial"]["metadata"];
    let table_uuid = Uuid::parse_str(original["table-uuid"].as_str().ok_or(Error::Fixture)?)?;
    let snapshot = original["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    let current = metadata["ecspect"]["current"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(snapshot, current);
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(30));
    let client = AntalyaClient::new(config.clone())?;
    let catalog_url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?
        .replace("/tables/events_cold", "/tables/ecspect");
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.ecspect",
        &catalog_url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let columns = columns(&client, &endpoint, snapshot).await?;
    let metadata_path = std::path::PathBuf::from(std::env::var("RSIGMA_ICEBERG_METADATA")?)
        .with_file_name("ecspect-columns.json");
    std::fs::write(&metadata_path, serde_json::to_vec_pretty(&columns)?)?;
    eprintln!(
        "Retained native Iceberg schema: {}",
        metadata_path.display()
    );
    let descriptor = include_bytes!("fixtures/ecspect-scalar/descriptor.json");
    let selected = Arc::new(Projection::compile(
        descriptor,
        Sha256::digest(descriptor).into(),
        &[
            Field {
                path: &["user", "name"],
                name: "E",
            },
            Field {
                path: &["user", "id"],
                name: "Value",
            },
        ],
    )?);
    let hot_uuid = Uuid::new_v4();
    let setup = format!(
        "CREATE TABLE rsigma_ice_fixture.ecspect_hot UUID '{hot_uuid}' ENGINE=MergeTree ORDER BY tuple() AS {}",
        selected.select("rsigma_ice_fixture", "ecspect_raw")?
    );
    let status = Command::new("docker")
        .args([
            "exec",
            &std::env::var("ANTALYA_TEST_CONTAINER")?,
            "clickhouse-client",
            "--query",
            &setup,
        ])
        .status()?;
    if !status.success() {
        return Err(Error::Fixture);
    }
    let source = |snapshot, hot, tenant: &str| -> Result<SourceManifest, Error> {
        let mut specs = vec![SourceSpec::projected(
            "rsigma_ice".into(),
            "logs.ecspect".into(),
            SourceVersion::Iceberg {
                table_uuid,
                snapshot_id: snapshot,
            },
            columns.clone(),
            Arc::clone(&selected),
            "evidence:selection/1".into(),
        )?];
        if hot {
            specs.push(SourceSpec::new(
                "rsigma_ice_fixture".into(),
                "ecspect_hot".into(),
                SourceVersion::SealedHot {
                    table_uuid: hot_uuid,
                },
                selected.columns().to_vec(),
            )?);
        }
        Ok(SourceManifest::new(
            "identity.events".into(),
            tenant.into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            specs,
        )?)
    };
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: alice}, condition: sel}",
    )?;
    let window = ScanWindow::new(1_794_916_800_000_000, 1_794_916_800_000_010, 0)?;
    let draft = |source: &SourceManifest| -> Result<PreparedSelect, Error> {
        prepare_scan(&rules, source, window)?
            .pop()
            .ok_or(Error::Fixture)
    };
    let original = draft(&source(snapshot, true, "team")?)?;
    let saved = original.source_manifest().ok_or(Error::Fixture)?.clone();
    let expected = vec![
        "7465616D:70:31".to_owned(),
        "7465616D:70:32".into(),
        "7465616D:71:31".into(),
    ];
    assert_eq!(
        execute(&mut runner, &client, &endpoint, original).await?,
        expected
    );
    let (mut restored, _) = SourceManifest::restore(&saved)?;
    restored.bind_projection("evidence:selection/1", Arc::clone(&selected))?;
    assert_eq!(
        execute(&mut runner, &client, &endpoint, draft(&restored)?).await?,
        expected
    );
    assert_eq!(
        execute(
            &mut runner,
            &client,
            &endpoint,
            draft(&source(snapshot, false, "team")?)?
        )
        .await?,
        expected
    );
    assert_eq!(
        execute(
            &mut runner,
            &client,
            &endpoint,
            draft(&source(current, true, "team")?)?
        )
        .await?
        .len(),
        4
    );
    assert!(
        execute(
            &mut runner,
            &client,
            &endpoint,
            draft(&source(snapshot, true, "other")?)?
        )
        .await?
        .is_empty()
    );
    let before_timestamp = ScanWindow::new(1_794_916_800_000_000, 1_794_916_800_000_001, 0)?;
    let empty = prepare_scan(&rules, &restored, before_timestamp)?
        .pop()
        .ok_or(Error::Fixture)?;
    assert!(
        execute(&mut runner, &client, &endpoint, empty)
            .await?
            .is_empty()
    );

    contributions::qualify(
        &mut runner,
        &client,
        &endpoint,
        &[
            source(snapshot, true, "team")?,
            restored,
            source(snapshot, false, "team")?,
            source(current, true, "team")?,
        ],
    )
    .await?;

    // Alter only retained raw metadata. The mapping remains valid, but physical
    // preparation must refuse before dispatching a data SELECT.
    let mut changed = saved;
    let raw_type = changed
        .pointer_mut("/source/sources/0/columns/document")
        .ok_or(Error::Fixture)?;
    *raw_type = serde_json::json!(raw_type.as_str().ok_or(Error::Fixture)?.replacen(
        "Nullable(String)",
        "String",
        1
    ));
    let (mut changed, _) = SourceManifest::restore(&changed)?;
    changed.bind_projection("evidence:selection/1", selected)?;
    let id = runner.admit(draft(&changed)?.authorize(endpoint.clone(), grant())?)?;
    assert!(matches!(
        runner.prepare(id).await,
        Err(rsigma_antalya_runner::execution::RunError::Source(
            rsigma_antalya_runner::source::SourceError::ChangedSource
        ))
    ));
    Ok(())
}
