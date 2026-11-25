use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_NESTED=1"]
async fn qualified_nested_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let state = &metadata["ecspect_nested"];
    let original = &state["initial"]["metadata"];
    let table_uuid = Uuid::parse_str(original["table-uuid"].as_str().ok_or(Error::Fixture)?)?;
    let initial = original["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    let current = state["current"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(initial, current);
    let hot_uuid = Uuid::parse_str(state["hot_uuid"].as_str().ok_or(Error::Fixture)?)?;
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(30));
    let client = AntalyaClient::new(config.clone())?;
    let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?
        .replace("/tables/events_cold", "/tables/ecspect_nested");
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.ecspect_nested",
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns = table_columns(&client, &endpoint, initial, "logs.ecspect_nested").await?;
    let hot_columns = table_columns_at(
        &client,
        &endpoint,
        "rsigma_ice_fixture",
        "ecspect_nested_raw",
        None,
    )
    .await?;
    let contract = rsigma_data::Contract::from_json(ecspect_nested_fixture::CONTRACT)?;
    let descriptor = ecspect_nested_fixture::DESCRIPTOR;
    let selected = Arc::new(Projection::compile_contract(
        descriptor,
        Sha256::digest(descriptor).into(),
        &contract,
    )?);
    let rules = rsigma_parser::parse_sigma_yaml(ecspect_nested_fixture::RULES)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for (snapshot, appended) in [(initial, false), (current, true)] {
        let expected = ecspect_nested_fixture::expected(appended)?;
        for overlap in [false, true] {
            let mut specs = vec![SourceSpec::projected(
                "rsigma_ice".into(),
                "logs.ecspect_nested".into(),
                SourceVersion::Iceberg {
                    table_uuid,
                    snapshot_id: snapshot,
                },
                cold_columns.clone(),
                Arc::clone(&selected),
                "fixture:qualified-nested".into(),
            )?];
            if overlap {
                specs.push(SourceSpec::projected(
                    "rsigma_ice_fixture".into(),
                    "ecspect_nested_raw".into(),
                    SourceVersion::SealedHot {
                        table_uuid: hot_uuid,
                    },
                    hot_columns.clone(),
                    Arc::clone(&selected),
                    "fixture:qualified-nested".into(),
                )?);
            }
            let source = SourceManifest::new(
                "identity.events".into(),
                "a".into(),
                "tenant".into(),
                "event_id".into(),
                "ts".into(),
                specs,
            )?;
            let qualified = rsigma_antalya_runner::data::prepare_qualified_scan(
                &contract, &rules, &source, window,
            )?;
            let first = qualified.queries.first().ok_or(Error::Fixture)?;
            let saved = first.source_manifest().ok_or(Error::Fixture)?;
            let (mut restored, restored_window) = SourceManifest::restore(saved)?;
            assert!(
                rsigma_antalya_runner::data::prepare_qualified_scan(
                    &contract,
                    &rules,
                    &restored,
                    restored_window
                )
                .is_err()
            );
            restored.bind_projection("fixture:qualified-nested", Arc::clone(&selected))?;
            let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
                &contract,
                &rules,
                &restored,
                restored_window,
            )?;
            assert_eq!(
                first.sql(),
                replay.queries.first().ok_or(Error::Fixture)?.sql()
            );
            assert_eq!(replay.queries.len(), 8);
            for query in replay.queries {
                let oracle = expected.get(query.rule_id()).ok_or(Error::Fixture)?;
                if query.rule_id().starts_with("00000007")
                    || query.rule_id().starts_with("00000008")
                {
                    let column = if query.rule_id().starts_with("00000007") {
                        "event_count"
                    } else {
                        "value_count"
                    };
                    let (result, _) = execute_verified(
                        &mut runner,
                        &client,
                        query.authorize(endpoint.clone(), grant())?,
                    )
                    .await?;
                    let mut values = Vec::new();
                    for batch in result.batches() {
                        let counts = batch
                            .column_by_name(column)
                            .and_then(|c| c.as_any().downcast_ref::<arrow_array::UInt64Array>())
                            .ok_or(Error::Fixture)?;
                        values.extend(
                            counts
                                .iter()
                                .collect::<Option<Vec<_>>>()
                                .ok_or(Error::Fixture)?,
                        );
                    }
                    assert_eq!(
                        values.iter().map(ToString::to_string).collect::<Vec<_>>(),
                        *oracle
                    );
                } else {
                    assert_eq!(
                        execute(&mut runner, &client, &endpoint, query).await?,
                        *oracle
                    );
                }
            }
        }
    }
    Ok(())
}
