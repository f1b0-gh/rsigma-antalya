use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_STATES=1"]
async fn qualified_states_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let state = &metadata["ecspect_states"];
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
        .replace("/tables/events_cold", "/tables/ecspect_states");
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.ecspect_states",
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns = table_columns(&client, &endpoint, initial, "logs.ecspect_states").await?;
    let hot_columns = table_columns_at(
        &client,
        &endpoint,
        "rsigma_ice_fixture",
        "ecspect_states_raw",
        None,
    )
    .await?;
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../fixtures/ecspect-states/contract.json"
    ))?;
    let descriptor = include_bytes!("../fixtures/ecspect-states/descriptor.json");
    let selected = Arc::new(Projection::compile_contract(
        descriptor,
        Sha256::digest(descriptor).into(),
        &contract,
    )?);
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: explicit null\nname: null_rows\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {User: null, User|exists: true}, condition: sel}\n---\ntitle: missing\nid: 22222222-2222-4222-8222-222222222222\nlogsource: {category: test}\ndetection: {sel: {User|exists: false}, condition: sel}\n---\ntitle: empty\nid: 33333333-3333-4333-8333-333333333333\nlogsource: {category: test}\ndetection: {sel: {User: ''}, condition: sel}\n---\ntitle: null count\ngenerate: true\nid: 44444444-4444-4444-8444-444444444444\ncorrelation: {type: event_count, rules: [null_rows], window: tumbling, timespan: 10s, condition: {gte: 1}}\n---\ntitle: present\nname: present\nid: 55555555-5555-4555-8555-555555555555\nlogsource: {category: test}\ndetection: {sel: {User|exists: true}, condition: sel}\n---\ntitle: distinct\ngenerate: true\nid: 66666666-6666-4666-8666-666666666666\ncorrelation: {type: value_count, rules: [present], window: tumbling, timespan: 10s, condition: {field: User, gte: 1}}\n",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for (snapshot, appended) in [(initial, false), (current, true)] {
        for overlap in [false, true] {
            let mut specs = vec![SourceSpec::projected(
                "rsigma_ice".into(),
                "logs.ecspect_states".into(),
                SourceVersion::Iceberg {
                    table_uuid,
                    snapshot_id: snapshot,
                },
                cold_columns.clone(),
                Arc::clone(&selected),
                "fixture:qualified-states".into(),
            )?];
            if overlap {
                specs.push(SourceSpec::projected(
                    "rsigma_ice_fixture".into(),
                    "ecspect_states_raw".into(),
                    SourceVersion::SealedHot {
                        table_uuid: hot_uuid,
                    },
                    hot_columns.clone(),
                    Arc::clone(&selected),
                    "fixture:qualified-states".into(),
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
            restored.bind_projection("fixture:qualified-states", Arc::clone(&selected))?;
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
            assert_eq!(replay.queries.len(), 6);
            for query in replay.queries {
                let key = *query.rule_id().as_bytes().first().ok_or(Error::Fixture)?;
                if key == b'4' || key == b'6' {
                    let column = if key == b'4' {
                        "event_count"
                    } else {
                        "value_count"
                    };
                    let expected = if key == b'4' {
                        if appended { 2 } else { 1 }
                    } else {
                        3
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
                    assert_eq!(values, vec![expected]);
                } else {
                    let mut expected: Vec<String> = match key {
                        b'1' => vec!["61:70:33"],
                        b'2' => vec!["61:70:30", "61:70:31", "61:70:32"],
                        b'3' => vec!["61:70:34"],
                        b'5' => vec!["61:70:33", "61:70:34", "61:70:35"],
                        _ => return Err(Error::Fixture),
                    }
                    .into_iter()
                    .map(String::from)
                    .collect();
                    if appended && (key == b'1' || key == b'5') {
                        expected.push("61:6E65772D70726F6475636572:33".into());
                    }
                    expected.sort();
                    assert_eq!(
                        execute(&mut runner, &client, &endpoint, query).await?,
                        expected
                    );
                }
            }
        }
    }
    Ok(())
}
