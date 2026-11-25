use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixtures with RSIGMA_ICEBERG_NATIVE=1"]
async fn tagged_native_json_executes_through_iceberg_snapshots_and_hot_overlap() -> Result<(), Error>
{
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let native = &metadata["native"];
    let original = &native["initial"]["metadata"];
    let table_uuid = Uuid::parse_str(original["table-uuid"].as_str().ok_or(Error::Fixture)?)?;
    let original_snapshot = original["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    let current_snapshot = native["current"]["metadata"]["current-snapshot-id"]
        .as_i64()
        .ok_or(Error::Fixture)?;
    assert_ne!(original_snapshot, current_snapshot);
    let hot_uuid = Uuid::parse_str(native["hot_uuid"].as_str().ok_or(Error::Fixture)?)?;
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(30));
    let client = AntalyaClient::new(config.clone())?;
    let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?
        .replace("/tables/events_cold", "/tables/native");
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.native",
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns = table_columns(&client, &endpoint, original_snapshot, "logs.native").await?;
    assert_eq!(
        cold_columns
            .iter()
            .find(|(name, _)| name == "payload")
            .map(|(_, ty)| ty.as_str()),
        Some("String")
    );
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../../../rsigma-data/examples/native-contract.json"
    ))?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native\nname: native\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: ['-0.0'], condition: sel}\n---\ntitle: count\ngenerate: true\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [native], window: tumbling, timespan: 10s, condition: {gte: 1}}\n",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for (snapshot, expected) in [
        (original_snapshot, vec!["0"]),
        (current_snapshot, vec!["0", "3"]),
    ] {
        for overlap in [false, true] {
            let mut specs = vec![SourceSpec::new(
                "rsigma_ice".into(),
                "logs.native".into(),
                SourceVersion::Iceberg {
                    table_uuid,
                    snapshot_id: snapshot,
                },
                cold_columns.clone(),
            )?];
            if overlap {
                let mut hot_columns = cold_columns.clone();
                for (name, ty) in &mut hot_columns {
                    if name == "payload" {
                        *ty = "JSON".into();
                    }
                }
                specs.push(SourceSpec::new(
                    "rsigma_ice_fixture".into(),
                    "native_hot".into(),
                    SourceVersion::SealedHot {
                        table_uuid: hot_uuid,
                    },
                    hot_columns,
                )?);
            }
            let source = SourceManifest::new(
                "native".into(),
                "a".into(),
                "tenant".into(),
                "event_id".into(),
                "ts".into(),
                specs,
            )?;
            let qualified = rsigma_antalya_runner::data::prepare_qualified_scan(
                &contract, &rules, &source, window,
            )?;
            assert_eq!(qualified.queries.len(), 2);
            // Restore the saved physical metadata and snapshot before execution.
            let saved = qualified.queries[0]
                .source_manifest()
                .ok_or(Error::Fixture)?;
            let (restored, restored_window) = SourceManifest::restore(saved)?;
            let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
                &contract,
                &rules,
                &restored,
                restored_window,
            )?;
            assert_eq!(qualified.queries[0].sql(), replay.queries[0].sql());
            for query in replay.queries {
                if query.rule_id().starts_with("1111") {
                    assert_eq!(
                        execute(&mut runner, &client, &endpoint, query).await?,
                        expected
                    );
                } else {
                    let (result, _) = execute_verified(
                        &mut runner,
                        &client,
                        query.authorize(endpoint.clone(), grant())?,
                    )
                    .await?;
                    let mut values = Vec::new();
                    for batch in result.batches() {
                        let counts = batch
                            .column_by_name("event_count")
                            .and_then(|c| c.as_any().downcast_ref::<arrow_array::UInt64Array>())
                            .ok_or(Error::Fixture)?;
                        values.extend(
                            counts
                                .iter()
                                .collect::<Option<Vec<_>>>()
                                .ok_or(Error::Fixture)?,
                        );
                    }
                    assert_eq!(values, vec![expected.len() as u64]);
                }
            }
        }
    }
    Ok(())
}
