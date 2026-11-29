use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixtures with RSIGMA_ICEBERG_NATIVE=1"]
async fn tagged_native_json_executes_through_iceberg_snapshots_and_hot_overlap() -> Result<(), Error>
{
    native_snapshots(false, false).await
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixtures with RSIGMA_ICEBERG_MAPPING=1"]
async fn mapped_native_json_executes_through_iceberg_snapshots_and_hot_overlap() -> Result<(), Error>
{
    native_snapshots(true, false).await
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixtures with RSIGMA_ICEBERG_NATIVE=1"]
async fn decoded_strings_keep_old_new_old_snapshots_and_hot_overlap() -> Result<(), Error> {
    native_snapshots(false, true).await
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixtures with RSIGMA_ICEBERG_MAPPING=1"]
async fn decoded_strings_keep_mapped_old_new_old_snapshots_and_hot_overlap() -> Result<(), Error> {
    native_snapshots(true, true).await
}

async fn native_snapshots(mapped: bool, scalar: bool) -> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let native = if mapped {
        &metadata["native"]["mapped"]
    } else {
        &metadata["native"]
    };
    let table = if mapped {
        "logs.native_mapped"
    } else {
        "logs.native"
    };
    let hot_table = if mapped {
        "native_mapped_hot"
    } else {
        "native_hot"
    };
    let map = |source: SourceSpec,
               prefix: &str|
     -> Result<SourceSpec, rsigma_antalya_runner::source::SourceError> {
        if !mapped {
            return Ok(source);
        }
        source.with_column_mapping(
            [
                ("event_id", "id"),
                ("ts", "ts"),
                ("tenant", "tenant"),
                ("payload", "payload"),
            ]
            .into_iter()
            .map(|(logical, physical)| (logical.into(), format!("{prefix}{physical}")))
            .collect(),
        )
    };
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
    let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?.replace(
        "/tables/events_cold",
        if mapped {
            "/tables/native_mapped"
        } else {
            "/tables/native"
        },
    );
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        table,
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns = table_columns(&client, &endpoint, original_snapshot, table).await?;
    assert_eq!(
        cold_columns
            .iter()
            .find(|(name, _)| name == if mapped { "cold_payload" } else { "payload" })
            .map(|(_, ty)| ty.as_str()),
        Some("String")
    );
    let hot_columns =
        table_columns_at(&client, &endpoint, "rsigma_ice_fixture", hot_table, None).await?;
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../../../rsigma-data/examples/native-contract.json"
    ))?;
    let selection = if scalar {
        "{S|startswith: '2026-11-25'}"
    } else {
        "['-0.0']"
    };
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "title: native\nname: native\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {{category: test}}\ndetection: {{sel: {selection}, condition: sel}}\n---\ntitle: count\ngenerate: true\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [native], window: tumbling, timespan: 10s, condition: {{gte: 1}}}}\n",
    ))?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let snapshots = if scalar {
        vec![
            (original_snapshot, vec!["0", "1"]),
            (current_snapshot, vec!["0", "1", "3"]),
            (original_snapshot, vec!["0", "1"]),
        ]
    } else {
        vec![
            (original_snapshot, vec!["0"]),
            (current_snapshot, vec!["0", "3"]),
        ]
    };
    for (snapshot, expected) in snapshots {
        for overlap in [false, true] {
            let mut specs = vec![map(
                SourceSpec::new(
                    "rsigma_ice".into(),
                    table.into(),
                    SourceVersion::Iceberg {
                        table_uuid,
                        snapshot_id: snapshot,
                    },
                    cold_columns.clone(),
                )?,
                "cold_",
            )?];
            if overlap {
                specs.push(map(
                    SourceSpec::new(
                        "rsigma_ice_fixture".into(),
                        hot_table.into(),
                        SourceVersion::SealedHot {
                            table_uuid: hot_uuid,
                        },
                        hot_columns.clone(),
                    )?,
                    "hot_",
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
            if scalar {
                assert!(qualified.queries.iter().all(|query| {
                    query
                        .sql()
                        .contains("JSONExtractString(__rsigma_original, 'S')")
                }));
            }
            // Restore the saved physical metadata and snapshot before execution.
            let saved = qualified.queries[0]
                .source_manifest()
                .ok_or(Error::Fixture)?;
            if mapped {
                assert_eq!(saved["version"], 6);
            }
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
