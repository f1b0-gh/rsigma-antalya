use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_NATIVE=1"]
async fn qualified_native_sdk_survives_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    qualify_native_snapshots(NativeCase::Original).await
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_NATIVE=1"]
async fn qualified_native_recursive_arrays_survive_snapshots_restore_and_hot_overlap()
-> Result<(), Error> {
    qualify_native_snapshots(NativeCase::Recursive).await
}

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_NATIVE=1"]
async fn qualified_native_variants_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error>
{
    qualify_native_snapshots(NativeCase::Variants).await
}

#[derive(Clone, Copy)]
enum NativeCase {
    Original,
    Recursive,
    Variants,
}

async fn qualify_native_snapshots(case: NativeCase) -> Result<(), Error> {
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let state = &metadata["ecspect_native"];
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
        .replace("/tables/events_cold", "/tables/ecspect_native");
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        "logs.ecspect_native",
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns = table_columns(&client, &endpoint, initial, "logs.ecspect_native").await?;
    let hot_columns = table_columns_at(
        &client,
        &endpoint,
        "rsigma_ice_fixture",
        "ecspect_native_raw",
        None,
    )
    .await?;
    let schema_evidence = std::path::PathBuf::from(std::env::var("RSIGMA_ICEBERG_METADATA")?)
        .with_file_name("ecspect-native-columns.json");
    std::fs::write(
        schema_evidence,
        serde_json::to_vec_pretty(&serde_json::json!({
            "cold": &cold_columns, "hot": &hot_columns,
        }))?,
    )?;
    eprintln!(
        "native physical schemas identical: {}",
        cold_columns == hot_columns
    );
    let (contract_bytes, yaml, query_count) = match case {
        NativeCase::Original => (
            ecspect_native_fixture::CONTRACT,
            ecspect_native_fixture::RULES,
            8,
        ),
        NativeCase::Variants => (
            ecspect_native_fixture::VARIANT_CONTRACT,
            ecspect_native_fixture::RECURSIVE_RULES,
            4,
        ),
        NativeCase::Recursive => (
            ecspect_native_fixture::RECURSIVE_CONTRACT,
            ecspect_native_fixture::RECURSIVE_RULES,
            4,
        ),
    };
    let contract = rsigma_data::Contract::from_json(contract_bytes)?;
    let descriptor = ecspect_native_fixture::DESCRIPTOR;
    use rsigma_antalya_runner::source::ecspect::native::DocumentMetadata;
    let metadata = DocumentMetadata {
        tenant: "a",
        event_namespace: "p",
        event_id_path: &["event", "id"],
        utc_timestamp_path: &["@timestamp"],
    };
    let selected = Arc::new(Projection::compile_native_contract(
        descriptor,
        Sha256::digest(descriptor).into(),
        "ecspect-native-typed-v1",
        &cold_columns,
        metadata,
        &contract,
    )?);
    let hot_selected = Arc::new(Projection::compile_native_contract(
        descriptor,
        Sha256::digest(descriptor).into(),
        "ecspect-native-typed-v1",
        &hot_columns,
        metadata,
        &contract,
    )?);
    let rules = rsigma_parser::parse_sigma_yaml(yaml)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for (snapshot, appended) in [(initial, false), (current, true)] {
        let expected = match case {
            NativeCase::Original => ecspect_native_fixture::expected(appended)?,
            NativeCase::Recursive => ecspect_native_fixture::recursive_expected(appended)?,
            NativeCase::Variants => ecspect_native_fixture::variant_expected(appended)?,
        };
        for overlap in [false, true] {
            let mut specs = vec![SourceSpec::projected(
                "rsigma_ice".into(),
                "logs.ecspect_native".into(),
                SourceVersion::Iceberg {
                    table_uuid,
                    snapshot_id: snapshot,
                },
                cold_columns.clone(),
                Arc::clone(&selected),
                "fixture:native-cold".into(),
            )?];
            if overlap {
                specs.push(SourceSpec::projected(
                    "rsigma_ice_fixture".into(),
                    "ecspect_native_raw".into(),
                    SourceVersion::SealedHot {
                        table_uuid: hot_uuid,
                    },
                    hot_columns.clone(),
                    Arc::clone(&hot_selected),
                    "fixture:native-hot".into(),
                )?);
            }
            let source = SourceManifest::new(
                "test.raw".into(),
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
            restored.bind_projection("fixture:native-cold", Arc::clone(&selected))?;
            if overlap {
                restored.bind_projection("fixture:native-hot", Arc::clone(&hot_selected))?;
            }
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
            assert_eq!(replay.queries.len(), query_count);
            for query in replay.queries {
                eprintln!(
                    "checking native snapshot={snapshot} overlap={overlap} rule={} ({} SQL bytes)",
                    query.rule_id(),
                    query.sql().len()
                );
                let oracle = expected.get(query.rule_id()).ok_or(Error::Fixture)?;
                if query.rule_id().starts_with("10000007")
                    || query.rule_id().starts_with("10000008")
                    || query.rule_id().starts_with("40000004")
                {
                    let column = if !query.rule_id().starts_with("10000008") {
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
            if matches!(case, NativeCase::Original) {
                qualify_event_trace(
                    &mut runner,
                    &client,
                    &endpoint,
                    &contract,
                    &restored,
                    appended,
                )
                .await?;
                qualify_chained_originals(
                    &mut runner,
                    &client,
                    &endpoint,
                    &contract,
                    &restored,
                    restored_window,
                    appended,
                )
                .await?;
            }
        }
    }
    Ok(())
}

/// Re-read the same immutable snapshots through restored projection bindings.
/// Distinct original PIDs stay exact; projected Action groups retain each child
/// occurrence once, even when the hot table overlaps the cold snapshot.
async fn qualify_chained_originals(
    runner: &mut Runner,
    client: &AntalyaClient,
    endpoint: &Endpoint,
    contract: &rsigma_data::Contract,
    source: &SourceManifest,
    window: ScanWindow,
    appended: bool,
) -> Result<(), Error> {
    const ROOT: &str = "20000002-2222-4222-8222-222222222222";
    for (kind, group, field) in [
        ("event_count", "group-by: [Action],", ""),
        ("value_count", "", "field: Pid,"),
        ("value_sum", "", "field: event_count,"),
    ] {
        let yaml = format!(
            "title: all
name: all
logsource: {{category: test}}
detection: {{s: {{'Action|exists': true}}, condition: s}}
---
title: child
name: child
correlation: {{type: event_count, rules: [all], window: tumbling, timespan: 10s, condition: {{gte: 1}}}}
---
title: root
id: {ROOT}
correlation: {{type: {kind}, rules: [child], {group} window: tumbling, timespan: 10s, condition: {{{field} gte: 1}}}}
"
        );
        let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
        let prepared =
            rsigma_antalya_runner::data::prepare_qualified_scan(contract, &rules, source, window)?;
        let mut queries = prepared
            .queries
            .into_iter()
            .filter(|query| query.rule_id() == ROOT);
        let query = queries.next().ok_or(Error::Fixture)?;
        assert!(queries.next().is_none());
        eprintln!(
            "checking native chain {kind}, appended={appended} ({} SQL bytes)",
            query.sql().len()
        );
        let (result, _) =
            execute_verified(runner, client, query.authorize(endpoint.clone(), grant())?).await?;
        let mut actual = Vec::new();
        for batch in result.batches() {
            let groups = batch
                .column_by_name("Action")
                .and_then(|column| column.as_any().downcast_ref::<StringArray>());
            let column = batch.column_by_name(kind).ok_or(Error::Fixture)?;
            let values: Vec<f64> = if kind == "value_sum" {
                column
                    .as_any()
                    .downcast_ref::<arrow_array::Float64Array>()
                    .ok_or(Error::Fixture)?
                    .iter()
                    .collect::<Option<Vec<_>>>()
                    .ok_or(Error::Fixture)?
            } else {
                column
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .ok_or(Error::Fixture)?
                    .iter()
                    .map(|value| value.map(|value| value as f64))
                    .collect::<Option<Vec<_>>>()
                    .ok_or(Error::Fixture)?
            };
            for (index, value) in values.into_iter().enumerate() {
                let group = if kind == "event_count" {
                    groups.ok_or(Error::Fixture)?.value(index).to_owned()
                } else {
                    String::new()
                };
                verify_chain_evidence(batch, index, &group, appended)?;
                actual.push((group, value));
            }
        }
        actual.sort_by(|a, b| a.0.cmp(&b.0));
        let expected = match kind {
            "event_count" => vec![
                ("a".into(), if appended { 5.0 } else { 4.0 }),
                ("b".into(), if appended { 3.0 } else { 2.0 }),
            ],
            "value_count" => vec![(String::new(), 3.0)],
            _ => vec![(String::new(), if appended { 15.0 } else { 10.0 })],
        };
        assert_eq!(actual, expected, "{kind}, appended={appended}");
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
    }
    Ok(())
}

fn verify_chain_evidence(
    batch: &arrow_array::RecordBatch,
    row: usize,
    group: &str,
    appended: bool,
) -> Result<(), Error> {
    let values = batch
        .column_by_name("__rsigma_contributions")
        .and_then(|column| column.as_any().downcast_ref::<arrow_array::ListArray>())
        .ok_or(Error::Fixture)?
        .value(row);
    let entries = values
        .as_any()
        .downcast_ref::<arrow_array::StructArray>()
        .ok_or(Error::Fixture)?;
    let names = entries
        .column_by_name("detection")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or(Error::Fixture)?;
    let ids = entries
        .column_by_name("event_id")
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or(Error::Fixture)?;
    let times = entries
        .column_by_name("timestamp")
        .and_then(|column| column.as_any().downcast_ref::<arrow_array::Int64Array>())
        .ok_or(Error::Fixture)?;
    let actual = names
        .iter()
        .zip(ids.iter())
        .zip(times.iter())
        .map(|((name, id), timestamp)| Some((name?.to_owned(), id?.to_owned(), timestamp?)))
        .collect::<Option<Vec<_>>>()
        .ok_or(Error::Fixture)?;
    let expected = (0_u8..if appended { 5 } else { 4 })
        .filter(|id| match group {
            "a" => [0, 1, 4].contains(id),
            "b" => [2, 3].contains(id),
            _ => true,
        })
        .map(|id| {
            (
                "all".to_owned(),
                format!("70:{:02X}", b'0' + id),
                i64::from(id + 1) * 1_000_000,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual, expected,
        "original evidence for {group:?}, appended={appended}"
    );
    Ok(())
}

/// Per-trigger replay retains the frozen snapshot and every dispatch across
/// restored projections and overlapping hot/cold physical representations.
async fn qualify_event_trace(
    runner: &mut Runner,
    client: &AntalyaClient,
    endpoint: &Endpoint,
    contract: &rsigma_data::Contract,
    source: &SourceManifest,
    appended: bool,
) -> Result<(), Error> {
    const ROOT: &str = "30000002-2222-4222-8222-222222222222";
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "title: all
name: all
logsource: {{category: test}}
detection: {{s: {{'Action|exists': true}}, condition: s}}
---
title: child
name: child
correlation: {{type: event_count, rules: [all], timespan: 10s, condition: {{gte: 1}}}}
---
title: root
id: {ROOT}
correlation: {{type: event_count, rules: [child], timespan: 10s, condition: {{gte: 1}}}}
"
    ))?;
    let window = ScanWindow::with_session_history(0, 10_000_000, 10_000_000, -10_000_000)?;
    let prepared = rsigma_antalya_runner::data::prepare_qualified_scan_events(
        contract, &rules, source, window,
    )?;
    let mut queries = prepared.queries.into_iter().filter(|q| q.rule_id() == ROOT);
    let query = queries.next().ok_or(Error::Fixture)?;
    assert!(queries.next().is_none());
    eprintln!("checking native per-trigger trace, appended={appended}");
    let (result, _) =
        execute_verified(runner, client, query.authorize(endpoint.clone(), grant())?).await?;
    let mut actual = Vec::new();
    for batch in result.batches() {
        let ids = batch
            .column_by_name("correlation_event_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        let times = batch
            .column_by_name("correlation_timestamp")
            .and_then(|c| {
                c.as_any()
                    .downcast_ref::<arrow_array::TimestampMicrosecondArray>()
            })
            .ok_or(Error::Fixture)?;
        let values = batch
            .column_by_name("correlation_value")
            .and_then(|c| c.as_any().downcast_ref::<arrow_array::Float64Array>())
            .ok_or(Error::Fixture)?;
        let dispatch = batch
            .column_by_name("correlation_dispatch")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        for (((id, time), value), dispatch) in ids
            .iter()
            .zip(times.iter())
            .zip(values.iter())
            .zip(dispatch.iter())
        {
            actual.push((
                id.ok_or(Error::Fixture)?.to_owned(),
                time.ok_or(Error::Fixture)?,
                value.ok_or(Error::Fixture)?,
                dispatch.ok_or(Error::Fixture)?.to_owned(),
            ));
        }
    }
    actual.sort_by(|a, b| a.0.cmp(&b.0));
    let expected = (0_u8..if appended { 5 } else { 4 })
        .map(|id| {
            (
                format!("70:{:02X}", b'0' + id),
                i64::from(id + 1) * 1_000_000,
                f64::from(id + 1),
                "[2,[0,0,0,0]]".to_owned(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    Ok(())
}
