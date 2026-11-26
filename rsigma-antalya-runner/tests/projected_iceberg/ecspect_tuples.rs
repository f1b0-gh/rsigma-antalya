use super::*;

#[tokio::test]
#[ignore = "requires Antalya + Iceberg fixture with RSIGMA_ICEBERG_ECSPECT_TUPLES=1"]
async fn qualified_tuples_survive_snapshots_restore_and_hot_overlap() -> Result<(), Error> {
    qualify(Fixture {
        kind: "tuples",
        contract: ecspect_tuples_fixture::CONTRACT,
        descriptor: ecspect_tuples_fixture::DESCRIPTOR,
        rules: ecspect_tuples_fixture::RULES,
        expected: ecspect_tuples_fixture::expected,
        counts: ["1", "2"],
        count_id: "60000003-3333-4333-8333-333333333333",
    })
    .await
}

type Expected =
    fn(
        bool,
    )
        -> Result<std::collections::BTreeMap<String, Vec<String>>, ecspect_tuples_fixture::Error>;

pub(super) struct Fixture {
    pub kind: &'static str,
    pub contract: &'static [u8],
    pub descriptor: &'static [u8],
    pub rules: &'static str,
    pub expected: Expected,
    pub counts: [&'static str; 2],
    pub count_id: &'static str,
}

pub(super) async fn qualify(fixture: Fixture) -> Result<(), Error> {
    run(&fixture).await.inspect_err(|error| {
        let mut cause: Option<&dyn std::error::Error> = Some(error);
        while let Some(error) = cause {
            eprintln!("sequence qualification cause: {error:?}");
            cause = error.source();
        }
    })
}

async fn run(fixture: &Fixture) -> Result<(), Error> {
    let kind = fixture.kind;
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_ICEBERG_METADATA")?)?
        .take(524289)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 524288 {
        return Err(Error::Fixture);
    }
    let metadata: serde_json::Value = serde_json::from_slice(&bytes)?;
    let state = &metadata[format!("ecspect_{kind}")];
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
        .replace("/tables/events_cold", &format!("/tables/ecspect_{kind}"));
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "rsigma_ice",
        &format!("logs.ecspect_{kind}"),
        &url,
        &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
    )?])?;
    let mut runner = Runner::with_catalogs(config, RunnerLimits::default(), catalogs)?;
    let cold_columns =
        table_columns(&client, &endpoint, initial, &format!("logs.ecspect_{kind}")).await?;
    let hot_columns = table_columns_at(
        &client,
        &endpoint,
        "rsigma_ice_fixture",
        &format!("ecspect_{kind}_raw"),
        None,
    )
    .await?;
    let contract = rsigma_data::Contract::from_json(fixture.contract)?;
    let descriptor = fixture.descriptor;
    let selected = Arc::new(Projection::compile_contract(
        descriptor,
        Sha256::digest(descriptor).into(),
        &contract,
    )?);
    let rules = rsigma_parser::parse_sigma_yaml(fixture.rules)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for (snapshot, appended) in [(initial, false), (current, true)] {
        let expected = (fixture.expected)(appended)?;
        assert_eq!(
            expected.get(fixture.count_id),
            Some(&vec![fixture.counts[usize::from(appended)].to_owned()])
        );
        for overlap in [false, true] {
            let mut specs = vec![SourceSpec::projected(
                "rsigma_ice".into(),
                format!("logs.ecspect_{kind}"),
                SourceVersion::Iceberg {
                    table_uuid,
                    snapshot_id: snapshot,
                },
                cold_columns.clone(),
                Arc::clone(&selected),
                format!("fixture:qualified-{kind}"),
            )?];
            if overlap {
                specs.push(SourceSpec::projected(
                    "rsigma_ice_fixture".into(),
                    format!("ecspect_{kind}_raw"),
                    SourceVersion::SealedHot {
                        table_uuid: hot_uuid,
                    },
                    hot_columns.clone(),
                    Arc::clone(&selected),
                    format!("fixture:qualified-{kind}"),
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
            restored
                .bind_projection(&format!("fixture:qualified-{kind}"), Arc::clone(&selected))?;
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
            assert_eq!(replay.queries.len(), 2);
            for query in replay.queries {
                eprintln!(
                    "{kind} snapshot={snapshot} appended={appended} overlap={overlap} rule={}",
                    query.rule_id()
                );
                let oracle = expected.get(query.rule_id()).ok_or(Error::Fixture)?;
                if query.rule_id() == fixture.count_id {
                    let column = "event_count";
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
