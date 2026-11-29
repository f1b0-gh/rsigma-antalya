#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::data::{QualifiedError, prepare_qualified};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::Contract;
use std::collections::BTreeMap;
const RULE: &str = "title: test\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: attack}, condition: sel}\n";
#[test]
fn qualified_preparation_maps_fields_and_refuses_drift_before_returning_queries()
-> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for (ty, ok) in [("String", true), ("Float64", false)] {
        let mut backend = ClickHouseBackend::new();
        backend.as_of_unix_micros = Some(100);
        backend.event_id_field = Some("id".into());
        let columns = BTreeMap::from([
            ("id".into(), "String".into()),
            ("physical_e".into(), ty.into()),
        ]);
        let result = prepare_qualified(&contract, &rules, &columns, backend, BTreeMap::new());
        if ok {
            let result = result?;
            assert!(result.report.is_compatible());
            assert_eq!(result.report.contract_id, contract.id());
            assert_eq!(result.queries.len(), 1);
            assert!(result.queries[0].sql().contains("physical_e"));
        } else {
            assert!(matches!(result, Err(QualifiedError::Incompatible(_))));
        }
    }
    Ok(())
}

#[test]
fn qualified_session_preparation_uses_exact_backend() -> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [11111111-1111-4111-8111-111111111111], timespan: 10s, window: session, gap: 5s, condition: {{gte: 2}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(100000000);
    backend.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("id".into(), "String".into()),
        ("physical_e".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let result = prepare_qualified(&contract, &rules, &columns, backend, BTreeMap::new())?;
    assert!(result.report.is_compatible());
    assert_eq!(result.queries.len(), 1);
    Ok(())
}

#[test]
fn qualified_chain_preparation_keeps_the_root_identity() -> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: child\nname: child\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [11111111-1111-4111-8111-111111111111], timespan: 10s, condition: {{gte: 2}}}}\n---\ntitle: root\nid: 33333333-3333-4333-8333-333333333333\ncorrelation: {{type: event_count, rules: [child], timespan: 20s, condition: {{gte: 2}}}}\n"
    );
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(100000000);
    backend.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("id".into(), "String".into()),
        ("physical_e".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let result = prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &columns,
        backend,
        BTreeMap::new(),
    )?;
    assert!(result.report.is_compatible());
    assert_eq!(result.queries.len(), 1);
    assert_eq!(
        result.queries[0].rule_id(),
        "33333333-3333-4333-8333-333333333333"
    );
    assert!(result.queries[0].sql().contains("physical_e"));
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Qualified(#[from] QualifiedError),
}

#[test]
fn qualified_json_text_scopes_keep_required_settings_and_refuse_payload_drift()
-> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":2,"dataset":"test","json_string_column":"data","logsource":{"category":"test"},"fields":{"Connections":{"path":["connections"],"column":"Connections","type":"object","array":true,"properties":{"port":{"type":"int64"}}}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        &RULE
            .replace("title: test", "title: test\nsigma-version: 3")
            .replace("sel: {E: attack}", "sel: {'Connections[any]': {port: 443}}"),
    )?;
    let mut b = ClickHouseBackend::new();
    b.as_of_unix_micros = Some(100000000);
    b.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("data".into(), "String".into()),
        ("id".into(), "String".into()),
    ]);
    let prepared = prepare_qualified(&contract, &rules, &columns, b.clone(), BTreeMap::new())?;
    assert_eq!(prepared.queries.len(), 1);
    assert!(prepared.queries[0].sql().contains("JSONExtract"));
    let conflict = BTreeMap::from([("short_circuit_function_evaluation".into(), "enable".into())]);
    assert!(matches!(
        prepare_qualified(&contract, &rules, &columns, b, conflict),
        Err(QualifiedError::Preparation(
            rsigma_antalya_runner::Error::SettingConflict
        ))
    ));
    Ok(())
}

#[test]
fn qualified_json_scan_binds_hot_and_iceberg_payload_schema() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion};
    let contract=Contract::from_json(br#"{"version":2,"dataset":"test","json_string_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let window = ScanWindow::new(0, 100, 0)?;
    for cold in [false, true] {
        for payload_type in ["String", "Nullable(String)", "UInt64"] {
            let version = if cold {
                SourceVersion::Iceberg {
                    table_uuid: uuid::Uuid::from_u128(1),
                    snapshot_id: 42,
                }
            } else {
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(1),
                }
            };
            let spec = SourceSpec::new(
                "fixture".into(),
                "events".into(),
                version,
                vec![
                    ("id".into(), "String".into()),
                    ("ts".into(), "DateTime64(6, 'UTC')".into()),
                    ("tenant".into(), "String".into()),
                    ("data".into(), payload_type.into()),
                ],
            )?;
            let source = SourceManifest::new(
                "test".into(),
                "a".into(),
                "tenant".into(),
                "id".into(),
                "ts".into(),
                vec![spec],
            )?;
            let result = rsigma_antalya_runner::data::prepare_qualified_scan(
                &contract, &rules, &source, window,
            );
            if payload_type == "String" {
                let other=Contract::from_json(br#"{"version":2,"dataset":"other","json_string_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
                assert!(matches!(
                    rsigma_antalya_runner::data::prepare_qualified_scan(
                        &other, &rules, &source, window
                    ),
                    Err(QualifiedError::Source(
                        rsigma_antalya_runner::source::SourceError::Schema
                    ))
                ));
                let prepared = result?;
                assert_eq!(prepared.queries.len(), 1);
                let query = &prepared.queries[0];
                assert!(
                    query.sql().contains("accurateCast(`data`, 'String')"),
                    "{}",
                    query.sql()
                );
                assert!(query.source_manifest().is_some());
                assert!(query.sql().contains("JSONExtract"));
                let (restored, restored_window) = SourceManifest::restore(
                    query
                        .source_manifest()
                        .ok_or(rsigma_antalya_runner::source::SourceError::Manifest)?,
                )?;
                let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
                    &contract,
                    &rules,
                    &restored,
                    restored_window,
                )?;
                assert_eq!(query.sql(), replay.queries[0].sql());
            } else {
                assert!(result.is_err());
            }
        }
    }
    Ok(())
}

#[test]
fn qualified_native_json_scan_preserves_payload_and_replay_binding() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion};
    let contract=Contract::from_json(br#"{"version":3,"dataset":"test","tagged_json_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for cold in [false, true] {
        let version = if cold {
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(1),
                snapshot_id: 42,
            }
        } else {
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            }
        };
        let spec = SourceSpec::new(
            "fixture".into(),
            "events".into(),
            version,
            vec![
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6, 'UTC')".into()),
                ("tenant".into(), "String".into()),
                ("data".into(), "JSON".into()),
            ],
        )?;
        let source = SourceManifest::new(
            "test".into(),
            "a".into(),
            "tenant".into(),
            "id".into(),
            "ts".into(),
            vec![spec],
        )?;
        let window = ScanWindow::new(0, 100, 0)?;
        let prepared = rsigma_antalya_runner::data::prepare_qualified_scan(
            &contract, &rules, &source, window,
        )?;
        assert_eq!(prepared.queries.len(), 1);
        let query = &prepared.queries[0];
        assert!(!query.sql().contains("accurateCast(`data`"));
        assert!(query.sql().contains("toTypeName(`data`) != 'JSON'"));
        let (restored, window) = SourceManifest::restore(
            query
                .source_manifest()
                .ok_or(rsigma_antalya_runner::source::SourceError::Manifest)?,
        )?;
        let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
            &contract, &rules, &restored, window,
        )?;
        assert_eq!(query.sql(), replay.queries[0].sql());
    }
    Ok(())
}

#[test]
fn tagged_scan_normalizes_mixed_carriers_and_requires_the_contract() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::{
        ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan,
    };
    let contract = Contract::from_json(br#"{"version":3,"dataset":"test","tagged_json_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let specs = [false, true]
        .into_iter()
        .map(|cold| {
            SourceSpec::new(
                "fixture".into(),
                if cold { "cold" } else { "hot" }.into(),
                if cold {
                    SourceVersion::Iceberg {
                        table_uuid: uuid::Uuid::from_u128(2),
                        snapshot_id: 42,
                    }
                } else {
                    SourceVersion::SealedHot {
                        table_uuid: uuid::Uuid::from_u128(1),
                    }
                },
                vec![
                    ("id".into(), "String".into()),
                    ("ts".into(), "DateTime64(6, 'UTC')".into()),
                    ("tenant".into(), "String".into()),
                    ("data".into(), if cold { "String" } else { "JSON" }.into()),
                ],
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let source = SourceManifest::new(
        "test".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        specs,
    )?;
    let window = ScanWindow::new(0, 100, 0)?;
    assert!(matches!(
        prepare_scan(&rules, &source, window),
        Err(rsigma_antalya_runner::source::SourceError::Schema)
    ));
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    let query = &prepared.queries[0];
    assert_eq!(
        query
            .settings()
            .get("output_format_json_quote_64bit_integers")
            .map(String::as_str),
        Some("0")
    );
    assert!(query.sql().contains("toTypeName(`data`) != 'String'"));
    assert!(query.sql().contains("toTypeName(`data`) != 'JSON'"));
    assert_eq!(
        query
            .sql()
            .matches("invalid native JSON envelope or contract identity")
            .count(),
        1 // Shared validation after physical-carrier normalization.
    );
    // The source decoder already proves E is a required scalar String. Keep its
    // guards while avoiding the generic scalar/array traversal in the predicate.
    assert!(
        query
            .sql()
            .contains("JSONExtractString(__rsigma_original, 'E')")
    );
    assert!(
        !query
            .sql()
            .contains("RSigma: nested JSON arrays are outside the scalar-array profile")
    );
    let (restored, window) = SourceManifest::restore(
        query
            .source_manifest()
            .ok_or(rsigma_antalya_runner::source::SourceError::Manifest)?,
    )?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(query.sql(), replay.queries[0].sql());
    Ok(())
}

#[test]
fn tagged_carrier_adaptation_does_not_relax_identity_or_other_columns() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::{
        ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion,
    };
    let contract = Contract::from_json(br#"{"version":3,"dataset":"test","tagged_json_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for changed in ["id", "tenant", "extra"] {
        let specs = [false, true]
            .into_iter()
            .enumerate()
            .map(|(index, cold)| {
                let mut columns = vec![
                    ("id".into(), "String".into()),
                    ("tenant".into(), "String".into()),
                    ("ts".into(), "DateTime64(6,'UTC')".into()),
                    ("extra".into(), "String".into()),
                    ("data".into(), if cold { "String" } else { "JSON" }.into()),
                ];
                if !cold {
                    for (name, ty) in &mut columns {
                        if name == changed {
                            *ty = "JSON".into();
                        }
                    }
                }
                SourceSpec::new(
                    "fixture".into(),
                    if cold { "cold" } else { "hot" }.into(),
                    SourceVersion::SealedHot {
                        table_uuid: uuid::Uuid::from_u128(index as u128 + 1),
                    },
                    columns,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let source = SourceManifest::new(
            "test".into(),
            "a".into(),
            "tenant".into(),
            "id".into(),
            "ts".into(),
            specs,
        );
        if changed == "extra" {
            assert!(matches!(
                rsigma_antalya_runner::data::prepare_qualified_scan(
                    &contract,
                    &rules,
                    &source?,
                    ScanWindow::new(0, 100, 0)?
                ),
                Err(QualifiedError::Source(SourceError::Schema))
            ));
        } else {
            assert!(matches!(source, Err(SourceError::Schema)));
        }
    }
    Ok(())
}

#[test]
fn qualified_display_scan_binds_originals_beside_flat_fields() -> Result<(), TestError> {
    use rsigma_antalya_runner::{
        data::prepare_qualified_scan_events_with_originals,
        source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion},
    };
    let contract = Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\nrsigma.correlation_event_mode: full\ncorrelation: {{type: event_count, rules: [11111111-1111-4111-8111-111111111111], timespan: 1s, condition: {{gte: 1}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let source = SourceManifest::new(
        "test".into(),
        "dmz".into(),
        "tenant".into(),
        "id".into(),
        "timestamp".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "hot".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("id".into(), "String".into()),
                ("timestamp".into(), "DateTime64(6,'UTC')".into()),
                ("tenant".into(), "String".into()),
                ("physical_e".into(), "String".into()),
                ("original".into(), "String".into()),
            ],
        )?],
    )?;
    let window = ScanWindow::with_session_history(0, 1_000_000, 1_000_000, -1_000_000)?;
    let prepared = prepare_qualified_scan_events_with_originals(
        &contract, &rules, &source, window, "original",
    )?;
    assert!(prepared.report.is_compatible());
    assert!(
        prepared
            .queries
            .iter()
            .any(|q| q.sql().contains("correlation_events"))
    );
    assert!(
        prepare_qualified_scan_events_with_originals(&contract, &rules, &source, window, "missing")
            .is_err()
    );
    Ok(())
}
