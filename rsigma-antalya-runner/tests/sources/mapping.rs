use super::*;
use serde_json::json;
use std::collections::BTreeMap;

fn columns(prefix: &str, timestamp: &str) -> Vec<(String, String)> {
    [
        ("id", "String"),
        ("time", timestamp),
        ("team", "String"),
        ("value", "String"),
        ("alternate", "String"),
        ("unused", "UInt64"),
    ]
    .into_iter()
    .map(|(name, ty)| (format!("{prefix}{name}"), ty.into()))
    .collect()
}
fn mapping(prefix: &str) -> BTreeMap<String, String> {
    [
        ("event_id", "id"),
        ("ts", "time"),
        ("host_group", "team"),
        ("E", "value"),
    ]
    .into_iter()
    .map(|(name, physical)| (name.into(), format!("{prefix}{physical}")))
    .collect()
}
fn mapped(prefix: &str, cold: bool) -> Result<SourceSpec, SourceError> {
    SourceSpec::new(
        "fixture".into(),
        if cold { "cold" } else { "hot" }.into(),
        if cold {
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(2),
                snapshot_id: 123,
            }
        } else {
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            }
        },
        columns(prefix, "DateTime64(6,'UTC')"),
    )?
    .with_column_mapping(mapping(prefix))
}
fn manifest(sources: Vec<SourceSpec>) -> Result<SourceManifest, SourceError> {
    SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        sources,
    )
}

#[test]
fn different_physical_names_restore_the_same_frozen_scan() -> Result<(), TestError> {
    let source = manifest(vec![mapped("hot_", false)?, mapped("cold_", true)?])?
        .with_swarm("workers".into())?;
    let rules = parse_sigma_yaml(DETECTION)?;
    for window in [
        ScanWindow::new(100, 200, 50)?,
        ScanWindow::with_session_history(100, 200, 50, -100)?,
    ] {
        let original = prepare_scan(&rules, &source, window)?
            .pop()
            .ok_or(TestError::Missing)?;
        let saved = original.source_manifest().ok_or(TestError::Missing)?;
        assert_eq!(saved["version"], 6);
        assert_eq!(
            saved["source"]["sources"][0]["columns"]["cold_unused"],
            "UInt64"
        );
        assert_eq!(
            saved["source"]["sources"][0]["column_mapping"]["event_id"],
            "cold_id"
        );
        assert!(!original.sql().contains("unused"));
        assert!(original.sql().contains("`cold_value` AS `E`"));
        assert!(original.sql().contains("`hot_time` AS `ts`"));
        let (restored, restored_window) = SourceManifest::restore(saved)?;
        let replay = prepare_scan(&rules, &restored, restored_window)?
            .pop()
            .ok_or(TestError::Missing)?;
        assert_eq!(replay.sql(), original.sql());
        assert_eq!(replay.source_id(), original.source_id());
        assert_eq!(replay.settings(), original.settings());
        assert_eq!(replay.source_manifest(), Some(saved));
    }
    Ok(())
}

#[test]
fn mappings_are_validated_and_cannot_hide_nullable_time() -> Result<(), TestError> {
    for selected in [
        BTreeMap::new(),
        BTreeMap::from([("E".into(), "missing".into())]),
        BTreeMap::from([("__rsigma_reserved".into(), "raw_value".into())]),
    ] {
        let source = SourceSpec::new(
            "fixture".into(),
            "hot".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            columns("raw_", "DateTime64(6,'UTC')"),
        )?;
        assert!(source.with_column_mapping(selected).is_err());
    }
    let source = SourceSpec::new(
        "fixture".into(),
        "hot".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        columns("raw_", "Nullable(DateTime64(6,'UTC'))"),
    )?
    .with_column_mapping(mapping("raw_"))?;
    assert!(matches!(manifest(vec![source]), Err(SourceError::Schema)));
    Ok(())
}

#[test]
fn mapping_versions_and_binding_identity_cannot_be_substituted() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(DETECTION)?;
    let original = prepare_scan(
        &rules,
        &manifest(vec![mapped("raw_", false)?])?,
        ScanWindow::new(0, 100, 0)?,
    )?
    .pop()
    .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    for version in [1, 2, 3, 4, 5, 7] {
        let mut bad = saved.clone();
        bad["version"] = json!(version);
        assert!(SourceManifest::restore(&bad).is_err(), "version {version}");
    }
    for value in [
        json!(null),
        json!({}),
        json!({"E":"missing"}),
        json!({"E":42}),
    ] {
        let mut bad = saved.clone();
        bad["source"]["sources"][0]["column_mapping"] = value;
        assert!(SourceManifest::restore(&bad).is_err());
    }
    let mut changed = saved.clone();
    changed["source"]["sources"][0]["column_mapping"]["E"] = json!("raw_alternate");
    let (source, window) = SourceManifest::restore(&changed)?;
    let alternative = prepare_scan(&rules, &source, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_ne!(alternative.source_id(), original.source_id());
    assert_ne!(alternative.sql(), original.sql());
    Ok(())
}

#[test]
fn selected_columns_can_ignore_complex_fields_but_keep_their_physical_binding()
-> Result<(), TestError> {
    let mut physical = columns("raw_", "DateTime64(6,'UTC')");
    physical.push((
        "unselected_object".into(),
        "Tuple(x Array(Nullable(Int64)))".into(),
    ));
    let source = SourceSpec::mapped(
        "fixture".into(),
        "hot".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        physical,
        mapping("raw_"),
    )?;
    let query = prepare_scan(
        &parse_sigma_yaml(DETECTION)?,
        &manifest(vec![source])?,
        ScanWindow::new(0, 100, 0)?,
    )?
    .pop()
    .ok_or(TestError::Missing)?;
    assert!(!query.sql().contains("unselected_object"));
    let saved = query.source_manifest().ok_or(TestError::Missing)?;
    assert_eq!(
        saved["source"]["sources"][0]["columns"]["unselected_object"],
        "Tuple(x Array(Nullable(Int64)))"
    );
    let (restored, window) = SourceManifest::restore(saved)?;
    let replay = prepare_scan(&parse_sigma_yaml(DETECTION)?, &restored, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(query.sql(), replay.sql());
    assert_eq!(query.source_id(), replay.source_id());
    Ok(())
}
