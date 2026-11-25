use super::*;
use rsigma_antalya_runner::source::ecspect::{Field, Projection};
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn selection(path: &[&str]) -> Result<Arc<Projection>, TestError> {
    let bytes = include_bytes!("../fixtures/ecspect-scalar/descriptor.json");
    Ok(Arc::new(Projection::compile(
        bytes,
        Sha256::digest(bytes).into(),
        &[Field { path, name: "E" }],
    )?))
}
fn raw_columns() -> Vec<(String, String)> {
    [("tenant", "String"), ("producer", "String"), ("occurrence_id", "String"),
     ("document", "Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String), id Nullable(String)), user Tuple(name Nullable(String)))")]
        .into_iter().map(|(k,v)| (k.into(),v.into())).collect()
}
fn manifest(selected: &Arc<Projection>) -> Result<SourceManifest, SourceError> {
    let cold = SourceSpec::projected(
        "ice".into(),
        "logs.events".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(2),
            snapshot_id: 123,
        },
        raw_columns(),
        Arc::clone(selected),
        "evidence:selection/1".into(),
    )?;
    let hot = SourceSpec::new(
        "hot".into(),
        "copy".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        selected.columns().to_vec(),
    )?;
    SourceManifest::new(
        "identity.events".into(),
        "team".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![hot, cold],
    )
}

#[test]
fn projected_snapshot_restores_detached_and_requires_original_mapping() -> Result<(), TestError> {
    let selected = selection(&["user", "name"])?;
    let source = manifest(&selected)?.with_swarm("workers".into())?;
    let rules = parse_sigma_yaml(DETECTION)?;
    let original = prepare_scan(&rules, &source, ScanWindow::new(10, 20, 0)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    assert_eq!(saved["version"], 4);
    assert!(original.sql().contains("FROM ice.`logs.events`"));
    assert!(original.sql().contains("FROM `hot`.`copy`"));
    assert_eq!(
        original
            .settings()
            .get("iceberg_snapshot_id")
            .map(String::as_str),
        Some("123")
    );
    let (mut restored, window) = SourceManifest::restore(saved)?;
    assert_eq!(
        restored.projection_references().collect::<Vec<_>>(),
        vec![("evidence:selection/1", selected.id())]
    );
    assert!(matches!(
        prepare_scan(&rules, &restored, window),
        Err(SourceError::ProjectionRequired)
    ));
    assert!(
        restored
            .bind_projection("evidence:other", Arc::clone(&selected))
            .is_err()
    );
    assert!(
        restored
            .bind_projection("evidence:selection/1", selection(&["user", "id"])?)
            .is_err()
    );
    assert!(matches!(
        prepare_scan(&rules, &restored, window),
        Err(SourceError::ProjectionRequired)
    ));
    restored.bind_projection("evidence:selection/1", selected)?;
    let replay = prepare_scan(&rules, &restored, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(replay.sql(), original.sql());
    assert_eq!(replay.settings(), original.settings());
    assert_eq!(replay.source_id(), original.source_id());
    assert_eq!(replay.source_manifest(), Some(saved));
    Ok(())
}

#[test]
fn projected_records_reject_version_scope_and_schema_drift() -> Result<(), TestError> {
    let selected = selection(&["user", "name"])?;
    let source = manifest(&selected)?;
    let rules = parse_sigma_yaml(DETECTION)?;
    let original = prepare_scan(&rules, &source, ScanWindow::new(10, 20, 0)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    for (pointer, replacement) in [
        (
            "/source/sources/1/projection/id/0",
            serde_json::json!(selected.id()[0] ^ 1),
        ),
        (
            "/source/sources/1/projection/columns/3/1",
            serde_json::json!("String"),
        ),
    ] {
        let mut changed = saved.clone();
        *changed.pointer_mut(pointer).ok_or(TestError::Missing)? = replacement;
        let (mut restored, window) = SourceManifest::restore(&changed)?;
        assert!(matches!(
            restored.bind_projection("evidence:selection/1", Arc::clone(&selected)),
            Err(SourceError::ProjectionMismatch)
        ));
        assert!(matches!(
            prepare_scan(&rules, &restored, window),
            Err(SourceError::ProjectionRequired)
        ));
    }
    for (pointer, value) in [
        ("/version", serde_json::json!(3)),
        ("/source/dataset", serde_json::json!("other")),
        ("/source/sources/1/projection", serde_json::Value::Null),
        (
            "/source/sources/1/projection/reference",
            serde_json::json!(""),
        ),
        (
            "/source/sources/1/projection/columns",
            serde_json::json!([]),
        ),
        (
            "/source/sources/1/columns/document",
            serde_json::json!("String"),
        ),
    ] {
        let mut changed = saved.clone();
        *changed.pointer_mut(pointer).ok_or(TestError::Missing)? = value;
        assert!(
            SourceManifest::restore(&changed).is_err(),
            "accepted {pointer}"
        );
    }
    let mut leased = saved.clone();
    leased["source"]["lease"] = serde_json::Value::Null;
    assert!(SourceManifest::restore(&leased).is_err());
    leased["source"]["lease"] = serde_json::json!("a".repeat(64));
    let (mut restored, window) = SourceManifest::restore(&leased)?;
    restored.bind_projection("evidence:selection/1", selected)?;
    assert_eq!(
        prepare_scan(&rules, &restored, window)?
            .pop()
            .ok_or(TestError::Missing)?
            .source_manifest(),
        Some(&leased)
    );
    Ok(())
}

#[test]
fn native_multiline_metadata_is_retained_verbatim() -> Result<(), TestError> {
    let selected = selection(&["user", "name"])?;
    let mut columns = raw_columns();
    // An unrelated raw column must not be mistaken for the timestamp produced
    // from document.@timestamp by the retained selection.
    columns.push(("ts".into(), "Nullable(String)".into()));
    let document = columns
        .iter_mut()
        .find(|(name, _)| name == "document")
        .ok_or(TestError::Missing)?;
    document.1 = "Tuple(\n    `@timestamp` Nullable(String),\n    event Tuple(dataset Nullable(String), id Nullable(String)),\n    user Tuple(name Nullable(String)))".into();
    let cold = SourceSpec::projected(
        "ice".into(),
        "events".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(2),
            snapshot_id: 123,
        },
        columns.clone(),
        Arc::clone(&selected),
        "evidence:selection/1".into(),
    )?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "team".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![cold],
    )?;
    let rules = parse_sigma_yaml(DETECTION)?;
    let original = prepare_scan(&rules, &source, ScanWindow::new(10, 20, 0)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    let (mut restored, window) = SourceManifest::restore(saved)?;
    restored.bind_projection("evidence:selection/1", Arc::clone(&selected))?;
    assert_eq!(
        prepare_scan(&rules, &restored, window)?
            .pop()
            .ok_or(TestError::Missing)?
            .source_manifest(),
        Some(saved)
    );
    let document = columns
        .iter_mut()
        .find(|(name, _)| name == "document")
        .ok_or(TestError::Missing)?;
    document.1.push('\0');
    assert!(
        SourceSpec::projected(
            "ice".into(),
            "events".into(),
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(2),
                snapshot_id: 123
            },
            columns,
            selected,
            "evidence:selection/1".into()
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn mapped_projection_retains_detached_binding_and_original_publication_identity()
-> Result<(), TestError> {
    use std::collections::BTreeMap;
    let selected = selection(&["user", "name"])?;
    let mapping = BTreeMap::from([
        ("account".into(), "tenant".into()),
        ("occurrence".into(), "event_id".into()),
        ("clock".into(), "ts".into()),
        ("E".into(), "E".into()),
    ]);
    let make = |mapping| -> Result<SourceSpec, SourceError> {
        SourceSpec::projected(
            "ice".into(),
            "events".into(),
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(2),
                snapshot_id: 123,
            },
            raw_columns(),
            Arc::clone(&selected),
            "evidence:selection/1".into(),
        )?
        .with_column_mapping(mapping)
    };
    let manifest = |source| {
        SourceManifest::new(
            "identity.events".into(),
            "team".into(),
            "account".into(),
            "occurrence".into(),
            "clock".into(),
            vec![source],
        )
    };
    let rules = parse_sigma_yaml(DETECTION)?;
    let source = manifest(make(mapping.clone())?)?;
    let original = prepare_scan(&rules, &source, ScanWindow::new(0, 100, 0)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    assert_eq!(saved["version"], 6);
    let (mut restored, window) = SourceManifest::restore(saved)?;
    assert!(matches!(
        prepare_scan(&rules, &restored, window),
        Err(SourceError::ProjectionRequired)
    ));
    restored.bind_projection("evidence:selection/1", Arc::clone(&selected))?;
    let replay = prepare_scan(&rules, &restored, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(replay.sql(), original.sql());
    assert_eq!(replay.source_id(), original.source_id());
    for identity in ["account", "occurrence", "clock"] {
        let mut wrong = mapping.clone();
        wrong.insert(identity.into(), "E".into());
        assert!(matches!(manifest(make(wrong)?), Err(SourceError::Schema)));
    }
    Ok(())
}
