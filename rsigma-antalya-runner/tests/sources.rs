#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::{
    ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion, prepare_scan,
};
use rsigma_parser::parse_sigma_yaml;

#[path = "sources/selection.rs"]
mod selection;

#[path = "sources/mapping.rs"]
mod mapping;

#[path = "sources/projection.rs"]
mod projection;

#[path = "sources/pruning.rs"]
mod pruning;

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error(transparent)]
    Projection(#[from] rsigma_antalya_runner::source::ecspect::ProjectionError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error("missing test query")]
    Missing,
}
fn source(table: &str, cold: bool) -> Result<SourceSpec, SourceError> {
    let version = if cold {
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(2),
            snapshot_id: 123,
        }
    } else {
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        }
    };
    SourceSpec::new(
        "fixture".into(),
        table.into(),
        version,
        vec![
            (
                "event_id".into(),
                if cold { "String" } else { "UUID" }.into(),
            ),
            ("ts".into(), "DateTime64(6,'UTC')".into()),
            ("host_group".into(), "LowCardinality(String)".into()),
            ("E".into(), "String".into()),
        ],
    )
}
const DETECTION: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";

#[test]
fn leased_manifests_preserve_routing_and_refuse_version_or_identity_drift() -> Result<(), TestError>
{
    let rules = parse_sigma_yaml(DETECTION)?;
    let window = ScanWindow::new(0, 100, 0)?;
    for swarm in [None, Some("workers")] {
        let mut manifest = SourceManifest::new(
            "events".into(),
            "dmz".into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![source("hot", false)?, source("cold", true)?],
        )?;
        if let Some(cluster) = swarm {
            manifest = manifest.with_swarm(cluster.into())?;
        }
        let queries = prepare_scan(&rules, &manifest, window)?;
        let mut saved = queries
            .first()
            .ok_or(TestError::Missing)?
            .source_manifest()
            .ok_or(TestError::Missing)?
            .clone();
        saved["version"] = serde_json::json!(3);
        saved["source"]["lease"] = serde_json::json!("a".repeat(64));
        let (restored, restored_window) = SourceManifest::restore(&saved)?;
        let restored_queries = prepare_scan(&rules, &restored, restored_window)?;
        assert_eq!(
            restored_queries
                .first()
                .ok_or(TestError::Missing)?
                .source_manifest(),
            Some(&saved)
        );
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!("A".repeat(64)),
            serde_json::json!("a".repeat(63)),
            serde_json::json!("g".repeat(64)),
        ] {
            let mut changed = saved.clone();
            changed["source"]["lease"] = invalid;
            assert!(SourceManifest::restore(&changed).is_err());
        }
        for version in [1, 2] {
            let mut changed = saved.clone();
            changed["version"] = serde_json::json!(version);
            assert!(SourceManifest::restore(&changed).is_err());
        }
        let mut missing = saved;
        missing
            .get_mut("source")
            .and_then(serde_json::Value::as_object_mut)
            .ok_or(TestError::Missing)?
            .remove("lease");
        assert!(SourceManifest::restore(&missing).is_err());
    }
    Ok(())
}

#[test]
fn swarm_route_is_frozen_and_restored_with_the_snapshot() -> Result<(), TestError> {
    let manifest = || {
        SourceManifest::new(
            "events".into(),
            "dmz".into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![source("hot", false)?, source("logs.cold", true)?],
        )
    };
    let rules = parse_sigma_yaml(DETECTION)?;
    let window = ScanWindow::new(100, 200, 50)?;
    let local = prepare_scan(&rules, &manifest()?, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    let source = manifest()?.with_swarm("workers".into())?;
    let original = prepare_scan(&rules, &source, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(
        original
            .settings()
            .get("object_storage_cluster")
            .map(String::as_str),
        Some("workers")
    );
    assert!(!original.sql().contains(" SETTINGS "));
    assert_ne!(original.source_id(), local.source_id());
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    assert_eq!(saved.get("version"), Some(&serde_json::json!(2)));
    let (restored, window) = SourceManifest::restore(saved)?;
    let replay = prepare_scan(&rules, &restored, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(original.sql(), replay.sql());
    assert_eq!(original.settings(), replay.settings());
    assert_eq!(original.source_id(), replay.source_id());
    let mut malformed = saved.clone();
    *malformed.get_mut("version").ok_or(TestError::Missing)? = serde_json::json!(1);
    assert!(matches!(
        SourceManifest::restore(&malformed),
        Err(SourceError::Manifest)
    ));
    let mut malformed = saved.clone();
    malformed
        .get_mut("source")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or(TestError::Missing)?
        .remove("swarm");
    assert!(matches!(
        SourceManifest::restore(&malformed),
        Err(SourceError::Manifest)
    ));
    for name in ["", " ", "bad\ncluster", &"x".repeat(129)] {
        assert!(matches!(
            manifest()?.with_swarm(name.into()),
            Err(SourceError::Identity)
        ));
    }
    assert!(manifest()?.with_swarm("x".repeat(128)).is_ok());
    Ok(())
}

#[test]
fn saved_manifest_restores_exact_source_and_rejects_invalid_bounds() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(DETECTION)?;
    let source = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot", false)?, source("logs.cold", true)?],
    )?;
    let original = prepare_scan(&rules, &source, ScanWindow::new(100, 200, 50)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    let saved = original.source_manifest().ok_or(TestError::Missing)?;
    let (restored, window) = SourceManifest::restore(saved)?;
    let replay = prepare_scan(&rules, &restored, window)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert_eq!(original.sql(), replay.sql());
    assert_eq!(original.settings(), replay.settings());
    assert_eq!(original.source_id(), replay.source_id());
    assert_eq!(Some(saved), replay.source_manifest());
    assert_ne!(original.query_id(), replay.query_id());

    for (path, replacement) in [
        ("/version", serde_json::json!(2)),
        ("/window/as_of", serde_json::json!(200)),
        ("/window/scan_from", serde_json::json!(51)),
    ] {
        let mut malformed = saved.clone();
        *malformed.pointer_mut(path).ok_or(TestError::Missing)? = replacement;
        assert!(matches!(
            SourceManifest::restore(&malformed),
            Err(SourceError::Manifest)
        ));
    }
    let mut oversized = saved.clone();
    *oversized
        .pointer_mut("/source/sources")
        .ok_or(TestError::Missing)? = serde_json::json!([{}, {}, {}]);
    assert!(matches!(
        SourceManifest::restore(&oversized),
        Err(SourceError::Limit)
    ));
    let mut invalid = saved.clone();
    *invalid
        .pointer_mut("/source/sources/0/version/table_uuid")
        .ok_or(TestError::Missing)? = serde_json::json!(uuid::Uuid::nil());
    assert!(matches!(
        SourceManifest::restore(&invalid),
        Err(SourceError::Identity)
    ));
    *invalid
        .pointer_mut("/source/sources/0/columns")
        .ok_or(TestError::Missing)? = serde_json::Value::Object(
        (0..65)
            .map(|i| (format!("c{i}"), serde_json::json!("String")))
            .collect(),
    );
    assert!(matches!(
        SourceManifest::restore(&invalid),
        Err(SourceError::Limit)
    ));
    Ok(())
}
#[test]
fn source_scan_binds_bounds_tenant_and_snapshot_before_authorization() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(DETECTION)?;
    let source = SourceManifest::new(
        "events".into(),
        "dmz' OR 1=1".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot_frozen", false)?, source("logs.cold", true)?],
    )?;
    let window = ScanWindow::new(100, 200, 50)?;
    assert_eq!(window.scan_from_micros(), 50);
    assert_eq!(window.as_of_micros(), 199);
    let mut drafts = prepare_scan(&rules, &source, window)?;
    let draft = drafts.pop().ok_or(TestError::Missing)?;
    assert!(draft.sql().contains("`fixture`.`logs.cold`"));
    assert!(draft.sql().contains("GROUP BY `event_id`"));
    assert!(!draft.sql().contains("dmz' OR 1=1"));
    assert!(!draft.sql().contains("SETTINGS"));
    assert_eq!(
        draft
            .settings()
            .get("iceberg_snapshot_id")
            .map(String::as_str),
        Some("123")
    );
    assert!(matches!(
        draft.parameters().get("rsigma_as_of"),
        Some(antalya_rs::Parameter::Int64(199))
    ));
    assert!(draft.source_manifest().is_some());
    let approved = draft.authorize(
        antalya_rs::Endpoint::parse("http://127.0.0.1:8123")?,
        antalya_rs::AuthorizationContext {
            receipt_id: "approved".into(),
            expected_principal: "team_dmz".into(),
        },
    )?;
    assert_eq!(approved.evaluation_time_micros(), 199);
    Ok(())
}
#[test]
fn correlation_history_cannot_be_shortened_and_rules_cannot_bypass_source() -> Result<(), TestError>
{
    let source = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot", false)?],
    )?;
    let rules = parse_sigma_yaml(&format!(
        "{DETECTION}\n---\ntitle: repeat\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  group-by: [host_group]\n  condition: {{gte: 2}}\n"
    ))?;
    assert!(matches!(
        prepare_scan(
            &rules,
            &source,
            ScanWindow::new(2_000_000, 3_000_000, 999_999)?
        ),
        Err(SourceError::InsufficientHistory)
    ));
    assert!(
        prepare_scan(
            &rules,
            &source,
            ScanWindow::new(2_000_000, 3_000_000, 1_000_000)?
        )
        .is_ok()
    );
    let bypass = parse_sigma_yaml(&format!("{DETECTION}\nclickhouse.table: unrestricted\n"))?;
    assert!(matches!(
        prepare_scan(&bypass, &source, ScanWindow::new(0, 1, 0)?),
        Err(SourceError::SourceOverride)
    ));
    assert!(matches!(
        ScanWindow::new(i64::MIN, 0, 1),
        Err(SourceError::Bounds)
    ));
    Ok(())
}
#[test]
fn schema_mismatches_and_multiple_iceberg_pins_are_rejected() -> Result<(), TestError> {
    let extra = SourceSpec::new(
        "fixture".into(),
        "other".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(3),
        },
        vec![("different".into(), "String".into())],
    )?;
    assert!(matches!(
        SourceManifest::new(
            "e".into(),
            "dmz".into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![source("hot", false)?, extra]
        ),
        Err(SourceError::Schema)
    ));
    assert!(matches!(
        SourceManifest::new(
            "e".into(),
            "dmz".into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![source("a", true)?, source("b", true)?]
        ),
        Err(SourceError::MultipleIcebergSources)
    ));
    for ty in [
        "Map(String,String)",
        "Array(JSON)",
        "Nullable(JSON)",
        "LowCardinality(JSON)",
        "JSON(max_dynamic_paths=0)",
    ] {
        assert!(matches!(
            SourceSpec::new(
                "d".into(),
                "t".into(),
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(1)
                },
                vec![("bad".into(), ty.into())]
            ),
            Err(SourceError::ColumnType)
        ));
    }
    Ok(())
}

#[test]
fn correlation_output_groups_are_bounded_before_conversion() -> Result<(), TestError> {
    let source = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot", false)?],
    )?;
    let groups = (0..33)
        .map(|i| format!("group_{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let rules = parse_sigma_yaml(&format!(
        "{DETECTION}\n---\ntitle: repeat\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  group-by: [{groups}]\n  condition: {{gte: 2}}\n"
    ))?;
    assert!(matches!(
        prepare_scan(&rules, &source, ScanWindow::new(0, 1, 1_000_000)?),
        Err(SourceError::Profile(
            rsigma_antalya_runner::alerts::AlertError::Limit
        ))
    ));
    Ok(())
}

#[test]
fn tumbling_scans_require_and_emit_complete_requested_buckets() -> Result<(), TestError> {
    let source = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot", false)?],
    )?;
    let rules = parse_sigma_yaml(&format!(
        "{DETECTION}\n---\ntitle: repeat\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  window: tumbling\n  group-by: [host_group]\n  condition: {{eq: 1}}\n"
    ))?;
    assert!(matches!(
        prepare_scan(
            &rules,
            &source,
            ScanWindow::new(500_000, 1_000_000, 1_000_000)?
        ),
        Err(SourceError::PartialBucket)
    ));
    let draft = prepare_scan(&rules, &source, ScanWindow::new(0, 1_000_000, 1_000_000)?)?
        .pop()
        .ok_or(TestError::Missing)?;
    assert!(
        draft
            .sql()
            .contains("WHERE correlation_bucket >= {rsigma_emit_from:Int64}")
    );
    Ok(())
}

#[test]
fn event_scan_requires_origin_and_binds_dispatch_with_frozen_sources() -> Result<(), TestError> {
    let manifest = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("hot", false)?, source("cold", true)?],
    )?;
    let rules = parse_sigma_yaml(&format!(
        "{DETECTION}\n---\ntitle: repeat\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation: {{type: event_count, rules: [selected], timespan: 1s, window: tumbling, group-by: [host_group], condition: {{gte: 1}}}}\n"
    ))?;
    assert!(matches!(
        rsigma_antalya_runner::source::prepare_scan_events(
            &rules,
            &manifest,
            ScanWindow::new(2_000_001, 3_000_001, 1_000_000)?
        ),
        Err(SourceError::InsufficientHistory)
    ));
    let window = ScanWindow::with_session_history(2_000_001, 3_000_001, 1_000_000, 0)?;
    let drafts = rsigma_antalya_runner::source::prepare_scan_events(&rules, &manifest, window)?;
    let root = drafts
        .iter()
        .find(|d| d.rule_id() == "fefb414c-fd05-45ab-9008-71fd0530f12a")
        .ok_or(TestError::Missing)?;
    assert!(root.sql().contains("correlation_dispatch"));
    assert!(
        root.sql()
            .contains("toUnixTimestamp64Micro(correlation_timestamp) >= {rsigma_emit_from:Int64}")
    );
    assert!(!root.sql().contains("WHERE correlation_bucket"));
    assert!(root.source_manifest().is_some());
    assert!(
        matches!(root.hit_profile(), Some(rsigma_antalya_runner::alerts::HitProfile::Correlation {
        anchor: rsigma_antalya_runner::alerts::HitAnchor::Event { detection, .. }, ..
    }) if detection == "correlation_dispatch")
    );
    assert_eq!(
        root.settings()
            .get("iceberg_snapshot_id")
            .map(String::as_str),
        Some("123")
    );
    Ok(())
}

#[path = "sources/nanoseconds.rs"]
mod nanoseconds;
