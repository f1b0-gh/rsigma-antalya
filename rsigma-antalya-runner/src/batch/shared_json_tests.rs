use super::*;
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_parser::parse_sigma_yaml;

#[test]
fn only_compiler_owned_root_expressions_are_bound() -> Result<(), FixtureError> {
    let collection = parse_sigma_yaml(
        "title: test\nlogsource: {category: test}\ndetection: {a: {F: 'fake arrayMap(__rsigma_json_values ->'}, b: {F|contains: ball}, condition: a or b}\n",
    )?;
    let rule = collection.rules.first().ok_or(FixtureError::Missing)?;
    let mut backend = ClickHouseBackend::new();
    backend.json_string_field = Some("payload".into());
    let _settings = backend.take_query_settings()?;
    let output = rsigma_convert::convert_collection(&backend, &collection, &[], "default")?;
    let native = output
        .queries
        .first()
        .and_then(|row| row.queries.first())
        .ok_or(FixtureError::Missing)?;
    let ranges = backend.shared_json_value_ranges(rule, "default", native);
    assert_eq!(ranges.len(), 2);
    let mut values = JsonBindings::default();
    let reduced = values
        .replace(native, &ranges)
        .ok_or(FixtureError::Missing)?;
    let complete = values
        .finish(&reduced, 1_048_576)
        .ok_or(FixtureError::Missing)?;
    assert!(complete.len() < native.len());
    let mut bounded = JsonBindings::default();
    let reduced = bounded
        .replace(native, &ranges)
        .ok_or(FixtureError::Missing)?;
    assert!(bounded.finish(&reduced, complete.len() - 1).is_none());
    assert_eq!(reduced.matches("__rsigma_shared_json_0").count(), 2);
    assert!(reduced.contains("fake arraymap(__rsigma_json_values ->"));
    assert!(
        backend
            .shared_json_value_ranges(rule, "default", &(native.clone() + " "))
            .is_empty()
    );
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum FixtureError {
    #[error(transparent)]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error("missing fixture expression")]
    Missing,
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Source(#[from] crate::source::SourceError),
    #[error(transparent)]
    Batch(#[from] BatchError),
}

fn two_rules(second: &str) -> Result<PreparedDetectionBatch, FixtureError> {
    use crate::source::{
        ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan_backend,
    };
    let yaml = format!(
        "title: first\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {{category: test}}\ndetection: {{s: {{F: one}}, condition: s}}\n---\ntitle: second\nid: 22222222-2222-4222-8222-222222222222\nlogsource: {{category: test}}\ndetection: {{s: {{F: '{second}'}}, condition: s}}"
    );
    let collection = parse_sigma_yaml(&yaml)?;
    let columns = [
        ("id", "String"),
        ("ts", "DateTime64(6,'UTC')"),
        ("tenant", "String"),
        ("payload", "String"),
    ];
    let source = SourceSpec::new(
        "lake".into(),
        "events".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(1),
            snapshot_id: 42,
        },
        columns
            .into_iter()
            .map(|(name, ty)| (name.to_owned(), ty.to_owned()))
            .collect(),
    )?;
    let source = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![source],
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.json_string_field = Some("payload".into());
    let drafts = prepare_scan_backend(&collection, &source, ScanWindow::new(0, 1000, 0)?, backend)?;
    Ok(PreparedDetectionBatch::new(drafts, BatchLimits::default())?)
}

#[test]
fn guarded_source_batch_binds_one_read_for_both_ordinals() -> Result<(), FixtureError> {
    let batch = two_rules("two")?;
    assert!(
        batch
            .sql()
            .contains("ARRAY JOIN arrayElement(arrayMap((__rsigma_shared_json_0) ->")
    );
    assert_eq!(batch.sql().matches("__rsigma_shared_json_0").count(), 3);
    assert!(batch.sql().contains("toUInt16(0)"));
    assert!(batch.sql().contains("toUInt16(1)"));
    assert_eq!(batch.members().len(), 2);
    assert_eq!(
        batch
            .settings()
            .get("short_circuit_function_evaluation")
            .map(String::as_str),
        Some("disable")
    );
    Ok(())
}

#[test]
fn reserved_input_retains_the_original_batch() -> Result<(), FixtureError> {
    let batch = two_rules("__rsigma_shared_json_0")?;
    assert!(batch.sql().contains("ARRAY JOIN arrayFilter("));
    assert!(batch.sql().contains("'__rsigma_shared_json_0'"));
    assert_eq!(batch.members().len(), 2);
    Ok(())
}
