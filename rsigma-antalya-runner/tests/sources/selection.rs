use super::*;
use serde_json::{Value, json};
fn manifest() -> Value {
    json!({"version":1,"source":{"dataset":"events","tenant":"a","tenant_field":"tenant","event_id":"event_id","timestamp":"ts","sources":[{
        "database":"fixture","table":"events","version":{"kind":"sealed_hot","table_uuid":"00000000-0000-0000-0000-000000000001"},
        "columns":{"tenant":"String","event_id":"String","ts":"DateTime64(6,'UTC')","E":"String","profile":"String","revision":"String"}}]},
        "window":{"from":1000000,"to":2000000,"history":0,"scan_from":1000000,"as_of":1999999}})
}
#[test]
fn disjunction_is_pinned_before_identity_and_roundtrips() -> Result<(), TestError> {
    let (source, window) = SourceManifest::restore(&manifest())?;
    let source = source.with_row_selections(
        "a".repeat(64),
        vec![
            std::collections::BTreeMap::from([("profile".into(), "process".into())]),
            std::collections::BTreeMap::from([("profile".into(), "network".into())]),
        ],
    )?;
    let collection = parse_sigma_yaml(DETECTION)?;
    let queries = prepare_scan(&collection, &source, window)?;
    let query = queries.first().ok_or(TestError::Missing)?;
    let saved = query.source_manifest().ok_or(TestError::Missing)?;
    assert_eq!(saved["version"], 9);
    assert!(query.sql().contains(" OR "));
    assert!(query.sql().find("'process'") < query.sql().find("GROUP BY"));
    let (restored, w) = SourceManifest::restore(saved)?;
    assert_eq!(
        prepare_scan(&collection, &restored, w)?
            .first()
            .and_then(|q| q.source_manifest()),
        Some(saved)
    );
    for version in [1, 8] {
        let mut invalid = saved.clone();
        invalid["version"] = json!(version);
        assert!(SourceManifest::restore(&invalid).is_err());
    }
    Ok(())
}
#[test]
fn selected_manifest_refuses_ambiguous_or_unbounded_predicates() -> Result<(), TestError> {
    let mut m = manifest();
    m["version"] = json!(9);
    let mut selection =
        json!({"reference":"a".repeat(64),"any_of":[{"profile":"process"},{"profile":"network"}]});
    for branches in [
        json!([]),
        json!([{"profile":"process"}]),
        json!([{"profile":"process"},{"profile":"process"}]),
        json!([{"tenant":"a"},{"profile":"network"}]),
        json!([{"profile":null},{"profile":"network"}]),
        json!([{"unknown":"x"},{"profile":"network"}]),
        json!(vec![json!({"profile":"x"}); 9]),
    ] {
        selection["any_of"] = branches;
        m["source"]["row_selection"] = selection.clone();
        assert!(SourceManifest::restore(&m).is_err());
    }
    selection = json!({"reference":"a".repeat(64),"equals":{"profile":"x"},"any_of":[{"profile":"process"},{"profile":"network"}]});
    m["source"]["row_selection"] = selection;
    assert!(SourceManifest::restore(&m).is_err());
    Ok(())
}
