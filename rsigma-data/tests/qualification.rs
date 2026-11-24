use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::{Contract, qualify};
use serde_json::json;
use std::collections::BTreeMap;
const RULE: &str = "title: test\nid: 11111111-1111-4111-8111-111111111111\nname: a\nlogsource: {category: test}\ndetection:\n  sel: {E: attack}\n  unused: {Missing: x}\n  condition: sel\n";
fn contract(optional: bool) -> Contract {
    Contract::from_json(&serde_json::to_vec(&json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","optional":optional,"nullable":true},"User":{"path":["user"],"column":"user","type":"string"}}})).unwrap()).unwrap()
}
fn schema() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("physical_e".into(), "Nullable(String)".into()),
        ("user".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
        ("id".into(), "String".into()),
    ])
}
fn backend() -> ClickHouseBackend {
    let mut b = ClickHouseBackend::new();
    b.as_of_unix_micros = Some(100000000);
    b.event_id_field = Some("id".into());
    b
}
#[test]
fn reachable_fields_map_and_unused_selections_do_not_block() {
    let q = qualify(
        &contract(true),
        &rsigma_parser::parse_sigma_yaml(RULE).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(q.report().is_compatible(), "{:?}", q.report());
    let (mapped, b) = q.into_executable().ok().unwrap();
    let out = rsigma_convert::convert_collection(&b, &mapped, &[], "default").unwrap();
    assert!(out.errors.is_empty());
    let mut engine = rsigma_eval::Engine::new();
    engine.add_collection(&mapped).unwrap();
    assert_eq!(
        engine
            .evaluate(&rsigma_eval::JsonEvent::owned(
                json!({"physical_e":"attack"})
            ))
            .len(),
        1
    );
    assert!(
        engine
            .evaluate(&rsigma_eval::JsonEvent::owned(json!({"E":"attack"})))
            .is_empty()
    );
}
#[test]
fn missing_physical_column_and_type_drift_block_preparation() {
    for columns in [
        BTreeMap::new(),
        BTreeMap::from([("physical_e".into(), "Float64".into())]),
    ] {
        let q = qualify(
            &contract(false),
            &rsigma_parser::parse_sigma_yaml(RULE).unwrap(),
            &columns,
            backend(),
        )
        .unwrap();
        assert!(!q.report().is_compatible());
        assert!(q.into_executable().is_err());
    }
}
#[test]
fn fieldref_requires_both_fields_and_respects_logsource() {
    for rule in [
        RULE.replace("E: attack", "E|fieldref: Missing"),
        RULE.replace("category: test", "category: other"),
    ] {
        let q = qualify(
            &contract(false),
            &rsigma_parser::parse_sigma_yaml(&rule).unwrap(),
            &schema(),
            backend(),
        )
        .unwrap();
        assert!(!q.report().is_compatible());
    }
}
#[test]
fn distinct_count_rejects_lost_presence_but_accepts_present_nullable_fields() {
    let yaml = format!(
        "{RULE}---\ntitle: count\nname: count\ncorrelation:\n  type: value_count\n  rules: [a]\n  group-by: [User]\n  timespan: 10s\n  condition: {{field: E, gte: 2}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml).unwrap();
    let q = qualify(&contract(true), &rules, &schema(), backend()).unwrap();
    assert!(!q.report().is_compatible());
    assert!(
        serde_json::to_string(q.report())
            .unwrap()
            .contains("presence_lost")
    );
    assert!(
        qualify(&contract(false), &rules, &schema(), backend())
            .unwrap()
            .report()
            .is_compatible()
    );
}
#[test]
fn dependent_correlations_inherit_incompatible_detection_inputs() {
    let yaml = format!(
        "{}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n",
        RULE.replace("E: attack", "Missing: x")
    );
    let q = qualify(
        &contract(false),
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(q.report().rules.iter().all(|r| !r.compatible));
}
#[test]
fn backend_rejection_is_visible_without_rule_literals() {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [missing], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let q = qualify(
        &contract(false),
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(!q.report().is_compatible());
    assert!(
        !serde_json::to_string(q.report())
            .unwrap()
            .contains("attack")
    );
    assert!(
        serde_json::to_string(q.report())
            .unwrap()
            .contains("backend_dependency_unresolved")
    );
}
#[test]
fn selected_output_fields_must_exist_in_the_source_profile() {
    let yaml = format!("{RULE}fields: [Missing]\n");
    let q = qualify(
        &contract(false),
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(!q.report().is_compatible());
}
#[test]
fn group_aliases_require_the_per_detection_source_field() {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","nullable":true},"Source":{"path":["src"],"column":"src","type":"string"}}}"#).unwrap();
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation:\n  type: event_count\n  rules: [a]\n  group-by: [User]\n  aliases:\n    User: {{a: Source}}\n  timespan: 10s\n  condition: {{gte: 1}}\n"
    );
    let mut columns = schema();
    columns.insert("src".into(), "String".into());
    let q = qualify(
        &c,
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &columns,
        backend(),
    )
    .unwrap();
    assert!(q.report().is_compatible(), "{:?}", q.report());
    assert_eq!(q.report().rules[1].fields["Source"], "src");
}
#[test]
fn row_encoding_refuses_null_arrays_instead_of_substituting_empty() {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string","array":true,"nullable":true}}}"#).unwrap();
    let row = c.project(&json!({"e":null})).unwrap();
    assert!(c.native_row(&row).is_err());
}
#[test]
fn programmatic_collections_obey_the_input_budget() {
    let mut rules = rsigma_parser::parse_sigma_yaml(RULE).unwrap();
    rules.rules[0].title = "x".repeat(5 * 1024 * 1024);
    assert!(matches!(
        qualify(&contract(false), &rules, &schema(), backend()),
        Err(rsigma_data::Error::Limit)
    ));
}

#[test]
fn title_keyed_alias_must_validate_the_field_the_backend_reads() {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation:\n  type: event_count\n  rules: [a]\n  group-by: [User]\n  aliases:\n    User: {{test: Missing}}\n  timespan: 10s\n  condition: {{gte: 1}}\n"
    );
    let q = qualify(
        &contract(false),
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(!q.report().is_compatible(), "{:?}", q.report());
    assert!(
        q.report().rules[1]
            .issues
            .iter()
            .any(|i| i.code == "field_unmapped" && i.field.as_deref() == Some("Missing"))
    );
}

#[test]
fn displayed_columns_cannot_be_interpreted_as_sql_expressions() {
    for column in ["length(secret)", "x as y", "*"] {
        let c = Contract::from_json(&serde_json::to_vec(&json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","nullable":true},"Shown":{"path":["shown"],"column":column,"type":"string"}}})).unwrap()).unwrap();
        let mut columns = schema();
        columns.insert(column.into(), "String".into());
        let yaml = format!("{RULE}fields: [Shown]\n");
        let q = qualify(
            &c,
            &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
            &columns,
            backend(),
        )
        .unwrap();
        assert!(
            !q.report().is_compatible(),
            "column {column}: {:?}",
            q.report()
        );
    }
}

#[test]
fn exists_refuses_nullable_fields_but_accepts_optional_nonnullable() {
    for polarity in [true, false] {
        let yaml = RULE.replace("E: attack", &format!("E|exists: {polarity}"));
        let rules = rsigma_parser::parse_sigma_yaml(&yaml).unwrap();
        let mut engine = rsigma_eval::Engine::new();
        engine.add_collection(&rules).unwrap();
        assert_eq!(
            !engine
                .evaluate(&rsigma_eval::JsonEvent::owned(json!({"E":null})))
                .is_empty(),
            polarity
        );
        let q = qualify(&contract(false), &rules, &schema(), backend()).unwrap();
        assert!(!q.report().is_compatible());
        let c = Contract::from_json(br#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","optional":true}}}"#).unwrap();
        assert!(
            qualify(&c, &rules, &schema(), backend())
                .unwrap()
                .report()
                .is_compatible()
        );
    }
}

#[test]
fn exact_fieldrefs_refuse_nullable_or_differently_typed_operands() {
    for (left, right, modifier) in [
        ("string", "string", "fieldref"),
        ("int64", "string", "fieldref|cased"),
    ] {
        let nullable = left == "string";
        let c = Contract::from_json(&serde_json::to_vec(&json!({"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"a","type":left,"nullable":nullable},"B":{"path":["b"],"column":"b","type":right,"nullable":nullable}}})).unwrap()).unwrap();
        let columns = c
            .fields()
            .values()
            .map(|f| (f.column.clone(), f.sql_type()))
            .chain(schema())
            .collect();
        let rules = rsigma_parser::parse_sigma_yaml(
            &RULE.replace("E: attack", &format!("E|{modifier}: B")),
        )
        .unwrap();
        assert!(
            !qualify(&c, &rules, &columns, backend())
                .unwrap()
                .report()
                .is_compatible()
        );
    }
}

#[test]
fn repeated_conditions_are_bounded_before_sql_expansion() {
    let yaml = format!(
        "title: repeated\nlogsource: {{category: test}}\ndetection:\n  sel: {{E: {}}}\n  condition: {}\n",
        "a".repeat(150_000),
        vec!["sel"; 300].join(" or ")
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml).unwrap();
    assert!(matches!(
        qualify(&contract(false), &rules, &schema(), backend()),
        Err(rsigma_data::Error::Limit)
    ));
}

#[test]
fn duplicate_titles_do_not_misattribute_backend_failure_categories() {
    let yaml = format!(
        "{RULE}---\ntitle: test\ncorrelation: {{type: event_count, rules: [missing], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let q = qualify(
        &contract(false),
        &rsigma_parser::parse_sigma_yaml(&yaml).unwrap(),
        &schema(),
        backend(),
    )
    .unwrap();
    assert!(!q.report().is_compatible());
    assert!(
        q.report().rules[0]
            .issues
            .iter()
            .any(|i| i.code == "backend_error_title_ambiguous")
    );
    assert!(
        q.report().rules[0]
            .issues
            .iter()
            .all(|i| i.code != "backend_dependency_unresolved")
    );
}

#[test]
fn exact_sessions_qualify_but_approximate_sessions_remain_refused() {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, window: session, gap: 5s, condition: {{gte: 1}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml).unwrap();
    assert!(
        qualify(&contract(false), &rules, &schema(), backend())
            .unwrap()
            .report()
            .is_compatible()
    );
    let mut approximate = backend();
    approximate.allow_approximate_session = true;
    let q = qualify(&contract(false), &rules, &schema(), approximate).unwrap();
    assert!(!q.report().is_compatible());
    assert!(
        q.report()
            .issues
            .iter()
            .any(|i| i.code == "execution_profile_unsupported")
    );
}

#[test]
fn count_chains_qualify_and_propagate_leaf_incompatibility() {
    let yaml = format!(
        "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 2}}}}\n---\ntitle: parent\ncorrelation: {{type: event_count, rules: [child], group-by: [User], timespan: 20s, condition: {{gte: 2}}}}\n"
    );
    let collection = rsigma_parser::parse_sigma_yaml(&yaml).unwrap();
    let q = qualify(&contract(false), &collection, &schema(), backend()).unwrap();
    assert!(q.report().is_compatible(), "{:?}", q.report());
    let mut bad_schema = schema();
    bad_schema.insert("physical_e".into(), "Float64".into());
    let bad = qualify(&contract(false), &collection, &bad_schema, backend()).unwrap();
    assert!(
        bad.report().rules.iter().all(|r| !r.compatible),
        "{:?}",
        bad.report()
    );
}
