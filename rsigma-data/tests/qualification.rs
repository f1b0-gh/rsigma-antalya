#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::{Contract, qualify};
use serde_json::json;
use std::collections::BTreeMap;
use support::{TestError, TestResult};
const RULE: &str = "title: test\nid: 11111111-1111-4111-8111-111111111111\nname: a\nlogsource: {category: test}\ndetection:\n  sel: {E: attack}\n  unused: {Missing: x}\n  condition: sel\n";
fn contract(optional: bool) -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(
        &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","optional":optional,"nullable":true},"User":{"path":["user"],"column":"user","type":"string"}}}),
    )?)?)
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
fn reachable_fields_map_and_unused_selections_do_not_block() -> TestResult {
    let q = qualify(
        &contract(true)?,
        &rsigma_parser::parse_sigma_yaml(RULE)?,
        &schema(),
        backend(),
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    let (mapped, b) = q
        .into_executable()
        .map_err(|report| TestError::Qualification(Box::new(report)))?;
    let out = rsigma_convert::convert_collection(&b, &mapped, &[], "default")?;
    assert!(out.errors.is_empty());
    let mut engine = rsigma_eval::Engine::new();
    engine.add_collection(&mapped)?;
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
    Ok(())
}
#[test]
fn missing_physical_column_and_type_drift_block_preparation() -> TestResult {
    for columns in [
        BTreeMap::new(),
        BTreeMap::from([("physical_e".into(), "Float64".into())]),
    ] {
        let q = qualify(
            &contract(false)?,
            &rsigma_parser::parse_sigma_yaml(RULE)?,
            &columns,
            backend(),
        )?;
        assert!(!q.report().is_compatible());
        assert!(q.into_executable().is_err());
    }
    Ok(())
}
#[test]
fn fieldref_requires_both_fields_and_respects_logsource() -> TestResult {
    for rule in [
        RULE.replace("E: attack", "E|fieldref: Missing"),
        RULE.replace("category: test", "category: other"),
    ] {
        let q = qualify(
            &contract(false)?,
            &rsigma_parser::parse_sigma_yaml(&rule)?,
            &schema(),
            backend(),
        )?;
        assert!(!q.report().is_compatible());
    }
    Ok(())
}
#[test]
fn distinct_count_rejects_lost_presence_but_accepts_present_nullable_fields() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: count\nname: count\ncorrelation:\n  type: value_count\n  rules: [a]\n  group-by: [User]\n  timespan: 10s\n  condition: {{field: E, gte: 2}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let q = qualify(&contract(true)?, &rules, &schema(), backend())?;
    assert!(!q.report().is_compatible());
    assert!(serde_json::to_string(q.report())?.contains("presence_lost"));
    assert!(
        qualify(&contract(false)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    Ok(())
}
#[test]
fn dependent_correlations_inherit_incompatible_detection_inputs() -> TestResult {
    let yaml = format!(
        "{}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n",
        RULE.replace("E: attack", "Missing: x")
    );
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        backend(),
    )?;
    assert!(q.report().rules.iter().all(|r| !r.compatible));
    Ok(())
}
#[test]
fn backend_rejection_is_visible_without_rule_literals() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [missing], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        backend(),
    )?;
    assert!(!q.report().is_compatible());
    assert!(!serde_json::to_string(q.report())?.contains("attack"));
    assert!(serde_json::to_string(q.report())?.contains("backend_dependency_unresolved"));
    Ok(())
}
#[test]
fn selected_output_fields_must_exist_in_the_source_profile() -> TestResult {
    let yaml = format!("{RULE}fields: [Missing]\n");
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        backend(),
    )?;
    assert!(!q.report().is_compatible());
    Ok(())
}
#[test]
fn group_aliases_require_the_per_detection_source_field() -> TestResult {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","nullable":true},"Source":{"path":["src"],"column":"src","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation:\n  type: event_count\n  rules: [a]\n  group-by: [User]\n  aliases:\n    User: {{a: Source}}\n  timespan: 10s\n  condition: {{gte: 1}}\n"
    );
    let mut columns = schema();
    columns.insert("src".into(), "String".into());
    let q = qualify(
        &c,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &columns,
        backend(),
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    assert_eq!(q.report().rules[1].fields["Source"], "src");
    Ok(())
}
#[test]
fn row_encoding_refuses_null_arrays_instead_of_substituting_empty() -> TestResult {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string","array":true,"nullable":true}}}"#)?;
    let row = c.project(&json!({"e":null}))?;
    assert!(c.native_row(&row).is_err());
    Ok(())
}
#[test]
fn programmatic_collections_obey_the_input_budget() -> TestResult {
    let mut rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    rules.rules[0].title = "x".repeat(5 * 1024 * 1024);
    assert!(matches!(
        qualify(&contract(false)?, &rules, &schema(), backend()),
        Err(rsigma_data::Error::InputSerialization(_))
    ));
    Ok(())
}

#[test]
fn title_keyed_alias_must_validate_the_field_the_backend_reads() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation:\n  type: event_count\n  rules: [a]\n  group-by: [User]\n  aliases:\n    User: {{test: Missing}}\n  timespan: 10s\n  condition: {{gte: 1}}\n"
    );
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        backend(),
    )?;
    assert!(!q.report().is_compatible(), "{:?}", q.report());
    assert!(
        q.report().rules[1]
            .issues
            .iter()
            .any(|i| i.code == "field_unmapped" && i.field.as_deref() == Some("Missing"))
    );
    Ok(())
}

#[test]
fn displayed_columns_are_literal_even_when_their_names_resemble_sql() -> TestResult {
    for column in ["length(secret)", "x as y", "*"] {
        let c = Contract::from_json(&serde_json::to_vec(
            &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","nullable":true},"Shown":{"path":["shown"],"column":column,"type":"string"}}}),
        )?)?;
        let mut columns = schema();
        columns.insert(column.into(), "String".into());
        let yaml = format!("{RULE}fields: [Shown]\n");
        let q = qualify(
            &c,
            &rsigma_parser::parse_sigma_yaml(&yaml)?,
            &columns,
            backend(),
        )?;
        assert!(
            q.report().is_compatible(),
            "column {column}: {:?}",
            q.report()
        );
    }
    Ok(())
}

#[test]
fn exists_uses_known_presence_and_refuses_only_ambiguous_legacy_nulls() -> TestResult {
    for polarity in [true, false] {
        let yaml = RULE.replace("E: attack", &format!("E|exists: {polarity}"));
        let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
        let mut engine = rsigma_eval::Engine::new();
        engine.add_collection(&rules)?;
        assert_eq!(
            !engine
                .evaluate(&rsigma_eval::JsonEvent::owned(json!({"E":null})))
                .is_empty(),
            polarity
        );
        let q = qualify(&contract(false)?, &rules, &schema(), backend())?;
        assert!(q.report().is_compatible());
        let ambiguous = qualify(&contract(true)?, &rules, &schema(), backend())?;
        assert!(!ambiguous.report().is_compatible());
        assert!(
            ambiguous
                .report()
                .rules
                .iter()
                .flat_map(|r| &r.issues)
                .any(|i| i.code == "presence_lost")
        );
        let c = Contract::from_json(br#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string","optional":true}}}"#)?;
        assert!(
            qualify(&c, &rules, &schema(), backend())?
                .report()
                .is_compatible()
        );
    }
    Ok(())
}

#[test]
fn exact_fieldrefs_support_required_nullable_or_differently_typed_operands() -> TestResult {
    for (left, right, modifier) in [
        ("string", "string", "fieldref"),
        ("int64", "string", "fieldref|cased"),
    ] {
        let nullable = left == "string";
        let c = Contract::from_json(&serde_json::to_vec(
            &json!({"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"a","type":left,"nullable":nullable,"optional":false},"B":{"path":["b"],"column":"b","type":right,"nullable":nullable,"optional":false}}}),
        )?)?;
        let columns = c
            .fields()
            .values()
            .map(|f| (f.column.clone(), f.sql_type()))
            .chain(schema())
            .collect();
        let rules = rsigma_parser::parse_sigma_yaml(
            &RULE.replace("E: attack", &format!("E|{modifier}: B")),
        )?;
        assert!(
            qualify(&c, &rules, &columns, backend())?
                .report()
                .is_compatible()
        );
    }
    Ok(())
}

#[test]
fn repeated_conditions_are_bounded_before_sql_expansion() -> TestResult {
    let yaml = format!(
        "title: repeated\nlogsource: {{category: test}}\ndetection:\n  sel: {{E: {}}}\n  condition: {}\n",
        "a".repeat(150_000),
        vec!["sel"; 300].join(" or ")
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    assert!(matches!(
        qualify(&contract(false)?, &rules, &schema(), backend()),
        Err(rsigma_data::Error::Limit)
    ));
    Ok(())
}

#[test]
fn duplicate_titles_do_not_misattribute_backend_failure_categories() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: test\ncorrelation: {{type: event_count, rules: [missing], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        backend(),
    )?;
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
    Ok(())
}

#[test]
fn exact_sessions_qualify_but_approximate_sessions_remain_refused() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, window: session, gap: 5s, condition: {{gte: 1}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    assert!(
        qualify(&contract(false)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    let mut approximate = backend();
    approximate.allow_approximate_session = true;
    let q = qualify(&contract(false)?, &rules, &schema(), approximate)?;
    assert!(!q.report().is_compatible());
    assert!(
        q.report()
            .issues
            .iter()
            .any(|i| i.code == "execution_profile_unsupported")
    );
    Ok(())
}

#[test]
fn count_chains_qualify_and_propagate_leaf_incompatibility() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 2}}}}\n---\ntitle: parent\ncorrelation: {{type: event_count, rules: [child], group-by: [User], timespan: 20s, condition: {{gte: 2}}}}\n"
    );
    let collection = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let q = qualify(&contract(false)?, &collection, &schema(), backend())?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    let mut bad_schema = schema();
    bad_schema.insert("physical_e".into(), "Float64".into());
    let bad = qualify(&contract(false)?, &collection, &bad_schema, backend())?;
    assert!(
        bad.report().rules.iter().all(|r| !r.compatible),
        "{:?}",
        bad.report()
    );
    Ok(())
}

#[test]
fn json_text_requires_a_separate_nested_data_contract() -> TestResult {
    let mut raw = backend();
    raw.json_string_field = Some("data".into());
    let mut columns = schema();
    columns.insert("data".into(), "String".into());
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(RULE)?,
        &columns,
        raw,
    )?;
    assert!(
        q.report()
            .issues
            .iter()
            .any(|i| i.code == "execution_profile_unsupported")
    );
    Ok(())
}

#[test]
fn input_serialization_limit_preserves_its_cause() -> TestResult {
    let mut rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    rules.rules[0].title = "x".repeat(5 * 1024 * 1024);
    let error = qualify(&contract(false)?, &rules, &schema(), backend())
        .err()
        .ok_or(TestError::Missing("input budget refusal"))?;
    assert!(std::error::Error::source(&error).is_some());
    Ok(())
}

#[test]
fn native_keywords_qualify_all_logical_fields_and_reject_schema_drift() -> TestResult {
    let rule = rsigma_parser::parse_sigma_yaml(
        "title: keywords\nlogsource: {category: test}\ndetection: {sel: [attack], condition: sel}",
    )?;
    let q = qualify(&contract(true)?, &rule, &schema(), backend())?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    assert_eq!(q.report().rules[0].fields.len(), 2);
    let mut columns = schema();
    columns.remove("user");
    let q = qualify(&contract(true)?, &rule, &columns, backend())?;
    assert!(!q.report().is_compatible());
    assert!(
        q.report().rules[0]
            .issues
            .iter()
            .any(|i| i.code == "column_missing" && i.field.as_deref() == Some("User"))
    );
    let mut restricted = backend();
    restricted.keyword_field = Some("physical_e".into());
    assert!(
        !qualify(&contract(true)?, &rule, &schema(), restricted)?
            .report()
            .is_compatible()
    );
    Ok(())
}

#[test]
fn chained_groups_use_emitted_fields_without_requiring_physical_columns() -> TestResult {
    let yaml = format!(
        "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n---\ntitle: parent\ncorrelation:\n  type: event_count\n  rules: [child]\n  group-by: [Account]\n  aliases: {{Account: {{child: User}}}}\n  timespan: 10s\n  condition: {{gte: 1}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let qualified = qualify(&contract(false)?, &rules, &schema(), backend())?;
    assert!(
        qualified.report().is_compatible(),
        "{:?}",
        qualified.report()
    );
    // A direct detection still needs its own physical grouping field.
    let mixed =
        rsigma_parser::parse_sigma_yaml(&yaml.replace("rules: [child]", "rules: [a,child]"))?;
    assert!(
        !qualify(&contract(false)?, &mixed, &schema(), backend())?
            .report()
            .is_compatible()
    );
    Ok(())
}

#[test]
fn child_metrics_qualify_without_physical_metric_columns() -> TestResult {
    for metric in ["event_count", "sigma_metric"] {
        let source = format!(
            "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n---\ntitle: parent\ncorrelation: {{type: value_sum, rules: [child], group-by: [User], timespan: 10s, condition: {{field: {metric}, gte: 1}}}}\n"
        );
        let qualified = qualify(
            &contract(false)?,
            &rsigma_parser::parse_sigma_yaml(&source)?,
            &schema(),
            backend(),
        )?;
        assert!(
            qualified.report().is_compatible(),
            "{metric}: {:?}",
            qualified.report()
        );
    }
    Ok(())
}

#[test]
fn original_child_group_fields_require_physical_qualification() -> TestResult {
    let source = format!(
        "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 1}}}}\n---\ntitle: parent\ncorrelation: {{type: event_count, rules: [child], group-by: [Host], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let qualified = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&source)?,
        &schema(),
        backend(),
    )?;
    assert!(
        !qualified.report().is_compatible(),
        "an original Host read cannot bypass source qualification"
    );
    assert!(serde_json::to_string(qualified.report())?.contains("field_unmapped"));
    Ok(())
}

#[test]
fn mapping_a_physical_metric_name_preserves_child_summary_semantics() -> TestResult {
    let contract = Contract::from_json(&serde_json::to_vec(&json!({
        "version":1,"dataset":"test","logsource":{"category":"test"},
        "fields":{
            "E":{"path":["e"],"column":"physical_e","type":"string"},
            "User":{"path":["user"],"column":"user","type":"string"},
            "event_count":{"path":["count"],"column":"stored_count","type":"string"}
        }
    }))?)?;
    let columns = BTreeMap::from([
        ("physical_e".into(), "String".into()),
        ("user".into(), "String".into()),
        ("stored_count".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6,'UTC')".into()),
        ("id".into(), "String".into()),
    ]);
    for (groups, expected) in [("User", 3.0), ("User,event_count", 200.0)] {
        let source = format!(
            "{RULE}---\ntitle: child\nname: child\ncorrelation: {{type: event_count, rules: [a], group-by: [{groups}], timespan: 10s, condition: {{gte: 1}}}}\n---\ntitle: parent\ncorrelation: {{type: value_sum, rules: [child], group-by: [User], timespan: 10s, condition: {{field: event_count, gte: 1}}}}\n"
        );
        let qualified = qualify(
            &contract,
            &rsigma_parser::parse_sigma_yaml(&source)?,
            &columns,
            backend(),
        )?;
        let (mapped, _) = qualified
            .into_executable()
            .map_err(|report| TestError::Qualification(Box::new(report)))?;
        let mut engine =
            rsigma_eval::CorrelationEngine::new(rsigma_eval::CorrelationConfig::default());
        engine.add_collection(&mapped)?;
        let event = rsigma_eval::JsonEvent::owned(
            json!({"physical_e":"attack","user":"alice","stored_count":"100"}),
        );
        engine.process_event_at(&event, 100);
        let values = engine
            .process_event_at(&event, 101)
            .iter()
            .filter(|hit| hit.header.rule_title == "parent")
            .filter_map(|hit| hit.as_correlation().map(|body| body.aggregated_value))
            .collect::<Vec<_>>();
        assert_eq!(values, [expected], "child groups {groups}");
    }
    Ok(())
}

#[test]
fn event_profile_qualifies_runtime_controls_and_rejects_unknown_behavior() -> TestResult {
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "{RULE}---\ntitle: corr\nrsigma.suppress: 2s\nrsigma.action: reset\ncorrelation: {{type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {{gte: 2}}}}\n"
    ))?;
    let qualified = rsigma_data::qualify_events(&contract(true)?, &rules, &schema(), backend())?;
    assert!(
        qualified.report().is_compatible(),
        "{:?}",
        qualified.report()
    );
    assert!(
        !qualify(&contract(true)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    let mut invalid = rules;
    invalid.correlations[0]
        .custom_attributes
        .insert("rsigma.unknown".into(), serde_json::from_str("\"x\"")?);
    assert!(
        !rsigma_data::qualify_events(&contract(true)?, &invalid, &schema(), backend())?
            .report()
            .is_compatible()
    );
    Ok(())
}

#[test]
fn retention_qualification_distinguishes_child_input_from_root_output() -> TestResult {
    let child = "---\ntitle: child\nname: child\nrsigma.max_group_entries: '2'\ncorrelation: {type: event_count, rules: [a], group-by: [User], timespan: 10s, condition: {gte: 1}}\n";
    let root = "---\ntitle: corr\ncorrelation: {type: event_count, rules: [child], group-by: [User], timespan: 10s, condition: {gte: 1}}\n";
    let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{child}{root}"))?;
    assert!(
        qualify(&contract(true)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    let capped = root.replace("title: corr", "title: corr\nrsigma.max_group_entries: '1'");
    let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{child}{capped}"))?;
    assert!(
        !qualify(&contract(true)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    assert!(
        rsigma_data::qualify_events(&contract(true)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    let invalid = capped.replace("'1'", "'bad'");
    let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{child}{invalid}"))?;
    assert!(
        !rsigma_data::qualify_events(&contract(true)?, &rules, &schema(), backend())?
            .report()
            .is_compatible()
    );
    Ok(())
}

#[test]
fn display_qualification_requires_bound_original_text_and_event_output() -> TestResult {
    let raw = format!(
        "{RULE}---\ntitle: root\nrsigma.correlation_event_mode: full\nrsigma.max_correlation_events: '2'\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&raw)?;
    let mut columns = schema();
    columns.insert("original".into(), "String".into());
    let mut b = backend();
    b.correlation_event_field = Some("original".into());
    let qualified = rsigma_data::qualify_events(&contract(false)?, &rules, &columns, b.clone())?;
    assert!(
        qualified.report().is_compatible(),
        "{:?}",
        qualified.report()
    );
    assert!(
        !qualify(&contract(false)?, &rules, &columns, b.clone())?
            .report()
            .is_compatible()
    );
    for bad in [None, Some("JSON"), Some("Nullable(String)")] {
        let mut columns = columns.clone();
        if let Some(ty) = bad {
            columns.insert("original".into(), ty.into());
        } else {
            columns.remove("original");
        }
        assert!(
            !rsigma_data::qualify_events(&contract(false)?, &rules, &columns, b.clone())?
                .report()
                .is_compatible()
        );
    }
    Ok(())
}

#[test]
fn timestamp_qualification_refuses_preconfigured_policy_drift() -> TestResult {
    use rsigma_convert::backends::clickhouse::{CorrelationClock, TimestampFallback};
    let rules = rsigma_parser::parse_sigma_yaml(&format!("rsigma.timestamp_field: E\n{RULE}"))?;
    let altered =
        rsigma_parser::parse_sigma_yaml(&format!("rsigma.timestamp_field: User\n{RULE}"))?;
    let mut b = backend();
    b.timestamp_clock = CorrelationClock::from_collection(&altered, TimestampFallback::Evaluation)?;
    assert!(qualify(&contract(true)?, &rules, &schema(), b).is_err());
    Ok(())
}

#[test]
fn timestamp_qualification_checks_clock_only_columns_and_recorded_fallback() -> TestResult {
    use rsigma_convert::backends::clickhouse::TimestampFallback;
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: User\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    let mut accepted = Vec::new();
    for case in ["missing", "drift", "recorded_missing", "recorded_type"] {
        let mut columns = schema();
        let mut b = backend();
        match case {
            "missing" => {
                columns.remove("user");
            }
            "drift" => {
                columns.insert("user".into(), "Int64".into());
            }
            "recorded_missing" => {
                b.timestamp_fallback = TimestampFallback::Recorded("absent".into());
            }
            _ => {
                b.timestamp_fallback = TimestampFallback::Recorded("physical_e".into());
            }
        }
        let q = qualify(&contract(false)?, &rules, &columns, b)?;
        if q.report().is_compatible() || q.into_executable().is_ok() {
            accepted.push(case);
        }
    }
    assert!(accepted.is_empty(), "accepted {accepted:?}");
    Ok(())
}

#[test]
fn timestamp_qualification_maps_flat_indexed_paths() -> TestResult {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"clocks","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string","nullable":true},"User":{"path":["User"],"column":"user","type":"string","array":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: User[0]\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    let mut columns = schema();
    columns.insert("user".into(), "Array(String)".into());
    let q = qualify(&contract, &rules, &columns, backend())?;
    assert!(
        q.report().is_compatible(),
        "indexed clock must be qualified: {:?}",
        q.report()
    );
    Ok(())
}
#[test]
fn timestamp_qualification_can_skip_unparseable_array_without_presence_bits() -> TestResult {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"clocks","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string","nullable":true},"User":{"path":["User"],"column":"user","type":"string","array":true,"optional":true,"nullable":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: User\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    let mut columns = schema();
    columns.insert("user".into(), "Array(String)".into());
    let q = qualify(&contract, &rules, &columns, backend())?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    Ok(())
}

#[test]
fn timestamp_indexed_literal_fallback_requires_only_missing_null_information() -> TestResult {
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: User[0]\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    for (nullable, state, accepted) in [
        (true, false, false),
        (true, true, true),
        (false, false, true),
    ] {
        let mut definition = json!({"version":1,"dataset":"clock_paths","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string","nullable":true},"User":{"path":["User"],"column":"user","type":"string","array":true},"User[0]":{"path":["literal"],"column":"user_lit","type":"string","optional":true,"nullable":nullable}}});
        if state {
            definition["version"] = 2.into();
            definition["fields"]["User[0]"]["state_column"] = "user_state".into();
        }
        let contract = Contract::from_json(&serde_json::to_vec(&definition)?)?;
        let mut columns = schema();
        columns.insert("user".into(), "Array(String)".into());
        columns.insert("user_lit".into(), "Nullable(String)".into());
        if state {
            columns.insert("user_state".into(), "UInt8".into());
        }
        let q = qualify(&contract, &rules, &columns, backend())?;
        assert_eq!(
            q.report().is_compatible(),
            accepted,
            "{nullable}/{state}: {:?}",
            q.report()
        );
    }
    Ok(())
}

#[test]
fn timestamp_qualification_required_literal_does_not_require_shadowed_root() -> TestResult {
    let contract = Contract::from_json(br#"{"version":1,"dataset":"clock_paths","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string","nullable":true},"User":{"path":["User"],"column":"unused","type":"string","array":true},"User[0]":{"path":["literal"],"column":"user_lit","type":"int64"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: User[0]\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    let mut columns = schema();
    columns.insert("user_lit".into(), "Int64".into());
    let q = qualify(&contract, &rules, &columns, backend())?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    Ok(())
}

#[test]
fn timestamp_qualification_checks_malformed_path_presence_dependency() -> TestResult {
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "rsigma.timestamp_field: 'T[bad]\\[0\\]'\n{RULE}---\ntitle: count\ncorrelation: {{type: event_count, rules: [a], timespan: 10s, condition: {{gte: 1}}}}"
    ))?;
    for (optional, state, root_column, accepted) in [
        (false, false, false, false),
        (true, false, true, false),
        (true, true, true, true),
    ] {
        let mut definition = json!({"version":1,"dataset":"clock_guard","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"physical_e","type":"string","nullable":true},"T[bad][0]":{"path":["literal"],"column":"clockvalue","type":"int64"},"T":{"path":["T"],"column":"parent","type":"int64","nullable":true,"optional":optional}}});
        if state {
            definition["version"] = 2.into();
            definition["fields"]["T"]["state_column"] = "parent_state".into();
        }
        let contract = Contract::from_json(&serde_json::to_vec(&definition)?)?;
        let mut columns = schema();
        columns.insert("clockvalue".into(), "Int64".into());
        if root_column {
            columns.insert("parent".into(), "Nullable(Int64)".into());
        }
        if state {
            columns.insert("parent_state".into(), "UInt8".into());
        }
        let q = qualify(&contract, &rules, &columns, backend())?;
        assert_eq!(
            q.report().is_compatible(),
            accepted,
            "{optional}/{state}/{root_column}: {:?}",
            q.report()
        );
    }
    Ok(())
}

#[test]
fn checked_numeric_mapping_emits_guarded_specialized_sql() -> TestResult {
    let contract = Contract::from_json(&serde_json::to_vec(
        &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"Value":{"path":["value"],"column":"a.b","type":"int64","nullable":true}}}),
    )?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: numeric\nlogsource: {category: test}\ndetection:\n  s: {Value|gte: 4}\n  condition: s\n",
    )?;
    let columns = BTreeMap::from([("a.b".into(), "Nullable(Int64)".into())]);
    let (mapped, backend) = qualify(&contract, &rules, &columns, ClickHouseBackend::new())?
        .into_executable()
        .map_err(|r| TestError::Qualification(Box::new(r)))?;
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    let sql = output
        .queries
        .first()
        .and_then(|q| q.queries.first())
        .ok_or(TestError::Missing("numeric query"))?;
    assert!(
        !sql.contains("__rsigma_parse_"),
        "qualified mapping retains generic parsing: {sql}"
    );
    assert!(sql.contains("numeric source schema changed") && sql.contains("`a.b`"));
    let wrong = BTreeMap::from([("a.b".into(), "Float64".into())]);
    assert!(
        qualify(&contract, &rules, &wrong, ClickHouseBackend::new())?
            .into_executable()
            .is_err()
    );
    Ok(())
}

#[test]
fn conflicting_prebound_numeric_schema_is_rejected() -> TestResult {
    let contract = Contract::from_json(&serde_json::to_vec(
        &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"Value":{"path":["value"],"column":"Value","type":"int64"}}}),
    )?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: numeric\nlogsource: {category: test}\ndetection:\n  s: {Value|gte: 4}\n  condition: s\n",
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.set_numeric_schema(&BTreeMap::from([("Value".into(), "Float64".into())]));
    assert!(
        qualify(
            &contract,
            &rules,
            &BTreeMap::from([("Value".into(), "Int64".into())]),
            backend
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn conflicting_prebound_scalar_schema_is_rejected() -> TestResult {
    let contract = Contract::from_json(&serde_json::to_vec(
        &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"Value":{"path":["value"],"column":"Value","type":"string"}}}),
    )?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: scalar\nlogsource: {category: test}\ndetection:\n  s: {Value: test}\n  condition: s\n",
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.set_scalar_schema(&BTreeMap::from([("Value".into(), "Int64".into())]));
    assert!(matches!(
        qualify(
            &contract,
            &rules,
            &BTreeMap::from([("Value".into(), "String".into())]),
            backend
        ),
        Err(rsigma_data::Error::ScalarSchema(_))
    ));
    Ok(())
}

#[test]
fn distinct_estimate_policy_is_qualified_without_losing_provenance() -> TestResult {
    use rsigma_convert::backends::clickhouse::DistinctMode;
    let yaml = format!(
        "{RULE}---\ntitle: distinct\nname: distinct\ncorrelation: {{type: value_count, rules: [a], timespan: 10s, condition: {{field: User, gte: 1}}}}\n---\ntitle: parent\ncorrelation: {{type: event_count, rules: [distinct], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    for mode in [DistinctMode::Hll, DistinctMode::Exact] {
        let mut backend = backend();
        backend.distinct_mode = mode;
        let q = qualify(
            &contract(false)?,
            &rsigma_parser::parse_sigma_yaml(&yaml)?,
            &schema(),
            backend,
        )?;
        assert!(q.report().is_compatible(), "{:?}", q.report());
        assert_eq!(q.report().version, if mode.is_exact() { 1 } else { 2 });
        for row in &q.report().rules {
            assert_eq!(
                row.distinct_mode,
                if row.rule == "distinct" || row.rule == "parent" {
                    mode
                } else {
                    DistinctMode::Exact
                }
            );
        }
        let (mapped, backend) = q
            .into_executable()
            .map_err(|r| TestError::Qualification(Box::new(r)))?;
        assert_eq!(backend.distinct_mode, mode);
        let result = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
        assert!(result.errors.is_empty());
        assert_eq!(
            result
                .queries
                .iter()
                .filter(|q| !q.warnings.is_empty())
                .count(),
            if mode.is_exact() { 0 } else { 1 }
        );
    }
    Ok(())
}

#[test]
fn same_titles_do_not_transfer_estimate_provenance() -> TestResult {
    use rsigma_convert::backends::clickhouse::DistinctMode;
    let yaml = format!(
        "{RULE}---\ntitle: shared\nname: distinct\ncorrelation: {{type: value_count, rules: [a], timespan: 10s, condition: {{field: User, gte: 1}}}}\n---\ntitle: shared\nname: independent\nlogsource: {{category: test}}\ndetection: {{s: {{E: attack}}, condition: s}}\n"
    );
    let mut estimate = backend();
    estimate.distinct_mode = DistinctMode::Hll;
    let q = qualify(
        &contract(false)?,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &schema(),
        estimate,
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    assert!(
        q.report()
            .rules
            .iter()
            .any(|row| { row.rule == "distinct" && row.distinct_mode == DistinctMode::Hll })
    );
    let independent = q
        .report()
        .rules
        .iter()
        .find(|r| r.rule == "independent")
        .ok_or(TestError::Missing("independent rule"))?;
    assert_eq!(independent.distinct_mode, DistinctMode::Exact);
    Ok(())
}
