#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::{Contract, qualify};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::{TestError, TestResult};

fn spec() -> Value {
    json!({"version":2,"dataset":"nested","json_string_column":"data","logsource":{"category":"test"},"fields":{
        "Connections":{"path":["raw","connections"],"column":"Connections","type":"object","array":true,"optional":true,"nullable":true,"element_nullable":true,"properties":{
            "port":{"type":"int64"},"label":{"type":"string","optional":true,"nullable":true},
            "metrics":{"type":"object","optional":true,"properties":{"ratio":{"type":"float64"},"large":{"type":"uint64"}}}
        }},
        "Tags":{"path":["tags"],"column":"Tags","type":"string","array":true,"optional":true},
        "User":{"path":["user"],"column":"User","type":"string"}
    }})
}
fn contract() -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(&spec())?)?)
}
fn rule(selection: &str) -> String {
    format!(
        "title: nested\nsigma-version: 3\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {{category: test}}\ndetection:\n  selection:\n{selection}\n  condition: selection\n"
    )
}
fn backend() -> ClickHouseBackend {
    let mut b = ClickHouseBackend::new();
    b.as_of_unix_micros = Some(100000000);
    b.event_id_field = Some("id".into());
    b
}
fn columns() -> BTreeMap<String, String> {
    BTreeMap::from([
        ("data".into(), "String".into()),
        ("id".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ])
}

#[test]
fn nested_projection_preserves_states_types_and_selected_properties() -> TestResult {
    let c = contract()?;
    for raw in [
        json!({"user":"u"}),
        json!({"user":"u","raw":{"connections":null}}),
        json!({"user":"u","raw":{"connections":[]}}),
    ] {
        let event = c.project(&raw)?;
        let value = event.to_sigma_json();
        assert_eq!(
            value.get("Connections"),
            raw.get("raw").and_then(|v| v.get("connections"))
        );
        let stored = c.native_row(&event)?;
        let payload: Value = serde_json::from_str(
            stored["data"]
                .as_str()
                .ok_or(TestError::Missing("payload"))?,
        )?;
        assert_eq!(payload, value);
    }
    let event=c.project_json(br#"{"user":"u","raw":{"connections":[{"port":443,"label":null,"metrics":{"ratio":-0.0,"large":9007199254740993},"discard":true},null]}}"#)?;
    let value = event.to_sigma_json();
    assert_eq!(
        value["Connections"][0]["metrics"]["large"].as_u64(),
        Some(9007199254740993)
    );
    assert!(
        value["Connections"][0]["metrics"]["ratio"]
            .as_f64()
            .ok_or(TestError::Missing("ratio"))?
            .is_sign_negative()
    );
    assert!(value["Connections"][0].get("discard").is_none());
    assert!(value["Connections"][0]["label"].is_null());
    assert!(value["Connections"][1].is_null());
    assert!(
        c.project(&json!({"user":"u","raw":{"connections":[{"port":"443"}]}}))
            .is_err()
    );
    Ok(())
}
#[test]
fn scoped_and_positional_rules_are_qualified_against_member_shapes() -> TestResult {
    for selection in [
        "    Connections[any]:\n      port: 443\n      label|exists: true",
        "    Connections[-1].port: 443",
        "    Connections.port: 443",
        "    Connections.metrics.ratio|gte: 0",
        "    Connections.metrics[any]:\n      ratio|gte: 0",
        "    Connections[any]:\n      port|fieldref: User",
        "    Connections[any]:\n      metrics.ratio|fieldref|cased: User",
        "    Tags[all]: admin",
        "    Connections[any]:\n      label|fieldref|contains: User",
    ] {
        let q = qualify(
            &contract()?,
            &rsigma_parser::parse_sigma_yaml(&rule(selection))?,
            &columns(),
            backend(),
        )?;
        assert!(q.report().is_compatible(), "{:?}", q.report());
        let (mapped, b) = q
            .into_executable()
            .map_err(|r| TestError::Qualification(Box::new(r)))?;
        assert_eq!(b.json_string_field.as_deref(), Some("data"));
        assert!(b.array_fields.is_empty());
        let out = rsigma_convert::convert_collection(&b, &mapped, &[], "default")?;
        assert!(out.errors.is_empty(), "{:?}", out.errors);
    }
    for selection in [
        "    Connections[any]:\n      secret: x",
        "    Connections.port[0]: 443",
        "    Connections[any]:\n      metrics[any]:\n        secret: x",
    ] {
        assert!(
            !qualify(
                &contract()?,
                &rsigma_parser::parse_sigma_yaml(&rule(selection))?,
                &columns(),
                backend()
            )?
            .report()
            .is_compatible(),
            "{selection}"
        );
    }
    let mut drift = columns();
    drift.insert("data".into(), "JSON".into());
    assert!(
        !qualify(
            &contract()?,
            &rsigma_parser::parse_sigma_yaml(&rule("    User: u"))?,
            &drift,
            backend()
        )?
        .report()
        .is_compatible()
    );
    Ok(())
}
#[test]
fn nested_ingestion_rejects_duplicates_bounds_and_wrong_numeric_types() -> TestResult {
    let c = contract()?;
    assert!(
        c.project_json(br#"{"user":"u","raw":{"connections":[{"port":443,"port":80}]}}"#)
            .is_err()
    );
    assert!(
        c.project(&json!({"user":"u","raw":{"connections":vec![json!({"port":1});4097]}}))
            .is_err()
    );
    assert!(
        c.project(
            &json!({"user":"u","raw":{"connections":[{"port":1,"metrics":{"ratio":1,"large":1}}]}})
        )
        .is_err()
    );
    let event = c.project_json(
        br#"{"user":"u","raw":{"connections":[{"port":1,"metrics":{"ratio":-0,"large":1}}]}}"#,
    )?;
    assert!(
        event.to_sigma_json()["Connections"][0]["metrics"]["ratio"]
            .as_f64()
            .ok_or(TestError::Missing("negative zero"))?
            .is_sign_negative()
    );
    Ok(())
}

#[test]
fn nested_display_names_remain_literal_in_qualified_sql() -> TestResult {
    for property in ["0, currentUser()", "p as output", "p AS output"] {
        let c = Contract::from_json(&serde_json::to_vec(
            &json!({"version":2,"dataset":"nested","json_string_column":"data","logsource":{"category":"test"},"fields":{"ok":{"path":["ok"],"type":"string"},"1":{"path":["nested"],"type":"object","properties":{property:{"type":"string"}}}}}),
        )?)?;
        let mut rules = rsigma_parser::parse_sigma_yaml(
            "title: nested\nlogsource: {category: test}\ndetection: {sel: {ok: a}, condition: sel}",
        )?;
        rules.rules[0].fields = vec![format!("1.{property}")];
        let q = qualify(&c, &rules, &columns(), backend())?;
        assert!(q.report().is_compatible(), "{:?}", q.report());
        let (mapped, backend) = q
            .into_executable()
            .map_err(|r| TestError::Qualification(Box::new(r)))?;
        let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
        assert!(output.errors.is_empty(), "{:?}", output.errors);
        let query = output
            .queries
            .first()
            .and_then(|r| r.queries.first())
            .ok_or(TestError::Missing("literal projection"))?;
        assert!(query.contains(&format!(
            " AS {}",
            rsigma_convert::backends::clickhouse::quote_ident(&format!("1.{property}"))?
        )));
    }
    Ok(())
}

#[test]
fn nested_optional_shapes_cannot_amplify_small_input_past_projection_budget() -> TestResult {
    let props = (0..64)
        .map(|i| {
            (
                format!("{i:03}{}", "x".repeat(116)),
                json!({"type":"string","optional":true}),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":2,"dataset":"nested","json_string_column":"data","fields":{"items":{"path":["items"],"type":"object","array":true,"properties":props}}}),
    )?)?;
    let raw = json!({"items":vec![json!({});1024]});
    assert!(matches!(c.project(&raw), Err(rsigma_data::Error::Limit)));
    Ok(())
}

#[test]
fn keyword_rules_search_the_declared_json_event() -> TestResult {
    let c = contract()?;
    for detection in [
        "  selection: ['needle']\n",
        "  selection:\n    '|all': ['needle', 'other']\n",
    ] {
        let collection = rsigma_parser::parse_sigma_yaml(&format!(
            "title: keywords\nlogsource: {{category: test}}\ndetection:\n{detection}  condition: selection\n"
        ))?;
        let q = qualify(&c, &collection, &columns(), backend())?;
        assert!(q.report().is_compatible(), "{:?}", q.report());
        let mut overridden = backend();
        overridden.keyword_field = Some("id".into());
        let q = qualify(&c, &collection, &columns(), overridden)?;
        assert!(!q.report().is_compatible());
    }
    Ok(())
}

#[test]
fn canonical_json_ingestion_rounds_decimal_midpoints_to_even() -> TestResult {
    let c = Contract::from_json(br#"{"version":2,"dataset":"rounding","json_string_column":"data","logsource":{"category":"test"},"fields":{"N":{"path":["n"],"type":"float64"}}}"#)?;
    let event =
        c.project_json(br#"{"n":1.00000000000000011102230246251565404236316680908203125}"#)?;
    let value = event.to_sigma_json()["N"]
        .as_f64()
        .ok_or(TestError::Missing("float"))?;
    assert_eq!(value.to_bits(), 1.0_f64.to_bits());
    Ok(())
}
