#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::Contract;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use support::{TestError, TestResult};

fn spec() -> Value {
    json!({"version":3,"dataset":"native","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{
        "A":{"path":["a"],"type":"object","array":true,"optional":true,"nullable":true,"element_nullable":true,"properties":{
            "x":{"type":"string","optional":true,"nullable":true}
        }},
        "F":{"path":["f"],"type":"float64"},
        "I":{"path":["i"],"type":"int64"},
        "U":{"path":["u"],"type":"uint64"},
        "B":{"path":["b"],"type":"bool"},
        "a.b":{"path":["dot"],"type":"string"},
        "a%2Eb":{"path":["percent"],"type":"string"}
    }})
}

#[test]
fn native_envelope_preserves_states_types_and_literal_keys() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let event = c.project_json(br#"{"a":[null,{}, {"x":null},{"x":"2026-11-25"}],"f":-0.0,"i":9007199254740993,"u":18446744073709551615,"b":false,"dot":"one","percent":"two"}"#)?;
    let row = c.native_row(&event)?;
    assert_eq!(
        row,
        json!({"payload":{"v":1,"c":c.id(),"o":{
            "k41":{"t":7,"a":[{"t":1},{"t":6,"o":{"k78":{"t":0}}},{"t":6,"o":{"k78":{"t":1}}},{"t":6,"o":{"k78":{"t":2,"s":"s:2026-11-25"}}}]},
        "k46":{"t":5,"f":9223372036854775808_u64},"k49":{"t":3,"i":9007199254740993_i64},
            "k55":{"t":4,"u":u64::MAX},"k42":{"t":8,"b":false},
            "k612e62":{"t":2,"s":"s:one"},"k6125324562":{"t":2,"s":"s:two"}
        }}})
    );
    let negative_zero = row["payload"]["o"]["k46"]["f"]
        .as_u64()
        .ok_or(TestError::Missing("float bits"))?;
    assert_eq!(negative_zero, (-0.0_f64).to_bits());
    for (a, expected) in [
        (None, json!({"t":0})),
        (Some(Value::Null), json!({"t":1})),
        (Some(json!([])), json!({"t":7,"a":[]})),
    ] {
        let mut input = json!({"f":1.0,"i":1,"u":1,"b":true,"dot":"x","percent":"y"});
        if let Some(a) = a {
            input["a"] = a;
        }
        assert_eq!(
            c.native_row(&c.project(&input)?)?["payload"]["o"]["k41"],
            expected
        );
    }
    Ok(())
}

#[test]
fn native_contract_is_explicit_and_rejects_mixed_storage() -> TestResult {
    Contract::from_json(&serde_json::to_vec(&spec())?)?;
    for change in [
        json!({"version":1}),
        json!({"version":2}),
        json!({"tagged_json_column":""}),
        json!({"json_string_column":"raw"}),
    ] {
        let mut value = spec();
        for (key, v) in change.as_object().ok_or(TestError::Missing("change"))? {
            value[key] = v.clone();
        }
        assert!(Contract::from_json(&serde_json::to_vec(&value)?).is_err());
    }
    for change in [
        json!({"state_column":"state"}),
        json!({"column":"different"}),
    ] {
        let mut value = spec();
        for (key, v) in change
            .as_object()
            .ok_or(TestError::Missing("field change"))?
        {
            value["fields"]["F"][key] = v.clone();
        }
        assert!(Contract::from_json(&serde_json::to_vec(&value)?).is_err());
    }
    let mut value = spec();
    value
        .as_object_mut()
        .ok_or(TestError::Missing("contract"))?
        .remove("tagged_json_column");
    assert!(Contract::from_json(&serde_json::to_vec(&value)?).is_err());
    Ok(())
}

#[test]
fn native_payload_limit_and_contract_identity_are_checked() -> TestResult {
    let spec = json!({"version":3,"dataset":"native","tagged_json_column":"payload","fields":{"S":{"path":["s"],"type":"string"}}});
    let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let mut other = spec;
    other["dataset"] = json!("other");
    let other = Contract::from_json(&serde_json::to_vec(&other)?)?;
    let event = c.project(&json!({"s":"value"}))?;
    assert!(matches!(
        other.native_row(&event),
        Err(rsigma_data::Error::Contract)
    ));
    let event = c.project(&json!({"s":"x".repeat(1_048_576)}))?;
    assert!(matches!(
        c.native_row(&event),
        Err(rsigma_data::Error::Limit)
    ));
    Ok(())
}

#[test]
fn native_contract_qualifies_predicates_with_json_source_metadata() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  selection:\n    F|gte: 0\n    A[any]:\n      x|contains: foo\n  condition: selection\n",
    )?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    assert_eq!(rules.rules.len(), 1);
    let columns = BTreeMap::from([("payload".into(), "JSON".into())]);
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &columns,
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    let (mapped, backend) = q
        .into_executable()
        .map_err(|report| TestError::Qualification(Box::new(report)))?;
    backend
        .validate_schema(columns.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .map_err(rsigma_convert::error::ConvertError::from)?;
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    assert_eq!(output.queries.len(), 1);
    for ty in ["Nullable(String)", "JSON(max_dynamic_paths=1)"] {
        let columns = BTreeMap::from([("payload".into(), ty.into())]);
        assert!(
            !rsigma_data::qualify(
                &c,
                &rules,
                &columns,
                rsigma_convert::backends::clickhouse::ClickHouseBackend::new()
            )?
            .report()
            .is_compatible()
        );
    }
    Ok(())
}

#[test]
fn native_contract_qualifies_iceberg_text_without_changing_identity() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native text\nlogsource: {category: test}\ndetection: {s: ['-0.0'], condition: s}\n",
    )?;
    let columns = BTreeMap::from([("payload".into(), "String".into())]);
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &columns,
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    let (mapped, backend) = q
        .into_executable()
        .map_err(|report| TestError::Qualification(Box::new(report)))?;
    backend
        .validate_schema(columns.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        .map_err(rsigma_convert::error::ConvertError::from)?;
    assert_eq!(
        backend
            .tagged_json
            .as_ref()
            .ok_or(TestError::Missing("decoder"))?
            .contract_id,
        c.id()
    );
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    Ok(())
}

#[test]
fn qualification_refuses_a_conflicting_explicit_text_carrier() -> TestResult {
    use rsigma_convert::backends::clickhouse::{ClickHouseBackend, TaggedJsonStorage};
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native\nlogsource: {category: test}\ndetection: {s: ['-0.0'], condition: s}",
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.tagged_json_storage = TaggedJsonStorage::Text;
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &BTreeMap::from([("payload".into(), "JSON".into())]),
        backend,
    )?;
    assert!(!q.report().is_compatible());
    Ok(())
}

#[path = "tagged_json/engine.rs"]
mod engine;
#[path = "tagged_json/variants.rs"]
mod variants;

#[test]
fn native_shape_keeps_the_declared_maximum_object_depth() -> TestResult {
    let mut shape = json!({"type":"string"});
    for _ in 0..10 {
        shape = json!({"type":"object","properties":{"n":shape}});
    }
    shape["path"] = json!(["e"]);
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":3,"dataset":"native","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"E":shape}}),
    )?)?;
    let rule = rsigma_parser::parse_sigma_yaml(
        "title: depth\nlogsource: {category: test}\ndetection: {s: {E|exists: true}, condition: s}\n",
    )?;
    assert!(rule.diagnostics.is_empty());
    let q = rsigma_data::qualify(
        &c,
        &rule,
        &BTreeMap::from([("payload".into(), "JSON".into())]),
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    Ok(())
}

#[path = "tagged_json/paths.rs"]
mod paths;

#[path = "tagged_json/encode.rs"]
mod encode;
