#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::Contract;
use serde_json::{Value, json};
use support::{TestError, TestResult};

fn definition(tagged: bool) -> Value {
    let mut spec = json!({"version":2,"dataset":"tuples","json_string_column":"data","logsource":{"category":"test"},"fields":{
        "Pair":{"path":["pair"],"type":"tuple","optional":true,"nullable":true,"elements":[{"type":"string"},{"type":"int64","nullable":true},{"type":"object","properties":{"x":{"type":"string"}}},{"type":"array","items":{"type":"tuple","elements":[{"type":"uint64"},{"type":"float64"}]}}]},
        "Empty":{"path":["empty"],"type":"tuple","elements":[]}
    }});
    if tagged {
        spec["version"] = 3.into();
        if let Some(map) = spec.as_object_mut() {
            map.remove("json_string_column");
        }
        spec["tagged_json_column"] = "data".into();
    }
    spec
}
fn contract(tagged: bool) -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(&definition(
        tagged,
    ))?)?)
}
#[test]
fn tuple_projection_preserves_positions_types_and_presence() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged)?;
        for value in [
            None,
            Some(json!(null)),
            Some(json!(["alpha",null,{"x":"ok"},[[u64::MAX,-0.0]]])),
        ] {
            let mut event = json!({"empty":[]});
            if let Some(value) = value.clone() {
                event["pair"] = value;
            }
            let projected = c.project(&event)?;
            let logical = projected.to_sigma_json();
            assert_eq!(logical.get("Pair"), value.as_ref());
            assert_eq!(logical["Empty"], json!([]));
            if let Some(n) = logical.pointer("/Pair/3/0/1").and_then(Value::as_f64) {
                assert_eq!(n.to_bits(), (-0.0_f64).to_bits());
            }
            c.native_row(&projected)?;
        }
        for pair in [
            json!([]),
            json!(["a",1,{"x":"ok"}]),
            json!(["a",1,{"x":"ok"},[],false]),
            json!([7,1,{"x":"ok"},[]]),
            json!(["a","1",{"x":"ok"},[]]),
            json!(["a",1,{"x":"ok"},[[1,2]]]),
        ] {
            assert!(
                matches!(
                    c.project(&json!({"pair":pair,"empty":[]})),
                    Err(rsigma_data::Error::Value { .. })
                ),
                "{pair}"
            );
        }
    }
    Ok(())
}
#[test]
fn tuple_schema_rejects_conflicting_shapes_and_bounds_arity() -> TestResult {
    for shape in [
        json!({"type":"tuple","array":true}),
        json!({"type":"tuple","scalar_or_array":true}),
        json!({"type":"tuple","items":{"type":"int64"}}),
        json!({"type":"tuple","elements":[{"type":"string","optional":true}]}),
        json!({"type":"string","elements":[{"type":"int64"}]}),
    ] {
        let mut spec = definition(false);
        spec["fields"]["Pair"] = shape;
        spec["fields"]["Pair"]["path"] = json!(["pair"]);
        assert!(Contract::from_json(&serde_json::to_vec(&spec)?).is_err());
    }
    let mut spec = definition(false);
    spec["fields"]["Pair"]["elements"] = json!(vec![json!({"type":"int64"}); 65]);
    assert!(matches!(
        Contract::from_json(&serde_json::to_vec(&spec)?),
        Err(rsigma_data::Error::Limit)
    ));
    Ok(())
}
#[test]
fn tuple_indices_and_heterogeneous_scopes_are_qualified() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged)?;
        for selection in [
            "Pair[0]: alpha",
            "Pair[-2].x: ok",
            "Pair[3][0][-2]: 18446744073709551615",
            "Pair[9]|exists: false",
            "Pair[-9].x|exists: false",
            "Pair.x: ok",
            "Pair[any]: {x: ok}",
            "Empty[0]|exists: false",
        ] {
            let rules = rsigma_parser::parse_sigma_yaml(&format!(
                "title: tuple\nid: 11111111-1111-4111-8111-111111111111\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            ))?;
            assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
            let q = rsigma_data::qualify(
                &c,
                &rules,
                &std::collections::BTreeMap::from([(
                    "data".into(),
                    if tagged { "JSON" } else { "String" }.into(),
                )]),
                rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
            )?;
            assert!(q.report().is_compatible(), "{selection}: {:?}", q.report());
        }
    }
    Ok(())
}

fn execute_rows(
    c: &Contract,
    yaml: &str,
    rows: &[Value],
    physical: &str,
    target: &str,
    select: &str,
) -> TestResult<String> {
    use rsigma_convert::backends::clickhouse::{ClickHouseBackend, str_literal};
    let parsed = rsigma_parser::parse_sigma_yaml(yaml)?;
    assert!(parsed.diagnostics.is_empty(), "{:?}", parsed.diagnostics);
    let columns = std::collections::BTreeMap::from([
        ("data".into(), physical.into()),
        ("id".into(), "UInt64".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(19_000_000);
    backend.event_id_field = Some("id".into());
    let (mapped, mut backend) = rsigma_data::qualify(c, &parsed, &columns, backend)?
        .into_executable()
        .map_err(|r| TestError::Qualification(Box::new(r)))?;
    let settings = backend.take_query_settings()?;
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    let query = output
        .queries
        .iter()
        .find(|q| q.rule_title == target)
        .and_then(|q| q.queries.first())
        .ok_or(TestError::Missing("query"))?;
    let mut sql = format!(
        "CREATE TABLE security_events(id UInt64,timestamp DateTime64(6,'UTC'),data {physical}) ENGINE=Memory;"
    );
    for (id, row) in rows.iter().enumerate() {
        let body = match row["data"].as_str() {
            Some(text) => text.to_owned(),
            None => serde_json::to_string(&row["data"])?,
        };
        sql.push_str(&format!("INSERT INTO security_events VALUES ({id},fromUnixTimestamp64Micro(toInt64(8000000+{id}*1000000)),CAST({} AS {physical}));",str_literal(&body)));
    }
    for (name, value) in settings {
        sql.push_str(&format!("SET {name}={};", str_literal(&value)));
    }
    sql.push_str(&format!(
        "SELECT {select} FROM ({query}) ORDER BY 1 FORMAT TSV;"
    ));
    support::execute(&sql)
}

fn events() -> Vec<Value> {
    vec![
        json!({"pair":["alpha",null,{"x":"ok"},[[u64::MAX,-0.0]]],"empty":[]}),
        json!({"pair":["beta",7,{"x":"no"},[[1,2.0]]],"empty":[]}),
        json!({"pair":null,"empty":[]}),
        json!({"empty":[]}),
    ]
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn tuple_rules_and_count_match_evaluator_on_all_carriers() -> TestResult {
    for (tagged, physical) in [(false, "String"), (true, "String"), (true, "JSON")] {
        let c = contract(tagged)?;
        let projected = events()
            .iter()
            .map(|v| c.project(v))
            .collect::<Result<Vec<_>, _>>()?;
        let rows = projected
            .iter()
            .map(|v| c.native_row(v))
            .collect::<Result<Vec<_>, _>>()?;
        for (selection, expected) in [
            ("Pair[0]: alpha", "0\n"),
            ("Pair[-2].x: ok", "0\n"),
            ("Pair[3][0][-2]|gt: 7", "0\n"),
            ("Pair[9]|exists: false", "0\n1\n2\n3\n"),
            ("Pair[-9223372036854775808].x|exists: false", "0\n1\n2\n3\n"),
            ("Pair.x: ok", "0\n"),
            ("Pair[any]: {x: ok}", "0\n"),
            ("Pair[0]|fieldref: Pair[-2].x", ""),
            ("Empty[0]|exists: false", "0\n1\n2\n3\n"),
            ("Pair|exists: false", "3\n"),
        ] {
            let yaml = format!(
                "title: tuple\nname: tuple\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            );
            let parsed = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let mut engine = rsigma_eval::Engine::new();
            engine.add_collection(&parsed)?;
            let mut actual = String::new();
            for (id, event) in projected.iter().enumerate() {
                if !engine
                    .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                    .is_empty()
                {
                    actual.push_str(&format!("{id}\n"));
                }
            }
            assert_eq!(actual, expected, "oracle {selection}");
            assert_eq!(
                execute_rows(&c, &yaml, &rows, physical, "tuple", "id")?,
                expected,
                "{physical}/{tagged}/{selection}"
            );
        }
        let yaml = "title: tuple\nname: tuple\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {'Pair[0]': alpha}, condition: s}\n---\ntitle: count\ncorrelation: {type: event_count, rules: [tuple], window: tumbling, timespan: 10s, condition: {gte: 1}}";
        assert_eq!(
            execute_rows(&c, yaml, &rows, physical, "count", "event_count")?,
            "1\n"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn tuple_sql_ingestion_preserves_values_and_rejects_invalid_positions() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    for tagged in [false, true] {
        let c = contract(tagged)?;
        let p = c.sql_projection("raw")?;
        let query = |raw: &Value| {
            format!(
                "SELECT tupleElement(projected,1) AS data FROM (SELECT {} AS projected FROM (SELECT {} AS raw)) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
                p.expression(),
                str_literal(&raw.to_string())
            )
        };
        for event in events() {
            let result: Value = serde_json::from_str(support::execute(&query(&event))?.trim())?;
            let expected = c.native_row(&c.project(&event)?)?;
            if tagged {
                assert_eq!(
                    serde_json::from_str::<Value>(
                        result["data"]
                            .as_str()
                            .ok_or(TestError::Missing("payload"))?
                    )?,
                    expected["data"]
                );
            } else {
                assert_eq!(result, expected);
            }
        }
        for pair in [
            json!([]),
            json!(["a",1,{"x":"ok"}]),
            json!(["a",1,{"x":"ok"},[],false]),
            json!([7,1,{"x":"ok"},[]]),
            json!(["a","1",{"x":"ok"},[]]),
            json!(["a",1,{"x":"ok"},[[1,2]]]),
            json!([null,1,{"x":"ok"},[]]),
        ] {
            let raw = json!({"pair":pair,"empty":[]});
            assert!(matches!(
                c.project(&raw),
                Err(rsigma_data::Error::Value { .. })
            ));
            assert!(
                matches!(
                    support::execute(&query(&raw)),
                    Err(TestError::Engine { .. })
                ),
                "{tagged}: {pair}"
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn tuple_decoder_rejects_wrong_arity_type_and_missing_position() -> TestResult {
    let c = contract(true)?;
    let valid = c.native_row(&c.project(&events()[0])?)?;
    let yaml = "title: tuple\nlogsource: {category: test}\ndetection: {s: {Empty|exists: true}, condition: s}";
    for physical in ["String", "JSON"] {
        for (pointer, value) in [
            ("/data/o/k50616972/a", json!([])),
            ("/data/o/k50616972/a/0/t", json!(3)),
            ("/data/o/k50616972/a/1/t", json!(0)),
            ("/data/o/k456d707479/a", json!([{"t":1}])),
        ] {
            let mut row = valid.clone();
            *row.pointer_mut(pointer)
                .ok_or(TestError::Missing("corruption path"))? = value;
            assert!(
                matches!(
                    execute_rows(&c, yaml, &[row], physical, "tuple", "id"),
                    Err(TestError::Engine { .. })
                ),
                "{physical}: {pointer}"
            );
        }
    }
    Ok(())
}

#[test]
fn tuple_descriptors_and_flat_profiles_enforce_shape_boundaries() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonError, TaggedJsonSchema};
    for shape in [
        json!({"type":"tuple","elements":[{"type":"string","optional":true}]}),
        json!({"type":"tuple","array":true}),
        json!({"type":"tuple","scalar_or_array":true}),
        json!({"type":"tuple","element_nullable":true}),
        json!({"type":"tuple","items":{"type":"string"}}),
        json!({"type":"string","elements":[{"type":"int64"}]}),
    ] {
        assert!(matches!(
            TaggedJsonSchema::from_json(&serde_json::to_vec(
                &json!({"contract_id":"a".repeat(64),"fields":{"X":shape}})
            )?),
            Err(TaggedJsonError::Schema)
        ));
    }
    for shape in [
        json!({"type":"tuple","elements":[]}),
        json!({"type":"string","elements":[{"type":"int64"}]}),
    ] {
        let mut spec = json!({"version":1,"dataset":"flat","fields":{"X":shape}});
        spec["fields"]["X"]["path"] = json!(["x"]);
        spec["fields"]["X"]["column"] = json!("x");
        assert!(matches!(
            Contract::from_json(&serde_json::to_vec(&spec)?),
            Err(rsigma_data::Error::Contract)
        ));
    }
    Ok(())
}

#[test]
fn heterogeneous_scopes_resolve_literal_precedence_per_position() -> TestResult {
    let mut spec = definition(false);
    spec["fields"]["Pair"]["elements"] = json!([
        {"type":"object","properties":{"x.y":{"type":"object"}}},
        {"type":"object","properties":{"x":{"type":"object","properties":{"y":{"type":"string"}}}}}
    ]);
    let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: tuple\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  s:\n    Pair[any]: {'x.y': ok}\n  condition: s\n",
    )?;
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &std::collections::BTreeMap::from([("data".into(), "String".into())]),
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    Ok(())
}

#[test]
fn arrays_of_object_only_tuples_require_object_scopes() -> TestResult {
    let mut spec = definition(false);
    spec["fields"]["Pair"] = json!({"path":["pair"],"type":"array","items":{"type":"tuple","elements":[{"type":"object"}]}});
    let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: tuple\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {Pair: ok}, condition: s}",
    )?;
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &std::collections::BTreeMap::from([("data".into(), "String".into())]),
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    assert!(!q.report().is_compatible());
    Ok(())
}

#[test]
fn optional_literal_key_with_known_absent_fallback_is_qualified() -> TestResult {
    let mut spec = definition(false);
    spec["fields"]["Pair[9]"] = json!({"path":["literal"],"type":"string","optional":true});
    let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: tuple\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {'Pair[9]': ok}, condition: s}",
    )?;
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &std::collections::BTreeMap::from([("data".into(), "String".into())]),
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    assert!(q.report().is_compatible(), "{:?}", q.report());
    Ok(())
}

#[test]
fn literal_index_path_cannot_bypass_operation_limit() -> TestResult {
    let name = format!("T{}", "[0]".repeat(33));
    let mut spec = definition(false);
    spec["fields"][&name] = json!({"path":["value"],"type":"string"});
    let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let rules = rsigma_parser::parse_sigma_yaml(&format!(
        "title: tuple\nsigma-version: 3\nlogsource: {{category: test}}\ndetection: {{s: {{'{name}': ok}}, condition: s}}"
    ))?;
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &std::collections::BTreeMap::from([("data".into(), "String".into())]),
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    assert!(!q.report().is_compatible());
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn tuple_literal_and_navigated_alternatives_match_evaluator() -> TestResult {
    for (tagged, physical) in [(false, "String"), (true, "String"), (true, "JSON")] {
        let mut spec = definition(tagged);
        spec["fields"]["Pair"]["elements"] = json!([
            {"type":"object","properties":{"x.y":{"type":"object"}}},
            {"type":"object","properties":{"x":{"type":"object","properties":{"y":{"type":"string"}}}}}
        ]);
        spec["fields"]["Pair[9]"] = json!({"path":["literal"],"type":"string","optional":true});
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let events = [
            json!({"pair":[{"x.y":{}},{"x":{"y":"ok"}}],"literal":"ok","empty":[]}),
            json!({"pair":[{"x.y":{}},{"x":{"y":"no"}}],"empty":[]}),
        ];
        let projected = events
            .iter()
            .map(|e| c.project(e))
            .collect::<Result<Vec<_>, _>>()?;
        let rows = projected
            .iter()
            .map(|e| c.native_row(e))
            .collect::<Result<Vec<_>, _>>()?;
        for selection in ["Pair[any]: {'x.y': ok}", "Pair[9]: ok"] {
            let yaml = format!(
                "title: tuple\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            );
            let parsed = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let mut engine = rsigma_eval::Engine::new();
            engine.add_collection(&parsed)?;
            for (index, event) in projected.iter().enumerate() {
                assert_eq!(
                    !engine
                        .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                        .is_empty(),
                    index == 0
                );
            }
            assert_eq!(
                execute_rows(&c, &yaml, &rows, physical, "tuple", "id")?,
                "0\n",
                "{tagged}/{physical}/{selection}"
            );
        }
    }
    Ok(())
}
