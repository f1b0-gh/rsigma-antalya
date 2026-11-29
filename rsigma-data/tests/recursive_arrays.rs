#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::Contract;
use serde_json::{Value, json};
use support::{TestError, TestResult};

fn definition(tagged: bool) -> Value {
    let mut spec = json!({"version":2,"dataset":"recursive_arrays","json_string_column":"data","logsource":{"category":"test"},"fields":{
        "Matrix":{"path":["matrix"],"type":"array","optional":true,"nullable":true,"items":{"type":"array","nullable":true,"items":{"type":"number","nullable":true}}},
        "Records":{"path":["records"],"type":"array","items":{"type":"array","items":{"type":"object","properties":{"x":{"type":"int64"},"label":{"type":"string","optional":true,"nullable":true}}}}}
    }});
    if tagged {
        spec["version"] = 3.into();
        if let Some(object) = spec.as_object_mut() {
            object.remove("json_string_column");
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
fn recursive_arrays_preserve_shapes_numeric_categories_and_states() -> TestResult {
    for tagged in [false, true] {
        let contract = contract(tagged)?;
        for matrix in [
            None,
            Some(json!(null)),
            Some(json!([])),
            Some(json!([[], null, [1, null, -0.0, 9007199254740993_u64]])),
        ] {
            let mut raw = json!({"records":[[],[{"x":7,"label":null},{"x":8,"ignored":true}]]});
            if let Some(matrix) = matrix.clone() {
                raw["matrix"] = matrix;
            }
            let event = contract.project(&raw)?;
            let logical = event.to_sigma_json();
            assert_eq!(logical.get("Matrix"), matrix.as_ref());
            assert_eq!(
                logical["Records"],
                json!([[],[{"x":7,"label":null},{"x":8}]])
            );
            if let Some(number) = logical.pointer("/Matrix/2/2").and_then(Value::as_f64) {
                assert_eq!(number.to_bits(), (-0.0_f64).to_bits());
            }
            contract.native_row(&event)?;
        }
        assert!(
            contract
                .project(&json!({"records":[],"matrix":[["1"]]}))
                .is_err()
        );
        assert!(
            contract
                .project(&json!({"records":[],"matrix":[1]}))
                .is_err()
        );
    }
    Ok(())
}
#[test]
fn recursive_array_contracts_reject_invalid_items_and_bound_recursion() -> TestResult {
    for shape in [
        json!({"type":"array"}),
        json!({"type":"array","array":true,"items":{"type":"int64"}}),
        json!({"type":"array","items":{"type":"int64","optional":true}}),
        json!({"type":"int64","items":{"type":"int64"}}),
    ] {
        let mut spec = definition(false);
        spec["fields"]["Matrix"] = shape;
        spec["fields"]["Matrix"]["path"] = json!(["matrix"]);
        assert!(Contract::from_json(&serde_json::to_vec(&spec)?).is_err());
    }
    let mut shape = json!({"type":"int64"});
    for _ in 0..12 {
        shape = json!({"type":"array","items":shape});
    }
    let mut spec = definition(false);
    spec["fields"]["Matrix"] = shape;
    spec["fields"]["Matrix"]["path"] = json!(["matrix"]);
    assert!(matches!(
        Contract::from_json(&serde_json::to_vec(&spec)?),
        Err(rsigma_data::Error::Limit)
    ));
    Ok(())
}
#[test]
fn recursive_array_paths_are_qualified_without_flattening() -> TestResult {
    for tagged in [false, true] {
        let contract = contract(tagged)?;
        for selection in ["Matrix[0][-1]: 7", "Records[1][0].x: 7", "Records.x: 7"] {
            let rules = rsigma_parser::parse_sigma_yaml(&format!(
                "title: nested\nid: 11111111-1111-4111-8111-111111111111\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            ))?;
            assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
            let columns = std::collections::BTreeMap::from([(
                "data".into(),
                if tagged { "JSON" } else { "String" }.into(),
            )]);
            let q = rsigma_data::qualify(
                &contract,
                &rules,
                &columns,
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
        json!({"matrix":[[12,7]],"records":[[],[{"x":7}]]}),
        json!({"matrix":[[],null,[8]],"records":[[{"x":2}]]}),
        json!({"matrix":null,"records":[[],[{"x":7},{"x":8}]]}),
        json!({"records":[]}),
        json!({"matrix":[[13,9]],"records":[[{"x":7}]]}),
    ]
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn recursive_array_rules_match_evaluator_on_all_carriers() -> TestResult {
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
            ("Matrix[0][-1]: 7", "0\n"),
            ("Records[1][0].x: 7", "0\n2\n"),
            ("Records.x: 7", "0\n2\n4\n"),
            ("Records[0][any].x: 7", "4\n"),
        ] {
            let yaml = format!(
                "title: recursive\nname: recursive\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            );
            let parsed = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let mut oracle = rsigma_eval::Engine::new();
            oracle.add_collection(&parsed)?;
            let mut actual = String::new();
            for (id, event) in projected.iter().enumerate() {
                if !oracle
                    .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                    .is_empty()
                {
                    actual.push_str(&format!("{id}\n"));
                }
            }
            assert_eq!(actual, expected, "Rust oracle {selection}");
            assert_eq!(
                execute_rows(&c, &yaml, &rows, physical, "recursive", "id")?,
                expected,
                "{tagged}/{physical}/{selection}"
            );
        }
        // Physical clocks straddle the 10-second boundary (8s/12s); the
        // selected logical clocks (12s/13s) must produce one count of two.
        let yaml = "title: recursive\nname: recursive\nsigma-version: 3\nrsigma.timestamp_field: Matrix[0][0]\nlogsource: {category: test}\ndetection: {s: {'Matrix[0][0]|gte': 10}, condition: s}\n---\ntitle: count\ncorrelation: {type: event_count, rules: [recursive], window: tumbling, timespan: 10s, condition: {gte: 1}}";
        assert_eq!(
            execute_rows(&c, yaml, &rows, physical, "count", "event_count")?,
            "2\n"
        );
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn recursive_array_decoder_rejects_nested_bad_states_and_array_budgets() -> TestResult {
    let c = contract(true)?;
    let valid = c.native_row(&c.project(&events()[0])?)?;
    let yaml = "title: recursive\nlogsource: {category: test}\ndetection: {s: {Records|exists: true}, condition: s}";
    for physical in ["String", "JSON"] {
        for (pointer, value) in [
            ("/data/o/k4d6174726978/a/0/t", json!(0)),
            ("/data/o/k4d6174726978/a/0/a", json!(false)),
            (
                "/data/o/k4d6174726978/a/0/a",
                Value::Array(vec![json!({"t":3,"i":1}); 4097]),
            ),
        ] {
            let mut row = valid.clone();
            *row.pointer_mut(pointer)
                .ok_or(TestError::Missing("corruption path"))? = value;
            assert!(
                matches!(
                    execute_rows(&c, yaml, &[row], physical, "recursive", "id"),
                    Err(TestError::Engine { .. })
                ),
                "corruption accepted: {physical} {pointer}"
            );
        }
    }
    Ok(())
}

#[test]
fn existing_contract_identity_and_wire_shape_remain_stable() -> TestResult {
    let c=Contract::from_json(br#"{"version":1,"dataset":"legacy","fields":{"X":{"path":["x"],"column":"X","type":"int64"}}}"#)?;
    assert_eq!(
        c.id(),
        "491aa31c3563c22d3a0ce1f809514c3f89a286101928124cbd2288c8d1d135ae"
    );
    let wire = serde_json::to_value(&c)?;
    assert!(wire["fields"]["X"].get("items").is_none());
    Ok(())
}

#[test]
fn recursive_array_descriptor_validation_matches_contract_limits() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonError, TaggedJsonSchema};
    for shape in [
        json!({"type":"array"}),
        json!({"type":"array","array":true,"items":{"type":"int64"}}),
        json!({"type":"array","scalar_or_array":true,"items":{"type":"int64"}}),
        json!({"type":"array","element_nullable":true,"items":{"type":"int64"}}),
        json!({"type":"array","items":{"type":"int64","optional":true}}),
        json!({"type":"int64","items":{"type":"int64"}}),
    ] {
        let bytes =
            serde_json::to_vec(&json!({"contract_id":"a".repeat(64),"fields":{"X":shape}}))?;
        assert!(matches!(
            TaggedJsonSchema::from_json(&bytes),
            Err(TaggedJsonError::Schema)
        ));
    }
    let mut shape = json!({"type":"int64"});
    for _ in 0..12 {
        shape = json!({"type":"array","items":shape});
    }
    let bytes = serde_json::to_vec(&json!({"contract_id":"a".repeat(64),"fields":{"X":shape}}))?;
    assert!(matches!(
        TaggedJsonSchema::from_json(&bytes),
        Err(TaggedJsonError::Limit)
    ));
    for tagged in [false, true] {
        let c = contract(tagged)?;
        assert!(matches!(
            c.project(&json!({"records":[],"matrix":[vec![0;4097]]})),
            Err(rsigma_data::Error::Limit)
        ));
    }
    Ok(())
}

fn scoped_definition(tagged: bool) -> Value {
    let mut spec = definition(tagged);
    spec["fields"] = json!({"O":{"path":["o"],"type":"array","items":{"type":"object","properties":{"n":{"type":"array","items":{"type":"object","properties":{"x.y":{"type":"int64"},"x":{"type":"object","optional":true,"properties":{"y":{"type":"int64"}}}}}}}}}});
    spec
}
#[test]
fn recursive_array_review_qualification_preserves_scopes_and_scalar_refusals() -> TestResult {
    for tagged in [false, true] {
        let mut spec = scoped_definition(tagged);
        if let Some(properties) =
            spec["fields"]["O"]["items"]["properties"]["n"]["items"]["properties"].as_object_mut()
        {
            properties.remove("x");
        }
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let columns = std::collections::BTreeMap::from([("data".into(), "String".into())]);
        for (selection, compatible) in [
            ("O.n[any]: {x.y: 7}", true),
            ("O: 7", false),
            ("O|exists: true", true),
            ("O: null", true),
        ] {
            let rules = rsigma_parser::parse_sigma_yaml(&format!(
                "title: recursive\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            ))?;
            assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
            let q = rsigma_data::qualify(
                &c,
                &rules,
                &columns,
                rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
            )?;
            assert_eq!(
                q.report().is_compatible(),
                compatible,
                "{selection}: {:?}",
                q.report()
            );
        }
        spec = scoped_definition(tagged);
        spec["fields"]["O"]["items"]["properties"]["n"]["items"]["properties"]["x.y"]["optional"] =
            true.into();
        let ambiguous = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let rules = rsigma_parser::parse_sigma_yaml(
            "title: ambiguous\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  s:\n    O.n[any]: {x.y: 7}\n  condition: s\n",
        )?;
        assert!(
            !rsigma_data::qualify(
                &ambiguous,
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
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn recursive_array_review_collected_scopes_match_evaluator() -> TestResult {
    let events = [
        json!({"o":[{"n":[{"x.y":7}]}]}),
        json!({"o":[{"n":[{"x.y":7}]},{"n":[{"x.y":7}]}]}),
        json!({"o":[]}),
        json!({"o":[{"n":[{"x.y":8,"x":{"y":7}}]}]}),
        json!({"o":[{"n":[{"x.y":8,"x":{"y":7}}]},{"n":[{"x.y":8,"x":{"y":7}}]}]}),
    ];
    let yaml = "title: recursive\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  s:\n    O.n[any]: {x.y: 7}\n  condition: s\n";
    let parsed = rsigma_parser::parse_sigma_yaml(yaml)?;
    let mut engine = rsigma_eval::Engine::new();
    engine.add_collection(&parsed)?;
    for (tagged, physical) in [(false, "String"), (true, "String"), (true, "JSON")] {
        let c = Contract::from_json(&serde_json::to_vec(&scoped_definition(tagged))?)?;
        let projected = events
            .iter()
            .map(|v| c.project(v))
            .collect::<Result<Vec<_>, _>>()?;
        let logical = projected
            .iter()
            .map(|v| v.to_sigma_json())
            .collect::<Vec<_>>();
        let expected = logical
            .iter()
            .enumerate()
            .filter(|(_, v)| {
                !engine
                    .evaluate(&rsigma_eval::JsonEvent::borrow(v))
                    .is_empty()
            })
            .map(|(i, _)| format!("{i}\n"))
            .collect::<String>();
        assert_eq!(expected, "0\n4\n");
        let rows = projected
            .iter()
            .map(|v| c.native_row(v))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            execute_rows(&c, yaml, &rows, physical, "recursive", "id")?,
            expected
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn recursive_array_sql_ingestion_matches_rust_projection() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    let mut inputs = events();
    inputs.push(json!({"records":[],"matrix":[]}));
    inputs.push(json!({"records":[],"matrix":[[],null,[1,null,-0.0,18446744073709551615_u64]]}));
    for tagged in [false, true] {
        let c = contract(tagged)?;
        let projection = c.sql_projection("original")?;
        let mut sql = "CREATE TABLE raw(id UInt64,original String) ENGINE=Memory;".to_owned();
        for (id, event) in inputs.iter().enumerate() {
            sql.push_str(&format!(
                "INSERT INTO raw VALUES({id},{});",
                str_literal(&event.to_string())
            ));
        }
        sql.push_str(&format!("SELECT tupleElement({},1) AS payload FROM raw ORDER BY id SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow;",projection.expression()));
        let result = support::execute(&sql)?;
        let rows = result
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(rows.len(), inputs.len());
        for (row, event) in rows.iter().zip(&inputs) {
            let actual = serde_json::from_str::<Value>(
                row["payload"]
                    .as_str()
                    .ok_or(TestError::Missing("SQL projected payload"))?,
            )?;
            let expected = c.native_row(&c.project(event)?)?;
            let expected = if tagged {
                expected["data"].clone()
            } else {
                serde_json::from_str(
                    expected["data"]
                        .as_str()
                        .ok_or(TestError::Missing("Rust projected payload"))?,
                )?
            };
            assert_eq!(actual, expected);
        }
        for raw in [
            json!({"records":[],"matrix":7}),
            json!({"records":[],"matrix":[7]}),
            json!({"records":[],"matrix":[["1"]]}),
            json!({"records":[],"matrix":[vec![0;4097]]}),
        ] {
            assert!(c.project(&raw).is_err());
            let sql = format!(
                "SELECT tupleElement({},1) FROM (SELECT {} AS original) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw;",
                projection.expression(),
                str_literal(&raw.to_string())
            );
            match support::execute(&sql) {
                Err(TestError::Engine { .. }) => {}
                Err(e) => return Err(e),
                Ok(_) => {
                    return Err(TestError::Missing(
                        "invalid recursive SQL ingestion accepted",
                    ));
                }
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn recursive_array_sql_ingestion_retains_cumulative_projection_budget() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    for tagged in [false, true] {
        let c = contract(tagged)?;
        let projection = c.sql_projection("original")?;
        for (length, rejected) in [(3500, false), (3700, true)] {
            let raw = json!({"records":[],"matrix":vec![vec![1;7];length]});
            let expected = c.project(&raw).and_then(|event| c.native_row(&event));
            assert_eq!(
                matches!(&expected, Err(rsigma_data::Error::Limit)),
                rejected
            );
            let sql = format!(
                "SELECT length(tupleElement({},1)) FROM (SELECT {} AS original) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSV;",
                projection.expression(),
                str_literal(&raw.to_string())
            );
            let actual = support::execute(&sql);
            if rejected {
                match actual {
                    Err(TestError::Engine { status, stderr }) => {
                        if !stderr.contains("canonical projection budget exceeded") {
                            return Err(TestError::Engine { status, stderr });
                        }
                    }
                    Err(e) => return Err(e),
                    Ok(_) => return Err(TestError::Missing("recursive cumulative budget bypass")),
                }
            } else {
                let expected = expected?;
                let bytes = if tagged {
                    expected["data"].to_string().len()
                } else {
                    expected["data"]
                        .as_str()
                        .ok_or(TestError::Missing("logical payload"))?
                        .len()
                };
                assert_eq!(actual?, format!("{bytes}\n"));
            }
        }
    }
    Ok(())
}
