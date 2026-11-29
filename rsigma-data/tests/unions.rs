#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::Contract;
use serde_json::{Value, json};
use support::{TestError, TestResult};

fn definition(tagged: bool, shape: Value) -> Value {
    let mut shape = shape;
    shape["path"] = json!(["value"]);
    let mut spec = json!({"version":2,"dataset":"unions","json_string_column":"data","logsource":{"category":"test"},"fields":{"V":shape}});
    if tagged {
        spec["version"] = 3.into();
        if let Some(map) = spec.as_object_mut() {
            map.remove("json_string_column");
        }
        spec["tagged_json_column"] = "data".into();
    }
    spec
}
fn contract(tagged: bool, shape: Value) -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(&definition(
        tagged, shape,
    ))?)?)
}
fn shape() -> Value {
    json!({"type":"union","optional":true,"nullable":true,"alternatives":[
        {"type":"string"},
        {"type":"number"},
        {"type":"object","properties":{"a":{"type":"int64"}}},
        {"type":"object","properties":{"b":{"type":"string"}}},
        {"type":"array","items":{"type":"bool"}},
        {"type":"tuple","elements":[{"type":"int64"},{"type":"string"}]}
    ]})
}
#[test]
fn unions_preserve_selected_variants_and_logical_values() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged, shape())?;
        for (value, alternative) in [
            (json!("alpha"), 0),
            (json!(-0.0), 1),
            (json!(u64::MAX), 1),
            (json!({"a":7}), 2),
            (json!({"b":"ok"}), 3),
            (json!([true, false]), 4),
            (json!([7, "ok"]), 5),
        ] {
            let event = c.project(&json!({"value":value}))?;
            let logical = event.to_sigma_json();
            assert_eq!(logical["V"], value);
            let row = c.native_row(&event)?;
            if tagged {
                assert_eq!(row["data"]["o"]["k56"]["t"], 9);
                assert_eq!(row["data"]["o"]["k56"]["i"], format!("u:{alternative}"));
            }
            if value.is_f64() {
                assert_eq!(
                    logical["V"]
                        .as_f64()
                        .ok_or(TestError::Missing("float"))?
                        .to_bits(),
                    (-0.0_f64).to_bits()
                );
            }
        }
        assert_eq!(c.project(&json!({}))?.to_sigma_json(), json!({}));
        assert_eq!(
            c.project(&json!({"value":null}))?.to_sigma_json(),
            json!({"V":null})
        );
    }
    Ok(())
}
#[test]
fn union_selection_rejects_ambiguity_without_casts_or_first_match() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged, shape())?;
        for value in [
            json!({"a":7,"b":"ok"}),
            json!(true),
            json!([1, 2]),
            json!({}),
        ] {
            assert!(c.project(&json!({"value":value})).is_err(), "{value}");
        }
        let numeric = contract(
            tagged,
            json!({"type":"union","alternatives":[{"type":"int64"},{"type":"uint64"}]}),
        )?;
        assert!(numeric.project(&json!({"value":7})).is_err());
        assert_eq!(
            numeric.project(&json!({"value":-1}))?.to_sigma_json(),
            json!({"V":-1})
        );
        assert_eq!(
            numeric.project(&json!({"value":u64::MAX}))?.to_sigma_json(),
            json!({"V":u64::MAX})
        );
        let projected = contract(
            tagged,
            json!({"type":"union","alternatives":[
                {"type":"object","properties":{"a":{"type":"int64"}}},
                {"type":"object","properties":{"b":{"type":"int64","optional":true}}}
            ]}),
        )?;
        let event = projected.project(&json!({"value":{"a":7,"b":"wrong"}}))?;
        assert_eq!(event.to_sigma_json(), json!({"V":{"a":7}}));
        if tagged {
            assert_eq!(
                projected.native_row(&event)?["data"]["o"]["k56"]["i"],
                "u:0"
            );
        }
    }
    Ok(())
}
#[test]
fn recursive_union_shapes_validate_presence_and_limits() -> TestResult {
    for invalid in [
        json!({"type":"union"}),
        json!({"type":"union","alternatives":[{"type":"string"}]}),
        json!({"type":"union","alternatives":[{"type":"string","optional":true},{"type":"int64"}]}),
        json!({"type":"union","alternatives":[{"type":"string","nullable":true},{"type":"int64"}]}),
        json!({"type":"string","alternatives":[{"type":"int64"}]}),
    ] {
        assert!(Contract::from_json(&serde_json::to_vec(&definition(false, invalid))?).is_err());
    }
    let many = json!({"type":"union","alternatives":vec![json!({"type":"string"});17]});
    assert!(matches!(
        Contract::from_json(&serde_json::to_vec(&definition(false, many))?),
        Err(rsigma_data::Error::Limit)
    ));
    for tagged in [false, true] {
        let c = contract(
            tagged,
            json!({"type":"array","items":{"type":"union","nullable":true,"alternatives":[
                {"type":"tuple","elements":[{"type":"string"},{"type":"union","alternatives":[{"type":"bool"},{"type":"int64"}]}]},
                {"type":"object","properties":{"x":{"type":"union","alternatives":[{"type":"float64"},{"type":"string"}]}}}
            ]}}),
        )?;
        let value = json!([["a",true],null,{"x":-0.0},{"x":"z"}]);
        assert_eq!(
            c.project(&json!({"value":value}))?.to_sigma_json(),
            json!({"V":value})
        );
    }
    Ok(())
}

#[test]
fn union_codecs_compile_for_json_and_tagged_profiles() -> TestResult {
    use rsigma_convert::backends::clickhouse::TaggedJsonStorage;
    for tagged in [false, true] {
        let c = contract(tagged, shape())?;
        assert!(!c.sql_projection("original")?.expression().is_empty());
        if let Some(schema) = c.tagged_json_schema() {
            for storage in [TaggedJsonStorage::Text, TaggedJsonStorage::Json] {
                assert!(!schema.decode_column("data", storage)?.is_empty());
            }
        }
    }
    Ok(())
}

fn project_sql(c: &Contract, input: &Value) -> TestResult<Value> {
    use rsigma_convert::backends::clickhouse::str_literal;
    let p = c.sql_projection("original")?;
    let sql = format!(
        "SELECT tupleElement(projected,1) AS data FROM (SELECT {} AS projected FROM (SELECT {} AS original)) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
        p.expression(),
        str_literal(&input.to_string())
    );
    Ok(serde_json::from_str(support::execute(&sql)?.trim())?)
}
fn decode_sql(c: &Contract, payload: &Value, physical: &str) -> TestResult<Value> {
    use rsigma_convert::backends::clickhouse::{TaggedJsonStorage, str_literal};
    let schema = c.tagged_json_schema().ok_or(TestError::Missing("schema"))?;
    let storage = if physical == "JSON" {
        TaggedJsonStorage::Json
    } else {
        TaggedJsonStorage::Text
    };
    let decoded = schema.decode_column("data", storage)?;
    let sql = format!(
        "SELECT {decoded} FROM (SELECT CAST({} AS {physical}) AS data) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
        str_literal(&payload.to_string())
    );
    Ok(serde_json::from_str(support::execute(&sql)?.trim())?)
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn union_sql_ingestion_and_tagged_decoding_match_rust() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged, shape())?;
        for input in [
            json!({}),
            json!({"value":null}),
            json!({"value":"alpha"}),
            json!({"value":-0.0}),
            json!({"value":u64::MAX}),
            json!({"value":{"a":7}}),
            json!({"value":{"b":"ok"}}),
            json!({"value":[true,false]}),
            json!({"value":[7,"ok"]}),
        ] {
            let event = c.project(&input)?;
            let expected = c.native_row(&event)?;
            let actual = project_sql(&c, &input)?;
            if tagged {
                assert_eq!(
                    serde_json::from_str::<Value>(
                        actual["data"]
                            .as_str()
                            .ok_or(TestError::Missing("payload"))?
                    )?,
                    expected["data"]
                );
                for physical in ["String", "JSON"] {
                    assert_eq!(
                        decode_sql(&c, &expected["data"], physical)?,
                        event.to_sigma_json()
                    );
                }
            } else {
                assert_eq!(actual, expected);
            }
        }
        for input in [
            json!({"value":{"a":7,"b":"ok"}}),
            json!({"value":true}),
            json!({"value":[1,2]}),
            json!({"value":{}}),
        ] {
            assert!(matches!(
                c.project(&input),
                Err(rsigma_data::Error::Union { .. })
            ));
            assert!(
                matches!(project_sql(&c, &input), Err(TestError::Engine { .. })),
                "{input}"
            );
        }
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn explicit_union_discriminator_survives_projection_and_rejects_bad_nodes() -> TestResult {
    let c = contract(
        true,
        json!({"type":"union","alternatives":[
            {"type":"object","properties":{"a":{"type":"int64"}}},
            {"type":"object","properties":{"b":{"type":"int64","optional":true}}}
        ]}),
    )?;
    let event = c.project(&json!({"value":{"a":7,"b":"wrong"}}))?;
    let row = c.native_row(&event)?;
    for physical in ["String", "JSON"] {
        assert_eq!(
            decode_sql(&c, &row["data"], physical)?,
            json!({"V":{"a":7}})
        );
        for (pointer, value) in [
            ("/o/k56/i", json!(-1)),
            ("/o/k56/i", json!(u64::MAX)),
            ("/o/k56/i", json!(2)),
            ("/o/k56/i", json!(0.0)),
            ("/o/k56/i", json!("0")),
            ("/o/k56/i", json!("u:2")),
            ("/o/k56/i", json!("u:00")),
            ("/o/k56/i", json!("u:-1")),
            ("/o/k56/v/t", json!(2)),
        ] {
            let mut payload = row["data"].clone();
            *payload
                .pointer_mut(pointer)
                .ok_or(TestError::Missing("corruption path"))? = value;
            assert!(
                matches!(
                    decode_sql(&c, &payload, physical),
                    Err(TestError::Engine { .. })
                ),
                "{physical} {pointer}: {payload}"
            );
        }
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn union_probe_work_shares_the_cumulative_projection_budget() -> TestResult {
    let mut alternatives = vec![json!({"type":"array","items":{"type":"string"}})];
    alternatives.extend(vec![json!({"type":"array","items":{"type":"int64"}}); 15]);
    for tagged in [false, true] {
        let c = contract(
            tagged,
            json!({"type":"array","items":{"type":"union","alternatives":alternatives}}),
        )?;
        let small = json!({"value":vec![vec!["x";1500];6]});
        let expected = c.native_row(&c.project(&small)?)?;
        let actual = project_sql(&c, &small)?;
        if tagged {
            assert_eq!(
                serde_json::from_str::<Value>(
                    actual["data"]
                        .as_str()
                        .ok_or(TestError::Missing("payload"))?
                )?,
                expected["data"]
            );
        } else {
            assert_eq!(actual, expected);
        }
        let large = json!({"value":vec![vec!["x";1500];8]});
        assert!(matches!(c.project(&large), Err(rsigma_data::Error::Limit)));
        let error = project_sql(&c, &large);
        assert!(
            matches!(&error,Err(TestError::Engine{stderr,..}) if stderr.contains("canonical projection budget")),
            "{error:?}"
        );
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

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn union_detection_scopes_and_counts_match_evaluator() -> TestResult {
    for (tagged, physical) in [(false, "String"), (true, "String"), (true, "JSON")] {
        let c = contract(tagged, shape())?;
        let inputs = [
            json!({"value":"alpha"}),
            json!({"value":{"a":7}}),
            json!({"value":{"b":"ok"}}),
            json!({"value":[true,false]}),
            json!({"value":[7,"ok"]}),
            json!({"value":null}),
            json!({}),
        ];
        let projected = inputs
            .iter()
            .map(|v| c.project(v))
            .collect::<Result<Vec<_>, _>>()?;
        let rows = projected
            .iter()
            .map(|v| c.native_row(v))
            .collect::<Result<Vec<_>, _>>()?;
        for (selection, expected) in [
            ("V: alpha", "0\n"),
            ("V.a: 7", "1\n"),
            ("V.b: ok", "2\n"),
            ("V[any]: {a: 7}", "1\n"),
            ("V[-1]: ok", "4\n"),
            ("V[0]|gte: 7", "4\n"),
            ("V|exists: false", "6\n"),
            ("V[99]|exists: false", "0\n1\n2\n3\n4\n5\n6\n"),
        ] {
            let yaml = format!(
                "title: union\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            );
            let parsed = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let mut engine = rsigma_eval::Engine::new();
            engine.add_collection(&parsed)?;
            let mut hits = String::new();
            for (index, event) in projected.iter().enumerate() {
                if !engine
                    .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                    .is_empty()
                {
                    hits.push_str(&format!("{index}\n"));
                }
            }
            assert_eq!(hits, expected, "oracle {selection}");
            assert_eq!(
                execute_rows(&c, &yaml, &rows, physical, "union", "id")?,
                expected,
                "{tagged}/{physical}/{selection}"
            );
        }
        let yaml = "title: union\nname: union\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {'V.a': 7}, condition: s}\n---\ntitle: count\ncorrelation: {type: event_count, rules: [union], window: tumbling, timespan: 10s, condition: {gte: 1}}";
        assert_eq!(
            execute_rows(&c, yaml, &rows, physical, "count", "event_count")?,
            "1\n"
        );
    }
    Ok(())
}

#[test]
fn union_qualification_expands_member_shapes_without_losing_guards() -> TestResult {
    let cases = [
        ("V: alpha", true),
        ("V.a: 7", true),
        ("V.b: ok", true),
        ("V[any]: {a: 7}", true),
        ("V[-1]: ok", true),
        ("V[99]|exists: false", true),
        ("V.unknown: 7", false),
    ];
    for tagged in [false, true] {
        let c = contract(tagged, shape())?;
        for (selection, compatible) in cases {
            let rules = rsigma_parser::parse_sigma_yaml(&format!(
                "title: union\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n    {selection}\n  condition: s\n"
            ))?;
            assert!(rules.diagnostics.is_empty());
            let q = rsigma_data::qualify(
                &c,
                &rules,
                &std::collections::BTreeMap::from([("data".into(), "String".into())]),
                rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
            )?;
            assert_eq!(
                q.report().is_compatible(),
                compatible,
                "{selection}: {:?}",
                q.report()
            );
        }
        let c = contract(
            tagged,
            json!({"type":"union","alternatives":[{"type":"object","properties":{"a":{"type":"string"}}},{"type":"array","items":{"type":"object","properties":{"b":{"type":"int64"}}}}]}),
        )?;
        let rules = rsigma_parser::parse_sigma_yaml(
            "title: objects\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {V: alpha}, condition: s}",
        )?;
        assert!(
            !rsigma_data::qualify(
                &c,
                &rules,
                &std::collections::BTreeMap::from([("data".into(), "String".into())]),
                rsigma_convert::backends::clickhouse::ClickHouseBackend::new()
            )?
            .report()
            .is_compatible()
        );
    }
    let c = contract(false, shape())?;
    assert!(matches!(
        c.project(&json!({"value":true})),
        Err(rsigma_data::Error::Union { matched: 0, .. })
    ));
    assert!(matches!(
        c.project(&json!({"value":{"a":7,"b":"ok"}})),
        Err(rsigma_data::Error::Union { matched: 2, .. })
    ));
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn nested_unions_keep_presence_and_reject_ambiguous_children() -> TestResult {
    for tagged in [false, true] {
        let c = contract(
            tagged,
            json!({"type":"array","items":{"type":"union","nullable":true,"alternatives":[
                {"type":"tuple","elements":[{"type":"string"},{"type":"union","alternatives":[{"type":"bool"},{"type":"int64"}]}]},
                {"type":"object","properties":{"x":{"type":"union","optional":true,"nullable":true,"alternatives":[{"type":"float64"},{"type":"string"}]}}}
            ]}}),
        )?;
        let input = json!({"value":[["a",true],["b",-1],null,{"x":-0.0},{"x":"z"},{},{"x":null}]});
        let event = c.project(&input)?;
        let expected = c.native_row(&event)?;
        let actual = project_sql(&c, &input)?;
        if tagged {
            assert_eq!(
                serde_json::from_str::<Value>(
                    actual["data"]
                        .as_str()
                        .ok_or(TestError::Missing("payload"))?
                )?,
                expected["data"]
            );
            for physical in ["String", "JSON"] {
                assert_eq!(
                    decode_sql(&c, &expected["data"], physical)?,
                    event.to_sigma_json()
                );
            }
        } else {
            assert_eq!(actual, expected);
        }
        for invalid in [json!({"value":[["a","wrong"]]}), json!({"value":[{"x":1}]})] {
            assert!(matches!(
                c.project(&invalid),
                Err(rsigma_data::Error::Union { .. })
            ));
            assert!(matches!(
                project_sql(&c, &invalid),
                Err(TestError::Engine { .. })
            ));
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn repeated_union_shapes_keep_ambiguity_and_declared_indices() -> TestResult {
    for tagged in [false, true] {
        let c = contract(
            tagged,
            json!({"type":"union","alternatives":[
                {"type":"array","items":{"type":"string"}},
                {"type":"array","items":{"type":"int64"}},
                {"type":"array","items":{"type":"int64"}},
                {"type":"bool"}
            ]}),
        )?;
        let event = c.project(&json!({"value":true}))?;
        let expected = c.native_row(&event)?;
        let actual = project_sql(&c, &json!({"value":true}))?;
        if tagged {
            assert_eq!(expected["data"]["o"]["k56"]["i"], "u:3");
            assert_eq!(
                serde_json::from_str::<Value>(
                    actual["data"]
                        .as_str()
                        .ok_or(TestError::Missing("payload"))?
                )?,
                expected["data"]
            );
            for physical in ["String", "JSON"] {
                assert_eq!(
                    decode_sql(&c, &expected["data"], physical)?,
                    event.to_sigma_json()
                );
            }
        } else {
            assert_eq!(actual, expected);
        }
        for (input, matches) in [(json!({"value":[7]}), 2), (json!({"value":[]}), 3)] {
            assert!(
                matches!(c.project(&input),Err(rsigma_data::Error::Union{matched,..}) if matched==matches)
            );
            assert!(matches!(
                project_sql(&c, &input),
                Err(TestError::Engine { .. })
            ));
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn distinct_union_object_shapes_execute_within_engine_bounds() -> TestResult {
    let alternatives = (0..16)
        .map(|i| json!({"type":"object","properties":{format!("k{i}"):{"type":"int64"}}}))
        .collect::<Vec<_>>();
    for tagged in [false, true] {
        let c = contract(tagged, json!({"type":"union","alternatives":alternatives}))?;
        let input = json!({"value":{"k15":i64::MIN}});
        let event = c.project(&input)?;
        let expected = c.native_row(&event)?;
        let actual = project_sql(&c, &input)?;
        if tagged {
            assert_eq!(
                serde_json::from_str::<Value>(
                    actual["data"]
                        .as_str()
                        .ok_or(TestError::Missing("payload"))?
                )?,
                expected["data"]
            );
            for physical in ["String", "JSON"] {
                assert_eq!(
                    decode_sql(&c, &expected["data"], physical)?,
                    event.to_sigma_json()
                );
            }
        } else {
            assert_eq!(actual, expected);
        }
    }
    Ok(())
}

fn cardinality_shape() -> Value {
    json!({"type":"union","alternatives":[{"type":"string","scalar_or_array":true},{"type":"bool"}]})
}
fn literal_shape() -> Value {
    json!({"type":"union","alternatives":[
        {"type":"object","properties":{"x.y":{"type":"object"}}},
        {"type":"object","properties":{"x":{"type":"object","properties":{"y":{"type":"string"}}}}}
    ]})
}
const LITERAL_RULE: &str = "title: union\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  s:\n    V[any]: {'x.y': ok}\n  condition: s\n";

#[test]
fn union_cardinality_and_literal_scope_qualification() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged, cardinality_shape())?;
        for value in [json!("x"), json!(["x"]), json!([]), json!(true)] {
            assert_eq!(
                c.project(&json!({"value":value}))?.to_sigma_json(),
                json!({"V":value})
            );
        }
        for value in [json!([true]), json!(null)] {
            assert!(c.project(&json!({"value":value})).is_err());
        }
        let mut ambiguous = cardinality_shape();
        ambiguous["alternatives"]
            .as_array_mut()
            .ok_or(TestError::Missing("alternatives"))?
            .push(json!({"type":"array","items":{"type":"string"}}));
        let c = contract(tagged, ambiguous)?;
        for value in [json!(["x"]), json!([])] {
            assert!(matches!(
                c.project(&json!({"value":value})),
                Err(rsigma_data::Error::Union { matched: 2, .. })
            ));
        }
        let c = contract(tagged, literal_shape())?;
        let rules = rsigma_parser::parse_sigma_yaml(LITERAL_RULE)?;
        let q = rsigma_data::qualify(
            &c,
            &rules,
            &std::collections::BTreeMap::from([("data".into(), "String".into())]),
            rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
        )?;
        assert!(q.report().is_compatible(), "{:?}", q.report());
    }
    Ok(())
}
fn assert_sql_projection(c: &Contract, input: &Value, tagged: bool) -> TestResult {
    let event = c.project(input)?;
    let expected = c.native_row(&event)?;
    let actual = project_sql(c, input)?;
    if tagged {
        assert_eq!(
            serde_json::from_str::<Value>(
                actual["data"]
                    .as_str()
                    .ok_or(TestError::Missing("payload"))?
            )?,
            expected["data"]
        );
        for physical in ["String", "JSON"] {
            assert_eq!(
                decode_sql(c, &expected["data"], physical)?,
                event.to_sigma_json()
            );
        }
    } else {
        assert_eq!(actual, expected);
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn union_cardinality_and_numeric_overlap_match_sql() -> TestResult {
    for tagged in [false, true] {
        let c = contract(tagged, cardinality_shape())?;
        for value in [json!("x"), json!(["x"]), json!([]), json!(true)] {
            assert_sql_projection(&c, &json!({"value":value}), tagged)?;
        }
        for value in [json!([true]), json!(null)] {
            assert!(matches!(
                project_sql(&c, &json!({"value":value})),
                Err(TestError::Engine { .. })
            ));
        }
        let mut ambiguous = cardinality_shape();
        ambiguous["alternatives"]
            .as_array_mut()
            .ok_or(TestError::Missing("alternatives"))?
            .push(json!({"type":"array","items":{"type":"string"}}));
        let c = contract(tagged, ambiguous)?;
        for value in [json!(["x"]), json!([])] {
            assert!(matches!(
                project_sql(&c, &json!({"value":value})),
                Err(TestError::Engine { .. })
            ));
        }
        let c = contract(
            tagged,
            json!({"type":"union","alternatives":[{"type":"int64"},{"type":"uint64"}]}),
        )?;
        for value in [json!(-1), json!(u64::MAX)] {
            assert_sql_projection(&c, &json!({"value":value}), tagged)?;
        }
        assert!(matches!(
            project_sql(&c, &json!({"value":7})),
            Err(TestError::Engine { .. })
        ));
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn union_scoped_literals_keep_per_variant_precedence_in_sql() -> TestResult {
    for (tagged, physical) in [(false, "String"), (true, "String"), (true, "JSON")] {
        let c = contract(tagged, literal_shape())?;
        let rules = rsigma_parser::parse_sigma_yaml(LITERAL_RULE)?;
        let mut engine = rsigma_eval::Engine::new();
        engine.add_collection(&rules)?;
        let mut rows = Vec::new();
        for (input, expected) in [
            (json!({"value":{"x.y":{}}}), false),
            (json!({"value":{"x":{"y":"ok"}}}), true),
        ] {
            let event = c.project(&input)?;
            assert_eq!(
                !engine
                    .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                    .is_empty(),
                expected
            );
            rows.push(c.native_row(&event)?);
        }
        assert_eq!(
            execute_rows(&c, LITERAL_RULE, &rows, physical, "union", "id")?,
            "1\n"
        );
    }
    Ok(())
}
