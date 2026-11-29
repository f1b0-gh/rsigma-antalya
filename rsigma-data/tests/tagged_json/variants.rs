use super::engine::{engine_query_storage, execute};
use super::*;

fn contract(version: u32) -> TestResult<Contract> {
    let mut spec = json!({"version":version,"dataset":"variants","logsource":{"category":"test"},"fields":{
        "N":{"path":["N"],"type":"number","scalar_or_array":true,"optional":true,"nullable":true,"element_nullable":true},
        "R":{"path":["R"],"type":"number","scalar_or_array":true,"optional":true,"nullable":true,"element_nullable":true},
        "S":{"path":["S"],"type":"string","scalar_or_array":true,"optional":true,"nullable":true},
        "O":{"path":["O"],"type":"object","scalar_or_array":true,"optional":true,"nullable":true,"properties":{
            "name":{"type":"string","scalar_or_array":true},"n":{"type":"number","optional":true}
        }}
    }});
    spec[if version == 3 {
        "tagged_json_column"
    } else {
        "json_string_column"
    }] = json!("payload");
    Ok(Contract::from_json(&serde_json::to_vec(&spec)?)?)
}
fn inputs() -> Vec<Value> {
    vec![
        json!({}),
        json!({"N":null,"R":null,"S":null,"O":null}),
        json!({"N":9007199254740993_i64,"R":9007199254740993_i64,"S":"alice","O":{"name":"alice","n":1}}),
        json!({"N":[1,null,u64::MAX,-0.0],"R":[1,null,u64::MAX,-0.0],"S":["bob","alice"],"O":[{"name":"alice"},{"name":["bob"],"n":1.0}]}),
        json!({"N":-0.0,"R":0,"S":"bob","O":{"name":[]}}),
        json!({"N":u64::MAX,"R":1.0,"S":[],"O":[]}),
        json!({"N":1.0,"R":1,"S":["carol"],"O":[{"name":"carol"}]}),
    ]
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_rules_match_rust_for_text_and_both_tagged_carriers() -> TestResult {
    let inputs = inputs();
    let selections = [
        "    N|gte: 1",
        "    N|fieldref: R",
        "    N[-1]|gte: 0",
        "    S[any]: alice",
        "    O[any]:\n      name|contains: ali",
        "    O.name|contains: ali",
        "    O[-1].n: 1",
        "    S|exists: false",
    ];
    for (version, physical) in [(2, "String"), (3, "String"), (3, "JSON")] {
        let c = contract(version)?;
        let events = inputs
            .iter()
            .map(|v| c.project(v))
            .collect::<Result<Vec<_>, _>>()?;
        let rows = events
            .iter()
            .map(|v| c.native_row(v))
            .collect::<Result<Vec<_>, _>>()?;
        for selection in selections {
            eprintln!("variant rule: version={version} carrier={physical} selection={selection}");
            let rule = format!(
                "title: variants\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n{selection}\n  condition: s\n"
            );
            let parsed = rsigma_parser::parse_sigma_yaml(&rule)?;
            let mut oracle = rsigma_eval::Engine::new();
            oracle.add_collection(&parsed)?;
            let expected = events
                .iter()
                .enumerate()
                .filter_map(|(id, event)| {
                    if oracle
                        .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
                        .is_empty()
                    {
                        None
                    } else {
                        Some(format!("{id}\n"))
                    }
                })
                .collect::<String>();
            assert_eq!(
                engine_query_storage(&c, &rule, &rows, "id", "variants", physical)?,
                expected,
                "v{version} {physical}: {selection}"
            );
        }
        let keywords = "title: variants\nlogsource: {category: test}\ndetection: {s: ['-0.0'], condition: s}\n";
        assert_eq!(
            engine_query_storage(&c, keywords, &rows, "id", "variants", physical)?,
            "3\n4\n"
        );
        let count = "title: selected\nname: selected\nlogsource: {category: test}\ndetection: {s: {N|exists: true}, condition: s}\n---\ntitle: variants\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 10s\n  window: tumbling\n  condition: {gte: 1}\n";
        assert_eq!(
            engine_query_storage(&c, count, &rows, "event_count", "variants", physical)?,
            "6\n"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_decoder_preserves_exact_values_and_rejects_bad_tags() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonStorage, str_literal};
    let c = contract(3)?;
    let schema = c
        .tagged_json_schema()
        .ok_or(TestError::Missing("variant schema"))?;
    for storage in [TaggedJsonStorage::Json, TaggedJsonStorage::Text] {
        let decoded = schema.decode_column("payload", storage)?;
        for input in inputs() {
            let event = c.project(&input)?;
            let row = c.native_row(&event)?;
            let sql = format!(
                "SELECT {decoded} FROM (SELECT CAST({}, '{}') AS payload) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
                str_literal(&serde_json::to_string(&row["payload"])?),
                storage.physical_type()
            );
            let result = execute(&sql)?;
            let reparsed = c.project_json(result.trim().as_bytes())?;
            assert_eq!(c.native_row(&reparsed)?, row);
        }
        for node in [
            json!({"t":8,"b":true}),
            json!({"t":3,"i":"1"}),
            json!({"t":4,"u":-1}),
            json!({"t":5,"f":f64::INFINITY.to_bits()}),
            json!({"t":7,"a":[{"t":7,"a":[]}]}),
            json!({"t":7,"a":[{"t":5,"f":1.5}]}),
        ] {
            let mut row = c.native_row(&c.project(&json!({}))?)?;
            row["payload"]["o"]["k4e"] = node;
            let sql = format!(
                "SELECT {decoded} FROM (SELECT CAST({}, '{}') AS payload) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
                str_literal(&serde_json::to_string(&row["payload"])?),
                storage.physical_type()
            );
            let result = execute(&sql);
            assert!(
                matches!(&result,Err(TestError::Engine{stderr,..}) if stderr.contains("Code: 395") && stderr.contains("RSigma: invalid native JSON")),
                "{result:?}"
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_decoder_keeps_null_permissions_separate() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonStorage, str_literal};
    for (nullable, element_nullable, good, bad) in [
        (false, true, json!([null]), json!({"t":1})),
        (true, false, Value::Null, json!({"t":7,"a":[{"t":1}]})),
    ] {
        let c = Contract::from_json(&serde_json::to_vec(
            &json!({"version":3,"dataset":"variants","tagged_json_column":"payload","fields":{"N":{"path":["N"],"type":"number","scalar_or_array":true,"nullable":nullable,"element_nullable":element_nullable}}}),
        )?)?;
        for storage in [TaggedJsonStorage::Text, TaggedJsonStorage::Json] {
            let decoded = c
                .tagged_json_schema()
                .ok_or(TestError::Missing("schema"))?
                .decode_column("payload", storage)?;
            let mut row = c.native_row(&c.project(&json!({"N":good.clone()}))?)?;
            for invalid in [false, true] {
                if invalid {
                    row["payload"]["o"]["k4e"] = bad.clone();
                }
                let sql = format!(
                    "SELECT {decoded} FROM (SELECT CAST({}, '{}') AS payload) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
                    str_literal(&serde_json::to_string(&row["payload"])?),
                    storage.physical_type()
                );
                let result = execute(&sql);
                if invalid {
                    assert!(
                        matches!(&result,Err(TestError::Engine{stderr,..}) if stderr.contains("Code: 395") && stderr.contains("RSigma: invalid native JSON")),
                        "{result:?}"
                    );
                } else {
                    assert_eq!(
                        serde_json::from_str::<Value>(result?.trim())?,
                        json!({"N":good.clone()})
                    );
                }
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_decoder_requires_an_encoded_node_even_for_optional_fields() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonStorage, str_literal};
    let c = contract(3)?;
    let mut row = c.native_row(&c.project(&json!({}))?)?;
    row["payload"]["o"]
        .as_object_mut()
        .ok_or(TestError::Missing("nodes"))?
        .remove("k4e");
    for storage in [TaggedJsonStorage::Json, TaggedJsonStorage::Text] {
        let decoded = c
            .tagged_json_schema()
            .ok_or(TestError::Missing("schema"))?
            .decode_column("payload", storage)?;
        let sql = format!(
            "SELECT {decoded} FROM (SELECT CAST({}, '{}') AS payload) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
            str_literal(&serde_json::to_string(&row["payload"])?),
            storage.physical_type()
        );
        let result = execute(&sql);
        assert!(
            matches!(&result,Err(TestError::Engine{stderr,..}) if stderr.contains("Code: 395") && stderr.contains("RSigma: invalid native JSON")),
            "{result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_distinct_counts_keep_scalar_keys_and_exclude_arrays() -> TestResult {
    let rule = "title: selected\nname: selected\nlogsource: {category: test}\ndetection: {s: {N|exists: true}, condition: s}\n---\ntitle: variants\ncorrelation:\n  type: value_count\n  rules: [selected]\n  timespan: 10s\n  window: tumbling\n  condition: {field: N, gte: 1}\n";
    for (version, physical) in [(2, "String"), (3, "String"), (3, "JSON")] {
        let c = contract(version)?;
        let rows = inputs()
            .iter()
            .map(|v| c.project(v).and_then(|event| c.native_row(&event)))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            engine_query_storage(&c, rule, &rows, "value_count", "variants", physical)?,
            "5\n"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn variant_objects_execute_at_the_declared_depth_limit() -> TestResult {
    use rsigma_convert::backends::clickhouse::{TaggedJsonStorage, str_literal};
    let mut shape = json!({"type":"number","scalar_or_array":true});
    let mut value = json!([1, -0.0, u64::MAX]);
    for depth in 0..10 {
        shape = json!({"type":"object","scalar_or_array":true,"properties":{"n":shape}});
        value = if depth % 2 == 0 {
            json!({"n":value})
        } else {
            json!([{"n":value}])
        };
    }
    shape["path"] = json!(["V"]);
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":3,"dataset":"variants","tagged_json_column":"payload","fields":{"V":shape}}),
    )?)?;
    let event = c.project(&json!({"V":value}))?;
    let row = c.native_row(&event)?;
    let decoded = c
        .tagged_json_schema()
        .ok_or(TestError::Missing("schema"))?
        .decode_column("payload", TaggedJsonStorage::Text)?;
    eprintln!(
        "mixed cardinality maximum depth: {} SQL bytes",
        decoded.len()
    );
    let sql = format!(
        "SELECT {decoded} FROM (SELECT {} AS payload) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSVRaw",
        str_literal(&serde_json::to_string(&row["payload"])?)
    );
    let result = execute(&sql)?;
    assert_eq!(
        c.native_row(&c.project_json(result.trim().as_bytes())?)?,
        row
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn implicit_variant_object_paths_follow_all_array_members() -> TestResult {
    let c = contract(2)?;
    let rule = "title: variants\nlogsource: {category: test}\ndetection: {s: {O.name|contains: ali}, condition: s}\n";
    let inputs = [
        json!({"O":{"name":"alice"}}),
        json!({"O":[{"name":"bob"},{"name":"alice"}]}),
        json!({"O":[]}),
    ];
    let parsed = rsigma_parser::parse_sigma_yaml(rule)?;
    let mut oracle = rsigma_eval::Engine::new();
    oracle.add_collection(&parsed)?;
    let mut expected = String::new();
    let mut rows = Vec::new();
    for (index, input) in inputs.iter().enumerate() {
        let event = c.project(input)?;
        if !oracle
            .evaluate(&rsigma_eval::JsonEvent::owned(event.to_sigma_json()))
            .is_empty()
        {
            expected.push_str(&format!("{index}\n"));
        }
        rows.push(c.native_row(&event)?);
    }
    assert_eq!(expected, "0\n1\n");
    assert_eq!(
        engine_query_storage(&c, rule, &rows, "id", "variants", "String")?,
        expected
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn implicit_paths_count_events_once_and_keep_terminal_count_keys() -> TestResult {
    let events = [
        json!({"O":{"name":"a","n":1}}),
        json!({"O":[{"name":"b","n":2}]}),
        json!({"O":[{"name":"a","n":1},{"name":"b","n":2}]}),
        json!({"O":[]}),
        json!({"O":null}),
    ];
    for (version, physical) in [(2, "String"), (3, "String"), (3, "JSON")] {
        let c = contract(version)?;
        let rows = events
            .iter()
            .map(|v| c.project(v).and_then(|e| c.native_row(&e)))
            .collect::<Result<Vec<_>, _>>()?;
        for (kind, condition, expected) in [
            ("event_count", "{gte: 1}", "3\n"),
            ("value_count", "{field: O.n, gte: 1}", "2\n"),
        ] {
            let rule = format!(
                "title: selected\nname: selected\nlogsource: {{category: test}}\ndetection: {{s: {{O.n|exists: true}}, condition: s}}\n---\ntitle: variants\ncorrelation:\n  type: {kind}\n  rules: [selected]\n  timespan: 10s\n  window: tumbling\n  condition: {condition}\n"
            );
            assert_eq!(
                engine_query_storage(&c, &rule, &rows, kind, "variants", physical)?,
                expected,
                "v{version} {physical} {kind}"
            );
        }
    }
    Ok(())
}
