use super::*;
use rsigma_convert::backends::clickhouse::{quote_literal_ident, str_literal};

fn expression(c: &Contract, column: &str) -> TestResult<String> {
    let paths = c
        .fields()
        .iter()
        .map(|(n, f)| (n.clone(), f.path.clone()))
        .collect();
    Ok(c.tagged_json_schema()
        .ok_or(TestError::Missing("schema"))?
        .encode_column(column, &paths)?)
}

fn projected(c: &Contract, raw: &str, column: &str) -> TestResult<Value> {
    let expression = expression(c, column)?;
    let query = format!(
        "SELECT {expression} FROM (SELECT {} AS {}) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
        str_literal(raw),
        quote_literal_ident(column)?
    );
    let output = engine::execute(&query)?;
    let record: Value = serde_json::from_str(output.trim())?;
    let text = record
        .as_object()
        .and_then(|v| v.values().next())
        .and_then(Value::as_str)
        .ok_or(TestError::Missing("encoded payload"))?;
    let mut expected = c.native_row(&c.project_json(raw.as_bytes())?)?;
    expected.sort_all_objects();
    assert_eq!(text, serde_json::to_string(&expected["payload"])?);
    Ok(serde_json::from_str(text)?)
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn sql_encoder_preserves_typed_values_states_and_literal_paths() -> TestResult {
    let mut specification = spec();
    specification["fields"]["a.b"]["path"] = json!(["labels", "literal.key"]);
    specification["fields"]["N"] = json!({"path":["number"],"type":"number","scalar_or_array":true,"nullable":true,"element_nullable":true});
    let c = Contract::from_json(&serde_json::to_vec(&specification)?)?;
    for (column, raw) in [
        (
            "raw",
            r#"{"a":[null,{}, {"x":null},{"x":"2026-11-25"}],"f":-0.0,"i":9007199254740993,"u":18446744073709551615,"b":false,"labels":{"literal.key":"one"},"percent":"two","number":[1,1e0,18446744073709551615,null,-0]}"#,
        ),
        (
            "__rsigma_encode_document",
            r#"{"a":[],"f":1e0,"i":-9223372036854775808,"u":0,"b":true,"labels":{"literal.key":"one"},"percent":"two","number":9.007199254740993e15}"#,
        ),
    ] {
        let mut expected = c.native_row(&c.project_json(raw.as_bytes())?)?;
        expected.sort_all_objects();
        assert_eq!(projected(&c, raw, column)?, expected["payload"]);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn sql_encoder_refuses_wrong_shapes_paths_and_unselected_invalid_numbers() -> TestResult {
    let c = Contract::from_json(br#"{"version":3,"dataset":"native","tagged_json_column":"payload","fields":{"S":{"path":["obj","s"],"type":"string","optional":true,"nullable":true}}}"#)?;
    for raw in [
        r#"{"obj":[]}"#,
        r#"{"obj":1}"#,
        r#"{"obj":{"s":2}}"#,
        r#"{"other":1e400}"#,
        r#"{"other":18446744073709551616}"#,
        r#"{"other":{"s":1,"\u0073":2}}"#,
    ] {
        assert!(
            c.project_json(raw.as_bytes()).is_err(),
            "oracle accepts {raw}"
        );
        assert!(
            matches!(projected(&c, raw, "raw"), Err(TestError::Engine { .. })),
            "SQL accepts {raw}"
        );
    }
    for raw in [
        "{}",
        r#"{"obj":null}"#,
        r#"{"obj":{}}"#,
        r#"{"obj":{"s":null}}"#,
        r#"{"obj":{"s":"a/b\u2028\\u2028"}}"#,
    ] {
        assert_eq!(
            projected(&c, raw, "raw")?,
            c.native_row(&c.project_json(raw.as_bytes())?)?["payload"]
        );
    }
    Ok(())
}

#[test]
fn sql_encoder_requires_complete_bounded_literal_mapping() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let schema = c.tagged_json_schema().ok_or(TestError::Missing("schema"))?;
    let paths: BTreeMap<_, _> = c
        .fields()
        .iter()
        .map(|(n, f)| (n.clone(), f.path.clone()))
        .collect();
    for bad in [
        BTreeMap::new(),
        BTreeMap::from([("unknown".into(), vec!["x".into()])]),
    ] {
        assert!(schema.encode_column("raw", &bad).is_err());
    }
    for bad_path in [
        vec![],
        vec!["x".into(); 17],
        vec!["\n".into()],
        vec!["x".repeat(129)],
    ] {
        let mut bad = paths.clone();
        bad.insert("A".into(), bad_path);
        assert!(schema.encode_column("raw", &bad).is_err());
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn sql_encoder_preserves_declared_depth_and_rejects_malformed_input() -> TestResult {
    let mut shape = json!({"type":"string"});
    let mut value = json!("needle");
    for _ in 0..10 {
        shape = json!({"type":"object","properties":{"n":shape}});
        value = json!({"n":value});
    }
    shape["path"] = json!(["e"]);
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":3,"dataset":"native","tagged_json_column":"payload","fields":{"E":shape}}),
    )?)?;
    let raw = serde_json::to_string(&json!({"e":value}))?;
    projected(&c, &raw, "raw")?;
    let optional=Contract::from_json(br#"{"version":3,"dataset":"native","tagged_json_column":"payload","fields":{"S":{"path":["s"],"type":"string","optional":true}}}"#)?;
    for raw in [
        r#"{"s":"\ud800"}"#,
        r#"{"s":"\udc00"}"#,
        r#"{"s":"x",}"#,
        r#"{"s":"x"} trailing"#,
        "[]",
    ] {
        assert!(optional.project_json(raw.as_bytes()).is_err());
        assert!(
            matches!(
                projected(&optional, raw, "raw"),
                Err(TestError::Engine { .. })
            ),
            "SQL accepts {raw}"
        );
    }
    let raw = format!("{}0{}", r#"{"child":"#.repeat(33), "}".repeat(33));
    assert!(optional.project_json(raw.as_bytes()).is_err());
    assert!(matches!(
        projected(&optional, &raw, "raw"),
        Err(TestError::Engine { .. })
    ));
    Ok(())
}
