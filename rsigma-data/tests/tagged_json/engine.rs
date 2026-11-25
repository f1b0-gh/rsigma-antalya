use super::*;
use std::io::Write;
use std::process::{Command, Stdio};

pub(super) fn execute(sql: &str) -> TestResult<String> {
    let command = std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?;
    let mut child = Command::new("sh")
        .args(["-c", &command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or(TestError::Missing("engine stdin"))?
        .write_all(sql.as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(TestError::Engine {
            status: output.status,
            stderr: String::from_utf8(output.stderr)?,
        });
    }
    Ok(String::from_utf8(output.stdout)?)
}

fn engine_query(
    c: &Contract,
    rule: &str,
    rows: &[Value],
    select: &str,
    target: &str,
) -> TestResult<String> {
    engine_query_storage(c, rule, rows, select, target, "JSON")
}

pub(super) fn engine_query_storage(
    c: &Contract,
    rule: &str,
    rows: &[Value],
    select: &str,
    target: &str,
    physical_type: &str,
) -> TestResult<String> {
    let rules = rsigma_parser::parse_sigma_yaml(rule)?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    let columns = BTreeMap::from([
        ("payload".into(), physical_type.into()),
        ("id".into(), "UInt32".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(9_000_000);
    backend.event_id_field = Some("id".into());
    let q = rsigma_data::qualify(c, &rules, &columns, backend)?;
    let (mapped, mut backend) = q
        .into_executable()
        .map_err(|report| TestError::Qualification(Box::new(report)))?;
    let settings = backend.take_query_settings()?;
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    let query = output
        .queries
        .iter()
        .find(|result| result.rule_title == target)
        .and_then(|result| result.queries.first())
        .ok_or(TestError::Missing("target query"))?;
    let mut sql = format!(
        "SET output_format_json_quote_64bit_integers=1; CREATE TABLE security_events(id UInt32,timestamp DateTime64(6, 'UTC'),payload {physical_type}) ENGINE=MergeTree ORDER BY id; INSERT INTO security_events FORMAT JSONEachRow\n",
    );
    for (id, row) in rows.iter().enumerate() {
        let mut row = row.clone();
        if physical_type == "String" && !row["payload"].is_string() {
            row["payload"] = json!(serde_json::to_string_pretty(&row["payload"])?);
        }
        row["id"] = json!(id);
        row["timestamp"] = json!(
            id.checked_mul(1_000_000)
                .ok_or(TestError::Missing("timestamp bound"))?
        );
        sql.push_str(&serde_json::to_string(&row)?);
        sql.push('\n');
    }
    sql.push('\n');
    for (name, value) in settings {
        sql.push_str(&format!(
            "SET {name} = {};\n",
            rsigma_convert::backends::clickhouse::str_literal(&value)
        ));
    }
    sql.push_str(&format!(
        "SELECT {select} FROM ({query}) ORDER BY 1 FORMAT TSV;"
    ));
    execute(&sql)
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn tagged_text_preserves_values_and_rejects_ambiguous_keys() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let row = c.native_row(&c.project(&input(-0.0))?)?;
    let rule =
        "title: native\nlogsource: {category: test}\ndetection: {yes: ['-0.0'], condition: yes}\n";
    assert_eq!(
        engine_query_storage(
            &c,
            rule,
            std::slice::from_ref(&row),
            "id",
            "native",
            "String"
        )?,
        "0\n"
    );
    let raw = serde_json::to_string(&row["payload"])?;
    for malformed in [
        raw.replacen("\"v\":1", "\"v\":1,\"v\":1", 1),
        raw.replacen("\"v\":1", "\"v\":1,\"\\u0076\":1", 1),
        raw.replacen("\"t\":5", "\"t\":5,\"t\":5", 1),
        raw.replacen("\"k46\":", "\"k46\":{\"t\":5,\"f\":0},\"k46\":", 1),
        raw.replacen("\"k78\":", "\"k78\":{\"t\":0},\"k78\":", 1),
        "not JSON".into(),
    ] {
        assert_ne!(malformed, raw);
        let error = engine_query_storage(
            &c,
            rule,
            &[json!({"payload":malformed})],
            "id",
            "native",
            "String",
        )
        .err()
        .ok_or(TestError::Missing("ambiguous envelope refusal"))?;
        let text = error.to_string();
        assert!(
            text.contains("Code: 395") && text.contains("invalid native JSON"),
            "{text}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_strings_survive_default_ingestion_inference() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":3,"dataset":"native","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"S":{"path":["s"],"type":"string"}}}),
    )?)?;
    let original = "2026-11-25T12:34:56.123456Z";
    let row = c.native_row(&c.project(&json!({"s":original}))?)?;
    let rule = format!(
        "title: native\nlogsource: {{category: test}}\ndetection: {{selection: {{S|cased: {}}}, condition: selection}}",
        serde_json::to_string(original)?
    );
    assert_eq!(engine_query(&c, &rule, &[row], "id", "native")?, "0\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_json_ingestion_executes_scalar_and_scoped_rules() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  selection:\n    F|gte: 0\n    A[any]:\n      x|contains: foo\n  condition: selection\n",
    )?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    let columns = BTreeMap::from([("payload".into(), "JSON".into())]);
    let q = rsigma_data::qualify(
        &c,
        &rules,
        &columns,
        rsigma_convert::backends::clickhouse::ClickHouseBackend::new(),
    )?;
    let (mapped, mut backend) = q
        .into_executable()
        .map_err(|report| TestError::Qualification(Box::new(report)))?;
    let settings = backend.take_query_settings()?;
    let output = rsigma_convert::convert_collection(&backend, &mapped, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    let query = output
        .queries
        .first()
        .and_then(|result| result.queries.first())
        .ok_or(TestError::Missing("native query"))?;
    let mut sql = String::from(
        "SET enable_json_type=1; SET input_format_try_infer_dates=0; SET input_format_try_infer_datetimes=0; CREATE TABLE security_events(id UInt32,payload JSON) ENGINE=MergeTree ORDER BY id; INSERT INTO security_events FORMAT JSONEachRow\n",
    );
    for (index, (a, f)) in [
        (Some(json!([{"x":"FOO"}])), -0.0),
        (Some(json!([{"x":"bar"}])), 1.0),
        (Some(json!([null,{}, {"x":"foo"}])), -1.0),
        (Some(json!([null,{"x":"foo"}])), 1.0),
        (None, 1.0),
        (Some(Value::Null), 1.0),
    ]
    .into_iter()
    .enumerate()
    {
        let mut input = json!({"f":f,"i":9007199254740993_i64,"u":u64::MAX,"b":false,"dot":"one","percent":"two"});
        if let Some(a) = a {
            input["a"] = a;
        }
        let mut row = c.native_row(&c.project(&input)?)?;
        row["id"] = json!(index);
        sql.push_str(&serde_json::to_string(&row)?);
        sql.push('\n');
    }
    sql.push('\n');
    for (name, value) in settings {
        sql.push_str(&format!(
            "SET {name} = {};\n",
            rsigma_convert::backends::clickhouse::str_literal(&value)
        ));
    }
    sql.push_str(&format!("SELECT id FROM ({query}) ORDER BY id FORMAT TSV;"));
    assert_eq!(execute(&sql)?, "0\n3\n");
    Ok(())
}

fn input(f: f64) -> Value {
    json!({"a":[{"x":"foo"}],"f":f,"i":9007199254740993_i64,"u":u64::MAX,"b":false,"dot":"one","percent":"two"})
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_envelope_guards_cannot_be_bypassed_by_matching_rules() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let valid = c.native_row(&c.project(&input(1.0))?)?;
    let rule = "title: native\nlogsource: {category: test}\ndetection: {yes: {F|gte: 0}, other: {I: unrelated}, condition: yes or other}\n";
    assert_eq!(
        engine_query(&c, rule, std::slice::from_ref(&valid), "id", "native")?,
        "0\n"
    );
    let mut corruptions = Vec::new();
    for (pointer, value) in [
        ("/payload/c", json!("wrong-contract")),
        ("/payload/v", json!(2)),
        ("/payload/o/k46/t", json!(3)),
        ("/payload/o/k46/f", json!(-1)),
        ("/payload/o/k46/f", json!(1.5)),
        ("/payload/o/k46/f", json!(f64::INFINITY.to_bits())),
        ("/payload/o/k49/i", json!("1")),
        ("/payload/o/k41/a", json!(false)),
        ("/payload/o/k41/a/0/o/k78/s", json!("missing-prefix")),
        ("/payload/o/k41/a/0/o/k78/t", json!(99)),
    ] {
        let mut row = valid.clone();
        *row.pointer_mut(pointer)
            .ok_or(TestError::Missing("corruption target"))? = value;
        corruptions.push(row);
    }
    let mut missing = valid.clone();
    missing["payload"]["o"]
        .as_object_mut()
        .ok_or(TestError::Missing("nodes"))?
        .remove("k49");
    corruptions.push(missing);
    let mut excessive = valid.clone();
    excessive["payload"]["o"]["k41"]["a"] =
        json!(vec![valid["payload"]["o"]["k41"]["a"][0].clone(); 4097]);
    corruptions.push(excessive);
    for (index, row) in corruptions.into_iter().enumerate() {
        let result = engine_query(&c, rule, &[row], "id", "native");
        assert!(
            matches!(&result,Err(TestError::Engine{stderr,..}) if stderr.contains("Code: 395.") && stderr.contains("RSigma: invalid native JSON")),
            "case {index}: {result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_floating_values_round_trip_their_original_bits() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let mut bits = vec![
        0,
        1,
        0x8000000000000000,
        0x3ff0000000000000,
        0x7fefffffffffffff,
        0x0010000000000000,
    ];
    let mut state = 20261125_u64;
    for _ in 0..128 {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        if f64::from_bits(state).is_finite() {
            bits.push(state);
        }
    }
    let rows = bits
        .iter()
        .map(|bits| {
            c.project(&input(f64::from_bits(*bits)))
                .and_then(|event| c.native_row(&event))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let rule = "title: native\nlogsource: {category: test}\ndetection: {yes: {F|exists: true}, condition: yes}\n";
    let actual = engine_query(
        &c,
        rule,
        &rows,
        "id, reinterpretAsUInt64(JSONExtract(payload, 'F', 'Float64'))",
        "native",
    )?;
    let expected = bits
        .iter()
        .enumerate()
        .map(|(id, bits)| format!("{id}\t{bits}\n"))
        .collect::<String>();
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_keywords_feed_correlations_without_storage_metadata() -> TestResult {
    let c = Contract::from_json(&serde_json::to_vec(&spec())?)?;
    let rows = [-0.0, 1.0, -0.0]
        .into_iter()
        .map(|f| c.project(&input(f)).and_then(|event| c.native_row(&event)))
        .collect::<Result<Vec<_>, _>>()?;
    let rule = "title: native\nname: native\nlogsource: {category: test}\ndetection: {yes: ['-0.0'], condition: yes}\n";
    assert_eq!(engine_query(&c, rule, &rows, "id", "native")?, "0\n2\n");
    let correlation = format!(
        "{rule}---\ntitle: corr\nname: corr\ncorrelation:\n  type: event_count\n  rules: [native]\n  timespan: 10s\n  window: tumbling\n  group-by: [a.b]\n  condition: {{gte: 2}}\n"
    );
    assert_eq!(
        engine_query(&c, &correlation, &rows, "event_count", "corr")?,
        "2\n"
    );
    let metadata = rule.replace("'-0.0'", "'k41'");
    assert_eq!(engine_query(&c, &metadata, &rows, "id", "native")?, "");
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_maximum_object_depth_executes_without_losing_members() -> TestResult {
    let mut shape = json!({"type":"string"});
    let mut value = json!("needle");
    for _ in 0..10 {
        shape = json!({"type":"object","properties":{"n":shape}});
        value = json!({"n":value});
    }
    shape["path"] = json!(["e"]);
    let c = Contract::from_json(&serde_json::to_vec(
        &json!({"version":3,"dataset":"native","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"E":shape}}),
    )?)?;
    let row = c.native_row(&c.project(&json!({"e":value}))?)?;
    let field = format!("E{}", ".n".repeat(10));
    let rule = format!(
        "title: native\nlogsource: {{category: test}}\ndetection: {{s: {{{field}|cased: needle}}, condition: s}}\n"
    );
    assert_eq!(engine_query(&c, &rule, &[row], "id", "native")?, "0\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn standalone_decoder_physical_identifier_cannot_be_captured() -> TestResult {
    use rsigma_convert::backends::clickhouse::{
        TaggedJsonStorage, quote_literal_ident, str_literal,
    };
    let c = Contract::from_json(br#"{"version":3,"dataset":"test","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"S":{"path":["s"],"type":"string"}}}"#)?;
    let row = c.native_row(&c.project(&json!({"s":"clear"}))?)?;
    let schema = c.tagged_json_schema().ok_or(TestError::Missing("schema"))?;
    for storage in [TaggedJsonStorage::Json, TaggedJsonStorage::Text] {
        for column in ["payload", "__rsigma_native_document"] {
            let decoded = schema.decode_column(column, storage)?;
            let physical = str_literal(&serde_json::to_string(&row["payload"])?);
            let sql = format!(
                "SELECT {decoded} FROM (SELECT CAST({physical}, '{}') AS {}) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSV",
                storage.physical_type(),
                quote_literal_ident(column)?
            );
            assert_eq!(execute(&sql)?, "{\"S\":\"clear\"}\n");
        }
    }
    Ok(())
}
