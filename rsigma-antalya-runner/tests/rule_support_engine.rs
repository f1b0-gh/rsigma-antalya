//! Prepared-query execution against the pinned local engine; transport is tested separately.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::{
    PreparedSelect,
    source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan},
};
use rsigma_convert::backends::clickhouse::{ClickHouseBackend, quote_ident, str_literal};
use std::{
    collections::BTreeMap,
    io::Write,
    process::{Command, Stdio},
};
#[path = "rule_support_engine/canonical.rs"]
mod canonical;
#[path = "rule_support_engine/chains.rs"]
mod chains;
#[path = "rule_support_engine/ecspect.rs"]
mod ecspect;
#[path = "rule_support_engine/ecspect_arrays.rs"]
mod ecspect_arrays;
#[path = "support/ecspect_arrays.rs"]
mod ecspect_arrays_fixture;
#[path = "rule_support_engine/ecspect_cardinality.rs"]
mod ecspect_cardinality;
#[path = "rule_support_engine/ecspect_maps.rs"]
mod ecspect_maps;
#[path = "support/ecspect_maps.rs"]
mod ecspect_maps_fixture;
#[path = "rule_support_engine/ecspect_native.rs"]
mod ecspect_native;
#[path = "support/ecspect_native.rs"]
mod ecspect_native_fixture;
#[path = "rule_support_engine/ecspect_nested.rs"]
mod ecspect_nested;
#[path = "support/ecspect_nested.rs"]
mod ecspect_nested_fixture;
#[path = "rule_support_engine/ecspect_numeric.rs"]
mod ecspect_numeric;
#[path = "rule_support_engine/ecspect_recursive.rs"]
mod ecspect_recursive;
#[path = "rule_support_engine/ecspect_sequences.rs"]
mod ecspect_sequences;
#[path = "rule_support_engine/ecspect_trees.rs"]
mod ecspect_trees;
#[path = "rule_support_engine/ecspect_tuples.rs"]
mod ecspect_tuples;
#[path = "rule_support_engine/ecspect_variants.rs"]
mod ecspect_variants;
#[path = "rule_support_engine/mapping.rs"]
mod mapping;
#[path = "rule_support_engine/native_recursive.rs"]
mod native_recursive;
#[path = "rule_support_engine/source_bounds.rs"]
mod source_bounds;
#[path = "rule_support_engine/tagged.rs"]
mod tagged;

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error(transparent)]
    NativeOracle(#[from] ecspect_native_fixture::Error),
    #[error(transparent)]
    Eval(#[from] rsigma_eval::EvalError),
    #[error(transparent)]
    MapOracle(#[from] ecspect_maps_fixture::Error),
    #[error(transparent)]
    NestedOracle(#[from] ecspect_nested_fixture::Error),
    #[error(transparent)]
    ArrayOracle(#[from] ecspect_arrays_fixture::Error),
    #[error(transparent)]
    Projection(#[from] rsigma_antalya_runner::source::ecspect::ProjectionError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::ConvertError),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Qualified(#[from] rsigma_antalya_runner::data::QualifiedError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("fixture lacks {0}")]
    Missing(&'static str),
    #[error("engine writer panicked")]
    Writer,
    #[error("engine failed with {status}: {stderr}")]
    Engine {
        status: std::process::ExitStatus,
        stderr: String,
    },
}
fn execute(sql: &str) -> Result<String, TestError> {
    let command = std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?;
    let mut parts = command.split_whitespace();
    let mut child = Command::new(parts.next().ok_or(TestError::Missing("engine"))?)
        .args(parts)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut input = child.stdin.take().ok_or(TestError::Missing("stdin"))?;
    let output = std::thread::scope(|scope| -> Result<_, TestError> {
        let writer = scope.spawn(move || input.write_all(sql.as_bytes()));
        let out = child.wait_with_output()?;
        writer.join().map_err(|_| TestError::Writer)??;
        Ok(out)
    })?;
    if !output.status.success() {
        return Err(TestError::Engine {
            status: output.status,
            stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        });
    }
    Ok(String::from_utf8(output.stdout)?)
}
fn settings(query: &PreparedSelect) -> Result<String, TestError> {
    query
        .settings()
        .iter()
        .map(|(k, v)| Ok(format!("SET {}={};", quote_ident(k)?, str_literal(v))))
        .collect()
}
const RULE: &str = "title: input\nname: input\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}\n---\ntitle: session\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [input], timespan: 10s, window: session, gap: 3s, condition: {gte: 2}}\n";
fn source() -> Result<SourceManifest, TestError> {
    Ok(SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("E".into(), "String".into()),
            ],
        )?],
    )?)
}
fn query(from: i64, to: i64, origin: i64) -> Result<PreparedSelect, TestError> {
    prepare_scan(
        &rsigma_parser::parse_sigma_yaml(RULE)?,
        &source()?,
        ScanWindow::with_session_history(from, to, 10_000_000, origin)?,
    )?
    .pop()
    .ok_or(TestError::Missing("session query"))
}
fn bound(query: &PreparedSelect, window: ScanWindow) -> String {
    query
        .sql()
        .replace("{rsigma_tenant:String}", "'a'")
        .replace(
            "{rsigma_scan_from:Int64}",
            &window.scan_from_micros().to_string(),
        )
        .replace("{rsigma_as_of:Int64}", &window.as_of_micros().to_string())
        .replace(
            "{rsigma_emit_from:Int64}",
            &window.from_micros().to_string(),
        )
}
#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn completed_sessions_publish_once_and_refuse_truncated_history() -> Result<(), TestError> {
    let setup = "CREATE DATABASE fixture;CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),E String) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','0',fromUnixTimestamp64Micro(12000000),'a'),('a','1',fromUnixTimestamp64Micro(14000000),'a'),('a','2',fromUnixTimestamp64Micro(21000000),'a'),('a','3',fromUnixTimestamp64Micro(22000000),'a');";
    for (from, to, expected) in [
        (10_000_000, 15_000_000, ""),
        (15_000_000, 20_000_000, "12000000\t17000001\t2\n"),
        (20_000_000, 25_000_000, ""),
        (25_000_000, 30_000_000, "21000000\t25000001\t2\n"),
    ] {
        let draft = query(from, to, 0)?;
        let window = ScanWindow::with_session_history(from, to, 10_000_000, 0)?;
        let sql = format!(
            "{setup}{}SELECT toUnixTimestamp64Micro(first_seen),__rsigma_session_closed,event_count FROM ({});",
            settings(&draft)?,
            bound(&draft, window)
        );
        assert_eq!(execute(&sql)?, expected);
        let (restored, w) = SourceManifest::restore(
            draft
                .source_manifest()
                .ok_or(TestError::Missing("manifest"))?,
        )?;
        let replay = prepare_scan(&rsigma_parser::parse_sigma_yaml(RULE)?, &restored, w)?
            .pop()
            .ok_or(TestError::Missing("replay"))?;
        assert_eq!(draft.sql(), replay.sql());
        assert_eq!(draft.source_id(), replay.source_id());
    }
    let window = ScanWindow::with_session_history(20_000_000, 30_000_000, 10_000_000, 10_000_000)?;
    let draft = query(20_000_000, 30_000_000, 10_000_000)?;
    let error = execute(&format!(
        "{setup}{}SELECT * FROM ({});",
        settings(&draft)?,
        bound(&draft, window)
    ))
    .err()
    .ok_or(TestError::Missing("history refusal"))?;
    assert!(
        error.to_string().contains("incomplete session history"),
        "{error}"
    );
    Ok(())
}
#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn nested_ingestion_executes_through_qualified_preparation_with_required_settings()
-> Result<(), TestError> {
    let contract=rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"test","json_string_column":"data","logsource":{"category":"test"},"fields":{"Connections":{"path":["connections"],"type":"object","array":true,"properties":{"port":{"type":"int64"},"user":{"type":"string"}}}}}"#)?;
    let yaml = "title: nested\nid: 11111111-1111-4111-8111-111111111111\nsigma-version: 3\nlogsource: {category: test}\ndetection: {sel: {'Connections[any]': {port: 443, user: admin}}, condition: sel}";
    let mut b = ClickHouseBackend::new();
    b.table = "events".into();
    b.event_id_field = Some("id".into());
    b.as_of_unix_micros = Some(100);
    let columns = BTreeMap::from([
        ("id".into(), "UInt32".into()),
        ("data".into(), "String".into()),
    ]);
    let draft = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(yaml)?,
        &columns,
        b,
        BTreeMap::new(),
    )?
    .queries
    .pop()
    .ok_or(TestError::Missing("nested query"))?;
    assert_eq!(
        draft
            .settings()
            .get("short_circuit_function_evaluation")
            .map(String::as_str),
        Some("disable")
    );
    let mut sql = "CREATE TABLE events(id UInt32,data String) ENGINE=Memory;".to_owned();
    for (i, raw) in [
        r#"{"connections":[{"port":443,"user":"admin"}]}"#,
        r#"{"connections":[{"port":443,"user":"user"},{"port":80,"user":"admin"}]}"#,
    ]
    .iter()
    .enumerate()
    {
        let row = contract.native_row(&contract.project_json(raw.as_bytes())?)?;
        sql.push_str(&format!(
            "INSERT INTO events VALUES ({i},{});",
            str_literal(row["data"].as_str().ok_or(TestError::Missing("payload"))?)
        ));
    }
    sql.push_str(&settings(&draft)?);
    sql.push_str(&format!("SELECT id FROM ({});", draft.sql()));
    assert_eq!(execute(&sql)?, "0\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn literal_output_and_nullable_fieldrefs_execute_after_runner_preparation() -> Result<(), TestError>
{
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"test","json_string_column":"data","logsource":{"category":"test"},"fields":{"A":{"path":["a"],"type":"float64","optional":true,"nullable":true},"B":{"path":["b"],"type":"float64","optional":true,"nullable":true},"data":{"path":["label"],"type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: literal reference\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {'A|fieldref|cased': B}, condition: sel}\nfields: [data]",
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.table = "events".into();
    backend.as_of_unix_micros = Some(100);
    backend.event_id_field = Some("id".into());
    let draft = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rules,
        &BTreeMap::from([
            ("id".into(), "UInt32".into()),
            ("data".into(), "String".into()),
        ]),
        backend,
        BTreeMap::new(),
    )?
    .queries
    .pop()
    .ok_or(TestError::Missing("literal query"))?;
    let mut sql = "CREATE TABLE events(id UInt32,data String) ENGINE=Memory;".to_owned();
    for (id, raw) in [
        r#"{"a":null,"b":null,"label":"nulls"}"#,
        r#"{"a":0.0,"b":-0.0,"label":"zeros"}"#,
        r#"{"a":1.0,"b":1.0000000000000002,"label":"different"}"#,
        r#"{"a":null,"label":"missing"}"#,
    ]
    .iter()
    .enumerate()
    {
        let row = contract.native_row(&contract.project_json(raw.as_bytes())?)?;
        sql.push_str(&format!(
            "INSERT INTO events VALUES ({id},{});",
            str_literal(row["data"].as_str().ok_or(TestError::Missing("payload"))?)
        ));
    }
    sql.push_str(&settings(&draft)?);
    sql.push_str(&format!(
        "SELECT toString(data) AS label FROM ({}) ORDER BY label;",
        draft.sql()
    ));
    assert_eq!(execute(&sql)?, "nulls\nzeros\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn structured_references_execute_after_contract_projection_and_runner_preparation()
-> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"test","json_string_column":"data","logsource":{"category":"test"},"fields":{"Members":{"path":["members"],"type":"object","array":true,"properties":{"value":{"type":"string","array":true,"element_nullable":true,"optional":true,"nullable":true}}},"Expected":{"path":["expected"],"type":"string","array":true,"element_nullable":true,"optional":true,"nullable":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: structured reference\nid: 22222222-2222-4222-8222-222222222222\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  sel:\n    Members[any]:\n      value|fieldref: Expected\n  condition: sel\n",
    )?;
    let mut backend = ClickHouseBackend::new();
    backend.table = "events".into();
    backend.as_of_unix_micros = Some(100);
    backend.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("id".into(), "UInt32".into()),
        ("data".into(), "String".into()),
    ]);
    let draft = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rules,
        &columns,
        backend,
        BTreeMap::new(),
    )?
    .queries
    .pop()
    .ok_or(TestError::Missing("structured query"))?;
    let mut sql = "CREATE TABLE events(id UInt32,data String) ENGINE=Memory;".to_owned();
    for (id, raw) in [
        r#"{"members":[{"value":["X",null]}],"expected":["X",null]}"#,
        r#"{"members":[{"value":["x"]}],"expected":["X"]}"#,
        r#"{"members":[{"value":["a","b"]}],"expected":["b","a"]}"#,
        r#"{"members":[{"value":[]}],"expected":[]}"#,
        r#"{"members":[{"value":null}],"expected":null}"#,
        r#"{"members":[{}],"expected":null}"#,
        r#"{"members":[{"value":null}]}"#,
    ]
    .iter()
    .enumerate()
    {
        let row = contract.native_row(&contract.project_json(raw.as_bytes())?)?;
        sql.push_str(&format!(
            "INSERT INTO events VALUES ({id},{});",
            str_literal(row["data"].as_str().ok_or(TestError::Missing("payload"))?)
        ));
    }
    sql.push_str(&settings(&draft)?);
    sql.push_str(&format!("SELECT id FROM ({}) ORDER BY id;", draft.sql()));
    assert_eq!(execute(&sql)?, "0\n3\n4\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn completed_value_sessions_use_accumulator_anchors_and_keep_excluded_evidence()
-> Result<(), TestError> {
    let source = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("E".into(), "String".into()),
                ("Value".into(), "Nullable(String)".into()),
            ],
        )?],
    )?;
    let yaml = RULE
        .replace("type: event_count", "type: value_sum")
        .replace("condition: {gte: 2}", "condition: {field: Value, gte: 0}");
    let collection = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let setup = "CREATE DATABASE fixture;CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),E String,Value Nullable(String)) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','0',fromUnixTimestamp64Micro(12000000),'a',NULL),('a','1',fromUnixTimestamp64Micro(14000000),'a','2'),('a','2',fromUnixTimestamp64Micro(17000000),'a','invalid'),('a','3',fromUnixTimestamp64Micro(21000000),'a','4'),('a','4',fromUnixTimestamp64Micro(25000000),'a',NULL);";
    for (from, to, expected) in [
        (10_000_000, 15_000_000, ""),
        (15_000_000, 20_000_000, "14000000\t17000001\t2\t3\n"),
        (20_000_000, 25_000_000, "21000000\t24000001\t4\t1\n"),
        (25_000_000, 30_000_000, ""),
    ] {
        let window = ScanWindow::with_session_history(from, to, 10_000_000, 0)?;
        let draft = prepare_scan(&collection, &source, window)?
            .pop()
            .ok_or(TestError::Missing("value session query"))?;
        assert_eq!(
            execute(&format!(
                "{setup}{}SELECT toUnixTimestamp64Micro(first_seen),__rsigma_session_closed,value_sum,length(__rsigma_contributions) FROM ({});",
                settings(&draft)?,
                bound(&draft, window)
            ))?,
            expected
        );
        let (restored, w) = SourceManifest::restore(
            draft
                .source_manifest()
                .ok_or(TestError::Missing("value session manifest"))?,
        )?;
        let replay = prepare_scan(&collection, &restored, w)?
            .pop()
            .ok_or(TestError::Missing("value session replay"))?;
        assert_eq!(draft.sql(), replay.sql());
        assert_eq!(draft.source_id(), replay.source_id());
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn keywords_execute_on_projected_values_through_runner_preparation() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"keywords","json_string_column":"data","logsource":{"category":"test"},"fields":{"Messages":{"path":["messages"],"type":"object","array":true,"properties":{"text":{"type":"string"},"number":{"type":"float64"}}}}}"#)?;
    let yaml = "title: keywords\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {'|all': [k, '-0.0']}, condition: sel}";
    let mut backend = ClickHouseBackend::new();
    backend.table = "events".into();
    backend.event_id_field = Some("id".into());
    backend.as_of_unix_micros = Some(100);
    let draft = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(yaml)?,
        &BTreeMap::from([
            ("id".into(), "UInt32".into()),
            ("data".into(), "String".into()),
        ]),
        backend,
        BTreeMap::new(),
    )?
    .queries
    .pop()
    .ok_or(TestError::Missing("keyword query"))?;
    let mut sql = String::from("CREATE TABLE events(id UInt32,data String) ENGINE=Memory;");
    for (i, raw) in [
        r#"{"messages":[{"text":"\u212a","number":-0.0}]}"#,
        r#"{"messages":[{"text":"k","number":0.0}]}"#,
        r#"{"messages":[{"text":"x","number":-0.0}],"hidden":"k"}"#,
    ]
    .iter()
    .enumerate()
    {
        let row = contract.native_row(&contract.project_json(raw.as_bytes())?)?;
        sql.push_str(&format!(
            "INSERT INTO events VALUES ({i},{});",
            str_literal(row["data"].as_str().ok_or(TestError::Missing("payload"))?)
        ));
    }
    sql.push_str(&settings(&draft)?);
    sql.push_str(&format!("SELECT id FROM ({});", draft.sql()));
    assert_eq!(execute(&sql)?, "0\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_keywords_preserve_types_through_runner_preparation() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":1,"dataset":"keywords","logsource":{"category":"test"},"fields":{"Message":{"path":["message"],"column":"message","type":"string"},"Number":{"path":["number"],"column":"n","type":"float64"}}}"#)?;
    let yaml = "title: native keywords\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {'|all': [k, '-0.0']}, condition: sel}";
    let mut backend = ClickHouseBackend::new();
    backend.table = "events".into();
    backend.event_id_field = Some("id".into());
    backend.as_of_unix_micros = Some(100);
    let draft = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(yaml)?,
        &BTreeMap::from([
            ("id".into(), "UInt32".into()),
            ("message".into(), "String".into()),
            ("n".into(), "Float64".into()),
            ("hidden".into(), "String".into()),
        ]),
        backend,
        BTreeMap::new(),
    )?
    .queries
    .pop()
    .ok_or(TestError::Missing("native keyword query"))?;
    let setup =
        "CREATE TABLE events(id UInt32,message String,n Float64,hidden String) ENGINE=Memory;";
    let sql = format!(
        "{setup} INSERT INTO events VALUES (0,'K',-0.0,''),(1,'k',0.0,''),(2,'x',-0.0,'k'); {} SELECT id FROM ({});",
        settings(&draft)?,
        draft.sql()
    );
    assert_eq!(execute(&sql)?, "0\n");
    let invalid = format!(
        "{setup} INSERT INTO events VALUES (0,'k -0.0',nan,''); {} SELECT id FROM ({});",
        settings(&draft)?,
        draft.sql()
    );
    let error = execute(&invalid)
        .err()
        .ok_or(TestError::Missing("nonfinite input rejection"))?;
    assert!(
        error
            .to_string()
            .contains("unsupported or nonfinite native keyword value"),
        "{error}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_keyword_literal_columns_survive_frozen_source_projection() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"keywords","logsource":{"category":"test"},"fields":{"Values":{"path":["v"],"column":"true","state_column":"null","type":"string","array":true,"optional":true,"nullable":true}}}"#)?;
    let source = SourceManifest::new(
        "keywords".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("true".into(), "Array(String)".into()),
                ("null".into(), "UInt8".into()),
            ],
        )?],
    )?;
    let rule = rsigma_parser::parse_sigma_yaml(
        "title: native keywords\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: [needle], condition: sel}",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let draft =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rule, &source, window)?
            .queries
            .pop()
            .ok_or(TestError::Missing("frozen keyword query"))?;
    let sql = format!(
        "CREATE DATABASE fixture; CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),`true` Array(String),`null` UInt8) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','0',fromUnixTimestamp64Micro(1),['needle'],2),('a','1',fromUnixTimestamp64Micro(2),[],0); {} SELECT id FROM ({});",
        settings(&draft)?,
        bound(&draft, window)
    );
    assert_eq!(execute(&sql)?, "0\n");
    for drift in [
        sql.replace("`true` Array(String)", "`true` Array(Nullable(String))"),
        sql.replace("`null` UInt8", "`null` UInt16"),
    ] {
        let error = execute(&drift)
            .err()
            .ok_or(TestError::Missing("frozen source type drift rejection"))?;
        assert!(
            error.to_string().contains("qualified column type mismatch"),
            "{error}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn tagged_json_survives_frozen_deduplication_and_refuses_drift() -> Result<(), TestError> {
    use serde_json::json;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"native","tagged_json_column":"data",
        "logsource":{"category":"test"},"fields":{
            "S":{"path":["s"],"type":"string"},
            "F":{"path":["f"],"type":"float64"},
            "A":{"path":["a"],"type":"object","array":true,"element_nullable":true,
                "properties":{"x":{"type":"string","optional":true}}}
        }
    }))?)?;
    let source = SourceManifest::new(
        "native".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("data".into(), "JSON".into()),
            ],
        )?],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native frozen\nsigma-version: 3\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection:\n  sel:\n    S|cased: '2026-11-25T12:34:56.123456Z'\n    A[any]: {x: needle}\n  words: ['-0.0']\n  condition: sel and words\n",
    )?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let query =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?
            .queries
            .pop()
            .ok_or(TestError::Missing("native frozen query"))?;
    let row = |id: &str, float: f64| -> Result<serde_json::Value, TestError> {
        let event = contract.project(
            &json!({"s":"2026-11-25T12:34:56.123456Z","f":float,"a":[null,{}, {"x":"needle"}]}),
        )?;
        let mut row = contract.native_row(&event)?;
        row["tenant"] = json!("a");
        row["id"] = json!(id);
        row["ts"] = json!(1);
        Ok(row)
    };
    let matching = row("0", -0.0)?;
    let other = row("1", 0.0)?;
    let run = |rows: &[serde_json::Value], physical_type: &str| -> Result<String, TestError> {
        let mut sql = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),data {physical_type}) ENGINE=MergeTree ORDER BY id; INSERT INTO fixture.events FORMAT JSONEachRow\n"
        );
        for row in rows {
            sql.push_str(&serde_json::to_string(row)?);
            sql.push('\n');
        }
        sql.push('\n');
        sql.push_str(&settings(&query)?);
        sql.push_str(&format!(
            "SELECT id FROM ({}) ORDER BY id;",
            bound(&query, window)
        ));
        execute(&sql)
    };
    assert_eq!(
        run(&[matching.clone(), other, matching.clone()], "JSON")?,
        "0\n"
    );
    let mut drift = matching.clone();
    drift["data"] = json!(serde_json::to_string(&drift["data"])?);
    let mut malformed = matching.clone();
    malformed["data"]["c"] = json!("wrong contract");
    for (rows, ty, message) in [
        (
            vec![matching.clone(), row("0", 0.0)?],
            "JSON",
            "conflicting or empty event identity",
        ),
        (
            vec![drift],
            "String",
            "tagged JSON physical column type mismatch",
        ),
        (
            vec![malformed],
            "JSON",
            "invalid native JSON envelope or contract identity",
        ),
    ] {
        let error = run(&rows, ty)
            .err()
            .ok_or(TestError::Missing("native frozen refusal"))?;
        let text = error.to_string();
        assert!(
            text.contains("Code: 395") && text.contains(message),
            "{text}"
        );
    }
    Ok(())
}

#[path = "rule_support_engine/ecspect_timestamps.rs"]
mod ecspect_timestamps;

#[path = "rule_support_engine/tagged_batch.rs"]
mod tagged_batch;
