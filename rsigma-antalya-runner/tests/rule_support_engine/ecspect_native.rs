use super::{TestError, execute};
use rsigma_antalya_runner::source::ecspect::native::Decoder;
use sha2::{Digest, Sha256};

const DESCRIPTOR: &[u8] = include_bytes!("../fixtures/ecspect-native/descriptor.json");
const EVENTS: &str = include_str!("../fixtures/ecspect-native/events.jsonl");

#[test]
#[ignore = "requires RSIGMA_CLICKHOUSE_LOCAL and native.parquet mounted at /fixture-native/native.parquet"]
fn native_sdk_parquet_reconstructs_exact_logical_values_and_tokens() -> Result<(), TestError> {
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    let sql = format!(
        "SELECT {} AS __decoded_native FROM file('/fixture-native/native.parquet',Parquet) ORDER BY tupleElement(tupleElement(tupleElement(event,'value'),'id'),'value') FORMAT JSONEachRow;",
        decoder.expression()
    );
    let output = execute(&sql)?;
    let rows = output
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 4);
    for (row, expected) in rows.iter().zip(EVENTS.lines()) {
        let actual = row
            .get("__decoded_native")
            .and_then(serde_json::Value::as_str)
            .ok_or(TestError::Missing("decoded event"))?;
        assert_eq!(actual, expected);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(actual)?,
            serde_json::from_str::<serde_json::Value>(expected)?
        );
        let token = expected
            .split("\"pid\":")
            .nth(1)
            .and_then(|s| s.split('}').next())
            .ok_or(TestError::Missing("pid token"))?;
        assert!(
            actual.contains(&format!("\"pid\":{token}")),
            "original numeric token changed: {actual}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_dates_geo_dictionary_arrays_and_large_tokens_roundtrip_in_sql() -> Result<(), TestError> {
    let descriptor = include_bytes!("../fixtures/ecspect-native/representations/descriptor.json");
    let expected = include_str!("../fixtures/ecspect-native/representations/events.jsonl");
    let decoder = Decoder::compile(descriptor, Sha256::digest(descriptor).into())?;
    let sql = format!(
        "SELECT {} AS __decoded_native FROM file('/fixture-native/representations/native.parquet',Parquet) FORMAT JSONEachRow;",
        decoder.expression()
    );
    let output = execute(&sql)?;
    let mut actual = output
        .lines()
        .map(|line| -> Result<String, TestError> {
            let row: serde_json::Value = serde_json::from_str(line)?;
            Ok(row
                .get("__decoded_native")
                .and_then(serde_json::Value::as_str)
                .ok_or(TestError::Missing("decoded event"))?
                .into())
        })
        .collect::<Result<Vec<_>, _>>()?;
    actual.sort();
    let mut expected: Vec<_> = expected.lines().collect();
    expected.sort();
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_parquet_detection_rules_match_original_sdk_events() -> Result<(), TestError> {
    use rsigma_convert::backends::clickhouse::ClickHouseBackend;
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    let events = EVENTS
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let cases: [(&str, &[usize]); 9] = [
        ("    process.name: alice", &[1]),
        ("    process.name|exists: false", &[0]),
        ("    process.name[0]: same", &[2]),
        ("    dns.answers.data: same", &[1]),
        ("    dns.answers[any]:\n      name: alice", &[3]),
        // Dots in a dictionary key remain literal; an unmapped dotted field
        // is a structural path in the upstream event adapter.
        ("    container.labels.literal.key: v", &[]),
        ("    container.labels.x/y~z: ''", &[1]),
        ("    process.pid|gte: 9007199254740993", &[1]),
        ("    entity.raw.evidence.n|exists: true", &[1]),
    ];
    let mut sql = format!(
        "CREATE TABLE security_events ENGINE=Memory AS SELECT tupleElement(tupleElement(tupleElement(event,'value'),'id'),'value') AS id,{} AS payload FROM file('/fixture-native/native.parquet',Parquet);",
        decoder.expression()
    );
    let mut expected = String::new();
    for (case, (selection, ids)) in cases.iter().enumerate() {
        let rule = format!(
            "title: native\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n{selection}\n  condition: s\n"
        );
        let collection = rsigma_parser::parse_sigma_yaml(&rule)?;
        assert!(
            collection.diagnostics.is_empty(),
            "{:?}",
            collection.diagnostics
        );
        let mut oracle = rsigma_eval::Engine::new();
        oracle.add_collection(&collection)?;
        let matched = events
            .iter()
            .enumerate()
            .filter_map(|(index, event)| {
                (!oracle
                    .evaluate(&rsigma_eval::JsonEvent::owned(event.clone()))
                    .is_empty())
                .then_some(index)
            })
            .collect::<Vec<_>>();
        assert_eq!(matched, *ids, "oracle case {case}");
        let mut backend = ClickHouseBackend::new();
        backend.json_string_field = Some("payload".into());
        let converted = rsigma_convert::convert_collection(&backend, &collection, &[], "default")?;
        assert!(converted.errors.is_empty(), "{:?}", converted.errors);
        let query = converted
            .queries
            .first()
            .and_then(|r| r.queries.first())
            .ok_or(TestError::Missing("native rule query"))?;
        sql.push_str(&format!(
            "SELECT {case},id FROM ({query}) ORDER BY id FORMAT TSV;"
        ));
        for id in *ids {
            expected.push_str(&format!("{case}\t{id}\n"));
        }
    }
    assert_eq!(execute(&sql)?, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_unknown_states_and_null_active_text_are_refused() -> Result<(), TestError> {
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    let null_name =
        "CAST(tuple(2,CAST(NULL,'Nullable(String)'),[]),toTypeName(process.value.name))";
    for process in [
        "CAST(tuple(9,process.value),toTypeName(process))".into(),
        format!(
            "CAST(tuple(process.state,CAST(tuple({null_name},process.value.pid),toTypeName(process.value))),toTypeName(process))"
        ),
    ] {
        let sql = format!(
            "SELECT {} FROM (SELECT * REPLACE({process} AS process) FROM file('/fixture-native/native.parquet',Parquet)) FORMAT TSV;",
            decoder.expression()
        );
        match execute(&sql) {
            Err(TestError::Engine { stderr, .. })
                if stderr.contains("RSigma: invalid native ECSpect payload") => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(TestError::Missing("native malformed row refusal")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_source_projection_preserves_host_metadata_and_payload() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::ecspect::{Projection, native::MetadataColumns};
    let setup = "CREATE DATABASE fixture; CREATE TABLE fixture.native ENGINE=Memory AS SELECT *, 'team-a' AS host_tenant,concat('producer:',assumeNotNull(event.value.id.value)) AS host_event_id,parseDateTime64BestEffort(assumeNotNull(tupleElement(tupleElement(`@timestamp`,'value'),'text')),6,'UTC') AS host_time FROM file('/fixture-native/native.parquet',Parquet);";
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let selected = Projection::compile_native(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &columns,
        MetadataColumns {
            tenant: "host_tenant",
            event_id: "host_event_id",
            timestamp: "host_time",
        },
        "payload",
    )?;
    let output = execute(&format!(
        "{setup} DESCRIBE fixture.native FORMAT JSONEachRow; SELECT tenant,event_id,toUnixTimestamp64Micro(ts) AS micros,payload FROM ({}) ORDER BY event_id FORMAT JSONEachRow;",
        selected.select("fixture", "native")?
    ))?;
    let all = output
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let (schema, actual): (Vec<_>, Vec<_>) =
        all.into_iter().partition(|row| row.get("name").is_some());
    let observed = schema
        .iter()
        .map(|row| -> Result<_, TestError> {
            Ok((
                row["name"]
                    .as_str()
                    .ok_or(TestError::Missing("column name"))?
                    .to_owned(),
                row["type"]
                    .as_str()
                    .ok_or(TestError::Missing("column type"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<std::collections::BTreeMap<_, _>, _>>()?;
    assert_eq!(observed, columns.into_iter().collect());
    assert_eq!(actual.len(), 4);
    for (i, (row, event)) in actual.iter().zip(EVENTS.lines()).enumerate() {
        assert_eq!(row["tenant"], "team-a");
        assert_eq!(row["event_id"], format!("producer:{i}"));
        assert_eq!(row["micros"], (i + 1) * 1_000_000);
        assert_eq!(row["payload"], event);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_count_correlations_match_sdk_event_replay() -> Result<(), TestError> {
    use rsigma_convert::backends::clickhouse::{ClickHouseBackend, quote_ident, str_literal};
    use rsigma_eval::{CorrelationConfig, CorrelationEngine, JsonEvent};
    let rules = "title: base\nname: base\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {event.action: a}, condition: s}\n---\ntitle: EventCount\ncorrelation: {type: event_count, rules: [base], timespan: 10s, condition: {gte: 2}}\n---\ntitle: ValueCount\ncorrelation: {type: value_count, rules: [base], timespan: 10s, condition: {field: 'dns.answers[0].data', gte: 1}}\n---\ntitle: ArrayCount\ncorrelation: {type: value_count, rules: [base], timespan: 10s, condition: {field: dns.answers.data, gte: 1}}\n";
    let collection = rsigma_parser::parse_sigma_yaml(rules)?;
    assert!(
        collection.diagnostics.is_empty(),
        "{:?}",
        collection.diagnostics
    );
    let mut oracle = CorrelationEngine::new(CorrelationConfig::default());
    oracle.add_collection(&collection)?;
    let mut actual = std::collections::BTreeMap::new();
    for (i, line) in EVENTS.lines().enumerate() {
        let value: serde_json::Value = serde_json::from_str(line)?;
        for result in oracle.process_event_at(&JsonEvent::borrow(&value), (i + 1) as i64) {
            if let Some(correlation) = result.as_correlation() {
                actual
                    .entry(result.header.rule_title.clone())
                    .or_insert_with(Vec::new)
                    .push(correlation.aggregated_value);
            }
        }
    }
    assert_eq!(
        actual,
        std::collections::BTreeMap::from([
            ("EventCount".into(), vec![2.0]),
            ("ValueCount".into(), vec![1.0])
        ])
    );
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    let mut sql = format!(
        "CREATE TABLE security_events ENGINE=Memory AS SELECT assumeNotNull(event.value.id.value) AS id,parseDateTime64BestEffort(assumeNotNull(tupleElement(tupleElement(`@timestamp`,'value'),'text')),6,'UTC') AS timestamp,{} AS payload FROM file('/fixture-native/native.parquet',Parquet);",
        decoder.expression()
    );
    let mut backend = ClickHouseBackend::from_options(&std::collections::HashMap::from([
        ("json_string_field".into(), "payload".into()),
        ("event_id_field".into(), "id".into()),
        ("as_of_unix_micros".into(), "5000000".into()),
    ]));
    for (name, value) in backend.take_query_settings()? {
        sql.push_str(&format!(
            "SET {}={};",
            quote_ident(&name)?,
            str_literal(&value)
        ));
    }
    let converted = rsigma_convert::convert_collection(&backend, &collection, &[], "default")?;
    assert!(converted.errors.is_empty(), "{:?}", converted.errors);
    for (title, field) in [
        ("EventCount", "event_count"),
        ("ValueCount", "value_count"),
        ("ArrayCount", "value_count"),
    ] {
        let query = converted
            .queries
            .iter()
            .find(|q| q.rule_title == title)
            .and_then(|q| q.queries.first())
            .ok_or(TestError::Missing("native count query"))?;
        sql.push_str(&format!(
            "SELECT {},{field} FROM ({query}) FORMAT TSV;",
            str_literal(title)
        ));
    }
    assert_eq!(execute(&sql)?, "EventCount\t2\nValueCount\t1\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_sdk_rows_project_into_exact_canonical_envelopes() -> Result<(), TestError> {
    use rsigma_data::Contract;
    use serde_json::{Value, json};
    let decoder = Decoder::compile(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into())?;
    let c = Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"test.raw","tagged_json_column":"payload","fields":{
            "Name":{"path":["process","name"],"type":"string","scalar_or_array":true,"optional":true},
            "Pid":{"path":["process","pid"],"type":"number"},
            "Label":{"path":["container","labels","literal.key"],"type":"string","optional":true},
            "Answers":{"path":["dns","answers"],"type":"object","array":true,"optional":true,"properties":{
                "data":{"type":"string","optional":true},"name":{"type":"string","optional":true}
            }}
        }
    }))?)?;
    let paths = c
        .fields()
        .iter()
        .map(|(n, f)| (n.clone(), f.path.clone()))
        .collect();
    let expression = c
        .tagged_json_schema()
        .ok_or(TestError::Missing("schema"))?
        .encode_column("raw", &paths)?;
    let sql = format!(
        "CREATE TABLE native_raw ENGINE=Memory AS SELECT tupleElement(tupleElement(tupleElement(event,'value'),'id'),'value') AS id,{} AS raw FROM file('/fixture-native/native.parquet',Parquet); SELECT {expression} AS payload FROM native_raw ORDER BY id SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow;",
        decoder.expression()
    );
    let output = execute(&sql)?;
    let actual = output
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual.len(), 4);
    for (row, raw) in actual.iter().zip(EVENTS.lines()) {
        // serde_json preserve_order is enabled by runner dependencies. The
        // SQL envelope uses sorted keys independent of Cargo feature unification.
        let mut expected = c.native_row(&c.project_json(raw.as_bytes())?)?;
        expected.sort_all_objects();
        assert_eq!(
            row["payload"]
                .as_str()
                .ok_or(TestError::Missing("payload"))?,
            serde_json::to_string(&expected["payload"])?
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_contract_sources_execute_detection_and_count_after_restore() -> Result<(), TestError> {
    use super::{ScanWindow, SourceManifest, SourceSpec, SourceVersion, bound, settings};
    use rsigma_antalya_runner::source::ecspect::{Projection, native::MetadataColumns};
    use serde_json::json;
    use std::sync::Arc;
    let setup = "CREATE DATABASE fixture; CREATE TABLE fixture.native ENGINE=Memory AS SELECT *, 'a' AS host_tenant,concat('producer:',assumeNotNull(event.value.id.value)) AS host_event_id,parseDateTime64BestEffort(assumeNotNull(tupleElement(tupleElement(`@timestamp`,'value'),'text')),6,'UTC') AS host_time FROM file('/fixture-native/native.parquet',Parquet);";
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: native action\nname: native_action\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {Action: a}, condition: s}\n---\ntitle: native count\ngenerate: true\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [native_action], timespan: 10s, window: tumbling, condition: {gte: 2}}",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    for carrier in [3, 2, 1] {
        let mut spec = json!({"version":carrier,"dataset":"test.raw","logsource":{"category":"test"},"fields":{
            "Action":{"path":["event","action"],"column":"Action","type":"string"},
            "Label":{"path":["container","labels","literal.key"],"column":"Label","type":"string","optional":true}
        }});
        if carrier == 3 {
            spec["tagged_json_column"] = json!("payload");
        }
        if carrier == 2 {
            spec["json_string_column"] = json!("payload");
        }
        let c = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let selected = Arc::new(Projection::compile_native_contract(
            DESCRIPTOR,
            Sha256::digest(DESCRIPTOR).into(),
            "ecspect-native-typed-v1",
            &columns,
            MetadataColumns {
                tenant: "host_tenant",
                event_id: "host_event_id",
                timestamp: "host_time",
            },
            &c,
        )?);
        let source = SourceSpec::projected(
            "fixture".into(),
            "native".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            columns.clone(),
            Arc::clone(&selected),
            "sdk:canonical".into(),
        )?;
        let manifest = SourceManifest::new(
            "test.raw".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![source],
        )?;
        let prepared =
            rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &manifest, window)?;
        assert_eq!(prepared.queries.len(), 2);
        let saved = prepared
            .queries
            .first()
            .and_then(|q| q.source_manifest())
            .ok_or(TestError::Missing("native manifest"))?;
        let (mut restored, restored_window) = SourceManifest::restore(saved)?;
        restored.bind_projection("sdk:canonical", selected)?;
        let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
            &c,
            &rules,
            &restored,
            restored_window,
        )?;
        for query in &replay.queries {
            let (column, expected) = if query.rule_id().starts_with("1111") {
                ("event_id", "producer:0\nproducer:1\n")
            } else {
                ("event_count", "2\n")
            };
            let output = execute(&format!(
                "{setup}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
                settings(query)?,
                bound(query, window)
            ))?;
            assert_eq!(
                output,
                expected,
                "carrier {carrier}, rule {}",
                query.rule_id()
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn unchanged_native_files_derive_only_declared_publication_metadata() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::ecspect::{Projection, native::DocumentMetadata};
    let c = rsigma_data::Contract::from_json(include_bytes!(
        "../fixtures/ecspect-native/contract.json"
    ))?;
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let columns: Vec<_> = columns
        .into_iter()
        .filter(|(n, _)| !n.starts_with("host_"))
        .collect();
    let selected = Projection::compile_native_contract(
        DESCRIPTOR,
        Sha256::digest(DESCRIPTOR).into(),
        "ecspect-native-typed-v1",
        &columns,
        DocumentMetadata {
            tenant: "a",
            event_namespace: "p",
            event_id_path: &["event", "id"],
            utc_timestamp_path: &["@timestamp"],
        },
        &c,
    )?;
    let setup = "CREATE DATABASE fixture; CREATE TABLE fixture.native ENGINE=Memory AS SELECT * FROM file('/fixture-native/native.parquet',Parquet);";
    let sql = format!(
        "{setup} SELECT tenant,event_id,toUnixTimestamp64Micro(ts) AS micros,payload FROM ({}) ORDER BY event_id SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
        selected.select("fixture", "native")?
    );
    let output = execute(&sql)?;
    let rows = output
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 4);
    for (i, (row, raw)) in rows.iter().zip(EVENTS.lines()).enumerate() {
        assert_eq!(row["tenant"], "a");
        assert_eq!(row["event_id"], format!("70:3{i}"));
        assert_eq!(row["micros"], serde_json::json!((i + 1) * 1_000_000));
        let mut expected = c.native_row(&c.project_json(raw.as_bytes())?)?;
        expected.sort_all_objects();
        assert_eq!(row["payload"], serde_json::to_string(&expected["payload"])?);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned native fixture mount"]
fn native_document_metadata_refuses_missing_nontext_and_empty_identity() -> Result<(), TestError> {
    use rsigma_antalya_runner::source::ecspect::{Projection, native::DocumentMetadata};
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let columns: Vec<_> = columns
        .into_iter()
        .filter(|(n, _)| !n.starts_with("host_"))
        .collect();
    for (id, clock, filter, reason) in [
        (
            vec!["missing"],
            vec!["@timestamp"],
            "1",
            "native metadata path must contain text",
        ),
        (
            vec!["process", "pid"],
            vec!["@timestamp"],
            "1",
            "native metadata path must contain text",
        ),
        (
            vec!["container", "labels", "x/y~z"],
            vec!["@timestamp"],
            "event.value.id.value='1'",
            "missing native occurrence identity",
        ),
        (
            vec!["event", "id"],
            vec!["event", "action"],
            "1",
            "invalid ECSpect microsecond timestamp",
        ),
    ] {
        let selected = Projection::compile_native(
            DESCRIPTOR,
            Sha256::digest(DESCRIPTOR).into(),
            "ecspect-native-typed-v1",
            &columns,
            DocumentMetadata {
                tenant: "a",
                event_namespace: "p",
                event_id_path: &id,
                utc_timestamp_path: &clock,
            },
            "payload",
        )?;
        let sql = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.native ENGINE=Memory AS SELECT * FROM file('/fixture-native/native.parquet',Parquet) WHERE {filter}; SELECT * FROM ({}) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow;",
            selected.select("fixture", "native")?
        );
        match execute(&sql) {
            Err(TestError::Engine { stderr, .. }) if stderr.contains(reason) => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(TestError::Missing("native metadata refusal")),
        }
    }
    Ok(())
}
