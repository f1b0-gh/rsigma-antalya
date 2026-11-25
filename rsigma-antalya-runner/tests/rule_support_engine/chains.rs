use super::*;

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn qualified_chain_uses_emitted_group_aliases() -> Result<(), TestError> {
    let fixture: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../../tests/sigma-execution/fixtures/chained_qualified_groups_flat.json"
    ))?;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(
        fixture
            .get("data_contract")
            .ok_or(TestError::Missing("contract"))?,
    )?)?;
    let rule = fixture
        .get("rule")
        .and_then(serde_json::Value::as_str)
        .ok_or(TestError::Missing("rule"))?
        .replace(
            "title: root\n",
            "title: root\nid: 44444444-4444-4444-8444-444444444444\n",
        );
    let columns = BTreeMap::from([
        ("id".into(), "UInt32".into()),
        ("timestamp".into(), "DateTime64(6,'UTC')".into()),
        ("physical_e".into(), "String".into()),
        ("physical_user".into(), "String".into()),
    ]);
    let mut backend = ClickHouseBackend::new();
    backend.table = "events".into();
    backend.event_id_field = Some("id".into());
    backend.as_of_unix_micros = Some(101_000_000);
    let prepared = rsigma_antalya_runner::data::prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(&rule)?,
        &columns,
        backend,
        BTreeMap::new(),
    )?;
    let query = prepared
        .queries
        .iter()
        .find(|q| q.rule_id() == "44444444-4444-4444-8444-444444444444")
        .ok_or(TestError::Missing("root query"))?;
    let sql = format!(
        "CREATE TABLE events(id UInt32,timestamp DateTime64(6,'UTC'),physical_e String,physical_user String) ENGINE=Memory;\nINSERT INTO events VALUES (0,'1970-01-01 00:01:40','a','alice'),(1,'1970-01-01 00:01:41','a','alice');\n{}SELECT Account,event_count FROM ({});",
        settings(query)?,
        query.sql(),
    );
    assert_eq!(execute(&sql)?, "alice\t2\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn frozen_event_scans_replay_reset_and_emit_only_the_requested_interval() -> Result<(), TestError> {
    let yaml = RULE.replace("title: session", "title: session\nrsigma.action: reset");
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let setup = "CREATE DATABASE fixture;CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),E String) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','0',fromUnixTimestamp64Micro(12000001),'a'),('a','1',fromUnixTimestamp64Micro(14000002),'a'),('a','2',fromUnixTimestamp64Micro(21000003),'a'),('a','3',fromUnixTimestamp64Micro(22000004),'a');";
    for (from, to, expected) in [
        (10_000_000, 20_000_000, "14000002\t1\t2\t[1,[0,0]]\n"),
        (20_000_000, 30_000_000, "22000004\t3\t2\t[1,[0,0]]\n"),
    ] {
        let window = ScanWindow::with_session_history(from, to, 10_000_000, 0)?;
        let draft = rsigma_antalya_runner::source::prepare_scan_events(&rules, &source()?, window)?
            .pop()
            .ok_or(TestError::Missing("event query"))?;
        let sql = format!(
            "{setup}{}SELECT toUnixTimestamp64Micro(correlation_timestamp),correlation_event_id,correlation_value,correlation_dispatch FROM ({}) ORDER BY correlation_timestamp;",
            settings(&draft)?,
            bound(&draft, window)
        );
        assert_eq!(execute(&sql)?, expected);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn frozen_event_scans_preserve_retained_anchor_and_exact_contributions() -> Result<(), TestError> {
    let yaml = RULE.replace(
        "title: session",
        "title: session\nrsigma.max_group_entries: '2'",
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let setup = "CREATE DATABASE fixture;CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),E String) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','0',fromUnixTimestamp64Micro(12000001),'a'),('a','1',fromUnixTimestamp64Micro(14000002),'a'),('a','2',fromUnixTimestamp64Micro(15000003),'a'),('a','3',fromUnixTimestamp64Micro(16000004),'a'),('a','4',fromUnixTimestamp64Micro(18000005),'a');";
    for (from, to, expected) in [
        (10_000_000, 16_000_000, "1\t2\t0,1\n2\t2\t0,2\n"),
        (16_000_000, 20_000_000, "3\t2\t0,3\n4\t2\t0,4\n"),
    ] {
        let window = ScanWindow::with_session_history(from, to, 10_000_000, 0)?;
        let draft = rsigma_antalya_runner::source::prepare_scan_events(&rules, &source()?, window)?
            .pop()
            .ok_or(TestError::Missing("event query"))?;
        let sql = format!(
            "{setup}{}SELECT correlation_event_id,correlation_value,arrayStringConcat(arrayMap(e -> e.2,__rsigma_contributions),',') FROM ({}) ORDER BY correlation_timestamp;",
            settings(&draft)?,
            bound(&draft, window)
        );
        assert_eq!(execute(&sql)?, expected);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn qualified_numeric_json_replay_preserves_values_and_original_display() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"numbers","json_string_column":"data","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"type":"string"},"N":{"path":["N"],"type":"number"}}}"#)?;
    let source = SourceManifest::new(
        "numbers".into(),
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
                ("data".into(), "String".into()),
            ],
        )?],
    )?;
    // Keep the lexical form: serializing serde_json::Value would erase the input boundary.
    let bodies = [
        r#"{"E":"a","N":18446744073709551616,"id":18446744073709551616}"#,
        r#"{"E":"a","N":18446744073709551615,"id":18446744073709551615}"#,
    ];
    let values = bodies
        .iter()
        .map(|body| {
            let value: serde_json::Value = serde_json::from_str(body)?;
            value["N"]
                .as_f64()
                .ok_or(TestError::Missing("numeric oracle"))
        })
        .collect::<Result<Vec<_>, TestError>>()?;
    assert_eq!(values[0].to_bits(), values[1].to_bits());
    let setup = format!(
        "CREATE DATABASE fixture; CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),data String) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','first',fromUnixTimestamp64Micro(1000000),{}),('a','second',fromUnixTimestamp64Micro(2000000),{});",
        str_literal(bodies[0]),
        str_literal(bodies[1])
    );
    let window = ScanWindow::with_session_history(0, 3_000_000, 10_000_000, -10_000_000)?;
    for (kind, expected) in [
        ("event_count", 2.0_f64),
        ("value_count", 1.0),
        ("value_sum", values.iter().sum()),
        ("value_avg", values[0]),
        ("value_median", values[0]),
        ("value_percentile", values[0]),
    ] {
        for mode in ["full", "refs"] {
            let field = if kind == "event_count" {
                ""
            } else {
                "field: N, "
            };
            let yaml = format!(
                "title: input\nname: input\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {{category: test}}\ndetection: {{s: {{E: a}}, condition: s}}\n---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\nrsigma.correlation_event_mode: {mode}\ncorrelation: {{type: {kind}, rules: [input], timespan: 10s, condition: {{{field}gte: 0}}}}\n"
            );
            let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let prepared = rsigma_antalya_runner::data::prepare_qualified_scan_events(
                &contract, &rules, &source, window,
            )?;
            assert!(prepared.report.is_compatible(), "{kind}/{mode}");
            let draft = prepared
                .queries
                .iter()
                .find(|q| q.rule_id() == "22222222-2222-4222-8222-222222222222")
                .ok_or(TestError::Missing("correlation query"))?;
            let display = if mode == "full" {
                "correlation_events"
            } else {
                "arrayMap(e -> e.id,correlation_event_refs)"
            };
            let output = execute(&format!(
                "{setup}{}SELECT reinterpretAsUInt64(toFloat64(correlation_value)) AS bits,{display} AS display FROM ({}) ORDER BY correlation_timestamp DESC LIMIT 1 FORMAT JSONEachRow;",
                settings(draft)?,
                bound(draft, window)
            ))?;
            let row: serde_json::Value = serde_json::from_str(output.trim())?;
            assert_eq!(
                row["bits"],
                serde_json::json!(expected.to_bits()),
                "{kind}/{mode}"
            );
            if mode == "full" {
                assert_eq!(row["display"], serde_json::json!(bodies), "{kind}/{mode}");
            } else {
                assert_eq!(
                    row["display"],
                    serde_json::json!(["1.8446744073709552e+19", "18446744073709551615"]),
                    "{kind}/{mode}"
                );
            }
        }
    }
    Ok(())
}
