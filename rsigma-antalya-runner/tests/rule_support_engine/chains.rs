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
