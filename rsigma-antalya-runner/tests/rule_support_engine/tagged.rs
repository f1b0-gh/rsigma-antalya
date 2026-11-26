use super::*;
use serde_json::{Value, json};

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn mixed_carriers_deduplicate_canonical_events_before_detection_and_correlation()
-> Result<(), TestError> {
    mixed_carriers(false)
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn mapped_json_and_text_carriers_keep_contract_and_frozen_deduplication() -> Result<(), TestError> {
    mixed_carriers(true)
}

fn mixed_carriers(mapped: bool) -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../../../rsigma-data/examples/native-contract.json"
    ))?;
    let specs = [false, true]
        .into_iter()
        .enumerate()
        .map(|(index, text)| {
            let prefix = if mapped {
                if text { "cold_" } else { "hot_" }
            } else {
                ""
            };
            let source = SourceSpec::new(
                "fixture".into(),
                if text { "cold" } else { "hot" }.into(),
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(index as u128 + 1),
                },
                vec![
                    (format!("{prefix}id"), "String".into()),
                    (format!("{prefix}ts"), "DateTime64(6,'UTC')".into()),
                    (format!("{prefix}tenant"), "String".into()),
                    (
                        format!("{prefix}payload"),
                        if text { "String" } else { "JSON" }.into(),
                    ),
                ],
            )?;
            if mapped {
                source.with_column_mapping(
                    ["id", "ts", "tenant", "payload"]
                        .into_iter()
                        .map(|name| (name.into(), format!("{prefix}{name}")))
                        .collect(),
                )
            } else {
                Ok(source)
            }
        })
        .collect::<Result<Vec<_>, rsigma_antalya_runner::source::SourceError>>()?;
    let source = SourceManifest::new(
        "native".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        specs,
    )?;
    let rule = "title: hits\nname: hits\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: ['-0.0'], condition: sel}\n---\ntitle: count\ngenerate: true\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [hits], window: tumbling, timespan: 10s, condition: {gte: 1}}\n";
    let rules = rsigma_parser::parse_sigma_yaml(rule)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    assert_eq!(prepared.queries.len(), 2);
    let (restored, restored_window) = SourceManifest::restore(
        prepared.queries[0]
            .source_manifest()
            .ok_or(TestError::Missing("manifest"))?,
    )?;
    let replay = rsigma_antalya_runner::data::prepare_qualified_scan(
        &contract,
        &rules,
        &restored,
        restored_window,
    )?;
    assert_eq!(replay.queries[0].sql(), prepared.queries[0].sql());
    assert_eq!(
        replay.queries[0].source_id(),
        prepared.queries[0].source_id()
    );
    let event = contract.project_json(
        include_bytes!("../../../rsigma-data/examples/native-events.jsonl")
            .split(|b| *b == b'\n')
            .next()
            .ok_or(TestError::Missing("event"))?,
    )?;
    let physical = contract.native_row(&event)?;
    let mut matching = physical.clone();
    matching["id"] = json!("0");
    matching["ts"] = json!(1_000_000);
    matching["tenant"] = json!("a");
    let payload = &physical["payload"];
    // Different root-key order and whitespace must not become an identity conflict.
    let text = format!(
        "{{ \"v\" : 1, \"o\": {}, \"c\": {} }}",
        serde_json::to_string_pretty(&payload["o"])?,
        serde_json::to_string(&payload["c"])?
    );
    let mut overlap = matching.clone();
    overlap["payload"] = json!(text);
    let mut extra = overlap.clone();
    extra["id"] = json!("2");
    extra["ts"] = json!(2_000_000);
    let setup = |cold: &[Value]| -> Result<String, TestError> {
        let mut sql = String::from(if mapped {
            "CREATE DATABASE fixture; CREATE TABLE fixture.hot(hot_id String,hot_ts DateTime64(6,'UTC'),hot_tenant String,hot_payload JSON) ENGINE=MergeTree ORDER BY hot_id; CREATE TABLE fixture.cold(cold_id String,cold_ts DateTime64(6,'UTC'),cold_tenant String,cold_payload String) ENGINE=MergeTree ORDER BY cold_id; INSERT INTO fixture.hot FORMAT JSONEachRow\n"
        } else {
            "CREATE DATABASE fixture; CREATE TABLE fixture.hot(id String,ts DateTime64(6,'UTC'),tenant String,payload JSON) ENGINE=MergeTree ORDER BY id; CREATE TABLE fixture.cold(id String,ts DateTime64(6,'UTC'),tenant String,payload String) ENGINE=MergeTree ORDER BY id; INSERT INTO fixture.hot FORMAT JSONEachRow\n"
        });
        let physical = |row: &Value, prefix: &str| -> Result<Value, TestError> {
            if !mapped {
                return Ok(row.clone());
            }
            let object = row.as_object().ok_or(TestError::Missing("physical row"))?;
            Ok(Value::Object(
                object
                    .iter()
                    .map(|(name, value)| (format!("{prefix}{name}"), value.clone()))
                    .collect(),
            ))
        };
        sql.push_str(&serde_json::to_string(&physical(&matching, "hot_")?)?);
        sql.push_str("\n\nINSERT INTO fixture.cold FORMAT JSONEachRow\n");
        for row in cold {
            sql.push_str(&serde_json::to_string(&physical(row, "cold_")?)?);
            sql.push('\n');
        }
        sql.push('\n');
        Ok(sql)
    };
    let mut sql = setup(&[overlap.clone(), extra])?;
    for query in &prepared.queries {
        sql.push_str(&settings(query)?);
        let select = if query.rule_id().starts_with("1111") {
            "id"
        } else {
            "event_count"
        };
        sql.push_str(&format!(
            "SELECT {select} FROM ({}) ORDER BY 1;",
            bound(query, window)
        ));
    }
    assert_eq!(execute(&sql)?, "0\n2\n2\n");
    let mut conflicting = payload.clone();
    conflicting["o"]["k46"]["f"] = json!(0);
    overlap["payload"] = json!(serde_json::to_string(&conflicting)?);
    let mut sql = setup(&[overlap])?;
    let query = &prepared.queries[0];
    sql.push_str(&settings(query)?);
    sql.push_str(&format!("SELECT id FROM ({});", bound(query, window)));
    let error = execute(&sql)
        .err()
        .ok_or(TestError::Missing("conflicting decoded payload refusal"))?;
    let text = error.to_string();
    assert!(
        text.contains("Code: 395") && text.contains("conflicting or empty event identity"),
        "{text}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn timestamp_clock_decodes_tagged_carriers_before_time_filter() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../../../rsigma-data/examples/native-contract.json"
    ))?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: hit\nname: hit\nid: 11111111-1111-4111-8111-111111111111\nrsigma.timestamp_field: S\nlogsource: {category: test}\ndetection: {s: {I: 1}, condition: s}\n---\ntitle: clock\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [hit], timespan: 10s, condition: {gte: 1}}",
    )?;
    let event = contract.project_json(br#"{"s":"1970-01-01T00:00:01.5Z","f":0.0,"i":1,"u":2}"#)?;
    let row = contract.native_row(&event)?;
    let payload = serde_json::to_string(&row["payload"])?;
    let window = ScanWindow::with_session_history(0, 10_000_000, 10_000_000, -10_000_000)?;
    for ty in ["JSON", "String"] {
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
                    ("payload".into(), ty.into()),
                ],
            )?],
        )?;
        let prepared = rsigma_antalya_runner::data::prepare_qualified_scan_events(
            &contract, &rules, &source, window,
        )?;
        let draft = prepared
            .queries
            .iter()
            .find(|q| q.rule_id() == "22222222-2222-4222-8222-222222222222")
            .ok_or(TestError::Missing("tagged clock"))?;
        let sql = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.events(tenant String,id String,ts DateTime64(6,'UTC'),payload {ty}) ENGINE=Memory; INSERT INTO fixture.events VALUES ('a','one',fromUnixTimestamp64Micro(100000000),{}); {} SELECT correlation_event_id,toUnixTimestamp64Micro(correlation_timestamp) FROM ({});",
            rsigma_convert::backends::clickhouse::str_literal(&payload),
            settings(draft)?,
            bound(draft, window)
        );
        assert_eq!(execute(&sql)?, "one\t1000000\n");
        let (restored, w) = SourceManifest::restore(
            draft
                .source_manifest()
                .ok_or(TestError::Missing("tagged clock manifest"))?,
        )?;
        let replay = rsigma_antalya_runner::data::prepare_qualified_scan_events(
            &contract, &rules, &restored, w,
        )?;
        let replay = replay
            .queries
            .iter()
            .find(|q| q.rule_id() == draft.rule_id())
            .ok_or(TestError::Missing("tagged replay"))?;
        assert_eq!(replay.sql(), draft.sql());
        assert_eq!(replay.source_id(), draft.source_id());
    }
    Ok(())
}
