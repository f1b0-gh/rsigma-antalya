use super::*;
use serde_json::{Value, json};

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn mixed_carriers_deduplicate_canonical_events_before_detection_and_correlation()
-> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../../../rsigma-data/examples/native-contract.json"
    ))?;
    let specs = [false, true]
        .into_iter()
        .enumerate()
        .map(|(index, text)| {
            SourceSpec::new(
                "fixture".into(),
                if text { "cold" } else { "hot" }.into(),
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(index as u128 + 1),
                },
                vec![
                    ("id".into(), "String".into()),
                    ("ts".into(), "DateTime64(6,'UTC')".into()),
                    ("tenant".into(), "String".into()),
                    (
                        "payload".into(),
                        if text { "String" } else { "JSON" }.into(),
                    ),
                ],
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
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
        let mut sql = String::from(
            "CREATE DATABASE fixture; CREATE TABLE fixture.hot(id String,ts DateTime64(6,'UTC'),tenant String,payload JSON) ENGINE=MergeTree ORDER BY id; CREATE TABLE fixture.cold(id String,ts DateTime64(6,'UTC'),tenant String,payload String) ENGINE=MergeTree ORDER BY id; INSERT INTO fixture.hot FORMAT JSONEachRow\n",
        );
        sql.push_str(&serde_json::to_string(&matching)?);
        sql.push_str("\n\nINSERT INTO fixture.cold FORMAT JSONEachRow\n");
        for row in cold {
            sql.push_str(&serde_json::to_string(row)?);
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
