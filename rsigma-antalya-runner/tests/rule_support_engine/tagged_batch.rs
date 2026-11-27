use super::*;
use rsigma_antalya_runner::batch::{BatchLimits, PreparedDetectionBatch};
use serde_json::{Value, json};

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn decoded_strings_preserve_overlapping_empty_and_negated_batch_members() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(br#"{"version":3,"dataset":"batch","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"type":"string"}}}"#)?;
    let selections = [
        ("{E: attack}", "sel"),
        ("{E|contains: tt}", "sel"),
        ("{E: other}", "sel"),
        ("{E: absent}", "sel"),
        ("{E|cidr: '10.0.0.0/8'}", "not sel"),
    ];
    let yaml = selections.iter().enumerate().map(|(i,(selection,condition))| format!(
        "title: member {i}\nid: 00000000-0000-4000-8000-{i:012}\nlogsource: {{category: test}}\ndetection: {{sel: {selection}, condition: {condition}}}\n"
    )).collect::<Vec<_>>().join("---\n");
    let source = SourceManifest::new(
        "batch".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "batch_events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            [
                ("tenant", "String"),
                ("id", "String"),
                ("ts", "DateTime64(6,'UTC')"),
                ("payload", "String"),
            ]
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect(),
        )?],
    )?;
    let window = ScanWindow::new(0, 10_000_000, 0)?;
    let prepared = rsigma_antalya_runner::data::prepare_qualified_scan(
        &contract,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &source,
        window,
    )?;
    let batch = PreparedDetectionBatch::new(prepared.queries, BatchLimits::default())?;
    assert_eq!(batch.members().len(), 5);
    assert!(
        batch
            .sql()
            .contains("JSONExtractString(__rsigma_original, 'E')")
    );
    let sql = batch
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
        );
    let mut settings = String::new();
    for (key, value) in batch.settings() {
        settings.push_str(&format!(
            "SET {}={};",
            quote_ident(key)?,
            str_literal(value)
        ));
    }
    let mut values = Vec::new();
    for (id, value) in ["attack", "ATTACK", "other", ""].iter().enumerate() {
        let event = contract.project_json(&serde_json::to_vec(&json!({"e":value}))?)?;
        let physical = contract.native_row(&event)?;
        values.push(format!(
            "('a','{id}',fromUnixTimestamp64Micro(1000000),{})",
            str_literal(&physical["payload"].to_string())
        ));
    }
    values.push(
        values
            .first()
            .ok_or(TestError::Missing("batch event"))?
            .clone(),
    );
    let expected = [(0,"0","attack"),(0,"1","ATTACK"),(1,"0","attack"),(1,"1","ATTACK"),(2,"2","other"),
        (4,"0","attack"),(4,"1","ATTACK"),(4,"2","other"),(4,"3","")].into_iter().map(|(rule,id,value)| json!({
            "__rsigma_batch_rule":rule,"tenant":"a","id":id,"ts":"1970-01-01 00:00:01.000000","payload":{"E":value}
        })).collect::<Vec<_>>();
    for compiled in [0, 1] {
        let mut statement = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.batch_events(tenant String,id String,ts DateTime64(6,'UTC'),payload String) ENGINE=Memory; INSERT INTO fixture.batch_events VALUES {};{settings} SET compile_expressions={compiled},min_count_to_compile_expression=1;",
            values.join(",")
        );
        for _ in 0..3 {
            statement.push_str(&format!(
                "SELECT * FROM ({sql}) ORDER BY __rsigma_batch_rule,id FORMAT JSONEachRow;"
            ));
        }
        let output = execute(&statement)?;
        let mut actual = Vec::new();
        for line in output.lines() {
            let mut row: Value = serde_json::from_str(line)?;
            let payload: Value = serde_json::from_str(
                row["payload"]
                    .as_str()
                    .ok_or(TestError::Missing("batch payload"))?,
            )?;
            row["payload"] = payload;
            actual.push(row);
        }
        let repeated = (0..3)
            .flat_map(|_| expected.iter().cloned())
            .collect::<Vec<_>>();
        assert_eq!(actual, repeated, "compiled={compiled}");
    }
    Ok(())
}
