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
