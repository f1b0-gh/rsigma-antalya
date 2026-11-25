use super::*;

fn source() -> Result<SourceManifest, TestError> {
    let hot = SourceSpec::new(
        "fixture".into(),
        "hot".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        [
            ("id", "String"),
            ("ts", "DateTime64(6,'UTC')"),
            ("tenant", "String"),
            ("a", "Nullable(String)"),
            ("b", "Nullable(String)"),
            ("sa", "UInt8"),
            ("sb", "UInt8"),
            ("unused", "UInt64"),
        ]
        .into_iter()
        .map(|(n, t)| (n.into(), t.into()))
        .collect(),
    )?
    .with_column_mapping(
        [
            ("id", "id"),
            ("ts", "ts"),
            ("tenant", "tenant"),
            ("a", "b"),
            ("b", "a"),
            ("a_state", "sb"),
            ("b_state", "sa"),
        ]
        .into_iter()
        .map(|(n, p)| (n.into(), p.into()))
        .collect(),
    )?;
    let cold = SourceSpec::new(
        "fixture".into(),
        "cold".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(2),
        },
        [
            ("event", "String"),
            ("time", "DateTime64(6,'UTC')"),
            ("team", "String"),
            ("raw.value", "Nullable(String)"),
            ("other", "Nullable(String)"),
            ("state", "UInt8"),
            ("other_state", "UInt8"),
            ("extra", "UInt64"),
        ]
        .into_iter()
        .map(|(n, t)| (n.into(), t.into()))
        .collect(),
    )?
    .with_column_mapping(
        [
            ("id", "event"),
            ("ts", "time"),
            ("tenant", "team"),
            ("a", "raw.value"),
            ("b", "other"),
            ("a_state", "state"),
            ("b_state", "other_state"),
        ]
        .into_iter()
        .map(|(n, p)| (n.into(), p.into()))
        .collect(),
    )?;
    Ok(SourceManifest::new(
        "test".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![hot, cold],
    )?)
}
fn setup() -> String {
    "CREATE DATABASE fixture;
CREATE TABLE fixture.hot(id String,ts DateTime64(6,'UTC'),tenant String,a Nullable(String),b Nullable(String),sa UInt8,sb UInt8,unused UInt64) ENGINE=MergeTree ORDER BY id;
CREATE TABLE fixture.cold(event String,time DateTime64(6,'UTC'),team String,`raw.value` Nullable(String),other Nullable(String),state UInt8,other_state UInt8,extra UInt64) ENGINE=MergeTree ORDER BY event;
INSERT INTO fixture.hot VALUES ('0','1970-01-01 00:00:01','a','other','needle',2,2,1),('1','1970-01-01 00:00:02','a','other',NULL,2,0,1),('2','1970-01-01 00:00:02','a','other',NULL,2,1,1);
INSERT INTO fixture.cold VALUES ('0','1970-01-01 00:00:01','a','needle','other',2,2,999),('3','1970-01-01 00:00:03','a','needle','other',2,2,999);
".into()
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn mapped_flat_states_and_alias_swaps_keep_exact_rules_and_deduplication() -> Result<(), TestError>
{
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"a","state_column":"a_state","type":"string","optional":true,"nullable":true},"F":{"path":["f"],"column":"b","state_column":"b_state","type":"string","optional":true,"nullable":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: hits\nname: hits\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: needle, F: other}, condition: sel}\n---\ntitle: missing\nid: 22222222-2222-4222-8222-222222222222\nlogsource: {category: test}\ndetection: {sel: {E|exists: false}, condition: sel}\n---\ntitle: explicit null\nid: 33333333-3333-4333-8333-333333333333\nlogsource: {category: test}\ndetection: {sel: {E: null}, present: {E|exists: true}, condition: sel and present}\n---\ntitle: count\ngenerate: true\nid: 44444444-4444-4444-8444-444444444444\ncorrelation: {type: event_count, rules: [hits], window: tumbling, timespan: 10s, condition: {gte: 1}}\n",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source()?, window)?;
    assert_eq!(prepared.queries.len(), 4);
    for query in &prepared.queries {
        let (select, expected) = match query.rule_id().as_bytes().first() {
            Some(b'1') => ("id", "0\n3\n"),
            Some(b'2') => ("id", "1\n"),
            Some(b'3') => ("id", "2\n"),
            Some(b'4') => ("event_count", "2\n"),
            _ => return Err(TestError::Missing("rule identity")),
        };
        let sql = format!(
            "{}{}SELECT {select} FROM ({}) ORDER BY 1;",
            setup(),
            settings(query)?,
            bound(query, window)
        );
        assert_eq!(execute(&sql)?, expected, "{}", query.rule_id());
    }
    let query = prepared
        .queries
        .iter()
        .find(|q| q.rule_id().starts_with('1'))
        .ok_or(TestError::Missing("hits"))?;
    for bad in [
        setup().replace("'a','needle','other'", "'a','changed','other'"),
        setup().replace("sb UInt8", "sb UInt16"),
    ] {
        let sql = format!(
            "{bad}{}SELECT id FROM ({});",
            settings(query)?,
            bound(query, window)
        );
        let error = execute(&sql)
            .err()
            .ok_or(TestError::Missing("mapped source refusal"))?;
        assert!(error.to_string().contains("Code: 395"), "{error}");
    }
    Ok(())
}
