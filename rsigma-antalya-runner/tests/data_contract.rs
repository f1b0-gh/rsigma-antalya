#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::data::{QualifiedError, prepare_qualified};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::Contract;
use std::collections::BTreeMap;
const RULE: &str = "title: test\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: attack}, condition: sel}\n";
#[test]
fn qualified_preparation_maps_fields_and_refuses_drift_before_returning_queries()
-> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for (ty, ok) in [("String", true), ("Float64", false)] {
        let mut backend = ClickHouseBackend::new();
        backend.as_of_unix_micros = Some(100);
        backend.event_id_field = Some("id".into());
        let columns = BTreeMap::from([
            ("id".into(), "String".into()),
            ("physical_e".into(), ty.into()),
        ]);
        let result = prepare_qualified(&contract, &rules, &columns, backend, BTreeMap::new());
        if ok {
            let result = result?;
            assert!(result.report.is_compatible());
            assert_eq!(result.report.contract_id, contract.id());
            assert_eq!(result.queries.len(), 1);
            assert!(result.queries[0].sql().contains("physical_e"));
        } else {
            assert!(matches!(result, Err(QualifiedError::Incompatible(_))));
        }
    }
    Ok(())
}

#[test]
fn qualified_session_preparation_uses_exact_backend() -> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [11111111-1111-4111-8111-111111111111], timespan: 10s, window: session, gap: 5s, condition: {{gte: 2}}}}\n"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(100000000);
    backend.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("id".into(), "String".into()),
        ("physical_e".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let result = prepare_qualified(&contract, &rules, &columns, backend, BTreeMap::new())?;
    assert!(result.report.is_compatible());
    assert_eq!(result.queries.len(), 1);
    Ok(())
}

#[test]
fn qualified_chain_preparation_keeps_the_root_identity() -> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"physical_e","type":"string"}}}"#)?;
    let yaml = format!(
        "{RULE}---\ntitle: child\nname: child\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [11111111-1111-4111-8111-111111111111], timespan: 10s, condition: {{gte: 2}}}}\n---\ntitle: root\nid: 33333333-3333-4333-8333-333333333333\ncorrelation: {{type: event_count, rules: [child], timespan: 20s, condition: {{gte: 2}}}}\n"
    );
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(100000000);
    backend.event_id_field = Some("id".into());
    let columns = BTreeMap::from([
        ("id".into(), "String".into()),
        ("physical_e".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
    ]);
    let result = prepare_qualified(
        &contract,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &columns,
        backend,
        BTreeMap::new(),
    )?;
    assert!(result.report.is_compatible());
    assert_eq!(result.queries.len(), 1);
    assert_eq!(
        result.queries[0].rule_id(),
        "33333333-3333-4333-8333-333333333333"
    );
    assert!(result.queries[0].sql().contains("physical_e"));
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Qualified(#[from] QualifiedError),
}
