#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::data::{QualifiedError, prepare_qualified};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::Contract;
use std::collections::BTreeMap;
const RULE: &str = "title: test\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: attack}, condition: sel}\n";
#[test]
fn qualified_preparation_maps_fields_and_refuses_drift_before_returning_queries()
-> Result<(), Box<dyn std::error::Error>> {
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
