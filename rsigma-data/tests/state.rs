#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_data::Contract;
use serde_json::json;

#[test]
fn explicit_flat_states_preserve_missing_null_empty_and_values() -> Result<(), rsigma_data::Error> {
    let contract=Contract::from_json(br#"{"version":2,"dataset":"test","logsource":{"category":"test"},"fields":{"S":{"path":["s"],"column":"s","type":"string","optional":true,"nullable":true,"state_column":"s_state"},"A":{"path":["a"],"column":"a","type":"int64","array":true,"optional":true,"nullable":true,"state_column":"a_state"}}}"#)?;
    for (raw, expected) in [
        (json!({}), json!({"s":null,"s_state":0,"a":[],"a_state":0})),
        (
            json!({"s":null,"a":null}),
            json!({"s":null,"s_state":1,"a":[],"a_state":1}),
        ),
        (
            json!({"s":"","a":[]}),
            json!({"s":"","s_state":2,"a":[],"a_state":2}),
        ),
        (
            json!({"s":"x","a":[3]}),
            json!({"s":"x","s_state":2,"a":[3],"a_state":2}),
        ),
    ] {
        let event = contract.project(&raw)?;
        assert_eq!(contract.native_row(&event)?, expected);
    }
    Ok(())
}

#[test]
fn state_contracts_reject_collisions_and_legacy_or_json_profiles() {
    for spec in [
        json!({"version":1,"dataset":"x","fields":{"S":{"path":["s"],"column":"s","type":"string","state_column":"state"}}}),
        json!({"version":2,"dataset":"x","fields":{"S":{"path":["s"],"column":"s","type":"string","state_column":"s"}}}),
        json!({"version":2,"dataset":"x","json_string_column":"data","fields":{"S":{"path":["s"],"type":"string","state_column":"state"}}}),
        json!({"version":2,"dataset":"x","fields":{"S":{"path":["s"],"column":"s","type":"string","state_column":"state"},"T":{"path":["t"],"column":"state","type":"string"}}}),
    ] {
        assert!(Contract::from_json(spec.to_string().as_bytes()).is_err());
    }
}

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
}
#[test]
fn state_columns_qualify_presence_and_distinct_and_refuse_schema_drift() -> Result<(), TestError> {
    use rsigma_convert::backends::clickhouse::ClickHouseBackend;
    use std::collections::BTreeMap;
    let contract=Contract::from_json(br#"{"version":2,"dataset":"test","logsource":{"category":"test"},"fields":{"S":{"path":["s"],"column":"s","type":"string","optional":true,"nullable":true,"state_column":"s_state"}}}"#)?;
    let rule = "title: present\nname: present\nlogsource: {category: test}\ndetection: {s: {'S|exists': true}, condition: s}\n---\ntitle: distinct\ncorrelation: {type: value_count, rules: [present], timespan: 10s, condition: {field: S, gte: 1}}\n";
    let rules = rsigma_parser::parse_sigma_yaml(rule)?;
    for (ty, expected) in [
        ("UInt8", true),
        ("UInt64", false),
        ("Nullable(UInt8)", false),
    ] {
        let columns = BTreeMap::from([
            ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
            ("s".into(), "Nullable(String)".into()),
            ("s_state".into(), ty.into()),
        ]);
        let q = rsigma_data::qualify(&contract, &rules, &columns, ClickHouseBackend::new())?;
        assert_eq!(q.report().is_compatible(), expected, "{:?}", q.report());
    }
    Ok(())
}

#[test]
fn unreferenced_state_columns_still_require_exact_metadata() -> Result<(), TestError> {
    use rsigma_convert::backends::clickhouse::ClickHouseBackend;
    use std::collections::BTreeMap;
    let contract=Contract::from_json(br#"{"version":2,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"e","type":"string"},"Hidden":{"path":["hidden"],"column":"hidden","type":"string","optional":true,"nullable":true,"state_column":"hidden_state"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: input\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}",
    )?;
    for ty in [None, Some("UInt64"), Some("Nullable(UInt8)")] {
        let mut columns = BTreeMap::from([
            ("e".into(), "String".into()),
            ("hidden".into(), "Nullable(String)".into()),
        ]);
        if let Some(ty) = ty {
            columns.insert("hidden_state".into(), ty.into());
        }
        assert!(
            !rsigma_data::qualify(&contract, &rules, &columns, ClickHouseBackend::new())?
                .report()
                .is_compatible()
        );
    }
    Ok(())
}
