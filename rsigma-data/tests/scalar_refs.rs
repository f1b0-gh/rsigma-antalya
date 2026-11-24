#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::{Contract, qualify};
use serde_json::json;
use std::collections::BTreeMap;
use support::TestResult;

#[test]
fn scalar_refs_qualify_nullable_float_and_mixed_types_with_faithful_presence() -> TestResult {
    for profile in ["json", "required", "state", "optional"] {
        for (left, right) in [
            ("float64", "float64"),
            ("int64", "string"),
            ("bool", "string"),
        ] {
            for cased in [false, true] {
                let mut spec = json!({"version":1,"dataset":"refs","logsource":{"category":"test"},"fields":{
                    "A":{"path":["a"],"column":"A","type":left,"nullable":profile!="optional","optional":profile!="required"},
                    "B":{"path":["b"],"column":"B","type":right,"nullable":profile!="optional","optional":profile!="required"}
                }});
                if profile == "json" {
                    spec["version"] = json!(2);
                    spec["json_string_column"] = json!("data");
                }
                if profile == "state" {
                    spec["version"] = json!(2);
                    spec["fields"]["A"]["state_column"] = json!("a_state");
                    spec["fields"]["B"]["state_column"] = json!("b_state");
                }
                let contract = Contract::from_json(&serde_json::to_vec(&spec)?)?;
                let mut columns = BTreeMap::new();
                if profile == "json" {
                    columns.insert("data".into(), "String".into());
                } else {
                    for (name, f) in contract.fields() {
                        columns.insert(name.clone(), f.sql_type());
                        if let Some(state) = &f.state_column {
                            columns.insert(state.clone(), "UInt8".into());
                        }
                    }
                }
                let yaml = format!(
                    "title: refs\nlogsource: {{category: test}}\ndetection: {{sel: {{'A|fieldref{}': B}}, condition: sel}}",
                    if cased { "|cased" } else { "" }
                );
                let result = qualify(
                    &contract,
                    &rsigma_parser::parse_sigma_yaml(&yaml)?,
                    &columns,
                    ClickHouseBackend::new(),
                )?;
                assert!(
                    result.report().is_compatible(),
                    "{profile} {left}/{right} cased={cased}: {:?}",
                    result.report()
                );
            }
        }
    }
    Ok(())
}
#[test]
fn ambiguous_legacy_nullable_optional_fieldrefs_still_require_presence() -> TestResult {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"refs","logsource":{"category":"test"},"fields":{"A":{"path":["a"],"column":"A","type":"string","optional":true,"nullable":true},"B":{"path":["b"],"column":"B","type":"string","optional":true,"nullable":true}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: refs\nlogsource: {category: test}\ndetection: {sel: {'A|fieldref': B}, condition: sel}",
    )?;
    let result = qualify(
        &contract,
        &rules,
        &BTreeMap::from([
            ("A".into(), "Nullable(String)".into()),
            ("B".into(), "Nullable(String)".into()),
        ]),
        ClickHouseBackend::new(),
    )?;
    assert!(rules.diagnostics.is_empty());
    assert!(!result.report().is_compatible());
    assert!(
        result
            .report()
            .rules
            .iter()
            .flat_map(|r| &r.issues)
            .any(|i| i.code == "fieldref_semantics_unsupported")
    );
    // A query on identical stored rows cannot recover different original events.
    let absent = contract.project(&json!({}))?;
    let nulls = contract.project(&json!({"a": null, "b": null}))?;
    assert_eq!(contract.native_row(&absent)?, contract.native_row(&nulls)?);
    let mut engine = rsigma_eval::Engine::new();
    engine.add_collection(&rules)?;
    assert!(
        engine
            .evaluate(&rsigma_eval::JsonEvent::owned(absent.to_sigma_json()))
            .is_empty()
    );
    assert_eq!(
        engine
            .evaluate(&rsigma_eval::JsonEvent::owned(nulls.to_sigma_json()))
            .len(),
        1
    );
    Ok(())
}
