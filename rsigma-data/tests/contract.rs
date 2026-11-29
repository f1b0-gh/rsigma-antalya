#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::{Cell, Contract, TypedValue};
use serde_json::json;
use support::{TestError, TestResult};
fn contract() -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(
        &json!({"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{
          "E":{"path":["payload","e"],"column":"e","type":"string","optional":true,"nullable":true},
          "N":{"path":["n"],"column":"n","type":"uint64"},
          "Tags":{"path":["tags"],"column":"tags","type":"string","array":true,"element_nullable":true}
        }}),
    )?)?)
}
#[test]
fn missing_null_and_empty_remain_distinct() -> TestResult {
    let c = contract()?;
    for (raw, want) in [
        (json!({"n":0,"tags":[]}), Cell::Missing),
        (json!({"payload":{"e":null},"n":0,"tags":[]}), Cell::Null),
        (
            json!({"payload":{"e":""},"n":0,"tags":[]}),
            Cell::Value(TypedValue::String("".into())),
        ),
    ] {
        let row = c.project(&raw)?;
        assert_eq!(row.fields()["E"], want);
        assert_eq!(row.fields()["Tags"], Cell::Value(TypedValue::Array(vec![])));
    }
    Ok(())
}
#[test]
fn large_unsigned_values_survive_without_float_rounding() -> TestResult {
    let c = contract()?;
    let row = c.project(&json!({"n":18446744073709551615u64,"tags":["",null]}))?;
    assert_eq!(row.fields()["N"], Cell::Value(TypedValue::UInt64(u64::MAX)));
    assert_eq!(row.to_sigma_json()["N"], json!(u64::MAX));
    assert!(row.to_sigma_json().get("E").is_none());
    Ok(())
}
#[test]
fn projection_rejects_invalid_types_required_fields_and_nonobject_parents() -> TestResult {
    for raw in [
        json!({"n":"42","tags":[]}),
        json!({"n":null,"tags":[]}),
        json!({"tags":[]}),
        json!({"n":1,"tags":[4]}),
        json!({"payload":4,"n":1,"tags":[]}),
    ] {
        assert!(contract()?.project(&raw).is_err());
    }
    Ok(())
}
#[test]
fn contract_identity_is_order_independent_and_covers_mapping() -> TestResult {
    let a =
        r#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string"}}}"#;
    let b =
        r#"{"fields":{"E":{"type":"string","column":"e","path":["e"]}},"dataset":"x","version":1}"#;
    assert_eq!(
        Contract::from_json(a.as_bytes())?.id(),
        Contract::from_json(b.as_bytes())?.id()
    );
    assert_ne!(
        Contract::from_json(a.as_bytes())?.id(),
        Contract::from_json(a.replace("[\"e\"]", "[\"other\"]").as_bytes())?.id()
    );
    assert!(Contract::from_json(a.replace("\"version\":1", "\"version\":2").as_bytes()).is_err());
    Ok(())
}
#[test]
fn duplicate_field_names_cannot_silently_replace_a_mapping() -> TestResult {
    let c=br#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string"},"E":{"path":["secret"],"column":"s","type":"string"}}}"#;
    assert!(Contract::from_json(c).is_err());
    Ok(())
}
#[test]
fn repeated_projections_cannot_multiply_the_event_budget() -> TestResult {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","fields":{"A":{"path":["v"],"column":"a","type":"string"},"B":{"path":["v"],"column":"b","type":"string"}}}"#)?;
    assert!(c.project(&json!({"v":"x".repeat(3*1024*1024)})).is_err());
    Ok(())
}
#[test]
fn empty_arrays_false_zero_and_float_sign_are_preserved() -> TestResult {
    let c=Contract::from_json(br#"{"version":1,"dataset":"x","fields":{"B":{"path":["b"],"column":"b","type":"bool"},"F":{"path":["f"],"column":"f","type":"float64"}}}"#)?;
    let row = c.project(&json!({"b":false,"f":-0.0}))?;
    assert_eq!(row.fields()["B"], Cell::Value(TypedValue::Bool(false)));
    assert!(
        row.to_sigma_json()["F"]
            .as_f64()
            .ok_or(TestError::Missing("float"))?
            .is_sign_negative()
    );
    assert!(c.project(&json!({"b":0,"f":0.0})).is_err());
    assert!(
        c.project(&json!({"b":false,"f":9007199254740993u64}))
            .is_err()
    );
    Ok(())
}

#[test]
fn rejected_numeric_input_preserves_its_parse_error() -> TestResult {
    let error = contract()?
        .project_json(br#"{"n":18446744073709551616,"tags":[]}"#)
        .err()
        .ok_or(TestError::Missing("numeric refusal"))?;
    assert!(std::error::Error::source(&error).is_some());
    Ok(())
}
