#![cfg(feature = "original-stream")]
use rsigma_data::{Contract, Error, FieldObservation};

#[test]
fn distinguishes_absent_null_wrong_type_and_valid_across_a_failed_projection() -> Result<(), Error>
{
    let contract = Contract::from_json(br#"{"version":2,"dataset":"d","json_string_column":"raw","fields":{
        "a":{"path":["a"],"type":"string"},"b":{"path":["b"],"type":"string","nullable":true},
        "c":{"path":["c"],"type":"string"},"d":{"path":["nested","d"],"type":"string","optional":true},
        "e":{"path":["e"],"type":"uint64"} }}"#)?;
    let raw = br#"{"b":null,"c":3,"nested":false,"e":18446744073709551615}"#;
    let report = contract.observe_json(raw)?;
    assert_eq!(report["a"], FieldObservation::Missing);
    assert_eq!(report["b"], FieldObservation::Null);
    assert_eq!(report["c"], FieldObservation::InvalidType);
    assert_eq!(report["d"], FieldObservation::InvalidType);
    assert_eq!(report["e"], FieldObservation::Present);
    assert_eq!(
        contract.observe_json(br#"{"nested":null}"#)?["d"],
        FieldObservation::Missing
    );
    assert!(contract.project_json(raw).is_err());
    assert!(contract.observe_json(br#"{"a":1,"a":2}"#).is_err());
    Ok(())
}
