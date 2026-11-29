#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::{Cell, Contract, Error, TypedValue};
use serde_json::{Value, json};
use support::{TestError, TestResult};

fn spec(version: u32, shape: Value) -> Value {
    let mut shape = shape;
    shape["path"] = json!(["value"]);
    let mut contract = json!({"version":version,"dataset":"variants","logsource":{"category":"test"},"fields":{"V":shape}});
    contract[if version == 3 {
        "tagged_json_column"
    } else {
        "json_string_column"
    }] = json!("payload");
    contract
}
fn contract(version: u32, shape: Value) -> TestResult<Contract> {
    Ok(Contract::from_json(&serde_json::to_vec(&spec(
        version, shape,
    ))?)?)
}

#[test]
fn number_preserves_integer_categories_and_float_bits() -> TestResult {
    for version in [2, 3] {
        let c = contract(version, json!({"type":"number"}))?;
        for (raw, expected) in [
            ("-9223372036854775808", TypedValue::Int64(i64::MIN)),
            ("9007199254740993", TypedValue::Int64(9007199254740993)),
            ("18446744073709551615", TypedValue::UInt64(u64::MAX)),
            ("1e0", TypedValue::Float64(1.0)),
            ("-0", TypedValue::Float64(-0.0)),
            ("-0.0", TypedValue::Float64(-0.0)),
            ("5e-324", TypedValue::Float64(f64::from_bits(1))),
        ] {
            let event = c.project_json(format!("{{\"value\":{raw}}}").as_bytes())?;
            let actual = event
                .fields()
                .get("V")
                .ok_or(TestError::Missing("number"))?;
            assert_eq!(*actual, Cell::Value(expected.clone()));
            if let (Cell::Value(TypedValue::Float64(a)), TypedValue::Float64(b)) =
                (actual, expected)
            {
                assert_eq!(a.to_bits(), b.to_bits());
            }
            c.native_row(&event)?;
        }
        for raw in ["true", "\"1\"", "{}", "[]", "null"] {
            assert!(matches!(
                c.project_json(format!("{{\"value\":{raw}}}").as_bytes()),
                Err(Error::Value { .. })
            ));
        }
        for raw in ["18446744073709551616", "-9223372036854775809", "1e400"] {
            assert!(
                c.project_json(format!("{{\"value\":{raw}}}").as_bytes())
                    .is_err()
            );
        }
    }
    Ok(())
}

#[test]
fn scalar_or_array_preserves_presence_shape_and_element_types() -> TestResult {
    for version in [2, 3] {
        let c = contract(
            version,
            json!({"type":"number","scalar_or_array":true,"optional":true,"nullable":true,"element_nullable":true}),
        )?;
        for (input, expected) in [
            (json!({}), json!({})),
            (json!({"value":null}), json!({"V":null})),
            (json!({"value":1}), json!({"V":1})),
            (json!({"value":[]}), json!({"V":[]})),
            (
                json!({"value":[1, null, u64::MAX, -0.0]}),
                json!({"V":[1, null, u64::MAX, -0.0]}),
            ),
        ] {
            let event = c.project(&input)?;
            assert_eq!(event.to_sigma_json(), expected);
            c.native_row(&event)?;
        }
        let root_required = contract(
            version,
            json!({"type":"number","scalar_or_array":true,"element_nullable":true}),
        )?;
        root_required.project(&json!({"value":[null]}))?;
        assert!(root_required.project(&json!({"value":null})).is_err());
        let elements_required = contract(
            version,
            json!({"type":"number","scalar_or_array":true,"nullable":true}),
        )?;
        elements_required.project(&json!({"value":null}))?;
        assert!(elements_required.project(&json!({"value":[null]})).is_err());
        assert!(c.project(&json!({"value":[[1]]})).is_err());
    }
    Ok(())
}

#[test]
fn nested_unions_preserve_object_and_array_alternatives() -> TestResult {
    for version in [2, 3] {
        let c = contract(
            version,
            json!({"type":"object","scalar_or_array":true,"properties":{
                "name":{"type":"string","scalar_or_array":true},
                "n":{"type":"number","optional":true}
            }}),
        )?;
        for value in [
            json!({"name":"a","n":1}),
            json!([{ "name":[] },{"name":["a","b"],"n":1.0}]),
        ] {
            let event = c.project(&json!({"value":value.clone()}))?;
            assert_eq!(event.to_sigma_json(), json!({"V":value}));
        }
    }
    Ok(())
}

#[test]
fn variant_contracts_refuse_flat_storage_and_conflicting_cardinality() -> TestResult {
    for shape in [
        json!({"type":"number"}),
        json!({"type":"string","scalar_or_array":true}),
    ] {
        let flat = json!({"version":1,"dataset":"variants","fields":{"V":{"column":"v","path":["v"],"type":shape["type"],"scalar_or_array":shape.get("scalar_or_array").cloned().unwrap_or(json!(false))}}});
        assert!(Contract::from_json(&serde_json::to_vec(&flat)?).is_err());
    }
    assert!(
        contract(
            3,
            json!({"type":"string","array":true,"scalar_or_array":true})
        )
        .is_err()
    );
    assert!(
        contract(
            3,
            json!({"type":"number","properties":{"x":{"type":"string"}}})
        )
        .is_err()
    );
    for shape in [
        json!({"type":"int64"}),
        json!({"type":"float64"}),
        json!({"type":"string"}),
    ] {
        let c = contract(3, shape)?;
        assert!(c.project(&json!({"value":[]})).is_err());
    }
    Ok(())
}

#[test]
fn fixed_contract_identity_is_stable_and_new_semantics_are_bound() -> TestResult {
    let fixed = json!({"version":3,"dataset":"variants","tagged_json_column":"payload","fields":{"S":{"path":["s"],"type":"string","optional":true,"nullable":true}}});
    let c = Contract::from_json(&serde_json::to_vec(&fixed)?)?;
    // Recorded from the pre-extension CLI, before adding either shape option.
    assert_eq!(
        c.id(),
        "1d092b5534b452ca3524c8dc10c0d643a2bb690bdf9136a593fabc03b2598ff1"
    );
    assert!(!serde_json::to_string(&c)?.contains("scalar_or_array"));
    let mut explicit = fixed;
    explicit["fields"]["S"]["scalar_or_array"] = json!(false);
    assert_eq!(
        Contract::from_json(&serde_json::to_vec(&explicit)?)?.id(),
        c.id()
    );
    explicit["fields"]["S"]["scalar_or_array"] = json!(true);
    let mixed = Contract::from_json(&serde_json::to_vec(&explicit)?)?;
    assert_ne!(mixed.id(), c.id());
    let event = mixed.project(&json!({"s":["a"]}))?;
    assert!(matches!(c.native_row(&event), Err(Error::Contract)));
    let restored = Contract::from_json(&serde_json::to_vec(&mixed)?)?;
    assert_eq!(restored.id(), mixed.id());
    assert_eq!(restored.native_row(&event)?, mixed.native_row(&event)?);
    Ok(())
}
