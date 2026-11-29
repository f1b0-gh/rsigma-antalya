#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use rsigma_data::Contract;
use serde_json::json;
use support::TestResult;

#[test]
fn sql_projection_exposes_each_contract_carrier() -> TestResult {
    for (spec, expected) in [
        (
            json!({"version":3,"dataset":"test","tagged_json_column":"payload","fields":{"S":{"path":["s"],"type":"string"}}}),
            vec![("payload".to_owned(), "String".to_owned())],
        ),
        (
            json!({"version":2,"dataset":"test","json_string_column":"raw","fields":{"S":{"path":["s"],"type":"string"}}}),
            vec![("raw".to_owned(), "String".to_owned())],
        ),
        (
            json!({"version":2,"dataset":"test","fields":{"S":{"path":["s"],"column":"value","type":"string","optional":true,"state_column":"state"}}}),
            vec![
                ("value".to_owned(), "Nullable(String)".to_owned()),
                ("state".to_owned(), "UInt8".to_owned()),
            ],
        ),
    ] {
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let p = c.sql_projection("original")?;
        assert_eq!(p.columns(), expected);
        assert!(!p.expression().is_empty());
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn sql_carriers_preserve_values_presence_and_physical_types() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    use serde_json::Value;
    use support::{TestError, execute};
    for carrier in [3, 2, 1] {
        let mut spec = json!({"version":carrier,"dataset":"test","fields":{
            "S":{"path":["s"],"column":"S","type":"string","optional":true,"nullable":true},
            "A":{"path":["a"],"column":"A","type":"int64","array":true,"element_nullable":true},
            "F":{"path":["f"],"column":"F","type":"float64"},
            "U":{"path":["u"],"column":"U","type":"uint64"}
        }});
        if carrier == 3 {
            spec["tagged_json_column"] = json!("payload");
        }
        if carrier == 2 {
            spec["json_string_column"] = json!("payload");
        }
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let p = c.sql_projection("original")?;
        for raw in [
            r#"{"s":"a/b\u2028\\u2028","a":[1,null,-9223372036854775808],"f":-0.0,"u":18446744073709551615}"#,
            r#"{"a":[],"f":1e0,"u":0}"#,
        ] {
            let values=p.columns().iter().enumerate().map(|(i,(_, _))|format!("tupleElement(projected,{}) AS v{},toTypeName(tupleElement(projected,{})) AS t{}",i+1,i,i+1,i)).collect::<Vec<_>>().join(",");
            let floats = if carrier == 1 {
                ",toString(reinterpretAsUInt64(tupleElement(projected,2))) AS float_bits"
            } else {
                ""
            };
            let sql = format!(
                "SELECT {values}{floats} FROM (SELECT {} AS projected FROM (SELECT {} AS original)) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
                p.expression(),
                str_literal(raw)
            );
            let output = execute(&sql)?;
            let row: Value = serde_json::from_str(output.trim())?;
            let event = c.project_json(raw.as_bytes())?;
            let mut expected = c.native_row(&event)?;
            expected.sort_all_objects();
            for (i, (name, ty)) in p.columns().iter().enumerate() {
                assert_eq!(row[format!("t{i}")], *ty);
                let actual = &row[format!("v{i}")];
                if carrier == 3 {
                    assert_eq!(
                        serde_json::from_str::<Value>(
                            actual
                                .as_str()
                                .ok_or(TestError::Missing("tagged payload"))?
                        )?,
                        expected[name]
                    );
                } else if ty == "Float64" {
                    // JSONEachRow may print 1.0 as 1; SQL type and exact bits
                    // below establish the physical floating-point value.
                    assert_eq!(actual.as_f64(), expected[name].as_f64());
                } else {
                    assert_eq!(*actual, expected[name]);
                }
            }
            if carrier == 1 {
                let bits = event.to_sigma_json()["F"]
                    .as_f64()
                    .ok_or(TestError::Missing("float"))?
                    .to_bits();
                assert_eq!(row["float_bits"], bits.to_string());
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn flat_state_projection_keeps_missing_null_empty_and_array_members() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    use serde_json::Value;
    use support::execute;
    let c=Contract::from_json(br#"{"version":2,"dataset":"test","fields":{"A":{"path":["a"],"column":"array","type":"int64","array":true,"optional":true,"nullable":true,"element_nullable":true,"state_column":"array_state"},"S":{"path":["s"],"column":"value","type":"string","optional":true,"nullable":true,"state_column":"value_state"}}}"#)?;
    let p = c.sql_projection("raw")?;
    let columns = p
        .columns()
        .iter()
        .enumerate()
        .map(|(i, (name, _))| format!("tupleElement(projected,{}) AS `{name}`", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    for raw in [
        "{}",
        r#"{"a":null,"s":null}"#,
        r#"{"a":[],"s":""}"#,
        r#"{"a":[null,1,-9223372036854775808],"s":"x"}"#,
    ] {
        let expected = c.native_row(&c.project_json(raw.as_bytes())?)?;
        let sql = format!(
            "SELECT {columns} FROM (SELECT {} AS projected FROM (SELECT {} AS raw)) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
            p.expression(),
            str_literal(raw)
        );
        let actual: Value = serde_json::from_str(execute(&sql)?.trim())?;
        assert_eq!(actual, expected);
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn flat_projection_does_not_inherit_nested_array_limits() -> TestResult {
    use rsigma_convert::backends::clickhouse::str_literal;
    use serde_json::Value;
    use support::{TestError, execute};
    let input = json!({"a":vec![1;4097]}).to_string();
    for carrier in [1, 3] {
        let mut spec = json!({"version":carrier,"dataset":"test","fields":{"A":{"path":["a"],"column":"A","type":"int64","array":true}}});
        if carrier == 3 {
            spec["tagged_json_column"] = json!("payload");
        }
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let p = c.sql_projection("raw")?;
        let sql = format!(
            "SELECT tupleElement({},1) AS value FROM (SELECT {} AS raw) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT JSONEachRow",
            p.expression(),
            str_literal(&input)
        );
        if carrier == 1 {
            let expected = c.native_row(&c.project_json(input.as_bytes())?)?;
            let actual: Value = serde_json::from_str(execute(&sql)?.trim())?;
            assert_eq!(actual["value"], expected["A"]);
        } else {
            assert!(c.project_json(input.as_bytes()).is_err());
            match execute(&sql) {
                Err(TestError::Engine { stderr, .. }) => assert!(
                    stderr.contains("RSigma: invalid canonical array"),
                    "{stderr}"
                ),
                Err(error) => return Err(error),
                Ok(_) => return Err(TestError::Missing("nested array rejection")),
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn output_limits_apply_to_the_selected_carrier() -> TestResult {
    use support::{TestError, execute};
    for carrier in [3, 2, 1] {
        let mut spec = json!({"version":carrier,"dataset":"test","fields":{"S":{"path":["s"],"column":"S","type":"string"}}});
        if carrier == 3 {
            spec["tagged_json_column"] = json!("payload");
        }
        if carrier == 2 {
            spec["json_string_column"] = json!("payload");
        }
        let c = Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let p = c.sql_projection("raw")?;
        for n in [1_048_400, 1_048_530, 1_048_600] {
            let input = json!({"s":"x".repeat(n)}).to_string();
            let expected = c.native_row(&c.project_json(input.as_bytes())?);
            let sql = format!(
                "SELECT length(tupleElement({},1)) FROM (SELECT concat('{{\"s\":\"',repeat('xx',{half}),'\"}}') AS raw) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSV",
                p.expression(),
                half = n / 2
            );
            match (expected, execute(&sql)) {
                (Ok(row), Ok(output)) => {
                    let length = if carrier == 3 {
                        serde_json::to_vec(&row["payload"])?.len()
                    } else {
                        row[if carrier == 2 { "payload" } else { "S" }]
                            .as_str()
                            .ok_or(TestError::Missing("string carrier"))?
                            .len()
                    };
                    assert_eq!(
                        output,
                        format!("{length}\n"),
                        "carrier {carrier}, length {n}"
                    );
                }
                (Err(rsigma_data::Error::Limit), Err(TestError::Engine { stderr, .. })) => {
                    assert!(stderr.contains("projection budget exceeded"), "{stderr}")
                }
                (Err(error), _) => return Err(error.into()),
                (_, Err(error)) => return Err(error),
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn flat_null_cells_do_not_consume_selected_value_budget() -> TestResult {
    use support::{TestError, execute};
    for array in [false, true] {
        let mut fields = serde_json::Map::new();
        for i in 0..8 {
            fields.insert(
                format!("A{i}"),
                json!({"path":["s"],"column":format!("A{i}"),"type":"string"}),
            );
        }
        fields.insert("N".into(),json!({"path":["n"],"column":"N","type":"string","nullable":true,"array":array,"state_column":"N_state"}));
        let c = Contract::from_json(&serde_json::to_vec(
            &json!({"version":2,"dataset":"test","fields":fields}),
        )?)?;
        let p = c.sql_projection("raw")?;
        for n in [524_272, 524_273] {
            let input = json!({"s":"x".repeat(n),"n":null}).to_string();
            let expected = c
                .project_json(input.as_bytes())
                .and_then(|event| c.native_row(&event));
            let sql = format!(
                "SELECT length(tupleElement(projected,1)),tupleElement(projected,10) FROM (SELECT {} AS projected FROM (SELECT concat('{{\"s\":\"',repeat('x',{n}), '\",\"n\":null}}') AS raw)) SETTINGS short_circuit_function_evaluation='disable',output_format_json_quote_64bit_integers=0 FORMAT TSV",
                p.expression(),
            );
            if n == 524_272 {
                // Eight string aliases each charge n + 16 bytes: exactly 4 MiB.
                // Flat explicit nulls charge zero, including state-backed arrays.
                let row = expected?;
                assert_eq!(row["N_state"], json!(1));
                assert_eq!(row["N"], if array { json!([]) } else { json!(null) });
                assert_eq!(execute(&sql)?, format!("{n}\t1\n"));
            } else {
                assert!(matches!(expected, Err(rsigma_data::Error::Limit)));
                match execute(&sql) {
                    Err(TestError::Engine { stderr, .. }) => assert!(
                        stderr.contains("canonical projection budget exceeded"),
                        "{stderr}"
                    ),
                    Err(error) => return Err(error),
                    Ok(_) => return Err(TestError::Missing("selected value budget refusal")),
                }
            }
        }
    }
    Ok(())
}
