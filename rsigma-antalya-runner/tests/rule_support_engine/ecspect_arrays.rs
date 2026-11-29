use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use sha2::{Digest, Sha256};

fn selection(kind: &str, logical: &str, nullable: bool) -> Result<Projection, TestError> {
    let descriptor = serde_json::to_vec(&serde_json::json!({
        "mapping_version":"ecspect.parquet.v1","dataset":"identity.events","finding":false,
        "storage":{"tree_fragments":"shared_by_unsigned_policy","minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "user":{"type":"object","properties":{"a~/b":{"type":"list","items":{"type":kind},"scalar_or_list":true}}}
        }}
    }))?;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&serde_json::json!({
        "version":2,"dataset":"identity.events","logsource":{"category":"test"},
        "fields":{"E":{"path":["user","a~/b"],"column":"document","type":logical,
            "array":true,"optional":true,"nullable":true,"element_nullable":nullable,"state_column":"absent_paths"}}
    }))?)?;
    Ok(Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        &contract,
    )?)
}
fn row(id: u8, value: &str, nulls: &str, scalars: &str, absents: &str) -> String {
    format!(
        "('a','p','{id}',('1970-01-01T00:00:01Z',tuple('identity.events','{id}'),tuple({value})),{nulls},{scalars},{absents})"
    )
}
fn setup(kind: &str, rows: &str) -> String {
    format!("CREATE DATABASE fixture; CREATE TABLE fixture.raw (
        tenant String, producer String, occurrence_id String,
        document Tuple(`@timestamp` Nullable(String),event Tuple(dataset Nullable(String),id Nullable(String)),user Tuple(`a~/b` {kind})),
        null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory;
        INSERT INTO fixture.raw VALUES {rows};")
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_arrays_preserve_states_empty_values_and_null_elements() -> Result<(), TestError> {
    let projection = selection("string", "string", true)?;
    let rows = [
        row(0, "[]", "[]", "[]", "['/user/a~0~1b']"),
        row(1, "[]", "['/user/a~0~1b']", "[]", "[]"),
        row(2, "[]", "[]", "[]", "[]"),
        row(
            3,
            "['',NULL,'alice','alice']",
            "['/user/a~0~1b/1']",
            "[]",
            "[]",
        ),
        row(4, "[]", "[]", "[]", "['/user']"),
        row(5, "[]", "['/user']", "[]", "[]"),
    ]
    .join(",");
    let result = execute(&format!(
        "{} SELECT document,absent_paths FROM ({}) ORDER BY event_id FORMAT JSONEachRow;",
        setup("Array(Nullable(String))", &rows),
        projection.select("fixture", "raw")?
    ))?;
    let actual = result
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let expected = [
        serde_json::json!({"document":[],"absent_paths":0}),
        serde_json::json!({"document":[],"absent_paths":1}),
        serde_json::json!({"document":[],"absent_paths":2}),
        serde_json::json!({"document":["",null,"alice","alice"],"absent_paths":2}),
        serde_json::json!({"document":[],"absent_paths":0}),
        serde_json::json!({"document":[],"absent_paths":0}),
    ];
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_arrays_refuse_incoherent_element_markers_and_coercible_types() -> Result<(), TestError> {
    let projection = selection("string", "string", true)?;
    let cases = [
        (
            "Array(Nullable(String))",
            row(0, "['a']", "['/user/a~0~1b']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "['a']", "[]", "[]", "['/user/a~0~1b']"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "['a']", "[]", "['/user/a~0~1b']", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[NULL]", "[]", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "['a']", "['/user/a~0~1b/0']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[NULL]", "['/user/a~0~1b/00']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[NULL]", "['/user/a~0~1b/1']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[NULL]", "['/user/a~0~1b/0/x']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[]", "['/user/a~0~1b/0']", "[]", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[NULL]", "[]", "[]", "['/user/a~0~1b/0']"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "['a']", "[]", "['/user/a~0~1b/0']", "[]"),
        ),
        (
            "Array(Nullable(String))",
            row(0, "[]", "['/user','/user/a~0~1b/0']", "[]", "[]"),
        ),
        ("Array(Nullable(Int64))", row(0, "[1]", "[]", "[]", "[]")),
    ];
    for (kind, row) in cases {
        match execute(&format!(
            "{} SELECT absent_paths FROM ({}) FORMAT TSV;",
            setup(kind, &row),
            projection.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { .. }) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("invalid array row accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_arrays_keep_exact_numeric_elements_and_reject_invalid_values() -> Result<(), TestError> {
    for (kind, logical, physical, value, expression, expected) in [
        (
            "int64",
            "int64",
            "Array(Nullable(Int64))",
            "[-9223372036854775808,9223372036854775807]",
            "toJSONString(document)",
            "[-9223372036854775808,9223372036854775807]\n",
        ),
        (
            "uint64",
            "uint64",
            "Array(UInt64)",
            "[0,18446744073709551615]",
            "toJSONString(document)",
            "[0,18446744073709551615]\n",
        ),
        (
            "uint64_decimal",
            "uint64",
            "Array(Nullable(Decimal(20,0)))",
            "[0,18446744073709551615]",
            "toJSONString(document)",
            "[0,18446744073709551615]\n",
        ),
        (
            "float64",
            "float64",
            "Array(Nullable(Float64))",
            "[reinterpretAsFloat64(toUInt64(9223372036854775808)),1.5]",
            "toJSONString(arrayMap(x -> reinterpretAsUInt64(x),document))",
            "[9223372036854775808,4609434218613702656]\n",
        ),
        (
            "bool",
            "bool",
            "Array(Nullable(Bool))",
            "[true,false]",
            "toJSONString(document)",
            "[true,false]\n",
        ),
    ] {
        let p = selection(kind, logical, false)?;
        let sql = format!(
            "{} SET output_format_json_quote_64bit_integers=0; SELECT {expression} FROM ({}) FORMAT TSV;",
            setup(physical, &row(0, value, "[]", "[]", "[]")),
            p.select("fixture", "raw")?
        );
        assert_eq!(execute(&sql)?, expected, "{kind}");
    }
    for (kind, logical, physical, value, nulls) in [
        (
            "uint64_decimal",
            "uint64",
            "Array(Nullable(Decimal(20,0)))",
            "[-1]",
            "[]",
        ),
        (
            "uint64_decimal",
            "uint64",
            "Array(Nullable(Decimal(20,0)))",
            "[18446744073709551616]",
            "[]",
        ),
        (
            "float64",
            "float64",
            "Array(Nullable(Float64))",
            "[toFloat64('inf')]",
            "[]",
        ),
        (
            "float64",
            "float64",
            "Array(Nullable(Float64))",
            "[toFloat64('nan')]",
            "[]",
        ),
        (
            "float64",
            "float64",
            "Array(Nullable(Float32))",
            "[1]",
            "[]",
        ),
        (
            "string",
            "string",
            "Array(Nullable(String))",
            "[NULL]",
            "['/user/a~0~1b/0']",
        ),
    ] {
        let p = selection(kind, logical, false)?;
        match execute(&format!(
            "{} SELECT absent_paths FROM ({}) FORMAT TSV;",
            setup(physical, &row(0, value, nulls, "[]", "[]")),
            p.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { .. }) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("invalid numeric/null array accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-arrays"]
fn qualified_sdk_arrays_match_rust_rules_and_correlations_with_flat_overlap()
-> Result<(), TestError> {
    use super::ecspect_arrays_fixture as fixture;
    use std::sync::Arc;
    let contract = rsigma_data::Contract::from_json(fixture::CONTRACT)?;
    let projection = Arc::new(Projection::compile_contract(
        fixture::DESCRIPTOR,
        Sha256::digest(fixture::DESCRIPTOR).into(),
        &contract,
    )?);
    let setup = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-arrays/native.parquet',Parquet);";
    assert_eq!(
        execute(&format!(
            "{setup} SELECT counter[2], reinterpretAsUInt64(bits[1]) FROM ({}) ORDER BY event_id FORMAT TSV;",
            projection.select("fixture", "raw")?
        ))?,
        "18446744073709551615\t9223372036854775808\n".repeat(8)
    );
    let metadata = execute(&format!("{setup} DESCRIBE fixture.raw FORMAT JSONEachRow;"))?;
    let raw_columns = metadata
        .lines()
        .map(|line| -> Result<_, TestError> {
            let v: serde_json::Value = serde_json::from_str(line)?;
            Ok((
                v["name"]
                    .as_str()
                    .ok_or(TestError::Missing("name"))?
                    .to_owned(),
                v["type"]
                    .as_str()
                    .ok_or(TestError::Missing("type"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let raw = SourceSpec::projected(
        "fixture".into(),
        "raw".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        raw_columns,
        Arc::clone(&projection),
        "fixture:arrays".into(),
    )?;
    let flat = SourceSpec::new(
        "fixture".into(),
        "flat".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(2),
        },
        projection.columns().to_vec(),
    )?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![raw, flat],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(fixture::RULES)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    assert_eq!(prepared.queries.len(), 8);
    let first = prepared
        .queries
        .first()
        .ok_or(TestError::Missing("query"))?;
    let (mut restored, window) = SourceManifest::restore(
        first
            .source_manifest()
            .ok_or(TestError::Missing("manifest"))?,
    )?;
    assert!(
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)
            .is_err()
    );
    restored.bind_projection("fixture:arrays", Arc::clone(&projection))?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(
        first.sql(),
        replay
            .queries
            .first()
            .ok_or(TestError::Missing("replay"))?
            .sql()
    );
    let expected = fixture::expected(false)?;
    assert_eq!(expected.len(), 8);
    let setup = format!(
        "{setup} CREATE TABLE fixture.flat ENGINE=Memory AS SELECT * FROM ({}) WHERE event_id='61:70:35';",
        projection.select("fixture", "raw")?
    );
    for query in &replay.queries {
        let column = if query.rule_id().starts_with("00000007") {
            "event_count"
        } else if query.rule_id().starts_with("00000008") {
            "value_count"
        } else {
            "event_id"
        };
        let actual = execute(&format!(
            "{setup}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(query)?,
            bound(query, window)
        ))?;
        assert_eq!(
            actual.lines().map(String::from).collect::<Vec<_>>(),
            *expected
                .get(query.rule_id())
                .ok_or(TestError::Missing("oracle rule"))?,
            "{}",
            query.rule_id()
        );
    }
    let setup = setup.replace(
        "SELECT * FROM (",
        "SELECT * REPLACE(['changed'] AS E) FROM (",
    );
    match execute(&format!(
        "{setup}{}SELECT * FROM ({}) FORMAT TSV;",
        settings(first)?,
        bound(first, window)
    )) {
        Err(TestError::Engine { .. }) => {}
        Err(e) => return Err(e),
        Ok(_) => return Err(TestError::Missing("conflicting array overlap accepted")),
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-arrays"]
fn ecspect_arrays_without_state_columns_refuse_lost_root_presence() -> Result<(), TestError> {
    use super::ecspect_arrays_fixture as fixture;
    for version in [1, 2] {
        let mut wire: serde_json::Value = serde_json::from_slice(fixture::CONTRACT)?;
        wire["version"] = serde_json::json!(version);
        wire["fields"]["E"]
            .as_object_mut()
            .ok_or(TestError::Missing("field E"))?
            .remove("state_column");
        if version == 2 {
            wire["fields"]["Peer"]["state_column"] = serde_json::json!("peer_state");
        }
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&wire)?)?;
        let projection = Projection::compile_contract(
            fixture::DESCRIPTOR,
            Sha256::digest(fixture::DESCRIPTOR).into(),
            &contract,
        )?;
        let setup = |ids: &str| {
            format!(
                "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-arrays/native.parquet',Parquet) WHERE occurrence_id IN ({ids});"
            )
        };
        // Empty and populated lists are representable without root state.
        assert_eq!(
            execute(&format!(
                "{} SELECT event_id FROM ({}) ORDER BY event_id FORMAT TSV;",
                setup("'4','5','6','7'"),
                projection.select("fixture", "raw")?
            ))?,
            "61:70:34\n61:70:35\n61:70:36\n61:70:37\n"
        );
        for id in ["'0'", "'1'", "'2'", "'3'"] {
            match execute(&format!(
                "{} SELECT event_id FROM ({}) FORMAT TSV;",
                setup(id),
                projection.select("fixture", "raw")?
            )) {
                Err(TestError::Engine { .. }) => {}
                Err(e) => return Err(e),
                Ok(_) => {
                    return Err(TestError::Missing(
                        "absent/null array converted to empty without state",
                    ));
                }
            }
        }
    }
    Ok(())
}
