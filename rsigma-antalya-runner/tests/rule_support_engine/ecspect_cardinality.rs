//! SDK-admitted scalar/list cardinality rows and separate corruption controls.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-cardinality/"
);
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-cardinality/native.parquet',Parquet);";
fn fixture() -> Result<(rsigma_data::Contract, Arc<Projection>), TestError> {
    let contract =
        rsigma_data::Contract::from_json(&std::fs::read(format!("{DIR}contract.json"))?)?;
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let projection = Arc::new(Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        &contract,
    )?);
    Ok((contract, projection))
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-cardinality"]
fn retained_cardinality_sdk_payload_and_rules_survive_source_restore() -> Result<(), TestError> {
    let (contract, projection) = fixture()?;
    let select = projection.select("fixture", "raw")?;
    assert_eq!(
        execute(&format!(
            "{SETUP} SELECT DISTINCT toTypeName(payload) FROM ({select}) FORMAT TSV;"
        ))?,
        "String\n"
    );
    let actual = execute(&format!(
        "{SETUP} SELECT payload FROM ({select}) ORDER BY event_id FORMAT TSVRaw;"
    ))?
    .lines()
    .map(serde_json::from_str::<Value>)
    .collect::<Result<Vec<_>, _>>()?;
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    let expected = events
        .iter()
        .map(|event| -> Result<Value, TestError> {
            Ok(contract.native_row(&contract.project(&event["document"])?)?["payload"].clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual, expected);
    let columns = execute(&format!("{SETUP} DESCRIBE fixture.raw FORMAT JSONEachRow;"))?
        .lines()
        .map(|line| -> Result<_, TestError> {
            let row: Value = serde_json::from_str(line)?;
            Ok((
                row["name"]
                    .as_str()
                    .ok_or(TestError::Missing("name"))?
                    .to_owned(),
                row["type"]
                    .as_str()
                    .ok_or(TestError::Missing("type"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![SourceSpec::projected(
            "fixture".into(),
            "raw".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            columns,
            Arc::clone(&projection),
            "fixture:cardinality".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-cardinality/rules.yml");
    let rules = rsigma_parser::parse_sigma_yaml(yaml)?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    let saved = prepared
        .queries
        .first()
        .and_then(PreparedSelect::source_manifest)
        .ok_or(TestError::Missing("manifest"))?;
    let (mut restored, window) = SourceManifest::restore(saved)?;
    restored.bind_projection("fixture:cardinality", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("62000003");
        let column = if count { "event_count" } else { "event_id" };
        let actual = execute(&format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        ))?;
        assert_eq!(actual, if count { "2\n" } else { "61:70:34\n" });
    }
    Ok(())
}

fn replace_field(value: &str, names: &[&str], key: &str, replacement: &str) -> String {
    let fields = names
        .iter()
        .map(|name| {
            if *name == key {
                replacement.to_owned()
            } else {
                format!("tupleElement({value},{})", str_literal(name))
            }
        })
        .collect::<Vec<_>>()
        .join(",");
    format!("CAST(tuple({fields}),toTypeName({value}))")
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-cardinality"]
fn retained_cardinality_refuses_inconsistent_scalar_markers() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    let descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    let names = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let change = |field: &str, value: &str| {
        format!(
            "{} AS document",
            replace_field("document", &names, field, value)
        )
    };
    for (occurrence, mutation) in [
        ("3", change("name", "[]")),
        ("3", change("name", "['alpha','beta']")),
        ("3", change("name", "[NULL]")),
        (
            "0",
            "arrayPushBack(scalar_paths,'/name') AS scalar_paths".into(),
        ),
        (
            "1",
            "arrayPushBack(scalar_paths,'/name') AS scalar_paths".into(),
        ),
        (
            "2",
            "arrayPushBack(scalar_paths,'/name') AS scalar_paths".into(),
        ),
        (
            "4",
            "arrayPushBack(scalar_paths,'/name') AS scalar_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(null_paths,'/name/0') AS null_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(absent_paths,'/name/0') AS absent_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(null_paths,'/name') AS null_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(scalar_paths,'/plain') AS scalar_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(scalar_paths,'/listonly') AS scalar_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(null_paths,'/many/0/0') AS null_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(null_paths,'/object/0') AS null_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(null_paths,'/object/tags/0') AS null_paths".into(),
        ),
        (
            "4",
            "arrayPushBack(scalar_paths,'/object/0/tags') AS scalar_paths".into(),
        ),
        (
            "3",
            "arrayPushBack(scalar_paths,'/many/3') AS scalar_paths".into(),
        ),
    ] {
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE ({mutation}) FROM fixture.raw WHERE occurrence_id='{occurrence}'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
            "occurrence {occurrence}, mutation {mutation}: {result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-cardinality"]
fn retained_cardinality_preserves_strict_scalar_and_array_contracts() -> Result<(), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    for array in [false, true] {
        let mut spec: Value =
            serde_json::from_slice(&std::fs::read(format!("{DIR}contract.json"))?)?;
        let mut name = spec["fields"]["Name"].clone();
        name["scalar_or_array"] = Value::Bool(false);
        name["array"] = Value::Bool(array);
        if !array {
            name["element_nullable"] = Value::Bool(false);
        }
        spec["fields"] = serde_json::json!({"Name": name});
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let projection = Projection::compile_contract(
            &descriptor,
            Sha256::digest(&descriptor).into(),
            &contract,
        )?;
        for (index, event) in events.iter().enumerate() {
            let accepted = index < 2 || array == matches!(index, 2 | 4 | 6 | 7);
            let expected = contract.project(&event["document"]);
            assert_eq!(expected.is_ok(), accepted, "array={array}, row={index}");
            let sql = format!(
                "{SETUP} CREATE VIEW fixture.selected AS SELECT * FROM fixture.raw WHERE occurrence_id='{index}'; SELECT payload FROM ({}) FORMAT TSVRaw;",
                projection.select("fixture", "selected")?
            );
            let result = execute(&sql);
            if accepted {
                assert_eq!(
                    serde_json::from_str::<Value>(result?.trim())?,
                    contract.native_row(&expected?)?["payload"]
                );
            } else {
                assert!(
                    matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
                    "{result:?}"
                );
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-cardinality"]
fn retained_cardinality_checks_types_even_without_values() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    for (original, changed) in [
        (
            "name Array(Nullable(String))",
            "name Array(Nullable(UInt64))",
        ),
        (
            "metric Array(Nullable(Int64))",
            "metric Array(Nullable(UInt64))",
        ),
        (
            "floating Array(Nullable(Float64))",
            "floating Array(Nullable(Int64))",
        ),
    ] {
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (CAST(document,replaceAll(toTypeName(document),{},{})) AS document) FROM fixture.raw WHERE occurrence_id='0'; SELECT payload FROM ({});",
            str_literal(original),
            str_literal(changed),
            projection.select("fixture", "bad")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:") || (stderr.contains("Code: 43.") && stderr.contains("isValidUTF8"))),
            "{result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-cardinality"]
fn retained_nested_cardinality_keeps_the_canonical_memory_budget() -> Result<(), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let layout: Value = serde_json::from_slice(&descriptor)?;
    let names = layout["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let mut spec: Value = serde_json::from_slice(&std::fs::read(format!("{DIR}contract.json"))?)?;
    let many = spec["fields"]["Many"].clone();
    spec["fields"] = Value::Object((0..16).map(|i| (format!("F{i}"), many.clone())).collect());
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    for count in [900, 970] {
        let document = replace_field(
            "document",
            &names,
            "many",
            &format!("arrayMap(i -> [toNullable('x')],range({count}))"),
        );
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.large AS SELECT * REPLACE ({document} AS document,arrayConcat(arrayFilter(p -> NOT startsWith(p,'/many/'),scalar_paths),arrayMap(i -> concat('/many/',toString(i)),range({count}))) AS scalar_paths,arrayFilter(p -> NOT startsWith(p,'/many/'),null_paths) AS null_paths) FROM fixture.raw WHERE occurrence_id='0'; SELECT payload FROM ({}) FORMAT TSVRaw;",
            projection.select("fixture", "large")?
        );
        let mut document = events.first().ok_or(TestError::Missing("event 0"))?["document"].clone();
        document["many"] = Value::Array(vec![serde_json::json!("x"); count]);
        let expected = contract.project(&document);
        assert_eq!(
            expected.is_ok(),
            count == 900,
            "count={count}: {expected:?}"
        );
        if count == 900 {
            assert_eq!(
                serde_json::from_str::<Value>(execute(&sql)?.trim())?,
                contract.native_row(&expected?)?["payload"]
            );
        } else {
            let result = execute(&sql);
            assert!(
                matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
                "{result:?}"
            );
        }
    }
    Ok(())
}
