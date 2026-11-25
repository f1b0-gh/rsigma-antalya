//! SDK-admitted scalar/list numeric rows and separate corruption controls.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-numeric/"
);
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-numeric/native.parquet',Parquet);";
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
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-numeric"]
fn retained_numeric_sdk_payload_and_rules_survive_source_restore() -> Result<(), TestError> {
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
            "fixture:numeric".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-numeric/rules.yml");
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
    restored.bind_projection("fixture:numeric", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("63000003");
        let column = if count { "event_count" } else { "event_id" };
        let actual = execute(&format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        ))?;
        assert_eq!(actual, if count { "2\n" } else { "61:70:34\n61:70:35\n" });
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
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-numeric"]
fn retained_numeric_checks_integer_domains_without_loss() -> Result<(), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    for (source, logical, refused) in [
        ("signed", "uint64", [2, 3]),
        ("unsigned", "int64", [4, 5]),
        ("decimal", "int64", [4, 5]),
    ] {
        let spec = serde_json::json!({"version":3,"dataset":"identity.events","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"Value":{"path":[source],"type":logical,"optional":true,"nullable":true}}});
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let projection = Projection::compile_contract(
            &descriptor,
            Sha256::digest(&descriptor).into(),
            &contract,
        )?;
        for (index, event) in events.iter().enumerate() {
            let expected = contract.project(&event["document"]);
            assert_eq!(expected.is_ok(), !refused.contains(&index));
            let sql = format!(
                "{SETUP} CREATE VIEW fixture.selected AS SELECT * FROM fixture.raw WHERE occurrence_id='{index}'; SELECT payload FROM ({}) FORMAT TSVRaw;",
                projection.select("fixture", "selected")?
            );
            let result = execute(&sql);
            if refused.contains(&index) {
                assert!(
                    matches!(result,Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
                    "{source} row {index}: {result:?}"
                );
            } else {
                assert_eq!(
                    serde_json::from_str::<Value>(result?.trim())?,
                    contract.native_row(&expected?)?["payload"]
                );
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-numeric"]
fn retained_numeric_rejects_invalid_payloads_and_physical_type_drift() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    let descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    let names = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    for (field, value) in [
        ("decimal", "toDecimal128('-1',0)"),
        ("decimal", "toDecimal128('18446744073709551616',0)"),
        ("floating", "toFloat64('nan')"),
        ("floating", "toFloat64('inf')"),
        ("floating", "toFloat64('-inf')"),
    ] {
        let document = replace_field("document", &names, field, value);
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE ({document} AS document) FROM fixture.raw WHERE occurrence_id='2'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result,Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
            "{field}: {result:?}"
        );
    }
    for (original, changed) in [
        ("signed Nullable(Int64)", "signed Nullable(UInt64)"),
        ("unsigned Nullable(UInt64)", "unsigned Nullable(Int64)"),
        ("floating Nullable(Float64)", "floating Nullable(Int64)"),
    ] {
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (CAST(document,replaceAll(toTypeName(document),{},{})) AS document) FROM fixture.raw WHERE occurrence_id='0'; SELECT payload FROM ({});",
            str_literal(original),
            str_literal(changed),
            projection.select("fixture", "bad")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result,Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
            "{original}: {result:?}"
        );
    }
    Ok(())
}
