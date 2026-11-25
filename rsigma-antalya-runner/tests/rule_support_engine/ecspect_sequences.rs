//! SDK-admitted cross-representation sequence rows and separate corruption controls.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-sequences/"
);
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-sequences/native.parquet',Parquet);";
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
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-sequences"]
fn retained_sequence_sdk_payload_and_rules_survive_source_restore() -> Result<(), TestError> {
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
            "fixture:sequences".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-sequences/rules.yml");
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
    restored.bind_projection("fixture:sequences", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("61000003");
        let column = if count { "event_count" } else { "event_id" };
        let actual = execute(&format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        ))?;
        assert_eq!(actual, if count { "1\n" } else { "61:70:33\n61:70:35\n" });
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
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-sequences"]
fn retained_sequence_refuses_invalid_lengths_slots_tails_and_markers() -> Result<(), TestError> {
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
    let numbers = |field: &str, value: &str| {
        change(
            "numbers",
            &replace_field(
                "tupleElement(document,'numbers')",
                &["length", "slot_0", "slot_1", "tail"],
                field,
                value,
            ),
        )
    };
    for (occurrence, mutation) in [
        ("5", numbers("length", "toInt64(-1)")),
        ("5", numbers("length", "toInt64('-9223372036854775808')")),
        ("5", numbers("length", "toInt64('9223372036854775807')")),
        ("5", numbers("length", "NULL")),
        ("5", numbers("length", "toInt64(4097)")),
        ("5", numbers("length", "toInt64(2)")),
        ("5", numbers("tail", "[]")),
        ("3", numbers("slot_1", "toInt64(42)")),
        ("5", change("pair", "[toInt64(5)]")),
        ("5", change("pair", "[toInt64(5),NULL,toInt64(7)]")),
        ("2", change("emptylist", "['hidden']")),
        (
            "3",
            change(
                "bounded",
                &replace_field(
                    "tupleElement(document,'bounded')",
                    &["length", "slot_0"],
                    "length",
                    "toInt64(2)",
                ),
            ),
        ),
        (
            "2",
            change(
                "bounded",
                &replace_field(
                    "tupleElement(document,'bounded')",
                    &["length", "slot_0"],
                    "slot_0",
                    "true",
                ),
            ),
        ),
        (
            "2",
            change(
                "emptytuple",
                &replace_field(
                    "tupleElement(document,'emptytuple')",
                    &["length"],
                    "length",
                    "toInt64(1)",
                ),
            ),
        ),
        (
            "5",
            "arrayPushBack(null_paths,'/numbers/4') AS null_paths".into(),
        ),
        (
            "5",
            "arrayPushBack(absent_paths,'/numbers/0') AS absent_paths".into(),
        ),
        (
            "1",
            "arrayPushBack(null_paths,'/numbers/0') AS null_paths".into(),
        ),
        (
            "5",
            "arrayPushBack(null_paths,'/nested/2/0') AS null_paths".into(),
        ),
    ] {
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE ({mutation}) FROM fixture.raw WHERE occurrence_id='{occurrence}'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        );
        let result = execute(&sql);
        match result {
            Err(TestError::Engine { stderr, .. }) => {
                assert!(stderr.contains("RSigma:"), "{stderr}")
            }
            Err(error) => return Err(error),
            Ok(output) => panic!("invalid sequence accepted: {mutation}: {output}"),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-sequences"]
fn retained_sequence_checks_slot_and_list_types_when_values_are_absent() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    for (original, changed) in [
        ("slot_1 Nullable(Int64)", "slot_1 Nullable(UInt64)"),
        (
            "pair Array(Nullable(Int64))",
            "pair Array(Nullable(UInt64))",
        ),
        (
            "emptylist Array(Nullable(String))",
            "emptylist Array(Nullable(UInt64))",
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
            matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
            "{result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-sequences"]
fn retained_tuple_as_array_keeps_the_canonical_member_limit() -> Result<(), TestError> {
    let (contract, projection) = fixture()?;
    let descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    let names = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    for count in [4096, 4097] {
        let original = "tupleElement(document,'numbers')";
        let numbers = replace_field(
            original,
            &["length", "slot_0", "slot_1", "tail"],
            "length",
            &format!("toInt64({count})"),
        );
        let numbers = replace_field(
            &numbers,
            &["length", "slot_0", "slot_1", "tail"],
            "tail",
            &format!("arrayMap(i -> toNullable(toInt64(i)),range({count}-2))"),
        );
        let document = replace_field("document", &names, "numbers", &numbers);
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.large AS SELECT * REPLACE ({document} AS document) FROM fixture.raw WHERE occurrence_id='4'; SELECT payload FROM ({}) FORMAT TSVRaw;",
            projection.select("fixture", "large")?
        );
        let mut document = events.get(4).ok_or(TestError::Missing("event 4"))?["document"].clone();
        let mut numbers = vec![serde_json::json!(i64::MAX), serde_json::json!(i64::MIN)];
        numbers.extend((0..count - 2).map(|i| serde_json::json!(i)));
        document["numbers"] = Value::Array(numbers);
        let expected = contract.project(&document);
        assert_eq!(expected.is_ok(), count == 4096);
        if count == 4096 {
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
