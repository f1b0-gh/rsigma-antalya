//! SDK-admitted positional tuple rows and separate corruption controls.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-tuples/"
);
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-tuples/native.parquet',Parquet);";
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
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-tuples"]
fn retained_tuple_sdk_payload_and_rules_survive_source_restore() -> Result<(), TestError> {
    let (contract, projection) = fixture()?;
    let select = projection.select("fixture", "raw")?;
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
            "fixture:tuples".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-tuples/rules.yml");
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
    restored.bind_projection("fixture:tuples", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("60000003");
        let column = if count { "event_count" } else { "event_id" };
        let actual = execute(&format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        ))?;
        assert_eq!(
            actual,
            if count {
                "1\n"
            } else {
                "61:70:30\n61:70:31\n61:70:32\n61:70:33\n61:70:34\n61:70:35\n"
            }
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-tuples"]
fn retained_tuple_refuses_length_unused_slots_and_sidecar_corruption() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    let descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    let names = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let replace = |value: &str, names: &[&str], key: &str, replacement: &str| {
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
    };
    let optional = "tupleElement(document,'optional')";
    let slots = ["length", "slot_0", "slot_1", "slot_2", "tail"];
    let change_optional = |key, value| {
        format!(
            "{} AS document",
            replace(
                "document",
                &names,
                "optional",
                &replace(optional, &slots, key, value)
            )
        )
    };
    let short = replace(
        "tupleElement(document,'short')",
        &["length", "slot_0", "slot_1", "slot_2"],
        "slot_1",
        "'hidden'",
    );
    for mutation in [
        change_optional("length", "toInt64(0)"),
        format!(
            "{} AS document",
            replace("document", &names, "short", &short)
        ),
        change_optional("tail", "[]"),
        "arrayPushBack(null_paths,'/optional/5') AS null_paths".into(),
        "arrayPushBack(absent_paths,'/optional/0') AS absent_paths".into(),
        "arrayPushBack(null_paths,'/nested/0/0') AS null_paths".into(),
    ] {
        let sql = format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE ({mutation}) FROM fixture.raw WHERE occurrence_id='2'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        );
        match execute(&sql) {
            Err(TestError::Engine { stderr, .. }) => {
                assert!(stderr.contains("RSigma:"), "{stderr}")
            }
            Err(error) => return Err(error),
            Ok(output) => panic!("corrupt tuple was accepted: {mutation}: {output}"),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with admitted SDK Parquet at /fixture-tuples"]
fn retained_tuple_arrays_preserve_cumulative_budget_and_physical_types() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    // Many small cells cross the canonical work budget while the encoded
    // output stays below its separate 1 MiB bound. Controlled physical rows
    // isolate accounting from the SDK fixture's original null markers.
    let mut descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    descriptor["layout"] = serde_json::json!({"type":"object","properties":{
        "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
        "many":{"type":"list","items":{"type":"tuple","items":vec![serde_json::json!({"type":"int64"});16]}}
    }});
    let descriptor = serde_json::to_vec(&descriptor)?;
    let budget_contract = rsigma_data::Contract::from_json(&serde_json::to_vec(
        &serde_json::json!({
            "version":3,"dataset":"identity.events","tagged_json_column":"payload","logsource":{"category":"test"},
            "fields":{"Many":{"path":["many"],"type":"array","items":{"type":"tuple","elements":vec![serde_json::json!({"type":"int64"});16]}}}
        }),
    )?)?;
    let budget_projection = Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        &budget_contract,
    )?;
    let slots = (0..16)
        .map(|i| format!("slot_{i} Nullable(Int64)"))
        .collect::<Vec<_>>()
        .join(",");
    let zeroes = ["toNullable(toInt64(0))"; 16].join(",");
    for count in [900, 950] {
        let document = serde_json::json!({"many":vec![serde_json::json!(vec![0;16]);count]});
        let projected = budget_contract.project(&document);
        assert_eq!(projected.is_ok(), count == 900);
        if count == 900 {
            assert!(
                budget_contract.native_row(&projected?)?["payload"]
                    .to_string()
                    .len()
                    < 1_048_576
            );
        } else {
            assert!(matches!(projected, Err(rsigma_data::Error::Limit)));
        }
        let sql = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.budget(tenant String,producer String,occurrence_id String,document Tuple(`@timestamp` String,event Tuple(dataset String,id String),many Array(Tuple(length Int64,{slots}))),null_paths Array(String),absent_paths Array(String),scalar_paths Array(String)) ENGINE=Memory; INSERT INTO fixture.budget SELECT 'a','p','0',tuple('1970-01-01T00:00:01Z',tuple('identity.events','0'),arrayMap(i -> tuple(toInt64(16),{zeroes}),range({count}))),[],[],[]; SELECT length(payload) FROM ({});",
            budget_projection.select("fixture", "budget")?
        );
        if count == 900 {
            assert!(!execute(&sql)?.trim().is_empty());
        } else {
            let result = execute(&sql);
            assert!(
                matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
                "{result:?}"
            );
        }
    }
    // Even an absent optional tuple must not hide a reader's changed leaf type.
    let sql = format!(
        "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (CAST(document,replaceAll(toTypeName(document),'slot_1 Nullable(Int64)','slot_1 Nullable(UInt64)')) AS document) FROM fixture.raw WHERE occurrence_id='0'; SELECT payload FROM ({});",
        projection.select("fixture", "bad")?
    );
    let result = execute(&sql);
    assert!(
        matches!(result, Err(TestError::Engine {ref stderr,..}) if stderr.contains("RSigma:")),
        "{result:?}"
    );
    Ok(())
}
