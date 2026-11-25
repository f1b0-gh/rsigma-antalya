//! Original SDK Parquet is the physical input; canonical Rust projection is the oracle.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-variants/"
);
const SETUP: &str = "SET short_circuit_function_evaluation='disable'; SET output_format_json_quote_64bit_integers=0; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-variants/native.parquet',Parquet);";

fn fixture() -> Result<(rsigma_data::Contract, Projection), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["compact"],"type":"union","optional":true,"nullable":true,
            "alternatives":[{"type":"string"},{"type":"bool"},{"type":"number"}]
        }}
    }))?)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    Ok((contract, projection))
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_preserve_original_categories_and_union_selection() -> Result<(), TestError> {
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
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_reject_scalar_marker_on_null_variant() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    let sql = format!(
        "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (arrayConcat(scalar_paths,['/compact']) AS scalar_paths) FROM fixture.raw WHERE occurrence_id='1'; SELECT payload FROM ({});",
        projection.select("fixture", "bad")?
    );
    let result = execute(&sql);
    assert!(
        matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
        "{result:?}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_reject_unowned_presence_markers() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    for side in ["scalar_paths", "null_paths", "absent_paths"] {
        let result = execute(&format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (arrayConcat({side},['compact']) AS {side}) FROM fixture.raw WHERE occurrence_id='2'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        ));
        assert!(
            matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
            "{side}: {result:?}"
        );
    }
    Ok(())
}

fn replace(value: &str, names: &[&str], key: &str, replacement: &str) -> String {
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
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_reject_invalid_payloads() -> Result<(), TestError> {
    let (_, projection) = fixture()?;
    let descriptor: Value =
        serde_json::from_slice(&std::fs::read(format!("{DIR}descriptor.json"))?)?;
    let properties = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?;
    let names = properties.keys().map(String::as_str).collect::<Vec<_>>();
    let compact = "tupleElement(document,'compact')";
    let compact_names = ["bool", "float64", "int64", "string", "uint64_decimal"];
    let mut cases = Vec::new();
    for (id, key, value) in [
        ("2", "bool", "true"),
        ("2", "string", "NULL"),
        ("0", "string", "'hidden'"),
    ] {
        cases.push((
            id,
            replace(
                "document",
                &names,
                "compact",
                &replace(compact, &compact_names, key, value),
            ),
        ));
    }
    let arms = properties["complex"]["arms"]
        .as_object()
        .ok_or(TestError::Missing("arms"))?;
    let mut variant_names = vec!["tag"];
    variant_names.extend(arms.keys().map(String::as_str));
    let complex = "tupleElement(document,'complex')";
    for (id, tag) in [("2", "'unknown'"), ("2", "''"), ("0", "'unknown'")] {
        cases.push((
            id,
            replace(
                "document",
                &names,
                "complex",
                &replace(complex, &variant_names, "tag", tag),
            ),
        ));
    }
    let object = arms
        .iter()
        .find(|(_, arm)| arm["type"] == "object")
        .map(|(name, _)| name.as_str())
        .ok_or(TestError::Missing("object arm"))?;
    let object_value = format!("tupleElement({complex},{})", str_literal(object));
    let object_value = replace(&object_value, &["name", "score"], "name", "'hidden'");
    cases.push((
        "2",
        replace(
            "document",
            &names,
            "complex",
            &replace(complex, &variant_names, object, &object_value),
        ),
    ));
    for (index, (id, document)) in cases.iter().enumerate() {
        let result = execute(&format!(
            "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE ({document} AS document) FROM fixture.raw WHERE occurrence_id='{id}'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        ));
        assert!(
            matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
            "control {index}: {result:?}"
        );
    }
    // The list is absent, so a per-element type check cannot detect this drift.
    // UInt8 still type-checks as a condition; only the explicit Bool guard rejects it.
    let changed = format!(
        "replaceRegexpOne(toTypeName(document),{},'many Array(Tuple(bool Nullable(UInt8)')",
        str_literal("many Array\\(Tuple\\([[:space:]]*bool Nullable\\(Bool\\)")
    );
    assert_eq!(
        execute(&format!(
            "{SETUP} SELECT {changed}!=toTypeName(document) FROM fixture.raw LIMIT 1 FORMAT TSV;"
        ))?,
        "1\n"
    );
    let result = execute(&format!(
        "{SETUP} CREATE VIEW fixture.bad AS SELECT * REPLACE (CAST(document,{changed}) AS document) FROM fixture.raw WHERE occurrence_id='0'; SELECT payload FROM ({});",
        projection.select("fixture", "bad")?
    ));
    assert!(
        matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
        "empty list type: {result:?}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_structural_variants_probe_original_values_before_selecting_an_arm()
-> Result<(), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["complex"],"type":"union","optional":true,"nullable":true,
            "alternatives":[
                {"type":"string"},
                {"type":"object","properties":{"name":{"type":"string","optional":true},"score":{"type":"int64","optional":true}}},
                {"type":"array","items":{"type":"string","nullable":true}},
                {"type":"tuple","elements":[{"type":"int64","nullable":true},{"type":"string"}]}
            ]
        }}
    }))?)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    let events: Vec<Value> = serde_json::from_slice(&std::fs::read(format!("{DIR}events.json"))?)?;
    let mut expected = Vec::new();
    for (index, event) in events.iter().enumerate() {
        let projected = contract.project(&event["document"]);
        if index == 8 {
            // The SDK picked one physical arm for [null,"x"]. The contract
            // admits both the nullable string array and positional tuple.
            assert!(projected.is_err());
        } else {
            expected.push(contract.native_row(&projected?)?["payload"].clone());
        }
    }
    let select = projection.select("fixture", "selected")?;
    let actual = execute(&format!("{SETUP} CREATE VIEW fixture.selected AS SELECT * FROM fixture.raw WHERE occurrence_id!='8'; SELECT payload FROM ({select}) ORDER BY event_id FORMAT TSVRaw;"))?
        .lines().map(serde_json::from_str::<Value>).collect::<Result<Vec<_>,_>>()?;
    assert_eq!(actual, expected);
    let result = execute(&format!(
        "{SETUP} CREATE VIEW fixture.selected AS SELECT * FROM fixture.raw WHERE occurrence_id='8'; SELECT payload FROM ({select});"
    ));
    assert!(
        matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
        "ambiguous original: {result:?}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_preserve_scalar_list_cardinality() -> Result<(), TestError> {
    let descriptor = std::fs::read(format!("{DIR}descriptor.json"))?;
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{"Value":{
            "path":["many"],"type":"union","optional":true,"nullable":true,
            "alternatives":[{"type":"string"},{"type":"bool"},{"type":"number"},
                {"type":"array","items":{"type":"union","nullable":true,
                    "alternatives":[{"type":"string"},{"type":"bool"},{"type":"number"}]}}]
        }}
    }))?)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    let actual = execute(&format!(
        "{SETUP} SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
        projection.select("fixture", "raw")?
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
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-variants"]
fn retained_variants_execute_rules_after_source_restore() -> Result<(), TestError> {
    let (contract, projection) = fixture()?;
    let projection = Arc::new(projection);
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
            "fixture:variants".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-variants/rules.yml");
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
    restored.bind_projection("fixture:variants", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("64000003");
        let column = if count { "event_count" } else { "event_id" };
        let sql = format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        );
        if let Some(directory) = std::env::var_os("RSIGMA_VARIANT_DIAGNOSTICS") {
            let directory = std::path::PathBuf::from(directory);
            std::fs::create_dir_all(&directory)?;
            std::fs::write(
                directory.join(format!("variant-{}.sql", query.rule_id())),
                &sql,
            )?;
        }
        let actual = execute(&sql)?;
        assert_eq!(actual, if count { "1\n" } else { "61:70:37\n" });
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-maps"]
fn retained_maps_and_mixed_objects_support_original_union_probes() -> Result<(), TestError> {
    let descriptor = include_bytes!("../fixtures/ecspect-maps/descriptor.json");
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&json!({
        "version":3,"dataset":"identity.events","tagged_json_column":"payload",
        "logsource":{"category":"test"},"fields":{
            "Value":{"path":["labels","a.b/~"],"type":"union","optional":true,"nullable":true,
                "alternatives":[{"type":"string"},{"type":"object","properties":{
                    "name":{"type":"string","optional":true,"nullable":true},
                    "n":{"type":"number","optional":true,"nullable":true},
                    "bits":{"type":"number","optional":true,"nullable":true}
                }}]},
            "Extra":{"path":["optional","x/y~z"],"type":"string","optional":true,"nullable":true}
        }
    }))?)?;
    let projection =
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
    let events: Vec<Value> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-maps/events.json"))?;
    let expected = events
        .iter()
        .map(|event| -> Result<Value, TestError> {
            Ok(contract.native_row(&contract.project(&event["document"])?)?["payload"].clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    let setup = SETUP.replace(
        "/fixture-variants/native.parquet",
        "/fixture-maps/native.parquet",
    );
    let actual = execute(&format!(
        "{setup} SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
        projection.select("fixture", "raw")?
    ))?
    .lines()
    .map(serde_json::from_str::<Value>)
    .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual, expected);
    let layout: Value = serde_json::from_slice(descriptor)?;
    let properties = layout["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?;
    let names = properties.keys().map(String::as_str).collect::<Vec<_>>();
    let labels = "tupleElement(document,'labels')";
    let optional = "tupleElement(document,'optional')";
    let extras = format!("tupleElement({optional},'extras')");
    let mutations = [
        replace(
            "document",
            &names,
            "labels",
            &format!("arrayConcat({labels},{labels})"),
        ),
        replace(
            "document",
            &names,
            "optional",
            &format!(
                "CAST(tuple(tupleElement({optional},'fields'),arrayPushBack({extras},tuple('label','hidden'))),toTypeName({optional}))"
            ),
        ),
    ];
    for document in mutations {
        let result = execute(&format!(
            "{setup} CREATE VIEW fixture.bad AS SELECT * REPLACE ({document} AS document) FROM fixture.raw WHERE occurrence_id='5'; SELECT payload FROM ({});",
            projection.select("fixture", "bad")?
        ));
        assert!(
            matches!(result, Err(TestError::Engine { ref stderr, .. }) if stderr.contains("RSigma:")),
            "{result:?}"
        );
    }
    Ok(())
}
