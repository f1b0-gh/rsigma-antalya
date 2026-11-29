//! Original SDK Parquet admission/readback precedes these SQL qualification tests.
use super::*;
use rsigma_antalya_runner::source::ecspect::{Projection, native::DocumentMetadata};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[test]
#[ignore = "requires pinned engine with original SDK Parquet at /fixture-native"]
fn native_recursive_payload_and_rules_survive_restoration() -> Result<(), TestError> {
    qualify_native_payload(ecspect_native_fixture::RECURSIVE_CONTRACT)
}

#[test]
#[ignore = "requires pinned engine with original SDK Parquet at /fixture-native"]
fn native_variant_payload_and_rules_survive_restoration() -> Result<(), TestError> {
    qualify_native_payload(ecspect_native_fixture::VARIANT_CONTRACT)
}

fn qualify_native_payload(contract: &[u8]) -> Result<(), TestError> {
    use super::ecspect_native_fixture as fixture;
    let setup = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-native/native.parquet',Parquet);";
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let columns: Vec<_> = columns
        .into_iter()
        .filter(|(name, _)| !name.starts_with("host_"))
        .collect();
    let actual_columns = execute(&format!("{setup} DESCRIBE fixture.raw FORMAT JSONEachRow;"))?
        .lines()
        .map(|line| -> Result<_, TestError> {
            let row: Value = serde_json::from_str(line)?;
            Ok((
                row["name"]
                    .as_str()
                    .ok_or(TestError::Missing("column name"))?
                    .to_owned(),
                row["type"]
                    .as_str()
                    .ok_or(TestError::Missing("column type"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual_columns, columns);
    let rules = rsigma_parser::parse_sigma_yaml(fixture::RECURSIVE_RULES)?;
    let expected_hits = fixture::recursive_expected(false)?;
    for carrier in [3, 2] {
        let mut spec: Value = serde_json::from_slice(contract)?;
        if carrier == 2 {
            spec["version"] = 2.into();
            spec.as_object_mut()
                .ok_or(TestError::Missing("contract object"))?
                .remove("tagged_json_column");
            spec["json_string_column"] = "payload".into();
        }
        let c = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let projection = Arc::new(Projection::compile_native_contract(
            fixture::DESCRIPTOR,
            Sha256::digest(fixture::DESCRIPTOR).into(),
            "ecspect-native-typed-v1",
            &columns,
            DocumentMetadata {
                tenant: "a",
                event_namespace: "p",
                event_id_path: &["event", "id"],
                utc_timestamp_path: &["@timestamp"],
            },
            &c,
        )?);
        let payloads = execute(&format!(
            "{setup} SELECT payload FROM ({}) ORDER BY event_id FORMAT JSONEachRow;",
            projection.select("fixture", "raw")?
        ))?;
        let rows = payloads
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        let originals: Vec<_> = include_str!("../fixtures/ecspect-native/events.jsonl")
            .lines()
            .collect();
        assert_eq!(rows.len(), originals.len());
        for (row, original) in rows.iter().zip(originals) {
            let actual: Value = serde_json::from_str(
                row["payload"]
                    .as_str()
                    .ok_or(TestError::Missing("payload"))?,
            )?;
            let expected = c.native_row(&c.project_json(original.as_bytes())?)?;
            let expected = if carrier == 2 {
                serde_json::from_str(
                    expected["payload"]
                        .as_str()
                        .ok_or(TestError::Missing("expected JSON text"))?,
                )?
            } else {
                expected["payload"].clone()
            };
            assert_eq!(actual, expected, "carrier {carrier}");
        }
        let source = SourceManifest::new(
            "test.raw".into(),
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
                columns.clone(),
                Arc::clone(&projection),
                "sdk:recursive".into(),
            )?],
        )?;
        let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
        let prepared =
            rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &source, window)?;
        assert_eq!(prepared.queries.len(), 4);
        let saved = prepared
            .queries
            .first()
            .and_then(PreparedSelect::source_manifest)
            .ok_or(TestError::Missing("source manifest"))?;
        let (mut restored, window) = SourceManifest::restore(saved)?;
        assert!(
            rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &restored, window)
                .is_err()
        );
        restored.bind_projection("sdk:recursive", projection)?;
        let replay =
            rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &restored, window)?;
        for query in replay.queries {
            let column = if query.rule_id().starts_with("40000004") {
                "event_count"
            } else {
                "event_id"
            };
            let output = execute(&format!(
                "{setup}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
                settings(&query)?,
                bound(&query, window)
            ))?;
            let actual: Vec<_> = output.lines().map(str::to_owned).collect();
            assert_eq!(
                &actual,
                expected_hits
                    .get(query.rule_id())
                    .ok_or(TestError::Missing("oracle rule"))?,
                "carrier {carrier}, rule {}",
                query.rule_id()
            );
        }
    }
    Ok(())
}
