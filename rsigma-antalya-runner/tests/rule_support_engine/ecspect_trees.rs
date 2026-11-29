//! Original SDK tree projections compared with canonical Rust projection.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
const DIR: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/ecspect-trees/");
fn fixture(pooled: bool) -> Result<(rsigma_data::Contract, Projection), TestError> {
    let variant = if pooled { "pooled" } else { "unpooled" };
    let bytes = std::fs::read(format!("{DIR}{variant}/descriptor.json"))?;
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../fixtures/ecspect-trees/contract.json"
    ))?;
    let projection =
        Projection::compile_contract(&bytes, Sha256::digest(&bytes).into(), &contract)?;
    Ok((contract, projection))
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_trees_preserve_original_values() -> Result<(), TestError> {
    for pooled in [false, true] {
        let (contract, projection) = fixture(pooled)?;
        let variant = if pooled { "pooled" } else { "unpooled" };
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; SET output_format_json_quote_64bit_integers=0; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-trees/{variant}/native.parquet',Parquet); SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
            projection.select("fixture", "raw")?
        );
        let actual = execute(&sql)?
            .lines()
            .map(serde_json::from_str::<Value>)
            .collect::<Result<Vec<_>, _>>()?;
        let events: Vec<Value> =
            serde_json::from_slice(&std::fs::read(format!("{DIR}{variant}/events.json"))?)?;
        let expected = events
            .iter()
            .map(|e| -> Result<Value, TestError> {
                Ok(contract.native_row(&contract.project(&e["document"])?)?["payload"].clone())
            })
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(actual, expected, "{variant}");
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_trees_validate_original_sdk_topology_controls() -> Result<(), TestError> {
    let (contract, projection) = fixture(false)?;
    let controls: std::collections::BTreeMap<String, Value> = serde_json::from_slice(
        include_bytes!("../fixtures/ecspect-trees/controls/expected.json"),
    )?;
    for (name, control) in controls {
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-trees/controls/native.parquet',Parquet) WHERE occurrence_id={}; SELECT payload FROM ({}) FORMAT TSVRaw;",
            str_literal(&name),
            projection.select("fixture", "raw")?
        );
        let actual = execute(&sql);
        if control["accepted"] == true {
            let expected = contract
                .native_row(&contract.project(&serde_json::json!({"payload":control["value"]}))?)?
                ["payload"]
                .clone();
            assert_eq!(
                serde_json::from_str::<Value>(actual?.trim())?,
                expected,
                "{name}"
            );
        } else {
            assert!(
                matches!(actual,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma:")),
                "{name}: {actual:?}"
            );
        }
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_trees_reject_corrupt_pool_ownership() -> Result<(), TestError> {
    let (_, projection) = fixture(true)?;
    let controls: Vec<String> = serde_json::from_slice(include_bytes!(
        "../fixtures/ecspect-trees/pool-controls.json"
    ))?;
    for name in controls {
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-trees/pool-controls.parquet',Parquet) WHERE occurrence_id={}; SELECT payload FROM ({});",
            str_literal(&name),
            projection.select("fixture", "raw")?
        );
        let actual = execute(&sql);
        assert!(
            matches!(actual,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma:")),
            "{name}: {actual:?}"
        );
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_tree_depth_reaches_the_separate_canonical_budget() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(
        &serde_json::json!({"version":3,"dataset":"identity.events","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{"User":{"path":["user","id"],"type":"union","alternatives":[{"type":"string"},{"type":"bool"}]}}}),
    )?)?;
    for mode in ["variant", "wrapped"] {
        let descriptor = std::fs::read(format!("{DIR}depth-{mode}/descriptor.json"))?;
        let projection = Projection::compile_contract(
            &descriptor,
            Sha256::digest(&descriptor).into(),
            &contract,
        )?;
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-trees/depth-{mode}/native.parquet',Parquet); SELECT payload FROM ({}) FORMAT TSVRaw;",
            projection.select("fixture", "raw")?
        );
        // The retained decoder admits these SDK-valid depth-64 trees. The
        // existing whole-document canonical validator has a stricter bound.
        // Its refusal must not be confused with a storage-wrapper depth error.
        let actual = execute(&sql);
        assert!(
            matches!(actual, Err(TestError::Engine { ref stderr, .. })
            if stderr.contains("RSigma: invalid JSON depth, duplicate keys or numeric domain")
                && !stderr.contains("RSigma: invalid retained ECSpect value")),
            "{mode}: {actual:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_trees_execute_rules_after_source_restore() -> Result<(), TestError> {
    let (contract, projection) = fixture(true)?;
    const SETUP: &str = "SET short_circuit_function_evaluation='disable'; SET output_format_json_quote_64bit_integers=0; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-trees/pooled/native.parquet',Parquet);";
    let projection = std::sync::Arc::new(projection);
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
            std::sync::Arc::clone(&projection),
            "fixture:trees".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-trees/rules.yml");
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
    restored.bind_projection("fixture:trees", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("65000003");
        let column = if count { "event_count" } else { "event_id" };
        let sql = format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        );
        let actual = execute(&sql)?;
        assert_eq!(actual, if count { "1\n" } else { "61:70:36\n" });
    }
    Ok(())
}
