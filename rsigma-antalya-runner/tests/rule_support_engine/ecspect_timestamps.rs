//! Original SDK timestamps, checked against canonical Rust projection.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::Value;
use sha2::{Digest, Sha256};
const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/ecspect-timestamps/"
);
fn fixture(clock: bool, tagged: bool) -> Result<(rsigma_data::Contract, Projection), TestError> {
    let variant = if clock { "clock" } else { "fields" };
    let mode = if tagged { "tagged" } else { "flat" };
    let bytes = std::fs::read(format!("{DIR}{variant}/descriptor.json"))?;
    let contract =
        rsigma_data::Contract::from_json(&std::fs::read(format!("{DIR}{mode}-contract.json"))?)?;
    let projection =
        Projection::compile_contract(&bytes, Sha256::digest(&bytes).into(), &contract)?;
    Ok((contract, projection))
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-timestamps"]
fn retained_timestamps_preserve_original_text_and_microsecond_clocks() -> Result<(), TestError> {
    for clock in [false, true] {
        for tagged in [false, true] {
            let (contract, projection) = fixture(clock, tagged)?;
            let variant = if clock { "clock" } else { "fields" };
            let selected = if tagged {
                "payload"
            } else {
                "when,when_state,times,times_state"
            };
            let sql = format!(
                "SET short_circuit_function_evaluation='disable'; SET output_format_json_quote_64bit_integers=0; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/{variant}/native.parquet',Parquet); SELECT {selected},toUnixTimestamp64Micro(ts) AS clock FROM ({}) ORDER BY event_id FORMAT JSONEachRow;",
                projection.select("fixture", "raw")?
            );
            let mut actual = execute(&sql)?
                .lines()
                .map(serde_json::from_str::<Value>)
                .collect::<Result<Vec<_>, _>>()?;
            if tagged {
                for row in &mut actual {
                    let payload = row["payload"]
                        .as_str()
                        .ok_or(TestError::Missing("tagged JSON text"))?;
                    row["payload"] = serde_json::from_str(payload)?;
                }
            }
            let events: Vec<Value> =
                serde_json::from_slice(&std::fs::read(format!("{DIR}{variant}/events.json"))?)?;
            let expected = events
                .iter()
                .enumerate()
                .map(|(i, event)| -> Result<Value, TestError> {
                    let mut native = contract.native_row(&contract.project(&event["document"])?)?;
                    native
                        .as_object_mut()
                        .ok_or(TestError::Missing("canonical row object"))?
                        .insert(
                            "clock".into(),
                            serde_json::json!(if clock && i % 2 == 1 { -1 } else { 1_000_000 }),
                        );
                    Ok(serde_json::to_value(native)?)
                })
                .collect::<Result<Vec<_>, _>>()?;
            assert_eq!(actual, expected, "{variant} tagged={tagged}");
        }
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-timestamps"]
fn retained_timestamps_refuse_invalid_companions() -> Result<(), TestError> {
    let (_, projection) = fixture(false, true)?;
    let controls: Vec<String> = serde_json::from_slice(include_bytes!(
        "../fixtures/ecspect-timestamps/controls.json"
    ))?;
    for name in controls {
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/controls.parquet',Parquet) WHERE occurrence_id={}; SELECT payload FROM ({});",
            str_literal(&name),
            projection.select("fixture", "raw")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma:")),
            "{name}: {result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-timestamps"]
fn retained_timestamp_scalar_projection_rejects_empty_active_pair() -> Result<(), TestError> {
    let descriptor = include_bytes!("../fixtures/ecspect-timestamps/fields/descriptor.json");
    let projection = Projection::compile(
        descriptor,
        Sha256::digest(descriptor).into(),
        &[rsigma_antalya_runner::source::ecspect::Field {
            path: &["when"],
            name: "when",
        }],
    )?;
    let sql = format!(
        "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/controls.parquet',Parquet) WHERE occurrence_id='empty'; SELECT when FROM ({});",
        projection.select("fixture", "raw")?
    );
    let result = execute(&sql);
    assert!(
        matches!(result,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma:")),
        "{result:?}"
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-timestamps"]
fn retained_timestamps_validate_variants_and_scalar_wrapped_lists() -> Result<(), TestError> {
    let descriptor = include_bytes!("../fixtures/ecspect-timestamps/nested/descriptor.json");
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../fixtures/ecspect-timestamps/nested-contract.json"
    ))?;
    let projection =
        Projection::compile_contract(descriptor, Sha256::digest(descriptor).into(), &contract)?;
    let sql = format!(
        "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/nested/native.parquet',Parquet); SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
        projection.select("fixture", "raw")?
    );
    let actual = execute(&sql)?
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let events: Vec<Value> = serde_json::from_slice(include_bytes!(
        "../fixtures/ecspect-timestamps/nested/events.json"
    ))?;
    let expected = events
        .iter()
        .map(|e| -> Result<Value, TestError> {
            Ok(contract.native_row(&contract.project(&e["document"])?)?["payload"].clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-timestamps"]
fn retained_timestamps_reject_clock_rounding_and_hidden_type_drift() -> Result<(), TestError> {
    let (_, clock) = fixture(true, true)?;
    for id in ["positive-nanosecond", "negative-nanosecond"] {
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/clock/precision.parquet',Parquet) WHERE occurrence_id={}; SELECT toUnixTimestamp64Micro(ts) FROM ({});",
            str_literal(id),
            clock.select("fixture", "raw")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma: invalid ECSpect microsecond timestamp")),
            "{id}: {result:?}"
        );
    }
    let descriptor = include_bytes!("../fixtures/ecspect-timestamps/fields/descriptor.json");
    let legacy = Projection::compile(
        descriptor,
        Sha256::digest(descriptor).into(),
        &[rsigma_antalya_runner::source::ecspect::Field {
            path: &["when"],
            name: "when",
        }],
    )?;
    let (_, flat) = fixture(false, false)?;
    let (_, tagged) = fixture(false, true)?;
    for (projection, column) in [(legacy, "when"), (flat, "when"), (tagged, "payload")] {
        let sql = format!(
            "SET short_circuit_function_evaluation='disable'; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/fields/wrong-scale.parquet',Parquet); SELECT {column} FROM ({});",
            projection.select("fixture", "raw")?
        );
        let result = execute(&sql);
        assert!(
            matches!(result,Err(TestError::Engine{ref stderr,..}) if stderr.contains("RSigma:")),
            "{column}: {result:?}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya with original SDK Parquet at /fixture-trees"]
fn retained_timestamps_execute_rules_after_source_restore() -> Result<(), TestError> {
    let (contract, projection) = fixture(true, true)?;
    const SETUP: &str = "SET short_circuit_function_evaluation='disable'; SET output_format_json_quote_64bit_integers=0; CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-timestamps/clock/native.parquet',Parquet);";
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
            "fixture:timestamps".into(),
        )?],
    )?;
    let yaml = include_str!("../fixtures/ecspect-timestamps/rules.yml");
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
    restored.bind_projection("fixture:timestamps", projection)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(prepared.queries.len(), 2);
    assert_eq!(replay.queries.len(), 2);
    for query in replay.queries {
        let count = query.rule_id().starts_with("66000003");
        let column = if count { "event_count" } else { "event_id" };
        let sql = format!(
            "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(&query)?,
            bound(&query, window)
        );
        let actual = execute(&sql)?;
        assert_eq!(actual, if count { "1\n" } else { "61:70:32\n" });
    }
    Ok(())
}
