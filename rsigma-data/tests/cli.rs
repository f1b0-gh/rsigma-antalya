#![deny(clippy::unwrap_used, clippy::expect_used)]
pub mod support;
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};
use support::{TestError, TestResult};
static DIRECTORY_SEQUENCE: AtomicU64 = AtomicU64::new(0);
fn directory() -> TestResult<PathBuf> {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../local/data-cli-tests")
        .join(format!(
            "{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_nanos(),
            DIRECTORY_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
    fs::create_dir_all(p.parent().ok_or(TestError::Missing("directory parent"))?)?;
    fs::create_dir(&p)?;
    Ok(p)
}
#[test]
fn native_command_encodes_ingestion_rows_and_never_emits_partial_batches() -> TestResult {
    let p = directory()?;
    fs::write(
        p.join("contract.json"),
        r#"{"version":3,"dataset":"native","tagged_json_column":"payload","fields":{"S":{"path":["s"],"type":"string","optional":true,"nullable":true},"F":{"path":["f"],"type":"float64"}}}"#,
    )?;
    fs::write(
        p.join("events.jsonl"),
        "{\"f\":-0.0}\n{\"s\":null,\"f\":1.0}\n{\"s\":\"2026-11-25T12:34:56Z\",\"f\":2.0}\n",
    )?;
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("native")
            .arg(p.join("contract.json"))
            .arg(p.join("events.jsonl"))
            .output()
    };
    let output = run()?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = String::from_utf8(output.stdout)?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["payload"]["o"]["k53"]["t"], 0);
    assert_eq!(rows[1]["payload"]["o"]["k53"]["t"], 1);
    assert_eq!(
        rows[2]["payload"]["o"]["k53"]["s"],
        "s:2026-11-25T12:34:56Z"
    );
    assert_eq!(
        rows[0]["payload"]["o"]["k46"]["f"],
        serde_json::json!(1_u64 << 63)
    );
    let schema = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
        .arg("native-schema")
        .arg(p.join("contract.json"))
        .output()?;
    assert!(
        schema.status.success(),
        "{}",
        String::from_utf8_lossy(&schema.stderr)
    );
    let options = std::collections::HashMap::from([
        ("json_string_field".into(), "payload".into()),
        (
            "tagged_json_schema".into(),
            String::from_utf8(schema.stdout)?,
        ),
    ]);
    let backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::from_options(&options);
    backend.validate_options()?;
    let descriptor = backend
        .tagged_json
        .ok_or(TestError::Missing("native schema"))?;
    assert_eq!(rows[0]["payload"]["c"], descriptor.contract_id);
    assert!(descriptor.fields["S"].optional);
    for invalid in [
        "{\"f\":1}",
        "{\"f\":1.0,\"s\":true}",
        "{\"f\":1.0,\"f\":2.0}",
    ] {
        fs::write(
            p.join("events.jsonl"),
            format!("{{\"f\":-0.0}}\n{invalid}\n"),
        )?;
        let output = run()?;
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
    }
    fs::remove_dir_all(p)?;
    Ok(())
}
#[test]
fn command_reports_compatible_and_incompatible_schemas_with_distinct_exit_codes() -> TestResult {
    let p = directory()?;
    fs::write(
        p.join("contract.json"),
        r#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"e","type":"string"}}}"#,
    )?;
    fs::write(
        p.join("rules.yml"),
        "title: x\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n",
    )?;
    for (schema, exit) in [(r#"{"e":"String"}"#, 0), (r#"{"e":"Int64"}"#, 2)] {
        fs::write(p.join("schema.json"), schema)?;
        let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("qualify")
            .arg(p.join("contract.json"))
            .arg(p.join("rules.yml"))
            .arg(p.join("schema.json"))
            .output()?;
        assert_eq!(
            o.status.code(),
            Some(exit),
            "{}",
            String::from_utf8_lossy(&o.stderr)
        );
        let v: serde_json::Value = serde_json::from_slice(&o.stdout)?;
        assert_eq!(v["rules"][0]["compatible"], exit == 0);
    }
    fs::write(
        p.join("rules.yml"),
        "title: x\nname: base\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: count\ncorrelation: {type: event_count, rules: [base], group-by: [E], timespan: 1s, condition: {gte: 2}}\n",
    )?;
    for (precision, exit) in [(6, 0), (9, 0), (8, 2)] {
        fs::write(
            p.join("schema.json"),
            format!(
                r#"{{"e":"String","timestamp":"DateTime64({precision}, 'UTC')","event_id":"String"}}"#
            ),
        )?;
        let report = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("qualify")
            .arg(p.join("contract.json"))
            .arg(p.join("rules.yml"))
            .arg(p.join("schema.json"))
            .output()?;
        assert_eq!(
            report.status.code(),
            Some(exit),
            "{}",
            String::from_utf8_lossy(&report.stdout)
        );
    }
    fs::remove_dir_all(p)?;
    Ok(())
}
#[test]
fn projection_command_preserves_null_state_and_rejects_bad_input() -> TestResult {
    let p = directory()?;
    fs::write(
        p.join("contract.json"),
        r#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string","optional":true,"nullable":true}}}"#,
    )?;
    fs::write(p.join("events.jsonl"), "{}\n{\"e\":null}\n{\"e\":\"\"}\n")?;
    let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
        .arg("project")
        .arg(p.join("contract.json"))
        .arg(p.join("events.jsonl"))
        .output()?;
    assert!(o.status.success());
    let rows = String::from_utf8(o.stdout)?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows[0]["fields"]["E"]["state"], "missing");
    assert_eq!(rows[1]["fields"]["E"]["state"], "null");
    assert_eq!(rows[2]["fields"]["E"]["value"]["value"], "");
    fs::write(p.join("events.jsonl"), "{}\n{\"e\":42}\n")?;
    let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
        .arg("project")
        .arg(p.join("contract.json"))
        .arg(p.join("events.jsonl"))
        .output()?;
    assert_eq!(o.status.code(), Some(1));
    assert!(o.stdout.is_empty());
    Ok(())
}

#[test]
fn byte_input_rejects_oversized_integers_and_correctly_rounds_floats() -> TestResult {
    let p = directory()?;
    fs::write(
        p.join("contract.json"),
        r#"{"version":1,"dataset":"x","fields":{"F":{"path":["f"],"column":"f","type":"float64"}}}"#,
    )?;
    for (input, code) in [("18446744073709551617", 1), ("9.493827160493826e+140", 0)] {
        fs::write(p.join("events.jsonl"), format!("{{\"f\":{input}}}\n"))?;
        let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("project")
            .arg(p.join("contract.json"))
            .arg(p.join("events.jsonl"))
            .output()?;
        assert_eq!(o.status.code(), Some(code), "{input}");
        if code == 0 {
            let mut raw: Box<serde_json::value::RawValue> = serde_json::from_slice(&o.stdout)?;
            for key in ["fields", "F", "value", "value"] {
                let mut map: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                    serde_json::from_str(raw.get())?;
                raw = map
                    .remove(key)
                    .ok_or(TestError::Missing("projected field"))?;
            }
            assert_eq!(
                raw.get().parse::<f64>()?.to_bits(),
                input.parse::<f64>()?.to_bits()
            );
        } else {
            assert!(o.stdout.is_empty());
        }
    }
    Ok(())
}
