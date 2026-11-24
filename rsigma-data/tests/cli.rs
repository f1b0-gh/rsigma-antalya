use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
};
static DIRECTORY_SEQUENCE: AtomicU64 = AtomicU64::new(0);
fn directory() -> PathBuf {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../local/data-cli-tests")
        .join(format!(
            "{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            DIRECTORY_SEQUENCE.fetch_add(1, Ordering::Relaxed)
        ));
    fs::create_dir_all(p.parent().unwrap()).unwrap();
    fs::create_dir(&p).unwrap();
    p
}
#[test]
fn command_reports_compatible_and_incompatible_schemas_with_distinct_exit_codes() {
    let p = directory();
    fs::write(p.join("contract.json"),r#"{"version":1,"dataset":"x","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"e","type":"string"}}}"#).unwrap();
    fs::write(
        p.join("rules.yml"),
        "title: x\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n",
    )
    .unwrap();
    for (schema, exit) in [(r#"{"e":"String"}"#, 0), (r#"{"e":"Int64"}"#, 2)] {
        fs::write(p.join("schema.json"), schema).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("qualify")
            .arg(p.join("contract.json"))
            .arg(p.join("rules.yml"))
            .arg(p.join("schema.json"))
            .output()
            .unwrap();
        assert_eq!(
            o.status.code(),
            Some(exit),
            "{}",
            String::from_utf8_lossy(&o.stderr)
        );
        let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
        assert_eq!(v["rules"][0]["compatible"], exit == 0);
    }
}
#[test]
fn projection_command_preserves_null_state_and_rejects_bad_input() {
    let p = directory();
    fs::write(p.join("contract.json"),r#"{"version":1,"dataset":"x","fields":{"E":{"path":["e"],"column":"e","type":"string","optional":true,"nullable":true}}}"#).unwrap();
    fs::write(p.join("events.jsonl"), "{}\n{\"e\":null}\n{\"e\":\"\"}\n").unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
        .arg("project")
        .arg(p.join("contract.json"))
        .arg(p.join("events.jsonl"))
        .output()
        .unwrap();
    assert!(o.status.success());
    let rows = String::from_utf8(o.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<serde_json::Value>(l).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(rows[0]["fields"]["E"]["state"], "missing");
    assert_eq!(rows[1]["fields"]["E"]["state"], "null");
    assert_eq!(rows[2]["fields"]["E"]["value"]["value"], "");
    fs::write(p.join("events.jsonl"), "{}\n{\"e\":42}\n").unwrap();
    let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
        .arg("project")
        .arg(p.join("contract.json"))
        .arg(p.join("events.jsonl"))
        .output()
        .unwrap();
    assert_eq!(o.status.code(), Some(1));
    assert!(o.stdout.is_empty());
}

#[test]
fn byte_input_rejects_oversized_integers_and_correctly_rounds_floats() {
    let p = directory();
    fs::write(p.join("contract.json"), r#"{"version":1,"dataset":"x","fields":{"F":{"path":["f"],"column":"f","type":"float64"}}}"#).unwrap();
    for (input, code) in [("18446744073709551617", 1), ("9.493827160493826e+140", 0)] {
        fs::write(p.join("events.jsonl"), format!("{{\"f\":{input}}}\n")).unwrap();
        let o = Command::new(env!("CARGO_BIN_EXE_rsigma-data"))
            .arg("project")
            .arg(p.join("contract.json"))
            .arg(p.join("events.jsonl"))
            .output()
            .unwrap();
        assert_eq!(o.status.code(), Some(code), "{input}");
        if code == 0 {
            let mut raw: Box<serde_json::value::RawValue> =
                serde_json::from_slice(&o.stdout).unwrap();
            for key in ["fields", "F", "value", "value"] {
                let mut map: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>> =
                    serde_json::from_str(raw.get()).unwrap();
                raw = map.remove(key).unwrap();
            }
            assert_eq!(
                raw.get().parse::<f64>().unwrap().to_bits(),
                input.parse::<f64>().unwrap().to_bits()
            );
        } else {
            assert!(o.stdout.is_empty());
        }
    }
}
