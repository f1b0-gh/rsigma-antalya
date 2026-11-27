#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::catalog::{CatalogError, read_pin::ReadPin};
use uuid::Uuid;

fn document(metadata: &str, log: &str) -> Vec<u8> {
    format!(r#"{{"metadata-location":"s3://warehouse/table/metadata/{metadata}","metadata":{{"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000001","location":"s3://warehouse/table","current-snapshot-id":42,"snapshots":[{{"snapshot-id":42}}],"metadata-log":{log}}}}}"#).into_bytes()
}
fn pin() -> Result<ReadPin, CatalogError> {
    ReadPin::from_observation(
        "reads",
        "run_1",
        "ice_credentials",
        &document("v1.json", "[]"),
        Uuid::from_u128(1),
        42,
    )
}
#[test]
fn pin_uses_explicit_metadata_without_credentials_and_roundtrips() -> Result<(), CatalogError> {
    let pin = pin()?;
    let sql = pin.create_table_sql();
    assert!(sql.contains("ENGINE = IcebergS3(ice_credentials, format = 'Parquet')"));
    assert!(sql.contains("iceberg_metadata_file_path = 'metadata/v1.json'"));
    assert!(!sql.contains("s3://"));
    assert!(!pin.table_uuid().is_nil());
    let restored = ReadPin::restore(&pin.to_json()?)?;
    assert_eq!(restored.create_table_sql(), sql);
    pin.verify_observation(&document("v1.json", "[]"), Uuid::from_u128(1), 42)?;
    pin.verify_observation(
        &document(
            "v2.json",
            r#"[{"metadata-file":"s3://warehouse/table/metadata/v1.json","timestamp-ms":1}]"#,
        ),
        Uuid::from_u128(1),
        42,
    )?;
    Ok(())
}
#[test]
fn pin_refuses_source_snapshot_location_and_metadata_drift() -> Result<(), CatalogError> {
    let pin = pin()?;
    for (bytes, id, snapshot) in [
        (document("v1.json", "[]"), Uuid::from_u128(2), 42),
        (document("v1.json", "[]"), Uuid::from_u128(1), 43),
        (document("v2.json", "[]"), Uuid::from_u128(1), 42),
        (
            String::from_utf8_lossy(&document("v1.json", "[]"))
                .replace("s3://warehouse/table", "s3://warehouse/other")
                .into_bytes(),
            Uuid::from_u128(1),
            42,
        ),
    ] {
        assert!(pin.verify_observation(&bytes, id, snapshot).is_err());
    }
    Ok(())
}
#[test]
fn unsafe_paths_unknown_fields_and_resource_limits_are_refused() -> Result<(), CatalogError> {
    for metadata in [
        "../v1.json",
        "a/../v1.json",
        "v1.json?token=x",
        "v1'json",
        "%2e%2e/v1.json",
    ] {
        assert!(
            ReadPin::from_observation(
                "reads",
                "run_1",
                "ice_credentials",
                &document(metadata, "[]"),
                Uuid::from_u128(1),
                42
            )
            .is_err()
        );
    }
    assert!(
        ReadPin::from_observation(
            "reads",
            "run_1",
            "ice);DROP",
            &document("v1.json", "[]"),
            Uuid::from_u128(1),
            42
        )
        .is_err()
    );
    assert!(ReadPin::restore(&vec![b' '; 8193]).is_err());
    let mut json = serde_json::from_slice::<serde_json::Value>(&pin()?.to_json()?)?;
    json["extra"] = true.into();
    assert!(ReadPin::restore(&serde_json::to_vec(&json)?).is_err());
    Ok(())
}

#[test]
fn physical_replacement_or_definition_drift_is_refused() -> Result<(), CatalogError> {
    let pin = pin()?;
    let id = pin.table_uuid().to_string();
    pin.verify_physical(&id, "IcebergS3", &pin.engine_definition())?;
    for (uuid, engine, definition) in [
        (
            Uuid::from_u128(2).to_string(),
            "IcebergS3",
            pin.engine_definition(),
        ),
        (id.clone(), "MergeTree", pin.engine_definition()),
        (
            id,
            "IcebergS3",
            pin.engine_definition().replace("v1.json", "v2.json"),
        ),
    ] {
        assert!(pin.verify_physical(&uuid, engine, &definition).is_err());
    }
    assert!(
        rsigma_antalya_runner::catalog::CatalogTarget::new(
            "reads",
            "wrong",
            "https://example.test/table",
            "token"
        )?
        .with_read_pin(pin)
        .is_err()
    );
    Ok(())
}

#[derive(Debug, thiserror::Error)]
enum FixtureError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error("invalid pin fixture metadata")]
    Metadata,
}
#[test]
#[ignore = "exports a host read-pin fixture; requires RSIGMA_PIN_INPUT and RSIGMA_PIN_OUTPUT"]
fn export_read_pin_fixture() -> Result<(), FixtureError> {
    export_pin("pinned")
}
#[test]
#[ignore = "exports a peer read pin; requires RSIGMA_PIN_INPUT and RSIGMA_PIN_OUTPUT"]
fn export_peer_read_pin_fixture() -> Result<(), FixtureError> {
    export_pin("peer_pin")
}
fn export_pin(table: &str) -> Result<(), FixtureError> {
    use std::io::{Read, Write};
    let mut bytes = Vec::new();
    std::fs::File::open(std::env::var("RSIGMA_PIN_INPUT")?)?
        .take(262145)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 262144 {
        return Err(FixtureError::Metadata);
    }
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    let uuid = Uuid::parse_str(
        value
            .pointer("/metadata/table-uuid")
            .and_then(serde_json::Value::as_str)
            .ok_or(FixtureError::Metadata)?,
    )?;
    let snapshot = value
        .pointer("/metadata/current-snapshot-id")
        .and_then(serde_json::Value::as_i64)
        .ok_or(FixtureError::Metadata)?;
    let pin = ReadPin::from_observation("default", table, "fixture_ice", &bytes, uuid, snapshot)?;
    let restored = ReadPin::restore(&pin.to_json()?)?;
    restored.verify_observation(&bytes, uuid, snapshot)?;
    let output = serde_json::json!({"pin":serde_json::from_slice::<serde_json::Value>(&pin.to_json()?)?,"ddl":pin.create_table_sql(),"engine_definition":pin.engine_definition(),"physical_uuid":pin.table_uuid()});
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(std::env::var("RSIGMA_PIN_OUTPUT")?)?;
    file.write_all(&serde_json::to_vec_pretty(&output)?)?;
    Ok(())
}
