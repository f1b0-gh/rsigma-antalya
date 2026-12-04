use super::*;
use crate::catalog::CatalogTarget;
use crate::source::planning_tests::{PlanningTestError, check_proof_replay};

struct FixtureFence(ReadPin);

impl ProtectedSnapshot for FixtureFence {
    fn read_pin(&self) -> &ReadPin {
        &self.0
    }
    fn live_data_rows(&self) -> u64 {
        3
    }
}

#[test]
fn binds_the_reader_schema_tenant_and_complete_pin() -> Result<(), PlanningTestError> {
    let uuid = Uuid::from_u128(1);
    let observation = br#"{"metadata-location":"s3://events/data/metadata/1.json","metadata":{"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000001","location":"s3://events/data","snapshots":[{"snapshot-id":17}]}}"#;
    let pin = || ReadPin::from_observation("default", "events", "retained", observation, uuid, 17);
    let url = "http://catalog/table";
    let make_catalog = |pin, url, token| {
        Catalogs::new(vec![
            CatalogTarget::new("default", "events", url, token)?.with_read_pin(pin)?,
        ])
    };
    let endpoint = Endpoint::parse("http://test.example:8123/proxy/")?;
    let source = |tenant: &str, extra_type: &str, timestamp: &str| {
        SourceManifest::new(
            "events".into(),
            tenant.into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "default".into(),
                "events".into(),
                SourceVersion::Iceberg {
                    table_uuid: uuid,
                    snapshot_id: 17,
                },
                [
                    ("tenant", "String"),
                    ("event_id", "String"),
                    ("ts", timestamp),
                    ("E", "String"),
                    ("User", "String"),
                    ("Value", extra_type),
                ]
                .into_iter()
                .map(|(n, t)| (n.to_owned(), t.to_owned()))
                .collect(),
            )?],
        )
    };
    let micros = |tenant: &str, extra_type: &str| source(tenant, extra_type, "DateTime64(6,'UTC')");
    let eligible = micros("a", "Int64")?;
    let nanosecond = source("a", "Int64", "DateTime64(9,'UTC')")?;
    assert!(candidate(&nanosecond).is_some());
    assert_ne!(source_digest(&eligible)?, source_digest(&nanosecond)?);
    let original = pin()?;
    let catalog = make_catalog(original.clone(), url, "original")?;
    let proof = SnapshotIdentityProof {
        source_digest: source_digest(&eligible)?,
        metadata_digest: [0; 32],
        database: "default".into(),
        table: "events".into(),
        catalog_url: url.into(),
        source_uuid: uuid,
        event_id: "event_id".into(),
        pin: original.clone(),
        reader: "reader".into(),
        issuance: RecoveryReceipt::restore(
            endpoint.clone(),
            "proof-query".into(),
            uuid.to_string(),
            "issuer".into(),
        )?,
        protection: Arc::new(FixtureFence(original.clone())),
    };
    assert!(proof.matches_source(&eligible, &endpoint, "reader", &catalog));
    assert!(!proof.matches_manifest(&micros("other", "Int64")?));
    assert!(!proof.matches_manifest(&micros("a", "Nullable(Int64)")?));
    assert!(!proof.matches_authority(&endpoint, "issuer"));
    assert!(!proof.matches_authority(
        &Endpoint::parse("http://test.example:8123/other/")?,
        "reader"
    ));
    assert!(!proof.matches_catalogs(&make_catalog(pin()?, url, "original")?));
    assert!(proof.matches_catalogs(&make_catalog(original.clone(), url, "renewed")?));
    assert!(!proof.matches_catalogs(&make_catalog(
        original,
        "http://different/table",
        "original"
    )?));
    assert!(candidate(&micros("a", "Array(String)")?).is_none());
    check_proof_replay(eligible, Arc::new(proof))?;
    Ok(())
}

#[test]
fn metadata_digest_tracks_content_and_requires_a_consistent_main_branch() -> Result<(), SourceError>
{
    use serde_json::json;
    let uuid = Uuid::from_u128(1);
    let mut observation = json!({
        "metadata-location": "s3://events/data/metadata/1.json",
        "metadata": {
            "format-version": 2, "table-uuid": uuid, "location": "s3://events/data",
            "current-snapshot-id": 17, "current-schema-id": 3,
            "refs": {"main": {"type":"branch", "snapshot-id":17}},
            "properties": {"a":1, "z":2},
            "schemas": [{"schema-id":3, "fields":[{"id":1, "name":"event_id", "type":"string", "required":true}]}],
            "snapshots": [{"snapshot-id":17, "schema-id":3, "summary":{
                "total-records":"3","total-delete-files":"0","total-position-deletes":"0","total-equality-deletes":"0"
            }}]
        }
    });
    let bytes = serde_json::to_vec(&observation)?;
    let pin = ReadPin::from_observation("default", "events", "retained", &bytes, uuid, 17)?;
    let digest = |observation: &[u8]| metadata_digest(observation, &pin, uuid, "event_id", 3);
    let original = digest(&bytes)?;
    assert!(original.is_some());
    assert_eq!(original, digest(&serde_json::to_vec_pretty(&observation)?)?);
    let reordered =
        serde_json::to_string(&observation)?.replace(r#""a":1,"z":2"#, r#""z":2,"a":1"#);
    assert_ne!(reordered.as_bytes(), bytes);
    assert_eq!(original, digest(reordered.as_bytes())?);
    observation["metadata"]["properties"]["z"] = json!(3);
    assert_ne!(original, digest(&serde_json::to_vec(&observation)?)?);
    for reference in [
        json!({"type":"tag","snapshot-id":17}),
        json!({"type":"branch","snapshot-id":18}),
    ] {
        observation["metadata"]["refs"]["main"] = reference;
        assert!(matches!(
            digest(&serde_json::to_vec(&observation)?),
            Err(SourceError::Catalog(CatalogError::ReferenceChanged))
        ));
    }
    Ok(())
}
