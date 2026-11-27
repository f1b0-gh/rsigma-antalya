use super::*;
use arrow_array::StringArray;
use rsigma_antalya_runner::{
    catalog::{CatalogTarget, Catalogs, read_pin::ReadPin},
    source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan},
};

#[tokio::test]
async fn pinned_sources_verify_fresh_catalogue_and_physical_binding_before_data() -> TestResult {
    let uuid = uuid::Uuid::from_u128(1);
    let body = format!(
        r#"{{"metadata-location":"s3://warehouse/table/metadata/v1.json","metadata":{{"format-version":2,"table-uuid":"{uuid}","location":"s3://warehouse/table","snapshots":[{{"snapshot-id":42}}]}}}}"#
    );
    for mode in [
        "ok",
        "uuid",
        "definition",
        "engine",
        "removed",
        "expired",
        "revoked",
    ] {
        let pin = ReadPin::from_observation(
            "reads",
            "run_1",
            "ice_credentials",
            body.as_bytes(),
            uuid,
            42,
        )?;
        let names = ["event_id", "ts", "tenant", "E"];
        let types = ["String", "DateTime64(6,'UTC')", "String", "String"];
        let strings = |values: Vec<String>| Arc::new(StringArray::from(values)) as ArrayRef;
        let physical_id = if mode == "uuid" {
            uuid
        } else {
            pin.table_uuid()
        }
        .to_string();
        let definition = if mode == "definition" {
            pin.engine_definition().replace("v1.json", "other.json")
        } else {
            pin.engine_definition()
        };
        let metadata = RecordBatch::try_from_iter(vec![
            (
                "column_name",
                strings(names.iter().map(|s| s.to_string()).collect()),
            ),
            (
                "column_type",
                strings(types.iter().map(|s| s.to_string()).collect()),
            ),
            ("source_uuid", strings(vec![physical_id; 4])),
            (
                "source_engine",
                strings(vec![
                    if mode == "engine" {
                        "MergeTree"
                    } else {
                        "IcebergS3"
                    }
                    .into();
                    4
                ]),
            ),
            ("engine_definition", strings(vec![definition; 4])),
            ("has_ttl", strings(vec!["0".into(); 4])),
        ])?;
        let data = RecordBatch::try_from_iter(vec![("event_id", strings(vec!["1".into()]))])?;
        let server = Server::with_batch(
            0,
            200,
            false,
            "fixture",
            Duration::ZERO,
            data,
            Some(metadata),
        )
        .await?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/v1/table", listener.local_addr()?);
        let reply = if mode == "expired" {
            body.replace("42", "43")
        } else {
            body.clone()
        };
        let catalog = tokio::spawn(async move {
            // Two consecutive attempts must observe independently. No auth cache.
            for attempt in 0..2 {
                let (mut socket, _) = listener.accept().await?;
                let mut request = Vec::new();
                let mut chunk = [0; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = socket.read(&mut chunk).await?;
                    if n == 0 || request.len() + n > 8192 {
                        return Err(TestError::Fixture);
                    }
                    request.extend_from_slice(&chunk[..n]);
                }
                if !String::from_utf8_lossy(&request)
                    .to_ascii_lowercase()
                    .contains("authorization: bearer catalogue-token")
                {
                    return Err(TestError::Fixture);
                }
                let status = if mode == "removed" {
                    "404 Not Found"
                } else if mode == "revoked" && attempt == 1 {
                    "403 Forbidden"
                } else {
                    "200 OK"
                };
                socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply}",reply.len()).as_bytes()).await?;
                socket.shutdown().await?;
            }
            Ok(())
        });
        let catalogs = Catalogs::new(vec![
            CatalogTarget::new("reads", "run_1", &url, "catalogue-token")?.with_read_pin(pin)?,
        ])?;
        let mut runner = Runner::with_catalogs(
            server.config()?.timeout(Duration::from_secs(3)),
            RunnerLimits::default(),
            catalogs,
        )?;
        let source = SourceManifest::new(
            "events".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "reads".into(),
                "run_1".into(),
                SourceVersion::Iceberg {
                    table_uuid: uuid,
                    snapshot_id: 42,
                },
                names
                    .iter()
                    .zip(types)
                    .map(|(n, t)| (n.to_string(), t.into()))
                    .collect(),
            )?],
        )?;
        let rules = rsigma_parser::parse_sigma_yaml(
            "title: pin\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}",
        )?;
        for attempt in 0..2 {
            let draft = prepare_scan(&rules, &source, ScanWindow::new(0, 100, 0)?)?
                .pop()
                .ok_or(TestError::Fixture)?;
            let id = runner.admit(draft.authorize(
                server.endpoint.clone(),
                AuthorizationContext {
                    receipt_id: "pin-test".into(),
                    expected_principal: "fixture".into(),
                },
            )?)?;
            let result = runner.prepare(id).await;
            if mode == "ok" || (mode == "revoked" && attempt == 0) {
                result?;
            } else {
                use rsigma_antalya_runner::{catalog::CatalogError, source::SourceError};
                match (mode, result) {
                    (
                        "uuid" | "definition" | "engine",
                        Err(RunError::Source(SourceError::Catalog(CatalogError::ReadPin))),
                    ) => {}
                    (
                        "expired",
                        Err(RunError::Source(SourceError::Catalog(
                            CatalogError::SnapshotUnavailable,
                        ))),
                    ) => {}
                    (
                        "removed",
                        Err(RunError::Source(SourceError::Catalog(CatalogError::Status(status)))),
                    ) if status.as_u16() == 404 => {}
                    (
                        "revoked",
                        Err(RunError::Source(SourceError::Catalog(CatalogError::Status(status)))),
                    ) if status.as_u16() == 403 => {}
                    _ => return Err(TestError::Fixture),
                }
            }
            assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
            // Drop prepared attempts before the next observation.
            runner.cancel(id).await?;
            runner.retire(id)?;
        }
        tokio::time::timeout(Duration::from_secs(5), catalog).await???;
        server.finish().await?;
    }
    Ok(())
}
