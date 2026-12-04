#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::catalog::{CatalogError, CatalogTarget, Catalogs, validate_snapshot};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error("invalid catalog fixture request")]
    Request,
}

#[test]
fn v3_requires_the_original_table_and_a_retained_snapshot() -> Result<(), CatalogError> {
    let table = uuid::Uuid::from_u128(42);
    let response = |version| {
        format!(
            r#"{{"metadata":{{"format-version":{version},"table-uuid":"{table}","snapshots":[{{"snapshot-id":123}}]}}}}"#
        )
    };
    let body = response(3);
    validate_snapshot(body.as_bytes(), table, 123)?;
    assert!(matches!(
        validate_snapshot(body.as_bytes(), table, 124),
        Err(CatalogError::SnapshotUnavailable)
    ));
    assert!(matches!(
        validate_snapshot(body.as_bytes(), uuid::Uuid::from_u128(43), 123),
        Err(CatalogError::TableChanged)
    ));
    for version in [1, 4] {
        assert!(validate_snapshot(response(version).as_bytes(), table, 123).is_err());
    }
    Ok(())
}

#[test]
fn catalog_identity_snapshot_availability_and_ambiguity_are_checked() -> Result<(), CatalogError> {
    let id = uuid::Uuid::from_u128(1);
    let body = format!(
        r#"{{"metadata":{{"format-version":2,"table-uuid":"{id}","snapshots":[{{"snapshot-id":42}}]}}}}"#
    );
    validate_snapshot(body.as_bytes(), id, 42)?;
    assert!(matches!(
        validate_snapshot(body.as_bytes(), uuid::Uuid::from_u128(2), 42),
        Err(CatalogError::TableChanged)
    ));
    assert!(matches!(
        validate_snapshot(body.as_bytes(), id, 43),
        Err(CatalogError::SnapshotUnavailable)
    ));
    let duplicate = body.replace(
        "[{\"snapshot-id\":42}]",
        "[{\"snapshot-id\":42},{\"snapshot-id\":42}]",
    );
    assert!(matches!(
        validate_snapshot(duplicate.as_bytes(), id, 42),
        Err(CatalogError::Metadata)
    ));
    let duplicate_field = body.replace(
        "\"snapshot-id\":42",
        "\"snapshot-id\":41,\"snapshot-id\":42",
    );
    assert!(matches!(
        validate_snapshot(duplicate_field.as_bytes(), id, 42),
        Err(CatalogError::Json(_))
    ));
    assert!(matches!(
        validate_snapshot(&vec![b' '; 262145], id, 42),
        Err(CatalogError::Limit)
    ));
    Ok(())
}

#[test]
fn catalog_routes_are_bounded_and_never_contain_url_credentials() -> Result<(), CatalogError> {
    assert!(matches!(
        CatalogTarget::new(
            "ice",
            "logs.cold",
            "https://user:secret@example.test/v1/table",
            "token"
        ),
        Err(CatalogError::Configuration)
    ));
    assert!(matches!(
        CatalogTarget::new(
            "ice",
            "logs.cold",
            "https://example.test/v1/table?token=secret",
            "token"
        ),
        Err(CatalogError::Configuration)
    ));
    assert!(matches!(
        CatalogTarget::new(
            "ice",
            "logs.cold",
            "https://example.test/v1/table",
            &"x".repeat(4097)
        ),
        Err(CatalogError::Limit)
    ));
    let a = CatalogTarget::new("ice", "logs.cold", "http://127.0.0.1/v1/table", "token")?;
    let b = CatalogTarget::new("ice", "logs.cold", "http://127.0.0.1/v1/other", "token")?;
    assert!(matches!(
        Catalogs::new(vec![a, b]),
        Err(CatalogError::Configuration)
    ));
    Ok(())
}

async fn serve(
    response: String,
) -> Result<(String, tokio::task::JoinHandle<Result<(), TestError>>), TestError> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/v1/table", listener.local_addr()?);
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        let mut buffer = [0; 1024];
        loop {
            let n = socket.read(&mut buffer).await?;
            if n == 0 || request.len().saturating_add(n) > 8192 {
                return Err(TestError::Request);
            }
            request.extend_from_slice(buffer.get(..n).ok_or(TestError::Request)?);
            if request.windows(4).any(|v| v == b"\r\n\r\n") {
                break;
            }
        }
        let request = String::from_utf8_lossy(&request).to_ascii_lowercase();
        if !request.starts_with("get /v1/table ")
            || !request.contains("authorization: bearer fixture-token\r\n")
        {
            return Err(TestError::Request);
        }
        socket.write_all(response.as_bytes()).await?;
        socket.shutdown().await?;
        Ok(())
    });
    Ok((url, task))
}

#[tokio::test]
async fn catalog_http_bounds_and_redirects_fail_before_any_native_query() -> Result<(), TestError> {
    for (response, case) in [
        (
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:1/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "redirect",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 262145\r\nConnection: close\r\n\r\n",
            "length",
        ),
        (
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            "denied",
        ),
        (
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n{",
            "json",
        ),
    ] {
        let (url, task) = serve(response.into()).await?;
        let catalogs = Catalogs::new(vec![CatalogTarget::new(
            "ice",
            "logs.cold",
            &url,
            "fixture-token",
        )?])?;
        let result = catalogs
            .verify_source("ice", "logs.cold", uuid::Uuid::from_u128(1), 42)
            .await;
        match case {
            "redirect" => {
                assert!(matches!(result, Err(CatalogError::Status(s)) if s.as_u16() == 307))
            }
            "length" => assert!(matches!(result, Err(CatalogError::Limit))),
            "denied" => {
                assert!(matches!(result, Err(CatalogError::Status(s)) if s.as_u16() == 403))
            }
            _ => assert!(matches!(result, Err(CatalogError::Json(_)))),
        }
        task.await??;
    }
    let catalogs = Catalogs::new(vec![CatalogTarget::new(
        "ice",
        "logs.cold",
        "http://127.0.0.1:1/v1/table",
        "fixture-token",
    )?])?;
    assert!(matches!(
        catalogs
            .verify_source("other", "logs.cold", uuid::Uuid::from_u128(1), 42)
            .await,
        Err(CatalogError::MissingBinding)
    ));
    Ok(())
}
