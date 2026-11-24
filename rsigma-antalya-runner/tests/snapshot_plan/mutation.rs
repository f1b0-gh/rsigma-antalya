use super::*;
use rsigma_antalya_runner::catalog::CatalogError;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn read_post(socket: &mut tokio::net::TcpStream) -> Result<(), Error> {
    let mut bytes = Vec::new();
    let mut buffer = [0_u8; 1024];
    loop {
        let n = socket.read(&mut buffer).await?;
        if n == 0 || bytes.len() + n > 16384 {
            return Err(Error::Fixture);
        }
        bytes.extend_from_slice(buffer.get(..n).ok_or(Error::Fixture)?);
        if let Some(end) = bytes.windows(4).position(|b| b == b"\r\n\r\n") {
            let headers = std::str::from_utf8(bytes.get(..end).ok_or(Error::Fixture)?)
                .map_err(|_| Error::Fixture)?;
            if !headers.starts_with("POST /v1/tables/events ") {
                return Err(Error::Fixture);
            }
            let length = headers
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
                .ok_or(Error::Fixture)?
                .1
                .trim()
                .parse::<usize>()
                .map_err(|_| Error::Fixture)?;
            if length > 8192 {
                return Err(Error::Fixture);
            }
            if bytes.len() >= end + 4 + length {
                return Ok(());
            }
        }
    }
}

#[tokio::test]
async fn lost_malformed_and_refused_replies_preserve_uncertainty() -> Result<(), Error> {
    for case in 0..6 {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let catalogs = catalogs(
            &format!("http://{}/v1/tables/events", listener.local_addr()?),
            "fixture",
        )?;
        let plan = plan(&deployment("tenant-a")?, &catalogs)?;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            read_post(&mut socket).await?;
            let response = match case {
                0 => None,
                1 => Some("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}"),
                2 => {
                    Some("HTTP/1.1 409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                }
                3 => Some("HTTP/1.1 200 OK\r\nContent-Length: 262145\r\nConnection: close\r\n\r\n"),
                _ => Some(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:1/wrong\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                ),
            };
            let response = if case == 5 {
                let body = r#"{"metadata":{"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000001","snapshots":[{"snapshot-id":42}],"refs":{}}}"#;
                Some(format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                ))
            } else {
                response.map(str::to_owned)
            };
            if let Some(response) = response {
                socket.write_all(response.as_bytes()).await?;
            }
            socket.shutdown().await?;
            // Any hidden retry would violate the one-POST boundary.
            if tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
                .await
                .is_ok()
            {
                return Err(Error::Fixture);
            }
            Ok::<(), Error>(())
        });
        let error = plan
            .prepare_change(&catalogs, Change::Acquire)?
            .send_once()
            .await
            .err()
            .ok_or(Error::Fixture)?;
        match case {
            0 => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Transport(_))
            )),
            1 => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Json(_))
            )),
            2 => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Status(reqwest::StatusCode::CONFLICT))
            )),
            3 => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Limit)
            )),
            4 => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Status(reqwest::StatusCode::FOUND))
            )),
            _ => assert!(matches!(
                error,
                RetentionError::Uncertain(CatalogError::Metadata)
            )),
        }
        server.await??;
    }
    Ok(())
}

#[tokio::test]
async fn dropping_polled_mutation_never_sends_retry_or_implicit_observation() -> Result<(), Error> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let catalogs = catalogs(
        &format!("http://{}/v1/tables/events", listener.local_addr()?),
        "fixture",
    )?;
    let plan = plan(&deployment("tenant-a")?, &catalogs)?;
    let (arrived, received) = tokio::sync::oneshot::channel();
    let (release, closed) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        read_post(&mut socket).await?;
        arrived.send(()).map_err(|_| Error::Fixture)?;
        closed.await.map_err(|_| Error::Fixture)?;
        socket.shutdown().await?;
        if tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
            .await
            .is_ok()
        {
            return Err(Error::Fixture);
        }
        Ok::<(), Error>(())
    });
    let prepared = plan.prepare_change(&catalogs, Change::Acquire)?;
    let mut pending = Box::pin(prepared.send_once());
    tokio::select! {
        _ = &mut pending => return Err(Error::Fixture),
        result = received => result.map_err(|_|Error::Fixture)?,
    }
    drop(pending);
    release.send(()).map_err(|_| Error::Fixture)?;
    server.await??;
    Ok(())
}

#[tokio::test]
async fn matching_success_reply_returns_bound_receipt_without_control_requests() -> Result<(), Error>
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let catalogs = catalogs(
        &format!("http://{}/v1/tables/events", listener.local_addr()?),
        "fixture",
    )?;
    let plan = plan(&deployment("tenant-a")?, &catalogs)?;
    let bytes = serde_json::to_vec(&serde_json::json!({"metadata":{
        "format-version":2,"table-uuid":plan.table_uuid(),"snapshots":[{"snapshot-id":42}],
        "refs":{plan.tag():{"snapshot-id":42,"type":"tag","max-ref-age-ms":i64::MAX}}
    }}))?;
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        read_post(&mut socket).await?;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                )
                .as_bytes(),
            )
            .await?;
        socket.write_all(&bytes).await?;
        socket.shutdown().await?;
        if tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept())
            .await
            .is_ok()
        {
            return Err(Error::Fixture);
        }
        Ok::<(), Error>(())
    });
    let prepared = plan.prepare_change(&catalogs, Change::Acquire)?;
    let reply = prepared.send_once().await?;
    assert_eq!(
        reply.plan_digest(),
        <[u8; 32]>::from(Sha256::digest(plan.encode()?))
    );
    assert_eq!(reply.response_digest(), digest);
    assert_eq!(reply.change(), Change::Acquire);
    server.await??;
    Ok(())
}
