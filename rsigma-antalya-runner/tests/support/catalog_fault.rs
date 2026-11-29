//! Finite, bounded forwarding fixture: optionally lose an actual commit reply.
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[derive(Debug, thiserror::Error)]
pub enum FaultError {
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Http(#[from] reqwest::Error),
    #[error("unexpected catalog request or response")]
    Fixture,
}
type FaultResult<T = ()> = Result<T, FaultError>;
pub async fn catalog_reply_fault(
    upstream: String,
    token: String,
    sequence: &'static [(&'static str, bool)],
) -> FaultResult<(String, tokio::task::JoinHandle<FaultResult>)> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}/table", listener.local_addr()?);
    let task = tokio::spawn(async move {
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(std::time::Duration::from_secs(3))
            .build()?;
        for &(expected, drop_reply) in sequence {
            let (mut socket, _) = listener.accept().await?;
            let mut bytes = Vec::new();
            let mut chunk = [0; 1024];
            let (start, length) = loop {
                let read = socket.read(&mut chunk).await?;
                if read == 0 || bytes.len().saturating_add(read) > 16384 {
                    return Err(FaultError::Fixture);
                }
                bytes.extend_from_slice(chunk.get(..read).ok_or(FaultError::Fixture)?);
                if let Some(end) = bytes.windows(4).position(|v| v == b"\r\n\r\n") {
                    let start = end + 4;
                    let headers =
                        std::str::from_utf8(bytes.get(..start).ok_or(FaultError::Fixture)?)
                            .map_err(|_| FaultError::Fixture)?;
                    if headers.split_ascii_whitespace().next() != Some(expected) {
                        return Err(FaultError::Fixture);
                    }
                    let mut length = 0;
                    for line in headers.lines() {
                        if let Some((key, value)) = line.split_once(':')
                            && key.eq_ignore_ascii_case("content-length")
                        {
                            length = value
                                .trim()
                                .parse::<usize>()
                                .map_err(|_| FaultError::Fixture)?;
                        }
                    }
                    if length > 8192 {
                        return Err(FaultError::Fixture);
                    }
                    break (start, length);
                }
            };
            while bytes.len() < start + length {
                let read = socket.read(&mut chunk).await?;
                if read == 0 || bytes.len().saturating_add(read) > 16384 {
                    return Err(FaultError::Fixture);
                }
                bytes.extend_from_slice(chunk.get(..read).ok_or(FaultError::Fixture)?);
            }
            let mut request = if expected == "POST" {
                http.post(&upstream)
                    .body(
                        bytes
                            .get(start..start + length)
                            .ok_or(FaultError::Fixture)?
                            .to_vec(),
                    )
                    .header("content-type", "application/json")
            } else {
                http.get(&upstream)
            };
            request = request.bearer_auth(&token);
            let mut response = request.send().await?;
            if response.status() != reqwest::StatusCode::OK {
                return Err(FaultError::Fixture);
            }
            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if body.len().saturating_add(chunk.len()) > 262144 {
                    return Err(FaultError::Fixture);
                }
                body.extend_from_slice(&chunk);
            }
            if !drop_reply {
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()).as_bytes()).await?;
                socket.write_all(&body).await?;
            }
            socket.shutdown().await?;
        }
        Ok(())
    });
    Ok((url, task))
}
