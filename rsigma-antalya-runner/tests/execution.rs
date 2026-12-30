#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Config, Credentials, Endpoint};
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use rsigma_antalya_runner::{
    ApprovedSelect,
    execution::{RunError, RunState, Runner, RunnerLimits},
    prepare,
};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Catalog(#[from] rsigma_antalya_runner::catalog::CatalogError),
    #[cfg(feature = "lo-test")]
    #[error(transparent)]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[cfg(feature = "lo-test")]
    #[error(transparent)]
    Lo(#[from] rsigma_antalya_lo::Error),
    #[error(transparent)]
    DetectionBatch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Receiver(#[from] antalya_rs::ReceiverError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Run(#[from] RunError),
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Length(#[from] std::num::ParseIntError),
    #[error(transparent)]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error("invalid test request or fixture state")]
    Fixture,
}
type TestResult<T = ()> = Result<T, TestError>;
const RECEIVER_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJpc3N1ZXIiLCJhdWQiOiJhdWRpZW5jZSIsInN1YiI6ImZpeHR1cmUiLCJleHAiOjQxMDI0NDQ4MDB9.c2ln";

#[tokio::test]
async fn guarded_start_consumes_refused_preparation_without_dispatch() -> TestResult {
    for detached in [false, true] {
        let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let id = runner.admit(approved(&server.endpoint)?)?;
        let receipt = runner.prepare(id).await?;
        runner.ready_transport(id).await?;
        if detached {
            let mut owner = runner.detach_ready(id)?;
            assert!(owner.start_before(4_102_444_801).is_err());
            assert_eq!(owner.state()?, RunState::Rejected);
            assert_eq!(owner.recovery_receipt()?.marker(), receipt.marker());
            assert!(matches!(owner.start(), Err(RunError::NotPrepared)));
            drop(owner);
        } else {
            assert!(runner.start_before(id, 4_102_444_801).is_err());
            assert_eq!(runner.state(id)?, RunState::Rejected);
            assert!(matches!(runner.start(id), Err(RunError::NotPrepared)));
            runner.retire(id)?;
        }
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
        assert_eq!(runner.occupied_slots(), 0);
        assert_eq!(runner.quarantined_slots(), 0);
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn guarded_owned_start_preserves_receipt_and_result_budget() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let profile = antalya_rs::JwtReceiverProfile::new(
        server.endpoint.clone(),
        "issuer",
        "audience",
        "fixture",
        0,
    )?;
    // Synthetic metadata only; SDK live tests qualify receiver authentication.
    let config = Config::jwt_receiver(profile, RECEIVER_TOKEN)?;
    let mut runner = Runner::new(config, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    let mut owner = runner.detach_ready(id)?;
    owner.start_before(4_102_444_801)?;
    while owner.poll_response().await? == RunState::Running {}
    let control = antalya_rs::AntalyaClient::new(server.config()?)?;
    owner.accept_completion(&control.observe_terminal(&receipt).await?)?;
    let result = owner.take_verified()?;
    assert_eq!(result.recovery_receipt().marker(), receipt.marker());
    assert_eq!(result.rows(), 2);
    assert!(runner.buffered_bytes() > 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    assert_eq!(runner.occupied_slots(), 0);
    server.finish().await
}

#[tokio::test]
async fn per_attempt_credentials_freeze_once_and_preserve_detached_capacity() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let profile = || {
        antalya_rs::JwtReceiverProfile::new(
            server.endpoint.clone(),
            "issuer",
            "audience",
            "fixture",
            0,
        )
    };
    // Credential ownership test: allow separately authorized control reads to
    // complete under a loaded parallel harness; deadline refusal has its own tests.
    let mut runner = Runner::new(
        server.config()?.timeout(Duration::from_secs(3)),
        RunnerLimits {
            max_attempts: 1,
            ..RunnerLimits::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(matches!(
        runner
            .prepare_with_receiver(id, profile()?, "invalid")
            .await,
        Err(RunError::Receiver(_))
    ));
    assert_eq!(runner.state(id)?, RunState::Ready);
    let receipt = runner
        .prepare_with_receiver(id, profile()?, RECEIVER_TOKEN)
        .await?;
    // An already selected attempt cannot silently adopt another grant.
    assert!(matches!(
        runner
            .prepare_with_receiver(id, profile()?, RECEIVER_TOKEN)
            .await,
        Err(RunError::NotPrepared)
    ));
    assert_eq!(runner.prepare(id).await?.marker(), receipt.marker());
    runner.ready_transport(id).await?;
    let mut owner = runner.detach_ready(id)?;
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    owner.start_before(4_102_444_801)?;
    while owner.poll_response().await? == RunState::Running {}
    let control = antalya_rs::AntalyaClient::new(server.config()?.timeout(Duration::from_secs(3)))?;
    owner.accept_completion(&control.observe_terminal(&receipt).await?)?;
    let result = owner.take_verified()?;
    assert_eq!(result.recovery_receipt().marker(), receipt.marker());
    assert_eq!(result.rows(), 2);
    assert!(runner.buffered_bytes() > 0);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    assert_eq!(runner.occupied_slots(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

struct Responses {
    receiver_token: Mutex<Option<String>>,
    body: Vec<u8>,
    metadata: Option<Vec<u8>>,
    metadata_rows: u64,
    metadata_identity: Mutex<Option<(String, String)>>,
    rows: u64,
    terminal: AtomicU8, // 0 success, 1 unknown, 2 failed, 3 cancelled
    data_calls: AtomicUsize,
    control_calls: AtomicUsize,
    identity_delay_ms: AtomicUsize,
    execution_identity: Mutex<Option<(String, String)>>,
    principal: &'static str,
    status: u16,
    truncate: bool,
    delay: Duration,
}

struct Server {
    endpoint: Endpoint,
    responses: Arc<Responses>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<TestResult>>,
}

impl Server {
    async fn new(
        terminal: u8,
        status: u16,
        truncate: bool,
        principal: &'static str,
        delay: Duration,
    ) -> TestResult<Self> {
        Self::with_rows(terminal, status, truncate, principal, delay, 2).await
    }

    async fn with_rows(
        terminal: u8,
        status: u16,
        truncate: bool,
        principal: &'static str,
        delay: Duration,
        rows: usize,
    ) -> TestResult<Self> {
        let batch = RecordBatch::try_from_iter(vec![(
            "value",
            Arc::new(Int32Array::from(
                [7, 8].get(..rows).ok_or(TestError::Fixture)?.to_vec(),
            )) as ArrayRef,
        )])?;
        Self::with_batch(terminal, status, truncate, principal, delay, batch, None).await
    }

    async fn with_batch(
        terminal: u8,
        status: u16,
        truncate: bool,
        principal: &'static str,
        delay: Duration,
        batch: RecordBatch,
        metadata: Option<RecordBatch>,
    ) -> TestResult<Self> {
        let rows = batch.num_rows();
        let metadata_rows = metadata.as_ref().map_or(0, |batch| batch.num_rows() as u64);
        let metadata = metadata
            .map(|batch| -> TestResult<Vec<u8>> {
                let mut bytes = Vec::new();
                let mut writer =
                    arrow_ipc::writer::StreamWriter::try_new(&mut bytes, &batch.schema())?;
                writer.write(&batch)?;
                writer.finish()?;
                drop(writer);
                Ok(bytes)
            })
            .transpose()?;
        let mut body = Vec::new();
        let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut body, &batch.schema())?;
        if rows != 0 {
            writer.write(&batch)?;
        }
        writer.finish()?;
        drop(writer);
        let responses = Arc::new(Responses {
            receiver_token: Mutex::new(None),
            body,
            metadata,
            metadata_rows,
            metadata_identity: Mutex::new(None),
            rows: rows as u64,
            terminal: AtomicU8::new(terminal),
            data_calls: AtomicUsize::new(0),
            control_calls: AtomicUsize::new(0),
            identity_delay_ms: AtomicUsize::new(0),
            execution_identity: Mutex::new(None),
            principal,
            status,
            truncate,
            delay,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = Endpoint::parse(&format!("http://{}", listener.local_addr()?))?;
        let (stop, mut stopping) = oneshot::channel();
        let state = Arc::clone(&responses);
        let task = tokio::spawn(async move {
            let mut workers = JoinSet::new();
            loop {
                tokio::select! {
                    _ = &mut stopping => { workers.abort_all(); return Ok(()); }
                    completed = workers.join_next(), if !workers.is_empty() => {
                        if let Some(result) = completed { result??; }
                    }
                    accepted = listener.accept(), if workers.len() < 8 => {
                        let (socket, _) = accepted?;
                        let state = Arc::clone(&state);
                        workers.spawn(async move { serve(socket, &state).await });
                    }
                }
            }
        });
        Ok(Self {
            endpoint,
            responses,
            stop: Some(stop),
            task: Some(task),
        })
    }

    fn config(&self) -> TestResult<Config> {
        Ok(Config::new(
            self.endpoint.clone(),
            Credentials::bearer("fixture-secret")?,
        )
        .timeout(Duration::from_millis(300)))
    }

    async fn finish(mut self) -> TestResult {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.task.take().ok_or(TestError::Fixture)?.await??;
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

async fn serve(mut socket: TcpStream, state: &Responses) -> TestResult {
    let mut request = Vec::new();
    let mut chunk = [0; 4096];
    loop {
        let n = match socket.read(&mut chunk).await {
            Ok(n) => n,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::ConnectionReset
                        | std::io::ErrorKind::BrokenPipe
                        | std::io::ErrorKind::UnexpectedEof
                ) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        if n == 0 {
            // Dropped HTTP futures may close before a complete request arrives.
            return Ok(());
        }
        request.extend_from_slice(chunk.get(..n).ok_or(TestError::Fixture)?);
        // Accept the runner's bounded 1 MiB SQL plus headers/typed parameters.
        // A 64-rule batch can exceed the former 128 KiB fixture-only ceiling.
        if request.len() > 2 * 1024 * 1024 {
            return Err(TestError::Fixture);
        }
        if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            let headers = String::from_utf8_lossy(request.get(..end).ok_or(TestError::Fixture)?);
            let mut size = 0;
            for line in headers.lines() {
                if let Some((key, value)) = line.split_once(':')
                    && key.eq_ignore_ascii_case("content-length")
                {
                    size = value.trim().parse::<usize>()?;
                }
            }
            if request.len()
                >= end
                    .checked_add(4)
                    .and_then(|n| n.checked_add(size))
                    .ok_or(TestError::Fixture)?
            {
                break;
            }
        }
    }
    let request = String::from_utf8_lossy(&request);
    let receiver_token = state
        .receiver_token
        .lock()
        .map_err(|_| TestError::Fixture)?
        .clone();
    if !request.lines().any(|line| {
        line.split_once(':').is_some_and(|(key, value)| {
            key.eq_ignore_ascii_case("authorization")
                && value.trim().strip_prefix("Bearer ").is_some_and(|token| {
                    token == "fixture-secret"
                        || token == RECEIVER_TOKEN
                        || Some(token) == receiver_token.as_deref()
                })
        })
    }) {
        return Err(TestError::Fixture);
    }
    let metadata_control =
        parameter(&request, "param_id").is_some_and(|id| id.starts_with("rsigma-source-check-"));
    let response;
    if request.contains("system.query_log") || request.contains("KILL QUERY") {
        if !metadata_control {
            state.control_calls.fetch_add(1, Ordering::AcqRel);
        }
        let identity = if metadata_control {
            &state.metadata_identity
        } else {
            &state.execution_identity
        };
        let identity = identity.lock().map_err(|_| TestError::Fixture)?;
        let (id, marker) = identity.as_ref().ok_or(TestError::Fixture)?;
        if parameter(&request, "param_id") != Some(id.as_str())
            || parameter(&request, "param_nonce") != Some(marker.as_str())
        {
            return Err(TestError::Fixture);
        }
    }
    let (status, body, truncate) = if request.contains("system.query_log") {
        let scope_mismatch = parameter(&request, "param_principal")
            .is_some_and(|principal| principal != state.principal);
        let terminal = if scope_mismatch {
            1
        } else if metadata_control {
            0
        } else {
            state.terminal.load(Ordering::Acquire)
        };
        let (starts, finishes, errors, cancelled) = match terminal {
            0 => (1, 1, 0, 0),
            1 => (0, 0, 0, 0),
            2 => (1, 0, 1, 0),
            _ => (1, 0, 1, 1),
        };
        let rows = if metadata_control {
            state.metadata_rows
        } else {
            state.rows
        };
        response = format!(r#"{{"data":[{{"starts":{starts},"finishes":{finishes},"errors":{errors},"cancelled":{cancelled},"result_rows":{rows},"read_rows":{rows},"read_bytes":8}}]}}"#).into_bytes();
        (200, response.as_slice(), false)
    } else if request.contains("SYSTEM FLUSH LOGS") {
        (200, b"".as_slice(), false)
    } else if request.contains("KILL QUERY") {
        (200, b"{}".as_slice(), false)
    } else if request.contains("rsigma-source-check-") {
        let id = parameter(&request, "query_id").ok_or(TestError::Fixture)?;
        let marker = parameter(&request, "log_comment").ok_or(TestError::Fixture)?;
        *state
            .metadata_identity
            .lock()
            .map_err(|_| TestError::Fixture)? = Some((id.into(), marker.into()));
        (
            200,
            state.metadata.as_deref().ok_or(TestError::Fixture)?,
            false,
        )
    } else if request.contains("currentUser() AS principal") {
        let delay = u64::try_from(state.identity_delay_ms.load(Ordering::Acquire))
            .map_err(|_| TestError::Fixture)?;
        tokio::time::sleep(Duration::from_millis(delay)).await;
        response = format!(r#"{{"data":[{{"principal":"{}"}}]}}"#, state.principal).into_bytes();
        (200, response.as_slice(), false)
    } else {
        let id = parameter(&request, "query_id").ok_or(TestError::Fixture)?;
        let marker = parameter(&request, "log_comment").ok_or(TestError::Fixture)?;
        *state
            .execution_identity
            .lock()
            .map_err(|_| TestError::Fixture)? = Some((id.into(), marker.into()));
        state.data_calls.fetch_add(1, Ordering::AcqRel);
        tokio::time::sleep(state.delay).await;
        (state.status, state.body.as_slice(), state.truncate)
    };
    let size = body
        .len()
        .checked_add(usize::from(truncate) * 10)
        .ok_or(TestError::Fixture)?;
    let headers =
        format!("HTTP/1.1 {status} OK\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n");
    // Cancellation may close a socket while this controlled response is pending.
    if socket.write_all(headers.as_bytes()).await.is_ok() {
        let _ = socket.write_all(body).await;
    }
    Ok(())
}

fn parameter<'a>(request: &'a str, name: &str) -> Option<&'a str> {
    request
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .split_once('?')?
        .1
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
}

fn approved(endpoint: &Endpoint) -> TestResult<ApprovedSelect> {
    approved_at(endpoint, 1_794_312_000_000_000)
}
fn approved_at(endpoint: &Endpoint, as_of: i64) -> TestResult<ApprovedSelect> {
    approved_rule_at(endpoint, as_of, "49f487da-7466-4025-9ee0-55ac847e418c")
}
fn approved_rule_at(endpoint: &Endpoint, as_of: i64, rule: &str) -> TestResult<ApprovedSelect> {
    let collection = rsigma_parser::parse_sigma_yaml(&format!(
        "title: detection\nid: {rule}\nlogsource: {{category: test}}\ndetection: {{sel: {{E: a}}, condition: sel}}",
    ))?;
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(as_of);
    backend.event_id_field = Some("event_id".into());
    let draft = prepare(&collection, backend, BTreeMap::new())?
        .pop()
        .ok_or(TestError::Fixture)?;
    Ok(draft.authorize(
        endpoint.clone(),
        AuthorizationContext {
            receipt_id: "receipt".into(),
            expected_principal: "fixture".into(),
        },
    )?)
}

#[tokio::test]
async fn separately_observed_owned_completion_has_no_control_io() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    // Keep client setup outside the attempt deadline. This test checks the
    // number of control requests when accepting an existing observation.
    let timeout = Duration::from_secs(3);
    let control = antalya_rs::AntalyaClient::new(server.config()?.timeout(timeout))?;
    let mut runner = Runner::new(server.config()?.timeout(timeout), RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    let mut owned = runner.detach_ready(id)?;
    owned.start()?;
    while owned.poll_response().await? == RunState::Running {}
    let proof = control.observe_terminal(&receipt).await?;
    let calls = server.responses.control_calls.load(Ordering::Acquire);
    assert_eq!(owned.accept_completion(&proof)?, RunState::Succeeded);
    assert_eq!(
        server.responses.control_calls.load(Ordering::Acquire),
        calls
    );
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    let result = owned.take_verified()?;
    assert_eq!(result.rows(), 2);
    assert_eq!(runner.occupied_slots(), 0);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[tokio::test]
async fn separate_recovery_preserves_refusal_and_releases_original_capacity() -> TestResult {
    for terminal in [0, 2, 3] {
        let server = Server::new(terminal, 200, true, "fixture", Duration::ZERO).await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let id = runner.admit(approved(&server.endpoint)?)?;
        let receipt = runner.prepare(id).await?;
        runner.ready_transport(id).await?;
        runner.start(id)?;
        while runner
            .poll_response(id)
            .await
            .is_ok_and(|state| state == RunState::Running)
        {}
        assert_eq!(runner.state(id)?, RunState::Unknown);
        let control = antalya_rs::AntalyaClient::new(server.config()?)?;
        let proof = control.observe_terminal(&receipt).await?;
        let calls = server.responses.control_calls.load(Ordering::Acquire);
        let state = runner.accept_termination(id, &proof)?;
        assert_eq!(
            state,
            match terminal {
                0 => RunState::Discarded,
                2 => RunState::Failed,
                _ => RunState::Cancelled,
            }
        );
        assert!(matches!(
            runner.take_verified(id),
            Err(RunError::NotPublishable)
        ));
        runner.retire(id)?;
        assert_eq!(runner.occupied_slots(), 0);
        assert_eq!(runner.buffered_bytes(), 0);
        assert_eq!(
            server.responses.control_calls.load(Ordering::Acquire),
            calls
        );
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn foreign_observation_preserves_retained_response_and_verified_owner() -> TestResult {
    let started = std::time::Instant::now();
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    // Both complete requests and controls must fit in the first deadline. This
    // tests identity isolation; separate tests exercise deadline refusal.
    let mut runner = Runner::new(
        server.config()?.timeout(Duration::from_secs(2)),
        RunnerLimits::default(),
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    runner.start(id)?;
    while runner.poll_response(id).await? == RunState::Running {}
    let control = antalya_rs::AntalyaClient::new(server.config()?)?;
    let original = control.observe_terminal(&receipt).await?;
    // A second real request gives an independently obtained, valid observation
    // which must not validate or discard the first request's retained response.
    let other_id = runner.admit(approved(&server.endpoint)?)?;
    let other_receipt = runner.prepare(other_id).await?;
    runner.ready_transport(other_id).await?;
    runner.start(other_id)?;
    while runner.poll_response(other_id).await? == RunState::Running {}
    let foreign = control.observe_terminal(&other_receipt).await?;
    let bytes = runner.buffered_bytes();
    for expected in [RunState::ResponseComplete, RunState::Succeeded] {
        assert!(matches!(
            runner.accept_completion(id, &foreign),
            Err(RunError::Decode(antalya_rs::DecodeError::Ipc(
                antalya_rs::IpcError::Transport(antalya_rs::TransportError::ObservationMismatch)
            )))
        ));
        assert_eq!(runner.state(id)?, expected);
        assert_eq!(runner.buffered_bytes(), bytes);
        let completion = runner.accept_completion(id, &original);
        if let Err(error) = &completion {
            let mut source: Option<&dyn std::error::Error> = Some(error);
            while let Some(error) = source {
                eprintln!("at {:?}: {error}", started.elapsed());
                source = error.source();
            }
        }
        assert_eq!(completion?, RunState::Succeeded);
    }
    runner.accept_completion(other_id, &foreign)?;
    drop(runner.take_verified(id)?);
    drop(runner.take_verified(other_id)?);
    assert_eq!(runner.occupied_slots(), 0);
    assert_eq!(runner.buffered_bytes(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 2);
    server.finish().await
}

#[tokio::test]
async fn detached_attempt_moves_into_owned_response_wait_and_keeps_shared_budgets() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(matches!(
        runner.detach_ready(id),
        Err(RunError::NotPrepared)
    ));
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    let mut owned = runner.detach_ready(id)?;
    assert_eq!(owned.attempt_id()?, id);
    assert_eq!(owned.recovery_receipt()?.marker(), receipt.marker());
    assert!(matches!(runner.state(id), Err(RunError::MissingAttempt)));
    assert_eq!(runner.occupied_slots(), 1);
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    assert!(matches!(runner.shutdown().await, Err(RunError::NotStopped)));
    owned.start()?;
    // This compiles only for an independently owned Send + 'static future.
    let waiting = tokio::spawn(async move {
        while owned.poll_response().await? == RunState::Running {}
        TestResult::Ok(owned)
    });
    let mut owned = waiting.await??;
    assert_eq!(owned.state()?, RunState::ResponseComplete);
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    assert!(matches!(
        owned.take_verified(),
        Err(RunError::NotPublishable)
    ));
    assert_eq!(owned.confirm_completion().await?, RunState::Succeeded);
    let result = owned.take_verified()?;
    assert_eq!(result.attempt_id(), id);
    assert_eq!(result.recovery_receipt().marker(), receipt.marker());
    assert_eq!(runner.occupied_slots(), 0);
    assert!(matches!(owned.state(), Err(RunError::MissingAttempt)));
    assert_eq!(runner.buffered_bytes(), result.charged_bytes());
    assert!(result.charged_bytes() > 0);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    let next = runner.admit(approved(&server.endpoint)?)?;
    runner.cancel(next).await?;
    runner.retire(next)?;
    server.finish().await
}

#[tokio::test]
async fn dropping_unstarted_detached_attempt_releases_capacity_without_dispatch() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    drop(runner.detach_ready(id)?);
    assert_eq!(runner.occupied_slots(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    let next = runner.admit(approved(&server.endpoint)?)?;
    runner.cancel(next).await?;
    runner.retire(next)?;
    runner.shutdown().await?;
    server.finish().await
}

#[tokio::test]
async fn dropping_owned_response_wait_quarantines_original_slot_without_replay() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::from_secs(1)).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    let mut owned = runner.detach_ready(id)?;
    owned.start()?;
    let waiting = tokio::spawn(async move {
        let result = owned.poll_response().await;
        (owned, result)
    });
    tokio::time::timeout(Duration::from_millis(200), async {
        while server.responses.data_calls.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(runner.quarantined_slots(), 0);
    waiting.abort();
    assert!(waiting.await.is_err_and(|e| e.is_cancelled()));
    assert_eq!(runner.occupied_slots(), 1);
    assert_eq!(runner.quarantined_slots(), 1);
    assert_eq!(runner.buffered_bytes(), 0);
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    assert!(matches!(runner.shutdown().await, Err(RunError::NotStopped)));
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    assert!(!receipt.marker().is_empty());
    server.finish().await
}

#[tokio::test]
async fn detached_response_failure_can_reconcile_original_attempt_and_release_slot() -> TestResult {
    let server = Server::new(0, 500, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    let mut owned = runner.detach_ready(id)?;
    owned.start()?;
    assert!(matches!(
        owned.poll_response().await,
        Err(RunError::Decode(_))
    ));
    assert_eq!(owned.state()?, RunState::Unknown);
    assert_eq!(runner.occupied_slots(), 1);
    assert_eq!(owned.reconcile().await?, RunState::Discarded);
    assert!(matches!(
        owned.take_verified(),
        Err(RunError::NotPublishable)
    ));
    drop(owned);
    assert_eq!(runner.occupied_slots(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn explicit_admission_dispatches_before_poll_and_eof_is_not_completion() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    assert_eq!(runner.state(id)?, RunState::TransportReady);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    assert!(matches!(
        runner.poll_response(id).await,
        Err(RunError::NotPrepared)
    ));
    runner.start(id)?;
    assert!(matches!(runner.start(id), Err(RunError::NotPrepared)));
    tokio::time::timeout(Duration::from_millis(200), async {
        while server.responses.data_calls.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert_eq!(runner.poll_response(id).await?, RunState::Running);
    assert_eq!(runner.poll_response(id).await?, RunState::ResponseComplete);
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    assert_eq!(runner.confirm_completion(id).await?, RunState::Succeeded);
    let result = runner.take_verified(id)?;
    assert_eq!(result.rows(), 2);
    assert_eq!(result.recovery_receipt().marker(), receipt.marker());
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    assert!(server.responses.control_calls.load(Ordering::Acquire) > 0);
    server.finish().await
}

#[tokio::test]
async fn provisional_batch_is_not_publishable_before_verified_completion() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert_eq!(runner.poll(id).await?, RunState::Running);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    assert_eq!(
        result
            .batches()
            .iter()
            .map(|batch| batch.num_rows())
            .sum::<usize>(),
        2
    );
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::MissingAttempt)
    ));
    server.finish().await
}

#[tokio::test]
async fn unconfirmed_eof_quarantines_capacity_until_confirmed_cancellation() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(runner.complete(id).await.is_err());
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    assert!(matches!(runner.retire(id), Err(RunError::NotStopped)));
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    server.responses.terminal.store(3, Ordering::Release);
    assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
    runner.retire(id)?;
    let next = runner.admit(approved(&server.endpoint)?)?;
    assert_eq!(runner.state(next)?, RunState::Ready);
    runner.shutdown().await?;
    server.finish().await
}

#[tokio::test]
async fn failed_truncated_and_timed_out_runs_never_publish_partial_rows() -> TestResult {
    for (terminal, status, truncate, delay, expected) in [
        (2, 200, false, Duration::ZERO, RunState::Failed),
        (3, 200, false, Duration::ZERO, RunState::Cancelled),
        (0, 500, false, Duration::ZERO, RunState::Unknown),
        (0, 200, true, Duration::ZERO, RunState::Unknown),
        (0, 200, false, Duration::from_secs(1), RunState::Unknown),
    ] {
        let server = Server::new(terminal, status, truncate, "fixture", delay).await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let id = runner.admit(approved(&server.endpoint)?)?;
        let Err(error) = runner.complete(id).await else {
            return Err(TestError::Fixture);
        };
        assert_eq!(runner.state(id)?, expected);
        assert_eq!(runner.buffered_bytes(), 0);
        assert!(matches!(
            runner.take_verified(id),
            Err(RunError::NotPublishable)
        ));
        assert!(!format!("{error:?}: {error}").contains("fixture-secret"));
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn later_query_failure_preserves_verified_results_and_per_attempt_accounting() -> TestResult {
    for (terminal, expected) in [
        (2, RunState::Failed),
        (3, RunState::Cancelled),
        (1, RunState::Unknown),
    ] {
        let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
        let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
        let first = runner.admit(approved(&server.endpoint)?)?;
        let first_receipt = runner.prepare(first).await?;
        runner.complete(first).await?;
        let verified = runner.take_verified(first)?;
        let retained_bytes = verified.charged_bytes();
        assert!(retained_bytes > 0);

        let second = runner.admit(approved(&server.endpoint)?)?;
        let second_receipt = runner.prepare(second).await?;
        assert_ne!(first_receipt.marker(), second_receipt.marker());
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
        server.responses.terminal.store(terminal, Ordering::Release);
        assert!(runner.complete(second).await.is_err());
        assert_eq!(runner.state(second)?, expected);
        assert!(matches!(
            runner.take_verified(second),
            Err(RunError::NotPublishable)
        ));
        assert_eq!(runner.buffered_bytes(), retained_bytes);
        assert_eq!(verified.rows(), 2);
        assert_eq!(verified.recovery_receipt().marker(), first_receipt.marker());
        let batch = verified.batches().first().ok_or(TestError::Fixture)?;
        let values = batch
            .columns()
            .first()
            .ok_or(TestError::Fixture)?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or(TestError::Fixture)?;
        assert_eq!(values.values().as_ref(), &[7, 8]);

        if expected == RunState::Unknown {
            assert!(matches!(runner.retire(second), Err(RunError::NotStopped)));
            server.responses.terminal.store(3, Ordering::Release);
            assert_eq!(runner.cancel(second).await?, RunState::Cancelled);
        }
        runner.retire(second)?;
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 2);
        drop(verified);
        assert_eq!(runner.buffered_bytes(), 0);
        assert_eq!(runner.occupied_slots(), 0);
        runner.shutdown().await?;
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn principal_mismatch_rejects_before_data_dispatch() -> TestResult {
    let server = Server::new(0, 200, false, "wrong-principal", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(runner.complete(id).await.is_err());
    assert_eq!(runner.state(id)?, RunState::Rejected);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn dropped_data_poll_keeps_execution_for_confirmed_cancellation() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::from_secs(1)).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    {
        let poll = runner.poll(id);
        tokio::pin!(poll);
        tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                tokio::select! {
                    _ = &mut poll => return Err(TestError::Fixture),
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {
                        if server.responses.data_calls.load(Ordering::Acquire) == 1 { return Ok(()); }
                    }
                }
            }
        }).await??;
    }
    assert_eq!(runner.state(id)?, RunState::Running);
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    server.responses.terminal.store(3, Ordering::Release);
    assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn dropped_terminal_poll_resumes_without_losing_staged_batches() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert_eq!(runner.poll(id).await?, RunState::Running);
    assert_eq!(runner.poll_response(id).await?, RunState::ResponseComplete);
    let bytes = runner.buffered_bytes();
    assert!(bytes > 0);
    assert!(
        tokio::time::timeout(Duration::from_millis(20), runner.poll(id))
            .await
            .is_err()
    );
    assert_eq!(runner.buffered_bytes(), bytes);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    server.responses.terminal.store(0, Ordering::Release);
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    assert_eq!(result.rows(), 2);
    assert_eq!(result.charged_bytes(), bytes);
    assert_eq!(runner.buffered_bytes(), bytes);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[tokio::test]
async fn empty_verified_results_retain_a_charged_schema() -> TestResult {
    let server = Server::with_rows(0, 200, false, "fixture", Duration::ZERO, 0).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            max_buffered_bytes: 512,
            ..Default::default()
        },
    )?;
    let mut retained = Vec::new();
    let mut refused = None;
    for _ in 0..8 {
        let id = runner.admit(approved(&server.endpoint)?)?;
        match runner.complete(id).await {
            Ok(()) => {
                let result = runner.take_verified(id)?;
                assert_eq!(result.rows(), 0);
                assert!(result.batches().is_empty());
                assert!(result.schema().is_some());
                assert!(result.charged_bytes() > 0);
                retained.push(result);
            }
            Err(RunError::StagingLimit) => {
                refused = Some(id);
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
    assert!(!retained.is_empty());
    let id = refused.ok_or(TestError::Fixture)?;
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert!(runner.buffered_bytes() <= 512);
    drop(retained);
    assert_eq!(runner.buffered_bytes(), 0);
    assert_eq!(runner.reconcile(id).await?, RunState::Discarded);
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn response_error_never_sends_implicit_control_requests() -> TestResult {
    let server = Server::new(0, 500, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    runner.start(id)?;
    let error = runner
        .poll_response(id)
        .await
        .err()
        .ok_or(TestError::Fixture)?;
    assert!(matches!(
        &error,
        RunError::Decode(antalya_rs::DecodeError::Ipc(
            antalya_rs::IpcError::Transport(antalya_rs::TransportError::HttpStatus(500))
        ))
    ));
    assert!(std::error::Error::source(&error).is_some());
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    assert!(matches!(runner.retire(id), Err(RunError::NotStopped)));
    assert_eq!(runner.reconcile(id).await?, RunState::Discarded);
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn prepared_transport_can_be_cancelled_without_dispatching() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    runner.prepare(id).await?;
    runner.ready_transport(id).await?;
    assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    assert_eq!(server.responses.control_calls.load(Ordering::Acquire), 0);
    assert!(matches!(runner.start(id), Err(RunError::NotPrepared)));
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn dropped_cancel_and_failed_shutdown_keep_unknown_attempts_reserved() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    runner.poll(id).await?;
    assert!(
        tokio::time::timeout(Duration::from_millis(20), runner.cancel(id))
            .await
            .is_err()
    );
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert_eq!(runner.buffered_bytes(), 0);
    assert!(runner.shutdown().await.is_err());
    assert_eq!(runner.occupied_slots(), 1);
    assert!(matches!(runner.retire(id), Err(RunError::NotStopped)));
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    server.responses.terminal.store(3, Ordering::Release);
    runner.cancel(id).await?;
    runner.retire(id)?;
    server.finish().await
}

#[tokio::test]
async fn staged_byte_budget_is_retained_by_verified_results() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            max_buffered_bytes: 1024,
            max_batch_bytes: 1024,
            max_attempt_bytes: 2048,
            ..Default::default()
        },
    )?;
    let mut results = Vec::new();
    let mut limited = None;
    for _ in 0..32 {
        let id = runner.admit(approved(&server.endpoint)?)?;
        match runner.complete(id).await {
            Ok(()) => results.push(runner.take_verified(id)?),
            Err(RunError::StagingLimit) => {
                limited = Some(id);
                break;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let id = limited.ok_or(TestError::Fixture)?;
    assert!(!results.is_empty());
    assert_eq!(
        runner.buffered_bytes(),
        results.iter().map(|r| r.charged_bytes()).sum::<usize>()
    );
    assert!(runner.buffered_bytes() <= 1024);
    assert_eq!(runner.state(id)?, RunState::Unknown);
    drop(results);
    assert_eq!(runner.buffered_bytes(), 0);
    server.responses.terminal.store(3, Ordering::Release);
    runner.cancel(id).await?;
    runner.retire(id)?;
    server.responses.terminal.store(0, Ordering::Release);
    let retry = runner.admit(approved(&server.endpoint)?)?;
    runner.complete(retry).await?;
    drop(runner.take_verified(retry)?);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[tokio::test]
async fn ready_queue_is_bounded_and_shutdown_never_dispatches_it() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(matches!(
        runner.admit(approved(&server.endpoint)?),
        Err(RunError::Capacity)
    ));
    runner.shutdown().await?;
    assert_eq!(runner.state(id)?, RunState::Cancelled);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    runner.retire(id)?;
    assert_eq!(runner.occupied_slots(), 0);
    assert!(matches!(
        Runner::new(
            server.config()?,
            RunnerLimits {
                max_buffered_bytes: usize::MAX,
                ..Default::default()
            }
        ),
        Err(RunError::InvalidLimits)
    ));
    server.finish().await
}

#[tokio::test]
async fn remote_completion_can_release_quarantine_without_trusting_truncated_data() -> TestResult {
    let server = Server::new(0, 200, true, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(runner.complete(id).await.is_err());
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert_eq!(runner.reconcile(id).await?, RunState::Discarded);
    assert!(matches!(
        runner.take_verified(id),
        Err(RunError::NotPublishable)
    ));
    runner.retire(id)?;
    assert_eq!(runner.occupied_slots(), 0);
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn client_termination_proof_does_not_upgrade_unknown_delivery() -> TestResult {
    use antalya_rs::{AntalyaClient, Outcome, Query, RemoteTermination};
    let server = Server::new(0, 200, true, "fixture", Duration::ZERO).await?;
    let client = AntalyaClient::new(server.config()?)?;
    let mut execution = client
        .fetch_arrow(Query::new(
            "SELECT value FROM events",
            "sdk-reconciliation",
        )?)
        .await?;
    loop {
        match execution.next_batch().await {
            Ok(Some(_)) => {}
            Ok(None) => return Err(TestError::Fixture),
            Err(_) => break,
        }
    }
    assert_eq!(execution.outcome(), Outcome::Unknown);
    assert_eq!(
        execution.confirm_termination().await?,
        RemoteTermination::Succeeded
    );
    assert_eq!(execution.outcome(), Outcome::Unknown);
    assert!(execution.next_batch().await.is_err());
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn reconciliation_without_proof_keeps_quarantine_and_never_reexecutes() -> TestResult {
    let server = Server::new(1, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(
        server.config()?,
        RunnerLimits {
            max_attempts: 1,
            ..Default::default()
        },
    )?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    assert!(runner.complete(id).await.is_err());
    assert!(runner.reconcile(id).await.is_err());
    assert_eq!(runner.state(id)?, RunState::Unknown);
    assert!(matches!(runner.retire(id), Err(RunError::NotStopped)));
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn dropped_identity_check_never_dispatches_a_data_query() -> TestResult {
    for cancel in [true, false] {
        let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
        server
            .responses
            .identity_delay_ms
            .store(1000, Ordering::Release);
        let mut runner = Runner::new(
            server.config()?,
            RunnerLimits {
                max_attempts: 1,
                ..Default::default()
            },
        )?;
        let id = runner.admit(approved(&server.endpoint)?)?;
        assert!(
            tokio::time::timeout(Duration::from_millis(20), runner.poll(id))
                .await
                .is_err()
        );
        assert_eq!(runner.state(id)?, RunState::Opening);
        if cancel {
            assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
        } else {
            assert!(matches!(
                runner.poll(id).await,
                Err(RunError::InterruptedAdmission)
            ));
        }
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
        runner.retire(id)?;
        assert_eq!(runner.occupied_slots(), 0);
        server.finish().await?;
    }
    Ok(())
}

#[tokio::test]
async fn durable_receipt_precedes_dispatch_and_survives_execution_drop() -> TestResult {
    use antalya_rs::{
        AntalyaClient, AuthorizedRequest, Format, Query, RecoveryReceipt, RemoteTermination,
    };
    let server = Server::new(0, 200, true, "fixture", Duration::ZERO).await?;
    let client = AntalyaClient::new(server.config()?)?;
    let request = AuthorizedRequest::new(
        Query::new("SELECT value FROM events", "durable-attempt")?,
        server.endpoint.clone(),
        Format::ArrowStream,
        AuthorizationContext {
            receipt_id: "host-receipt".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    let pending = client.prepare_authorized_arrow(request).await?;
    let receipt = pending.recovery_receipt()?;
    assert_eq!(receipt.query_id(), "durable-attempt");
    assert_eq!(receipt.principal(), "fixture");
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    // These are the persisted fields; no SQL or credentials are needed to observe
    // termination after losing the original handle and client.
    let restored = RecoveryReceipt::restore(
        Endpoint::parse(receipt.endpoint())?,
        receipt.query_id().into(),
        receipt.marker().into(),
        receipt.principal().into(),
    )?;
    assert!(!format!("{restored:?}").contains("fixture"));
    let mut execution = pending.start()?;
    while let Ok(Some(_)) = execution.next_batch().await {}
    drop(execution);
    drop(client);
    let restarted = AntalyaClient::new(server.config()?)?;
    assert_eq!(
        restarted.confirm_termination(&restored).await?,
        RemoteTermination::Succeeded
    );
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn abandoned_preparation_and_expired_start_never_dispatch() -> TestResult {
    use antalya_rs::{AntalyaClient, AuthorizedRequest, Format, Query};
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let client = AntalyaClient::new(server.config()?)?;
    for abandoned in [true, false] {
        let request = AuthorizedRequest::new(
            Query::new("SELECT value FROM events", "never-started")?,
            server.endpoint.clone(),
            Format::ArrowStream,
            AuthorizationContext {
                receipt_id: "host-receipt".into(),
                expected_principal: "fixture".into(),
            },
        )?;
        let pending = client.prepare_authorized_arrow(request).await?;
        if abandoned {
            drop(pending);
        } else {
            tokio::time::sleep(Duration::from_millis(320)).await;
            assert!(pending.start().is_err());
        }
        assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    }
    server.finish().await
}

#[tokio::test]
async fn runner_prepares_receipt_without_dispatch_then_uses_same_marker() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let id = runner.admit(approved(&server.endpoint)?)?;
    let receipt = runner.prepare(id).await?;
    assert_eq!(runner.state(id)?, RunState::Prepared);
    assert_eq!(runner.prepare(id).await?.marker(), receipt.marker());
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 0);
    runner.complete(id).await?;
    let verified = runner.take_verified(id)?;
    assert_eq!(verified.rows(), 2);
    let completed_receipt = verified.recovery_receipt();
    assert_eq!(completed_receipt.query_id(), receipt.query_id());
    assert_eq!(completed_receipt.marker(), receipt.marker());
    assert_eq!(completed_receipt.endpoint(), receipt.endpoint());
    assert_eq!(completed_receipt.principal(), receipt.principal());
    {
        let identity = server
            .responses
            .execution_identity
            .lock()
            .map_err(|_| TestError::Fixture)?;
        let (query_id, marker) = identity.as_ref().ok_or(TestError::Fixture)?;
        assert_eq!(query_id, receipt.query_id());
        assert_eq!(marker, receipt.marker());
    }
    let id = runner.admit(approved(&server.endpoint)?)?;
    let _receipt = runner.prepare(id).await?;
    assert_eq!(runner.cancel(id).await?, RunState::Cancelled);
    runner.retire(id)?;
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[tokio::test]
async fn verified_result_preserves_the_exact_approved_request_binding() -> TestResult {
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let mut runner = Runner::new(server.config()?, RunnerLimits::default())?;
    let first = approved_at(&server.endpoint, 100)?;
    let other = approved_at(&server.endpoint, 200)?;
    // Same rule and authorization receipt are insufficient to associate results
    // with retained LO intent: the evaluation context is different.
    assert_eq!(first.rule_id(), other.rule_id());
    assert_eq!(first.receipt_id(), other.receipt_id());
    let original = *first.fingerprint();
    let changed = *other.fingerprint();
    assert_ne!(original, changed);
    let id = runner.admit(first)?;
    runner.prepare(id).await?;
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    assert_eq!(result.fingerprint(), &original);
    assert_ne!(result.fingerprint(), &changed);
    assert_eq!(result.attempt_id(), id);
    drop(result);
    assert_eq!(runner.buffered_bytes(), 0);
    server.finish().await
}

#[tokio::test]
async fn durable_recovery_is_scoped_to_endpoint_and_principal() -> TestResult {
    use antalya_rs::{AntalyaClient, AuthorizedRequest, Format, Query, RecoveryReceipt};
    let server = Server::new(0, 200, false, "fixture", Duration::ZERO).await?;
    let client = AntalyaClient::new(server.config()?)?;
    let request = AuthorizedRequest::new(
        Query::new("SELECT value FROM events", "recovery-scope")?,
        server.endpoint.clone(),
        Format::ArrowStream,
        AuthorizationContext {
            receipt_id: "host".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    let pending = client.prepare_authorized_arrow(request).await?;
    let receipt = pending.recovery_receipt()?;
    let mut execution = pending.start()?;
    while execution.next_batch().await?.is_some() {}
    drop(execution);
    let wrong_principal = RecoveryReceipt::restore(
        server.endpoint.clone(),
        receipt.query_id().into(),
        receipt.marker().into(),
        "someone-else".into(),
    )?;
    assert!(client.confirm_termination(&wrong_principal).await.is_err());
    let wrong_target = RecoveryReceipt::restore(
        Endpoint::parse("http://127.0.0.1:1")?,
        receipt.query_id().into(),
        receipt.marker().into(),
        "fixture".into(),
    )?;
    assert!(client.confirm_termination(&wrong_target).await.is_err());
    for (id, marker, principal) in [
        ("bad;id", receipt.marker(), "fixture"),
        (receipt.query_id(), "bad-marker", "fixture"),
        (receipt.query_id(), receipt.marker(), ""),
    ] {
        assert!(
            RecoveryReceipt::restore(
                server.endpoint.clone(),
                id.into(),
                marker.into(),
                principal.into()
            )
            .is_err()
        );
    }
    assert_eq!(server.responses.data_calls.load(Ordering::Acquire), 1);
    server.finish().await
}

#[path = "execution/detection_batch.rs"]
mod detection_batch;

#[path = "execution/read_pin.rs"]
mod read_pin;
