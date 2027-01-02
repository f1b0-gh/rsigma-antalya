//! Actual LO permits and TLS emission; synthetic grant and hash-witness custody.
use super::lo::host;
use super::*;
use lo_gnap_client::{ClientFlow, Config, ExchangeOptions, HttpsEmissionTransport, SoftwareSigner};
use lo_tasks::domain_task::{
    self as task,
    computation::{Authority, Check, Plan},
    domain,
    model::*,
};
use rsigma_antalya_lo::retention::{
    ChangeWait, DispatchError, ReadySnapshotChange, SnapshotRequest,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use task::Provider as _;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
    time::timeout,
};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Fixture(#[from] Box<Error>),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Tls(#[from] rustls::Error),
    #[error(transparent)]
    Https(#[from] lo_https::Error),
    #[error(transparent)]
    Pem(#[from] rustls::pki_types::pem::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Task(#[from] tokio::task::JoinError),
    #[error(transparent)]
    Receive(#[from] oneshot::error::RecvError),
    #[error(transparent)]
    Timeout(#[from] tokio::time::error::Elapsed),
    #[error(transparent)]
    Dispatch(#[from] DispatchError),
    #[error(transparent)]
    Gnap(#[from] lo_gnap_client::Error),
    #[error(transparent)]
    Engine(#[from] domain::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Retention(#[from] RetentionError),
    #[error(transparent)]
    Intake(#[from] rsigma_antalya_lo::Error),
    #[error(transparent)]
    AppKey(#[from] lo_appkey::Error),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error("fixture contract failed")]
    Contract,
}
impl From<Error> for TestError {
    fn from(error: Error) -> Self {
        Self::Fixture(Box::new(error))
    }
}
struct Gate;
impl Authority for Gate {
    type Guard<'a> = ();
    fn admit(&self, _: Check<'_>) -> domain::Result<()> {
        Ok(())
    }
    fn validate_output(&self, _: &Plan, _: &str) -> domain::Result<()> {
        Ok(())
    }
}
struct Provider {
    ready: Mutex<Option<ReadySnapshotChange>>,
}
impl task::Provider for Provider {
    fn binding(&self) -> domain::Result<Binding> {
        host::Provider.binding()
    }
    fn version(&self) -> Option<u64> {
        None
    }
    fn advance_fence(&mut self, _: u64) -> domain::Result<()> {
        Ok(())
    }
    fn dispatch(
        &mut self,
        _: &Invocation,
        _: u64,
        _: u64,
        _: u64,
        _: Option<u64>,
    ) -> domain::Result<Observation> {
        Err(TestError::Contract.into())
    }
    fn observe(&mut self, _: &Invocation, _: u64) -> domain::Result<Observation> {
        Err(TestError::Contract.into())
    }
    fn cancel(&mut self, _: &Invocation, _: u64, _: u64) -> domain::Result<Observation> {
        Err(TestError::Contract.into())
    }
}
impl task::NetworkProvider for Provider {
    type Request = ();
    type Response =
        Result<rsigma_antalya_runner::catalog::retention::ChangeResponse, DispatchError>;
    type Wait = ChangeWait;
    fn prepare(&self, _: &Invocation) -> domain::Result<()> {
        Ok(())
    }
    fn emit(&mut self, permit: task::DispatchPermit<'_>, _: ()) -> domain::Result<ChangeWait> {
        Ok(self
            .ready
            .lock()
            .map_err(|_| TestError::Contract)?
            .take()
            .ok_or(TestError::Contract)?
            .emit(permit)?)
    }
    fn receive(
        &mut self,
        invocation: &Invocation,
        response: Self::Response,
    ) -> domain::Result<Observation> {
        let response = response?;
        Ok(Observation::Confirmed(Box::new(Receipt {
            invocation: invocation.clone(),
            version: None,
            detail: serde_json::to_value(response)?,
        })))
    }
}
fn client_config() -> Result<Arc<rustls::ClientConfig>, TestError> {
    let roots = lo_https::pem_roots(include_bytes!("../fixtures/snapshot-tls/test-only-ca.pem"))?;
    Ok(Arc::new(lo_https::explicit_roots(&roots)?))
}

#[test]
fn snapshot_transport_rejects_classical_fallback_and_retired_signatures() -> Result<(), TestError> {
    let mut fallback = lo_https::provider();
    fallback
        .kx_groups
        .push(rustls::crypto::aws_lc_rs::kx_group::X25519);
    let mut permissive = lo_https::provider();
    permissive.signature_verification_algorithms =
        rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms;
    for provider in [fallback, permissive] {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(CertificateDer::from_pem_slice(include_bytes!(
            "../fixtures/snapshot-tls/test-only-ca.pem"
        ))?)?;
        let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_root_certificates(roots)
            .with_no_client_auth();
        tls.alpn_protocols = vec![b"http/1.1".to_vec()];
        assert!(matches!(
            HttpsEmissionTransport::new(
                "https://localhost",
                Arc::new(tls),
                ExchangeOptions::default()
            ),
            Err(lo_gnap_client::Error::Transport(
                lo_gnap_client::TransportError::Configuration
            ))
        ));
    }
    Ok(())
}

async fn receive(
    listener: tokio::net::TcpListener,
    expected: Vec<u8>,
    seen: oneshot::Sender<Vec<u8>>,
    finish: oneshot::Receiver<()>,
    reply: Option<Vec<u8>>,
) -> Result<(), TestError> {
    let certs = CertificateDer::pem_slice_iter(include_bytes!(
        "../fixtures/snapshot-tls/test-only-server-cert.pem"
    ))
    .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_slice(include_bytes!(
        "../fixtures/snapshot-tls/test-only-server-key.pem"
    ))?;
    let mut tls = lo_https::server_config(certs, key)?;
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    let (socket, _) = listener.accept().await?;
    let mut stream = tokio_rustls::TlsAcceptor::from(Arc::new(tls))
        .accept(socket)
        .await?;
    let session = stream.get_ref().1;
    assert_eq!(
        session.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    assert_eq!(
        session
            .negotiated_key_exchange_group()
            .map(|group| group.name()),
        Some(rustls::NamedGroup::X25519MLKEM768)
    );
    assert_eq!(session.alpn_protocol(), Some(b"http/1.1".as_slice()));
    let mut wire = Vec::new();
    let mut buf = [0; 1024];
    loop {
        let size = match stream.read(&mut buf).await {
            Ok(0) => break,
            Ok(n) => n,
            // Refusing a prepared connection may close it with a reset. Keep
            // every application byte already observed; callers still require
            // an exact full body on emission and zero bytes on refusal.
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
                ) =>
            {
                break;
            }
            Err(e) => return Err(e.into()),
        };
        if wire.len() + size > 16384 {
            return Err(TestError::Contract);
        }
        wire.extend_from_slice(buf.get(..size).ok_or(TestError::Contract)?);
        if wire.ends_with(&expected) {
            break;
        }
    }
    seen.send(wire).map_err(|_| TestError::Contract)?;
    finish.await?;
    if let Some(reply) = reply {
        stream
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.len()
                )
                .as_bytes(),
            )
            .await?;
        stream.write_all(&reply).await?;
        stream.flush().await?;
    }
    Ok(())
}

#[tokio::test]
async fn actual_lo_permit_bounds_signed_emission_and_retains_lost_reply() -> Result<(), TestError> {
    for case in 0..8 {
        eprintln!("snapshot TLS case {case}");
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let origin = format!("https://localhost:{}", address.port());
        let plan = Arc::new(SnapshotPlan::new_for_route(
            &deployment("tenant-a")?,
            Uuid::from_u128(2),
            ScanWindow::new(20, 30, 0)?,
            &format!("{origin}/v1/tables/events"),
            SnapshotInput::new("ice", "security.events", Uuid::from_u128(1), 42)?,
        )?);
        let intent = rsigma_antalya_lo::SnapshotIntent::new(
            &plan,
            "windows",
            "cold",
            Change::Acquire,
            "evidence/original-plan",
        )?;
        let root = std::env::temp_dir().join(format!("snapshot-network-{}", Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        let mut spec = host::spec();
        spec.created_at = now - 1;
        spec.expires_at = now + 300;
        spec.recovery_until = now + 600;
        spec.lease_ttl = 120;
        spec.operations = vec![intent.operation_name().into()];
        spec.goal_alternatives = vec![spec.operations.clone()];
        let mut engine = host::Engine::create(
            &root.join("state"),
            &root.join("witness"),
            spec,
            host::Profile,
            Provider {
                ready: Mutex::new(None),
            },
            "owner",
        )?;
        let mut evidence = host::evidence();
        evidence.observed_at = now;
        evidence.valid_until = now + 300;
        for obs in &mut evidence.observations {
            obs.observed_at = now;
            obs.valid_until = now + 300;
        }
        engine.admit_evidence("collector", evidence, now)?;
        let claim = engine.claim("worker", now)?;
        intent.retain(&mut engine, &claim, now)?;
        let invocation = engine
            .snapshot()
            .jobs
            .first()
            .ok_or(TestError::Contract)?
            .invocation
            .clone();
        let key = lo_appkey::MlDsa44Key::from_seed(&[7; 32]);
        let key_binding = lo_appkey::Binding::new(
            lo_kernel::Aid([1; 32]),
            lo_appkey::Purpose::Application,
            b"hsig-lo-http-v1:localhost",
            0,
            now - 1,
            now + 300,
            key.public_key(),
        )?;
        let signer = SoftwareSigner::from_seed(&[7; 32], &key_binding.encode())?;
        let grant = serde_json::to_vec(
            &serde_json::json!({"client":{"key":signer.public_key()?},"access_token":{"access":["iceberg:tenant-a:windows:commit"]}}),
        )?;
        let mut flow = ClientFlow::new(
            Config {
                grant_uri: format!("{origin}/gnap/grant"),
                authorization_origins: vec![],
                resource_origins: vec![origin.clone()],
            },
            &grant,
            lo_gnap_core::BrowserSessionId("fixture".into()),
            now,
            now + 100,
        )?;
        flow.receive(200,br#"{"access_token":{"value":"fixture-access","access":["iceberg:tenant-a:windows:commit"],"expires_in":60}}"#,now)?;
        let body = plan.change_body(Change::Acquire)?;
        let request = flow.resource(0, "POST", plan.catalog_uri(), body.clone(), now)?;
        let mut prepared_invocation = invocation.clone();
        if case == 6 {
            prepared_invocation.task = "another-task".into();
        }
        let mut prepared_binding = engine.provider().binding()?;
        if case == 7 {
            prepared_binding.id = "another-binding".into();
        }
        let request = SnapshotRequest::new(
            Arc::clone(&plan),
            &prepared_invocation,
            &prepared_binding,
            request,
        )?;
        let response = serde_json::to_vec(
            &serde_json::json!({"metadata":{"format-version":2,"table-uuid":plan.table_uuid(),"snapshots":[{"snapshot-id":42}],"refs":{plan.tag():{"snapshot-id":42,"type":"tag","max-ref-age-ms":i64::MAX}}}}),
        )?;
        let (observed, mut seen) = oneshot::channel();
        let (finish, finished) = oneshot::channel();
        let receiving = receive(
            listener,
            body.clone(),
            observed,
            finished,
            match case {
                0 => Some(response),
                4 => Some(b"{}".to_vec()),
                _ => None,
            },
        );
        let server = tokio::spawn(async move {
            let result = receiving.await;
            if let Err(error) = &result {
                eprintln!("TLS receiver failed: {error:?}");
            }
            result
        });
        let transport = HttpsEmissionTransport::new(
            &origin,
            client_config()?,
            ExchangeOptions {
                response_limit: 262144,
                ..Default::default()
            },
        )?;
        let ready = request
            .sign_and_connect(
                &transport,
                address,
                &signer,
                if case == 5 { now + 10 } else { now },
                now + 20,
                "snapshot-original",
            )
            .await?;
        assert!(matches!(
            seen.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        *engine
            .provider()
            .ready
            .lock()
            .map_err(|_| TestError::Contract)? = Some(ready);
        let prepared = engine.prepare_network_dispatch(&invocation.intent, &claim, &Gate, now)?;
        if case == 3 {
            engine.withdraw("owner", None, now)?;
        }
        let before = if case == 2 { now + 5 } else { now + 25 };
        let flight = engine.with_admission_deadline(before, |engine| {
            engine.emit_network_dispatch(prepared, &claim, &Gate, || {
                Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
            })
        });
        if matches!(case, 2 | 3 | 5 | 6 | 7) {
            assert!(flight.is_err());
            drop(engine);
            assert!(
                timeout(Duration::from_secs(5), &mut seen)
                    .await??
                    .is_empty()
            );
            finish.send(()).map_err(|_| TestError::Contract)?;
            server.await??;
            continue;
        }
        let flight = flight?;
        // Response wait has never been polled: complete application bytes must
        // already be at the independently observed TLS receiver.
        let wire = timeout(Duration::from_secs(5), &mut seen).await??;
        assert!(wire.starts_with(b"POST /v1/tables/events HTTP/1.1\r\n"));
        assert!(wire.ends_with(&body));
        assert!(wire.windows(10).any(|w| w == b"signature:"));
        finish.send(()).map_err(|_| TestError::Contract)?;
        let completed = flight.complete().await;
        let result = engine.complete_network_dispatch(
            completed,
            &claim,
            &Gate,
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        );
        if case == 0 {
            assert_eq!(result?, Outcome::Confirmed);
        } else {
            let error = result.err().ok_or(TestError::Contract)?;
            if case == 1 {
                assert!(matches!(
                    error.downcast_ref::<DispatchError>(),
                    Some(DispatchError::Uncertain(_))
                ));
            } else {
                assert!(matches!(
                    error.downcast_ref::<DispatchError>(),
                    Some(DispatchError::Response(_))
                ));
            }
        }
        assert!(
            engine
                .prepare_network_dispatch(&invocation.intent, &claim, &Gate, now)
                .is_err()
        );
        assert!(task::history::attempted(
            engine.snapshot().jobs.first().ok_or(TestError::Contract)?
        ));
        let pin = engine.pin();
        drop(engine);
        let reopened = host::Engine::open(
            &root.join("state"),
            &root.join("witness"),
            &pin,
            host::Profile,
            Provider {
                ready: Mutex::new(None),
            },
        )?;
        let job = reopened
            .snapshot()
            .jobs
            .first()
            .ok_or(TestError::Contract)?;
        assert_eq!(job.invocation, invocation);
        assert!(task::history::attempted(job));
        if case == 0 {
            assert_eq!(job.outcome, Outcome::Confirmed);
        } else {
            assert!(!job.outcome.terminal());
        }
        server.await??;
    }
    Ok(())
}
