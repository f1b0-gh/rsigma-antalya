//! Real LO permits over the local Arrow receiver fixture; no publication.
use super::*;
use lo_tasks::domain_task::{
    self as task,
    computation::{Authority, Check, Plan},
    domain,
    model::{Binding, Invocation, Observation},
};
use rsigma_antalya_lo::BatchRunIntent;
use rsigma_antalya_runner::{execution::OwnedAttempt, output::BatchMatchRun};
use std::{
    future::Future,
    pin::Pin,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use task::Provider as _;
#[path = "../../output/lo_host.rs"]
mod host;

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
    binding: Binding,
    original_binding: Binding,
    original: Mutex<Option<Invocation>>,
    intent: BatchRunIntent,
    run: BatchMatchRun,
    owner: Mutex<Option<OwnedAttempt>>,
}
impl task::Provider for Provider {
    fn binding(&self) -> domain::Result<Binding> {
        Ok(self.binding.clone())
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
        Err(TestError::Fixture.into())
    }
    fn observe(&mut self, _: &Invocation, _: u64) -> domain::Result<Observation> {
        Err(TestError::Fixture.into())
    }
    fn cancel(&mut self, _: &Invocation, _: u64, _: u64) -> domain::Result<Observation> {
        Err(TestError::Fixture.into())
    }
}
struct Response {
    owner: OwnedAttempt,
    error: Option<rsigma_antalya_runner::execution::RunError>,
}
impl task::NetworkProvider for Provider {
    type Request = ();
    type Response = Response;
    type Wait = Pin<Box<dyn Future<Output = Response> + Send>>;
    fn prepare(&self, _: &Invocation) -> domain::Result<()> {
        Ok(())
    }
    fn emit(&mut self, permit: task::DispatchPermit<'_>, _: ()) -> domain::Result<Self::Wait> {
        let mut slot = self.owner.lock().map_err(|_| TestError::Fixture)?;
        let original = self.original.lock().map_err(|_| TestError::Fixture)?;
        self.intent.start_admitted(
            &self.run,
            slot.as_mut().ok_or(TestError::Fixture)?,
            original.as_ref().ok_or(TestError::Fixture)?,
            &self.original_binding,
            permit,
        )?;
        let mut owner = slot.take().ok_or(TestError::Fixture)?;
        Ok(Box::pin(async move {
            let error = loop {
                match owner.poll_response().await {
                    Ok(RunState::Running) => {}
                    Ok(_) => break None,
                    Err(error) => break Some(error),
                }
            };
            Response { owner, error }
        }))
    }
    fn receive(&mut self, _: &Invocation, response: Response) -> domain::Result<Observation> {
        *self.owner.lock().map_err(|_| TestError::Fixture)? = Some(response.owner);
        if let Some(error) = response.error {
            return Err(error.into());
        }
        // Response completion is not independent remote completion proof or LO
        // output acceptance. This fixture deliberately retains uncertainty.
        Ok(Observation::Unknown)
    }
}

fn now() -> TestResult<u64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())
}
fn token(expires: u64) -> TestResult<String> {
    // Fake server accepts only this explicitly registered synthetic fixture token.
    let code = "import base64,json,sys; enc=lambda x:base64.urlsafe_b64encode(json.dumps(x,separators=(',',':')).encode()).rstrip(b'='); sys.stdout.write((enc({'alg':'HS256','typ':'JWT'})+b'.'+enc({'iss':'issuer','aud':'audience','sub':'fixture','exp':int(sys.argv[1])})+b'.c2ln').decode())";
    let output = std::process::Command::new("python3")
        .args(["-c", code, &expires.to_string()])
        .output()?;
    if !output.status.success() {
        return Err(TestError::Fixture);
    }
    Ok(String::from_utf8(output.stdout)?)
}

#[tokio::test]
async fn retained_batch_permit_emits_once_and_refuses_substitution() -> TestResult {
    for case in 0..8 {
        let server = Server::with_batch(
            0,
            200,
            false,
            "fixture",
            Duration::ZERO,
            response(Arc::new(UInt16Array::from(vec![0, 1])))?,
            Some(metadata()?),
        )
        .await?;
        let mut runner = Runner::new(
            server.config()?.timeout(Duration::from_secs(10)),
            RunnerLimits::default(),
        )?;
        let time = now()?;
        let (approved, mut run) = prepared(&server.endpoint)?;
        let id = runner.admit_batch(approved)?;
        let receipt = if case == 1 {
            runner.prepare(id).await?
        } else {
            let bearer = token(time + 30)?;
            *server
                .responses
                .receiver_token
                .lock()
                .map_err(|_| TestError::Fixture)? = Some(bearer.clone());
            let profile = antalya_rs::JwtReceiverProfile::new(
                server.endpoint.clone(),
                "issuer",
                "audience",
                "fixture",
                0,
            )?;
            runner.prepare_with_receiver(id, profile, &bearer).await?
        };
        let original = BatchRunIntent::new(&run, &receipt, "fixture:batch")?;
        let mut args = original.arguments()?;
        if case == 2 {
            args["marker"] = serde_json::json!(uuid::Uuid::new_v4().to_string());
        }
        if case == 3 {
            args["descriptor_reference"] = serde_json::json!("fixture:replacement");
        }
        if case == 5 {
            args["logical_run"] = serde_json::json!("replaced-run");
        }
        let supplied = BatchRunIntent::restore(&args)?;
        let retained = if case == 2 {
            BatchRunIntent::restore(&args)?
        } else {
            original
        };
        if case == 7 {
            run = prepared(&server.endpoint)?.1;
        }
        let mut binding = host::Provider.binding()?;
        binding.target.tenant = "a".into();
        binding.target.subject = "events".into();
        let mut original_binding = binding.clone();
        if case == 4 {
            original_binding.id = "replaced-provider".into();
        }
        let mut spec = host::spec();
        spec.target = binding.target.clone();
        spec.created_at = time - 1;
        spec.expires_at = time + 300;
        spec.recovery_until = time + 600;
        spec.lease_ttl = 120;
        let root =
            std::env::temp_dir().join(format!("rsigma-batch-permit-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir(&root)?;
        let mut engine = host::Engine::create(
            &root.join("state"),
            &root.join("witness"),
            spec,
            host::Profile,
            Provider {
                binding,
                original_binding,
                original: Mutex::new(None),
                intent: supplied,
                run,
                owner: Mutex::new(None),
            },
            "owner",
        )?;
        let mut evidence = host::evidence();
        evidence.target = engine.snapshot().spec.target.clone();
        evidence.observed_at = time;
        evidence.valid_until = time + 300;
        for observation in &mut evidence.observations {
            observation.observed_at = time;
            observation.valid_until = time + 300;
        }
        engine.admit_evidence("collector", evidence, time)?;
        let claim = engine.claim("worker", time)?;
        retained.retain(&mut engine, &claim, time)?;
        let original = engine
            .snapshot()
            .jobs
            .first()
            .ok_or(TestError::Fixture)?
            .invocation
            .clone();
        *engine
            .provider()
            .original
            .lock()
            .map_err(|_| TestError::Fixture)? = Some(original);
        runner.ready_transport(id).await?;
        *engine
            .provider()
            .owner
            .lock()
            .map_err(|_| TestError::Fixture)? = Some(runner.detach_ready(id)?);
        let request = engine.prepare_network_dispatch("batch-run", &claim, &Gate, now()?)?;
        if case == 6 {
            engine.withdraw("owner", None, now()?)?;
        }
        let flight = engine.with_admission_deadline(time + 60, |engine| {
            engine.emit_network_dispatch(request, &claim, &Gate, || Ok(now()?))
        });
        if case == 0 {
            let completed = flight?.complete().await;
            assert_eq!(
                engine.complete_network_dispatch(completed, &claim, &Gate, now()?)?,
                task::model::Outcome::Unknown
            );
            let mut owner = engine
                .provider()
                .owner
                .lock()
                .map_err(|_| TestError::Fixture)?
                .take()
                .ok_or(TestError::Fixture)?;
            let client = antalya_rs::AntalyaClient::new(server.config()?)?;
            owner.accept_completion(&client.observe_terminal(&receipt).await?)?;
            let result = owner.take_verified()?;
            let mut cursor = engine.provider().run.decode(&result, &receipt)?;
            assert!(cursor.next_draft()?.is_some());
            assert!(cursor.next_draft()?.is_some());
            assert!(cursor.next_draft()?.is_none());
            assert_eq!(cursor.completion()?.members().len(), 3);
        } else {
            assert!(
                flight.is_err(),
                "case {case} must refuse before data dispatch"
            );
        }
        drop(engine);
        assert_eq!(runner.buffered_bytes(), 0);
        assert_eq!(runner.occupied_slots(), 0);
        assert_eq!(
            server.responses.data_calls.load(Ordering::Acquire),
            usize::from(case == 0)
        );
        server.finish().await?;
        std::fs::remove_dir_all(root)?;
    }
    Ok(())
}
