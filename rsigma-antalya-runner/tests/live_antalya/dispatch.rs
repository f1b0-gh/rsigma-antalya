//! Real LO permits and Antalya receiver credentials; test-only hash custody.
use super::*;
use lo_tasks::domain_task::{
    self as task,
    computation::{Authority, Check, Plan},
    domain,
    model::{Binding, Invocation, Observation},
};
use rsigma_antalya_lo::RunIntent;
use rsigma_antalya_runner::{
    deployment::{Deployment, DeploymentConfig},
    execution::OwnedAttempt,
    output::MatchRun,
    source::SourceManifest,
};
use std::{
    future::Future,
    pin::Pin,
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use task::Provider as _;
#[path = "../output/lo_host.rs"]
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
    intent: RunIntent,
    run: MatchRun,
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
fn grant() -> AuthorizationContext {
    AuthorizationContext {
        receipt_id: "query-permit".into(),
        expected_principal: "team_dmz".into(),
    }
}

fn token(expires: u64) -> TestResult<String> {
    // Disposable fixture key stays in the inherited environment and token in
    // captured stdout. Neither is printed or written into task state.
    let code = r#"import base64,hashlib,hmac,json,os,sys,time
enc=lambda x:base64.urlsafe_b64encode(json.dumps(x,separators=(',',':')).encode()).rstrip(b'=')
body=b'.'.join((enc({'alg':'HS256','typ':'JWT'}),enc({'iss':'antalya-rs-fixture','aud':'antalya-rs','sub':'team_dmz','iat':int(time.time())-5,'exp':int(sys.argv[1])})))
sys.stdout.write((body+b'.'+base64.urlsafe_b64encode(hmac.new(os.environ['ANTALYA_TEST_SIGNING_KEY'].encode(),body,hashlib.sha256).digest()).rstrip(b'=')).decode())"#;
    let output = Command::new("python3")
        .args(["-c", code, &expires.to_string()])
        .output()?;
    if !output.status.success() {
        return Err(TestError::Fixture);
    }
    Ok(String::from_utf8(output.stdout)?)
}

pub(super) async fn qualify(
    reader: &AntalyaClient,
    endpoint: &Endpoint,
    source: &SourceManifest,
    yaml: &str,
) -> TestResult {
    for case in 0..8 {
        let time = now()?;
        let deployment = Deployment::compile(
            DeploymentConfig {
                tenant: "alice".into(),
                stream: "query-permit".into(),
                release: "v1".into(),
                rule_id: "49f487da-7466-4025-9ee0-55ac847e418c".into(),
                compiler: [7; 32],
                origin: 1_794_312_000_000_000,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: None,
            },
            yaml,
        )?;
        let interval = deployment
            .schedule()
            .due(1_794_312_000_000_000, 1_794_312_001_000_000)?
            .next()
            .ok_or(TestError::Fixture)??;
        let approved = deployment
            .prepare(source, interval)?
            .authorize(endpoint.clone(), grant())?;
        let run = MatchRun::new(&deployment, &approved, "query-permit", None)?;
        let mut runner = Runner::new(
            Config::new(
                endpoint.clone(),
                Credentials::bearer(&std::env::var("ANTALYA_TEST_DMZ_TOKEN")?)?,
            )
            .timeout(Duration::from_secs(20)),
            RunnerLimits::default(),
        )?;
        let id = runner.admit(approved)?;
        let receipt = if case == 1 {
            runner.prepare(id).await?
        } else {
            let profile = antalya_rs::JwtReceiverProfile::new(
                endpoint.clone(),
                "antalya-rs-fixture",
                "antalya-rs",
                "team_dmz",
                0,
            )?;
            runner
                .prepare_with_receiver(
                    id,
                    profile,
                    &token(time + if case == 2 { 120 } else { 30 })?,
                )
                .await?
        };
        let original = RunIntent::new(&run, &receipt, "fixture:descriptor")?;
        let mut args = original.arguments()?;
        if case == 3 {
            args["marker"] = serde_json::json!(uuid::Uuid::new_v4().to_string());
        }
        if case == 5 {
            args["descriptor_reference"] = serde_json::json!("fixture:replacement");
        }
        let supplied = RunIntent::restore(&args)?;
        let retained = if case == 3 {
            RunIntent::restore(&args)?
        } else {
            original
        };
        let mut binding = host::Provider.binding()?;
        binding.target.tenant = "alice".into();
        binding.target.subject = "events".into();
        let mut original_binding = binding.clone();
        if case == 7 {
            original_binding.id = "another-provider".into();
        }
        let mut spec = host::spec();
        spec.target = binding.target.clone();
        spec.created_at = time - 1;
        spec.expires_at = time + 300;
        spec.recovery_until = time + 600;
        spec.lease_ttl = 120;
        let root = std::env::temp_dir().join(format!("query-permit-{}", uuid::Uuid::new_v4()));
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
        let mut original = engine
            .snapshot()
            .jobs
            .first()
            .ok_or(TestError::Fixture)?
            .invocation
            .clone();
        if case == 6 {
            original.task = "another-task".into();
        }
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
        let prepared = engine.prepare_network_dispatch("query-permit", &claim, &Gate, now()?)?;
        if case == 4 {
            engine.withdraw("owner", None, now()?)?;
        }
        let flight = engine.with_admission_deadline(time + 60, |engine| {
            engine.emit_network_dispatch(prepared, &claim, &Gate, || Ok(now()?))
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
            owner.accept_completion(&reader.observe_terminal(&receipt).await?)?;
            let result = owner.take_verified()?;
            assert_eq!(result.rows(), 2);
            let mut cursor = engine.provider().run.decode(&result, &receipt)?;
            assert!(cursor.next_draft()?.is_some());
            assert!(cursor.next_draft()?.is_some());
            assert!(cursor.next_draft()?.is_none());
            drop(result);
        } else {
            assert!(
                flight.is_err(),
                "case {case} must refuse before data emission"
            );
        }
        drop(engine);
        assert_eq!(runner.buffered_bytes(), 0);
        assert_eq!(runner.occupied_slots(), 0);
        assert_eq!(
            reader
                .execute_command(query("SYSTEM FLUSH LOGS".into())?)
                .await?
                .outcome,
            Outcome::Succeeded
        );
        let input =
            query("SELECT count() AS n FROM system.query_log WHERE query_id={id:String}".into())?
                .parameter(
                "id",
                antalya_rs::Parameter::String(receipt.query_id().into()),
            )?;
        let mut audit = reader
            .fetch_authorized_arrow(AuthorizedRequest::new(
                input,
                endpoint.clone(),
                Format::ArrowStream,
                grant(),
            )?)
            .await?;
        let mut rows = None;
        while let Some(batch) = audit.next_batch().await? {
            let counts = batch
                .column_by_name("n")
                .and_then(|a| a.as_any().downcast_ref::<arrow_array::UInt64Array>())
                .ok_or(TestError::Fixture)?;
            for n in counts.iter() {
                if rows.is_some() {
                    return Err(TestError::Fixture);
                }
                rows = n;
            }
        }
        assert_eq!(audit.outcome(), Outcome::Succeeded);
        let rows = rows.ok_or(TestError::Fixture)?;
        if case == 0 {
            assert!(rows >= 2);
        } else {
            assert_eq!(rows, 0, "case {case} emitted data");
        }
    }
    Ok(())
}
