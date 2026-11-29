use super::*;
use antalya_rs::{Endpoint, RecoveryReceipt};
use rsigma_antalya_runner::lo::{Error, SourceIntent, SourceOperation};
#[path = "../output/lo_host.rs"]
mod host;
use lo_tasks::domain_task::{self as task, domain, model::*};

// Test-only acceptance to exercise LO's serialized retained transitions. This
// does not perform or prove a remote copy; the pinned engine fixture covers that
// separate boundary. Release dispatch is deliberately unavailable here.
struct AcceptedCopy;
impl task::Provider for AcceptedCopy {
    fn binding(&self) -> domain::Result<Binding> {
        let mut binding = host::Provider.binding()?;
        binding.id = "source-intake-fixture".into();
        Ok(binding)
    }
    fn version(&self) -> Option<u64> {
        None
    }
    fn advance_fence(&mut self, _: u64) -> domain::Result<()> {
        Ok(())
    }
    fn dispatch(
        &mut self,
        invocation: &Invocation,
        _: u64,
        _: u64,
        _: u64,
        _: Option<u64>,
    ) -> domain::Result<Observation> {
        if invocation.operation != SourceOperation::Copy.name() {
            return Err(domain::error("fixture cannot dispatch release"));
        }
        Ok(Observation::Confirmed(Box::new(Receipt {
            invocation: invocation.clone(),
            version: None,
            detail: serde_json::json!({"fixture":"simulated-copy-acceptance"}),
        })))
    }
    fn observe(&mut self, _: &Invocation, _: u64) -> domain::Result<Observation> {
        Err(domain::error("fixture cannot observe"))
    }
    fn cancel(&mut self, _: &Invocation, _: u64, _: u64) -> domain::Result<Observation> {
        Err(domain::error("fixture cannot cancel"))
    }
}
type SourceEngine = host::Engine<AcceptedCopy>;

fn receipt(
    plan: &HotCopyPlan,
    operation: SourceOperation,
    marker: u128,
) -> Result<RecoveryReceipt, TestError> {
    Ok(RecoveryReceipt::restore(
        Endpoint::parse("http://127.0.0.1:8123")?,
        match operation {
            SourceOperation::Copy => plan.query_id(),
            SourceOperation::Release => plan.release_query_id(),
        },
        Uuid::from_u128(marker).to_string(),
        "source-worker".into(),
    )?)
}
fn intent(
    plan: &HotCopyPlan,
    operation: SourceOperation,
    marker: u128,
) -> Result<SourceIntent, TestError> {
    Ok(SourceIntent::new(
        plan,
        "windows",
        "hot-primary",
        operation,
        &receipt(plan, operation, marker)?,
        "antalya:source-plan/1",
    )?)
}
fn retained(result: Result<(), Error>, phase: &str) -> Result<(), TestError> {
    if let Err(error) = &result {
        let mut source = std::error::Error::source(error);
        while let Some(cause) = source {
            eprintln!("{phase}: {cause}");
            source = cause.source();
        }
    }
    Ok(result?)
}

#[test]
fn source_intent_roundtrip_preserves_plan_scope_and_original_receipt() -> Result<(), TestError> {
    let plan = plan(&deployment("tenant-a")?, Uuid::from_u128(2))?;
    for operation in [SourceOperation::Copy, SourceOperation::Release] {
        let original = intent(&plan, operation, 1)?;
        let arguments = original.arguments()?;
        assert!(serde_json::to_vec(&arguments)?.len() <= 2048);
        let restored = SourceIntent::restore(&arguments)?;
        restored.validate(&plan, "windows", "hot-primary")?;
        assert_eq!(restored.intent_id()?, original.intent_id()?);
        assert!(lo_tasks::domain_task::validation::label(
            &restored.intent_id()?
        ));
        assert_eq!(restored.operation(), operation);
        assert_eq!(
            restored.plan_digest(),
            <[u8; 32]>::from(Sha256::digest(plan.encode()?))
        );
        let saved = restored.recovery_receipt()?;
        assert_eq!(saved.marker(), Uuid::from_u128(1).to_string());
        assert_eq!(saved.principal(), "source-worker");
        assert!(matches!(
            restored.validate(&plan, "other", "hot-primary"),
            Err(Error::Conflict)
        ));
        assert!(matches!(
            restored.validate(&plan, "windows", "other"),
            Err(Error::Conflict)
        ));
        let mut changed = arguments;
        changed["version"] = serde_json::json!(2);
        assert!(SourceIntent::restore(&changed).is_err());
        changed["version"] = serde_json::json!(1);
        changed["plan_reference"] = serde_json::json!("x".repeat(2049));
        assert!(matches!(SourceIntent::restore(&changed), Err(Error::Limit)));
    }
    assert_ne!(
        intent(&plan, SourceOperation::Copy, 1)?.intent_id()?,
        intent(&plan, SourceOperation::Release, 1)?.intent_id()?
    );
    Ok(())
}

#[test]
fn source_intake_refuses_unbounded_shape_and_preserves_typed_causes() -> Result<(), TestError> {
    let plan = plan(&deployment("tenant-a")?, Uuid::from_u128(2))?;
    let original = intent(&plan, SourceOperation::Copy, 1)?.arguments()?;
    for (field, value) in [
        ("source_slot", serde_json::json!({"nested": ["unexpected"]})),
        ("plan_digest", serde_json::json!(vec![256; 32])),
        ("unknown", serde_json::json!(true)),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert!(matches!(
            SourceIntent::restore(&changed),
            Err(Error::Record)
        ));
    }
    let mut changed = original.clone();
    changed["principal"] = serde_json::json!("p".repeat(1024));
    changed["plan_reference"] = serde_json::json!("\\".repeat(256));
    changed["dataset"] = serde_json::json!("\\".repeat(128));
    // Every individual field fits, but escaped serialized bytes exceed intake.
    assert!(serde_json::to_vec(&changed)?.len() > 2048);
    match SourceIntent::restore(&changed) {
        Err(Error::Limit) => {}
        Err(error) => return Err(error.into()),
        Ok(_) => return Err(TestError::Fixture),
    }
    let mut changed = original;
    changed["marker"] = serde_json::json!("x".repeat(36));
    let error = match SourceIntent::restore(&changed) {
        Err(error) => error,
        Ok(_) => return Err(TestError::Fixture),
    };
    assert!(matches!(error, Error::Uuid(_)));
    assert!(std::error::Error::source(&error).is_some());
    assert!(matches!(
        SourceIntent::new(
            &plan,
            "windows",
            "hot-primary",
            SourceOperation::Release,
            &receipt(&plan, SourceOperation::Copy, 1)?,
            "antalya:source-plan/1",
        ),
        Err(Error::Conflict)
    ));
    Ok(())
}

#[test]
fn original_source_intent_survives_lo_reopen_and_rejects_new_copy_on_retry() -> Result<(), TestError>
{
    let deployment = deployment("tenant-a")?;
    let logical = Uuid::from_u128(2);
    let original_plan = plan(&deployment, logical)?;
    let original = intent(&original_plan, SourceOperation::Copy, 1)?;
    let root = std::env::temp_dir().join(format!("rsigma-source-intent-{}", Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let state = root.join("task");
    let witness = root.join("witness");
    let mut spec = host::spec();
    spec.operations = vec![
        SourceOperation::Copy.name().into(),
        SourceOperation::Release.name().into(),
    ];
    spec.goal_alternatives = vec![spec.operations.clone()];
    spec.max_effects = 2;
    let mut engine =
        SourceEngine::create(&state, &witness, spec, host::Profile, AcceptedCopy, "owner")?;
    let pin = engine.pin();
    engine.admit_evidence("collector", host::evidence(), 1001)?;
    let claim = engine.claim("worker", 1002)?;
    // Retaining a release obligation must still refer to its original acquisition.
    let release = intent(&original_plan, SourceOperation::Release, 2)?;
    assert!(matches!(
        release.retain(&mut engine, &claim, 1003),
        Err(Error::OriginalSource)
    ));
    retained(
        original.retain(&mut engine, &claim, 1003),
        "initial copy intake",
    )?;
    let saved_plan = original_plan.encode()?;
    drop(engine);
    let mut engine = SourceEngine::open(&state, &witness, &pin, host::Profile, AcceptedCopy)?;
    let mut evidence = host::evidence();
    evidence.revision = 2;
    evidence.supersedes_revision = Some(1);
    engine.admit_evidence("collector", evidence, 1004)?;
    retained(
        original.retain(&mut engine, &claim, 1005),
        "duplicate copy intake",
    )?;
    let original_job = engine.snapshot().jobs.first().ok_or(TestError::Fixture)?;
    assert_eq!(original_job.invocation.evidence_revision, 1);
    let restored = SourceIntent::restore(&original_job.invocation.arguments)?;
    let restored_plan =
        HotCopyPlan::restore(&saved_plan, restored.plan_digest(), &deployment, logical)?;
    restored.validate(&restored_plan, "windows", "hot-primary")?;
    assert_eq!(
        restored.recovery_receipt()?.marker(),
        Uuid::from_u128(1).to_string()
    );
    let replacement = plan(&deployment, logical)?;
    let changed = intent(&replacement, SourceOperation::Copy, 3)?;
    assert_eq!(changed.intent_id()?, original.intent_id()?);
    assert!(matches!(
        changed.retain(&mut engine, &claim, 1006),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        intent(&original_plan, SourceOperation::Copy, 4)?.retain(&mut engine, &claim, 1006),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        intent(&replacement, SourceOperation::Release, 5)?.retain(&mut engine, &claim, 1006),
        Err(Error::Conflict)
    ));
    // The original acquisition is still unresolved: LO must refuse a second
    // serialized effect even though the adapter's plan-link check succeeds.
    assert!(matches!(
        release.retain(&mut engine, &claim, 1006),
        Err(Error::Engine(_))
    ));
    assert_eq!(engine.snapshot().jobs.len(), 1);
    assert!(
        engine
            .snapshot()
            .jobs
            .iter()
            .all(|j| !task::history::attempted(j))
    );
    assert_eq!(
        engine.dispatch_initiated(&original.intent_id()?, &claim, 1007, 0, domain::Fault::None)?,
        Outcome::Confirmed
    );
    retained(release.retain(&mut engine, &claim, 1008), "release intake")?;
    assert_eq!(engine.snapshot().jobs.len(), 2);
    assert!(
        engine
            .snapshot()
            .jobs
            .iter()
            .filter(|j| j.invocation.operation == SourceOperation::Release.name())
            .all(|j| !lo_tasks::domain_task::history::attempted(j))
    );
    engine.withdraw("owner", None, 1009)?;
    assert!(matches!(
        release.retain(&mut engine, &claim, 1010),
        Err(Error::Engine(_))
    ));
    Ok(())
}

#[test]
fn projected_source_reopens_with_its_original_selection_reference() -> Result<(), TestError> {
    let deployment = deployment("tenant-a")?;
    let logical = Uuid::from_u128(2);
    // Select this test host's existing tenant/dataset, without weakening its
    // fixed target/provider binding to accept an unrelated source.
    let mut descriptor: serde_json::Value =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-scalar/descriptor.json"))?;
    descriptor["dataset"] = serde_json::json!("windows");
    let descriptor = serde_json::to_vec(&descriptor)?;
    let selection = |path: &[&str]| {
        rsigma_antalya_runner::source::ecspect::Projection::compile(
            &descriptor,
            Sha256::digest(&descriptor).into(),
            &[rsigma_antalya_runner::source::ecspect::Field { path, name: "E" }],
        )
    };
    let selected = selection(&["user", "name"])?;
    let plan = super::projection::projected_plan(&deployment, logical, &selected)?;
    let original = SourceIntent::new(
        &plan,
        "windows",
        "hot-primary",
        SourceOperation::Copy,
        &receipt(&plan, SourceOperation::Copy, 1)?,
        "evidence:projected-plan/1",
    )?;
    let root = std::env::temp_dir().join(format!("rsigma-projected-source-{}", Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let state = root.join("task");
    let witness = root.join("witness");
    let mut spec = host::spec();
    spec.operations = vec![SourceOperation::Copy.name().into()];
    spec.goal_alternatives = vec![spec.operations.clone()];
    let mut engine =
        SourceEngine::create(&state, &witness, spec, host::Profile, AcceptedCopy, "owner")?;
    let pin = engine.pin();
    engine.admit_evidence("collector", host::evidence(), 1001)?;
    let claim = engine.claim("worker", 1002)?;
    original.retain(&mut engine, &claim, 1003)?;
    let bytes = plan.encode()?;
    drop(engine);
    let mut reopened = SourceEngine::open(&state, &witness, &pin, host::Profile, AcceptedCopy)?;
    let job = reopened.snapshot().jobs.first().ok_or(TestError::Fixture)?;
    let retained = SourceIntent::restore(&job.invocation.arguments)?;
    let restored = HotCopyPlan::restore(&bytes, retained.plan_digest(), &deployment, logical)?;
    assert_eq!(
        restored.projection_reference(),
        Some("evidence:ecspect-selection/1")
    );
    assert_eq!(
        restored.copy_sql_projected(&selected)?,
        plan.copy_sql_projected(&selected)?
    );
    let different = selection(&["user", "id"])?;
    assert!(matches!(
        restored.copy_sql_projected(&different),
        Err(HotCopyError::Mismatch)
    ));
    let new_plan = super::projection::projected_plan(&deployment, logical, &different)?;
    let changed = SourceIntent::new(
        &new_plan,
        "windows",
        "hot-primary",
        SourceOperation::Copy,
        &receipt(&new_plan, SourceOperation::Copy, 1)?,
        "evidence:projected-plan/2",
    )?;
    assert_eq!(original.intent_id()?, changed.intent_id()?);
    assert!(matches!(
        changed.retain(&mut reopened, &claim, 1004),
        Err(Error::Conflict)
    ));
    Ok(())
}
