use super::*;
use lo_tasks::domain_task::{self as task, domain, model::*};
use rsigma_antalya_runner::lo::{Error as IntakeError, SnapshotIntent};
#[path = "../output/lo_host.rs"]
pub(super) mod host;

fn intent(plan: &SnapshotPlan, change: Change) -> Result<SnapshotIntent, Error> {
    Ok(SnapshotIntent::new(
        plan,
        "windows",
        "iceberg-primary",
        change,
        "antalya:source-plan/iceberg/1",
    )?)
}

#[test]
fn snapshot_intent_restores_original_plan_and_conditional_body() -> Result<(), Error> {
    let deployment = deployment("tenant-a")?;
    let catalogs = catalogs("http://127.0.0.1:1/v1/tables/events", "secret")?;
    let plan = plan(&deployment, &catalogs)?;
    let saved = plan.encode()?;
    for change in [Change::Acquire, Change::Release] {
        let original = intent(&plan, change)?;
        let arguments = original.arguments()?;
        assert!(serde_json::to_vec(&arguments)?.len() <= 2048);
        let restored = SnapshotIntent::restore(&arguments)?;
        assert_eq!(restored.change(), change);
        assert_eq!(restored.intent_id()?, original.intent_id()?);
        assert_eq!(restored.plan_reference(), "antalya:source-plan/iceberg/1");
        assert_eq!(
            restored.plan_digest(),
            <[u8; 32]>::from(Sha256::digest(&saved))
        );
        assert!(task::validation::label(&restored.intent_id()?));
        let recovered = SnapshotPlan::restore(
            &saved,
            restored.plan_digest(),
            &deployment,
            Uuid::from_u128(2),
        )?;
        restored.validate(&recovered, "windows", "iceberg-primary")?;
        assert_eq!(recovered.tag(), plan.tag());
        let recovered_request = recovered.prepare_change(&catalogs, change)?;
        let original_request = plan.prepare_change(&catalogs, change)?;
        assert_eq!(body(&recovered_request)?, body(&original_request)?);
        for (dataset, slot) in [("other", "iceberg-primary"), ("windows", "other")] {
            assert!(matches!(
                restored.validate(&recovered, dataset, slot),
                Err(IntakeError::Conflict)
            ));
        }
    }
    assert_ne!(
        intent(&plan, Change::Acquire)?.intent_id()?,
        intent(&plan, Change::Release)?.intent_id()?
    );
    Ok(())
}

#[test]
fn snapshot_intake_checks_flat_shape_limits_and_typed_causes() -> Result<(), Error> {
    let catalogs = catalogs("http://127.0.0.1:1/v1/tables/events", "secret")?;
    let plan = plan(&deployment("tenant-a")?, &catalogs)?;
    let original = intent(&plan, Change::Acquire)?.arguments()?;
    for (field, value) in [
        ("source_slot", serde_json::json!({"nested":["unexpected"]})),
        ("plan_digest", serde_json::json!(vec![256; 32])),
        ("version", serde_json::json!(2)),
        ("unknown", serde_json::json!(true)),
        ("logical_run", serde_json::json!(Uuid::nil())),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        assert!(matches!(
            SnapshotIntent::restore(&changed),
            Err(IntakeError::Record)
        ));
    }
    let mut changed = original.clone();
    changed["plan_reference"] = serde_json::json!("x".repeat(257));
    assert!(matches!(
        SnapshotIntent::restore(&changed),
        Err(IntakeError::Limit)
    ));
    changed = original;
    changed["change"] = serde_json::json!("sensitive-invalid-operation");
    let error = SnapshotIntent::restore(&changed)
        .err()
        .ok_or(Error::Fixture)?;
    assert!(matches!(error, IntakeError::Json(_)));
    assert!(std::error::Error::source(&error).is_some());
    assert!(!format!("{error:?}").contains("sensitive-invalid-operation"));
    Ok(())
}

// Test-only acceptance, using LO's original retained transitions. No catalog
// request is sent, and this provider cannot dispatch release or prove retention.
struct AcceptedSnapshot;
impl task::Provider for AcceptedSnapshot {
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
        invocation: &Invocation,
        _: u64,
        _: u64,
        _: u64,
        _: Option<u64>,
    ) -> domain::Result<Observation> {
        if invocation.operation != "antalya.snapshot.acquire" {
            return Err(domain::error("fixture cannot dispatch release"));
        }
        Ok(Observation::Confirmed(Box::new(Receipt {
            invocation: invocation.clone(),
            version: None,
            detail: serde_json::json!({"fixture":"simulated-snapshot-acceptance"}),
        })))
    }
    fn observe(&mut self, _: &Invocation, _: u64) -> domain::Result<Observation> {
        Err(domain::error("fixture cannot observe"))
    }
    fn cancel(&mut self, _: &Invocation, _: u64, _: u64) -> domain::Result<Observation> {
        Err(domain::error("fixture cannot cancel"))
    }
}

#[test]
fn original_snapshot_intent_survives_lo_reopen_without_selecting_current_head() -> Result<(), Error>
{
    type Engine = host::Engine<AcceptedSnapshot>;
    let deployment = deployment("tenant-a")?;
    let catalogs = catalogs("http://127.0.0.1:1/v1/tables/events", "secret")?;
    let original_plan = plan(&deployment, &catalogs)?;
    let original = intent(&original_plan, Change::Acquire)?;
    let release = intent(&original_plan, Change::Release)?;
    let root = std::env::temp_dir().join(format!("rsigma-snapshot-intent-{}", Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let state = root.join("task");
    let witness = root.join("witness");
    let mut spec = host::spec();
    spec.operations = vec![
        original.operation_name().into(),
        release.operation_name().into(),
    ];
    spec.goal_alternatives = vec![spec.operations.clone()];
    spec.max_effects = 2;
    let mut engine = Engine::create(
        &state,
        &witness,
        spec,
        host::Profile,
        AcceptedSnapshot,
        "owner",
    )?;
    let pin = engine.pin();
    engine.admit_evidence("collector", host::evidence(), 1001)?;
    let claim = engine.claim("worker", 1002)?;
    assert!(matches!(
        release.retain(&mut engine, &claim, 1003),
        Err(IntakeError::OriginalSource)
    ));
    original.retain(&mut engine, &claim, 1003)?;
    let bytes = original_plan.encode()?;
    drop(engine);
    let mut engine = Engine::open(&state, &witness, &pin, host::Profile, AcceptedSnapshot)?;
    let mut evidence = host::evidence();
    evidence.revision = 2;
    evidence.supersedes_revision = Some(1);
    engine.admit_evidence("collector", evidence, 1004)?;
    original.retain(&mut engine, &claim, 1005)?;
    let job = engine.snapshot().jobs.first().ok_or(Error::Fixture)?;
    assert_eq!(job.invocation.evidence_revision, 1);
    let restored = SnapshotIntent::restore(&job.invocation.arguments)?;
    let recovered = SnapshotPlan::restore(
        &bytes,
        restored.plan_digest(),
        &deployment,
        Uuid::from_u128(2),
    )?;
    restored.validate(&recovered, "windows", "iceberg-primary")?;
    assert_eq!(recovered.tag(), original_plan.tag());
    // Both a new reference and a changed head on the original reference must
    // conflict under the stable logical intent, rather than create another job.
    let replacement = plan(&deployment, &catalogs)?;
    let mut changed: serde_json::Value = serde_json::from_slice(&bytes)?;
    changed["input"]["snapshot_id"] = serde_json::json!(43);
    let changed = serde_json::to_vec(&changed)?;
    let new_head = SnapshotPlan::restore(
        &changed,
        Sha256::digest(&changed).into(),
        &deployment,
        Uuid::from_u128(2),
    )?;
    let mut changed: serde_json::Value = serde_json::from_slice(&bytes)?;
    changed["catalog_url"] = serde_json::json!("http://127.0.0.1:1/v1/tables/replacement");
    let changed = serde_json::to_vec(&changed)?;
    let new_route = SnapshotPlan::restore(
        &changed,
        Sha256::digest(&changed).into(),
        &deployment,
        Uuid::from_u128(2),
    )?;
    for changed_plan in [&replacement, &new_head, &new_route] {
        let changed = intent(changed_plan, Change::Acquire)?;
        assert_eq!(changed.intent_id()?, original.intent_id()?);
        assert!(matches!(
            changed.retain(&mut engine, &claim, 1006),
            Err(IntakeError::Conflict)
        ));
        assert!(matches!(
            intent(changed_plan, Change::Release)?.retain(&mut engine, &claim, 1006),
            Err(IntakeError::Conflict)
        ));
    }
    let changed_reference = SnapshotIntent::new(
        &original_plan,
        "windows",
        "iceberg-primary",
        Change::Acquire,
        "antalya:source-plan/replacement",
    )?;
    assert!(matches!(
        changed_reference.retain(&mut engine, &claim, 1006),
        Err(IntakeError::Conflict)
    ));
    let changed_dataset = SnapshotIntent::new(
        &original_plan,
        "other",
        "iceberg-primary",
        Change::Acquire,
        original.plan_reference(),
    )?;
    assert!(matches!(
        changed_dataset.retain(&mut engine, &claim, 1006),
        Err(IntakeError::Conflict)
    ));
    assert!(matches!(
        release.retain(&mut engine, &claim, 1006),
        Err(IntakeError::Engine(_))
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
    release.retain(&mut engine, &claim, 1008)?;
    assert_eq!(engine.snapshot().jobs.len(), 2);
    assert!(
        engine
            .snapshot()
            .jobs
            .iter()
            .filter(|j| j.invocation.operation == release.operation_name())
            .all(|j| !task::history::attempted(j))
    );
    engine.withdraw("owner", None, 1009)?;
    assert!(matches!(
        release.retain(&mut engine, &claim, 1010),
        Err(IntakeError::Engine(_))
    ));
    Ok(())
}
