use super::*;
use antalya_rs::RecoveryReceipt;
use rsigma_antalya_runner::lo::{Error, RunIntent};
#[path = "lo_host.rs"]
mod host;

#[test]
fn query_intake_refuses_nested_wire_fields_before_recursive_processing() -> Result<(), TestError> {
    let (deployment, approved) = prepare("tenant-a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "lo-flat-1", None)?;
    let receipt = RecoveryReceipt::restore(
        Endpoint::parse("http://localhost:8123")?,
        approved.query_id().into(),
        uuid::Uuid::from_u128(1).to_string(),
        "reader".into(),
    )?;
    let original = RunIntent::new(&run, &receipt, "antalya:descriptor/1")?.arguments()?;
    let mut nested = serde_json::json!("invalid-nesting");
    for _ in 0..64 {
        nested = serde_json::Value::Array(vec![nested]);
    }
    for (field, value) in [
        ("endpoint", nested),
        (
            "descriptor_digest",
            serde_json::json!([{"nested":"invalid"}]),
        ),
        ("unknown", serde_json::json!(true)),
    ] {
        let mut arguments = original.clone();
        arguments[field] = value;
        let result = RunIntent::restore(&arguments);
        assert!(
            matches!(result, Err(Error::Record)),
            "expected flat-shape refusal"
        );
    }
    let mut oversized = original.clone();
    oversized["principal"] = serde_json::json!("p".repeat(2049));
    assert!(matches!(RunIntent::restore(&oversized), Err(Error::Limit)));
    let mut malformed_receipt = original;
    malformed_receipt["marker"] = serde_json::json!("invalid-marker");
    let error = RunIntent::restore(&malformed_receipt)
        .err()
        .ok_or(TestError::Missing)?;
    assert!(matches!(error, Error::Client(_)));
    assert!(std::error::Error::source(&error).is_some());
    Ok(())
}

#[test]
fn compact_original_intent_roundtrips_and_refuses_attempt_substitution() -> Result<(), TestError> {
    let (deployment, approved) = prepare("tenant-a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "lo-run-1", None)?;
    let receipt = RecoveryReceipt::restore(
        Endpoint::parse("http://localhost:8123")?,
        approved.query_id().into(),
        uuid::Uuid::from_u128(1).to_string(),
        "reader".into(),
    )?;
    let intent = RunIntent::new(&run, &receipt, "antalya:descriptor/1")?;
    let arguments = intent.arguments()?;
    assert!(serde_json::to_vec(&arguments)?.len() <= 2048);
    let descriptor_hash: [u8; 32] = Sha256::digest(serde_json::to_vec(&run.descriptor())?).into();
    assert_eq!(
        arguments["descriptor_digest"],
        serde_json::to_value(descriptor_hash)?
    );
    let restored = RunIntent::restore(&arguments)?;
    restored.validate(&run)?;
    let original = restored.recovery_receipt()?;
    assert_eq!(original.query_id(), receipt.query_id());
    assert_eq!(original.marker(), receipt.marker());
    assert_eq!(original.endpoint(), receipt.endpoint());
    assert_eq!(original.principal(), receipt.principal());
    let (_, other_query) = prepare("tenant-a", "windows")?;
    let other_run = MatchRun::new(&deployment, &other_query, "lo-run-1", None)?;
    assert!(matches!(
        restored.validate(&other_run),
        Err(Error::Conflict)
    ));
    let mut changed = arguments;
    changed["version"] = serde_json::json!(2);
    assert!(matches!(RunIntent::restore(&changed), Err(Error::Record)));
    // Public serde decoding must not bypass validation at the LO boundary.
    let unchecked: RunIntent = serde_json::from_value(changed.clone())?;
    assert!(matches!(unchecked.arguments(), Err(Error::Record)));
    changed["version"] = serde_json::json!(1);
    changed["descriptor_reference"] = serde_json::json!("x".repeat(2049));
    assert!(matches!(RunIntent::restore(&changed), Err(Error::Limit)));
    Ok(())
}

#[test]
fn lo_retains_original_receipt_across_reopen_without_dispatch() -> Result<(), TestError> {
    let (deployment, approved) = prepare("tenant-a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "lo-run-1", None)?;
    let receipt = RecoveryReceipt::restore(
        Endpoint::parse("http://localhost:8123")?,
        approved.query_id().into(),
        uuid::Uuid::from_u128(1).to_string(),
        "reader".into(),
    )?;
    let intent = RunIntent::new(&run, &receipt, "antalya:descriptor/1")?;
    let root = std::env::temp_dir().join(format!("rsigma-lo-intent-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root)?;
    let state = root.join("task");
    let witness = root.join("witness");
    let mut engine = host::Engine::create(
        &state,
        &witness,
        host::spec(),
        host::Profile,
        host::Provider,
        "owner",
    )?;
    let pin = engine.pin();
    engine.admit_evidence("collector", host::evidence(), 1001)?;
    let claim = engine.claim("worker", 1002)?;
    intent.retain(&mut engine, &claim, 1003)?;
    assert_eq!(engine.snapshot().jobs.len(), 1);
    assert!(!lo_tasks::domain_task::history::attempted(
        &engine.snapshot().jobs[0]
    ));
    drop(engine);
    let mut engine = host::Engine::open(&state, &witness, &pin, host::Profile, host::Provider)?;
    let mut fresh_evidence = host::evidence();
    fresh_evidence.revision = 2;
    fresh_evidence.supersedes_revision = Some(1);
    engine.admit_evidence("collector", fresh_evidence, 1004)?;
    intent.retain(&mut engine, &claim, 1005)?;
    assert_eq!(engine.snapshot().jobs.len(), 1);
    assert_eq!(engine.snapshot().jobs[0].invocation.evidence_revision, 1);
    let restored = RunIntent::restore(&engine.snapshot().jobs[0].invocation.arguments)?;
    assert_eq!(restored.recovery_receipt()?.marker(), receipt.marker());
    let changed = RecoveryReceipt::restore(
        Endpoint::parse(receipt.endpoint())?,
        receipt.query_id().into(),
        uuid::Uuid::from_u128(2).to_string(),
        "reader".into(),
    )?;
    let changed = RunIntent::new(&run, &changed, "antalya:descriptor/1")?;
    assert!(matches!(
        changed.retain(&mut engine, &claim, 1006),
        Err(Error::Conflict)
    ));
    assert_eq!(engine.snapshot().jobs.len(), 1);
    assert!(!lo_tasks::domain_task::history::attempted(
        &engine.snapshot().jobs[0]
    ));
    engine.withdraw("owner", None, 1007)?;
    let error = intent.retain(&mut engine, &claim, 1008);
    match error {
        Err(error @ Error::Engine(_)) => {
            assert!(std::error::Error::source(&error).is_some());
        }
        _ => return Err(TestError::Missing),
    }
    assert_eq!(engine.snapshot().jobs.len(), 1);
    // Preserve the exact LO journal and witness as reproduction evidence.
    Ok(())
}
