#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Endpoint};
use rsigma_antalya_runner::alerts::{CorrelationAnchor, HitIdentity};
use rsigma_antalya_runner::{
    ApprovedSelect,
    deployment::{Deployment, DeploymentConfig, DeploymentError},
    output::{ContractBinding, EvidenceKind, EvidenceRef, EvidenceScope, MatchRun, OutputError},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
#[cfg(feature = "lo-test")]
#[path = "output/lo.rs"]
mod lo;

const RULE: &str = "title: output\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[cfg(feature = "lo-test")]
    #[error("LO engine failed")]
    Engine(#[from] lo_tasks::domain_task::domain::Error),
    #[error("fixture I/O failed")]
    Io(#[from] std::io::Error),
    #[cfg(feature = "lo-test")]
    #[error("LO run binding failed")]
    Lo(#[from] rsigma_antalya_lo::Error),
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("missing interval")]
    Missing,
}

fn prepare(tenant: &str, dataset: &str) -> Result<(Deployment, ApprovedSelect), TestError> {
    prepare_rule(tenant, dataset, RULE)
}
fn prepare_rule(
    tenant: &str,
    dataset: &str,
    yaml: &str,
) -> Result<(Deployment, ApprovedSelect), TestError> {
    let deployment = Deployment::compile(
        DeploymentConfig {
            tenant: tenant.into(),
            stream: "output-v1".into(),
            release: "v1".into(),
            rule_id: "49f487da-7466-4025-9ee0-55ac847e418c".into(),
            compiler: [7; 32],
            origin: 0,
            cadence: 100,
            allowed_lateness: 0,
            page_limit: 1,
            session_history: None,
        },
        yaml,
    )?;
    let source = SourceManifest::new(
        dataset.into(),
        tenant.into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "sealed".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("event_id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("E".into(), "String".into()),
            ],
        )?],
    )?;
    let interval = deployment
        .schedule()
        .due(0, 100)?
        .next()
        .ok_or(TestError::Missing)??;
    let approved = deployment.prepare(&source, interval)?.authorize(
        Endpoint::parse("http://localhost:8123")?,
        AuthorizationContext {
            receipt_id: "host-grant".into(),
            expected_principal: "reader".into(),
        },
    )?;
    Ok((deployment, approved))
}

#[test]
fn run_descriptor_pins_content_sources_contracts_and_logical_identity() -> Result<(), TestError> {
    let (deployment, approved) = prepare("tenant-a", "windows")?;
    let run = MatchRun::new(
        &deployment,
        &approved,
        "lo-run-1",
        Some(ContractBinding {
            data_contract: [1; 32],
            mapping: [2; 32],
        }),
    )?;
    let binding = run.dispatch_binding().ok_or(TestError::Missing)?;
    assert_eq!(binding.logical_run, "lo-run-1");
    assert_eq!(binding.tenant, "tenant-a");
    assert_eq!(binding.dataset, "windows");
    assert_eq!(binding.query_id, approved.query_id());
    assert_eq!(binding.principal, "reader");
    let descriptor = serde_json::to_value(run.descriptor())?;
    assert_eq!(descriptor["version"], 1);
    assert_eq!(descriptor["logical_run"], "lo-run-1");
    assert_eq!(descriptor["tenant"], "tenant-a");
    assert_eq!(descriptor["dataset"], "windows");
    assert_eq!(descriptor["deployment_revision"], deployment.revision());
    let digest: [u8; 32] = Sha256::digest(RULE.as_bytes()).into();
    assert_eq!(
        descriptor["rule_bundle_digest"],
        serde_json::to_value(digest)?
    );
    assert_eq!(
        descriptor["source_manifest"],
        approved
            .source_manifest()
            .ok_or(TestError::Missing)?
            .clone()
    );
    assert_eq!(descriptor["evaluation_time_micros"], 99);
    assert_eq!(
        descriptor["contracts"]["mapping"],
        serde_json::to_value([2u8; 32])?
    );
    // A fresh transport attempt does not change the original logical descriptor.
    let (same_deployment, retry) = prepare("tenant-a", "windows")?;
    assert_ne!(approved.query_id(), retry.query_id());
    assert_eq!(
        descriptor,
        serde_json::to_value(
            MatchRun::new(
                &same_deployment,
                &retry,
                "lo-run-1",
                Some(ContractBinding {
                    data_contract: [1; 32],
                    mapping: [2; 32]
                })
            )?
            .descriptor()
        )?
    );
    Ok(())
}

#[test]
fn output_context_rejects_mixed_deployment_and_unbounded_identity() -> Result<(), TestError> {
    let (deployment, approved) = prepare("tenant-a", "windows")?;
    let (other, _) = prepare("tenant-b", "windows")?;
    assert!(matches!(
        MatchRun::new(&other, &approved, "lo-run-1", None),
        Err(OutputError::Context)
    ));
    for id in ["".to_owned(), "a\nb".to_owned(), "x".repeat(1025)] {
        assert!(matches!(
            MatchRun::new(&deployment, &approved, &id, None),
            Err(OutputError::Context)
        ));
    }
    let boundary = "x".repeat(1024);
    let _ = MatchRun::new(&deployment, &approved, &boundary, None)?;
    Ok(())
}

#[test]
fn occurrence_identity_uses_rule_content_dataset_and_event_identity() -> Result<(), TestError> {
    let (deployment, approved) = prepare("a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "run-1", None)?;
    let event = |id: &str| HitIdentity::Detection {
        event_id: id.into(),
    };
    let first = run.occurrence_id(&event("event-1"))?;
    // Payload equality cannot collapse two independently identified events.
    assert_ne!(first, run.occurrence_id(&event("event-2"))?);
    let (same, retry) = prepare("a", "windows")?;
    assert_eq!(
        first,
        MatchRun::new(&same, &retry, "run-1", None)?.occurrence_id(&event("event-1"))?
    );
    assert_eq!(
        first,
        MatchRun::new(&deployment, &approved, "run-2", None)?.occurrence_id(&event("event-1"))?
    );
    let (changed, query) = prepare_rule("a", "windows", &RULE.replace("E: a", "E: b"))?;
    assert_ne!(
        first,
        MatchRun::new(&changed, &query, "run-1", None)?.occurrence_id(&event("event-1"))?
    );
    for (tenant, dataset) in [("b", "windows"), ("a", "linux")] {
        let (d, a) = prepare(tenant, dataset)?;
        assert_ne!(
            first,
            MatchRun::new(&d, &a, "run-1", None)?.occurrence_id(&event("event-1"))?
        );
    }
    assert!(matches!(
        run.occurrence_id(&event("")),
        Err(OutputError::Identity)
    ));
    assert!(matches!(
        run.occurrence_id(&event(&"x".repeat(1025))),
        Err(OutputError::Identity)
    ));
    Ok(())
}

#[test]
fn correlation_identity_frames_groups_and_anchors_without_payload_hashing() -> Result<(), TestError>
{
    let (deployment, approved) = prepare("a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "run-1", None)?;
    let identity = |key: &str, value: &str, start| HitIdentity::Correlation {
        groups: BTreeMap::from([(key.into(), value.into())]),
        anchor: CorrelationAnchor::Bucket {
            start_micros: start,
        },
    };
    assert_ne!(
        run.occurrence_id(&identity("ab", "c", 0))?,
        run.occurrence_id(&identity("a", "bc", 0))?
    );
    assert_ne!(
        run.occurrence_id(&identity("a", "bc", 0))?,
        run.occurrence_id(&identity("a", "bc", 1))?
    );
    assert!(matches!(
        run.occurrence_id(&identity("a", &"x".repeat(4097), 0)),
        Err(OutputError::Limit)
    ));
    let groups = (0..33).map(|n| (format!("g{n}"), String::new())).collect();
    assert!(matches!(
        run.occurrence_id(&HitIdentity::Correlation {
            groups,
            anchor: CorrelationAnchor::Evaluation { as_of_micros: 99 }
        }),
        Err(OutputError::Limit)
    ));
    Ok(())
}

#[test]
fn retained_intent_detects_contract_change_without_minting_another_occurrence()
-> Result<(), TestError> {
    let (deployment, approved) = prepare("a", "windows")?;
    let original = MatchRun::new(
        &deployment,
        &approved,
        "run-1",
        Some(ContractBinding {
            data_contract: [1; 32],
            mapping: [2; 32],
        }),
    )?;
    let changed = MatchRun::new(
        &deployment,
        &approved,
        "run-1",
        Some(ContractBinding {
            data_contract: [1; 32],
            mapping: [3; 32],
        }),
    )?;
    let event = HitIdentity::Detection {
        event_id: "event-1".into(),
    };
    assert_eq!(
        original.occurrence_id(&event)?,
        changed.occurrence_id(&event)?
    );
    assert!(matches!(
        changed.validate_intent(&original.intent_digest()?),
        Err(OutputError::Conflict)
    ));
    original.validate_intent(&original.intent_digest()?)?;
    Ok(())
}

#[test]
fn ecspect_identity_remains_distinct_and_bounded_in_match_occurrences() -> Result<(), TestError> {
    let (deployment, approved) = prepare("a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "run", None)?;
    let event = |producer: &str| HitIdentity::Detection {
        event_id: format!("{}:{}:{}", "61".repeat(128), producer, "63".repeat(128)),
    };
    let first = run.occurrence_id(&event(&"62".repeat(128)))?;
    assert_ne!(first, run.occurrence_id(&event(&"64".repeat(128)))?);
    run.occurrence_id(&HitIdentity::Detection {
        event_id: "é".repeat(512),
    })?;
    assert!(matches!(
        run.occurrence_id(&HitIdentity::Detection {
            event_id: "é".repeat(513)
        }),
        Err(OutputError::Identity)
    ));
    let event_anchor = |detection: String| HitIdentity::Correlation {
        groups: BTreeMap::new(),
        anchor: CorrelationAnchor::Event {
            time_micros: 50,
            event_id: "é".repeat(512),
            detection,
        },
    };
    run.occurrence_id(&event_anchor("x".repeat(256)))?;
    assert!(matches!(
        run.occurrence_id(&event_anchor("x".repeat(257))),
        Err(OutputError::Identity)
    ));
    Ok(())
}

#[test]
fn evidence_metadata_limits_do_not_require_copying_evidence_payloads() -> Result<(), TestError> {
    let (deployment, approved) = prepare("a", "windows")?;
    let run = MatchRun::new(&deployment, &approved, "run-1", None)?;
    let occurrence = run.occurrence_id(&HitIdentity::Detection {
        event_id: "event-1".into(),
    })?;
    let scope = EvidenceScope {
        tenant: "a",
        source: "source-1",
        logical_run: "run-1",
        occurrence,
    };
    let max = 64 * 1024 * 1024;
    let _ = EvidenceRef::new(
        scope,
        "store:object",
        [7; 32],
        max,
        EvidenceKind::Contributions { events: 1_000_000 },
    )?;
    for bytes in [0, max + 1, u64::MAX] {
        assert!(matches!(
            EvidenceRef::new(scope, "store:object", [7; 32], bytes, EvidenceKind::Event),
            Err(OutputError::Limit)
        ));
    }
    for events in [0, 1_000_001, u64::MAX] {
        assert!(matches!(
            EvidenceRef::new(
                scope,
                "store:object",
                [7; 32],
                1,
                EvidenceKind::Contributions { events }
            ),
            Err(OutputError::Limit)
        ));
    }
    for locator in ["".to_owned(), "store:\nsecret".to_owned(), "x".repeat(1025)] {
        assert!(matches!(
            EvidenceRef::new(scope, &locator, [7; 32], 1, EvidenceKind::Event),
            Err(OutputError::Context)
        ));
    }
    Ok(())
}
