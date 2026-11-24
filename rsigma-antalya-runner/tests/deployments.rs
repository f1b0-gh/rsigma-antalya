#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::deployment::{Deployment, DeploymentConfig, DeploymentError};
use rsigma_antalya_runner::source::{SourceManifest, SourceSpec, SourceVersion};

const RULE: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";
fn config() -> DeploymentConfig {
    DeploymentConfig {
        tenant: "dmz".into(),
        stream: "selected-v1".into(),
        release: "v1".into(),
        rule_id: "49f487da-7466-4025-9ee0-55ac847e418c".into(),
        compiler: [7; 32],
        origin: 0,
        cadence: 10,
        allowed_lateness: 5,
        page_limit: 2,
    }
}

#[test]
fn deployment_binds_tenant_and_exact_schedule_before_authorization() -> Result<(), DeploymentError>
{
    let source = |tenant: &str| -> Result<SourceManifest, DeploymentError> {
        Ok(SourceManifest::new(
            "events".into(),
            tenant.into(),
            "host_group".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "fixture".into(),
                "hot".into(),
                SourceVersion::SealedHot {
                    table_uuid: uuid::Uuid::from_u128(1),
                },
                vec![
                    ("event_id".into(), "String".into()),
                    ("ts".into(), "DateTime64(6,'UTC')".into()),
                    ("host_group".into(), "String".into()),
                    ("E".into(), "String".into()),
                ],
            )?],
        )?)
    };
    let deployment = Deployment::compile(config(), RULE)?;
    let interval = deployment
        .schedule()
        .due(0, 15)?
        .next()
        .ok_or(DeploymentError::Mismatch)??;
    let draft = deployment.prepare(&source("dmz")?, interval)?;
    assert_eq!(draft.deployment_revision(), Some(deployment.revision()));
    assert!(matches!(
        deployment.prepare(&source("core")?, interval),
        Err(DeploymentError::Mismatch)
    ));
    let mut changed = config();
    changed.cadence = 20;
    let changed = Deployment::compile(changed, RULE)?;
    let interval = changed
        .schedule()
        .due(0, 25)?
        .next()
        .ok_or(DeploymentError::Mismatch)??;
    assert!(matches!(
        deployment.prepare(&source("dmz")?, interval),
        Err(DeploymentError::Mismatch)
    ));
    Ok(())
}

#[test]
fn deployment_limits_accept_the_boundary_and_reject_the_next_input() -> Result<(), DeploymentError>
{
    let mut yaml = format!("{RULE}\n#");
    yaml.extend(std::iter::repeat_n(' ', 262_144 - yaml.len()));
    let deployment = Deployment::compile(config(), &yaml)?;
    yaml.push(' ');
    assert!(matches!(
        Deployment::compile(config(), &yaml),
        Err(DeploymentError::Limit)
    ));
    let mut bytes = deployment.encode()?;
    bytes.resize(2_097_152, b' ');
    assert_eq!(
        Deployment::restore(&bytes, deployment.revision(), [7; 32])?.revision(),
        deployment.revision()
    );
    bytes.push(b' ');
    assert!(matches!(
        Deployment::restore(&bytes, deployment.revision(), [7; 32]),
        Err(DeploymentError::Limit)
    ));

    let mut yaml = RULE.to_owned();
    for n in 1..1024 {
        let id = uuid::Uuid::from_u128(n).to_string();
        yaml.push_str("\n---\n");
        yaml.push_str(&RULE.replace("49f487da-7466-4025-9ee0-55ac847e418c", &id));
    }
    let _ = Deployment::compile(config(), &yaml)?;
    yaml.push_str("\n---\n");
    yaml.push_str(&RULE.replace(
        "49f487da-7466-4025-9ee0-55ac847e418c",
        &uuid::Uuid::from_u128(1024).to_string(),
    ));
    assert!(matches!(
        Deployment::compile(config(), &yaml),
        Err(DeploymentError::Limit)
    ));
    Ok(())
}

#[test]
fn revision_binds_exact_rules_compiler_and_scheduling_policy() -> Result<(), DeploymentError> {
    let original = Deployment::compile(config(), RULE)?;
    assert_eq!(
        original.revision(),
        Deployment::compile(config(), RULE)?.revision()
    );
    assert_ne!(
        original.revision(),
        Deployment::compile(config(), &RULE.replace("E: a", "E: b"))?.revision()
    );
    for field in 0..9 {
        let mut altered = config();
        match field {
            0 => altered.compiler = [8; 32],
            1 => altered.origin = 10,
            2 => altered.cadence = 20,
            3 => altered.allowed_lateness = 6,
            4 => altered.page_limit = 3,
            5 => altered.release = "v2".into(),
            6 => altered.stream = "selected-v2".into(),
            7 => altered.tenant = "core".into(),
            _ => altered.rule_id = "missing".into(),
        }
        if field == 8 {
            assert!(matches!(
                Deployment::compile(altered, RULE),
                Err(DeploymentError::Rule)
            ));
        } else {
            assert_ne!(
                original.revision(),
                Deployment::compile(altered, RULE)?.revision()
            );
        }
    }
    Ok(())
}

#[test]
fn retained_bundle_requires_exact_revision_and_compiler() -> Result<(), DeploymentError> {
    let original = Deployment::compile(config(), RULE)?;
    let bytes = original.encode()?;
    let restored = Deployment::restore(&bytes, original.revision(), [7; 32])?;
    assert_eq!(original.revision(), restored.revision());
    assert_eq!(bytes, restored.encode()?);
    let mut altered: serde_json::Value = serde_json::from_slice(&bytes)?;
    *altered.get_mut("yaml").ok_or(DeploymentError::Mismatch)? = serde_json::json!("[");
    assert!(
        matches!(
            Deployment::restore(&serde_json::to_vec(&altered)?, original.revision(), [7; 32]),
            Err(DeploymentError::Mismatch)
        ),
        "reject untrusted content before invoking the YAML parser"
    );
    assert!(matches!(
        Deployment::restore(&bytes, original.revision(), [8; 32]),
        Err(DeploymentError::Compiler)
    ));
    let changed = Deployment::compile(config(), &RULE.replace("E: a", "E: b"))?;
    assert!(matches!(
        Deployment::restore(&changed.encode()?, original.revision(), [7; 32]),
        Err(DeploymentError::Mismatch)
    ));
    Ok(())
}

#[test]
fn deployment_rejects_oversize_and_invalid_input_with_typed_causes() -> Result<(), DeploymentError>
{
    assert!(matches!(
        Deployment::compile(config(), &" ".repeat(262145)),
        Err(DeploymentError::Limit)
    ));
    assert!(matches!(
        Deployment::restore(&vec![b' '; 2_097_153], "artifact-v1:any", [7; 32]),
        Err(DeploymentError::Limit)
    ));
    let mut invalid = config();
    invalid.cadence = 0;
    assert!(matches!(
        Deployment::compile(invalid, RULE),
        Err(DeploymentError::Schedule(_))
    ));
    let mut invalid = config();
    invalid.tenant = "\n".into();
    assert!(matches!(
        Deployment::compile(invalid, RULE),
        Err(DeploymentError::Identity)
    ));
    assert!(matches!(
        Deployment::compile(config(), "["),
        Err(DeploymentError::Diagnostics(_))
    ));
    let error = Deployment::restore(b"[", "artifact-v1:any", [7; 32])
        .err()
        .ok_or(DeploymentError::Mismatch)?;
    assert!(matches!(error, DeploymentError::Json(_)));
    assert!(std::error::Error::source(&error).is_some());
    Ok(())
}
