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
        session_history: None,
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

#[test]
fn retained_filters_change_revision_and_survive_restart() -> Result<(), DeploymentError> {
    let filter = "\n---\ntitle: exclude\nlogsource: {category: test}\nfilter: {rules: [49f487da-7466-4025-9ee0-55ac847e418c], sel: {E: b}, condition: not sel}\n";
    let deployment = Deployment::compile(config(), &format!("{RULE}{filter}"))?;
    let restored = Deployment::restore(
        &deployment.encode()?,
        deployment.revision(),
        config().compiler,
    )?;
    assert_eq!(restored.revision(), deployment.revision());
    let different = Deployment::compile(
        config(),
        &format!("{RULE}{}", filter.replace("E: b", "E: c")),
    )?;
    assert_ne!(deployment.revision(), different.revision());
    assert!(matches!(
        Deployment::compile(
            config(),
            &format!(
                "{RULE}{}",
                filter.replace("[49f487da-7466-4025-9ee0-55ac847e418c]", "[missing]")
            )
        ),
        Err(DeploymentError::Filters(rsigma_data::FilterError::Target))
    ));
    Ok(())
}
#[test]
fn session_history_is_part_of_retained_revision_and_manifest_version() -> Result<(), DeploymentError>
{
    let yaml = format!(
        "{RULE}\n---\ntitle: session\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [49f487da-7466-4025-9ee0-55ac847e418c], timespan: 10s, window: session, gap: 3s, condition: {{gte: 2}}}}"
    );
    let mut c = config();
    c.rule_id = "22222222-2222-4222-8222-222222222222".into();
    c.origin = 20_000_000;
    c.cadence = 5_000_000;
    c.session_history = Some(0);
    let deployment = Deployment::compile_with_distinct_mode(
        c.clone(),
        &yaml,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
        rsigma_antalya_runner::DistinctMode::Exact,
    )?;
    let saved = deployment.encode()?;
    let mut value: serde_json::Value = serde_json::from_slice(&saved)?;
    assert_eq!(value["version"], 2);
    let restored = Deployment::restore(&saved, deployment.revision(), c.compiler)?;
    assert_eq!(deployment.revision(), restored.revision());
    c.session_history = Some(-1);
    assert_ne!(
        Deployment::compile_with_distinct_mode(
            c,
            &yaml,
            rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
            rsigma_antalya_runner::DistinctMode::Exact
        )?
        .revision(),
        deployment.revision()
    );
    value["version"] = serde_json::json!(1);
    assert!(matches!(
        Deployment::restore(
            &serde_json::to_vec(&value)?,
            deployment.revision(),
            config().compiler
        ),
        Err(DeploymentError::Version)
    ));
    Ok(())
}

#[test]
fn event_output_is_retained_and_changes_the_deployment_revision() -> Result<(), DeploymentError> {
    use rsigma_antalya_runner::CorrelationOutput;
    let ordinary = Deployment::compile(config(), RULE)?;
    let event = Deployment::compile_with_output(config(), RULE, CorrelationOutput::Events)?;
    assert_ne!(ordinary.revision(), event.revision());
    let bytes = event.encode()?;
    let restored = Deployment::restore(&bytes, event.revision(), [7; 32])?;
    assert_eq!(restored.correlation_output(), CorrelationOutput::Events);
    assert_eq!(bytes, restored.encode()?);
    let mut saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    saved["output"] = serde_json::json!("window_aggregates");
    assert!(Deployment::restore(&serde_json::to_vec(&saved)?, event.revision(), [7; 32]).is_err());
    Ok(())
}

#[test]
fn event_deployments_require_history_and_can_split_tumbling_buckets() -> Result<(), DeploymentError>
{
    use rsigma_antalya_runner::CorrelationOutput;
    let yaml = format!(
        "{RULE}\n---\ntitle: root\nid: 20000002-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [49f487da-7466-4025-9ee0-55ac847e418c], window: tumbling, timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let mut config = config();
    config.rule_id = "20000002-2222-4222-8222-222222222222".into();
    config.cadence = 1_000_000;
    config.allowed_lateness = 0;
    assert!(matches!(
        Deployment::compile_with_output(config.clone(), &yaml, CorrelationOutput::Events),
        Err(DeploymentError::Source(
            rsigma_antalya_runner::source::SourceError::InsufficientHistory
        ))
    ));
    config.session_history = Some(-10_000_000);
    assert!(matches!(
        Deployment::compile(config.clone(), &yaml),
        Err(DeploymentError::Schedule(
            rsigma_antalya_runner::scheduler::ScheduleError::PartialBucket
        ))
    ));
    let event = Deployment::compile_with_output(config, &yaml, CorrelationOutput::Events)?;
    let interval = event
        .schedule()
        .due(0, 1_000_000)?
        .next()
        .ok_or(DeploymentError::Mismatch)??;
    assert_eq!(interval.window().scan_from_micros(), -10_000_000);
    assert_eq!(interval.window().as_of_micros(), 999_999);
    Ok(())
}

#[test]
fn display_deployment_binds_exact_original_column() -> Result<(), DeploymentError> {
    use rsigma_antalya_runner::CorrelationOutput;
    let yaml = format!(
        "{RULE}\n---\ntitle: root\nid: 20000002-2222-4222-8222-222222222222\nrsigma.correlation_event_mode: full\ncorrelation: {{type: event_count, rules: [49f487da-7466-4025-9ee0-55ac847e418c], timespan: 10s, condition: {{gte: 1}}}}\n"
    );
    let mut cfg = config();
    cfg.rule_id = "20000002-2222-4222-8222-222222222222".into();
    cfg.cadence = 1_000_000;
    cfg.allowed_lateness = 0;
    cfg.session_history = Some(-10_000_000);
    let deployment = Deployment::compile_with_output(cfg, &yaml, CorrelationOutput::Events)?;
    let source = |ty: &str| -> Result<SourceManifest, DeploymentError> {
        Ok(SourceManifest::new(
            "events".into(),
            "dmz".into(),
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
                    ("host_group".into(), "String".into()),
                    ("ts".into(), "DateTime64(6,'UTC')".into()),
                    ("E".into(), "String".into()),
                    ("original".into(), ty.into()),
                    ("other_original".into(), "String".into()),
                ],
            )?],
        )?)
    };
    let interval = || -> Result<_, DeploymentError> {
        Ok(deployment
            .schedule()
            .due(0, 1_000_000)?
            .next()
            .ok_or(DeploymentError::Mismatch)??)
    };
    assert!(deployment.prepare(&source("String")?, interval()?).is_err());
    let first = deployment.prepare_with_originals(&source("String")?, interval()?, "original")?;
    let second =
        deployment.prepare_with_originals(&source("String")?, interval()?, "other_original")?;
    assert_ne!(first.sql(), second.sql());
    for name in ["missing", "E; DROP TABLE t"] {
        assert!(
            deployment
                .prepare_with_originals(&source("String")?, interval()?, name)
                .is_err()
        );
    }
    for ty in ["Nullable(String)", "UUID", "JSON"] {
        assert!(
            deployment
                .prepare_with_originals(&source(ty)?, interval()?, "original")
                .is_err()
        );
    }
    Ok(())
}
