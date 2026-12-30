#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Endpoint};
use rsigma_antalya_runner::{
    ApprovedSelect, CorrelationOutput, DistinctMode,
    deployment::{Deployment, DeploymentConfig, DeploymentError},
    output::MatchRun,
    source::{SourceManifest, SourceSpec, SourceVersion},
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Deployment(#[from] DeploymentError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("missing scheduled fixture")]
    Missing,
}
const YAML: &str = "title: source\nname: source\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: distinct\nname: distinct\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: value_count, rules: [source], timespan: 10s, condition: {field: Value, gte: 1}}\n---\ntitle: parent\ngenerate: true\nid: 33333333-3333-4333-8333-333333333333\ncorrelation: {type: event_count, rules: [distinct], timespan: 10s, condition: {gte: 1}}\n";
fn config(rule: &str) -> DeploymentConfig {
    DeploymentConfig {
        tenant: "dmz".into(),
        stream: "distinct".into(),
        release: "v1".into(),
        rule_id: if rule == "distinct" {
            "22222222-2222-4222-8222-222222222222"
        } else {
            "33333333-3333-4333-8333-333333333333"
        }
        .into(),
        compiler: [7; 32],
        origin: 20_000_000,
        cadence: 10_000_000,
        allowed_lateness: 0,
        page_limit: 1,
        session_history: Some(0),
    }
}
fn source(uuid: u128) -> Result<SourceManifest, Error> {
    Ok(SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "sealed".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(uuid),
            },
            vec![
                ("tenant".into(), "String".into()),
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("E".into(), "String".into()),
                ("Value".into(), "Int64".into()),
                ("original".into(), "String".into()),
            ],
        )?],
    )?)
}
fn approve(draft: rsigma_antalya_runner::PreparedSelect) -> Result<ApprovedSelect, Error> {
    Ok(draft.authorize(
        Endpoint::parse("http://localhost:8123")?,
        AuthorizationContext {
            receipt_id: "retained-grant".into(),
            expected_principal: "reader".into(),
        },
    )?)
}

#[test]
fn exact_confirmation_binds_context_and_replays_estimated_dependencies() -> Result<(), Error> {
    for rule in ["distinct", "parent"] {
        for output in [
            CorrelationOutput::WindowAggregates,
            CorrelationOutput::Events,
        ] {
            let deployment = Deployment::compile_with_distinct_mode(
                config(rule),
                YAML,
                output,
                DistinctMode::Hll,
            )?;
            let source = source(1)?;
            let interval = deployment
                .schedule()
                .due(20_000_000, 30_000_000)?
                .next()
                .ok_or(Error::Missing)??;
            let draft = deployment.prepare_with_originals(&source, interval, "original")?;
            assert_eq!(draft.distinct_mode(), DistinctMode::Hll);
            let approximate = approve(draft)?;
            let exact = deployment.prepare_exact_confirmation(&approximate, &source, interval)?;
            assert_eq!(exact.distinct_mode(), DistinctMode::Exact);
            assert!(!exact.sql().contains("uniqCombined64"));
            assert!(
                exact.sql().contains("uniqExact")
                    || exact.sql().contains("arrayDistinct(arrayMap(t -> t.2")
            );
            assert!(exact.sql().contains("original"));
            let exact = approve(exact)?;
            assert_ne!(exact.fingerprint(), approximate.fingerprint());
            assert_eq!(exact.confirmation_of(), Some(approximate.fingerprint()));
            let run = MatchRun::new(&deployment, &approximate, "estimate-run", None)?;
            let descriptor = serde_json::to_value(run.descriptor())?;
            assert_eq!(descriptor["version"], 2);
            assert_eq!(descriptor["distinct_mode"], "hll");
            let confirmation = MatchRun::new(&deployment, &exact, "confirmation-run", None)?;
            let descriptor = serde_json::to_value(confirmation.descriptor())?;
            assert_eq!(descriptor["version"], 2);
            assert_eq!(descriptor["distinct_mode"], "exact");
            assert_eq!(
                descriptor["confirmation_of"],
                serde_json::to_value(approximate.fingerprint())?
            );
            assert!(confirmation.validate_intent(&run.intent_digest()?).is_err());
            let changed = self::source(2)?;
            assert!(matches!(
                deployment.prepare_exact_confirmation(&approximate, &changed, interval),
                Err(DeploymentError::ConfirmationContext)
            ));
            let next = deployment
                .schedule()
                .due(30_000_000, 40_000_000)?
                .next()
                .ok_or(Error::Missing)??;
            assert!(matches!(
                deployment.prepare_exact_confirmation(&approximate, &source, next),
                Err(DeploymentError::ConfirmationContext)
            ));
            assert!(matches!(
                deployment.prepare_exact_confirmation(&exact, &source, interval),
                Err(DeploymentError::ConfirmationContext)
            ));
            let other = Deployment::compile_with_output(
                config(rule),
                &YAML.replace("gte: 1", "gte: 2"),
                output,
            )?;
            assert!(matches!(
                other.prepare_exact_confirmation(&approximate, &source, interval),
                Err(DeploymentError::ConfirmationContext)
            ));
        }
    }
    Ok(())
}

#[test]
fn retained_exact_bundles_and_new_mode_are_unambiguous() -> Result<(), Error> {
    for output in [
        CorrelationOutput::WindowAggregates,
        CorrelationOutput::Events,
    ] {
        for mode in [DistinctMode::Exact, DistinctMode::Hll] {
            let deployment =
                Deployment::compile_with_distinct_mode(config("distinct"), YAML, output, mode)?;
            let saved = deployment.encode()?;
            let mut json: serde_json::Value = serde_json::from_slice(&saved)?;
            if mode == DistinctMode::Exact {
                assert!(json.get("distinct_mode").is_none());
                assert_eq!(
                    json["version"],
                    if output == CorrelationOutput::Events {
                        3
                    } else {
                        2
                    }
                );
            } else {
                assert_eq!(json["version"], 4);
                assert_eq!(json["distinct_mode"], "hll");
            }
            let restored = Deployment::restore(&saved, deployment.revision(), [7; 32])?;
            assert_eq!(restored.distinct_mode(), mode);
            let interval = restored
                .schedule()
                .due(20_000_000, 30_000_000)?
                .next()
                .ok_or(Error::Missing)??;
            let draft = restored.prepare(&source(1)?, interval)?;
            assert_eq!(draft.distinct_mode(), mode);
            json["distinct_mode"] = serde_json::json!(if mode == DistinctMode::Exact {
                "hll"
            } else {
                "exact"
            });
            assert!(matches!(
                Deployment::restore(&serde_json::to_vec(&json)?, deployment.revision(), [7; 32]),
                Err(DeploymentError::Version)
            ));
        }
    }
    assert_eq!(
        Deployment::compile(config("distinct"), YAML)?.distinct_mode(),
        DistinctMode::Exact
    );
    // A version-4 bundle must carry its explicit estimate policy.
    let deployment = Deployment::compile_with_distinct_mode(
        config("distinct"),
        YAML,
        CorrelationOutput::WindowAggregates,
        DistinctMode::Hll,
    )?;
    let mut json: serde_json::Value = serde_json::from_slice(&deployment.encode()?)?;
    if let Some(object) = json.as_object_mut() {
        object.remove("distinct_mode");
    }
    assert!(matches!(
        Deployment::restore(&serde_json::to_vec(&json)?, deployment.revision(), [7; 32]),
        Err(DeploymentError::Version)
    ));
    Ok(())
}

#[test]
fn legacy_version_one_keeps_exact_policy() -> Result<(), Error> {
    let mut config = config("distinct");
    config.session_history = None;
    let yaml = YAML
        .split("---\ntitle: parent")
        .next()
        .ok_or(Error::Missing)?;
    let deployment = Deployment::compile_with_distinct_mode(
        config,
        yaml,
        CorrelationOutput::WindowAggregates,
        DistinctMode::Exact,
    )?;
    let saved = deployment.encode()?;
    let json: serde_json::Value = serde_json::from_slice(&saved)?;
    assert_eq!(json["version"], 1);
    assert!(json.get("distinct_mode").is_none());
    let restored = Deployment::restore(&saved, deployment.revision(), [7; 32])?;
    assert_eq!(restored.distinct_mode(), DistinctMode::Exact);
    Ok(())
}
