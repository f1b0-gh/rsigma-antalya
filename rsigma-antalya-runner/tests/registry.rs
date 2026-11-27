#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::{
    registry::{RegistryDeployment, RegistryError, RegistrySettings},
    source::{SourceManifest, SourceSpec, SourceVersion},
};
use rsigma_data::registry::Scope;
use serde_json::json;
use std::time::{SystemTime, UNIX_EPOCH};

const ID: &str = "49f487da-7466-4025-9ee0-55ac847e418c";
const SECOND: &str = "49f487da-7466-4025-9ee0-55ac847e418d";
const RULE: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}\n";

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Integer(#[from] std::num::TryFromIntError),
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error("missing test interval")]
    Interval,
}
fn scope() -> Scope {
    Scope {
        tenant: "dmz".into(),
        environment: "production".into(),
        pipeline: "syslog".into(),
    }
}
fn settings() -> RegistrySettings {
    RegistrySettings {
        compiler: [7; 32],
        origin: 0,
        cadence: 10,
        allowed_lateness: 5,
        page_limit: 2,
        session_history: None,
    }
}
fn source(tenant: &str) -> Result<SourceManifest, TestError> {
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
                ("User".into(), "Nullable(String)".into()),
            ],
        )?],
    )?)
}
fn package(source: &SourceManifest, until: Option<i64>) -> Result<Vec<u8>, TestError> {
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    let commit = "a".repeat(40);
    Ok(serde_json::to_vec(&json!({
        "version":1,"commit":commit,"scope":scope(),
        "context":RegistryDeployment::context(source, &settings(), &"b".repeat(64))?,
        "rules":[{"path":"rules.yml","content":format!("{RULE}\n---\n{}",RULE.replace(ID,SECOND))}],
        "snapshot":{"version":1,"tenant":"dmz","generation":1,"issued_at":now-1,"valid_until":until.unwrap_or(now+200),"exceptions":[{
            "id":"administrators","revision":1,"tenant":"dmz","environment":null,"pipeline":"syslog","rule_commit":commit,"rule_ids":[ID],
            "filter_yaml":format!("title: exception\nlogsource: {{category: test}}\nfilter:\n  rules: [{ID}]\n  allowed: {{User: admin}}\n  condition: not allowed\n"),
            "valid_from":now-5,"valid_until":now+100,"reason":"Approved administrative activity"
        }]}
    }))?)
}

#[test]
fn prepares_all_rules_and_keeps_exclusions_rule_specific() -> Result<(), TestError> {
    let src = source("dmz")?;
    let bytes = package(&src, None)?;
    let deployment = compile(&bytes, &scope(), settings(), &src, &"b".repeat(64))?;
    assert_eq!(deployment.rule_ids().count(), 2);
    let interval = deployment
        .schedule(ID)?
        .due(0, 15)?
        .next()
        .ok_or(TestError::Interval)??;
    let excluded = deployment.prepare(ID, &src, interval)?;
    let other = deployment.prepare(SECOND, &src, interval)?;
    assert!(excluded.sql().contains("admin"));
    assert!(!other.sql().contains("admin"));
    assert_eq!(
        excluded.admission_valid_until(),
        Some(deployment.valid_until())
    );
    assert_eq!(
        other.admission_valid_until(),
        Some(deployment.valid_until())
    );
    let restored = compile(&bytes, &scope(), settings(), &src, &"b".repeat(64))?;
    assert_eq!(restored.revision(ID)?, deployment.revision(ID)?);
    Ok(())
}

#[test]
fn refuses_expiry_scope_source_schedule_and_catalogue_drift() -> Result<(), TestError> {
    let src = source("dmz")?;
    let bytes = package(&src, None)?;
    let mut changed = scope();
    changed.pipeline = "other".into();
    assert!(compile(&bytes, &changed, settings(), &src, &"b".repeat(64)).is_err());
    assert!(
        compile(
            &bytes,
            &scope(),
            settings(),
            &source("other")?,
            &"b".repeat(64)
        )
        .is_err()
    );
    let mut altered = settings();
    altered.cadence = 20;
    assert!(compile(&bytes, &scope(), altered, &src, &"b".repeat(64)).is_err());
    assert!(compile(&bytes, &scope(), settings(), &src, &"c".repeat(64)).is_err());
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    assert!(
        compile(
            &package(&src, Some(now))?,
            &scope(),
            settings(),
            &src,
            &"b".repeat(64)
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn batch_retains_the_exception_admission_deadline() -> Result<(), TestError> {
    let src = source("dmz")?;
    let deployment = compile(
        &package(&src, None)?,
        &scope(),
        settings(),
        &src,
        &"b".repeat(64),
    )?;
    let interval = deployment
        .schedule(ID)?
        .due(0, 15)?
        .next()
        .ok_or(TestError::Interval)??;
    let batch = rsigma_antalya_runner::batch::PreparedDetectionBatch::new(
        vec![
            deployment.prepare(ID, &src, interval)?,
            deployment.prepare(SECOND, &src, interval)?,
        ],
        Default::default(),
    )?;
    assert_eq!(
        batch.admission_valid_until(),
        Some(deployment.valid_until())
    );
    Ok(())
}

#[test]
fn lease_renewal_preserves_state_compatibility_but_changed_exclusions_do_not()
-> Result<(), TestError> {
    let src = source("dmz")?;
    let bytes = package(&src, None)?;
    let first = compile(&bytes, &scope(), settings(), &src, &"b".repeat(64))?;
    let mut raw: serde_json::Value = serde_json::from_slice(&bytes)?;
    raw["snapshot"]["issued_at"] = json!(
        raw["snapshot"]["issued_at"]
            .as_i64()
            .ok_or(TestError::Interval)?
            + 1
    );
    let renewed = compile(
        &serde_json::to_vec(&raw)?,
        &scope(),
        settings(),
        &src,
        &"b".repeat(64),
    )?;
    assert_ne!(first.package_id(), renewed.package_id());
    assert_ne!(first.revision(ID)?, renewed.revision(ID)?);
    assert_eq!(
        first.state_compatibility_id(),
        renewed.state_compatibility_id()
    );
    raw["snapshot"]["exceptions"] = json!([]);
    let revoked = compile(
        &serde_json::to_vec(&raw)?,
        &scope(),
        settings(),
        &src,
        &"b".repeat(64),
    )?;
    assert_ne!(
        first.state_compatibility_id(),
        revoked.state_compatibility_id()
    );
    Ok(())
}

fn compile(
    bytes: &[u8],
    scope: &Scope,
    settings: RegistrySettings,
    source: &SourceManifest,
    catalogue: &str,
) -> Result<RegistryDeployment, RegistryError> {
    RegistryDeployment::compile(
        bytes,
        &rsigma_data::registry::package_digest(bytes),
        scope,
        settings,
        source,
        catalogue,
    )
}
#[test]
fn refuses_replacement_of_the_retained_package() -> Result<(), TestError> {
    let src = source("dmz")?;
    let bytes = package(&src, None)?;
    assert!(matches!(
        RegistryDeployment::compile(
            &bytes,
            &"0".repeat(64),
            &scope(),
            settings(),
            &src,
            &"b".repeat(64)
        ),
        Err(RegistryError::Identity)
    ));
    Ok(())
}

#[test]
fn correlation_helpers_are_not_advertised_as_standalone_queries() -> Result<(), TestError> {
    let src = source("dmz")?;
    let mut raw: serde_json::Value = serde_json::from_slice(&package(&src, None)?)?;
    let correlation = "aaaaaaaa-1111-4111-8111-111111111111";
    raw["rules"][0]["content"] = json!(format!(
        "{RULE}\n---\ntitle: count\nid: {correlation}\ncorrelation: {{type: event_count, rules: [{ID}], timespan: 10s, condition: {{gte: 2}}}}\n"
    ));
    let registry = compile(
        &serde_json::to_vec(&raw)?,
        &scope(),
        settings(),
        &src,
        &"b".repeat(64),
    )?;
    assert_eq!(registry.rule_ids().collect::<Vec<_>>(), vec![correlation]);
    assert!(matches!(registry.schedule(ID), Err(RegistryError::Rule)));
    let interval = registry
        .schedule(correlation)?
        .due(0, 15)?
        .next()
        .ok_or(TestError::Interval)??;
    assert_eq!(registry.prepare_all(&src, interval)?.len(), 1);
    Ok(())
}

#[test]
fn ordinary_deployments_cannot_claim_managed_output_provenance() -> Result<(), TestError> {
    use rsigma_antalya_runner::deployment::{Deployment, DeploymentConfig};
    let src = source("dmz")?;
    let bytes = package(&src, None)?;
    let managed = compile(&bytes, &scope(), settings(), &src, &"b".repeat(64))?;
    let context = RegistryDeployment::context(&src, &settings(), &"b".repeat(64))?;
    let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs())?;
    let prepared = rsigma_data::registry::PreparedPackage::decode(&bytes, &scope(), &context, now)
        .map_err(RegistryError::Package)?;
    let ordinary = Deployment::compile(
        DeploymentConfig {
            tenant: "dmz".into(),
            stream: "syslog".into(),
            release: managed.package_id().into(),
            rule_id: ID.into(),
            compiler: [7; 32],
            origin: 0,
            cadence: 10,
            allowed_lateness: 5,
            page_limit: 2,
            session_history: None,
        },
        prepared.yaml(),
    )
    .map_err(RegistryError::Deployment)?;
    assert_ne!(managed.revision(ID)?, ordinary.revision());
    let interval = ordinary
        .schedule()
        .due(0, 15)?
        .next()
        .ok_or(TestError::Interval)??;
    let approved = ordinary
        .prepare(&src, interval)
        .map_err(RegistryError::Deployment)?
        .authorize(
            antalya_rs::Endpoint::parse("http://127.0.0.1:8123")
                .map_err(rsigma_antalya_runner::Error::from)?,
            antalya_rs::AuthorizationContext {
                receipt_id: "fixture".into(),
                expected_principal: "fixture".into(),
            },
        )?;
    assert!(managed.match_run(&approved, "logical-run", None).is_err());
    Ok(())
}

#[test]
fn a_self_consistent_context_cannot_relabel_the_source_tenant() -> Result<(), TestError> {
    let correct = source("dmz")?;
    let wrong = source("other")?;
    let mut raw: serde_json::Value = serde_json::from_slice(&package(&correct, None)?)?;
    raw["context"] = serde_json::to_value(RegistryDeployment::context(
        &wrong,
        &settings(),
        &"b".repeat(64),
    )?)?;
    assert!(
        compile(
            &serde_json::to_vec(&raw)?,
            &scope(),
            settings(),
            &wrong,
            &"b".repeat(64)
        )
        .is_err()
    );
    Ok(())
}
