use rsigma_antalya_runner::{
    registry::{RegistryBinding, RegistryDeployment},
    source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion},
};
use rsigma_data::registry::{Context, PreparedPackage, Scope};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Registry(#[from] rsigma_antalya_runner::registry::RegistryError),
    #[error(transparent)]
    Package(#[from] rsigma_data::registry::RegistryError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Deployment(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error("missing query")]
    Missing,
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
}
const RULE: &str =
    "title: target\nid: target\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}";
fn package(at: i64) -> Result<PreparedPackage, TestError> {
    let scope = Scope {
        tenant: "tenant".into(),
        environment: "prod".into(),
        pipeline: "stream".into(),
    };
    let context = Context {
        compiler: "07".repeat(32),
        processing: rsigma_antalya_runner::registry::processing_digest(&source()?)?,
        catalogue: "c".repeat(64),
    };
    let bytes = serde_json::to_vec(
        &serde_json::json!({"version":2,"commit":"d".repeat(40),"scope":scope,"context":context,"rules":[{"path":"rule.yml","content":RULE}],"snapshot":{"version":2,"tenant":"tenant","generation":1,"issued_at":at,"valid_until":at+100,"exceptions":[]}}),
    )?;
    Ok(PreparedPackage::decode(&bytes, &scope, &context, at)?)
}
fn source() -> Result<SourceManifest, TestError> {
    let columns = vec![
        ("tenant", "String"),
        ("id", "String"),
        ("ts", "DateTime64(6,'UTC')"),
        ("E", "String"),
        ("ecspect.target.ingestion_site.id", "Nullable(String)"),
    ];
    let mapping = columns
        .iter()
        .map(|(n, _)| {
            (
                if *n == "ecspect.target.ingestion_site.id" {
                    "site.id"
                } else {
                    n
                }
                .to_string(),
                n.to_string(),
            )
        })
        .collect();
    let physical = SourceSpec::new(
        "fixture".into(),
        "events".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        columns
            .into_iter()
            .map(|(n, t)| (n.into(), t.into()))
            .collect(),
    )?
    .with_column_mapping(mapping)?;
    Ok(SourceManifest::new(
        "events".into(),
        "tenant".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![physical],
    )?)
}
#[test]
fn lease_has_exclusive_deadline_and_preserves_exact_context() -> Result<(), TestError> {
    let p = package(100)?;
    let binding = RegistryBinding::from_package(&p)?;
    assert_eq!(binding.package_id(), p.package_id());
    assert_eq!(binding.context(), p.context());
    assert_eq!(binding.generation(), 1);
    assert!(binding.validate_at(99).is_err());
    binding.validate_at(100)?;
    binding.validate_at(199)?;
    assert!(binding.validate_at(200).is_err());
    Ok(())
}
#[test]
fn expired_package_cannot_prepare_queries() -> Result<(), TestError> {
    let deployment = RegistryDeployment::new(package(100)?)?;
    assert!(
        deployment
            .prepare_scan(&source()?, ScanWindow::new(0, 10, 0)?)
            .is_err()
    );
    Ok(())
}
#[test]
fn fresh_package_identity_survives_scan_preparation() -> Result<(), TestError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs() as i64;
    let p = package(now)?;
    let id = p.package_id().to_owned();
    let deployment = RegistryDeployment::new(p)?;
    let prepared = deployment.prepare_scan(&source()?, ScanWindow::new(0, 10, 0)?)?;
    let binding = prepared
        .enforced
        .first()
        .ok_or(TestError::Missing)?
        .registry_binding()
        .ok_or(TestError::Missing)?;
    assert_eq!(binding.package_id(), id);
    assert!(prepared.observations.is_empty());
    Ok(())
}

#[test]
fn scheduled_registry_restore_requires_original_package_context_and_live_lease()
-> Result<(), TestError> {
    use rsigma_antalya_runner::deployment::{Deployment, DeploymentConfig};
    let p = package(100)?;
    let scope = p.scope().clone();
    let context = p.context().clone();
    let config = DeploymentConfig {
        tenant: "tenant".into(),
        stream: "stream".into(),
        release: "r1".into(),
        rule_id: "target".into(),
        compiler: [7; 32],
        origin: 0,
        cadence: 10,
        allowed_lateness: 0,
        page_limit: 2,
        session_history: None,
    };
    let d = Deployment::compile_registry(
        config,
        p,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
    )?;
    let bytes = d.encode()?;
    assert!(Deployment::restore(&bytes, d.revision(), [7; 32]).is_err());
    let restored = Deployment::restore_registry(&bytes, d.revision(), &scope, &context, 199)?;
    assert_eq!(
        restored
            .registry_binding()
            .ok_or(TestError::Missing)?
            .valid_until(),
        200
    );
    // A trusted historical admission timestamp reconstructs retained evidence,
    // but cannot extend the lease used by actual preparation or dispatch.
    let interval = restored
        .schedule()
        .due(0, 10)?
        .next()
        .ok_or(TestError::Missing)??;
    assert!(restored.prepare(&source()?, interval).is_err());
    assert!(Deployment::restore_registry(&bytes, d.revision(), &scope, &context, 200).is_err());
    let mut changed = context;
    changed.processing = "f".repeat(64);
    assert!(Deployment::restore_registry(&bytes, d.revision(), &scope, &changed, 199).is_err());
    Ok(())
}

#[test]
fn expired_prepared_and_approved_selects_refuse_authorization_and_admission()
-> Result<(), TestError> {
    use antalya_rs::{AuthorizationContext, Endpoint};
    use rsigma_antalya_runner::execution::{Runner, RunnerLimits};
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs() as i64;
    let deployment = RegistryDeployment::new(package(now - 98)?)?;
    let window = ScanWindow::new(0, 10, 0)?;
    let mut queries = deployment.prepare_scan(&source()?, window)?.enforced;
    let draft = queries.pop().ok_or(TestError::Missing)?;
    let mut queries = deployment.prepare_scan(&source()?, window)?.enforced;
    let other = queries.pop().ok_or(TestError::Missing)?;
    let endpoint = Endpoint::parse("http://127.0.0.1:1")?;
    let authorization = || AuthorizationContext {
        receipt_id: "lease-test".into(),
        expected_principal: "default".into(),
    };
    let approved = other.authorize(endpoint.clone(), authorization())?;
    std::thread::sleep(std::time::Duration::from_millis(2100));
    assert!(draft.authorize(endpoint.clone(), authorization()).is_err());
    let mut runner = Runner::new(
        antalya_rs::Config::new(endpoint, antalya_rs::Credentials::bearer("fixture-secret")?),
        RunnerLimits::default(),
    )?;
    assert!(runner.admit(approved).is_err());
    assert_eq!(runner.occupied_slots(), 0);
    Ok(())
}

#[test]
fn scheduled_observations_keep_revision_and_distinct_output_identity() -> Result<(), TestError> {
    use rsigma_antalya_runner::{
        alerts::HitIdentity,
        deployment::{Deployment, DeploymentConfig},
        output::MatchRun,
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs() as i64;
    let p = package(now)?;
    let mut wire: serde_json::Value = serde_json::from_slice(p.bytes())?;
    wire["snapshot"]["exceptions"] = serde_json::json!([{"id":"maintenance","revision":7,"tenant":"tenant","rule_commit":"d".repeat(40),"rule_ids":["target"],"filter_yaml":"title: observe\nlogsource: {category: test}\nfilter:\n  rules: [target]\n  site: {'site.id|cased': paris}\n  condition: not site\n","valid_from":now,"valid_until":now+100,"reason":"maintenance","owner":"operations","ticket":"OPS-7","mode":"observe"}]);
    let bytes = serde_json::to_vec(&wire)?;
    let decode = || PreparedPackage::decode(&bytes, p.scope(), p.context(), now);
    let config = || DeploymentConfig {
        tenant: "tenant".into(),
        stream: "stream".into(),
        release: "r1".into(),
        rule_id: "target".into(),
        compiler: [7; 32],
        origin: 0,
        cadence: 10,
        allowed_lateness: 0,
        page_limit: 2,
        session_history: None,
    };
    let observed =
        Deployment::compile_registry_observation(config(), decode()?, "maintenance".into(), 7)?;
    let detection = Deployment::compile_registry(
        config(),
        decode()?,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
    )?;
    let interval = observed
        .schedule()
        .due(0, 10)?
        .next()
        .ok_or(TestError::Missing)??;
    let authorize = |d: &Deployment| -> Result<_, TestError> {
        Ok(d.prepare(&source()?, interval)?.authorize(
            antalya_rs::Endpoint::parse("http://127.0.0.1:1")?,
            antalya_rs::AuthorizationContext {
                receipt_id: "test".into(),
                expected_principal: "default".into(),
            },
        )?)
    };
    let observed_run = MatchRun::new(&observed, &authorize(&observed)?, "run", None)?;
    let detection_run = MatchRun::new(&detection, &authorize(&detection)?, "run", None)?;
    let event = HitIdentity::Detection {
        event_id: "event-1".into(),
    };
    assert_ne!(
        observed_run.occurrence_id(&event)?,
        detection_run.occurrence_id(&event)?
    );
    let descriptor = serde_json::to_value(observed_run.descriptor())?;
    assert_eq!(
        descriptor["registry"]["observation"]["exception_id"],
        "maintenance"
    );
    assert_eq!(descriptor["registry"]["observation"]["revision"], 7);
    assert_eq!(descriptor["version"], 3);
    let restored = Deployment::restore_registry(
        &observed.encode()?,
        observed.revision(),
        p.scope(),
        p.context(),
        now,
    )?;
    assert_eq!(restored.registry_binding(), observed.registry_binding());
    wire["snapshot"]["generation"] = 2.into();
    wire["snapshot"]["valid_until"] = (now + 99).into();
    let renewed =
        PreparedPackage::decode(&serde_json::to_vec(&wire)?, p.scope(), p.context(), now)?;
    let renewed =
        Deployment::compile_registry_observation(config(), renewed, "maintenance".into(), 7)?;
    let renewed_run = MatchRun::new(&renewed, &authorize(&renewed)?, "run", None)?;
    assert_ne!(renewed.revision(), observed.revision());
    assert_eq!(
        renewed_run.occurrence_id(&event)?,
        observed_run.occurrence_id(&event)?
    );
    assert_eq!(
        serde_json::to_value(
            renewed_run
                .registry_binding()
                .ok_or(TestError::Missing)?
                .output_identity()
        )?,
        serde_json::to_value(
            observed_run
                .registry_binding()
                .ok_or(TestError::Missing)?
                .output_identity()
        )?
    );
    Ok(())
}

#[test]
fn processing_binding_ignores_snapshot_identity_but_refuses_site_alias_spoofing()
-> Result<(), TestError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs() as i64;
    let deployment = RegistryDeployment::new(package(now)?)?;
    let queries = deployment.prepare_scan(&source()?, ScanWindow::new(0, 10, 0)?)?;
    let mut wire = queries
        .enforced
        .first()
        .ok_or(TestError::Missing)?
        .source_manifest()
        .ok_or(TestError::Missing)?
        .clone();
    let digest = rsigma_antalya_runner::registry::processing_digest(&source()?)?;
    wire["source"]["sources"][0]["version"]["table_uuid"] =
        uuid::Uuid::from_u128(2).to_string().into();
    let (changed, _) = SourceManifest::restore(&wire)?;
    assert_eq!(
        rsigma_antalya_runner::registry::processing_digest(&changed)?,
        digest
    );
    wire["source"]["sources"][0]["column_mapping"]["site.id"] = "E".into();
    let (spoofed, _) = SourceManifest::restore(&wire)?;
    assert!(rsigma_antalya_runner::registry::processing_digest(&spoofed).is_err());
    assert!(
        deployment
            .prepare_scan(&spoofed, ScanWindow::new(0, 10, 0)?)
            .is_err()
    );
    Ok(())
}

#[test]
fn shared_scan_descriptor_retains_each_governed_members_exact_lease() -> Result<(), TestError> {
    use rsigma_antalya_runner::{
        batch::{BatchLimits, PreparedDetectionBatch},
        deployment::{Deployment, DeploymentConfig},
        output::{BatchMatchRun, BatchMemberRun},
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs() as i64;
    let p = package(now)?;
    let mut wire: serde_json::Value = serde_json::from_slice(p.bytes())?;
    wire["rules"][0]["content"]=format!("{RULE}\n---\ntitle: other\nid: other\nlogsource: {{category: test}}\ndetection: {{s: {{E: b}}, condition: s}}\n").into();
    let bytes = serde_json::to_vec(&wire)?;
    let decode = || PreparedPackage::decode(&bytes, p.scope(), p.context(), now);
    let package_id = decode()?.package_id().to_owned();
    let config = |id: &str| DeploymentConfig {
        tenant: "tenant".into(),
        stream: "stream".into(),
        release: "r1".into(),
        rule_id: id.into(),
        compiler: [7; 32],
        origin: 0,
        cadence: 10,
        allowed_lateness: 0,
        page_limit: 2,
        session_history: None,
    };
    let first = Deployment::compile_registry(
        config("target"),
        decode()?,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
    )?;
    let second = Deployment::compile_registry(
        config("other"),
        decode()?,
        rsigma_antalya_runner::CorrelationOutput::WindowAggregates,
    )?;
    let interval = first
        .schedule()
        .due(0, 10)?
        .next()
        .ok_or(TestError::Missing)??;
    let source = source()?;
    let batch = PreparedDetectionBatch::new(
        vec![
            first.prepare(&source, interval)?,
            second.prepare(&source, interval)?,
        ],
        BatchLimits::default(),
    )?;
    let approved = batch.authorize(
        antalya_rs::Endpoint::parse("http://127.0.0.1:1")?,
        antalya_rs::AuthorizationContext {
            receipt_id: "test".into(),
            expected_principal: "default".into(),
        },
    )?;
    let run = BatchMatchRun::new(
        &approved,
        "batch",
        &[
            BatchMemberRun {
                deployment: &first,
                logical_run: "first",
                contracts: None,
            },
            BatchMemberRun {
                deployment: &second,
                logical_run: "second",
                contracts: None,
            },
        ],
    )?;
    let descriptor = serde_json::to_value(run.descriptor())?;
    assert_eq!(descriptor["version"], 2);
    let members = descriptor["members"].as_array().ok_or(TestError::Missing)?;
    assert_eq!(members.len(), 2);
    for member in members {
        assert_eq!(member["registry"]["package_id"], package_id);
        assert_eq!(member["registry"]["valid_until"], now + 100);
    }
    Ok(())
}
