//! Actual LO SDK signing; no grant issuance, authenticated receiver or WIC claim.
use super::*;
use lo_gnap_client::{ClientFlow, Config, SoftwareSigner};

fn original() -> Result<SnapshotPlan, Error> {
    Ok(SnapshotPlan::new_for_route(
        &deployment("tenant-a")?,
        Uuid::from_u128(2),
        ScanWindow::new(20, 30, 0)?,
        "https://catalog.example/v1/namespaces/team1/tables/events",
        SnapshotInput::new("ice", "security.events", Uuid::from_u128(1), 42)?,
    )?)
}

#[test]
fn existing_gnap_signer_preserves_original_body_and_limits_signature_expiry() -> Result<(), Error> {
    let plan = original()?;
    let original_intent = rsigma_antalya_runner::lo::SnapshotIntent::new(
        &plan,
        "events",
        "cold",
        Change::Acquire,
        "evidence/original-plan",
    )?;
    let intent = rsigma_antalya_runner::lo::SnapshotIntent::restore(&original_intent.arguments()?)?;
    intent.validate(&plan, "events", "cold")?;
    let key = lo_appkey::MlDsa44Key::from_seed(&[7; 32]);
    let binding = lo_appkey::Binding::new(
        lo_kernel::Aid([1; 32]),
        lo_appkey::Purpose::Application,
        b"hsig-lo-http-v1:catalog.example",
        0,
        90,
        200,
        key.public_key(),
    )?;
    let signer = SoftwareSigner::from_seed(&[7; 32], &binding.encode())?;
    let grant = serde_json::to_vec(&serde_json::json!({
        "client":{"key":signer.public_key()?},
        "access_token":{"access":["iceberg:tenant-a:events:commit"]}
    }))?;
    let mut flow = ClientFlow::new(
        Config {
            grant_uri: "https://catalog.example/gnap/grant".into(),
            authorization_origins: vec![],
            resource_origins: vec!["https://catalog.example".into()],
        },
        &grant,
        lo_gnap_core::BrowserSessionId("fixture".into()),
        100,
        200,
    )?;
    // Synthetic issued response exercises SDK composition, not actual AS trust.
    let issued = br#"{"access_token":{"value":"fixture-access","access":["iceberg:tenant-a:events:commit"],"expires_in":10}}"#;
    flow.receive(200, issued, 100)?;
    let request = flow.resource(
        0,
        "POST",
        plan.catalog_uri(),
        plan.change_body(intent.change())?,
        100,
    )?;
    assert!(request.requires_proof());
    assert_eq!(request.valid_until(), 110);
    let invocation = lo_tasks::domain_task::model::Invocation {
        composition: None,
        task: "original-task".into(),
        profile: "source".into(),
        profile_revision: "1".into(),
        delegation: None,
        intent: intent.intent_id()?,
        operation: intent.operation_name().into(),
        target: lo_tasks::domain_task::domain::Target {
            provider: "antalya".into(),
            tenant: "tenant-a".into(),
            subject: "events".into(),
        },
        arguments: intent.arguments()?,
        expected_version: None,
        expected_dependencies: Default::default(),
        evidence_revision: 1,
    };
    use lo_tasks::domain_task::Provider as _;
    let mut binding = super::lo::host::Provider.binding()?;
    binding.target = invocation.target.clone();
    use rsigma_antalya_runner::catalog::retention::dispatch::SnapshotRequest;
    let shared = std::sync::Arc::new(plan);
    SnapshotRequest::new(
        std::sync::Arc::clone(&shared),
        &invocation,
        &binding,
        request.clone(),
    )?;
    let mut changed = invocation.clone();
    changed.operation = "antalya.snapshot.release".into();
    assert!(
        SnapshotRequest::new(
            std::sync::Arc::clone(&shared),
            &changed,
            &binding,
            request.clone()
        )
        .is_err()
    );
    let mut changed = binding.clone();
    changed.target.tenant = "other".into();
    assert!(
        SnapshotRequest::new(
            std::sync::Arc::clone(&shared),
            &invocation,
            &changed,
            request.clone()
        )
        .is_err()
    );
    let plan = shared.as_ref();
    assert!(matches!(
        request.sign(&signer, 100, 111, "too-late"),
        Err(lo_gnap_client::Error::Time)
    ));
    let signed = request.sign(&signer, 100, 105, "original-snapshot")?;
    assert!(signed.headers.iter().any(|(name, _)| name == "signature"));
    plan.validate_change_request(intent.change(), &signed.method, &signed.uri, &signed.body)?;
    assert!(matches!(
        plan.validate_change_request(Change::Release, &signed.method, &signed.uri, &signed.body),
        Err(RetentionError::RequestMismatch)
    ));
    for (method, uri) in [
        ("GET", plan.catalog_uri()),
        ("POST", "https://other.example/v1/tables/events"),
    ] {
        assert!(matches!(
            plan.validate_change_request(Change::Acquire, method, uri, &signed.body),
            Err(RetentionError::RequestMismatch)
        ));
    }
    assert!(matches!(
        flow.resource(
            0,
            "POST",
            plan.catalog_uri(),
            plan.change_body(Change::Acquire)?,
            110
        ),
        Err(lo_gnap_client::Error::Expired)
    ));
    Ok(())
}

#[test]
fn extra_mutations_replaced_resources_and_nonoriginal_encoding_refuse() -> Result<(), Error> {
    let plan = original()?;
    let body = plan.change_body(Change::Acquire)?;
    for case in 0..5 {
        let mut changed: serde_json::Value = serde_json::from_slice(&body)?;
        match case {
            0 => changed["updates"]
                .as_array_mut()
                .ok_or(Error::Fixture)?
                .push(serde_json::json!({"action":"remove-snapshot-ref", "ref-name":"main"})),
            1 => changed["updates"][0]["snapshot-id"] = 43.into(),
            2 => changed["requirements"][0]["uuid"] = Uuid::from_u128(9).to_string().into(),
            3 => changed["requirements"] = serde_json::json!([]),
            _ => changed["updates"][0]["max-ref-age-ms"] = 1.into(),
        }
        assert!(matches!(
            plan.validate_change_request(
                Change::Acquire,
                "POST",
                plan.catalog_uri(),
                &serde_json::to_vec(&changed)?
            ),
            Err(RetentionError::RequestMismatch)
        ));
    }
    let mut spaced = body;
    spaced.push(b' ');
    assert!(matches!(
        plan.validate_change_request(Change::Acquire, "POST", plan.catalog_uri(), &spaced),
        Err(RetentionError::RequestMismatch)
    ));
    assert!(matches!(
        plan.validate_change_request(
            Change::Acquire,
            "POST",
            plan.catalog_uri(),
            &vec![0; MAX_PLAN_BYTES + 1]
        ),
        Err(RetentionError::Limit)
    ));
    Ok(())
}

#[test]
fn successful_response_validation_is_shared_with_native_transport_consumers() -> Result<(), Error> {
    let plan = original()?;
    let body = serde_json::to_vec(&serde_json::json!({"metadata":{
        "format-version":2, "table-uuid":plan.table_uuid(),
        "snapshots":[{"snapshot-id":42}],
        "refs":{plan.tag():{"snapshot-id":42,"type":"tag","max-ref-age-ms":i64::MAX}}
    }}))?;
    let proof = plan.verify_change_response(Change::Acquire, reqwest::StatusCode::OK, &body)?;
    assert_eq!(proof.change(), Change::Acquire);
    assert_eq!(
        proof.response_digest(),
        <[u8; 32]>::from(Sha256::digest(&body))
    );
    assert!(matches!(
        plan.verify_change_response(Change::Acquire, reqwest::StatusCode::CONFLICT, &body),
        Err(RetentionError::Uncertain(_))
    ));
    assert!(matches!(
        plan.verify_change_response(Change::Release, reqwest::StatusCode::OK, &body),
        Err(RetentionError::Uncertain(_))
    ));
    assert!(matches!(
        plan.verify_change_response(Change::Acquire, reqwest::StatusCode::OK, b"{}"),
        Err(RetentionError::Uncertain(_))
    ));
    Ok(())
}
