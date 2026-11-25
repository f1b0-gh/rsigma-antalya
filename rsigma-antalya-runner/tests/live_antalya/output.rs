//! Actual output decoding; the evidence references here are uncommitted fixture
//! metadata, not a claim of durable LO acceptance or retained analytics objects.
use super::*;
use rsigma_antalya_runner::{
    deployment::{Deployment, DeploymentConfig},
    output::{EvidenceKind, EvidenceRef, MatchRun, OutputError},
    source::{SourceManifest, SourceSpec, SourceVersion},
};

pub(super) async fn qualify(
    runner: &mut Runner,
    reader: &AntalyaClient,
    endpoint: &Endpoint,
    database: &str,
    admin: &AntalyaClient,
) -> TestResult {
    assert_eq!(admin.execute_command(query(format!("CREATE TABLE {database}.output_events ENGINE=MergeTree ORDER BY event_id AS SELECT *, toFloat64(2.5) AS n, toFloat64('inf') AS n_inf, toFloat64('-inf') AS n_neg, '-1e-999' AS n_tiny, toJSONString(map('event_id', event_id, 'User', User, 'E', E)) AS original FROM {database}.events"))?).await?.outcome, Outcome::Succeeded);
    let columns = metadata(reader, endpoint, database, "output_events").await?;
    let input = query("SELECT toString(uuid) AS identity FROM system.tables WHERE database={db:String} AND name='output_events'".into())?
        .parameter("db", Parameter::String(database.into()))?;
    let mut observation = reader
        .fetch_authorized_arrow(AuthorizedRequest::new(
            input,
            endpoint.clone(),
            Format::ArrowStream,
            grant(),
        )?)
        .await?;
    let mut uuid = None;
    while let Some(batch) = observation.next_batch().await? {
        let column = batch
            .column_by_name("identity")
            .and_then(|a| a.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        for value in column.iter() {
            if uuid.is_some() {
                return Err(TestError::Fixture);
            }
            uuid = Some(uuid::Uuid::parse_str(value.ok_or(TestError::Fixture)?)?);
        }
    }
    assert_eq!(observation.outcome(), Outcome::Succeeded);
    let source = SourceManifest::new(
        "events".into(),
        "alice".into(),
        "User".into(),
        "event_id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            database.into(),
            "output_events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid.ok_or(TestError::Fixture)?,
            },
            columns,
        )?],
    )?;
    // The fixture owner excludes writers during these reads. The prototype's
    // acquisition/retention service is not used or implicitly recreated here.
    let detection = "title: output\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";
    let empty = detection.replace("E: a", "E: z");
    let mut cases = vec![
        (
            detection.to_owned(),
            "49f487da-7466-4025-9ee0-55ac847e418c",
            2,
            None,
        ),
        (empty, "49f487da-7466-4025-9ee0-55ac847e418c", 0, None),
    ];
    for (selection, expected) in [
        ("E: a, n_tiny: 0", 2),
        ("E: a, n_inf|gte: .inf", 2),
        ("E: a, n_inf: .inf", 0),
        ("E: a, n_tiny|all: [0, 0.0]", 2),
        ("E: a, n_tiny|neq: [1, 'invalid']", 2),
    ] {
        cases.push((
            detection.replace("E: a", selection),
            "49f487da-7466-4025-9ee0-55ac847e418c",
            expected,
            None,
        ));
    }
    for (kind, condition, value) in [
        ("event_count", "gte: 2", serde_json::json!(2)),
        ("value_count", "gte: 1, field: n", serde_json::json!(1)),
        ("value_sum", "gte: 5, field: n", serde_json::json!(5.0)),
        ("value_avg", "gte: 2, field: n", serde_json::json!(2.5)),
        (
            "value_sum",
            "gte: 0, field: n_inf",
            serde_json::json!("Infinity"),
        ),
        (
            "value_avg",
            "lt: 0, field: n_neg",
            serde_json::json!("-Infinity"),
        ),
        ("value_median", "gte: 2, field: n", serde_json::json!(2.5)),
        (
            "value_percentile",
            "gte: 2, field: n, percentile: 75",
            serde_json::json!(2.5),
        ),
        ("temporal", "gte: 2", serde_json::json!(2)),
        ("temporal_ordered", "gte: 2", serde_json::json!(2)),
    ] {
        let (prefix, rules) = if kind.starts_with("temporal") {
            (
                format!(
                    "{detection}\n---\ntitle: other\nid: 00000000-0000-0000-0000-000000000003\nname: other\nlogsource: {{category: test}}\ndetection: {{sel: {{E: a}}, condition: sel}}"
                ),
                "selected, other",
            )
        } else {
            (detection.to_owned(), "selected")
        };
        cases.push((format!("{prefix}\n---\ntitle: correlation\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: {kind}\n  rules: [{rules}]\n  timespan: 1s\n  group-by: [User]\n  condition: {{{condition}}}\n"), "fefb414c-fd05-45ab-9008-71fd0530f12a", 1, Some((kind, value))));
    }
    for (kind, condition, value) in [
        (
            "value_sum",
            "gte: 0, field: n_inf",
            serde_json::json!("Infinity"),
        ),
        (
            "value_avg",
            "lt: 0, field: n_neg",
            serde_json::json!("-Infinity"),
        ),
        (
            "value_median",
            "eq: 0, field: n_tiny",
            serde_json::json!(0.0),
        ),
    ] {
        cases.push((format!("{detection}\n---\ntitle: session\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: {kind}\n  rules: [selected]\n  timespan: 1s\n  window: session\n  gap: 1s\n  group-by: [User]\n  condition: {{{condition}}}\n"), "fefb414c-fd05-45ab-9008-71fd0530f12a", 1, Some((kind, value))));
    }
    for (yaml, selected, expected, aggregate) in cases {
        let session = yaml.contains("window: session");
        let deployment = Deployment::compile(
            DeploymentConfig {
                tenant: "alice".into(),
                stream: "output".into(),
                release: "v1".into(),
                rule_id: selected.into(),
                compiler: [7; 32],
                origin: 1_794_312_000_000_000,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: session.then_some(1_794_311_998_000_000),
            },
            &yaml,
        )?;
        let interval = deployment
            .schedule()
            .due(
                1_794_312_000_000_000 + if session { 1_000_000 } else { 0 },
                1_794_312_001_000_000 + if session { 1_000_000 } else { 0 },
            )?
            .next()
            .ok_or(TestError::Fixture)??;
        let approved = deployment
            .prepare(&source, interval)?
            .authorize(endpoint.clone(), grant())?;
        let run = MatchRun::new(&deployment, &approved, "lo-output-fixture", None)?;
        let id = runner.admit(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        let wrong = antalya_rs::RecoveryReceipt::restore(
            Endpoint::parse(receipt.endpoint())?,
            receipt.query_id().into(),
            uuid::Uuid::new_v4().to_string(),
            receipt.principal().into(),
        )?;
        assert!(matches!(
            run.decode(&result, &wrong),
            Err(OutputError::Receipt)
        ));
        let mut cursor = run.decode(&result, &receipt)?;
        assert!(matches!(cursor.completion(), Err(OutputError::Incomplete)));
        let mut ids = Vec::new();
        while let Some(draft) = cursor.next_draft()? {
            ids.push(draft.id());
            let (kind, digest, bytes) = if let Some(manifest) = draft.contribution_manifest() {
                let mut content = Vec::new();
                let metadata = manifest.write(&mut content)?;
                let json: serde_json::Value = serde_json::from_slice(&content)?;
                let entries = json["events"].as_array().ok_or(TestError::Fixture)?;
                let temporal = aggregate
                    .as_ref()
                    .is_some_and(|(kind, _)| kind.starts_with("temporal"));
                assert_eq!(entries.len(), if temporal { 4 } else { 2 });
                assert_eq!(metadata.events(), entries.len() as u64);
                assert_eq!(metadata.bytes(), content.len() as u64);
                let mut expected_entries = Vec::new();
                let detections: &[&str] = if temporal {
                    &["other", "selected"]
                } else {
                    &["selected"]
                };
                for detection in detections {
                    for (id, timestamp) in [
                        (
                            "00000000-0000-0000-0000-000000000001",
                            1_794_312_000_100_000i64,
                        ),
                        (
                            "00000000-0000-0000-0000-000000000002",
                            1_794_312_000_900_000i64,
                        ),
                    ] {
                        expected_entries.push(serde_json::json!({"detection": detection, "event_id": id, "timestamp": timestamp}));
                    }
                }
                assert_eq!(entries, &expected_entries);
                (
                    EvidenceKind::Contributions {
                        events: metadata.events(),
                    },
                    metadata.digest(),
                    metadata.bytes(),
                )
            } else {
                (EvidenceKind::Event, [4; 32], 64)
            };
            let evidence = EvidenceRef::new(
                draft.evidence_scope(),
                "fixture:uncommitted",
                digest,
                bytes,
                kind,
            )?;
            let envelope = draft.attach(evidence)?;
            let json = serde_json::to_value(envelope)?;
            assert_eq!(json["version"], 1);
            assert_eq!(json["scope"]["tenant"], "alice");
            if let Some((kind, value)) = &aggregate {
                assert_eq!(json["aggregate"]["kind"], *kind);
                assert_eq!(&json["aggregate"]["value"], value);
                if kind.starts_with("temporal") {
                    assert_eq!(
                        json["aggregate"]["first_seen_micros"],
                        1_794_312_000_100_000i64
                    );
                    assert_eq!(
                        json["aggregate"]["last_seen_micros"],
                        1_794_312_000_900_000i64
                    );
                }
            } else {
                assert!(json["aggregate"].is_null());
            }
        }
        let completion = serde_json::to_value(cursor.completion()?)?;
        assert_eq!(completion["matches"], expected);
        assert_eq!(completion["query_id"], receipt.query_id());
        assert_eq!(completion["marker"], receipt.marker());
        assert_eq!(ids.len(), expected);
        if expected == 2 {
            assert_ne!(ids.first(), ids.last());
        }
        if expected == 1 {
            // Individually corrupt content metadata while retaining the exact
            // original scope. Caller assertions must not replace actual bytes.
            for field in ["digest", "bytes", "events"] {
                let draft = run
                    .decode(&result, &receipt)?
                    .next_draft()?
                    .ok_or(TestError::Fixture)?;
                let metadata = draft
                    .contribution_manifest()
                    .ok_or(TestError::Fixture)?
                    .digest()?;
                let mut digest = metadata.digest();
                if field == "digest" {
                    digest[0] ^= 1;
                }
                let evidence = EvidenceRef::new(
                    draft.evidence_scope(),
                    "fixture:uncommitted",
                    digest,
                    metadata.bytes() + u64::from(field == "bytes"),
                    EvidenceKind::Contributions {
                        events: metadata.events() + u64::from(field == "events"),
                    },
                )?;
                assert!(matches!(draft.attach(evidence), Err(OutputError::Evidence)));
            }
            let draft = run
                .decode(&result, &receipt)?
                .next_draft()?
                .ok_or(TestError::Fixture)?;
            let wrong_kind = EvidenceRef::new(
                draft.evidence_scope(),
                "fixture:uncommitted",
                [4; 32],
                64,
                EvidenceKind::Event,
            )?;
            assert!(matches!(
                draft.attach(wrong_kind),
                Err(OutputError::Evidence)
            ));
        }
        if expected > 0 {
            let draft = run
                .decode(&result, &receipt)?
                .next_draft()?
                .ok_or(TestError::Fixture)?;
            let mut scope = draft.evidence_scope();
            scope.tenant = "another-tenant";
            let evidence = EvidenceRef::new(
                scope,
                "fixture:uncommitted",
                [4; 32],
                64,
                EvidenceKind::Event,
            )?;
            assert!(matches!(draft.attach(evidence), Err(OutputError::Evidence)));
        }
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
    }
    qualify_events(runner, endpoint, &source, detection).await?;
    super::dispatch::qualify(reader, endpoint, &source, detection).await?;
    Ok(())
}
fn grant() -> AuthorizationContext {
    AuthorizationContext {
        receipt_id: "output-grant".into(),
        expected_principal: "team_dmz".into(),
    }
}

async fn qualify_events(
    runner: &mut Runner,
    endpoint: &Endpoint,
    source: &SourceManifest,
    detection: &str,
) -> TestResult {
    use rsigma_antalya_runner::CorrelationOutput;
    const ORIGIN: i64 = 1_794_312_000_000_000;
    const ROOT: &str = "fefb414c-fd05-45ab-9008-71fd0530f12a";
    for (kind, cap, mode) in [
        ("event_count", None, "none"),
        ("temporal", None, "none"),
        ("event_count", Some(1), "none"),
        ("temporal", Some(1), "none"),
        ("event_count", Some(1), "full"),
        ("event_count", Some(1), "refs"),
        ("temporal", Some(1), "full"),
        ("temporal", Some(1), "refs"),
    ] {
        let temporal = kind == "temporal";
        let (other, refs, threshold) = if temporal {
            (
                "---\ntitle: other\nname: other\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}\n",
                "selected, other",
                2,
            )
        } else {
            ("", "selected", 1)
        };
        let yaml = format!(
            "{detection}\n{other}---\ntitle: trace\nid: {ROOT}\ncorrelation: {{type: {kind}, rules: [{refs}], timespan: 1s, group-by: [User], condition: {{gte: {threshold}}}}}\n"
        );
        let yaml = if let Some(cap) = cap {
            yaml.replace(
                "title: trace",
                &format!("title: trace\nrsigma.max_group_entries: '{cap}'"),
            )
        } else {
            yaml
        };
        let yaml = yaml.replace("title: trace", &format!("title: trace\nrsigma.correlation_event_mode: {mode}\nrsigma.max_correlation_events: '2'"));
        let deployment = Deployment::compile_with_output(
            DeploymentConfig {
                tenant: "alice".into(),
                stream: "event-output".into(),
                release: "v1".into(),
                rule_id: ROOT.into(),
                compiler: [7; 32],
                origin: ORIGIN,
                cadence: 1_000_000,
                allowed_lateness: 0,
                page_limit: 1,
                session_history: Some(ORIGIN - 2_000_000),
            },
            &yaml,
            CorrelationOutput::Events,
        )?;
        let deployment =
            Deployment::restore(&deployment.encode()?, deployment.revision(), [7; 32])?;
        let interval = deployment
            .schedule()
            .due(ORIGIN, ORIGIN + 1_000_000)?
            .next()
            .ok_or(TestError::Fixture)??;
        let prepared = if mode == "none" {
            deployment.prepare(source, interval)?
        } else {
            deployment.prepare_with_originals(source, interval, "original")?
        };
        let approved = prepared.authorize(endpoint.clone(), grant())?;
        let run = MatchRun::new(&deployment, &approved, "event-output-fixture", None)?;
        let id = runner.admit(approved)?;
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        let mut cursor = run.decode(&result, &receipt)?;
        let mut rows = Vec::new();
        let mut identities = std::collections::HashSet::new();
        while let Some(draft) = cursor.next_draft()? {
            assert!(
                identities.insert(draft.id()),
                "dispatches must remain distinct"
            );
            let mut bytes = Vec::new();
            let manifest = draft
                .contribution_manifest()
                .ok_or(TestError::Fixture)?
                .write(&mut bytes)?;
            let reference = EvidenceRef::new(
                draft.evidence_scope(),
                "fixture:uncommitted",
                manifest.digest(),
                manifest.bytes(),
                EvidenceKind::Contributions {
                    events: manifest.events(),
                },
            )?;
            let envelope = serde_json::to_value(draft.attach(reference)?)?;
            if mode == "none" {
                assert!(envelope.get("display").is_none());
            } else {
                assert_eq!(envelope["display"]["mode"], mode);
                let events = envelope["display"]["events"]
                    .as_array()
                    .ok_or(TestError::Fixture)?;
                assert!(!events.is_empty() && events.len() <= 2);
                for event in events {
                    if mode == "full" {
                        assert_eq!(event["E"], "a");
                        assert_eq!(event["User"], "alice");
                        assert!(event["event_id"].is_string());
                    } else {
                        assert!(event["id"].is_string());
                        assert!(event["timestamp_micros"].is_i64());
                    }
                }
                // Temporal dispatch duplicates and display history survive the independent cap.
                if temporal || rows.len() == 1 {
                    assert_eq!(events.len(), 2);
                }
            }
            assert!(envelope["aggregate"].get("first_seen_micros").is_none());
            assert!(envelope["aggregate"].get("last_seen_micros").is_none());
            rows.push((
                envelope["aggregate"]["value"]
                    .as_f64()
                    .ok_or(TestError::Fixture)?,
                manifest.events(),
            ));
        }
        rows.sort_by_key(|a| a.1);
        let expected = match (temporal, cap.is_some()) {
            (true, true) => vec![(2.0, 2); 3],
            (true, false) => vec![(2.0, 2), (2.0, 3), (2.0, 4)],
            (false, true) => vec![(1.0, 1); 2],
            (false, false) => vec![(1.0, 1), (2.0, 2)],
        };
        assert_eq!(rows, expected, "{kind}");
        assert_eq!(
            serde_json::to_value(cursor.completion()?)?["matches"],
            expected.len()
        );
        drop(result);
        assert_eq!(runner.buffered_bytes(), 0);
    }
    Ok(())
}
