#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Endpoint};
use rsigma_antalya_runner::{
    PreparedSelect,
    batch::{BatchError, BatchLimits, PreparedDetectionBatch},
    source::{ScanWindow, SourceError, SourceManifest, SourceSpec, SourceVersion, prepare_scan},
};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error("missing fixture draft")]
    Missing,
}
const FIRST: &str = "11111111-1111-4111-8111-111111111111";
const SECOND: &str = "22222222-2222-4222-8222-222222222222";
fn drafts(tenant: &str, to: i64, second: &str) -> Result<Vec<PreparedSelect>, TestError> {
    let yaml = format!(
        "title: one\nid: {FIRST}\nlogsource: {{category: test}}\ndetection: {{s: {{E: match}}, condition: s}}\n---\ntitle: two\nid: {SECOND}\nlogsource: {{category: test}}\ndetection: {{s: {{E: '{second}'}}, condition: s}}\n"
    );
    Ok(prepare_scan(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &manifest(tenant)?,
        ScanWindow::new(0, to, 0)?,
    )?)
}
fn manifest(tenant: &str) -> Result<SourceManifest, SourceError> {
    let source = SourceSpec::new(
        "lake".into(),
        "events".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(1),
            snapshot_id: 42,
        },
        vec![
            ("id".into(), "String".into()),
            ("ts".into(), "DateTime64(6,'UTC')".into()),
            ("tenant".into(), "String".into()),
            ("E".into(), "String".into()),
        ],
    )?;
    SourceManifest::new(
        "events".into(),
        tenant.into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![source],
    )
}
#[test]
fn shares_source_once_and_binds_all_members_before_authorization() -> Result<(), TestError> {
    let batch = PreparedDetectionBatch::new(drafts("a", 1000, "other")?, BatchLimits::default())?;
    assert_eq!(
        batch
            .sql()
            .matches("RSigma: conflicting or empty event identity")
            .count(),
        1
    );
    assert_eq!(batch.sql().matches("FROM `lake`.`events`").count(), 1);
    assert!(batch.sql().contains("ARRAY JOIN"));
    assert!(batch.sql().contains("__rsigma_batch_rule"));
    assert_eq!(
        batch
            .members()
            .iter()
            .map(|m| m.rule_id())
            .collect::<Vec<_>>(),
        vec![FIRST, SECOND]
    );
    assert_eq!(
        batch
            .settings()
            .get("iceberg_snapshot_id")
            .map(String::as_str),
        Some("42")
    );
    assert!(
        matches!(batch.parameters().get("rsigma_tenant"), Some(antalya_rs::Parameter::String(value)) if value=="a")
    );
    let approved = batch.authorize(
        Endpoint::parse("http://127.0.0.1:8123")?,
        AuthorizationContext {
            receipt_id: "batch-receipt".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    assert_eq!(approved.members().len(), 2);
    assert_eq!(approved.receipt_id(), "batch-receipt");
    let mut reverse = drafts("a", 1000, "other")?;
    reverse.reverse();
    let again = PreparedDetectionBatch::new(reverse, BatchLimits::default())?.authorize(
        Endpoint::parse("http://127.0.0.1:8123")?,
        AuthorizationContext {
            receipt_id: "other-receipt".into(),
            expected_principal: "fixture".into(),
        },
    )?;
    assert_eq!(approved.fingerprint(), again.fingerprint());
    Ok(())
}
#[test]
fn refuses_duplicate_incompatible_and_oversized_batches() -> Result<(), TestError> {
    let first = drafts("a", 1000, "other")?
        .into_iter()
        .next()
        .ok_or(TestError::Missing)?;
    let duplicate = drafts("a", 1000, "other")?
        .into_iter()
        .next()
        .ok_or(TestError::Missing)?;
    assert!(matches!(
        PreparedDetectionBatch::new(vec![first, duplicate], BatchLimits::default()),
        Err(BatchError::DuplicateRule)
    ));
    for (tenant, to) in [("b", 1000), ("a", 1001)] {
        let first = drafts("a", 1000, "other")?
            .into_iter()
            .next()
            .ok_or(TestError::Missing)?;
        let other = drafts(tenant, to, "other")?
            .pop()
            .ok_or(TestError::Missing)?;
        assert!(matches!(
            PreparedDetectionBatch::new(vec![first, other], BatchLimits::default()),
            Err(BatchError::Incompatible)
        ));
    }
    assert!(matches!(
        PreparedDetectionBatch::new(
            drafts("a", 1000, "other")?,
            BatchLimits {
                max_query_bytes: 32,
                ..Default::default()
            }
        ),
        Err(BatchError::Limit)
    ));
    assert!(matches!(
        PreparedDetectionBatch::new(Vec::new(), BatchLimits::default()),
        Err(BatchError::Limit)
    ));
    Ok(())
}
#[test]
fn preserves_sql_looking_rule_literals_without_parsing_combined_sql() -> Result<(), TestError> {
    let text = "ARRAY JOIN __rsigma_batch_rule WHERE fake";
    let batch = PreparedDetectionBatch::new(drafts("a", 1000, text)?, BatchLimits::default())?;
    assert!(
        batch
            .sql()
            .to_ascii_lowercase()
            .contains(&text.to_ascii_lowercase())
    );
    assert_eq!(batch.members().len(), 2);
    Ok(())
}

#[test]
fn changed_predicate_changes_batch_fingerprint() -> Result<(), TestError> {
    let authorize = |value| -> Result<_, TestError> {
        Ok(
            PreparedDetectionBatch::new(drafts("a", 1000, value)?, BatchLimits::default())?
                .authorize(
                    Endpoint::parse("http://127.0.0.1:8123")?,
                    AuthorizationContext {
                        receipt_id: "grant".into(),
                        expected_principal: "fixture".into(),
                    },
                )?,
        )
    };
    assert_ne!(
        authorize("other")?.fingerprint(),
        authorize("changed")?.fingerprint()
    );
    Ok(())
}

#[test]
fn unsupported_unbound_converter_queries_are_not_silently_batched() -> Result<(), TestError> {
    let yaml = format!(
        "title: one\nid: {FIRST}\nlogsource: {{category: test}}\ndetection: {{s: {{E: match}}, condition: s}}\n---\ntitle: two\nid: {SECOND}\nlogsource: {{category: test}}\ndetection: {{s: {{E: other}}, condition: s}}\n"
    );
    let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
    backend.event_id_field = Some("id".into());
    backend.as_of_unix_micros = Some(1000);
    let raw = rsigma_antalya_runner::prepare(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        backend,
        Default::default(),
    )
    .map_err(BatchError::Preparation)?;
    assert!(matches!(
        PreparedDetectionBatch::new(raw, BatchLimits::default()),
        Err(BatchError::Unsupported)
    ));
    assert!(matches!(
        PreparedDetectionBatch::new(
            drafts("a", 1000, "other")?,
            BatchLimits {
                max_rules: 65,
                ..Default::default()
            }
        ),
        Err(BatchError::Limit)
    ));
    Ok(())
}

#[test]
fn correlations_retain_the_individual_execution_route() -> Result<(), TestError> {
    let yaml = format!(
        "title: one\nid: {FIRST}\nlogsource: {{category: test}}\ndetection: {{s: {{E: match}}, condition: s}}\n---\ntitle: count\nid: {SECOND}\ncorrelation: {{type: event_count, rules: [{FIRST}], timespan: 1s, condition: {{gte: 1}}}}\n"
    );
    let mut individual = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &manifest("a")?,
        ScanWindow::new(0, 1000, 1_000_000)?,
    )?;
    assert_eq!(individual.len(), 1);
    individual.push(
        drafts("a", 1000, "other")?
            .into_iter()
            .next()
            .ok_or(TestError::Missing)?,
    );
    assert!(matches!(
        PreparedDetectionBatch::new(individual, BatchLimits::default()),
        Err(BatchError::Unsupported)
    ));
    Ok(())
}

#[test]
fn sql_looking_physical_column_names_do_not_confuse_fragment_boundaries() -> Result<(), TestError> {
    let physical = "physical SELECT * FROM (SELECT * FROM __rsigma_input WHERE marker";
    let source = SourceSpec::new(
        "lake".into(),
        "events".into(),
        SourceVersion::Iceberg {
            table_uuid: uuid::Uuid::from_u128(1),
            snapshot_id: 42,
        },
        vec![
            ("id".into(), "String".into()),
            ("ts".into(), "DateTime64(6,'UTC')".into()),
            ("tenant".into(), "String".into()),
            (physical.into(), "String".into()),
        ],
    )?
    .with_column_mapping(std::collections::BTreeMap::from([
        ("id".into(), "id".into()),
        ("ts".into(), "ts".into()),
        ("tenant".into(), "tenant".into()),
        ("E".into(), physical.into()),
    ]))?;
    let source = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![source],
    )?;
    let yaml = format!(
        "title: one\nid: {FIRST}\nlogsource: {{category: test}}\ndetection: {{s: {{E: match}}, condition: s}}\n---\ntitle: two\nid: {SECOND}\nlogsource: {{category: test}}\ndetection: {{s: {{E: other}}, condition: s}}\n"
    );
    let individual = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &source,
        ScanWindow::new(0, 1000, 0)?,
    )?;
    let batch = PreparedDetectionBatch::new(individual, BatchLimits::default())?;
    assert!(batch.sql().contains(&format!("`{physical}`")));
    assert_eq!(
        batch
            .sql()
            .matches("RSigma: conflicting or empty event identity")
            .count(),
        1
    );
    Ok(())
}

#[test]
fn explicit_64_rule_groups_preserve_every_member_and_the_default_limit() -> Result<(), TestError> {
    fn many(count: u128) -> Result<Vec<PreparedSelect>, TestError> {
        let mut yaml = String::new();
        for index in 1..=count {
            if index != 1 {
                yaml.push_str("---\n");
            }
            yaml.push_str(&format!("title: member {index}\nid: {}\nlogsource: {{category: test}}\ndetection: {{s: {{E: match}}, condition: s}}\n", uuid::Uuid::from_u128(index)));
        }
        Ok(prepare_scan(
            &rsigma_parser::parse_sigma_yaml(&yaml)?,
            &manifest("a")?,
            ScanWindow::new(0, 1000, 0)?,
        )?)
    }
    assert!(matches!(
        PreparedDetectionBatch::new(many(64)?, BatchLimits::default()),
        Err(BatchError::Limit)
    ));
    let limits = BatchLimits {
        max_rules: 64,
        ..Default::default()
    };
    let batch = PreparedDetectionBatch::new(many(64)?, limits)?;
    assert_eq!(batch.members().len(), 64);
    assert!(batch.sql().contains("toUInt16(63)"));
    assert_eq!(
        batch
            .sql()
            .matches("RSigma: conflicting or empty event identity")
            .count(),
        1
    );
    assert!(matches!(
        PreparedDetectionBatch::new(many(65)?, limits),
        Err(BatchError::Limit)
    ));
    assert!(matches!(
        PreparedDetectionBatch::new(
            many(2)?,
            BatchLimits {
                max_rules: 65,
                ..limits
            }
        ),
        Err(BatchError::Limit)
    ));
    Ok(())
}
