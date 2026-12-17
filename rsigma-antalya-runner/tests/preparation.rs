#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Endpoint};
use rsigma_antalya_runner::{Error, PreparationLimits, Resource, prepare, prepare_with_limits};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Prepare(#[from] Error),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error("missing prepared query")]
    Missing,
}

const RULE: &str = "title: detection\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";

const CORRELATION_RULES: &str = "title: source\nname: source\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: correlation\nid: 49f487da-7466-4025-9ee0-55ac847e418d\ncorrelation: {type: event_count, rules: [source], group-by: [User], timespan: 1m, condition: {gte: 2}}";

#[test]
fn correlation_planning_defaults_are_retained_before_authorization() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(CORRELATION_RULES)?;
    let prepared = prepare(&rules, backend(), BTreeMap::new())?;
    let correlation = prepared
        .iter()
        .find(|query| query.rule_id() == "49f487da-7466-4025-9ee0-55ac847e418d")
        .ok_or(TestError::Missing)?;
    assert_eq!(
        correlation
            .settings()
            .get("optimize_group_by_function_keys")
            .map(String::as_str),
        Some("0")
    );
    assert_eq!(
        correlation
            .settings()
            .get("optimize_and_compare_chain")
            .map(String::as_str),
        Some("0")
    );
    assert!(!correlation.sql().contains(" SETTINGS "));
    assert!(matches!(
        prepare_with_limits(
            &rules,
            backend(),
            BTreeMap::new(),
            PreparationLimits {
                max_settings: 2,
                ..Default::default()
            }
        ),
        Err(Error::Limit(Resource::Settings))
    ));
    Ok(())
}

#[test]
fn correlation_planning_host_overrides_only_implicit_defaults() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(CORRELATION_RULES)?;
    for name in [
        "optimize_group_by_function_keys",
        "optimize_and_compare_chain",
    ] {
        let host = BTreeMap::from([(name.into(), "1".into())]);
        let prepared = prepare(&rules, backend(), host.clone())?;
        assert!(!prepared.is_empty());
        assert!(
            prepared
                .iter()
                .all(|query| query.settings().get(name).map(String::as_str) == Some("1"))
        );

        let mut explicit = backend();
        explicit.settings.push((name.into(), "0".into()));
        assert!(matches!(
            prepare(&rules, explicit, host),
            Err(Error::SettingConflict)
        ));

        let mut explicit = backend();
        explicit.settings.push((name.into(), "1".into()));
        let prepared = prepare(&rules, explicit, BTreeMap::new())?;
        assert!(
            prepared
                .iter()
                .all(|query| query.settings().get(name).map(String::as_str) == Some("1"))
        );
    }
    Ok(())
}

#[test]
fn correlation_planning_defaults_are_included_in_setting_byte_limits() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(CORRELATION_RULES)?;
    let bytes = "precise_float_parsing".len()
        + 1
        + "optimize_group_by_function_keys".len()
        + 1
        + "optimize_and_compare_chain".len()
        + 1
        + "max_query_size".len()
        + "1048595".len();
    let limits = PreparationLimits {
        max_settings: 4,
        max_setting_bytes: bytes,
        ..Default::default()
    };
    assert!(prepare_with_limits(&rules, backend(), BTreeMap::new(), limits).is_ok());
    assert!(matches!(
        prepare_with_limits(
            &rules,
            backend(),
            BTreeMap::new(),
            PreparationLimits {
                max_setting_bytes: bytes - 1,
                ..limits
            }
        ),
        Err(Error::Limit(Resource::SettingBytes))
    ));
    Ok(())
}

#[test]
fn converted_select_has_frozen_settings_and_fresh_attempt_identity() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let options = HashMap::from([
        ("as_of_unix_micros".into(), "1794312000000000".into()),
        ("event_id_field".into(), "event_id".into()),
        ("settings".into(), "max_threads=2".into()),
        ("object_storage_cluster".into(), "swarm".into()),
    ]);
    let host = BTreeMap::from([
        ("max_threads".into(), "2".into()),
        ("readonly".into(), "1".into()),
    ]);
    let mut first = prepare(
        &rules,
        ClickHouseBackend::from_options(&options),
        host.clone(),
    )?;
    let second = prepare(&rules, ClickHouseBackend::from_options(&options), host)?;
    let draft = first.pop().ok_or(TestError::Missing)?;
    let retry = second.first().ok_or(TestError::Missing)?;
    assert!(draft.sql().starts_with("SELECT "));
    assert!(!draft.sql().contains("SETTINGS"));
    assert!(!draft.sql().ends_with(';'));
    assert_eq!(
        draft
            .settings()
            .get("precise_float_parsing")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(
        draft
            .settings()
            .get("object_storage_cluster")
            .map(String::as_str),
        Some("swarm")
    );
    assert_ne!(draft.query_id(), retry.query_id());
    let id = draft.query_id().to_owned();
    let approved = draft.authorize(
        Endpoint::parse("http://127.0.0.1:8123")?,
        AuthorizationContext {
            receipt_id: "receipt".into(),
            expected_principal: "reader".into(),
        },
    )?;
    assert_eq!(approved.query_id(), id);
    assert_eq!(approved.receipt_id(), "receipt");
    Ok(())
}

fn backend() -> ClickHouseBackend {
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_micros = Some(1_794_312_000_000_000);
    backend.event_id_field = Some("event_id".into());
    backend
}

#[test]
fn conflicting_settings_are_rejected_before_authorization() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let mut backend = backend();
    backend.settings.push(("max_threads".into(), "4".into()));
    assert!(matches!(
        prepare(
            &rules,
            backend,
            BTreeMap::from([("max_threads".into(), "2".into())])
        ),
        Err(Error::SettingConflict)
    ));
    Ok(())
}

#[test]
fn required_numeric_setting_is_bounded_and_cannot_be_disabled() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    assert!(matches!(
        prepare(
            &rules,
            backend(),
            BTreeMap::from([("precise_float_parsing".into(), "0".into())])
        ),
        Err(Error::SettingConflict)
    ));
    let bytes = "precise_float_parsing".len() + 1 + "max_query_size".len() + "1048595".len();
    let exact = PreparationLimits {
        max_settings: 2,
        max_setting_bytes: bytes,
        ..Default::default()
    };
    assert!(prepare_with_limits(&rules, backend(), BTreeMap::new(), exact).is_ok());
    assert!(matches!(
        prepare_with_limits(
            &rules,
            backend(),
            BTreeMap::new(),
            PreparationLimits {
                max_settings: 0,
                ..exact
            }
        ),
        Err(Error::Limit(Resource::Settings))
    ));
    assert!(matches!(
        prepare_with_limits(
            &rules,
            backend(),
            BTreeMap::new(),
            PreparationLimits {
                max_setting_bytes: bytes - 1,
                ..exact
            }
        ),
        Err(Error::Limit(Resource::SettingBytes))
    ));
    Ok(())
}

#[test]
fn lifecycle_settings_cannot_enter_through_conversion() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for key in [
        "log_comment",
        "log_queries",
        "output_format_arrow_compression_method",
        "query_id",
        "access_token",
    ] {
        let mut backend = backend();
        backend
            .settings
            .push((key.into(), "sensitive-value".into()));
        assert!(
            matches!(
                prepare(&rules, backend, BTreeMap::new()),
                Err(Error::Client(_))
            ),
            "reserved key {key}"
        );
    }
    Ok(())
}

#[test]
fn historical_execution_requires_clock_and_identity() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let mut missing_clock = backend();
    missing_clock.as_of_unix_micros = None;
    assert!(matches!(
        prepare(&rules, missing_clock, BTreeMap::new()),
        Err(Error::MissingEvaluationTime)
    ));
    let mut missing_identity = backend();
    missing_identity.event_id_field = None;
    assert!(matches!(
        prepare(&rules, missing_identity, BTreeMap::new()),
        Err(Error::MissingEventIdentity)
    ));
    let rules = rsigma_parser::parse_sigma_yaml(
        &RULE.replace("id: 49f487da-7466-4025-9ee0-55ac847e418c\n", ""),
    )?;
    assert!(matches!(
        prepare(&rules, backend(), BTreeMap::new()),
        Err(Error::MissingRuleIdentity)
    ));
    Ok(())
}

#[test]
fn preparation_limits_fail_with_typed_resource_errors() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for (limits, resource) in [
        (
            PreparationLimits {
                max_rules: 0,
                ..Default::default()
            },
            Resource::Rules,
        ),
        (
            PreparationLimits {
                max_query_bytes: 1,
                ..Default::default()
            },
            Resource::QueryBytes,
        ),
        (
            PreparationLimits {
                max_total_sql_bytes: 1,
                ..Default::default()
            },
            Resource::TotalSqlBytes,
        ),
        (
            PreparationLimits {
                max_settings: 0,
                ..Default::default()
            },
            Resource::Settings,
        ),
        (
            PreparationLimits {
                max_setting_bytes: 1,
                ..Default::default()
            },
            Resource::SettingBytes,
        ),
    ] {
        let result = prepare_with_limits(
            &rules,
            backend(),
            BTreeMap::from([("readonly".into(), "1".into())]),
            limits,
        );
        assert!(
            matches!(result, Err(Error::Limit(actual)) if actual == resource),
            "{resource:?}"
        );
    }
    Ok(())
}

#[test]
fn partial_collections_cannot_become_deployments() -> Result<(), TestError> {
    let mut rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    rules
        .diagnostics
        .push(rsigma_parser::CollectionDiagnostic::warning(
            rsigma_parser::DiagnosticKind::Metadata,
            "ignored invalid metadata",
        ));
    assert!(matches!(
        prepare(&rules, backend(), BTreeMap::new()),
        Err(Error::CollectionDiagnostics)
    ));
    Ok(())
}

#[test]
fn debugging_preserves_causes_without_printing_rule_or_setting_values() -> Result<(), TestError> {
    use std::error::Error as _;
    let rules = rsigma_parser::parse_sigma_yaml(&RULE.replace("E: a", "E: confidential-literal"))?;
    let draft = prepare(
        &rules,
        backend(),
        BTreeMap::from([("custom_setting".into(), "sensitive-value".into())]),
    )?;
    assert!(!format!("{draft:?}").contains("confidential-literal"));
    assert!(!format!("{draft:?}").contains("sensitive-value"));
    let mut invalid = backend();
    invalid
        .settings
        .push(("access_token".into(), "secret-token".into()));
    let Err(error) = prepare(&rules, invalid, BTreeMap::new()) else {
        return Err(TestError::Missing);
    };
    assert!(error.source().is_some());
    assert!(!format!("{error:?}: {error}").contains("secret-token"));
    Ok(())
}

#[test]
fn inline_setting_override_cannot_bypass_request_settings() -> Result<(), TestError> {
    static OVERRIDE_CONFIG: rsigma_convert::TextQueryConfig = rsigma_convert::TextQueryConfig {
        and_token: "AND 1 SETTINGS log_queries=0 --",
        ..rsigma_convert::backends::clickhouse::CLICKHOUSE_CONFIG
    };
    let rules = rsigma_parser::parse_sigma_yaml(&RULE.replace("E: a", "E: a, User: alice"))?;
    let mut backend = backend();
    backend.config = &OVERRIDE_CONFIG;
    assert!(matches!(
        prepare(&rules, backend, BTreeMap::new()),
        Err(Error::Statement)
    ));
    Ok(())
}

#[test]
fn preparation_keeps_queries_separate_and_sql_like_literals_intact() -> Result<(), TestError> {
    let second = RULE
        .replace(
            "49f487da-7466-4025-9ee0-55ac847e418c",
            "fefb414c-fd05-45ab-9008-71fd0530f12a",
        )
        .replace(
            "E: a",
            "E|cased: '{rule.title}; SETTINGS log_comment=spoof'",
        );
    let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}\n---\n{second}"))?;
    let drafts = prepare(&rules, backend(), BTreeMap::new())?;
    assert_eq!(drafts.len(), 2);
    assert!(drafts.iter().any(|draft| {
        // Case-sensitive matching retains the original bytes. The placeholder,
        // semicolon and setting-shaped text remain literal query data.
        draft
            .sql()
            .contains("'{rule.title}; SETTINGS log_comment=spoof'")
    }));
    for draft in drafts {
        assert!(!draft.sql().ends_with(';'));
    }
    Ok(())
}

#[test]
fn approximate_sessions_and_unprojected_json_are_not_publishable_profiles() -> Result<(), TestError>
{
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let mut approximate = backend();
    approximate.allow_approximate_session = true;
    assert!(matches!(
        prepare(&rules, approximate, BTreeMap::new()),
        Err(Error::UnsupportedProfile)
    ));
    let mut json = backend();
    json.json_field = Some("data".into());
    assert!(matches!(
        prepare(&rules, json, BTreeMap::new()),
        Err(Error::UnsupportedProfile)
    ));
    Ok(())
}

#[test]
fn json_text_preparation_retains_mandatory_guards() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let mut raw = backend();
    raw.json_string_field = Some("data".into());
    let prepared = prepare(&rules, raw, BTreeMap::new())?;
    assert_eq!(prepared.len(), 1);
    assert!(prepared[0].sql().contains("JSONExtract"));
    Ok(())
}

#[test]
fn correlation_event_preparation_retains_dispatch_identity_and_limits() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(CORRELATION_RULES)?;
    let prepared = rsigma_antalya_runner::prepare_with_output(
        &rules,
        backend(),
        BTreeMap::new(),
        PreparationLimits::default(),
        rsigma_antalya_runner::CorrelationOutput::Events,
    )?;
    let query = prepared
        .iter()
        .find(|q| q.rule_id() == "49f487da-7466-4025-9ee0-55ac847e418d")
        .ok_or(TestError::Missing)?;
    assert!(query.sql().contains("AS correlation_dispatch"));
    assert!(query.sql().contains("AS correlation_value"));
    assert!(!query.sql().contains(" SETTINGS "));
    let limits = PreparationLimits {
        max_query_bytes: 100,
        ..Default::default()
    };
    assert!(matches!(
        rsigma_antalya_runner::prepare_with_output(
            &rules,
            backend(),
            BTreeMap::new(),
            limits,
            rsigma_antalya_runner::CorrelationOutput::Events,
        ),
        Err(Error::Limit(Resource::QueryBytes))
    ));
    Ok(())
}

#[test]
fn query_parser_bound_is_frozen_with_the_preparation_limit() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    for bound in [4096, 1_048_576] {
        let limits = PreparationLimits {
            max_query_bytes: bound,
            ..Default::default()
        };
        let prepared = prepare_with_limits(&rules, backend(), BTreeMap::new(), limits)?;
        let query = prepared.first().ok_or(TestError::Missing)?;
        assert_eq!(
            query.settings().get("max_query_size"),
            Some(&(bound + "\nFORMAT ArrowStream".len()).to_string())
        );
        assert!(!query.sql().contains(" SETTINGS "));
    }
    Ok(())
}

#[test]
fn explicit_query_parser_bound_is_enforced_before_authorization() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let host = |value: &str| BTreeMap::from([("max_query_size".into(), value.into())]);
    let prepared = prepare(&rules, backend(), host("4096"))?;
    let exact =
        prepared.first().ok_or(TestError::Missing)?.sql().len() + "\nFORMAT ArrowStream".len();
    assert!(prepare(&rules, backend(), host(&exact.to_string())).is_ok());
    assert!(matches!(
        prepare(&rules, backend(), host(&(exact - 1).to_string())),
        Err(Error::Limit(Resource::QueryBytes))
    ));
    assert_eq!(
        prepared
            .first()
            .ok_or(TestError::Missing)?
            .settings()
            .get("max_query_size")
            .map(String::as_str),
        Some("4096")
    );
    assert!(matches!(
        prepare(&rules, backend(), host("1")),
        Err(Error::Limit(Resource::QueryBytes))
    ));
    assert!(matches!(
        prepare(&rules, backend(), host("0")),
        Err(Error::InvalidLimits)
    ));
    let error = prepare(&rules, backend(), host("invalid"))
        .err()
        .ok_or(TestError::Missing)?;
    assert!(
        std::error::Error::source(&error)
            .is_some_and(|cause| cause.downcast_ref::<std::num::ParseIntError>().is_some())
    );
    Ok(())
}

#[test]
fn approximate_distinct_is_prepared_with_explicit_provenance() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(
        &CORRELATION_RULES
            .replace("type: event_count", "type: value_count")
            .replace("condition: {gte: 2}", "condition: {field: Value, gte: 2}"),
    )?;
    let defaults = prepare(&rules, backend(), BTreeMap::new())?;
    assert!(defaults.iter().any(|q| q.sql().contains("uniqExact(")));
    let mut estimate = backend();
    estimate.distinct_mode = rsigma_antalya_runner::DistinctMode::Hll;
    let prepared = prepare(&rules, estimate, BTreeMap::new())?;
    let query = prepared
        .iter()
        .find(|q| q.rule_id() == "49f487da-7466-4025-9ee0-55ac847e418d")
        .ok_or(TestError::Missing)?;
    assert!(query.sql().contains("uniqCombined64(17)("));
    Ok(())
}

#[test]
fn approximate_distinct_qualification_keeps_supported_contracts() -> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(
        &CORRELATION_RULES
            .replace("type: event_count", "type: value_count")
            .replace("condition: {gte: 2}", "condition: {field: User, gte: 2}"),
    )?;
    let contract = rsigma_data::Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["E"],"column":"E","type":"string"},"User":{"path":["User"],"column":"User","type":"string"}}}"#)?;
    let columns = BTreeMap::from([
        ("E".into(), "String".into()),
        ("User".into(), "String".into()),
        ("timestamp".into(), "DateTime64(6, 'UTC')".into()),
        ("event_id".into(), "String".into()),
    ]);
    let mut estimate = backend();
    estimate.distinct_mode = rsigma_antalya_runner::DistinctMode::Hll;
    let qualified = rsigma_data::qualify(&contract, &rules, &columns, estimate)?;
    assert!(
        qualified.report().is_compatible(),
        "{:?}",
        qualified.report()
    );
    Ok(())
}

#[test]
fn approval_binds_submicrosecond_cutoffs_even_with_identical_detection_sql() -> Result<(), TestError>
{
    let rules = rsigma_parser::parse_sigma_yaml(RULE)?;
    let approved = |cutoff| -> Result<_, TestError> {
        let mut b = backend();
        b.as_of_unix_micros = None;
        b.as_of_unix_nanos = Some(cutoff);
        let draft = prepare(&rules, b, BTreeMap::new())?
            .pop()
            .ok_or(TestError::Missing)?;
        Ok(draft.authorize(
            Endpoint::parse("http://127.0.0.1:8123")?,
            AuthorizationContext {
                receipt_id: "receipt".into(),
                expected_principal: "reader".into(),
            },
        )?)
    };
    let a = approved(-2)?;
    let b = approved(-1)?;
    assert_eq!(a.evaluation_time_micros(), b.evaluation_time_micros());
    assert_eq!(a.evaluation_time_nanos(), Some(-2));
    assert_ne!(a.fingerprint(), b.fingerprint());
    assert_eq!(a.fingerprint(), approved(-2)?.fingerprint());
    Ok(())
}

#[test]
fn nanosecond_plans_require_an_exact_event_clock_but_allow_coarser_fallbacks() {
    let mut backend = ClickHouseBackend::new();
    backend.as_of_unix_nanos = Some(0);
    backend.timestamp_field = "ts".into();
    for ty in ["DateTime", "DateTime64(6, 'UTC')"] {
        assert!(
            backend
                .validate_correlation_timestamp([("ts", ty)])
                .is_err()
        );
        assert!(backend.validate_clock_candidate([("ts", ty)]).is_ok());
    }
    assert!(
        backend
            .validate_correlation_timestamp([("ts", "DateTime64(9, 'UTC')")])
            .is_ok()
    );
}
