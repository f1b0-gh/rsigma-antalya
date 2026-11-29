#![deny(clippy::unwrap_used, clippy::expect_used)]

use rsigma_data::registry::{
    Context, ExceptionMode, ExceptionRevision, MAX_PACKAGE_BYTES, PreparedPackage, RawPackage,
    RegistryError, RuleFile, Scope, Snapshot, package_digest,
};

const RULE_ID: &str = "b4467492-8bdc-420f-a680-875f8eb47db2";
const OTHER_ID: &str = "a1c2d92a-9685-4c8c-98fc-87d064208648";
const CORR_ID: &str = "644e2406-de0f-43e1-888f-13359aeced20";
const COMMIT: &str = "b15265fde546fc209e6338d0aa2e5d2dce679098";
const OTHER_COMMIT: &str = "8762456abed928848e7c5622b9c556526495fd32";

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Eval(#[from] rsigma_eval::error::EvalError),
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}
type TestResult<T = ()> = Result<T, TestError>;

fn rule(id: &str, title: &str) -> String {
    format!(
        "title: {title}\nid: {id}\nlogsource: {{category: test}}\ndetection: {{sel: {{Event: login}}, condition: sel}}\n"
    )
}

fn exception(targets: &str, condition: &str) -> String {
    format!(
        "title: Approved administrator\nlogsource: {{category: test}}\nfilter: {{rules: {targets}, sel: {{User: admin, 'site.id|cased': paris}}, condition: {condition}}}\n"
    )
}

fn fixture() -> RawPackage {
    RawPackage {
        version: 1,
        commit: COMMIT.into(),
        scope: Scope {
            tenant: "tenant-1".into(),
            environment: "lab".into(),
            pipeline: "auth".into(),
        },
        context: Context {
            compiler: "c".repeat(64),
            processing: "d".repeat(64),
            catalogue: "e".repeat(64),
        },
        rules: vec![
            RuleFile {
                path: "rules/auth.yml".into(),
                content: rule(RULE_ID, "Login"),
            },
            RuleFile {
                path: "rules/other.yml".into(),
                content: format!("# Committed comment\r\n---\r\n{}", rule(OTHER_ID, "Other")),
            },
        ],
        snapshot: Snapshot {
            version: 1,
            tenant: "tenant-1".into(),
            generation: 11,
            issued_at: 100,
            valid_until: 300,
            exceptions: vec![ExceptionRevision {
                id: "approved-admin".into(),
                revision: 1,
                tenant: "tenant-1".into(),
                owner: "operations".into(),
                ticket: "OPS-42".into(),
                mode: ExceptionMode::Enforce,
                rule_commit: COMMIT.into(),
                rule_ids: vec![RULE_ID.into()],
                filter_yaml: exception(&format!("[{RULE_ID}]"), "not sel"),
                valid_from: 80,
                valid_until: 180,
                reason: "Change window".into(),
            }],
        },
    }
}

fn decode(raw: &RawPackage, now: i64) -> TestResult<PreparedPackage> {
    Ok(PreparedPackage::decode(
        &serde_json::to_vec(raw)?,
        &raw.scope,
        &raw.context,
        now,
    )?)
}

#[test]
fn active_filter_and_validity_are_identical_for_one_package_id() -> TestResult {
    let raw = fixture();
    let at_issue = decode(&raw, 100)?;
    let before_end = decode(&raw, 179)?;
    assert_eq!(at_issue.scope(), &raw.scope);
    assert_eq!(at_issue.context(), &raw.context);
    assert_eq!(at_issue.generation(), 11);
    assert_eq!(at_issue.valid_from(), 100);
    assert_eq!(at_issue.valid_until(), 180);
    assert_eq!(at_issue.rule_ids(), &[RULE_ID, OTHER_ID]);
    assert_eq!(at_issue.package_id(), before_end.package_id());
    assert_eq!(at_issue.yaml(), before_end.yaml());
    assert!(at_issue.yaml().contains(&raw.rules[0].content));
    assert!(at_issue.yaml().contains(&raw.rules[1].content));
    assert!(
        at_issue
            .yaml()
            .contains(&raw.snapshot.exceptions[0].filter_yaml)
    );
    assert!(matches!(
        decode(&raw, 99),
        Err(TestError::Registry(RegistryError::Validity))
    ));
    assert!(matches!(
        decode(&raw, 180),
        Err(TestError::Registry(RegistryError::Validity))
    ));
    Ok(())
}

#[test]
fn future_start_caps_lease_and_requires_new_snapshot() -> TestResult {
    let mut raw = fixture();
    raw.snapshot.exceptions[0].valid_from = 125;
    let before_start = decode(&raw, 124)?;
    assert_eq!(before_start.valid_until(), 125);
    assert!(!before_start.yaml().contains("User: admin"));
    assert!(matches!(
        decode(&raw, 125),
        Err(TestError::Registry(RegistryError::Validity))
    ));
    raw.snapshot.issued_at = 125;
    let active = decode(&raw, 125)?;
    assert!(active.yaml().contains("User: admin"));
    assert_eq!(active.valid_until(), 180);
    assert_ne!(before_start.package_id(), active.package_id());
    Ok(())
}

#[test]
fn expired_or_omitted_exceptions_do_not_modify_rules() -> TestResult {
    let mut raw = fixture();
    raw.snapshot.exceptions[0].valid_until = 100;
    raw.snapshot.exceptions[0].rule_commit = OTHER_COMMIT.into();
    let prepared = decode(&raw, 100)?;
    assert_eq!(prepared.valid_until(), 300);
    assert!(!prepared.yaml().contains("User: admin"));
    raw.snapshot.exceptions.clear();
    raw.snapshot.generation += 1;
    assert!(!decode(&raw, 100)?.yaml().contains("User: admin"));
    Ok(())
}

#[test]
fn active_stale_commit_refuses_instead_of_silently_dropping_exception() {
    let mut raw = fixture();
    raw.snapshot.exceptions[0].rule_commit = OTHER_COMMIT.into();
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::StaleCommit { .. }))
    ));
}

#[test]
fn exception_targets_are_exact_detection_ids_and_filter_is_an_exclusion() {
    for (targets, condition) in [
        ("any".into(), "not sel"),
        ("[]".into(), "not sel"),
        (format!("[{RULE_ID}, {OTHER_ID}]"), "not sel"),
        (format!("[{RULE_ID}, {RULE_ID}]"), "not sel"),
        (format!("[{RULE_ID}]"), "sel"),
        (format!("[{RULE_ID}]"), "not sel or sel"),
        (format!("[{RULE_ID}]"), "not not sel"),
    ] {
        let mut raw = fixture();
        raw.snapshot.exceptions[0].filter_yaml = exception(&targets, condition);
        assert!(
            matches!(
                decode(&raw, 100),
                Err(TestError::Registry(RegistryError::ExceptionFilter { .. }))
            ),
            "{targets} / {condition}"
        );
    }

    let mut raw = fixture();
    raw.rules[0].content.push_str(&format!("---\ntitle: Burst\nid: {CORR_ID}\ncorrelation: {{type: event_count, rules: [{RULE_ID}], timespan: 1m, condition: {{gte: 2}}}}\n"));
    raw.snapshot.exceptions[0].rule_ids = vec![CORR_ID.into()];
    raw.snapshot.exceptions[0].filter_yaml = exception(&format!("[{CORR_ID}]"), "not sel");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::ExceptionFilter { .. }))
    ));
}

#[test]
fn collection_rejects_shadowed_rule_ids_missing_ids_and_duplicate_ids() {
    for content in [
        raw_rule_without_id(),
        rule(RULE_ID, "Duplicate"),
        format!("{}name: {RULE_ID}\n", rule(OTHER_ID, "Shadow")),
    ] {
        let mut raw = fixture();
        raw.rules[1].content = content;
        assert!(matches!(
            decode(&raw, 100),
            Err(TestError::Registry(RegistryError::RuleIdentity))
        ));
    }
}

fn raw_rule_without_id() -> String {
    "title: Missing id\nlogsource: {category: test}\ndetection: {sel: {Event: login}, condition: sel}\n".into()
}

#[test]
fn exception_cannot_contain_collection_actions_or_another_document() {
    let mut raw = fixture();
    raw.snapshot.exceptions[0]
        .filter_yaml
        .push_str("---\naction: reset\n");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::ExceptionFilter { .. }))
    ));
}

#[test]
fn git_collection_actions_cannot_change_another_file_or_exception() -> TestResult {
    let mut raw = fixture();
    raw.rules[0].content = format!(
        "---\naction: global\nlogsource: {{product: windows}}\n---\n{}",
        raw.rules[0].content
    );
    let prepared = decode(&raw, 100)?;
    let result = rsigma_parser::parse_sigma_yaml(prepared.yaml()).map_err(RegistryError::from)?;
    assert_eq!(
        result.rules[0].logsource.product.as_deref(),
        Some("windows")
    );
    assert_eq!(result.rules[1].logsource.product, None);
    assert_eq!(
        result.filters[0]
            .logsource
            .as_ref()
            .and_then(|s| s.product.as_deref()),
        None
    );
    Ok(())
}

#[test]
fn diagnostics_filter_namespaces_and_runtime_options_refuse_package() {
    let mut raw = fixture();
    raw.rules[1].content.push_str("status: invalid-status\n");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Diagnostics(_)))
    ));
    let mut raw = fixture();
    raw.rules[0].content = raw.rules[0]
        .content
        .replace("sel: ", "__filter_0_v_sel: ")
        .replace("condition: sel", "condition: __filter_0_v_sel");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Filter(
            rsigma_data::FilterError::Namespace
        )))
    ));
    let mut raw = fixture();
    raw.snapshot.exceptions[0]
        .filter_yaml
        .push_str("clickhouse.query: SELECT 1\n");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Filter(
            rsigma_data::FilterError::Runtime
        )))
    ));
}

#[test]
fn strict_wire_requires_governance_keys_and_rejects_revocation_fields() -> TestResult {
    let raw = fixture();
    let bytes = serde_json::to_string(&raw)?;
    for changed in [
        bytes.replace("\"owner\":\"operations\",", ""),
        bytes.replace("\"ticket\":\"OPS-42\",", ""),
        bytes.replace("\"revision\":1", "\"revision\":1,\"revoked\":true"),
        bytes.replace("\"revision\":1", "\"revision\":1,\"revision\":2"),
    ] {
        assert!(matches!(
            PreparedPackage::decode(changed.as_bytes(), &raw.scope, &raw.context, 100),
            Err(RegistryError::Json(_))
        ));
    }
    Ok(())
}

#[test]
fn scope_context_and_byte_identity_detect_tampering() -> TestResult {
    let raw = fixture();
    let bytes = serde_json::to_vec(&raw)?;
    let mut wrong_scope = raw.scope.clone();
    wrong_scope.pipeline = "other".into();
    assert!(matches!(
        PreparedPackage::decode(&bytes, &wrong_scope, &raw.context, 100),
        Err(RegistryError::Scope)
    ));
    let mut wrong_context = raw.context.clone();
    wrong_context.catalogue = "a".repeat(64);
    assert!(matches!(
        PreparedPackage::decode(&bytes, &raw.scope, &wrong_context, 100),
        Err(RegistryError::Context)
    ));
    assert_eq!(
        package_digest(b"abc"),
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
    let original = PreparedPackage::decode(&bytes, &raw.scope, &raw.context, 100)?;
    let mut altered = raw.clone();
    altered.rules[0].content = altered.rules[0]
        .content
        .replace("Event: login", "Event: logout");
    assert_ne!(original.package_id(), decode(&altered, 100)?.package_id());
    let mut whitespace = bytes;
    whitespace.push(b'\n');
    let equivalent = PreparedPackage::decode(&whitespace, &raw.scope, &raw.context, 100)?;
    assert_ne!(original.package_id(), equivalent.package_id());
    assert_eq!(original.yaml(), equivalent.yaml());
    Ok(())
}

#[test]
fn malformed_paths_and_over_budget_input_are_refused() {
    for path in [
        "/abs.yml",
        "rules/../escape.yml",
        "rules//auth.yml",
        "rules\\auth.yml",
        "rules/auth.yml",
    ] {
        let mut raw = fixture();
        raw.rules[1].path = path.into();
        assert!(matches!(
            decode(&raw, 100),
            Err(TestError::Registry(RegistryError::Paths))
        ));
    }
    let raw = fixture();
    assert!(matches!(
        PreparedPackage::decode(
            &vec![b' '; MAX_PACKAGE_BYTES + 1],
            &raw.scope,
            &raw.context,
            100
        ),
        Err(RegistryError::Limit)
    ));
}

#[test]
fn adjacent_yaml_files_preserve_directives_and_inline_document_starts() -> TestResult {
    let mut raw = fixture();
    raw.rules[1].content = format!(
        "%YAML 1.2\n--- {{title: Other, id: {OTHER_ID}, logsource: {{category: test}}, detection: {{sel: {{Event: login}}, condition: sel}}}}\n"
    );
    let prepared = decode(&raw, 100)?;
    assert!(prepared.yaml().contains(&raw.rules[1].content));
    assert_eq!(prepared.rule_ids(), &[RULE_ID, OTHER_ID]);
    Ok(())
}

#[test]
fn explicit_yaml_document_end_remains_in_the_retained_source() -> TestResult {
    let mut raw = fixture();
    raw.rules[0].content.push_str("...\n");
    let prepared = decode(&raw, 100)?;
    assert!(prepared.yaml().contains(&raw.rules[0].content));
    assert_eq!(prepared.rule_ids(), &[RULE_ID, OTHER_ID]);
    Ok(())
}

#[test]
fn positional_sequences_do_not_substitute_for_wire_objects() -> TestResult {
    let raw = fixture();
    let mut value = serde_json::to_value(&raw)?;
    value["scope"] = serde_json::json!(["tenant-1", "lab", "auth"]);
    assert!(matches!(
        PreparedPackage::decode(&serde_json::to_vec(&value)?, &raw.scope, &raw.context, 100),
        Err(RegistryError::Json(_))
    ));
    let mut value = serde_json::to_value(&raw)?;
    value["rules"][0] = serde_json::json!([raw.rules[0].path, raw.rules[0].content]);
    assert!(matches!(
        PreparedPackage::decode(&serde_json::to_vec(&value)?, &raw.scope, &raw.context, 100),
        Err(RegistryError::Json(_))
    ));
    Ok(())
}

#[test]
fn aliases_cannot_expand_scalars_past_the_preparation_budget() {
    let mut raw = fixture();
    let references = vec!["*pad"; 1_024].join(", ");
    raw.rules[0].content.push_str(&format!(
        "x_pad: &pad '{}'\nx_refs: [{references}]\n",
        "a".repeat(4_096)
    ));
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Limit))
    ));
    let mut raw = fixture();
    raw.snapshot.exceptions[0].filter_yaml.push_str(&format!(
        "x_pad: &pad '{}'\nx_refs: [{references}]\n",
        "a".repeat(4_096)
    ));
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Limit))
    ));
}

#[test]
fn global_actions_cannot_amplify_collection_storage() {
    let mut raw = fixture();
    let mut base = format!("action: global\nx_pad: '{}'\n", "a".repeat(65_536));
    for index in 0..68 {
        base.push_str("---\n");
        base.push_str(&rule(&format!("slot-{index}"), "Shared defaults"));
    }
    raw.rules[0].content = base + "---\n" + &rule(RULE_ID, "Login");
    assert!(matches!(
        decode(&raw, 100),
        Err(TestError::Registry(RegistryError::Limit))
    ));
}

#[test]
fn bounded_aliases_and_literal_alias_characters_preserve_sigma_semantics() -> TestResult {
    let mut raw = fixture();
    raw.rules[0]
        .content
        .push_str("x_pad: &pad '!literal *alias'\nx_refs: [*pad]\nx_tag: !tag value\n");
    let prepared = decode(&raw, 100)?;
    assert!(prepared.yaml().contains(&raw.rules[0].content));
    assert_eq!(prepared.rule_ids(), &[RULE_ID, OTHER_ID]);
    Ok(())
}

fn site_fixture() -> Result<rsigma_data::registry::RawPackage, serde_json::Error> {
    serde_json::from_str(include_str!("../../tests/registry/fixtures/site-v1.json"))
}

fn site_decode(raw: &rsigma_data::registry::RawPackage) -> TestResult<PreparedPackage> {
    Ok(PreparedPackage::decode(
        &serde_json::to_vec(raw)?,
        &raw.scope,
        &raw.context,
        100,
    )?)
}

#[test]
fn site_observation_is_before_enforcement_and_uses_sigma_native_semantics() -> TestResult {
    use rsigma_data::registry::ExceptionMode;
    use rsigma_eval::{Engine, event::JsonEvent};
    use serde_json::json;
    let mut raw = site_fixture()?;
    let mut enforced = raw.snapshot.exceptions[0].clone();
    enforced.id = "enforced-paris".into();
    enforced.mode = ExceptionMode::Enforce;
    raw.snapshot.exceptions.push(enforced);
    let prepared = site_decode(&raw)?;
    assert_eq!(prepared.version(), 1);
    assert_eq!(prepared.observations().len(), 1);
    assert!(prepared.collection().filters.is_empty());
    assert!(prepared.original_collection().filters.is_empty());
    assert!(prepared.check_valid_at(180).is_err());
    let mut effective = Engine::new();
    effective.add_collection(prepared.collection())?;
    let mut original = Engine::new();
    original.add_collection(prepared.original_collection())?;
    let mut observe = Engine::new();
    observe.add_collection(&prepared.observations()[0].collection)?;
    for (site, excluded) in [
        (json!("paris"), true),
        (json!("lyon"), false),
        (json!("PARIS"), false),
        (json!(""), false),
        (json!(null), false),
    ] {
        let event = json!({"Event":"login", "User":"admin", "site":{"id":site}});
        assert_eq!(original.evaluate(&JsonEvent::borrow(&event)).len(), 1);
        assert_eq!(
            effective.evaluate(&JsonEvent::borrow(&event)).len(),
            usize::from(!excluded)
        );
        assert_eq!(
            observe.evaluate(&JsonEvent::borrow(&event)).len(),
            usize::from(excluded)
        );
    }
    for event in [
        json!({"Event":"login","User":"admin"}),
        json!({"Event":"login","User":"guest","site":{"id":"paris"}}),
    ] {
        assert_eq!(effective.evaluate(&JsonEvent::borrow(&event)).len(), 1);
        assert!(observe.evaluate(&JsonEvent::borrow(&event)).is_empty());
    }
    let unrelated = json!({"Event":"other","User":"admin","site":{"id":"paris"}});
    assert!(observe.evaluate(&JsonEvent::borrow(&unrelated)).is_empty());
    assert_eq!(prepared.observations()[0].id, "maintenance-paris");
    assert_eq!(prepared.observations()[0].revision, 1);
    assert!(
        prepared.observations()[0]
            .collection
            .correlations
            .is_empty()
    );
    Ok(())
}

#[test]
fn every_or_branch_requires_a_positive_exact_site_guard() -> TestResult {
    let original = site_fixture()?;
    for condition in [
        "not (site or behavior)",
        "not (not site and behavior)",
        "not (site and behavior or behavior)",
    ] {
        let mut raw = original.clone();
        raw.snapshot.exceptions[0].filter_yaml = raw.snapshot.exceptions[0]
            .filter_yaml
            .replace("not (site and behavior)", condition);
        assert!(matches!(
            site_decode(&raw),
            Err(TestError::Registry(RegistryError::SiteGuard { .. }))
        ));
    }
    for value in [
        "'*'",
        "null",
        "''",
        "Paris",
        "[paris, null]",
        "[paris, '*']",
    ] {
        let mut raw = original.clone();
        raw.snapshot.exceptions[0].filter_yaml = raw.snapshot.exceptions[0]
            .filter_yaml
            .replace("paris}", &format!("{value}}}"));
        assert!(site_decode(&raw).is_err(), "unguarded value {value}");
    }
    let mut raw = original;
    raw.snapshot.exceptions[0].filter_yaml = raw.snapshot.exceptions[0].filter_yaml.replace(
        "not (site and behavior)",
        "not ((site and behavior) or (site and not behavior))",
    );
    assert!(site_decode(&raw).is_ok());
    Ok(())
}

#[test]
fn observation_candidates_retain_shared_git_filter_semantics() -> TestResult {
    use rsigma_eval::{Engine, event::JsonEvent};
    let mut raw = site_fixture()?;
    raw.rules[0].content.push_str(&format!("---\ntitle: Shared exclusion\nlogsource: {{category: test}}\nfilter: {{rules: [{RULE_ID}], excluded: {{User: admin}}, condition: not excluded}}\n"));
    let prepared = site_decode(&raw)?;
    let mut observe = Engine::new();
    observe.add_collection(&prepared.observations()[0].collection)?;
    let event = serde_json::json!({"Event":"login","User":"admin","site":{"id":"paris"}});
    assert!(observe.evaluate(&JsonEvent::borrow(&event)).is_empty());
    assert!(prepared.observations()[0].collection.filters.is_empty());
    Ok(())
}

#[test]
fn current_site_protocol_is_v1_and_refuses_previous_formats() -> TestResult {
    let raw = site_fixture()?;
    let mut wire = serde_json::to_value(&raw)?;
    wire["version"] = 1.into();
    wire["snapshot"]["version"] = 1.into();
    let decode_wire = |wire: &serde_json::Value| -> TestResult<PreparedPackage> {
        Ok(PreparedPackage::decode(
            &serde_json::to_vec(wire)?,
            &raw.scope,
            &raw.context,
            100,
        )?)
    };
    let prepared = decode_wire(&wire)?;
    assert_eq!(prepared.version(), 1);
    assert_eq!(prepared.observations().len(), 1);
    for (outer, inner) in [(2, 2), (1, 2), (2, 1), (0, 1)] {
        let mut invalid = wire.clone();
        invalid["version"] = outer.into();
        invalid["snapshot"]["version"] = inner.into();
        assert!(decode_wire(&invalid).is_err());
    }
    let revision = &mut wire["snapshot"]["exceptions"][0];
    if let Some(fields) = revision.as_object_mut() {
        fields.remove("owner");
        fields.remove("ticket");
        fields.remove("mode");
        fields.insert("environment".into(), serde_json::Value::Null);
        fields.insert("pipeline".into(), serde_json::Value::Null);
    }
    assert!(decode_wire(&wire).is_err());
    Ok(())
}
