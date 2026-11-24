#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use rsigma_data::{Contract, qualify};
use std::collections::BTreeMap;
const RULE: &str = "title: input\nname: input\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}\n";
const FILTER: &str = "---\ntitle: exclude\nlogsource: {category: test}\nfilter: {rules: [input], sel: {User: admin}, condition: not sel}\n";
#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
}
#[test]
fn filters_are_expanded_before_qualification_and_mapping() -> Result<(), TestError> {
    let contract=Contract::from_json(br#"{"version":1,"dataset":"test","logsource":{"category":"test"},"fields":{"E":{"path":["e"],"column":"event","type":"string"},"User":{"path":["u"],"column":"actor","type":"string"}}}"#)?;
    let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{FILTER}"))?;
    assert!(rules.diagnostics.is_empty());
    let columns = BTreeMap::from([
        ("event".into(), "String".into()),
        ("actor".into(), "String".into()),
    ]);
    let qualified = qualify(&contract, &rules, &columns, ClickHouseBackend::new())?;
    assert!(
        qualified.report().is_compatible(),
        "{:?}",
        qualified.report()
    );
    assert_eq!(
        qualified.report().rules[0]
            .fields
            .get("User")
            .map(String::as_str),
        Some("actor")
    );
    let mut missing = columns;
    missing.remove("actor");
    assert!(
        !qualify(&contract, &rules, &missing, ClickHouseBackend::new())?
            .report()
            .is_compatible()
    );
    Ok(())
}

#[test]
fn invalid_filter_targets_and_semantic_mismatches_are_typed() -> Result<(), TestError> {
    use rsigma_data::{FilterError, expand_filters};
    for (yaml, kind) in [
        (
            format!("{RULE}{}", FILTER.replace("[input]", "[unknown]")),
            "target",
        ),
        (
            format!(
                "{RULE}{}",
                FILTER.replace("category: test", "category: other")
            ),
            "logsource",
        ),
        (
            format!(
                "{RULE}{}",
                FILTER.replace("title: exclude", "title: exclude\nsigma-version: 3")
            ),
            "version",
        ),
        (
            format!(
                "{RULE}{}",
                FILTER.replace("condition: not sel", "condition: unknown")
            ),
            "diagnostics",
        ),
        (
            format!(
                "{}{FILTER}",
                RULE.replace("sel: {E: a}", "sel: {E: a}, __filter_0_v_sel: {E: b}")
            ),
            "namespace",
        ),
        (
            format!(
                "{RULE}---\n{}{}",
                RULE.replace("title: input", "title: duplicate"),
                FILTER
            ),
            "target",
        ),
        (
            format!("{}{FILTER}", RULE.replace("name: input\n", "")),
            "target",
        ),
    ] {
        let collection = rsigma_parser::parse_sigma_yaml(&yaml)?;
        if kind != "diagnostics" {
            assert!(
                collection.diagnostics.is_empty(),
                "{:?}",
                collection.diagnostics
            );
        }
        let error = expand_filters(&collection).err();
        assert!(
            matches!(
                (kind, error),
                ("target", Some(FilterError::Target))
                    | ("logsource", Some(FilterError::Logsource))
                    | ("version", Some(FilterError::Version))
                    | ("diagnostics", Some(FilterError::Diagnostics))
                    | ("namespace", Some(FilterError::Namespace))
            ),
            "{kind}"
        );
    }
    Ok(())
}
#[test]
fn filter_expansion_is_once_only_and_preserves_hidden_selector_semantics() -> Result<(), TestError>
{
    let collection = rsigma_parser::parse_sigma_yaml(&format!(
        "{RULE}{}",
        FILTER.replace(
            "sel: {User: admin}, condition: not sel",
            "sel: {User: admin}, _hidden: {User: root}, condition: not 1 of them"
        )
    ))?;
    let expanded = rsigma_data::expand_filters(&collection).map_err(rsigma_data::Error::from)?;
    assert!(expanded.filters.is_empty());
    let again = rsigma_data::expand_filters(&expanded).map_err(rsigma_data::Error::from)?;
    assert_eq!(expanded.rules, again.rules);
    assert_eq!(expanded.rules[0].detection.named.len(), 3);
    Ok(())
}

#[test]
fn malformed_filter_yaml_never_becomes_a_wildcard_or_broader_logsource() -> Result<(), TestError> {
    for filter in [
        FILTER.replace("[input]", "42"),
        FILTER.replace("[input]", "[42]"),
        FILTER.replace("[input]", "[input, 42]"),
        FILTER.replace("category: test", "category: test, product: [nonsense]"),
        FILTER.replace("category: test", "category: test, 42: value"),
    ] {
        let rules = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{filter}"))?;
        assert!(
            rsigma_data::expand_filters(&rules).is_err(),
            "accepted {filter}"
        );
    }
    Ok(())
}

#[test]
fn empty_filter_target_list_preserves_upstream_all_rules_semantics() -> Result<(), TestError> {
    let explicit = rsigma_parser::parse_sigma_yaml(&format!("{RULE}{FILTER}"))?;
    let wildcard =
        rsigma_parser::parse_sigma_yaml(&format!("{RULE}{}", FILTER.replace("[input]", "[]")))?;
    assert!(wildcard.diagnostics.is_empty());
    let specific = rsigma_data::expand_filters(&explicit).map_err(rsigma_data::Error::from)?;
    let all = rsigma_data::expand_filters(&wildcard).map_err(rsigma_data::Error::from)?;
    assert_eq!(specific.rules, all.rules);
    Ok(())
}
