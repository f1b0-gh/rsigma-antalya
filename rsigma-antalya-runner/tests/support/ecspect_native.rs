//! Canonical oracle over SDK-admitted original events, independent of SQL rows.
use rsigma_eval::{CorrelationConfig, CorrelationEngine, Engine, JsonEvent};
use std::collections::BTreeMap;
pub const DESCRIPTOR: &[u8] = include_bytes!("../fixtures/ecspect-native/descriptor.json");
pub const CONTRACT: &[u8] = include_bytes!("../fixtures/ecspect-native/contract.json");
pub const RULES: &str = include_str!("../fixtures/ecspect-native/rules.yml");
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Eval(#[from] rsigma_eval::EvalError),
    #[error("invalid native SDK oracle fixture")]
    Fixture,
}
pub const RECURSIVE_CONTRACT: &[u8] =
    include_bytes!("../fixtures/ecspect-native/recursive-contract.json");
pub const VARIANT_CONTRACT: &[u8] =
    include_bytes!("../fixtures/ecspect-native/variant-contract.json");
pub const RECURSIVE_RULES: &str = include_str!("../fixtures/ecspect-native/recursive-rules.yml");

pub fn expected(appended: bool) -> Result<BTreeMap<String, Vec<String>>, Error> {
    expected_for(CONTRACT, RULES, appended)
}
pub fn recursive_expected(appended: bool) -> Result<BTreeMap<String, Vec<String>>, Error> {
    expected_for(RECURSIVE_CONTRACT, RECURSIVE_RULES, appended)
}
pub fn variant_expected(appended: bool) -> Result<BTreeMap<String, Vec<String>>, Error> {
    expected_for(VARIANT_CONTRACT, RECURSIVE_RULES, appended)
}
fn expected_for(
    contract: &[u8],
    yaml: &str,
    appended: bool,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let c = rsigma_data::Contract::from_json(contract)?;
    let rules = rsigma_parser::parse_sigma_yaml(yaml)?;
    if !rules.diagnostics.is_empty() {
        return Err(Error::Fixture);
    }
    let mut engine = Engine::new();
    engine.add_collection(&rules)?;
    let mut correlations = CorrelationEngine::new(CorrelationConfig::default());
    correlations.add_collection(&rules)?;
    let mut raw: Vec<_> = include_str!("../fixtures/ecspect-native/events.jsonl")
        .lines()
        .collect();
    if appended {
        raw.extend(include_str!("../fixtures/ecspect-native/append.jsonl").lines());
    }
    let mut expected: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for raw in raw {
        let original: serde_json::Value = serde_json::from_str(raw)?;
        let id = original["event"]["id"].as_str().ok_or(Error::Fixture)?;
        let id = format!(
            "70:{}",
            id.bytes().map(|b| format!("{b:02X}")).collect::<String>()
        );
        // CorrelationEngine uses seconds; source scan windows use microseconds.
        let timestamp_secs = match original["@timestamp"].as_str() {
            Some("1970-01-01T00:00:01Z") => 1,
            Some("1970-01-01T00:00:02Z") => 2,
            Some("1970-01-01T00:00:03Z") => 3,
            Some("1970-01-01T00:00:04Z") => 4,
            Some("1970-01-01T00:00:05Z") => 5,
            _ => return Err(Error::Fixture),
        };
        let event = c.project_json(raw.as_bytes())?.to_sigma_json();
        for hit in engine.evaluate(&JsonEvent::borrow(&event)) {
            expected
                .entry(hit.header.rule_id.ok_or(Error::Fixture)?)
                .or_default()
                .push(id.clone());
        }
        for hit in correlations.process_event_at(&JsonEvent::borrow(&event), timestamp_secs) {
            if let Some(c) = hit.as_correlation() {
                expected.insert(
                    hit.header.rule_id.clone().ok_or(Error::Fixture)?,
                    vec![c.aggregated_value.to_string()],
                );
            }
        }
    }
    for rows in expected.values_mut() {
        rows.sort();
    }
    Ok(expected)
}

#[test]
fn native_oracle_keeps_second_spaced_events_in_the_same_ten_second_window() -> Result<(), Error> {
    for (appended, count, ids) in [
        (false, "1", vec!["70:31"]),
        (true, "2", vec!["70:31", "70:34"]),
    ] {
        let actual = expected(appended)?;
        assert_eq!(
            actual.get("10000001-2222-4222-8222-222222222222"),
            Some(&ids.into_iter().map(str::to_owned).collect())
        );
        assert_eq!(
            actual.get("10000007-2222-4222-8222-222222222222"),
            Some(&vec![count.to_owned()])
        );
        assert_eq!(
            actual.get("10000008-2222-4222-8222-222222222222"),
            Some(&vec!["1".to_owned()])
        );
    }
    Ok(())
}

#[test]
fn native_recursive_oracle_has_independent_expected_ids_and_counts() -> Result<(), Error> {
    for (appended, count, ids) in [
        (false, "1", vec!["70:31"]),
        (true, "2", vec!["70:31", "70:34"]),
    ] {
        let actual = recursive_expected(appended)?;
        let ids: Vec<String> = ids.into_iter().map(str::to_owned).collect();
        for rule in ["40000001", "40000002"] {
            assert_eq!(
                actual.get(&format!("{rule}-2222-4222-8222-222222222222")),
                Some(&ids)
            );
        }
        assert_eq!(
            actual.get("40000003-2222-4222-8222-222222222222"),
            Some(&vec!["70:30".to_owned()])
        );
        assert_eq!(
            actual.get("40000004-2222-4222-8222-222222222222"),
            Some(&vec![count.to_owned()])
        );
    }
    Ok(())
}

#[test]
fn native_variants_preserve_independent_recursive_expectations() -> Result<(), Error> {
    for appended in [false, true] {
        assert_eq!(variant_expected(appended)?, recursive_expected(appended)?);
    }
    Ok(())
}
