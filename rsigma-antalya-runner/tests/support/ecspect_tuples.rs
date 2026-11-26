//! Reference results from SDK-decoded logical events, never physical SQL rows.
use rsigma_eval::{CorrelationConfig, CorrelationEngine, Engine, JsonEvent};
use std::collections::BTreeMap;

pub const DESCRIPTOR: &[u8] = include_bytes!("../fixtures/ecspect-tuples/descriptor.json");
pub const CONTRACT: &[u8] = include_bytes!("../fixtures/ecspect-tuples/contract.json");
pub const RULES: &str = include_str!("../fixtures/ecspect-tuples/rules.yml");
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
    #[error("invalid SDK fixture")]
    Fixture,
}
pub fn expected(appended: bool) -> Result<BTreeMap<String, Vec<String>>, Error> {
    expected_for(
        CONTRACT,
        RULES,
        include_bytes!("../fixtures/ecspect-tuples/events.json"),
        2,
        appended,
    )
}

pub fn expected_for(
    contract: &[u8],
    rules: &str,
    events: &[u8],
    append_index: usize,
    appended: bool,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let contract = rsigma_data::Contract::from_json(contract)?;
    let rules = rsigma_parser::parse_sigma_yaml(rules)?;
    let mut detection = Engine::new();
    detection.add_collection(&rules)?;
    let mut correlations = CorrelationEngine::new(CorrelationConfig::default());
    correlations.add_collection(&rules)?;
    let mut events: Vec<serde_json::Value> = serde_json::from_slice(events)?;
    if appended {
        let mut duplicate = events.get(append_index).ok_or(Error::Fixture)?.clone();
        duplicate["producer"] = serde_json::json!("new-producer");
        events.push(duplicate);
    }
    let mut rows = Vec::new();
    for event in events {
        let mut identity = Vec::new();
        for key in ["tenant", "producer", "occurrence_id"] {
            identity.push(
                event[key]
                    .as_str()
                    .ok_or(Error::Fixture)?
                    .bytes()
                    .map(|b| format!("{b:02X}"))
                    .collect::<String>(),
            );
        }
        rows.push((
            identity.join(":"),
            contract.project(&event["document"])?.to_sigma_json(),
        ));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    let mut expected: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, event) in rows {
        for result in detection.evaluate(&JsonEvent::borrow(&event)) {
            expected
                .entry(result.header.rule_id.ok_or(Error::Fixture)?)
                .or_default()
                .push(id.clone());
        }
        for result in correlations.process_event_at(&JsonEvent::borrow(&event), 1_000_000) {
            if let Some(correlation) = result.as_correlation() {
                expected.insert(
                    result.header.rule_id.clone().ok_or(Error::Fixture)?,
                    vec![correlation.aggregated_value.to_string()],
                );
            }
        }
    }
    for values in expected.values_mut() {
        values.sort();
    }
    Ok(expected)
}
