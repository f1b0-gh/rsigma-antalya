use crate::{Case, Error, Result, compare};
use rsigma_eval::pipeline::parse_pipeline;
use rsigma_eval::{CorrelationConfig, CorrelationEngine, Engine, JsonEvent};
use serde_json::{Value, json};

pub fn verify_reference(case: &Case) -> Result<Vec<Value>> {
    let mut projected;
    let case = if let Some(spec) = &case.data_contract {
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(spec)?)?;
        projected = case.clone();
        projected.events = case
            .events
            .iter()
            .map(|event| {
                let mut row = contract.project(event)?.to_sigma_json();
                row["id"] = event["id"].clone();
                row["t"] = event["t"].clone();
                Ok(row)
            })
            .collect::<Result<Vec<_>>>()?;
        &projected
    } else {
        case
    };
    let collection = rsigma_parser::parse_sigma_yaml(&case.rule)?;
    if !collection.diagnostics.is_empty() {
        return Err(Error::Diagnostics {
            case: case.id.clone(),
            diagnostics: collection.diagnostics,
        });
    }
    let mut actual = Vec::new();
    if case.evaluation == "detection" {
        let mut engine = Engine::new();
        if let Some(p) = &case.pipeline {
            engine.add_pipeline(parse_pipeline(p)?);
        }
        engine.add_collection(&collection)?;
        for event in &case.events {
            for result in engine.evaluate(&JsonEvent::borrow(event)) {
                if case.target.is_empty() || result.header.rule_title == case.target {
                    actual.push(json!({"id":event["id"]}));
                }
            }
        }
    } else {
        let mut engine = CorrelationEngine::new(CorrelationConfig::default());
        if let Some(p) = &case.pipeline {
            engine.add_pipeline(parse_pipeline(p)?);
        }
        engine.add_collection(&collection)?;
        // Canonical event-time replay is explicit; storage insertion order may differ.
        let mut events = case
            .events
            .iter()
            .map(|event| {
                Ok((
                    crate::fixture::timestamp(case, event)?,
                    crate::fixture::event_id(case, event)?.to_string(),
                    event,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        events.retain(|(t, _, _)| *t <= case.as_of);
        events.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        for (timestamp, _, event) in events {
            if case.evaluation == "last" {
                actual.clear();
            }
            for result in engine.process_event_at(&JsonEvent::borrow(event), timestamp) {
                if result.header.rule_title != case.target {
                    continue;
                }
                if let Some(c) = result.as_correlation() {
                    let mut row = serde_json::Map::new();
                    for (name, value) in &c.group_key {
                        row.insert(name.clone(), json!(value));
                    }
                    let v = c.aggregated_value;
                    row.insert(
                        "value".into(),
                        if v.is_nan() {
                            json!("NaN")
                        } else if v == f64::INFINITY {
                            json!("Infinity")
                        } else if v == f64::NEG_INFINITY {
                            json!("-Infinity")
                        } else if v == 0.0 && v.is_sign_negative() {
                            json!(-0.0)
                        } else if v.fract() == 0.0 && v.abs() < (1u64 << 53) as f64 {
                            json!(v as i64)
                        } else {
                            json!(v)
                        },
                    );
                    if case.evaluation == "trace" {
                        row.insert("id".into(), event["id"].clone());
                    }
                    actual.push(Value::Object(row));
                }
            }
        }
    }
    compare(
        &actual,
        &case.expected_eval,
        &format!("{} evaluator", case.id),
    )?;
    Ok(actual)
}
