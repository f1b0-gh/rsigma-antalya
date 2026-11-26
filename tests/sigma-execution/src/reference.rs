use crate::{Case, Error, Result, compare};
use rsigma_eval::pipeline::parse_pipeline;
use rsigma_eval::{CorrelationConfig, CorrelationEngine, Engine, JsonEvent};
use serde_json::{Value, json};

pub fn verify_reference(case: &Case) -> Result<Vec<Value>> {
    // Physical IDs/clocks are harness metadata, not extra searchable values
    // in a qualified logical event. Preserve them separately from projection.
    let projected = if let Some(spec) = &case.data_contract {
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(spec)?)?;
        Some(
            case.events
                .iter()
                .map(|event| Ok(contract.project(event)?.to_sigma_json()))
                .collect::<Result<Vec<_>>>()?,
        )
    } else {
        None
    };
    let inputs = projected.as_deref().unwrap_or(&case.events);
    let mut collection = rsigma_parser::parse_sigma_yaml(&case.rule)?;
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
        for (event, input) in case.events.iter().zip(inputs) {
            for result in engine.evaluate(&JsonEvent::borrow(input)) {
                if case.target.is_empty() || result.header.rule_title == case.target {
                    actual.push(json!({"id":event["id"]}));
                }
            }
        }
    } else {
        // Apply transforms once before changing the oracle clock unit: pipeline
        // duration attributes use seconds just like attributes in the rule YAML.
        if let Some(p) = &case.pipeline {
            let pipelines = [parse_pipeline(p)?];
            for rule in &mut collection.rules {
                rsigma_eval::pipeline::apply_pipelines(&pipelines, rule)?;
            }
            for rule in &mut collection.correlations {
                rsigma_eval::pipeline::apply_pipelines_to_correlation(&pipelines, rule)?;
            }
        }
        if matches!(case.time_unit, crate::fixture::TimeUnit::Microseconds) {
            for attributes in collection
                .rules
                .iter_mut()
                .map(|rule| &mut rule.custom_attributes)
                .chain(
                    collection
                        .correlations
                        .iter_mut()
                        .map(|rule| &mut rule.custom_attributes),
                )
            {
                if let Some(value) = attributes.get_mut("rsigma.suppress") {
                    let duration = value.as_str().ok_or(Error::Arguments(
                        "fixture suppression requires a duration string",
                    ))?;
                    let ticks = case
                        .time_unit
                        .reference_duration(rsigma_parser::Timespan::parse(duration)?.seconds)?;
                    *value = serde_json::from_value(json!(format!("{ticks}s")))?;
                }
            }
        }
        // The evaluator's integer clock is used as a dimensionless tick oracle:
        // scale durations with the fixture's unit, without rounding event ticks.
        // This does not claim subsecond support in the production daemon.
        for rule in &mut collection.correlations {
            if let Some(mode) = case.options.get("correlation_method") {
                rule.window = match mode.as_str() {
                    "sliding" => rsigma_parser::WindowMode::Sliding,
                    "tumbling" => rsigma_parser::WindowMode::Tumbling,
                    "session" => rsigma_parser::WindowMode::Session,
                    _ => return Err(Error::Arguments("invalid fixture window override")),
                };
                if rule.window != rsigma_parser::WindowMode::Session {
                    rule.gap = None;
                } else if rule.gap.is_none()
                    && let Some(gap) = case.options.get("session_gap_secs")
                {
                    rule.gap = Some(rsigma_parser::Timespan::parse(&format!("{gap}s"))?);
                }
            }
            rule.timespan.seconds = case.time_unit.reference_duration(rule.timespan.seconds)?;
            if let Some(gap) = &mut rule.gap {
                gap.seconds = case.time_unit.reference_duration(gap.seconds)?;
            }
        }
        let mut engine = CorrelationEngine::new(CorrelationConfig::default());
        engine.add_collection(&collection)?;
        // Canonical event-time replay is explicit; storage insertion order may differ.
        let mut events = case
            .events
            .iter()
            .zip(inputs)
            .map(|(event, input)| {
                Ok((
                    crate::fixture::timestamp(case, event)?,
                    crate::fixture::event_id(case, event)?.to_string(),
                    event,
                    input,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        events.retain(|(t, _, _, _)| *t <= case.as_of);
        events.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        for (timestamp, _, event, input) in events {
            if case.evaluation == "last" {
                actual.clear();
            }
            for result in engine.process_event_at(&JsonEvent::borrow(input), timestamp) {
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
                    if case.display {
                        row.insert(
                            "events".into(),
                            match &c.events {
                                Some(events) => {
                                    json!(events.iter().map(Value::to_string).collect::<Vec<_>>())
                                }
                                None => Value::Null,
                            },
                        );
                        row.insert(
                            "refs".into(),
                            match &c.event_refs {
                                Some(events) => Value::Array(
                                    events
                                        .iter()
                                        .map(|event| {
                                            Ok(json!([
                                                case.time_unit.sql_micros(event.timestamp)?,
                                                event.id
                                            ]))
                                        })
                                        .collect::<Result<Vec<_>>>()?,
                                ),
                                None => Value::Null,
                            },
                        );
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
