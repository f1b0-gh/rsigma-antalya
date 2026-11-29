use crate::{Case, Error, Result};
use rsigma_convert::backends::clickhouse::{ClickHouseBackend, quote_ident, str_literal};
use rsigma_eval::pipeline::parse_pipeline;
use serde_json::Value;
use std::collections::HashMap;

pub fn convert(case: &Case, profile: &str) -> Result<Option<String>> {
    let collection = rsigma_parser::parse_sigma_yaml(&case.rule)?;
    let mut options: HashMap<String, String> = case.options.clone().into_iter().collect();
    // Differential oracle requires exact cardinality, independently of the production default.
    options.insert("distinct_mode".into(), "exact".into());
    options.insert("table".into(), "events".into());
    options.insert("event_id_field".into(), "id".into());
    options.insert(
        "as_of_unix_micros".into(),
        case.time_unit.sql_micros(case.as_of)?.to_string(),
    );
    if profile == "json" {
        options.insert("json_field".into(), "data".into());
        options.remove("array_fields");
    }
    if profile == "json_string" {
        options.insert("json_string_field".into(), "data".into());
        options.remove("array_fields");
    }
    let backend = ClickHouseBackend::from_options(&options);
    let pipelines = case
        .pipeline
        .as_ref()
        .map(|p| parse_pipeline(p))
        .transpose()?
        .into_iter()
        .collect::<Vec<_>>();
    let contract = case
        .data_contract
        .as_ref()
        .map(|v| rsigma_data::Contract::from_json(&serde_json::to_vec(v)?))
        .transpose()?;
    let tagged = matches!(profile, "tagged_json" | "tagged_json_text");
    let mut physical_schema = case.schema.clone();
    if tagged {
        let column = contract
            .as_ref()
            .and_then(rsigma_data::Contract::tagged_json_column)
            .ok_or(Error::ContractProfile)?;
        if physical_schema.len() != 1
            || physical_schema.get(column).map(String::as_str) != Some("JSON")
        {
            return Err(Error::ContractProfile);
        }
        if profile == "tagged_json_text" {
            physical_schema.insert(column.into(), "String".into());
        }
    }
    let original_field = backend.correlation_event_field.clone();
    let (collection, mut backend) = if let Some(contract) = &contract {
        if !pipelines.is_empty() {
            return Err(Error::ContractPipeline);
        }
        let mut metadata = physical_schema.clone();
        metadata.insert("timestamp".into(), "DateTime64(6, 'UTC')".into());
        metadata.insert("id".into(), "UInt32".into());
        if let Some(field) = &original_field {
            metadata.insert(field.clone(), "String".into());
        }
        let qualified = rsigma_data::qualify(contract, &collection, &metadata, backend)?;
        qualified
            .into_executable()
            .map_err(|r| Error::IncompatibleContract(Box::new(r)))?
    } else {
        (collection, backend)
    };
    // The harness adds a projection around each query. Required engine settings
    // must apply to that outer statement, as they do in runner transport.
    let query_settings = if collection.correlations.is_empty() {
        backend.take_query_settings()?
    } else {
        backend.take_correlation_query_settings()?
    };
    let result =
        rsigma_convert::convert_collection(&backend, &collection, &pipelines, &case.format)?;
    if let Some(reason) = &case.rejection {
        validate_rejection(case, profile, reason, result)?;
        return Ok(None);
    }
    if !result.errors.is_empty() {
        return Err(Error::Conversion {
            case: case.id.clone(),
            profile: profile.into(),
            errors: result.errors,
        });
    }
    let queries = result
        .queries
        .iter()
        .filter(|r| case.target.is_empty() || r.rule_title == case.target)
        .flat_map(|r| r.queries.iter())
        .collect::<Vec<_>>();
    if queries.is_empty() {
        return Err(Error::NoQueries(case.id.clone()));
    }
    let mut setup =
        "SET output_format_json_quote_64bit_integers=0; SET max_execution_time=20; ".to_string();
    for (name, value) in query_settings {
        setup.push_str(&format!(
            "SET {}={}; ",
            quote_ident(&name)?,
            str_literal(&value)
        ));
    }
    let defs = if profile == "json" {
        "data JSON".into()
    } else if profile == "json_string" {
        "data String".into()
    } else {
        physical_schema
            .iter()
            .map(|(k, v)| Ok(format!("{} {v}", quote_ident(k)?)))
            .collect::<Result<Vec<_>>>()?
            .join(", ")
    };
    let defs = if let Some(field) = &original_field {
        format!("{defs}, {} String", quote_ident(field)?)
    } else {
        defs
    };
    let storage = if tagged {
        "MergeTree ORDER BY id"
    } else {
        "Memory"
    };
    setup.push_str(&format!(
        "CREATE TABLE events (timestamp DateTime64(6,'UTC'), id UInt32, {defs}) ENGINE={storage};\n"
    ));
    for event in &case.events {
        let ts = case
            .time_unit
            .sql_micros(crate::fixture::timestamp(case, event)?)?;
        let projected;
        let physical = if let Some(contract) = &contract {
            projected = contract.native_row(&contract.project(event)?)?;
            &projected
        } else {
            event
        };
        if tagged {
            let mut row = physical.clone();
            if profile == "tagged_json_text" {
                let column = contract
                    .as_ref()
                    .and_then(rsigma_data::Contract::tagged_json_column)
                    .ok_or(Error::ContractProfile)?;
                row[column] = Value::String(serde_json::to_string_pretty(&row[column])?);
            }
            row["id"] = event["id"].clone();
            // Integer JSONEachRow DateTime64 values are precision-scaled ticks.
            row["timestamp"] = Value::from(ts);
            setup.push_str(&format!(
                "INSERT INTO events FORMAT JSONEachRow\n{}\n\n",
                serde_json::to_string(&row)?
            ));
            continue;
        }
        let values = if profile == "json_string" && contract.is_some() {
            let column = contract
                .as_ref()
                .and_then(rsigma_data::Contract::json_string_column)
                .ok_or(Error::ContractPipeline)?;
            let payload = physical
                .get(column)
                .and_then(Value::as_str)
                .ok_or(Error::ContractPipeline)?;
            str_literal(payload)
        } else if matches!(profile, "json" | "json_string") {
            str_literal(&event.to_string())
        } else {
            case.schema
                .keys()
                .map(|k| literal(physical.get(k).unwrap_or(&Value::Null)))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let values = if original_field.is_some() {
            format!("{values},{}", str_literal(&event.to_string()))
        } else {
            values
        };
        setup.push_str(&format!(
            "INSERT INTO events VALUES (fromUnixTimestamp64Micro({ts}), {}, {values});\n",
            event["id"]
        ));
    }
    let filter = if case.filter.is_empty() {
        String::new()
    } else {
        format!(" WHERE {}", case.filter)
    };
    // Only output projection and declared probe-group selection wrap the actual SQL.
    // Detection IDs are physical columns in both profiles.
    for query in queries {
        setup.push_str(&format!(
            "SELECT {} FROM ({query}){filter} FORMAT JSONEachRow;\n",
            case.select
        ));
    }
    Ok(Some(setup))
}
fn literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".into(),
        Value::String(v) => str_literal(v),
        Value::Array(v) => format!("[{}]", v.iter().map(literal).collect::<Vec<_>>().join(", ")),
        _ => v.to_string(),
    }
}

fn validate_rejection(
    case: &Case,
    profile: &str,
    reason: &crate::fixture::Rejection,
    result: rsigma_convert::output::ConversionOutput,
) -> Result<()> {
    if result.errors.len() != 1
        || (!case.target.is_empty() && result.errors[0].0 != case.target)
        || !reason.matches(&result.errors[0].1)
        || result.queries.iter().any(|r| {
            (case.target.is_empty() || r.rule_title == case.target) && !r.queries.is_empty()
        })
    {
        return Err(Error::Rejection {
            case: case.id.clone(),
            profile: profile.into(),
            expected: reason.clone(),
            errors: result.errors,
        });
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    #[test]
    fn rejection_cannot_also_emit_a_target_query() -> crate::Result<()> {
        let mut case = crate::load_cases()?
            .into_iter()
            .find(|c| c.id == "chained_count")
            .ok_or(crate::Error::MissingFixture("chained_count"))?;
        case.rejection = Some(crate::fixture::Rejection::UnresolvedReference {
            reference: "child".into(),
        });
        let output = rsigma_convert::output::ConversionOutput {
            errors: vec![(
                "corr".into(),
                rsigma_convert::backends::clickhouse::CorrelationError::UnresolvedReference {
                    reference: "child".into(),
                }
                .into(),
            )],
            queries: vec![rsigma_convert::output::ConversionResult {
                rule_title: "corr".into(),
                rule_id: None,
                queries: vec!["SELECT 1".into()],
                warnings: vec![],
            }],
        };
        assert!(
            super::validate_rejection(
                &case,
                "columns",
                case.rejection
                    .as_ref()
                    .ok_or(crate::Error::MissingFixture("rejection"))?,
                output
            )
            .is_err()
        );
        Ok(())
    }
}

#[cfg(test)]
mod keyword_settings_tests {
    #[test]
    #[ignore = "requires the pinned Docker engine"]
    fn projected_keyword_queries_keep_guards_under_mixed_conditions() -> crate::Result<()> {
        let mut case = crate::load_cases()?
            .into_iter()
            .find(|c| c.id == "keywords_native_qualified_all")
            .ok_or(crate::Error::MissingFixture(
                "keywords_native_qualified_all",
            ))?;
        case.rule = case.rule.replace(
            "  condition: sel",
            "  bypass: {Message|cased: needle}\n  condition: bypass or sel",
        );
        let mut sql = super::convert(&case, "columns")?
            .ok_or(crate::Error::MissingFixture("native keyword query"))?;
        let position = sql
            .rfind("SELECT id FROM (")
            .ok_or(crate::Error::Arguments("fixture projection missing"))?;
        sql.insert_str(position, "INSERT INTO events (`timestamp`,id,physical_Message,physical_Tags,state_Tags) VALUES (fromUnixTimestamp64Micro(3),3,'needle',['other'],0);");
        let dir =
            std::env::temp_dir().join(format!("rsigma-keyword-settings-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        let result = crate::process::execute(&sql, &dir, 1);
        std::fs::remove_dir_all(&dir)?;
        let error = result.err().ok_or(crate::Error::Arguments(
            "malformed state passed projected keyword guard",
        ))?;
        assert!(
            error.to_string().contains("invalid field state/value"),
            "{error}"
        );
        Ok(())
    }
}
