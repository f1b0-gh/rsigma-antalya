//! Test-only driver for the disposable Antalya pipeline comparison fixture.
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used)]
use antalya_rs::{AuthorizationContext, Config, Credentials, Endpoint};
use arrow_array::{Array, Int64Array, StringArray};
use rsigma_antalya_runner::{
    execution::{Runner, RunnerLimits},
    prepare,
};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    io::{Read, Write},
    time::Instant,
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("request is outside the disposable pipeline fixture contract")]
    Fixture,
    #[error("fixture environment is missing")]
    Environment(#[from] std::env::VarError),
    #[error("invalid fixture URL")]
    Url(#[from] url::ParseError),
    #[error("fixture I/O failed")]
    Io(#[from] std::io::Error),
    #[error("invalid fixture JSON")]
    Json(#[from] serde_json::Error),
    #[error("invalid rule")]
    Rule(#[from] rsigma_parser::error::SigmaParserError),
    #[error("preparation failed")]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error("execution failed")]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error("client failed")]
    Client(#[from] antalya_rs::Error),
    #[error("unsupported Arrow output type: {0}")]
    Arrow(arrow_schema::DataType),
}
fn validate_endpoint(endpoint: &str, container: &str) -> Result<(), Error> {
    let url = url::Url::parse(endpoint)?;
    let private = match url.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback() || ip.is_private(),
        _ => false,
    };
    if !private
        || url.scheme() != "http"
        || url.port() != Some(8123)
        || url.path() != "/"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || !container
            .strip_prefix("antalya-rs-")
            .is_some_and(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return Err(Error::Fixture);
    }
    Ok(())
}
fn cell(array: &dyn Array, row: usize) -> Result<Value, Error> {
    if array.is_null(row) {
        return Ok(Value::Null);
    }
    macro_rules! scalar {
        ($($ty:ty),*) => { $(if let Some(a) = array.as_any().downcast_ref::<$ty>() {
            return Ok(Value::from(a.value(row)));
        })* };
    }
    scalar!(
        StringArray,
        arrow_array::LargeStringArray,
        Int64Array,
        arrow_array::Int32Array,
        arrow_array::UInt64Array,
        arrow_array::UInt32Array,
        arrow_array::UInt8Array,
        arrow_array::BooleanArray,
        arrow_array::TimestampMicrosecondArray
    );
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::Float64Array>() {
        return serde_json::Number::from_f64(a.value(row))
            .map(Value::Number)
            .ok_or_else(|| Error::Arrow(array.data_type().clone()));
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::ListArray>() {
        let values = a.value(row);
        return (0..values.len())
            .map(|i| cell(values.as_ref(), i))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array);
    }
    if let Some(a) = array.as_any().downcast_ref::<arrow_array::StructArray>() {
        return a
            .fields()
            .iter()
            .zip(a.columns())
            .map(|(field, col)| Ok((field.name().clone(), cell(col.as_ref(), row)?)))
            .collect::<Result<serde_json::Map<_, _>, Error>>()
            .map(Value::Object);
    }
    Err(Error::Arrow(array.data_type().clone()))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    rules: String,
    database: String,
    as_of_unix_micros: i64,
}
async fn run() -> Result<(), Error> {
    let mut input = Vec::new();
    std::io::stdin().take(262_145).read_to_end(&mut input)?;
    if input.len() > 262_144 {
        return Err(Error::Fixture);
    }
    let request: Request = serde_json::from_slice(&input)?;
    if !request
        .database
        .strip_prefix("pipeline_")
        .is_some_and(|s| !s.is_empty() && s.len() <= 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
        || request.as_of_unix_micros < 0
    {
        return Err(Error::Fixture);
    }
    let endpoint = std::env::var("ANTALYA_TEST_URL")?;
    validate_endpoint(&endpoint, &std::env::var("ANTALYA_TEST_CONTAINER")?)?;
    let endpoint = Endpoint::parse(&endpoint)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
    );
    let mut backend = ClickHouseBackend::new();
    backend.database = Some(request.database);
    backend.table = "events".into();
    backend.timestamp_field = "timestamp".into();
    backend.event_id_field = Some("event_id".into());
    backend.json_string_field = Some("data".into());
    backend.as_of_unix_micros = Some(request.as_of_unix_micros);
    backend.correlation_evidence_limit = Some(64);
    let queries = prepare(
        &rsigma_parser::parse_sigma_yaml(&request.rules)?,
        backend,
        BTreeMap::new(),
    )?;
    let mut runner = Runner::new(config, RunnerLimits::default())?;
    let mut output = Vec::new();
    for query in queries {
        let sql = query.sql().to_owned();
        let rule_id = query.rule_id().to_owned();
        eprintln!("fixture SQL: {sql}");
        let request = query.authorize(
            endpoint.clone(),
            AuthorizationContext {
                receipt_id: "disposable-pipeline-comparison".into(),
                expected_principal: "fixture".into(),
            },
        )?;
        let started = Instant::now();
        let id = runner.admit(request)?;
        runner.complete(id).await?;
        let result = runner.take_verified(id)?;
        let mut rows = Vec::new();
        for batch in result.batches() {
            for i in 0..batch.num_rows() {
                let row = batch
                    .schema()
                    .fields()
                    .iter()
                    .zip(batch.columns())
                    .map(|(field, col)| Ok((field.name().clone(), cell(col.as_ref(), i)?)))
                    .collect::<Result<serde_json::Map<_, _>, Error>>()?;
                rows.push(Value::Object(row));
            }
        }
        output.push(json!({"rule_id":rule_id, "sql":sql, "rows":rows,
            "elapsed_ms":started.elapsed().as_millis(), "completed":true}));
    }
    runner.shutdown().await?;
    serde_json::to_writer(std::io::stdout().lock(), &json!({"queries":output}))?;
    std::io::stdout().write_all(b"\n")?;
    Ok(())
}
#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                eprintln!("caused by: {cause}");
                source = cause.source();
            }
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refuses_non_fixture_or_public_endpoints() {
        for (endpoint, container) in [
            ("https://example.com/", "antalya-rs-1234"),
            ("http://8.8.8.8:8123/", "antalya-rs-1234"),
            ("http://127.0.0.1:8123/", "production"),
            ("http://u:p@127.0.0.1:8123/", "antalya-rs-1234"),
            ("http://127.0.0.1:8123/?password=x", "antalya-rs-1234"),
        ] {
            assert!(validate_endpoint(endpoint, container).is_err());
        }
    }

    #[test]
    fn serializes_exact_integers_and_missing_values() -> Result<(), Error> {
        let values = Int64Array::from(vec![Some(i64::MAX), None]);
        assert_eq!(cell(&values, 0)?, Value::from(i64::MAX));
        assert_eq!(cell(&values, 1)?, Value::Null);
        let text = StringArray::from(vec!["C:/Windows/tool.exe"]);
        assert_eq!(cell(&text, 0)?, Value::from("C:/Windows/tool.exe"));
        Ok(())
    }
}
