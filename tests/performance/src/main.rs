//! Bounded parse-and-convert measurement; all I/O stays outside timed intervals.
use rsigma_convert::{ConversionOutput, ConvertError, backends::clickhouse::ClickHouseBackend};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    io::{self, Read, Write},
    time::Instant,
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("benchmark input/output failed")]
    Io(#[from] io::Error),
    #[error("benchmark request decoding failed")]
    Json(#[from] serde_json::Error),
    #[error("benchmark request exceeds its size or repetition bounds")]
    Limit,
    #[error("Sigma parsing failed")]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error("Sigma collection has diagnostics: {0:?}")]
    Diagnostics(Vec<rsigma_parser::CollectionDiagnostic>),
    #[error("Sigma conversion failed")]
    Convert(#[from] ConvertError),
    #[error("Sigma conversion produced no query")]
    Empty,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    rules: String,
    #[serde(default)]
    numeric_schema: Option<BTreeMap<String, String>>,
    #[serde(default)]
    scalar_schema: Option<BTreeMap<String, String>>,
    options: HashMap<String, String>,
    format: String,
    warmups: u32,
    repeats: u32,
}
#[derive(Serialize)]
struct Query {
    title: String,
    sql: Vec<String>,
    warnings: Vec<String>,
}
#[derive(Serialize)]
struct Response {
    samples_ns: Vec<u128>,
    queries: Vec<Query>,
    optimized: bool,
    settings: Vec<(String, String)>,
}
fn convert(input: &Request) -> Result<(ConversionOutput, Vec<(String, String)>), Error> {
    let rules = rsigma_parser::parse_sigma_yaml(&input.rules)?;
    if !rules.diagnostics.is_empty() {
        return Err(Error::Diagnostics(rules.diagnostics));
    }
    let mut backend = ClickHouseBackend::from_options(&input.options);
    if let Some(schema) = &input.numeric_schema {
        backend.set_numeric_schema(schema);
    }
    if let Some(schema) = &input.scalar_schema {
        backend.set_scalar_schema(schema);
    }
    let settings = if rules.correlations.is_empty() {
        backend.take_query_settings()?
    } else {
        backend.take_correlation_query_settings()?
    };
    let mut output = rsigma_convert::convert_collection(&backend, &rules, &[], &input.format)?;
    if let Some((_, cause)) = output.errors.pop() {
        return Err(Error::Convert(cause));
    }
    if output.queries.is_empty() {
        return Err(Error::Empty);
    }
    Ok((output, settings))
}
fn run() -> Result<(), Error> {
    let mut bytes = Vec::new();
    io::stdin()
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(Error::Limit);
    }
    let input: Request = serde_json::from_slice(&bytes)?;
    if input.warmups > 100 || input.repeats == 0 || input.repeats > 10_000 {
        return Err(Error::Limit);
    }
    for _ in 0..input.warmups {
        std::hint::black_box(convert(&input)?);
    }
    let mut samples = Vec::new();
    let mut last = None;
    for _ in 0..input.repeats {
        let start = Instant::now();
        let output = std::hint::black_box(convert(&input)?);
        samples.push(start.elapsed().as_nanos());
        last = Some(output);
    }
    let (output, settings) = last.ok_or(Error::Empty)?;
    let response = Response {
        settings,
        samples_ns: samples,
        optimized: !cfg!(debug_assertions),
        queries: output
            .queries
            .into_iter()
            .map(|q| Query {
                title: q.rule_title,
                sql: q.queries,
                warnings: q.warnings,
            })
            .collect(),
    };
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &response)?;
    stdout.write_all(b"\n")?;
    Ok(())
}
fn main() -> Result<(), Error> {
    run()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn observed_numeric_schema_produces_short_guarded_sql() -> Result<(), Error> {
        let input: Request = serde_json::from_value(serde_json::json!({
            "rules": "title: typed\nlogsource: {category: test}\ndetection:\n  s: {Value|gte: 4}\n  condition: s\n",
            "numeric_schema": {"Value":"Int64"}, "options": {}, "format":"default", "warmups":0, "repeats":1
        }))?;
        let (output, _) = convert(&input)?;
        let sql = output
            .queries
            .first()
            .and_then(|q| q.queries.first())
            .ok_or(Error::Empty)?;
        assert!(sql.contains("numeric source schema changed"));
        assert!(!sql.contains("__rsigma_parse_"));
        Ok(())
    }
}
