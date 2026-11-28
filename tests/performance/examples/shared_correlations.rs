//! JSON bridge for the explicit experimental aggregate-only planner.
use rsigma_convert::backends::clickhouse::{
    ClickHouseBackend, DistinctMode, SharedCorrelationMember,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap},
    io::{self, Read, Write},
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Shared(#[from] rsigma_convert::backends::clickhouse::SharedCorrelationError),
    #[error(
        "input requires one detection and 2–16 correlations with matching modes; maximum 4 MiB"
    )]
    Input,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    Exact,
    Approx,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    rules: String,
    options: HashMap<String, String>,
    scalar_schema: BTreeMap<String, String>,
    modes: Vec<Mode>,
}

fn main() -> Result<(), Error> {
    let mut bytes = Vec::new();
    io::stdin()
        .take(4 * 1024 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 4 * 1024 * 1024 {
        return Err(Error::Input);
    }
    let input: Request = serde_json::from_slice(&bytes)?;
    let output = compile(input)?;
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &output)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

fn compile(
    input: Request,
) -> Result<rsigma_convert::backends::clickhouse::SharedCorrelationQuery, Error> {
    let rules = rsigma_parser::parse_sigma_yaml(&input.rules)?;
    if rules.rules.len() != 1
        || !(2..=16).contains(&rules.correlations.len())
        || input.modes.len() != rules.correlations.len()
        || !rules.diagnostics.is_empty()
        || !rules.filters.is_empty()
    {
        return Err(Error::Input);
    }
    let detection = rules.rules.first().ok_or(Error::Input)?;
    let members: Vec<_> = rules
        .correlations
        .iter()
        .zip(&input.modes)
        .map(|(rule, mode)| SharedCorrelationMember {
            key: &rule.title,
            rule,
            distinct_mode: match mode {
                Mode::Exact => DistinctMode::Exact,
                Mode::Approx => DistinctMode::Hll,
            },
        })
        .collect();
    let mut backend = ClickHouseBackend::from_options(&input.options);
    backend.set_scalar_schema(&input.scalar_schema);
    Ok(backend.compile_shared_tumbling(detection, &members)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn untransformed_filter_documents_are_refused() -> Result<(), Error> {
        let rules = "title: source\nname: source\nlogsource: {category: test}\ndetection: {s: {E: attack}, condition: s}\n---\ntitle: one\ncorrelation: {type: event_count, rules: [source], timespan: 10s, window: tumbling, condition: {gte: 1}}\n---\ntitle: two\ncorrelation: {type: event_count, rules: [source], timespan: 10s, window: tumbling, condition: {gte: 2}}\n---\ntitle: filter\nlogsource: {category: test}\nfilter: {rules: [source], excluded: {E: attack}, condition: not excluded}\n";
        let parsed = rsigma_parser::parse_sigma_yaml(rules)?;
        assert_eq!(parsed.filters.len(), 1);
        assert!(parsed.diagnostics.is_empty());
        let input = Request {
            rules: rules.into(),
            options: HashMap::from([("as_of_unix_micros".into(), "10000000".into())]),
            scalar_schema: BTreeMap::new(),
            modes: vec![Mode::Exact, Mode::Exact],
        };
        assert!(matches!(compile(input), Err(Error::Input)));
        Ok(())
    }
}
