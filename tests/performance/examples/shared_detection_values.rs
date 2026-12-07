//! Compile both historical detection layouts from the same Sigma collection.
use rsigma_convert::backends::clickhouse::{ClickHouseBackend, JsonBindings, str_literal};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Parsed(#[from] rsigma_parser::SigmaParserError),
    #[error("Sigma collection has diagnostics: {0:?}")]
    Diagnostics(Vec<rsigma_parser::CollectionDiagnostic>),
    #[error(transparent)]
    Converted(#[from] rsigma_convert::ConvertError),
    #[error(transparent)]
    Serialized(#[from] serde_json::Error),
    #[error("expected at most 4 MiB of ordinary detection rules with single unprojected SELECTs")]
    Input,
}

#[derive(Serialize)]
struct Output {
    settings: BTreeMap<String, String>,
    batches: Vec<String>,
    filters: Vec<String>,
    rule_ids: Vec<String>,
    value_reads: usize,
}

fn main() -> Result<(), Error> {
    let mut yaml = String::new();
    io::stdin()
        .take(4 * 1024 * 1024 + 1)
        .read_to_string(&mut yaml)?;
    if yaml.len() > 4 * 1024 * 1024 {
        return Err(Error::Input);
    }
    let collection = rsigma_parser::parse_sigma_yaml(&yaml)?;
    if !collection.diagnostics.is_empty() {
        return Err(Error::Diagnostics(collection.diagnostics));
    }
    if collection.rules.is_empty()
        || !collection.correlations.is_empty()
        || !collection.filters.is_empty()
    {
        return Err(Error::Input);
    }
    let mut backend = ClickHouseBackend::from_options(&HashMap::from([
        ("table".into(), "events".into()),
        ("json_string_field".into(), "payload".into()),
    ]));
    let settings = backend.take_query_settings()?.into_iter().collect();
    let converted = rsigma_convert::convert_collection(&backend, &collection, &[], "default")?;
    if let Some((_, cause)) = converted.errors.into_iter().next() {
        return Err(cause.into());
    }
    if converted.queries.len() != collection.rules.len() {
        return Err(Error::Input);
    }
    let mut output = Output {
        settings,
        batches: Vec::new(),
        filters: Vec::new(),
        rule_ids: Vec::new(),
        value_reads: 0,
    };
    let head = "SELECT * FROM events WHERE ";
    for chunk in converted.queries.chunks(8) {
        let mut bindings = JsonBindings::default();
        let mut raw = Vec::new();
        let mut compact = Vec::new();
        for row in chunk {
            let rule = collection
                .rules
                .iter()
                .find(|r| r.id == row.rule_id && r.title == row.rule_title)
                .ok_or(Error::Input)?;
            let [query] = row.queries.as_slice() else {
                return Err(Error::Input);
            };
            let predicate = query.strip_prefix(head).ok_or(Error::Input)?;
            if !row.warnings.is_empty() {
                return Err(Error::Input);
            }
            let key = rule.id.as_deref().unwrap_or(&rule.title);
            output.rule_ids.push(key.to_owned());
            let ranges = backend
                .shared_json_value_ranges(rule, "default", query)
                .into_iter()
                .map(|r| Some(r.start.checked_sub(head.len())?..r.end.checked_sub(head.len())?))
                .collect::<Option<Vec<_>>>()
                .ok_or(Error::Input)?;
            output.value_reads += ranges.len();
            let reduced = bindings.replace(predicate, &ranges).ok_or(Error::Input)?;
            let identity = str_literal(key);
            raw.push(format!("tuple({identity},ifNull(({predicate}),0))"));
            compact.push(format!("tuple({identity},ifNull(({reduced}),0))"));
        }
        let terms = raw.join(",");
        let body = format!("arrayFilter(x -> x.2, [{}])", compact.join(","));
        output.filters.push(
            bindings
                .finish(&body, 2 * 1024 * 1024)
                .unwrap_or_else(|| format!("arrayFilter(x -> x.2, [{terms}])")),
        );
        output.batches.push(terms);
    }
    serde_json::to_writer(io::stdout().lock(), &output)?;
    Ok(())
}
