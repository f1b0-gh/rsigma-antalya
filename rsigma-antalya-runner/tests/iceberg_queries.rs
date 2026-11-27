//! Query export for the owned Iceberg performance fixture, without dispatch authority.
#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::batch::{BatchLimits, PreparedDetectionBatch};
use rsigma_antalya_runner::source::{
    ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan,
};
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, fs::OpenOptions, io::Read};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error("Iceberg query fixture exceeds its input limit")]
    Limit,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Fixture {
    database: String,
    table: String,
    table_uuid: uuid::Uuid,
    snapshot_id: i64,
    columns: Vec<(String, String)>,
    cases: Vec<Case>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    name: String,
    yaml: String,
    from: i64,
    to: i64,
    history: i64,
    #[serde(default)]
    batch: bool,
    #[serde(default)]
    hot: Option<HotSource>,
    #[serde(default)]
    mapping: Option<BTreeMap<String, String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HotSource {
    table: String,
    table_uuid: uuid::Uuid,
}

#[test]
#[ignore = "query exporter used by the owned Iceberg benchmark; requires fixture/output paths"]
fn export_snapshot_queries() -> Result<(), Error> {
    let path = std::env::var("RSIGMA_ICEBERG_QUERY_FIXTURE")?;
    let output = std::env::var("RSIGMA_ICEBERG_QUERY_OUTPUT")?;
    let mut input = Vec::new();
    std::fs::File::open(path)?
        .take(262_145)
        .read_to_end(&mut input)?;
    if input.len() > 262_144 {
        return Err(Error::Limit);
    }
    let fixture: Fixture = serde_json::from_slice(&input)?;
    if fixture.cases.is_empty() || fixture.cases.len() > 64 {
        return Err(Error::Limit);
    }
    let mut results = Vec::new();
    for case in fixture.cases {
        let mut cold = SourceSpec::new(
            fixture.database.clone(),
            fixture.table.clone(),
            SourceVersion::Iceberg {
                table_uuid: fixture.table_uuid,
                snapshot_id: fixture.snapshot_id,
            },
            fixture.columns.clone(),
        )?;
        if let Some(mapping) = case.mapping {
            cold = cold.with_column_mapping(mapping)?;
        }
        let mut sources = vec![cold];
        if let Some(hot) = case.hot {
            sources.push(SourceSpec::new(
                "default".into(),
                hot.table,
                SourceVersion::SealedHot {
                    table_uuid: hot.table_uuid,
                },
                fixture.columns.clone(),
            )?);
        }
        let manifest = SourceManifest::new(
            "events".into(),
            "a".into(),
            "tenant".into(),
            "id".into(),
            "ts".into(),
            sources,
        )?;
        let window = ScanWindow::new(case.from, case.to, case.history)?;
        let rules = rsigma_parser::parse_sigma_yaml(&case.yaml)?;
        let mut queries = Vec::new();
        let drafts = prepare_scan(&rules, &manifest, window)?;
        for query in &drafts {
            queries.push(json!({"rule_id":query.rule_id(),"sql":query.sql(),"settings":query.settings(),"parameters":parameters(query.parameters()),"manifest":query.source_manifest()}));
        }
        let batch = if case.batch {
            let limits = BatchLimits {
                max_rules: drafts.len(),
                ..Default::default()
            };
            let query = PreparedDetectionBatch::new(drafts, limits)?;
            Some(
                json!({"sql":query.sql(),"settings":query.settings(),"parameters":parameters(query.parameters()),"manifest":query.source_manifest(),"members":query.members().iter().map(|m|m.rule_id()).collect::<Vec<_>>()}),
            )
        } else {
            None
        };
        results.push(json!({"name":case.name,"queries":queries,"batch":batch}));
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(output)?;
    serde_json::to_writer_pretty(file, &results)?;
    Ok(())
}

fn parameters(
    values: &BTreeMap<String, antalya_rs::Parameter>,
) -> BTreeMap<&str, serde_json::Value> {
    values
        .iter()
        .map(|(name, value)| {
            let value = match value {
                antalya_rs::Parameter::String(v) => json!(v),
                antalya_rs::Parameter::Int64(v) => json!(v),
                antalya_rs::Parameter::UInt64(v) => json!(v),
                antalya_rs::Parameter::Bool(v) => json!(v),
                antalya_rs::Parameter::Null => serde_json::Value::Null,
            };
            (name.as_str(), value)
        })
        .collect()
}
