//! Exercise the production source wrapper and the original row predicate on a
//! covered negative file, a mixed candidate file and an uncovered Unicode file.

use super::*;
use libwildcard::{
    core::View,
    puffin::{self, IndexInfo, ngram::BoundedNgramIndexBuilder},
};
use rsigma_antalya_runner::{
    source::{ScanWindow, prepare_scan},
    wildcard::{AsciiCoverage, AuthenticatedFileIndex, Normalization},
};

async fn covered_files(
    issuer: &AntalyaClient,
    endpoint: &Endpoint,
    snapshot: i64,
) -> Result<BTreeMap<String, Vec<String>>, Error> {
    let query = Query::new(
        "SELECT CAST(_path, 'String') AS path, E FROM default.identity_wildcard",
        uuid::Uuid::new_v4().to_string(),
    )?
    .iceberg_snapshot(snapshot)?;
    let mut scan = issuer
        .fetch_authorized_arrow(AuthorizedRequest::new(
            query,
            endpoint.clone(),
            Format::ArrowStream,
            grant(),
        )?)
        .await?;
    let mut files = BTreeMap::<String, Vec<String>>::new();
    while let Some(batch) = scan.next_batch().await? {
        let strings = |name: &str| {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)
        };
        for (path, value) in strings("path")?.iter().zip(strings("E")?.iter()) {
            files
                .entry(path.ok_or(Error::Fixture)?.to_owned())
                .or_default()
                .push(value.ok_or(Error::Fixture)?.to_owned());
        }
    }
    assert_eq!(scan.outcome(), antalya_rs::Outcome::Succeeded);
    assert_eq!(files.len(), 3);
    files.retain(|_, values| values.iter().all(|value| value.is_ascii()));
    assert_eq!(files.len(), 2);
    Ok(files)
}

fn fixture_index(
    table: &Table,
    record: &Value,
    files: &BTreeMap<String, Vec<String>>,
) -> Result<AuthenticatedFileIndex, Error> {
    let SourceVersion::Iceberg {
        table_uuid,
        snapshot_id,
    } = table.version
    else {
        return Err(Error::Fixture);
    };
    let field_id = record["field_id"]
        .as_i64()
        .and_then(|n| i32::try_from(n).ok())
        .ok_or(Error::Fixture)?;
    let sequence_number = record["sequence_number"].as_i64().ok_or(Error::Fixture)?;
    let mut builder =
        BoundedNgramIndexBuilder::new(&[View::Lower], 512).map_err(puffin::Error::from)?;
    for (path, values) in files {
        let file = builder.try_add_file(path).map_err(puffin::Error::from)?;
        for value in values {
            builder
                .try_add_value(file, value.as_bytes())
                .map_err(puffin::Error::from)?;
        }
    }
    let bytes = puffin::write_index(
        &builder.finish(),
        &IndexInfo {
            field_id,
            column: "E".into(),
            snapshot_id,
            sequence_number,
            max_value_bytes: 512,
        },
    )?;
    let coverage = AsciiCoverage {
        normalization: Normalization::AsciiOnlyV1,
        table_uuid,
        snapshot_id,
        sequence_number,
        field_id,
        field: "E".into(),
        index_sha256: Sha256::digest(&bytes).into(),
    };
    AuthenticatedFileIndex::from_ascii_coverage(&bytes, &coverage)?.ok_or(Error::Fixture)
}

async fn matching_ids(
    reader_ctx: &Reader,
    table: &Table,
    draft: rsigma_antalya_runner::PreparedSelect,
) -> Result<Vec<String>, Error> {
    let mut runner = Runner::with_catalogs(
        reader_ctx.config.clone(),
        RunnerLimits::default(),
        Table::catalogs(table.name, &table.retained.pin)?,
    )?;
    let id = runner.admit(draft.authorize(reader_ctx.endpoint.clone(), reader())?)?;
    let receipt = runner.prepare(id).await?;
    journal(&receipt)?;
    runner.complete(id).await?;
    let result = runner.take_verified(id)?;
    let mut ids = Vec::new();
    for batch in result.batches() {
        let column = batch
            .column_by_name("event_id")
            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
            .ok_or(Error::Fixture)?;
        for value in column.iter() {
            ids.push(value.ok_or(Error::Fixture)?.to_owned());
        }
    }
    ids.sort();
    Ok(ids)
}

#[tokio::test]
#[ignore = "requires the owned, fenced RSIGMA_ICEBERG_WILDCARD fixture"]
async fn guarded_detection_preserves_occurrences() -> Result<(), Error> {
    const TABLE: &str = "identity_wildcard";
    let records: Value = serde_json::from_reader(
        std::fs::File::open(std::env::var("RSIGMA_IDENTITY_RETENTION")?)?.take(262145),
    )?;
    let table = Table::bind(&records, TABLE)?;
    let (issuer, reader_ctx) = clients()?;
    let endpoint = &reader_ctx.endpoint;
    let proof = Arc::new(
        table
            .issue(&issuer, endpoint, &grant())
            .await?
            .ok_or(Error::Fixture)?,
    );
    let files = covered_files(&issuer, endpoint, table.retained.pin.snapshot_id()).await?;
    let absent = files
        .iter()
        .find(|(_, values)| values.as_slice() == ["absent"])
        .map(|(path, _)| path)
        .ok_or(Error::Fixture)?;
    let index = Arc::new(fixture_index(&table, &records["tables"][TABLE], &files)?);
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: file guard\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {category: test}\ndetection: {s: {E|contains: Needle}, condition: s}",
    )?;
    let window = ScanWindow::new(100_000_000, 110_000_000, 0)?;
    let prepare = |manifest: &SourceManifest| -> Result<_, Error> {
        prepare_scan(&rules, manifest, window)?
            .pop()
            .ok_or(Error::Fixture)
    };
    let checked = reader_ctx.checked(&table, Some(&proof)).await?;
    let baseline = prepare(&checked)?;
    let indexed = prepare(&checked.with_wildcard_index(Arc::clone(&index)))?;
    let absent = rsigma_convert::backends::clickhouse::str_literal(absent);
    assert!(indexed.sql().contains(&format!("_path NOT IN ({absent})")));
    let (base_prefix, residual) = baseline
        .sql()
        .split_once("SELECT * FROM __rsigma_input WHERE ")
        .ok_or(Error::Fixture)?;
    assert!(!base_prefix.contains("_path"));
    assert!(indexed.sql().ends_with(residual));
    assert_eq!(indexed.source_manifest(), baseline.source_manifest());
    let (restored, _) = SourceManifest::restore(indexed.source_manifest().ok_or(Error::Fixture)?)?;
    assert!(
        !prepare(&restored.with_wildcard_index(index))?
            .sql()
            .contains("_path")
    );
    let expected = ["b1", "b2", "c1"];
    assert_eq!(matching_ids(&reader_ctx, &table, baseline).await?, expected);
    let actual = matching_ids(&reader_ctx, &table, indexed).await?;
    assert_eq!(actual, expected);
    println!(
        "The exact and guarded scans returned {} event IDs: {actual:?}",
        actual.len()
    );
    Ok(())
}
