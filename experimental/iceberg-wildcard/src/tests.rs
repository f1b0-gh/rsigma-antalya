use super::*;
use crate::producer::produce;
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{Field, Schema};
use parquet::arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY};
use parquet::file::properties::WriterProperties;

fn parquet_file(
    dir: &Path,
    name: &str,
    field: &str,
    id: Option<i32>,
    values: ArrayRef,
) -> Result<InputFile, Error> {
    let mut spec = Field::new(field, values.data_type().clone(), true);
    if let Some(id) = id {
        spec = spec.with_metadata(HashMap::from([(
            PARQUET_FIELD_ID_META_KEY.into(),
            id.to_string(),
        )]));
    }
    let path = dir.join(name);
    let schema = Arc::new(Schema::new(vec![spec]));
    let batch = RecordBatch::try_new(schema.clone(), vec![values])?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(1100))
        .build();
    let mut writer = ArrowWriter::try_new(File::create(&path)?, schema, Some(properties))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(InputFile {
        local: path.to_string_lossy().into_owned(),
        lake_path: format!("warehouse/data/{name}"),
    })
}

fn strings(values: &[Option<&str>]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

#[test]
fn certifies_every_value_and_indexes_only_the_physical_iceberg_string() -> Result<(), Error> {
    let directory = tempfile::tempdir()?;
    let dir = directory.path();
    let mut mixed = vec![Some("safe"); 2201];
    mixed.push(Some("value with Kelvin"));
    let oversized = "X".repeat(8193);
    let files = vec![
        parquet_file(
            dir,
            "a.parquet",
            "host",
            Some(2),
            strings(&[None, Some("MAIL.ABC")]),
        )?,
        parquet_file(
            dir,
            "b.parquet",
            "host",
            Some(2),
            strings(&[Some("different")]),
        )?,
        parquet_file(
            dir,
            "overlong.parquet",
            "host",
            Some(2),
            strings(&[Some(&oversized)]),
        )?,
        parquet_file(dir, "unicode.parquet", "host", Some(2), strings(&mixed))?,
        parquet_file(
            dir,
            "missing.parquet",
            "renamed",
            Some(2),
            strings(&[Some("value")]),
        )?,
        parquet_file(
            dir,
            "wrong-id.parquet",
            "host",
            Some(8),
            strings(&[Some("value")]),
        )?,
        parquet_file(
            dir,
            "no-id.parquet",
            "host",
            None,
            strings(&[Some("value")]),
        )?,
        parquet_file(
            dir,
            "int.parquet",
            "host",
            Some(2),
            Arc::new(Int32Array::from(vec![1])),
        )?,
    ];
    let manifest = Manifest {
        table_uuid: Uuid::from_u128(7),
        snapshot_id: 10,
        sequence_number: 3,
        field_id: 2,
        field: "host".into(),
        files,
    };
    let (bytes, coverage) = produce(&manifest)?;
    let indexed = puffin::read_first_index(&bytes)?;
    let paths: Vec<_> = indexed
        .iter()
        .flat_map(|(_, index)| &index.files)
        .map(|f| (f.path.as_str(), f.record_count))
        .collect();
    assert_eq!(
        paths,
        [
            ("warehouse/data/a.parquet", 2),
            ("warehouse/data/b.parquet", 1),
            ("warehouse/data/overlong.parquet", 1)
        ]
    );
    let index = authenticated(&manifest, &bytes, &coverage)?;
    let requests = b"{\"field\":\"host\",\"literal\":\"mail\"}\n{\"field\":\"host\",\"literal\":\"*mail*\"}\n{}\n\xff\n";
    let mut output = Vec::new();
    serve(index.as_ref(), &requests[..], &mut output)?;
    let replies = serde_json::Deserializer::from_slice(&output)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(replies.len(), 4);
    assert_eq!(
        replies[0]["guard"].as_str(),
        Some("_path NOT IN ('warehouse/data/b.parquet')")
    );
    assert!(replies[1]["guard"].is_null());
    assert!(replies[2]["guard"].is_null());
    assert!(replies[3]["guard"].is_null());
    let valid = b"{\"field\":\"host\",\"literal\":\"mail\"}\n";
    let mut oversized_request = vec![b' '; 17_000];
    oversized_request.extend_from_slice(valid);
    oversized_request.extend_from_slice(valid);
    output.clear();
    serve(index.as_ref(), oversized_request.as_slice(), &mut output)?;
    let resumed = serde_json::Deserializer::from_slice(&output)
        .into_iter::<serde_json::Value>()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        resumed,
        [serde_json::json!({"guard": null}), replies[0].clone()]
    );
    assert!(authenticated(&manifest, b"corrupt", &coverage)?.is_none());
    let other = Manifest {
        sequence_number: 4,
        ..manifest
    };
    assert!(authenticated(&other, &bytes, &coverage)?.is_none());
    Ok(())
}

#[test]
fn oversized_file_and_footer_are_omitted_before_the_decoder_opens_them() -> Result<(), Error> {
    use std::io::{Seek, SeekFrom};

    let directory = tempfile::tempdir()?;
    let big_path = directory.path().join("big.parquet");
    File::create(&big_path)?.set_len((256 << 20) + 1)?;
    let footer_path = directory.path().join("footer.parquet");
    let mut file = File::create(&footer_path)?;
    file.set_len((2 << 20) + 12)?;
    file.seek(SeekFrom::End(-8))?;
    file.write_all(&(2_u32 << 20).to_le_bytes())?;
    file.write_all(b"PAR1")?;

    let manifest = Manifest {
        table_uuid: Uuid::from_u128(10),
        snapshot_id: 11,
        sequence_number: 1,
        field_id: 1,
        field: "host".into(),
        files: [big_path, footer_path]
            .into_iter()
            .map(|path| {
                let local = path.to_string_lossy().into_owned();
                InputFile {
                    lake_path: local.clone(),
                    local,
                }
            })
            .collect(),
    };
    let (bytes, coverage) = produce(&manifest)?;
    assert!(puffin::read_first_index(&bytes)?.is_some_and(|(_, index)| index.files.is_empty()));
    let host = authenticated(&manifest, &bytes, &coverage)?;
    let mut output = Vec::new();
    serve(
        host.as_ref(),
        &b"{\"field\":\"host\",\"literal\":\"example\"}\n"[..],
        &mut output,
    )?;
    assert_eq!(output, b"{\"guard\":null}\n");
    Ok(())
}
