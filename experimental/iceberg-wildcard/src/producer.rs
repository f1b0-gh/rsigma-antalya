use std::collections::HashSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

use libwildcard::core::View;
use libwildcard::lake::{DataFile, index_parquet};
use libwildcard::puffin::{IndexInfo, write_index};
use parquet::basic::{ConvertedType, LogicalType, Type};
use parquet::column::reader::ColumnReader;
use parquet::file::metadata::FooterTail;
use parquet::file::reader::{FileReader, SerializedFileReader};
use sha2::{Digest, Sha256};

use crate::wildcard::{AsciiCoverage, Normalization};
use crate::{Error, InputFile, Manifest};

/// Inspect only the physical Iceberg field. Nulls contribute no string bytes.
/// The manifest supplies trusted local copies of immutable snapshot objects.
fn all_ascii(input: &InputFile, manifest: &Manifest) -> Result<bool, Error> {
    let mut source = File::open(&input.local)?;
    let meta = source.metadata()?;
    if !meta.is_file() || !(12..=(256 << 20)).contains(&meta.len()) {
        return Ok(false);
    }
    source.seek(SeekFrom::End(-8))?;
    let mut trailer = [0; 8];
    source.read_exact(&mut trailer)?;
    let footer = FooterTail::try_from(trailer)?;
    if footer.is_encrypted_footer()
        || footer.metadata_length() > 1 << 20
        || footer.metadata_length() as u64 > meta.len() - 12
    {
        return Ok(false);
    }
    let file = SerializedFileReader::new(source)?;
    let schema = file.metadata().file_metadata().schema_descr();
    if file.num_row_groups() > 4096 || schema.num_columns() > 64 {
        return Ok(false);
    }
    let mut named =
        schema.columns().iter().enumerate().filter(
            |(_, column)| matches!(column.path().parts(), [name] if name == &manifest.field),
        );
    let Some((leaf, column)) = named.next() else {
        return Ok(false);
    };
    let info = column.self_type().get_basic_info();
    if named.next().is_some()
        || column.max_rep_level() != 0
        || column.physical_type() != Type::BYTE_ARRAY
        || !(matches!(column.logical_type_ref(), Some(LogicalType::String))
            || column.converted_type() == ConvertedType::UTF8)
        || !info.has_id()
        || info.id() != manifest.field_id
    {
        return Ok(false);
    }
    let mut values = Vec::new();
    let mut levels = Vec::new();
    for group_id in 0..file.num_row_groups() {
        let group = file.get_row_group(group_id)?;
        let Some(chunk) = group.metadata().columns().get(leaf) else {
            return Ok(false);
        };
        if !(0..=1_000_000).contains(&group.metadata().num_rows())
            || !(0..=(64 << 20)).contains(&chunk.uncompressed_size())
            || !(0..=(64 << 20)).contains(&chunk.compressed_size())
            || chunk.file_path().is_some_and(|path| !path.is_empty())
        {
            return Ok(false);
        }
        let ColumnReader::ByteArrayColumnReader(mut reader) = group.get_column_reader(leaf)? else {
            return Ok(false);
        };
        let mut remaining = group.metadata().num_rows();
        loop {
            levels.clear();
            values.clear();
            let (rows, _, _) = reader.read_records(1024, Some(&mut levels), None, &mut values)?;
            if rows == 0 {
                break;
            }
            if values.iter().any(|value| !value.data().is_ascii()) {
                return Ok(false);
            }
            remaining = remaining
                .checked_sub(rows as i64)
                .filter(|&n| n >= 0)
                .ok_or(Error::RowCount)?;
        }
        if remaining != 0 {
            return Err(Error::RowCount);
        }
    }
    Ok(true)
}

pub(super) fn produce(manifest: &Manifest) -> Result<(Vec<u8>, AsciiCoverage), Error> {
    if manifest.table_uuid.is_nil()
        || manifest.snapshot_id <= 0
        || manifest.sequence_number < 0
        || manifest.field_id <= 0
        || manifest.field.is_empty()
        || manifest.field.len() > 1024
    {
        return Err(Error::InvalidBinding);
    }
    let mut paths = HashSet::new();
    let mut files = Vec::new();
    for input in &manifest.files {
        if input.local.is_empty() || input.lake_path.is_empty() || !paths.insert(&input.lake_path) {
            return Err(Error::InvalidFiles);
        }
        if all_ascii(input, manifest)? {
            files.push(DataFile {
                local: input.local.clone(),
                lake_path: input.lake_path.clone(),
            });
        }
    }
    let info = IndexInfo {
        column: manifest.field.clone(),
        field_id: manifest.field_id,
        snapshot_id: manifest.snapshot_id,
        sequence_number: manifest.sequence_number,
        max_value_bytes: 8192,
    };
    let index = index_parquet(&files, &info.column, &[View::Lower], info.max_value_bytes)?;
    let bytes = write_index(&index, &info)?;
    let coverage = AsciiCoverage {
        table_uuid: manifest.table_uuid,
        snapshot_id: info.snapshot_id,
        sequence_number: info.sequence_number,
        field_id: info.field_id,
        field: info.column,
        index_sha256: Sha256::digest(&bytes).into(),
        normalization: Normalization::AsciiOnlyV1,
    };
    Ok((bytes, coverage))
}
