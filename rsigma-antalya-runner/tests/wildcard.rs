#![cfg(feature = "iceberg-wildcard")]
use libwildcard::{
    core::View,
    puffin::{self, IndexInfo, ngram::BoundedNgramIndexBuilder},
};
use rsigma_antalya_runner::wildcard::{AsciiCoverage, AuthenticatedFileIndex, Normalization};
use sha2::{Digest, Sha256};
use uuid::Uuid;

fn index() -> Result<(AsciiCoverage, Vec<u8>), puffin::Error> {
    let mut b = BoundedNgramIndexBuilder::new(&[View::Lower], 32)?;
    for (path, value) in [
        ("covered/hit", b"ATTACK".as_slice()),
        ("covered/benign", b"safe"),
        (
            "covered/oversize",
            b"over the index limit even if the field is ascii",
        ),
    ] {
        let file = b.try_add_file(path)?;
        b.try_add_value(file, value)?;
    }
    let info = IndexInfo {
        column: "host".into(),
        field_id: 4,
        snapshot_id: 42,
        sequence_number: 1,
        max_value_bytes: 32,
    };
    let bytes = puffin::write_index(&b.finish(), &info)?;
    let coverage = AsciiCoverage {
        normalization: Normalization::AsciiOnlyV1,
        table_uuid: Uuid::from_u128(10),
        field: info.column,
        field_id: info.field_id,
        snapshot_id: info.snapshot_id,
        sequence_number: info.sequence_number,
        index_sha256: Sha256::digest(&bytes).into(),
    };
    Ok((coverage, bytes))
}

#[test]
fn excludes_only_certified_negatives_for_the_bound_source() -> Result<(), puffin::Error> {
    let (coverage, bytes) = index()?;
    let loaded = AuthenticatedFileIndex::from_ascii_coverage(&bytes, &coverage)?;
    let guard =
        |uuid, snapshot, field, needle| loaded.as_ref()?.file_guard(uuid, snapshot, field, needle);
    assert_eq!(
        guard(coverage.table_uuid, 42, "host", "attACK").as_deref(),
        Some("_path NOT IN ('covered/benign')")
    );
    assert!(guard(Uuid::from_u128(11), 42, "host", "attack").is_none());
    assert!(guard(coverage.table_uuid, 43, "host", "attack").is_none());
    assert!(guard(coverage.table_uuid, 42, "other", "attack").is_none());
    for unsupported in ["", "attacK", "att*ck", "a?c", "x%y", "x_y", "x\\y"] {
        assert!(guard(coverage.table_uuid, 42, "host", unsupported).is_none());
    }
    Ok(())
}

#[test]
fn rejected_bindings_never_exclude_rows() -> Result<(), puffin::Error> {
    let (coverage, bytes) = index()?;
    for mismatch in [
        AsciiCoverage {
            snapshot_id: 99,
            ..coverage.clone()
        },
        AsciiCoverage {
            sequence_number: 0,
            ..coverage.clone()
        },
        AsciiCoverage {
            field_id: 1,
            ..coverage.clone()
        },
        AsciiCoverage {
            field: "url".into(),
            ..coverage.clone()
        },
        AsciiCoverage {
            table_uuid: Uuid::nil(),
            ..coverage.clone()
        },
        AsciiCoverage {
            index_sha256: [0; 32],
            ..coverage.clone()
        },
    ] {
        assert!(AuthenticatedFileIndex::from_ascii_coverage(&bytes, &mismatch)?.is_none());
    }
    let corrupt = [0, 1, 2];
    let mut matching = coverage;
    matching.index_sha256 = Sha256::digest(corrupt).into();
    assert!(AuthenticatedFileIndex::from_ascii_coverage(&corrupt, &matching).is_err());
    Ok(())
}
