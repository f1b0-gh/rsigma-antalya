//! Candidate files for a positive literal on a protected Iceberg snapshot.
//! RSigma remains responsible for the exact row predicate and source validation.

use libwildcard::{
    antalya::lake_path_filter_with_inventory,
    core::{Kind, View},
    puffin::{self, ngram::NgramIndex},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Producer promise for the physical field in each immutable indexed file.
/// An earlier sidecar without this promise is ineligible for Sigma pruning.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub enum Normalization {
    #[serde(rename = "ascii-only-v1")]
    AsciiOnlyV1,
}

/// The host must obtain this binding from a trusted producer for its own table.
/// A checksum supplied by an untrusted party does not authenticate its claims.
/// Omitted files, including files with non-ASCII values, are always candidates.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AsciiCoverage {
    pub normalization: Normalization,
    pub table_uuid: Uuid,
    pub snapshot_id: i64,
    pub sequence_number: i64,
    pub field_id: i32,
    pub field: String,
    pub index_sha256: [u8; 32],
}

/// Decoded once by the host and shareable across queries on its pinned snapshot.
pub struct AuthenticatedFileIndex {
    table_uuid: Uuid,
    snapshot_id: i64,
    field: String,
    index: NgramIndex,
    paths: Vec<String>,
}

impl AuthenticatedFileIndex {
    /// A binding mismatch makes the optional index unusable. A malformed bound
    /// blob returns the typed codec error and cannot supply an exclusion.
    pub fn from_ascii_coverage(
        bytes: &[u8],
        coverage: &AsciiCoverage,
    ) -> Result<Option<Self>, puffin::Error> {
        if bytes.len() > puffin::MAX_INDEX_FILE_BYTES
            || coverage.table_uuid.is_nil()
            || coverage.snapshot_id <= 0
            || coverage.sequence_number < 0
            || coverage.field_id <= 0
            || coverage.field.is_empty()
            || coverage.field.len() > 1024
            || <[u8; 32]>::from(Sha256::digest(bytes)) != coverage.index_sha256
        {
            return Ok(None);
        }
        let Some((metadata, index)) = puffin::read_first_index(bytes)? else {
            return Ok(None);
        };
        if metadata.snapshot_id != coverage.snapshot_id
            || metadata.sequence_number != coverage.sequence_number
            || metadata.fields.as_slice() != [coverage.field_id]
            || metadata.properties.get("column") != Some(&coverage.field)
            || !index.views.contains(&View::Lower)
        {
            return Ok(None);
        }
        let paths = index.files.iter().map(|file| file.path.clone()).collect();
        Ok(Some(Self {
            table_uuid: coverage.table_uuid,
            snapshot_id: coverage.snapshot_id,
            field: coverage.field.clone(),
            index,
            paths,
        }))
    }

    /// Produce only a file exclusion for a proven necessary substring.
    /// The caller must keep the original Sigma predicate. An unselective or
    /// unsupported lookup leaves the ordinary scan in place.
    pub fn file_guard(
        &self,
        table_uuid: Uuid,
        snapshot_id: i64,
        field: &str,
        literal: &str,
    ) -> Option<String> {
        if self.table_uuid != table_uuid
            || self.snapshot_id != snapshot_id
            || self.field != field
            || literal.is_empty()
            || literal.len() > 512
            || !literal.bytes().all(|b| {
                b.is_ascii()
                    && !b.is_ascii_control()
                    && !matches!(b, b'*' | b'?' | b'\\' | b'%' | b'_')
            })
        {
            return None;
        }
        let candidates = self
            .index
            .candidates(Kind::Wildcard, &format!("*{literal}*"), View::Lower)
            .ok()?;
        if candidates.files.len() == self.paths.len() {
            return None;
        }
        let selected: Vec<_> = candidates
            .files
            .iter()
            .map(|file| file.path.clone())
            .collect();
        lake_path_filter_with_inventory(&self.paths, &selected, None)
            .ok()?
            .condition
    }
}
