#![forbid(unsafe_code)]

mod producer;
#[path = "../../../rsigma-antalya-runner/src/wildcard.rs"]
mod wildcard;

use libwildcard::puffin;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::ffi::OsString;
use std::fs::File;
use std::io::{self, BufRead, Read, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use wildcard::{AsciiCoverage, AuthenticatedFileIndex};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("usage: iceberg-wildcard (build|serve) MANIFEST.json SIDECAR.puffin COVERAGE.json")]
    Usage,
    #[error("invalid snapshot or indexed field binding")]
    InvalidBinding,
    #[error("expected distinct, nonempty data file paths")]
    InvalidFiles,
    #[error("{0} exceeds its input byte limit")]
    InputSize(PathBuf),
    #[error("projected Parquet row count differs from the row group metadata")]
    RowCount,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error(transparent)]
    Lake(#[from] libwildcard::lake::LakeError),
    #[error(transparent)]
    Puffin(#[from] puffin::Error),
    #[cfg(test)]
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InputFile {
    local: String,
    lake_path: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Manifest {
    table_uuid: Uuid,
    snapshot_id: i64,
    sequence_number: i64,
    field_id: i32,
    field: String,
    #[serde(default)]
    files: Vec<InputFile>,
}

fn read_limited(path: &Path, limit: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::InputSize(path.to_owned()));
    }
    Ok(bytes)
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, Error> {
    Ok(serde_json::from_slice(&read_limited(path, 1 << 20)?)?)
}

fn publish(path: &Path, bytes: &[u8]) -> Result<(), Error> {
    let dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut file = tempfile::NamedTempFile::new_in(dir)?;
    file.write_all(bytes)?;
    file.persist(path).map_err(|e| e.error)?;
    Ok(())
}

struct QueryHost {
    table_uuid: Uuid,
    snapshot_id: i64,
    index: AuthenticatedFileIndex,
}

fn authenticated(
    binding: &Manifest,
    bytes: &[u8],
    coverage: &AsciiCoverage,
) -> Result<Option<QueryHost>, Error> {
    if binding.table_uuid != coverage.table_uuid
        || binding.snapshot_id != coverage.snapshot_id
        || binding.sequence_number != coverage.sequence_number
        || binding.field_id != coverage.field_id
        || binding.field != coverage.field
    {
        return Ok(None);
    }
    Ok(
        AuthenticatedFileIndex::from_ascii_coverage(bytes, coverage)?.map(|index| QueryHost {
            table_uuid: binding.table_uuid,
            snapshot_id: binding.snapshot_id,
            index,
        }),
    )
}

fn load(manifest: &Path, sidecar: &Path, evidence: &Path) -> Result<Option<QueryHost>, Error> {
    authenticated(
        &read_json(manifest)?,
        &read_limited(sidecar, puffin::MAX_INDEX_FILE_BYTES)?,
        &read_json(evidence)?,
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    field: String,
    literal: String,
}

#[derive(Serialize)]
struct Response {
    guard: Option<String>,
}

fn serve(
    host: Option<&QueryHost>,
    mut input: impl BufRead,
    mut output: impl Write,
) -> Result<(), Error> {
    const MAX_REQUEST_BYTES: u64 = 16 << 10;
    let mut line = Vec::new();
    loop {
        line.clear();
        let size = (&mut input)
            .take(MAX_REQUEST_BYTES + 1)
            .read_until(b'\n', &mut line)?;
        if size == 0 {
            return Ok(());
        }
        let within_budget = size as u64 <= MAX_REQUEST_BYTES;
        if !within_budget && !line.ends_with(b"\n") {
            input.skip_until(b'\n')?;
        }
        let guard = host.filter(|_| within_budget).and_then(|host| {
            let req = serde_json::from_slice::<Request>(&line).ok()?;
            host.index
                .file_guard(host.table_uuid, host.snapshot_id, &req.field, &req.literal)
        });
        serde_json::to_writer(&mut output, &Response { guard })?;
        output.write_all(b"\n")?;
        output.flush()?;
    }
}

fn main() -> Result<(), Error> {
    let args: Vec<OsString> = std::env::args_os().skip(1).collect();
    let [cmd, manifest, sidecar, evidence] = args.as_slice() else {
        return Err(Error::Usage);
    };
    let manifest = Path::new(manifest);
    let sidecar = Path::new(sidecar);
    let evidence = Path::new(evidence);
    if cmd == "build" {
        let (bytes, coverage) = producer::produce(&read_json(manifest)?)?;
        publish(sidecar, &bytes)?;
        publish(evidence, &serde_json::to_vec_pretty(&coverage)?)?;
        return Ok(());
    }
    if cmd == "serve" {
        let host = load(manifest, sidecar, evidence).unwrap_or_else(|err| {
            eprintln!("wildcard index unavailable, using complete scan: {err}");
            None
        });
        return serve(host.as_ref(), io::stdin().lock(), io::stdout().lock());
    }
    Err(Error::Usage)
}

#[cfg(test)]
mod tests;
