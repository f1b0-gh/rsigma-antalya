#[path = "../tests/support/native_parquet.rs"]
mod fixture;
use ecspect_sdk_core::{
    analytics::DatasetDescriptor, parquet_native::ParquetDataset, raw_document::RawDocument,
};
use std::{env, fs, path::PathBuf};

#[derive(Debug)]
enum Error {
    Sdk(ecspect_sdk_core::Error),
    Io(std::io::Error),
    Env(env::VarError),
    Mismatch,
}
impl From<ecspect_sdk_core::Error> for Error {
    fn from(e: ecspect_sdk_core::Error) -> Self {
        Self::Sdk(e)
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<env::VarError> for Error {
    fn from(e: env::VarError) -> Self {
        Self::Env(e)
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sdk(_) => f.write_str("native SDK fixture failed"),
            Self::Io(_) => f.write_str("fixture I/O failed"),
            Self::Env(_) => f.write_str("fixture output missing"),
            Self::Mismatch => f.write_str("native roundtrip differs"),
        }
    }
}
impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Sdk(e) => Some(e),
            Self::Io(e) => Some(e),
            Self::Env(e) => Some(e),
            Self::Mismatch => None,
        }
    }
}
fn main() -> Result<(), Error> {
    let output = PathBuf::from(env::var("RSIGMA_NATIVE_FIXTURE_OUTPUT")?);
    fs::create_dir(&output)?;
    let fixture = fixture::Fixture::new()?;
    fs::write(
        fixture.0.join("catalogue/record.ncl"),
        r#"{record="raw",schema={format_version=1,fields={
      "event.created"={date_pair=true},"event.ingested"={date_encoding="epoch_millis",cardinality="scalar"},
      "process.args"={cardinality="array",keyword_tuple=["string","string"]},
      "client.geo.location"={cardinality="scalar"},"source.geo.location"={cardinality="array"},
      "container.labels"={cardinality="scalar",dictionary_values="string"},
      "dll.pe.go_imports"={cardinality="array"},"gen_ai.request.frequency_penalty"={cardinality="scalar"}
    }}}"#,
    )?;
    let documents: [&[u8]; 3] = [
        br#"{"event":{"dataset":"test.raw","created":[1767225600000,"2026-01-01T00:00:00Z"],"ingested":1.7672256e12},"process":{"args":["curl","curl"]},"client":{"geo":{"location":[2.35,48.85]}},"source":{"geo":{"location":[{"lat":48.85,"lon":2.35},{"type":"Point","coordinates":[3,4,1e400]},"u4pruydqqvj"]}},"container":{"labels":{"literal.key":["x","x"]}},"dll":{"pe":{"go_imports":[{},{"literal.key":[1e400,null,{"x":false}]}]}},"gen_ai":{"request":{"frequency_penalty":-0.0}}}"#,
        br#"{"event":{"dataset":"test.raw","created":"2026-01-01T00:00:00Z"},"client":{"geo":{"location":{"type":"Point","coordinates":[3,4]}}},"container":{"labels":{}},"gen_ai":{"request":{"frequency_penalty":1e400}}}"#,
        br#"{"event":{"dataset":"test.raw"},"source":{"geo":{"location":[]}},"dll":{"pe":{"go_imports":[]}}}"#,
    ];
    let plan = fixture::compiled(&fixture)?;
    let codec = ParquetDataset::compile(&plan)?;
    let descriptor = DatasetDescriptor::from_dataset(&plan)?;
    let (_, registry) = fixture::registry(&fixture)?;
    codec.write(&output.join("native.parquet"), &registry, "raw", &documents)?;
    let actual = codec.read(&output.join("native.parquet"), &registry)?;
    let expected = documents
        .iter()
        .map(|d| RawDocument::parse(d)?.write_compact())
        .collect::<Result<Vec<_>, ecspect_sdk_core::Error>>()?;
    if actual != expected {
        return Err(Error::Mismatch);
    }
    fs::write(output.join("events.jsonl"), expected.join("\n") + "\n")?;
    fs::write(output.join("descriptor.json"), descriptor.bytes())?;
    fs::write(output.join("descriptor.sha256"), descriptor.fingerprint())?;
    fs::create_dir(output.join("catalogue"))?;
    for name in ["manifest.ncl", "release.ncl", "config.ncl", "record.ncl"] {
        fs::copy(
            fixture.0.join("catalogue").join(name),
            output.join("catalogue").join(name),
        )?;
    }
    println!(
        "native SDK validated and roundtripped {} rows",
        actual.len()
    );
    Ok(())
}
