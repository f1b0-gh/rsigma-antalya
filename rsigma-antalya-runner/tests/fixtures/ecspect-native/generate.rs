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
      "@timestamp"={required=true,cardinality="scalar"},
      "event.id"={required=true,cardinality="scalar"},
      "event.action"={required=true,cardinality="scalar"},
      "process.pid"={required=true,cardinality="scalar",minimum=0},
      "dns.answers"={cardinality="array",fields={name={cardinality="scalar"},data={cardinality="scalar"}}},
      "container.labels"={cardinality="scalar",dictionary_values="string"},
      "entity.raw.evidence"={raw_type="json",cardinality="scalar"}},variant={field="event.action",cases={a={fields={"process.name"={cardinality="scalar"}}},b={fields={"process.name"={cardinality="array"}}}}}}}"#,
    )?;
    let documents: [&[u8]; 4] = [
        br#"{"@timestamp":"1970-01-01T00:00:01Z","event":{"id":"0","action":"a","dataset":"test.raw"},"process":{"pid":1}}"#,
        br#"{"@timestamp":"1970-01-01T00:00:02Z","event":{"id":"1","action":"a","dataset":"test.raw"},"process":{"pid":9223372036854775807,"name":"alice"},"dns":{"answers":[{"name":"one","data":"same"},{"name":"two","data":"same"}]},"container":{"labels":{"literal.key":"v","x/y~z":""}},"entity":{"raw":{"evidence":{"n":-0.0,"empty":[],"null":null,"matrix":[[7,null,9],[],null],"records":[[{"x":7,"name":null}],[null,{"x":9}]]}}}}"#,
        br#"{"@timestamp":"1970-01-01T00:00:03Z","event":{"id":"2","action":"b","dataset":"test.raw"},"process":{"pid":9.007199254740993e15,"name":["same","same"]},"dns":{"answers":[]},"container":{"labels":{}},"entity":{"raw":{"evidence":{"matrix":null,"records":[]}}}}"#,
        br#"{"@timestamp":"1970-01-01T00:00:04Z","event":{"id":"3","action":"b","dataset":"test.raw"},"process":{"pid":1e0,"name":[]},"dns":{"answers":[{}, {"name":"alice"}]},"container":{"labels":{"a.b/~":"alice"}},"entity":{"raw":{"evidence":{"nested":[null,{"bits":-0.0,"unsigned":18446744073709551615}],"matrix":[],"records":[]}}}}"#,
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
    let appended: &[u8] = br#"{"@timestamp":"1970-01-01T00:00:05Z","container":{"labels":{"literal.key":"v","x/y~z":""}},"dns":{"answers":[{"data":"same","name":"one"},{"data":"same","name":"two"}]},"entity":{"raw":{"evidence":{"empty":[],"n":-0.0,"null":null,"matrix":[[7,null,11],[],null],"records":[[{"x":7,"name":null}],[null,{"x":9}]]}}},"event":{"action":"a","dataset":"test.raw","id":"4"},"process":{"name":"alice","pid":9223372036854775807}}"#;
    codec.write(&output.join("append.parquet"), &registry, "raw", &[appended])?;
    let appended_expected=RawDocument::parse(appended)?.write_compact()?;
    if codec.read(&output.join("append.parquet"), &registry)? != vec![appended_expected.clone()] {
        return Err(Error::Mismatch);
    }
    fs::write(output.join("append.jsonl"), appended_expected + "\n")?;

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
