#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_data::Contract;
use std::{
    io::{Read, Write},
    path::Path,
};
fn read(path: &str, limit: usize) -> Result<Vec<u8>, CliError> {
    let mut bytes = Vec::new();
    std::fs::File::open(Path::new(path))?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(CliError::InputLimit {
            path: path.into(),
            limit,
        });
    }
    Ok(bytes)
}
fn run() -> Result<i32, CliError> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() < 2 {
        return Err(CliError::Usage);
    }
    let contract = Contract::from_json(&read(&args[1], 1024 * 1024)?)?;
    let (bytes, code) = match args[0].as_str() {
        "native-schema" if args.len() == 2 => {
            let schema = contract
                .tagged_json_schema()
                .ok_or(CliError::NativeProfile)?;
            (serde_json::to_vec_pretty(&schema)?, 0)
        }
        "qualify" if args.len() == 4 => {
            let yaml = String::from_utf8(read(&args[2], 4 * 1024 * 1024)?)?;
            let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let columns: std::collections::BTreeMap<String, String> =
                serde_json::from_slice(&read(&args[3], 1024 * 1024)?)?;
            let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
            // The qualification clock follows the event column in the supplied schema.
            backend.as_of_unix_nanos = Some(0);
            if backend
                .validate_correlation_timestamp(
                    columns
                        .iter()
                        .map(|(name, ty)| (name.as_str(), ty.as_str())),
                )
                .is_err()
            {
                backend.as_of_unix_nanos = None;
                backend.as_of_unix_micros = Some(0);
            }
            let result = rsigma_data::qualify(&contract, &rules, &columns, backend)?;
            (
                serde_json::to_vec_pretty(result.report())?,
                if result.report().is_compatible() {
                    0
                } else {
                    2
                },
            )
        }
        "project" | "native" if args.len() == 3 => {
            let input = String::from_utf8(read(&args[2], 4 * 1024 * 1024)?)?;
            let mut output = Vec::new();
            for (index, line) in input.lines().filter(|s| !s.trim().is_empty()).enumerate() {
                if index >= 1024 {
                    return Err(CliError::EventLimit);
                }
                let row = contract.project_json(line.as_bytes())?;
                let bytes = if args[0] == "native" {
                    serde_json::to_vec(&contract.native_row(&row)?)?
                } else {
                    serde_json::to_vec(&row)?
                };
                if output.len() + bytes.len() + 1 > 8 * 1024 * 1024 {
                    return Err(CliError::OutputLimit);
                }
                output.extend(bytes);
                output.push(b'\n');
            }
            (output, 0)
        }
        _ => return Err(CliError::Usage),
    };
    if bytes.len() > 8 * 1024 * 1024 {
        return Err(CliError::OutputLimit);
    }
    let mut stdout = std::io::stdout().lock();
    stdout.write_all(&bytes)?;
    if !bytes.ends_with(b"\n") {
        stdout.write_all(b"\n")?;
    }
    Ok(code)
}
fn main() {
    match run() {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            eprintln!("{e}");
            std::process::exit(1);
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum CliError {
    #[error(
        "usage: rsigma-data qualify CONTRACT.json RULES.yml COLUMNS.json | project CONTRACT.json EVENTS.jsonl | native CONTRACT.json EVENTS.jsonl | native-schema CONTRACT.json"
    )]
    Usage,
    #[error("native-schema requires a tagged native JSON contract")]
    NativeProfile,
    #[error("input {path} exceeds {limit} bytes")]
    InputLimit { path: String, limit: usize },
    #[error("too many events")]
    EventLimit,
    #[error("output exceeds size limit")]
    OutputLimit,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("invalid Sigma document")]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error("invalid JSON document")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
}
