use rsigma_data::Contract;
use std::{
    io::{Read, Write},
    path::Path,
};
fn read(path: &str, limit: usize) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let mut bytes = Vec::new();
    std::fs::File::open(Path::new(path))?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err("input exceeds size limit".into());
    }
    Ok(bytes)
}
fn run() -> Result<i32, Box<dyn std::error::Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    if args.len() < 3 {
        return Err("usage: rsigma-data qualify CONTRACT.json RULES.yml COLUMNS.json | project CONTRACT.json EVENTS.jsonl".into());
    }
    let contract = Contract::from_json(&read(&args[1], 1024 * 1024)?)?;
    let (bytes, code) = match args[0].as_str() {
        "qualify" if args.len() == 4 => {
            let yaml = String::from_utf8(read(&args[2], 4 * 1024 * 1024)?)?;
            let rules =
                rsigma_parser::parse_sigma_yaml(&yaml).map_err(|_| "invalid Sigma document")?;
            let columns = serde_json::from_slice(&read(&args[3], 1024 * 1024)?)?;
            let mut backend = rsigma_convert::backends::clickhouse::ClickHouseBackend::new();
            backend.as_of_unix_micros = Some(0);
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
        "project" if args.len() == 3 => {
            let input = String::from_utf8(read(&args[2], 4 * 1024 * 1024)?)?;
            let mut output = Vec::new();
            for (index, line) in input.lines().filter(|s| !s.trim().is_empty()).enumerate() {
                if index >= 1024 {
                    return Err("too many events".into());
                }
                let row = contract.project_json(line.as_bytes())?;
                let bytes = serde_json::to_vec(&row)?;
                if output.len() + bytes.len() + 1 > 8 * 1024 * 1024 {
                    return Err("output exceeds size limit".into());
                }
                output.extend(bytes);
                output.push(b'\n');
            }
            (output, 0)
        }
        _ => return Err("invalid command or argument count".into()),
    };
    if bytes.len() > 8 * 1024 * 1024 {
        return Err("output exceeds size limit".into());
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
