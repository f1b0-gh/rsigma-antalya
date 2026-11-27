//! Trusted-host preparation console. No credentials, network or activation authority.
use rsigma_antalya_runner::{
    registry::{RegistryDeployment, RegistryError, RegistrySettings},
    source::SourceManifest,
};
use rsigma_data::registry::{MAX_PACKAGE_BYTES, Scope};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    fs::File,
    io::{Read, Write},
    path::Path,
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(
        "usage: registry_prepare context CONFIG.json | prepare CONFIG.json PACKAGE.json EXPECTED_SHA256"
    )]
    Usage,
    #[error("registry console input exceeds its limit")]
    Limit,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Registry(#[from] RegistryError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    scope: Scope,
    source: Value,
    settings: RegistrySettings,
    catalogue: String,
}
fn read(path: &Path) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(MAX_PACKAGE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_PACKAGE_BYTES {
        return Err(Error::Limit);
    }
    Ok(bytes)
}
fn main() -> Result<(), Error> {
    let args = std::env::args_os().skip(1).collect::<Vec<_>>();
    if args.len() < 2 || args.len() > 4 {
        return Err(Error::Usage);
    }
    let config: Config = serde_json::from_slice(&read(Path::new(&args[1]))?)?;
    let (source, window) = SourceManifest::restore(&config.source)?;
    let result = if args[0] == "context" && args.len() == 2 {
        serde_json::to_value(RegistryDeployment::context(
            &source,
            &config.settings,
            &config.catalogue,
        )?)?
    } else if args[0] == "prepare" && args.len() == 4 {
        let bytes = read(Path::new(&args[2]))?;
        let deployment = RegistryDeployment::compile(
            &bytes,
            args[3].to_str().ok_or(Error::Usage)?,
            &config.scope,
            config.settings,
            &source,
            &config.catalogue,
        )?;
        let mut queries = Vec::new();
        let first = deployment.rule_ids().next().ok_or(Error::Usage)?;
        let interval = deployment
            .schedule(first)?
            .backfill(window.from_micros(), window.to_micros(), window.to_micros())?
            .next()
            .ok_or(Error::Usage)??;
        for prepared in deployment.prepare_all(&source, interval)? {
            let id = prepared.rule_id();
            let parameters = prepared
                .parameters()
                .iter()
                .map(|(name, value)| {
                    let value = match value {
                        antalya_rs::Parameter::String(v) => Value::String(v.clone()),
                        antalya_rs::Parameter::Int64(v) => json!(v),
                        antalya_rs::Parameter::UInt64(v) => json!(v),
                        antalya_rs::Parameter::Bool(v) => json!(v),
                        antalya_rs::Parameter::Null => Value::Null,
                    };
                    (name.clone(), value)
                })
                .collect::<serde_json::Map<_, _>>();
            queries.push(json!({"rule_id":id,"revision":deployment.revision(id)?,"sql":prepared.sql(),"parameters":parameters,"settings":prepared.settings(),"admission_valid_until":prepared.admission_valid_until()}));
        }
        json!({"package_id":deployment.package_id(),"generation":deployment.generation(),"valid_until":deployment.valid_until(),"state_compatibility_id":deployment.state_compatibility_id(),"queries":queries})
    } else {
        return Err(Error::Usage);
    };
    let stdout = std::io::stdout();
    let mut output = stdout.lock();
    serde_json::to_writer(&mut output, &result)?;
    writeln!(output)?;
    Ok(())
}
