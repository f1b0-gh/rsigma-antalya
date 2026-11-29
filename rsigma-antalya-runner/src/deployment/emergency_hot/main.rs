//! Finite host example for the optional emergency hot profile.
#![forbid(unsafe_code)]
use antalya_rs::{AuthorizationContext, Config, Credentials, Endpoint};
use rsigma_antalya_runner::{
    PreparedSelect,
    alerts::HitIdentity,
    data::QualifiedError,
    deployment::{
        Deployment, DeploymentConfig, MAX_YAML_BYTES,
        emergency_hot::{Coverage, Envelope, Error as HotError, MAX_DOCUMENT, Stream},
    },
    execution::{Runner, RunnerLimits},
    output::MatchRun,
};
use rsigma_data::Contract;
mod diagnostic;
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, Read, Write},
    process::ExitCode,
};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(
        "usage: emergency_hot contract-id CONTRACT | row CONTRACT STREAM ENVELOPE < RAW | plan CONTRACT RULES REQUEST | scan CONTRACT RULES REQUEST < PLAN"
    )]
    Usage,
    #[error("input exceeds the {0} byte limit")]
    Limit(usize),
    #[error("request must cover exactly one scheduled interval")]
    Interval,
    #[error("retained plan differs from this deployment, contract, source or interval")]
    PlanMismatch,
    #[error("completed result lacks a required occurrence identity")]
    ResultShape,
    #[error("missing launcher environment variable {0}")]
    Environment(&'static str, #[source] std::env::VarError),
    #[error(transparent)]
    Hot(#[from] HotError),
    #[error(transparent)]
    Deploy(#[from] rsigma_antalya_runner::deployment::DeploymentError),
    #[error(transparent)]
    Schedule(#[from] rsigma_antalya_runner::scheduler::ScheduleError),
    #[error(transparent)]
    Authorization(#[from] rsigma_antalya_runner::Error),
    #[error(transparent)]
    Run(#[from] rsigma_antalya_runner::execution::RunError),
    #[error("execution and subsequent shutdown both failed")]
    Shutdown {
        #[source]
        execution: Box<rsigma_antalya_runner::execution::RunError>,
        shutdown: Box<rsigma_antalya_runner::execution::RunError>,
    },
    #[error(transparent)]
    Output(#[from] rsigma_antalya_runner::output::OutputError),
    #[error(transparent)]
    Client(#[from] antalya_rs::Error),
    #[error(transparent)]
    Contract(#[from] rsigma_data::Error),
    #[error("cannot read {path}")]
    ReadFile {
        path: String,
        #[source]
        cause: io::Error,
    },
    #[error("invalid JSON in {path} at line {line}, column {column}")]
    InvalidJson {
        path: String,
        line: usize,
        column: usize,
        #[source]
        cause: serde_json::Error,
    },
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    deployment: DeploymentConfig,
    coverage: Coverage,
    from_us: i64,
    to_us: i64,
}

fn read(input: impl Read, limit: usize) -> Result<Vec<u8>, Error> {
    let mut bytes = Vec::new();
    input.take(limit as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > limit {
        return Err(Error::Limit(limit));
    }
    Ok(bytes)
}

fn read_file(path: &str, limit: usize) -> Result<Vec<u8>, Error> {
    let file = File::open(path).map_err(|cause| Error::ReadFile {
        path: path.into(),
        cause,
    })?;
    read(file, limit).map_err(|error| match error {
        Error::Io(cause) => Error::ReadFile {
            path: path.into(),
            cause,
        },
        other => other,
    })
}

fn read_json<T: DeserializeOwned>(path: &str) -> Result<T, Error> {
    serde_json::from_slice(&read_file(path, 64 * 1024)?).map_err(|cause| Error::InvalidJson {
        path: path.into(),
        line: cause.line(),
        column: cause.column(),
        cause,
    })
}

fn running_compiler() -> Result<[u8; 32], Error> {
    #[cfg(target_os = "linux")]
    let mut file = File::open("/proc/self/exe")?;
    #[cfg(not(target_os = "linux"))]
    let mut file = File::open(std::env::current_exe()?)?;
    let mut hash = Sha256::new();
    let mut buffer = [0; 16 * 1024];
    loop {
        let size = file.read(&mut buffer)?;
        if size == 0 {
            return Ok(hash.finalize().into());
        }
        hash.update(&buffer[..size]);
    }
}

fn prepare(
    contract: &Contract,
    rules: &str,
    request: Request,
) -> Result<(Value, Deployment, PreparedSelect), Error> {
    if request.deployment.compiler != running_compiler()? {
        return Err(rsigma_antalya_runner::deployment::DeploymentError::Compiler.into());
    }
    let deployment = Deployment::compile(request.deployment, rules)?;
    let interval = deployment
        .schedule()
        .backfill(request.from_us, request.to_us, request.to_us)?
        .next()
        .ok_or(Error::Interval)??;
    if interval.window().to_micros() != request.to_us {
        return Err(Error::Interval);
    }
    let (report, query) =
        deployment.prepare_emergency_hot(&request.coverage.select(contract)?, interval)?;
    let digest: String = deployment
        .rule_bundle_digest()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let plan = json!({
        "version": 1,
        "deployment_revision": deployment.revision(),
        "rule_id": query.rule_id(), "rule_bundle_sha256": digest,
        "qualification": report, "coverage": request.coverage,
        "source_id": query.source_id(), "manifest": query.source_manifest()
    });
    Ok((plan, deployment, query))
}

fn env(name: &'static str) -> Result<String, Error> {
    std::env::var(name).map_err(|error| Error::Environment(name, error))
}

async fn scan(plan: Value, deployment: &Deployment, query: PreparedSelect) -> Result<Value, Error> {
    let retained: Value = serde_json::from_slice(&read(io::stdin().lock(), MAX_DOCUMENT)?)?;
    if retained != plan {
        return Err(Error::PlanMismatch);
    }
    let endpoint = Endpoint::parse(&env("ANTALYA_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&env("ANTALYA_TOKEN")?)?,
    );
    let approved = query.authorize(
        endpoint,
        AuthorizationContext {
            receipt_id: env("ANTALYA_RECEIPT")?,
            expected_principal: env("ANTALYA_PRINCIPAL")?,
        },
    )?;
    let run = MatchRun::new(
        deployment,
        &approved,
        &uuid::Uuid::new_v4().to_string(),
        None,
    )?;
    let mut runner = Runner::new(config, RunnerLimits::default())?;
    let id = runner.admit(approved)?;
    let execute = async {
        let receipt = runner.prepare(id).await?;
        runner.complete(id).await?;
        Ok::<_, rsigma_antalya_runner::execution::RunError>((receipt, runner.take_verified(id)?))
    }
    .await;
    let (receipt, result) = match execute {
        Ok(completed) => completed,
        Err(error) => {
            if let Err(shutdown) = runner.shutdown().await {
                return Err(Error::Shutdown {
                    execution: Box::new(error),
                    shutdown: Box::new(shutdown),
                });
            }
            return Err(error.into());
        }
    };
    runner.shutdown().await?;
    let mut ids = Vec::new();
    let mut cursor = run.decode(&result, &receipt)?;
    while let Some(hit) = cursor.next_draft()? {
        let HitIdentity::Detection { event_id } = hit.identity() else {
            return Err(Error::ResultShape);
        };
        ids.push(event_id.clone());
    }
    Ok(
        json!({"plan":plan, "event_ids":ids, "receipt_id":result.receipt_id(),
              "completion":cursor.completion()?}),
    )
}

async fn run() -> Result<(), Error> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [command, file, rest @ ..] = &args[..] else {
        return Err(Error::Usage);
    };
    let contract = Contract::from_json(&read_file(file, MAX_DOCUMENT)?)?;
    let value = match (command.as_str(), rest) {
        ("contract-id", []) => {
            writeln!(io::stdout().lock(), "{}", contract.id())?;
            return Ok(());
        }
        ("row", [stream, envelope]) => {
            let stream: Stream = read_json(stream)?;
            let envelope: Envelope = read_json(envelope)?;
            let raw = String::from_utf8(read(io::stdin().lock(), MAX_DOCUMENT)?)?;
            stream.row(&contract, &envelope, &raw)?
        }
        ("plan" | "scan", [rules, request]) => {
            let yaml = String::from_utf8(read_file(rules, MAX_YAML_BYTES)?)?;
            let (plan, deployment, draft) = prepare(&contract, &yaml, read_json(request)?)?;
            if command == "scan" {
                scan(plan, &deployment, draft).await?
            } else {
                plan
            }
        }
        _ => return Err(Error::Usage),
    };
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, &value)?;
    stdout.write_all(b"\n")?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => diagnostic::write(&error),
    }
}
