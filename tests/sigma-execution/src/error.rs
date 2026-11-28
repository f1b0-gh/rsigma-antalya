use std::{path::PathBuf, process::ExitStatus};

pub type Result<T> = std::result::Result<T, Error>;
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Shard(#[from] crate::shard::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Eval(#[from] rsigma_eval::error::EvalError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::error::ConvertError),
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error("invalid arguments: {0}")]
    Arguments(&'static str),
    #[error("unknown or duplicate argument: {0}")]
    UnknownArgument(String),
    #[error("cannot read fixture directory {path}: {source}")]
    FixturesDirectory {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("filter matched no cases")]
    NoCases,
    #[error("output directory already exists: {0}")]
    OutputExists(PathBuf),
    #[error("invalid or duplicate fixture: {0}")]
    InvalidFixture(PathBuf),
    #[error("fixture {case}: invalid or missing {field}")]
    EventField { case: String, field: &'static str },
    #[cfg(test)]
    #[error("missing test fixture {0}")]
    MissingFixture(&'static str),
    #[error("{case}: parser diagnostics: {diagnostics:?}")]
    Diagnostics {
        case: String,
        diagnostics: Vec<rsigma_parser::CollectionDiagnostic>,
    },
    #[error("{context}\nexpected: {expected:?}\nactual:   {actual:?}")]
    Mismatch {
        context: String,
        expected: Vec<String>,
        actual: Vec<String>,
    },
    #[error("reference evaluation failed for {case}: {source}")]
    Reference {
        case: String,
        #[source]
        source: std::sync::Arc<Error>,
    },
    #[error("contract fixtures cannot add a second mapping pipeline")]
    ContractPipeline,
    #[error("tagged JSON fixtures require a native contract and its physical JSON column")]
    ContractProfile,
    #[error("incompatible contract fixture: {0:?}")]
    IncompatibleContract(Box<rsigma_data::Report>),
    #[error("{case} {profile}: conversion failed: {errors:?}")]
    Conversion {
        case: String,
        profile: String,
        errors: Vec<(String, rsigma_convert::error::ConvertError)>,
    },
    #[error("{case} {profile}: expected rejection {expected:?}, got {errors:?}")]
    Rejection {
        case: String,
        profile: String,
        expected: crate::fixture::Rejection,
        errors: Vec<(String, rsigma_convert::error::ConvertError)>,
    },
    #[error("{0}: no generated queries for target")]
    NoQueries(String),
    #[error("clock overflow")]
    TimeOverflow,
    #[error("fixture SQL exceeds 2 MiB")]
    SqlLimit,
    #[error("empty engine command")]
    EmptyCommand,
    #[error("engine timeout; evidence {0}")]
    EngineTimeout(PathBuf),
    #[error("engine exit {status}; evidence {evidence}: {stderr}")]
    EngineExit {
        status: ExitStatus,
        evidence: PathBuf,
        stderr: String,
    },
    #[error("engine output exceeds 4 MiB: {0}")]
    OutputLimit(PathBuf),
    #[error("execution matrix failed: {failures} profiles")]
    MatrixFailed { failures: usize },
}
