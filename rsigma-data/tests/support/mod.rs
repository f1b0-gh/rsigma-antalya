#[derive(Debug, thiserror::Error)]
pub enum TestError {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::error::ConvertError),
    #[error(transparent)]
    Eval(#[from] rsigma_eval::error::EvalError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error(transparent)]
    Float(#[from] std::num::ParseFloatError),
    #[error("engine command is unavailable")]
    Environment(#[from] std::env::VarError),
    #[error("engine failed with {status}: {stderr}")]
    Engine {
        status: std::process::ExitStatus,
        stderr: String,
    },
    #[error("missing fixture value: {0}")]
    Missing(&'static str),
    #[error("incompatible fixture: {0:?}")]
    Qualification(Box<rsigma_data::Report>),
}
pub type TestResult<T = ()> = Result<T, TestError>;

use std::io::Write;
use std::process::{Command, Stdio};

pub fn execute(sql: &str) -> TestResult<String> {
    let command = std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?;
    let mut child = Command::new("sh")
        .args(["-c", &command])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or(TestError::Missing("engine stdin"))?
        .write_all(sql.as_bytes())?;
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(TestError::Engine {
            status: output.status,
            stderr: String::from_utf8(output.stderr)?,
        });
    }
    Ok(String::from_utf8(output.stdout)?)
}
