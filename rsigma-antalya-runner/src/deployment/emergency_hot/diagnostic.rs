//! Machine-readable CLI refusals keep the library's typed causes for Rust hosts.
use super::{Error, HotError, QualifiedError};
use rsigma_antalya_runner::{
    deployment::DeploymentError, execution::RunError, source::SourceError,
};
use serde_json::{Value, json};
use std::{error::Error as _, process::ExitCode};

fn execution(error: &RunError) -> (&'static str, u8) {
    match error {
        RunError::Source(SourceError::ChangedSource) => ("source_changed", 2),
        RunError::Source(_) => ("source_check_failed", 1),
        RunError::NotPublishable | RunError::NotStopped => ("completion_unconfirmed", 1),
        _ => ("execution_failed", 1),
    }
}

fn classification(error: &Error) -> (&'static str, u8) {
    match error {
        Error::Hot(HotError::Envelope) => ("invalid_envelope", 2),
        Error::Hot(HotError::Provenance) => ("invalid_provenance", 2),
        Error::Hot(HotError::Profile) => ("unsupported_profile", 2),
        Error::Hot(HotError::DocumentLimit) | Error::Limit(_) => ("input_limit", 2),
        Error::Hot(HotError::Data(_)) => ("invalid_event", 2),
        Error::Hot(HotError::Coverage) => ("coverage_incomplete", 2),
        Error::Hot(HotError::TenantMismatch) => ("tenant_mismatch", 2),
        Error::Hot(HotError::ContractMismatch) => ("contract_mismatch", 2),
        Error::Hot(HotError::Rule) => ("unsupported_rule", 2),
        Error::Hot(HotError::Qualified(QualifiedError::Incompatible(_))) => {
            ("rule_incompatible", 2)
        }
        Error::Hot(HotError::Qualified(_)) => ("qualification_failed", 2),
        Error::Hot(HotError::Source(_)) => ("invalid_source", 2),
        Error::Deploy(DeploymentError::Compiler) => ("compiler_mismatch", 2),
        Error::Hot(HotError::Deployment(_)) | Error::Deploy(_) => ("invalid_deployment", 2),
        Error::PlanMismatch => ("plan_mismatch", 2),
        Error::Interval | Error::Schedule(_) => ("invalid_window", 2),
        Error::Run(error) => execution(error),
        Error::Shutdown { .. } => ("shutdown_failed", 1),
        Error::Output(_) | Error::ResultShape => ("result_invalid", 1),
        Error::Environment(_, _) | Error::Client(_) => ("launcher_configuration", 1),
        Error::Authorization(_) => ("authorization_failed", 1),
        Error::Contract(_) => ("invalid_contract", 2),
        Error::Usage => ("usage", 2),
        Error::ReadFile { .. } => ("input_unavailable", 1),
        Error::InvalidJson { .. } | Error::Utf8(_) | Error::Json(_) => ("invalid_input", 2),
        Error::Io(_) | Error::Hot(HotError::Json(_)) => ("io_or_encoding_failed", 1),
    }
}

pub(super) fn write(error: &Error) -> ExitCode {
    let (code, status) = classification(error);
    let mut diagnostic = json!({"version":1, "code":code, "message":error.to_string()});
    if let Error::Hot(HotError::Qualified(QualifiedError::Incompatible(report))) = error {
        diagnostic["qualification"] = json!(report);
    }
    if let Error::Shutdown {
        execution: primary,
        shutdown,
    } = error
    {
        diagnostic["execution_code"] = Value::from(execution(primary).0);
        diagnostic["shutdown"] = Value::from(shutdown.to_string());
    }
    // Do not copy parser snippets, rule literals or arbitrary input keys into service logs.
    if matches!(
        error,
        Error::Run(_) | Error::Shutdown { .. } | Error::Client(_) | Error::ReadFile { .. }
    ) {
        diagnostic["causes"] = std::iter::successors(error.source(), |cause| (*cause).source())
            .map(|cause| Value::from(cause.to_string()))
            .collect();
    }
    eprintln!("{diagnostic}");
    ExitCode::from(status)
}
