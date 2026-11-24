//! Fresh-process Runner staging/fault qualification, not an LO controller.
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use antalya_rs::{AntalyaClient, AuthorizationContext, Config, Credentials, Endpoint};
use arrow_array::{Array, StringArray, UInt64Array};
use rsigma_antalya_runner::{
    ApprovedSelect,
    execution::{OwnedAttempt, RunError, RunState, Runner, RunnerLimits, VerifiedResult},
    prepare,
};
use rsigma_convert::backends::clickhouse::ClickHouseBackend;
use std::{collections::BTreeMap, env, fmt, io::Write, time::Duration};

const STAGING: usize = 8 * 1024 * 1024;

#[derive(thiserror::Error)]
enum Error {
    #[error("qualification environment missing")]
    Environment(#[from] env::VarError),
    #[error("invalid qualification arguments")]
    Arguments,
    #[error("invalid qualification integer")]
    Number(#[from] std::num::ParseIntError),
    #[error("qualification allocation failed")]
    Allocation(#[from] std::collections::TryReserveError),
    #[error("qualification rule failed")]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error("qualification preparation failed")]
    Prepare(#[from] rsigma_antalya_runner::Error),
    #[error("qualification client failed")]
    Client(#[from] antalya_rs::Error),
    #[error("qualification Runner failed")]
    Runner(#[from] RunError),
    #[error("qualification result or lifecycle differs from expected behavior")]
    Content,
    #[error("qualification invariant failed at source line {0}")]
    Invariant(u32),
    #[error("unexpected {0} state: {1:?}")]
    State(&'static str, RunState),
    #[error("qualification report encoding failed")]
    Json(#[from] serde_json::Error),
    #[error("qualification report write failed")]
    Io(#[from] std::io::Error),
}
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Self::Runner(error) = self {
            let mut report = f.debug_struct("RunnerFailure");
            report.field("runner", error);
            let mut source = std::error::Error::source(error);
            for _ in 0..8 {
                let Some(cause) = source else { break };
                // Only adapter/SDK types with explicitly redacted diagnostics.
                // Do not print arbitrary transport or environment source text.
                if !(cause.is::<antalya_rs::Error>()
                    || cause.is::<antalya_rs::DecodeError>()
                    || cause.is::<antalya_rs::IpcError>()
                    || cause.is::<antalya_rs::TransportError>())
                {
                    break;
                }
                report.field("cause", &format_args!("{cause}"));
                source = cause.source();
            }
            return report.finish();
        }
        fmt::Display::fmt(self, f)
    }
}
#[track_caller]
fn ensure(condition: bool) -> Result<(), Error> {
    if condition {
        Ok(())
    } else {
        Err(Error::Invariant(std::panic::Location::caller().line()))
    }
}

fn approved(endpoint: &Endpoint, database: &str, rows: u64) -> Result<ApprovedSelect, Error> {
    let rule = format!(
        "title: memory qualification\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {{category: test}}\ndetection: {{sel: {{number|lt: {rows}}}, condition: sel}}"
    );
    let rules = rsigma_parser::parse_sigma_yaml(&rule)?;
    let mut backend = ClickHouseBackend::new();
    backend.database = Some(database.into());
    backend.table = "events".into();
    backend.event_id_field = Some("number".into());
    backend.as_of_unix_micros = Some(1_794_312_000_000_000);
    let mut queries = prepare(
        &rules,
        backend,
        BTreeMap::from([
            ("max_threads".into(), "1".into()),
            ("max_block_size".into(), "4096".into()),
            ("max_execution_time".into(), "30".into()),
            ("readonly".into(), "1".into()),
        ]),
    )?;
    ensure(queries.len() == 1)?;
    Ok(queries.pop().ok_or(Error::Content)?.authorize(
        endpoint.clone(),
        AuthorizationContext {
            receipt_id: "runner-memory-fixture".into(),
            expected_principal: "fixture".into(),
        },
    )?)
}

fn verify(result: &VerifiedResult, expected: u64) -> Result<u64, Error> {
    ensure(result.rows() == expected && result.charged_bytes() > 0)?;
    let mut rows = 0_u64;
    for batch in result.batches() {
        rows = verify_batch(batch, rows)?;
    }
    ensure(rows == expected)?;
    Ok(rows)
}

fn verify_batch(batch: &arrow_array::RecordBatch, mut rows: u64) -> Result<u64, Error> {
    ensure(batch.num_columns() == 2)?;
    let numbers = batch
        .column_by_name("number")
        .and_then(|v| v.as_any().downcast_ref::<UInt64Array>())
        .ok_or(Error::Content)?;
    let payloads = batch
        .column_by_name("payload")
        .and_then(|v| v.as_any().downcast_ref::<StringArray>())
        .ok_or(Error::Content)?;
    ensure(numbers.len() == payloads.len())?;
    for (number, payload) in numbers.iter().zip(payloads.iter()) {
        ensure(number == Some(rows))?;
        let value = payload.ok_or(Error::Content)?;
        ensure(value.len() == 128 && value.bytes().all(|b| b == b'x'))?;
        rows = rows.checked_add(1).ok_or(Error::Content)?;
    }
    Ok(rows)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut args = env::args().skip(1);
    let mode = args.next().ok_or(Error::Arguments)?;
    let rows: u64 = args.next().ok_or(Error::Arguments)?.parse()?;
    let workers: usize = args.next().ok_or(Error::Arguments)?.parse()?;
    if !matches!(mode.as_str(), "success" | "limit" | "cancel" | "drop")
        || rows > 1_000_000
        || !(1..=2).contains(&workers)
        || args.next().is_some()
        || (mode != "success" && rows != 1_000_000)
    {
        return Err(Error::Arguments);
    }
    let database = env::var("RSIGMA_MEMORY_DATABASE")?;
    if !database.starts_with("rsigma_memory_")
        || database.len() > 64
        || !database
            .bytes()
            .all(|v| v.is_ascii_alphanumeric() || v == b'_')
    {
        return Err(Error::Arguments);
    }
    let endpoint = Endpoint::parse(&env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(60));
    // Independently authorized control reads in the fixture, not LO authority.
    let control = AntalyaClient::new(config.clone())?;
    let mut runner = Runner::new(
        config,
        RunnerLimits {
            max_attempts: workers,
            max_buffered_bytes: STAGING,
            max_attempt_bytes: 1024 * 1024 * 1024,
            max_batch_bytes: 4 * 1024 * 1024,
            max_rows: 1_000_000,
            max_batches: 2048,
        },
    )?;
    let mut owners: Vec<OwnedAttempt> = Vec::new();
    let mut receipts = Vec::new();
    owners.try_reserve_exact(workers)?;
    receipts.try_reserve_exact(workers)?;
    for _ in 0..workers {
        let id = runner.admit(approved(&endpoint, &database, rows)?)?;
        receipts.push(runner.prepare(id).await?);
        runner.ready_transport(id).await?;
        owners.push(runner.detach_ready(id)?);
    }
    for owner in &mut owners {
        owner.start()?;
    }
    let mut peak = 0;
    let mut finished = [false; 2];
    loop {
        for (owner, done) in owners.iter_mut().zip(finished.iter_mut()) {
            if *done {
                continue;
            }
            match owner.poll_response().await {
                Ok(RunState::Running) => {}
                Ok(RunState::ResponseComplete) if mode == "success" => *done = true,
                Err(RunError::StagingLimit) if mode == "limit" => {
                    ensure(owner.state()? == RunState::Unknown)?;
                    *done = true;
                }
                Err(error) => return Err(error.into()),
                Ok(state) => return Err(Error::State("response", state)),
            }
            peak = peak.max(runner.buffered_bytes());
            ensure(peak <= STAGING)?;
        }
        if matches!(mode.as_str(), "cancel" | "drop") || finished.iter().take(workers).all(|v| *v) {
            break;
        }
    }
    // Every original owner still occupies its slot, including provisional EOF
    // and failed staging. A new attempt must not replace uncertain work.
    ensure(runner.occupied_slots() == workers)?;
    ensure(matches!(
        runner.admit(approved(&endpoint, &database, rows)?),
        Err(RunError::Capacity)
    ))?;
    let mut verified_rows = 0_u64;
    let mut cancellation_uncertain = 0;
    let mut reconciled = 0;
    let mut terminal = Vec::new();
    terminal.try_reserve_exact(workers)?;
    if mode == "success" {
        let mut results = Vec::new();
        results.try_reserve_exact(workers)?;
        for (owner, receipt) in owners.iter_mut().zip(&receipts) {
            let proof = control.observe_terminal(receipt).await?;
            terminal.push(format!("{:?}", proof.termination()));
            ensure(owner.accept_completion(&proof)? == RunState::Succeeded)?;
            let result = owner.take_verified()?;
            verified_rows = verified_rows
                .checked_add(verify(&result, rows)?)
                .ok_or(Error::Content)?;
            results.push(result);
        }
        // Verified termination releases execution slots; result bytes stay
        // charged until their independent owners are released.
        ensure(runner.occupied_slots() == 0 && runner.buffered_bytes() > 0)?;
        let id = runner.admit(approved(&endpoint, &database, 0)?)?;
        ensure(runner.cancel(id).await? == RunState::Cancelled)?;
        runner.retire(id)?;
        ensure(runner.buffered_bytes() > 0)?;
        drop(results);
    } else {
        for owner in &mut owners {
            ensure(matches!(
                owner.take_verified(),
                Err(RunError::NotPublishable)
            ))?;
            if matches!(mode.as_str(), "cancel" | "limit") {
                // A bounded response may backpressure the server after staging
                // fails. Explicitly stop it before seeking terminal proof;
                // waiting for EOF or replaying the SELECT would be incorrect.
                match owner.cancel().await {
                    // Closing a backpressured response may terminate Antalya
                    // with NETWORK_ERROR before KILL arrives. A proven failure
                    // releases capacity but never makes discarded rows publishable.
                    Ok(RunState::Cancelled | RunState::Discarded | RunState::Failed) => {}
                    Ok(RunState::Unknown) => cancellation_uncertain += 1,
                    Err(RunError::Decode(antalya_rs::DecodeError::Ipc(
                        antalya_rs::IpcError::Transport(antalya_rs::TransportError::Client(error)),
                    ))) if error.phase() == Some(antalya_rs::Phase::Cancellation)
                        && error.cause() == Some(antalya_rs::Cause::InvalidProof) =>
                    {
                        ensure(owner.state()? == RunState::Unknown)?;
                        cancellation_uncertain += 1;
                    }
                    Err(error) => return Err(error.into()),
                    Ok(state) => return Err(Error::State("cancellation", state)),
                }
            }
        }
        if mode == "drop" {
            owners.clear();
        }
        for (index, receipt) in receipts.iter().enumerate() {
            let proof = control.observe_terminal(receipt).await?;
            terminal.push(format!("{:?}", proof.termination()));
            if mode != "drop" {
                let owner = owners.get_mut(index).ok_or(Error::Content)?;
                if owner.state()? == RunState::Unknown {
                    ensure(matches!(
                        owner.accept_termination(&proof)?,
                        RunState::Discarded | RunState::Cancelled | RunState::Failed
                    ))?;
                    reconciled += 1;
                }
            }
        }
        for owner in &mut owners {
            ensure(matches!(
                owner.take_verified(),
                Err(RunError::NotPublishable)
            ))?;
        }
    }
    drop(owners);
    ensure(reconciled == cancellation_uncertain)?;
    ensure(runner.buffered_bytes() == 0)?;
    if mode == "drop" {
        // Even subsequent remote proof cannot revive a lost local owner or
        // silently replenish its quarantined slot.
        ensure(runner.occupied_slots() == workers)?;
        ensure(matches!(
            runner.admit(approved(&endpoint, &database, rows)?),
            Err(RunError::Capacity)
        ))?;
        ensure(matches!(runner.shutdown().await, Err(RunError::NotStopped)))?;
    } else {
        ensure(runner.occupied_slots() == 0)?;
        let id = runner.admit(approved(&endpoint, &database, 0)?)?;
        ensure(runner.cancel(id).await? == RunState::Cancelled)?;
        runner.retire(id)?;
        runner.shutdown().await?;
    }
    let mut output = std::io::stdout().lock();
    serde_json::to_writer(
        &mut output,
        &serde_json::json!({
            "mode":mode, "rows":rows, "workers":workers, "peak_staged_bytes":peak,
            "final_staged_bytes":runner.buffered_bytes(), "final_slots":runner.occupied_slots(),
            "verified_rows":verified_rows, "terminal":terminal, "terminal_verified":true,
            "capacity_checked":true, "retained_result_checked":mode == "success",
            "results_unpublishable":mode != "success",
            "cancellation_uncertain":cancellation_uncertain, "reconciled":reconciled,
        }),
    )?;
    output.write_all(b"\n")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, RecordBatch};
    use std::sync::Arc;

    #[test]
    fn value_oracle_rejects_reordered_missing_and_corrupted_rows()
    -> Result<(), arrow_schema::ArrowError> {
        for (number, payload, valid) in [
            (Some(5), Some("x".repeat(128)), true),
            (Some(6), Some("x".repeat(128)), false),
            (None, Some("x".repeat(128)), false),
            (Some(5), None, false),
            (Some(5), Some("X".repeat(128)), false),
        ] {
            let batch = RecordBatch::try_from_iter([
                (
                    "number",
                    Arc::new(UInt64Array::from(vec![number])) as ArrayRef,
                ),
                (
                    "payload",
                    Arc::new(StringArray::from(vec![payload])) as ArrayRef,
                ),
            ])?;
            assert_eq!(matches!(verify_batch(&batch, 5), Ok(6)), valid);
        }
        Ok(())
    }

    #[test]
    fn environment_error_keeps_cause_and_redacts_value() {
        let error = Error::Environment(env::VarError::NotUnicode("synthetic-credential".into()));
        assert!(!format!("{error:?}").contains("synthetic-credential"));
        assert!(std::error::Error::source(&error).is_some());
    }
}
