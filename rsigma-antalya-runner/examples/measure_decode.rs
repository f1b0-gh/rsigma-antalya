//! Qualification harness: one process per input size, measured externally.
//! This exercises the client's bounded response decoder, not LO or Runner staging.
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use antalya_rs::{
    AntalyaClient, AuthorizationContext, AuthorizedRequest, Config, Credentials, Endpoint,
    ExecutionLimits, Format, Parameter, Query, ResourceLimits,
};
use std::{env, fmt, time::Duration};
#[path = "measure_decode/oracle.rs"]
mod oracle;

#[derive(thiserror::Error)]
enum Error {
    #[error("qualification configuration is missing")]
    Environment(#[from] env::VarError),
    #[error("invalid row count")]
    Number(#[from] std::num::ParseIntError),
    #[error("expected rows 0..=1000000, optional shape, workers 1..=2 and delay_ms 0..=5")]
    Arguments,
    #[error("Antalya request failed")]
    Client(#[from] antalya_rs::Error),
    #[error("prepared transport failed")]
    Transport(#[from] antalya_rs::TransportError),
    #[error("bounded decoder failed")]
    Decode(#[from] antalya_rs::DecodeError),
    #[error("response differs from the independent row/value oracle")]
    Content,
}
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // VarError::NotUnicode can contain the credential itself. Preserve its
        // typed source, while keeping Rust main's error report value-free.
        fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, UInt64Array};
    use arrow_array::{
        DictionaryArray, ListArray, RecordBatch,
        builder::{ListBuilder, StringBuilder},
        types::Int8Type,
    };
    use std::error::Error as _;
    use std::sync::Arc;

    #[test]
    fn malformed_credential_error_keeps_source_but_redacts_debug() {
        let error = Error::Environment(env::VarError::NotUnicode("synthetic-credential".into()));
        assert!(!format!("{error:?}").contains("synthetic-credential"));
        assert!(
            error
                .source()
                .is_some_and(|source| source.is::<env::VarError>())
        );
    }

    #[test]
    fn nested_oracle_checks_child_values_and_original_row_order() -> Result<(), Error> {
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.values().append_value("x".repeat(128));
        lists.values().append_value("y".repeat(16));
        lists.append(true);
        let payload: ListArray = lists.finish();
        let batch = RecordBatch::try_from_iter([
            (
                "number",
                Arc::new(UInt64Array::from(vec![7])) as Arc<dyn Array>,
            ),
            ("payload", Arc::new(payload)),
        ])
        .map_err(|_| Error::Content)?;
        assert_eq!(oracle::validate(&batch, oracle::Shape::Nested, 7)?, 1);
        assert!(matches!(
            oracle::validate(&batch, oracle::Shape::Nested, 8),
            Err(Error::Content)
        ));
        assert!(matches!(
            oracle::validate(&batch, oracle::Shape::Scalar, 7),
            Err(Error::Content)
        ));
        Ok(())
    }

    #[test]
    fn dictionary_oracle_checks_resolved_values_and_rejects_nulls() -> Result<(), Error> {
        for (values, valid) in [
            (vec![Some("x".repeat(128)), Some("y".repeat(128))], true),
            (vec![Some("y".repeat(128)), Some("x".repeat(128))], false),
            (vec![None, Some("y".repeat(128))], false),
        ] {
            let dictionary: DictionaryArray<Int8Type> =
                values.iter().map(|v| v.as_deref()).collect();
            let batch = RecordBatch::try_from_iter([
                (
                    "number",
                    Arc::new(UInt64Array::from(vec![0, 1])) as Arc<dyn Array>,
                ),
                ("payload", Arc::new(dictionary)),
            ])
            .map_err(|_| Error::Content)?;
            assert_eq!(
                oracle::validate(&batch, oracle::Shape::Dictionary, 0).is_ok(),
                valid
            );
        }
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let mut arguments = env::args().skip(1);
    let expected: u64 = arguments.next().ok_or(Error::Arguments)?.parse()?;
    let shape = oracle::Shape::parse(&arguments.next().unwrap_or_else(|| "scalar".into()))?;
    let workers: usize = arguments
        .next()
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(1);
    let delay: u64 = arguments
        .next()
        .map(|v| v.parse())
        .transpose()?
        .unwrap_or(0);
    if expected > 1_000_000
        || !(1..=2).contains(&workers)
        || delay > 5
        || arguments.next().is_some()
    {
        return Err(Error::Arguments);
    }
    let endpoint = Endpoint::parse(&env::var("ANTALYA_TEST_URL")?)?;
    let config = Config::new(
        endpoint.clone(),
        Credentials::bearer(&env::var("ANTALYA_TEST_TOKEN")?)?,
    )
    .timeout(Duration::from_secs(60))
    .resources(ResourceLimits {
        max_active_queries: workers,
        max_queued_queries: 0,
        max_retained_bytes: 16 * 1024 * 1024,
        ..Default::default()
    })
    .execution_limits(ExecutionLimits {
        max_rows: 1_000_000,
        max_batches: 2048,
        // Arrow's conservative size count includes each slice's shared backing
        // capacity. This is a charged-byte bound, not logical-value size or RSS.
        max_total_bytes: 1024 * 1024 * 1024,
        max_batch_bytes: 4 * 1024 * 1024,
    });
    let client = AntalyaClient::new(config)?;
    let barrier = tokio::sync::Barrier::new(workers);
    let first = decode(&client, &endpoint, expected, shape, delay, &barrier);
    let streams = if workers == 2 {
        let (a, b) = tokio::try_join!(
            first,
            decode(&client, &endpoint, expected, shape, delay, &barrier)
        )?;
        vec![a, b]
    } else {
        vec![first.await?]
    };
    println!(
        "{}",
        serde_json::json!({
            "rows":expected, "shape":shape.name(), "workers":workers, "delay_ms":delay,
            "streams": streams, "completion_verified":true,
        })
    );
    Ok(())
}

async fn decode(
    client: &AntalyaClient,
    endpoint: &Endpoint,
    expected: u64,
    shape: oracle::Shape,
    delay: u64,
    barrier: &tokio::sync::Barrier,
) -> Result<serde_json::Value, Error> {
    let query = Query::new(shape.sql(), uuid::Uuid::new_v4().to_string())?
        .parameter("rows", Parameter::UInt64(expected))?
        .setting("max_block_size", "4096")?
        .setting(
            "output_format_arrow_low_cardinality_as_dictionary",
            if shape == oracle::Shape::Dictionary {
                "1"
            } else {
                "0"
            },
        )?;
    // The fixture authorizes this fixed synthetic query. This harness supplies
    // no LO permit, receiver deadline or production deployment qualification.
    let ready = client
        .prepare_authorized_arrow(AuthorizedRequest::new(
            query,
            endpoint.clone(),
            Format::ArrowStream,
            AuthorizationContext {
                receipt_id: "decode-memory-qualification".into(),
                expected_principal: "fixture".into(),
            },
        )?)
        .await?
        .ready_transport()
        .await?;
    let receipt = ready.recovery_receipt()?;
    let mut stream = ready.admit_arrow()?;
    // Both requests are admitted using the same client's shared budgets before
    // either consumer reads. No second client hides concurrent byte ownership.
    barrier.wait().await;
    let mut rows = 0_u64;
    let mut batches = 0_u64;
    let mut peak_batch_charge = 0;
    while let Some(batch) = stream.next_batch().await? {
        if batch.charged_bytes() < batch.get_array_memory_size() {
            return Err(Error::Content);
        }
        rows = rows
            .checked_add(oracle::validate(&batch, shape, rows)?)
            .ok_or(Error::Content)?;
        batches = batches.checked_add(1).ok_or(Error::Content)?;
        peak_batch_charge = peak_batch_charge.max(batch.charged_bytes());
        if delay > 0 {
            // Hold this batch's byte reservation across the slow-consumer wait.
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        // Dropping this owner before polling again releases its shared charge.
    }
    let proof = client.observe_terminal(&receipt).await?;
    stream.accept_completion(&proof)?;
    if rows != expected || stream.rows_decoded() != expected {
        return Err(Error::Content);
    }
    Ok(serde_json::json!({
        "rows": rows,
        "batches": batches,
        "logical_value_bytes": rows.checked_mul(shape.logical_row_bytes()).ok_or(Error::Content)?,
        "peak_batch_charge": peak_batch_charge,
        "cumulative_decoded_bytes": stream.decoded_bytes(),
        "completion_verified": true,
    }))
}
