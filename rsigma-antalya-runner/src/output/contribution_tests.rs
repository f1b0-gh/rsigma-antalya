use super::{contributions::Contributions, *};
use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{Int64Builder, ListBuilder, StringBuilder, StructBuilder},
};
use arrow_schema::{DataType, Field};

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Output(#[from] OutputError),
    #[error(transparent)]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error("fixture field missing")]
    Fixture,
}
fn batch(rows: &[(&str, Option<&str>, i64)]) -> Result<RecordBatch, TestError> {
    let fields = vec![
        Field::new("detection", DataType::Utf8, false),
        Field::new("event_id", DataType::Utf8, true),
        Field::new("timestamp", DataType::Int64, false),
    ];
    let mut builder = ListBuilder::new(StructBuilder::from_fields(fields, rows.len()));
    for (detection, id, ts) in rows {
        builder
            .values()
            .field_builder::<StringBuilder>(0)
            .ok_or(TestError::Fixture)?
            .append_value(detection);
        builder
            .values()
            .field_builder::<StringBuilder>(1)
            .ok_or(TestError::Fixture)?
            .append_option(*id);
        builder
            .values()
            .field_builder::<Int64Builder>(2)
            .ok_or(TestError::Fixture)?
            .append_value(*ts);
        builder.values().append(true);
    }
    builder.append(true);
    Ok(RecordBatch::try_from_iter(vec![(
        "__rsigma_contributions",
        Arc::new(builder.finish()) as ArrayRef,
    )])?)
}

#[test]
fn contribution_manifest_binds_exact_borrowed_entries_and_scope() -> Result<(), TestError> {
    let batch = batch(&[("a", Some("event-1"), -1), ("b", Some("event-1"), 0)])?;
    let set = Contributions::read(&batch, 0)?;
    let scope = EvidenceScope {
        tenant: "tenant",
        source: "source",
        logical_run: "run",
        occurrence: OccurrenceId([2; 32]),
    };
    let manifest = ContributionManifest::new(scope, set);
    let mut bytes = Vec::new();
    let receipt = manifest.write(&mut bytes)?;
    assert_eq!(receipt.events(), 2);
    assert_eq!(receipt.bytes(), bytes.len() as u64);
    assert_eq!(receipt.digest(), <[u8; 32]>::from(Sha256::digest(&bytes)));
    assert_eq!(receipt.digest(), manifest.digest()?.digest());
    let value: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(
        value["events"],
        serde_json::json!([
            {"detection":"a","event_id":"event-1","timestamp":-1},
            {"detection":"b","event_id":"event-1","timestamp":0}
        ])
    );
    assert_eq!(value["scope"]["tenant"], "tenant");
    assert_eq!(value["scope"]["occurrence"], serde_json::json!(vec![2; 32]));
    Ok(())
}

#[test]
fn contributions_refuse_missing_duplicate_unsorted_and_unbounded_entries() -> Result<(), TestError>
{
    for rows in [
        vec![],
        vec![("a", None, 0)],
        vec![("a", Some(""), 0)],
        vec![("a", Some("id"), 0), ("a", Some("id"), 1)],
        vec![("b", Some("id"), 0), ("a", Some("id"), 0)],
        vec![("", Some("id"), 0)],
    ] {
        assert!(Contributions::read(&batch(&rows)?, 0).is_err());
    }
    assert!(Contributions::read(&batch(&[("a", Some(&"x".repeat(1025)), 0)])?, 0).is_err());
    let many: Vec<_> = (0..16385).map(|_| ("a", Some("id"), 0)).collect();
    assert!(matches!(
        Contributions::read(&batch(&many)?, 0),
        Err(OutputError::Limit)
    ));
    Ok(())
}

#[test]
fn manifest_handles_short_writes_and_preserves_io_failure() -> Result<(), TestError> {
    use std::{
        error::Error,
        io::{self, Write},
    };
    struct Short(Vec<u8>);
    impl Write for Short {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            let n = bytes.len().min(3);
            self.0.extend_from_slice(&bytes[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    #[derive(Debug, thiserror::Error)]
    #[error("staging store refused write")]
    struct Refused;
    struct Fail;
    impl Write for Fail {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::new(io::ErrorKind::PermissionDenied, Refused))
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let batch = batch(&[("a", Some("quote\"\\\n"), 0)])?;
    let manifest = ContributionManifest::new(
        EvidenceScope {
            tenant: "t",
            source: "s",
            logical_run: "r",
            occurrence: OccurrenceId([0; 32]),
        },
        Contributions::read(&batch, 0)?,
    );
    let mut short = Short(Vec::new());
    let metadata = manifest.write(&mut short)?;
    assert_eq!(
        metadata.digest(),
        <[u8; 32]>::from(Sha256::digest(&short.0))
    );
    assert_eq!(metadata.bytes(), short.0.len() as u64);
    assert_eq!(metadata.digest(), manifest.digest()?.digest());
    let Err(error) = manifest.write(&mut Fail) else {
        return Err(TestError::Fixture);
    };
    let source = error
        .source()
        .and_then(|source| source.downcast_ref::<io::Error>())
        .ok_or(TestError::Fixture)?;
    assert_eq!(source.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        source.get_ref().is_some_and(|inner| inner.is::<Refused>()),
        "original typed staging error must survive encoding"
    );
    Ok(())
}

#[test]
fn escaped_manifest_refuses_byte_overflow_without_collecting_output() -> Result<(), TestError> {
    let detection = "\0".repeat(256);
    let prefix = "\0".repeat(1016);
    let ids: Vec<_> = (0..16384).map(|n| format!("{prefix}{n:08}")).collect();
    let rows: Vec<_> = ids
        .iter()
        .map(|id| (detection.as_str(), Some(id.as_str()), 0))
        .collect();
    let batch = batch(&rows)?;
    let manifest = ContributionManifest::new(
        EvidenceScope {
            tenant: "t",
            source: "s",
            logical_run: "r",
            occurrence: OccurrenceId([0; 32]),
        },
        Contributions::read(&batch, 0)?,
    );
    assert!(matches!(manifest.digest(), Err(OutputError::Limit)));
    Ok(())
}

#[test]
fn evidence_encoding_coalesces_writes_without_flushing_or_retrying_failures()
-> Result<(), TestError> {
    use std::io::{self, Write};
    struct Counting {
        bytes: Vec<u8>,
        calls: usize,
        flushes: usize,
        fail: bool,
    }
    impl Write for Counting {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            if self.fail {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            self.flushes += 1;
            Ok(())
        }
    }
    for events in [32, 4096] {
        let ids = (0..events)
            .map(|i| format!("event-{i:08}"))
            .collect::<Vec<_>>();
        let rows = ids
            .iter()
            .map(|id| ("selected", Some(id.as_str()), -1))
            .collect::<Vec<_>>();
        let batch = batch(&rows)?;
        let manifest = ContributionManifest::new(
            EvidenceScope {
                tenant: "t",
                source: "s",
                logical_run: "r",
                occurrence: OccurrenceId([0; 32]),
            },
            Contributions::read(&batch, 0)?,
        );
        let expected = serde_json::to_vec(&manifest)?;
        let mut output = Counting {
            bytes: Vec::new(),
            calls: 0,
            flushes: 0,
            fail: false,
        };
        let result = manifest.write(&mut output)?;
        assert_eq!(output.bytes, expected);
        assert_eq!(result.digest(), <[u8; 32]>::from(Sha256::digest(&expected)));
        assert!(
            output.calls <= expected.len() / 8192 + 2,
            "{} tiny staging writes for {events} contributions",
            output.calls
        );
        assert_eq!(output.flushes, 0);
        let mut failed = Counting {
            bytes: Vec::new(),
            calls: 0,
            flushes: 0,
            fail: true,
        };
        assert!(matches!(
            manifest.write(&mut failed),
            Err(OutputError::Write(_))
        ));
        assert_eq!(
            failed.calls, 1,
            "an encoding failure must not trigger another write during drop"
        );
        assert_eq!(failed.flushes, 0);
    }
    Ok(())
}

#[test]
#[ignore = "release-build evidence encoding diagnostic; prints JSON samples"]
fn contribution_encoding_benchmark() -> Result<(), TestError> {
    use std::{hint::black_box, time::Instant};
    for (events, repeats) in [(1usize, 20000usize), (32, 2000), (4096, 32)] {
        let ids = (0..events)
            .map(|i| format!("event-{i:08}"))
            .collect::<Vec<_>>();
        let rows = ids
            .iter()
            .map(|id| ("selected", Some(id.as_str()), -1))
            .collect::<Vec<_>>();
        let batch = batch(&rows)?;
        let manifest = ContributionManifest::new(
            EvidenceScope {
                tenant: "t",
                source: "s",
                logical_run: "r",
                occurrence: OccurrenceId([0; 32]),
            },
            Contributions::read(&batch, 0)?,
        );
        let expected = serde_json::to_vec(&manifest)?;
        let expected_hash: [u8; 32] = Sha256::digest(&expected).into();
        let mut bytes = Vec::with_capacity(expected.len());
        for iteration in 0..5 {
            let start = Instant::now();
            for _ in 0..repeats {
                bytes.clear();
                black_box(manifest.write(&mut bytes)?);
            }
            let ns = start.elapsed().as_nanos();
            assert_eq!(bytes, expected);
            assert_eq!(manifest.digest()?.digest(), expected_hash);
            eprintln!(
                "{}",
                serde_json::json!({"debug_assertions":cfg!(debug_assertions),"events":events,"repeats":repeats,"iteration":iteration,"warmup":iteration<2,"wall_ns":ns,"bytes":expected.len()})
            );
        }
    }
    Ok(())
}
