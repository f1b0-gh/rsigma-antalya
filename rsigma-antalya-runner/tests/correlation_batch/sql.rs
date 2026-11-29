use super::*;
use rsigma_convert::backends::clickhouse::{ClickHouseBackend, TumblingMemberPlan};
use std::{
    collections::HashMap,
    io::Write,
    process::{Command, Stdio},
};

#[derive(Debug, thiserror::Error)]
enum SqlError {
    #[error(transparent)]
    Test(#[from] Error),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Convert(#[from] rsigma_convert::error::ConvertError),
    #[error(transparent)]
    Shared(#[from] rsigma_convert::backends::clickhouse::SharedCorrelationError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("engine exited with {status}: {stderr}")]
    Engine {
        status: std::process::ExitStatus,
        stderr: String,
    },
}
fn execute(sql: &str) -> Result<String, SqlError> {
    let mut child = Command::new(std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let written = match child.stdin.take() {
        Some(mut input) => input.write_all(sql.as_bytes()),
        None => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::Missing.into());
        }
    };
    let result = child.wait_with_output()?;
    written?;
    if !result.status.success() {
        return Err(SqlError::Engine {
            status: result.status,
            stderr: String::from_utf8(result.stderr)?,
        });
    }
    Ok(String::from_utf8(result.stdout)?)
}
fn compile(yaml: &str, bound: u32) -> Result<(Vec<String>, String, String), SqlError> {
    let rules = rsigma_parser::parse_sigma_yaml(yaml)?;
    let mut backend = ClickHouseBackend::from_options(&HashMap::from([
        ("table".into(), "events".into()),
        ("timestamp_field".into(), "ts".into()),
        ("event_id_field".into(), "id".into()),
        ("as_of_unix_micros".into(), "10000000".into()),
    ]));
    backend.correlation_evidence_limit = Some(bound);
    let settings = backend
        .take_correlation_query_settings()?
        .iter()
        .map(|(k, v)| {
            format!(
                "{k}={}",
                rsigma_convert::backends::clickhouse::str_literal(v)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let source = rules.rules.first().ok_or(Error::Missing)?;
    let plans = rules
        .correlations
        .iter()
        .map(|r| {
            backend
                .plan_shared_tumbling_member(source, r)?
                .ok_or(SqlError::Test(Error::Missing))
        })
        .collect::<Result<Vec<_>, SqlError>>()?;
    let shared = TumblingMemberPlan::render(&plans.iter().collect::<Vec<_>>())?;
    let converted = rsigma_convert::convert_collection(&backend, &rules, &[], "default")?;
    if let Some((_, error)) = converted.errors.into_iter().next() {
        return Err(error.into());
    }
    let separate = converted
        .queries
        .into_iter()
        .filter(|q| q.rule_id.as_deref() != Some("11111111-1111-4111-8111-111111111111"))
        .flat_map(|q| q.queries)
        .collect();
    Ok((separate, shared, settings))
}
const SCHEMA: &str = "CREATE TABLE events(id String,ts DateTime64(6,'UTC'),E String,User String,Value Nullable(Int64)) ENGINE=Memory;";
#[test]
#[ignore = "requires pinned ClickHouse via RSIGMA_CLICKHOUSE_LOCAL"]
fn full_evidence_matches_individual_sql_with_signed_buckets_and_nulls() -> Result<(), SqlError> {
    let (separate, shared, settings) = compile(RULES, 16)?;
    let data = "INSERT INTO events SELECT id,fromUnixTimestamp64Micro(t),'attack',g,v FROM values('id String,t Int64,g String,v Nullable(Int64)',('a',-1,'',1),('b',-2,'',1),('c',0,'x',NULL),('d',1,'x',2),('e',10000000,'x',3));";
    assert_eq!(separate.len(), 2);
    for jit in [0, 1] {
        let suffix = format!(
            " SETTINGS {settings},compile_expressions={jit},min_count_to_compile_expression=0 FORMAT JSONEachRow;"
        );
        let mut union = Vec::new();
        for (index, sql) in separate.iter().enumerate() {
            let metric = if index == 0 {
                "event_count"
            } else {
                "value_count"
            };
            union.push(format!("SELECT correlation_bucket,User,toUInt16({index}) AS member,{metric} AS metric,__rsigma_contributions FROM ({sql})"));
        }
        let ordinary = format!(
            "SELECT * FROM ({}) ORDER BY correlation_bucket,User,member{suffix}",
            union.join(" UNION ALL ")
        );
        let batched = format!(
            "SELECT correlation_bucket,User,__rsigma_batch_rule AS member,event_count AS metric,__rsigma_contributions FROM ({shared}) ORDER BY correlation_bucket,User,member{suffix}"
        );
        let expected = execute(&format!("{SCHEMA}{data}{}", ordinary.repeat(3)))?;
        assert!(!expected.is_empty());
        assert_eq!(
            execute(&format!("{SCHEMA}{data}{}", batched.repeat(3)))?,
            expected
        );
        assert_eq!(execute(&format!("{SCHEMA}{batched}"))?, "");
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned ClickHouse via RSIGMA_CLICKHOUSE_LOCAL"]
fn bounded_evidence_rejects_emitted_overflow_but_not_filtered_groups() -> Result<(), SqlError> {
    let rejected = RULES
        .replace("gte: 2", "gte: 99")
        .replace("gte: 1", "gte: 99");
    let data = "INSERT INTO events SELECT toString(number),fromUnixTimestamp64Micro(toInt64(0)),'attack','x',toInt64(number) FROM numbers(4);";
    for (yaml, emits) in [(rejected.as_str(), false), (RULES, true)] {
        let (individual, shared, settings) = compile(yaml, 3)?;
        for query in individual.iter().chain(std::iter::once(&shared)) {
            let result = execute(&format!(
                "{SCHEMA}{data}{query} SETTINGS {settings} FORMAT JSONEachRow;"
            ));
            if emits {
                assert!(
                    matches!(result,Err(SqlError::Engine { ref stderr, .. }) if stderr.contains("contribution")),
                    "{result:?}"
                );
            } else {
                assert_eq!(result?, "");
            }
        }
    }
    Ok(())
}
