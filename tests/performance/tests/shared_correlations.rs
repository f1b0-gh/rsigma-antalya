//! Experimental shared-scan planner contracts; production consumers remain opt-in.
use rsigma_convert::backends::clickhouse::{
    ClickHouseBackend, DistinctMode, SharedCorrelationError, SharedCorrelationMember,
};
use rsigma_parser::{SigmaCollection, parse_sigma_yaml};
use std::collections::{BTreeMap, HashMap};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Shared(#[from] SharedCorrelationError),
    #[error("fixture missing {0}")]
    Missing(&'static str),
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

fn execute(sql: &str) -> Result<String, Error> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let mut child = Command::new(std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let written = match child.stdin.take() {
        Some(mut stdin) => stdin.write_all(sql.as_bytes()),
        None => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(Error::Missing("stdin"));
        }
    };
    let output = child.wait_with_output()?;
    if !output.status.success() {
        return Err(Error::Engine {
            status: output.status,
            stderr: String::from_utf8(output.stderr)?,
        });
    }
    written?;
    Ok(String::from_utf8(output.stdout)?)
}

#[test]
#[ignore = "requires real ClickHouse via RSIGMA_CLICKHOUSE_LOCAL"]
fn shared_live_preserves_thresholds_signed_buckets_empty_groups_and_identity() -> Result<(), Error>
{
    let rules = parse_sigma_yaml(RULES)?;
    let source = rules.rules.first().ok_or(Error::Missing("source"))?;
    let mut selected = members(&rules)?;
    let mut different = selected[2].rule.clone();
    if let rsigma_parser::CorrelationCondition::Threshold { predicates, .. } =
        &mut different.condition
    {
        *predicates = vec![(rsigma_parser::ConditionOperator::Gt, 2)];
    }
    selected[2].rule = &different;
    selected[2].key = "quoted' 雪";
    let query = backend().compile_shared_tumbling(source, &selected)?;
    let settings = query
        .settings
        .iter()
        .map(|(k, v)| {
            format!(
                "{k} = {}",
                rsigma_convert::backends::clickhouse::str_literal(v)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let schema = "CREATE TABLE events (`@timestamp` DateTime64(6,'UTC'), E String, User String, Value Int64) ENGINE=Memory;";
    // Negative fractional bucket; tied occurrences; duplicate distinct key;
    // exact boundary; no match; future cutoff exclusion; empty String group.
    let data = "INSERT INTO events SELECT fromUnixTimestamp64Micro(t),E,User,Value FROM values('t Int64, E String, User String, Value Int64',(-1,'ATTACK','a',1),(-1000000,'attack','a',2),(0,'attack','a',7),(0,'attack','a',7),(9999999,'attack','a',8),(10000000,'attack','b',1),(10000000,'attack','b',2),(10000000,'attack','b',3),(10000000,'miss','a',9),(109000000,'attack','a',99),(10000000,'attack','',1),(10000000,'attack','',2));";
    let expected = "-10000000\ta\tcount\t2\n-10000000\ta\texact\t2\n0\ta\tcount\t3\n0\ta\texact\t2\n10000000\t\tcount\t2\n10000000\t\texact\t2\n10000000\tb\tcount\t3\n10000000\tb\texact\t3\n10000000\tb\tquoted' 雪\t3\n";
    for jit in [0, 1] {
        let select = format!(
            "SELECT * FROM ({}) ORDER BY correlation_bucket,User,__rsigma_rule_key SETTINGS {settings},compile_expressions={jit},min_count_to_compile_expression=0 FORMAT TabSeparatedRaw;",
            query.sql
        );
        assert_eq!(
            execute(&format!("{schema}{data}{}", select.repeat(3)))?,
            expected.repeat(3)
        );
        assert_eq!(execute(&format!("{schema}{select}"))?, "");
    }
    Ok(())
}

#[test]
#[ignore = "requires real ClickHouse via RSIGMA_CLICKHOUSE_LOCAL"]
fn shared_live_rejects_schema_drift_and_bucket_overflow() -> Result<(), Error> {
    let rules = parse_sigma_yaml(RULES)?;
    let source = rules.rules.first().ok_or(Error::Missing("source"))?;
    let query = backend().compile_shared_tumbling(source, &members(&rules)?)?;
    for (value_type, value, time, cause) in [
        (
            "String",
            "'1'",
            "fromUnixTimestamp64Micro(-1)",
            "scalar source schema changed",
        ),
        (
            "Int64",
            "1",
            "fromUnixTimestamp64Micro(toInt64('-9223372036854775808'))",
            "cannot be safely converted",
        ),
    ] {
        let sql = format!(
            "CREATE TABLE events (`@timestamp` DateTime64(6,'UTC'), E String, User String, Value {value_type}) ENGINE=Memory; INSERT INTO events SELECT {time},'attack','a',{value}; {};",
            query.sql
        );
        match execute(&sql) {
            Err(Error::Engine { stderr, .. }) => assert!(stderr.contains(cause), "{stderr}"),
            Ok(_) => return Err(Error::Missing("expected engine refusal")),
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires real ClickHouse via RSIGMA_CLICKHOUSE_LOCAL"]
fn shared_live_count_only_without_groups_preserves_empty_and_distinct_thresholds()
-> Result<(), Error> {
    let yaml = RULES
        .replace("group-by: [User], ", "")
        .replace("type: value_count", "type: event_count")
        .replace("field: Value, gte: 2", "lt: 2");
    let rules = parse_sigma_yaml(&yaml)?;
    let source = rules.rules.first().ok_or(Error::Missing("source"))?;
    let query = backend().compile_shared_tumbling(source, &members(&rules)?)?;
    let settings = query
        .settings
        .iter()
        .map(|(k, v)| {
            format!(
                "{k} = {}",
                rsigma_convert::backends::clickhouse::str_literal(v)
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    let schema = "CREATE TABLE events (`@timestamp` DateTime64(6,'UTC'), E String) ENGINE=Memory;";
    let select = format!(
        "SELECT * FROM ({}) ORDER BY correlation_bucket,__rsigma_rule_key SETTINGS {settings};",
        query.sql
    );
    assert_eq!(execute(&format!("{schema}{select}"))?, "");
    let insert = "INSERT INTO events SELECT fromUnixTimestamp64Micro(t),'attack' FROM values('t Int64',(0),(10000000),(10000000));";
    assert_eq!(
        execute(&format!("{schema}{insert}{select}"))?,
        "0\tapprox\t1\n0\texact\t1\n10000000\tcount\t2\n"
    );
    Ok(())
}

const RULES: &str = "title: source\nname: source\nlogsource: {category: test}\ndetection: {s: {E|contains: attack}, condition: s}\n---\ntitle: count\ncorrelation: {type: event_count, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {gte: 2}}\n---\ntitle: distinct\ncorrelation: {type: value_count, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {field: Value, gte: 2}}";

fn backend() -> ClickHouseBackend {
    let mut backend = ClickHouseBackend::from_options(&HashMap::from([
        ("table".into(), "events".into()),
        ("timestamp_field".into(), "@timestamp".into()),
        ("as_of_unix_micros".into(), "108000000".into()),
    ]));
    backend.set_scalar_schema(&BTreeMap::from([
        ("E".into(), "String".into()),
        ("User".into(), "String".into()),
        ("Value".into(), "Int64".into()),
    ]));
    backend
}

fn members(rules: &SigmaCollection) -> Result<Vec<SharedCorrelationMember<'_>>, Error> {
    let count = rules.correlations.first().ok_or(Error::Missing("count"))?;
    let distinct = rules
        .correlations
        .get(1)
        .ok_or(Error::Missing("distinct"))?;
    Ok(vec![
        SharedCorrelationMember {
            key: "count",
            rule: count,
            distinct_mode: DistinctMode::Exact,
        },
        SharedCorrelationMember {
            key: "exact",
            rule: distinct,
            distinct_mode: DistinctMode::Exact,
        },
        SharedCorrelationMember {
            key: "approx",
            rule: distinct,
            distinct_mode: DistinctMode::Hll,
        },
    ])
}

#[test]
fn shared_plan_retains_member_identity_estimate_provenance_and_settings() -> Result<(), Error> {
    let rules = parse_sigma_yaml(RULES)?;
    let source = rules.rules.first().ok_or(Error::Missing("source"))?;
    let query = backend().compile_shared_tumbling(source, &members(&rules)?)?;
    assert_eq!(query.members.len(), 3);
    assert_eq!(query.members[2].key, "approx");
    assert_eq!(query.members[2].distinct_mode, Some(DistinctMode::Hll));
    assert_eq!(query.members[0].distinct_mode, None);
    assert_eq!(query.members[0].metric, "event_count");
    assert_eq!(query.members[1].metric, "value_count");
    assert_eq!(query.warnings.len(), 1);
    for (name, value) in [
        ("precise_float_parsing", "1"),
        ("optimize_group_by_function_keys", "0"),
        ("optimize_and_compare_chain", "0"),
    ] {
        assert!(query.settings.iter().any(|(k, v)| k == name && v == value));
    }
    assert!(!query.sql.contains(" SETTINGS "));
    assert_eq!(query.sql.matches("FROM events ").count(), 1);
    Ok(())
}

#[test]
fn shared_plan_refuses_incompatible_and_unqualified_inputs() -> Result<(), Error> {
    let rules = parse_sigma_yaml(RULES)?;
    let source = rules.rules.first().ok_or(Error::Missing("source"))?;
    let mut duplicate = members(&rules)?;
    duplicate[1].key = "count";
    assert!(matches!(
        backend().compile_shared_tumbling(source, &duplicate),
        Err(SharedCorrelationError::Identity)
    ));
    assert!(matches!(
        backend().compile_shared_tumbling(source, &[]),
        Err(SharedCorrelationError::Limit)
    ));
    assert!(matches!(
        ClickHouseBackend::new().compile_shared_tumbling(source, &members(&rules)?),
        Err(SharedCorrelationError::Unsupported(_))
    ));
    for replacement in [
        ("window: tumbling", "window: sliding"),
        (
            "group-by: [User], timespan: 10s, window: tumbling, condition: {field",
            "group-by: [Other], timespan: 10s, window: tumbling, condition: {field",
        ),
        ("rules: [source]", "rules: [unknown]"),
        ("condition: {field: Value", "condition: {field: Other"),
    ] {
        let changed = parse_sigma_yaml(&RULES.replace(replacement.0, replacement.1))?;
        assert!(
            backend()
                .compile_shared_tumbling(source, &members(&changed)?)
                .is_err(),
            "{replacement:?}"
        );
    }
    let mut evidence = backend();
    evidence.correlation_evidence_limit = Some(10);
    assert!(matches!(
        evidence.compile_shared_tumbling(source, &members(&rules)?),
        Err(SharedCorrelationError::Unsupported(_))
    ));
    Ok(())
}
