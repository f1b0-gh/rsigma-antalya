use super::*;
use rsigma_antalya_runner::PreparedSelect;

const FIRST: i64 = 1_791_540_000_123_456_789;
const SELECTED: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {tenant: acme}, condition: sel}";
const REPEAT: &str = "\n---\ntitle: repeat\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation: {type: event_count, rules: [selected], timespan: 1s, group-by: [tenant], condition: {gte: 2}}";

fn manifest(table_uuid: uuid::Uuid, snapshot_id: i64) -> Result<SourceManifest, SourceError> {
    let source = SourceSpec::new(
        "fixture".into(),
        "events".into(),
        SourceVersion::Iceberg {
            table_uuid,
            snapshot_id,
        },
        vec![
            ("event_id".into(), "String".into()),
            ("ts".into(), "DateTime64(9, 'UTC')".into()),
            ("tenant".into(), "String".into()),
            ("sequence".into(), "Int64".into()),
        ],
    )?;
    SourceManifest::new(
        "events".into(),
        "acme".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![source],
    )
}

#[test]
fn restored_window_keeps_exact_bounds_and_original_snapshot() -> Result<(), TestError> {
    let source = manifest(uuid::Uuid::from_u128(42), 123)?;
    let rules = parse_sigma_yaml(SELECTED)?;
    assert!(matches!(
        prepare_scan(&rules, &source, ScanWindow::new(1, 2, 0)?),
        Err(SourceError::ColumnType)
    ));
    for from in [-1, 0, FIRST, FIRST + 1] {
        let window = ScanWindow::new_nanos(from, from + 1, 0)?;
        let q = prepare_scan(&rules, &source, window)?
            .pop()
            .ok_or(TestError::Missing)?;
        let saved = q.source_manifest().ok_or(TestError::Missing)?;
        assert_eq!(saved["window"]["unit"], "nanoseconds");
        assert_eq!(saved["window"]["as_of"], from);
        let (restored, w) = SourceManifest::restore(saved)?;
        assert_eq!((w.scan_from_ticks(), w.as_of_ticks()), (from, from));
        assert_eq!(
            (w.from_micros(), w.to_micros()),
            (from.div_euclid(1000), from.div_euclid(1000) + 1)
        );
        let replay = prepare_scan(&rules, &restored, w)?
            .pop()
            .ok_or(TestError::Missing)?;
        assert_eq!(q.source_id(), replay.source_id());
        assert!(q.parameters() == replay.parameters());
        assert_eq!(
            q.settings().get("iceberg_snapshot_id").map(String::as_str),
            Some("123")
        );
        assert_eq!(q.sql(), replay.sql());
        assert!(q.sql().contains("toUnixTimestamp64Nano("));
    }
    Ok(())
}

#[test]
fn shared_detections_keep_the_emit_interval_with_correlation_history() -> Result<(), TestError> {
    use rsigma_antalya_runner::batch::{BatchLimits, PreparedDetectionBatch};
    let second = SELECTED
        .replace(
            "49f487da-7466-4025-9ee0-55ac847e418c",
            "49f487da-7466-4025-9ee0-55ac847e418d",
        )
        .replace("name: selected", "name: second");
    let rules = parse_sigma_yaml(&format!("{SELECTED}\n---\n{second}"))?;
    let source = manifest(uuid::Uuid::from_u128(42), 123)?;
    let plans = prepare_scan(
        &rules,
        &source,
        ScanWindow::new_nanos(FIRST + 1, FIRST + 2, 1_000_000_000)?,
    )?;
    assert!(plans.iter().all(|plan| {
        plan.sql()
            .ends_with(" WHERE toUnixTimestamp64Nano(`ts`) >= {rsigma_emit_from:Int64}")
    }));
    let shared = PreparedDetectionBatch::new(plans, BatchLimits::default())?;
    assert!(
        shared
            .sql()
            .ends_with(" WHERE toUnixTimestamp64Nano(`ts`) >= {rsigma_emit_from:Int64}")
    );
    Ok(())
}

#[derive(thiserror::Error, Debug)]
enum LiveError {
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Uuid(#[from] uuid::Error),
    #[error(transparent)]
    Catalog(#[from] rsigma_antalya_runner::catalog::CatalogError),
    #[error(transparent)]
    Test(#[from] TestError),
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Parser(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Integer(#[from] std::num::ParseIntError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("clickhouse-local failed: {0}")]
    Native(String),
}

const TABLE: &str = "CREATE TABLE fixture.events ENGINE = IcebergLocal({lake:String})";

fn execute(
    plan: &PreparedSelect,
    table: &str,
    select: &str,
    suffix: &str,
) -> Result<String, LiveError> {
    let mut cmd = std::process::Command::new(std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?);
    cmd.arg("--multiquery");
    cmd.arg(format!(
        "--param_lake={}",
        std::env::var("RSIGMA_ICEBERG_NS_TABLE")?
    ));
    for (name, value) in plan.parameters() {
        let text = match value {
            antalya_rs::Parameter::String(s) => s.clone(),
            antalya_rs::Parameter::Int64(t) => t.to_string(),
            _ => return Err(TestError::Missing.into()),
        };
        cmd.arg(format!("--param_{name}={text}"));
    }
    for (name, value) in plan.settings() {
        cmd.arg(format!("--{name}={value}"));
    }
    let query = format!(
        "CREATE DATABASE fixture; {table}; SELECT {select} FROM ({}) {suffix} FORMAT TSVRaw",
        plan.sql()
    );
    let result = cmd.arg("--query").arg(query).output()?;
    if !result.status.success() {
        return Err(LiveError::Native(
            String::from_utf8_lossy(&result.stderr).into_owned(),
        ));
    }
    Ok(String::from_utf8(result.stdout)?)
}

// Detectr qualification fixture with tenant acme and event_id id-0/1/2.
#[test]
#[ignore = "requires clickhouse-local and the partitioned Iceberg v3 interoperability fixture"]
fn exact_snapshot_rows_and_contributions() -> Result<(), LiveError> {
    let snapshot = std::env::var("RSIGMA_ICEBERG_NS_SNAPSHOT")?.parse()?;
    let table = uuid::Uuid::parse_str(&std::env::var("RSIGMA_ICEBERG_NS_UUID")?)?;
    let metadata: serde_json::Value = serde_json::from_slice(&std::fs::read(std::env::var(
        "RSIGMA_ICEBERG_NS_METADATA",
    )?)?)?;
    assert_eq!(metadata["format-version"], 3);
    let response = serde_json::to_vec(&serde_json::json!({"metadata":metadata}))?;
    rsigma_antalya_runner::catalog::validate_snapshot(&response, table, snapshot)?;
    let source = manifest(table, snapshot)?;
    let detection = parse_sigma_yaml(SELECTED)?;
    for (from, id) in [(-1, "id-0"), (FIRST, "id-1"), (FIRST + 1, "id-2")] {
        let q = prepare_scan(
            &detection,
            &source,
            ScanWindow::new_nanos(from, from + 1, 1_000_000_000)?,
        )?
        .pop()
        .ok_or(TestError::Missing)?;
        assert_eq!(
            execute(&q, TABLE, "event_id, toUnixTimestamp64Nano(ts)", "")?,
            format!("{id}\t{from}\n")
        );
    }
    let rules = parse_sigma_yaml(&format!("{SELECTED}{REPEAT}"))?;
    let q = prepare_scan(
        &rules,
        &source,
        ScanWindow::new_nanos(FIRST, FIRST + 2, 1_000_000_000)?,
    )?
    .into_iter()
    .find(|q| q.sql().contains(" AS __rsigma_contributions"))
    .ok_or(TestError::Missing)?;
    let rows = execute(
        &q,
        TABLE,
        "contribution.2, contribution.3",
        "ARRAY JOIN __rsigma_contributions AS contribution ORDER BY contribution.3",
    )?;
    assert_eq!(rows, format!("id-1\t{FIRST}\nid-2\t{}\n", FIRST + 1));
    // The representable instant range can end while a session is still open.
    let session = parse_sigma_yaml(&format!(
        "{SELECTED}\n---\ntitle: session\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {{type: event_count, rules: [selected], timespan: 1s, window: session, gap: 1s, condition: {{gte: 1}}}}"
    ))?;
    let end = i64::MAX;
    let window =
        ScanWindow::with_session_history_nanos(end - 3, end, 1_000_000_000, end - 3_000_000_000)?;
    let q = prepare_scan(&session, &source, window)?
        .into_iter()
        .find(|q| q.rule_id() == "22222222-2222-4222-8222-222222222222")
        .ok_or(TestError::Missing)?;
    let at_limit = "CREATE TABLE fixture.events ENGINE=Memory AS SELECT 'acme' AS tenant, 'last' AS event_id, fromUnixTimestamp64Nano(toInt64(9223372036854775805),'UTC') AS ts, toInt64(1) AS sequence";
    assert_eq!(execute(&q, at_limit, "count()", "")?, "0\n");
    Ok(())
}
