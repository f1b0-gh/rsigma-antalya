//! Exact canonical source validation, including a bounded-memory regression.
use super::*;
const DETECTION: &str = "title: canonical\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {E|cased: attack}, condition: s}\n";

fn prepared(value_type: &str, mixed: bool) -> Result<(PreparedSelect, ScanWindow), TestError> {
    prepared_detection(value_type, mixed, DETECTION)
}

fn prepared_detection(
    value_type: &str,
    mixed: bool,
    detection: &str,
) -> Result<(PreparedSelect, ScanWindow), TestError> {
    let mut sources = Vec::new();
    for name in if mixed {
        vec!["events", "overlap"]
    } else {
        vec!["events"]
    } {
        sources.push(SourceSpec::new(
            "fixture".into(),
            name.into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(if name == "events" { 1 } else { 2 }),
            },
            vec![
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("tenant".into(), "String".into()),
                ("E".into(), "String".into()),
                ("User".into(), "String".into()),
                ("Value".into(), value_type.into()),
            ],
        )?);
    }
    let source = SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        sources,
    )?;
    let window = ScanWindow::new(-1_000_000, 1_000_000, 0)?;
    let query = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(detection)?,
        &source,
        window,
    )?
    .pop()
    .ok_or(TestError::Missing("canonical query"))?;
    Ok((query, window))
}
fn setup(value_type: &str) -> String {
    format!(
        "CREATE DATABASE fixture; CREATE TABLE fixture.events(id String,ts DateTime64(6,'UTC'),tenant String,E String,User String,Value {value_type}) ENGINE=Memory; CREATE TABLE fixture.overlap AS fixture.events;"
    )
}
fn select(query: &PreparedSelect, window: ScanWindow, jit: u8) -> Result<String, TestError> {
    Ok(format!(
        "{}SET compile_expressions={jit},min_count_to_compile_expression=0; SELECT count() FROM ({});",
        settings(query)?,
        bound(query, window)
    ))
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn id_only_read_validates_other_fields_even_in_filtered_groups() -> Result<(), TestError> {
    let rule = DETECTION.replace("E|cased: attack", "id|cased: hit");
    let (query, window) = prepared_detection("Nullable(Int64)", true, &rule)?;
    let read = format!("SELECT id FROM ({});", bound(&query, window));
    let rows =
        "INSERT INTO fixture.events VALUES ('hit',0,'a','x','u',NULL),('miss',0,'a','x','u',NULL);";
    for jit in [0, 1] {
        let setup = format!(
            "{}{rows}{}SET compile_expressions={jit},min_count_to_compile_expression=0;",
            setup("Nullable(Int64)"),
            settings(&query)?
        );
        assert_eq!(
            execute(&format!(
                "{setup}INSERT INTO fixture.overlap SELECT * FROM fixture.events;{read}{read}"
            ))?,
            "hit\nhit\n"
        );
        for invalid in ["('miss',0,'a','x','u',0)", "('',0,'a','x','u',NULL)"] {
            let error = execute(&format!(
                "{setup}INSERT INTO fixture.overlap VALUES {invalid};{read}"
            ))
            .err()
            .ok_or(TestError::Missing("identity refusal on ID-only selection"))?;
            assert!(
                matches!(error, TestError::Engine { ref stderr, .. } if stderr.contains("conflicting or empty event identity")),
                "{error}"
            );
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn exact_identity_validation_fits_a_bounded_in_memory_working_set() -> Result<(), TestError> {
    let (query, window) = prepared("Int64", false)?;
    let input = "INSERT INTO fixture.events SELECT toString(number),fromUnixTimestamp64Micro(toInt64(number)),'a',if(number%32=0,'attack','other'),concat('g',toString(intDiv(number,1024))),toInt64(number%2) FROM numbers(200000);";
    let sql = format!(
        "{}{input}{}SET max_memory_usage=134217728,max_bytes_before_external_group_by=0,max_bytes_ratio_before_external_group_by=0; SELECT count() FROM ({});",
        setup("Int64"),
        settings(&query)?,
        bound(&query, window)
    );
    assert_eq!(execute(&sql)?, "6250\n");
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn canonical_validation_preserves_nulls_conflicts_and_source_scope() -> Result<(), TestError> {
    for jit in [0, 1] {
        for ty in ["Int64", "Nullable(Int64)", "UInt64"] {
            let value = if ty.starts_with("Nullable") {
                "NULL"
            } else if ty == "UInt64" {
                "18446744073709551615"
            } else {
                "-9223372036854775808"
            };
            let row = format!(
                "('one',fromUnixTimestamp64Micro(-1),'a','attack',concat('x',char(0),'é'),{value})"
            );
            let (query, window) = prepared(ty, true)?;
            let command = select(&query, window, jit)?;
            let base = format!(
                "{}INSERT INTO fixture.events VALUES {row}; INSERT INTO fixture.overlap VALUES {row};",
                setup(ty)
            );
            assert_eq!(
                execute(&format!("{base}{}", command.repeat(3)))?,
                "1\n1\n1\n"
            );
            assert_eq!(execute(&format!("{}{command}", setup(ty)))?, "0\n");
            // Different tenants and out-of-window copies are outside the source.
            let excluded = "INSERT INTO fixture.overlap VALUES ('one',fromUnixTimestamp64Micro(-1),'b','other','x',0),('one',fromUnixTimestamp64Micro(1000001),'a','other','x',0);";
            assert_eq!(execute(&format!("{base}{excluded}{command}"))?, "1\n");
            for conflicting in [
                "('one',fromUnixTimestamp64Micro(-1),'a','other','x',0)".into(),
                format!("('one',fromUnixTimestamp64Micro(-1),'a','attack','',{value})"),
                "('one',fromUnixTimestamp64Micro(-1),'a','attack',concat('x',char(0),'é'),0)"
                    .into(),
                "('',fromUnixTimestamp64Micro(-1),'a','other','x',0)".into(),
            ] {
                let error = execute(&format!(
                    "{base}INSERT INTO fixture.overlap VALUES {conflicting};{command}"
                ))
                .err()
                .ok_or(TestError::Missing("canonical conflict refusal"))?;
                assert!(
                    matches!(error, TestError::Engine { ref stderr, .. } if stderr.contains("conflicting or empty event identity")),
                    "{error}"
                );
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn canonical_conflicts_survive_partitioned_aggregation() -> Result<(), TestError> {
    let (query, window) = prepared("Int64", true)?;
    for jit in [0, 1] {
        let base = format!(
            "{}INSERT INTO fixture.events SELECT toString(number),fromUnixTimestamp64Micro(toInt64(number)),'a',if(number%32=0,'attack','other'),'user',toInt64(number%2) FROM numbers(100000); INSERT INTO fixture.overlap SELECT * FROM fixture.events; {}SET compile_expressions={jit},min_count_to_compile_expression=0,max_block_size=8192,group_by_two_level_threshold=1000,max_bytes_before_external_group_by=1048576,max_bytes_ratio_before_external_group_by=0;",
            setup("Int64"),
            settings(&query)?
        );
        let read = format!("SELECT count() FROM ({});", bound(&query, window));
        assert_eq!(execute(&format!("{base}{read}"))?, "3125\n");
        // A late contradiction in a non-matching event must poison the whole scan.
        let error = execute(&format!(
            "{base}INSERT INTO fixture.overlap VALUES ('99999',fromUnixTimestamp64Micro(99999),'a','other','user',2);{read}"
        ))
        .err()
        .ok_or(TestError::Missing("partitioned canonical conflict refusal"))?;
        assert!(
            matches!(error, TestError::Engine { ref stderr, .. } if stderr.contains("conflicting or empty event identity")),
            "{error}"
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn general_canonical_validation_spills_within_its_query_budget() -> Result<(), TestError> {
    let (query, window) = prepared("Float64", false)?;
    let sql = format!(
        "{}INSERT INTO fixture.events SELECT toString(number),fromUnixTimestamp64Micro(toInt64(number)),'a',if(number%32=0,'attack','other'),'user',toFloat64(number%2) FROM numbers(1000000); {}SELECT count() FROM ({});",
        setup("Float64"),
        settings(&query)?,
        bound(&query, window)
    );
    assert_eq!(execute(&sql)?, "31250\n");
    Ok(())
}

#[test]
fn floats_and_arrays_keep_the_general_canonical_identity_contract() -> Result<(), TestError> {
    // Generic comparisons need not share uniqExact's floating/NaN equality.
    for ty in ["Float64", "Nullable(Float32)", "Array(Int64)"] {
        let (query, _) = prepared(ty, false)?;
        assert!(query.sql().contains("uniqExact("));
        assert!(!query.sql().contains("groupUniqArray(2)("));
    }
    Ok(())
}
