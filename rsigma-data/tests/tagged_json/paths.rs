//! Differential checks below the contract layer also exercise heterogeneous
//! JSON trees which cannot be described by one fixed object-member schema.
use super::engine::execute;
use super::*;

fn compare(selection: &str, events: &[Value], expected_ids: &[usize]) -> TestResult {
    use rsigma_convert::backends::clickhouse::{ClickHouseBackend, str_literal};
    let rule = format!(
        "title: paths\nsigma-version: 3\nlogsource: {{category: test}}\ndetection:\n  s:\n{selection}\n  condition: s\n"
    );
    let collection = rsigma_parser::parse_sigma_yaml(&rule)?;
    assert!(
        collection.diagnostics.is_empty(),
        "{:?}",
        collection.diagnostics
    );
    let mut oracle = rsigma_eval::Engine::new();
    oracle.add_collection(&collection)?;
    let ids = events
        .iter()
        .enumerate()
        .filter_map(|(id, value)| {
            (!oracle
                .evaluate(&rsigma_eval::JsonEvent::owned(value.clone()))
                .is_empty())
            .then_some(id)
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, expected_ids, "oracle: {selection}");
    let mut backend = ClickHouseBackend::new();
    backend.json_string_field = Some("payload".into());
    let output = rsigma_convert::convert_collection(&backend, &collection, &[], "default")?;
    assert!(output.errors.is_empty(), "{:?}", output.errors);
    let query = output
        .queries
        .first()
        .and_then(|r| r.queries.first())
        .ok_or(TestError::Missing("path query"))?;
    let mut sql = "CREATE TABLE security_events(id UInt32,payload String) ENGINE=Memory; INSERT INTO security_events VALUES ".to_owned();
    for (id, event) in events.iter().enumerate() {
        if id > 0 {
            sql.push(',');
        }
        sql.push_str(&format!(
            "({id}, {})",
            str_literal(&serde_json::to_string(event)?)
        ));
    }
    sql.push_str(&format!(
        "; SELECT id FROM ({query}) ORDER BY id FORMAT TSV;"
    ));
    let expected = ids.iter().map(|id| format!("{id}\n")).collect::<String>();
    assert_eq!(execute(&sql)?, expected, "SQL: {selection}");
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn path_fieldrefs_preserve_order_terminal_arrays_and_numeric_types() -> TestResult {
    compare(
        "    O.n|fieldref|cased: R",
        &[
            json!({"O":[[{"n":"a"}],{"n":"b"},{"n":"a"}],"R":["a","b","a"]}),
            json!({"O":[[{"n":"a"}],{"n":"b"}],"R":["b","a"]}),
            json!({"O":[{"n":[1.0,-0.0,u64::MAX]},{"n":["n1","s","quote\"\\\n"]}],"R":[[1.0,-0.0,u64::MAX],["n1","s","quote\"\\\n"]]}),
            json!({"O":[{"n":[1.0,-0.0,u64::MAX]}],"R":[1.0,-0.0,u64::MAX]}),
            json!({"O":[{"n":1.0}],"R":1}),
            json!({"O":[{"n":null}],"R":null}),
            json!({"O":[],"R":null}),
            json!({"O.n":"literal","O":[{"n":"nested"}],"R":"literal"}),
            json!({"O.n":null,"O":[{"n":"nested"}],"R":"nested"}),
            json!({"O":[{"n":[]},{"n":[]}],"R":[[],[]]}),
        ],
        &[0, 2, 3, 5, 7, 9],
    )
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn path_indices_apply_to_each_terminal_before_collection() -> TestResult {
    let events = [
        json!({"O":[{"n":["a","b"]},{"n":["c","d"]}],"R":["b","d"]}),
        json!({"O":[{"n":["a","b"]},{"n":["c","d"]}],"R":"d"}),
        json!({"O":[{"n":[]},{"n":[-0.0]}],"R":-0.0}),
        json!({"O":[{"n":[]},{"n":null}],"R":null}),
    ];
    compare("    O.n[-1]|fieldref|cased: R", &events, &[0, 2])?;
    compare("    O[-1].n[-1]|fieldref|cased: R", &events, &[1, 2])
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn path_scalar_predicates_recurse_without_stringifying_objects() -> TestResult {
    let events = [
        json!({"O":[{"n":[["needle"]]},{"n":"other"}]}),
        json!({"O":[{"n":{"needle":"needle"}}]}),
        json!({"O":[{"n":[]},{"n":null}]}),
        json!({"O":[{"n":[[9007199254740993_i64]]}]}),
        json!({"O":[{"n":[["9007199254740993"]]}]}),
    ];
    compare("    O.n|contains: needle", &events, &[0])?;
    compare("    O.n|gte: 9007199254740993", &events, &[3, 4])
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn path_scopes_keep_collected_members_and_root_fieldrefs() -> TestResult {
    let events = [
        json!({"O":[{"n":[{"name":"a"}]},{"n":[{"name":"b"}]}],"R":"b"}),
        json!({"O":[{"n":[{"name":"b"}]}],"R":"b"}),
        json!({"O":[{"n":{"name":"b"}},{"n":{"name":"a"}}],"R":"b"}),
        json!({"O":[{"n":{"name":"x","R":"x"}}],"R":"b"}),
        json!({"O":[{"n":[{"name":"a"},{"name":"b"}]},{"n":[]}],"R":"b"}),
    ];
    compare(
        "    O.n[any]:\n      name|fieldref|cased: R",
        &events,
        &[0, 1, 2],
    )
}

#[test]
#[ignore = "requires pinned Antalya via RSIGMA_CLICKHOUSE_LOCAL"]
fn path_scalar_traversal_bounds_refuse_without_partial_matches() -> TestResult {
    let mut deep = json!("needle");
    for _ in 0..65 {
        deep = json!([deep]);
    }
    for value in [
        json!([vec!["needle"; 4097]]),
        json!(vec![vec!["needle"; 2048]; 33]),
        deep,
    ] {
        let result = compare(
            "    O.n|contains: needle",
            &[json!({"O":{"n":value}})],
            &[0],
        );
        assert!(
            matches!(&result, Err(TestError::Engine{stderr,..}) if stderr.contains("Code: 395") && stderr.contains("JSON scalar traversal")),
            "{result:?}"
        );
    }
    compare(
        "    O.n|contains: needle",
        &[json!({"O":{"n":[vec!["needle";4096]]}})],
        &[0],
    )
}
