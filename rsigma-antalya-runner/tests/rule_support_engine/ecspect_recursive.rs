//! Controlled physical rows exercise sidecar reconstruction, not SDK admission.
use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

fn contract() -> Result<rsigma_data::Contract, TestError> {
    Ok(rsigma_data::Contract::from_json(&serde_json::to_vec(
        &json!({
            "version":3,"dataset":"identity.events","tagged_json_column":"payload","logsource":{"category":"test"},"fields":{
                "Matrix":{"path":["matrix"],"type":"array","optional":true,"nullable":true,"items":{"type":"array","nullable":true,"items":{"type":"int64","nullable":true}}},
                "Records":{"path":["records"],"type":"array","items":{"type":"array","items":{"type":"object","nullable":true,"properties":{"x":{"type":"int64"},"name":{"type":"string","optional":true,"nullable":true}}}}}
            }
        }),
    )?)?)
}
fn projection(c: &rsigma_data::Contract) -> Result<Projection, TestError> {
    let descriptor = serde_json::to_vec(&json!({
        "mapping_version":"ecspect.parquet.v1","dataset":"identity.events","finding":false,
        "storage":{"tree_fragments":"shared_by_unsigned_policy","minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "matrix":{"type":"list","items":{"type":"list","items":{"type":"int64"}}},
            "records":{"type":"list","items":{"type":"list","items":{"type":"object","properties":{"x":{"type":"int64"},"name":{"type":"string"}}}}}
        }}
    }))?;
    Ok(Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        c,
    )?)
}
fn documents() -> Vec<Value> {
    vec![
        json!({"records":[]}),
        json!({"matrix":null,"records":[]}),
        json!({"matrix":[],"records":[]}),
        json!({"matrix":[[],null,[7,null,9]],"records":[[{"x":7,"name":null}],[null,{"x":9}]]}),
    ]
}
const SETUP: &str = "CREATE DATABASE fixture;
CREATE TABLE fixture.raw(tenant String,producer String,occurrence_id String,document Tuple(`@timestamp` String,event Tuple(dataset String,id String),matrix Array(Array(Nullable(Int64))),records Array(Array(Tuple(x Nullable(Int64),name Nullable(String))))),null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory;
INSERT INTO fixture.raw SELECT 'a','p',toString(number),tuple('1970-01-01T00:00:01Z',tuple('identity.events',toString(number)),[],[]),if(number=1,['/matrix'],[]),[],if(number=0,['/matrix'],[]) FROM numbers(3);
INSERT INTO fixture.raw VALUES ('a','p','3',('1970-01-01T00:00:01Z',('identity.events','3'),[[],[],[7,NULL,9]],[[ (7,NULL) ],[ (NULL,NULL),(9,NULL) ]]),['/matrix/1','/matrix/2/1','/records/0/0/name','/records/1/0'],[],['/records/1/1/name']);";

#[test]
fn recursive_sidecar_contract_compiles() -> Result<(), TestError> {
    let c = contract()?;
    let p = projection(&c)?;
    assert!(p.select("fixture", "raw")?.contains("payload"));
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya local engine"]
fn recursive_sidecar_payload_and_rules_match_logical_events() -> Result<(), TestError> {
    let c = contract()?;
    let p = Arc::new(projection(&c)?);
    let rows = execute(&format!(
        "{SETUP} SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
        p.select("fixture", "raw")?
    ))?;
    let actual = rows
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let expected = documents()
        .iter()
        .map(|v| Ok(c.native_row(&c.project(v)?)?["payload"].clone()))
        .collect::<Result<Vec<_>, TestError>>()?;
    assert_eq!(actual, expected);
    let metadata = execute(&format!("{SETUP} DESCRIBE fixture.raw FORMAT JSONEachRow;"))?;
    let columns = metadata
        .lines()
        .map(|line| -> Result<_, TestError> {
            let v: Value = serde_json::from_str(line)?;
            Ok((
                v["name"]
                    .as_str()
                    .ok_or(TestError::Missing("column name"))?
                    .into(),
                v["type"]
                    .as_str()
                    .ok_or(TestError::Missing("column type"))?
                    .into(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![SourceSpec::projected(
            "fixture".into(),
            "raw".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            columns,
            Arc::clone(&p),
            "fixture:recursive".into(),
        )?],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: matrix\nname: matrix\nid: 10000001-3333-4333-8333-333333333333\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {'Matrix[2][-1]': 9}, condition: s}\n---\ntitle: records\nid: 10000002-3333-4333-8333-333333333333\nsigma-version: 3\nlogsource: {category: test}\ndetection: {s: {'Records[1][any]': {x: 9}}, condition: s}\n---\ntitle: count\nid: 10000003-3333-4333-8333-333333333333\ncorrelation: {type: event_count, rules: [matrix], window: tumbling, timespan: 10s, condition: {gte: 1}}",
    )?;
    assert!(rules.diagnostics.is_empty(), "{:?}", rules.diagnostics);
    let mut oracle = rsigma_eval::Engine::new();
    oracle.add_collection(&rules)?;
    for (id, doc) in documents().iter().enumerate() {
        let logical = c.project(doc)?.to_sigma_json();
        assert_eq!(
            oracle
                .evaluate(&rsigma_eval::JsonEvent::borrow(&logical))
                .len(),
            if id == 3 { 2 } else { 0 }
        );
    }
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &source, window)?;
    assert_eq!(prepared.queries.len(), 2);
    let saved = prepared
        .queries
        .first()
        .and_then(PreparedSelect::source_manifest)
        .ok_or(TestError::Missing("manifest"))?;
    let (mut restored, window) = SourceManifest::restore(saved)?;
    restored.bind_projection("fixture:recursive", p)?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&c, &rules, &restored, window)?;
    for query in replay.queries {
        let count = query.rule_id().starts_with("10000003");
        let column = if count { "event_count" } else { "event_id" };
        assert_eq!(
            execute(&format!(
                "{SETUP}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
                settings(&query)?,
                bound(&query, window)
            ))?,
            if count { "1\n" } else { "61:70:33\n" }
        );
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya local engine"]
fn recursive_sidecar_refuses_invalid_nested_markers_and_limits() -> Result<(), TestError> {
    let p = projection(&contract()?)?;
    for mutation in [
        "arrayPushBack(null_paths,'/matrix/1/0') AS null_paths",
        "arrayPushBack(null_paths,'/matrix/2/01') AS null_paths",
        "arrayPushBack(null_paths,'/matrix/2/3') AS null_paths",
        "arrayPushBack(absent_paths,'/matrix/2/0') AS absent_paths",
        "arrayPushBack(scalar_paths,'/matrix/2') AS scalar_paths",
        "arrayFilter(x -> x != '/matrix/2/1',null_paths) AS null_paths",
        "arrayPushBack(null_paths,'/records/1/0/x') AS null_paths",
        "arrayFilter(x -> x != '/records/1/0',null_paths) AS null_paths",
    ] {
        let sql = format!(
            "{SETUP} CREATE TABLE fixture.bad ENGINE=Memory AS SELECT * REPLACE({mutation}) FROM fixture.raw WHERE occurrence_id='3'; SELECT event_id FROM ({}) FORMAT TSV;",
            p.select("fixture", "bad")?
        );
        match execute(&sql) {
            Err(TestError::Engine { status, stderr }) => {
                if !stderr.contains("invalid ECSpect contract row") {
                    return Err(TestError::Engine { status, stderr });
                }
            }
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("invalid recursive sidecar accepted")),
        }
    }
    Ok(())
}

fn replaced_document(matrix: &str, numeric: &str) -> String {
    format!(
        "CAST(tuple(tupleElement(document,'@timestamp'),tupleElement(document,'event'),{matrix},tupleElement(document,'records')),'Tuple(`@timestamp` String,event Tuple(dataset String,id String),matrix Array(Array(Nullable({numeric}))),records Array(Array(Tuple(x Nullable(Int64),name Nullable(String)))))')"
    )
}
#[test]
#[ignore = "requires pinned Antalya local engine"]
fn recursive_sidecar_checks_types_and_each_array_budget() -> Result<(), TestError> {
    let p = projection(&contract()?)?;
    for (matrix, numeric, id) in [
        ("tupleElement(document,'matrix')", "Float64", "2"),
        ("tupleElement(document,'matrix')", "Float64", "3"),
        (
            "arrayMap(x -> CAST([],'Array(Nullable(Int64))'),range(4097))",
            "Int64",
            "2",
        ),
        (
            "[arrayMap(x -> toNullable(toInt64(x)),range(4097))]",
            "Int64",
            "2",
        ),
    ] {
        let document = replaced_document(matrix, numeric);
        let sql = format!(
            "{SETUP} CREATE TABLE fixture.bad ENGINE=Memory AS SELECT * REPLACE({document} AS document) FROM fixture.raw WHERE occurrence_id='{id}'; SELECT event_id FROM ({}) FORMAT TSV;",
            p.select("fixture", "bad")?
        );
        match execute(&sql) {
            Err(TestError::Engine { status, stderr }) => {
                if !stderr.contains("invalid ECSpect contract row") {
                    return Err(TestError::Engine { status, stderr });
                }
            }
            Err(e) => return Err(e),
            Ok(_) => {
                return Err(TestError::Missing(
                    "invalid recursive type or array budget accepted",
                ));
            }
        }
    }
    Ok(())
}
#[test]
#[ignore = "requires pinned Antalya local engine"]
fn recursive_sidecar_preserves_cumulative_canonical_budget() -> Result<(), TestError> {
    let c = contract()?;
    let p = projection(&c)?;
    for (length, reject) in [(3500, false), (3700, true)] {
        let logical = json!({"matrix":vec![vec![1;7];length],"records":[]});
        assert_eq!(
            matches!(c.project(&logical), Err(rsigma_data::Error::Limit)),
            reject
        );
        let document = replaced_document(
            &format!(
                "arrayMap(x -> arrayMap(y -> toNullable(toInt64(1)),range(7)),range({length}))"
            ),
            "Int64",
        );
        let sql = format!(
            "{SETUP} CREATE TABLE fixture.bad ENGINE=Memory AS SELECT * REPLACE({document} AS document) FROM fixture.raw WHERE occurrence_id='2'; SELECT event_id FROM ({}) FORMAT TSV;",
            p.select("fixture", "bad")?
        );
        let result = execute(&sql);
        if reject {
            match result {
                Err(TestError::Engine { status, stderr }) => {
                    if !stderr.contains("invalid ECSpect contract row") {
                        return Err(TestError::Engine { status, stderr });
                    }
                }
                Err(e) => return Err(e),
                Ok(_) => return Err(TestError::Missing("recursive canonical budget bypass")),
            }
        } else {
            assert_eq!(result?, "61:70:32\n");
        }
    }
    Ok(())
}
