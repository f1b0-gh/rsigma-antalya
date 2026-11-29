use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use sha2::{Digest, Sha256};
const DESCRIPTOR: &[u8] = include_bytes!("../fixtures/ecspect-nested/descriptor.json");
const CONTRACT: &[u8] = include_bytes!("../fixtures/ecspect-nested/contract.json");
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-nested/native.parquet',Parquet);";

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-nested"]
fn ecspect_nested_payload_matches_canonical_sdk_projection() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(CONTRACT)?;
    let selected =
        Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
    let select = selected.select("fixture", "raw")?;
    let actual = execute(&format!(
        "{SETUP} SELECT payload FROM ({select}) ORDER BY event_id FORMAT TSVRaw;"
    ))?
    .lines()
    .map(serde_json::from_str::<serde_json::Value>)
    .collect::<Result<Vec<_>, _>>()?;
    let events: Vec<serde_json::Value> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-nested/events.json"))?;
    let expected = events
        .iter()
        .map(|event| -> Result<_, TestError> {
            let projected = contract.project(&event["document"])?;
            Ok(contract.native_row(&projected)?["payload"].clone())
        })
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-nested"]
fn qualified_nested_ecspect_matches_reference_with_canonical_overlap_and_restore()
-> Result<(), TestError> {
    use super::ecspect_nested_fixture as fixture;
    use std::sync::Arc;
    let contract = rsigma_data::Contract::from_json(fixture::CONTRACT)?;
    let selected = Arc::new(Projection::compile_contract(
        fixture::DESCRIPTOR,
        Sha256::digest(fixture::DESCRIPTOR).into(),
        &contract,
    )?);
    let metadata = execute(&format!("{SETUP} DESCRIBE fixture.raw FORMAT JSONEachRow;"))?;
    let raw_columns = metadata
        .lines()
        .map(|line| -> Result<_, TestError> {
            let v: serde_json::Value = serde_json::from_str(line)?;
            Ok((
                v["name"]
                    .as_str()
                    .ok_or(TestError::Missing("name"))?
                    .to_owned(),
                v["type"]
                    .as_str()
                    .ok_or(TestError::Missing("type"))?
                    .to_owned(),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let raw = SourceSpec::projected(
        "fixture".into(),
        "raw".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        raw_columns,
        Arc::clone(&selected),
        "fixture:nested".into(),
    )?;
    let flat = SourceSpec::new(
        "fixture".into(),
        "flat".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(2),
        },
        selected.columns().to_vec(),
    )?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![raw, flat],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(fixture::RULES)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    assert_eq!(prepared.queries.len(), 8);
    let first = prepared
        .queries
        .first()
        .ok_or(TestError::Missing("query"))?;
    let (mut restored, window) = SourceManifest::restore(
        first
            .source_manifest()
            .ok_or(TestError::Missing("manifest"))?,
    )?;
    assert!(
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)
            .is_err()
    );
    restored.bind_projection("fixture:nested", Arc::clone(&selected))?;
    let replay =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &restored, window)?;
    assert_eq!(
        first.sql(),
        replay
            .queries
            .first()
            .ok_or(TestError::Missing("replay"))?
            .sql()
    );
    let mut redirected = first
        .source_manifest()
        .ok_or(TestError::Missing("manifest"))?
        .clone();
    redirected["version"] = serde_json::json!(6);
    let raw_source = redirected["source"]["sources"]
        .as_array_mut()
        .ok_or(TestError::Missing("sources"))?
        .iter_mut()
        .find(|source| source["table"] == "raw")
        .ok_or(TestError::Missing("projected raw source"))?;
    raw_source["column_mapping"] = serde_json::json!({
        "tenant":"tenant","event_id":"event_id","ts":"ts","payload":"tenant"
    });
    let (mut redirected, restored_window) = SourceManifest::restore(&redirected)?;
    redirected.bind_projection("fixture:nested", Arc::clone(&selected))?;
    assert!(matches!(
        rsigma_antalya_runner::data::prepare_qualified_scan(
            &contract,
            &rules,
            &redirected,
            restored_window
        ),
        Err(rsigma_antalya_runner::data::QualifiedError::Source(
            rsigma_antalya_runner::source::SourceError::ProjectionMismatch
        ))
    ));
    let events: Vec<serde_json::Value> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-nested/events.json"))?;
    let expected = fixture::expected(false)?;
    assert_eq!(expected.len(), 8);
    let doc = &events.get(5).ok_or(TestError::Missing("event"))?["document"];
    let row = contract.native_row(&contract.project(doc)?)?;
    let setup = format!(
        "{SETUP} CREATE TABLE fixture.flat(tenant String,event_id String,ts DateTime64(6,'UTC'),payload String) ENGINE=Memory; INSERT INTO fixture.flat VALUES ('a','61:70:35','1970-01-01 00:00:01',{});",
        str_literal(&row["payload"].to_string())
    );
    for query in &replay.queries {
        let column = if query.rule_id().starts_with("00000007") {
            "event_count"
        } else if query.rule_id().starts_with("00000008") {
            "value_count"
        } else {
            "event_id"
        };
        let actual = execute(&format!(
            "{setup}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(query)?,
            bound(query, window)
        ))?;
        assert_eq!(
            actual.lines().map(String::from).collect::<Vec<_>>(),
            *expected
                .get(query.rule_id())
                .ok_or(TestError::Missing("oracle rule"))?,
            "{}",
            query.rule_id()
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-nested"]
fn ecspect_nested_refuses_corrupt_markers_even_when_only_identity_is_read() -> Result<(), TestError>
{
    let contract = rsigma_data::Contract::from_json(CONTRACT)?;
    let selected =
        Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
    for mutation in [
        "arrayPushBack(null_paths,'/optional') AS null_paths",
        "arrayPushBack(null_paths,'/optional/items/00') AS null_paths",
        "arrayPushBack(null_paths,'/optional/items/4') AS null_paths",
        "arrayPushBack(null_paths,'/optional/items/0/name') AS null_paths",
        "arrayPushBack(null_paths,'/optional/items/2/name/x') AS null_paths",
        "arrayPushBack(null_paths,'/optional/unknown') AS null_paths",
        "arrayPushBack(absent_paths,'/optional/items/2') AS absent_paths",
        "arrayPushBack(scalar_paths,'/optional/items') AS scalar_paths",
        "arrayFilter(x -> x != '/optional/items/0',null_paths) AS null_paths",
        "arrayFilter(x -> x != '/optional/items/3/name',null_paths) AS null_paths",
    ] {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * REPLACE({mutation}) FROM file('/fixture-nested/native.parquet',Parquet) WHERE occurrence_id='5';"
        );
        match execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            selected.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { .. }) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("corrupt nested marker accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-nested"]
fn ecspect_nested_validates_types_even_inside_empty_lists() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(CONTRACT)?;
    let selected =
        Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
    let optional = "tupleElement(document,'optional')";
    let event = "tupleElement(document,'event')";
    let document = format!(
        "CAST(tuple(tupleElement(document,'@timestamp'),tuple(tupleElement({event},'dataset'),tupleElement({event},'id')),tuple(tupleElement({optional},'label'),arrayMap(x -> tuple(tupleElement(x,'name'),toFloat64(tupleElement(x,'n')),tupleElement(x,'bits')),tupleElement({optional},'items')),tupleElement({optional},'flags'))),'Tuple(`@timestamp` Nullable(String),event Tuple(dataset Nullable(String),id Nullable(String)),optional Tuple(label Nullable(String),items Array(Tuple(name Nullable(String),n Nullable(Float64),bits Nullable(Float64))),flags Array(Nullable(Bool))))')"
    );
    for id in ['4', '5'] {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * REPLACE({document} AS document) FROM file('/fixture-nested/native.parquet',Parquet) WHERE occurrence_id='{id}';"
        );
        assert_eq!(
            execute(&format!(
                "{setup} SELECT count() FROM fixture.raw FORMAT TSV;"
            ))?,
            "1\n"
        );
        match execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            selected.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { .. }) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("coerced nested numeric type accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-nested"]
fn ecspect_nested_payload_aliases_do_not_capture_internal_bindings() -> Result<(), TestError> {
    for name in ["document", "null_paths", "scalar_paths", "absent_paths"] {
        let mut spec: serde_json::Value = serde_json::from_slice(CONTRACT)?;
        spec["tagged_json_column"] = serde_json::json!(name);
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let selected =
            Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
        let rows = execute(&format!(
            "{SETUP} SELECT {} FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
            quote_ident(name)?,
            selected.select("fixture", "raw")?
        ))?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
        let events: Vec<serde_json::Value> =
            serde_json::from_slice(include_bytes!("../fixtures/ecspect-nested/events.json"))?;
        for (actual, event) in rows.iter().zip(&events) {
            assert_eq!(
                *actual,
                contract.native_row(&contract.project(&event["document"])?)?[name]
            );
        }
        assert_eq!(rows.len(), events.len());
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_nested_materialization_preserves_contract_resource_bounds() -> Result<(), TestError> {
    let descriptor = serde_json::to_vec(&serde_json::json!({
        "mapping_version":"ecspect.parquet.v1","dataset":"identity.events","finding":false,
        "storage":{"tree_fragments":"shared_by_unsigned_policy","minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "flags":{"type":"list","items":{"type":"bool"}},"text":{"type":"string"}
        }}
    }))?;
    let contract=rsigma_data::Contract::from_json(br#"{"version":3,"dataset":"identity.events","tagged_json_column":"payload","fields":{"Flags":{"path":["flags"],"type":"bool","array":true},"Text":{"path":["text"],"type":"string"}}}"#)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    // Compare encoded lengths as well as values: escaped forward slashes
    // must not consume a different budget from the canonical Rust carrier.
    for text in [
        "/",
        "\\/",
        "\\\\/",
        "\"/\n\r\t\u{0008}\u{000c}\u{0000}",
        "é/🦀\u{2028}\u{2029}",
        "\\u2028\\u2029\\\\u2028\\\u{2028}\\\u{2029}",
    ] {
        let expected = contract.native_row(&contract.project(&serde_json::json!({"flags":[],"text":text}))?)?["payload"].to_string();
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw(tenant String,producer String,occurrence_id String,document Tuple(`@timestamp` String,event Tuple(dataset String,id String),flags Array(Bool),text String),null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory; INSERT INTO fixture.raw SELECT 'a','p','0',tuple('1970-01-01T00:00:01Z',tuple('identity.events','0'),[],{}),[],[],[];",
            str_literal(text)
        );
        let actual = execute(&format!(
            "{setup} SELECT payload FROM ({}) FORMAT TSVRaw;",
            projection.select("fixture", "raw")?
        ))?;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(actual.trim())?,
            serde_json::from_str::<serde_json::Value>(&expected)?
        );
        assert_eq!(
            actual.trim().len(),
            expected.len(),
            "canonical size for {text:?}"
        );
    }
    let empty =
        contract.native_row(&contract.project(&serde_json::json!({"flags":[],"text":""}))?)?;
    let maximum_text = 1048576 - empty["payload"].to_string().len();
    for (length, unit, text_bytes, reject) in [
        (4096, "zz", 0, false),
        (4097, "zz", 0, true),
        (0, "zz", maximum_text, false),
        (0, "zz", maximum_text + 1, true),
        (0, "//", maximum_text, false),
        (0, "//", maximum_text + 1, true),
    ] {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw(tenant String,producer String,occurrence_id String,document Tuple(`@timestamp` String,event Tuple(dataset String,id String),flags Array(Bool),text String),null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory; INSERT INTO fixture.raw SELECT 'a','p','0',tuple('1970-01-01T00:00:01Z',tuple('identity.events','0'),arrayMap(x -> true,range({length})),substring(repeat('{unit}',intDiv({text_bytes}+1,2)),1,{text_bytes})),[],[],[];"
        );
        let actual = execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            projection.select("fixture", "raw")?
        ));
        if reject {
            match actual {
                Err(TestError::Engine { status, stderr }) => {
                    if !stderr.contains("RSigma: invalid ECSpect contract row") {
                        return Err(TestError::Engine { status, stderr });
                    }
                }
                Err(e) => return Err(e),
                Ok(_) => {
                    return Err(TestError::Missing(
                        "oversized nested contract row materialized",
                    ));
                }
            }
        } else {
            assert_eq!(actual?, "61:70:30\n");
        }
    }
    Ok(())
}
