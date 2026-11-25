use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use sha2::{Digest, Sha256};
const DESCRIPTOR: &[u8] = include_bytes!("../fixtures/ecspect-maps/descriptor.json");
const CONTRACT: &[u8] = include_bytes!("../fixtures/ecspect-maps/contract.json");
const SETUP: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-maps/native.parquet',Parquet);";

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_map_paths_reject_retained_entries_below_absent_ancestors() -> Result<(), TestError> {
    let descriptor = serde_json::to_vec(&serde_json::json!({
        "mapping_version":"ecspect.parquet.v1","dataset":"identity.events","finding":false,
        "storage":{"tree_fragments":"shared_by_unsigned_policy","minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "outer":{"type":"object","properties":{"labels":{"type":"map","values":{"type":"string"}}}}
        }}
    }))?;
    let contract=rsigma_data::Contract::from_json(br#"{"version":3,"dataset":"identity.events","tagged_json_column":"payload","fields":{"Selected":{"path":["outer","labels","wanted"],"type":"string","optional":true,"nullable":true}}}"#)?;
    let projection =
        Projection::compile_contract(&descriptor, Sha256::digest(&descriptor).into(), &contract)?;
    for (nulls, absents, entries, reject) in [
        ("[]", "[]", "[('unrelated','x')]", false),
        ("['/outer']", "[]", "[]", false),
        ("[]", "['/outer']", "[]", false),
        ("['/outer']", "[]", "[('unrelated','x')]", true),
        ("[]", "['/outer']", "[('unrelated','x')]", true),
    ] {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw(tenant String,producer String,occurrence_id String,document Tuple(`@timestamp` String,event Tuple(dataset String,id String),outer Tuple(labels Array(Tuple(key String,value Nullable(String))))),null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory; INSERT INTO fixture.raw SELECT 'a','p','0',tuple('1970-01-01T00:00:01Z',tuple('identity.events','0'),tuple({entries})),{nulls},[],{absents};"
        );
        match execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            projection.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { stderr, .. })
                if reject && stderr.contains("RSigma: invalid ECSpect contract row") => {}
            Err(error) => return Err(error),
            Ok(_) if reject => {
                return Err(TestError::Missing(
                    "retained dictionary under null/absent ancestor accepted",
                ));
            }
            Ok(value) => assert_eq!(value, "61:70:30\n"),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn ecspect_maps_check_value_types_even_for_empty_maps() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(CONTRACT)?;
    let projection =
        Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
    for id in ['2', '5'] {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * REPLACE(CAST(document,replaceAll(toTypeName(document),'Nullable(Decimal(20, 0))','Nullable(Float64)')) AS document) FROM file('/fixture-maps/native.parquet',Parquet) WHERE occurrence_id='{id}';"
        );
        assert_eq!(
            execute(&format!(
                "{setup} SELECT count() FROM fixture.raw FORMAT TSV;"
            ))?,
            "1\n"
        );
        match execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            projection.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { stderr, .. })
                if stderr.contains("RSigma: invalid ECSpect contract row") => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(TestError::Missing("coerced dictionary value type accepted")),
        }
    }
    Ok(())
}

fn replace_document(key: &str, expression: &str) -> Result<String, TestError> {
    let descriptor: serde_json::Value = serde_json::from_slice(DESCRIPTOR)?;
    let properties = descriptor["layout"]["properties"]
        .as_object()
        .ok_or(TestError::Missing("properties"))?;
    let fields = properties
        .keys()
        .map(|name| {
            if name == key {
                expression.to_owned()
            } else {
                format!("tupleElement(document,{})", str_literal(name))
            }
        })
        .collect::<Vec<_>>();
    Ok(format!(
        "CAST(tuple({}),toTypeName(document)) AS document",
        fields.join(",")
    ))
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn ecspect_map_paths_work_without_projecting_the_parent() -> Result<(), TestError> {
    let events: Vec<serde_json::Value> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-maps/events.json"))?;
    for name in ["Selected", "Extra"] {
        let mut spec: serde_json::Value = serde_json::from_slice(CONTRACT)?;
        let field = spec["fields"][name].clone();
        spec["fields"] = serde_json::json!({name:field});
        let contract = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let projection =
            Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
        let actual = execute(&format!(
            "{SETUP} SELECT payload FROM ({}) ORDER BY event_id FORMAT TSVRaw;",
            projection.select("fixture", "raw")?
        ))?;
        let rows = actual
            .lines()
            .map(serde_json::from_str::<serde_json::Value>)
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(rows.len(), events.len());
        for (row, event) in rows.iter().zip(&events) {
            assert_eq!(
                *row,
                contract.native_row(&contract.project(&event["document"])?)?["payload"]
            );
        }
        spec["fields"][name]["optional"] = serde_json::json!(false);
        let required = rsigma_data::Contract::from_json(&serde_json::to_vec(&spec)?)?;
        let projection =
            Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &required)?;
        let selected = projection.select("fixture", "raw")?;
        for (id, reject) in [('0', true), ('5', false)] {
            let setup = format!(
                "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-maps/native.parquet',Parquet) WHERE occurrence_id='{id}';"
            );
            match execute(&format!(
                "{setup} SELECT event_id FROM ({selected}) FORMAT TSV;"
            )) {
                Err(TestError::Engine { stderr, .. })
                    if reject && stderr.contains("RSigma: invalid ECSpect contract row") => {}
                Err(error) => return Err(error),
                Ok(_) if reject => {
                    return Err(TestError::Missing("required map key accepted absent"));
                }
                Ok(value) => assert_eq!(value, "61:70:35\n"),
            }
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn ecspect_maps_refuse_duplicate_invalid_keys_and_contradictory_markers() -> Result<(), TestError> {
    let contract = rsigma_data::Contract::from_json(CONTRACT)?;
    let projection =
        Projection::compile_contract(DESCRIPTOR, Sha256::digest(DESCRIPTOR).into(), &contract)?;
    let labels = "tupleElement(document,'labels')";
    let optional = "tupleElement(document,'optional')";
    let extras = format!("tupleElement({optional},'extras')");
    let mut mutations = vec![
        replace_document(
            "labels",
            &format!("arrayPushBack({labels},arrayElement({labels},1))"),
        )?,
        replace_document(
            "labels",
            &format!("arrayMap(x -> tuple(NULL,tupleElement(x,'value')),{labels})"),
        )?,
        replace_document(
            "labels",
            &format!("arrayMap(x -> tuple(unhex('FF'),tupleElement(x,'value')),{labels})"),
        )?,
        replace_document(
            "optional",
            &format!(
                "tuple(tupleElement({optional},'fields'),arrayPushBack({extras},tuple('label','shadow')))"
            ),
        )?,
        replace_document(
            "optional",
            &format!("tuple(tupleElement({optional},'fields'),arrayConcat({extras},{extras}))"),
        )?,
    ];
    for (side, path) in [
        ("null_paths", "/labels"),
        ("null_paths", "/labels/unknown"),
        ("absent_paths", "/labels/a.b~1~0"),
        ("absent_paths", "/optional/x~1y~0z"),
        ("null_paths", "/optional/x/y~z"),
        ("scalar_paths", "/labels"),
    ] {
        mutations.push(format!(
            "arrayPushBack({side},{}) AS {side}",
            str_literal(path)
        ));
    }
    for mutation in mutations {
        let setup = format!(
            "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * REPLACE({mutation}) FROM file('/fixture-maps/native.parquet',Parquet) WHERE occurrence_id='5';"
        );
        assert_eq!(
            execute(&format!(
                "{setup} SELECT count() FROM fixture.raw FORMAT TSV;"
            ))?,
            "1\n"
        );
        match execute(&format!(
            "{setup} SELECT event_id FROM ({}) FORMAT TSV;",
            projection.select("fixture", "raw")?
        )) {
            Err(TestError::Engine { stderr, .. })
                if stderr.contains("RSigma: invalid ECSpect contract row") => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(TestError::Missing("invalid dictionary row accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn ecspect_maps_payload_matches_canonical_sdk_projection() -> Result<(), TestError> {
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
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-maps/events.json"))?;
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
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn qualified_maps_ecspect_matches_reference_with_canonical_overlap_and_restore()
-> Result<(), TestError> {
    qualified_maps(false)
}

#[test]
#[ignore = "requires pinned engine with SDK Parquet at /fixture-maps"]
fn qualified_maps_ecspect_deduplicates_two_projected_sources() -> Result<(), TestError> {
    qualified_maps(true)
}

fn qualified_maps(projected_overlap: bool) -> Result<(), TestError> {
    use super::ecspect_maps_fixture as fixture;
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
        raw_columns.clone(),
        Arc::clone(&selected),
        "fixture:maps".into(),
    )?;
    let flat = if projected_overlap {
        SourceSpec::projected(
            "fixture".into(),
            "raw2".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(2),
            },
            raw_columns,
            Arc::clone(&selected),
            "fixture:maps".into(),
        )?
    } else {
        SourceSpec::new(
            "fixture".into(),
            "flat".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(2),
            },
            selected.columns().to_vec(),
        )?
    };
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
    restored.bind_projection("fixture:maps", Arc::clone(&selected))?;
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
    redirected.bind_projection("fixture:maps", Arc::clone(&selected))?;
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
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-maps/events.json"))?;
    let expected = fixture::expected(false)?;
    assert_eq!(expected.len(), 8);
    let doc = &events.get(5).ok_or(TestError::Missing("event"))?["document"];
    let row = contract.native_row(&contract.project(doc)?)?;
    let mut setup = format!(
        "{SETUP} CREATE TABLE fixture.flat(tenant String,event_id String,ts DateTime64(6,'UTC'),payload String) ENGINE=Memory; INSERT INTO fixture.flat VALUES ('a','61:70:35','1970-01-01 00:00:01',{});",
        str_literal(&row["payload"].to_string())
    );
    if projected_overlap {
        setup.push_str("CREATE TABLE fixture.raw2 ENGINE=Memory AS SELECT * FROM fixture.raw;");
    }
    for query in &replay.queries {
        eprintln!(
            "checking {} ({} SQL bytes)",
            query.rule_id(),
            query.sql().len()
        );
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
    if projected_overlap {
        let drift = format!(
            "{setup} DROP TABLE fixture.raw2; CREATE TABLE fixture.raw2 ENGINE=Memory AS SELECT * REPLACE(toFixedString(assumeNotNull(tenant),1) AS tenant) FROM fixture.raw;"
        );
        execute(&drift)?; // Prove the mutation is valid before expecting a refusal.
        let query = replay.queries.first().ok_or(TestError::Missing("query"))?;
        let error = execute(&format!(
            "{drift}{}SELECT event_id FROM ({});",
            settings(query)?,
            bound(query, window)
        ))
        .err()
        .ok_or(TestError::Missing("projected physical type refusal"))?;
        let message = error.to_string();
        assert!(
            message.contains("Code: 395")
                && message.contains("projected source physical column type mismatch"),
            "{message}"
        );
    }
    Ok(())
}
