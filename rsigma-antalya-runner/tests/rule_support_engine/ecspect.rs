use super::*;
use rsigma_antalya_runner::source::ecspect::Projection;
use sha2::{Digest, Sha256};

fn numeric_selection() -> Result<Projection, TestError> {
    let descriptor = serde_json::to_vec(&serde_json::json!({
        "mapping_version":"ecspect.parquet.v1","dataset":"identity.events","finding":false,
        "storage":{"tree_fragments":"shared_by_unsigned_policy","minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},"event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "i":{"type":"int64"},"u":{"type":"uint64"},"d":{"type":"uint64_decimal"},"f":{"type":"float64"},"b":{"type":"bool"},"odd~/name":{"type":"string"}
        }}
    }))?;
    let contract=rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"identity.events","fields":{
        "I":{"path":["i"],"column":"i","type":"int64"},
        "U":{"path":["u"],"column":"u","type":"uint64"},
        "D":{"path":["d"],"column":"d","type":"uint64"},
        "F":{"path":["f"],"column":"document","type":"float64","state_column":"absent_paths"},
        "B":{"path":["b"],"column":"b","type":"bool"},
        "S":{"path":["odd~/name"],"column":"s","type":"string","optional":true,"nullable":true,"state_column":"s_state"}
    }}"#)?;
    Ok(Projection::compile_contract(
        &descriptor,
        Sha256::digest(&descriptor).into(),
        &contract,
    )?)
}
fn numeric_setup(decimal: &str, float: &str) -> String {
    format!("CREATE DATABASE fixture; CREATE TABLE fixture.raw (
        tenant String,producer String,occurrence_id String,
        document Tuple(`@timestamp` Nullable(String),event Tuple(dataset Nullable(String),id Nullable(String)),i Nullable(Int64),u Nullable(UInt64),d Nullable(Decimal(20,0)),f Nullable(Float64),b Nullable(Bool),`odd~/name` Nullable(String)),
        null_paths Array(String),scalar_paths Array(String),absent_paths Array(String)) ENGINE=Memory;
        INSERT INTO fixture.raw VALUES ('a','p','0',('1970-01-01T00:00:01Z',tuple('identity.events','0'),-9223372036854775808,18446744073709551615,{decimal},{float},true,NULL),[],[],['/odd~0~1name']);")
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_scalar_projection_keeps_numeric_bits_and_escaped_paths_with_aliases()
-> Result<(), TestError> {
    let projection = numeric_selection()?;
    let select = projection.select("fixture", "raw")?;
    let setup = numeric_setup(
        "18446744073709551615",
        "reinterpretAsFloat64(toUInt64(9223372036854775808))",
    );
    let sql = format!(
        "{setup} SELECT i,u,d,reinterpretAsUInt64(document),b,absent_paths,s_state FROM ({select}) FORMAT TSV;"
    );
    assert_eq!(
        execute(&sql)?,
        "-9223372036854775808\t18446744073709551615\t18446744073709551615\t9223372036854775808\ttrue\t2\t0\n"
    );
    for setup in [
        setup.replace("[],[],['/odd~0~1name']", "['/odd~0~1name'],[],[]"),
        setup
            .replace("true,NULL", "true,''")
            .replace("[],[],['/odd~0~1name']", "[],[],[]"),
    ]
    .into_iter()
    .zip(["1\n", "2\n"])
    {
        assert_eq!(
            execute(&format!(
                "{} SELECT s_state FROM ({select}) FORMAT TSV;",
                setup.0
            ))?,
            setup.1
        );
    }
    for bad in [
        numeric_setup("-1", "0"),
        numeric_setup("18446744073709551616", "0"),
        numeric_setup("0", "toFloat64('inf')"),
        numeric_setup("0", "toFloat64('nan')"),
        numeric_setup("0", "0").replace("f Nullable(Float64)", "f Nullable(Float32)"),
    ] {
        match execute(&format!("{bad} SELECT s_state FROM ({select}) FORMAT TSV;")) {
            Err(TestError::Engine { .. }) => {}
            Err(e) => return Err(e),
            Ok(_) => return Err(TestError::Missing("invalid unread numeric field accepted")),
        }
    }
    Ok(())
}

fn selection() -> Result<(rsigma_data::Contract, Projection), TestError> {
    let bytes = include_bytes!("../fixtures/ecspect-scalar/descriptor.json");
    let contract = rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"identity.events","logsource":{"category":"test"},"fields":{"User":{"path":["user","name"],"column":"user_name","type":"string","optional":true,"nullable":true,"state_column":"user_state"}}}"#)?;
    let projection = Projection::compile_contract(bytes, Sha256::digest(bytes).into(), &contract)?;
    Ok((contract, projection))
}
fn setup(kind: &str, rows: &str) -> String {
    format!("CREATE DATABASE fixture; CREATE TABLE fixture.raw (
        tenant String, producer String, occurrence_id String,
        document Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String),id Nullable(String)),user Tuple(name Nullable({kind}))),
        null_paths Array(String), scalar_paths Array(String), absent_paths Array(String)
        ) ENGINE=Memory; INSERT INTO fixture.raw VALUES {rows};")
}
fn row(id: u8, value: &str, nulls: &str, scalars: &str, absents: &str) -> String {
    format!(
        "('a','p','{id}',('1970-01-01T00:00:01Z',tuple('identity.events','{id}'),tuple({value})),{nulls},{scalars},{absents})"
    )
}
fn state_rows() -> String {
    [
        row(0, "NULL", "[]", "[]", "['/user/name']"),
        row(1, "NULL", "['/user/name']", "[]", "[]"),
        row(2, "''", "[]", "[]", "[]"),
        row(3, "'alice'", "[]", "[]", "[]"),
        row(4, "NULL", "[]", "[]", "['/user']"),
        row(5, "NULL", "['/user']", "[]", "[]"),
    ]
    .join(",")
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_scalar_states_keep_absence_null_empty_and_ancestor_presence() -> Result<(), TestError> {
    let (_, projection) = selection()?;
    let rows = state_rows();
    let sql = format!(
        "{} SELECT user_name,user_state FROM ({}) ORDER BY event_id FORMAT JSONEachRow;",
        setup("String", &rows),
        projection.select("fixture", "raw")?
    );
    let rows = execute(&sql)?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        rows,
        vec![
            serde_json::json!({"user_name":null,"user_state":0}),
            serde_json::json!({"user_name":null,"user_state":1}),
            serde_json::json!({"user_name":"","user_state":2}),
            serde_json::json!({"user_name":"alice","user_state":2}),
            serde_json::json!({"user_name":null,"user_state":0}),
            serde_json::json!({"user_name":null,"user_state":0}),
        ]
    );
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn qualified_ecspect_scans_keep_states_and_counts_across_flat_overlap() -> Result<(), TestError> {
    use std::sync::Arc;
    let (contract, projection) = selection()?;
    let projection = Arc::new(projection);
    let raw_columns=[("tenant","String"),("producer","String"),("occurrence_id","String"),
        ("document","Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String), id Nullable(String)), user Tuple(name Nullable(String)))"),
        ("null_paths","Array(String)"),("scalar_paths","Array(String)"),("absent_paths","Array(String)")]
        .into_iter().map(|(n,t)|(n.into(),t.into())).collect();
    let raw = SourceSpec::projected(
        "fixture".into(),
        "raw".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        raw_columns,
        Arc::clone(&projection),
        "fixture:states".into(),
    )?;
    let flat = SourceSpec::new(
        "fixture".into(),
        "flat".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(2),
        },
        projection.columns().to_vec(),
    )?;
    let source = SourceManifest::new(
        "identity.events".into(),
        "a".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![raw, flat],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: all rows\nname: all_rows\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel_present: {User|exists: true}, sel_absent: {User|exists: false}, condition: 1 of sel_*}\n---\ntitle: missing\nid: 22222222-2222-4222-8222-222222222222\nlogsource: {category: test}\ndetection: {sel: {User|exists: false}, condition: sel}\n---\ntitle: explicit null\nid: 33333333-3333-4333-8333-333333333333\nlogsource: {category: test}\ndetection: {sel: {User: null, User|exists: true}, condition: sel}\n---\ntitle: empty\nid: 44444444-4444-4444-8444-444444444444\nlogsource: {category: test}\ndetection: {sel: {User: ''}, condition: sel}\n---\ntitle: count\ngenerate: true\nid: 55555555-5555-4555-8555-555555555555\ncorrelation: {type: event_count, rules: [all_rows], window: tumbling, timespan: 10s, condition: {gte: 1}}\n---\ntitle: distinct\ngenerate: true\nid: 66666666-6666-4666-8666-666666666666\ncorrelation: {type: value_count, rules: [all_rows], window: tumbling, timespan: 10s, condition: {field: User, gte: 1}}\n",
    )?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let prepared =
        rsigma_antalya_runner::data::prepare_qualified_scan(&contract, &rules, &source, window)?;
    assert_eq!(prepared.queries.len(), 6);
    let setup = format!(
        "{} CREATE TABLE fixture.flat(tenant String,event_id String,ts DateTime64(6,'UTC'),user_name Nullable(String),user_state UInt8) ENGINE=Memory; INSERT INTO fixture.flat VALUES ('a','61:70:31','1970-01-01 00:00:01',NULL,1);",
        setup("String", &state_rows())
    );
    for query in &prepared.queries {
        let (column, expected) = match query.rule_id().as_bytes().first() {
            Some(b'1') => (
                "event_id",
                "61:70:30\n61:70:31\n61:70:32\n61:70:33\n61:70:34\n61:70:35\n",
            ),
            Some(b'2') => ("event_id", "61:70:30\n61:70:34\n61:70:35\n"),
            Some(b'3') => ("event_id", "61:70:31\n"),
            Some(b'4') => ("event_id", "61:70:32\n"),
            Some(b'5') => ("event_count", "6\n"),
            Some(b'6') => ("value_count", "3\n"),
            _ => return Err(TestError::Missing("rule id")),
        };
        let sql = format!(
            "{setup}{}SELECT {column} FROM ({}) ORDER BY 1 FORMAT TSV;",
            settings(query)?,
            bound(query, window)
        );
        assert_eq!(execute(&sql)?, expected, "{}", query.rule_id());
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_scalar_states_refuse_contradictions_and_coercible_physical_types()
-> Result<(), TestError> {
    let (_, projection) = selection()?;
    for (kind, raw) in [
        ("String", row(0, "NULL", "[]", "[]", "[]")),
        ("String", row(0, "'alice'", "['/user/name']", "[]", "[]")),
        (
            "String",
            row(0, "NULL", "['/user/name','/user/name']", "[]", "[]"),
        ),
        (
            "String",
            row(0, "NULL", "['/user']", "[]", "['/user/name']"),
        ),
        ("String", row(0, "'alice'", "[]", "['/user/name']", "[]")),
        (
            "String",
            row(0, "NULL", "['/user/name']", "[]", "['/user/name']"),
        ),
        ("String", row(0, "NULL", "[]", "[]", "['/user/name/extra']")),
        ("Int64", row(0, "12", "[]", "[]", "[]")),
    ] {
        // Reading just one output must still validate the entire selected row.
        let sql = format!(
            "{} SELECT user_state FROM ({}) FORMAT TSV;",
            setup(kind, &raw),
            projection.select("fixture", "raw")?
        );
        match execute(&sql) {
            Err(TestError::Engine { stderr, .. }) => assert!(
                stderr.contains("RSigma: invalid ECSpect contract row"),
                "{stderr}"
            ),
            Err(error) => return Err(error),
            Ok(_) => return Err(TestError::Missing("invalid ECSpect row was accepted")),
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_publication_identity_types_cannot_be_coerced() -> Result<(), TestError> {
    let (_, projection) = selection()?;
    let setup = setup("String", &row(0, "'alice'", "[]", "[]", "[]"))
        .replace("id Nullable(String)", "id Nullable(UInt64)");
    let sql = format!(
        "{setup} SELECT user_name FROM ({}) FORMAT TSV;",
        projection.select("fixture", "raw")?
    );
    match execute(&sql) {
        Err(TestError::Engine { .. }) => {}
        Err(error) => return Err(error),
        Ok(_) => {
            return Err(TestError::Missing(
                "numeric publication id was coerced to text",
            ));
        }
    }
    Ok(())
}

#[test]
#[ignore = "requires pinned Antalya local engine"]
fn ecspect_required_metadata_refuses_presence_markers_even_when_not_declared_as_fields()
-> Result<(), TestError> {
    let (_, projection) = selection()?;
    for (nulls, scalars, absents) in [
        ("['/@timestamp']", "[]", "[]"),
        ("['/event/id']", "[]", "[]"),
        ("['/event/dataset']", "[]", "[]"),
        ("['/event']", "[]", "[]"),
        ("[]", "[]", "['/@timestamp']"),
        ("[]", "[]", "['/event/id']"),
        ("[]", "[]", "['/event']"),
        ("[]", "['/event']", "[]"),
        ("[]", "['/event/dataset']", "[]"),
        ("['/event/id/child']", "[]", "[]"),
        ("[]", "[]", "['/@timestamp/child']"),
    ] {
        let sql = format!(
            "{} SELECT user_name FROM ({}) FORMAT TSV;",
            setup("String", &row(0, "'alice'", nulls, scalars, absents)),
            projection.select("fixture", "raw")?
        );
        match execute(&sql) {
            Err(TestError::Engine { stderr, .. }) => assert!(
                stderr.contains("RSigma: invalid ECSpect contract row"),
                "{stderr}"
            ),
            Err(error) => return Err(error),
            Ok(_) => {
                return Err(TestError::Missing(
                    "contradictory mandatory metadata marker accepted",
                ));
            }
        }
    }
    Ok(())
}
