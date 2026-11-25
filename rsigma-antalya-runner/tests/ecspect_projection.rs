#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::source::ecspect::{Field, Projection, ProjectionError};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Data(#[from] rsigma_data::Error),
    #[error(transparent)]
    Projection(#[from] ProjectionError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Sigma(#[from] rsigma_parser::SigmaParserError),
    #[error("missing fixture field")]
    Fixture,
}

fn engine(sql: &str) -> Result<std::process::Output, Error> {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };
    let command = std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?;
    let mut parts = command.split_whitespace();
    let mut child = Command::new(parts.next().ok_or(Error::Fixture)?)
        .args(parts)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    child
        .stdin
        .take()
        .ok_or(Error::Fixture)?
        .write_all(sql.as_bytes())?;
    Ok(child.wait_with_output()?)
}

const TABLE: &str = "CREATE DATABASE fixture; CREATE TABLE fixture.raw (
    tenant String, producer String, occurrence_id String,
    document Tuple(`@timestamp` Nullable(String), event Tuple(dataset Nullable(String), id Nullable(String)),
                   user Tuple(name Nullable(String), count Nullable(Decimal(20,0))))) ENGINE=Memory;";

#[test]
#[ignore = "requires pinned engine with ECSpect state fixture mounted at /fixture-states"]
fn real_ecspect_parquet_preserves_scalar_states_and_exact_numbers() -> Result<(), Error> {
    let bytes = include_bytes!("fixtures/ecspect-states/descriptor.json");
    let contract=rsigma_data::Contract::from_json(br#"{"version":2,"dataset":"identity.events","fields":{
        "User":{"path":["optional","name"],"column":"user_name","type":"string","optional":true,"nullable":true,"state_column":"user_state"},
        "Counter":{"path":["counter"],"column":"counter","type":"uint64"},
        "Bits":{"path":["bits"],"column":"bits","type":"float64"}
    }}"#)?;
    let projection = Projection::compile_contract(bytes, Sha256::digest(bytes).into(), &contract)?;
    let select = projection.select("fixture", "raw")?;
    let output = engine(&format!(
        "CREATE DATABASE fixture; CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture-states/native.parquet',Parquet); SELECT user_state,counter,reinterpretAsUInt64(bits) FROM ({select}) ORDER BY event_id FORMAT TSV;"
    ))?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        concat!(
            "0\t18446744073709551615\t9223372036854775808\n",
            "0\t18446744073709551615\t9223372036854775808\n",
            "0\t18446744073709551615\t9223372036854775808\n",
            "1\t18446744073709551615\t9223372036854775808\n",
            "2\t18446744073709551615\t9223372036854775808\n",
            "2\t18446744073709551615\t9223372036854775808\n"
        )
    );
    Ok(())
}

fn row(tenant: &str, producer: &str, id: &str, ts: &str) -> String {
    use rsigma_convert::backends::clickhouse::str_literal as s;
    format!(
        "({}, {}, {}, ({}, tuple('identity.events', {}), ('alice', '18446744073709551615')))",
        s(tenant),
        s(producer),
        s(id),
        s(ts),
        s(id)
    )
}

#[test]
#[ignore = "requires explicitly selected real ClickHouse local executable"]
fn real_engine_preserves_occurrences_exact_uint64_and_microseconds() -> Result<(), Error> {
    use rsigma_antalya_runner::source::{
        ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan,
    };
    let projection = compile(
        &descriptor(),
        &[
            Field {
                path: &["user", "name"],
                name: "User",
            },
            Field {
                path: &["user", "count"],
                name: "Count",
            },
        ],
    )?;
    let rows = [
        row("team", "p", "1", "2026-11-17T12:00:00.000001Z"),
        row("team", "p", "2", "2026-11-17T12:00:00.000002Z"),
        row("team", "q", "1", "2026-11-17T12:00:00.000003Z"),
        row("team", "p", "1", "2026-11-17T12:00:00.000001Z"),
    ]
    .join(",");
    let select = projection.select("fixture", "raw")?;
    let source = SourceSpec::new(
        "fixture".into(),
        "flat".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        projection.columns().to_vec(),
    )?;
    let manifest = SourceManifest::new(
        projection.dataset().into(),
        "team".into(),
        "tenant".into(),
        "event_id".into(),
        "ts".into(),
        vec![source],
    )?;
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: scalar projection\n\
        id: 49f487da-7466-4025-9ee0-55ac847e418c\n\
        logsource: {category: test}\n\
        detection: {sel: {User: alice, Count: 18446744073709551615}, condition: sel}",
    )?;
    // 2026-11-17T12:00:00Z, independently calculated Unix microseconds.
    let window = ScanWindow::new(1_794_916_800_000_001, 1_794_916_800_000_003, 0)?;
    let scan = prepare_scan(&rules, &manifest, window)?
        .pop()
        .ok_or(Error::Fixture)?;
    let scan_sql = scan
        .sql()
        .replace("{rsigma_tenant:String}", "'team'")
        .replace("{rsigma_scan_from:Int64}", "1794916800000001")
        .replace("{rsigma_as_of:Int64}", "1794916800000002");
    let output = engine(&format!("{TABLE} INSERT INTO fixture.raw VALUES {rows};
        CREATE TABLE fixture.flat ENGINE=Memory AS {select};
        SELECT count(), uniqExact(event_id), min(Count), max(Count),
               max(toUnixTimestamp64Micro(ts)) - min(toUnixTimestamp64Micro(ts)),
               countIf(User = 'alice') FROM fixture.flat FORMAT TSV;
        SELECT toTypeName(tenant),toTypeName(event_id),toTypeName(ts),toTypeName(Count),toTypeName(User)
               FROM fixture.flat LIMIT 1 FORMAT TSVRaw;
        SELECT count() FROM ({scan_sql}) FORMAT TSV;"))?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "4\t3\t18446744073709551615\t18446744073709551615\t2\t4\nString\tString\tDateTime64(6, 'UTC')\tNullable(UInt64)\tNullable(String)\n2\n"
    );
    Ok(())
}

#[test]
#[ignore = "requires explicitly selected real ClickHouse local executable"]
fn real_engine_refuses_lossy_times_and_invalid_publication_identity() -> Result<(), Error> {
    let select = compile(&descriptor(), &[])?.select("fixture", "raw")?;
    for timestamp in [
        "2026-11-17T12:00:00.0000001Z",
        "2026-02-30T12:00:00Z",
        "2026-11-17T12:00:60Z",
        "2026-11-17T12:00:00+01:00",
        "",
        "garbage",
    ] {
        let output = engine(&format!(
            "{TABLE} INSERT INTO fixture.raw VALUES {};
            SELECT * FROM ({select}) FORMAT TSV;",
            row("team", "p", "1", timestamp)
        ))?;
        assert!(!output.status.success(), "accepted {timestamp}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("RSigma: invalid ECSpect microsecond timestamp"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    for (tenant, producer, id) in [("", "p", "1"), ("team", "", "1"), ("team", "p", "")] {
        let output = engine(&format!(
            "{TABLE} INSERT INTO fixture.raw VALUES {};
            SELECT * FROM ({select}) FORMAT TSV;",
            row(tenant, producer, id, "2026-11-17T12:00:00Z")
        ))?;
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .contains("RSigma: invalid ECSpect publication identity"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    Ok(())
}

#[test]
#[ignore = "requires explicitly selected real ClickHouse local executable"]
fn real_engine_refuses_document_identity_substitution() -> Result<(), Error> {
    let select = compile(&descriptor(), &[])?.select("fixture", "raw")?;
    let valid = row("team", "p", "1", "2026-11-17T12:00:00Z");
    let changed = valid.replace(
        "tuple('identity.events', '1')",
        "tuple('identity.events', 'other')",
    );
    assert_ne!(valid, changed);
    let output = engine(&format!(
        "{TABLE} INSERT INTO fixture.raw VALUES {changed}; {select} FORMAT TSV;"
    ))?;
    assert!(
        !output.status.success(),
        "substituted event.id was accepted"
    );
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("RSigma: invalid ECSpect publication identity")
    );
    Ok(())
}

#[test]
#[ignore = "requires ECSpect-encoded Parquet fixture and an explicitly mounted ClickHouse local executable"]
fn real_ecspect_parquet_uses_the_native_descriptor() -> Result<(), Error> {
    let root = std::path::PathBuf::from(std::env::var("RSIGMA_ECSPECT_FIXTURE")?);
    let bytes = std::fs::read(root.join("descriptor.json"))?;
    let expected = std::fs::read_to_string(root.join("schema-id.txt"))?;
    let actual: String = Sha256::digest(&bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(actual, expected.trim());
    let projection = Projection::compile(
        &bytes,
        Sha256::digest(&bytes).into(),
        &[Field {
            path: &["user", "name"],
            name: "User",
        }],
    )?;
    let select = projection.select("fixture", "raw")?;
    let output = engine(&format!("CREATE DATABASE fixture;
        CREATE TABLE fixture.raw ENGINE=Memory AS SELECT * FROM file('/fixture/native.parquet', Parquet);
        CREATE TABLE fixture.flat ENGINE=Memory AS {select};
        SELECT count(),uniqExact(event_id),countIf(User = 'alice'),
        uniqExact(toUnixTimestamp64Micro(ts)) FROM fixture.flat FORMAT TSV;"))?;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&output.stdout), "4\t3\t4\t1\n");
    Ok(())
}

fn descriptor() -> Value {
    json!({
        "mapping_version":"ecspect.parquet.v1", "dataset":"identity.events",
        "finding":false, "source_pins":{}, "profile":{},
        "storage":{"tree_fragments":"shared_by_unsigned_policy",
                   "minimum_tree_locations":2,"scalar_variants":"nonnull_typed_payload"},
        "layout":{"type":"object","properties":{
            "@timestamp":{"type":"string"},
            "event":{"type":"object","properties":{"dataset":{"type":"string"},"id":{"type":"string"}}},
            "user":{"type":"object","properties":{
                "name":{"type":"string"}, "count":{"type":"uint64_decimal"},
                "dynamic":{"type":"tree","unsigned":"uint64_decimal"},
                "names":{"type":"list","items":{"type":"string"}},
                "ambiguous":{"type":"variant","arms":{
                    "a":{"type":"string"},"b":{"type":"int64"}}}
            }}
        }}
    })
}

fn compile(value: &Value, fields: &[Field<'_>]) -> Result<Projection, Error> {
    let bytes = serde_json::to_vec(value)?;
    Ok(Projection::compile(
        &bytes,
        Sha256::digest(&bytes).into(),
        fields,
    )?)
}

#[test]
fn scalar_projection_is_bound_to_descriptor_mapping_and_physical_paths() -> Result<(), Error> {
    let fields = [
        Field {
            path: &["user", "name"],
            name: "User",
        },
        Field {
            path: &["user", "count"],
            name: "Count",
        },
    ];
    let projection = compile(&descriptor(), &fields)?;
    assert_eq!(projection.dataset(), "identity.events");
    assert_eq!(
        projection.columns(),
        &[
            ("tenant".into(), "String".into()),
            ("event_id".into(), "String".into()),
            ("ts".into(), "DateTime64(6, 'UTC')".into()),
            ("Count".into(), "Nullable(UInt64)".into()),
            ("User".into(), "Nullable(String)".into()),
        ]
    );
    let sql = projection.select("ice", "security.events")?;
    assert!(sql.contains("FROM ice.`security.events`"));
    assert!(sql.contains("tupleElement(tupleElement(`document`, 'user'), 'name')"));
    assert!(!sql.contains("`document.user.name`"));
    assert_eq!(
        projection.id(),
        compile(&descriptor(), &[fields[1], fields[0]])?.id()
    );
    let renamed = compile(
        &descriptor(),
        &[Field {
            path: &["user", "name"],
            name: "Other",
        }],
    )?;
    assert_ne!(projection.id(), renamed.id());
    Ok(())
}

#[test]
fn unqualified_paths_and_ambiguous_names_are_rejected() -> Result<(), Error> {
    for path in [
        vec!["user", "dynamic"],
        vec!["user", "names"],
        vec!["user", "names", "item"],
        vec!["user", "ambiguous"],
        vec!["missing"],
        vec![],
    ] {
        assert!(
            compile(
                &descriptor(),
                &[Field {
                    path: &path,
                    name: "User"
                }]
            )
            .is_err()
        );
    }
    for name in ["tenant", "event_id", "ts", "__rsigma_private", ""] {
        assert!(
            compile(
                &descriptor(),
                &[Field {
                    path: &["user", "name"],
                    name
                }]
            )
            .is_err()
        );
    }
    assert!(
        compile(
            &descriptor(),
            &[
                Field {
                    path: &["user", "name"],
                    name: "User"
                },
                Field {
                    path: &["user", "count"],
                    name: "User"
                },
            ]
        )
        .is_err()
    );
    Ok(())
}

#[test]
fn descriptor_identity_storage_recipe_and_time_layout_cannot_drift() -> Result<(), Error> {
    let mut value = descriptor();
    let original = serde_json::to_vec(&value)?;
    value["dataset"] = json!("other.events");
    assert!(matches!(
        Projection::compile(
            &serde_json::to_vec(&value)?,
            Sha256::digest(&original).into(),
            &[]
        ),
        Err(ProjectionError::Identity)
    ));
    for (pointer, replacement) in [
        ("/storage", Value::Null),
        ("/storage/minimum_tree_locations", json!(3)),
        ("/finding", json!(true)),
        ("/mapping_version", json!("ecspect.vortex.v1")),
        (
            "/layout/properties/@timestamp",
            json!({"type":"timestamp_ns"}),
        ),
    ] {
        let mut value = descriptor();
        *value.pointer_mut(pointer).ok_or(Error::Fixture)? = replacement;
        assert!(compile(&value, &[]).is_err());
    }
    let old: Value = serde_json::from_str(include_str!(
        "../examples/catalogue-identity/ecspect-selection.json"
    ))?;
    let original = old.get("descriptor").ok_or(Error::Fixture)?;
    assert!(compile(original, &[]).is_ok());
    assert!(
        compile(
            original,
            &[Field {
                path: &["user", "name"],
                name: "User"
            }]
        )
        .is_err()
    );
    let mut obsolete = original.clone();
    obsolete
        .as_object_mut()
        .ok_or(Error::Fixture)?
        .remove("storage");
    assert!(compile(&obsolete, &[]).is_err());
    Ok(())
}

#[test]
fn projection_bounds_precede_expansion_and_errors_keep_typed_sources() -> Result<(), Error> {
    let fields = vec![
        Field {
            path: &["user", "name"],
            name: "User"
        };
        62
    ];
    assert!(matches!(
        compile(&descriptor(), &fields),
        Err(Error::Projection(ProjectionError::Limit))
    ));
    let bytes = vec![b' '; 4 * 1024 * 1024 + 1];
    assert!(matches!(
        Projection::compile(&bytes, [0; 32], &[]),
        Err(ProjectionError::Limit)
    ));
    let invalid = b"{\"secret\":";
    let error = Projection::compile(invalid, Sha256::digest(invalid).into(), &[])
        .err()
        .ok_or(Error::Fixture)?;
    assert!(std::error::Error::source(&error).is_some());
    assert!(!format!("{error:?}").contains("secret"));
    Ok(())
}

#[test]
fn bounded_fields_cannot_expand_past_the_sql_budget() -> Result<(), Error> {
    let component = "x".repeat(128);
    let path = vec![component.as_str(); 16];
    let mut node = json!({"type":"string"});
    for _ in 1..16 {
        node = json!({"type":"object", "properties":{component.clone():node}});
    }
    let mut value = descriptor();
    value["layout"]["properties"][&component] = node;
    let names: Vec<_> = (0..61).map(|index| format!("column_{index}")).collect();
    let fields: Vec<_> = names
        .iter()
        .map(|name| Field { path: &path, name })
        .collect();
    assert!(matches!(
        compile(&value, &fields),
        Err(Error::Projection(ProjectionError::Limit))
    ));
    Ok(())
}
