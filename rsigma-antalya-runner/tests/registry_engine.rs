//! Complete prepared-query outputs on the owned pinned Antalya local engine.
use rsigma_antalya_runner::{
    PreparedSelect,
    registry::RegistryDeployment,
    source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion},
};
use rsigma_data::registry::{Context, PreparedPackage, Scope};
use std::{
    collections::BTreeMap,
    io::Write,
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Eval(#[from] rsigma_eval::EvalError),
    #[error(transparent)]
    Registry(#[from] rsigma_antalya_runner::registry::RegistryError),
    #[error(transparent)]
    Package(#[from] rsigma_data::registry::RegistryError),
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Clock(#[from] std::time::SystemTimeError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Env(#[from] std::env::VarError),
    #[error(transparent)]
    Utf8(#[from] std::string::FromUtf8Error),
    #[error("fixture missing result")]
    Missing,
    #[error("engine exited with {status}: {stderr}")]
    Engine {
        status: std::process::ExitStatus,
        stderr: String,
    },
}
const RULES: &str = "title: target\nid: target\nname: target\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: unrelated\nid: unrelated\nlogsource: {category: test}\ndetection: {s: {E: a}, condition: s}\n---\ntitle: second\nid: second\nname: second\nlogsource: {category: test}\ndetection: {s: {E: b}, condition: s}\n---\ntitle: count\nid: count\ngenerate: true\ncorrelation: {type: event_count, rules: [target], group-by: [User], timespan: 1m, condition: {gte: 3}}\n---\ntitle: temporal\nid: temporal\ngenerate: true\ncorrelation: {type: temporal_ordered, rules: [target, second], group-by: [User], timespan: 1m}\n";
fn package(mode: Option<&str>) -> Result<PreparedPackage, Error> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs() as i64;
    let scope = Scope {
        tenant: "tenant".into(),
        environment: "prod".into(),
        pipeline: "stream".into(),
    };
    let context = Context {
        compiler: "a".repeat(64),
        processing: rsigma_antalya_runner::registry::processing_digest(&source()?)?,
        catalogue: "c".repeat(64),
    };
    let filter = "title: maintenance\nlogsource: {category: test}\nfilter:\n  rules: [target]\n  paris: {'site.id|cased': paris, E: a}\n  lyon: {'site.id|cased': lyon, User: maintenance}\n  condition: not (paris or lyon)\n";
    let mut exceptions=mode.map(|mode|vec![serde_json::json!({"id":"maintenance","revision":1,"tenant":"tenant","rule_commit":"d".repeat(40),"rule_ids":["target"],"filter_yaml":filter,"valid_from":now-1,"valid_until":now+300,"reason":"maintenance","owner":"operations","ticket":"OPS-42","mode":mode})]).unwrap_or_default();
    if mode == Some("both") {
        let first = exceptions.first_mut().ok_or(Error::Missing)?;
        first["mode"] = "enforce".into();
        let mut observation = first.clone();
        observation["id"] = "maintenance-observe".into();
        observation["mode"] = "observe".into();
        exceptions.push(observation);
    }
    let bytes = serde_json::to_vec(
        &serde_json::json!({"version":1,"commit":"d".repeat(40),"scope":scope,"context":context,"rules":[{"path":"rules.yml","content":RULES}],"snapshot":{"version":1,"tenant":"tenant","generation":1,"issued_at":now,"valid_until":now+300,"exceptions":exceptions}}),
    )?;
    Ok(PreparedPackage::decode(&bytes, &scope, &context, now)?)
}
fn source() -> Result<SourceManifest, Error> {
    let columns = vec![
        ("tenant", "String"),
        ("id", "String"),
        ("ts", "DateTime64(6,'UTC')"),
        ("E", "String"),
        ("User", "String"),
        ("ecspect.target.ingestion_site.id", "Nullable(String)"),
        ("site.id", "Nullable(String)"),
    ]
    .into_iter()
    .map(|(n, t)| (n.into(), t.into()))
    .collect();
    let source = SourceSpec::new(
        "fixture".into(),
        "events".into(),
        SourceVersion::SealedHot {
            table_uuid: uuid::Uuid::from_u128(1),
        },
        columns,
    )?
    .with_column_mapping(BTreeMap::from([
        ("tenant".into(), "tenant".into()),
        ("id".into(), "id".into()),
        ("ts".into(), "ts".into()),
        ("E".into(), "E".into()),
        ("User".into(), "User".into()),
        ("site.id".into(), "ecspect.target.ingestion_site.id".into()),
    ]))?;
    Ok(SourceManifest::new(
        "events".into(),
        "tenant".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![source],
    )?)
}
fn execute(query: &PreparedSelect) -> Result<Vec<serde_json::Value>, Error> {
    let command = std::env::var("RSIGMA_CLICKHOUSE_LOCAL")?;
    let mut args = command.split_whitespace();
    let mut child = Command::new(args.next().ok_or(Error::Missing)?)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut sql = String::from(
        "CREATE DATABASE fixture; CREATE TABLE fixture.events (tenant String,id String,ts DateTime64(6,'UTC'),E String,User String,`ecspect.target.ingestion_site.id` Nullable(String), `site.id` Nullable(String)) ENGINE=Memory; INSERT INTO fixture.events (tenant,id,ts,E,User,`ecspect.target.ingestion_site.id`) VALUES ('tenant','p',1,'a','count','paris'),('tenant','l',2,'a','count','lyon'),('tenant','n',3,'a','count',NULL),('tenant','tp',1,'a','temporal','paris'),('tenant','tb',2,'b','temporal','lyon'),('tenant','upper',4,'a','case','Paris'),('tenant','empty',4,'a','empty',''),('tenant','unknown',4,'a','unknown','unknown'),('tenant','lo',4,'a','maintenance','lyon'); INSERT INTO fixture.events (tenant,id,ts,E,User) VALUES ('tenant','m',4,'a','missing'); INSERT INTO fixture.events VALUES ('tenant','spoof',4,'a','spoof',NULL,'paris');\n",
    );
    for (key, value) in query.settings() {
        sql.push_str(&format!("SET `{key}`='{value}';\n"));
    }
    for (key, value) in query.parameters() {
        let value = match value {
            antalya_rs::Parameter::String(v) => {
                format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
            }
            antalya_rs::Parameter::Int64(v) => v.to_string(),
            _ => return Err(Error::Missing),
        };
        sql.push_str(&format!("SET param_{key}={value};\n"));
    }
    sql.push_str(query.sql());
    sql.push_str(" FORMAT JSONEachRow;\n");
    child
        .stdin
        .take()
        .ok_or(Error::Missing)?
        .write_all(sql.as_bytes())?;
    let out = child.wait_with_output()?;
    if !out.status.success() {
        return Err(Error::Engine {
            status: out.status,
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        });
    }
    let text = String::from_utf8(out.stdout)?;
    let mut rows = text
        .lines()
        .filter(|s| !s.is_empty())
        .map(serde_json::from_str)
        .collect::<Result<Vec<serde_json::Value>, _>>()?;
    rows.sort_by_key(serde_json::Value::to_string);
    Ok(rows)
}
fn query<'a>(queries: &'a [PreparedSelect], rule: &str) -> Result<&'a PreparedSelect, Error> {
    queries
        .iter()
        .find(|q| q.rule_id() == rule)
        .ok_or(Error::Missing)
}
fn native_target_matches(
    package: &PreparedPackage,
) -> Result<std::collections::BTreeSet<String>, Error> {
    let mut engine = rsigma_eval::Engine::new();
    engine.add_collection(package.collection())?;
    let mut matches = std::collections::BTreeSet::new();
    for (id, event, user, site) in [
        ("p", "a", "count", Some("paris")),
        ("lo", "a", "maintenance", Some("lyon")),
        ("m", "a", "missing", None),
        ("spoof", "a", "spoof", None),
        ("l", "a", "count", Some("lyon")),
        ("n", "a", "count", None),
        ("tp", "a", "temporal", Some("paris")),
        ("tb", "b", "temporal", Some("lyon")),
        ("upper", "a", "case", Some("Paris")),
        ("empty", "a", "empty", Some("")),
        ("unknown", "a", "unknown", Some("unknown")),
    ] {
        let event = serde_json::json!({"E":event,"User":user,"site":{"id":site}});
        if engine
            .evaluate(&rsigma_eval::JsonEvent::borrow(&event))
            .iter()
            .any(|r| r.header.rule_id.as_deref() == Some("target"))
        {
            matches.insert(id.into());
        }
    }
    Ok(matches)
}

#[test]
#[ignore = "requires owned pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn site_filters_and_observations_preserve_complete_native_sql_results() -> Result<(), Error> {
    let source = source()?;
    let window = ScanWindow::new(0, 10_000_000, 60_000_000)?;
    let baseline = RegistryDeployment::new(package(None)?)?.prepare_scan(&source, window)?;
    let observe =
        RegistryDeployment::new(package(Some("observe"))?)?.prepare_scan(&source, window)?;
    let enforce =
        RegistryDeployment::new(package(Some("enforce"))?)?.prepare_scan(&source, window)?;
    for rule in ["target", "unrelated", "second", "count", "temporal"] {
        assert_eq!(
            execute(query(&baseline.enforced, rule)?)?,
            execute(query(&observe.enforced, rule)?)?,
            "observe altered {rule}"
        );
    }
    assert_eq!(
        execute(query(&baseline.enforced, "unrelated")?)?,
        execute(query(&enforce.enforced, "unrelated")?)?
    );
    let target = execute(query(&enforce.enforced, "target")?)?;
    let expected = execute(query(&baseline.enforced, "target")?)?
        .into_iter()
        .filter(|row| {
            !matches!(
                row.get("id").and_then(serde_json::Value::as_str),
                Some("p" | "tp" | "lo")
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        target, expected,
        "enforcement must preserve every retained event field"
    );
    let ids = target
        .iter()
        .filter_map(|row| row.get("id").and_then(serde_json::Value::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        ids,
        std::collections::BTreeSet::from(["l", "n", "upper", "empty", "unknown", "m", "spoof"])
    );
    assert_eq!(
        ids.iter()
            .map(|s| s.to_string())
            .collect::<std::collections::BTreeSet<_>>(),
        native_target_matches(&package(Some("enforce"))?)?
    );
    let observation = observe.observations.first().ok_or(Error::Missing)?;
    let observed = execute(query(&observation.queries, "target")?)?;
    let ids = observed
        .iter()
        .filter_map(|row| row.get("id").and_then(serde_json::Value::as_str))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids, std::collections::BTreeSet::from(["p", "tp", "lo"]));
    let mixed = RegistryDeployment::new(package(Some("both"))?)?.prepare_scan(&source, window)?;
    assert_eq!(execute(query(&mixed.enforced, "target")?)?, target);
    let mixed_observation = mixed.observations.first().ok_or(Error::Missing)?;
    assert_eq!(
        execute(query(&mixed_observation.queries, "target")?)?,
        observed,
        "observations count candidates before enforced exclusions"
    );
    assert!(!execute(query(&baseline.enforced, "count")?)?.is_empty());
    assert!(execute(query(&enforce.enforced, "count")?)?.is_empty());
    assert!(!execute(query(&baseline.enforced, "temporal")?)?.is_empty());
    assert!(execute(query(&enforce.enforced, "temporal")?)?.is_empty());
    Ok(())
}
