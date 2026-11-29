//! Finite event-time scheduling qualification. The on-disk controller below is
//! a fixture, not a production journal or a claim of LO publication authority.
use super::*;
use rsigma_antalya_runner::{
    CorrelationOutput,
    alerts::{CorrelationAnchor, HitIdentity},
    deployment::{Deployment, DeploymentConfig},
    output::{EvidenceKind, EvidenceRef, MatchRun},
    scheduler::ScheduledInterval,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Write,
    path::{Path, PathBuf},
};

const ORIGIN: i64 = 100_000_000;
const STEP: i64 = 5_000_000;
const RULE_ID: &str = "50000003-2222-4222-8222-222222222222";
const COMPILER: [u8; 32] = [9; 32];
type Event<'a> = (&'a str, i64, &'a str);

#[derive(Debug, thiserror::Error)]
pub(super) enum JournalError {
    #[error("retry differs from its frozen interval or source")]
    Conflict,
    #[error("cursor cannot advance without the next completed interval")]
    Uncommitted,
    #[error("fixture state exceeds its read bound")]
    Limit,
    #[error("fixture state I/O failed")]
    Io(#[from] std::io::Error),
    #[error("fixture state JSON failed")]
    Json(#[from] serde_json::Error),
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Hit {
    id: String,
    trigger: String,
    aggregate: Value,
    contributions: Value,
}
#[derive(Clone, Serialize, Deserialize)]
struct Receipt {
    from: i64,
    to: i64,
    source: String,
    query: String,
    covered: BTreeSet<String>,
    hits: BTreeMap<String, Hit>,
}
#[derive(Clone, Serialize, Deserialize)]
struct Journal {
    cursor: i64,
    intervals: BTreeMap<i64, Receipt>,
    attempts: Vec<Receipt>,
    published: BTreeMap<String, Hit>,
    changes: Vec<Value>,
}
impl Journal {
    fn new() -> Self {
        Self {
            cursor: ORIGIN,
            intervals: BTreeMap::new(),
            attempts: Vec::new(),
            published: BTreeMap::new(),
            changes: Vec::new(),
        }
    }
    fn record(&mut self, receipt: Receipt, backfill: bool) -> Result<(), JournalError> {
        if receipt.from >= receipt.to || (backfill && receipt.to > self.cursor) {
            return Err(JournalError::Uncommitted);
        }
        if let Some(old) = self.intervals.get(&receipt.from)
            && (old.to != receipt.to
                || (!backfill
                    && (old.source != receipt.source
                        || old.hits != receipt.hits
                        || old.covered != receipt.covered)))
        {
            return Err(JournalError::Conflict);
        }
        // Build the complete replacement before mutating this transaction.
        let mut intervals = self.intervals.clone();
        intervals.insert(receipt.from, receipt.clone());
        let mut published = BTreeMap::new();
        for interval in intervals.values() {
            for (id, hit) in &interval.hits {
                if published.insert(id.clone(), hit.clone()).is_some() {
                    return Err(JournalError::Conflict);
                }
            }
        }
        for (id, before) in &self.published {
            match published.get(id) {
                None => self
                    .changes
                    .push(json!({"action":"retract","before":before})),
                Some(after) if before != after => self
                    .changes
                    .push(json!({"action":"amend","before":before,"after":after})),
                _ => {}
            }
        }
        for (id, hit) in &published {
            if !self.published.contains_key(id) {
                self.changes.push(json!({"action":"add","after":hit}));
            }
        }
        self.intervals = intervals;
        self.published = published;
        self.attempts.push(receipt);
        Ok(())
    }
    fn commit(&mut self, to: i64) -> Result<(), JournalError> {
        let receipt = self
            .intervals
            .get(&self.cursor)
            .ok_or(JournalError::Uncommitted)?;
        if receipt.to != to {
            return Err(JournalError::Uncommitted);
        }
        self.cursor = to;
        Ok(())
    }
    fn save(&self, path: &Path) -> Result<(), JournalError> {
        let bytes = serde_json::to_vec_pretty(self)?;
        if bytes.len() > 1_048_576 {
            return Err(JournalError::Limit);
        }
        let temporary = path.with_extension(format!("{}.tmp", Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        std::fs::rename(&temporary, path)?;
        if let Some(parent) = path.parent() {
            std::fs::File::open(parent)?.sync_all()?;
        }
        Ok(())
    }
    fn restore(path: &Path) -> Result<Self, JournalError> {
        let mut bytes = Vec::new();
        std::fs::File::open(path)?
            .take(1_048_577)
            .read_to_end(&mut bytes)?;
        if bytes.len() > 1_048_576 {
            return Err(JournalError::Limit);
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
    fn coverage(&self) -> BTreeSet<String> {
        self.intervals
            .values()
            .flat_map(|r| r.covered.iter().cloned())
            .collect()
    }
}
fn rules(kind: &str, window: &str) -> String {
    let detections = if kind == "count" {
        "title: access\nname: access\nlogsource: {category: test}\ndetection: {s: {E: [start, finish]}, condition: s}\n".to_owned()
    } else {
        "title: create\nname: create\nlogsource: {category: test}\ndetection: {s: {E: start}, condition: s}\n---\ntitle: access\nname: access\nlogsource: {category: test}\ndetection: {s: {E: finish}, condition: s}\n".to_owned()
    };
    let (ty, refs, condition) = if kind == "count" {
        ("event_count", "access", "eq: 2")
    } else {
        ("temporal_ordered", "create, access", "gte: 2")
    };
    let gap = if window == "session" {
        "\n  gap: 3s"
    } else {
        ""
    };
    format!(
        "{detections}---\ntitle: correlation\nid: {RULE_ID}\ncorrelation:\n  type: {ty}\n  rules: [{refs}]\n  group-by: [User]\n  timespan: 5s\n  window: {window}{gap}\n  condition: {{{condition}}}\n"
    )
}
fn deployment(yaml: &str) -> Result<Deployment, Error> {
    Ok(Deployment::compile_with_output(
        DeploymentConfig {
            tenant: "a".into(),
            stream: "scheduled-catchup".into(),
            release: "fixture-v1".into(),
            rule_id: RULE_ID.into(),
            compiler: COMPILER,
            origin: ORIGIN,
            cadence: STEP,
            allowed_lateness: 4_000_000,
            page_limit: 1,
            session_history: Some(ORIGIN - 10_000_000),
        },
        yaml,
        CorrelationOutput::Events,
    )?)
}
struct Fixture {
    client: AntalyaClient,
    runner: Runner,
    endpoint: Endpoint,
    database: String,
    directory: PathBuf,
}
impl Fixture {
    async fn new() -> Result<Self, Error> {
        let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
        let config = Config::new(
            endpoint.clone(),
            Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
        )
        .timeout(Duration::from_secs(30));
        let client = AntalyaClient::new(config.clone())?;
        let database = format!("scheduled_{}", Uuid::new_v4().simple());
        let directory = PathBuf::from(std::env::var("RSIGMA_SCHEDULE_EVIDENCE")?);
        std::fs::create_dir(&directory)?;
        let fixture = Self {
            runner: Runner::new(config, RunnerLimits::default())?,
            client,
            endpoint,
            database,
            directory,
        };
        fixture
            .command(format!("CREATE DATABASE {}", fixture.database))
            .await?;
        Ok(fixture)
    }
    async fn command(&self, sql: String) -> Result<(), Error> {
        assert_eq!(
            self.client
                .execute_command(Query::new(sql, Uuid::new_v4().to_string())?)
                .await?
                .outcome,
            Outcome::Succeeded
        );
        Ok(())
    }
    async fn source(&self, name: &str, rows: &[Event<'_>]) -> Result<SourceManifest, Error> {
        let table = format!("{}.{}", self.database, name);
        self.command(format!("CREATE TABLE {table}(tenant String,event_id String,ts DateTime64(6,'UTC'),E String,User String) ENGINE=MergeTree ORDER BY event_id")).await?;
        let mut admitted = BTreeMap::new();
        let mut deliveries = Vec::new();
        for (id, time, event) in rows {
            let previous = admitted.insert(*id, (*time, *event));
            if previous.is_some_and(|value| value != (*time, *event)) {
                return Err(JournalError::Conflict.into());
            }
            let retransmission = previous.is_some();
            if !retransmission {
                self.command(format!("INSERT INTO {table} VALUES ('a','{id}',fromUnixTimestamp64Micro({time}),'{event}','user')")).await?;
            }
            deliveries.push(json!({"event_id":id,"timestamp":time,"E":event,"exact_retransmission":retransmission}));
        }
        // Verify the complete physical inventory, including the negative row,
        // before issuing any per-occurrence evaluation receipt.
        let sql = format!(
            "SELECT event_id,toUnixTimestamp64Micro(ts) AS time,E FROM {table} ORDER BY event_id"
        );
        let mut read = self
            .client
            .fetch_authorized_arrow(AuthorizedRequest::new(
                Query::new(sql, Uuid::new_v4().to_string())?,
                self.endpoint.clone(),
                Format::ArrowStream,
                grant(),
            )?)
            .await?;
        let mut actual = BTreeMap::new();
        while let Some(batch) = read.next_batch().await? {
            let ids = batch
                .column_by_name("event_id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)?;
            let times = batch
                .column_by_name("time")
                .and_then(|c| c.as_any().downcast_ref::<arrow_array::Int64Array>())
                .ok_or(Error::Fixture)?;
            let values = batch
                .column_by_name("E")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)?;
            for ((id, time), value) in ids.iter().zip(times.iter()).zip(values.iter()) {
                assert!(
                    actual
                        .insert(
                            id.ok_or(Error::Fixture)?.to_owned(),
                            (
                                time.ok_or(Error::Fixture)?,
                                value.ok_or(Error::Fixture)?.to_owned()
                            )
                        )
                        .is_none()
                );
            }
        }
        assert_eq!(read.outcome(), Outcome::Succeeded);
        let expected: BTreeMap<_, _> = admitted
            .into_iter()
            .map(|(id, (time, value))| (id.to_owned(), (time, value.to_owned())))
            .collect();
        assert_eq!(actual, expected);
        std::fs::write(
            self.directory.join(format!("{name}-inventory.json")),
            serde_json::to_vec_pretty(
                &json!({"deliveries":deliveries,"verified_inventory":actual}),
            )?,
        )?;
        let columns =
            table_columns_at(&self.client, &self.endpoint, &self.database, name, None).await?;
        let sql = format!(
            "SELECT toString(uuid) AS id FROM system.tables WHERE database='{}' AND name='{name}'",
            self.database
        );
        let mut read = self
            .client
            .fetch_authorized_arrow(AuthorizedRequest::new(
                Query::new(sql, Uuid::new_v4().to_string())?,
                self.endpoint.clone(),
                Format::ArrowStream,
                grant(),
            )?)
            .await?;
        let mut ids = Vec::new();
        while let Some(batch) = read.next_batch().await? {
            let column = batch
                .column_by_name("id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .ok_or(Error::Fixture)?;
            for id in column.iter() {
                ids.push(Uuid::parse_str(id.ok_or(Error::Fixture)?)?);
            }
        }
        assert_eq!(read.outcome(), Outcome::Succeeded);
        assert_eq!(ids.len(), 1);
        Ok(SourceManifest::new(
            "schedule.events".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                self.database.clone(),
                name.into(),
                SourceVersion::SealedHot {
                    table_uuid: ids.first().copied().ok_or(Error::Fixture)?,
                },
                columns,
            )?],
        )?)
    }
    async fn execute(
        &mut self,
        deployment: &Deployment,
        source: &SourceManifest,
        interval: ScheduledInterval,
        inventory: &[Event<'_>],
        case: &Path,
    ) -> Result<Receipt, Error> {
        let draft = deployment.prepare(source, interval)?;
        let manifest = draft.source_manifest().ok_or(Error::Fixture)?;
        // Rebind the exact saved source on every retry, not a new live table.
        let (restored, window) = SourceManifest::restore(manifest)?;
        assert!(window == interval.window());
        let replay = deployment.prepare(&restored, interval)?;
        let original = draft.authorize(self.endpoint.clone(), grant())?;
        let approved = replay.authorize(self.endpoint.clone(), grant())?;
        assert_eq!(original.fingerprint(), approved.fingerprint());
        let logical_run = format!(
            "scheduled-{}",
            approved
                .fingerprint()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        );
        let run = MatchRun::new(deployment, &approved, &logical_run, None)?;
        let descriptor = serde_json::to_value(run.descriptor())?;
        let source_id = descriptor["source_id"]
            .as_str()
            .ok_or(Error::Fixture)?
            .to_owned();
        let (result, retained) = execute_verified(&mut self.runner, &self.client, approved).await?;
        let mut cursor = run.decode(&result, &retained)?;
        let mut hits = BTreeMap::new();
        while let Some(hit) = cursor.next_draft()? {
            let id = hit
                .id()
                .as_bytes()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>();
            let trigger = match hit.identity() {
                HitIdentity::Correlation {
                    anchor: CorrelationAnchor::Event { event_id, .. },
                    ..
                } => event_id.clone(),
                _ => return Err(Error::Fixture),
            };
            let mut bytes = Vec::new();
            let metadata = hit
                .contribution_manifest()
                .ok_or(Error::Fixture)?
                .write(&mut bytes)?;
            let evidence_path = case.join(format!("{}-{}.json", id, Uuid::new_v4()));
            std::fs::write(&evidence_path, &bytes)?;
            let reference = evidence_path.to_str().ok_or(Error::Fixture)?;
            let evidence = EvidenceRef::new(
                hit.evidence_scope(),
                reference,
                metadata.digest(),
                metadata.bytes(),
                EvidenceKind::Contributions {
                    events: metadata.events(),
                },
            )?;
            let envelope = serde_json::to_value(hit.attach(evidence)?)?;
            assert_eq!(envelope["identity"]["groups"], json!({"User":"user"}));
            let value = Hit {
                id: id.clone(),
                trigger,
                aggregate: envelope["aggregate"].clone(),
                contributions: serde_json::from_slice(&bytes)?,
            };
            assert!(hits.insert(id, value).is_none());
        }
        let completion = serde_json::to_value(cursor.completion()?)?;
        let proof = json!({"descriptor":descriptor,"completion":completion,"frozen_inventory":inventory,"coverage_kind":"completed_rule_query_over_frozen_emit_inventory"});
        std::fs::write(
            case.join(format!("query-{}.json", retained.query_id())),
            serde_json::to_vec_pretty(&proof)?,
        )?;
        // This receipt proves input coverage, including negative matches, by the
        // frozen inventory and completed query's exact emit interval; not by hits.
        let covered = inventory
            .iter()
            .filter(|(_, t, _)| *t >= window.from_micros() && *t < window.to_micros())
            .map(|(id, _, _)| (*id).into())
            .collect();
        Ok(Receipt {
            from: window.from_micros(),
            to: window.to_micros(),
            source: source_id,
            query: retained.query_id().into(),
            covered,
            hits,
        })
    }
}

#[tokio::test]
#[ignore = "requires disposable Antalya fixture and a new RSIGMA_SCHEDULE_EVIDENCE directory"]
async fn scheduled_event_replay_covers_delays_retries_and_corrections() -> Result<(), Error> {
    let mut fixture = Fixture::new().await?;
    let mut report = Vec::new();
    let rows = [
        ("e0", ORIGIN, "start"),
        ("e1", ORIGIN + 1_000_000, "ignore"),
        ("e2", ORIGIN + 2_000_000, "finish"),
        ("e3", ORIGIN + 10_000_000, "finish"),
    ];
    let nominal = fixture.source("nominal", &rows).await?;
    let late = fixture
        .source("late", &[rows[2], rows[1], rows[0], rows[3]])
        .await?;
    let restart = fixture
        .source("restart", &[rows[0], rows[0], rows[1], rows[2], rows[3]])
        .await?;
    let corrected_rows = [
        rows[0],
        rows[1],
        ("late", ORIGIN + 1_500_000, "finish"),
        rows[2],
        rows[3],
    ];
    let corrected = fixture.source("corrected", &corrected_rows).await?;
    let expected_coverage: BTreeSet<String> = ["e0", "e1", "e2", "e3"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    for window in ["sliding", "tumbling", "session"] {
        for kind in ["count", "ordered"] {
            for variant in ["nominal", "late", "restart"] {
                let source = match variant {
                    "late" => &late,
                    "restart" => &restart,
                    _ => &nominal,
                };
                let case = fixture.directory.join(format!("{window}-{kind}-{variant}"));
                std::fs::create_dir(&case)?;
                let yaml = rules(kind, window);
                std::fs::write(case.join("rules.yml"), &yaml)?;
                let mut deploy = deployment(&yaml)?;
                let bundle = deploy.encode()?;
                let revision = deploy.revision().to_owned();
                std::fs::write(case.join("deployment.json"), &bundle)?;
                let mut journal = Journal::new();
                let path = case.join("journal.json");
                journal.save(&path)?;
                // The late inventory is inserted out of event-time order, then
                // frozen. These controlled observation clocks qualify replay
                // finalization, not a real-time ingest buffer or daemon order.
                assert!(
                    deploy
                        .schedule()
                        .due(journal.cursor, ORIGIN + 8_000_000)?
                        .next()
                        .is_none()
                );
                assert_eq!(
                    deploy
                        .schedule()
                        .due(ORIGIN, ORIGIN + 9_000_000)?
                        .next()
                        .ok_or(Error::Fixture)??
                        .window()
                        .to_micros(),
                    ORIGIN + STEP
                );
                for observed in [ORIGIN + 10_000_000, ORIGIN + 19_000_000] {
                    loop {
                        let Some(interval) = deploy
                            .schedule()
                            .due(journal.cursor, observed)?
                            .next()
                            .transpose()?
                        else {
                            break;
                        };
                        let receipt = fixture
                            .execute(&deploy, source, interval, &rows, &case)
                            .await?;
                        journal.record(receipt, false)?;
                        journal.save(&path)?;
                        if variant == "restart" && journal.cursor == ORIGIN {
                            // Publication is persisted, but the forward cursor is
                            // lost. Restore both bundles and execute the same work.
                            journal = Journal::restore(&path)?;
                            deploy = Deployment::restore(
                                &std::fs::read(case.join("deployment.json"))?,
                                &revision,
                                COMPILER,
                            )?;
                            let retry = deploy
                                .schedule()
                                .due(journal.cursor, observed)?
                                .next()
                                .ok_or(Error::Fixture)??;
                            let first = journal
                                .intervals
                                .get(&journal.cursor)
                                .ok_or(Error::Fixture)?;
                            let saved: Value = serde_json::from_slice(&std::fs::read(
                                case.join(format!("query-{}.json", first.query)),
                            )?)?;
                            let (recovered_source, recovered_window) =
                                SourceManifest::restore(&saved["descriptor"]["source_manifest"])?;
                            assert!(recovered_window == retry.window());
                            let before = journal.changes.len();
                            journal.record(
                                fixture
                                    .execute(&deploy, &recovered_source, retry, &rows, &case)
                                    .await?,
                                false,
                            )?;
                            assert_eq!(journal.changes.len(), before);
                        }
                        journal.commit(interval.window().to_micros())?;
                        journal.save(&path)?;
                    }
                    assert_eq!(
                        journal.cursor,
                        if observed == ORIGIN + 10_000_000 {
                            ORIGIN + STEP
                        } else {
                            ORIGIN + 3 * STEP
                        }
                    );
                }
                assert_eq!(journal.cursor, ORIGIN + 15_000_000);
                assert_eq!(journal.coverage(), expected_coverage);
                assert_eq!(
                    journal
                        .published
                        .values()
                        .map(|hit| hit.trigger.as_str())
                        .collect::<Vec<_>>(),
                    ["e2"]
                );
                assert_eq!(journal.changes.len(), 1);
                validate_hit(
                    journal.published.values().next().ok_or(Error::Fixture)?,
                    kind,
                    "e2",
                    ORIGIN + 2_000_000,
                )?;
                assert_eq!(Journal::restore(&path)?.published, journal.published);
                if kind == "count" && variant == "late" {
                    let before_cursor = journal.cursor;
                    for attempt in 0..2 {
                        journal = Journal::restore(&path)?;
                        let mut from = ORIGIN;
                        while from < before_cursor {
                            let replay = deploy
                                .schedule()
                                .backfill(from, before_cursor, before_cursor)?
                                .next()
                                .ok_or(Error::Fixture)??;
                            let receipt = fixture
                                .execute(&deploy, &corrected, replay, &corrected_rows, &case)
                                .await?;
                            if attempt == 0 {
                                assert!(matches!(
                                    journal.record(receipt.clone(), false),
                                    Err(JournalError::Conflict)
                                ));
                            }
                            journal.record(receipt, true)?;
                            journal.save(&path)?;
                            from = replay.window().to_micros();
                            assert_eq!(journal.cursor, before_cursor);
                        }
                        assert_eq!(
                            journal
                                .published
                                .values()
                                .map(|hit| hit.trigger.as_str())
                                .collect::<Vec<_>>(),
                            ["late"]
                        );
                        assert_eq!(
                            journal
                                .changes
                                .iter()
                                .map(|v| v["action"].as_str())
                                .collect::<Vec<_>>(),
                            [Some("add"), Some("retract"), Some("add")]
                        );
                        assert!(journal.coverage().contains("late"));
                        validate_hit(
                            journal.published.values().next().ok_or(Error::Fixture)?,
                            kind,
                            "late",
                            ORIGIN + 1_500_000,
                        )?;
                    }
                }
                report.push(json!({"window":window,"kind":kind,"variant":variant,"cursor":journal.cursor,"covered":journal.coverage(),"published":journal.published,"changes":journal.changes,"attempts":journal.attempts.len()}));
                eprintln!(
                    "scheduled {window}/{kind}/{variant}: covered={} published={} attempts={}",
                    journal.coverage().len(),
                    journal.published.len(),
                    journal.attempts.len()
                );
            }
        }
    }
    let history_cases = history_across_intervals(&mut fixture).await?;
    std::fs::write(
        fixture.directory.join("report.json"),
        serde_json::to_vec_pretty(
            &json!({"schema":"rsigma-scheduled-replay/1","status":"passed","cases":report,"history_cases":history_cases,"source_policy":"frozen verified inventory; exact retransmission deduplicated before seal","output_policy":"event-time replay with explicit full-interval backfill corrections","production_lo_publication":false}),
        )?,
    )?;
    fixture.runner.shutdown().await?;
    fixture
        .command(format!("DROP DATABASE {}", fixture.database))
        .await?;
    Ok(())
}

#[test]
fn scheduled_journal_does_not_advance_or_duplicate_on_uncertain_cursor() -> Result<(), Error> {
    let mut journal = Journal::new();
    let hit = Hit {
        id: "one".into(),
        trigger: "e2".into(),
        aggregate: json!(2),
        contributions: json!(["e0", "e2"]),
    };
    let receipt = Receipt {
        from: ORIGIN,
        to: ORIGIN + STEP,
        source: "frozen-a".into(),
        query: "attempt-1".into(),
        covered: ["negative".into()].into_iter().collect(),
        hits: [(hit.id.clone(), hit)].into_iter().collect(),
    };
    assert!(matches!(
        journal.commit(ORIGIN + STEP),
        Err(JournalError::Uncommitted)
    ));
    journal.record(receipt.clone(), false)?;
    journal.record(receipt.clone(), false)?;
    assert_eq!(journal.cursor, ORIGIN);
    assert_eq!(journal.changes.len(), 1);
    let mut changed = receipt.clone();
    changed.source = "frozen-b".into();
    changed.hits.clear();
    assert!(matches!(
        journal.record(changed.clone(), false),
        Err(JournalError::Conflict)
    ));
    assert_eq!(journal.published.len(), 1);
    assert!(matches!(
        journal.record(changed.clone(), true),
        Err(JournalError::Uncommitted)
    ));
    journal.commit(ORIGIN + STEP)?;
    journal.record(changed, true)?;
    assert!(journal.published.is_empty());
    assert_eq!(journal.cursor, ORIGIN + STEP);
    assert_eq!(journal.changes.len(), 2);
    assert!(journal.coverage().contains("negative"));
    Ok(())
}

fn validate_hit(hit: &Hit, kind: &str, trigger: &str, timestamp: i64) -> Result<(), Error> {
    assert_eq!(hit.trigger, trigger);
    assert_eq!(hit.aggregate["value"].as_f64(), Some(2.0));
    assert_eq!(
        hit.aggregate["kind"],
        if kind == "count" {
            "event_count"
        } else {
            "temporal_ordered"
        }
    );
    let first = if kind == "count" { "access" } else { "create" };
    let mut expected = vec![
        json!({"detection":first,"event_id":"e0","timestamp":ORIGIN}),
        json!({"detection":"access","event_id":trigger,"timestamp":timestamp}),
    ];
    expected.sort_by_key(Value::to_string);
    let mut actual = hit.contributions["events"]
        .as_array()
        .ok_or(Error::Fixture)?
        .clone();
    actual.sort_by_key(Value::to_string);
    assert_eq!(actual, expected);
    Ok(())
}

#[test]
fn scheduled_lateness_boundary_distinguishes_zero_delay() -> Result<(), Error> {
    let yaml = rules("count", "sliding");
    let deploy = deployment(&yaml)?;
    for observed in [ORIGIN + 5_000_000, ORIGIN + 8_999_999] {
        assert!(deploy.schedule().due(ORIGIN, observed)?.next().is_none());
    }
    assert_eq!(
        deploy
            .schedule()
            .due(ORIGIN, ORIGIN + 9_000_000)?
            .next()
            .ok_or(Error::Fixture)??
            .window()
            .to_micros(),
        ORIGIN + STEP
    );
    let no_delay = rsigma_antalya_runner::scheduler::Schedule::with_event_history(
        ORIGIN,
        STEP,
        0,
        1,
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        ORIGIN - 10_000_000,
    )?;
    assert!(no_delay.due(ORIGIN, ORIGIN + 8_999_999)?.next().is_some());
    Ok(())
}

async fn history_across_intervals(fixture: &mut Fixture) -> Result<Vec<Value>, Error> {
    let mut reports = Vec::new();
    for window in ["sliding", "tumbling", "session"] {
        let case = fixture.directory.join(format!("history-{window}"));
        std::fs::create_dir(&case)?;
        let (yaml, rows) = if window == "session" {
            (
                rules("count", window).replace("eq: 2", "eq: 3"),
                vec![
                    ("h0", ORIGIN, "start"),
                    ("h1", ORIGIN + 2_000_000, "finish"),
                    ("h2", ORIGIN + 4_000_000, "finish"),
                    ("h3", ORIGIN + 6_000_000, "finish"),
                    ("h4", ORIGIN + 8_000_000, "finish"),
                    ("h5", ORIGIN + 10_000_000, "finish"),
                    ("h6", ORIGIN + 12_000_000, "finish"),
                ],
            )
        } else {
            (
                rules("count", window).replace("timespan: 5s", "timespan: 10s"),
                vec![
                    ("h0", ORIGIN + 4_000_000, "start"),
                    ("h1", ORIGIN + 6_000_000, "finish"),
                ],
            )
        };
        std::fs::write(case.join("rules.yml"), &yaml)?;
        let source = fixture.source(&format!("history_{window}"), &rows).await?;
        let deploy = deployment(&yaml)?;
        let mut journal = Journal::new();
        while let Some(interval) = deploy
            .schedule()
            .due(journal.cursor, ORIGIN + 19_000_000)?
            .next()
            .transpose()?
        {
            assert_eq!(interval.window().scan_from_micros(), ORIGIN - 10_000_000);
            let receipt = fixture
                .execute(&deploy, &source, interval, &rows, &case)
                .await?;
            // Session timespan is a hard span cap. The continuous 0,2,...,12
            // timeline splits into [0,2,4], [6,8,10], [12]. Retaining only
            // rolling history would change the greedy session anchors.
            let expected_hits = if window == "session" {
                usize::from(matches!(
                    interval.window().from_micros() - ORIGIN,
                    0 | 10_000_000
                ))
            } else {
                usize::from(interval.window().from_micros() == ORIGIN + STEP)
            };
            assert_eq!(receipt.hits.len(), expected_hits);
            journal.record(receipt, false)?;
            journal.commit(interval.window().to_micros())?;
            journal.save(&case.join("journal.json"))?;
        }
        let expected_groups: &[(&str, &[usize])] = if window == "session" {
            &[("h2", &[0, 1, 2]), ("h5", &[3, 4, 5])]
        } else {
            &[("h1", &[0, 1])]
        };
        assert_eq!(journal.published.len(), expected_groups.len());
        for (trigger, indices) in expected_groups {
            let hit = journal
                .published
                .values()
                .find(|hit| hit.trigger == *trigger)
                .ok_or(Error::Fixture)?;
            assert_eq!(hit.aggregate["value"].as_f64(), Some(indices.len() as f64));
            let mut expected: Vec<_> = indices
                .iter()
                .map(|index| {
                    let (id, timestamp, _) = rows[*index];
                    json!({"detection":"access","event_id":id,"timestamp":timestamp})
                })
                .collect();
            expected.sort_by_key(Value::to_string);
            let mut actual = hit.contributions["events"]
                .as_array()
                .ok_or(Error::Fixture)?
                .clone();
            actual.sort_by_key(Value::to_string);
            assert_eq!(actual, expected);
        }
        assert_eq!(
            journal.coverage(),
            rows.iter().map(|(id, _, _)| (*id).to_owned()).collect()
        );
        reports.push(
            json!({"window":window,"covered":journal.coverage(),"published":journal.published}),
        );
        eprintln!("history {window}: earlier-interval contributions preserved");
    }
    Ok(reports)
}
