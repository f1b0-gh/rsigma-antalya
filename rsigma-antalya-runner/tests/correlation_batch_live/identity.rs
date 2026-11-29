//! Source proof issuance, scoped reuse and complete runner outputs on a fenced Iceberg fixture.
use super::benchmark::{Phases, complete_phases, deployments, encode_finding, verify_semantic};
use super::*;
use rsigma_antalya_runner::{
    alerts::{CorrelationAnchor, HitIdentity},
    batch::{PreparedDetectionBatch, prepare_catalog},
    catalog::read_pin::ReadPin,
    source::identity::{ProtectedSnapshot, SnapshotIdentityProof},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    process::Command,
    sync::Arc,
    time::Instant,
};

#[cfg(feature = "iceberg-wildcard")]
mod wildcard;

const READER: &str = "team_dmz";
const MAIN: &str = "correlation_bench";
const IDENTICAL: &str = "identity_identical";
const CONFLICT: &str = "identity_conflict";
const EMPTY: &str = "identity_empty";

fn reader() -> AuthorizationContext {
    AuthorizationContext {
        receipt_id: "snapshot-identity-fixture".into(),
        expected_principal: READER.into(),
    }
}

fn admin(sql: &str) -> Result<String, Error> {
    let container = std::env::var("ANTALYA_TEST_CONTAINER")?;
    let suffix = container
        .strip_prefix("antalya-rs-")
        .ok_or(Error::Fixture)?;
    if suffix.len() != 12 || !suffix.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(Error::Fixture);
    }
    let output = Command::new("docker")
        .args([
            "exec",
            &container,
            "clickhouse-client",
            "--log_queries=0",
            "--multiquery",
            "--query",
            sql,
        ])
        .output()?;
    if !output.status.success() {
        eprintln!("{}", String::from_utf8_lossy(&output.stderr));
        return Err(Error::Host(output.status));
    }
    Ok(String::from_utf8(output.stdout)?)
}

// The owning Python process enumerates every manifest/file, installs the storage
// deny policy, and keeps it and both immutable DDL bindings through child exit.
struct RetainedTable {
    pin: ReadPin,
    rows: u64,
}
impl ProtectedSnapshot for RetainedTable {
    fn read_pin(&self) -> &ReadPin {
        &self.pin
    }
    fn live_data_rows(&self) -> u64 {
        self.rows
    }
}

struct Table {
    name: &'static str,
    version: SourceVersion,
    columns: Vec<(String, String)>,
    retained: Arc<RetainedTable>,
    catalogs: Catalogs,
}

impl Table {
    fn bind(retention: &Value, name: &'static str) -> Result<Self, Error> {
        let record = &retention["tables"][name];
        let snapshot = record["snapshot"].as_i64().ok_or(Error::Fixture)?;
        let uuid = uuid::Uuid::parse_str(record["source_uuid"].as_str().ok_or(Error::Fixture)?)?;
        let pin = ReadPin::from_observation(
            "default",
            name,
            &format!("fixture_{name}"),
            &serde_json::to_vec(&record["observation"])?,
            uuid,
            snapshot,
        )?;
        admin(&format!(
            "SET iceberg_snapshot_id={snapshot}; {}; CREATE ROW POLICY read_{name} ON default.{name} USING tenant='a' TO team_dmz; CREATE ROW POLICY issue_{name} ON default.{name} USING 1 TO fixture; GRANT SELECT ON default.{name} TO team_dmz",
            pin.create_table_sql()
        ))?;
        let description = admin(&format!(
            "SELECT name,type FROM system.columns WHERE database='default' AND table='{name}' ORDER BY position FORMAT TabSeparatedRaw"
        ))?;
        let columns = description
            .lines()
            .map(|line| {
                let (name, ty) = line.split_once('\t').ok_or(Error::Fixture)?;
                Ok((name.to_owned(), ty.to_owned()))
            })
            .collect::<Result<_, Error>>()?;
        let retained = Arc::new(RetainedTable {
            pin,
            rows: record["rows"].as_u64().ok_or(Error::Fixture)?,
        });
        let catalogs = Self::catalogs(name, &retained.pin)?;
        Ok(Self {
            name,
            version: SourceVersion::Iceberg {
                table_uuid: uuid,
                snapshot_id: snapshot,
            },
            columns,
            retained,
            catalogs,
        })
    }

    fn catalogs(name: &str, pin: &ReadPin) -> Result<Catalogs, Error> {
        let url = std::env::var("RSIGMA_ICEBERG_CATALOG_URL")?;
        let base = url.strip_suffix("events_cold").ok_or(Error::Fixture)?;
        Ok(Catalogs::new(vec![
            CatalogTarget::new(
                "default",
                name,
                &format!("{base}{name}"),
                &std::env::var("RSIGMA_ICEBERG_CATALOG_TOKEN")?,
            )?
            .with_read_pin(pin.clone())?,
        ])?)
    }

    fn manifest(&self) -> Result<SourceManifest, Error> {
        Ok(SourceManifest::new(
            "benchmark".into(),
            "a".into(),
            "tenant".into(),
            "event_id".into(),
            "ts".into(),
            vec![SourceSpec::new(
                "default".into(),
                self.name.into(),
                self.version.clone(),
                self.columns.clone(),
            )?],
        )?)
    }

    async fn issue(
        &self,
        client: &AntalyaClient,
        endpoint: &Endpoint,
        authorization: &AuthorizationContext,
    ) -> Result<Option<SnapshotIdentityProof>, Error> {
        let manifest = self.manifest()?;
        let Some(prepared) = SnapshotIdentityProof::prepare(
            &manifest,
            client,
            endpoint,
            authorization,
            READER,
            &self.catalogs,
            self.retained.clone(),
        )
        .await?
        else {
            return Ok(None);
        };
        // Host journal and immutable data/DDL fence both precede remote dispatch.
        let receipt = prepared.recovery_receipt();
        journal(receipt)?;
        Ok(prepared.issue().await?)
    }
}

fn journal(receipt: &antalya_rs::RecoveryReceipt) -> Result<(), Error> {
    let retained = std::path::PathBuf::from(std::env::var("RSIGMA_IDENTITY_RETENTION")?);
    let dir = retained.parent().ok_or(Error::Fixture)?;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dir.join(format!("{}.json", receipt.query_id())))?;
    serde_json::to_writer(
        &file,
        &json!({"query_id":receipt.query_id(),"marker":receipt.marker(),
        "endpoint":receipt.endpoint(),"principal":receipt.principal(),"log_since":receipt.log_since()}),
    )?;
    file.sync_all()?;
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

fn batch(
    deployments: &[Deployment],
    manifest: &SourceManifest,
) -> Result<PreparedDetectionBatch, Error> {
    let intervals = deployments
        .iter()
        .map(|d| {
            Ok((
                d,
                d.schedule()
                    .due(100_000_000, 110_000_000)?
                    .next()
                    .ok_or(Error::Fixture)??,
            ))
        })
        .collect::<Result<Vec<_>, Error>>()?;
    let mut plans = prepare_catalog(&intervals, manifest)?;
    assert_eq!(plans.len(), 1);
    let PreparedScan::Shared(batch) = plans.pop().ok_or(Error::Fixture)? else {
        return Err(Error::Fixture);
    };
    Ok(batch)
}

struct Reader {
    client: AntalyaClient,
    endpoint: Endpoint,
    config: Config,
}

fn clients() -> Result<(AntalyaClient, Reader), Error> {
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let config = |token| -> Result<Config, Error> {
        Ok(Config::new(
            endpoint.clone(),
            Credentials::bearer(&std::env::var(token)?)?,
        )
        .timeout(Duration::from_secs(60)))
    };
    let issuer = AntalyaClient::new(config("ANTALYA_TEST_TOKEN")?)?;
    let config = config("ANTALYA_TEST_DMZ_TOKEN")?;
    let reader_ctx = Reader {
        client: AntalyaClient::new(config.clone())?,
        endpoint: endpoint.clone(),
        config,
    };
    Ok((issuer, reader_ctx))
}

struct Sample {
    query: Value,
    // Full encoded, attached findings and exact evidence. The physically distinct
    // intent digest is verified against its individual member descriptor.
    findings: BTreeMap<[u8; 32], (Value, Vec<u8>)>,
}

impl Reader {
    async fn checked(
        &self,
        table: &Table,
        proof: Option<&Arc<SnapshotIdentityProof>>,
    ) -> Result<SourceManifest, Error> {
        let source = table.manifest()?;
        match proof {
            Some(proof) => Ok(source
                .with_checked_identity(
                    Arc::clone(proof),
                    &self.client,
                    &self.endpoint,
                    &reader(),
                    &table.catalogs,
                )
                .await?),
            None => Ok(source),
        }
    }

    async fn sample(
        &self,
        table: &Table,
        proof: Option<&Arc<SnapshotIdentityProof>>,
        optimized: bool,
        mixed: bool,
        rows: u64,
    ) -> Result<Sample, Error> {
        let deployments = deployments(mixed)?;
        let contexts = deployments
            .iter()
            .zip(["bench-count", "bench-exact", "bench-approx"])
            .map(|(deployment, logical_run)| BatchMemberRun {
                deployment,
                logical_run,
                contracts: None,
            })
            .collect::<Vec<_>>();
        let mut runner = Runner::with_catalogs(
            self.config.clone(),
            RunnerLimits::default(),
            Table::catalogs(table.name, &table.retained.pin)?,
        )?;
        let start = Instant::now();
        let manifest = self.checked(table, proof).await?;
        let selection_ns = start.elapsed().as_nanos();
        let plan_start = Instant::now();
        let batch = batch(&deployments, &manifest)?;
        assert_eq!(
            !batch
                .sql()
                .contains("RSigma: conflicting or empty event identity"),
            optimized
        );
        let sql_sha256: [u8; 32] = Sha256::digest(batch.sql().as_bytes()).into();
        let approved = batch.authorize(self.endpoint.clone(), reader())?;
        let query_id = approved.query_id().to_owned();
        let run = BatchMatchRun::new(&approved, "bench-batch", &contexts)?;
        let id = runner.admit_batch(approved)?;
        let mut phases = Phases {
            planning_ns: plan_start.elapsed().as_nanos(),
            ..Phases::default()
        };
        let phase = Instant::now();
        let receipt = runner.prepare(id).await?;
        phases.admission_ns = phase.elapsed().as_nanos();
        complete_phases(&mut runner, id, &mut phases).await?;
        let phase = Instant::now();
        let result = runner.take_verified(id)?;
        let mut cursor = run.decode(&result, &receipt)?;
        phases.decode_ns = phase.elapsed().as_nanos();
        let mut decoded = Vec::new();
        loop {
            let phase = Instant::now();
            let next = cursor.next_draft()?;
            phases.decode_ns += phase.elapsed().as_nanos();
            let Some(draft) = next else { break };
            let phase = Instant::now();
            decoded.push(encode_finding(draft)?);
            phases.evidence_encoding_ns += phase.elapsed().as_nanos();
        }
        let complete = serde_json::to_value(cursor.completion()?)?;
        let wall_ns = start.elapsed().as_nanos();
        assert_eq!(complete["result_rows"], decoded.len() as u64);
        let oracle_start = Instant::now();
        let expected_ids = expected_ids(&run, rows, mixed)?;
        let mut findings = BTreeMap::new();
        let mut evidence_bytes = 0;
        let mut contributions = 0;
        for (semantic, mut envelope) in decoded {
            verify_semantic(&semantic, rows)?;
            let rule = envelope["scope"]["rule_id"]
                .as_str()
                .ok_or(Error::Fixture)?;
            let member = IDS
                .iter()
                .position(|id| *id == rule)
                .ok_or(Error::Fixture)?;
            let digest = run
                .members()
                .get(member)
                .ok_or(Error::Fixture)?
                .intent_digest()?;
            assert_eq!(
                envelope
                    .as_object_mut()
                    .ok_or(Error::Fixture)?
                    .remove("intent_digest"),
                Some(json!(digest))
            );
            evidence_bytes += semantic.evidence.len();
            contributions += envelope["evidence"]["kind"]["events"]
                .as_u64()
                .ok_or(Error::Fixture)?;
            assert!(
                findings
                    .insert(semantic.id, (envelope, semantic.evidence))
                    .is_none()
            );
        }
        assert_eq!(
            findings.keys().copied().collect::<BTreeSet<_>>(),
            expected_ids
        );
        assert_eq!(
            complete["members"].as_array().ok_or(Error::Fixture)?.len(),
            3
        );
        let mut digest = Sha256::new();
        for (id, (envelope, evidence)) in &findings {
            digest.update(id);
            let bytes = serde_json::to_vec(envelope)?;
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes);
            digest.update((evidence.len() as u64).to_be_bytes());
            digest.update(evidence);
        }
        let semantic_sha256: [u8; 32] = digest.finalize().into();
        let query = json!({"semantic_sha256":semantic_sha256,"query_id":query_id,"sql_sha256":sql_sha256,"selection_ns":selection_ns,"wall_ns":wall_ns,
            "oracle_ns":oracle_start.elapsed().as_nanos(),"phases":phases,"findings":findings.len(),"evidence_bytes":evidence_bytes,"contributions":contributions,"optimized":optimized,"mixed":mixed});
        eprintln!("identity {query}");
        Ok(Sample { query, findings })
    }
}

fn expected_ids(run: &BatchMatchRun, rows: u64, mixed: bool) -> Result<BTreeSet<[u8; 32]>, Error> {
    let mut ids = BTreeSet::new();
    for group in 0..rows.div_ceil(1024) {
        let n = (rows - group * 1024).min(1024).div_ceil(32);
        let identity = HitIdentity::Correlation {
            groups: BTreeMap::from([("User".into(), format!("g{group:06}"))]),
            anchor: CorrelationAnchor::Bucket {
                start_micros: 100_000_000,
            },
        };
        for (member, rule) in run.members().iter().enumerate() {
            if !mixed || member == 2 || (member == 0 && n >= 32) {
                ids.insert(*rule.occurrence_id(&identity)?.as_bytes());
            }
        }
    }
    Ok(ids)
}

async fn refused_execution(
    reader_ctx: &Reader,
    table: &Table,
    manifest: &SourceManifest,
    revoke: bool,
) -> Result<(), Error> {
    let approved =
        batch(&deployments(false)?, manifest)?.authorize(reader_ctx.endpoint.clone(), reader())?;
    let query_id = uuid::Uuid::parse_str(approved.query_id())?;
    let mut runner = Runner::with_catalogs(
        reader_ctx.config.clone(),
        RunnerLimits::default(),
        Table::catalogs(table.name, &table.retained.pin)?,
    )?;
    let id = runner.admit_batch(approved)?;
    runner.prepare(id).await?;
    if revoke {
        admin(&format!(
            "REVOKE SELECT ON default.{} FROM team_dmz",
            table.name
        ))?;
    }
    assert!(runner.complete(id).await.is_err());
    assert!(matches!(
        runner.take_verified(id),
        Err(rsigma_antalya_runner::execution::RunError::NotPublishable)
    ));
    admin("SYSTEM FLUSH LOGS query_log")?;
    let rejection = admin(&format!(
        "SELECT exception_code,exception FROM system.query_log WHERE query_id='{query_id}' AND user='team_dmz' AND type IN ('ExceptionBeforeStart','ExceptionWhileProcessing') FORMAT TabSeparatedRaw"
    ))?;
    if revoke {
        assert!(rejection.starts_with("497\t"), "{rejection}");
        admin(&format!(
            "GRANT SELECT ON default.{} TO team_dmz",
            table.name
        ))?;
    } else {
        assert!(
            rejection.contains("RSigma: conflicting or empty event identity"),
            "{rejection}"
        );
    }
    Ok(())
}

#[tokio::test]
#[ignore = "requires identity_fixture.py inside the owned bearer and Iceberg benchmark fixtures"]
async fn verified_snapshot_identity() -> Result<(), Error> {
    let retention: Value = serde_json::from_reader(
        std::fs::File::open(std::env::var("RSIGMA_IDENTITY_RETENTION")?)?.take(262145),
    )?;
    let main = Table::bind(&retention, MAIN)?;
    let (issuer, reader_ctx) = clients()?;
    let endpoint = reader_ctx.endpoint.clone();
    let start = Instant::now();
    let proof = Arc::new(
        main.issue(&issuer, &endpoint, &grant())
            .await?
            .ok_or(Error::Fixture)?,
    );
    let issue_ns = start.elapsed().as_nanos();
    let rows = main.retained.rows;
    assert!((1024..=1_000_000).contains(&rows));
    let mut samples = Vec::new();
    let mut baseline = None;
    for (pair, proof_first) in [false, false, true, true, false].into_iter().enumerate() {
        for optimized in [proof_first, !proof_first] {
            let sample = reader_ctx
                .sample(&main, optimized.then_some(&proof), optimized, false, rows)
                .await?;
            if let Some(expected) = &baseline {
                assert!(
                    expected == &sample.findings,
                    "different full finding or evidence"
                );
            } else {
                baseline = Some(sample.findings);
            }
            samples.push(json!({"pair":pair,"warmup":pair==0,"result":sample.query}));
        }
    }
    let canonical = reader_ctx.sample(&main, None, false, true, rows).await?;
    let specialized = reader_ctx
        .sample(&main, Some(&proof), true, true, rows)
        .await?;
    assert!(canonical.findings == specialized.findings);
    // A full group is eliminated by the exact distinct threshold.
    assert!(canonical.findings.len() < baseline.as_ref().ok_or(Error::Fixture)?.len());

    let checked = reader_ctx.checked(&main, Some(&proof)).await?;
    assert!(matches!(
        batch(&deployments(false)?, &checked)?.authorize(endpoint.clone(), grant()),
        Err(rsigma_antalya_runner::batch::BatchError::Preparation(
            rsigma_antalya_runner::Error::SnapshotIdentityAuthority
        ))
    ));
    refused_execution(&reader_ctx, &main, &checked, true).await?;

    let identical = Table::bind(&retention, IDENTICAL)?;
    assert!(
        identical
            .issue(&issuer, &endpoint, &grant())
            .await?
            .is_none()
    );
    reader_ctx.sample(&identical, None, false, false, 1).await?;
    let conflicting = Table::bind(&retention, CONFLICT)?;
    assert!(
        conflicting
            .issue(&issuer, &endpoint, &grant())
            .await?
            .is_none()
    );
    refused_execution(&reader_ctx, &conflicting, &conflicting.manifest()?, false).await?;

    let empty = Table::bind(&retention, EMPTY)?;
    assert!(empty.issue(&issuer, &endpoint, &grant()).await?.is_none());
    refused_execution(&reader_ctx, &empty, &empty.manifest()?, false).await?;

    admin(
        "ALTER ROW POLICY read_correlation_bench ON default.correlation_bench USING tenant='a' AND event_id='00000000'",
    )?;
    assert!(
        main.issue(&reader_ctx.client, &endpoint, &reader())
            .await?
            .is_none()
    );
    admin("ALTER ROW POLICY read_correlation_bench ON default.correlation_bench USING tenant='a'")?;

    let pending = batch(&deployments(false)?, &checked)?.authorize(endpoint.clone(), reader())?;
    let mut runner = Runner::with_catalogs(
        reader_ctx.config.clone(),
        RunnerLimits::default(),
        Table::catalogs(MAIN, &main.retained.pin)?,
    )?;
    let pending = runner.admit_batch(pending)?;
    let status = Command::new(std::env::var("RSIGMA_IDENTITY_PYTHON")?)
        .arg(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/correlation_batch_live/identity_fixture.py"
        ))
        .arg("--advance")
        .status()?;
    if !status.success() {
        return Err(Error::Host(status));
    }
    assert!(matches!(
        runner.prepare(pending).await,
        Err(rsigma_antalya_runner::execution::RunError::Source(
            rsigma_antalya_runner::source::SourceError::ChangedSource
        ))
    ));
    assert_eq!(
        runner.state(pending)?,
        rsigma_antalya_runner::execution::RunState::Rejected
    );
    let stale = reader_ctx
        .sample(&main, Some(&proof), false, false, rows)
        .await?;
    assert!(baseline.as_ref() == Some(&stale.findings));
    if let Some(path) = std::env::var_os("RSIGMA_IDENTITY_REPORT") {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)?;
        serde_json::to_writer_pretty(
            file,
            &json!({
                "rows":rows,"release":!cfg!(debug_assertions),"setup_ns":retention["setup_ns"],"issue_ns":issue_ns,
                "samples":samples,"mixed":[canonical.query,specialized.query],"stale":stale.query
            }),
        )?;
    }
    Ok(())
}
