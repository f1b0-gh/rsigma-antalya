//! Actual original-snapshot evidence across projected cold and flat hot rows.
use super::*;
use rsigma_antalya_runner::{
    deployment::{Deployment, DeploymentConfig},
    output::{EvidenceKind, EvidenceRef, MatchRun},
};

const ORIGIN: i64 = 1_794_916_800_000_000;
const RULE: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {E: alice}, condition: sel}";
const CORRELATION: &str = "fefb414c-fd05-45ab-9008-71fd0530f12a";

pub(super) async fn qualify(
    runner: &mut Runner,
    client: &AntalyaClient,
    endpoint: &Endpoint,
    sources: &[SourceManifest; 4],
) -> Result<(), Error> {
    for kind in [
        "event_count",
        "value_count",
        "value_sum",
        "value_avg",
        "value_median",
        "value_percentile",
        "temporal",
        "temporal_ordered",
    ] {
        let temporal = kind.starts_with("temporal");
        let (prefix, rules) = if temporal {
            (
                format!(
                    "{RULE}\n---\ntitle: other\nid: 00000000-0000-0000-0000-000000000003\nname: other\nlogsource: {{category: test}}\ndetection: {{sel: {{E: alice}}, condition: sel}}"
                ),
                "selected,other",
            )
        } else {
            (RULE.into(), "selected")
        };
        let fields = if kind.starts_with("value_") {
            "field: Value, "
        } else {
            ""
        };
        for window in ["sliding", "tumbling"] {
            let yaml = format!(
                "{prefix}\n---\ntitle: correlation\nid: {CORRELATION}\ncorrelation:\n  type: {kind}\n  rules: [{rules}]\n  timespan: 1s\n  window: {window}\n  group-by: [E]\n  condition: {{{fields}gte: 1}}\n"
            );
            let deployment = Deployment::compile(
                DeploymentConfig {
                    tenant: "team".into(),
                    stream: "cold-evidence".into(),
                    release: "v1".into(),
                    rule_id: CORRELATION.into(),
                    compiler: [7; 32],
                    origin: ORIGIN,
                    cadence: 1_000_000,
                    allowed_lateness: 0,
                    page_limit: 1,
                    session_history: None,
                },
                &yaml,
            )?;
            let interval = deployment
                .schedule()
                .due(ORIGIN, ORIGIN + 1_000_000)?
                .next()
                .ok_or(Error::Fixture)??;
            let mut original = None;
            for (index, source) in sources.iter().enumerate() {
                let approved = deployment
                    .prepare(source, interval)?
                    .authorize(endpoint.clone(), grant())?;
                let run = MatchRun::new(&deployment, &approved, "cold-evidence", None)?;
                let (result, receipt) = execute_verified(runner, client, approved).await?;
                let mut cursor = run.decode(&result, &receipt)?;
                let draft = cursor.next_draft()?.ok_or(Error::Fixture)?;
                let occurrence = draft.id();
                let manifest = draft.contribution_manifest().ok_or(Error::Fixture)?;
                let mut bytes = Vec::new();
                let metadata = manifest.write(&mut bytes)?;
                let content: serde_json::Value = serde_json::from_slice(&bytes)?;
                let mut ids = vec!["7465616D:70:31", "7465616D:70:32", "7465616D:71:31"];
                if index == 3 {
                    ids.push("7465616D:6E65772D70726F6475636572:31");
                }
                ids.sort();
                let names: &[&str] = if temporal {
                    &["other", "selected"]
                } else {
                    &["selected"]
                };
                let expected:Vec<_>=names.iter().flat_map(|name| ids.iter().map(move |id| serde_json::json!({"detection":name,"event_id":id,"timestamp":ORIGIN+1}))).collect();
                assert_eq!(
                    content["events"],
                    serde_json::json!(expected),
                    "{kind}/{window}/source-{index}"
                );
                assert_eq!(metadata.events() as usize, ids.len() * names.len());
                let reference = EvidenceRef::new(
                    draft.evidence_scope(),
                    "fixture:uncommitted",
                    metadata.digest(),
                    metadata.bytes(),
                    EvidenceKind::Contributions {
                        events: metadata.events(),
                    },
                )?;
                let envelope = serde_json::to_value(draft.attach(reference)?)?;
                let expected_value = match kind {
                    "event_count" => serde_json::json!(ids.len()),
                    "value_count" => serde_json::json!(1),
                    "value_sum" => serde_json::json!(42.0 * ids.len() as f64),
                    "temporal" | "temporal_ordered" => serde_json::json!(2),
                    _ => serde_json::json!(42.0),
                };
                assert_eq!(
                    envelope["aggregate"]["value"], expected_value,
                    "{kind}/{window}/source-{index}"
                );
                assert!(cursor.next_draft()?.is_none());
                assert_eq!(serde_json::to_value(cursor.completion()?)?["matches"], 1);
                if let Some((original_id, original_bytes)) = &original {
                    // Scope changes with physical sources; occurrence identity
                    // remains stable for the same rule, group and window.
                    assert_eq!(&occurrence, original_id);
                    if index == 1 {
                        assert_eq!(&bytes, original_bytes);
                    }
                } else {
                    original = Some((occurrence, bytes));
                }
                drop(result);
                assert_eq!(runner.buffered_bytes(), 0);
            }
        }
    }
    Ok(())
}
