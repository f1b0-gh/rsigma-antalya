#![deny(clippy::unwrap_used, clippy::expect_used)]
#[path = "correlation_batch/sql.rs"]
mod sql;
use rsigma_antalya_runner::{
    batch::{PreparedScan, plan_scans},
    source::{ScanWindow, SourceManifest, SourceSpec, SourceVersion, prepare_scan},
};
#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Source(#[from] rsigma_antalya_runner::source::SourceError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error(transparent)]
    Batch(#[from] rsigma_antalya_runner::batch::BatchError),
    #[error("missing fixture result")]
    Missing,
}
const RULES: &str = "title: source\nname: source\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {s: {E: attack}, condition: s}\n---\ntitle: count\nid: 22222222-2222-4222-8222-222222222222\ncorrelation: {type: event_count, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {gte: 2}}\n---\ntitle: distinct\nid: 33333333-3333-4333-8333-333333333333\ncorrelation: {type: value_count, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {field: Value, gte: 1}}";
fn manifest(tenant: &str) -> Result<SourceManifest, Error> {
    Ok(SourceManifest::new(
        "events".into(),
        tenant.into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "lake".into(),
            "events".into(),
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(1),
                snapshot_id: 42,
            },
            vec![
                ("id".into(), "String".into()),
                ("ts".into(), "DateTime64(6,'UTC')".into()),
                ("tenant".into(), "String".into()),
                ("E".into(), "String".into()),
                ("User".into(), "String".into()),
                ("Value".into(), "Int64".into()),
            ],
        )?],
    )?)
}
#[test]
fn automatically_groups_compatible_correlations_with_complete_evidence() -> Result<(), Error> {
    let source = manifest("a")?;
    let drafts = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(RULES)?,
        &source,
        ScanWindow::new(0, 10_000_000, 10_000_000)?,
    )?;
    let planned = plan_scans(drafts)?;
    let shared = planned
        .iter()
        .find_map(|p| match p {
            PreparedScan::Shared(b) => Some(b),
            _ => None,
        })
        .ok_or(Error::Missing)?;
    assert_eq!(shared.members().len(), 2);
    assert_eq!(shared.sql().matches("FROM `lake`.`events`").count(), 1);
    assert!(shared.sql().contains("__rsigma_contributions"));
    assert_eq!(
        shared
            .settings()
            .get("iceberg_snapshot_id")
            .map(String::as_str),
        Some("42")
    );
    assert_eq!(
        shared
            .settings()
            .get("optimize_move_to_prewhere")
            .map(String::as_str),
        Some("0")
    );
    Ok(())
}
#[test]
fn incompatible_windows_stay_individual_without_dropping_rules() -> Result<(), Error> {
    let yaml = RULES.replace(
        "type: value_count, rules: [source], group-by: [User], timespan: 10s",
        "type: value_count, rules: [source], group-by: [User], timespan: 5s",
    );
    let source = manifest("a")?;
    let drafts = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &source,
        ScanWindow::new(0, 10_000_000, 10_000_000)?,
    )?;
    let n = drafts.len();
    let planned = plan_scans(drafts)?;
    assert_eq!(planned.len(), n);
    assert!(
        planned
            .iter()
            .all(|p| matches!(p, PreparedScan::Individual(_)))
    );
    Ok(())
}

#[test]
fn automatic_planning_preserves_incompatible_sources_and_refuses_duplicate_members()
-> Result<(), Error> {
    let rules = rsigma_parser::parse_sigma_yaml(RULES)?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let first = prepare_scan(&rules, &manifest("a")?, window)?
        .into_iter()
        .find(|d| d.rule_id() == "22222222-2222-4222-8222-222222222222")
        .ok_or(Error::Missing)?;
    let second = prepare_scan(&rules, &manifest("b")?, window)?
        .into_iter()
        .find(|d| d.rule_id() == "33333333-3333-4333-8333-333333333333")
        .ok_or(Error::Missing)?;
    let planned = plan_scans(vec![first, second])?;
    assert_eq!(planned.len(), 2);
    assert!(
        planned
            .iter()
            .all(|p| matches!(p, PreparedScan::Individual(_)))
    );
    let mut first = prepare_scan(&rules, &manifest("a")?, window)?;
    first.extend(prepare_scan(&rules, &manifest("a")?, window)?);
    assert!(matches!(
        plan_scans(first),
        Err(rsigma_antalya_runner::batch::BatchError::DuplicateRule)
    ));
    assert!(plan_scans(Vec::new())?.is_empty());
    Ok(())
}

#[test]
fn distinct_fields_are_checked_against_every_member() -> Result<(), Error> {
    let yaml = format!(
        "{RULES}\n---\ntitle: another distinct\nid: 44444444-4444-4444-8444-444444444444\ncorrelation: {{type: value_count, rules: [source], group-by: [User], timespan: 10s, window: tumbling, condition: {{field: E, gte: 1}}}}\n"
    );
    let drafts = prepare_scan(
        &rsigma_parser::parse_sigma_yaml(&yaml)?,
        &manifest("a")?,
        ScanWindow::new(0, 10_000_000, 10_000_000)?,
    )?;
    let planned = plan_scans(drafts)?;
    let mut members = Vec::new();
    for scan in &planned {
        match scan {
            PreparedScan::Shared(batch) => {
                assert_eq!(batch.members().len(), 2);
                members.extend(batch.members().iter().map(|m| m.rule_id()));
            }
            PreparedScan::Individual(draft) => members.push(draft.rule_id()),
        }
    }
    assert!(members.contains(&"22222222-2222-4222-8222-222222222222"));
    assert!(members.contains(&"33333333-3333-4333-8333-333333333333"));
    assert!(members.contains(&"44444444-4444-4444-8444-444444444444"));
    assert_eq!(
        members
            .iter()
            .filter(|id| **id == "44444444-4444-4444-8444-444444444444")
            .count(),
        1
    );
    Ok(())
}

#[test]
fn sliding_and_event_output_preserve_individual_execution() -> Result<(), Error> {
    let source = manifest("a")?;
    let window = ScanWindow::new(0, 10_000_000, 10_000_000)?;
    let sliding =
        rsigma_parser::parse_sigma_yaml(&RULES.replace("window: tumbling", "window: sliding"))?;
    let drafts = prepare_scan(&sliding, &source, window)?;
    assert!(
        plan_scans(drafts)?
            .iter()
            .all(|s| matches!(s, PreparedScan::Individual(_)))
    );
    let rules = rsigma_parser::parse_sigma_yaml(RULES)?;
    let drafts = rsigma_antalya_runner::source::prepare_scan_events(
        &rules,
        &source,
        ScanWindow::with_session_history(0, 10_000_000, 10_000_000, -10_000_000)?,
    )?;
    assert!(
        plan_scans(drafts)?
            .iter()
            .all(|s| matches!(s, PreparedScan::Individual(_)))
    );
    Ok(())
}
