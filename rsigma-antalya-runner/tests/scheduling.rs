#![deny(clippy::unwrap_used, clippy::expect_used)]
use rsigma_antalya_runner::scheduler::{Schedule, ScheduleError};
use rsigma_parser::parse_sigma_yaml;

#[derive(Debug, thiserror::Error)]
enum TestError {
    #[error(transparent)]
    Schedule(#[from] ScheduleError),
    #[error(transparent)]
    Parse(#[from] rsigma_parser::SigmaParserError),
    #[error("missing planned interval")]
    Missing,
}
const RULE: &str = "title: selected\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nname: selected\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}";

#[test]
fn allowed_lateness_delays_finalization_without_skipping_intervals() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(RULE)?;
    let schedule = Schedule::new(0, 10, 5, 2, &rules)?;
    assert!(schedule.due(0, 14)?.next().is_none());
    let mut page = schedule.due(0, 35)?;
    let a = page.next().ok_or(TestError::Missing)??;
    let b = page.next().ok_or(TestError::Missing)??;
    assert_eq!((a.window().from_micros(), a.window().to_micros()), (0, 10));
    assert_eq!((b.window().from_micros(), b.window().to_micros()), (10, 20));
    assert!(page.next().is_none());
    assert_eq!(page.unplanned_range(), Some((20, 30)));
    // Only a durable committed cursor may move the next planning start.
    let retry = schedule.due(10, 35)?.next().ok_or(TestError::Missing)??;
    assert_eq!(retry.window().from_micros(), 10);
    assert!(
        schedule.due(30, 20)?.next().is_none(),
        "clock rollback must not rewind progress"
    );
    Ok(())
}

#[test]
fn replay_preserves_every_original_evaluation_endpoint_and_history() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(&format!(
        "{RULE}\n---\ntitle: count\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  condition: {{gte: 2}}"
    ))?;
    let schedule = Schedule::new(0, 1_000_000, 2_000_000, 2, &rules)?;
    let mut page = schedule.backfill(0, 3_000_000, 3_000_000)?;
    for expected in [999_999, 1_999_999] {
        let interval = page.next().ok_or(TestError::Missing)??;
        assert_eq!(interval.window().as_of_micros(), expected);
        assert_eq!(interval.window().scan_from_micros(), expected - 1_999_999);
        assert!(interval.is_backfill());
    }
    assert!(page.next().is_none());
    assert_eq!(page.unplanned_range(), Some((2_000_000, 3_000_000)));
    assert!(matches!(
        schedule.backfill(0, 4_000_000, 3_000_000),
        Err(ScheduleError::UncommittedReplay)
    ));
    Ok(())
}

#[test]
fn grid_and_arithmetic_failures_are_typed_and_do_not_allocate_backlogs() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(RULE)?;
    assert!(matches!(
        Schedule::new(0, 0, 0, 1, &rules),
        Err(ScheduleError::InvalidPolicy)
    ));
    assert!(matches!(
        Schedule::new(0, 1, -1, 1, &rules),
        Err(ScheduleError::InvalidPolicy)
    ));
    assert!(matches!(
        Schedule::new(0, 1, 0, 1025, &rules),
        Err(ScheduleError::InvalidPolicy)
    ));
    let schedule = Schedule::new(-10, 2, 0, 1, &rules)?;
    assert!(matches!(schedule.due(-9, 0), Err(ScheduleError::Unaligned)));
    let first = schedule.due(-10, 0)?.next().ok_or(TestError::Missing)??;
    assert_eq!(first.window().as_of_micros(), -9);
    let huge = Schedule::new(i64::MIN, 1, 0, 2, &rules)?;
    let mut backlog = huge.due(i64::MIN, i64::MAX)?;
    assert_eq!(backlog.by_ref().count(), 2);
    assert_eq!(backlog.unplanned_range(), Some((i64::MIN + 2, i64::MAX)));
    assert!(
        std::mem::size_of_val(&backlog) <= 128,
        "planner carries no interval collection"
    );
    assert!(matches!(
        Schedule::new(0, 1, 1, 1, &rules)?.due(0, i64::MIN),
        Err(ScheduleError::Bounds)
    ));
    Ok(())
}

#[test]
fn tumbling_schedule_aligns_to_complete_epoch_buckets() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(&format!(
        "{RULE}\n---\ntitle: count\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  window: tumbling\n  condition: {{gte: 2}}"
    ))?;
    assert!(matches!(
        Schedule::new(0, 500_000, 0, 1, &rules),
        Err(ScheduleError::PartialBucket)
    ));
    assert!(matches!(
        Schedule::new(1, 1_000_000, 0, 1, &rules),
        Err(ScheduleError::PartialBucket)
    ));
    let interval = Schedule::new(0, 2_000_000, 0, 1, &rules)?
        .due(0, 2_000_000)?
        .next()
        .ok_or(TestError::Missing)??;
    assert_eq!(interval.window().to_micros(), 2_000_000);
    Ok(())
}

#[test]
fn invalid_history_poisoning_and_duration_overflow_are_explicit() -> Result<(), TestError> {
    let mut rules = parse_sigma_yaml(&format!(
        "{RULE}\n---\ntitle: count\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation:\n  type: event_count\n  rules: [selected]\n  timespan: 1s\n  condition: {{gte: 2}}"
    ))?;
    let schedule = Schedule::new(i64::MIN, 1, 0, 2, &rules)?;
    let mut page = schedule.due(i64::MIN, i64::MIN + 2)?;
    assert!(matches!(
        page.next(),
        Some(Err(ScheduleError::Source(
            rsigma_antalya_runner::source::SourceError::Bounds
        )))
    ));
    assert!(page.next().is_none());
    assert_eq!(page.unplanned_range(), Some((i64::MIN, i64::MIN + 2)));
    rules
        .correlations
        .first_mut()
        .ok_or(TestError::Missing)?
        .timespan
        .seconds = u64::MAX;
    assert!(matches!(
        Schedule::new(0, 1, 0, 1, &rules),
        Err(ScheduleError::Bounds)
    ));
    Ok(())
}

#[test]
fn session_history_is_explicit_stable_across_intervals_and_replay() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(&format!(
        "{RULE}\n---\ntitle: session\nid: fefb414c-fd05-45ab-9008-71fd0530f12a\ncorrelation: {{type: event_count, rules: [selected], timespan: 10s, window: session, gap: 3s, condition: {{gte: 2}}}}"
    ))?;
    assert!(matches!(
        Schedule::new(20_000_000, 5_000_000, 2_000_000, 10, &rules),
        Err(ScheduleError::Session)
    ));
    let schedule = Schedule::with_session_history(20_000_000, 5_000_000, 2_000_000, 10, &rules, 0)?;
    assert!(schedule.due(20_000_000, 26_999_999)?.next().is_none());
    let planned = schedule
        .due(20_000_000, 32_000_000)?
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(planned.len(), 2);
    for interval in &planned {
        assert_eq!(interval.window().scan_from_micros(), 0);
    }
    let replay = schedule
        .backfill(20_000_000, 30_000_000, 30_000_000)?
        .collect::<Result<Vec<_>, _>>()?;
    for (a, b) in planned.iter().zip(&replay) {
        assert!(a.window() == b.window());
    }
    assert!(
        Schedule::with_session_history(20_000_000, 5_000_000, 0, 10, &rules, 20_000_001).is_err()
    );
    assert!(
        Schedule::with_session_history(20_000_000, 5_000_000, 0, 10, &rules, 19_000_000).is_err()
    );
    Ok(())
}

#[test]
fn forward_and_replay_bind_the_same_exact_nanosecond_window() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(RULE)?;
    let schedule = Schedule::new(-1, 1, 0, 3, &rules)?;
    let forward = schedule
        .due_nanos(-1000, 123)?
        .next()
        .ok_or(TestError::Missing)??;
    let replay = schedule
        .backfill_nanos(-1000, 0, 0)?
        .next()
        .ok_or(TestError::Missing)??;
    assert!(forward.window().is_nanoseconds());
    assert_eq!(forward.window().as_of_ticks(), -1);
    assert!(forward.window() == replay.window());
    assert!(replay.is_backfill());
    assert!(matches!(
        schedule.backfill_nanos(-999, 0, 0),
        Err(ScheduleError::Unaligned)
    ));
    Ok(())
}
