//! Source bounds must remain visible to Iceberg/Parquet range pruning.
use super::*;

#[test]
fn physical_scan_bounds_keep_native_timestamps_and_snapshot_parameters() -> Result<(), TestError> {
    let rules = parse_sigma_yaml(DETECTION)?;
    let manifest = SourceManifest::new(
        "events".into(),
        "dmz".into(),
        "host_group".into(),
        "event_id".into(),
        "ts".into(),
        vec![source("cold", true)?],
    )?;
    for window in [
        ScanWindow::new(-1_000_001, 1_000_001, 17)?,
        ScanWindow::new(i64::MIN + 1, i64::MIN + 3, 1)?,
        ScanWindow::new(i64::MAX - 2, i64::MAX, 1)?,
    ] {
        let query = prepare_scan(&rules, &manifest, window)?
            .pop()
            .ok_or(TestError::Missing)?;
        assert!(
            query
                .sql()
                .contains("`ts` >= fromUnixTimestamp64Micro({rsigma_scan_from:Int64})")
        );
        assert!(
            query
                .sql()
                .contains("`ts` <= fromUnixTimestamp64Micro({rsigma_as_of:Int64})")
        );
        assert_eq!(
            query
                .settings()
                .get("iceberg_snapshot_id")
                .map(String::as_str),
            Some("123")
        );
        assert!(
            query.parameters().get("rsigma_scan_from")
                == Some(&antalya_rs::Parameter::Int64(window.scan_from_micros()))
        );
        assert!(
            query.parameters().get("rsigma_as_of")
                == Some(&antalya_rs::Parameter::Int64(window.as_of_micros()))
        );
        let saved = query.source_manifest().ok_or(TestError::Missing)?;
        let (restored, saved_window) = SourceManifest::restore(saved)?;
        let replay = prepare_scan(&rules, &restored, saved_window)?
            .pop()
            .ok_or(TestError::Missing)?;
        assert_eq!(query.sql(), replay.sql());
        assert_eq!(query.source_id(), replay.source_id());
    }
    Ok(())
}
