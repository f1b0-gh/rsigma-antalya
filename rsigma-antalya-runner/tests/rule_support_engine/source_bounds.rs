use super::*;

fn manifest(ty: &str) -> Result<SourceManifest, TestError> {
    Ok(SourceManifest::new(
        "events".into(),
        "a".into(),
        "tenant".into(),
        "id".into(),
        "ts".into(),
        vec![SourceSpec::new(
            "fixture".into(),
            "events".into(),
            SourceVersion::SealedHot {
                table_uuid: uuid::Uuid::from_u128(1),
            },
            [
                ("id", "String"),
                ("tenant", "String"),
                ("ts", ty),
                ("E", "String"),
            ]
            .into_iter()
            .map(|(n, t)| (n.into(), t.into()))
            .collect(),
        )?],
    )?)
}

#[test]
#[ignore = "requires pinned engine via RSIGMA_CLICKHOUSE_LOCAL"]
fn native_scan_bounds_preserve_signed_precision_timezone_and_extreme_windows()
-> Result<(), TestError> {
    let rules = rsigma_parser::parse_sigma_yaml(
        "title: bounds\nid: 11111111-1111-4111-8111-111111111111\nlogsource: {category: test}\ndetection: {sel: {E: a}, condition: sel}",
    )?;
    for ty in [
        "DateTime64(6,'UTC')",
        "DateTime64(6,'Europe/Paris')",
        "DateTime64(3,'UTC')",
        "DateTime64(0,'UTC')",
        "DateTime('UTC')",
    ] {
        let signed = ty.starts_with("DateTime64");
        let points: Vec<i64> = if signed {
            vec![-2_000_000, -1_000_000, 0, 1_000_000, 2_000_000]
        } else {
            vec![0, 1_000_000, 2_000_000, 3_000_000]
        };
        let values = points
            .iter()
            .enumerate()
            .map(|(i, t)| format!("('a','{i}',fromUnixTimestamp64Micro(toInt64({t})),'a')"))
            .collect::<Vec<_>>()
            .join(",");
        for (from, to) in [
            (-1_000_001, 1_000_001),
            (-1_000_000, 1_000_000),
            (-999_999, 1_000_000),
            (0, 1),
            (i64::MIN + 1, i64::MIN + 3),
            (i64::MAX - 2, i64::MAX),
        ] {
            let window = ScanWindow::new(from, to, 0)?;
            let query = prepare_scan(&rules, &manifest(ty)?, window)?
                .pop()
                .ok_or(TestError::Missing("bounds query"))?;
            // Match the typed HTTP parameter contract when using the CLI fixture.
            let sql = query
                .sql()
                .replace("{rsigma_tenant:String}", "'a'")
                .replace("{rsigma_scan_from:Int64}", &format!("toInt64('{from}')"))
                .replace("{rsigma_as_of:Int64}", &format!("toInt64('{}')", to - 1));
            let statement = format!(
                "CREATE DATABASE fixture;CREATE TABLE fixture.events(tenant String,id String,ts {ty},E String) ENGINE=Memory;INSERT INTO fixture.events VALUES {values};{}SELECT id FROM ({sql}) ORDER BY id FORMAT TSV;",
                settings(&query)?
            );
            let expected = points
                .iter()
                .enumerate()
                .filter(|(_, t)| **t >= from && **t < to)
                .map(|(i, _)| format!("{i}\n"))
                .collect::<String>();
            assert_eq!(execute(&statement)?, expected, "{ty}: [{from},{to})");
        }
    }
    Ok(())
}
