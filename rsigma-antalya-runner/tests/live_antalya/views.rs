//! Qualifies generated DDL and explicit revision cutover, not a deployed manager.
#![forbid(unsafe_code)]
use super::*;

const RULE_ID: &str = "00000000-0000-0000-0000-000000000042";
const VIEW: &str = "sigma_00000000_0000_0000_0000_000000000042";

fn convert(source: &str, revision: u8, format: &str) -> TestResult<String> {
    let second = match revision {
        1 => "b",
        2 => "c",
        _ => return Err(TestError::Fixture),
    };
    let yaml = format!(
        "title: View lifecycle\nid: {RULE_ID}\nlevel: high\nlogsource: {{category: test}}\ndetection:\n  first: {{E: a}}\n  second: {{E: {second}}}\n  condition: [first, second]\n"
    );
    let mut backend = ClickHouseBackend::new();
    backend.database = Some(source.into());
    backend.table = "events".into();
    let collection = rsigma_parser::parse_sigma_yaml(&yaml)?;
    if !collection.diagnostics.is_empty() {
        return Err(TestError::Fixture);
    }
    let mut output = rsigma_convert::convert_collection(&backend, &collection, &[], format)?;
    if let Some((_, error)) = output.errors.pop() {
        return Err(error.into());
    }
    if output.queries.iter().any(|rule| !rule.warnings.is_empty()) {
        return Err(TestError::Fixture);
    }
    let mut queries = output.queries.into_iter().flat_map(|rule| rule.queries);
    let query = queries.next().ok_or(TestError::Fixture)?;
    if queries.next().is_some() {
        return Err(TestError::Fixture);
    }
    Ok(query)
}

async fn command(client: &AntalyaClient, database: &str, sql: String) -> TestResult {
    assert_eq!(
        client
            .execute_command(query(sql)?.database(database)?)
            .await?
            .outcome,
        Outcome::Succeeded
    );
    Ok(())
}

async fn ids(
    client: &AntalyaClient,
    database: &str,
    materialized: bool,
) -> TestResult<Vec<String>> {
    let projection = if materialized {
        "concat(toString(id), '/', sigma_rule_id, '/', sigma_rule_level)"
    } else {
        "toString(id)"
    };
    let sql = format!("SELECT {projection} AS value FROM {VIEW} ORDER BY id");
    let mut execution = client.fetch_arrow(query(sql)?.database(database)?).await?;
    let mut values = Vec::new();
    while let Some(batch) = execution.next_batch().await? {
        let column = batch
            .column_by_name("value")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or(TestError::Fixture)?;
        for value in column.iter() {
            if values.len() == 16 {
                return Err(TestError::Fixture);
            }
            values.push(value.ok_or(TestError::Fixture)?.to_owned());
        }
    }
    assert_eq!(execution.outcome(), Outcome::Succeeded);
    Ok(values)
}

fn hits(ids: &[u64]) -> Vec<String> {
    ids.iter()
        .map(|id| format!("{id}/{RULE_ID}/high"))
        .collect()
}

pub(super) async fn qualify() -> TestResult {
    let endpoint = Endpoint::parse(&std::env::var("ANTALYA_TEST_URL")?)?;
    let client = AntalyaClient::new(
        Config::new(
            endpoint,
            Credentials::bearer(&std::env::var("ANTALYA_TEST_TOKEN")?)?,
        )
        .timeout(Duration::from_secs(20)),
    )?;
    let source = format!("rsigma_views_{}", uuid::Uuid::new_v4().simple());
    let ordinary = format!("{source}_ordinary");
    let first = format!("{source}_r1");
    let second = format!("{source}_r2");
    for database in [&source, &ordinary, &first, &second] {
        command(&client, "default", format!("CREATE DATABASE {database}")).await?;
    }
    command(
        &client,
        &source,
        "CREATE TABLE events (id UInt64, E String) ENGINE=MergeTree ORDER BY id".into(),
    )
    .await?;
    command(
        &client,
        &source,
        "INSERT INTO events VALUES (0,'a'),(1,'b'),(2,'none')".into(),
    )
    .await?;

    // Both Sigma conditions survive; a normal view sees preexisting rows.
    command(&client, &ordinary, convert(&source, 1, "view")?).await?;
    assert_eq!(ids(&client, &ordinary, false).await?, ["0", "1"]);
    command(&client, &ordinary, convert(&source, 2, "view")?).await?;
    command(
        &client,
        &source,
        "INSERT INTO events VALUES (3,'c'),(4,'b')".into(),
    )
    .await?;
    assert_eq!(ids(&client, &ordinary, false).await?, ["0", "3"]);

    // Materialized views receive future inserted blocks only.
    command(&client, &first, convert(&source, 1, "materialized_view")?).await?;
    assert!(ids(&client, &first, true).await?.is_empty());
    command(
        &client,
        &source,
        "INSERT INTO events VALUES (5,'a'),(6,'b'),(7,'c')".into(),
    )
    .await?;
    assert_eq!(ids(&client, &first, true).await?, hits(&[5, 6]));

    // IF NOT EXISTS cannot update a deployed rule. Make that limitation visible.
    command(&client, &first, convert(&source, 2, "materialized_view")?).await?;
    command(&client, &source, "INSERT INTO events VALUES (8,'b')".into()).await?;
    assert_eq!(ids(&client, &first, true).await?, hits(&[5, 6, 8]));

    // The host chooses a distinct database for each revision and an explicit
    // insertion boundary. Stable logical rule metadata remains unchanged.
    command(&client, &second, convert(&source, 2, "materialized_view")?).await?;
    assert!(ids(&client, &second, true).await?.is_empty());
    command(
        &client,
        &source,
        "INSERT INTO events VALUES (9,'a'),(10,'c'),(11,'b')".into(),
    )
    .await?;
    assert_eq!(ids(&client, &first, true).await?, hits(&[5, 6, 8, 9, 11]));
    assert_eq!(ids(&client, &second, true).await?, hits(&[9, 10]));

    // History is scanned explicitly and disjoint from new insertions. This
    // deterministic fixture does not claim atomic cutover under concurrent writes.
    let historical = convert(&source, 2, "default")?;
    command(
        &client,
        &second,
        format!("INSERT INTO {VIEW} SELECT '{RULE_ID}' AS sigma_rule_id, 'View lifecycle' AS sigma_rule_title, 'high' AS sigma_rule_level, id, E FROM ({historical}) WHERE id < 9"),
    )
    .await?;
    assert_eq!(
        ids(&client, &second, true).await?,
        hits(&[0, 3, 5, 7, 9, 10])
    );
    command(&client, &first, format!("DROP VIEW {VIEW}")).await?;
    command(
        &client,
        &source,
        "INSERT INTO events VALUES (12,'c')".into(),
    )
    .await?;
    assert_eq!(
        ids(&client, &second, true).await?,
        hits(&[0, 3, 5, 7, 9, 10, 12])
    );

    for database in [&first, &second, &ordinary, &source] {
        command(&client, "default", format!("DROP DATABASE {database} SYNC")).await?;
    }
    Ok(())
}
