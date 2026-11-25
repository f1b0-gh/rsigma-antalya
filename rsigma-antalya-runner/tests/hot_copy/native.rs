use super::*;
use rsigma_antalya_runner::source::ecspect::{Projection, native::MetadataColumns};

#[test]
fn native_hot_copy_restoration_binds_original_schema_and_projection() -> Result<(), TestError> {
    let descriptor = include_bytes!("../fixtures/ecspect-native/descriptor.json");
    let columns: Vec<(String, String)> =
        serde_json::from_slice(include_bytes!("../fixtures/ecspect-native/columns.json"))?;
    let selected = Projection::compile_native(
        descriptor,
        Sha256::digest(descriptor).into(),
        "ecspect-native-typed-v1",
        &columns,
        MetadataColumns {
            tenant: "host_tenant",
            event_id: "host_event_id",
            timestamp: "host_time",
        },
        "payload",
    )?;
    let input = HotCopyInput::projected(
        "fixture".into(),
        "native".into(),
        Uuid::from_u128(7),
        columns,
        "fixture".into(),
        &selected,
        "sdk:original".into(),
    )?;
    let deployment = deployment("dmz")?;
    let run = Uuid::from_u128(9);
    let plan = HotCopyPlan::new(
        &deployment,
        run,
        ScanWindow::new(0, 10, 0)?,
        "http://127.0.0.1:8123",
        input,
    )?;
    let bytes = plan.encode()?;
    let saved: serde_json::Value = serde_json::from_slice(&bytes)?;
    assert_eq!(saved["version"], 4);
    let restored = HotCopyPlan::restore(&bytes, Sha256::digest(&bytes).into(), &deployment, run)?;
    assert!(matches!(
        restored.copy_sql(),
        Err(HotCopyError::ProjectionRequired)
    ));
    assert_eq!(
        restored.copy_sql_projected(&selected)?,
        plan.copy_sql_projected(&selected)?
    );
    let mut drift = saved.clone();
    let entries = drift["input"]["columns"]
        .as_array_mut()
        .ok_or(TestError::Fixture)?;
    for entry in entries {
        if entry[0] == "process" {
            entry[1] = serde_json::json!("Tuple(state Int32,value String)");
        }
    }
    let encoded = serde_json::to_vec(&drift)?;
    let restored =
        HotCopyPlan::restore(&encoded, Sha256::digest(&encoded).into(), &deployment, run)?;
    assert!(matches!(
        restored.copy_sql_projected(&selected),
        Err(HotCopyError::Source(SourceError::ChangedSource))
    ));
    let mut old = saved;
    old["version"] = serde_json::json!(2);
    let encoded = serde_json::to_vec(&old)?;
    assert!(
        HotCopyPlan::restore(&encoded, Sha256::digest(&encoded).into(), &deployment, run).is_err()
    );
    Ok(())
}

pub(super) async fn verify_native_rows(
    client: &antalya_rs::AntalyaClient,
    endpoint: &antalya_rs::Endpoint,
    grant: antalya_rs::AuthorizationContext,
    database: &str,
    table: &str,
) -> Result<(), TestError> {
    use antalya_rs::{AuthorizedRequest, Format, Outcome, Query};
    use arrow_array::StringArray;
    let request = AuthorizedRequest::new(
        Query::new(
            format!(
                "SELECT tenant,event_id,toString(toUnixTimestamp64Micro(ts)) AS micros,payload FROM {database}.{table} ORDER BY event_id"
            ),
            Uuid::new_v4().to_string(),
        )?,
        endpoint.clone(),
        Format::ArrowStream,
        grant,
    )?;
    let mut read = client.fetch_authorized_arrow(request).await?;
    let mut actual = Vec::new();
    while let Some(batch) = read.next_batch().await? {
        let arrays = ["tenant", "event_id", "micros", "payload"].map(|name| {
            batch
                .column_by_name(name)
                .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        });
        for row in 0..batch.num_rows() {
            let mut values = Vec::new();
            for array in arrays {
                let array = array.ok_or(TestError::Fixture)?;
                let value = array.iter().nth(row).flatten().ok_or(TestError::Fixture)?;
                values.push(value.to_owned());
            }
            actual.push(values);
        }
    }
    assert_eq!(read.outcome(), Outcome::Succeeded);
    let contract = rsigma_data::Contract::from_json(include_bytes!(
        "../fixtures/ecspect-native/contract.json"
    ))?;
    let mut expected = Vec::new();
    for (raw, (id, micros)) in include_str!("../fixtures/ecspect-native/events.jsonl")
        .lines()
        .zip([
            ("70:30", "1000000"),
            ("70:31", "2000000"),
            ("70:32", "3000000"),
            ("70:33", "4000000"),
        ])
    {
        let mut row = contract.native_row(&contract.project_json(raw.as_bytes())?)?;
        row.sort_all_objects();
        expected.push(vec![
            "a".into(),
            id.into(),
            micros.into(),
            serde_json::to_string(&row["payload"])?,
        ]);
    }
    assert_eq!(expected.len(), 4);
    assert_eq!(actual, expected);
    Ok(())
}
