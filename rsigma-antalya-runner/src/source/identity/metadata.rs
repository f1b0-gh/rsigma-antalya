//! Additional qualification of the bounded REST observation after ReadPin checks.
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Observation<'a> {
    metadata_location: String,
    #[serde(borrow)]
    metadata: &'a serde_json::value::RawValue,
}
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Metadata {
    current_snapshot_id: Option<i64>,
    current_schema_id: Option<i32>,
    #[serde(default)]
    schemas: Vec<Schema>,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
}
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Snapshot {
    snapshot_id: i64,
    schema_id: Option<i32>,
    summary: Option<Summary>,
}
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Summary {
    total_records: Option<String>,
    total_delete_files: Option<String>,
    total_position_deletes: Option<String>,
    total_equality_deletes: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
struct Schema {
    schema_id: i32,
    fields: Vec<Field>,
}
#[derive(Deserialize)]
struct Field {
    id: i32,
    name: String,
    required: bool,
    #[serde(rename = "type")]
    kind: serde_json::Value,
}

fn unique<T>(mut items: impl Iterator<Item = T>) -> Option<T> {
    let item = items.next()?;
    items.next().is_none().then_some(item)
}

pub(super) fn qualified_metadata<'a>(
    bytes: &'a [u8],
    location: &str,
    snapshot_id: i64,
    id: &str,
    records: u64,
) -> Result<Option<&'a str>, serde_json::Error> {
    let observed: Observation = serde_json::from_slice(bytes)?;
    let raw = observed.metadata.get();
    let metadata: Metadata = serde_json::from_str(raw)?;
    if observed.metadata_location != location || metadata.current_snapshot_id != Some(snapshot_id) {
        return Ok(None);
    }
    let Some(snapshot) = unique(
        metadata
            .snapshots
            .iter()
            .filter(|s| s.snapshot_id == snapshot_id),
    ) else {
        return Ok(None);
    };
    let Some(summary) = &snapshot.summary else {
        return Ok(None);
    };
    if summary
        .total_records
        .as_deref()
        .and_then(|n| n.parse::<u64>().ok())
        != Some(records)
        || summary.total_delete_files.as_deref() != Some("0")
        || summary.total_position_deletes.as_deref() != Some("0")
        || summary.total_equality_deletes.as_deref() != Some("0")
        || metadata.current_schema_id != snapshot.schema_id
    {
        return Ok(None);
    }
    let Some(schema) = unique(
        metadata
            .schemas
            .iter()
            .filter(|s| Some(s.schema_id) == snapshot.schema_id),
    ) else {
        return Ok(None);
    };
    Ok(
        unique(schema.fields.iter().filter(|field| field.name == id))
            .is_some_and(|field| {
                field.required
                    && field.kind.as_str() == Some("string")
                    && field.id > 0
                    && schema
                        .fields
                        .iter()
                        .filter(|other| other.id == field.id)
                        .count()
                        == 1
            })
            .then_some(raw),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn observation() -> Value {
        json!({
            "metadata-location": "s3://bucket/events/metadata/m.json",
            "metadata": {
                "current-snapshot-id": 17,
                "current-schema-id": 3,
                "schemas": [{"schema-id": 3, "fields": [
                    {"id": 1, "name": "event_id", "type": "string", "required": true}
                ]}],
                "snapshots": [{"snapshot-id": 17, "schema-id": 3, "summary": {
                    "total-delete-files": "0", "total-position-deletes": "0",
                    "total-equality-deletes": "0", "total-records": "10"
                }}]
            }
        })
    }

    fn qualifies(value: &Value) -> Result<bool, serde_json::Error> {
        Ok(qualified_metadata(
            &serde_json::to_vec(value)?,
            "s3://bucket/events/metadata/m.json",
            17,
            "event_id",
            10,
        )?
        .is_some())
    }

    #[test]
    fn absent_delete_evidence_and_ambiguous_schema_decline() -> Result<(), serde_json::Error> {
        let mut absent = observation();
        if let Some(summary) = absent["metadata"]["snapshots"][0]["summary"].as_object_mut() {
            summary.remove("total-delete-files");
        }
        assert!(!qualifies(&absent)?);
        let mut ambiguous = observation();
        let schema = ambiguous["metadata"]["schemas"][0].clone();
        ambiguous["metadata"]["schemas"] = json!([schema, schema]);
        assert!(!qualifies(&ambiguous)?);
        let mut ambiguous = observation();
        let field = ambiguous["metadata"]["schemas"][0]["fields"][0].clone();
        ambiguous["metadata"]["schemas"][0]["fields"] = json!([field, field]);
        assert!(!qualifies(&ambiguous)?);
        Ok(())
    }

    #[test]
    fn requires_exact_snapshot_schema_delete_totals_and_inventory() -> Result<(), serde_json::Error>
    {
        assert!(qualifies(&observation())?);
        for (pointer, changed) in [
            (
                "/metadata-location",
                json!("s3://bucket/events/metadata/other.json"),
            ),
            ("/metadata/current-snapshot-id", json!(18)),
            ("/metadata/current-schema-id", json!(4)),
            ("/metadata/snapshots/0/schema-id", Value::Null),
            ("/metadata/snapshots/0/summary/total-records", json!("9")),
            (
                "/metadata/snapshots/0/summary/total-delete-files",
                json!("1"),
            ),
            (
                "/metadata/snapshots/0/summary/total-position-deletes",
                Value::Null,
            ),
            (
                "/metadata/snapshots/0/summary/total-equality-deletes",
                json!("4"),
            ),
            ("/metadata/schemas/0/fields/0/type", json!("uuid")),
            ("/metadata/schemas/0/fields/0/required", json!(false)),
            ("/metadata/schemas/0/fields/0/name", json!("other_id")),
        ] {
            let mut observed = observation();
            assert!(
                observed
                    .pointer_mut(pointer)
                    .map(|v| *v = changed)
                    .is_some()
            );
            assert!(!qualifies(&observed)?, "{pointer}");
        }
        Ok(())
    }
}
