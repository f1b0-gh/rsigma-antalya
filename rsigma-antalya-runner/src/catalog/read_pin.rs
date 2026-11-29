//! Immutable host-owned Iceberg read table using an explicit metadata object.
//!
//! The named collection must map to `table_location()` using the same trusted
//! object store. The host retains that immutable collection, metadata object,
//! physical table and snapshot for the run, and controls all DDL/collection writes.
//! A pin is a configuration record, never an authorization grant. Every attempt
//! still checks the authenticated catalogue and the physical table definition.
use super::{CatalogError, validate_snapshot};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const MAX_PIN: usize = 8192;

#[derive(Clone, PartialEq, Eq)]
pub struct ReadPin(Record);
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    database: String,
    table: String,
    collection: String,
    physical_uuid: Uuid,
    source_uuid: Uuid,
    snapshot: i64,
    location: String,
    metadata_location: String,
}
#[derive(Deserialize)]
struct Observation {
    #[serde(rename = "metadata-location")]
    location: String,
    metadata: Table,
}
#[derive(Deserialize)]
struct Table {
    location: String,
    #[serde(rename = "metadata-log", default)]
    log: Vec<LogEntry>,
}
#[derive(Deserialize)]
struct LogEntry {
    #[serde(rename = "metadata-file")]
    file: String,
}
impl ReadPin {
    /// Prepare from a fresh host-authenticated REST observation after selecting
    /// and retaining the snapshot. No SQL or network request is executed here.
    pub fn from_observation(
        database: &str,
        table: &str,
        collection: &str,
        bytes: &[u8],
        source_uuid: Uuid,
        snapshot: i64,
    ) -> Result<Self, CatalogError> {
        for name in [database, table, collection] {
            identifier(name)?;
        }
        validate_snapshot(bytes, source_uuid, snapshot)?;
        let observed = observation(bytes)?;
        let pin = Self(Record {
            version: 1,
            database: database.into(),
            table: table.into(),
            collection: collection.into(),
            physical_uuid: Uuid::new_v4(),
            source_uuid,
            snapshot,
            location: observed.metadata.location,
            metadata_location: observed.location,
        });
        pin.check()?;
        Ok(pin)
    }
    fn check(&self) -> Result<(), CatalogError> {
        if self.0.version != 1
            || self.0.physical_uuid.is_nil()
            || self.0.source_uuid.is_nil()
            || self.0.snapshot <= 0
        {
            return Err(CatalogError::ReadPin);
        }
        for name in [&self.0.database, &self.0.table, &self.0.collection] {
            identifier(name)?;
        }
        // Deliberately narrow, unencoded S3 paths: no traversal, userinfo,
        // query strings, fragments, Unicode confusables or SQL quoting.
        for path in [&self.0.location, &self.0.metadata_location] {
            let suffix = path.strip_prefix("s3://").ok_or(CatalogError::ReadPin)?;
            if path.len() > 2048
                || !suffix.contains('/')
                || suffix.split('/').any(|part| {
                    part.is_empty()
                        || part == "."
                        || part == ".."
                        || !part
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
                })
            {
                return Err(CatalogError::ReadPin);
            }
        }
        self.relative_metadata()?;
        Ok(())
    }
    fn relative_metadata(&self) -> Result<&str, CatalogError> {
        self.0
            .metadata_location
            .strip_prefix(&self.0.location)
            .and_then(|s| s.strip_prefix('/'))
            .filter(|s| s.starts_with("metadata/") && s.ends_with(".json") && s.len() > 14)
            .ok_or(CatalogError::ReadPin)
    }
    pub fn snapshot_id(&self) -> i64 {
        self.0.snapshot
    }
    pub fn verify_physical(
        &self,
        uuid: &str,
        engine: &str,
        definition: &str,
    ) -> Result<(), CatalogError> {
        if uuid != self.0.physical_uuid.to_string()
            || engine != "IcebergS3"
            || definition != self.engine_definition()
        {
            return Err(CatalogError::ReadPin);
        }
        Ok(())
    }
    pub fn table_location(&self) -> &str {
        &self.0.location
    }
    pub(crate) fn metadata_location(&self) -> &str {
        &self.0.metadata_location
    }
    pub fn table_uuid(&self) -> Uuid {
        self.0.physical_uuid
    }
    pub(crate) fn matches_route(&self, database: &str, table: &str) -> bool {
        self.0.database == database && self.0.table == table
    }
    /// Canonical engine definition on the qualified pinned Antalya build.
    /// Other renderings fail closed; requalify this contract before an upgrade.
    pub fn engine_definition(&self) -> String {
        // Private fields are validated before any instance can be returned.
        let relative = &self.0.metadata_location[self.0.location.len() + 1..];
        format!(
            "IcebergS3({}, format = 'Parquet') SETTINGS iceberg_metadata_file_path = '{}'",
            self.0.collection, relative
        )
    }
    /// Host-administered DDL; the runner never creates tables automatically.
    pub fn create_table_sql(&self) -> String {
        format!(
            "CREATE TABLE `{}`.`{}` UUID '{}' ENGINE = {}",
            self.0.database,
            self.0.table,
            self.0.physical_uuid,
            self.engine_definition()
        )
    }
    pub fn to_json(&self) -> Result<Vec<u8>, CatalogError> {
        let bytes = serde_json::to_vec(&self.0)?;
        if bytes.len() > MAX_PIN {
            return Err(CatalogError::Limit);
        }
        Ok(bytes)
    }
    /// Restore only from the host's original accepted record. Serialization is
    /// not authentication. Restoring does not refresh or recreate the read table.
    pub fn restore(bytes: &[u8]) -> Result<Self, CatalogError> {
        if bytes.len() > MAX_PIN {
            return Err(CatalogError::Limit);
        }
        let pin = Self(serde_json::from_slice(bytes)?);
        pin.check()?;
        Ok(pin)
    }
    /// Fresh catalogue/source check; allows a later head only while the original
    /// metadata pointer remains in the catalogue history and snapshot is retained.
    pub fn verify_observation(
        &self,
        bytes: &[u8],
        source_uuid: Uuid,
        snapshot: i64,
    ) -> Result<(), CatalogError> {
        if self.0.source_uuid != source_uuid || self.0.snapshot != snapshot {
            return Err(CatalogError::ReadPin);
        }
        validate_snapshot(bytes, source_uuid, snapshot)?;
        let observed = observation(bytes)?;
        if observed.metadata.location != self.0.location
            || (observed.location != self.0.metadata_location
                && !observed
                    .metadata
                    .log
                    .iter()
                    .any(|e| e.file == self.0.metadata_location))
        {
            return Err(CatalogError::ReadPin);
        }
        Ok(())
    }
}
fn identifier(name: &str) -> Result<(), CatalogError> {
    if name.is_empty()
        || name.len() > 128
        || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        || name.as_bytes().first().is_some_and(u8::is_ascii_digit)
    {
        return Err(CatalogError::ReadPin);
    }
    Ok(())
}
fn observation(bytes: &[u8]) -> Result<Observation, CatalogError> {
    // Called after bounded validate_snapshot, including from public methods.
    let result: Observation = serde_json::from_slice(bytes)?;
    if result.metadata.log.len() > 1024 {
        return Err(CatalogError::Limit);
    }
    Ok(result)
}
