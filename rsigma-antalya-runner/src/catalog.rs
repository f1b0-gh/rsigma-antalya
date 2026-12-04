//! Bounded REST catalog observations, separate
//! from Antalya's SQL transport.
//! Host configuration must bind each native database/table to its actual trusted
//! catalog route. An observation is neither authorization nor object immutability.
use reqwest::{
    Client, StatusCode,
    header::{HeaderValue, InvalidHeaderValue},
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet, TryReserveError},
    fmt,
    time::Duration,
};
use url::Url;

pub mod read_pin;
pub mod retention;

const MAX_DOCUMENT: usize = 262144;
const MAX_SNAPSHOTS: usize = 1024;

#[derive(thiserror::Error)]
pub enum CatalogError {
    #[error("pinned Iceberg read binding changed or is outside the supported profile")]
    ReadPin,
    #[error("catalog response buffer reservation failed")]
    Allocation(#[from] TryReserveError),
    #[error("invalid catalog configuration")]
    Configuration,
    #[error("catalog observation exceeds resource limits")]
    Limit,
    #[error("no host-approved catalog route for this source")]
    MissingBinding,
    #[error("catalog URL is invalid")]
    Url(#[from] url::ParseError),
    #[error("catalog authorization header is invalid")]
    Header(#[from] InvalidHeaderValue),
    #[error("catalog request failed")]
    Transport(#[from] reqwest::Error),
    #[error("catalog returned an unsuccessful status")]
    Status(StatusCode),
    #[error("catalog response cannot be decoded")]
    Json(#[from] serde_json::Error),
    #[error("catalog metadata is outside the supported profile")]
    Metadata,
    #[error("catalog table identity changed")]
    TableChanged,
    #[error("recorded Iceberg snapshot is unavailable")]
    SnapshotUnavailable,
    #[error("snapshot retention reference changed or has unsupported expiry")]
    ReferenceChanged,
    #[error("invalid catalog table UUID")]
    Uuid(#[from] uuid::Error),
}
impl fmt::Debug for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// Host-approved catalog route and read credentials. No Debug/Serialize:
/// credentials are not durable evidence and are supplied afresh after restart.
pub struct CatalogTarget {
    database: String,
    table: String,
    url: Url,
    authorization: HeaderValue,
    read_pin: Option<read_pin::ReadPin>,
}
impl CatalogTarget {
    /// Bind an immutable physical read table to this original catalogue route.
    /// The host restores the original pin and retains its objects/collection.
    pub fn with_read_pin(mut self, pin: read_pin::ReadPin) -> Result<Self, CatalogError> {
        if !pin.matches_route(&self.database, &self.table) {
            return Err(CatalogError::ReadPin);
        }
        self.read_pin = Some(pin);
        Ok(self)
    }

    pub fn new(
        database: &str,
        table: &str,
        metadata_url: &str,
        bearer: &str,
    ) -> Result<Self, CatalogError> {
        if database.len() > 128
            || table.len() > 128
            || metadata_url.len() > 4096
            || bearer.len() > 4096
        {
            return Err(CatalogError::Limit);
        }
        if [database, table, bearer]
            .iter()
            .any(|v| v.trim().is_empty() || v.chars().any(char::is_control))
        {
            return Err(CatalogError::Configuration);
        }
        let url = catalog_url(metadata_url)?;
        let mut authorization = HeaderValue::from_str(&format!("Bearer {bearer}"))?;
        authorization.set_sensitive(true);
        Ok(Self {
            database: database.into(),
            table: table.into(),
            url,
            authorization,
            read_pin: None,
        })
    }
}

fn catalog_url(value: &str) -> Result<Url, CatalogError> {
    if value.len() > 4096 {
        return Err(CatalogError::Limit);
    }
    let url = Url::parse(value)?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(CatalogError::Configuration);
    }
    Ok(url)
}

/// Immutable routes owned by one runner. Metadata calls are owner-driven and
/// do not spawn background work. No redirects, proxy inheritance, credential-bearing
/// URLs or automatic retries.
pub struct Catalogs {
    client: Client,
    targets: Vec<CatalogTarget>,
}
impl Catalogs {
    pub fn new(targets: Vec<CatalogTarget>) -> Result<Self, CatalogError> {
        if targets.is_empty() || targets.len() > 16 {
            return Err(CatalogError::Limit);
        }
        let mut unique = BTreeSet::new();
        for target in &targets {
            if !unique.insert((&target.database, &target.table)) {
                return Err(CatalogError::Configuration);
            }
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .referer(false)
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(3))
            .pool_max_idle_per_host(1)
            .pool_idle_timeout(Duration::from_secs(2))
            .build()?;
        Ok(Self { client, targets })
    }
    /// Observe the configured route and verify table identity/snapshot retention.
    /// This is a bounded observation; it does not acquire a retention lease.
    pub async fn verify_source(
        &self,
        database: &str,
        table: &str,
        uuid: uuid::Uuid,
        snapshot: i64,
    ) -> Result<(), CatalogError> {
        let target = self.target(database, table)?;
        let bytes = self.observe(target).await?;
        match &target.read_pin {
            Some(pin) => pin.verify_observation(&bytes, uuid, snapshot),
            None => validate_snapshot(&bytes, uuid, snapshot),
        }
    }
    /// Select the current snapshot only for a new logical acquisition. None is
    /// a verified empty table, never an observation failure. Persist the result
    /// before acquisition; retries must restore it rather than call this again.
    pub async fn current_snapshot(
        &self,
        database: &str,
        table: &str,
        uuid: uuid::Uuid,
    ) -> Result<Option<i64>, CatalogError> {
        let bytes = self.observe_table(database, table).await?;
        read_head(&bytes, uuid)
    }
    /// Prepare from a fresh authenticated observation. This performs one GET;
    /// it does not create the physical table or acquire snapshot retention.
    pub async fn prepare_read_pin(
        &self,
        database: &str,
        table: &str,
        collection: &str,
        uuid: uuid::Uuid,
        snapshot: i64,
    ) -> Result<read_pin::ReadPin, CatalogError> {
        let bytes = self.observe_table(database, table).await?;
        read_pin::ReadPin::from_observation(database, table, collection, &bytes, uuid, snapshot)
    }
    pub(crate) async fn observe_table(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Vec<u8>, CatalogError> {
        self.observe(self.target(database, table)?).await
    }
    pub(crate) fn observation_url(
        &self,
        database: &str,
        table: &str,
    ) -> Result<&str, CatalogError> {
        Ok(self.target(database, table)?.url.as_str())
    }
    pub(crate) fn read_pin(
        &self,
        database: &str,
        table: &str,
    ) -> Result<Option<&read_pin::ReadPin>, CatalogError> {
        Ok(self.target(database, table)?.read_pin.as_ref())
    }
    fn target(&self, database: &str, table: &str) -> Result<&CatalogTarget, CatalogError> {
        self.targets
            .iter()
            .find(|t| t.database == database && t.table == table)
            .ok_or(CatalogError::MissingBinding)
    }
    async fn observe(&self, target: &CatalogTarget) -> Result<Vec<u8>, CatalogError> {
        let response = self
            .client
            .get(target.url.clone())
            .header(reqwest::header::AUTHORIZATION, target.authorization.clone())
            .header(reqwest::header::ACCEPT, "application/json")
            .send()
            .await?;
        if response.status() != StatusCode::OK {
            return Err(CatalogError::Status(response.status()));
        }
        response_bytes(response).await
    }
}
async fn response_bytes(mut response: reqwest::Response) -> Result<Vec<u8>, CatalogError> {
    if response.content_length().is_some_and(|v| v > 262144) {
        return Err(CatalogError::Limit);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if bytes
            .len()
            .checked_add(chunk.len())
            .is_none_or(|n| n > MAX_DOCUMENT)
        {
            return Err(CatalogError::Limit);
        }
        bytes.try_reserve(chunk.len())?;
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Deserialize)]
struct Document {
    metadata: Metadata,
}
#[derive(Deserialize)]
struct Metadata {
    #[serde(rename = "format-version")]
    version: u8,
    #[serde(rename = "table-uuid")]
    uuid: uuid::Uuid,
    #[serde(default)]
    snapshots: Vec<Snapshot>,
    #[serde(rename = "current-snapshot-id")]
    current: Option<i64>,
    #[serde(default, deserialize_with = "deserialize_refs")]
    refs: BTreeMap<String, Reference>,
}
#[derive(Deserialize)]
struct Reference {
    #[serde(rename = "snapshot-id")]
    snapshot: i64,
    #[serde(rename = "type")]
    kind: String,
    #[serde(rename = "max-ref-age-ms")]
    max_age: Option<i64>,
}
fn deserialize_refs<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, Reference>, D::Error> {
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = BTreeMap<String, Reference>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("bounded unique snapshot references")
        }
        fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
            Ok(BTreeMap::new())
        }
        fn visit_some<D: serde::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> Result<Self::Value, D::Error> {
            deserializer.deserialize_map(self)
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut refs = BTreeMap::new();
            while let Some((name, value)) = map.next_entry::<String, Reference>()? {
                if refs.len() >= 1024
                    || name.is_empty()
                    || name.len() > 128
                    || name.chars().any(char::is_control)
                {
                    return Err(serde::de::Error::custom("invalid reference bounds"));
                }
                if refs.insert(name, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate snapshot reference"));
                }
            }
            Ok(refs)
        }
    }
    deserializer.deserialize_option(Visitor)
}
#[derive(Deserialize)]
struct Snapshot {
    #[serde(rename = "snapshot-id")]
    id: i64,
}

/// Validate UUID and snapshot retention in a bounded Iceberg v2 or v3 REST document.
/// Known duplicate fields are rejected by the typed deserializer. This does not
/// verify object bytes, schema evolution or that the host configured the right route.
pub fn validate_snapshot(
    bytes: &[u8],
    uuid: uuid::Uuid,
    snapshot: i64,
) -> Result<(), CatalogError> {
    read_snapshot(bytes, uuid, snapshot).map(|_| ())
}
fn read_snapshot(bytes: &[u8], uuid: uuid::Uuid, snapshot: i64) -> Result<Metadata, CatalogError> {
    let metadata = read_metadata(bytes, uuid, snapshot)?;
    if !metadata.snapshots.iter().any(|item| item.id == snapshot) {
        return Err(CatalogError::SnapshotUnavailable);
    }
    Ok(metadata)
}
fn read_metadata(bytes: &[u8], uuid: uuid::Uuid, snapshot: i64) -> Result<Metadata, CatalogError> {
    let metadata = decode_metadata(bytes)?;
    if snapshot <= 0 {
        return Err(CatalogError::Metadata);
    }
    check_metadata(&metadata, uuid)?;
    Ok(metadata)
}
fn decode_metadata(bytes: &[u8]) -> Result<Metadata, CatalogError> {
    if bytes.len() > MAX_DOCUMENT {
        return Err(CatalogError::Limit);
    }
    let document: Document = serde_json::from_slice(bytes)?;
    Ok(document.metadata)
}
fn check_metadata(metadata: &Metadata, uuid: uuid::Uuid) -> Result<(), CatalogError> {
    if !matches!(metadata.version, 2 | 3) || metadata.uuid.is_nil() || uuid.is_nil() {
        return Err(CatalogError::Metadata);
    }
    if metadata.uuid != uuid {
        return Err(CatalogError::TableChanged);
    }
    if metadata.snapshots.len() > MAX_SNAPSHOTS {
        return Err(CatalogError::Limit);
    }
    let mut ids = BTreeSet::new();
    for item in &metadata.snapshots {
        if item.id <= 0 || !ids.insert(item.id) {
            return Err(CatalogError::Metadata);
        }
    }
    Ok(())
}
pub(crate) fn read_head(bytes: &[u8], uuid: uuid::Uuid) -> Result<Option<i64>, CatalogError> {
    let metadata = decode_metadata(bytes)?;
    check_metadata(&metadata, uuid)?;
    match metadata.current {
        None | Some(-1) if metadata.snapshots.is_empty() && metadata.refs.is_empty() => Ok(None),
        Some(snapshot) if snapshot > 0 => {
            if !metadata.snapshots.iter().any(|item| item.id == snapshot) {
                return Err(CatalogError::SnapshotUnavailable);
            }
            if metadata
                .refs
                .get("main")
                .is_some_and(|r| r.kind != "branch" || r.snapshot != snapshot)
            {
                return Err(CatalogError::ReferenceChanged);
            }
            Ok(Some(snapshot))
        }
        _ => Err(CatalogError::Metadata),
    }
}

/// Validate an authenticated bounded REST observation against the original retained tag.
/// Absence is false; changed identity or malformed evidence is a typed error.
/// The host owns observation authenticity, retention and acceptance.
pub fn validate_tag(
    bytes: &[u8],
    uuid: uuid::Uuid,
    snapshot: i64,
    tag: &str,
) -> Result<bool, CatalogError> {
    let metadata = read_snapshot(bytes, uuid, snapshot)?;
    let Some(reference) = metadata.refs.get(tag) else {
        return Ok(false);
    };
    check_reference(reference, snapshot)?;
    Ok(true)
}

/// Validate logical tag absence, including after snapshot garbage collection.
/// This is not proof of HTTP request termination or physical data deletion.
/// The host supplies the exact original table/snapshot/tag and authenticated bytes.
pub fn validate_removed_tag(
    bytes: &[u8],
    uuid: uuid::Uuid,
    snapshot: i64,
    tag: &str,
) -> Result<bool, CatalogError> {
    let metadata = read_metadata(bytes, uuid, snapshot)?;
    let Some(reference) = metadata.refs.get(tag) else {
        return Ok(true);
    };
    check_reference(reference, snapshot)?;
    Ok(false)
}

fn check_reference(reference: &Reference, snapshot: i64) -> Result<(), CatalogError> {
    if reference.snapshot != snapshot
        || reference.kind != "tag"
        || reference.max_age != Some(i64::MAX)
    {
        return Err(CatalogError::ReferenceChanged);
    }
    Ok(())
}

#[cfg(test)]
mod retention_tests {
    use super::*;
    #[test]
    fn catalog_refactor_preserves_refusal_order() {
        let uuid = uuid::Uuid::from_u128(1);
        assert!(matches!(
            validate_snapshot(&vec![0; MAX_DOCUMENT + 1], uuid, 0),
            Err(CatalogError::Limit)
        ));
        assert!(matches!(
            validate_snapshot(b"{", uuid, 0),
            Err(CatalogError::Json(_))
        ));
        let wrong = uuid::Uuid::from_u128(2);
        let doc = format!(
            r#"{{"metadata":{{"format-version":2,"table-uuid":"{wrong}","snapshots":[]}}}}"#
        );
        assert!(matches!(
            validate_snapshot(doc.as_bytes(), uuid, 0),
            Err(CatalogError::Metadata)
        ));
    }
    #[test]
    fn removal_proof_survives_snapshot_gc_but_rejects_identity_drift() -> Result<(), CatalogError> {
        let uuid = uuid::Uuid::from_u128(1);
        let doc = |id: uuid::Uuid, refs: &str| {
            format!(
                r#"{{"metadata":{{"format-version":2,"table-uuid":"{id}","snapshots":[],"refs":{{{refs}}}}}}}"#
            )
        };
        assert!(validate_removed_tag(
            doc(uuid, "").as_bytes(),
            uuid,
            42,
            "owned"
        )?);
        assert!(matches!(
            validate_removed_tag(
                doc(uuid::Uuid::from_u128(2), "").as_bytes(),
                uuid,
                42,
                "owned"
            ),
            Err(CatalogError::TableChanged)
        ));
        let exact =
            r#""owned":{"snapshot-id":42,"type":"tag","max-ref-age-ms":9223372036854775807}"#;
        assert!(!validate_removed_tag(
            doc(uuid, exact).as_bytes(),
            uuid,
            42,
            "owned"
        )?);
        for changed in [exact.replace("42", "43"), exact.replace("tag", "branch")] {
            assert!(matches!(
                validate_removed_tag(doc(uuid, &changed).as_bytes(), uuid, 42, "owned"),
                Err(CatalogError::ReferenceChanged)
            ));
        }
        Ok(())
    }
    #[test]
    fn retention_requires_an_exact_non_expiring_tag_and_unique_fields() -> Result<(), CatalogError>
    {
        let uuid = uuid::Uuid::from_u128(1);
        let document = |refs: &str| {
            format!(
                r#"{{"metadata":{{"format-version":2,"table-uuid":"{uuid}","snapshots":[{{"snapshot-id":42}}],"refs":{{{refs}}}}}}}"#
            )
        };
        let exact =
            r#""owned":{"snapshot-id":42,"type":"tag","max-ref-age-ms":9223372036854775807}"#;
        assert!(validate_tag(document(exact).as_bytes(), uuid, 42, "owned")?);
        assert!(!validate_tag(document("").as_bytes(), uuid, 42, "owned")?);
        for changed in [
            exact.replace("42", "43"),
            exact.replace("tag", "branch"),
            exact.replace("9223372036854775807", "1"),
            exact.replace(",\"max-ref-age-ms\":9223372036854775807", ""),
        ] {
            assert!(matches!(
                validate_tag(document(&changed).as_bytes(), uuid, 42, "owned"),
                Err(CatalogError::ReferenceChanged)
            ));
        }
        assert!(matches!(
            validate_tag(
                document(&format!("{exact},{exact}")).as_bytes(),
                uuid,
                42,
                "owned"
            ),
            Err(CatalogError::Json(_))
        ));
        assert!(matches!(
            validate_tag(
                document(
                    &exact.replace("\"type\":\"tag\"", "\"type\":\"branch\",\"type\":\"tag\"")
                )
                .as_bytes(),
                uuid,
                42,
                "owned"
            ),
            Err(CatalogError::Json(_))
        ));
        Ok(())
    }
}

#[cfg(test)]
mod head_tests {
    use super::*;
    fn document(fields: &str) -> String {
        format!(
            r#"{{"metadata":{{"format-version":2,"table-uuid":"00000000-0000-0000-0000-000000000001"{fields}}}}}"#
        )
    }
    #[test]
    fn head_selection_distinguishes_empty_current_and_inconsistent_metadata()
    -> Result<(), CatalogError> {
        let id = uuid::Uuid::from_u128(1);
        for fields in [
            "",
            r#", "current-snapshot-id":null,"snapshots":[]"#,
            r#", "current-snapshot-id":-1,"snapshots":[],"refs":{}"#,
            r#", "current-snapshot-id":null,"refs":null"#,
        ] {
            assert_eq!(read_head(document(fields).as_bytes(), id)?, None);
        }
        for fields in [
            r#", "current-snapshot-id":42,"snapshots":[{"snapshot-id":41},{"snapshot-id":42}]"#,
            r#", "current-snapshot-id":42,"snapshots":[{"snapshot-id":42}],"refs":{"main":{"snapshot-id":42,"type":"branch"}}"#,
        ] {
            assert_eq!(read_head(document(fields).as_bytes(), id)?, Some(42));
        }
        for fields in [
            r#", "current-snapshot-id":0,"snapshots":[]"#,
            r#", "current-snapshot-id":-2,"snapshots":[]"#,
            r#", "snapshots":[{"snapshot-id":42}]"#,
            r#", "current-snapshot-id":42,"snapshots":[]"#,
            r#", "current-snapshot-id":42,"snapshots":[{"snapshot-id":42}],"refs":{"main":{"snapshot-id":41,"type":"branch"}}"#,
            r#", "current-snapshot-id":42,"snapshots":[{"snapshot-id":42}],"refs":{"main":{"snapshot-id":42,"type":"tag"}}"#,
            r#", "current-snapshot-id":null,"current-snapshot-id":42,"snapshots":[]"#,
        ] {
            assert!(read_head(document(fields).as_bytes(), id).is_err());
        }
        assert!(matches!(
            read_head(document("").as_bytes(), uuid::Uuid::from_u128(2)),
            Err(CatalogError::TableChanged)
        ));
        assert!(matches!(
            read_head(&vec![0; MAX_DOCUMENT + 1], id),
            Err(CatalogError::Limit)
        ));
        Ok(())
    }
}
