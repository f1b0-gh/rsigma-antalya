//! Bind admitted native input and host publication metadata independently.
use super::{Decoder, MAX_SQL, ProjectionError, quote_ident};
use crate::source::{SourceError, ecspect::Projection, identifier};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const INPUT: &str = "__rsigma_native_input";
const ROW: &str = "__rsigma_native_row";
/// Host-maintained metadata columns, distinct from the SDK's logical event.
/// The host owns occurrence identity, tenant provenance and normalized time.
#[derive(Clone, Copy, Serialize)]
pub struct MetadataColumns<'a> {
    pub tenant: &'a str,
    pub event_id: &'a str,
    pub timestamp: &'a str,
}
/// Host-declared metadata for an unchanged native file. Occurrence identity is
/// hex(namespace):hex(event ID), preventing concatenation ambiguity. The clock
/// path must contain a canonical UTC string with at most microsecond precision.
#[derive(Clone, Copy, Serialize)]
pub struct DocumentMetadata<'a> {
    pub tenant: &'a str,
    pub event_namespace: &'a str,
    pub event_id_path: &'a [&'a str],
    pub utc_timestamp_path: &'a [&'a str],
}
#[derive(Clone, Copy, Serialize)]
pub enum Metadata<'a> {
    Columns(MetadataColumns<'a>),
    Document(DocumentMetadata<'a>),
}
impl<'a> From<MetadataColumns<'a>> for Metadata<'a> {
    fn from(value: MetadataColumns<'a>) -> Self {
        Self::Columns(value)
    }
}
impl<'a> From<DocumentMetadata<'a>> for Metadata<'a> {
    fn from(value: DocumentMetadata<'a>) -> Self {
        Self::Document(value)
    }
}
pub(in crate::source::ecspect) struct SourceProjection {
    columns: BTreeMap<String, String>,
    row: String,
    contract: Option<NativeContract>,
}
struct NativeContract {
    id: String,
    projection: rsigma_data::SqlProjection,
    raw_column: String,
    metadata_column: String,
    values_column: String,
}
impl Projection {
    /// Compile SDK-admitted native rows plus host metadata into a raw JSON source.
    /// This is not a canonical data-contract projection: qualified scans refuse
    /// it until a contract-aware projection is supplied.
    ///
    /// The host must validate the original immutable file with the SDK, including
    /// its exact physical schema, and retain that admission at the source's
    /// projection reference. `admitted_columns` is that schema as exposed by the
    /// selected reader. `MetadataColumns` also requires the three host columns;
    /// `DocumentMetadata` derives metadata without modifying the admitted file.
    ///
    /// # Errors
    /// Rejects descriptor/layout mismatch, ambiguous columns, metadata type
    /// mismatch, or exceeded source/SQL bounds.
    pub fn compile_native<'a>(
        descriptor: &[u8],
        schema_id: [u8; 32],
        layout_revision: &str,
        admitted_columns: &[(String, String)],
        metadata: impl Into<Metadata<'a>>,
        payload_column: &str,
    ) -> Result<Self, ProjectionError> {
        let metadata = metadata.into();
        if layout_revision != "ecspect-native-typed-v1" {
            return Err(ProjectionError::Descriptor);
        }
        super::super::binding::validate_column_bounds(
            admitted_columns
                .iter()
                .map(|(n, t)| (n.as_str(), t.as_str())),
        )?;
        identifier(payload_column)?;
        if ["tenant", "event_id", "ts"].contains(&payload_column) {
            return Err(ProjectionError::Column);
        }
        let decoder = Decoder::compile_with_alias(descriptor, schema_id, Some(INPUT))?;
        let raw: BTreeMap<_, _> = admitted_columns.iter().cloned().collect();
        for name in decoder.columns() {
            if raw
                .get(name)
                .is_none_or(|ty| !ty.starts_with("Tuple(") || !ty.ends_with(')'))
            {
                return Err(SourceError::ColumnType.into());
            }
        }
        let row = metadata_row(metadata, &decoder, &raw)?;
        let columns = vec![
            ("tenant".into(), "String".into()),
            ("event_id".into(), "String".into()),
            ("ts".into(), "DateTime64(6, 'UTC')".into()),
            (payload_column.into(), "String".into()),
        ];
        let mut hash = Sha256::new();
        hash.update(b"rsigma.ecspect.native-source.v1\0");
        hash.update(schema_id);
        hash.update(serde_json::to_vec(&(
            layout_revision,
            &raw,
            metadata,
            &columns,
            &row,
        ))?);
        let result = Self {
            dataset: decoder.dataset().into(),
            id: hash.finalize().into(),
            columns,
            expressions: Vec::new(),
            contract: None,
            native: Some(SourceProjection {
                columns: raw,
                row,
                contract: None,
            }),
        };
        result.select("placeholder", "placeholder")?;
        Ok(result)
    }
    /// Bind SDK-admitted native rows to a canonical Contract and host metadata.
    /// All Contract carriers are projected in SQL. The original immutable file
    /// still requires SDK admission: the analytical reader can erase evidence
    /// needed for physical validation. Retain that admission with the projection.
    ///
    /// # Errors
    /// Rejects descriptor/contract mismatch, ambiguous columns, invalid metadata,
    /// or exceeded source and SQL bounds. Row incompatibilities fail in SQL.
    pub fn compile_native_contract<'a>(
        descriptor: &[u8],
        schema_id: [u8; 32],
        layout_revision: &str,
        admitted_columns: &[(String, String)],
        metadata: impl Into<Metadata<'a>>,
        contract: &rsigma_data::Contract,
    ) -> Result<Self, ProjectionError> {
        let mut names: BTreeSet<String> = admitted_columns.iter().map(|(n, _)| n.clone()).collect();
        names.extend(["tenant", "event_id", "ts"].map(str::to_owned));
        for field in contract.fields().values() {
            names.insert(field.column.clone());
            names.extend(field.state_column.iter().cloned());
        }
        names.extend(contract.tagged_json_column().into_iter().map(str::to_owned));
        names.extend(contract.json_string_column().into_iter().map(str::to_owned));
        let raw_column = fresh_name(&mut names, "rsigma_native_payload");
        let metadata_column = fresh_name(&mut names, "__rsigma_native_metadata");
        let values_column = fresh_name(&mut names, "__rsigma_native_values");
        let projected = contract.sql_projection(&raw_column)?;
        let mut result = Self::compile_native(
            descriptor,
            schema_id,
            layout_revision,
            admitted_columns,
            metadata,
            &raw_column,
        )?;
        if result.dataset() != contract.dataset() {
            return Err(ProjectionError::Descriptor);
        }
        result.columns.truncate(3);
        for (name, ty) in projected.columns() {
            if result.columns.iter().any(|(n, _)| n == name) {
                return Err(ProjectionError::Column);
            }
            result.columns.push((name.clone(), ty.clone()));
        }
        if result.columns.len() > 64 {
            return Err(ProjectionError::Limit);
        }
        let id = contract.id();
        let mut hash = Sha256::new();
        hash.update(b"rsigma.ecspect.native-contract.v1\0");
        hash.update(result.id);
        hash.update(serde_json::to_vec(&(
            &id,
            &result.columns,
            projected.expression(),
            &raw_column,
            &metadata_column,
            &values_column,
        ))?);
        result.id = hash.finalize().into();
        result
            .native
            .as_mut()
            .ok_or(ProjectionError::Descriptor)?
            .contract = Some(NativeContract {
            id,
            projection: projected,
            raw_column,
            metadata_column,
            values_column,
        });
        result.select("placeholder", "placeholder")?;
        Ok(result)
    }

    pub(in crate::source) fn validate_raw_schema<'a>(
        &self,
        columns: impl Iterator<Item = (&'a str, &'a str)>,
    ) -> Result<(), SourceError> {
        if let Some(native) = &self.native {
            let actual: Vec<_> = columns.collect();
            if actual.len() != native.columns.len()
                || actual
                    .iter()
                    .any(|(n, t)| native.columns.get(*n).map(String::as_str) != Some(*t))
            {
                return Err(SourceError::ChangedSource);
            }
        }
        Ok(())
    }
}
impl SourceProjection {
    pub(in crate::source::ecspect) fn contract_id(&self) -> Option<&str> {
        self.contract.as_ref().map(|c| c.id.as_str())
    }

    pub(in crate::source::ecspect) fn select(
        &self,
        relation: &str,
        columns: &[(String, String)],
    ) -> Result<String, ProjectionError> {
        if let Some(contract) = &self.contract {
            let metadata = quote_ident(&contract.metadata_column)?;
            let raw = quote_ident(&contract.raw_column)?;
            let values = quote_ident(&contract.values_column)?;
            let mut fields = vec![
                format!("tupleElement({metadata},1) AS tenant"),
                format!("tupleElement({metadata},2) AS event_id"),
                format!("tupleElement({metadata},3) AS ts"),
            ];
            for (i, (name, _)) in contract.projection.columns().iter().enumerate() {
                fields.push(format!(
                    "tupleElement({values},{}) AS {}",
                    i + 1,
                    quote_ident(name)?
                ));
            }
            let sql = format!(
                "SELECT {} FROM (SELECT {ROW} AS {metadata},tupleElement({ROW},4) AS {raw} FROM {relation} AS {INPUT} ARRAY JOIN [{}] AS {ROW}) ARRAY JOIN [{}] AS {values}",
                fields.join(","),
                self.row,
                contract.projection.expression()
            );
            if sql.len() > MAX_SQL {
                return Err(ProjectionError::Limit);
            }
            return Ok(sql);
        }
        let fields = columns
            .iter()
            .enumerate()
            .map(|(i, (name, _))| {
                Ok(format!(
                    "tupleElement({ROW},{}) AS {}",
                    i + 1,
                    quote_ident(name)?
                ))
            })
            .collect::<Result<Vec<_>, ProjectionError>>()?;
        let sql = format!(
            "SELECT {} FROM {relation} AS {INPUT} ARRAY JOIN [{}] AS {ROW}",
            fields.join(","),
            self.row
        );
        if sql.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(sql)
    }
}

// Generated stage aliases never shadow physical/output columns.
fn fresh_name(names: &mut BTreeSet<String>, prefix: &str) -> String {
    let mut name = prefix.to_owned();
    while !names.insert(name.clone()) {
        name.push('_');
    }
    name
}

fn metadata_row(
    metadata: Metadata<'_>,
    decoder: &Decoder,
    raw: &BTreeMap<String, String>,
) -> Result<String, ProjectionError> {
    use rsigma_convert::backends::clickhouse::str_literal;
    let document = "__rsigma_native_metadata_document";
    let (tenant, event, time) = match metadata {
        Metadata::Columns(metadata) => {
            let mut names = BTreeSet::new();
            for (name, kind) in [
                (metadata.tenant, "String"),
                (metadata.event_id, "String"),
                (metadata.timestamp, "DateTime64(6, 'UTC')"),
            ] {
                identifier(name)?;
                if !names.insert(name) || decoder.columns().iter().any(|c| c == name) {
                    return Err(ProjectionError::Column);
                }
                let physical = raw.get(name).ok_or(ProjectionError::Column)?;
                if physical != kind
                    && !(name == metadata.timestamp && physical == "DateTime64(6,'UTC')")
                {
                    return Err(SourceError::ColumnType.into());
                }
            }
            (
                format!("{INPUT}.{}", quote_ident(metadata.tenant)?),
                format!("{INPUT}.{}", quote_ident(metadata.event_id)?),
                format!("{INPUT}.{}", quote_ident(metadata.timestamp)?),
            )
        }
        Metadata::Document(metadata) => {
            for value in [metadata.tenant, metadata.event_namespace] {
                if value.is_empty() || value.len() > 128 || value.chars().any(char::is_control) {
                    return Err(ProjectionError::Identity);
                }
            }
            let id = document_text(document, metadata.event_id_path)?;
            let time = document_text(document, metadata.utc_timestamp_path)?;
            (
                str_literal(metadata.tenant),
                format!(
                    "concat(hex({}),':',hex(if(throwIf(empty({id}),'RSigma: missing native occurrence identity')=0,{id},'')))",
                    str_literal(metadata.event_namespace)
                ),
                super::super::timestamp_value(&time),
            )
        }
    };
    let invalid = format!(
        "empty({tenant}) OR length({tenant})>1024 OR NOT isValidUTF8({tenant}) OR empty({event}) OR length({event})>1024 OR NOT isValidUTF8({event})"
    );
    let payload = if matches!(metadata, Metadata::Document(_)) {
        document
    } else {
        decoder.expression()
    };
    let row = format!(
        "arrayElement([tuple({tenant},{event},{time},{payload})],1+throwIf({invalid},'RSigma: invalid native publication identity'))"
    );
    Ok(if matches!(metadata, Metadata::Document(_)) {
        format!(
            "arrayElement(arrayMap({document} -> {row},[{}]),1)",
            decoder.expression()
        )
    } else {
        row
    })
}
fn document_text(document: &str, path: &[&str]) -> Result<String, ProjectionError> {
    use rsigma_convert::backends::clickhouse::str_literal;
    if path.is_empty()
        || path.len() > 16
        || path
            .iter()
            .any(|p| p.is_empty() || p.len() > 128 || p.chars().any(char::is_control))
    {
        return Err(ProjectionError::Field);
    }
    let keys = path
        .iter()
        .map(|s| str_literal(s))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!(
        "if(throwIf(JSONType({document},{keys})!='String','RSigma: native metadata path must contain text')=0,JSONExtractString({document},{keys}),'')"
    ))
}
