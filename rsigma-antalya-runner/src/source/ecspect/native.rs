//! SQL reconstruction of SDK-admitted `ecspect-native-typed-v1` rows.
//!
//! This decoder does not admit a Parquet file or qualify a source. The host must
//! validate the original immutable file with the SDK and bind its physical
//! schema to this descriptor. Some Parquet readers erase list validity; SQL
//! cannot recover that evidence or perform the original-file admission.
use super::{MAX_DESCRIPTOR, MAX_SQL, ProjectionError};
use rsigma_convert::backends::clickhouse::{quote_ident, str_literal};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

mod source;
mod sql;
pub(super) use source::SourceProjection;
pub use source::{DocumentMetadata, Metadata, MetadataColumns};

/// Logical JSON text reconstructed from the original native payload.
/// Publication identity and source qualification must be supplied separately.
pub struct Decoder {
    dataset: String,
    columns: Vec<String>,
    expression: String,
}
impl Decoder {
    /// Compile the exact retained descriptor, preserving original numeric tokens.
    ///
    /// # Errors
    /// Rejects a mismatched digest, unsupported mapping, or exceeded plan bounds.
    pub fn compile(bytes: &[u8], digest: [u8; 32]) -> Result<Self, ProjectionError> {
        Self::compile_with_alias(bytes, digest, None)
    }
    fn compile_with_alias(
        bytes: &[u8],
        digest: [u8; 32],
        alias: Option<&str>,
    ) -> Result<Self, ProjectionError> {
        if bytes.len() > MAX_DESCRIPTOR {
            return Err(ProjectionError::Limit);
        }
        if <[u8; 32]>::from(Sha256::digest(bytes)) != digest {
            return Err(ProjectionError::Identity);
        }
        let descriptor: Descriptor = serde_json::from_slice(bytes)?;
        if descriptor.format != "ecspect-native-dataset-descriptor-v1"
            || descriptor.fields.is_empty()
            || descriptor.fields.len() > 4096
        {
            return Err(ProjectionError::Descriptor);
        }
        super::identifier(&descriptor.dataset)?;
        let mut root = Node::default();
        for (path, field) in &descriptor.fields {
            if field.literal_parent {
                continue;
            }
            root.insert(path, field.clone())?;
        }
        // Literal children constrain the dictionary owner. They do not create
        // physical nested columns or turn literal dots into structural paths.
        for (path, field) in &descriptor.fields {
            if field.literal_parent {
                let (owner, _) = path.rsplit_once('.').ok_or(ProjectionError::Descriptor)?;
                let found = owner
                    .split('.')
                    .try_fold(&root, |node, part| node.children.get(part));
                if let Some(field) = found.and_then(|node| node.field.as_ref()) {
                    if field.native_type != Kind::Flattened
                        || field.boundary != Boundary::Dictionary
                    {
                        return Err(ProjectionError::Descriptor);
                    }
                } else {
                    root.insert(
                        owner,
                        Field {
                            native_type: Kind::Flattened,
                            cardinality: Cardinality::Scalar,
                            boundary: Boundary::Dictionary,
                            literal_parent: false,
                            representations: BTreeSet::from([Representation::Native]),
                        },
                    )?;
                }
            }
        }
        root.validate(0)?;
        let columns = root.children.keys().cloned().collect();
        let expression = sql::document(&root, alias)?;
        if expression.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(Self {
            dataset: descriptor.dataset,
            columns,
            expression,
        })
    }
    pub fn dataset(&self) -> &str {
        &self.dataset
    }
    pub fn columns(&self) -> &[String] {
        &self.columns
    }
    /// SQL String expression over the native top-level columns. Requires the
    /// original-file admission and physical-schema binding described above.
    pub fn expression(&self) -> &str {
        &self.expression
    }
}

#[derive(Deserialize)]
struct Descriptor {
    format: String,
    dataset: String,
    fields: BTreeMap<String, Field>,
}
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Field {
    native_type: Kind,
    cardinality: Cardinality,
    boundary: Boundary,
    literal_parent: bool,
    representations: BTreeSet<Representation>,
}
#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Cardinality {
    Scalar,
    Array,
    ScalarOrArray,
}
#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Boundary {
    Structural,
    Dictionary,
    Opaque,
    Leaf,
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Representation {
    Native,
    Dictionary,
    EpochMillis,
    DatePair,
    KeywordTuple,
}
#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Object,
    Nested,
    Flattened,
    Json,
    Boolean,
    Keyword,
    ConstantKeyword,
    Wildcard,
    Text,
    MatchOnlyText,
    Version,
    Ip,
    Byte,
    Short,
    Integer,
    Long,
    UnsignedLong,
    Float,
    Double,
    HalfFloat,
    ScaledFloat,
    Date,
    GeoPoint,
}
#[derive(Default)]
struct Node {
    field: Option<Field>,
    children: BTreeMap<String, Node>,
}
impl Node {
    fn insert(&mut self, path: &str, field: Field) -> Result<(), ProjectionError> {
        let mut node = self;
        let mut depth = 0;
        for part in path.split('.') {
            depth += 1;
            if part.is_empty() || part.len() > 256 || depth > 64 {
                return Err(ProjectionError::Limit);
            }
            node = node.children.entry(part.into()).or_default();
        }
        if node.field.replace(field).is_some() {
            return Err(ProjectionError::Descriptor);
        }
        Ok(())
    }
    fn boundary(&self) -> Boundary {
        self.field
            .as_ref()
            .map_or(Boundary::Structural, |f| f.boundary)
    }
    fn kind(&self) -> Kind {
        self.field.as_ref().map_or(Kind::Object, |f| f.native_type)
    }
    fn cardinality(&self) -> Cardinality {
        self.field
            .as_ref()
            .map_or(Cardinality::Scalar, |f| f.cardinality)
    }
    fn has(&self, rep: Representation) -> bool {
        self.field
            .as_ref()
            .is_some_and(|f| f.representations.contains(&rep))
    }
    fn validate(&self, depth: usize) -> Result<(), ProjectionError> {
        if depth > 64 {
            return Err(ProjectionError::Limit);
        }
        if self.boundary() != Boundary::Structural && !self.children.is_empty() {
            return Err(ProjectionError::Descriptor);
        }
        let valid = match self.boundary() {
            Boundary::Structural => matches!(self.kind(), Kind::Object | Kind::Nested),
            Boundary::Dictionary => matches!(self.kind(), Kind::Object | Kind::Flattened),
            Boundary::Opaque => self.kind() == Kind::Json,
            Boundary::Leaf => !matches!(
                self.kind(),
                Kind::Object | Kind::Nested | Kind::Flattened | Kind::Json
            ),
        };
        if !valid
            || self
                .field
                .as_ref()
                .is_some_and(|f| f.representations.is_empty())
            || ((self.has(Representation::DatePair) || self.has(Representation::EpochMillis))
                && self.kind() != Kind::Date)
            || (self.has(Representation::Dictionary) && self.boundary() != Boundary::Dictionary)
            || (self.has(Representation::KeywordTuple) && self.kind() != Kind::Keyword)
        {
            return Err(ProjectionError::Descriptor);
        }
        for child in self.children.values() {
            child.validate(depth + 1)?;
        }
        Ok(())
    }
}
