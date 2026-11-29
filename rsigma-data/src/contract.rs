use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ScalarType {
    String,
    Bool,
    Int64,
    #[serde(rename = "uint64")]
    UInt64,
    Float64,
    /// Preserve the original JSON integer or floating-point category.
    Number,
    Object,
    /// Recursive array with an explicit member shape.
    Array,
    /// Fixed-length heterogeneous array with positional shapes.
    Tuple,
    /// Exactly one declared alternative, retained in the typed envelope.
    Union,
}
impl ScalarType {
    pub fn sql(self) -> &'static str {
        match self {
            Self::String => "String",
            Self::Bool => "Bool",
            Self::Int64 => "Int64",
            Self::UInt64 => "UInt64",
            Self::Float64 => "Float64",
            Self::Object | Self::Number | Self::Array | Self::Tuple | Self::Union => "String",
        }
    }
}
#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceKind {
    pub category: Option<String>,
    pub product: Option<String>,
    pub service: Option<String>,
}
impl SourceKind {
    pub(crate) fn matches(&self, source: &rsigma_parser::LogSource) -> bool {
        [
            (&source.category, &self.category),
            (&source.product, &self.product),
            (&source.service, &self.service),
        ]
        .into_iter()
        .all(|(required, actual)| required.as_ref().is_none_or(|v| actual.as_ref() == Some(v)))
            && source.custom.is_empty()
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub path: Vec<String>,
    #[serde(default)]
    pub column: String,
    #[serde(rename = "type")]
    pub kind: ScalarType,
    #[serde(default)]
    pub array: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scalar_or_array: bool,
    #[serde(default)]
    pub optional: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub element_nullable: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub properties: BTreeMap<String, crate::shape::Shape>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub items: Option<Box<crate::shape::Shape>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub elements: Vec<crate::shape::Shape>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub alternatives: Vec<crate::shape::Shape>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_column: Option<String>,
}
impl Field {
    pub fn sql_type(&self) -> String {
        let inner = self.kind.sql();
        if self.array {
            if self.element_nullable {
                format!("Array(Nullable({inner}))")
            } else {
                format!("Array({inner})")
            }
        } else if self.optional || self.nullable {
            format!("Nullable({inner})")
        } else {
            inner.into()
        }
    }
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    version: u32,
    dataset: String,
    #[serde(default)]
    logsource: SourceKind,
    #[serde(deserialize_with = "unique_fields")]
    fields: BTreeMap<String, Field>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    json_string_column: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tagged_json_column: Option<String>,
}
/// Construct only through `from_json`: version, bounds and mappings are validated.
#[derive(Debug, Clone, Serialize)]
#[serde(transparent)]
pub struct Contract {
    wire: Wire,
    #[serde(skip)]
    id: String,
}
impl Contract {
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > 1024 * 1024 {
            return Err(Error::Limit);
        }
        // Reject duplicate keys before deserializing maps, including nested shapes.
        let raw: &serde_json::value::RawValue = serde_json::from_slice(bytes)?;
        crate::value::parse_raw(raw, 0)?;
        let mut wire: Wire = serde_json::from_slice(bytes)?;
        let has_states = wire.fields.values().any(|f| f.state_column.is_some());
        let valid_version = match wire.version {
            1 => {
                wire.json_string_column.is_none()
                    && wire.tagged_json_column.is_none()
                    && !has_states
            }
            2 => {
                wire.tagged_json_column.is_none()
                    && (wire.json_string_column.is_some() != has_states)
            }
            3 => {
                wire.tagged_json_column.is_some()
                    && wire.json_string_column.is_none()
                    && !has_states
            }
            _ => false,
        };
        if !valid_version
            || !identifier(&wire.dataset)
            || wire.fields.is_empty()
            || wire.fields.len() > 64
        {
            return Err(Error::Contract);
        }
        if wire
            .json_string_column
            .as_ref()
            .or(wire.tagged_json_column.as_ref())
            .is_some_and(|s| !identifier(s))
        {
            return Err(Error::Contract);
        }
        if [
            &wire.logsource.category,
            &wire.logsource.product,
            &wire.logsource.service,
        ]
        .into_iter()
        .flatten()
        .any(|s| !identifier(s))
        {
            return Err(Error::Contract);
        }
        let mut columns = BTreeSet::new();
        let mut shape_nodes = 0;
        let nested = wire.json_string_column.is_some() || wire.tagged_json_column.is_some();
        for (name, f) in &mut wire.fields {
            if nested && f.column.is_empty() {
                f.column = name.clone();
            }
            if !identifier(name)
                || !identifier(&f.column)
                || !columns.insert(&f.column)
                || f.path.is_empty()
                || f.path.len() > 16
                || f.path.iter().any(|s| !identifier(s))
                || (!f.array && !f.scalar_or_array && f.element_nullable)
                || (f.array && f.scalar_or_array)
            {
                return Err(Error::Contract);
            }
            if let Some(state) = &f.state_column
                && (!identifier(state) || !columns.insert(state))
            {
                return Err(Error::Contract);
            }
            if nested {
                if f.column != *name {
                    return Err(Error::Contract);
                }
                crate::shape::validate((&*f).into(), 0, &mut shape_nodes)?;
            } else if matches!(
                f.kind,
                ScalarType::Object
                    | ScalarType::Number
                    | ScalarType::Array
                    | ScalarType::Tuple
                    | ScalarType::Union
            ) || f.scalar_or_array
                || !f.properties.is_empty()
                || f.items.is_some()
                || !f.elements.is_empty()
                || !f.alternatives.is_empty()
            {
                return Err(Error::Contract);
            }
        }
        let mut hash = Sha256::new();
        hash.update(b"rsigma.data-contract.v1\0");
        hash.update(serde_json::to_vec(&wire)?);
        let id = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        Ok(Self { wire, id })
    }
    pub fn id(&self) -> String {
        self.id.clone()
    }
    pub fn dataset(&self) -> &str {
        &self.wire.dataset
    }
    pub fn fields(&self) -> &BTreeMap<String, Field> {
        &self.wire.fields
    }
    pub fn logsource(&self) -> &SourceKind {
        &self.wire.logsource
    }
    pub fn json_string_column(&self) -> Option<&str> {
        self.wire.json_string_column.as_deref()
    }
    /// Native JSON payload containing the versioned, type-preserving envelope.
    /// This profile requires encoding through `native_row` before ingestion.
    pub fn tagged_json_column(&self) -> Option<&str> {
        self.wire.tagged_json_column.as_deref()
    }
    /// Export the typed native JSON decoder descriptor for standalone converters.
    pub fn tagged_json_schema(
        &self,
    ) -> Option<rsigma_convert::backends::clickhouse::TaggedJsonSchema> {
        self.tagged_json_column()
            .map(|_| crate::tagged_json::schema(self))
    }
    pub(crate) fn nested_storage(&self) -> bool {
        self.json_string_column().is_some() || self.tagged_json_column().is_some()
    }
}
pub(crate) fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.chars().any(char::is_control)
        && !s.starts_with("__rsigma_")
}

fn unique_fields<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<BTreeMap<String, Field>, D::Error> {
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = BTreeMap<String, Field>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a bounded map of unique fields")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(
            self,
            mut map: M,
        ) -> std::result::Result<Self::Value, M::Error> {
            let mut result = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, Field>()? {
                if result.len() >= 64 || result.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom(
                        "duplicate or excessive field mapping",
                    ));
                }
            }
            Ok(result)
        }
    }
    deserializer.deserialize_map(Visitor)
}
