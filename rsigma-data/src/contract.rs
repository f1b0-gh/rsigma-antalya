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
}
impl ScalarType {
    pub fn sql(self) -> &'static str {
        match self {
            Self::String => "String",
            Self::Bool => "Bool",
            Self::Int64 => "Int64",
            Self::UInt64 => "UInt64",
            Self::Float64 => "Float64",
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
    pub column: String,
    #[serde(rename = "type")]
    pub kind: ScalarType,
    #[serde(default)]
    pub array: bool,
    #[serde(default)]
    pub optional: bool,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub element_nullable: bool,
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
        let wire: Wire = serde_json::from_slice(bytes)?;
        if wire.version != 1
            || !identifier(&wire.dataset)
            || wire.fields.is_empty()
            || wire.fields.len() > 64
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
        for (name, f) in &wire.fields {
            if !identifier(name)
                || !identifier(&f.column)
                || !columns.insert(&f.column)
                || f.path.is_empty()
                || f.path.len() > 16
                || f.path.iter().any(|s| !identifier(s))
                || (!f.array && f.element_nullable)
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
}
fn identifier(s: &str) -> bool {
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
