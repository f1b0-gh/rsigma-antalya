use crate::{Error, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Case {
    pub id: String,
    pub description: String,
    pub family: String,
    pub rule: String,
    pub events: Vec<Value>,
    pub schema: BTreeMap<String, String>,
    pub profiles: Vec<String>,
    pub expected: Vec<Value>,
    pub expected_eval: Vec<Value>,
    #[serde(default = "detection")]
    pub evaluation: String,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub as_of: i64,
    #[serde(default)]
    pub time_unit: TimeUnit,
    #[serde(default = "format")]
    pub format: String,
    #[serde(default = "select")]
    pub select: String,
    #[serde(default)]
    pub filter: String,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
    #[serde(default)]
    pub pipeline: Option<String>,
    #[serde(default)]
    pub rejection: Option<Rejection>,
    #[serde(default)]
    pub data_contract: Option<Value>,
    #[serde(default)]
    pub display: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeUnit {
    #[default]
    Seconds,
    Microseconds,
}

impl TimeUnit {
    pub fn sql_micros(self, value: i64) -> Result<i64> {
        match self {
            Self::Seconds => value.checked_mul(1_000_000).ok_or(Error::TimeOverflow),
            Self::Microseconds => Ok(value),
        }
    }

    pub fn reference_duration(self, seconds: u64) -> Result<u64> {
        match self {
            Self::Seconds => Ok(seconds),
            Self::Microseconds => seconds.checked_mul(1_000_000).ok_or(Error::TimeOverflow),
        }
    }
}
fn detection() -> String {
    "detection".into()
}
fn format() -> String {
    "default".into()
}
fn select() -> String {
    "id".into()
}

pub fn load_cases() -> Result<Vec<Case>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures");
    load_cases_from(&root)
}

pub fn load_cases_from(root: &Path) -> Result<Vec<Case>> {
    let mut paths = std::fs::read_dir(root)
        .map_err(|source| Error::FixturesDirectory {
            path: root.to_path_buf(),
            source,
        })?
        .map(|e| e.map(|v| v.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.retain(|p| p.extension().is_some_and(|x| x == "json"));
    paths.sort();
    let mut ids = BTreeSet::new();
    let mut cases = Vec::new();
    for path in paths {
        let case: Case = serde_json::from_slice(&std::fs::read(&path)?)?;
        if !ids.insert(case.id.clone())
            || case.id.is_empty()
            || case.events.len() > 256
            || case.profiles.is_empty()
            || !case
                .id
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
            || !["detection", "last", "trace"].contains(&case.evaluation.as_str())
            || case.profiles.iter().any(|p| {
                ![
                    "columns",
                    "json",
                    "json_string",
                    "tagged_json",
                    "tagged_json_text",
                ]
                .contains(&p.as_str())
            })
        {
            return Err(Error::InvalidFixture(path));
        }
        for (index, event) in case.events.iter().enumerate() {
            if event.get("id").and_then(Value::as_u64) != Some(index as u64)
                || event.get("t").and_then(Value::as_i64).is_none()
            {
                return Err(Error::EventField {
                    case: case.id.clone(),
                    field: "sequential id and signed integer timestamp t",
                });
            }
        }
        cases.push(case);
    }
    if cases.is_empty() {
        return Err(Error::NoCases);
    }
    Ok(cases)
}

pub fn compare(actual: &[Value], expected: &[Value], context: &str) -> Result<()> {
    let mut a = actual.iter().map(Value::to_string).collect::<Vec<_>>();
    let mut b = expected.iter().map(Value::to_string).collect::<Vec<_>>();
    a.sort();
    b.sort();
    if a != b {
        return Err(Error::Mismatch {
            context: context.into(),
            expected: b,
            actual: a,
        });
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Rejection {
    UnsupportedArrayMatching,
    UnresolvedReference { reference: String },
    UnsupportedCondition { message: String },
}
impl Rejection {
    pub fn matches(&self, error: &rsigma_convert::error::ConvertError) -> bool {
        use rsigma_convert::{backends::clickhouse::CorrelationError, error::ConvertError};
        match (self, error) {
            (Self::UnsupportedArrayMatching, ConvertError::UnsupportedArrayMatching) => true,
            (
                Self::UnresolvedReference { reference },
                ConvertError::ClickHouseCorrelation(CorrelationError::UnresolvedReference {
                    reference: actual,
                }),
            ) => reference == actual,
            (
                Self::UnsupportedCondition { message },
                ConvertError::UnsupportedCorrelation(actual),
            ) => message == actual,
            _ => false,
        }
    }
}

pub fn timestamp(case: &Case, event: &Value) -> Result<i64> {
    event["t"].as_i64().ok_or_else(|| Error::EventField {
        case: case.id.clone(),
        field: "signed integer timestamp",
    })
}
pub fn event_id(case: &Case, event: &Value) -> Result<u64> {
    event["id"].as_u64().ok_or_else(|| Error::EventField {
        case: case.id.clone(),
        field: "unsigned event id",
    })
}
