//! Explicit data fidelity and rule applicability for the pinned Antalya backend.
#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used)]
#[cfg(feature = "original-stream")]
mod original_stream;
#[cfg(feature = "original-stream")]
pub use original_stream::{qualify_original_stream, validate_original_json};
mod contract;
mod filters;
pub use filters::{FilterError, expand_filters};
mod nested;
mod qualification;
pub mod registry;
mod requirements;
mod shape;
mod sql;
mod tagged_json;
mod value;
pub use contract::{Contract, Field, ScalarType, SourceKind};
pub use qualification::{Issue, Qualification, Report, RuleReport, qualify, qualify_events};
pub use shape::Shape;
pub use sql::SqlProjection;
#[cfg(feature = "original-stream")]
pub use value::FieldObservation;
pub use value::{CanonicalEvent, Cell, TypedValue};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("prebound scalar source schema conflicts with qualification metadata")]
    ScalarSchema(#[source] rsigma_convert::backends::clickhouse::ArrayProfileError),
    #[error("prebound numeric source schema conflicts with qualification metadata")]
    NumericSchema(#[source] rsigma_convert::backends::clickhouse::ArrayProfileError),
    #[error("SQL projection compilation failed")]
    Sql(#[from] rsigma_convert::error::ConvertError),
    #[error("Sigma filter expansion failed")]
    Filter(#[from] FilterError),
    #[error("invalid or oversized data contract")]
    Contract,
    #[error("input exceeds qualification limits")]
    Limit,
    #[error("invalid event value for field {field}")]
    Value { field: String },
    #[error("field {field} matches {matched} union alternatives; exactly one is required")]
    Union { field: String, matched: usize },
    #[error("input is not an event object")]
    Event,
    #[error("invalid JSON document")]
    Json(#[from] serde_json::Error),
    #[error("field mapping could not be applied")]
    Mapping(#[source] rsigma_eval::error::EvalError),
    #[error("qualification input could not be serialized within its budget")]
    InputSerialization(#[source] serde_json::Error),
    #[error("event integer is outside its accepted range")]
    Integer(#[source] std::num::ParseIntError),
    #[error("invalid event floating-point value")]
    Float(#[source] std::num::ParseFloatError),
    #[error("event number is not finite")]
    NonFiniteNumber,
}
pub type Result<T> = std::result::Result<T, Error>;
