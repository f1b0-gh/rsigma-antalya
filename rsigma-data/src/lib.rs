//! Explicit data fidelity and rule applicability for the pinned Antalya backend.
#![forbid(unsafe_code)]
mod contract;
mod qualification;
mod requirements;
mod value;
pub use contract::{Contract, Field, ScalarType, SourceKind};
pub use qualification::{Issue, Qualification, Report, RuleReport, qualify};
pub use value::{CanonicalEvent, Cell, TypedValue};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid or oversized data contract")]
    Contract,
    #[error("input exceeds qualification limits")]
    Limit,
    #[error("invalid event value for field {field}")]
    Value { field: String },
    #[error("input is not an event object")]
    Event,
    #[error("invalid JSON document")]
    Json(#[from] serde_json::Error),
    #[error("field mapping could not be applied")]
    Mapping,
}
pub type Result<T> = std::result::Result<T, Error>;
