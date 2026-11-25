//! Host-neutral WASM instantiation smoke test.
//!
//! This crate is compiled to `wasm32-unknown-unknown` and instantiated in
//! a JavaScript-free runtime (Wasmtime). It exercises the real parse, compile,
//! and evaluate path so a regression that reintroduces a JavaScript import (for
//! example a `wasm-bindgen` dependency pulled in transitively) fails to
//! instantiate, and a semantic regression fails the assertion below.

#![deny(clippy::unwrap_used, clippy::expect_used)]

use rsigma_eval::{Engine, JsonEvent};
use rsigma_parser::parse_sigma_yaml;

const RULE: &str = r#"
title: Whoami
id: 8b1d8c97-5b3a-4d77-9b48-7c5f7c8b1a2a
logsource:
    product: windows
    category: process_creation
detection:
    selection:
        CommandLine|contains: 'whoami'
    condition: selection
level: medium
"#;

/// Parse, compile, and evaluate a rule against one matching and one
/// non-matching event. Panics (and therefore traps the module) unless exactly
/// one event matches.
#[unsafe(no_mangle)]
pub extern "C" fn run_selftest() {
    let result = selftest();
    assert!(result.is_ok(), "WASM self-test failed: {result:?}");
}

#[derive(Debug)]
enum SelfTestError {
    Parse(rsigma_parser::SigmaParserError),
    Evaluate(rsigma_eval::error::EvalError),
    MatchCount { expected: usize, actual: usize },
}
impl std::fmt::Display for SelfTestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Parse(e) => write!(f, "parse: {e}"),
            Self::Evaluate(e) => write!(f, "evaluate: {e}"),
            Self::MatchCount { expected, actual } => {
                write!(f, "expected {expected} matches, got {actual}")
            }
        }
    }
}
impl std::error::Error for SelfTestError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Parse(e) => Some(e),
            Self::Evaluate(e) => Some(e),
            Self::MatchCount { .. } => None,
        }
    }
}
fn selftest() -> Result<(), SelfTestError> {
    let collection = parse_sigma_yaml(RULE).map_err(SelfTestError::Parse)?;
    let mut engine = Engine::new();
    engine
        .add_collection(&collection)
        .map_err(SelfTestError::Evaluate)?;

    let matching = serde_json::json!({ "CommandLine": "cmd /c whoami" });
    let non_matching = serde_json::json!({ "CommandLine": "cmd /c dir" });

    let mut count = 0usize;
    for event in [&matching, &non_matching] {
        count += engine.evaluate(&JsonEvent::borrow(event)).len();
    }

    if count != 1 {
        return Err(SelfTestError::MatchCount {
            expected: 1,
            actual: count,
        });
    }
    let recursive = parse_sigma_yaml(
        "title: Recursive indices\nsigma-version: 3\nlogsource: {category: test}\ndetection:\n  selection:\n    Matrix[0][-1]: 7\n  condition: selection\n",
    ).map_err(SelfTestError::Parse)?;
    let mut nested = Engine::new();
    nested
        .add_collection(&recursive)
        .map_err(SelfTestError::Evaluate)?;
    let count = [
        serde_json::json!({"Matrix":[[1,7]]}),
        serde_json::json!({"Matrix":[[7,1]]}),
    ]
    .iter()
    .map(|event| nested.evaluate(&JsonEvent::borrow(event)).len())
    .sum();
    if count != 1 {
        return Err(SelfTestError::MatchCount {
            expected: 1,
            actual: count,
        });
    }
    let unsigned = parse_sigma_yaml(
        "title: Unsigned\nlogsource: {category: test}\ndetection: {s: {Value: 18446744073709551615}, condition: s}\n",
    ).map_err(SelfTestError::Parse)?;
    let mut exact = Engine::new();
    exact
        .add_collection(&unsigned)
        .map_err(SelfTestError::Evaluate)?;
    for (value, expected) in [(u64::MAX - 1, 0), (u64::MAX, 1)] {
        let event = serde_json::json!({"Value": value});
        let actual = exact.evaluate(&JsonEvent::borrow(&event)).len();
        if actual != expected {
            return Err(SelfTestError::MatchCount { expected, actual });
        }
    }
    Ok(())
}
