//! Site-guarded exception preparation for the registry protocol.
use super::*;
use rsigma_parser::{Detection, Modifier, SigmaValue};

/// Operational handling of the same positive Sigma candidate predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExceptionMode {
    Observe,
    Enforce,
}

/// Target detections intersected with one positive candidate, after shared Git
/// filters but BEFORE every operational enforced exception. No correlations.
#[derive(Debug)]
pub struct PreparedObservation {
    pub id: String,
    pub revision: i64,
    pub rule_ids: Vec<String>,
    pub mode: ExceptionMode,
    pub collection: SigmaCollection,
}

pub(super) fn decode(
    bytes: &[u8],
    scope: &Scope,
    context: &Context,
    now: i64,
) -> Result<PreparedPackage, RegistryError> {
    let Object(raw) = serde_json::from_slice::<Object<RawPackage>>(bytes)?;
    raw.validate(scope, context)?;
    let (active, valid_until) = raw.active_exceptions()?;
    let valid_from = raw.snapshot.issued_at;
    if now < valid_from || now >= valid_until {
        return Err(RegistryError::Validity);
    }
    let parsed = parse_sigma_yaml(&combine_yaml(&raw.rules, &active)?)?;
    if !parsed.diagnostics.is_empty() {
        return Err(RegistryError::Diagnostics(parsed.diagnostics));
    }
    let rule_ids = validate_rules(&parsed, &active)?;
    let shared_count = parsed
        .filters
        .len()
        .checked_sub(active.len())
        .ok_or(RegistryError::RuleIdentity)?;
    let mut original = parsed.clone();
    original.filters.truncate(shared_count);
    let original_collection = expand_filters(&original)?;
    let mut effective = original.clone();
    let mut enforced = Vec::new();
    let mut observations = Vec::new();
    let mut budget = crate::qualification::InputBudget(16 * 1024 * 1024);
    for (revision, filter) in active.iter().zip(parsed.filters.iter().skip(shared_count)) {
        let [ConditionExpr::Not(candidate)] = filter.detection.conditions.as_slice() else {
            return Err(revision.invalid_filter());
        };
        let mut nodes = 0;
        if !guarded(candidate, &filter.detection.named, 0, &mut nodes)? {
            return Err(RegistryError::SiteGuard {
                id: revision.id.clone(),
            });
        }
        match revision.mode {
            ExceptionMode::Enforce => {
                effective.filters.push(filter.clone());
                enforced.push(*revision);
            }
            ExceptionMode::Observe => {
                let mut collection = original.clone();
                let mut positive = filter.clone();
                positive.detection.conditions = vec![(**candidate).clone()];
                positive.detection.condition_strings = vec![candidate.to_string()];
                collection.filters.push(positive);
                let mut collection = expand_filters(&collection)?;
                collection.rules.retain(|rule| {
                    rule.id
                        .as_ref()
                        .is_some_and(|id| revision.rule_ids.contains(id))
                });
                collection.correlations.clear();
                serde_json::to_writer(&mut budget, &collection)
                    .map_err(|source| RegistryError::Filter(FilterError::Serialization(source)))?;
                observations.push(PreparedObservation {
                    id: revision.id.clone(),
                    revision: revision.revision,
                    rule_ids: revision.rule_ids.clone(),
                    mode: revision.mode,
                    collection,
                });
            }
        }
    }
    let collection = expand_filters(&effective)?;
    let yaml = combine_yaml(&raw.rules, &enforced)?;
    Ok(PreparedPackage {
        version: 1,
        bytes: bytes.to_vec(),
        package_id: package_digest(bytes),
        scope: raw.scope,
        context: raw.context,
        generation: raw.snapshot.generation,
        valid_from,
        valid_until,
        yaml,
        rule_ids,
        collection,
        original_collection,
        observations,
    })
}

// Sufficient structural implication, never a parallel event evaluator. A positive
// conjunction needs one guarded term; every disjunction needs a guarded branch.
// Negative expressions and selectors do not establish a guard, but remain valid
// behavior under a separate positive site conjunct.
fn guarded(
    expression: &ConditionExpr,
    named: &std::collections::HashMap<String, Detection>,
    depth: usize,
    nodes: &mut usize,
) -> Result<bool, RegistryError> {
    *nodes += 1;
    if depth > 32 || *nodes > 16_384 {
        return Err(RegistryError::Limit);
    }
    match expression {
        ConditionExpr::Identifier(name) => named
            .get(name)
            .map_or(Ok(false), |d| detection_guard(d, depth + 1, nodes)),
        ConditionExpr::And(parts) | ConditionExpr::Or(parts) => {
            let mut any = false;
            let mut all = !parts.is_empty();
            for part in parts {
                let result = guarded(part, named, depth + 1, nodes)?;
                any |= result;
                all &= result;
            }
            Ok(if matches!(expression, ConditionExpr::And(_)) {
                any
            } else {
                all
            })
        }
        ConditionExpr::Not(part) => {
            guarded(part, named, depth + 1, nodes)?;
            Ok(false)
        }
        ConditionExpr::Selector { .. } => Ok(false),
    }
}
fn detection_guard(
    detection: &Detection,
    depth: usize,
    nodes: &mut usize,
) -> Result<bool, RegistryError> {
    *nodes += 1;
    if depth > 32 || *nodes > 16_384 {
        return Err(RegistryError::Limit);
    }
    match detection {
        Detection::AllOf(items) => Ok(items.iter().any(|item| {
            item.field.name.as_deref() == Some("site.id")
                && item.field.modifiers == [Modifier::Cased]
                && !item.values.is_empty()
                && item.values.iter().all(|v| match v {
                    SigmaValue::String(value) => value.as_plain().is_some_and(|s| site_id(&s)),
                    _ => false,
                })
        })),
        Detection::AnyOf(parts) | Detection::And(parts) => {
            let mut any = false;
            let mut all = !parts.is_empty();
            for part in parts {
                let result = detection_guard(part, depth + 1, nodes)?;
                any |= result;
                all &= result;
            }
            Ok(if matches!(detection, Detection::And(_)) {
                any
            } else {
                all
            })
        }
        _ => Ok(false),
    }
}
fn site_id(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}
