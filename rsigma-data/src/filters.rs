//! Strict, bounded filter expansion shared by qualification and deployment.
use rsigma_parser::{ConditionExpr, FilterRuleTarget, LogSource, SigmaCollection};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, thiserror::Error)]
pub enum FilterError {
    #[error("filter expansion exceeds its input or expansion budget")]
    Limit,
    #[error("filter input contains parser diagnostics")]
    Diagnostics,
    #[error("filter target is unresolved, ambiguous, or is not a detection")]
    Target,
    #[error("filter logsource does not match its declared target")]
    Logsource,
    #[error("filter and target use incompatible Sigma versions or taxonomies")]
    Version,
    #[error("filter detection is empty or malformed")]
    Detection,
    #[error("filter namespace collides with a detection selection")]
    Namespace,
    #[error("custom runtime filter behavior is unsupported")]
    Runtime,
    #[error("filter input serialization failed")]
    Serialization(#[source] serde_json::Error),
}
/// Expand only validated filters, before mapping. The returned collection has no
/// filters, so converters/evaluators cannot apply them a second time. Stable IDs
/// and names are accepted; deprecated title-only references are refused.
pub fn expand_filters(collection: &SigmaCollection) -> Result<SigmaCollection, FilterError> {
    if collection.len() > 1024 {
        return Err(FilterError::Limit);
    }
    if !collection.diagnostics.is_empty() {
        return Err(FilterError::Diagnostics);
    }
    let input_size = size(collection)?;
    if collection.filters.is_empty() {
        return Ok(collection.clone());
    }
    let mut references: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
    for (i, (id, name)) in collection
        .rules
        .iter()
        .map(|r| (&r.id, &r.name))
        .chain(collection.correlations.iter().map(|r| (&r.id, &r.name)))
        .enumerate()
    {
        for key in id.iter().chain(name.iter()) {
            references.entry(key).or_default().insert(i);
        }
    }
    if collection
        .rules
        .iter()
        .any(|r| r.detection.named.keys().any(|n| n.starts_with("__filter_")))
    {
        return Err(FilterError::Namespace);
    }
    let mut expansion = input_size;
    for filter in &collection.filters {
        if filter
            .custom_attributes
            .keys()
            .any(|k| k.starts_with("clickhouse.") || k.starts_with("rsigma."))
        {
            return Err(FilterError::Runtime);
        }
        let source = filter.logsource.as_ref().ok_or(FilterError::Logsource)?;
        if !source.custom.is_empty() {
            return Err(FilterError::Logsource);
        }
        if filter.detection.named.is_empty() || filter.detection.conditions.len() != 1 {
            return Err(FilterError::Detection);
        }
        let mut stack = filter
            .detection
            .conditions
            .iter()
            .map(|c| (c, 0))
            .collect::<Vec<_>>();
        let mut nodes = 0;
        while let Some((condition, depth)) = stack.pop() {
            nodes += 1;
            if depth > 32 || nodes > 16384 {
                return Err(FilterError::Limit);
            }
            match condition {
                ConditionExpr::Identifier(name) if !filter.detection.named.contains_key(name) => {
                    return Err(FilterError::Detection);
                }
                ConditionExpr::And(parts) | ConditionExpr::Or(parts) => {
                    stack.extend(parts.iter().map(|p| (p, depth + 1)))
                }
                ConditionExpr::Not(part) => stack.push((part, depth + 1)),
                _ => {}
            }
        }
        let targets = match &filter.rules {
            FilterRuleTarget::Any => collection
                .rules
                .iter()
                .enumerate()
                .filter(|(_, r)| matches(source, &r.logsource))
                .map(|(i, _)| i)
                .collect::<BTreeSet<_>>(),
            FilterRuleTarget::Specific(names) => {
                let mut targets = BTreeSet::new();
                for name in names {
                    let found = references.get(name.as_str()).ok_or(FilterError::Target)?;
                    if found.len() != 1 {
                        return Err(FilterError::Target);
                    }
                    let i = *found.first().ok_or(FilterError::Target)?;
                    if i >= collection.rules.len() {
                        return Err(FilterError::Target);
                    }
                    if !matches(source, &collection.rules[i].logsource) {
                        return Err(FilterError::Logsource);
                    }
                    targets.insert(i);
                }
                targets
            }
        };
        if targets.is_empty() {
            return Err(FilterError::Target);
        }
        for i in &targets {
            let rule = &collection.rules[*i];
            let floor = rsigma_parser::version::SPEC_VERSION_FLOOR;
            if rule.sigma_version.unwrap_or(floor) != filter.sigma_version.unwrap_or(floor)
                || rule.taxonomy != filter.taxonomy
            {
                return Err(FilterError::Version);
            }
        }
        expansion = expansion.saturating_add(size(filter)?.saturating_mul(targets.len()));
        if expansion > 4 * 1024 * 1024 {
            return Err(FilterError::Limit);
        }
    }
    let mut expanded = collection.clone();
    expanded.rules = rsigma_eval::apply_filters(collection);
    expanded.filters.clear();
    size(&expanded)?;
    Ok(expanded)
}
fn matches(filter: &LogSource, rule: &LogSource) -> bool {
    [
        (&filter.category, &rule.category),
        (&filter.product, &rule.product),
        (&filter.service, &rule.service),
    ]
    .into_iter()
    .all(|(f, r)| {
        f.as_ref()
            .is_none_or(|f| r.as_ref().is_some_and(|r| f.eq_ignore_ascii_case(r)))
    })
}
fn size(value: &impl serde::Serialize) -> Result<usize, FilterError> {
    let mut writer = crate::qualification::InputBudget(4 * 1024 * 1024);
    serde_json::to_writer(&mut writer, value).map_err(FilterError::Serialization)?;
    Ok(4 * 1024 * 1024 - writer.0)
}
