//! Field and logsource checks for Detectr's native RSigma streaming profile.
use crate::{Contract, Error, Issue, Report, Result, RuleReport};
use rsigma_parser::{CorrelationCondition, SigmaCollection};
use std::collections::BTreeMap;

/// Validate original bytes before any occurrence is accepted.
///
/// # Errors
/// Returns a parsing or numeric error for invalid JSON, [Error::Event] for
/// non-object roots and [Error::Limit] for documents over 1 MiB or depth limits.
pub fn validate_original_json(bytes: &[u8]) -> Result<()> {
    if bytes.len() > 1024 * 1024 {
        return Err(Error::Limit);
    }
    let raw = serde_json::from_slice(bytes)?;
    if !crate::value::parse_raw(raw, 0)?.is_object() {
        return Err(Error::Event);
    }
    Ok(())
}

/// Check the logical fields of an already admitted native streaming package.
/// Detectr owns engine and correlation semantics. This report binds the projected corpus.
pub fn qualify_original_stream(contract: &Contract, collection: &SigmaCollection) -> Report {
    let mut report = Report {
        version: 1,
        contract_id: contract.id(),
        dataset: contract.dataset().into(),
        rules: Vec::new(),
        issues: Vec::new(),
    };
    if contract.json_string_column().is_none()
        || !collection.filters.is_empty()
        || !collection.diagnostics.is_empty()
    {
        report.issues.push(Issue {
            code: "unsupported_stream_profile".into(),
            field: None,
        });
    }
    let entry = |id: &Option<String>, title: &str| RuleReport {
        distinct_mode: Default::default(),
        rule: id.as_deref().unwrap_or(title).into(),
        compatible: true,
        fields: BTreeMap::new(),
        issues: Vec::new(),
    };
    for rule in &collection.rules {
        let mut r = entry(&rule.id, &rule.title);
        if !contract.logsource().matches(&rule.logsource) {
            r.issue("logsource_mismatch", None);
        }
        if crate::requirements::collect(&rule.detection).keywords {
            r.issue("whole_document_search_unavailable", None);
        }
        crate::nested::check(contract, &rule.detection, &mut r);
        check_fields(contract, &rule.fields, &mut r);
        report.rules.push(r);
    }
    for corr in &collection.correlations {
        let mut r = entry(&corr.id, &corr.title);
        check_fields(contract, &corr.fields, &mut r);
        check_fields(contract, &corr.group_by, &mut r);
        if let CorrelationCondition::Threshold {
            field: Some(fields),
            ..
        } = &corr.condition
        {
            check_fields(contract, fields, &mut r);
        }
        if !corr.aliases.is_empty() {
            r.issue("unsupported_stream_alias", None);
        }
        report.rules.push(r);
    }
    report
}
fn check_fields(contract: &Contract, names: &[String], report: &mut RuleReport) {
    for name in names {
        if crate::shape::lookup(contract, None, name).is_some() {
            report.fields.insert(name.clone(), name.clone());
        } else {
            report.issue("field_unmapped", Some(name));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[derive(Debug, thiserror::Error)]
    enum TestError {
        #[error(transparent)]
        Contract(#[from] Error),
        #[error(transparent)]
        Sigma(#[from] rsigma_parser::SigmaParserError),
    }
    #[test]
    fn whole_document_search_and_unmapped_paths_are_refused() -> std::result::Result<(), TestError>
    {
        let contract = Contract::from_json(br#"{"version":2,"dataset":"raw","logsource":{"product":"demo"},"json_string_column":"fields","fields":{"cmd":{"path":["cmd"],"type":"string"}}}"#)?;
        for (selection, expected) in [
            ("cmd: cat", None),
            ("process.command_line: cat", Some("field_unmapped")),
            ("['sudoers']", Some("whole_document_search_unavailable")),
        ] {
            let yaml = format!(
                "title: Stream\nlogsource:\n  product: demo\ndetection:\n  selection: {}\n  condition: selection\n",
                if selection.starts_with('[') {
                    selection.to_owned()
                } else {
                    format!("{{{selection}}}")
                }
            );
            let rules = rsigma_parser::parse_sigma_yaml(&yaml)?;
            let report = qualify_original_stream(&contract, &rules);
            assert_eq!(report.is_compatible(), expected.is_none());
            if let Some(code) = expected {
                assert!(
                    report
                        .rules
                        .iter()
                        .flat_map(|r| &r.issues)
                        .any(|i| i.code == code)
                );
            }
        }
        Ok(())
    }
}
