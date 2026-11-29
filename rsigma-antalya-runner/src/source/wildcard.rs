//! Only a complete, positive native scalar predicate can authorize file pruning.

use super::{SourceManifest, SourceSpec, SourceVersion};
use rsigma_convert::{Backend, ConversionState, backends::clickhouse::ClickHouseBackend};
use rsigma_ir::{IrMatcher, IrPatternPart, IrStrOp, LowerOptions, lower::lower_detection_item};
use rsigma_parser::{ConditionExpr, Detection, Modifier, SigmaCollection};
use std::sync::Arc;

impl SourceManifest {
    /// Attach host-authenticated ASCII coverage for an immutable physical field.
    /// Each scan still requires its independent, checked snapshot identity proof.
    /// Replay can use this index after the host reattaches both capabilities.
    pub fn with_wildcard_index(
        mut self,
        index: Arc<crate::wildcard::AuthenticatedFileIndex>,
    ) -> Self {
        self.wildcard_index = Some(index);
        self
    }

    pub(super) fn wildcard_guard(&self, collection: &SigmaCollection) -> Option<(String, String)> {
        let index = self.wildcard_index.as_ref()?;
        let [source] = self.sources.as_slice() else {
            return None;
        };
        let SourceVersion::Iceberg {
            table_uuid,
            snapshot_id,
        } = source.version
        else {
            return None;
        };
        let (field, literal, predicate) = native_contains(collection, source)?;
        let guard = index.file_guard(table_uuid, snapshot_id, &field, &literal)?;
        Some((predicate, guard))
    }
}

fn native_contains(
    collection: &SigmaCollection,
    source: &SourceSpec,
) -> Option<(String, String, String)> {
    let [rule] = collection.rules.as_slice() else {
        return None;
    };
    if !collection.correlations.is_empty()
        || !collection.filters.is_empty()
        || !rule.fields.is_empty()
        || rule.detection.named.len() != 1
        || source.projection.is_some()
        || source.column_mapping.is_some()
        || source.columns.contains_key("_path")
    {
        return None;
    }
    let [ConditionExpr::Identifier(selection)] = rule.detection.conditions.as_slice() else {
        return None;
    };
    let Detection::AllOf(items) = rule.detection.named.get(selection)? else {
        return None;
    };
    let [item] = items.as_slice() else {
        return None;
    };
    if item.field.modifiers.as_slice() != [Modifier::Contains] || item.values.len() != 1 {
        return None;
    }
    let item = lower_detection_item(item, &LowerOptions::default()).ok()?;
    let field = item.field.as_ref()?;
    let IrMatcher::Str {
        op: IrStrOp::Contains,
        case_insensitive: true,
        pattern,
    } = &item.matcher
    else {
        return None;
    };
    let [IrPatternPart::Literal(literal)] = pattern.parts.as_slice() else {
        return None;
    };
    if !matches!(
        source.columns.get(field)?.as_str(),
        "String" | "Nullable(String)"
    ) {
        return None;
    }
    // The ordinary converter emits some names bare. Qualify only familiar
    // bare column spellings. In particular, NULL, true, inf and SQL aliases
    // can denote expressions even if the source contains a column of that name.
    let ident = rsigma_convert::backends::clickhouse::quote_ident(field).ok()?;
    if ident == *field
        && !matches!(
            field.to_ascii_lowercase().as_str(),
            "e" | "user"
                | "message"
                | "commandline"
                | "image"
                | "host"
                | "url"
                | "event_id"
                | "process_name"
        )
    {
        return None;
    }
    // Use the default native renderer, independently of the deployment's
    // options. The caller compares the whole rendered SELECT with this leaf.
    let predicate = ClickHouseBackend::new()
        .convert_ir_detection_item(&item, &mut ConversionState::default())
        .ok()?;
    Some((field.clone(), literal.clone(), predicate))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{
        ScanWindow, SourceError, SourceManifest, planning_tests::PlanningTestError, prepare_scan,
    };
    use rsigma_parser::parse_sigma_yaml;

    fn source(extra: (&str, &str)) -> Result<SourceSpec, SourceError> {
        SourceSpec::new(
            "default".into(),
            "logs".into(),
            SourceVersion::Iceberg {
                table_uuid: uuid::Uuid::from_u128(1),
                snapshot_id: 17,
            },
            [
                ("tenant", "String"),
                ("event_id", "String"),
                ("ts", "DateTime64(6)"),
                extra,
            ]
            .into_iter()
            .map(|(name, ty)| (name.into(), ty.into()))
            .collect(),
        )
    }

    fn detection(
        text: &str,
        condition: &str,
    ) -> Result<SigmaCollection, rsigma_parser::SigmaParserError> {
        parse_sigma_yaml(&format!(
            "title: file guard\nid: 49f487da-7466-4025-9ee0-55ac847e418c\nlogsource: {{category: test}}\ndetection:\n  s: {text}\n  condition: {condition}"
        ))
    }

    #[test]
    fn expected_leaf_matches_the_complete_native_detection() -> Result<(), PlanningTestError> {
        for field in ["host", "url", "process.name"] {
            let spec = source((field, "Nullable(String)"))?;
            let rules = detection(&format!("{{{field}|contains: \"TeSt\"}}"), "s")?;
            let (actual_field, literal, predicate) =
                native_contains(&rules, &spec).ok_or(SourceError::Schema)?;
            assert_eq!(actual_field, field);
            assert_eq!(literal, "TeSt");
            let manifest = SourceManifest::new(
                "logs".into(),
                "a".into(),
                "tenant".into(),
                "event_id".into(),
                "ts".into(),
                vec![spec],
            )?;
            let draft = prepare_scan(&rules, &manifest, ScanWindow::new(2, 10, 0)?)?
                .pop()
                .ok_or(SourceError::Schema)?;
            assert!(
                draft
                    .sql()
                    .ends_with(&format!("SELECT * FROM __rsigma_input WHERE {predicate})"))
            );
        }
        Ok(())
    }

    #[test]
    fn unsupported_conditions_and_carriers_keep_the_ordinary_scan() -> Result<(), PlanningTestError>
    {
        let spec = source(("host", "String"))?;
        for (selection, condition) in [
            ("{host|contains: needle}", "not s"),
            ("{host|contains: needle}", "s or s"),
            ("{host|contains: 'ab*cd'}", "s"),
            ("{host|contains: [needle, other]}", "s"),
            ("{host|contains|cased: needle}", "s"),
            ("{host|base64|contains: needle}", "s"),
            ("{host|contains: needle, event_id: one}", "s"),
        ] {
            let rules = detection(selection, condition)?;
            assert!(rules.diagnostics.is_empty(), "{selection}, {condition}");
            assert_eq!(rules.rules.len(), 1);
            assert!(
                native_contains(&rules, &spec).is_none(),
                "{selection}, {condition}"
            );
        }
        let rules = detection("{host|contains: needle}", "s")?;
        for ty in ["Array(String)", "UUID", "Int64"] {
            assert!(native_contains(&rules, &source(("host", ty))?).is_none());
        }
        let ambiguous = detection("{'true|contains': needle}", "s")?;
        assert!(native_contains(&ambiguous, &source(("true", "String"))?).is_none());
        let mut shadowed = spec;
        shadowed.columns.insert("_path".into(), "String".into());
        assert!(native_contains(&rules, &shadowed).is_none());
        Ok(())
    }
}
