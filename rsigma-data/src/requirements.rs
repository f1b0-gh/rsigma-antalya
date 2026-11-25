use rsigma_parser::{ConditionExpr, Detection, Detections, Modifier, SigmaValue};
use std::collections::BTreeSet;

#[derive(Default)]
pub(crate) struct Requirements {
    pub fields: BTreeSet<String>,
    pub unsupported: bool,
    pub keywords: bool,
    pub exists: BTreeSet<String>,
    pub exact_refs: BTreeSet<(String, String)>,
    pub expansion: usize,
}
pub(crate) fn collect(detections: &Detections) -> Requirements {
    let mut r = Requirements::default();
    for expr in &detections.conditions {
        condition(expr, &detections.named, &mut r, 0);
    }
    r
}
fn condition(
    expr: &ConditionExpr,
    named: &std::collections::HashMap<String, Detection>,
    r: &mut Requirements,
    depth: usize,
) {
    if depth > 32 {
        r.unsupported = true;
        return;
    }
    match expr {
        ConditionExpr::Identifier(name) => {
            if let Some(d) = named.get(name) {
                detection(d, r, depth + 1)
            } else {
                r.unsupported = true;
            }
        }
        ConditionExpr::And(v) | ConditionExpr::Or(v) => {
            for e in v {
                condition(e, named, r, depth + 1)
            }
        }
        ConditionExpr::Not(e) => condition(e, named, r, depth + 1),
        ConditionExpr::Selector { pattern, .. } => {
            let mut found = false;
            for (name, d) in named {
                if pattern.matches_detection_name(name) {
                    found = true;
                    detection(d, r, depth + 1);
                }
            }
            if !found {
                r.unsupported = true;
            }
        }
    }
}
fn detection(d: &Detection, r: &mut Requirements, depth: usize) {
    if depth > 32 {
        r.unsupported = true;
        return;
    }
    r.expansion = r.expansion.saturating_add(1);
    match d {
        Detection::AllOf(items) => {
            for item in items {
                if let Some(name) = &item.field.name {
                    r.fields.insert(name.clone());
                    if item.field.modifiers.contains(&Modifier::Exists) {
                        r.exists.insert(name.clone());
                    }
                } else {
                    r.keywords = true;
                    r.unsupported = true;
                }
                if item.field.modifiers.contains(&Modifier::FieldRef) {
                    for v in &item.values {
                        if let SigmaValue::String(s) = v {
                            r.fields.insert(s.original.clone());
                            if !item.field.modifiers.iter().any(|m| {
                                matches!(
                                    m,
                                    Modifier::Contains | Modifier::StartsWith | Modifier::EndsWith
                                )
                            }) && let Some(name) = &item.field.name
                            {
                                r.exact_refs.insert((name.clone(), s.original.clone()));
                            }
                        } else {
                            r.unsupported = true;
                        }
                    }
                }
            }
        }
        Detection::AnyOf(ds) | Detection::And(ds) => {
            for d in ds {
                detection(d, r, depth + 1)
            }
        }
        Detection::Conditional {
            named,
            condition: expr,
        } => condition(expr, named, r, depth + 1),
        Detection::Keywords(_) => {
            r.keywords = true;
            r.unsupported = true;
        }
        Detection::ArrayMatch { .. } => r.unsupported = true,
    }
}
