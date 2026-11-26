//! Schema checks for the evaluator's explicit object scopes and positional paths.
use crate::{
    Contract,
    qualification::RuleReport,
    shape::{View, lookup},
};
use rsigma_parser::{ConditionExpr, Detection, Detections, Modifier, SigmaValue};
use std::collections::HashMap;

pub(crate) fn check(contract: &Contract, detections: &Detections, report: &mut RuleReport) {
    let mut checker = Checker {
        contract,
        report,
        work: 0,
    };
    for expr in &detections.conditions {
        checker.condition(expr, &detections.named, None, "", 0);
    }
}
struct Checker<'a, 'b> {
    contract: &'a Contract,
    report: &'b mut RuleReport,
    work: usize,
}
impl<'a> Checker<'a, '_> {
    fn budget(&mut self, depth: usize) -> bool {
        self.work = self.work.saturating_add(1);
        if depth > 32 || self.work > 16384 {
            self.report.issue("detection_shape_limit", None);
            false
        } else {
            true
        }
    }
    fn condition(
        &mut self,
        expr: &ConditionExpr,
        named: &HashMap<String, Detection>,
        scope: Option<&[View<'a>]>,
        prefix: &str,
        depth: usize,
    ) {
        if !self.budget(depth) {
            return;
        }
        match expr {
            ConditionExpr::Identifier(name) => {
                if let Some(d) = named.get(name) {
                    self.detection(d, scope, prefix, depth + 1)
                } else {
                    self.report.issue("detection_shape_unsupported", None)
                }
            }
            ConditionExpr::And(items) | ConditionExpr::Or(items) => {
                for e in items {
                    self.condition(e, named, scope, prefix, depth + 1)
                }
            }
            ConditionExpr::Not(e) => self.condition(e, named, scope, prefix, depth + 1),
            ConditionExpr::Selector { pattern, .. } => {
                let mut found = false;
                for (name, d) in named {
                    if pattern.matches_detection_name(name) {
                        found = true;
                        self.detection(d, scope, prefix, depth + 1)
                    }
                }
                if !found {
                    self.report.issue("detection_shape_unsupported", None)
                }
            }
        }
    }
    fn resolve(
        &mut self,
        scope: Option<&[View<'a>]>,
        name: &str,
        prefix: &str,
    ) -> Option<Vec<View<'a>>> {
        let label = format!("{prefix}{name}");
        let shape = lookup(self.contract, scope, name);
        if shape.is_none() {
            self.report.issue("field_unmapped", Some(&label));
        } else {
            self.report.fields.insert(label.clone(), label);
        }
        shape
    }
    fn detection(&mut self, d: &Detection, scope: Option<&[View<'a>]>, prefix: &str, depth: usize) {
        if !self.budget(depth) {
            return;
        }
        match d {
            Detection::AllOf(items) => {
                for item in items {
                    let field = item.field.name.as_deref();
                    if field.is_none() && scope.is_none() {
                        // Root field-less items search the complete projected event.
                        continue;
                    }
                    let shape = if let Some(name) = field {
                        self.resolve(scope, name, prefix)
                    } else {
                        scope.map(<[View<'_>]>::to_vec)
                    };
                    let Some(shape) = shape else {
                        self.report.issue("detection_shape_unsupported", None);
                        continue;
                    };
                    let field_ref = item.field.modifiers.contains(&Modifier::FieldRef);
                    if !shape.is_empty()
                        && shape.iter().all(|v| v.object_only())
                        && !field_ref
                        && !item.field.modifiers.contains(&Modifier::Exists)
                        && !item.values.iter().all(|v| matches!(v, SigmaValue::Null))
                    {
                        self.report.issue("scalar_required", field);
                    }
                    if field_ref {
                        for value in &item.values {
                            let SigmaValue::String(name) = value else {
                                self.report.issue("fieldref_semantics_unsupported", field);
                                continue;
                            };
                            self.resolve(None, &name.original, "");
                        }
                    }
                }
            }
            Detection::ArrayMatch { field, body, .. } => {
                if let Some(shape) = self.resolve(scope, field, prefix) {
                    let members: Vec<_> = shape.into_iter().flat_map(View::members).collect();
                    self.detection(
                        body,
                        Some(&members),
                        &format!("{prefix}{field}[member]."),
                        depth + 1,
                    );
                }
            }
            Detection::AnyOf(items) | Detection::And(items) => {
                for item in items {
                    self.detection(item, scope, prefix, depth + 1)
                }
            }
            Detection::Conditional { named, condition } => {
                self.condition(condition, named, scope, prefix, depth + 1)
            }
            Detection::Keywords(_) => {}
        }
    }
}
