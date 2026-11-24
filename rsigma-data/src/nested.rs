//! Schema checks for the evaluator's explicit object scopes and positional paths.
use crate::{
    Contract, ScalarType,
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
        scope: Option<View<'a>>,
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
    fn resolve(&mut self, scope: Option<View<'a>>, name: &str, prefix: &str) -> Option<View<'a>> {
        let label = format!("{prefix}{name}");
        let shape = lookup(self.contract, scope, name);
        if shape.is_none() {
            self.report.issue("field_unmapped", Some(&label));
        } else {
            self.report.fields.insert(label.clone(), label);
        }
        shape
    }
    fn detection(&mut self, d: &Detection, scope: Option<View<'a>>, prefix: &str, depth: usize) {
        if !self.budget(depth) {
            return;
        }
        match d {
            Detection::AllOf(items) => {
                for item in items {
                    let field = item.field.name.as_deref();
                    let shape = if let Some(name) = field {
                        self.resolve(scope, name, prefix)
                    } else {
                        scope
                    };
                    let Some(shape) = shape else {
                        self.report.issue("detection_shape_unsupported", None);
                        continue;
                    };
                    if shape.kind == ScalarType::Object
                        && !item.field.modifiers.contains(&Modifier::Exists)
                        && !item.values.iter().all(|v| matches!(v, SigmaValue::Null))
                    {
                        self.report.issue("scalar_required", field);
                    }
                    if item.field.modifiers.contains(&Modifier::FieldRef) {
                        if shape.array || shape.kind == ScalarType::Object {
                            self.report.issue("fieldref_semantics_unsupported", field);
                            continue;
                        }
                        for value in &item.values {
                            let SigmaValue::String(name) = value else {
                                self.report.issue("fieldref_semantics_unsupported", field);
                                continue;
                            };
                            if let Some(other) = self.resolve(None, &name.original, "") {
                                let exact = !item.field.modifiers.iter().any(|m| {
                                    matches!(
                                        m,
                                        Modifier::Contains
                                            | Modifier::StartsWith
                                            | Modifier::EndsWith
                                    )
                                });
                                if other.array
                                    || other.kind == ScalarType::Object
                                    || (exact
                                        && (shape.nullable
                                            || other.nullable
                                            || shape.kind != other.kind
                                            || shape.kind == ScalarType::Float64))
                                {
                                    self.report.issue("fieldref_semantics_unsupported", field);
                                }
                            }
                        }
                    }
                }
            }
            Detection::ArrayMatch { field, body, .. } => {
                if let Some(shape) = self.resolve(scope, field, prefix) {
                    self.detection(
                        body,
                        Some(shape.member()),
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
            Detection::Keywords(_) => self.report.issue("detection_shape_unsupported", None),
        }
    }
}
