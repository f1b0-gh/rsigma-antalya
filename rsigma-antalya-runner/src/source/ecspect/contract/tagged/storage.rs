//! Shared typed fragments are owned by one original document occurrence each.
use super::{ProjectionError, Value, bind, kind, raw, str_literal, tree, tuple};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Default)]
pub(super) struct Storage {
    pools: BTreeSet<tree::Unsigned>,
}
pub(super) const NO_USES: &str = "CAST([],'Array(Tuple(String,Int64,String))')";
impl Storage {
    pub(super) fn new(layout: &Value) -> Result<Self, ProjectionError> {
        fn visit(
            node: &Value,
            counts: &mut BTreeMap<tree::Unsigned, u8>,
            depth: usize,
        ) -> Result<(), ProjectionError> {
            if depth > 16 {
                return Err(ProjectionError::Limit);
            }
            if kind(node)? == "tree" {
                let count = counts.entry(tree::Unsigned::parse(node)?).or_default();
                *count = count.saturating_add(1).min(2);
            }
            for key in ["properties", "arms"] {
                if let Some(children) = node.get(key).and_then(Value::as_object) {
                    for child in children.values() {
                        visit(child, counts, depth + 1)?;
                    }
                }
            }
            for key in ["items", "values", "tail"] {
                if let Some(child) = node.get(key) {
                    if let Some(children) = child.as_array() {
                        for child in children {
                            visit(child, counts, depth + 1)?;
                        }
                    } else {
                        visit(child, counts, depth + 1)?;
                    }
                }
            }
            Ok(())
        }
        let mut counts = BTreeMap::new();
        visit(layout, &mut counts, 0)?;
        Ok(Self {
            pools: counts
                .into_iter()
                .filter_map(|(p, n)| (n >= 2).then_some(p))
                .collect(),
        })
    }
    pub(super) fn policy(&self, layout: &Value) -> Result<Option<tree::Unsigned>, ProjectionError> {
        if kind(layout)? != "tree" {
            return Ok(None);
        }
        let policy = tree::Unsigned::parse(layout)?;
        Ok(self.pools.contains(&policy).then_some(policy))
    }
    pub(super) fn pool(policy: tree::Unsigned) -> String {
        raw(&format!("fragments_{}", policy.name()))
    }
    pub(super) fn decoded_pool(policy: tree::Unsigned) -> String {
        format!("__rs_tp_{}", policy.name())
    }
    pub(super) fn bind_pools(&self, mut body: String) -> Result<String, ProjectionError> {
        for policy in self.pools.iter().rev() {
            let layout = serde_json::json!({"type":"tree","unsigned":policy.name()});
            let decoded = tree::decode(&layout, "p.nodes", 0)?;
            let values = format!(
                "arrayMap(p -> tuple(p.path,{decoded}),{})",
                Self::pool(*policy)
            );
            body = bind(&Self::decoded_pool(*policy), &values, &body);
        }
        Ok(body)
    }
    pub(super) fn guards(
        &self,
        uses: &str,
        types: &mut Vec<String>,
    ) -> Result<Vec<String>, ProjectionError> {
        let mut checks = Vec::new();
        // An occurrence cannot be shared across policies either.
        checks.push(format!(
            "length(arrayDistinct(arrayMap(u -> u.3,{uses})))!=length({uses})"
        ));
        for policy in &self.pools {
            let pool = Self::pool(*policy);
            let entry = format!("arrayElement({pool},1)");
            types.push(format!("NOT startsWith(toTypeName({pool}),'Array(Tuple(')"));
            types.push(format!("arraySort(tupleNames({entry}))!=['nodes','path']"));
            types.push(format!(
                "toTypeName({}) NOT IN ('String','Nullable(String)')",
                tuple::field(&entry, "path")
            ));
            tree::types(
                &serde_json::json!({"type":"tree","unsigned":policy.name()}),
                &tuple::field(&entry, "nodes"),
                types,
            )?;
            let name = str_literal(policy.name());
            let selected = format!("arrayFilter(u -> u.1={name},{uses})");
            // Each selected node checked its own range and exact pointer. A
            // unique ledger covering every index also rejects unused entries.
            checks.push(format!("length({selected})!=length({pool}) OR length(arrayDistinct(arrayMap(u -> u.2,{selected})))!=length({pool})"));
        }
        Ok(checks)
    }
}
