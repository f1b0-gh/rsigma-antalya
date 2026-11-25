//! Convert physical sequences into homogeneous tagged-node arrays.
use super::{Compiler, ProjectionError, Shape, Value, kind, sql_budget, str_literal, tuple};

impl Compiler {
    pub(super) fn array_nodes(
        &mut self,
        layout: &Value,
        member: &Shape,
        value: &str,
        prefix: &str,
        id: usize,
    ) -> Result<(String, Vec<String>), ProjectionError> {
        if kind(layout)? == "list" {
            return Ok((
                self.mapped_nodes(
                    layout.get("items").ok_or(ProjectionError::Field)?,
                    member,
                    value,
                    prefix,
                    (id, 0),
                )?,
                vec![format!("length({value})>4096")],
            ));
        }
        let slots = tuple::slots(layout)?;
        let guards = tuple::variable_guards(layout, value)?;
        let mut nodes = Vec::with_capacity(slots.len());
        for index in 0..slots.len() {
            let (item, raw) = tuple::element(layout, value, index)?;
            nodes.push(self.node(
                item,
                member,
                &raw,
                &format!("concat({prefix},{})", str_literal(&index.to_string())),
                "false",
                "true",
            )?);
            sql_budget(&nodes)?;
        }
        let fixed = if nodes.is_empty() {
            "CAST([] AS Array(Tuple(String,UInt8,UInt64)))".into()
        } else {
            format!(
                "arraySlice([{}],1,toUInt64(greatest(ifNull({},0),0)))",
                nodes.join(","),
                tuple::field(value, "length")
            )
        };
        let nodes = if let Some(tail) = layout.get("tail") {
            let tail = self.mapped_nodes(
                tail,
                member,
                &tuple::field(value, "tail"),
                prefix,
                (id, slots.len()),
            )?;
            format!("arrayConcat({fixed},{tail})")
        } else {
            fixed
        };
        Ok((nodes, guards))
    }

    fn mapped_nodes(
        &mut self,
        item: &Value,
        member: &Shape,
        value: &str,
        prefix: &str,
        position: (usize, usize),
    ) -> Result<String, ProjectionError> {
        let (id, offset) = position;
        let raw = format!("__rsigma_item{id}");
        let index = format!("__rsigma_index{id}");
        let child = self.node(
            item,
            member,
            &raw,
            &format!("concat({prefix},toString({index}-1+{offset}))"),
            "false",
            "true",
        )?;
        Ok(format!(
            "arrayMap(({raw},{index}) -> {child},{value},arrayEnumerate({value}))"
        ))
    }
}
