//! Convert physical sequences into homogeneous tagged-node arrays.
use super::{
    Compiler, ProjectionError, Shape, Value, cardinality, kind, sql_budget, str_literal, tuple,
};

impl Compiler {
    pub(super) fn array_nodes(
        &mut self,
        layout: &Value,
        member: &Shape,
        value: &str,
        path: cardinality::Path<'_>,
        id: usize,
    ) -> Result<(String, Vec<String>), ProjectionError> {
        if kind(layout)? == "list" {
            return Ok((
                self.mapped_nodes(
                    layout.get("items").ok_or(ProjectionError::Field)?,
                    member,
                    value,
                    path,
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
                &format!(
                    "concat({},{})",
                    path.prefix,
                    str_literal(&index.to_string())
                ),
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
                path,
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
        path: cardinality::Path<'_>,
        position: (usize, usize),
    ) -> Result<String, ProjectionError> {
        let (id, offset) = position;
        let raw = format!("__rsigma_item{id}");
        let index = format!("__rsigma_index{id}");
        let indexed = format!("concat({},toString({index}-1+{offset}))", path.prefix);
        let pointer = if path.scalar == "false" {
            indexed
        } else {
            format!("if({},{},{indexed})", path.scalar, path.parent)
        };
        let child = self.node_with_presence(
            item,
            member,
            &raw,
            &pointer,
            cardinality::Presence {
                ancestor_missing: "false",
                physical_present: "true",
                scalar_consumed: path.scalar,
            },
        )?;
        Ok(format!(
            "arrayMap(({raw},{index}) -> {child},{value},arrayEnumerate({value}))"
        ))
    }
}
