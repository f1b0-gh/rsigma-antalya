//! Descriptor-guided SQL reconstruction into the canonical tagged envelope.
use super::{kind, list, path_expression, pointers, raw, resolve, str_literal};
use crate::source::ecspect::{MAX_SQL, ProjectionError};
use rsigma_data::{Contract, ScalarType, Shape};
use serde_json::Value;

fn bind(name: &str, value: &str, body: &str) -> String {
    format!("arrayElement(arrayMap({name} -> {body},[{value}]),1)")
}
fn member(shape: &Shape) -> Shape {
    Shape {
        array: false,
        optional: false,
        nullable: shape.element_nullable,
        element_nullable: false,
        ..shape.clone()
    }
}
fn pointer_part(key: &str) -> String {
    key.replace('~', "~0").replace('/', "~1")
}
fn encoded_key(key: &str) -> String {
    format!(
        "k{}",
        key.bytes().map(|b| format!("{b:02x}")).collect::<String>()
    )
}
fn joined(terms: &[String], op: &str, empty: &str) -> String {
    if terms.is_empty() {
        empty.into()
    } else {
        terms
            .iter()
            .map(|s| format!("({s})"))
            .collect::<Vec<_>>()
            .join(op)
    }
}
fn object_json(parts: Vec<(String, String)>) -> String {
    let mut terms = vec![str_literal("{")];
    for (index, (key, value)) in parts.into_iter().enumerate() {
        terms.push(str_literal(&format!(
            "{}\"{}\":",
            if index == 0 { "" } else { "," },
            encoded_key(&key)
        )));
        terms.push(value);
    }
    terms.push(str_literal("}"));
    format!("concat({})", terms.join(","))
}
fn json_string(value: &str) -> String {
    // Antalya also escapes '/', U+2028 and U+2029; serde_json leaves them
    // literal. Split around escaped backslash pairs before normalizing so a
    // literal backslash followed by "u2028" cannot become a Unicode character.
    let pair = str_literal("\\\\");
    let mut chunk = "__rsigma_json_chunk".to_owned();
    for (escaped, literal) in [
        ("\\/", "/"),
        ("\\u2028", "\u{2028}"),
        ("\\u2029", "\u{2029}"),
    ] {
        chunk = format!(
            "replaceAll({chunk},{},{})",
            str_literal(escaped),
            str_literal(literal)
        );
    }
    format!(
        "arrayStringConcat(arrayMap(__rsigma_json_chunk -> {chunk},splitByString({pair},toJSONString({value}))),{pair})"
    )
}
fn scalar_type(layout: &Value, shape: &Shape) -> Result<&'static str, ProjectionError> {
    Ok(match (kind(layout)?, shape.kind) {
        ("string", ScalarType::String) => "String",
        ("bool", ScalarType::Bool) => "Bool",
        ("int64", ScalarType::Int64) => "Int64",
        ("uint64", ScalarType::UInt64) => "UInt64",
        ("uint64_decimal", ScalarType::UInt64) => "Decimal(20, 0)",
        ("float64", ScalarType::Float64) => "Float64",
        _ => return Err(ProjectionError::Field),
    })
}
fn child_layout<'a>(layout: &'a Value, key: &str) -> Result<&'a Value, ProjectionError> {
    layout
        .get("properties")
        .and_then(|p| p.get(key))
        .ok_or(ProjectionError::Field)
}
// Inspect types even when lists are empty or a parent is absent/null. Reading
// a typed default element does not assert that the logical element exists.
fn type_guards(
    layout: &Value,
    shape: &Shape,
    value: &str,
    out: &mut Vec<String>,
) -> Result<(), ProjectionError> {
    if shape.array {
        if kind(layout)? != "list" {
            return Err(ProjectionError::Field);
        }
        out.push(format!("NOT startsWith(toTypeName({value}),'Array(')"));
        type_guards(
            layout.get("items").ok_or(ProjectionError::Field)?,
            &member(shape),
            &format!("arrayElement({value},1)"),
            out,
        )?;
    } else if shape.kind == ScalarType::Object {
        if kind(layout)? != "object" {
            return Err(ProjectionError::Field);
        }
        out.push(format!("NOT startsWith(toTypeName({value}),'Tuple(')"));
        for (key, child) in &shape.properties {
            type_guards(
                child_layout(layout, key)?,
                child,
                &format!("tupleElement({value},{})", str_literal(key)),
                out,
            )?;
        }
    } else {
        let ty = scalar_type(layout, shape)?;
        out.push(format!(
            "toTypeName({value}) NOT IN ({},{})",
            str_literal(ty),
            str_literal(&format!("Nullable({ty})"))
        ));
    }
    Ok(())
}
// A projected object null bitmap is flattened by analytical tuple readers.
// Every declared child must still have its physical null/empty placeholder.
fn physical_empty(layout: &Value, value: &str, depth: usize) -> Result<String, ProjectionError> {
    if depth > 16 {
        return Err(ProjectionError::Limit);
    }
    match kind(layout)? {
        "list" => Ok(format!("empty({value})")),
        "object" => {
            let properties = layout
                .get("properties")
                .and_then(Value::as_object)
                .ok_or(ProjectionError::Field)?;
            let checks = properties
                .iter()
                .map(|(key, node)| {
                    physical_empty(
                        node,
                        &format!("tupleElement({value},{})", str_literal(key)),
                        depth + 1,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            Ok(joined(&checks, " AND ", "true"))
        }
        "string" | "bool" | "int64" | "uint64" | "uint64_decimal" | "float64" => {
            Ok(format!("isNull({value})"))
        }
        _ => Err(ProjectionError::Field),
    }
}
struct Compiler {
    next: usize,
}
impl Compiler {
    // Return (JSON text, invalid row). Children are bound once in each SQL
    // expression so nested arrays do not expand the generated plan exponentially.
    fn node(
        &mut self,
        layout: &Value,
        shape: &Shape,
        raw_value: &str,
        path: &str,
        ancestor_missing: &str,
    ) -> Result<String, ProjectionError> {
        let id = self.next;
        self.next += 1;
        let input = format!("__rsigma_n{id}");
        let state = format!("__rsigma_s{id}");
        let children = format!("__rsigma_c{id}");
        let value = format!("tupleElement({input},1)");
        let path_value = format!("tupleElement({input},2)");
        let nulls = raw("null_paths");
        let absents = raw("absent_paths");
        let scalars = raw("scalar_paths");
        let markers = format!("arrayConcat({nulls},{absents},{scalars})");
        let prefix = format!("concat({path_value},'/')");
        let descendant = format!(
            "arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}),{markers})"
        );
        let mut invalid = vec![
            format!("has({scalars},{path_value})"),
            format!(
                "{state} != 2 AND (NOT ({}) OR {descendant})",
                physical_empty(layout, &value, 0)?
            ),
        ];
        if !shape.optional {
            invalid.push(format!("{state}=0"));
        }
        if !shape.nullable {
            invalid.push(format!("{state}=1"));
        }
        let (payload, child_binding) = if shape.array {
            invalid.push(format!("{state}=2 AND length({value})>4096"));
            let item = layout.get("items").ok_or(ProjectionError::Field)?;
            let raw_item = format!("__rsigma_item{id}");
            let index = format!("__rsigma_index{id}");
            let child = self.node(
                item,
                &member(shape),
                &raw_item,
                &format!("concat({prefix},toString({index}-1))"),
                "false",
            )?;
            let nodes = format!(
                "arrayMap(({raw_item},{index}) -> {child},{value},arrayEnumerate({value}))"
            );
            let indices =
                format!("arrayMap(__rsigma_i -> toString(__rsigma_i-1),arrayEnumerate({value}))");
            let component = format!(
                "arrayElement(splitByChar('/',substring(__rsigma_marker,length({path_value})+2)),1)"
            );
            invalid.push(format!("{state}=2 AND (arrayExists(__rsigma_child -> tupleElement(__rsigma_child,2),{children}) OR arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({indices},{component}),{markers}))"));
            (
                format!(
                    "concat('{{\"t\":7,\"a\":[',arrayStringConcat(arrayMap(__rsigma_child -> tupleElement(__rsigma_child,1),{children}),','),']}}')"
                ),
                Some(nodes),
            )
        } else if shape.kind == ScalarType::Object {
            let mut nodes = Vec::new();
            let mut json = Vec::new();
            let mut bad = Vec::new();
            for (index, (key, child)) in shape.properties.iter().enumerate() {
                nodes.push(self.node(
                    child_layout(layout, key)?,
                    child,
                    &format!("tupleElement({value},{})", str_literal(key)),
                    &format!("concat({prefix},{})", str_literal(&pointer_part(key))),
                    "false",
                )?);
                let node = format!("tupleElement({children},{})", index + 1);
                json.push((key.clone(), format!("tupleElement({node},1)")));
                bad.push(format!("tupleElement({node},2)"));
            }
            let keys = layout
                .get("properties")
                .and_then(Value::as_object)
                .ok_or(ProjectionError::Field)?
                .keys()
                .map(|key| pointer_part(key))
                .collect::<Vec<_>>();
            let component = format!(
                "arrayElement(splitByChar('/',substring(__rsigma_marker,length({path_value})+2)),1)"
            );
            bad.push(format!("arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({},{component}),{markers})",list(&keys)));
            invalid.push(format!("{state}=2 AND ({})", joined(&bad, " OR ", "false")));
            (
                format!("concat('{{\"t\":6,\"o\":',{},'}}')", object_json(json)),
                Some(format!("tuple({})", nodes.join(","))),
            )
        } else {
            invalid.push(format!("{state}=2 AND (isNull({value}) OR {descendant})"));
            let (tag, key, encoded) = match shape.kind {
                ScalarType::String => {
                    invalid.push(format!(
                        "{state}=2 AND NOT ifNull(isValidUTF8({value}),true)"
                    ));
                    (
                        2,
                        "s",
                        json_string(&format!("concat('s:',ifNull({value},''))")),
                    )
                }
                ScalarType::Bool => (8, "b", format!("if(ifNull({value},false),'true','false')")),
                ScalarType::Int64 => (3, "i", format!("toString(ifNull({value},0))")),
                ScalarType::UInt64 => {
                    if kind(layout)? == "uint64_decimal" {
                        invalid.push(format!("{state}=2 AND ifNull({value}<0 OR {value}>toDecimal128('18446744073709551615',0),false)"));
                    }
                    (4, "u", format!("toString(toUInt64(ifNull({value},0)))"))
                }
                ScalarType::Float64 => {
                    invalid.push(format!("{state}=2 AND NOT ifNull(isFinite({value}),true)"));
                    (
                        5,
                        "f",
                        format!("toString(reinterpretAsUInt64(ifNull({value},toFloat64(0))))"),
                    )
                }
                ScalarType::Object => return Err(ProjectionError::Field),
            };
            (
                format!("concat('{{\"t\":{tag},\"{key}\":',{encoded},'}}')"),
                None,
            )
        };
        let json = format!("multiIf({state}=0,'{{\"t\":0}}',{state}=1,'{{\"t\":1}}',{payload})");
        let mut body = format!(
            "tuple({json},toUInt8({}))",
            joined(&invalid, " OR ", "false")
        );
        if let Some(binding) = child_binding {
            body = bind(&children, &binding, &body);
        }
        body = bind(
            &state,
            &format!(
                "toUInt8(multiIf({ancestor_missing} OR has({absents},{path_value}),0,has({nulls},{path_value}),1,2))"
            ),
            &body,
        );
        let result = bind(&input, &format!("tuple({raw_value},{path})"), &body);
        if result.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(result)
    }
}

pub(super) fn payload(
    layout: &Value,
    contract: &Contract,
) -> Result<(String, String), ProjectionError> {
    let mut compiler = Compiler { next: 0 };
    let mut checks = Vec::new();
    let mut nodes = Vec::new();
    let mut json = Vec::new();
    for (index, (name, field)) in contract.fields().iter().enumerate() {
        let path = field.path.iter().map(String::as_str).collect::<Vec<_>>();
        let descriptor = resolve(layout, &path)?;
        let value = path_expression(&path);
        let pointers = pointers(&path);
        let (leaf, ancestors) = pointers.split_last().ok_or(ProjectionError::Field)?;
        let shape = Shape {
            kind: field.kind,
            array: field.array,
            optional: field.optional,
            nullable: field.nullable,
            element_nullable: field.element_nullable,
            properties: field.properties.clone(),
        };
        type_guards(descriptor, &shape, &value, &mut checks)?;
        let missing = format!(
            "hasAny({},{}) OR hasAny({},{})",
            raw("null_paths"),
            list(ancestors),
            raw("absent_paths"),
            list(ancestors)
        );
        for ancestor in ancestors.iter().filter(|p| !p.is_empty()) {
            checks.push(format!("(has({},{}) OR has({},{})) AND arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{}),arrayConcat({},{},{}))",raw("null_paths"),str_literal(ancestor),raw("absent_paths"),str_literal(ancestor),str_literal(&format!("{ancestor}/")),raw("null_paths"),raw("absent_paths"),raw("scalar_paths")));
            checks.push(format!(
                "has({},{})",
                raw("scalar_paths"),
                str_literal(ancestor)
            ));
        }
        nodes.push(compiler.node(descriptor, &shape, &value, &str_literal(leaf), &missing)?);
        let node = format!("tupleElement(__rsigma_tagged,{})", index + 1);
        json.push((name.clone(), format!("tupleElement({node},1)")));
        checks.push(format!("tupleElement({node},2)"));
    }
    let envelope = format!(
        "concat('{{\"v\":1,\"c\":\"{}\",\"o\":',{},'}}')",
        contract.id(),
        object_json(json)
    );
    checks.push(format!("length({envelope})>1048576"));
    let input = format!("tuple({})", nodes.join(","));
    let value = bind("__rsigma_tagged", &input, &envelope);
    let invalid = bind("__rsigma_tagged", &input, &joined(&checks, " OR ", "false"));
    if value.len().saturating_add(invalid.len()) > MAX_SQL {
        return Err(ProjectionError::Limit);
    }
    Ok((value, invalid))
}
