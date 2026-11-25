//! Descriptor-guided SQL reconstruction into the canonical tagged envelope.
use super::super::json::string as json_string;
use super::{kind, list, pointers, raw, str_literal};
use crate::source::ecspect::{MAX_SQL, ProjectionError};
use rsigma_data::{Contract, ScalarType, Shape};
use serde_json::Value;
mod cardinality;
mod object;
mod original;
mod physical;
mod sequence;
mod storage;
mod tree;
mod tuple;

fn bind(name: &str, value: &str, body: &str) -> String {
    format!("arrayElement(arrayMap({name} -> {body},[{value}]),1)")
}
fn member(shape: &Shape) -> Result<Shape, ProjectionError> {
    if shape.kind == ScalarType::Array {
        return shape
            .items
            .as_deref()
            .cloned()
            .ok_or(ProjectionError::Field);
    }
    Ok(Shape {
        array: false,
        scalar_or_array: false,
        optional: false,
        nullable: shape.element_nullable,
        element_nullable: false,
        ..shape.clone()
    })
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

fn sql_budget(parts: &[String]) -> Result<(), ProjectionError> {
    let mut bytes = 0usize;
    for part in parts {
        bytes = bytes
            .checked_add(part.len())
            .ok_or(ProjectionError::Limit)?;
        if bytes > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
    }
    Ok(())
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

fn scalar_type(layout: &Value, shape: &Shape) -> Result<&'static str, ProjectionError> {
    Ok(match (kind(layout)?, shape.kind) {
        ("string", ScalarType::String) => "String",
        ("bool", ScalarType::Bool) => "Bool",
        ("int64", ScalarType::Int64 | ScalarType::UInt64 | ScalarType::Number) => "Int64",
        ("uint64", ScalarType::Int64 | ScalarType::UInt64 | ScalarType::Number) => "UInt64",
        ("uint64_decimal", ScalarType::Int64 | ScalarType::UInt64 | ScalarType::Number) => {
            "Decimal(20, 0)"
        }
        ("float64", ScalarType::Float64 | ScalarType::Number) => "Float64",
        _ => return Err(ProjectionError::Field),
    })
}
// Inspect types even when lists are empty or a parent is absent/null. Reading
// a typed default element does not assert that the logical element exists.
fn type_guards(
    layout: &Value,
    shape: &Shape,
    value: &str,
    out: &mut Vec<String>,
) -> Result<(), ProjectionError> {
    let wrapped = cardinality::wrapped(layout, shape)?;
    if shape.scalar_or_array {
        let mut normalized = shape.clone();
        normalized.scalar_or_array = false;
        normalized.array = cardinality::sequence(layout)?;
        return type_guards(layout, &normalized, value, out);
    }
    if wrapped {
        out.extend(tuple::types(layout, value)?);
        return type_guards(
            layout.get("items").ok_or(ProjectionError::Field)?,
            &member(shape)?,
            &format!("arrayElement({value},1)"),
            out,
        );
    }
    if shape.array || shape.kind == ScalarType::Array {
        let member = member(shape)?;
        out.extend(tuple::types(layout, value)?);
        if kind(layout)? == "list" {
            type_guards(
                layout.get("items").ok_or(ProjectionError::Field)?,
                &member,
                &format!("arrayElement({value},1)"),
                out,
            )?;
        } else {
            for index in 0..tuple::slots(layout)?.len() {
                let (item, value) = tuple::element(layout, value, index)?;
                type_guards(item, &member, &value, out)?;
            }
            if let Some(tail) = layout.get("tail") {
                type_guards(
                    tail,
                    &member,
                    &format!("arrayElement({},1)", tuple::field(value, "tail")),
                    out,
                )?;
            }
        }
    } else if shape.kind == ScalarType::Tuple {
        out.extend(tuple::types(layout, value)?);
        if shape.elements.is_empty() && kind(layout)? == "list" {
            physical::types(
                layout.get("items").ok_or(ProjectionError::Field)?,
                &format!("arrayElement({value},1)"),
                out,
                0,
            )?;
        }
        for (index, child) in shape.elements.iter().enumerate() {
            let (layout, value) = tuple::element(layout, value, index)?;
            type_guards(layout, child, &value, out)?;
        }
    } else if shape.kind == ScalarType::Object {
        out.extend(object::types(layout, value)?);
        for (key, child) in &shape.properties {
            let property = object::property(layout, value, key)?;
            type_guards(property.layout, child, &property.value, out)?;
        }
    } else {
        let ty = scalar_type(layout, shape)?;
        out.push(format!(
            "toTypeName({value}) NOT IN ({},{})",
            str_literal(ty),
            str_literal(&format!("Nullable({ty})"))
        ));
    }
    sql_budget(out)
}
// A projected object null bitmap is flattened by analytical tuple readers.
// Every declared child must still have its physical null/empty placeholder.
fn physical_empty(layout: &Value, value: &str, depth: usize) -> Result<String, ProjectionError> {
    physical_empty_with(layout, value, depth, &storage::Storage::default())
}
fn physical_empty_with(
    layout: &Value,
    value: &str,
    depth: usize,
    storage: &storage::Storage,
) -> Result<String, ProjectionError> {
    if depth > 16 {
        return Err(ProjectionError::Limit);
    }
    match kind(layout)? {
        "list" | "map" => Ok(format!("empty({value})")),
        "timestamp_ns" => Ok(super::super::timestamp::empty(value)),
        "tree" => Ok(if storage.policy(layout)?.is_some() {
            format!("isNull({value})")
        } else {
            format!("empty({value})")
        }),
        "tuple" => tuple::empty_with(layout, value, depth, storage),
        "object" | "mixed_object" => {
            let properties = layout
                .get("properties")
                .and_then(Value::as_object)
                .ok_or(ProjectionError::Field)?;
            let mut checks = properties
                .iter()
                .map(|(key, node)| {
                    let property = object::property(layout, value, key)?;
                    physical_empty_with(node, &property.value, depth + 1, storage)
                })
                .collect::<Result<Vec<_>, _>>()?;
            if kind(layout)? == "mixed_object" {
                checks.push(format!("empty(tupleElement({value},'extras'))"));
            }
            Ok(joined(&checks, " AND ", "true"))
        }
        "string" | "bool" | "int64" | "uint64" | "uint64_decimal" | "float64" => {
            Ok(format!("isNull({value})"))
        }
        "variant" => {
            let (arms, compact) = original::arms(layout)?;
            let mut checks = Vec::new();
            if !compact {
                // Iceberg flattens the required tag of an absent/null parent to
                // an empty String; direct Parquet can retain NULL. Neither is
                // an active arm hash. Child payloads must still be empty.
                checks.push(format!("empty(ifNull({},''))", tuple::field(value, "tag")));
            }
            for (name, arm) in arms {
                let key = if compact { kind(arm)? } else { name };
                checks.push(physical_empty_with(
                    arm,
                    &tuple::field(value, key),
                    depth + 1,
                    storage,
                )?);
            }
            Ok(joined(&checks, " AND ", "true"))
        }
        _ => Err(ProjectionError::Field),
    }
}
struct Compiler {
    next: usize,
}
impl Compiler {
    // Return (JSON text, invalid row, canonical projection charge). Bind each
    // child once so recursive arrays do not expand the plan exponentially.
    // Charges mirror rsigma_data::shape plus measurement of selected values:
    // 128 per cell/value, 16 per source node, and UTF-8 key/string bytes.
    // Original SDK admission must still bound unselected source content.
    fn node(
        &mut self,
        layout: &Value,
        shape: &Shape,
        raw_value: &str,
        path: &str,
        ancestor_missing: &str,
        physical_present: &str,
    ) -> Result<String, ProjectionError> {
        self.node_with_presence(
            layout,
            shape,
            raw_value,
            path,
            cardinality::Presence {
                ancestor_missing,
                physical_present,
                scalar_consumed: "false",
            },
        )
    }

    fn node_with_presence(
        &mut self,
        layout: &Value,
        shape: &Shape,
        raw_value: &str,
        path: &str,
        presence: cardinality::Presence<'_>,
    ) -> Result<String, ProjectionError> {
        let wrapped = cardinality::wrapped(layout, shape)?;
        if shape.scalar_or_array && !cardinality::sequence(layout)? {
            let mut normalized = shape.clone();
            normalized.scalar_or_array = false;
            return self.node_with_presence(layout, &normalized, raw_value, path, presence);
        }
        let cardinality::Presence {
            ancestor_missing,
            physical_present,
            scalar_consumed,
        } = presence;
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
        let scalar = if wrapped {
            format!("has({scalars},{path_value})")
        } else {
            "false".into()
        };
        let mut invalid = vec![
            if wrapped {
                format!("{scalar} AND ({state}!=2 OR length({value})!=1)")
            } else {
                format!("has({scalars},{path_value}) AND NOT ({scalar_consumed})")
            },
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
        let (payload, child_binding, cost) = if shape.array
            || shape.kind == ScalarType::Array
            || shape.scalar_or_array
            || wrapped
        {
            if wrapped && !shape.scalar_or_array {
                invalid.push(format!("{state}=2 AND NOT ({scalar})"));
            }
            let member = member(shape)?;
            let (nodes, guards) = self.array_nodes(
                layout,
                &member,
                &value,
                cardinality::Path {
                    parent: &path_value,
                    prefix: &prefix,
                    scalar: &scalar,
                },
                id,
            )?;
            invalid.push(format!(
                "{state}=2 AND ({})",
                joined(&guards, " OR ", "false")
            ));
            let indices = format!(
                "arrayMap(__rsigma_i -> toString(__rsigma_i-1),arrayEnumerate({children}))"
            );
            let component = format!(
                "arrayElement(splitByChar('/',substring(__rsigma_marker,length({path_value})+2)),1)"
            );
            invalid.push(format!("{state}=2 AND (arrayExists(__rsigma_child -> tupleElement(__rsigma_child,2),{children}) OR (NOT ({scalar}) AND arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({indices},{component}),{markers})))"));
            let item_cost = if matches!(
                member.kind,
                ScalarType::Array | ScalarType::Tuple | ScalarType::Union
            ) || member.array
                || member.scalar_or_array
            {
                "tupleElement(__rsigma_child,3)"
            } else {
                "if(tupleElement(__rsigma_child,1)='{\"t\":1}',tupleElement(__rsigma_child,3),toUInt64(tupleElement(__rsigma_child,3)-least(tupleElement(__rsigma_child,3),toUInt64(128))))"
            };
            let array = format!(
                "concat('{{\"t\":7,\"a\":[',arrayStringConcat(arrayMap(__rsigma_child -> tupleElement(__rsigma_child,1),{children}),','),']}}')"
            );
            let cost = format!(
                "toUInt64(144)+arraySum(arrayMap(__rsigma_child -> {item_cost},{children}))"
            );
            let (payload, cost) = if wrapped {
                (
                    format!("if({scalar},tupleElement(arrayElement({children},1),1),{array})"),
                    format!("if({scalar},tupleElement(arrayElement({children},1),3),{cost})"),
                )
            } else {
                (array, cost)
            };
            (payload, Some(nodes), cost)
        } else if shape.kind == ScalarType::Tuple {
            let mut nodes = Vec::new();
            let mut bad = tuple::guards(layout, &value, shape.elements.len())?;
            for (index, child) in shape.elements.iter().enumerate() {
                let (layout, value) = tuple::element(layout, &value, index)?;
                nodes.push(self.node(
                    layout,
                    child,
                    &value,
                    &format!("concat({prefix},{})", str_literal(&index.to_string())),
                    "false",
                    "true",
                )?);
            }
            let indices = list(
                &(0..shape.elements.len())
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>(),
            );
            let component = format!(
                "arrayElement(splitByChar('/',substring(__rsigma_marker,length({path_value})+2)),1)"
            );
            bad.push(format!("arrayExists(__rsigma_marker -> startsWith(__rsigma_marker,{prefix}) AND NOT has({indices},{component}),{markers})"));
            bad.push(format!(
                "arrayExists(__rsigma_child -> tupleElement(__rsigma_child,2),{children})"
            ));
            invalid.push(format!("{state}=2 AND ({})", joined(&bad, " OR ", "false")));
            let nodes = if nodes.is_empty() {
                "CAST([] AS Array(Tuple(String,UInt8,UInt64)))".into()
            } else {
                format!("[{}]", nodes.join(","))
            };
            (
                format!(
                    "concat('{{\"t\":7,\"a\":[',arrayStringConcat(arrayMap(__rsigma_child -> tupleElement(__rsigma_child,1),{children}),','),']}}')"
                ),
                Some(nodes),
                format!(
                    "toUInt64(144)+arraySum(arrayMap(__rsigma_child -> tupleElement(__rsigma_child,3),{children}))"
                ),
            )
        } else if shape.kind == ScalarType::Object {
            let mut nodes = Vec::new();
            let mut json = Vec::new();
            let mut bad = Vec::new();
            let mut costs = Vec::new();
            for (index, (key, child)) in shape.properties.iter().enumerate() {
                let property = object::property(layout, &value, key)?;
                nodes.push(self.node(
                    property.layout,
                    child,
                    &property.value,
                    &format!("concat({prefix},{})", str_literal(&pointer_part(key))),
                    "false",
                    &property.present,
                )?);
                let node = format!("tupleElement({children},{})", index + 1);
                json.push((key.clone(), format!("tupleElement({node},1)")));
                bad.push(format!("tupleElement({node},2)"));
                costs.push(format!("tupleElement({node},3)+toUInt64({})*if(tupleElement({node},1)='{{\"t\":0}}',1,2)",key.len()));
            }
            bad.extend(object::guards(layout, &value, &path_value)?);
            invalid.push(format!("{state}=2 AND ({})", joined(&bad, " OR ", "false")));
            (
                format!("concat('{{\"t\":6,\"o\":',{},'}}')", object_json(json)),
                Some(format!("tuple({})", nodes.join(","))),
                format!(
                    "toUInt64(272)+({})",
                    if costs.is_empty() {
                        "0".into()
                    } else {
                        costs.join("+")
                    }
                ),
            )
        } else {
            invalid.push(format!("{state}=2 AND (isNull({value}) OR {descendant})"));
            let physical = kind(layout)?;
            let logical = if shape.kind == ScalarType::Number {
                match physical {
                    "int64" => ScalarType::Int64,
                    "uint64" | "uint64_decimal" => ScalarType::UInt64,
                    "float64" => ScalarType::Float64,
                    _ => return Err(ProjectionError::Field),
                }
            } else {
                shape.kind
            };
            if physical == "uint64_decimal" {
                invalid.push(format!("{state}=2 AND ifNull({value}<0 OR {value}>toDecimal128('18446744073709551615',0),false)"));
            }
            if logical == ScalarType::Int64 && matches!(physical, "uint64" | "uint64_decimal") {
                invalid.push(format!(
                    "{state}=2 AND ifNull({value}>toUInt64('9223372036854775807'),false)"
                ));
            }
            if logical == ScalarType::UInt64 && physical == "int64" {
                invalid.push(format!("{state}=2 AND ifNull({value}<0,false)"));
            }
            // Antalya eagerly evaluates decimal casts, and accurateCastOrNull
            // can still throw DECIMAL_OVERFLOW. Clamp only the output operand;
            // guards above always validate the original, unclamped value.
            let integer_value = if physical == "uint64_decimal" {
                let maximum = if logical == ScalarType::Int64 {
                    "9223372036854775807"
                } else {
                    "18446744073709551615"
                };
                format!(
                    "greatest(toDecimal128(0,0),least(toDecimal128('{maximum}',0),ifNull({value},0)))"
                )
            } else {
                format!("ifNull({value},0)")
            };
            let (tag, key, encoded) = match logical {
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
                ScalarType::Int64 => (3, "i", format!("toString(toInt64({integer_value}))")),
                ScalarType::UInt64 => (4, "u", format!("toString(toUInt64({integer_value}))")),
                ScalarType::Float64 => {
                    invalid.push(format!("{state}=2 AND NOT ifNull(isFinite({value}),true)"));
                    (
                        5,
                        "f",
                        format!("toString(reinterpretAsUInt64(ifNull({value},toFloat64(0))))"),
                    )
                }
                ScalarType::Object
                | ScalarType::Number
                | ScalarType::Array
                | ScalarType::Tuple
                | ScalarType::Union => {
                    return Err(ProjectionError::Field);
                }
            };
            let payload = format!("concat('{{\"t\":{tag},\"{key}\":',{encoded},'}}')");
            // Canonical JSON Number first selects i64 for nonnegative integers
            // in its domain; the physical unsigned storage does not choose the tag.
            let payload = if shape.kind == ScalarType::Number && logical == ScalarType::UInt64 {
                format!(
                    "if(ifNull({value},0)<=toUInt64('9223372036854775807'),concat('{{\"t\":3,\"i\":',{encoded},'}}'),{payload})"
                )
            } else {
                payload
            };
            (
                payload,
                None,
                if shape.kind == ScalarType::String {
                    format!("toUInt64(272)+length(ifNull({value},''))")
                } else {
                    "toUInt64(272)".into()
                },
            )
        };
        let json = format!("multiIf({state}=0,'{{\"t\":0}}',{state}=1,'{{\"t\":1}}',{payload})");
        let mut body = format!(
            "tuple({json},toUInt8({}),multiIf({state}=0,toUInt64(128),{state}=1,toUInt64(144),{cost}))",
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
        let result = if physical_present == "true" {
            result
        } else {
            format!(
                "if({physical_present},{result},tuple('{{\"t\":0}}',toUInt8({}),toUInt64(128)))",
                !shape.optional
            )
        };
        if result.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(result)
    }
}

fn locate<'a>(
    mut layout: &'a Value,
    path: &[&str],
    checks: &mut Vec<String>,
) -> Result<object::Property<'a>, ProjectionError> {
    if path.is_empty() || path.len() > 16 {
        return Err(ProjectionError::Field);
    }
    let mut value = raw("document");
    let mut pointer = String::new();
    let mut ancestry = vec![String::new()];
    let mut present = Vec::new();
    for key in path {
        checks.extend(object::types(layout, &value)?);
        let parents_present = joined(&present, " AND ", "true");
        let guards = object::guards(layout, &value, &str_literal(&pointer))?;
        checks.push(format!(
            "({parents_present}) AND ({})",
            joined(&guards, " OR ", "false")
        ));
        // Ancestor dictionaries must not retain entries beneath a null/absent
        // marker. Do not decode unrelated fixed siblings just to reach a leaf:
        // their descriptor kinds may legitimately need another adapter.
        let entries = match kind(layout)? {
            "map" => Some(value.clone()),
            "mixed_object" => Some(format!("tupleElement({value},'extras')")),
            _ => None,
        };
        if let Some(entries) = entries {
            checks.push(format!(
                "({parents_present}) AND (hasAny({},{}) OR hasAny({},{})) AND notEmpty({entries})",
                raw("null_paths"),
                list(&ancestry),
                raw("absent_paths"),
                list(&ancestry)
            ));
        }
        let property = object::property(layout, &value, key)?;
        if property.present != "true" {
            present.push(property.present);
        }
        layout = property.layout;
        value = property.value;
        pointer.push('/');
        pointer.push_str(&pointer_part(key));
        ancestry.push(pointer.clone());
        if value.len() > MAX_SQL || checks.iter().map(String::len).sum::<usize>() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
    }
    Ok(object::Property {
        layout,
        value,
        present: joined(&present, " AND ", "true"),
    })
}

pub(super) fn payload(layout: &Value, contract: &Contract) -> Result<String, ProjectionError> {
    if original::required(layout, contract) {
        return original::payload(layout, contract);
    }
    let mut compiler = Compiler { next: 0 };
    let mut checks = Vec::new();
    let mut nodes = Vec::new();
    let mut json = Vec::new();
    for (index, (name, field)) in contract.fields().iter().enumerate() {
        let path = field.path.iter().map(String::as_str).collect::<Vec<_>>();
        let located = locate(layout, &path, &mut checks)?;
        let descriptor = located.layout;
        let value = located.value;
        let pointers = pointers(&path);
        let (leaf, ancestors) = pointers.split_last().ok_or(ProjectionError::Field)?;
        let shape = Shape {
            kind: field.kind,
            array: field.array,
            scalar_or_array: field.scalar_or_array,
            optional: field.optional,
            nullable: field.nullable,
            element_nullable: field.element_nullable,
            properties: field.properties.clone(),
            items: field.items.clone(),
            elements: field.elements.clone(),
            alternatives: field.alternatives.clone(),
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
        nodes.push(compiler.node(
            descriptor,
            &shape,
            &value,
            &str_literal(leaf),
            &missing,
            &located.present,
        )?);
        let node = format!("tupleElement(__rsigma_tagged,{})", index + 1);
        json.push((name.clone(), format!("tupleElement({node},1)")));
        checks.push(format!("tupleElement({node},2)"));
    }
    let envelope = format!(
        "concat('{{\"v\":1,\"c\":\"{}\",\"o\":',{},'}}')",
        contract.id(),
        object_json(json)
    );
    checks.push("length(__rsigma_encoded_payload)>1048576".into());
    let costs = (1..=nodes.len())
        .map(|index| format!("tupleElement(tupleElement(__rsigma_tagged,{index}),3)"))
        .collect::<Vec<_>>();
    checks.push(format!("arraySum([{}])>4194304", costs.join(",")));
    let input = format!("tuple({})", nodes.join(","));
    let output = bind(
        "__rsigma_encoded_payload",
        &envelope,
        &format!(
            "tuple(__rsigma_encoded_payload,toUInt8({}))",
            joined(&checks, " OR ", "false")
        ),
    );
    let result = bind("__rsigma_tagged", &input, &output);
    if result.len() > MAX_SQL {
        return Err(ProjectionError::Limit);
    }
    Ok(result)
}
