//! Reconstruct original JSON before canonical union probing.
use super::{
    Contract, MAX_SQL, ProjectionError, Value, bind, joined, json_string, kind, object, physical,
    physical_empty_with, pointer_part, raw,
    storage::{NO_USES, Storage},
    str_literal, tree, tuple,
};
use sha2::{Digest, Sha256};

pub(super) fn required(layout: &Value, contract: &Contract) -> bool {
    fn variant(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                matches!(
                    map.get("type").and_then(Value::as_str),
                    Some("variant" | "tree" | "timestamp_ns")
                ) || map.values().any(variant)
            }
            Value::Array(values) => values.iter().any(variant),
            _ => false,
        }
    }
    fn union(shape: &rsigma_data::Shape) -> bool {
        shape.kind == rsigma_data::ScalarType::Union
            || shape.properties.values().any(union)
            || shape.items.as_deref().is_some_and(union)
            || shape.elements.iter().any(union)
    }
    fn selected(mut layout: &Value, path: &[String]) -> bool {
        for key in path {
            if matches!(
                layout.get("type").and_then(Value::as_str),
                Some("variant" | "tree" | "timestamp_ns")
            ) {
                return true;
            }
            let next = layout
                .get("properties")
                .and_then(|p| p.get(key))
                .or_else(|| {
                    matches!(
                        layout.get("type").and_then(Value::as_str),
                        Some("map" | "mixed_object")
                    )
                    .then(|| layout.get("values"))
                    .flatten()
                });
            let Some(next) = next else {
                return false;
            };
            layout = next;
        }
        variant(layout)
    }
    contract.fields().values().any(|f| {
        selected(layout, &f.path)
            || f.kind == rsigma_data::ScalarType::Union
            || f.properties.values().any(union)
            || f.items.as_deref().is_some_and(union)
            || f.elements.iter().any(union)
    })
}

fn field(value: &str, name: &str) -> String {
    tuple::field(value, name)
}
fn markers() -> String {
    format!(
        "arrayConcat({},{},{})",
        raw("null_paths"),
        raw("absent_paths"),
        raw("scalar_paths")
    )
}
fn array(nodes: &str) -> String {
    format!("concat('[',arrayStringConcat(arrayMap(x -> tupleElement(x,1),{nodes}),','),']')")
}
fn properties(layout: &Value) -> Result<&serde_json::Map<String, Value>, ProjectionError> {
    layout
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(ProjectionError::Field)
}

pub(super) fn arms(
    layout: &Value,
) -> Result<(&serde_json::Map<String, Value>, bool), ProjectionError> {
    let arms = layout
        .get("arms")
        .and_then(Value::as_object)
        .filter(|a| !a.is_empty())
        .ok_or(ProjectionError::Descriptor)?;
    let mut compact = true;
    for (name, arm) in arms {
        let digest = Sha256::digest(serde_json::to_vec(arm)?);
        let digest = digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        if name != &format!("v_{digest}") {
            return Err(ProjectionError::Descriptor);
        }
        compact &= matches!(
            kind(arm)?,
            "string" | "bool" | "int64" | "uint64" | "uint64_decimal" | "float64"
        );
    }
    Ok((arms, compact))
}

pub(super) fn payload(layout: &Value, contract: &Contract) -> Result<String, ProjectionError> {
    let storage = Storage::new(layout)?;
    let original = Compiler {
        next: 0,
        storage: &storage,
    }
    .node(
        layout,
        &raw("document"),
        "''",
        "true",
        "false",
        false,
        0,
        "toInt64(0)",
    )?;
    let mut types = Vec::new();
    physical::types_with(layout, &raw("document"), &mut types, 0, &storage)?;
    let pool_guards = storage.guards("__rsigma_original.3", &mut types)?;
    types.extend(pool_guards);
    let projection = contract.sql_projection("__rsigma_original_json")?;
    let json = format!(
        "arrayElement([tupleElement(__rsigma_original,1)],1+throwIf(tupleElement(__rsigma_original,2) OR ({}),'RSigma: invalid retained ECSpect value'))",
        joined(&types, " OR ", "false")
    );
    let output = bind(
        "__rsigma_original_json",
        &json,
        &format!(
            "tuple(tupleElement({},1),toUInt8(0))",
            projection.expression()
        ),
    );
    // Close fragment bindings before canonical projection. Carrying the large
    // physical pool through every canonical lambda needlessly expands analyzer
    // work, even when the input has no rows.
    let original = storage.bind_pools(original)?;
    let result = bind("__rsigma_original", &original, &output);
    if result.len() > MAX_SQL {
        return Err(ProjectionError::Limit);
    }
    Ok(result)
}

struct Compiler<'a> {
    next: usize,
    storage: &'a Storage,
}
impl Compiler<'_> {
    #[allow(clippy::too_many_arguments)]
    fn node(
        &mut self,
        layout: &Value,
        raw_value: &str,
        raw_path: &str,
        active: &str,
        scalar_consumed: &str,
        in_list: bool,
        depth: usize,
        raw_depth: &str,
    ) -> Result<String, ProjectionError> {
        if depth > 16 {
            return Err(ProjectionError::Limit);
        }
        let id = self.next;
        self.next += 1;
        let name = format!("__rs_o{id}");
        let value = format!("{name}.1");
        let path = format!("{name}.2");
        let enabled = format!("{name}.3");
        let consumed = format!("{name}.4");
        let logical_depth = format!("{name}.5");
        let state = format!("__rs_os{id}");
        let child = format!("__rs_oc{id}");
        let nulls = raw("null_paths");
        let absents = raw("absent_paths");
        let scalars = raw("scalar_paths");
        let prefix = format!("concat({path},'/')");
        let descendant = format!("arrayExists(m -> startsWith(m,{prefix}),{})", markers());
        let mut invalid = vec![format!(
            "{enabled} AND {state}!=2 AND ({descendant} OR NOT ({}))",
            physical_empty_with(layout, &value, depth, self.storage)?
        )];
        if in_list {
            invalid.push(format!("{enabled} AND {state}=0"));
        }
        let scalar = format!("has({scalars},{path}) AND NOT {consumed}");
        if kind(layout)? == "variant" {
            invalid.push(format!("{enabled} AND ({scalar}) AND {state}!=2"));
        }
        if kind(layout)? != "list" && kind(layout)? != "variant" {
            invalid.push(format!("{enabled} AND ({scalar})"));
        }
        let mut uses = NO_USES.to_owned();
        let (text, binding) = match kind(layout)? {
            "object" | "mixed_object" | "map" => {
                let empty = serde_json::Map::new();
                let props = if kind(layout)? == "map" {
                    &empty
                } else {
                    properties(layout)?
                };
                let guards = object::guards(layout, &value, &path)?;
                invalid.push(format!(
                    "{state}=2 AND ({})",
                    joined(&guards, " OR ", "false")
                ));
                let mut nodes = Vec::new();
                let mut entries = Vec::new();
                let mut ledgers = Vec::new();
                for (index, (key, node)) in props.iter().enumerate() {
                    nodes.push(self.node(
                        node,
                        &object::property(layout, &value, key)?.value,
                        &format!("concat({prefix},{})", str_literal(&pointer_part(key))),
                        &format!("{state}=2"),
                        "false",
                        false,
                        depth + 1,
                        &format!("({logical_depth}+1)"),
                    )?);
                    let cell = format!("{child}.{}", index + 1);
                    let prefix = serde_json::to_string(key)? + ":";
                    entries.push(format!(
                        "if(empty(tupleElement({cell},1)),'',concat({},tupleElement({cell},1)))",
                        str_literal(&prefix)
                    ));
                    invalid.push(format!("tupleElement({cell},2)"));
                    ledgers.push(format!("{cell}.3"));
                }
                if kind(layout)? != "object" {
                    let raw_entries = if kind(layout)? == "map" {
                        value.clone()
                    } else {
                        field(&value, "extras")
                    };
                    let key = "tupleElement(e,'key')";
                    let entry_path = format!(
                        "concat({prefix},replaceAll(replaceAll(ifNull({key},''),'~','~0'),'/','~1'))"
                    );
                    let node = self.node(
                        layout.get("values").ok_or(ProjectionError::Field)?,
                        "tupleElement(e,'value')",
                        &entry_path,
                        "true",
                        "false",
                        true,
                        depth + 1,
                        &format!("({logical_depth}+1)"),
                    )?;
                    let cell = format!("__rs_om{id}");
                    let entry = bind(
                        &cell,
                        &node,
                        &format!(
                            "tuple(concat({},':',{cell}.1),{cell}.2,{cell}.3)",
                            json_string(&format!("ifNull({key},'')"))
                        ),
                    );
                    let decoded = format!("arrayMap(e -> {entry},if({state}=2,{raw_entries},[]))");
                    nodes.push(bind(
                        &cell,
                        &decoded,
                        &format!("tuple(arrayStringConcat(arrayMap(x -> x.1,{cell}),','),toUInt8(arrayExists(x -> x.2,{cell})),arrayFlatten(arrayMap(x -> x.3,{cell})))"),
                    ));
                    let position = nodes.len();
                    entries.push(format!("{child}.{position}.1"));
                    invalid.push(format!("{child}.{position}.2"));
                    ledgers.push(format!("{child}.{position}.3"));
                }
                uses = if ledgers.is_empty() {
                    NO_USES.to_owned()
                } else {
                    format!("arrayConcat({})", ledgers.join(","))
                };
                let text = format!(
                    "concat('{{',arrayStringConcat(arrayFilter(x -> notEmpty(x),[{}]),','),'}}')",
                    entries.join(",")
                );
                (text, Some(format!("tuple({})", nodes.join(","))))
            }
            "list" => {
                let wrapped = layout
                    .get("scalar_or_list")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                invalid.push(format!(
                    "{enabled} AND ({scalar}) AND ({} OR {state}!=2 OR length({value})!=1)",
                    !wrapped
                ));
                invalid.push(format!("{state}=2 AND length({value})>4096"));
                let item = layout.get("items").ok_or(ProjectionError::Field)?;
                let item_path = format!("if({scalar},{path},concat({prefix},toString(i-1)))");
                let node = self.node(
                    item,
                    "v",
                    &item_path,
                    "true",
                    &format!("({scalar}) OR {consumed}"),
                    true,
                    depth + 1,
                    &format!("({logical_depth}+if({scalar},0,1))"),
                )?;
                let nodes = format!(
                    "arrayMap((v,i) -> {node},if({state}=2,{value},[]),arrayEnumerate(if({state}=2,{value},[])))"
                );
                invalid.push(format!("arrayExists(x -> tupleElement(x,2),{child})"));
                uses = format!("arrayFlatten(arrayMap(x -> x.3,{child}))");
                invalid.push(format!("{state}=2 AND NOT ({scalar}) AND arrayExists(m -> startsWith(m,{prefix}) AND NOT has(arrayMap(i -> toString(i-1),arrayEnumerate({value})),arrayElement(splitByChar('/',substring(m,length({path})+2)),1)),{})",markers()));
                let text = format!(
                    "if({scalar},tupleElement(arrayElement({child},1),1),{})",
                    array(&child)
                );
                (text, Some(nodes))
            }
            "tuple" => {
                invalid.push(format!(
                    "{state}=2 AND ({})",
                    joined(
                        &tuple::variable_guards_with(layout, &value, self.storage)?,
                        " OR ",
                        "false"
                    )
                ));
                let length = field(&value, "length");
                let slots = tuple::slots(layout)?;
                let mut nodes = Vec::new();
                for (i, node) in slots.iter().enumerate() {
                    nodes.push(self.node(
                        node,
                        &field(&value, &format!("slot_{i}")),
                        &format!("concat({prefix},'{i}')"),
                        &format!("{state}=2 AND ifNull({length},0)>{i}"),
                        "false",
                        true,
                        depth + 1,
                        &format!("({logical_depth}+1)"),
                    )?);
                }
                let fixed = if nodes.is_empty() {
                    "CAST([] AS Array(Tuple(String,UInt8,Array(Tuple(String,Int64,String)))))"
                        .into()
                } else {
                    format!(
                        "arraySlice([{}],1,greatest(ifNull({length},0),0))",
                        nodes.join(",")
                    )
                };
                let nodes = if let Some(tail) = layout.get("tail") {
                    let source = format!("if({state}=2,{},[])", field(&value, "tail"));
                    let node = self.node(
                        tail,
                        "v",
                        &format!("concat({prefix},toString(i-1+{}))", slots.len()),
                        "true",
                        "false",
                        true,
                        depth + 1,
                        &format!("({logical_depth}+1)"),
                    )?;
                    format!(
                        "arrayConcat({fixed},arrayMap((v,i) -> {node},{source},arrayEnumerate({source})))"
                    )
                } else {
                    fixed
                };
                invalid.push(format!("arrayExists(x -> tupleElement(x,2),{child})"));
                uses = format!("arrayFlatten(arrayMap(x -> x.3,{child}))");
                invalid.push(format!("{state}=2 AND arrayExists(m -> startsWith(m,{prefix}) AND NOT has(arrayMap(i -> toString(i-1),arrayEnumerate({child})),arrayElement(splitByChar('/',substring(m,length({path})+2)),1)),{})",markers()));
                (array(&child), Some(nodes))
            }
            "variant" => {
                let (arms, compact) = arms(layout)?;
                let mut conditions = Vec::new();
                let mut nodes = Vec::new();
                for (tag, arm) in arms {
                    let key = if compact { kind(arm)? } else { tag };
                    let value = field(&value, key);
                    let selected = if compact {
                        format!("isNotNull({value})")
                    } else {
                        format!(
                            "ifNull({},'')={}",
                            field(&format!("{name}.1"), "tag"),
                            str_literal(tag)
                        )
                    };
                    invalid.push(format!(
                        "{state}=2 AND NOT ({selected}) AND NOT ({})",
                        physical_empty_with(arm, &value, depth + 1, self.storage)?
                    ));
                    nodes.push(self.node(
                        arm,
                        &value,
                        &path,
                        &format!("{state}=2 AND ({selected})"),
                        &consumed,
                        true,
                        depth + 1,
                        &logical_depth,
                    )?);
                    conditions.push(selected);
                }
                invalid.push(format!(
                    "{state}=2 AND arrayCount(x -> x,[{}])!=1",
                    conditions.join(",")
                ));
                uses = format!(
                    "arrayConcat({})",
                    (1..=nodes.len())
                        .map(|i| format!("{child}.{i}.3"))
                        .collect::<Vec<_>>()
                        .join(",")
                );
                for i in 0..nodes.len() {
                    invalid.push(format!("tupleElement(tupleElement({child},{}),2)", i + 1));
                }
                let mut branches = Vec::new();
                for (i, condition) in conditions.iter().enumerate() {
                    branches.push(format!(
                        "{condition},tupleElement(tupleElement({child},{}),1)",
                        i + 1
                    ));
                }
                (
                    format!("multiIf({},'null')", branches.join(",")),
                    Some(format!("tuple({})", nodes.join(","))),
                )
            }
            "timestamp_ns" => {
                invalid.push(format!("{state}=2 AND ({descendant} OR {child}.2)"));
                (
                    json_string(&format!("{child}.1")),
                    Some(super::super::super::timestamp::decode(&value)),
                )
            }
            "tree" => {
                invalid.push(format!("{state}=2 AND ({descendant})"));
                let decoded = if let Some(policy) = self.storage.policy(layout)? {
                    let pool = Storage::decoded_pool(policy);
                    let index = format!("ifNull({value},toInt64(-1))");
                    // Clamp before indexing: eager evaluation must not overflow
                    // for a corrupt Int64::MAX reference or expose a last item.
                    let entry = format!(
                        "arrayElement({pool},greatest(toInt64(0),least({index},toInt64(length({pool}))))+1)"
                    );
                    invalid.push(format!("{state}=2 AND ({index}<0 OR {index}>=length({pool}) OR ifNull({entry}.1,'')!={path})"));
                    uses = format!(
                        "if({state}=2,[tuple({},{index},{path})],{NO_USES})",
                        str_literal(policy.name())
                    );
                    format!("{entry}.2")
                } else {
                    tree::decode(layout, &format!("if({state}=2,{value},[])"), 0)?
                };
                invalid.push(format!(
                    "{state}=2 AND ({child}.2 OR toInt64({child}.3)>65-{logical_depth})"
                ));
                (format!("{child}.1"), Some(decoded))
            }
            scalar => {
                if !matches!(
                    scalar,
                    "string" | "bool" | "int64" | "uint64" | "uint64_decimal" | "float64"
                ) {
                    return Err(ProjectionError::Field);
                }
                invalid.push(format!("{state}=2 AND (isNull({value}) OR {descendant})"));
                let text = match scalar {
                    "string" => {
                        invalid.push(format!(
                            "{state}=2 AND NOT ifNull(isValidUTF8({value}),true)"
                        ));
                        json_string(&format!("ifNull({value},'')"))
                    }
                    "bool" => format!("if(ifNull({value},false),'true','false')"),
                    "float64" => {
                        invalid.push(format!("{state}=2 AND NOT ifNull(isFinite({value}),true)"));
                        // Preserve float category and negative zero through JSON parsing.
                        let number = format!("toString(ifNull({value},toFloat64(0)))");
                        format!(
                            "if(ifNull({value},0)=0,if(bitTest(reinterpretAsUInt64(ifNull({value},toFloat64(0))),63),'-0.0','0.0'),if(position({number},'.')=0 AND positionCaseInsensitive({number},'e')=0,concat({number},'.0'),{number}))"
                        )
                    }
                    "uint64_decimal" => {
                        invalid.push(format!("{state}=2 AND ifNull({value}<0 OR {value}>toDecimal128('18446744073709551615',0),false)"));
                        format!(
                            "toString(toUInt64(greatest(toDecimal128(0,0),least(toDecimal128('18446744073709551615',0),ifNull({value},0)))))"
                        )
                    }
                    _ => format!("toString(ifNull({value},0))"),
                };
                (text, None)
            }
        };
        let mut body = format!(
            "tuple(multiIf({state}=0,'',{state}=1,'null',{text}),toUInt8(ifNull({},true)),{uses})",
            joined(&invalid, " OR ", "false")
        );
        if let Some(binding) = binding {
            body = bind(&child, &binding, &body);
        }
        body = bind(
            &state,
            &format!(
                "toUInt8(multiIf(NOT {enabled} OR has({absents},{path}),0,has({nulls},{path}),1,2))"
            ),
            &body,
        );
        let result = bind(
            &name,
            &format!("tuple({raw_value},{raw_path},{active},{scalar_consumed},{raw_depth})"),
            &body,
        );
        if result.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(result)
    }
}
