//! SQL String assembly keeps token spelling intact through nested containers.
use super::{
    Boundary, Cardinality, Kind, MAX_SQL, Node, ProjectionError, Representation, quote_ident,
    str_literal,
};

use super::super::json::string as json_string;

fn member(value: &str, key: &str) -> String {
    format!("tupleElement({value},{})", str_literal(key))
}
fn bind(name: &str, value: &str, body: &str) -> String {
    format!("arrayElement(arrayMap({name} -> {body},[{value}]),1)")
}
fn guard(value: &str, invalid: &str) -> String {
    format!(
        "arrayElement([{value}],1+throwIf(ifNull({invalid},true),'RSigma: invalid native ECSpect payload'))"
    )
}
fn array(values: &str) -> String {
    format!("concat('[',arrayStringConcat({values},','),']')")
}
fn number(value: &str) -> String {
    // The SDK retains a token when its lexical category or value cannot be
    // recovered from the physical integer. Floating cells always have a token.
    format!(
        "ifNull({},ifNull(toString({}),'null'))",
        member(value, "token"),
        member(value, "value")
    )
}
pub(super) fn document(root: &Node, alias: Option<&str>) -> Result<String, ProjectionError> {
    Generator { sequence: 0, alias }.object(root, None, "true")
}
struct Generator<'a> {
    sequence: usize,
    alias: Option<&'a str>,
}
impl Generator<'_> {
    fn name(&mut self) -> String {
        self.sequence += 1;
        format!("__rsigma_native_{}", self.sequence)
    }
    fn object(
        &mut self,
        node: &Node,
        value: Option<&str>,
        active: &str,
    ) -> Result<String, ProjectionError> {
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        for (key, child) in &node.children {
            let raw = match value {
                Some(v) => member(v, key),
                None => match self.alias {
                    Some(alias) => format!("{}.{}", quote_ident(alias)?, quote_ident(key)?),
                    None => quote_ident(key)?,
                },
            };
            let encoded = self.logical(child, &raw, active)?;
            let var = self.name();
            let prefix = serde_json::to_string(key)? + ":";
            let entry = bind(
                &var,
                &encoded,
                &format!("if(empty({var}),'',concat({},{var}))", str_literal(&prefix)),
            );
            bytes = bytes
                .checked_add(entry.len())
                .ok_or(ProjectionError::Limit)?;
            if bytes > MAX_SQL {
                return Err(ProjectionError::Limit);
            }
            entries.push(entry);
        }
        Ok(format!(
            "concat('{{',arrayStringConcat(arrayFilter(x -> notEmpty(x),[{}]),','),'}}')",
            entries.join(",")
        ))
    }
    fn logical(&mut self, node: &Node, raw: &str, active: &str) -> Result<String, ProjectionError> {
        let var = self.name();
        let cell = format!("{var}.1");
        let enabled = format!("{var}.2");
        let state = member(&cell, "state");
        let mut states = vec![0, 1];
        let mut branches = vec![
            format!("NOT {enabled} OR {state}=0,''"),
            format!("{state}=1,'null'"),
        ];
        let atomic =
            matches!(node.boundary(), Boundary::Opaque) || node.has(Representation::Dictionary);
        if atomic || node.cardinality() != Cardinality::Array {
            states.push(2);
            let payload = self.scalar(
                node,
                &member(&cell, "value"),
                &format!("{enabled} AND {state}=2"),
            )?;
            branches.push(format!("{state}=2,{payload}"));
        }
        if !atomic
            && node.cardinality() != Cardinality::Scalar
            && (!node.has(Representation::DatePair) || node.has(Representation::Native))
        {
            states.push(3);
            let items = member(&cell, "items");
            let item = self.name();
            let payload = self.scalar(node, &item, "true")?;
            let mapped =
                format!("arrayMap({item} -> {payload},if({enabled} AND {state}=3,{items},[]))");
            let payload = guard(
                &array(&mapped),
                &format!("{enabled} AND {state}=3 AND length({items})>4096"),
            );
            branches.push(format!("{state}=3,{payload}"));
        }
        if !atomic && node.has(Representation::DatePair) {
            states.push(4);
            let pair = member(&cell, "pair");
            let epoch = number(&member(&pair, "epoch"));
            let text = json_string(&format!("assumeNotNull({})", member(&pair, "text")));
            branches.push(format!("{state}=4,concat('[',{epoch},',',{text},']')"));
        }
        let allowed = states
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let body = format!("multiIf({},'')", branches.join(","));
        let invalid = format!("{enabled} AND (isNull({state}) OR {state} NOT IN ({allowed}))");
        let result = bind(
            &var,
            &format!("tuple({raw},{active})"),
            &guard(&body, &invalid),
        );
        if result.len() > MAX_SQL {
            return Err(ProjectionError::Limit);
        }
        Ok(result)
    }
    fn scalar(&mut self, node: &Node, raw: &str, active: &str) -> Result<String, ProjectionError> {
        let var = self.name();
        let value = format!("{var}.1");
        let enabled = format!("{var}.2");
        let body = match node.boundary() {
            Boundary::Structural => self.object(node, Some(&value), &enabled)?,
            Boundary::Opaque => guard(
                &format!("ifNull({value},'null')"),
                &format!("{enabled} AND (isNull({value}) OR NOT isValidJSON(ifNull({value},'')))"),
            ),
            Boundary::Dictionary => self.dictionary(&value, &enabled),
            Boundary::Leaf => match node.kind() {
                Kind::Boolean => guard(
                    &format!("if({value},'true','false')"),
                    &format!("{enabled} AND isNull({value})"),
                ),
                Kind::Keyword
                | Kind::ConstantKeyword
                | Kind::Wildcard
                | Kind::Text
                | Kind::MatchOnlyText
                | Kind::Version
                | Kind::Ip => guard(
                    &json_string(&format!("assumeNotNull({value})")),
                    &format!("{enabled} AND isNull({value})"),
                ),
                Kind::Byte
                | Kind::Short
                | Kind::Integer
                | Kind::Long
                | Kind::UnsignedLong
                | Kind::Float
                | Kind::Double
                | Kind::HalfFloat
                | Kind::ScaledFloat => number(&value),
                Kind::Date => {
                    if node
                        .field
                        .as_ref()
                        .is_some_and(|f| f.representations.len() == 1)
                        && node.has(Representation::EpochMillis)
                    {
                        number(&value)
                    } else {
                        let kind = member(&value, "kind");
                        let epoch = number(&member(&value, "epoch"));
                        let text =
                            json_string(&format!("assumeNotNull({})", member(&value, "text")));
                        guard(
                            &format!("if({kind}=0,{epoch},{text})"),
                            &format!("{enabled} AND (isNull({kind}) OR {kind} NOT IN (0,1))"),
                        )
                    }
                }
                Kind::GeoPoint => self.geo(&value, &enabled),
                _ => return Err(ProjectionError::Field),
            },
        };
        Ok(bind(&var, &format!("tuple({raw},{active})"), &body))
    }
    fn geo(&mut self, value: &str, active: &str) -> String {
        let kind = member(value, "kind");
        let coordinates = member(value, "coordinates");
        let coordinate = self.name();
        let numbers = format!(
            "arrayMap({coordinate} -> {},{coordinates})",
            number(&coordinate)
        );
        let list = self.name();
        let encoded = array(&list);
        let hash = json_string(&format!("assumeNotNull({})", member(value, "hash")));
        let latlon = format!(
            "concat('{{\"lat\":',arrayElement({list},2),',\"lon\":',arrayElement({list},1),'}}')"
        );
        let point = format!("concat('{{\"coordinates\":',{encoded},',\"type\":\"Point\"}}')");
        let body = format!("multiIf({kind}=0,{hash},{kind}=1,{encoded},{kind}=2,{latlon},{point})");
        let invalid = format!(
            "{active} AND (isNull({kind}) OR {kind} NOT IN (0,1,2,3) OR ({kind}=2 AND length({list})!=2) OR ({kind} IN (1,3) AND length({list}) NOT IN (2,3)))"
        );
        bind(&list, &numbers, &guard(&body, &invalid))
    }
    fn dictionary(&mut self, value: &str, active: &str) -> String {
        let acc = self.name();
        let index = self.name();
        let node = self.name();
        let child = self.name();
        let kind = member(&node, "kind");
        let indices = format!(
            "arrayFilter({child} -> tupleElement(arrayElement({value},{child}),'parent')={index}-1,arrayEnumerate({value}))"
        );
        let values = format!("arrayMap({child} -> arrayElement({acc},{child}-{index}),{indices})");
        let key = json_string(&format!(
            "assumeNotNull(tupleElement(arrayElement({value},{child}),'key'))"
        ));
        let entries = format!(
            "arrayMap({child} -> concat({key},':',arrayElement({acc},{child}-{index})),{indices})"
        );
        let object = format!("concat('{{',arrayStringConcat({entries},','),'}}')");
        let encoded = format!(
            "multiIf({kind}=0,'null',{kind}=1,if({},'true','false'),{kind}=2,{},{kind}=3,ifNull({},'null'),{kind}=4,{},{object})",
            member(&node, "boolean"),
            json_string(&format!("assumeNotNull({})", member(&node, "text"))),
            member(&node, "token"),
            array(&values)
        );
        let encoded = guard(&encoded, &format!("{active} AND ({kind}<0 OR {kind}>5)"));
        let step = bind(&node, &format!("arrayElement({value},{index})"), &encoded);
        let folded = format!(
            "arrayElement(arrayFold(({acc},{index}) -> arrayConcat([{step}],{acc}),arrayReverse(arrayEnumerate({value})),CAST([],'Array(String)')),1)"
        );
        guard(
            &folded,
            &format!(
                "{active} AND (empty({value}) OR length({value})>4096 OR tupleElement(arrayElement({value},1),'kind')!=5)"
            ),
        )
    }
}
