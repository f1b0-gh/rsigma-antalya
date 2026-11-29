//! Retained SDK typed trees: bounded ownership validation and original JSON.
use super::{ProjectionError, Value, bind, json_string, list, str_literal, tuple};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Unsigned {
    Uint64,
    Decimal,
    Int64,
    Reject,
}
impl Unsigned {
    pub(super) fn parse(layout: &Value) -> Result<Self, ProjectionError> {
        match layout.get("unsigned").and_then(Value::as_str) {
            Some("uint64") => Ok(Self::Uint64),
            Some("uint64_decimal") => Ok(Self::Decimal),
            Some("int64") => Ok(Self::Int64),
            Some("reject") => Ok(Self::Reject),
            _ => Err(ProjectionError::Descriptor),
        }
    }
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Uint64 => "uint64",
            Self::Decimal => "uint64_decimal",
            Self::Int64 => "int64",
            Self::Reject => "reject",
        }
    }
    fn physical(self) -> &'static str {
        match self {
            Self::Decimal => "Decimal(20, 0)",
            Self::Int64 => "Int64",
            Self::Uint64 | Self::Reject => "UInt64",
        }
    }
}

pub(super) fn types(
    layout: &Value,
    value: &str,
    out: &mut Vec<String>,
) -> Result<(), ProjectionError> {
    let unsigned = Unsigned::parse(layout)?;
    let node = format!("arrayElement({value},1)");
    let fields = [
        ("id", "Int64"),
        ("parent", "Int64"),
        ("key", "String"),
        ("index", "Int64"),
        ("kind", "String"),
        ("string_value", "String"),
        ("bool_value", "Bool"),
        ("int_value", "Int64"),
        ("uint_value", unsigned.physical()),
        ("float_value", "Float64"),
    ];
    out.push(format!(
        "NOT startsWith(toTypeName({value}),'Array(Tuple(')"
    ));
    out.push(format!(
        "arraySort(tupleNames({node}))!=arraySort({})",
        list(
            &fields
                .iter()
                .map(|(n, _)| (*n).to_owned())
                .collect::<Vec<_>>()
        )
    ));
    for (name, ty) in fields {
        out.push(format!(
            "toTypeName({}) NOT IN ({},{})",
            tuple::field(&node, name),
            str_literal(ty),
            str_literal(&format!("Nullable({ty})"))
        ));
    }
    Ok(())
}

/// Return (original JSON, invalid). Validate ownership independently of row order.
pub(super) fn decode(layout: &Value, value: &str, depth: usize) -> Result<String, ProjectionError> {
    let unsigned = Unsigned::parse(layout)?;
    let levels = 64usize.checked_sub(depth).ok_or(ProjectionError::Limit)?;
    // Each binding is evaluated once. Sorted IDs permit binary parent lookup;
    // ancestor propagation is bounded by the retained SDK's depth contract.
    let mut bindings: Vec<(&str, String)> = vec![
        ("tn",format!("arraySort(n -> n.id,arraySlice({value},1,100001))")),
        ("ti","arrayMap(n -> n.id,tn)".into()),
        ("tp","arrayMap(n -> if(isNull(n.parent),toUInt64(0),indexOfAssumeSorted(ti,assumeNotNull(n.parent))),tn)".into()),
        ("tx","arrayEnumerate(tn)".into()),
        ("ta",format!("arrayFold((paths,step) -> arrayMap(i -> if(tn[i].id=0,[toUInt64(i)],if(tp[i]>0 AND notEmpty(paths[tp[i]]),arrayPushBack(paths[tp[i]],toUInt64(i)),CAST([],'Array(UInt64)'))),tx),range(least(toUInt64({levels}),length(tn))),arrayMap(i -> if(tn[i].id=0,[toUInt64(i)],CAST([],'Array(UInt64)')),tx))")),
        ("tt","arraySort(i -> arrayMap(p -> tuple(ifNull(tn[p].key,''),ifNull(tn[p].index,0)),ta[i]),tx)".into()),
        ("tc","arrayMap(i -> arrayReverse(arrayFilter(p -> tn[p].kind IN ('object','array'),ta[i])),tx)".into()),
    ];
    let number = "toString(ifNull(n.float_value,toFloat64(0)))";
    let float = format!(
        "if(ifNull(n.float_value,0)=0,if(bitTest(reinterpretAsUInt64(ifNull(n.float_value,toFloat64(0))),63),'-0.0','0.0'),if(position({number},'.')=0 AND positionCaseInsensitive({number},'e')=0,concat({number},'.0'),{number}))"
    );
    let string = json_string("ifNull(n.string_value,'')");
    bindings.push(("tv",format!("arrayMap(n -> multiIf(n.kind='object','{{',n.kind='array','[',n.kind='null','null',n.kind='string',{string},n.kind='bool',if(ifNull(n.bool_value,false),'true','false'),n.kind='int64',toString(ifNull(n.int_value,0)),n.kind='uint64',toString(ifNull(n.uint_value,0)),{float}),tn)")));
    let key = json_string("ifNull(tn[i].key,'')");
    bindings.push(("ts",format!("arrayMap((i,ordinal) -> concat(arrayStringConcat(arrayMap(p -> if(tn[p].kind='object','}}',']'),arraySlice(tc[tt[ordinal-1]],1,toUInt64(greatest(0,toInt64(length(tc[tt[ordinal-1]]))-toInt64(length(ta[i]))+1))))),if(ordinal=1 OR tn[tt[ordinal-1]].id=ifNull(tn[i].parent,-1),'',','),if(tn[tp[i]].kind='object',concat({key},':'),''),tv[i]),tt,arrayEnumerate(tt))")));
    bindings.push(("to", "arrayFilter(i -> tn[tp[i]].kind='object',tx)".into()));
    bindings.push((
        "th",
        "arraySort(i -> tuple(tp[i],ifNull(tn[i].index,toInt64(-1))),arrayFilter(i -> tp[i]>0,tx))"
            .into(),
    ));
    bindings.push(("tr", "arrayEnumerateUniq(arrayMap(i -> tp[i],th))".into()));
    let uint_bad = match unsigned {
        Unsigned::Decimal => {
            "isNull(n.uint_value) OR n.uint_value<0 OR n.uint_value>toDecimal128('18446744073709551615',0)"
        }
        Unsigned::Uint64 => "isNull(n.uint_value)",
        Unsigned::Int64 | Unsigned::Reject => "true",
    };
    let invalid = format!(
        "empty(tn) OR length(tn)>100000 OR length(arrayDistinct(ti))!=length(tn) OR arrayCount(i -> i=0,ti)!=1 \
        OR arrayExists(n -> isNull(n.id) OR n.id<0 OR isNull(n.kind) OR n.kind NOT IN ('object','array','null','string','bool','int64','uint64','float64') \
        OR (n.id=0 AND (isNotNull(n.parent) OR isNotNull(n.key) OR isNotNull(n.index))) \
        OR (n.id!=0 AND (isNull(n.parent) OR n.parent<0)) \
        OR (n.kind!='string' AND isNotNull(n.string_value)) OR (n.kind!='bool' AND isNotNull(n.bool_value)) \
        OR (n.kind!='int64' AND isNotNull(n.int_value)) OR (n.kind!='uint64' AND isNotNull(n.uint_value)) \
        OR (n.kind!='float64' AND isNotNull(n.float_value)) \
        OR (n.kind='string' AND (isNull(n.string_value) OR NOT isValidUTF8(ifNull(n.string_value,'')))) \
        OR (n.kind='bool' AND isNull(n.bool_value)) OR (n.kind='int64' AND isNull(n.int_value)) \
        OR (n.kind='uint64' AND ({uint_bad})) \
        OR (n.kind='float64' AND (isNull(n.float_value) OR NOT isFinite(ifNull(n.float_value,0)))),tn) \
        OR arrayExists(i -> empty(ta[i]) OR length(ta[i])>{max_depth} OR (tn[i].id!=0 AND tp[i]=0) \
        OR (tp[i]>0 AND tn[tp[i]].kind NOT IN ('object','array')) \
        OR (tn[tp[i]].kind='object' AND (isNull(tn[i].key) OR NOT isValidUTF8(ifNull(tn[i].key,'')) OR isNotNull(tn[i].index))) \
        OR (tn[tp[i]].kind='array' AND (isNotNull(tn[i].key) OR isNull(tn[i].index))),tx) \
        OR length(arrayDistinct(arrayMap(i -> tuple(tp[i],tn[i].key),to)))!=length(to) \
        OR arrayExists((i,rank) -> tn[tp[i]].kind='array' AND tn[i].index!=toInt64(rank)-1,th,tr)",
        max_depth = levels + 1
    );
    let mut result = format!(
        "tuple(concat(arrayStringConcat(ts),arrayStringConcat(arrayMap(p -> if(tn[p].kind='object','}}',']'),tc[tt[-1]]))),toUInt8(ifNull({invalid},true)),arrayMax(arrayMap(p -> length(p),ta)))"
    );
    for (name, value) in bindings.into_iter().rev() {
        result = bind(name, &value, &result);
    }
    Ok(result)
}
