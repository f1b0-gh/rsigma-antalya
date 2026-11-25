//! Exact retained SDK timestamp companions, without permissive date normalization.
use rsigma_convert::backends::clickhouse::str_literal;

fn bind(name: &str, value: &str, body: &str) -> String {
    format!("arrayElement(arrayMap({name} -> {body},[{value}]),1)")
}
fn field(value: &str, name: &str) -> String {
    format!("tupleElement({value},{})", str_literal(name))
}

pub(super) fn type_invalid(value: &str) -> String {
    let instant = field(value, "instant");
    let original = field(value, "original");
    let ty = "DateTime64(9, 'UTC')";
    format!(
        "arraySort(tupleNames({value}))!=['instant','original'] OR \
         toTypeName({instant}) NOT IN ({},{}) OR \
         toTypeName({original}) NOT IN ('String','Nullable(String)')",
        str_literal(ty),
        str_literal(&format!("Nullable({ty})"))
    )
}

pub(super) fn empty(value: &str) -> String {
    // Required struct leaves can be flattened to defaults beneath a null parent.
    // Presence sidecars decide whether this is an absent/null wrapper.
    format!(
        "ifNull(toUnixTimestamp64Nano({}),0)=0 AND empty(ifNull({},''))",
        field(value, "instant"),
        field(value, "original")
    )
}

/// (Original string, invalid companions, exact signed epoch nanoseconds).
/// All arithmetic stays in Int128 until the original Int64 domain is checked.
/// Invalid strings still produce safe intermediate values under eager evaluation.
pub(super) fn decode(value: &str) -> String {
    let pattern = str_literal(
        r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?([Zz]|[+-][0-9]{2}:[0-9]{2})\z",
    );
    let fraction = str_literal(r"\.([0-9]{1,9})");
    let zone = str_literal(r"([Zz]|[+-][0-9]{2}:[0-9]{2})\z");
    let parts = [
        "toInt128OrZero(substring(__rs_ts_s,1,4))",
        "toInt128OrZero(substring(__rs_ts_s,6,2))",
        "toInt128OrZero(substring(__rs_ts_s,9,2))",
        "toInt128OrZero(substring(__rs_ts_s,12,2))",
        "toInt128OrZero(substring(__rs_ts_s,15,2))",
        "toInt128OrZero(substring(__rs_ts_s,18,2))",
    ];
    let leap = "(__rs_ts_p.1%4=0 AND (__rs_ts_p.1%100!=0 OR __rs_ts_p.1%400=0))";
    let month = "toUInt64(greatest(toInt128(1),least(toInt128(12),__rs_ts_p.2)))";
    let day_limit =
        format!("arrayElement([31,28+toUInt8({leap}),31,30,31,30,31,31,30,31,30,31],{month})");
    let ordinal = format!(
        "365*(__rs_ts_p.1-1)+intDiv(__rs_ts_p.1-1,4)-intDiv(__rs_ts_p.1-1,100)+intDiv(__rs_ts_p.1-1,400)+arrayElement([0,31,59,90,120,151,181,212,243,273,304,334],{month})+toInt128({leap} AND __rs_ts_p.2>2)+__rs_ts_p.3-1-719162"
    );
    let offset = "(toInt128OrZero(substring(__rs_ts_z,2,2))*60+toInt128OrZero(substring(__rs_ts_z,5,2)))*60*if(startsWith(__rs_ts_z,'-'),-1,1)";
    let nanos = format!(
        "((({ordinal})*86400+__rs_ts_p.4*3600+__rs_ts_p.5*60+__rs_ts_p.6-({offset}))*1000000000+toInt128OrZero(rightPad(extract(__rs_ts_s,{fraction}),9,'0')))"
    );
    let invalid = format!(
        "({}) OR isNull(__rs_ts_v.instant) OR isNull(__rs_ts_v.original) \
         OR length(__rs_ts_s)>35 OR NOT match(__rs_ts_s,{pattern}) \
         OR __rs_ts_p.1<1 OR __rs_ts_p.2<1 OR __rs_ts_p.2>12 \
         OR __rs_ts_p.3<1 OR __rs_ts_p.3>{day_limit} \
         OR __rs_ts_p.4>23 OR __rs_ts_p.5>59 OR __rs_ts_p.6>59 \
         OR __rs_ts_z='-00:00' OR toInt128OrZero(substring(__rs_ts_z,2,2))>23 \
         OR toInt128OrZero(substring(__rs_ts_z,5,2))>59 \
         OR __rs_ts_n<toInt128('-9223372036854775808') \
         OR __rs_ts_n>toInt128('9223372036854775807') \
         OR __rs_ts_n!=toInt128(ifNull(toUnixTimestamp64Nano(__rs_ts_v.instant),0))",
        type_invalid("__rs_ts_v")
    );
    let body = format!(
        "tuple(__rs_ts_s,toUInt8(ifNull({invalid},true)),ifNull(toUnixTimestamp64Nano(__rs_ts_v.instant),toInt64(0)))"
    );
    let body = bind("__rs_ts_n", &nanos, &body);
    let body = bind("__rs_ts_z", &format!("extract(__rs_ts_s,{zone})"), &body);
    let body = bind("__rs_ts_p", &format!("tuple({})", parts.join(",")), &body);
    let body = bind("__rs_ts_s", "ifNull(__rs_ts_v.original,'')", &body);
    bind("__rs_ts_v", value, &body)
}

pub(super) fn logical(value: &str, state: &str) -> String {
    let body = format!(
        "arrayElement([if({state}=2,CAST(__rs_ts_dec.1,'Nullable(String)'),NULL)],\
         1+throwIf(({}) OR ({state}=2 AND __rs_ts_dec.2) OR ({state}!=2 AND NOT ({})),\
         'RSigma: invalid retained timestamp companions'))",
        type_invalid(value),
        empty(value)
    );
    bind("__rs_ts_dec", &decode(value), &body)
}

pub(super) fn clock(value: &str) -> String {
    bind(
        "__rs_ts_clock",
        &decode(value),
        "arrayElement([fromUnixTimestamp64Micro(intDiv(__rs_ts_clock.3,toInt64(1000)),'UTC')],1+throwIf(__rs_ts_clock.2 OR __rs_ts_clock.3%1000!=0,'RSigma: invalid ECSpect microsecond timestamp'))",
    )
}
