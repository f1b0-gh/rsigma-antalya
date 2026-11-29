//! Canonical JSON String encoding shared by ECSpect storage decoders.
use rsigma_convert::backends::clickhouse::str_literal;

pub(super) fn string(value: &str) -> String {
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
