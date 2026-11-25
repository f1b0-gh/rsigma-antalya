//! Type metadata has compact (system.columns) and pretty (DESCRIBE) forms.
pub(super) fn equivalent_types(mut expected: &str, mut observed: &str) -> bool {
    let mut seen = false;
    loop {
        expected = expected.trim_start_matches(|c: char| c.is_ascii_whitespace());
        observed = observed.trim_start_matches(|c: char| c.is_ascii_whitespace());
        if expected.is_empty() || observed.is_empty() {
            return seen && expected.is_empty() && observed.is_empty();
        }
        let Some((left, rest_left)) = token(expected) else {
            return false;
        };
        let Some((right, rest_right)) = token(observed) else {
            return false;
        };
        if left != right {
            return false;
        }
        expected = rest_left;
        observed = rest_right;
        seen = true;
    }
}

fn punctuation(byte: u8) -> bool {
    byte.is_ascii_punctuation() && byte != b'_'
}

// Preserve token boundaries and every quoted byte. This compares two type
// descriptions; it does not parse arbitrary SQL or accept aliases/coercions.
fn token(input: &str) -> Option<(&str, &str)> {
    let bytes = input.as_bytes();
    let first = *bytes.first()?;
    if matches!(first, b'\'' | b'"' | b'`') {
        let mut end = 1;
        while end < bytes.len() {
            match bytes[end] {
                b'\\' => end += 2,
                byte if byte == first => {
                    if bytes.get(end + 1) == Some(&first) {
                        end += 2;
                    } else {
                        return Some(input.split_at(end + 1));
                    }
                }
                _ => end += 1,
            }
        }
        None
    } else if punctuation(first) {
        Some(input.split_at(1))
    } else {
        let end = bytes
            .iter()
            .take_while(|&&b| !b.is_ascii_whitespace() && !punctuation(b))
            .count();
        Some(input.split_at(end))
    }
}

#[cfg(test)]
mod tests {
    use super::equivalent_types;

    #[test]
    fn only_unquoted_whitespace_may_differ() {
        assert!(equivalent_types(
            "Tuple(`@timestamp` Nullable(String), n Nullable(Decimal(20, 0)))",
            "Tuple(\n    `@timestamp` Nullable(String),\n    n Nullable(Decimal(20, 0)))"
        ));
        assert!(equivalent_types(
            "DateTime64(6,'UTC')",
            "DateTime64 ( 6 , 'UTC' )"
        ));
        assert!(equivalent_types(
            "Tuple(`a\\` b` String)",
            "Tuple( `a\\` b` String )"
        ));
        assert!(equivalent_types(
            "Tuple(`a`` b` String)",
            "Tuple( `a`` b` String )"
        ));
        for (left, right) in [
            ("Tuple(`a b` String)", "Tuple(`ab` String)"),
            ("Tuple(a String)", "Tuple(aString)"),
            ("Nullable(Int64)", "Int64"),
            ("Decimal(20,0)", "Decimal(20,1)"),
            ("DateTime64(6,'UTC')", "DateTime64(6,'U TC')"),
            ("Array(String)", "Array(Nullable(String))"),
            ("Tuple(a Int64,b String)", "Tuple(b String,a Int64)"),
            ("Tuple(`unterminated)", "Tuple(`unterminated)"),
            ("", ""),
        ] {
            assert!(!equivalent_types(left, right), "{left} / {right}");
        }
    }
}
