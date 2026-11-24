use crate::Error;

/// Narrow check over renderer output, not an authorization engine or SQL parser.
/// No allocation: skip escaped literals/identifiers and inspect bare tokens.
pub(crate) fn validate(sql: &str) -> Result<(), Error> {
    let mut rest = sql.trim().as_bytes();
    let first_end = rest
        .iter()
        .position(|b| !b.is_ascii_alphabetic())
        .unwrap_or(rest.len());
    let first = rest.get(..first_end).ok_or(Error::Statement)?;
    if !first.eq_ignore_ascii_case(b"SELECT") && !first.eq_ignore_ascii_case(b"WITH") {
        return Err(Error::Statement);
    }
    while let Some((&byte, tail)) = rest.split_first() {
        let current = rest;
        rest = tail;
        match byte {
            b'\'' | b'"' | b'`' => loop {
                let Some((&next, tail)) = rest.split_first() else {
                    return Err(Error::Statement);
                };
                rest = tail;
                if next == b'\\' {
                    rest = rest.get(1..).ok_or(Error::Statement)?;
                } else if next == byte {
                    if rest.first() == Some(&byte) {
                        rest = rest.get(1..).ok_or(Error::Statement)?;
                    } else {
                        break;
                    }
                }
            },
            b';' | b'#' => return Err(Error::Statement),
            b'-' if rest.first() == Some(&b'-') => return Err(Error::Statement),
            b'/' if rest.first() == Some(&b'*') => return Err(Error::Statement),
            _ if byte.is_ascii_alphabetic() || byte == b'_' => {
                let size = tail
                    .iter()
                    .position(|b| !b.is_ascii_alphanumeric() && *b != b'_')
                    .unwrap_or(tail.len());
                // Include the first byte without indexing or copying the token.
                let token = current.get(..=size).ok_or(Error::Statement)?;
                if [
                    b"SETTINGS".as_slice(),
                    b"FORMAT",
                    b"INSERT",
                    b"CREATE",
                    b"ALTER",
                    b"DROP",
                    b"DELETE",
                    b"TRUNCATE",
                    b"INTO",
                    b"OUTFILE",
                ]
                .iter()
                .any(|forbidden| token.eq_ignore_ascii_case(forbidden))
                {
                    return Err(Error::Statement);
                }
                rest = tail.get(size..).ok_or(Error::Statement)?;
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_inline_lifecycle_overrides_and_multiple_statements() {
        for sql in [
            "SELECT 1 SETTINGS log_queries=0",
            "WITH x AS (SELECT 1 SETTINGS log_comment='spoof') SELECT * FROM x",
            "SELECT 1 FORMAT JSON",
            "SELECT 1; SELECT 2",
            "SELECT 1 -- SETTINGS log_queries=0",
            "SELECT 1 /* comment */",
            "DROP TABLE events",
            "SELECT 'unclosed",
        ] {
            assert!(matches!(validate(sql), Err(Error::Statement)), "{sql}");
        }
    }

    #[test]
    fn preserves_quoted_data_that_looks_like_sql() -> Result<(), Error> {
        for sql in [
            "SELECT 'SETTINGS log_comment=spoof; FORMAT JSON' AS value",
            "SELECT `SETTINGS` FROM `events; DROP TABLE x` WHERE E='a\\'--'",
            "WITH x AS (SELECT 'a''b' AS E) SELECT * FROM x",
            "SELECT * FROM events WHERE E='é🙂; /* hello */'",
        ] {
            validate(sql)?;
        }
        Ok(())
    }
}
