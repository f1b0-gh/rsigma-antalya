//! Narrow experimental residual predicate: Int64 Value >= 4 over TSV id/Value.
#![forbid(unsafe_code)]
use std::error::Error;
use std::fmt;
use std::io::{self, BufRead, Write};
use std::num::ParseIntError;

#[derive(Debug)]
enum ProbeError {
    Io(io::Error),
    Integer(ParseIntError),
    Columns,
    RowTooLong,
    CountOverflow,
    Arguments,
}
impl fmt::Display for ProbeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(_) => f.write_str("probe I/O failed"),
            Self::Integer(_) => f.write_str("invalid integer in TSV"),
            Self::Columns => f.write_str("expected exactly two TSV columns"),
            Self::RowTooLong => f.write_str("TSV row exceeds 64 bytes"),
            Self::CountOverflow => f.write_str("match count overflow"),
            Self::Arguments => f.write_str("expected no arguments or --identities"),
        }
    }
}
impl Error for ProbeError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Integer(error) => Some(error),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_integer_edges_and_identities() -> Result<(), ProbeError> {
        let mut output = Vec::new();
        process(
            &b"0\t-9223372036854775808\n1\t3\n2\t4\n3\t9223372036854775807\n"[..],
            &mut output,
            true,
        )?;
        assert_eq!(output, b"2\n3\n");
        Ok(())
    }
    #[test]
    fn refuses_bad_input_with_typed_causes() {
        assert!(matches!(
            process(&b"0\tx\n"[..], &mut Vec::new(), false),
            Err(ProbeError::Integer(_))
        ));
        assert!(matches!(
            process(&b"0\t4\t5\n"[..], &mut Vec::new(), false),
            Err(ProbeError::Columns)
        ));
        assert!(matches!(
            process(&b"0\t9223372036854775808\n"[..], &mut Vec::new(), false),
            Err(ProbeError::Integer(_))
        ));
        assert!(matches!(
            process(&[b'1'; 65][..], &mut Vec::new(), false),
            Err(ProbeError::RowTooLong)
        ));
    }
}

fn process(
    mut input: impl BufRead,
    mut output: impl Write,
    identities: bool,
) -> Result<(), ProbeError> {
    let mut line = String::with_capacity(64);
    let mut count = 0_u64;
    loop {
        line.clear();
        // A bounded reader rejects oversized records before allocating the entire row.
        let bytes = std::io::Read::take(&mut input, 65)
            .read_line(&mut line)
            .map_err(ProbeError::Io)?;
        if bytes == 0 {
            break;
        }
        if bytes > 64 {
            return Err(ProbeError::RowTooLong);
        }
        let (id, value) = line
            .trim_end_matches('\n')
            .split_once('\t')
            .ok_or(ProbeError::Columns)?;
        if value.contains('\t') {
            return Err(ProbeError::Columns);
        }
        let id: u64 = id.parse().map_err(ProbeError::Integer)?;
        let value: i64 = value.parse().map_err(ProbeError::Integer)?;
        if value >= 4 {
            count = count.checked_add(1).ok_or(ProbeError::CountOverflow)?;
            if identities {
                writeln!(output, "{id}").map_err(ProbeError::Io)?;
            }
        }
    }
    if !identities {
        writeln!(output, "{count}").map_err(ProbeError::Io)?;
    }
    output.flush().map_err(ProbeError::Io)
}

fn run() -> Result<(), ProbeError> {
    let mut args = std::env::args().skip(1);
    let identities = match args.next().as_deref() {
        None => false,
        Some("--identities") if args.next().is_none() => true,
        _ => return Err(ProbeError::Arguments),
    };
    process(
        io::stdin().lock(),
        io::BufWriter::new(io::stdout().lock()),
        identities,
    )
}

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            if let Some(cause) = error.source() {
                eprintln!("caused by: {cause}");
            }
            std::process::ExitCode::FAILURE
        }
    }
}
