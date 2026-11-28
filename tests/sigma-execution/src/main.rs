#![deny(clippy::unwrap_used, clippy::expect_used)]
mod error;
mod shard;
use error::{Error, Result};
mod fixture;
mod process;
mod reference;
mod sql;
use fixture::{Case, compare, load_cases};
use reference::verify_reference;
use sql::convert;
fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
fn run() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mut live = false;
    let mut fixtures = None;
    let mut output = None;
    let mut filter = None;
    let mut profile_filter = None;
    let mut shard = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--engine" if !live => live = true,
            "--output" if output.is_none() => {
                output = Some(std::path::PathBuf::from(
                    args.next()
                        .ok_or(Error::Arguments("missing output directory"))?,
                ))
            }
            "--fixtures" if fixtures.is_none() => {
                fixtures = Some(std::path::PathBuf::from(
                    args.next()
                        .ok_or(Error::Arguments("missing fixture directory"))?,
                ))
            }
            "--filter" if filter.is_none() => {
                filter = Some(args.next().ok_or(Error::Arguments("missing case filter"))?)
            }
            "--profile" if profile_filter.is_none() => {
                profile_filter = Some(
                    args.next()
                        .ok_or(Error::Arguments("missing profile filter"))?,
                )
            }
            "--shard" if shard.is_none() => {
                shard = Some(
                    args.next()
                        .ok_or(Error::Arguments("missing shard INDEX/COUNT"))?
                        .parse::<shard::Shard>()?,
                );
            }
            _ => return Err(Error::UnknownArgument(arg)),
        }
    }
    let out = output.ok_or(Error::Arguments(
        "use --output NEW_DIRECTORY [--fixtures DIRECTORY] [--engine] [--filter ID_SUBSTRING] [--profile NAME] [--shard INDEX/COUNT]",
    ))?;
    let inputs = match fixtures {
        Some(path) => fixture::load_cases_from(&path)?,
        None => load_cases()?,
    };
    let cases = inputs
        .into_iter()
        .enumerate()
        .filter(|(ordinal, _)| shard.is_none_or(|s| s.contains(*ordinal)))
        .map(|(_, case)| case)
        .filter(|c| filter.as_ref().is_none_or(|f| c.id.contains(f)))
        .map(|mut case| {
            case.profiles
                .retain(|p| profile_filter.as_ref().is_none_or(|f| p == f));
            case
        })
        .filter(|c| !c.profiles.is_empty())
        .collect::<Vec<_>>();
    if cases.is_empty() {
        return Err(Error::NoCases);
    }
    if out.exists() {
        return Err(Error::OutputExists(out));
    }
    std::fs::create_dir_all(&out)?;
    let mut records = Vec::new();
    let mut failures = 0;
    let mut sequence = 0;
    for case in cases {
        let reference = verify_reference(&case).map_err(std::sync::Arc::new);
        if let Err(e) = &reference {
            eprintln!("{e}");
        }
        for profile in &case.profiles {
            sequence += 1;
            let result: Result<&str> = (|| {
                if let Err(source) = &reference {
                    return Err(Error::Reference {
                        case: case.id.clone(),
                        source: std::sync::Arc::clone(source),
                    });
                }
                match convert(&case, profile)? {
                    None => Ok("explicit_rejection"),
                    Some(query) if live => {
                        let rows = process::execute(
                            &query,
                            &out.join(format!("{}-{profile}", case.id)),
                            sequence,
                        )?;
                        compare(&rows, &case.expected, &format!("{} {profile}", case.id))?;
                        Ok("executed")
                    }
                    Some(query) => {
                        let dir = out.join(format!("{}-{profile}", case.id));
                        std::fs::create_dir_all(&dir)?;
                        std::fs::write(dir.join("query.sql"), query)?;
                        Ok("reference_and_conversion_only")
                    }
                }
            })();
            let (status, error) = match result {
                Ok(s) => (s, None),
                Err(e) => {
                    failures += 1;
                    eprintln!("{} {profile}: {e}", case.id);
                    ("failed", Some(e.to_string()))
                }
            };
            records.push(serde_json::json!({"case":case.id,"family":case.family,"profile":profile,"status":status,"reason":case.rejection,"error":error}));
        }
    }
    let report = serde_json::json!({"engine_requested":live,"shard":shard,"image":process::IMAGE,"filter":filter,"profile_filter":profile_filter,"engine_command_override":std::env::var("RSIGMA_MATRIX_ENGINE_JSON").ok(),"failures":failures,"cases":records});
    std::fs::write(out.join("report.json"), serde_json::to_vec_pretty(&report)?)?;
    println!(
        "{} profile cases; {failures} failures; report {}",
        records.len(),
        out.join("report.json").display()
    );
    if failures > 0 {
        return Err(Error::MatrixFailed { failures });
    }
    Ok(())
}
#[cfg(test)]
mod tests {
    #[test]
    fn fixture_oracles_match_reference_and_declared_conversion_profiles() -> super::Result<()> {
        let cases = super::load_cases()?;
        assert!(!cases.is_empty());
        for case in &cases {
            super::verify_reference(case)?;
            for profile in &case.profiles {
                super::convert(case, profile)?;
            }
        }
        Ok(())
    }
    #[test]
    fn incorrect_oracle_is_a_failure() -> super::Result<()> {
        let mut case = super::load_cases()?
            .into_iter()
            .next()
            .ok_or(super::Error::NoCases)?;
        case.expected_eval = vec![serde_json::json!({"id":99999})];
        assert!(super::verify_reference(&case).is_err());
        Ok(())
    }
    #[test]
    fn refusal_checks_the_missing_dependency() -> super::Result<()> {
        let mut case = super::load_cases()?
            .into_iter()
            .find(|c| c.id == "chained_count")
            .ok_or(super::Error::MissingFixture("chained_count"))?;
        case.rule = case.rule.replace("rules: [child]", "rules: [missing]");
        case.rejection = Some(super::fixture::Rejection::UnresolvedReference {
            reference: "missing".into(),
        });
        assert!(super::convert(&case, "columns")?.is_none());
        case.rejection = Some(super::fixture::Rejection::UnresolvedReference {
            reference: "child".into(),
        });
        assert!(super::convert(&case, "columns").is_err());
        Ok(())
    }
    #[test]
    fn duplicated_output_is_not_deduplicated_by_the_comparator() -> super::Result<()> {
        assert!(
            super::compare(
                &[serde_json::json!({"id":1}), serde_json::json!({"id":1})],
                &[serde_json::json!({"id":1})],
                "duplicates"
            )
            .is_err()
        );
        Ok(())
    }
}
