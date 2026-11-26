use crate::{Error, Result};
use serde_json::Value;
use std::{
    fs::File,
    io::Read,
    path::Path,
    process::{Command, Stdio},
    time::{Duration, Instant},
};
pub const IMAGE: &str = "altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf";

const MAX_SQL_BYTES: usize = 2 * 1024 * 1024;

pub fn execute(sql: &str, dir: &Path, sequence: usize) -> Result<Vec<Value>> {
    let name = format!("rsigma-matrix-{}-{sequence}", std::process::id());
    let custom = std::env::var("RSIGMA_MATRIX_ENGINE_JSON").ok();
    let args: Vec<String> = if let Some(s) = custom.as_ref() {
        serde_json::from_str(s)?
    } else {
        vec![
            "docker".into(),
            "run".into(),
            "--rm".into(),
            "-i".into(),
            "--name".into(),
            name.clone(),
            "--network=none".into(),
            "--memory=1g".into(),
            "--cpus=2".into(),
            "--entrypoint".into(),
            "clickhouse".into(),
            IMAGE.into(),
            "local".into(),
            "--max_threads=1".into(),
            format!("--max_query_size={MAX_SQL_BYTES}"),
            "--max_ast_elements=250000".into(),
            "--max_memory_usage=700000000".into(),
        ]
    };
    execute_command(
        sql,
        dir,
        &args,
        custom.is_none().then_some(name.as_str()),
        Duration::from_secs(45),
    )
}

fn execute_command(
    sql: &str,
    dir: &Path,
    args: &[String],
    container: Option<&str>,
    timeout: Duration,
) -> Result<Vec<Value>> {
    if sql.len() > MAX_SQL_BYTES {
        return Err(Error::SqlLimit);
    }
    std::fs::create_dir_all(dir)?;
    std::fs::write(dir.join("query.sql"), sql)?;
    if args.is_empty() {
        return Err(Error::EmptyCommand);
    }
    let mut command = Command::new(&args[0]);
    command.args(&args[1..]);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let mut child = command
        .stdin(File::open(dir.join("query.sql"))?)
        .stdout(File::create(dir.join("stdout.jsonl"))?)
        .stderr(File::create(dir.join("stderr.log"))?)
        .spawn()?;
    let start = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if start.elapsed() > timeout {
            #[cfg(unix)]
            {
                bounded_cleanup(Command::new("kill").args([
                    "-KILL",
                    "--",
                    &format!("-{}", child.id()),
                ]));
            }
            let _ = child.kill();
            let _ = child.wait();
            if let Some(name) = container {
                bounded_cleanup(Command::new("docker").args(["rm", "-f", name]));
            }
            return Err(Error::EngineTimeout(dir.into()));
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    if !status.success() {
        return Err(Error::EngineExit {
            status,
            evidence: dir.into(),
            stderr: bounded(&dir.join("stderr.log"))?,
        });
    }
    bounded(&dir.join("stdout.jsonl"))?
        .lines()
        .filter(|s| !s.is_empty())
        .map(|s| Ok(serde_json::from_str(s)?))
        .collect()
}
// Cleanup must not turn an engine timeout into an unbounded wait on Docker.
fn bounded_cleanup(command: &mut Command) {
    let Ok(mut child) = command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
    else {
        return;
    };
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) if start.elapsed() < Duration::from_secs(2) => {
                std::thread::sleep(Duration::from_millis(20))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return;
            }
        }
    }
}
fn bounded(path: &Path) -> Result<String> {
    let mut s = String::new();
    File::open(path)?
        .take(4 * 1024 * 1024 + 1)
        .read_to_string(&mut s)?;
    if s.len() > 4 * 1024 * 1024 {
        return Err(Error::OutputLimit(path.into()));
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn run_script(script: &str, timeout: Duration) -> Result<Vec<Value>> {
        // Evidence stays under the ignored local directory of this checkout.
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../local/matrix-harness-tests");
        std::fs::create_dir_all(&root)?;
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let dir = root.join(format!("{}-{unique}", std::process::id()));
        execute_command(
            &"x".repeat(256 * 1024),
            &dir,
            &["python3".into(), "-c".into(), script.into()],
            None,
            timeout,
        )
    }
    #[test]
    fn exited_parent_does_not_block_on_inherited_stdin() {
        let start = Instant::now();
        let result = run_script(
            "import subprocess; subprocess.Popen(['sleep', '2'])",
            Duration::from_secs(2),
        );
        assert!(
            start.elapsed() < Duration::from_millis(1500),
            "inherited stdin bypassed the deadline"
        );
        assert!(result.is_ok(), "{result:?}");
    }
    #[test]
    fn engine_failure_is_not_an_empty_result() {
        let result = run_script(
            "import sys; sys.stdin.read(); sys.exit(7)",
            Duration::from_secs(2),
        );
        assert!(matches!(result, Err(Error::EngineExit { .. })));
    }
    #[test]
    fn malformed_engine_rows_fail() {
        assert!(
            run_script(
                "import sys; sys.stdin.read(); print('not json')",
                Duration::from_secs(2)
            )
            .is_err()
        );
    }
    #[test]
    fn engine_deadline_fails() {
        let result = run_script("import time; time.sleep(30)", Duration::from_millis(100));
        assert!(matches!(result, Err(Error::EngineTimeout(_))));
    }
}
