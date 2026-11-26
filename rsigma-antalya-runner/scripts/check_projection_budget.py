"""Run the wide-descriptor regression with a child-only memory ceiling on Linux."""
import argparse
import json
from pathlib import Path
import resource
import subprocess
import time

TEST = "retained_wide_tuple_is_refused_with_a_typed_budget_error"
ADDRESS_SPACE = 256 * 1024 * 1024


def limits():
    resource.setrlimit(resource.RLIMIT_AS, (ADDRESS_SPACE, ADDRESS_SPACE))
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--test-binary", type=Path, required=True,
                        help="ecspect_tuples executable emitted by cargo test --no-run")
    args = parser.parse_args()
    command = [str(args.test_binary.resolve(strict=True)), TEST, "--exact",
               "--nocapture", "--test-threads=1"]
    start = time.monotonic()
    result = subprocess.run(command, preexec_fn=limits, timeout=30,
                            capture_output=True, text=True)
    # libtest exits successfully for a filter matching no tests. That is not
    # evidence that the allocation guard ran.
    passed = result.returncode == 0 and "1 passed; 0 failed; 0 ignored" in result.stdout
    print(json.dumps({
        "passed": passed, "exit": result.returncode,
        "address_space_bytes": ADDRESS_SPACE, "seconds": time.monotonic() - start,
        "stdout": result.stdout, "stderr": result.stderr,
    }, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
