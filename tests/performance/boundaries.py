"""Window counterexamples are qualified separately from throughput workloads."""

from cases import Case, event
from conversion import ROUTES, convert, error_record
from execution import admit, execute
from storage import ingest


def qualify_windows(services, binary):
    rows = [event(0), event(1)]
    rows[0]["@timestamp"] = "1970-01-01T00:01:39Z"
    rows[1]["@timestamp"] = "1970-01-01T00:01:40Z"
    ingest(services, 2, rows=rows)
    cases = [
        (
            Case("two_buckets", "{'E|contains': attack}", (0, 1), kind="event_count"),
            [(90_000_000, "alice-0", 1), (100_000_000, "alice-0", 1)],
        ),
        (
            Case(
                "sliding_boundary",
                "{'E|contains': attack}",
                (0, 1),
                kind="event_count",
                window="sliding",
                threshold=2,
            ),
            [("alice-0", 2)],
        ),
    ]
    report = {}
    for case, oracle in cases:
        report[case.name] = {}
        for route in ROUTES:
            try:
                compiled = convert(case, route, binary, 0, 1)
                actual, timing = execute(services, case, route, compiled)
                admit(actual, oracle)
                report[case.name][route] = {
                    "status": "equivalent",
                    "actual": actual,
                    "expected": oracle,
                    "timing": timing,
                    "compiled": compiled,
                }
            except Exception as error:
                report[case.name][route] = {
                    "status": "unsupported_or_different",
                    "causes": error_record(error),
                }
    return report
