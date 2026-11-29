"""Three small independently specified scenarios and delivery variants.

Public XML observations are explicitly adapted to Windows JSON before normalization. Expectations never feed engines.
Event clocks are controlled derivatives, not original capture timestamps.
"""
from dataclasses import dataclass

ACCESS = r"""title: Windows target path
id: 641fc1f8-5a3a-4449-bc5c-169d363dc001
name: access
logsource: {category: test}
detection:
  selected:
    event.code: '10'
    ecspect.target.sysmon_process_access.target_executable|re: '^C:/Windows/System32/lsass\.exe$'
  condition: selected
"""
CREATE = """title: Process creation
id: 641fc1f8-5a3a-4449-bc5c-169d363dc002
name: create
logsource: {category: test}
detection:
  selected: {event.code: '1'}
  condition: selected
"""
COUNT = """title: Transient access count
id: 641fc1f8-5a3a-4449-bc5c-169d363dc003
correlation:
  type: event_count
  rules: [access]
  group-by: [host.name]
  timespan: 5s
  condition: {eq: 2}
"""
ORDERED = """title: Creation then access
id: 641fc1f8-5a3a-4449-bc5c-169d363dc004
correlation:
  type: temporal_ordered
  rules: [create, access]
  group-by: [host.name]
  timespan: 5s
  condition: {gte: 2}
"""
HOST = "WS-01.office.example"
OFFSETS = [0, 1, 2, 10]


@dataclass(frozen=True)
class Scenario:
    name: str
    rules: str
    rule_id: str
    source_indices: tuple


SCENARIOS = (
    Scenario("detection", ACCESS, "641fc1f8-5a3a-4449-bc5c-169d363dc001", (2, 1, 2, 2)),
    Scenario("count", ACCESS + "---\n" + COUNT, "641fc1f8-5a3a-4449-bc5c-169d363dc003", (2, 1, 2, 2)),
    Scenario("ordered", CREATE + "---\n" + ACCESS + "---\n" + ORDERED,
             "641fc1f8-5a3a-4449-bc5c-169d363dc004", (0, 1, 2, 2)),
)


def deliveries(variant):
    """(source occurrence, evaluation offset, restart before, periodic checkpoint)."""
    if variant == "nominal":
        return [(0, 0, False, False), (1, 1, False, True),
                (2, 2, False, False), (3, 10, False, True)]
    if variant == "late":
        return [(2, 2, False, False), (1, 3, False, True),
                (0, 4, False, False), (3, 10, False, True)]
    if variant == "restart":
        return [(0, 0, False, False), (0, 0, True, False), (1, 1, False, True),
                (2, 2, False, False), (3, 10, False, True)]
    raise ValueError("unknown delivery variant")


def aggregate(events):
    return {"group": HOST, "value": 2, "events": events}


def expected_trace(scenario, variant):
    if scenario == "detection":
        labels = ["e0", "e2", "e3"]
        if variant == "restart":
            labels.insert(0, "e0")
        return [{"event": label} for label in labels]
    if scenario == "count" and variant == "restart":
        return [aggregate(["e0", "e0"])]
    if scenario == "ordered" and variant == "restart":
        return [aggregate(["e0", "e0", "e2"])]
    return [aggregate(["e0", "e2"])]


def expected_sql(scenario, variant):
    """Literal checkpoint expectations; no detector or SQL result derives these."""
    if scenario == "detection":
        labels = {
            "nominal": [["e0"], ["e0"], ["e0", "e2"], ["e0", "e2", "e3"]],
            "late": [["e2"], ["e2"], ["e0", "e2"], ["e0", "e2", "e3"]],
            "restart": [["e0"], ["e0"], ["e0"], ["e0", "e2"], ["e0", "e2", "e3"]],
        }[variant]
        return [[{"event": label} for label in checkpoint] for checkpoint in labels]
    row = [aggregate(["e0", "e2"])]
    if variant == "restart":
        return [[], [], [], row, []]
    return [[], [], row, []]
