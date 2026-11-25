"""Deterministic common Sigma workloads and independent expected identities."""

from dataclasses import dataclass

# Eight complete logical events; original case, nulls, empty strings and arrays survive ingestion.
BASE = [
    dict(
        E="attack",
        E_case="attack",
        User="alice",
        Value=2,
        Tags=["red", "blue"],
        Optional=None,
        Flag=True,
    ),
    dict(
        E="ATTACK",
        E_case="ATTACK",
        User="alice",
        Value=2,
        Tags=["green"],
        Optional="",
        Flag=False,
    ),
    dict(
        E="safe", E_case="safe", User="bob", Value=99, Tags=[], Optional="x", Flag=True
    ),
    dict(
        E="xattacky",
        E_case="xattacky",
        User="alice",
        Value=4,
        Tags=["red"],
        Optional=None,
        Flag=True,
    ),
    dict(
        E="/etc/sudoers",
        E_case="/etc/sudoers",
        User="bob",
        Value=-1,
        Tags=["blue"],
        Optional="",
        Flag=False,
    ),
    dict(
        E="benign.exe",
        E_case="benign.exe",
        User="carol",
        Value=0,
        Tags=["RED"],
        Optional="z",
        Flag=True,
    ),
    dict(
        E="ATTACK.EXE",
        E_case="ATTACK.EXE",
        User="carol",
        Value=8,
        Tags=["green", "blue"],
        Optional=None,
        Flag=False,
    ),
    dict(E="", E_case="", User="alice", Value=-2, Tags=[], Optional="", Flag=True),
]


@dataclass(frozen=True)
class Case:
    name: str
    selection: str
    ids: tuple[int, ...]
    condition: str = "selection"
    kind: str = "detection"
    window: str = "tumbling"
    threshold: int = 1
    as_of_micros: int = 108_000_000

    def rule(self):
        detection = f"title: {self.name}\nname: {self.name}\nlogsource: {{category: test}}\ndetection:\n  selection: {self.selection}\n  condition: {self.condition}\n"
        if self.kind == "detection":
            return detection
        field = "field: Value, " if self.kind == "value_count" else ""
        return (
            detection
            + f"---\ntitle: {self.name}_correlation\ncorrelation:\n  type: {self.kind}\n  rules: [{self.name}]\n  group-by: [User]\n  timespan: 10s\n  window: {self.window}\n  condition: {{{field}gte: {self.threshold}}}\n"
        )


CASES = [
    Case("equal", "{E: attack}", (0, 1)),
    Case("contains", "{'E|contains': attack}", (0, 1, 3, 6)),
    Case("prefix", "{'E|startswith': attack}", (0, 1, 6)),
    Case("suffix", "{'E|endswith': .exe}", (5, 6)),
    Case("cased", "{'E_case|cased': ATTACK}", (1,)),
    Case("regex", "{'E_case|re': '^ATTACK(\\.EXE)?$'}", (1, 6)),
    Case("numeric", "{'Value|gte': 4}", (2, 3, 6)),
    Case("numeric_float", "{'Value|gte': 4.5}", (2, 6)),
    Case("numeric_list", "{Value: [2, 4]}", (0, 1, 3)),
    Case("numeric_mixed_list", "{Value: [2, 4.0]}", (0, 1, 3)),
    Case("numeric_negated_list", "{Value: [2, 4]}", (2, 4, 5, 6, 7), condition="not selection"),
    Case("numeric_all_list", "{'Value|all': [2, 4]}", ()) ,
    Case("array_member", "{Tags: red}", (0, 3, 5)),
    Case("explicit_null", "{Optional: null}", (0, 3, 6)),
    Case("empty_string", "{Optional: ''}", (1, 4, 7)),
    Case("negation", "{E: safe}", (0, 1, 3, 4, 5, 6, 7), condition="not selection"),
    Case("count", "{'E|contains': attack}", (0, 1, 3, 6), kind="event_count"),
    Case("distinct", "{'E|contains': attack}", (0, 1, 3, 6), kind="value_count"),
    # Keep mixed-case-literal behavior visible even if a backend's schema mapping is insufficient.
    Case("uppercase_literal", "{E: ATTACK}", (0, 1)),
]


def event(index):
    row = dict(BASE[index % len(BASE)])
    # Bound each correlation group below4096 occurrences at every scale.
    row["User"] += "-" + str(index // (len(BASE) * 256))
    row.update(
        id=index, **{"@timestamp": f"1970-01-01T00:01:{40 + index % len(BASE):02d}Z"}
    )
    return row


def expected(case, size):
    if case.kind == "detection":
        return sum(i % len(BASE) in case.ids for i in range(size))
    groups = {}
    for i in range(size):
        if i % len(BASE) in case.ids:
            row = event(i)
            key = (100_000_000, row["User"])
            groups.setdefault(key, []).append(row["Value"])
    return sorted(
        (*key, len(set(values)) if case.kind == "value_count" else len(values))
        for key, values in groups.items()
    )
