"""Strict projection and comparison for the finite pipeline test profile."""
from collections import Counter
from datetime import datetime, timezone
import json
import re


FIELDS = {"event.code": "code", "host.name": "host", "process.executable": "image",
          "target.process.executable": "target", "process.parent.executable": "parent",
          "file.path": "file", "user.name": "user"}


class ContractError(ValueError):
    """An observation cannot satisfy the explicit test contract."""


def project(events):
    """Project only normalized fields; source labels/raw never enter detection."""
    counts = {"accepted": 0, "rejected": 0, "unsupported": 0}
    identities = set()
    projected = []
    for event in events:
        if not isinstance(event, dict):
            raise ContractError("normalized occurrence must be an object")
        identity = event.get("occurrence")
        if not isinstance(identity, str) or not identity or len(identity.encode()) > 1024:
            raise ContractError("missing or oversized occurrence identity")
        if identity in identities:
            raise ContractError("duplicate normalized occurrence identity")
        identities.add(identity)
        status = event.get("status")
        if status not in counts:
            raise ContractError("unrecognized normalization outcome")
        counts[status] += 1
        if status != "accepted":
            continue
        fields = event.get("fields")
        if not isinstance(fields, dict):
            raise ContractError("missing normalized fields")
        stamp = fields.get("@timestamp")
        if not isinstance(stamp, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.0{1,9})?Z", stamp):
            raise ContractError("test profile requires whole-second UTC event time")
        try:
            instant = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            seconds = (instant - datetime(1970, 1, 1, tzinfo=timezone.utc)).days * 86400
            seconds += instant.hour * 3600 + instant.minute * 60 + instant.second
        except ValueError as error:
            raise ContractError("invalid event time") from error
        if seconds < 0:
            raise ContractError("negative event time outside test profile")
        row = {"event_id": identity, "timestamp": seconds}
        for source, target in FIELDS.items():
            if source in fields:
                value = fields[source]
                if not isinstance(value, str):
                    raise ContractError(f"expected textual normalized field: {source}")
                row[target] = value
        if not row.get("code") or not row.get("host"):
            raise ContractError("test profile requires code and host")
        projected.append(row)
    return projected, counts


def compare_rows(actual, expected):
    """Compare exact multisets: never turn duplicate delivery into parity."""
    def counted(rows):
        return Counter(json.dumps(row, sort_keys=True, separators=(",", ":"), allow_nan=False)
                       for row in rows)
    actual, expected = counted(actual), counted(expected)
    missing = [json.loads(row) for row in sorted((expected-actual).elements())]
    extra = [json.loads(row) for row in sorted((actual-expected).elements())]
    return {"matched": not missing and not extra, "missing": missing, "extra": extra}
