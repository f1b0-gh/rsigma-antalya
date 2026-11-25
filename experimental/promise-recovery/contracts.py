"""Versioned fixture identities and receipts; no service or SDK dependencies.

Identity bytes are ASCII JSON, sorted keys, compact separators, no NaN values.
Input/output hashes cover exact artifact bytes; this is not JSON equivalence.
"""

import hashlib
import json
import re

from compare import ExperimentError, require


class ContractError(ExperimentError):
    """An unsupported or inconsistent fixture execution contract."""


class LostEffect(ContractError):
    """A resolved completion refers to an absent retained effect."""
    failure_kind = "corruption"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=True, allow_nan=False).encode("ascii")


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def shape(value, keys, label):
    if not isinstance(value, dict) or set(value) != set(keys.split()):
        raise ContractError(f"invalid {label} fields")


def nonempty(value, label):
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ContractError(f"invalid {label}")


def digest(value, label):
    if not isinstance(value, str) or re.fullmatch("[0-9a-f]{64}", value) is None:
        raise ContractError(f"invalid {label} digest")


def validate_work(work):
    shape(work, "format input_sha256 stage_version rules_sha256 plan_sha256 window replay", "work")
    require("work schema", work["format"], "rsigma-work/1")
    for field in ("input_sha256", "rules_sha256", "plan_sha256"):
        digest(work[field], field)
    nonempty(work["stage_version"], "stage version")
    window = work["window"]
    shape(window, "clock field unit start end bounds", "window")
    require("window clock", window["clock"], "event_time")
    require("window units", window["unit"], "unix_seconds")
    require("count window bounds", window["bounds"], "closed")
    nonempty(window["field"], "timestamp field")
    if type(window["start"]) is not int or type(window["end"]) is not int or window["start"] > window["end"]:
        raise ContractError("invalid inclusive window endpoints")
    require("replay policy", work["replay"],
            {"order": "input_order", "source_id_field": "source_id", "duplicates": "preserve"})


def make_work(input_bytes, stage_version, rules_bytes, plan, window):
    work = {"format": "rsigma-work/1", "input_sha256": sha256(input_bytes),
            "stage_version": stage_version, "rules_sha256": sha256(rules_bytes),
            "plan_sha256": sha256(canonical(plan)), "window": dict(window),
            "replay": {"order": "input_order", "source_id_field": "source_id", "duplicates": "preserve"}}
    validate_work(work)
    return work


def work_id(work):
    validate_work(work)
    return sha256(canonical(work))


def make_effect(work, role, logical_output_id):
    if role not in ("artifact", "alert"):
        raise ContractError("unsupported effect role")
    nonempty(logical_output_id, "logical output identifier")
    return {"format": "rsigma-effect/1", "work_id": work_id(work),
            "role": role, "logical_output_id": logical_output_id}


def make_binding(work, role, logical_output_id, output_bytes):
    value = {"format": "rsigma-binding/1", "work": work,
             "effect": make_effect(work, role, logical_output_id),
             "output_sha256": sha256(output_bytes)}
    validate_binding(value)
    return value


def validate_binding(value):
    shape(value, "format work effect output_sha256", "binding")
    require("binding schema", value["format"], "rsigma-binding/1")
    validate_work(value["work"])
    digest(value["output_sha256"], "output")
    effect = value["effect"]
    shape(effect, "format work_id role logical_output_id", "effect")
    require("effect binding", effect,
            make_effect(value["work"], effect["role"], effect["logical_output_id"]))


def effect_id(binding):
    validate_binding(binding)
    return sha256(canonical(binding["effect"]))


def verify_task_binding(retained, binding, output):
    validate_binding(binding)
    require("expected output digest", sha256(output), binding["output_sha256"])
    try:
        actual = json.loads(retained["param"]["data"])
    except (KeyError, TypeError, ValueError) as error:
        raise ContractError("missing or invalid Promise work binding") from error
    validate_binding(actual)
    require("Promise work and output binding", actual, binding)


def metadata(binding):
    validate_binding(binding)
    return {"format": "rsigma-effect/1", "work-id": work_id(binding["work"]),
            "effect-id": effect_id(binding), "output-sha256": binding["output_sha256"]}


def make_receipt(binding, bucket, key):
    validate_binding(binding)
    nonempty(bucket, "bucket")
    nonempty(key, "object key")
    return {"format": "rsigma-receipt/1", "work_id": work_id(binding["work"]),
            "effect_id": effect_id(binding), "role": binding["effect"]["role"],
            "logical_output_id": binding["effect"]["logical_output_id"],
            "bucket": bucket, "key": key, "output_sha256": binding["output_sha256"]}


def verify_receipt(receipt, binding, bucket, key):
    require("retained completion receipt", receipt, make_receipt(binding, bucket, key))


def effect_key(binding, prefix, attempt=None):
    nonempty(prefix, "effect prefix")
    if not prefix.endswith("/"):
        raise ContractError("effect prefix must end in slash")
    identity = effect_id(binding)
    if attempt is None:
        return f"{prefix}{identity}.json"
    if not isinstance(attempt, str) or re.fullmatch("[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", attempt) is None:
        raise ContractError("invalid fixture attempt identifier")
    return f"{prefix}{identity}/{attempt}.json"


def receipt_key(receipt, binding, prefix, policy):
    if not isinstance(receipt, dict):
        raise ContractError("invalid completion receipt")
    key = receipt.get("key")
    nonempty(key, "receipt key")
    if policy == "idempotent":
        require("stable receipt location", key, effect_key(binding, prefix))
    elif policy == "baseline":
        # Baseline attempts intentionally use separate objects, but their
        # receipt still cannot point outside the expected work/effect prefix.
        attempt = key.rsplit("/", 1)[-1].removesuffix(".json")
        require("attempt receipt location", key, effect_key(binding, prefix, attempt))
    else:
        raise ContractError("unknown fixture output policy")
    return key


def recovery_state(promise_state, count):
    if promise_state not in ("pending", "resolved") or type(count) is not int or count < 0:
        raise ContractError("unsupported recovery observation")
    if count == 0:
        return "inconsistent_lost" if promise_state == "resolved" else "unexecuted_or_unconfirmed"
    if count > 1:
        return "repeated"
    return "already_completed" if promise_state == "resolved" else "effect_committed_completion_pending"
