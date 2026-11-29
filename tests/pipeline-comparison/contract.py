"""Strict projection and comparison for the finite pipeline test profile."""
from collections import Counter
import copy
from datetime import datetime, timezone
import json
import hashlib
import re
from failures import FailureCode, FailureContext, RecoveryAction, SchemaFailure


CONTRACT_VERSION = 'rsigma-comparison/2'

FIELDS = ("event.code", "host.name", "process.executable",
          "ecspect.target.sysmon_process_access.target_executable",
          "process.parent.executable", "file.path", "user.name")


class ContractError(SchemaFailure):
    """An observation cannot satisfy the explicit test contract."""
    def __init__(self, message_or_context=None, *, context=None, cause=None,
                 http_status=None, returncode=None):
        if context is None and not isinstance(message_or_context, FailureContext):
            context = FailureContext('event_contract')
        super().__init__(message_or_context, context=context, cause=cause,
                         http_status=http_status, returncode=returncode)


class IdentityContractError(ContractError):
    code = FailureCode.IDENTITY
    action = RecoveryAction.STOP
    summary = 'occurrence identity conflicts with retained input'



def validate_nested(value):
    """Refuse v2 aliases and ambiguous absence; native schema checks run upstream."""
    if isinstance(value, dict):
        if not value:
            raise ContractError("empty objects are outside the v3 payload contract")
        for key, child in value.items():
            if not isinstance(key, str) or not key or "." in key:
                raise ContractError("flat or invalid key in nested payload")
            validate_nested(child)
    elif type(value) not in (str, int):
        raise ContractError("value outside the v3 scalar payload contract")


def project(events):
    """Retain the actual nested payload, with explicit transport identity/time."""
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
            raise IdentityContractError("duplicate normalized occurrence identity")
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
        validate_nested(fields)
        if "event_id" in fields or "timestamp" in fields:
            raise ContractError("normalized payload collides with transport fields")
        if event.get("issues", []) or event.get("schema_diagnostics", []):
            raise ContractError("accepted outcome contains diagnostics")
        selected = {}
        for path in FIELDS:
            value = fields
            for part in path.split("."):
                if not isinstance(value, dict) or part not in value:
                    value = None
                    break
                value = value[part]
            if value is not None:
                if not isinstance(value, str):
                    raise ContractError(f"expected textual normalized field: {path}")
                selected[path] = value
        if not selected.get("event.code") or not selected.get("host.name"):
            raise ContractError("test profile requires code and host")
        row = copy.deepcopy(fields)
        row.update(event_id=identity, timestamp=seconds)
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



def canonical_json(value):
    """One canonical representation for identity binding and SQL replay storage."""
    try:
        return json.dumps(value, sort_keys=True, separators=(',', ':'),
                          ensure_ascii=False, allow_nan=False)
    except (ValueError, TypeError, UnicodeError) as error:
        raise ContractError('event is outside the canonical JSON profile') from error


def execution_contract(rules_sha256, kind='correlation'):
    """Versioned fixture semantics; these fields declare facts, not capabilities."""
    if not isinstance(rules_sha256, str) or not re.fullmatch('[0-9a-f]{64}', rules_sha256):
        raise ContractError('rules must be bound by their exact SHA-256 digest')
    if kind not in ('correlation', 'detection'):
        raise ContractError('unknown comparison kind')
    contract = {
        'schema': CONTRACT_VERSION,
        'rules_sha256': rules_sha256,
        'identity': {'event': 'normalization_object_id:ordinal',
                     'scope': 'occurrence within one committed source object',
                     'payload_binding': 'sha256 of sorted compact UTF-8 JSON, no NaN',
                     'conflict': 'refuse same identity with different payload before either path'},
        'window': {
            'scope': 'correlation', 'unit': 'unix_seconds', 'duration_seconds': 5,
            'sql': {'clock': 'explicit_as_of', 'bounds': 'closed_closed'},
            'daemon': {'clock': 'monotone_input_watermark', 'lower_bound': 'inclusive',
                       'eviction': 'all_positions_preserving_arrival_order',
                       'watermark': 'maximum timestamped input or explicit eviction time',
                       'upper_bound': 'inclusive', 'late_outside_window': 'no correlation update',
                       'restore': 'snapshot without wall_clock_expiry'},
            'parity_precondition': 'necessary only: ordered event time; aligned evaluation watermark; no retransmissions',
        },
        'replay': {'daemon': 'preserve exact retransmissions',
                   'sql': 'DISTINCT exact event_id,timestamp,data tuple',
                   'conflicting_identity': 'refused by controller',
                   'late_arrivals': 'exploratory profile; no general parity assertion'},
        'acknowledgements': {
            'http_accepted': {'queue_admitted': True, 'detector_state_durable': False,
                              'effect_published': False},
            'event_processed': {'evaluated': True, 'detector_state_durable': False,
                                'effect_published': False},
            'graceful_stop': {'process_exited_cleanly': True,
                              'detector_state_durable': False, 'output_durability': False,
                              'verification': 'read output and inspect or restore snapshot'},
            'sql_completed': {'query_terminal_verified': True, 'alert_publication': False},
        },
    }

    if kind == 'detection':
        contract['window'] = {
            'scope': 'detection', 'unit': 'unix_seconds',
            'sql': {'clock': None, 'bounds': 'all_stored_delivered_occurrences'},
            'daemon': {'clock': 'incoming_occurrence', 'retained_window': None},
            'comparison': 'emission history and cumulative query snapshots have separate expectations',
        }
    return contract


class DeliveryLedger:
    """Bind identity before either path and expose clock eligibility without coercion.

    This finite controller ledger is not a durable production deduplication store.
    Exploratory delivery records out-of-order input; ordered delivery rejects it.
    Rejections leave the ledger unchanged.
    """
    def __init__(self, profile='exploratory', kind='correlation'):
        if profile not in ('ordered', 'exploratory'):
            raise ContractError('unknown execution profile')
        if kind not in ('correlation', 'detection'):
            raise ContractError('unknown comparison kind')
        self.profile = profile
        self.kind = kind
        self.payloads = {}
        self.latest_event = None
        self.latest_evaluation = None
        self.ordered = True
        self.same_occurrences = True

    def admit(self, event, as_of):
        if not isinstance(event, dict):
            raise ContractError('event must be a JSON object')
        identity = event.get('event_id')
        stamp = event.get('timestamp')
        if not isinstance(identity, str) or not identity or len(identity.encode()) > 1024:
            raise ContractError('invalid occurrence identity')
        if type(stamp) is not int or type(as_of) is not int or min(stamp, as_of) < 0:
            raise ContractError('event and evaluation clocks require nonnegative integer seconds')
        if stamp > as_of or (self.latest_evaluation is not None and as_of < self.latest_evaluation):
            raise ContractError('evaluation clock rewinds or excludes a delivered future event')
        encoded = canonical_json(event).encode('utf-8')
        digest = hashlib.sha256(encoded).hexdigest()
        previous = self.payloads.get(identity)
        if previous is not None and previous != digest:
            raise IdentityContractError('conflicting payload for one occurrence identity')
        ordered = self.latest_event is None or stamp >= self.latest_event
        if not ordered and self.profile == 'ordered':
            raise ContractError('ordered execution profile refuses out-of-order event time')
        self.payloads[identity] = digest
        self.latest_event = stamp if self.latest_event is None else max(self.latest_event, stamp)
        self.latest_evaluation = as_of
        self.ordered = self.ordered and ordered
        self.same_occurrences = self.same_occurrences and previous is None
        return {'disposition': 'new' if previous is None else 'exact_retransmission',
                'payload_sha256': digest, 'lateness_seconds': as_of-stamp,
                'ordered_event_time': self.ordered,
                'window_clock_eligible': self.ordered and as_of == stamp,
                'same_occurrence_multiplicity': self.same_occurrences,
                'snapshot_parity_eligible': self.kind == 'correlation' and self.ordered
                and as_of == stamp and self.same_occurrences}
