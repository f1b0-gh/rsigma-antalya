"""Identity-based occurrence accounting and verified replay selection.

This finite fixture reconciler never executes retries or infers publication from
an absent alert. Explicit attempt selection is required when an item has retries.
"""
from dataclasses import dataclass
from enum import Enum
import hashlib
import re
from collections.abc import Callable, Iterable, Mapping

from failures import EffectState, FailureCode, FailureRecord, FailureStatus, RecoveryAction


class Outcome(str, Enum):
    VERIFIED = 'verified'
    FAILED = 'failed'
    UNSUPPORTED = 'unsupported'
    REJECTED = 'rejected'
    UNCONFIRMED = 'unconfirmed'


class CompletenessCode(str, Enum):
    INVALID_MANIFEST = 'completeness.invalid_manifest'
    UNKNOWN_IDENTITY = 'completeness.unknown_identity'
    CONFLICTING_RECEIPT = 'completeness.conflicting_receipt'
    MISSING_RECEIPT = 'completeness.missing_receipt'
    UNCONFIRMED = 'completeness.unconfirmed'
    AMBIGUOUS_ATTEMPTS = 'completeness.ambiguous_attempts'
    SOURCE_UNAVAILABLE = 'completeness.source_unavailable'
    SOURCE_CHANGED = 'completeness.source_changed'


class CompletenessError(Exception):
    def __init__(self, code: CompletenessCode, event_id: str | None = None,
                 stage: str | None = None):
        self.code, self.event_id, self.stage = code, event_id, stage
        super().__init__(code.value, event_id, stage)


def _text(value):
    return isinstance(value, str) and bool(value) and '\x00' not in value


def _invalid(event_id=None, stage=None):
    return CompletenessError(CompletenessCode.INVALID_MANIFEST, event_id, stage)


@dataclass(frozen=True)
class SourceRef:
    uri: str
    sha256: str
    ordinal: int

    def __post_init__(self):
        if (not _text(self.uri) or not isinstance(self.sha256, str)
                or re.fullmatch('[0-9a-f]{64}', self.sha256) is None
                or type(self.ordinal) is not int or self.ordinal < 0):
            raise _invalid()

    def to_dict(self):
        return {'uri': self.uri, 'sha256': self.sha256, 'ordinal': self.ordinal}


@dataclass(frozen=True)
class ExpectedOccurrence:
    event_id: str
    source: SourceRef

    def to_dict(self):
        return {'event_id': self.event_id, 'source': self.source.to_dict()}


@dataclass(frozen=True)
class StageReceipt:
    event_id: str
    stage: str
    attempt_id: str
    outcome: Outcome
    contract_version: str
    failure: FailureRecord | None = None
    proof_ref: str | None = None
    evidence_kind: str | None = None

    def to_dict(self):
        return {'event_id': self.event_id, 'stage': self.stage, 'attempt_id': self.attempt_id,
                'outcome': self.outcome.value, 'contract_version': self.contract_version,
                'failure': self.failure.to_dict() if self.failure else None,
                'proof_ref': self.proof_ref, 'evidence_kind': self.evidence_kind}


@dataclass(frozen=True)
class ReplayItem:
    event_id: str
    source: SourceRef
    stage: str
    contract_version: str
    attempt_id: str | None
    outcome: Outcome
    failure_code: CompletenessCode | FailureCode
    recovery_action: RecoveryAction
    effect_state: str

    def to_dict(self):
        return {'event_id': self.event_id, 'source': self.source.to_dict(), 'stage': self.stage,
                'contract_version': self.contract_version, 'attempt_id': self.attempt_id,
                'outcome': self.outcome.value, 'failure_code': self.failure_code.value,
                'recovery_action': self.recovery_action.value, 'effect_state': self.effect_state}


@dataclass(frozen=True)
class ReplayManifest:
    contract_version: str
    items: tuple[ReplayItem, ...]

    def to_dict(self):
        return {'schema': 'pipeline-replay/1', 'contract_version': self.contract_version,
                'items': [item.to_dict() for item in self.items]}


@dataclass(frozen=True)
class Reconciliation:
    contract_version: str
    all_accounted: bool
    all_successful: bool
    problems: tuple[ReplayItem, ...]
    receipts: tuple[StageReceipt, ...]
    duplicate_receipts: int
    active_attempts: tuple[tuple[str, str, str], ...]

    @property
    def replay_manifest(self):
        return ReplayManifest(self.contract_version, self.problems)

    def to_dict(self):
        return {'schema': 'pipeline-completeness/1', 'contract_version': self.contract_version,
                'all_accounted': self.all_accounted, 'all_successful': self.all_successful,
                'problems': [item.to_dict() for item in self.problems],
                'receipts': [receipt.to_dict() for receipt in self.receipts],
                'duplicate_receipts': self.duplicate_receipts,
                'active_attempts': [{'event_id': event, 'stage': stage, 'attempt_id': attempt}
                                    for event, stage, attempt in self.active_attempts],
                'replay_manifest': self.replay_manifest.to_dict()}


def _expected_index(expected, required_stages, contract_version):
    if not _text(contract_version):
        raise _invalid()
    stages = tuple(required_stages)
    if not stages or any(not _text(stage) for stage in stages) or len(stages) != len(set(stages)):
        raise _invalid()
    index = {}
    for occurrence in expected:
        if (not isinstance(occurrence, ExpectedOccurrence) or not _text(occurrence.event_id)
                or not isinstance(occurrence.source, SourceRef) or occurrence.event_id in index):
            raise _invalid()
        index[occurrence.event_id] = occurrence
    if not index:
        raise _invalid()
    return index, stages


def _validate_receipt(receipt, index, stages, contract_version):
    if (not isinstance(receipt, StageReceipt) or not _text(receipt.event_id)
            or not _text(receipt.stage) or not _text(receipt.attempt_id)):
        raise _invalid()
    if receipt.event_id not in index:
        raise CompletenessError(CompletenessCode.UNKNOWN_IDENTITY, receipt.event_id, receipt.stage)
    if (receipt.stage not in stages or not _text(receipt.attempt_id)
            or not isinstance(receipt.outcome, Outcome) or receipt.contract_version != contract_version):
        raise _invalid(receipt.event_id, receipt.stage)
    failure = receipt.failure
    if failure is not None and (
            not isinstance(failure, FailureRecord) or failure.stage != receipt.stage
            or failure.occurrence_id != receipt.event_id or failure.attempt_id != receipt.attempt_id
            or not isinstance(failure.code, FailureCode) or not isinstance(failure.status, FailureStatus)
            or not isinstance(failure.recovery_action, RecoveryAction)
            or not isinstance(failure.effect_state, EffectState) or failure.schema != 'pipeline-failure/1'):
        raise _invalid(receipt.event_id, receipt.stage)
    if failure is not None and failure.code == FailureCode.UNEXPECTED and (
            failure.status != FailureStatus.INCOMPLETE or failure.recovery_action != RecoveryAction.STOP):
        raise _invalid(receipt.event_id, receipt.stage)
    if receipt.outcome == Outcome.VERIFIED:
        if failure is not None or not _text(receipt.proof_ref) or not _text(receipt.evidence_kind):
            raise _invalid(receipt.event_id, receipt.stage)
    elif receipt.outcome != Outcome.UNCONFIRMED and failure is None:
        raise _invalid(receipt.event_id, receipt.stage)
    if receipt.outcome in (Outcome.REJECTED, Outcome.UNSUPPORTED):
        action = 'correct_input' if receipt.outcome == Outcome.REJECTED else 'upgrade'
        if failure.status.value != 'failed' or failure.recovery_action.value != action:
            raise _invalid(receipt.event_id, receipt.stage)


def _problem(occurrence, stage, version, receipt=None, code=None):
    failure = receipt.failure if receipt else None
    uncertain = receipt is None or receipt.outcome == Outcome.UNCONFIRMED
    return ReplayItem(
        occurrence.event_id, occurrence.source, stage, version,
        receipt.attempt_id if receipt else None,
        receipt.outcome if receipt else Outcome.UNCONFIRMED,
        code or (failure.code if failure else CompletenessCode.UNCONFIRMED),
        (RecoveryAction.STOP if uncertain and failure is not None and failure.recovery_action == RecoveryAction.STOP
         else RecoveryAction.VERIFY_EXISTING_EFFECT if uncertain else failure.recovery_action),
        'unconfirmed' if uncertain else failure.effect_state.value,
    )


def reconcile(expected: Iterable[ExpectedOccurrence], required_stages: Iterable[str],
              receipts: Iterable[StageReceipt], contract_version: str, *,
              active_attempts: Mapping[tuple[str, str], str] | None = None) -> Reconciliation:
    index, stages = _expected_index(expected, required_stages, contract_version)
    receipts = tuple(receipts)
    unique, groups = {}, {}
    duplicates = 0
    for receipt in receipts:
        _validate_receipt(receipt, index, stages, contract_version)
        key = (receipt.event_id, receipt.stage, receipt.attempt_id)
        if key in unique:
            if unique[key] != receipt:
                raise CompletenessError(CompletenessCode.CONFLICTING_RECEIPT, receipt.event_id, receipt.stage)
            duplicates += 1
            continue
        unique[key] = receipt
        groups.setdefault(key[:2], {})[receipt.attempt_id] = receipt
    active = dict(active_attempts or {})
    for key, attempt in active.items():
        if (not isinstance(key, tuple) or len(key) != 2 or not _text(attempt)
                or key not in groups or attempt not in groups[key]):
            raise _invalid()
    problems, selected = [], []
    accounted = successful = True
    for event_id, occurrence in index.items():
        for stage in stages:
            attempts = groups.get((event_id, stage), {})
            attempt = active.get((event_id, stage))
            if attempt is None and len(attempts) == 1:
                attempt = next(iter(attempts))
            if attempt is None:
                code = CompletenessCode.AMBIGUOUS_ATTEMPTS if attempts else CompletenessCode.MISSING_RECEIPT
                problems.append(_problem(occurrence, stage, contract_version, code=code))
                accounted = successful = False
            else:
                receipt = attempts[attempt]
                selected.append((event_id, stage, attempt))
                if receipt.outcome != Outcome.VERIFIED:
                    problems.append(_problem(occurrence, stage, contract_version, receipt))
                    successful = False
                    if (receipt.outcome == Outcome.UNCONFIRMED or receipt.failure.status.value != 'failed'
                            or receipt.failure.effect_state == EffectState.UNCONFIRMED):
                        accounted = False
            # Selecting an older success cannot conceal another attempt's
            # ambiguous effect. Verification is required before safe redelivery.
            for other in attempts.values():
                if other.attempt_id != attempt and (other.outcome == Outcome.UNCONFIRMED or (
                        other.failure is not None and other.failure.effect_state == 'unconfirmed')):
                    problems.append(_problem(occurrence, stage, contract_version, other))
                    accounted = successful = False
    return Reconciliation(contract_version, accounted, successful, tuple(problems), receipts,
                          duplicates, tuple(selected))


def _replay_item(value):
    keys = {'event_id', 'source', 'stage', 'contract_version', 'attempt_id', 'outcome',
            'failure_code', 'recovery_action', 'effect_state'}
    if not isinstance(value, dict) or set(value) != keys:
        raise _invalid()
    source = value['source']
    if not isinstance(source, dict) or set(source) != {'uri', 'sha256', 'ordinal'}:
        raise _invalid()
    try:
        code = (CompletenessCode(value['failure_code']) if value['failure_code'].startswith('completeness.')
                else FailureCode(value['failure_code']))
        item = ReplayItem(value['event_id'], SourceRef(**source), value['stage'],
                          value['contract_version'], value['attempt_id'], Outcome(value['outcome']),
                          code, RecoveryAction(value['recovery_action']), value['effect_state'])
    except (ValueError, TypeError, AttributeError) as error:
        raise _invalid() from error
    if (not _text(item.event_id) or not _text(item.stage)
            or (item.attempt_id is not None and not _text(item.attempt_id))
            or item.outcome == Outcome.VERIFIED or item.effect_state not in ('unconfirmed', 'not_applicable')):
        raise _invalid(item.event_id, item.stage)
    write_uncertain = item.effect_state == EffectState.UNCONFIRMED.value
    if code in (FailureCode.UNEXPECTED, FailureCode.AUTHENTICATION, FailureCode.IDENTITY,
                FailureCode.CORRUPTION, FailureCode.IO):
        allowed_actions = {RecoveryAction.STOP}
    elif item.outcome == Outcome.UNCONFIRMED or isinstance(code, CompletenessCode):
        allowed_actions = {RecoveryAction.VERIFY_EXISTING_EFFECT}
    elif code == FailureCode.SCHEMA:
        allowed_actions = {RecoveryAction.CORRECT_INPUT}
    elif code == FailureCode.UNSUPPORTED:
        allowed_actions = {RecoveryAction.UPGRADE}
    elif code in (FailureCode.TRANSPORT, FailureCode.TIMEOUT):
        allowed_actions = {RecoveryAction.VERIFY_EXISTING_EFFECT if write_uncertain else RecoveryAction.RETRY}
    elif code in (FailureCode.SUBPROCESS, FailureCode.PROTOCOL, FailureCode.CANCELLED):
        allowed_actions = {RecoveryAction.VERIFY_EXISTING_EFFECT if write_uncertain else RecoveryAction.STOP}
    elif code == FailureCode.HTTP:
        # HTTP retryability also depends on the response status, which this
        # selection format omits. Never admit a direct write retry. Controllers
        # compare selections with their trusted failure records for exact policy.
        allowed_actions = {RecoveryAction.STOP,
                           RecoveryAction.VERIFY_EXISTING_EFFECT if write_uncertain else RecoveryAction.RETRY}
    else:
        raise _invalid(item.event_id, item.stage)
    if item.recovery_action not in allowed_actions:
        raise _invalid(item.event_id, item.stage)
    if (item.outcome == Outcome.REJECTED and item.recovery_action != RecoveryAction.CORRECT_INPUT
            or item.outcome == Outcome.UNSUPPORTED and item.recovery_action != RecoveryAction.UPGRADE):
        raise _invalid(item.event_id, item.stage)
    if item.effect_state == 'unconfirmed' and item.recovery_action == RecoveryAction.RETRY:
        raise _invalid(item.event_id, item.stage)
    return item


def verify_replay(manifest: dict, expected: Iterable[ExpectedOccurrence], contract_version: str,
                  source_loader: Callable[[str], bytes], *, required_stages: Iterable[str]) -> tuple[ReplayItem, ...]:
    """Validate every selection and source byte digest before returning any item.

    The caller supplies a trusted expected-occurrence manifest and source loader.
    Returned actions are instructions for a controller, never automatic retries.
    This verifies the full source object and ordinal binding, not a format-specific
    parser; the replay controller must extract that ordinal using its source format.
    """
    index, stages = _expected_index(expected, required_stages, contract_version)
    if (not isinstance(manifest, dict) or set(manifest) != {'schema', 'contract_version', 'items'}
            or manifest['schema'] != 'pipeline-replay/1' or manifest['contract_version'] != contract_version
            or not isinstance(manifest['items'], list)):
        raise _invalid()
    items = tuple(_replay_item(value) for value in manifest['items'])
    seen, sources = set(), {}
    for item in items:
        occurrence = index.get(item.event_id)
        if (occurrence is None or item.source != occurrence.source or item.stage not in stages
                or item.contract_version != contract_version):
            raise _invalid(item.event_id, item.stage)
        identity = (item.event_id, item.stage, item.attempt_id)
        if identity in seen:
            raise _invalid(item.event_id, item.stage)
        seen.add(identity)
        if item.source.uri not in sources:
            try:
                sources[item.source.uri] = source_loader(item.source.uri)
            except OSError as error:
                raise CompletenessError(CompletenessCode.SOURCE_UNAVAILABLE, item.event_id, item.stage) from error
        data = sources[item.source.uri]
        if not isinstance(data, bytes) or hashlib.sha256(data).hexdigest() != item.source.sha256:
            raise CompletenessError(CompletenessCode.SOURCE_CHANGED, item.event_id, item.stage)
    return items
