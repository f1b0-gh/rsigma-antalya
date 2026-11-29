"""Typed fixture failures: retained causes, explicit uncertainty, safe reports.

Raw exceptions remain attached in process. Reports never stringify exceptions,
commands, HTTP headers, environment, response bodies, or caller diagnostics.
Context identifiers are supplied by the controller; URL credentials, query and
fragment are removed from object references. Every distinct source exception is
retained, with bounded diagnostics; repeated graph edges are explicitly marked
as truncated to avoid cycles. The original in-process graph remains intact.
"""
import asyncio
from collections import deque
from dataclasses import dataclass
from enum import Enum
import errno
import json
import re
import subprocess
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit, urlunsplit


class Operation(str, Enum):
    READ = 'read'
    WRITE = 'write'


class FailureCode(str, Enum):
    AUTHENTICATION = 'authentication'
    HTTP = 'http'
    TRANSPORT = 'transport'
    TIMEOUT = 'timeout'
    SUBPROCESS = 'subprocess'
    IO = 'io'
    IDENTITY = 'identity_conflict'
    SCHEMA = 'schema'
    PROTOCOL = 'protocol'
    CORRUPTION = 'corruption'
    UNSUPPORTED = 'unsupported'
    CANCELLED = 'cancelled'
    UNEXPECTED = 'unexpected'


class FailureStatus(str, Enum):
    FAILED = 'failed'
    CANCELLED = 'cancelled'
    INCOMPLETE = 'incomplete'


class RecoveryAction(str, Enum):
    RETRY = 'retry'
    VERIFY_EXISTING_EFFECT = 'verify_existing_effect'
    CORRECT_INPUT = 'correct_input'
    UPGRADE = 'upgrade'
    STOP = 'stop'


class EffectState(str, Enum):
    UNCONFIRMED = 'unconfirmed'
    NOT_APPLICABLE = 'not_applicable'


@dataclass(frozen=True)
class FailureContext:
    stage: str
    occurrence_id: str | None = None
    object_ref: str | None = None
    attempt_id: str | None = None
    operation: Operation = Operation.READ
    work_id: str | None = None
    effect_id: str | None = None

    def __post_init__(self):
        if not isinstance(self.stage, str) or not re.fullmatch(r'[a-zA-Z0-9_.-]{1,80}', self.stage):
            raise _invalid_argument('failure stage requires a bounded identifier')
        if not isinstance(self.operation, Operation):
            raise _invalid_argument('failure operation must be an Operation')
        for value in (self.occurrence_id, self.object_ref, self.attempt_id,
                      self.work_id, self.effect_id):
            if value is not None and (not isinstance(value, str) or len(value) > 4096):
                raise _invalid_argument('failure context requires bounded string identifiers')


@dataclass(frozen=True)
class CauseRecord:
    exception_type: str
    code: str | None
    status: int | None
    returncode: int | None
    message: str
    parent: int | None

    def to_dict(self):
        return {'type': self.exception_type, 'code': self.code, 'status': self.status,
                'returncode': self.returncode, 'message': self.message, 'parent': self.parent}


def _safe_reference(value):
    if value is None:
        return None
    # References are controller metadata, not arbitrary exception messages.
    # Redact recognizable inline credentials as well as URL credentials.
    value = re.sub(r'(?i)(authorization|password|passwd|token|secret|api[_-]?key)\s*[:=]\s*[^\s]+',
                   r'\1=[redacted]', value)
    if '://' in value:
        try:
            parsed = urlsplit(value)
            authority = parsed.netloc.rsplit('@', 1)[-1]
            value = urlunsplit((parsed.scheme, authority, parsed.path, '', ''))
        except ValueError:
            return '[invalid reference]'
    return value[:4096]


@dataclass(frozen=True)
class FailureRecord:
    code: FailureCode
    stage: str
    occurrence_id: str | None
    object_ref: str | None
    attempt_id: str | None
    operation: Operation
    status: FailureStatus
    recovery_action: RecoveryAction
    effect_state: EffectState
    causes: tuple[CauseRecord, ...]
    causes_truncated: bool = False
    work_id: str | None = None
    effect_id: str | None = None
    schema: str = 'pipeline-failure/1'

    def to_dict(self):
        return {'schema': self.schema, 'code': self.code.value, 'stage': self.stage,
                'occurrence_id': _safe_reference(self.occurrence_id),
                'object_ref': _safe_reference(self.object_ref),
                'attempt_id': _safe_reference(self.attempt_id),
                'work_id': _safe_reference(self.work_id),
                'effect_id': _safe_reference(self.effect_id),
                'operation': self.operation.value, 'status': self.status.value,
                'recovery_action': self.recovery_action.value,
                'effect_state': self.effect_state.value,
                'causes': [cause.to_dict() for cause in self.causes],
                'causes_truncated': self.causes_truncated}


class PipelineFailure(RuntimeError):
    """Unknown legacy fixture failures remain incomplete until classified.

    ``PipelineFailure('detail', context=ctx, cause=error)`` accepts legacy call
    sites, but the detail is retained only in process, never in reports.
    """
    code = FailureCode.UNEXPECTED
    status = FailureStatus.INCOMPLETE
    summary = 'unexpected fixture failure; completion is unconfirmed'
    action = RecoveryAction.STOP

    def __init__(self, message_or_context=None, *, context=None, cause=None,
                 http_status=None, returncode=None):
        if isinstance(message_or_context, FailureContext):
            if context is not None:
                raise _invalid_argument('failure context provided twice')
            context = message_or_context
            message_or_context = None
        self.context = context if context is not None else FailureContext('controller')
        if not isinstance(self.context, FailureContext):
            raise _invalid_argument('failure requires FailureContext')
        if cause is not None and not isinstance(cause, BaseException):
            raise _invalid_argument('failure cause must be an exception')
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise _invalid_argument('invalid HTTP failure status')
        if returncode is not None and type(returncode) is not int:
            raise _invalid_argument('subprocess returncode must be an integer')
        self.original = cause
        self.original_message = message_or_context
        self.http_status = http_status
        self.returncode = returncode
        if cause is not None:
            self.__cause__ = cause
        super().__init__(self.summary)

    def recovery_action(self):
        return self.action

    def to_record(self):
        causes, truncated = _cause_records(self)
        context = self.context
        return FailureRecord(
            code=self.code, stage=context.stage, occurrence_id=context.occurrence_id,
            object_ref=context.object_ref, attempt_id=context.attempt_id,
            operation=context.operation, status=self.status,
            recovery_action=self.recovery_action(),
            effect_state=(EffectState.UNCONFIRMED if context.operation == Operation.WRITE
                          else EffectState.NOT_APPLICABLE),
            causes=causes, causes_truncated=truncated,
            work_id=context.work_id, effect_id=context.effect_id)


class UnexpectedFailure(PipelineFailure):
    pass


class AuthenticationFailure(PipelineFailure):
    code = FailureCode.AUTHENTICATION
    status = FailureStatus.FAILED
    summary = 'authentication or authorization refused'


class HttpFailure(PipelineFailure):
    code = FailureCode.HTTP
    status = FailureStatus.FAILED
    summary = 'HTTP request failed'

    def recovery_action(self):
        if self.http_status == 412 and self.context.operation == Operation.WRITE:
            return RecoveryAction.VERIFY_EXISTING_EFFECT
        if self.http_status in (408, 429, 500, 502, 503, 504):
            return (RecoveryAction.VERIFY_EXISTING_EFFECT if self.context.operation == Operation.WRITE
                    else RecoveryAction.RETRY)
        return RecoveryAction.STOP


class TransportFailure(PipelineFailure):
    code = FailureCode.TRANSPORT
    status = FailureStatus.FAILED
    summary = 'transport failed; request completion is unconfirmed'

    def recovery_action(self):
        return (RecoveryAction.VERIFY_EXISTING_EFFECT if self.context.operation == Operation.WRITE
                else RecoveryAction.RETRY)


class TimeoutFailure(TransportFailure):
    code = FailureCode.TIMEOUT
    summary = 'operation timed out; completion is unconfirmed'


class SubprocessFailure(PipelineFailure):
    code = FailureCode.SUBPROCESS
    status = FailureStatus.FAILED
    summary = 'subprocess exited unsuccessfully'

    def recovery_action(self):
        return (RecoveryAction.VERIFY_EXISTING_EFFECT if self.context.operation == Operation.WRITE
                else RecoveryAction.STOP)


class IoFailure(PipelineFailure):
    code = FailureCode.IO
    status = FailureStatus.FAILED
    summary = 'I/O failed'


class IdentityFailure(PipelineFailure):
    code = FailureCode.IDENTITY
    status = FailureStatus.FAILED
    summary = 'occurrence or effect identity conflicts'


class SchemaFailure(PipelineFailure):
    code = FailureCode.SCHEMA
    status = FailureStatus.FAILED
    summary = 'input does not satisfy the required schema'
    action = RecoveryAction.CORRECT_INPUT


class CorruptionFailure(PipelineFailure):
    code = FailureCode.CORRUPTION
    status = FailureStatus.FAILED
    summary = 'retained data or effect does not match its integrity contract'


class ProtocolFailure(PipelineFailure):
    code = FailureCode.PROTOCOL
    status = FailureStatus.FAILED
    summary = 'service response does not establish the required protocol result'

    def recovery_action(self):
        return (RecoveryAction.VERIFY_EXISTING_EFFECT if self.context.operation == Operation.WRITE
                else RecoveryAction.STOP)


class UnsupportedFailure(PipelineFailure):
    code = FailureCode.UNSUPPORTED
    status = FailureStatus.FAILED
    summary = 'input or operation requires unsupported capabilities'
    action = RecoveryAction.UPGRADE


class CancelledFailure(PipelineFailure):
    code = FailureCode.CANCELLED
    status = FailureStatus.CANCELLED
    summary = 'operation cancelled; completion is unconfirmed'

    def recovery_action(self):
        return (RecoveryAction.VERIFY_EXISTING_EFFECT if self.context.operation == Operation.WRITE
                else RecoveryAction.STOP)


def _invalid_argument(diagnostic):
    return SchemaFailure(FailureContext('failure_context'), cause=ValueError(diagnostic))


def _http_status(error):
    if isinstance(error, HTTPError):
        return error.code
    # Botocore is optional in the separate S3 experiment. Extract only its numeric
    # HTTP status, never request headers, service messages, or response payloads.
    if type(error).__module__.startswith('botocore.'):
        response = getattr(error, 'response', None)
        if isinstance(response, dict):
            metadata = response.get('ResponseMetadata', {})
            status = metadata.get('HTTPStatusCode') if isinstance(metadata, dict) else None
            if type(status) is int and 100 <= status <= 599:
                return status
    return None


def from_exception(error, context):
    """Classify known boundary errors; unrecognized exceptions fail closed."""
    if isinstance(error, PipelineFailure):
        return error
    if not isinstance(error, BaseException):
        raise _invalid_argument('classification requires an exception')
    status = _http_status(error)
    if status is not None:
        kind = AuthenticationFailure if status in (401, 403) else HttpFailure
        return kind(context, cause=error, http_status=status)
    if type(error).__module__.startswith('botocore.'):
        provider_types = {
            'ReadTimeoutError': TimeoutFailure,
            'ConnectTimeoutError': TimeoutFailure,
            'EndpointConnectionError': TransportFailure,
            'ConnectionClosedError': TransportFailure,
            'ProxyConnectionError': TransportFailure,
            'NoCredentialsError': AuthenticationFailure,
            'PartialCredentialsError': AuthenticationFailure,
            'CredentialRetrievalError': AuthenticationFailure,
        }
        kind = provider_types.get(type(error).__name__)
        if kind is not None:
            return kind(context, cause=error)
    if isinstance(error, (KeyboardInterrupt, asyncio.CancelledError)):
        return CancelledFailure(context, cause=error)
    if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)):
        return TimeoutFailure(context, cause=error)
    if isinstance(error, URLError):
        kind = TimeoutFailure if isinstance(error.reason, TimeoutError) else TransportFailure
        return kind(context, cause=error)
    if isinstance(error, subprocess.CalledProcessError):
        kind = CancelledFailure if error.returncode in (-2, -15) else SubprocessFailure
        return kind(context, cause=error, returncode=error.returncode)
    if isinstance(error, ConnectionError):
        return TransportFailure(context, cause=error)
    if isinstance(error, (json.JSONDecodeError, UnicodeError)):
        return SchemaFailure(context, cause=error)
    if isinstance(error, PermissionError):
        return AuthenticationFailure(context, cause=error)
    if isinstance(error, OSError):
        network = {errno.ECONNREFUSED, errno.ECONNRESET, errno.ECONNABORTED,
                   errno.EHOSTUNREACH, errno.ENETUNREACH, errno.EPIPE}
        kind = TransportFailure if error.errno in network else IoFailure
        return kind(context, cause=error)
    return UnexpectedFailure(context, cause=error)


def _cause_records(error):
    pending = deque([(error, None)])
    seen = set()
    records = []
    truncated = False
    while pending:
        current, parent = pending.popleft()
        if id(current) in seen:
            truncated = True
            continue
        seen.add(id(current))
        code = current.code.value if isinstance(current, PipelineFailure) else None
        status = current.http_status if isinstance(current, PipelineFailure) else _http_status(current)
        returncode = (current.returncode if isinstance(current, (PipelineFailure,
                     subprocess.CalledProcessError)) else None)
        if isinstance(current, OSError) and type(current.errno) is int:
            code = f'errno:{current.errno}'
        summary = current.summary if isinstance(current, PipelineFailure) else 'source exception retained in process'
        index = len(records)
        records.append(CauseRecord(type(current).__name__[:128], code, status,
                                   returncode, summary[:256], parent))
        children = []
        if current.__cause__ is not None:
            children.append(current.__cause__)
        if (current.__context__ is not None
                and all(current.__context__ is not child for child in children)):
            children.append(current.__context__)
        if isinstance(current, URLError) and isinstance(current.reason, BaseException):
            if all(current.reason is not child for child in children):
                children.append(current.reason)
        grouped = getattr(current, 'exceptions', ())
        if isinstance(grouped, tuple):
            children.extend(child for child in grouped if isinstance(child, BaseException))
        pending.extend((child, index) for child in children)
    return tuple(records), truncated or bool(pending)
