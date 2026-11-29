"""Shared typed failure records plus context for the recovery fixture adapters."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import replace
from pathlib import Path
import sys

# Reuse the repository's stdlib fixture contract without copying it or loading
# a module from an ambient working directory.
_SHARED = Path(__file__).resolve().parents[2] / "tests" / "pipeline-comparison"
sys.path.insert(0, str(_SHARED))
from failures import (  # noqa: E402
    CorruptionFailure, FailureContext, IdentityFailure, Operation, PipelineFailure,
    ProtocolFailure, SubprocessFailure, TimeoutFailure, SchemaFailure, UnsupportedFailure,
    AuthenticationFailure, TransportFailure, HttpFailure, CancelledFailure, UnexpectedFailure, from_exception,
)

_ACTIVE = ContextVar("recovery_failure_context", default=FailureContext(
    "recovery", operation=Operation.WRITE))


def set_context(**fields):
    context = replace(_ACTIVE.get(), **fields)
    _ACTIVE.set(context)
    return context


def annotate(error, **fields):
    if not hasattr(error, "failure_context"):
        error.failure_context = replace(_ACTIVE.get(), **fields)
    return error


@contextmanager
def scope(**fields):
    token = _ACTIVE.set(replace(_ACTIVE.get(), **fields))
    try:
        yield
    except BaseException as error:
        annotate(error)
        raise
    finally:
        _ACTIVE.reset(token)


def classify(error, context=None):
    context = getattr(error, "failure_context", context or _ACTIVE.get())
    if isinstance(error, PipelineFailure):
        return error
    kinds = {"identity": IdentityFailure, "corruption": CorruptionFailure,
             "subprocess": SubprocessFailure, "timeout": TimeoutFailure,
             "protocol": ProtocolFailure, "schema": SchemaFailure,
             "unsupported": UnsupportedFailure, "authentication": AuthenticationFailure,
             "transport": TransportFailure, "http": HttpFailure, "cancelled": CancelledFailure,
             "unexpected": UnexpectedFailure}
    kind = kinds.get(getattr(error, "failure_kind", None))
    if kind is not None:
        return kind(context=context, cause=error, returncode=getattr(error, "returncode", None),
                    http_status=getattr(error, "http_status", None))
    return from_exception(error, context)


def record(error, context=None):
    return classify(error, context).to_record().to_dict()


def fail_report(report, error, context=None):
    failure = record(error, context)
    report["status"] = failure["status"]
    report["error"] = failure
    if getattr(error, "log", None) is not None:
        report["proof_refs"] = [str(error.log)]
    if getattr(error, "remote_failure", None) is not None:
        report["related_failures"] = [error.remote_failure]
