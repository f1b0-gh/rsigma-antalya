"""Failure classification retains causes without treating uncertainty as success."""
import asyncio
import json
import subprocess
import unittest
from urllib.error import HTTPError, URLError

from failures import (
    AuthenticationFailure, CancelledFailure, CorruptionFailure, EffectState,
    FailureCode, FailureContext, FailureStatus, IdentityFailure, Operation, ProtocolFailure,
    RecoveryAction, SchemaFailure, TimeoutFailure, UnexpectedFailure,
    UnsupportedFailure, from_exception,
)


class FailureTests(unittest.TestCase):
    def context(self, operation=Operation.READ):
        return FailureContext('normalization', occurrence_id='object:7',
                              object_ref='s3://fixture/object', attempt_id='attempt-2',
                              operation=operation)

    def test_typed_wrapper_keeps_original_chain_and_context(self):
        original = OSError(5, 'private diagnostic')
        middle = RuntimeError('private wrapper')
        middle.__cause__ = original
        failure = CorruptionFailure(self.context(), cause=middle)
        self.assertIs(failure.__cause__, middle)
        self.assertIs(failure.original, middle)
        self.assertIs(middle.__cause__, original)
        record = failure.to_record()
        self.assertEqual(record.code, FailureCode.CORRUPTION)
        self.assertEqual(record.occurrence_id, 'object:7')
        self.assertEqual(record.attempt_id, 'attempt-2')
        self.assertEqual([cause.exception_type for cause in record.causes],
                         ['CorruptionFailure', 'RuntimeError', 'OSError'])
        self.assertEqual(record.causes[-1].code, 'errno:5')
        self.assertEqual(record.recovery_action, RecoveryAction.STOP)
        self.assertEqual(json.loads(json.dumps(record.to_dict()))['schema'],
                         'pipeline-failure/1')

    def test_timeout_write_requires_verifying_effect_read_can_retry(self):
        error = URLError(TimeoutError('secret endpoint'))
        write = from_exception(error, self.context(Operation.WRITE))
        read = from_exception(error, self.context())
        self.assertIsInstance(write, TimeoutFailure)
        self.assertIs(write.original, error)
        self.assertEqual(write.to_record().effect_state, EffectState.UNCONFIRMED)
        self.assertEqual(write.to_record().recovery_action,
                         RecoveryAction.VERIFY_EXISTING_EFFECT)
        self.assertEqual(read.to_record().recovery_action, RecoveryAction.RETRY)
        self.assertEqual([cause.exception_type for cause in write.to_record().causes],
                         ['TimeoutFailure', 'URLError', 'TimeoutError'])

    def test_unknown_error_is_incomplete_and_never_implicitly_retryable(self):
        error = RuntimeError('unrecognized invariant')
        failure = from_exception(error, self.context(Operation.WRITE))
        self.assertIsInstance(failure, UnexpectedFailure)
        self.assertEqual(failure.to_record().status, FailureStatus.INCOMPLETE)
        self.assertEqual(failure.to_record().recovery_action, RecoveryAction.STOP)
        self.assertIs(failure.__cause__, error)

    def test_authentication_failure_is_not_retried_and_retains_http_status(self):
        error = HTTPError('https://example.test/?token=hidden', 403,
                          'Authorization: Bearer hidden', {'Authorization': 'hidden'}, None)
        failure = from_exception(error, self.context(Operation.WRITE))
        self.assertIsInstance(failure, AuthenticationFailure)
        self.assertEqual(failure.to_record().recovery_action, RecoveryAction.STOP)
        self.assertEqual(failure.to_record().causes[-1].status, 403)

    def test_subprocess_diagnostics_keep_status_without_args_or_output(self):
        error = subprocess.CalledProcessError(7, ['tool', '--token', 'secret-args'],
                                             output=b'secret-output', stderr=b'secret-stderr')
        record = from_exception(error, self.context(Operation.WRITE)).to_record()
        self.assertEqual(record.code, FailureCode.SUBPROCESS)
        self.assertEqual(record.causes[-1].returncode, 7)
        serialized = json.dumps(record.to_dict())
        for secret in ('secret-args', 'secret-output', 'secret-stderr'):
            self.assertNotIn(secret, serialized)

    def test_explicit_input_and_identity_failures_have_distinct_recovery(self):
        for failure, action in [
            (SchemaFailure(self.context()), RecoveryAction.CORRECT_INPUT),
            (UnsupportedFailure(self.context()), RecoveryAction.UPGRADE),
            (IdentityFailure(self.context()), RecoveryAction.STOP),
            (CorruptionFailure(self.context()), RecoveryAction.STOP),
        ]:
            with self.subTest(code=failure.code):
                self.assertEqual(failure.to_record().recovery_action, action)
                self.assertIs(from_exception(failure, self.context()), failure)

    def test_cancellation_is_explicit_and_write_effect_remains_unconfirmed(self):
        for error in (KeyboardInterrupt(), asyncio.CancelledError()):
            failure = from_exception(error, self.context(Operation.WRITE))
            self.assertIsInstance(failure, CancelledFailure)
            self.assertEqual(failure.to_record().status, FailureStatus.CANCELLED)
            self.assertEqual(failure.to_record().effect_state, EffectState.UNCONFIRMED)
            self.assertEqual(failure.to_record().recovery_action,
                             RecoveryAction.VERIFY_EXISTING_EFFECT)

    def test_context_and_nested_causes_cannot_expose_credentials(self):
        context = FailureContext('publication', object_ref=
            'https://secret-user:secret-pass@example.test/object?token=secret-query#secret-fragment')
        error = RuntimeError('Authorization: Bearer secret-message')
        error.__cause__ = ValueError('password=secret-cause')
        payload = from_exception(error, context).to_record().to_dict()
        serialized = json.dumps(payload)
        self.assertEqual(payload['object_ref'], 'https://example.test/object')
        for secret in ('secret-user', 'secret-pass', 'secret-query', 'secret-fragment',
                       'secret-message', 'secret-cause'):
            self.assertNotIn(secret, serialized)

    def test_cause_cycles_are_explicit_and_do_not_hang(self):
        error = RuntimeError('cycle')
        error.__cause__ = error
        record = from_exception(error, self.context()).to_record()
        self.assertTrue(record.causes_truncated)
        self.assertEqual(len(record.causes), 2)

    def test_malformed_response_never_asks_to_correct_source_input(self):
        write = ProtocolFailure(self.context(Operation.WRITE), cause=KeyError('accepted'))
        read = ProtocolFailure(self.context(), cause=KeyError('completed'))
        self.assertEqual(write.to_record().recovery_action,
                         RecoveryAction.VERIFY_EXISTING_EFFECT)
        self.assertEqual(read.to_record().recovery_action, RecoveryAction.STOP)
        self.assertEqual(read.to_record().code, FailureCode.PROTOCOL)

    def test_conditional_write_collision_requires_verification_not_retry(self):
        error = HTTPError('https://example.test/object', 412, 'precondition', {}, None)
        failure = from_exception(error, self.context(Operation.WRITE))
        self.assertEqual(failure.to_record().recovery_action,
                         RecoveryAction.VERIFY_EXISTING_EFFECT)
        self.assertEqual(failure.to_record().causes[-1].status, 412)

    def test_subprocess_timeout_retains_timeout_without_command_secrets(self):
        error = subprocess.TimeoutExpired(['secret-command'], 3, output=b'secret-output')
        failure = from_exception(error, self.context(Operation.WRITE))
        self.assertIsInstance(failure, TimeoutFailure)
        self.assertIs(failure.original, error)
        self.assertNotIn('secret-', json.dumps(failure.to_record().to_dict()))

    def test_invalid_failure_metadata_is_itself_a_typed_failure(self):
        with self.assertRaises(SchemaFailure):
            FailureContext('not a stage')
        with self.assertRaises(SchemaFailure):
            FailureContext('stage', operation='write')
        with self.assertRaises(SchemaFailure):
            from_exception('not an exception', self.context())
        with self.assertRaises(SchemaFailure):
            SchemaFailure(self.context(), http_status='403')

    def test_provider_status_is_structured_without_provider_payload(self):
        class ClientError(Exception):
            __module__ = 'botocore.exceptions'

        error = ClientError('secret-provider-message')
        error.response = {'ResponseMetadata': {'HTTPStatusCode': 412},
                          'Error': {'Message': 'secret-response'}}
        failure = from_exception(error, self.context(Operation.WRITE))
        self.assertEqual(failure.to_record().causes[-1].status, 412)
        self.assertEqual(failure.to_record().recovery_action,
                         RecoveryAction.VERIFY_EXISTING_EFFECT)
        self.assertNotIn('secret-', json.dumps(failure.to_record().to_dict()))

    def test_transient_http_and_transport_read_failures_allow_retry(self):
        for error in (ConnectionResetError(), HTTPError('http://fixture', 503, '', {}, None)):
            with self.subTest(kind=type(error).__name__):
                read = from_exception(error, self.context()).to_record()
                write = from_exception(error, self.context(Operation.WRITE)).to_record()
                self.assertEqual(read.recovery_action, RecoveryAction.RETRY)
                self.assertEqual(write.recovery_action, RecoveryAction.VERIFY_EXISTING_EFFECT)

    def test_optional_s3_transport_and_credential_errors_are_classified(self):
        for name, code, read_action in (
                ('ReadTimeoutError', FailureCode.TIMEOUT, RecoveryAction.RETRY),
                ('EndpointConnectionError', FailureCode.TRANSPORT, RecoveryAction.RETRY),
                ('NoCredentialsError', FailureCode.AUTHENTICATION, RecoveryAction.STOP)):
            error_type = type(name, (Exception,), {'__module__': 'botocore.exceptions'})
            error = error_type('secret-provider-text')
            with self.subTest(kind=name):
                read = from_exception(error, self.context()).to_record()
                self.assertEqual(read.code, code)
                self.assertEqual(read.recovery_action, read_action)
                self.assertNotIn('secret-provider-text', json.dumps(read.to_dict()))

    def test_long_finite_cause_chain_retains_the_root_cause(self):
        error = OSError(5, 'root')
        for _ in range(40):
            wrapper = RuntimeError('wrapper')
            wrapper.__cause__ = error
            error = wrapper
        record = from_exception(error, self.context()).to_record()
        self.assertEqual(len(record.causes), 42)
        self.assertEqual(record.causes[-1].code, 'errno:5')
        self.assertFalse(record.causes_truncated)

    def test_explicit_cause_does_not_discard_distinct_implicit_context(self):
        error = RuntimeError('wrapper')
        error.__cause__ = TimeoutError('explicit')
        error.__context__ = OSError(5, 'implicit')
        record = from_exception(error, self.context()).to_record()
        self.assertEqual([cause.exception_type for cause in record.causes],
                         ['UnexpectedFailure', 'RuntimeError', 'TimeoutError', 'OSError'])


if __name__ == '__main__':
    unittest.main()
