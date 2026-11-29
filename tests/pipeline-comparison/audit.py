"""Finite per-occurrence audit adapter for the isolated campaign controllers."""
import hashlib
import json
from pathlib import Path

from contract import CONTRACT_VERSION
from completeness import (CompletenessCode, CompletenessError, ExpectedOccurrence,
                          Outcome, SourceRef, StageReceipt, reconcile)
from failures import (FailureContext, Operation, PipelineFailure, SchemaFailure,
                      UnsupportedFailure, FailureStatus, RecoveryAction, from_exception)


REQUIRED_STAGES = ('normalization', 'daemon_evaluation', 'sql_ingestion', 'sql_evaluation')


class CaseAudit:
    def __init__(self, directory, contractversion=CONTRACT_VERSION, expected_count=4,
                 selected_ordinals=None):
        self.directory = Path(directory).resolve()
        self.contract_version = contractversion
        if type(expected_count) is not int or expected_count < 1:
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST)
        selected = tuple(range(expected_count) if selected_ordinals is None else selected_ordinals)
        if (not selected or any(type(value) is not int or not 0 <= value < expected_count for value in selected)
                or len(selected) != len(set(selected))):
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST)
        self.expected_count, self.selected_ordinals = expected_count, selected
        self._sources = None
        self._rows, self._normalized_ids, self._payloads = (), {}, {}
        self._receipts, self._active, self._transitions = {}, {}, []
        self._batch_failures = []

    def source(self, path):
        path = Path(path).resolve()
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as error:
            raise CompletenessError(CompletenessCode.SOURCE_UNAVAILABLE) from error
        sources = tuple(ExpectedOccurrence(f'{digest}:{ordinal}',
                         SourceRef(path.as_uri(), digest, ordinal))
                        for ordinal in range(self.expected_count))
        if self._sources is not None and self._sources != sources:
            raise CompletenessError(CompletenessCode.SOURCE_CHANGED)
        self._sources = sources
        self.report()

    def raw_id(self, ordinal):
        self._ordinals(ordinal)
        return self._sources[ordinal].event_id

    def _ordinals(self, ordinal):
        if self._sources is None:
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST)
        if ordinal is None or ordinal == 'all':
            return self.selected_ordinals
        if type(ordinal) is not int or ordinal not in self.selected_ordinals:
            raise CompletenessError(CompletenessCode.UNKNOWN_IDENTITY)
        return (ordinal,)

    def _context(self, stage, ordinal, attempt, operation):
        source = self._sources[ordinal].source if ordinal is not None else self._sources[0].source
        return FailureContext(stage, occurrence_id=self.raw_id(ordinal) if ordinal is not None else None,
                              object_ref=source.uri, attempt_id=attempt, operation=operation)

    def _transition(self, receipt):
        key = (receipt.event_id, receipt.stage, receipt.attempt_id)
        previous = self._receipts.get(key)
        if previous is not None and previous != receipt and previous.outcome != Outcome.UNCONFIRMED:
            raise CompletenessError(CompletenessCode.CONFLICTING_RECEIPT, receipt.event_id, receipt.stage)
        # Validate before changing persistent controller state. The reconciler
        # sees only current receipts; this separate history retains transitions.
        proposed = dict(self._receipts)
        proposed[key] = receipt
        active = dict(self._active)
        if previous is None:
            active[key[:2]] = receipt.attempt_id
        reconcile([self._sources[ordinal] for ordinal in self.selected_ordinals], REQUIRED_STAGES,
                  proposed.values(), self.contract_version, active_attempts=active)
        self._receipts, self._active = proposed, active
        self._transitions.append(receipt.to_dict())

    def begin(self, stage, ordinal_or_all, attempt, operation=Operation.WRITE):
        ordinals = self._ordinals(ordinal_or_all)
        if stage not in REQUIRED_STAGES:
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage=stage)
        for ordinal in ordinals:
            key = (self.raw_id(ordinal), stage, attempt)
            if key not in self._receipts:
                self._transition(StageReceipt(key[0], stage, attempt, Outcome.UNCONFIRMED,
                                              self.contract_version))
        self.report()
        single = ordinals[0] if len(ordinals) == 1 else None
        return self._context(stage, single, attempt, operation)

    def verified(self, stage, ordinal, attempt, proofref, evidencekind):
        self._ordinals(ordinal)
        if not isinstance(proofref, (str, Path)):
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage=stage)
        key = (self.raw_id(ordinal), stage, attempt)
        if key not in self._receipts:
            raise CompletenessError(CompletenessCode.MISSING_RECEIPT, key[0], stage)
        self._transition(StageReceipt(key[0], stage, attempt, Outcome.VERIFIED,
                                     self.contract_version, proof_ref=str(proofref),
                                     evidence_kind=evidencekind))
        self.report()

    def normalized(self, rows, records=None):
        if not isinstance(rows, list):
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
        if records is None:
            records = [{'ordinal': ordinal, 'occurrence': row.get('event_id'), 'status': 'accepted'}
                       for ordinal, row in enumerate(rows) if isinstance(row, dict)]
        if not isinstance(records, list) or len(records) != self.expected_count:
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
        by_id, by_ordinal = {}, {}
        for record in records:
            if not isinstance(record, dict):
                raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
            ordinal, occurrence = record.get('ordinal'), record.get('occurrence')
            if (type(ordinal) is not int or not 0 <= ordinal < self.expected_count or ordinal in by_ordinal
                    or not isinstance(occurrence, str) or not occurrence or occurrence in by_id
                    or record.get('status') not in ('accepted', 'rejected', 'unsupported')):
                raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
            by_id[occurrence], by_ordinal[ordinal] = record, record
        ids, payloads = {}, {}
        for row in rows:
            if (not isinstance(row, dict) or not isinstance(row.get('event_id'), str)
                    or not row['event_id'] or row['event_id'] in ids
                    or type(row.get('timestamp')) is not int or row['timestamp'] < 0
                    or row['event_id'] not in by_id or by_id[row['event_id']]['status'] != 'accepted'):
                raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
            ordinal = by_id[row['event_id']]['ordinal']
            ids[row['event_id']] = ordinal
            try:
                payloads[ordinal] = json.dumps(row, sort_keys=True, separators=(',', ':'), allow_nan=False)
            except (ValueError, TypeError) as error:
                raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization') from error
        if len(rows) != sum(record['status'] == 'accepted' for record in records):
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='normalization')
        if self._normalized_ids and (ids != self._normalized_ids or payloads != self._payloads):
            raise CompletenessError(CompletenessCode.CONFLICTING_RECEIPT, stage='normalization')
        self.begin('normalization', None, 'n0')
        self._rows = tuple(json.loads(payloads[ordinal]) for ordinal in sorted(payloads))
        self._normalized_ids, self._payloads = ids, payloads
        for ordinal in self.selected_ordinals:
            status = by_ordinal[ordinal]['status']
            if status == 'accepted':
                self.verified('normalization', ordinal, 'n0', self.directory / 'verify.stdout',
                              'normalizer_verified_receipt_and_projection')
            else:
                context = self._context('normalization', ordinal, 'n0', Operation.READ)
                failure = SchemaFailure(context) if status == 'rejected' else UnsupportedFailure(context)
                self._transition(StageReceipt(self.raw_id(ordinal), 'normalization', 'n0',
                    Outcome.REJECTED if status == 'rejected' else Outcome.UNSUPPORTED,
                    self.contract_version, failure.to_record()))
        self.report()

    def failed(self, stage, ordinal_or_all, attempt, error, operation=None):
        ordinals = self._ordinals(ordinal_or_all)
        if operation is None:
            operation = error.context.operation if isinstance(error, PipelineFailure) else Operation.WRITE
        # A normalizer-wide schema/capability refusal may summarize an already
        # verified mixed batch. Preserve those precise per-record outcomes and
        # retain the summary's original causal chain separately.
        known_batch_refusal = (
            stage == 'normalization' and ordinal_or_all in (None, 'all')
            and isinstance(error, (SchemaFailure, UnsupportedFailure))
            and any(self._receipts.get((self.raw_id(ordinal), stage, attempt)) is not None
                    and self._receipts[(self.raw_id(ordinal), stage, attempt)].outcome
                    in (Outcome.REJECTED, Outcome.UNSUPPORTED) for ordinal in ordinals))
        for ordinal in ordinals:
            key = (self.raw_id(ordinal), stage, attempt)
            previous = self._receipts.get(key)
            if previous is not None and previous.outcome != Outcome.UNCONFIRMED:
                if not (known_batch_refusal and previous.outcome in (
                        Outcome.VERIFIED, Outcome.REJECTED, Outcome.UNSUPPORTED)):
                    raise CompletenessError(CompletenessCode.CONFLICTING_RECEIPT, key[0], stage) from error
        if known_batch_refusal:
            self._batch_failures.append(type(error)(self._context(stage, None, attempt, operation),
                cause=error, http_status=error.http_status, returncode=error.returncode))
        for ordinal in ordinals:
            key = (self.raw_id(ordinal), stage, attempt)
            if key in self._receipts and self._receipts[key].outcome != Outcome.UNCONFIRMED:
                continue
            if key not in self._receipts:
                self.begin(stage, ordinal, attempt, operation)
            context = self._context(stage, ordinal, attempt, operation)
            if isinstance(error, PipelineFailure):
                # A batch error needs per-occurrence context while its complete
                # original causal chain remains retained as the new cause.
                failure = type(error)(context, cause=error, http_status=error.http_status,
                                      returncode=error.returncode)
            else:
                failure = from_exception(error, context)
            record = failure.to_record()
            outcome = Outcome.UNCONFIRMED if (
                record.status == FailureStatus.INCOMPLETE
                or record.recovery_action == RecoveryAction.VERIFY_EXISTING_EFFECT) else Outcome.FAILED
            self._transition(StageReceipt(key[0], stage, attempt, outcome,
                                          self.contract_version, record))
        self.report()

    def _eligible(self, asof, kind, delivered_rows):
        if type(asof) is not int or asof < 0 or kind not in ('detection', 'count', 'ordered', 'correlation'):
            raise CompletenessError(CompletenessCode.INVALID_MANIFEST, stage='sql_evaluation')
        selected = set()
        for row in delivered_rows:
            try:
                ordinal = self._normalized_ids[row['event_id']]
                payload = json.dumps(row, sort_keys=True, separators=(',', ':'), allow_nan=False)
            except (KeyError, ValueError, TypeError) as error:
                raise CompletenessError(CompletenessCode.UNKNOWN_IDENTITY, stage='sql_evaluation') from error
            if ordinal not in self.selected_ordinals or payload != self._payloads[ordinal]:
                raise CompletenessError(CompletenessCode.UNKNOWN_IDENTITY, stage='sql_evaluation')
            if kind == 'detection' or asof - 5 <= row['timestamp'] <= asof:
                selected.add(ordinal)
        return sorted(selected)

    def sql_begin(self, step, asof, kind, delivered_rows):
        for ordinal in self._eligible(asof, kind, delivered_rows):
            self.begin('sql_evaluation', ordinal, f'q{step}', Operation.READ)

    def sql_completed(self, step, asof, kind, delivered_rows):
        attempt = f'q{step}'
        for ordinal in self._eligible(asof, kind, delivered_rows):
            self.begin('sql_evaluation', ordinal, attempt, Operation.READ)
            self.verified('sql_evaluation', ordinal, attempt,
                          self.directory / f'query-{step}.stdout', 'completion_verified_query_window')

    def sql_failed(self, error, step, asof, kind, delivered_rows):
        for ordinal in self._eligible(asof, kind, delivered_rows):
            self.failed('sql_evaluation', ordinal, f'q{step}', error, Operation.READ)

    def to_dict(self):
        if self._sources is None:
            return {'schema': 'pipeline-completeness/1', 'contract_version': self.contract_version,
                    'manifest_ready': False, 'all_accounted': False, 'all_successful': False,
                    'expected_occurrences': [], 'receipts': [], 'transitions': [],
                    'replay_manifest': {'schema': 'pipeline-replay/1',
                                        'contract_version': self.contract_version, 'items': []}}
        expected = [self._sources[ordinal] for ordinal in self.selected_ordinals]
        result = reconcile(expected, REQUIRED_STAGES, self._receipts.values(), self.contract_version,
                           active_attempts=self._active).to_dict()
        result.update({'manifest_ready': True,
                       'expected_occurrences': [item.to_dict() for item in expected],
                       'selection': {'selected_ordinals': list(self.selected_ordinals),
                                     'excluded_ordinals': [ordinal for ordinal in range(self.expected_count)
                                                           if ordinal not in self.selected_ordinals],
                                     'source_occurrence_count': self.expected_count},
                       'normalized_identity_map': [{'event_id': self._sources[ordinal].event_id,
                                                    'normalized_event_id': event_id}
                                                   for event_id, ordinal in self._normalized_ids.items()],
                       'batch_failures': [failure.to_record().to_dict() for failure in self._batch_failures],
                       'transitions': list(self._transitions)})
        return result

    def report(self):
        result = self.to_dict()
        for name, value in (('coverage.json', result), ('replay.json', result['replay_manifest'])):
            path = self.directory / name
            temporary = path.with_suffix('.json.tmp')
            try:
                temporary.write_text(json.dumps(value, indent=2, allow_nan=False) + '\n')
                temporary.replace(path)
            except OSError as error:
                raise from_exception(error, FailureContext('audit_write', object_ref=path.as_uri(),
                                                          operation=Operation.WRITE)) from error
        return result
