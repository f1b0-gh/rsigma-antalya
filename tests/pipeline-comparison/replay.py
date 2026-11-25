#!/usr/bin/env python3
"""Verify retained problem selections; never automatically resend uncertain effects."""
import argparse
import json
from pathlib import Path
import tempfile
from urllib.parse import unquote, urlsplit

from audit import REQUIRED_STAGES
from completeness import (CompletenessCode, CompletenessError, ExpectedOccurrence,
                          SourceRef, verify_replay)
from failures import (CorruptionFailure, FailureContext, Operation, SchemaFailure,
                      from_exception)


def write_result(path, value):
    path = Path(path)
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', dir=path.parent,
                                         prefix=path.name + '.', suffix='.tmp',
                                         delete=False) as handle:
            temporary = Path(handle.name)
            json.dump(value, handle, indent=2, allow_nan=False)
            handle.write('\n')
        temporary.replace(path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def selection(coverage, manifest, source_root):
    context = FailureContext('replay_verification', operation=Operation.READ)
    try:
        if (coverage.get('schema') != 'pipeline-completeness/1'
                or coverage.get('manifest_ready') is not True
                or manifest != coverage.get('replay_manifest')
                or manifest.get('items') != coverage.get('problems')):
            raise SchemaFailure('replay must retain every problem in trusted coverage', context=context)
        expected = [ExpectedOccurrence(item['event_id'], SourceRef(**item['source']))
                    for item in coverage['expected_occurrences']]
        root = Path(source_root).resolve()

        def load(uri):
            parsed = urlsplit(uri)
            if (parsed.scheme != 'file' or parsed.netloc or parsed.query or parsed.fragment):
                raise SchemaFailure('only local retained source objects are supported', context=context)
            path = Path(unquote(parsed.path)).resolve()
            if not path.is_relative_to(root):
                raise SchemaFailure('source is outside the explicit evidence root', context=context)
            return path.read_bytes()

        items = verify_replay(manifest, expected, coverage['contract_version'], load,
                              required_stages=REQUIRED_STAGES)
        return {'schema': 'pipeline-replay-selection/1',
                'contract_version': coverage['contract_version'],
                'source_hashes_verified': True, 'redelivery_authorized': False,
                'items': [item.to_dict() for item in items]}
    except CompletenessError as error:
        failure_type = CorruptionFailure if error.code == CompletenessCode.SOURCE_CHANGED else SchemaFailure
        raise failure_type(context=context, cause=error) from error
    except BaseException as error:
        failure = from_exception(error, context)
        if failure is error:
            raise
        raise failure from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--coverage', type=Path, required=True,
                        help='trusted retained coverage.json')
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--source-root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True,
                        help='new selection/error report; never overwrites evidence')
    args = parser.parse_args()
    # Reserve the output before processing, without replacing previous evidence.
    with args.output.open('x'):
        pass
    try:
        result = selection(json.loads(args.coverage.read_text()),
                           json.loads(args.manifest.read_text()), args.source_root)
    except BaseException as error:
        failure = from_exception(error, FailureContext('replay_verification'))
        write_result(args.output, {'schema': 'pipeline-replay-selection/1',
                            'status': 'failed', 'redelivery_authorized': False,
                            'error': failure.to_record().to_dict()})
        if failure is error:
            raise
        raise failure from error
    write_result(args.output, result)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
