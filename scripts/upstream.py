#!/usr/bin/env python3
"""Reconstruct a pinned RSigma tree. Never reset or delete an existing checkout."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]

# First match wins. Stable numbers keep unrelated patches in place when a
# topic becomes empty. Each path belongs to one diff against the pinned base.
CLICKHOUSE = 'crates/rsigma-convert/src/backends/clickhouse/'
REGRESSION = 'crates/rsigma-convert/tests/clickhouse_regressions/'
TOPICS = (
    ('0010-parser-and-ir', ('crates/rsigma-parser/', 'crates/rsigma-ir/')),
    ('0015-evaluator-snapshots', ('crates/rsigma-eval/src/correlation_engine/snapshot',
                                  'crates/rsigma-eval/src/snapshot', 'crates/rsigma-eval/tests/snapshot')),
    ('0016-evaluator-correlations', ('crates/rsigma-eval/src/correlation',
                                    'crates/rsigma-eval/tests/chained', 'crates/rsigma-eval/tests/window')),
    ('0020-evaluator', ('crates/rsigma-eval/',)),
    ('0030-runtime', ('crates/rsigma-runtime/',)),
    ('0040-stix-and-mcp', ('crates/rstix/', 'crates/rsigma-mcp/')),
    ('0050-clickhouse-correlation', (CLICKHOUSE + 'correlation', CLICKHOUSE + 'cardinality.rs')),
    ('0051-correlation-tests', tuple(REGRESSION + name for name in
                                     ('chains', 'contributions', 'correlation', 'distinct', 'sessions'))),
    ('0055-clickhouse-clocks', (CLICKHOUSE + 'clock', REGRESSION + 'clocks')),
    ('0060-clickhouse-json', (CLICKHOUSE + 'json_text', CLICKHOUSE + 'tagged_json',
                             CLICKHOUSE + 'shared_json', REGRESSION + 'json_text', REGRESSION + 'structured')),
    ('0061-clickhouse-numbers', (CLICKHOUSE + 'numeric', CLICKHOUSE + 'scalar', REGRESSION + 'numeric',
                                REGRESSION + 'ordinary_numeric', REGRESSION + 'qualified_scalar', REGRESSION + 'unsigned')),
    ('0062-clickhouse-strings', (CLICKHOUSE + 're2', CLICKHOUSE + 'keyword', CLICKHOUSE + 'wildcard',
                                REGRESSION + 'keywords', REGRESSION + 'unicode', REGRESSION + 'assertions',
                                REGRESSION + 'decoded_strings', REGRESSION + 'repetitions')),
    ('0070-clickhouse-regressions', ('crates/rsigma-convert/tests/clickhouse_regressions',)),
    ('0080-conversion-fixtures', ('crates/rsigma-convert/tests/', 'crates/rsigma-convert/examples/')),
    ('0090-converter', ('crates/rsigma-convert/',)),
    ('0100-cli', ('crates/rsigma-cli/',)),
    ('0110-documentation', ('docs/',)),
)


def run(*args, cwd=None):
    result = subprocess.run(args, cwd=cwd, check=True, capture_output=True)
    return result.stdout.decode().strip()


def git(path, *args):
    return run('git', '-C', str(path), *args)


def read_lock(path):
    data = json.loads(path.read_text())
    if data['schema'] != 1:
        raise ValueError('unsupported lock schema')
    for field in ('revision', 'tree'):
        if not re.fullmatch(r'[0-9a-f]{40}', data[field]):
            raise ValueError(f'{field} must be a full Git object ID')
    if not isinstance(data['repository'], str) or data['repository'].startswith('-'):
        raise ValueError('invalid repository')
    patches = []
    for entry in data['patches']:
        relative = Path(entry['path'])
        patch = (path.parent / relative).resolve()
        if relative.is_absolute() or '..' in relative.parts or not patch.is_relative_to(path.parent.resolve()):
            raise ValueError('patch must stay inside the lock directory')
        if hashlib.sha256(patch.read_bytes()).hexdigest() != entry['sha256']:
            raise ValueError(f'patch hash mismatch: {entry["path"]}')
        patches.append(patch)
    return data, patches


def prepare(args):
    lock, patches = read_lock(args.lock)
    dest = args.destination.absolute()
    if dest.is_symlink():
        raise ValueError('destination must not be a symlink')
    if dest.exists():
        if not (dest / '.git').is_dir():
            raise ValueError('existing destination is not a Git checkout')
        if git(dest, 'status', '--porcelain', '--untracked-files=all'):
            raise ValueError('checkout has local work; preserve it and prepare a new destination')
        if git(dest, 'rev-parse', 'HEAD^{tree}') != lock['tree']:
            raise ValueError('checkout differs from the pin; prepare a new destination')
        git(dest, 'merge-base', '--is-ancestor', lock['revision'], 'HEAD')
        print(f'Already prepared: {dest}')
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.parent.is_symlink() or dest.parent.stat().st_uid != os.getuid():
        raise ValueError('destination parent must be owned and not a symlink')
    staging = Path(tempfile.mkdtemp(prefix='.rsigma-prepare-', dir=dest.parent))
    try:
        git(staging, 'init', '-q')
        git(staging, 'remote', 'add', 'origin', lock['repository'])
        source = str(args.source.absolute()) if args.source else lock['repository']
        git(staging, 'fetch', '--no-tags', '--depth=1', source, lock['revision'])
        git(staging, 'checkout', '-b', 'rsigma-antalya', lock['revision'])
        for patch in patches:
            git(staging, 'apply', '--index', '--whitespace=error', str(patch))
            git(staging, '-c', 'user.name=RSigma integration', '-c', 'user.email=rsigma@example.invalid',
                'commit', '-qm', patch.stem)
        if git(staging, 'write-tree') != lock['tree']:
            raise ValueError('patched source tree does not match the lock')
        if shutil.which('jj'):
            run('jj', 'git', 'init', '--colocate', str(staging))
        # Recheck destination: never replace a directory created during preparation.
        if dest.exists() or dest.is_symlink():
            raise ValueError('destination appeared during preparation')
        staging.rename(dest)
    finally:
        if staging.exists():
            shutil.rmtree(staging)
    print(f'Prepared: {dest}')


def export_patches(checkout, revision, head, staging):
    diff = ['git', '-C', str(checkout), '--literal-pathspecs', 'diff', '--no-renames',
            '--no-ext-diff', revision, head]
    names = subprocess.check_output([*diff, '--name-only', '-z'])
    groups = {}
    for raw in names.split(b'\0'):
        if raw:
            path = os.fsdecode(raw)
            topic = next((name for name, prefixes in TOPICS if path.startswith(prefixes)),
                         '0001-workspace')
            groups.setdefault(topic, []).append(path)
    entries = []
    for topic, paths in sorted(groups.items()):
        patch = subprocess.check_output([*diff, '--binary', '--full-index', '--', *paths])
        relative = f'patches/rsigma/{topic}.patch'
        path = staging / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(patch)
        entries.append(dict(path=relative, sha256=hashlib.sha256(patch).hexdigest()))
    return entries


def export(args):
    lock, _ = read_lock(args.lock)
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        raise ValueError('export output must be a new directory')
    if not re.fullmatch(r'[0-9a-f]{40}', args.revision):
        raise ValueError('revision must be a full upstream commit ID')
    checkout = args.checkout.resolve()
    if not (checkout / '.jj').is_dir():
        raise ValueError('patch export requires a Jujutsu workspace; run jj git init --colocate in the checkout')
    # Jujutsu snapshots tracked and new nonignored source files before export.
    run('jj', 'status', cwd=checkout)
    if run('jj', 'log', '--no-graph', '-r', 'conflicts() & ::@', '-T', 'commit_id', cwd=checkout):
        raise ValueError('resolve all Jujutsu conflicts before exporting')
    head = run('jj', 'log', '--no-graph', '-r', '@', '-T', 'commit_id', cwd=checkout)
    snapshot_paths = set(git(checkout, 'ls-tree', '-r', '--name-only', '-z', head).split('\0'))
    untracked = set(git(checkout, 'ls-files', '--others', '--exclude-standard', '-z').split('\0'))
    omitted = sorted(untracked - snapshot_paths - {''})
    if omitted:
        raise ValueError('Jujutsu did not snapshot these files: ' + ', '.join(omitted)
                         + '; review snapshot.max-new-file-size before retrying')
    git(checkout, 'merge-base', '--is-ancestor', args.revision, head)
    lock['revision'] = args.revision
    lock['tree'] = git(checkout, 'rev-parse', head + '^{tree}')
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.rsigma-export-', dir=output.parent) as temporary:
        staging = Path(temporary) / 'export'
        staging.mkdir()
        lock['patches'] = export_patches(checkout, args.revision, head, staging)
        (staging / 'upstream.lock.json').write_text(json.dumps(lock, indent=2) + '\n')
        # Prove exported bytes reconstruct the candidate before exposing them.
        prepare(argparse.Namespace(lock=staging / 'upstream.lock.json',
                                   destination=Path(temporary) / 'replay', source=None))
        if output.exists() or output.is_symlink():
            raise ValueError('export destination appeared during validation')
        staging.rename(output)
    print(f'Exported for review: {output} (run integration tests before adopting)')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    prep = sub.add_parser('prepare', help='verify the pin and reconstruct upstream plus patches')
    prep.add_argument('--lock', type=Path, default=ROOT / 'upstream.lock.json')
    prep.add_argument('--destination', type=Path, default=ROOT / 'local/upstream/rsigma')
    prep.add_argument('--source', type=Path, help='local Git source for offline preparation; the exact revision is still verified')
    exp = sub.add_parser('export', help='export a reviewed Jujutsu candidate to a fresh directory')
    exp.add_argument('--lock', type=Path, default=ROOT / 'upstream.lock.json')
    exp.add_argument('--checkout', type=Path, required=True)
    exp.add_argument('--revision', required=True, help='full upstream base commit ID')
    exp.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    try:
        (prepare if args.command == 'prepare' else export)(args)
    except (ValueError, KeyError, OSError, subprocess.CalledProcessError) as error:
        detail = error.stderr.decode().strip() if isinstance(error, subprocess.CalledProcessError) else str(error)
        parser.exit(1, f'upstream: {detail}\n')


if __name__ == '__main__':
    main()
