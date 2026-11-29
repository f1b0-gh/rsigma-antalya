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
        git(staging, 'checkout', '--detach', lock['revision'])
        for patch in patches:
            git(staging, 'apply', '--index', '--whitespace=error', str(patch))
        if git(staging, 'write-tree') != lock['tree']:
            raise ValueError('patched source tree does not match the lock')
        git(staging, '-c', 'user.name=RSigma integration', '-c', 'user.email=rsigma@example.invalid',
            'commit', '--allow-empty', '-qm', 'Apply maintained RSigma integration patches')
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
    patch = subprocess.check_output(['git', '-C', str(checkout), 'diff', '--binary',
                                     '--full-index', args.revision, head])
    lock['revision'] = args.revision
    lock['tree'] = git(checkout, 'rev-parse', head + '^{tree}')
    relative = 'patches/rsigma/0001-clickhouse-antalya.patch'
    lock['patches'] = [dict(path=relative, sha256=hashlib.sha256(patch).hexdigest())] if patch else []
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='.rsigma-export-', dir=output.parent) as temporary:
        staging = Path(temporary) / 'export'
        staging.mkdir()
        if patch:
            path = staging / relative
            path.parent.mkdir(parents=True)
            path.write_bytes(patch)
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
