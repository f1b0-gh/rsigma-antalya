#!/usr/bin/env python3
"""Capture local Cargo dependency sources and restore a verified fresh tree.

Roots and metadata are explicit, reviewed acquisition inputs. Registry packages
remain pinned by Cargo.lock and are obtained through the consumer's Cargo cache.
Only the caller-reviewed path/hash selection ships. Selection review must exclude
credentials and unrelated local changes; symbolic links are rejected.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import shutil
import tempfile
import zipfile

EXCLUDED = {'.git', '.jj', '.local', 'target', 'node_modules', '__pycache__', '.pytest_cache', '.ruff_cache'}
MAX_FILE = 64 * 1024 * 1024
MAX_TOTAL = 512 * 1024 * 1024
MAX_FILES = 20000
FORMAT = 'rsigma-antalya-source-bundle/1'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def read(path, bound=MAX_FILE):
    with path.open('rb') as stream:
        data = stream.read(bound + 1)
    if len(data) > bound:
        raise ValueError(f'Source exceeds size bound: {path}')
    return data


def safe_name(name):
    p = PurePosixPath(name)
    return (bool(p.parts) and p.as_posix() == name and not p.is_absolute()
            and all(x not in ('.', '..', '') and x not in EXCLUDED
                    and not x.startswith('.env') for x in p.parts)
            and '\\' not in name and '\x00' not in name)


def regular(path):
    if any(p.is_symlink() for p in [path, *path.parents]):
        raise ValueError(f'Linked source: {path}')
    if not stat.S_ISREG(path.stat().st_mode):
        raise ValueError(f'Non-regular source: {path}')


def inventory(roots, metadata_paths, selection):
    if not selection or any(not safe_name(name) for name in selection):
        raise ValueError("Expected reviewed source path/hash selection")
    selected = {}
    for name, raw in roots.items():
        path = Path(raw).absolute()
        if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_-]*', name):
            raise ValueError('Invalid source root name')
        if not path.is_dir() or any(p.is_symlink() for p in [path, *path.parents]):
            raise ValueError('Expected unlinked source root')
        if any(part in EXCLUDED for part in path.parts):
            raise ValueError('Source root selects excluded material')
        selected[name] = path
    if any(a != b and b.is_relative_to(a) for a in selected.values() for b in selected.values()):
        raise ValueError('Source roots overlap')
    files, packages = {}, []

    def add(path, alias, root):
        name = alias + '/' + path.relative_to(root).as_posix()
        if name not in selection:
            return
        regular(path)
        if not safe_name(name):
            raise ValueError(f'Excluded source input: {name}')
        files[name] = path
        if len(files) > MAX_FILES:
            raise ValueError('Source inventory exceeds count bound')

    package_paths = set()
    for metadata_path in metadata_paths:
        metadata = json.loads(read(Path(metadata_path), 32 * 1024 * 1024))
        for package in metadata['packages']:
            if package.get('source') is not None:
                continue
            manifest = Path(package['manifest_path']).absolute()
            matches = [(alias, root) for alias, root in selected.items() if manifest.is_relative_to(root)]
            if len(matches) != 1:
                raise ValueError(f'Unselected local package: {manifest}')
            if manifest in package_paths:
                continue
            package_paths.add(manifest)
            alias, root = matches[0]
            if alias + '/' + manifest.relative_to(root).as_posix() not in selection:
                raise ValueError('Declared package manifest is missing from selection')
            packages.append({'name': package['name'], 'version': package['version'], 'manifest': alias + '/' + manifest.relative_to(root).as_posix()})
            for folder, directories, names in os.walk(manifest.parent):
                directories[:] = [d for d in directories if d not in EXCLUDED]
                for name in names:
                    if name.startswith('.env') or name.endswith('.pyc'):
                        continue
                    add(Path(folder) / name, alias, root)
            # Workspace inheritance and legal notices may live above a package.
            directory = manifest.parent
            while directory.is_relative_to(root):
                for pattern in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml', 'LICENSE*', 'NOTICE*', 'COPYRIGHT*'):
                    for path in directory.glob(pattern):
                        if path.is_file():
                            if path.name == 'Cargo.toml' and alias + '/' + path.relative_to(root).as_posix() not in selection:
                                raise ValueError('Workspace manifest is missing from selection')
                            add(path, alias, root)
                if directory == root:
                    break
                directory = directory.parent
    if not packages:
        raise ValueError('Metadata selects no local source packages')
    if set(files) != set(selection):
        raise ValueError('Reviewed source selection is outside package closure or missing')
    for name, path in files.items():
        if sha(read(path)) != selection[name]:
            raise ValueError(f'Reviewed source fingerprint mismatch: {name}')
    return files, sorted(packages, key=lambda p: p['manifest'])


def pack(roots, metadata_paths, destination, selection):
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    if any(p.is_symlink() for p in destination.parents):
        raise ValueError('Linked destination parent')
    with tempfile.TemporaryDirectory(prefix='.source-pack-', dir=destination.parent) as work:
        staged = Path(work) / 'release'
        manifest = _pack(roots, metadata_paths, staged, selection)
        if destination.exists() or destination.is_symlink():
            raise FileExistsError(destination)
        staged.rename(destination)
    return manifest


def _pack(roots, metadata_paths, destination, selection):
    destination = Path(destination)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    files, packages = inventory(roots, metadata_paths, selection)
    # Validate bounded source bytes before creating an apparently valid release.
    descriptors, total = {}, 0
    for name, path in sorted(files.items()):
        content = read(path)
        total += len(content)
        if total > MAX_TOTAL:
            raise ValueError('Source closure exceeds total bound')
        descriptors[name] = {'sha256': sha(content), 'bytes': len(content), 'executable': bool(path.stat().st_mode & 0o111)}
    destination.mkdir()
    archive_path = destination / 'sources.zip'
    with zipfile.ZipFile(archive_path, 'w', compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for name, path in sorted(files.items()):
            content = read(path)
            if sha(content) != descriptors[name]['sha256']:
                raise ValueError(f'Source changed during acquisition: {name}')
            info = zipfile.ZipInfo(name, date_time=(1980, 1, 1, 0, 0, 0))
            info.create_system = 3
            mode = 0o755 if descriptors[name]['executable'] else 0o644
            info.external_attr = (stat.S_IFREG | mode) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, content)
    # Recheck the live inputs after acquisition, including newly added members.
    after, _ = inventory(roots, metadata_paths, selection)
    if set(after) != set(files) or any(sha(read(path)) != descriptors[name]['sha256'] for name, path in after.items()):
        raise ValueError('Source inventory changed during acquisition')
    manifest = {'format': FORMAT, 'archive': 'sources.zip', 'archive_sha256': sha(read(archive_path, MAX_TOTAL)), 'packages': packages, 'files': descriptors}
    (destination / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return manifest


def restore(release, destination):
    release, destination = Path(release), Path(destination)
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    if any(p.is_symlink() for p in destination.parents):
        raise ValueError('Linked destination parent')
    manifest = json.loads(read(release / 'manifest.json', 8 * 1024 * 1024))
    files = manifest.get('files', {})
    if manifest.get('format') != FORMAT or manifest.get('archive') != 'sources.zip' or not files or len(files) > MAX_FILES:
        raise ValueError('Invalid source manifest')
    archive_path = release / 'sources.zip'
    archive_bytes = read(archive_path, MAX_TOTAL)
    if sha(archive_bytes) != manifest.get('archive_sha256'):
        raise ValueError('Archive fingerprint mismatch')
    with zipfile.ZipFile(io.BytesIO(archive_bytes)) as archive:
        members = archive.infolist()
        if len(members) != len(files) or {m.filename for m in members} != set(files):
            raise ValueError('Archive members differ from manifest')
        for name in files:
            if any(str(parent) in files for parent in PurePosixPath(name).parents):
                raise ValueError('Conflicting archive paths')
        total = 0
        for member in members:
            expected = files[member.filename]
            total += member.file_size
            if (not safe_name(member.filename) or not stat.S_ISREG(member.external_attr >> 16)
                    or member.file_size > MAX_FILE or total > MAX_TOTAL
                    or member.file_size != expected['bytes']):
                raise ValueError('Invalid source member')
            with archive.open(member) as stream:
                content = stream.read(MAX_FILE + 1)
            if len(content) != expected['bytes'] or sha(content) != expected['sha256']:
                raise ValueError('Source member fingerprint mismatch')
        staging = Path(tempfile.mkdtemp(prefix='.source-restore-', dir=destination.parent))
        try:
            for member in members:
                path = staging.joinpath(*PurePosixPath(member.filename).parts)
                path.parent.mkdir(parents=True, exist_ok=True)
                with archive.open(member) as stream:
                    path.write_bytes(stream.read(MAX_FILE + 1))
                path.chmod(0o755 if files[member.filename]['executable'] else 0o644)
            if destination.exists() or destination.is_symlink():
                raise FileExistsError(destination)
            staging.rename(destination)
        finally:
            if staging.exists():
                shutil.rmtree(staging)
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    build = commands.add_parser('pack')
    build.add_argument('--roots', type=Path, required=True, help='JSON mapping archive root names to reviewed source directories')
    build.add_argument('--selection', type=Path, required=True, help='Reviewed JSON map of archive paths to SHA256 hashes')
    build.add_argument('--metadata', type=Path, action='append', required=True)
    build.add_argument('--destination', type=Path, required=True)
    unpack = commands.add_parser('restore')
    unpack.add_argument('--release', type=Path, required=True)
    unpack.add_argument('--destination', type=Path, required=True)
    args = parser.parse_args()
    if args.command == 'pack':
        result = pack(json.loads(args.roots.read_text()), args.metadata, args.destination, json.loads(args.selection.read_text()))
    else:
        result = restore(args.release, args.destination)
    print(json.dumps({'files': len(result['files']), 'packages': len(result['packages']), 'archive_sha256': result['archive_sha256']}))


if __name__ == '__main__':
    main()
