#!/usr/bin/env python3
"""Prepare ECSpect selection and existing LO read-route inputs, without deployment.

The bundle grants no rights. Mutation routes remain absent until the selected
LO host binds their bodies to retained snapshot intents. No secrets are read.
"""
import argparse
from dataclasses import dataclass
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

MAX_DOCUMENT = 4 * 1024 * 1024
MAX_BUNDLE = 16 * 1024 * 1024


class ConfigurationError(ValueError):
    """An ambiguous or unsupported deployment selection."""


class CompilationError(ValueError):
    """The selected native compiler did not accept the requested Iceberg layout."""


class LimitError(ValueError):
    """A retained configuration exceeds its preparation bound."""


@dataclass
class Selection:
    origin: str
    tenant: str
    dataset: str
    namespace: str
    table: str


def routes(selection):
    for value in (selection.tenant, selection.dataset, selection.namespace, selection.table):
        if not re.fullmatch(r'[a-z][a-z0-9_.-]{0,63}', value) or '..' in value:
            raise ConfigurationError('Expected a bounded unescaped dataset/table identifier')
    if len(selection.origin) > 512:
        raise ConfigurationError('Origin exceeds 512 characters')
    try:
        uri = urlsplit(selection.origin)
        port = uri.port
    except ValueError as error:
        raise ConfigurationError('Invalid origin') from error
    # Canonical DNS origin; exclude implicit normalization, credentials and paths.
    if (uri.scheme != 'https' or uri.path or uri.query or uri.fragment
            or not re.fullmatch(r'[a-z0-9]+(?:[.-][a-z0-9]+)*(?::[1-9][0-9]{0,4})?', uri.netloc)
            or not re.fullmatch(r'[a-z][a-z0-9-]*', (uri.hostname or '').rsplit('.', 1)[-1])
            or port == 443 or uri.geturl() != selection.origin):
        raise ConfigurationError('Expected a canonical HTTPS DNS origin without a path')
    path = f'/v1/namespaces/{selection.namespace}/tables/{selection.table}'
    resource = f'iceberg:{selection.tenant}:{selection.dataset}'
    audience = selection.origin + path
    access = [resource + ':read']
    route = {'method': 'GET', 'path': path, 'action': 'iceberg.read',
             'resource': resource, 'access': access, 'audience': audience}
    operation = {'method': 'GET', 'resource_uri': audience, 'access': access,
                 'audience': audience}
    return [route], [operation]


def check_report(report, request):
    if (not isinstance(report, dict) or report.get('status') != 'compatible'
            or not isinstance(report.get('schema_id'), str) or not report['schema_id']
            or report.get('selection') != request['selection']
            or not isinstance(report.get('descriptor'), dict)
            or report['descriptor'].get('dataset') != request['selection']['dataset']):
        raise CompilationError('ECSpect did not accept the exact requested Iceberg selection')


def encoded(document):
    output = bytearray()
    for chunk in json.JSONEncoder(ensure_ascii=False, allow_nan=False,
                                  sort_keys=True, separators=(',', ':')).iterencode(document):
        data = chunk.encode()
        if len(data) > MAX_DOCUMENT - len(output) - 1:
            raise LimitError('Configuration document exceeds 4 MiB')
        output.extend(data)
    output.extend(b'\n')
    return output


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def owned_parent(path):
    path = path.absolute()
    for component in (*reversed(path.parents), path):
        if component.is_symlink():
            raise ConfigurationError('Configuration parent must not traverse symlinks')
    path.mkdir(mode=0o700, parents=True, exist_ok=True)
    if path.stat().st_uid != os.getuid():
        raise ConfigurationError('Configuration parent must be owned by the current user')
    return path


def write_bundle(destination, documents, provenance):
    if destination.exists() or destination.is_symlink():
        raise FileExistsError('Refusing to replace a configuration bundle')
    buffers = {}
    size = 0
    for name, value in documents.items():
        if not re.fullmatch(r'[a-z][a-z0-9-]*\.json', name) or name == 'manifest.json':
            raise ConfigurationError('Invalid bundle member name')
        raw = encoded(value)
        size += len(raw)
        if size > MAX_BUNDLE:
            raise LimitError('Configuration bundle exceeds 16 MiB')
        buffers[name] = raw
    manifest = encoded({'format_version': 1, 'status': 'prepared_not_deployed',
                        'provenance': provenance,
                        'files': {name: hashlib.sha256(raw).hexdigest()
                                  for name, raw in buffers.items()}})
    if size + len(manifest) > MAX_BUNDLE:
        raise LimitError('Configuration bundle exceeds 16 MiB')
    owned_parent(destination.parent)
    destination.mkdir(mode=0o700)  # Exclusive: no overwritten deployment or retry identity.
    for name, raw in buffers.items():
        with (destination / name).open('xb') as stream:
            stream.write(raw)
    # Completion marker last. An interrupted preparation is not a valid bundle.
    with (destination / 'manifest.json').open('xb') as stream:
        stream.write(manifest)


def read_bounded(path):
    with path.open('rb') as stream:
        data = stream.read(MAX_DOCUMENT + 1)
    if len(data) > MAX_DOCUMENT:
        raise LimitError('Source document exceeds 4 MiB')
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--ecspect-root', type=Path, required=True)
    parser.add_argument('--native-extension', type=Path, required=True)
    parser.add_argument('--native-sha256', required=True)
    parser.add_argument('--profile', type=Path, required=True, help='Path relative to ECSpect root')
    parser.add_argument('--catalogue-version', required=True)
    parser.add_argument('--ecs-version', default='9.5.0')
    for field in ('origin', 'tenant', 'dataset', 'namespace', 'table'):
        parser.add_argument('--' + field, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    selection = Selection(args.origin, args.tenant, args.dataset, args.namespace, args.table)
    route, operation = routes(selection)
    if args.output.exists() or args.output.is_symlink():
        raise FileExistsError('Refusing to replace a configuration bundle')
    root = args.ecspect_root.resolve(strict=True)
    profile_path = (root / args.profile).resolve(strict=True)
    if args.profile.is_absolute() or not profile_path.is_relative_to(root):
        raise ConfigurationError('Profile must belong to the selected ECSpect checkout')
    profile_bytes = read_bounded(profile_path)
    release = read_bounded(root / 'schema/release.yml')
    native_path = args.native_extension.resolve(strict=True)
    if (not re.fullmatch('[a-f0-9]{64}', args.native_sha256)
            or digest(native_path) != args.native_sha256):
        raise ConfigurationError('Native ECSpect compiler digest mismatch')
    module = importlib.util.spec_from_file_location('_native', native_path)
    if module is None or module.loader is None:
        raise ConfigurationError('Native ECSpect compiler cannot be loaded')
    native = importlib.util.module_from_spec(module)
    module.loader.exec_module(native)
    try:
        profile_raw = native.load_profile(str(root), args.catalogue_version,
                                          args.ecs_version, profile_bytes.decode())
        if len(profile_raw.encode()) > MAX_DOCUMENT:
            raise LimitError('Expanded profile exceeds 4 MiB')
        profile = json.loads(profile_raw)
        request = {'format_version': 1, 'profile_name': args.profile.as_posix(),
                   'profile': profile, 'catalogue_references': {},
                   'selection': {'target': 'iceberg', 'dataset': selection.dataset,
                                 'finding': False, 'overrides': {},
                                 'source_pins': {'profile_sha256': hashlib.sha256(profile_bytes).hexdigest()},
                                 'policies': {'dates': 'string', 'ip': 'string',
                                              'unsigned_long': 'uint64_decimal'}}}
        raw = native.inspect_analytics(encoded(request).decode())
        if len(raw.encode()) > MAX_DOCUMENT:
            raise LimitError('Compiled selection exceeds 4 MiB')
        report = json.loads(raw)
    except native.NativeError as error:
        raise CompilationError('Native ECSpect compilation refused') from error
    check_report(report, request)
    if (digest(native_path) != args.native_sha256 or read_bounded(profile_path) != profile_bytes
            or read_bounded(root / 'schema/release.yml') != release):
        raise ConfigurationError('Compiler or selected source changed during preparation')
    documents = {
        'ecspect-request.json': request, 'ecspect-selection.json': report,
        'gnap-routes.json': route, 'gnap-resource-operations.json': operation,
        'deployment.json': {
            'format_version': 1, 'tenant': selection.tenant, 'dataset': selection.dataset,
            'table': [selection.namespace, selection.table], 'origin': selection.origin,
            'ecspect_schema_id': report['schema_id'], 'fresh_start': True,
            'mutations_enabled': False, 'grants_created': False,
            'lo_host_inputs': {'GNAP_ROUTES_FILE': 'gnap-routes.json',
                               'GNAP_RESOURCE_OPERATIONS_FILE': 'gnap-resource-operations.json'},
            'requires': ['LO host identity, custody, policy and current authority',
                         'Private catalogue backend and enforced proxy-only access',
                         'Signed GNAP client requests through the selected LO transport',
                         'Mutation body binding to original LO snapshot intent',
                         'Qualified Sigma projection and actual hot/Iceberg table identities'],
        },
    }
    write_bundle(args.output, documents, {
        'native_sha256': args.native_sha256, 'profile': args.profile.as_posix(),
        'profile_sha256': hashlib.sha256(profile_bytes).hexdigest(),
        'release_sha256': hashlib.sha256(release).hexdigest(),
        'catalogue_version': args.catalogue_version, 'ecs_version': args.ecs_version,
        'scope': 'Exact compiled profile retained; no source-to-native build equivalence asserted',
    })
    print(f'Prepared catalogue bundle: {args.output}; no deployment or mutation authority created')


if __name__ == '__main__':
    main()
