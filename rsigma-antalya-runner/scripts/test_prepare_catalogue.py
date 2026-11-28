"""Preparation binds real LO route contracts; it does not grant access or deploy."""
import copy
import hashlib
import json
from pathlib import Path
import tempfile
import subprocess
import unittest

import prepare_catalogue as preparation


class PreparationTests(unittest.TestCase):
    def spec(self):
        return preparation.Selection('https://catalog.example', 'team1',
                                     'identity.events', 'team1', 'identity')

    def test_exact_read_route_uses_existing_lo_contracts(self):
        routes, operations = preparation.routes(self.spec())
        self.assertEqual([r['method'] for r in routes], ['GET'])
        self.assertEqual(routes[0]['path'], '/v1/namespaces/team1/tables/identity')
        self.assertEqual(operations[0]['resource_uri'],
                         'https://catalog.example/v1/namespaces/team1/tables/identity')
        self.assertEqual(routes[0]['access'], operations[0]['access'])
        # Use LO's actual maintained schemas, not a second local contract.
        import jsonschema
        manifest = Path(__file__).resolve().parents[1] / 'Cargo.toml'
        metadata = json.loads(subprocess.run(
            ['cargo', 'metadata', '--offline', '--locked', '--format-version', '1',
             '--manifest-path', str(manifest)], check=True, capture_output=True,
            text=True).stdout)
        packages = [p for p in metadata['packages'] if p['name'] == 'lo-gnap-validation']
        self.assertEqual(len(packages), 1)
        self.assertTrue(packages[0]['source'].startswith(
            'git+https://github.com/f1b0-gh/gnap.git?rev='))
        source = Path(packages[0]['manifest_path']).parent / 'schemas/host-boundaries.schema.json'
        schema = json.loads((source.parent / 'gnap-profile.schema.json').read_text())
        schema['$defs'].update(json.loads(source.read_text())['$defs'])
        for definition, document in [('routes', routes), ('resourceOperations', operations)]:
            validator = jsonschema.Draft202012Validator(
                {'$ref': '#/$defs/' + definition, '$defs': schema['$defs']})
            validator.validate(document)

    def test_ambiguous_identifiers_and_origins_refuse(self):
        for field, values in {
            'origin': ['http://catalog.example', 'https://u:p@catalog.example',
                       'https://catalog.example/', 'https://catalog.example?x=1',
                       'https://catalog.example#x', 'https://catalog.example:443',
                       'https://catalog.example:99999', 'https://127.1',
                       'https://123', 'https://0x7f000001'],
            'tenant': ['', '../other', 'two:tenants', 'x' * 65],
            'namespace': ['a/b', 'a%2fb', 'a?x', 'a\x1fb'],
            'table': ['*', 'x#y', 'x y'],
        }.items():
            for value in values:
                spec = self.spec()
                setattr(spec, field, value)
                with self.subTest(field=field, value=value):
                    with self.assertRaises(preparation.ConfigurationError):
                        preparation.routes(spec)

    def test_report_requires_actual_compiler_acceptance_and_matching_selection(self):
        request = {'selection': {'dataset': 'identity.events', 'target': 'iceberg'}}
        good = {'status': 'compatible', 'schema_id': 'test-id',
                'descriptor': {'dataset': 'identity.events'}, 'selection': request['selection']}
        preparation.check_report(good, request)
        for change in ({'status': 'unsupported'}, {'schema_id': None},
                       {'descriptor': {'dataset': 'other'}},
                       {'selection': {'dataset': 'identity.events', 'target': 'parquet'}}):
            bad = copy.deepcopy(good)
            bad.update(change)
            with self.assertRaises(preparation.CompilationError):
                preparation.check_report(bad, request)

    def test_bundle_is_bounded_original_and_manifest_bound(self):
        parent = preparation.owned_parent(Path('/tmp/rsigma-antalya-runner/catalogue-tests'))
        with tempfile.TemporaryDirectory(dir=parent) as work:
            destination = Path(work) / 'bundle'
            documents = {'gnap-routes.json': preparation.routes(self.spec())[0]}
            preparation.write_bundle(destination, documents, {'kind': 'test'})
            manifest = json.loads((destination / 'manifest.json').read_text())
            self.assertEqual(manifest['files']['gnap-routes.json'],
                             hashlib.sha256((destination / 'gnap-routes.json').read_bytes()).hexdigest())
            with self.assertRaises(FileExistsError):
                preparation.write_bundle(destination, documents, {})
            too_large = Path(work) / 'oversized'
            with self.assertRaises(preparation.LimitError):
                preparation.write_bundle(too_large, {'a.json': 'x' * (preparation.MAX_DOCUMENT + 1)}, {})
            self.assertFalse(too_large.exists())
            with self.assertRaises(preparation.ConfigurationError):
                preparation.write_bundle(Path(work) / 'bad', {'../escape': {}}, {})

    def test_retained_native_example_preserves_descriptor_and_denies_mutations(self):
        root = Path(__file__).resolve().parents[1] / 'examples/catalogue-identity'
        manifest = json.loads((root / 'manifest.json').read_text())
        for name, digest in manifest['files'].items():
            self.assertEqual(hashlib.sha256((root / name).read_bytes()).hexdigest(), digest)
        request = json.loads((root / 'ecspect-request.json').read_text())
        report = json.loads((root / 'ecspect-selection.json').read_text())
        preparation.check_report(report, request)
        self.assertEqual(report['descriptor']['profile'], request['profile'])
        self.assertEqual(report['schema_id'],
                         '00eba5a8559dde90e7c1265c3d4245cf415560653786ae09616f134b3ac832b7')
        deployment = json.loads((root / 'deployment.json').read_text())
        self.assertFalse(deployment['mutations_enabled'])
        self.assertFalse(deployment['grants_created'])
        self.assertEqual(deployment['ecspect_schema_id'], report['schema_id'])
        routes = json.loads((root / 'gnap-routes.json').read_text())
        self.assertEqual([(r['method'], r['path']) for r in routes],
                         [('GET', '/v1/namespaces/team1/tables/identity')])


if __name__ == '__main__':
    unittest.main()
