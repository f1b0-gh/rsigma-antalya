"""Check the runner route against the LO schemas from the dispatch lockfile."""
import json
from pathlib import Path
import subprocess
import unittest

import jsonschema
import prepare_catalogue as preparation


class CatalogueContractTests(unittest.TestCase):
    def test_exact_read_route_uses_existing_lo_contracts(self):
        spec = preparation.Selection('https://catalog.example', 'team1',
                                     'identity.events', 'team1', 'identity')
        routes, operations = preparation.routes(spec)
        # Use LO's actual maintained schemas, not a second local contract.
        manifest = Path(__file__).resolve().parents[1] / 'Cargo.toml'
        metadata = json.loads(subprocess.run(
            ['cargo', 'metadata', '--offline', '--locked', '--format-version', '1',
             '--manifest-path', str(manifest)], check=True, capture_output=True,
            text=True).stdout)
        packages = [p for p in metadata['packages'] if p['name'] == 'lo-gnap-validation']
        self.assertEqual(len(packages), 1)
        self.assertEqual(packages[0]['source'],
                         'sparse+https://git.logusoperandi.org/api/packages/ops/cargo/')
        release = packages[0]['metadata']['lo-release']
        self.assertEqual(release['repository'], 'https://github.com/f1b0-gh/gnap')
        self.assertRegex(release['revision'], r'^[0-9a-f]{40}$')
        self.assertTrue(packages[0]['version'].endswith('+lo.g' + release['revision'][:12]))
        source = Path(packages[0]['manifest_path']).parent / 'schemas/host-boundaries.schema.json'
        schema = json.loads((source.parent / 'gnap-profile.schema.json').read_text())
        schema['$defs'].update(json.loads(source.read_text())['$defs'])
        for definition, document in [('routes', routes), ('resourceOperations', operations)]:
            validator = jsonschema.Draft202012Validator(
                {'$ref': '#/$defs/' + definition, '$defs': schema['$defs']})
            validator.validate(document)
