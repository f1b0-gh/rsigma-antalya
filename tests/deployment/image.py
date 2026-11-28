#!/usr/bin/env python3
"""Package an explicitly supplied, trusted Linux binary and its shared libraries."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def digest(path):
    with path.open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def build(binary, output, tag):
    binary = binary.resolve(strict=True)
    output.mkdir(parents=True, exist_ok=False)
    root = output / 'rootfs'
    target = root / 'usr/local/bin/rsigma'
    target.parent.mkdir(parents=True)
    shutil.copy2(binary, target)
    # ldd is only appropriate for the explicitly trusted build supplied by the operator.
    result = subprocess.run(['ldd', str(binary)], check=True, capture_output=True, text=True)
    libraries = set(re.findall(r'(/[^\s()]+)', result.stdout))
    if 'not found' in result.stdout or not libraries:
        raise RuntimeError('Expected a Linux dynamic binary with all libraries resolved')
    inputs = {str(binary): digest(binary)}
    for library in sorted(libraries):
        source = Path(library)
        destination = root / source.relative_to('/')
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        inputs[library] = digest(source)
    (root / 'tmp').mkdir(mode=0o1777)
    shutil.copy2(ROOT / 'deploy/daemon/Dockerfile', output / 'Dockerfile')
    subprocess.run(['docker', 'build', '--network=none', '-t', tag, str(output)], check=True)
    identity = subprocess.check_output(['docker', 'image', 'inspect', tag, '--format', '{{.Id}}'], text=True).strip()
    manifest = {'image': identity, 'tag': tag, 'inputs_sha256': inputs,
                'features': subprocess.check_output([str(binary), '--features'], text=True).strip(),
                'scope': 'local binary packaging; source build provenance must be retained separately'}
    (output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return identity


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--tag', required=True)
    args = parser.parse_args()
    build(args.binary, args.output, args.tag)
