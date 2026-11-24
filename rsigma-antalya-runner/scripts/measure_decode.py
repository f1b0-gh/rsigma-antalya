#!/usr/bin/env python3
"""Measure isolated client processes inside the owned Antalya fixture.

Build the measure_decode example first. Invoke this script through fixture.py;
the already-running Docker server and Cargo are outside the timed process tree.
This is a qualification harness, not a process-RSS limit or throughput benchmark.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile
import shutil


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--output-parent', type=Path, required=True)
    parser.add_argument('--matrix', action='store_true',
                        help='also measure nested/dictionary data and two slow concurrent consumers')
    args = parser.parse_args()
    parent = args.output_parent.absolute()
    if (not parent.is_dir() or parent.stat().st_uid != os.getuid()
            or any(p.is_symlink() for p in (parent, *parent.parents))):
        parser.error('output parent must be an existing owned directory without symlinks')
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        parser.error('build the executable before measurement')
    binary = args.binary.resolve()
    for name in ('ANTALYA_TEST_URL', 'ANTALYA_TEST_TOKEN'):
        if not os.environ.get(name):
            parser.error('run under the owned Antalya bearer fixture')
    work = Path(tempfile.mkdtemp(prefix='decode-memory-', dir=parent))
    print(f'Artifacts: {work}', flush=True)
    # Preserve the measured executable so a later build cannot replace evidence.
    shutil.copy2(binary, work / 'measure_decode')
    binary = work / 'measure_decode'
    with binary.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    metadata = {
        'format': 'rsigma-decode-memory-v2',
        'binary_sha256': digest,
        'engine': '26.6.8.20004.altinityantalya',
        'profile': 'dev, debug=0, incremental=false; current-thread Tokio; default TLS feature',
        'max_retained_bytes': 16 * 1024 * 1024,
        'max_batch_bytes': 4 * 1024 * 1024,
        'max_total_bytes_per_stream': 1024 * 1024 * 1024,
        'max_block_rows': 4096,
        'measurement': 'GNU time process maximum RSS in KiB; server and compilation excluded',
        'runs': [],
    }
    profiles = [(shape, workers, 2 if workers == 2 else 0)
                for shape in ('scalar', 'nested', 'dictionary')
                for workers in (1, 2)] if args.matrix else [('scalar', 1, 0)]
    # Rotate input order; each measurement starts a new client process. No
    # measured process retains a previous input or compiles Rust dependencies.
    for repeat, counts in enumerate(((0, 1000, 1000000), (1000000, 0, 1000), (1000, 1000000, 0))):
        for rows in counts:
            for shape, workers, delay in profiles:
                label = f'{repeat}-{rows}-{shape}-{workers}'
                timing = work / f'{label}.time.json'
                with (work / f'{label}.stdout').open('w') as stdout, (work / f'{label}.stderr').open('w') as stderr:
                    result = subprocess.run([
                        '/usr/bin/time', '-f',
                        '{"rss_kib":%M,"wall_seconds":%e,"user_seconds":%U,"system_seconds":%S,"exit":%x}',
                        '-o', str(timing), str(binary), str(rows), shape, str(workers), str(delay),
                    ], stdout=stdout, stderr=stderr, check=False, timeout=180)
                if result.returncode:
                    raise RuntimeError(f'measurement {label} failed; inspect retained stderr')
                measured = json.loads(timing.read_text())
                content = json.loads((work / f'{label}.stdout').read_text())
                streams = content.get('streams', [])
                if (content.get('rows') != rows or content.get('shape') != shape
                        or content.get('workers') != workers or content.get('delay_ms') != delay
                        or content.get('completion_verified') is not True or len(streams) != workers
                        or any(s.get('rows') != rows or s.get('completion_verified') is not True
                               for s in streams)):
                    raise RuntimeError(f'measurement {label} lacks exact completed output')
                metadata['runs'].append({'repeat': repeat, **measured, **content})
                (work / 'results.json').write_text(json.dumps(metadata, indent=2) + '\n')
    with binary.open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != digest:
            raise RuntimeError('binary changed during qualification')
    for rows in (0, 1000, 1000000):
        for shape, workers, delay in profiles:
            values = [r['rss_kib'] for r in metadata['runs']
                      if r['rows'] == rows and r['shape'] == shape and r['workers'] == workers]
            print(json.dumps({'rows_per_stream': rows, 'shape': shape, 'workers': workers,
                              'delay_ms': delay, 'rss_kib_min': min(values),
                              'rss_kib_median': statistics.median(values), 'rss_kib_max': max(values)}))


if __name__ == '__main__':
    main()
