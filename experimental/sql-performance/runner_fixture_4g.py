#!/usr/bin/env python3
"""Run a child on the owned bearer fixture at the comparison's 4 GiB / 2 CPUs.

Invoke immediately inside ../antalya-rs/scripts/fixture.py, before Iceberg setup.
Only the fixture container is restarted; no sibling files or production services
are edited. Restarting applies the normal allocator policy at the new envelope.
The parent fixture remains responsible for removing its container/network.
"""
import json
import os
import re
import subprocess
import sys
import time

IMAGE = 'altinity/clickhouse-server@sha256:aec9534624af9142abe87aab1b51ff5bcca9e74ca3b7e58fead2c1ec5e157cdf'


def validate_owned(info, name):
    if not re.fullmatch(r'antalya-rs-[0-9a-f]{12}', name):
        raise ValueError('Expected an owned Antalya bearer fixture')
    if info['Name'] != '/' + name or info['Config']['Image'] != IMAGE:
        raise ValueError('Fixture identity/image mismatch')
    if (not info['State']['Running'] or info['HostConfig']['Memory'] != 1024**3
            or info['HostConfig']['NanoCpus'] != 2_000_000_000):
        raise ValueError('Expected the unmodified 1 GiB / 2 CPU fixture')


def run(args, **kwargs):
    return subprocess.run(args, check=True, text=True, capture_output=True, timeout=120, **kwargs)


def main():
    name = os.environ['ANTALYA_TEST_CONTAINER']
    info = json.loads(run(['docker', 'inspect', name]).stdout)[0]
    validate_owned(info, name)
    # Remove the sibling qualification's fixed 800 MB ceiling. The pinned image's
    # ordinary server memory-ratio policy then applies, as in the README harness.
    config = '<clickhouse><max_server_memory_usage>0</max_server_memory_usage></clickhouse>\n'
    run(['docker', 'exec', '-i', name, 'sh', '-c',
         'cat > /etc/clickhouse-server/config.d/zz-rsigma-benchmark.xml'], input=config)
    run(['docker', 'update', '--memory', '4g', '--memory-swap', '4g', name])
    run(['docker', 'restart', name])
    for _ in range(90):
        ready = subprocess.run(['docker', 'exec', name, 'clickhouse-client', '--query',
                                'SELECT version()'], text=True, capture_output=True, timeout=10)
        if ready.returncode == 0:
            if ready.stdout.strip() != os.environ['ANTALYA_TEST_VERSION']:
                raise ValueError('Restart changed engine version')
            break
        time.sleep(1)
    else:
        raise TimeoutError('Resized fixture did not become ready')
    info = json.loads(run(['docker', 'inspect', name]).stdout)[0]
    limits = info['HostConfig']
    if (limits['Memory'], limits['MemorySwap'], limits['NanoCpus']) != (4*1024**3, 4*1024**3, 2_000_000_000):
        raise ValueError('Comparison resource limits were not applied')
    print('Owned runner benchmark fixture: 4 GiB / 2 CPUs; normal server memory policy', flush=True)
    return subprocess.run(sys.argv[1:], check=False).returncode


if __name__ == '__main__':
    sys.exit(main())
