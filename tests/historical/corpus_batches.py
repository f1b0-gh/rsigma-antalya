"""Prepare byte-preserving NDJSON requests within the qualification disk budget."""
from contextlib import contextmanager
import hashlib
from itertools import chain, islice
import shutil
import time


@contextmanager
def input_batches(dataset, destination, manifest, rows_per_batch, disk_budget, minimum_free, report, *, deadline=None):
    if type(rows_per_batch) is not int or rows_per_batch < 0:
        raise ValueError('Insertion request rows must be a non-negative integer')
    if rows_per_batch == 0:
        yield dataset, ['events.ndjson'], 0
        return
    if manifest['rows'] > rows_per_batch * 1000:
        raise ValueError('At most 1000 insertion requests are admitted; increase the batch size')

    source_path = dataset / 'events.ndjson'
    source_bytes = source_path.stat().st_size
    if source_bytes >= disk_budget or shutil.disk_usage(destination.parent).free < source_bytes + minimum_free:
        raise OSError('Insufficient disk budget or free space for insertion batches')
    destination.mkdir()
    parts = []
    report['insertion_batches'] = parts
    copied = 0
    total_rows = 0
    digest = hashlib.sha256()
    try:
        with source_path.open('rb') as source:
            while first := source.readline():
                if len(parts) == 1000:
                    raise ValueError('At most 1000 insertion requests are admitted')
                name = f'part-{len(parts):05d}.ndjson'
                part_digest = hashlib.sha256()
                part_bytes = 0
                part_rows = 0
                with (destination / name).open('xb') as target:
                    for line in chain([first], islice(source, rows_per_batch - 1)):
                        if part_rows % 1024 == 0 and deadline is not None and time.monotonic() >= deadline:
                            raise TimeoutError('Corpus preparation exhausted the qualification deadline')
                        if copied + len(line) >= disk_budget:
                            raise OSError('Insertion batches exhausted the owned disk budget')
                        target.write(line)
                        copied += len(line)
                        digest.update(line)
                        part_digest.update(line)
                        part_bytes += len(line)
                        part_rows += 1
                total_rows += part_rows
                parts.append({'file': name, 'rows': part_rows, 'bytes': part_bytes,
                              'sha256': part_digest.hexdigest()})
                if shutil.disk_usage(destination).free < minimum_free:
                    raise OSError('Free-space admission lost while preparing insertion batches')
        if digest.hexdigest() != manifest['sha256'] or total_rows != manifest['rows']:
            raise ValueError('Insertion batches differ from the input manifest')
        report['copied_input_bytes'] = copied
        yield destination, [part['file'] for part in parts], copied
    finally:
        report['copied_input_bytes'] = copied
        if report.get('cleanup_error'):
            report['retained_batch_directory'] = str(destination)
        else:
            shutil.rmtree(destination)
