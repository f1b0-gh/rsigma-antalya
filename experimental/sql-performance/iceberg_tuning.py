"""Bounded, explicit physical profiles for the matched Iceberg fixture."""
from dataclasses import dataclass, asdict
import re


@dataclass(frozen=True)
class Layout:
    name: str = 'baseline'
    files: int = 16
    row_group_size: int = 8192
    compression: str = 'zstd'
    dictionary: bool = True
    order: str = 'id'
    page_bytes: int = 1024*1024

    def __post_init__(self):
        if not re.fullmatch(r'[a-z][a-z0-9_]{0,40}', self.name):
            raise ValueError('Unsafe layout name')
        for value, maximum in ((self.files, 64), (self.row_group_size, 1_000_000),
                               (self.page_bytes, 8*1024*1024)):
            if type(value) is not int or not 1 <= value <= maximum:
                raise ValueError('Layout size outside bounded experiment')
        if self.compression not in ('zstd', 'snappy', 'lz4', 'none'):
            raise ValueError('Unsupported fixture codec')
        if type(self.dictionary) is not bool or self.order not in ('id', 'time'):
            raise ValueError('Unsupported encoding/order')

    def record(self):
        return asdict(self)


def fixture_ids(size, part, profile):
    if type(size) is not int or not 1 <= size <= 1_000_000:
        raise ValueError('Fixture size outside bounded experiment')
    count = min(size, profile.files)
    if type(part) is not int or not 0 <= part < count:
        raise ValueError('Fixture part outside layout')
    start, end = part*size//count, (part+1)*size//count
    if profile.order == 'id':
        return range(start, end)
    result, offset = [], 0
    for residue in range(8):
        length = len(range(residue, size, 8))
        lo, hi = max(start-offset, 0), min(end-offset, length)
        if lo < hi:
            result.extend(range(residue+lo*8, residue+hi*8, 8))
        offset += length
    return result


READER_LIMITS = {
    'optimize_move_to_prewhere': (0, 1),
    'input_format_parquet_max_block_size': (1, 1048576),
    'input_format_parquet_enable_row_group_prefetch': (0, 1),
    'input_format_parquet_use_offset_index': (0, 1),
    'input_format_parquet_filter_push_down': (0, 1),
    'input_format_parquet_bloom_filter_push_down': (0, 1),
    'input_format_parquet_preserve_order': (0, 1),
    'input_format_parquet_page_filter_push_down': (0, 1),
    'input_format_parquet_footer_read_size': (0, 8*1024*1024),
    'input_format_parquet_memory_low_watermark': (0, 256*1024*1024),
    'input_format_parquet_memory_high_watermark': (1024*1024, 512*1024*1024),
    'input_format_parallel_parsing': (0, 1),
    'max_parsing_threads': (1, 2),
    'remote_read_min_bytes_for_seek': (0, 8*1024*1024),
    'remote_filesystem_read_prefetch': (0, 1),
    'max_download_threads': (1, 2),
    'remote_filesystem_read_method': None,
}


def reader_settings(values):
    result = {}
    for key, value in values.items():
        if key not in READER_LIMITS or type(value) is not str:
            raise ValueError('Reader setting outside explicit allowlist')
        bounds = READER_LIMITS[key]
        if bounds is None:
            if value not in ('read', 'threadpool'):
                raise ValueError('Unsupported remote reader')
        elif not value.isascii() or not value.isdigit() or not bounds[0] <= int(value) <= bounds[1]:
            raise ValueError('Reader setting outside bounded experiment')
        result[key] = value
    return result


LAYOUTS = {
    p.name: p for p in (
        Layout(), Layout(name='files4', files=4), Layout(name='files1', files=1),
        Layout(name='files64', files=64), Layout(name='groups64k', row_group_size=65536),
        Layout(name='compact4', files=4, row_group_size=65536),
        Layout(name='compact1', files=1, row_group_size=65536),
        Layout(name='single_group', files=1, row_group_size=1_000_000),
        Layout(name='groups256k', files=4, row_group_size=262144),
        Layout(name='snappy', files=4, row_group_size=65536, compression='snappy'),
        Layout(name='plain', files=4, row_group_size=65536, dictionary=False),
        Layout(name='time', files=4, row_group_size=65536, order='time'),
        Layout(name='time256k', files=4, row_group_size=262144, order='time'),
        Layout(name='time1', files=1, row_group_size=65536, order='time'),
        Layout(name='pages16k', files=4, row_group_size=65536, page_bytes=16384),
    )
}
