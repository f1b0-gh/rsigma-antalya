"""Stable IDs for the approved experimental exploration; no promotion implied."""
from dataclasses import dataclass
from harness import Query

TITLES = [
'Scalar contradictions','Redundant ranges','Unnecessary integer casts','Dead numeric branches',
'Schema specialization for strings','Small mixed numeric lists','Scalar all quantifiers','Negation simplification',
'Shared expressions','Optimizer settings','Extracted typed fields','Normalized strings','Explicit presence',
'Typed grouping keys','Deferred evidence','Required columns only','Early source filters','Physical sort key',
'Alternative projection','PREWHERE','Data-skipping index','Text index','Regex prefilter','Multiple text searches',
'Shared scans','Shared selections','Pre-window filtering','Simple correlation specialization','Shared window sorts',
'Chain intermediate reuse','Deferred correlation evidence','Exact preaggregation','Incremental execution',
'Read parallelism','Block and part layout','Expression compilation','Caches','Transport format',
'RSigma compilation cache','Iceberg pruning','Hot/cold branch specialization','SQL plus Rust execution']


@dataclass
class Experiment:
    id: int
    scope: str
    variants: dict
    oracle: list
    admission: dict
    identities: list
    case: object = None
    preparation: list = None
    baseline_kind: str = 'generated_rsigma'

    @property
    def title(self):
        return TITLES[self.id-1]


def catalogue():
    return [{'id': i+1, 'title': t, 'status': 'registered'} for i,t in enumerate(TITLES)]
