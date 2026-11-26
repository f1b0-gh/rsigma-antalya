"""Narrow admission contracts, never inferred from a Sigma rule alone."""
from harness import UnsupportedProfile


def append_only(ids, previous):
    for value in ids:
        if not isinstance(value,int) or isinstance(value,bool) or value<=previous:
            raise UnsupportedProfile('Incremental probe requires unique increasing IDs and append-once delivery')
        previous=value


def identical_overlap(hot, cold):
    known={}
    for rows in (hot,cold):
        seen=set()
        for identity,payload in rows:
            if identity in seen:
                raise UnsupportedProfile('Duplicate identity inside a source')
            seen.add(identity)
            if identity in known and known[identity]!=payload:
                raise UnsupportedProfile('Branch pushdown requires identical overlapping payloads')
            known[identity]=payload
