"""Retain exact laboratory sources with each new campaign."""
import hashlib
from pathlib import Path


def snapshot(output):
    destination=Path(output)/'sources'
    destination.mkdir(parents=True)
    hashes={}
    for source in Path(__file__).parent.iterdir():
        if source.suffix not in ('.py','.rs','.md'):continue
        data=source.read_bytes()
        (destination/source.name).write_bytes(data)
        hashes[source.name]=hashlib.sha256(data).hexdigest()
    guide = Path(__file__).resolve().parents[2] / "docs/qualification/sql-performance.md"
    if guide.is_file():
        data = guide.read_bytes()
        (destination / "README.md").write_bytes(data)
        hashes["README.md"] = hashlib.sha256(data).hexdigest()
    return hashes
