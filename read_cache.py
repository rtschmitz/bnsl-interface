"""In-process cache for expensive reads, invalidated when a database changes.

Python's sqlite3 module releases and re-acquires the GIL for every row it
steps through. A request that reads thousands of rows (the roster list reads
~11,000) therefore slows to a crawl whenever another request is running Python
code at the same time: a 75 ms read took ~1.4 s with one busy neighbour, and
ten concurrent roster requests took ~10 s. Caching those reads means each
request only filters rows already in memory.

A cache entry is keyed by its inputs and is valid while the database files it
was built from are unchanged: same modification time, size, and SQLite file
change counter (bytes 24-27 of the header, incremented on every commit in the
rollback-journal mode these databases use).
"""
from __future__ import annotations

from collections import OrderedDict
import os
import threading
from typing import Any, Callable, Hashable, Iterable

_lock = threading.Lock()
_entries: "OrderedDict[Hashable, tuple[tuple, Any]]" = OrderedDict()
MAX_ENTRIES = 24


def db_signature(paths: Iterable[str | os.PathLike]) -> tuple:
    sig = []
    for path in paths:
        try:
            st = os.stat(path)
            with open(path, "rb") as f:
                f.seek(24)
                counter = f.read(4)
        except OSError:
            sig.append((str(path), None))
            continue
        sig.append((str(path), st.st_mtime_ns, st.st_size, counter))
    return tuple(sig)


def cached(key: Hashable, paths: Iterable[str | os.PathLike], build: Callable[[], Any]) -> Any:
    """Return build()'s result, rebuilding only if the databases at `paths` changed.

    The signature is taken before building, so a write that lands during the
    build is picked up by the next call.
    """
    paths = list(paths)
    sig = db_signature(paths)
    with _lock:
        hit = _entries.get(key)
        if hit is not None and hit[0] == sig:
            _entries.move_to_end(key)
            return hit[1]
    value = build()
    with _lock:
        _entries[key] = (sig, value)
        _entries.move_to_end(key)
        while len(_entries) > MAX_ENTRIES:
            _entries.popitem(last=False)
    return value


def clear() -> None:
    with _lock:
        _entries.clear()
