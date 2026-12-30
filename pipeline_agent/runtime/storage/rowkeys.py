"""What a row IS, independent of where it sits: the key of a row's content.

A period's rows are found again by their content, never by their position in a table or a copy:
re-fetching, reordering or rebuilding a copy cannot make a load keep a period's old rows or take
away another period's. The storage records, for every period it loads (or for the whole table when
it is not loaded by period), the multiset of its rows' keys (``_pa_period_rows``):

    key          the first 8 bytes of BLAKE2b over the row's canonical values as JSON (the values
                 every reader sees, storage/types.py, read under the column's stored type), as a
                 signed 64-bit integer
    keys         a period's keys, sorted, packed (8 bytes each) and compressed
    fingerprint  BLAKE2b over the sorted keys: the same rows give the same fingerprint in any order

Minus zero and zero are the same value (a returned article at a price of 0 is worth -0.0 when it is
worked out, and 0.0 when the local file gives it back), so they give the same key (brief X8).

Two rows with the same values have the same key. That is what a multiset is for: a period that
loaded two equal rows owns two of them, and taking that period out removes exactly two.

The whole-table fingerprint, and everything the warehouse checks compare, is derived from these.
"""
from __future__ import annotations

import collections
import hashlib
import json
import math
import zlib

WHOLE = ""                                     # the "period" of a table that is not loaded by period


def canon(value, local_type: str):
    """A value as the local storage keeps it under ``local_type`` (TEXT, INTEGER, REAL)."""
    if value is None:
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, float) and value == 0:
        value = 0.0                                # minus zero IS zero: some storages give it back without its sign
    t = (local_type or "").upper()
    if t == "INTEGER":
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, float) and value.is_integer():
            return int(value)
        return value
    if t == "REAL":
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        return value
    if t == "TEXT":
        if isinstance(value, bool):
            return str(int(value))
        return value if isinstance(value, str) else str(value)
    return value


def canon_row(row, types) -> tuple:
    return tuple(canon(v, t) for v, t in zip(row, types))


def key(row) -> int:
    """The key of one canonical row."""
    text = json.dumps(list(row), ensure_ascii=False, separators=(",", ":"), default=str)
    return int.from_bytes(hashlib.blake2b(text.encode("utf-8"), digest_size=8).digest(), "big", signed=True)


def keys_of(rows, types) -> list:
    return [key(canon_row(r, types)) for r in rows]


def _sorted(keys):
    """The keys as one sorted array of numbers (8 bytes each, whatever they came in)."""
    import numpy as np
    return np.sort(np.asarray(keys if hasattr(keys, "__len__") else list(keys), dtype="<i8"))


def pack(keys) -> bytes:
    return zlib.compress(_sorted(keys).tobytes(), 6)


def unpack(blob) -> list:
    return numbers(blob).tolist()


def numbers(blob):
    """The packed keys as an array."""
    import numpy as np
    return np.frombuffer(zlib.decompress(blob) if blob else b"", dtype="<i8")


def fingerprint(keys) -> str:
    """Order-independent: the same multiset of rows gives the same text."""
    return hashlib.blake2b(_sorted(keys).tobytes(), digest_size=16).hexdigest()


def together(blobs, more=()) -> tuple:
    """(how many, the fingerprint) of the rows of several parts: packed ones and arrays of new keys."""
    import numpy as np
    every = [numbers(b) for b in blobs] + [np.asarray(m, dtype="<i8") for m in more]
    data = np.sort(np.concatenate(every)) if every else np.zeros(0, dtype="<i8")
    return len(data), hashlib.blake2b(data.astype("<i8").tobytes(), digest_size=16).hexdigest()


def change(blob, out, new) -> tuple:
    """(the packed keys, how many, their fingerprint) after the keys ``out`` left and ``new`` came. The keys
    are kept as one array of numbers, not as Python objects: a table of a million rows is eight megabytes."""
    import numpy as np
    raw = zlib.decompress(blob) if blob else b""
    have = np.frombuffer(raw, dtype="<i8")
    if len(out):
        gone = np.sort(np.array(out, dtype="<i8"))
        # the i-th copy of a key takes the i-th place that key has in the sorted array
        at = np.searchsorted(have, gone) + np.arange(len(gone)) - np.searchsorted(gone, gone)
        if at.max() >= len(have) or (have[at] != gone).any():
            raise KeyError(int(len(gone)))
        keep = np.ones(len(have), dtype=bool)
        keep[at] = False
        have = have[keep]
    if len(new):
        have = np.concatenate([have, np.array(new, dtype="<i8")])
    data = np.sort(have).astype("<i8").tobytes()
    return zlib.compress(data, 6), len(data) // 8, hashlib.blake2b(data, digest_size=16).hexdigest()


def stream(rows, types):
    """The sorted keys of rows as they are read, eight bytes each."""
    import numpy as np
    return np.sort(np.fromiter((key(canon_row(r, types)) for r in rows), dtype="<i8"))


def minus(have, gone) -> tuple:
    """(what stays of the sorted array ``have`` without the keys ``gone``, how many of them it did not hold)."""
    import numpy as np
    gone = _sorted(gone)
    if not len(gone) or not len(have):
        return have, len(gone)
    at = np.searchsorted(have, gone) + np.arange(len(gone)) - np.searchsorted(gone, gone)      # as in ``change``
    there = at < len(have)
    there[there] = have[at[there]] == gone[there]
    keep = np.ones(len(have), dtype=bool)
    keep[at[there]] = False
    return have[keep], int(len(gone) - there.sum())


def take(have: dict, wanted) -> list:
    """Take the keys ``wanted`` (a multiset) out of ``have`` ({key: [positions]}) and return their
    positions; ``KeyError`` naming how many were not there when the table does not hold them all."""
    out, missing = [], 0
    for k, n in collections.Counter(wanted).items():
        got = have.get(k) or []
        if len(got) < n:
            missing += n - len(got)
            continue
        out.extend(got[:n])
        have[k] = got[n:]
    if missing:
        raise KeyError(missing)
    return out


def index(rows_with_pos, types) -> dict:
    """{key: [position, ...]} of (position, *values) rows."""
    out: dict = {}
    for r in rows_with_pos:
        out.setdefault(key(canon_row(r[1:], types)), []).append(r[0])
    return out
