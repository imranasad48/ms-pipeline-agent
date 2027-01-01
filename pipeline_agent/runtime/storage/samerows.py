"""Are two builds of a table the same rows? One answer for every place that compares two loads.

Adding the same numbers in another order can give another last digit: a floating-point sum is not
associative, and a warehouse adds the rows in whatever order it finds them. Two loads of identical
files can therefore hold 4.639609375 and 4.6396093749999995 for one average. That is not a
difference in the data. Two numbers are the same here when they differ by no more than a rounding
of the arithmetic itself; anything larger, and any difference in a text, a date, a whole number or
an empty value, stays a difference.

How large that rounding is depends on how many numbers were added: one in 10 to the 13th (``REL``) for
a few thousand, more for a million, and more again where one sum is taken from another. A number that
came out of such a sum shows it: it is no short decimal (1,015.0999999999997). Where one of the two is
such a number, twelve digits have to agree (``SUMMED``). Where both are written in fifteen digits or
fewer, as an amount is, they are exact, and a cent on 17 billion is a cent.
"""
from __future__ import annotations

import bisect
import hashlib
import math
from collections import Counter

REL = 1e-13
SUMMED = 1e-12
ABS = 1e-15


def same_number(a: float, b: float) -> bool:
    return a == b or math.isclose(a, b, rel_tol=REL, abs_tol=ABS) or (
        math.isclose(a, b, rel_tol=SUMMED) and not (_short(a) and _short(b)))


def _short(x: float) -> bool:
    """Is it exactly what its first fifteen digits say?"""
    return float(f"{x:.15g}") == x


def _split(row) -> tuple:
    """(what must be exactly equal, the floating-point numbers of the row)."""
    exact, nums = [], []
    for v in row:
        if isinstance(v, float) and math.isfinite(v):
            nums.append(v)
            exact.append(float)                     # a number stands here: an empty value does not equal it
        else:
            exact.append((type(v).__name__, repr(v)))
    return tuple(exact), tuple(nums)


def unmatched(a, b) -> tuple[list, list]:
    """(rows of ``a`` without a counterpart in ``b``, rows of ``b`` without one in ``a``), as
    multisets: each row is the counterpart of at most one other."""
    ca, cb = Counter(map(tuple, a)), Counter(map(tuple, b))
    only_a, only_b = list((ca - cb).elements()), list((cb - ca).elements())
    if not only_a or not only_b:
        return only_a, only_b
    groups: dict = {}
    for r in only_b:
        exact, nums = _split(r)
        groups.setdefault(exact, []).append((nums, r))
    for g in groups.values():
        g.sort(key=lambda x: x[0])
    left_a = []
    for r in only_a:
        exact, nums = _split(r)
        g = groups.get(exact) if nums else None
        hit = None
        if g:
            near = max(abs(nums[0]) * SUMMED * 2, ABS * 2)
            lo = nums[0] - near
            i = bisect.bisect_left(g, (lo,), key=lambda x: x[0][:1])
            while i < len(g) and g[i][0][0] <= nums[0] + near:
                if all(same_number(x, y) for x, y in zip(nums, g[i][0])):
                    hit = i
                    break
                i += 1
        if hit is None:
            left_a.append(r)
        else:
            g.pop(hit)
    return left_a, [r for g in groups.values() for _n, r in g]


# ------------------------------------------------------------------ tables of any size
AT_ONCE = 100_000                             # rows without an equal that are held against each other in one go


def _plain(v):
    """One form for values Python calls equal (1, 1.0 and True), so that equal rows have one mark."""
    if isinstance(v, bool):
        return int(v)
    if isinstance(v, float) and v.is_integer() and abs(v) < 2 ** 53:
        return int(v)
    return v


def mark(row) -> int:
    return int.from_bytes(hashlib.blake2b(repr([_plain(v) for v in row]).encode(), digest_size=8).digest(), "big", signed=True)


def _place(row, of: int) -> int:
    """Which part a row belongs to: by what must be exactly equal, so two rows that are the same are in one part
    (the values of a column have one type within a table)."""
    return hash(tuple(None if isinstance(v, float) else v for v in row)) % of if of > 1 else 0


def _excess(a, b):
    """{mark: how many more rows ``a`` has of it} from two sorted arrays of marks."""
    import numpy as np
    ka, na = np.unique(a, return_counts=True)
    kb, nb = np.unique(b, return_counts=True)
    if len(kb):
        at = np.minimum(np.searchsorted(kb, ka), len(kb) - 1)
        na = na - np.where(kb[at] == ka, nb[at], 0)
    more = na > 0
    return dict(zip(ka[more].tolist(), na[more].tolist()))


def differences(a, b, each=None) -> dict:
    """``unmatched`` for tables of any size. ``a`` and ``b``: functions that call what they are given with the rows,
    one by one, and may be called again (``Storage.each``). A row is held as eight bytes; only rows without an equal
    are held as rows, ``AT_ONCE`` at a time, for the comparison that forgives a rounding. ``each(only a, only b)``
    is given them part by part. Gives {"a": rows, "b": rows, "only_a": how many, "only_b": how many}."""
    import numpy as np
    ka, kb = (np.sort(side(lambda rows: np.fromiter((mark(r) for r in rows), dtype="<i8"))) for side in (a, b))
    more_a, more_b = _excess(ka, kb), _excess(kb, ka)
    out = {"a": len(ka), "b": len(kb), "only_a": 0, "only_b": 0}
    del ka, kb
    many = sum(more_a.values()) + sum(more_b.values())
    parts = max(1, -(-many // AT_ONCE))

    def of(side, more, part):
        if not more:
            return []

        def take(rows):
            left, got = dict(more), []
            for r in rows:
                k = mark(r)
                if left.get(k) and _place(r, parts) == part:
                    left[k] -= 1
                    got.append(tuple(r))
            return got
        return side(take)
    for part in range(parts if many else 0):
        only_a, only_b = unmatched(of(a, more_a, part), of(b, more_b, part))
        out["only_a"] += len(only_a)
        out["only_b"] += len(only_b)
        if each:
            each(only_a, only_b)
    return out
