"""Are two builds of a table the same rows? One answer for every place that compares two loads.

Adding the same numbers in another order can give another last digit: a floating-point sum is not
associative, and a warehouse adds the rows in whatever order it finds them. Two loads of identical
files can therefore hold 4.639609375 and 4.6396093749999995 for one average. That is not a
difference in the data. Two numbers are the same here when they differ by no more than a rounding
of the arithmetic itself (``REL`` of their size: on 17 billion that is less than a fifth of a
cent); anything larger, and any difference in a text, a date, a whole number or an empty value,
stays a difference.
"""
from __future__ import annotations

import bisect
import math
from collections import Counter

REL = 1e-13
ABS = 1e-15


def same_number(a: float, b: float) -> bool:
    return a == b or math.isclose(a, b, rel_tol=REL, abs_tol=ABS)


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
            lo = nums[0] - max(abs(nums[0]) * REL * 2, ABS * 2)
            i = bisect.bisect_left(g, (lo,), key=lambda x: x[0][:1])
            while i < len(g) and (g[i][0][0] <= nums[0] or same_number(g[i][0][0], nums[0])):
                if all(same_number(x, y) for x, y in zip(nums, g[i][0])):
                    hit = i
                    break
                i += 1
        if hit is None:
            left_a.append(r)
        else:
            g.pop(hit)
    return left_a, [r for g in groups.values() for _n, r in g]
