"""Is a data root identical to the clean testbed? (brief X1, Stage 6: after a demo injection is restored)

    ../.venv/bin/python tools/data_root_check.py <data root> <clean testbed> [--skip 'error_manifest.*']

Reads only. Compares every file under both folders: path, size, modification time (to the
nanosecond) and SHA-256 of the content. Files matching --skip (the workspace's restricted files,
which nothing but the evaluation scorer may read) are neither opened nor compared. Prints the
differences and exits 1 when there are any.
"""
from __future__ import annotations

import argparse
import fnmatch
import hashlib
import sys
from pathlib import Path


def listing(root: Path, skip: list) -> dict:
    out = {}
    for p in sorted(root.rglob("*")):
        if not p.is_file() or any(fnmatch.fnmatch(p.name, g) for g in skip):
            continue
        h = hashlib.sha256()
        with open(p, "rb") as f:
            for chunk in iter(lambda: f.read(1 << 20), b""):
                h.update(chunk)
        st = p.stat()
        out[str(p.relative_to(root))] = (st.st_size, st.st_mtime_ns, h.hexdigest())
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("root", type=Path)
    ap.add_argument("clean", type=Path)
    ap.add_argument("--skip", action="append", default=[])
    a = ap.parse_args()
    skip = a.skip or ["error_manifest.*"]
    x, y = listing(a.root, skip), listing(a.clean, skip)
    diff = [f"only in the data root: {k}" for k in sorted(set(x) - set(y))]
    diff += [f"only in the testbed:  {k}" for k in sorted(set(y) - set(x))]
    for k in sorted(set(x) & set(y)):
        (s1, m1, h1), (s2, m2, h2) = x[k], y[k]
        what = [w for w, bad in (("size", s1 != s2), ("content", h1 != h2)) if bad]
        if m1 != m2:                                     # a copy keeps the second, not always the nanoseconds
            what.append("time" if abs(m1 - m2) >= 1_000_000_000 else "time, by less than a second")
        if what:
            diff.append(f"differs ({', '.join(what)}): {k}")
    print(f"{len(x)} files in {a.root}; {len(y)} in {a.clean} (skipped: {', '.join(skip)})")
    if diff:
        print(f"{len(diff)} difference(s):")
        print("\n".join("  " + d for d in diff[:60]))
        return 1
    print("identical: every file has the same path, size, time and content")
    return 0


if __name__ == "__main__":
    sys.exit(main())
