"""The parse cache: a source file's parsed content, kept by what the file holds.

Parsing is the expensive part of reading a source, and almost every file a run lists is one an
earlier run already parsed. The extract phase therefore keeps what the shared reader returned for
a file (status, columns, records, the lines it could not parse) under a key made of

  * the file's content fingerprint (sha1 of its bytes), and
  * everything that decides how those bytes are parsed: the source's format, reader options,
    sheet, table and declared schema, the null tokens, and the reader's own code.

A file whose bytes are unchanged is never parsed again, wherever it lies and whatever it is called;
a changed file, a changed reader option or a changed reader has another key and is parsed. The
cache holds the reader's result BEFORE quarantine rules and counterfactual rewrites, which are
applied to a fresh copy on every run, so a cached entry is never altered by a run. It changes no
result: an entry that cannot be loaded is a miss.

One file per entry under ``<folder>/<settings key>/<content digest>.pkl``, written to a temporary
name and renamed, so concurrent runs can share the folder. Entries unused for ``keep_days`` are
removed by ``prune`` (their time of last use is the file's modification time).
"""
from __future__ import annotations

import hashlib
import json
import os
import pickle
import time
from pathlib import Path

FIELDS = ("status", "detail", "rows", "size", "columns", "records", "corrupt", "rows_as_read")
KEEP_DAYS = 30
_READER_VERSION: str | None = None


def reader_version() -> str:
    """A fingerprint of the shared reader's code: a changed reader parses again."""
    global _READER_VERSION
    if _READER_VERSION is None:
        from ..detection import readers
        _READER_VERSION = hashlib.sha1(Path(readers.__file__).read_bytes()).hexdigest()[:16]
    return _READER_VERSION


def settings_key(spec, tokens) -> str:
    """Everything except the bytes that decides what the reader returns for a file of this source."""
    doc = {"format": spec.format, "reader": spec.reader or {}, "sheet": getattr(spec, "sheet", None),
           "table": getattr(spec, "table", None), "schema": list((spec.expected_schema or {}).items()),
           "tokens": sorted(tokens or ()), "reader_code": reader_version()}
    if kept := getattr(spec, "read_as_values", None):
        doc["kept"] = {c: sorted(v) for c, v in kept.items()}
    return hashlib.sha1(json.dumps(doc, sort_keys=True, default=str).encode()).hexdigest()[:20]


def file_digest(path: Path) -> str:
    h = hashlib.sha1()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class ParseCache:
    def __init__(self, folder: Path):
        self.folder = Path(folder)
        self.hits = self.misses = 0

    def _path(self, skey: str, digest: str) -> Path:
        return self.folder / skey / f"{digest}.pkl"

    def get(self, skey: str, digest: str) -> dict | None:
        p = self._path(skey, digest)
        try:
            with open(p, "rb") as fh:
                entry = pickle.load(fh)
            if not isinstance(entry, dict) or set(FIELDS) - set(entry):
                raise ValueError("not a cache entry")
        except FileNotFoundError:
            self.misses += 1
            return None
        except Exception:                                   # noqa: BLE001  (a damaged entry is a miss)
            self.misses += 1
            try:
                p.unlink()
            except OSError:
                pass
            return None
        self.hits += 1
        try:
            os.utime(p, None)                               # last use, for prune
        except OSError:
            pass
        return entry

    def put(self, skey: str, digest: str, entry: dict) -> None:
        p = self._path(skey, digest)
        try:
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp = p.with_name(f".{p.name}.{os.getpid()}.{time.monotonic_ns()}.tmp")
            with open(tmp, "wb") as fh:
                pickle.dump({k: entry[k] for k in FIELDS}, fh, protocol=pickle.HIGHEST_PROTOCOL)
            os.replace(tmp, p)
        except OSError:                                     # a cache that cannot be written is no cache
            pass

    def prune(self, keep_days: float = KEEP_DAYS, every_hours: float = 24) -> int:
        """Remove entries unused for ``keep_days``; at most once per ``every_hours``."""
        mark = self.folder / ".pruned"
        now = time.time()
        try:
            if now - mark.stat().st_mtime < every_hours * 3600:
                return 0
        except OSError:
            pass
        n = 0
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            mark.touch()
            for p in self.folder.glob("*/*"):
                try:
                    if now - p.stat().st_mtime > keep_days * 86400:
                        p.unlink()
                        n += 1
                except OSError:
                    pass
        except OSError:
            pass
        return n
