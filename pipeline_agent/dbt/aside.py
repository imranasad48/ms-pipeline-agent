"""Which rows the rules of a contract set aside, decided delivery by delivery (docs/dbt.md).

The rules are the ones a Python pipeline has (runtime/quarantine.py), judged by the same code on the rows as
delivered. What was decided about a delivery is kept, one record per file (``_pa_aside_files``), so a load judges the
rows that are new and no others:

    rules       the rules of the source and all they read besides its own rows (the declaration; for a rule about
                unknown keys, what the sources with the known keys hold). Another text: every delivery is judged again
    mark        what the raw rows of the delivery were made from
    rows, of_rule    how many rows the file had, and how many of them each rule took
    left_out    the numbers of the rows a rule took (``_row`` of the raw and the cleaned table)
    contents    for a rule about repeated rows: a mark of every row, in the order of the file. The next delivery's
                rows are looked up in these, not in the rows themselves

One delivery is in memory at a time. What the rules took is handed on in files: to the build engine as a table of
row numbers (the macro ``pa_aside``), to the record as lines.

A decision about an EARLIER delivery can change without its rows changing: a file of an earlier day arrives late and
holds the first copy of a repeated row, a key that was not known is known now. ``changed`` names the sources where
that happened: a table made with the earlier decisions cannot be added to and is worked out again."""
from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from .. import columns as COL
from ..runtime import quarantine as Q
from ..runtime.sources import RAW_META, UNPARSED, null_tokens, parse_file
from . import project as P

DDL = """
CREATE TABLE IF NOT EXISTS _pa_aside_files (
  pipeline_id TEXT NOT NULL, source_id TEXT NOT NULL, source_file TEXT NOT NULL, period TEXT NOT NULL, rules TEXT NOT NULL,
  mark TEXT, rows INTEGER NOT NULL, of_rule TEXT NOT NULL, left_out TEXT, contents TEXT,
  PRIMARY KEY (pipeline_id, source_id, source_file));
"""
VERSION = "1"
COLUMNS = [["source_file", "string"], ["pa_row", "int64"]]          # of the table the build engine leaves out


def _packed(numbers) -> str:
    import numpy as np
    return base64.b64encode(np.asarray(numbers, dtype="<i8").tobytes()).decode()


def _numbers(text: str | None):
    import numpy as np
    return np.frombuffer(base64.b64decode(text or ""), dtype="<i8")


def content(rec: dict) -> bytes:
    """A mark of what a row holds in every column it has a value in."""
    return hashlib.blake2b(Q.content(rec).encode(), digest_size=16).digest()


class Contents:
    """The marks of rows, file after file, and for each the first row that has the same."""

    def __init__(self):
        self.files, self.starts, self.marks, self.n = [], [], [], 0

    def add(self, rel: str, marks: bytes) -> None:
        import numpy as np
        a = np.frombuffer(marks, dtype="<u8").reshape(-1, 2)
        self.files.append(rel)
        self.starts.append(self.n)
        self.marks.append(a)
        self.n += len(a)

    def firsts(self):
        """For every row the place of the first row with its content (its own place: it is the first)."""
        import numpy as np
        if not self.n:
            return np.zeros(0, dtype="<i8")
        a = np.concatenate(self.marks)
        order = np.lexsort((a[:, 1], a[:, 0]))                  # stable: of equal rows the first comes first
        s = a[order]
        new = np.ones(len(s), dtype=bool)
        new[1:] = (s[1:] != s[:-1]).any(axis=1)
        out = np.empty(len(s), dtype="<i8")
        out[order] = order[new][np.cumsum(new) - 1]
        return out

    def place(self, at: int) -> tuple:
        """(file, row in it) of a place."""
        import bisect
        i = bisect.bisect_right(self.starts, at) - 1               # a file without a row starts where the next one does
        return self.files[i], at - self.starts[i]


class Judge:
    """The rules of one contract on the raw rows of its sources. ``at``: where files of this run go."""

    def __init__(self, pid: str, raw: dict, specs: dict, stores_raw, ready, data_root, at: Path, *, run_id: str, now: str,
                 cache=None, rewritten: bool = False):
        self.pid, self.raw, self.specs, self.rawst, self.ready = pid, raw, specs, stores_raw, ready
        self.root, self.at, self.run_id, self.now, self.cache, self.rewritten = data_root, Path(at), run_id, now, cache, rewritten
        self.tokens = null_tokens()
        self.rules = Q.rules_of(raw)
        self.decl = {str(s["id"]): s for s in raw["sources"]}
        self.where = {sid: COL.of_raw(s, COL.register(stores_raw, sid)) for sid, s in self.decl.items()}
        self.unparseable = {r["source"] for r in self.rules if r["rule"] == Q.UNPARSEABLE}

    # ------------------------------------------------------------ the rows as delivered
    def _record(self, sid: str, r: dict) -> dict:
        own, also = self.where[sid]["own"], self.where[sid]["also"]
        rec = {own.get(c, c): v for c, v in r.items() if c not in RAW_META and c != UNPARSED}
        for c, names in also.items():
            if rec.get(c) in (None, ""):
                rec[c] = next((rec[n] for n in names if rec.get(n) not in (None, "")), rec.get(c))
        return rec

    def _records(self, sid: str, rel: str, period, good: list) -> list:
        """The rows of a file as a Python pipeline reads them (the shared reader, so values have the types it
        gives), matched in order to the raw rows; the raw text when the file is not the one that was landed."""
        if not self.rewritten and good:
            try:
                f = parse_file(self.specs[sid], self.root, rel.split("#", 1)[0], period, self.tokens, self.cache)
                if f.status in ("ok", "truncated") and len(f.records) == len(good) and f.digest == good[0].get("_delivery"):
                    return [dict(r) for r in f.records]
            except Exception:                                   # noqa: BLE001  (the raw rows still say it)
                pass
        return [self._record(sid, r) for r in good]

    def _files(self, sid: str, period: str):
        """The files of one delivery with their rows."""
        path = self.at / "raw_rows.jsonl"
        got = self.rawst.period_file(sid, [period] if self.specs[sid].dated else None, path)
        by: dict = {}
        if got is not None:
            with open(path, encoding="utf-8") as fh:
                for line in fh:
                    r = json.loads(line)
                    by.setdefault((r["_source_file"], r["_period"]), []).append(r)
        path.unlink(missing_ok=True)
        for (rel, per), rows in sorted(by.items(), key=lambda kv: str(kv[0])):
            rows.sort(key=lambda r: int(r["_row"] or 0))
            good = [r for r in rows if r.get(UNPARSED) is None]
            yield SimpleNamespace(rel=rel, period=per, status="ok", records=self._records(sid, rel, per, good),
                                  raw_rows=[int(r["_row"]) for r in good],
                                  corrupt=[(int(r["_row"]), r[UNPARSED]) for r in rows if r.get(UNPARSED) is not None])

    # ------------------------------------------------------------ what is judged
    def _reads(self, sid: str) -> str:
        """The rules of a source and what they read besides its own rows, as one mark."""
        mine = [r for r in self.rules if r["source"] == sid]
        parents = sorted({p["source"] for r in mine for p in r.get("parent") or []})
        what = [VERSION, mine, self.decl[sid], [[p, self.decl.get(p), self.rawst.parts(p)] for p in parents]]
        return hashlib.sha1(json.dumps(what, sort_keys=True, default=str).encode()).hexdigest()

    def _held(self, sid: str) -> dict:
        """{file: what is on record about it}"""
        def q(con):
            if not con.execute("SELECT 1 FROM sqlite_master WHERE name='_pa_aside_files'").fetchone():
                return {}
            return {r[0]: dict(zip(("file", "period", "rules", "mark", "rows", "of_rule", "left_out", "contents"), r)) for r in con.execute(
                "SELECT source_file, period, rules, mark, rows, of_rule, left_out, contents FROM _pa_aside_files "
                "WHERE pipeline_id=? AND source_id=?", (self.pid, sid))}
        try:
            return self.ready.read(q, timeout_s=60)
        except FileNotFoundError:
            return {}

    def _keys(self, rule: dict) -> set:
        """Every value the known keys of an ``orphan`` rule have."""
        keys = set()
        for p in rule["parent"]:
            sid = p["source"]
            for period in sorted(self.rawst.parts(sid)):
                for f in self._files(sid, period):
                    keys |= {v for rec in Q.known_as(f, self.specs[sid]) if (v := rec.get(p["column"])) is not None}
        return keys

    def _judge(self, sid: str, periods: list, now: dict, reads: str, kept: list, entries) -> dict:
        """The files of these deliveries judged: {file: its record}. ``kept``: records that stay as they are."""
        rules = [(i, r) for i, r in enumerate(self.rules) if r["source"] == sid and r["rule"] != Q.UNPARSEABLE]
        again = next(((i, r) for i, r in rules if r["rule"] == "repeated"), None)
        keys = {i: self._keys(r) for i, r in rules if r["rule"] == "orphan"}
        lines_of = next((r for r in self.rules if r["source"] == sid and r["rule"] == Q.UNPARSEABLE), None)
        out, waiting = {}, []

        def entry(rule, why, f, n, original):
            entries.write(json.dumps([self.pid, self.run_id, rule["id"], rule["rule"], why, sid, f.rel, f.period, n, original,
                                      self.now], ensure_ascii=False) + "\n")
        for period in periods:
            for f in self._files(sid, period):
                picked: dict = {}                              # row -> (place of the rule, rule, reason)
                for i, r in rules:
                    if r["rule"] != "repeated":
                        for n, why in Q.picks(r, f, self.specs[sid], self.tokens, keys.get(i)).items():
                            picked.setdefault(n, (i, r, why))
                doc = {"file": f.rel, "period": period, "rules": reads, "mark": (now.get(period) or [0, ""])[1],
                       "rows": len(f.records) + (len(f.corrupt) if lines_of else 0), "contents": None}
                out[f.rel] = doc
                if lines_of:
                    for n, text in f.corrupt:
                        entry(lines_of, f"line {n} is not a parsable record", f, n, text)
                doc["taken"] = {lines_of["id"]: len(f.corrupt)} if lines_of and f.corrupt else {}
                if again is None:
                    self._settle(doc, picked, f, entry, lambda n, f=f: Q.original(f.records[n]))
                    continue
                spool = self.at / f"rows_{len(waiting)}.jsonl"
                with open(spool, "w", encoding="utf-8") as fh:
                    fh.writelines(Q.original(rec) + "\n" for rec in f.records)
                doc["contents"] = base64.b64encode(b"".join(content(rec) for rec in f.records)).decode()
                waiting.append((doc, picked, SimpleNamespace(rel=f.rel, period=f.period, raw_rows=f.raw_rows), spool))
        if again is not None:
            self._repeated(again, waiting, kept, entry)
        return out

    def _repeated(self, rule: tuple, waiting: list, kept: list, entry) -> None:
        """Every copy after the first of a row that is the same in every column, over all files of the source."""
        every, start = Contents(), {}
        order = sorted([*((k["period"], k["file"], k["contents"]) for k in kept),
                        *((d["period"], d["file"], d["contents"]) for d, *_ in waiting)])
        for _p, rel, marks in order:
            start[rel] = every.n
            every.add(rel, base64.b64decode(marks or ""))
        first = every.firsts()
        for doc, picked, f, spool in waiting:
            at = start[f.rel]
            for n in range(len(f.raw_rows)):
                if first[at + n] != at + n and (n not in picked or picked[n][0] > rule[0]):
                    rel, m = every.place(int(first[at + n]))
                    picked[n] = (*rule, "the same in every column as " + (
                        f"record {m + 1} of this file" if rel == f.rel else f"record {m + 1} of {rel}"))
            with open(spool, encoding="utf-8") as fh:
                text = {n: line.rstrip("\n") for n, line in enumerate(fh) if n in picked}
            spool.unlink()
            self._settle(doc, picked, f, entry, text.get)

    @staticmethod
    def _settle(doc, picked, f, entry, original) -> None:
        for n in sorted(picked):
            _i, r, why = picked[n]
            entry(r, why, f, n, original(n))
            doc["taken"][r["id"]] = doc["taken"].get(r["id"], 0) + 1
        doc["of_rule"] = json.dumps(doc.pop("taken"), sort_keys=True)
        doc["left_out"] = _packed([f.raw_rows[n] for n in sorted(picked)])

    def run(self) -> dict:
        """Judge what has to be judged and write what follows from it. Gives {"files": [what is on record about each
        file now], "changed": {source: why earlier decisions are others now}, "judged": {source: rows}, "delete":
        statements, "sources": the ones a table of row numbers was written for}."""
        self.at.mkdir(parents=True, exist_ok=True)
        ruled = sorted(set(P.setaside_sources(self.raw)) | self.unparseable)
        out = {"files": [], "changed": {}, "judged": {}, "delete": [], "sources": [], "contained": sorted(self.unparseable)}
        out["delete"] += [[f"DELETE FROM {t} WHERE pipeline_id=? AND source_id NOT IN ({','.join('?' * len(ruled)) or 'NULL'})",
                           [self.pid, *ruled]] for t in ("_pa_aside_files", "_pa_quarantine")] if ruled else [
                          [f"DELETE FROM {t} WHERE pipeline_id=?", [self.pid]] for t in ("_pa_aside_files", "_pa_quarantine")]
        with open(self.at / "entries.jsonl", "w", encoding="utf-8") as entries, open(self.at / "files.jsonl", "w") as records:
            for sid in ruled:
                now, reads, held = self.rawst.parts(sid), self._reads(sid), self._held(sid)
                stays = {k: v for k, v in held.items() if v["rules"] == reads and v["period"] in now
                         and v["mark"] == now[v["period"]][1]}
                come = sorted(set(now) - {v["period"] for v in stays.values()})
                lost = sorted({v["period"] for v in held.values()} - {v["period"] for v in stays.values()})
                again = any(r["rule"] == "repeated" and r["source"] == sid for r in self.rules)
                if any(v["rules"] != reads for v in held.values()) or again and (
                        lost or come and stays and come[0] < max(v["period"] for v in stays.values())):
                    come, stays = sorted(now), {}              # what was decided may be another thing now: all of it again
                got = self._judge(sid, come, now, reads, list(stays.values()), entries)
                for doc in got.values():
                    records.write(json.dumps([self.pid, sid, doc["file"], doc["period"], reads, doc["mark"], doc["rows"], doc["of_rule"],
                                              doc["left_out"], doc["contents"]], ensure_ascii=False) + "\n")
                differ = [k for k, v in held.items() if k in got and v["left_out"] != got[k]["left_out"]
                          and v["mark"] == got[k]["mark"]]
                if differ:
                    out["changed"][sid] = (f"the rules set other rows of earlier deliveries of {sid} aside than before "
                                           f"(e.g. of {sorted(differ)[0]})")
                out["judged"][sid] = sum(d["rows"] for d in got.values())
                if not stays:
                    out["delete"] += [[f"DELETE FROM {t} WHERE pipeline_id=? AND source_id=?", [self.pid, sid]]
                                      for t in ("_pa_aside_files", "_pa_quarantine")]
                else:
                    out["delete"] += [[f"DELETE FROM {t} WHERE pipeline_id=? AND source_id=? AND ifnull(period,'')=?",
                                       [[self.pid, sid, p] for p in sorted({*come, *lost})], "many"]
                                      for t in ("_pa_aside_files", "_pa_quarantine")]
                files = [*stays.values(), *got.values()]
                out["files"] += [{"source_id": sid, "file": d["file"], "period": d["period"], "rows": d["rows"],
                                  "of_rule": json.loads(d["of_rule"])} for d in files]
                if sid in P.setaside_sources(self.raw):
                    out["sources"].append(sid)
                    with open(self.at / f"left_{sid}.jsonl", "w", encoding="utf-8") as fh:
                        for d in files:
                            fh.writelines(json.dumps({"source_file": d["file"], "pa_row": int(n)}, ensure_ascii=False) + "\n"
                                          for n in _numbers(d["left_out"]))
        out["left"] = {sid: sum(sum(n for k, n in d["of_rule"].items() if k in self._ids(sid)) for d in out["files"]
                                if d["source_id"] == sid) for sid in out["sources"]}
        (self.at / "aside.json").write_text(json.dumps(out))
        return out

    def _ids(self, sid: str) -> set:
        return {r["id"] for r in self.rules if r["source"] == sid and r["rule"] != Q.UNPARSEABLE}


def read(at: Path) -> dict | None:
    try:
        return json.loads((Path(at) / "aside.json").read_text())
    except (OSError, ValueError):
        return None


def record(pid: str, at: Path) -> list:
    """The statements that keep what was decided, written with the table it was decided for."""
    got = read(at)
    if got is None:
        return [[f"DELETE FROM {t} WHERE pipeline_id=?", [pid]] for t in ("_pa_aside_files", "_pa_quarantine")]
    return [*got["delete"],
            ["INSERT OR REPLACE INTO _pa_aside_files VALUES (?,?,?,?,?,?,?,?,?,?)", str(Path(at) / "files.jsonl"), "file"],
            ["INSERT INTO _pa_quarantine VALUES (?,?,?,?,?,?,?,?,?,?,?)", str(Path(at) / "entries.jsonl"), "file"]]
