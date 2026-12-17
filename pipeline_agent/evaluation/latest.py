"""The latest evaluation results on disk, with their date (brief X1, F8): read only, never written.

Detection: the newest folder of scored scenario files (`<failure type>.json`, written by the scorer;
the answer key itself is never read here). Healing: the newest `table.csv` of a healing evaluation.
Both are searched under the workspace's evaluation results folder.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
from pathlib import Path


def _when(paths) -> dt.datetime:
    return dt.datetime.fromtimestamp(max(p.stat().st_mtime for p in paths))


def detection(results: Path) -> dict | None:
    """{"at", "folder", "scenarios", "caught", "injections", "uncovered", "matched", "incidents",
    "recall", "precision", "domain_flagged", "domain_total"} of the newest scored detection run."""
    results = Path(results)
    if not results.is_dir():
        return None
    best = None
    for d in {p.parent for p in results.rglob("*.json")}:
        files = []
        for p in sorted(d.glob("*.json")):
            try:
                doc = json.loads(p.read_text())
            except (OSError, ValueError):
                continue
            if isinstance(doc, dict) and {"failure_type", "kind", "injections", "caught"} <= set(doc):
                files.append((p, doc))
        if len(files) < 3:
            continue
        at = _when([p for p, _ in files])
        if best is None or at > best[0]:
            best = (at, d, [doc for _, doc in files])
    if best is None:
        return None
    at, folder, docs = best
    de = [r for r in docs if r.get("kind") == "data_error"]
    dom = [r for r in docs if r.get("kind") != "data_error"]
    out = {"at": at, "folder": folder, "scenarios": len(docs),
           "caught": sum(int(r.get("caught") or 0) for r in de),
           "injections": sum(int(r.get("injections") or 0) for r in de),
           "uncovered": sum(int(r.get("uncovered") or 0) for r in de),
           "matched": sum(int(r.get("incidents_matched") or 0) for r in de),
           "incidents": sum(int(r.get("incidents_total") or 0) for r in de),
           "domain_total": sum(int(r.get("injections") or 0) for r in dom),
           "domain_flagged": sum(int(r.get("caught") or 0) for r in dom)}
    out["recall"] = out["caught"] / out["injections"] if out["injections"] else None
    out["precision"] = out["matched"] / out["incidents"] if out["incidents"] else None
    out["by_type"] = sorted(({"type": r["failure_type"], "injections": r.get("injections"), "caught": r.get("caught"),
                              "uncovered": r.get("uncovered"), "recall": r.get("detection_recall")} for r in de),
                            key=lambda x: x["type"])
    return out


def healing(results: Path, min_cases: int = 0) -> dict | None:
    """{"at", "folder", "cases", "correct", "incorrect", "not_detected", "note"} of the newest healing
    evaluation table (correct against the expectations refined by the two rules, where recorded)."""
    results = Path(results)
    if not results.is_dir():
        return None
    tables = [p for p in results.rglob("table.csv") if "healing" in p.parent.name or "healing" in str(p.parent.parent.name)]
    if not tables:
        return None
    def rows_of(q):
        try:
            return list(csv.DictReader(q.open(newline="")))
        except OSError:
            return []
    for p in sorted(tables, key=lambda q: q.stat().st_mtime, reverse=True):
        rows = rows_of(p)
        if rows and len(rows) >= min_cases:
            break
    else:
        return None
    key = "correct_ii" if rows and "correct_ii" in rows[0] else "correct_i"
    correct = sum(1 for r in rows if str(r.get(key) or "").lower() == "yes")
    nd = sum(1 for r in rows if "not detected" in str(r.get("outcome") or "").lower())
    note = ""
    readme = p.parent / "README.md"
    if readme.is_file():
        first = [ln.strip("# ").strip() for ln in readme.read_text(errors="replace").splitlines() if ln.strip()]
        note = " ".join(first[:2])[:300]
    return {"at": _when([p]), "folder": p.parent, "cases": len(rows), "correct": correct,
            "incorrect": len(rows) - correct - nd, "not_detected": nd, "note": note,
            "rows": [{"type": r.get("type"), "outcome": r.get("outcome"), "correct": r.get(key)} for r in rows]}


def card_html(results: Path) -> str:
    """The latest evaluation results on disk, each with its date (brief X1, F8): detection, and
    healing (the newest run, and the newest complete one when the newest is partial). "" when
    there are none. Never edits a result file."""
    from html import escape as e
    try:
        d = detection(Path(results))
        h = healing(Path(results))
        full = healing(Path(results), min_cases=10)
    except Exception:                                         # noqa: BLE001
        return ""
    if not d and not h:
        return ""
    def when(t):
        return t.strftime("%-d %b %Y, %H:%M")

    def where(folder):
        try:
            return "evaluation/results/" + str(Path(folder).resolve().relative_to(Path(results).resolve()))
        except ValueError:
            return str(folder)
    rows = []
    if d:
        rows.append(f"<tr><td>Detection</td><td>{when(d['at'])}</td><td><b>{d['caught']:,} of {d['injections']:,}</b> "
                    f"injected faults caught ({d['recall']:.1%}); {d['matched']:,} of {d['incidents']:,} incidents "
                    f"matched an injection ({d['precision']:.1%})</td><td><code>{e(where(d['folder']))}</code></td></tr>")
    for x, label in ((h, "Healing, newest run"), (full if full and h and full["folder"] != h["folder"] else None,
                                                  "Healing, newest complete run")):
        if x:
            rows.append(f"<tr><td>{label}</td><td>{when(x['at'])}</td><td><b>{x['correct']} of {x['cases']}</b> cases "
                        f"ended as expected" + (f"; {e(x['note'][:160])}" if x.get("note") and x["cases"] < 10 else "")
                        + f"</td><td><code>{e(where(x['folder']))}</code></td></tr>")
    return ("<table><tr><th>What</th><th>When</th><th>Result</th><th>Where</th></tr>" + "".join(rows) + "</table>"
            '<p class="chart-note">Read from the result files as they are on disk; the newest of each kind is shown.</p>')
