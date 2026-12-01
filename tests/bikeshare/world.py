"""A second synthetic dataset that shares nothing with the supply-chain one: a bike-share network.

Different folders (ledger/, stations/, telemetry/YYYY/MM/DD/, audits/, reports/, ref/), different
column names, YYYYMMDD and ISO-week (GGGGWww) file names, a date in the folder path, a ';'
delimited CSV, a tab-separated irregular source, a JSON document with a nested envelope
(payload.docks, meta.count, meta.span.from/to), a per-bike telemetry series, an undated SQLite
register, references crossing pipelines, and a destination load-time column called `ingested_at`.

History: HISTORY_DAYS days from START (a Monday). TEST_DAY (the day after) is a clean Monday on which
every source, including the weekly sheet, is due. The history is CONTAMINATED: there is no clean
copy, and `pa learn` must cope (CONTAMINATION lists each bad period).

Everything is seeded: the same arguments always write the same bytes.
"""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import random
import sqlite3
from pathlib import Path

import openpyxl

CONTRACTS = Path(__file__).parents[1] / "fixtures" / "bikeshare" / "contracts"
START = dt.date(2027, 3, 1)                      # a Monday
HISTORY_DAYS = 56                                # 8 weeks: Mondays START .. START+49
TEST_DAY = START + dt.timedelta(days=HISTORY_DAYS)   # 2027-04-26, a Monday
BIKES = [f"B{i:02d}" for i in range(1, 9)]
ALWAYS_ON = BIKES[:4]                            # report every 15 minutes, all day
DOCKS = [f"DK-{100 + i}" for i in range(1, 13)]
GRADES = ["minor", "moderate", "severe"]
ISSUES = ["brake pads", "chain", "tyre", "light", "bell", "saddle"]
DUE_HOURS = {"rides": 27, "dock_feed": 25, "telemetry": 24.5, "repairs": 9}

D = lambda n: START + dt.timedelta(days=n)       # noqa: E731
# Bad periods inside the history: (source, date, what). Each is a realistic defect, < 1/4 of periods.
CONTAMINATION = [
    ("rides", D(10), "fares in cents: every fare_eur x 100"),
    ("rides", D(20), "a partial file: 3 rows instead of ~40"),
    ("telemetry", D(15), "sentinel battery_v = -1 for one bike"),
    ("dock_feed", D(30), "a typo dock id once: DK-1O5"),
    ("rides", D(40), "dock_to empty on 60% of rows"),
]


def _iso(t: dt.datetime) -> str:
    return t.isoformat(timespec="seconds")


class Bikeshare:
    def __init__(self, root: Path, contaminate: bool = True, seed: int = 7):
        self.root = Path(root)
        self.contaminate = contaminate
        self.seed = seed
        self.warehouse = self.root.parent / f"{self.root.name}_warehouse.db"

    # ------------------------------------------------------------------ build
    def build(self) -> "Bikeshare":
        self._registry()
        days = [D(n) for n in range(HISTORY_DAYS + 1)]           # history + the test day
        for day in days:
            self.write_rides(day)
            self.write_docks(day)
            self.write_telemetry(day)
            if day.weekday() == 0:
                self.write_repairs(day)
        rng = random.Random(self.seed * 31)
        day, n = START, 0
        while day <= TEST_DAY:                                   # irregular: gaps of 1..6 days
            self.write_reports(day, n)
            n += 1
            day += dt.timedelta(days=rng.randint(1, 6))
        self.write_reports(TEST_DAY, n)
        self._warehouse()
        return self

    def _rng(self, *key) -> random.Random:
        return random.Random(f"{self.seed}:" + ":".join(map(str, key)))

    def path(self, source: str, day: dt.date) -> Path:
        y, m, d = f"{day:%Y}", f"{day:%m}", f"{day:%d}"
        g, w, _ = day.isocalendar()
        return self.root / {
            "rides": f"ledger/rides_{y}{m}{d}.csv",
            "dock_feed": f"stations/dock_feed_{y}{m}{d}.json",
            "telemetry": f"telemetry/{y}/{m}/{d}/pings.jsonl",
            "repairs": f"audits/maintenance_{g}W{w:02d}.xlsx",
            "safety_reports": f"reports/incident_{y}{m}{d}.tsv",
        }[source]

    def stamp(self, source: str, day: dt.date, hours: float | None = None) -> None:
        """mtime = when the file was due (naive local time, as detection reads it)."""
        p = self.path(source, day)
        h = DUE_HOURS.get(source, 20) if hours is None else hours
        t = (dt.datetime.combine(day, dt.time.min) + dt.timedelta(hours=h)).timestamp()
        os.utime(p, (t, t))

    # ------------------------------------------------------------------ sources
    def ride_rows(self, day: dt.date) -> list:
        rng = self._rng("rides", day)
        n = rng.randint(34, 46) if day.weekday() < 5 else rng.randint(24, 32)
        t0 = dt.datetime.combine(day, dt.time(6))
        times = sorted(t0 + dt.timedelta(minutes=rng.randint(0, 16 * 60)) for _ in range(n))
        rows = []
        for i, t in enumerate(times):
            minutes = rng.randint(3, 75)
            rows.append({"ride_ref": f"R{day:%y%m%d}-{i:03d}", "bike_ref": rng.choice(BIKES),
                         "dock_from": rng.choice(DOCKS), "dock_to": rng.choice(DOCKS),
                         "started_at": _iso(t), "minutes": minutes,
                         "fare_eur": round(1.0 + minutes * 0.12 + rng.random(), 2)})
        if self.contaminate and day == D(10):
            for r in rows:
                r["fare_eur"] = round(r["fare_eur"] * 100, 2)
        if self.contaminate and day == D(20):
            rows = rows[:3]
        if self.contaminate and day == D(40):
            for k, r in enumerate(rows):
                if k % 5 < 3:
                    r["dock_to"] = ""
        return rows

    def write_rides(self, day: dt.date, rows: list | None = None, header: list | None = None) -> None:
        rows = self.ride_rows(day) if rows is None else rows
        cols = header or ["ride_ref", "bike_ref", "dock_from", "dock_to", "started_at", "minutes", "fare_eur"]
        p = self.path("rides", day)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", newline="") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(cols)
            for r in rows:
                w.writerow(list(r.values()))
        self.stamp("rides", day)

    def dock_records(self, day: dt.date) -> list:
        rng = self._rng("docks", day)
        out = []
        for hour in (6, 11, 16, 21):
            for k, dock in enumerate(DOCKS):
                cap = 12 + (k % 3) * 4
                out.append({"dock_id": dock, "capacity": cap, "free_slots": rng.randint(0, cap),
                            "observed_at": _iso(dt.datetime.combine(day, dt.time(hour, k)))})
        if self.contaminate and day == D(30):
            out[7]["dock_id"] = "DK-1O5"
        return out

    def write_docks(self, day: dt.date, records: list | None = None, count: int | None = None) -> None:
        recs = self.dock_records(day) if records is None else records
        start = dt.datetime.combine(day, dt.time.min)
        doc = {"meta": {"count": len(recs) if count is None else count,
                        "exported": _iso(start + dt.timedelta(hours=24, minutes=30)),
                        "span": {"from": _iso(start), "to": _iso(start + dt.timedelta(days=1))}},
               "payload": {"region": "north", "docks": recs}}
        p = self.path("dock_feed", day)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(doc, indent=1))
        self.stamp("dock_feed", day)

    def pings(self, day: dt.date) -> list:
        rng = self._rng("pings", day)
        rows = []
        for bike in BIKES:
            if bike in ALWAYS_ON:
                slots = range(0, 96)
            else:
                start = rng.randint(28, 36)                       # 07:00 .. 09:00
                slots = range(start, start + rng.randint(40, 48))
            volts = 40.0 + rng.random()
            for s in slots:
                volts = min(42.0, max(36.0, volts + rng.uniform(-0.08, 0.06)))
                rows.append({"ping_ref": f"{bike}-{day:%y%m%d}-{s:02d}", "bike_ref": bike,
                             "ping_time": _iso(dt.datetime.combine(day, dt.time.min)
                                               + dt.timedelta(minutes=15 * s)),
                             "battery_v": round(volts, 3), "speed_kmh": round(rng.uniform(0, 24), 1)})
        if self.contaminate and day == D(15):
            for r in rows:
                if r["bike_ref"] == "B06":
                    r["battery_v"] = -1.0
        rows.sort(key=lambda r: (r["ping_time"], r["bike_ref"]))
        return rows

    def write_telemetry(self, day: dt.date, rows: list | None = None) -> None:
        p = self.path("telemetry", day)
        p.parent.mkdir(parents=True, exist_ok=True)
        rows = self.pings(day) if rows is None else rows
        p.write_text("".join(json.dumps(r) + "\n" for r in rows))
        self.stamp("telemetry", day)

    def repair_rows(self, day: dt.date) -> list:
        rng = self._rng("repairs", day)
        return [[rng.choice(BIKES), rng.choice(ISSUES), round(rng.uniform(4, 60), 2),
                 str(day - dt.timedelta(days=rng.randint(1, 7)))] for _ in range(rng.randint(4, 8))]

    def write_repairs(self, day: dt.date, rows: list | None = None, sheet: str = "Repairs") -> None:
        p = self.path("repairs", day)
        p.parent.mkdir(parents=True, exist_ok=True)
        wb = openpyxl.Workbook()
        ws = wb.active
        ws.title = sheet
        ws.append([f"Workshop repairs, week {day.isocalendar()[1]}"])
        ws.append(["Bike Ref", "Issue", "Cost EUR", "Fixed On"])
        for r in self.repair_rows(day) if rows is None else rows:
            ws.append(r)
        wb.save(p)
        self.stamp("repairs", day)

    def write_reports(self, day: dt.date, n: int) -> None:
        rng = self._rng("reports", day)
        p = self.path("safety_reports", day)
        p.parent.mkdir(parents=True, exist_ok=True)
        with open(p, "w", newline="") as f:
            w = csv.writer(f, delimiter="\t")
            w.writerow(["report_no", "bike_ref", "grade", "remark"])
            for k in range(rng.randint(1, 3)):
                w.writerow([f"S{n:03d}-{k}", rng.choice(BIKES), rng.choice(GRADES),
                            rng.choice(["", "", "rider ok", "dock jammed"])])
        self.stamp("safety_reports", day)

    def _registry(self) -> None:
        p = self.root / "ref" / "registry.sqlite"
        p.parent.mkdir(parents=True, exist_ok=True)
        p.unlink(missing_ok=True)
        con = sqlite3.connect(p)
        con.execute("CREATE TABLE bikes (bike_ref TEXT, model TEXT, commissioned TEXT, frame_cm INTEGER)")
        con.executemany("INSERT INTO bikes VALUES (?,?,?,?)",
                        [(b, "city" if i % 2 else "cargo", f"2025-0{1 + i % 9}-15", 52 + i % 4 * 2)
                         for i, b in enumerate(BIKES)])
        con.commit()
        con.close()

    def _warehouse(self) -> None:
        self.warehouse.unlink(missing_ok=True)
        con = sqlite3.connect(self.warehouse)
        loaded = _iso(dt.datetime.combine(TEST_DAY + dt.timedelta(days=1), dt.time(4)))
        for table in ("trips", "fleet_health", "safety_log"):
            con.execute(f"CREATE TABLE {table} (id TEXT, ingested_at TEXT)")
            con.execute(f"INSERT INTO {table} VALUES ('x', ?)", (loaded,))
        con.commit()
        con.close()
