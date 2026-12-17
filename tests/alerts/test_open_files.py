"""Brief X1, F1/F2: the service stopped answering after about 20 minutes idle, and at once after a
busy moment. Cause: every alert scan (every 30 s) opened the alert ledger once per alert on record
with ``with sqlite3.connect(...)``, which commits but does not close; on Python 3.13 such a
connection is freed only by the garbage collector, which a quiet process rarely runs. The open
files reached macOS's limit of 256, and then the server could accept no connection (pid alive,
"connection reset by peer").

These tests run with the garbage collector OFF, so a connection left to it shows as an open file."""
from __future__ import annotations

import gc
import os

from pipeline_agent.alerts.ledger import Ledger
from tests.alerts.test_alerts import MISSING, mk  # noqa: F401  (fixture)
from tests.healing.conftest import finding, unit


def open_files() -> int:
    return len(os.listdir("/dev/fd"))


def test_the_ledger_closes_every_connection_it_opens(tmp_path):
    led = Ledger(tmp_path / "alerts.db")
    led.seed([f"g{i}:1:raised" for i in range(20)])
    gc.collect()
    gc.disable()
    try:
        before = open_files()
        for i in range(300):
            led.seen(f"g{i % 20}:1:raised")
            led.claim(f"k{i}", "broke", None, "someone", "subject")
            led.finish(f"k{i}", "file", "sent")
            led.first_run()
            led.seeded_count()
        led.rows()
        assert open_files() == before
    finally:
        gc.enable()


def test_alert_scans_with_many_alerts_on_record_leave_no_file_open(toy, mk):  # noqa: F811
    a = mk()
    for day in range(14, 28):                                     # alerts on record: each scan looks at each
        p = f"2026-08-{day:02d}"
        toy.seen("toy_csv", period=p)
        toy.detect(unit("toy_csv", p, findings=[finding(MISSING, "critical", files=(f"crm/toy_{p}.csv",))]))
    assert a.deliver_pending() > 0
    gc.collect()
    gc.disable()
    try:
        before = open_files()
        for _ in range(60):                                       # 30 minutes of scans, one every 30 s
            a.deliver_pending()
        assert open_files() == before
    finally:
        gc.enable()
