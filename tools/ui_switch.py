"""Switch workspaces the way a person does, in the Chrome on this computer (brief X1, D11).

    ../.venv/bin/python tools/ui_switch.py http://localhost:8099 "Bike share scratch" <outdir> [label]

Opens Home, opens the workspace menu, presses the other workspace, follows the progress page until
Home of that workspace shows, and times it. Screenshots: the open menu, the progress page while it
runs, and the Home it ends on (1440 px wide). Prints and writes <outdir>/switch-<label>.json.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

from playwright.sync_api import sync_playwright


def main(base: str, target: str, out: Path, label: str = "") -> int:
    out.mkdir(parents=True, exist_ok=True)
    label = label or target.lower().replace(" ", "_")
    res = {"target": target, "base": base}
    with sync_playwright() as p:
        b = p.chromium.launch(channel="chrome", headless=True)
        pg = b.new_page(viewport={"width": 1440, "height": 900})
        pg.goto(base + "/", wait_until="domcontentloaded", timeout=120_000)
        res["from"] = pg.inner_text(".ws .nm").strip()
        pg.click("[data-switch]")
        pg.wait_for_selector(".side.open .pop", timeout=5_000)
        pg.screenshot(path=str(out / f"menu-{label}-1440.png"))
        btn = pg.locator(".pop button.it", has_text=target)
        if btn.count() != 1:
            res["error"] = f"the menu has {btn.count()} entries named {target!r}"
            print(json.dumps(res, indent=2))
            return 1
        t0 = time.monotonic()
        btn.click()
        pg.wait_for_url("**/switching", timeout=30_000)
        res["progress_page_after_s"] = round(time.monotonic() - t0, 1)
        shot = False
        steps_seen = set()
        end = t0 + 600
        while time.monotonic() < end:
            try:
                if pg.url.rstrip("/") == base.rstrip("/"):            # the page moved to Home by itself
                    pg.wait_for_selector(".ws .nm", timeout=120_000)
                    break
                for t in pg.locator("#steps .ln").all_inner_texts():
                    steps_seen.add(t.split("\n")[0].strip())
                if not shot and time.monotonic() - t0 > 25:
                    pg.screenshot(path=str(out / f"switching-{label}-1440.png"))
                    shot = True
                err = pg.locator("#err:not([hidden])")
                if err.count():
                    res["error"] = err.inner_text()
            except Exception:                                          # noqa: BLE001 (the page is being replaced)
                pass
            time.sleep(1)
        res["seconds"] = round(time.monotonic() - t0, 1)
        res["steps_seen"] = sorted(steps_seen)
        try:
            res["landed_on"] = pg.url
            res["now_in"] = pg.inner_text(".ws .nm").strip()
            pg.wait_for_timeout(1500)
            pg.screenshot(path=str(out / f"home-after-{label}-1440.png"))
        except Exception as ex:                                        # noqa: BLE001
            res["error"] = res.get("error") or f"no Home: {ex}"
        b.close()
    res["ok"] = res.get("now_in") == target and not res.get("error")
    (out / f"switch-{label}.json").write_text(json.dumps(res, indent=2))
    print(json.dumps(res, indent=2))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1].rstrip("/"), sys.argv[2], Path(sys.argv[3]), *(sys.argv[4:5])))
