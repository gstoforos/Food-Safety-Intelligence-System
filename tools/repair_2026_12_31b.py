"""Repair 2026-12-31 (b).

1. ONE MORINGA OUTBREAK, NOT TWO. The multistate Salmonella Newport
   outbreak in moringa supplements (97 ill, 26 hospitalized, 32 states)
   is published twice with Outbreak=1: FDA 2026-01-28 Art Monkey LLC (dba
   Why Not Natural) and FDA 2026-02-13 Ambrosia Brands, LLC (Rosabella).
   Both FDA pages are company announcements, so their URLs carry no
   investigation slug and each row became its own event. The Art Monkey
   row's own Notes already say it is "part of multistate Salmonella
   Newport moringa outbreak", and its 97-case count is the Ambrosia
   cluster's. Counted as two, the outbreak took ranks 7 AND 8 of the 2026
   Top 10 (operator ruling 2026-12-31: "remove it from list"). Both rows
   get the operator override [outbreak:fda:salmonella-newport-moringa-2026]
   (pipeline/_outbreak_id.py, step 2), so every report counts them as ONE
   event, and the Ambrosia row — the notice the 97 cases belong to — gets
   [outbreak-keeper], so it is the event's representative in every Top-N
   table and Art Monkey leaves the list. Both stay published.

2. DAILY-GLOBAL 2026-12-31: four recalls absent from every sheet, each
   read on the regulator's own page, queued through tools/add_manual_row.py
   (rows_2026_12_31b.json): AESAN 2026_103 (Salsafran), 2026_102 (The
   Saffron Company JJ), 2026_101 (eleven brands) — Abrus precatorius in
   pink-pepper seasonings — and SZPI 3914895, Salmonella in three batches
   of imported poultry.

Re-runnable: the tag is added once; add_manual_row skips rows already queued
or published.
"""
from __future__ import annotations

import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_31b.json"
MORINGA_TAG = "[outbreak:fda:salmonella-newport-moringa-2026]"
MORINGA_NOTE = (" [operator ruling 2026-12-31: one outbreak with the other FDA "
                "moringa Salmonella Newport recall (Art Monkey / Ambrosia), "
                "counted once]")
MORINGA_URLS = {
    "fda.gov/safety/recalls-market-withdrawals-safety-alerts/why-not-natural-"
    "houston-texas-recalling-its-why-not-natural-organic-moringa-green-"
    "superfood-because",
    "fda.gov/safety/recalls-market-withdrawals-safety-alerts/ambrosia-brands-"
    "llc-recalls-rosabella-moringa-capsules-because-possible-health-risk",
}
LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())


def tag_moringa(wb) -> int:
    n = 0
    for name in LIVE_SHEETS:
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Notes"} <= set(h):
            continue
        iu, inn = h.index("URL") + 1, h.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            if _k(ws.cell(r, iu).value) not in MORINGA_URLS:
                continue
            cur = str(ws.cell(r, inn).value or "")
            if MORINGA_TAG in cur:
                continue
            keeper = " [outbreak-keeper]" if "ambrosia" in _k(ws.cell(r, iu).value) else ""
            ws.cell(r, inn).value = (MORINGA_TAG + keeper + " " + cur + MORINGA_NOTE).strip()
            n += 1
            print(f"  {name}:{r}: moringa outbreak override set")
    return n


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    n = tag_moringa(wb)
    wb.save(XLSX)
    wb.close()
    print(f"moringa override: {n} row(s)")
    proc = subprocess.run([sys.executable, str(ROOT / "tools" / "add_manual_row.py"),
                           str(ROWS_JSON),
                           # each row read on the regulator's own page today
                           "--override-terminal"],
                          cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout[-6000:])
    sys.stderr.write(proc.stderr[-6000:])
    if proc.returncode != 0:
        raise SystemExit(f"add_manual_row exited {proc.returncode}")
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
