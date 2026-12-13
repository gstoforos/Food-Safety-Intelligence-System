# -*- coding: utf-8 -*-
"""Weekly outbreak verification 2026-12-13 — one recall published twice.

Scope: Recalls rows dated 2026-10-29 .. 2026-12-13 (last 45 days) plus all of
November 2026 (the most recently closed month): 506 rows. Outbreak=1 rows in
scope before and after this script: 0. November 2026 was published on
2026-12-01 with 318 recalls and 0 outbreaks; this script changes neither
number (both rows below are dated December).

OUTBREAK FLAGS: nothing flipped. Every Outbreak=0 candidate that names cases
or illness was checked against the authority page (see the run report):
none states illnesses linked to the recalled product on a page read today.

DUPLICATE (Step 4 — same Source, same firm, same pathogen, two URLs):
RappelConso fiche réf. 2026-12-0086 (E.Leclerc Océane, turkey ballotine
"Belle Époque", Listeria monocytogenes) is published twice:
  * fiche 24314 = Version 1, 08/12/2026 (Recalls row dated 2026-12-08);
  * fiche 24321 = Version 2, 09/12/2026 (Recalls row dated 2026-12-09).
Read 2026-12-13: fiche 24321 prints "Fiche réf. 2026-12-0086 • Version 2",
09/12/2026, "BALLOTINE BELLE ÉPOQUE / DE DINDE", GTIN 0207648000000, lot
"Vendu entre le 17/11/2026 et le 3/12/2026", motif "Présence Listeria
monocytogenes", no illness.

The morning fix of 2026-12-10 removed 24321 as "duplicate: … Version 2 of a
recall already PUBLISHED in Recalls under fiche 24314" and pinned that in
tests/test_morning_fix_2026_12_10.py (Version 1 keeps the first-publication
date 08/12/2026 the daily/weekly/monthly windows key on). The SAME DAY
merge_master re-promoted 24321 through the reachability exception: the
duplicate veto only matched the token duplicate_of_published_recall
(closed in this commit). This script restores the morning fix's decision:
  1. moves the 24321 row from Recalls to Rejected as
     duplicate_of_published_recall and drops it from Weekly_Review;
  2. notes on the kept 24314 row that its fiche URL, read today, serves the
     RappelConso listing (Version 1 retired) — a decision for George, no
     URL is changed.

Idempotent: a second run changes nothing and never fails because a row
already moved.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
TODAY = "2026-12-13"
BY = "outbreak check " + TODAY
TAG = "[outbreak check 2026-12-13"

KEEP = "https://rappel.conso.gouv.fr/fiche-rappel/24314/interne"
DUP = "https://rappel.conso.gouv.fr/fiche-rappel/24321/interne"

WHY = (
    "duplicate_of_published_recall — RappelConso fiche 24321 is \"Fiche réf. "
    "2026-12-0086 • Version 2\" (09/12/2026) of the recall PUBLISHED under "
    "fiche 24314 (Version 1, 08/12/2026): same E.Leclerc Océane turkey "
    "ballotine, GTIN 0207648000000, lot \"Vendu entre le 17/11/2026 et le "
    "3/12/2026\", motif \"Présence Listeria monocytogenes\" (read 2026-12-13). "
    "The morning fix removed it on 2026-12-10; merge_master re-promoted it "
    "the same day through the reachability exception because its duplicate "
    "veto did not read a plain \"duplicate:\" verdict (fixed 2026-12-13). "
    "One recall, published twice. Never re-promote.")

NOTE_KEEP = (
    TAG + ": the copy kept for fiche réf. 2026-12-0086; the Version 2 row "
    "(fiche 24321) was removed again as its duplicate. Read today, this "
    "fiche URL serves the RappelConso recall listing instead of the fiche — "
    "RappelConso has retired Version 1; the live page is Version 2 at "
    + DUP + ". URL left unchanged pending George's decision.]")


def _head(ws):
    return [c.value for c in ws[1]]


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _find(ws, url):
    head = _head(ws)
    iu = head.index("URL") + 1
    t = _key(url)
    return [r for r in range(2, ws.max_row + 1) if _key(ws.cell(r, iu).value) == t]


def _archive(arch, row, reason):
    out = []
    for h in _head(arch):
        if h in ("RejectReason", "RejectionReason"):
            out.append(reason)
        elif h == "RejectedBy":
            out.append(BY)
        elif h == "RejectedAt":
            out.append(TODAY)
        elif h == "Status":
            out.append("rejected")
        else:
            out.append(row.get(h, ""))
    arch.append(out)


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    ws, arch, wr = wb["Recalls"], wb["Rejected"], wb["Weekly_Review"]
    removed = changed = wr_changed = 0

    if not _find(ws, KEEP):
        print("  Recalls: fiche 24314 is not published — nothing removed")
    else:
        head = _head(ws)
        iby = _head(arch).index("RejectedBy") + 1
        for r in sorted(_find(ws, DUP), reverse=True):
            row = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
            if not any(str(arch.cell(a, iby).value or "") == BY
                       for a in _find(arch, DUP)):
                _archive(arch, row, "Removed from Recalls by the " + BY + " — " + WHY)
            ws.delete_rows(r, 1)
            removed += 1
            print(f"  Recalls: REMOVED row {r} {DUP}")
        for r in sorted(_find(wr, DUP), reverse=True):
            wr.delete_rows(r, 1)
            wr_changed += 1
            print(f"  Weekly_Review: dropped {DUP}")

        inn = head.index("Notes") + 1
        for r in _find(ws, KEEP):
            notes = str(ws.cell(r, inn).value or "")
            if TAG not in notes:
                ws.cell(r, inn).value = (notes + " " + NOTE_KEEP).strip()
                changed += 1
                print(f"  Recalls: noted row {r} {KEEP}")

    if removed or changed or wr_changed:
        wb.save(XLSX)
    wb.close()
    if removed or changed:
        from pipeline.merge_master import mirror_json_from_xlsx
        print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"ROWS_REMOVED={removed} ROWS_CHANGED={changed} "
          f"WEEKLY_REVIEW_CHANGED={wr_changed}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
