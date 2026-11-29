# -*- coding: utf-8 -*-
"""Weekly outbreak verification 2026-11-29 — three false outbreak flags.

Scope: Recalls rows dated 2026-10-01 .. 2026-11-29 (last 45 days, from
2026-10-15, plus all of October 2026, the most recently closed month).
695 rows; 7 carried Outbreak=1 before this script, 4 after.

KEPT (CONFIRMED on authority pages):
  * FDA, 2026-10-19, Little Wicomico oysters — FDA safety alert, Current
    Update October 30, 2026, read 2026-11-29: "are part of a cluster of 28
    Salmonella Telelkebir illnesses being investigated by CDC, FDA".
  * AGES (AT), 2026-10-16, Sicilian cocktail tomatoes — AGES warning read
    2026-11-29: "Seit Ende Juli 2026 wurden in Österreich 29 Fälle von
    Salmonella Strathcona erfasst"; "Sieben Personen (24 %) mussten
    hospitalisiert werden."
  * FSA (UK), 2026-10-10, Yasensvit eggs and BLV (CH), 2026-10-07, Le
    Grand'Joie terrine — authority pages refused automated reads today
    (FSA client_error; RecallSwiss is a JS shell). Both were confirmed on
    authority pages by the 2026-11-15 pass (FSA news release: "linked to 36
    cases"; Canton du Valais: "Deux cas de botulisme"). Not flipped on an
    unread page.

DE-FLAGGED (NOT AN OUTBREAK — the regulator's own page says no illness):
1. MPI (NZ), 2026-11-27, Nestlé Alfamino Junior 1+ Years, cereulide. MPI
   recall page read 2026-11-29: "There have been no reports of associated
   illness". The flag came from the DDGS gap-finder extract (Reason
   "Cereulide — outbreak" on the archived media-release copy). The row's
   Reason already carries MPI's wording; only the flag changes.
2. MPI (NZ), 2026-10-02, Tip Top Jelly Tip 6-pack, Bacillus cereus. MPI
   media release read 2026-11-29: "New Zealand Food Safety has not received
   any notifications of associated illness." Published 2026-11-27 (after
   the October report of 2026-11-19), so it raised the register's October
   outbreak count 4 -> 5 without being in the report; this returns it to 4.

REMOVED (stale notice, re-surfaced by a news link):
3. USDA FSIS, dated 2026-11-23, Wolverine Packing Co., ground beef, E. coli
   O157:H7, Outbreak=1, URL ...wolverine-packing-co--recalls-ground-beef-
   products-due-possible-e--coli-o157h7?ref=foodsafetynews.com. The FSIS
   page read 2026-11-29 is dated "WASHINGTON, Nov. 20, 2024" (~167,277 lb;
   15 case-patients in Minnesota, onsets Nov. 2-10, 2024). The row's own
   Reason prints "Recall ID 031-2024". It is a two-year-old recall whose
   Date 2026-11-23 was never printed by FSIS: a 2026 outbreak that did not
   happen. The register starts 2026-01-02, so there is no 2024 row to keep.

The same URL is dropped from Weekly_Review (the Sunday review list, not an
archive); the two de-flagged rows are de-flagged there too. Archives are
append-only: one Rejected row for the removal, nothing deleted there.
Idempotent: a second run changes nothing.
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
TODAY = "2026-11-29"
BY = "outbreak check " + TODAY

DEFLAG = [
    {
        "url": ("https://www.mpi.govt.nz/food-safety-home/food-recalls-and-"
                "complaints/recalled-food-products/nestle-brand-alfamino-"
                "junior-1-years-recalled-due-to-the-presence-of-cereulide"),
        "note": ("[outbreak check 2026-11-29: Outbreak 1->0 — NOT AN OUTBREAK. "
                 "MPI recall page read today: \"There have been no reports of "
                 "associated illness\"; the media release adds \"Fortunately, "
                 "there have been no reports of associated illness\". The flag "
                 "came from the gap-finder extract, not the regulator.]"),
    },
    {
        "url": ("https://www.mpi.govt.nz/news/media-releases/tip-top-6-pack-"
                "jelly-tip-ice-creams-recalled-due-to-possible-presence-of-"
                "bacteria"),
        "note": ("[outbreak check 2026-11-29: Outbreak 1->0 — NOT AN OUTBREAK. "
                 "MPI media release (Date: 02 October 2026) read today: \"New "
                 "Zealand Food Safety has not received any notifications of "
                 "associated illness.\" \"can cause severe gastrointestinal "
                 "illness\" is generic hazard text, not a case.]"),
    },
]

REMOVE = [
    {
        "url": ("https://www.fsis.usda.gov/recalls-alerts/wolverine-packing-"
                "co--recalls-ground-beef-products-due-possible-e--coli-"
                "o157h7?ref=foodsafetynews.com"),
        "why": ("stale_notice_not_a_2026_recall — out of scope: a 2024 notice. "
                "The FSIS page read 2026-11-29 is dated \"WASHINGTON, Nov. 20, "
                "2024\" (Wolverine Packing Co., ~167,277 lb ground beef, E. "
                "coli O157:H7, 15 case-patients in Minnesota, onsets Nov. 2-10, "
                "2024); the row's own Reason prints \"Recall ID 031-2024\". The "
                "register Date 2026-11-23 was never printed by FSIS — it is the "
                "date a news link (?ref=foodsafetynews.com) re-surfaced the "
                "notice. Published with Outbreak=1 it counted a 2024 outbreak "
                "as a November 2026 one. Not a 2026 recall and not a duplicate of any register row; never re-promote."),
    },
]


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
    changed = removed = wr_changed = 0

    for sheet in (ws, wr):
        head = _head(sheet)
        io = head.index("Outbreak") + 1
        inn = head.index("Notes") + 1
        for spec in DEFLAG:
            rows = _find(sheet, spec["url"])
            if not rows:
                print(f"  {sheet.title}: no row at {spec['url'][:70]}")
            for r in rows:
                if str(sheet.cell(r, io).value).strip() in ("0", "0.0"):
                    continue
                sheet.cell(r, io).value = "0"
                notes = str(sheet.cell(r, inn).value or "")
                if "[outbreak check 2026-11-29" not in notes:
                    sheet.cell(r, inn).value = (notes + " " + spec["note"]).strip()
                if sheet is ws:
                    changed += 1
                else:
                    wr_changed += 1
                print(f"  {sheet.title}: DE-FLAGGED row {r} {spec['url'][:70]}")

    head = _head(ws)
    for spec in REMOVE:
        rows = _find(ws, spec["url"])
        for r in sorted(rows, reverse=True):
            row = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
            _archive(arch, row, "Removed from Recalls by the " + BY + " — "
                     + spec["why"])
            ws.delete_rows(r, 1)
            removed += 1
            print(f"  Recalls: REMOVED {row.get('Date')} {row.get('Source')!r} "
                  f"{row.get('Company')!r}")
        if not rows:
            print(f"  Recalls: no row at {spec['url'][:70]} (already gone)")
        for r in sorted(_find(wr, spec["url"]), reverse=True):
            wr.delete_rows(r, 1)
            wr_changed += 1
            print(f"  Weekly_Review: dropped {spec['url'][:70]}")

    if changed or removed or wr_changed:
        wb.save(XLSX)
    wb.close()
    if changed or removed:
        from pipeline.merge_master import mirror_json_from_xlsx
        print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"ROWS_CHANGED={changed} ROWS_REMOVED={removed} "
          f"WEEKLY_REVIEW_CHANGED={wr_changed}")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
