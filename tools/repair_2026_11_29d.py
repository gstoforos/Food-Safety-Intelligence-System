# -*- coding: utf-8 -*-
"""Review 2026-11-29 (d) — a Moldova row published on a URL that does not
establish it.

Recalls held, from 2026-11-29's promote: ANSA (MD), Date 2026-11-20,
Company "Centrul de Sănătate Publică Bălți", Product "Swordfish, frozen
products", Pathogen "Expired fish, re-frozen and re-frozen products,
Salmonella", URL https://www.ansa.gov.md/media/rechemare-retragere/
atentie-rechemare-de-produs.html-6, Notes "Discovered via news: stiri.md".

The URL is ANSA's 27.11.2026 notice "ATENȚIE RECHEMARE DE PRODUS", whose
body is two screenshot images (Screenshot 2026-11-27 170250.png /
170309.png) with no machine-readable text — the daily-global run of
2026-11-28 recorded it as HAZARD NOT ESTABLISHED. The row's date (11-20),
facts and "company" (a public-health centre, not a recalling firm) come
from a stiri.md story about an inspection in Bălți, so nothing on the row
is read from the regulator page it cites. The same URL already sits in
Weekly_Rejected as "no matching hazard category", which made
test_a_recall_is_not_both_published_and_rejected fail on main.

The row leaves Recalls for Rejected with that verdict (append-only archive;
the commit carries `remove-rows`). If the ANSA images are read and name a
food and a hazard, it can be re-added from the notice itself.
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
STAMP = "review 2026-11-29d"
URL = "https://www.ansa.gov.md/media/rechemare-retragere/atentie-rechemare-de-produs.html-6"
REASON = (
    f"{STAMP}: removed from Recalls — the cited ANSA notice (27.11.2026) is two "
    "screenshot images with no readable text, so its product and hazard are not "
    "established; the row's date (2026-11-20), facts and 'company' (Centrul de "
    "Sănătate Publică Bălți, a public-health centre, not a recalling firm) came "
    "from a stiri.md inspection story, not from the page cited. Re-add only from "
    "the ANSA notice's own content.")


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def main() -> int:
    if not XLSX.exists():
        raise SystemExit(f"workbook not found: {XLSX}")
    wb = openpyxl.load_workbook(XLSX)
    k = _key(URL)
    arch = wb["Rejected"]
    ah = [c.value for c in arch[1]]
    moved = 0
    # Recalls AND Pending: the row is promoted out of Pending by the very
    # promote step that follows the repairs, so archiving only the published
    # copy would let it straight back in.
    for sheet in ("Recalls", "Pending"):
        rec = wb[sheet]
        rh = [c.value for c in rec[1]]
        for r in range(rec.max_row, 1, -1):
            if _key(rec.cell(r, rh.index("URL") + 1).value) != k:
                continue
            src = {h: rec.cell(r, i + 1).value for i, h in enumerate(rh)}
            out = []
            for h in ah:
                if h in ("RejectionReason", "RejectReason"):
                    out.append(REASON)
                elif h == "RejectedBy":
                    out.append(STAMP)
                elif h in ("RejectedAt", "Week_Added"):
                    out.append(TODAY)
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
            rec.delete_rows(r, 1)
            moved += 1
            print(f"  {sheet}:{r}: ANSA image-only notice row archived and removed")
    # Say which copy wins on the archive rows that share the URL.
    for name in ("Weekly_Rejected", "Rejected"):
        a = wb[name]
        h = [c.value for c in a[1]]
        col = next((h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in h), None)
        if col is None or "URL" not in h:
            continue
        for r in range(2, a.max_row + 1):
            if _key(a.cell(r, h.index("URL") + 1).value) != k:
                continue
            cur = str(a.cell(r, col).value or "")
            if STAMP in cur:
                continue
            a.cell(r, col).value = (f"[UPHELD {STAMP} — the published copy was "
                                    "removed; this rejection stands] ") + cur
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"ANSA_REMOVED={moved}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
