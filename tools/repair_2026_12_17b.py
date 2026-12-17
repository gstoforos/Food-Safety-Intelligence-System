# -*- coding: utf-8 -*-
"""Daily-global review 2026-12-17 (b), two recalls read on the regulator's own page:

* AESAN ES2026/747 (alerta 2026_90): duck pâté and foie fondant with Abrus
  precatorius seeds (abrin), four brands. The Spanish gap finder archived it in
  Weekly_Rejected as "No matching hazard category" because no hazard list knew
  Abrus/abrin (fixed in the same build). Queued through add_manual_row.py; the
  archive copy is annotated SUPERSEDED.
* FDA Flowers Foods bread, aluminum metal fragments, 33 products: sat in Pending
  as an unenriched FDA HTML-fallback title row (pending_enrichment). Re-set in
  place from FDA's page and returned to 'pending'.
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON = ROOT / "docs" / "data" / "recalls.json"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_17b.json"



FLOWERS_URL = 'https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/flowers-foods-issues-recall-select-products-due-possible-foreign-matter-contamination'
FLOWERS = {'Date': '2026-12-16', 'Source': 'FDA', 'Company': 'Flowers Foods, Inc.', 'Brand': "Country Kitchen; Dave's Killer Bread; Great Value; Hannaford; Harris Teeter; L'Oven Fresh; Nature's Own; Lepage", 'Product': '33 bread loaf products made at Lepage Bakeries (Cedar St.), Lewiston, Maine; Best If Used By December 22 to December 31, 2026; sold in CT, DE, MA, MD, ME, NH, NJ, NY, PA, RI, VA and VT', 'Pathogen': 'Foreign material (metal)', 'Reason': 'Potential presence of aluminum metal fragments, found in some loaves during a routine internal quality control review; no related illnesses or incidents reported', 'Class': 'Recall', 'Country': 'United States', 'Outbreak': 0, 'Notes': 'Added by the daily-global review 2026-12-17 (queued in Pending since 2026-12-17 11:11 UTC as an unenriched FDA HTML-fallback title row, status pending_enrichment; re-set in place). Read on FDA\'s own company-announcement page (stored copy retrieved 2026-12-16 23:32 UTC): company announcement date December 14, 2026; FDA publish date December 16, 2026; "Potential presence of aluminum metal fragments"; Flowers Foods, Inc., Thomasville, Georgia; products made at Lepage Bakeries (Cedar St.), Lewiston, Maine; brands Country Kitchen, Dave\'s Killer Bread, Great Value, Hannaford, Harris Teeter, L\'Oven Fresh, Nature\'s Own and a Lepage (Clear Bag) product; 33 products in the table; Best If Used By December 22–31, 2026; 12 states; found in a routine internal quality control review; no illnesses or incidents. Press reports \'36 products\'; the FDA table lists 33 — the table is used.'}


def _flowers() -> None:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    head = [c.value for c in ws[1]]
    n = 0
    for r in range(2, ws.max_row + 1):
        if str(ws.cell(r, head.index("URL") + 1).value or "").strip().rstrip("/") != FLOWERS_URL:
            continue
        for k, v in FLOWERS.items():
            if k in head:
                ws.cell(r, head.index(k) + 1).value = v
        if "Status" in head:
            ws.cell(r, head.index("Status") + 1).value = "pending"
        n += 1
    wb.save(XLSX)
    wb.close()
    print(f"FLOWERS_RESET={n}")


def main() -> int:
    _flowers()
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"), str(ROWS_JSON),
],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        raise SystemExit(f"add_manual_row exited {proc.returncode}")
    import json as _json
    import openpyxl
    from pipeline.merge_master import _normalize_url_for_dedup as _k
    _urls = {_k(r["URL"]) for r in _json.loads(
        (ROOT / "tools" / "rows_2026_12_17b.json").read_text(encoding="utf-8"))}
    _wb = openpyxl.load_workbook(XLSX)
    _sup = 0
    for _name in ("Weekly_Rejected", "Rejected"):
        if _name not in _wb.sheetnames:
            continue
        _a = _wb[_name]
        _h = [c.value for c in _a[1]]
        _col = next((_h.index(c) + 1 for c in ("RejectionReason", "RejectReason") if c in _h), None)
        if _col is None or "URL" not in _h:
            continue
        for _r in range(2, _a.max_row + 1):
            if _k(str(_a.cell(_r, _h.index("URL") + 1).value or "")) not in _urls:
                continue
            _cur = str(_a.cell(_r, _col).value or "")
            if "SUPERSEDED review 2026-12-17b" in _cur:
                continue
            _a.cell(_r, _col).value = ("[SUPERSEDED review 2026-12-17b — the row was re-read on "
                "the regulator's own notice on 2026-12-17 and queued for publication] ") + _cur
            if "Reviewed" in _h:
                _a.cell(_r, _h.index("Reviewed") + 1).value = "SUPERSEDED"
            _sup += 1
    _wb.save(XLSX)
    _wb.close()
    print(f"ARCHIVE_SUPERSEDED={_sup}")
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
