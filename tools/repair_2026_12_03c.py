# -*- coding: utf-8 -*-
"""Review 2026-12-03 (c) — FSIS 029-2026, Century Packing Corp.

The FSIS API collector queued the Century Packing chicken vienna sausage
recall (Las Piedras, PR; chicken powder from a PRC establishment not
eligible to export poultry to the US) and the promoter publishes it this
run. As queued it carried the API's raw bullet text as Product, a Reason
cut mid-word, Brand '—', and none of the provenance every FSIS
uninspected-product row carries (tests/test_nrte_is_not_ready_to_eat.py).

This tidies only what the API text itself states: Product and Brand from
the API's product list, Reason from its lead paragraph, and Notes gain the
SOURCES line and the scope ruling. Brands and export destinations reported
only by the press (AMERICAN VALLEY, AMERICAN GARDEN; UAE, Qatar) are NOT
added. Pending and Recalls are both handled: the row is in Pending when
this runs and the promoter moves it afterwards.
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
URL = ("https://www.fsis.usda.gov/recalls-alerts/"
       "century-packing-corp-recalls-chicken-vienna-sausage-products-containing-ineligible")

FIX = {
    "Brand": "BRUSHY CREEK",
    "Product": ("BRUSHY CREEK Hot Chicken Vienna Sausage in Chicken Broth, 5 oz (142 g) "
                "pouches, expiration dates 10DEC2027, 19MAY2028, 22JUN2028, 22JUL2028 "
                "and 23JUL2028; BRUSHY CREEK Chicken Vienna Sausage in Chicken Broth, "
                "5 oz (142 g) pouches, expiration date 11DEC2027"),
    "Reason": ("Century Packing Corp (Las Piedras, Puerto Rico) is recalling approximately "
               "184,175 pounds of chicken vienna sausage in chicken broth because it "
               "contains chicken powder produced in an establishment in the People's "
               "Republic of China that is not eligible to export poultry products to the "
               "United States (FSIS recall 029-2026, Class I). Distributed to Maryland, "
               "Missouri and Texas."),
}
NOTE = (" [review 2026-12-03c: Product, Brand and Reason re-set from the FSIS API "
        "record of recall 029-2026 itself (the queued Product was the API's raw bullet "
        "text, the Reason was cut mid-word); nothing reported only by the press is "
        "added. In scope as an import-eligibility case under the operator ruling "
        "2026-09-30 (\"in scope, as uninspected\"). SOURCES: " + URL + " (FSIS's own "
        "notice, the published URL; text from the FSIS recall API, fsis.usda.gov "
        "answers with a fetch error from the review sandbox); "
        "https://www.foodsafetynews.com/ (Century Packing coverage of 2026-12-02, "
        "facts corroborated by the daily-global run).]")


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    for name in ("Pending", "Recalls", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h:
            continue
        for r in range(2, ws.max_row + 1):
            if str(ws.cell(r, h.index("URL") + 1).value or "").strip() != URL:
                continue
            for k, v in FIX.items():
                if k in h:
                    ws.cell(r, h.index(k) + 1).value = v
            if "Notes" in h:
                c = ws.cell(r, h.index("Notes") + 1)
                if "review 2026-12-03c" not in str(c.value or ""):
                    c.value = (str(c.value or "") + NOTE).strip()
            n += 1
            print(f"  {name}:{r} re-set")
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"CENTURY_ROWS_FIXED={n}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
