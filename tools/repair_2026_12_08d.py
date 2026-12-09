# -*- coding: utf-8 -*-
"""Review 2026-12-08 (d) — RappelConso fiche 24314 published in French.

The model-less offline promoter published fiche 24314 (E.Leclerc Océane,
turkey ballotine, Listeria monocytogenes, Tier 1) at 2026-12-08 with Product
"ballotine belle époque / de dinde" and Reason "Présence Listeria
monocytogenes", both cleanup stamps live — seven suite tests red on main.
Product and Reason are translated from the fiche itself (réf. 2026-12-0086,
version 1, 08/12/2026); the French is kept in Notes and the stamps removed.
No other field changes.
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
URL = "https://rappel.conso.gouv.fr/fiche-rappel/24314/interne"
PRODUCT = ("Turkey ballotine (\"Belle Époque\"), sold at the deli counter, GTIN "
           "0207648000000, all lots sold 17/11/2026 to 03/12/2026, health mark "
           "FR 72.090.007 EU; Loire-Atlantique (44)")
REASON = "Presence of Listeria monocytogenes"
NOTE = (" [review 2026-12-08d: Product and Reason translated from RappelConso fiche "
        "24314, réf. 2026-12-0086 version 1, 08/12/2026 — original product: "
        "\"ballotine belle époque / de dinde\"; original Reason (fr): \"Présence "
        "Listeria monocytogenes\"; source company Sud Loire Distribution SAS "
        "(E.Leclerc), sans marque, voluntary recall, refund]")
STAMPS = ("[needs cleanup: Reason not in English]", "[needs cleanup: Product not in English]")


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    for name in ("Recalls", "Pending", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h:
            continue
        for r in range(2, ws.max_row + 1):
            if str(ws.cell(r, h.index("URL") + 1).value or "").strip().rstrip("/").lower() != URL:
                continue
            if "Product" in h:
                ws.cell(r, h.index("Product") + 1).value = PRODUCT
            if "Reason" in h:
                ws.cell(r, h.index("Reason") + 1).value = REASON
            if "Notes" in h:
                c = ws.cell(r, h.index("Notes") + 1)
                v = str(c.value or "")
                for s in STAMPS:
                    v = v.replace(" " + s, "").replace(s, "")
                if "review 2026-12-08d" not in v:
                    v = v + NOTE
                c.value = v.strip()
            n += 1
            print(f"  {name}:{r} translated")
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"FICHE_24314_FIXED={n}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
