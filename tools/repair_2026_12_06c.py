# -*- coding: utf-8 -*-
"""Daily-global review 2026-12-06 (c) — CFIA RA-83051, Fleurs d'ail cheese.

The daily-global run found this Class 1 Listeria recall absent from every
sheet. By the time of this build the Exa gap finder had queued it twice in
Pending, both as page-text extracts ("[needs cleanup: Product not in
English]"): once from the English notice and once from its French edition
(.../fr/avis-rappel/...). Neither could pass the gate as written.

The English row is re-set in place from the CFIA notice as read on
2026-12-06 and returned to plain 'pending' so the promoter can publish it.
The French edition is the same notice (same RA number, same product), so it
leaves the queue with one archive row in Rejected recording the verdict.
Nothing is deleted from an archive.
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
TODAY = "2026-12-06"
EN_URL = 'https://recalls-rappels.canada.ca/en/alert-recall/fromage-au-village-inc-brand-fleurs-ail-cheese-recalled-due-listeria-monocytogenes'
FIELDS = {'Date': '2026-12-05', 'Source': 'CFIA', 'Company': 'Le Fromage au Village Inc.', 'Brand': 'Le Fromage au Village', 'Product': "Fleurs d'ail unripened firm cheese, garlic flower seasoning, 160 g, UPC 6 73536 00053 2, manufacture date code N 310, best before 23JN2027", 'Pathogen': 'Listeria monocytogenes', 'Reason': "Le Fromage au Village Inc. brand Fleurs d'ail cheese recalled due to possible Listeria monocytogenes contamination. Distributed in Ontario and Quebec. No illnesses reported", 'Class': 'Class 1', 'Country': 'Canada', 'Outbreak': 0, 'Notes': 'Added by the daily-global review 2026-12-06 (MISSING: absent from all five sheets). Read on the CFIA notice RA-83051 (CFIA ID 17690): recall and original published date 2026-12-05; "possible Listeria monocytogenes contamination"; Food - Microbial Contamination - Listeria; Recall class 1; recalling firm Le Fromage au Village Inc.; distribution Ontario, Quebec; product "Fleurs d\'ail - Unripened Firm Cheese - Garlic flower seasonning", 160 g, UPC 6 73536 00053 2, "Date de fab." N 310, "Meilleur avant" 23JN2027; "There have been no reported illnesses associated with the consumption of this product." No volume on the notice.'}
DUP_REASON = (
    "daily-global review 2026-12-06: DUPLICATE — the French-language edition "
    "of CFIA notice RA-83051 (Le Fromage au Village Inc., Fleurs d'ail cheese, "
    "Listeria monocytogenes), which is queued and published from its English "
    "edition " + EN_URL + ". This copy was a page-text extract.")


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    head = [c.value for c in ws[1]]
    ucol = head.index("URL") + 1
    fixed, dup_rows = 0, []
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, ucol).value or "").strip()
        if "recalls-rappels.canada.ca" not in url or "fleurs" not in url.lower():
            continue
        if url.rstrip("/") == EN_URL:
            for k, v in FIELDS.items():
                if k in head:
                    ws.cell(r, head.index(k) + 1).value = v
            if "Status" in head:
                ws.cell(r, head.index("Status") + 1).value = "pending"
            fixed += 1
            print(f"  Pending:{r} English CFIA row re-set from the notice")
        else:
            dup_rows.append(r)
    if dup_rows and "Rejected" in wb.sheetnames:
        arch = wb["Rejected"]
        ahead = [c.value for c in arch[1]]
        for r in dup_rows:
            src = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
            out = []
            for h in ahead:
                if h in ("RejectReason", "RejectionReason"):
                    out.append(DUP_REASON)
                elif h == "RejectedBy":
                    out.append("daily-global review " + TODAY)
                elif h in ("RejectedAt", "Week_Added"):
                    out.append(TODAY)
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
        for r in reversed(dup_rows):
            print(f"  Pending:{r} French edition archived as DUPLICATE")
            ws.delete_rows(r, 1)
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"CFIA_FIXED={fixed} CFIA_DUP_ARCHIVED={len(dup_rows)}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
