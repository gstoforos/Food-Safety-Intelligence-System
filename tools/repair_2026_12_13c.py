# -*- coding: utf-8 -*-
"""Daily-global review 2026-12-13 (c) — CFIA RA-83110, La Leyenda sheep cheese,
plus two archive rows that contradict published recalls.

Same shape as 2026-12-06 (c), Fleurs d'ail:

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
TODAY = "2026-12-13"
EN_URL = 'https://recalls-rappels.canada.ca/en/alert-recall/leyenda-brand-sheep-cheese-espelette-pepper-recalled-due-listeria-monocytogenes'
FIELDS = {'Date': '2026-12-12', 'Source': 'CFIA', 'Company': 'Ducato Foods Inc.', 'Brand': 'La Leyenda', 'Product': 'Sheep Cheese with Espelette Pepper, 150 g, UPC 8 436025 986760, lot 2612238, best before 2027/JL/18', 'Pathogen': 'Listeria monocytogenes', 'Reason': 'La Leyenda brand Sheep Cheese with Espelette Pepper recalled due to possible Listeria monocytogenes contamination; triggered by a recall in another country. Distributed in Alberta, Ontario and Quebec. No illnesses reported', 'Class': 'Class 1', 'Country': 'Canada', 'Outbreak': 0, 'Notes': 'Added by the daily-global review 2026-12-13 (MISSING: absent from all five sheets; the Canadian leg of the event already published as RappelConso 24326 and RASFF 892587). Read on the CFIA notice RA-83110 (CFIA ID 17707): recall and original published date 2026-12-12; "possible Listeria monocytogenes contamination"; Food - Microbial contamination - Listeria; Recall class 1; recalling firm Ducato Foods Inc.; distribution Alberta, Ontario, Quebec; La Leyenda Sheep Cheese with Espelette Pepper, 150 g, UPC 8 436025 986760, Lot 2612238, Best Before 2027/JL/18; "This recall was triggered by a recall in another country."; "There have been no reported illnesses associated with the consumption of this product." No volume on the notice.'}
DUP_REASON = (
    "daily-global review 2026-12-13: DUPLICATE — the French-language edition "
    "of CFIA notice RA-83110 (Ducato Foods Inc., La Leyenda sheep cheese, "
    "Listeria monocytogenes), which is queued and published from its English "
    "edition " + EN_URL + ". This copy was a page-text extract.")


ANSA = "ansa.gov.md/media/rechemare-retragere/atentie-rechemare-de-produs.html-6"
ANSA_REASON = ("operator review 2026-12-13: REMOVED again — ANSA (MD) notice html-6 "
               "is two screenshots with no text establishing company, product, lot "
               "or hazard (George approved its removal on 2026-11-29; it returned "
               "via re-promotion). Product 'Swordfish', company and date came from "
               "a news story, not the notice.")
SEKO = "filetach-sledziowych-w-oleju"


def _contradictions(wb) -> None:
    rec, arch = wb["Recalls"], wb["Rejected"]
    rh = [c.value for c in rec[1]]
    ah = [c.value for c in arch[1]]
    ru, au = rh.index("URL") + 1, ah.index("URL") + 1
    rr = ah.index("RejectReason") + 1 if "RejectReason" in ah else ah.index("RejectionReason") + 1
    # ANSA html-6: out of Recalls into Rejected with the verdict.
    gone = [r for r in range(2, rec.max_row + 1) if ANSA in str(rec.cell(r, ru).value or "")]
    for r in gone:
        src = {h: rec.cell(r, i + 1).value for i, h in enumerate(rh)}
        out = []
        for h in ah:
            if h in ("RejectReason", "RejectionReason"):
                out.append(ANSA_REASON)
            elif h == "RejectedBy":
                out.append("operator review " + TODAY)
            elif h in ("RejectedAt",):
                out.append(TODAY)
            elif h == "Status":
                out.append("rejected")
            else:
                out.append(src.get(h, ""))
        arch.append(out)
    for r in reversed(gone):
        rec.delete_rows(r, 1)
    # Archive copies: ANSA news copies are UPHELD; the SEKO herring copy is
    # SUPERSEDED by the published, repaired row.
    for r in range(2, arch.max_row + 1):
        u = str(arch.cell(r, au).value or "")
        v = str(arch.cell(r, rr).value or "")
        if ANSA in u and not v.startswith(("[UPHELD", "operator review 2026-12-13")):
            arch.cell(r, rr).value = ("[UPHELD 2026-12-13 — this recall is not published; "
                                      "the notice establishes no product or hazard] " + v)
        elif SEKO in u and not v.startswith("[SUPERSEDED"):
            arch.cell(r, rr).value = ("[SUPERSEDED review 2026-12-13 — the published GIS SEKO "
                                      "herring row (read on GIS's own page, 2026-11-29) is the "
                                      "copy that stands] " + v)
    print(f"ANSA_REMOVED={len(gone)}")


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    head = [c.value for c in ws[1]]
    ucol = head.index("URL") + 1
    fixed, dup_rows = 0, []
    for r in range(2, ws.max_row + 1):
        url = str(ws.cell(r, ucol).value or "").strip()
        if "recalls-rappels.canada.ca" not in url or "leyenda" not in url.lower():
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
    _contradictions(wb)
    wb.save(XLSX)
    wb.close()
    from pipeline.merge_master import mirror_json_from_xlsx
    print(f"recalls.json re-mirrored: {mirror_json_from_xlsx(XLSX, JSON)} rows")
    print(f"LEYENDA_FIXED={fixed} LEYENDA_DUP_ARCHIVED={len(dup_rows)}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
