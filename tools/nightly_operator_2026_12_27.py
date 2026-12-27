# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-27: move 8 rejected Pending rows to Weekly_Rejected.

The curator stamped each row with its reject verdict
(docs/data/agent-proposals/20261227T203000Z-nightly-operator.json). The
curator cannot move a row between sheets, so this script does the move, each
with a written reason. Nothing is deleted from an archive; no Recalls row is
touched.

Fetched 2026-12-27: rappel.conso.gouv.fr (24409) and fda.gov (Ready Pac,
Abbott). recallswiss.admin.ch, thencc.org.za and nafdac.gov.ng could not be
reached from this session; those verdicts rest on the published register
(BLV duplicate) or on the row's own non-food content plus earlier rejections.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-27"
BY = "nightly-operator 2026-12-27"
WEEK = "2026-12-27"

PENDING_OUT = {
    "rappel.conso.gouv.fr/fiche-rappel/24409/":
        "out_of_scope: labelling / hygiene-plan compliance. Fiche motif 'Défaut "
        "d'étiquetage avec indication des mentions réglementaires - Absence de PMS "
        "(Plan de Maîtrise Sanitaire)', risque 'Anomalie d'étiquetage'; no agent "
        "named (verified 2026-12-27). Also rejected by the 2026-12-25 operator (PR #78).",
    "ready-pac-foods-inc-recalls-four-salad-kits":
        "not_in_period: the FDA page is Ready Pac's salad-kit Listeria recall "
        "announced February 08, 2024 (verified 2026-12-27). Product is a Martha "
        "Stewart news headline; no Company.",
    "abbott-voluntarily-recalls-select-therapeutic-nutrition-products":
        "out_of_scope: quality/spoilage. FDA notice of December 23, 2026: 'Due to "
        "the potential of spoilage'; no microorganism or contaminant is named "
        "(verified 2026-12-27).",
    "recallswiss.admin.ch/customer-access/#recalls/1225":
        "duplicate: Barkat Cash & Carry's TRS cinnamon powder (lead) recall is "
        "already published from the BLV public warning "
        "blv.admin.ch/de/newnsb/Jkelbg0yBRXO (2026-12-23, added 2026-12-27 by the "
        "morning fix). recallswiss is unreachable from this session.",
    "thencc.org.za/product-recalls-tissue-box-toy":
        "out_of_scope: non-food articles (Fisher-Price tissue-box toy; e-bike "
        "lithium-ion batteries). Rejected before (gap_finder/za 2026-08-13). "
        "thencc.org.za served a bot wall to this session.",
    "thencc.org.za/consumer-groups/":
        "not_a_recall: generic NCC section page with no product or hazard. "
        "Rejected twice before (review-agent 2026-12-18: no recall information on the page).",
    "nafdac.gov.ng/public-alert-no-028-2026":
        "out_of_scope: a medicine (children's ibuprofen oral suspension, US "
        "recall relayed by NAFDAC), not food. Rejected before (review-agent "
        "2026-12-19). nafdac.gov.ng is unreachable from this session.",
    "nafdac.gov.ng/public-alert-no-045-2026":
        "out_of_scope: counterfeit Roche oncology medicines, not food. Rejected "
        "before (gap_finder/ng). nafdac.gov.ng is unreachable from this session.",
}


def _hdr(ws):
    return [str(c.value) if c.value is not None else "" for c in ws[1]]


def _match(url, table):
    u = str(url or "").lower()
    hits = [k for k in table if k.lower() in u]
    return hits[0] if len(hits) == 1 else None


def _to_weekly_rejected(wb, src: dict, reason: str) -> None:
    wr = wb["Weekly_Rejected"]
    h = _hdr(wr)
    out = [src.get(c) for c in h]

    def put(c, v):
        if c in h:
            out[h.index(c)] = v
    notes = str(src.get("Notes") or "")
    put("Notes", (f"[{BY}: REJECTED — {reason}] " + notes).strip())
    put("DateAdded", TODAY)
    put("LastUpdated", TODAY)
    put("Week_Added", WEEK)
    put("RejectedBy", BY)
    put("RejectionReason", reason)
    put("Reviewed", "Y")
    wr.append(out)


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    h = _hdr(ws)
    ui = h.index("URL") + 1
    done = []
    for r in range(ws.max_row, 1, -1):
        k = _match(ws.cell(r, ui).value, PENDING_OUT)
        if not k:
            continue
        src = {c: ws.cell(r, i + 1).value for i, c in enumerate(h) if c}
        _to_weekly_rejected(wb, src, PENDING_OUT[k])
        ws.delete_rows(r, 1)
        done.append(k)
    if sorted(done) != sorted(PENDING_OUT):
        raise SystemExit(f"matched {len(done)} of {len(PENDING_OUT)}: "
                         f"missing {set(PENDING_OUT) - set(done)} — nothing saved")
    wb.save(XLSX)
    print(f"Pending->Weekly_Rejected {len(done)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
