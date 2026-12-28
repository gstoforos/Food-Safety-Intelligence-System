# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-28: move 1 rejected Pending row (4 more already gone) to Weekly_Rejected.

The curator stamped each row with its reject verdict
(docs/data/agent-proposals/20261228T203000Z-nightly-operator.json). The
curator cannot move a row between sheets, so this script does the move, each
with a written reason. Nothing is deleted from an archive; no Recalls row is
touched.

Fetched 2026-12-28: rappel.conso.gouv.fr (24409) and thencc.org.za (both NCC
rows). nafdac.gov.ng could not be reached from this session; those two
verdicts rest on the row's own non-food content plus earlier rejections.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-28"
BY = "nightly-operator 2026-12-28"
WEEK = "2026-12-28"

PENDING_OUT = {
    "rappel.conso.gouv.fr/fiche-rappel/24409/":
        "out_of_scope: labelling / hygiene-plan compliance. Fiche motif 'Défaut "
        "d'étiquetage avec indication des mentions réglementaires - Absence de PMS "
        "(Plan de Maîtrise Sanitaire)', risque 'Anomalie d'étiquetage'; no agent "
        "named (verified 2026-12-28). Rejected 2026-12-25 (PR #78) and 2026-12-27 "
        "(PR #79); it returns because neither PR is merged.",
}


# Verdicts reached on four more Pending rows. The URL agent's 20:31 UTC pass
# (main bb88832) dropped them from Pending before this branch was merged, so
# there is no row left to move; the verdicts stay here as the record.
ALREADY_GONE = {
    "thencc.org.za/product-recalls-tissue-box-toy":
        "out_of_scope: non-food articles. NCC page (verified 2026-12-28): "
        "'lithium-ion batteries of Santa Cruz Heckler 9 ebikes' and a Fisher-Price "
        "'Tissue Box Toy'. Rejected before (gap_finder/za 2026-08-13, operator 2026-12-27).",
    "thencc.org.za/consumer-groups/":
        "not_a_recall: NCC Consumer Groups page on accreditation under Section 78 "
        "of the Consumer Protection Act (verified 2026-12-28). Rejected three times before.",
    "nafdac.gov.ng/public-alert-no-028-2026":
        "out_of_scope: a medicine (children's ibuprofen oral suspension), not food. "
        "Rejected before (review-agent 2026-12-19, operator 2026-12-27). "
        "nafdac.gov.ng unreachable from this session.",
    "nafdac.gov.ng/public-alert-no-045-2026":
        "out_of_scope: counterfeit Roche oncology medicines, not food. Rejected "
        "before (gap_finder/ng, operator 2026-12-27). nafdac.gov.ng unreachable.",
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
    # After merging main bf28d95 the confirm agent had already archived 24409
    # itself; a row already archived elsewhere is not a failure.
    if not done and ws.max_row < 2:
        print("Pending already empty — nothing to move")
        return 0
    if sorted(done) != sorted(PENDING_OUT):
        raise SystemExit(f"matched {len(done)} of {len(PENDING_OUT)}: "
                         f"missing {set(PENDING_OUT) - set(done)} — nothing saved")
    wb.save(XLSX)
    print(f"Pending->Weekly_Rejected {len(done)}")
    return 0



# ── Weekly_Review mirror ─────────────────────────────────────────────────
# The curator corrected Product / Reason / Notes on four Recalls rows
# (docs/data/agent-proposals/20261228T*-nightly-operator.json). It cannot
# reach Weekly_Review, whose copies of those rows still carried the French
# Product and the live cleanup stamp. Copy the curator's values across, as
# tools/repair_2026_12_28c.py does for its own corrections. Nothing else moves.
MIRROR_URLS = (
    "https://rappel.conso.gouv.fr/fiche-rappel/24449/interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24506/interne",
    "https://rappel.conso.gouv.fr/fiche-rappel/24393/interne",
    "https://thencc.org.za/product-safety-recall-brenell-quality-frozen-dessert-products/",
)
MIRROR_FIELDS = ("Product", "Reason", "Notes", "LastUpdated")


def mirror_weekly_review() -> int:
    wb = openpyxl.load_workbook(XLSX)
    rec, wr = wb["Recalls"], wb["Weekly_Review"]
    hr, hw = _hdr(rec), _hdr(wr)
    src = {}
    for r in range(2, rec.max_row + 1):
        u = rec.cell(r, hr.index("URL") + 1).value
        if u in MIRROR_URLS:
            src[u] = {f: rec.cell(r, hr.index(f) + 1).value for f in MIRROR_FIELDS}
    n = 0
    for r in range(2, wr.max_row + 1):
        u = wr.cell(r, hw.index("URL") + 1).value
        if u in src:
            for f in MIRROR_FIELDS:
                wr.cell(r, hw.index(f) + 1).value = src[u][f]
            n += 1
    if n != len(MIRROR_URLS) or len(src) != len(MIRROR_URLS):
        raise SystemExit(f"mirrored {n}, found {len(src)} of {len(MIRROR_URLS)} — nothing saved")
    wb.save(XLSX)
    print(f"Weekly_Review rows mirrored from Recalls: {n}")
    return 0


if __name__ == "__main__":
    # Run 2026-12-28 in two steps: main() first, then the curator's
    # enrich proposals, then mirror_weekly_review().
    sys.exit(main() or mirror_weekly_review())

# NOTE (applied after merging main 7b61c32): the four ALREADY_GONE rows were
# archived to Weekly_Rejected by this run's first commit (42eb9b8) and then
# dropped from Pending unarchived by the URL agent. They were copied back into
# Weekly_Rejected from 42eb9b8's workbook so that no rejection lacks a record
# (tests/test_register_never_shrinks.py).
