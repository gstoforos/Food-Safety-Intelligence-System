# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-20 — reject-batch (5 Recalls re-applied from PR #75, 4 Pending) and re-sort.

Field corrections went through the curator
(docs/data/agent-proposals/20261220T203000Z-nightly-operator.json). The
curator cannot move a row to an archive sheet, so the moves are done here,
each with a written reason. Nothing is deleted from an archive.

aesan.gob.es and sfa.gov.sg are unreachable from this session; each rejection
rests on the register's own earlier verdict for the same URL (re-promotion
guard), recorded in Rejected.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-20"
BY = "nightly-operator 2026-12-20"
WEEK = "2026-12-27"

RECALLS_OUT = {
    # Re-applied from operator PR #75 (2026-12-18, unmerged); each re-checked
    # 2026-12-20 against the RASFF public API / CFIA page.
    "webgate.ec.europa.eu/rasff-window/screen/notification/893471":
        "out_of_scope: animal feed - RASFF 2026.11183 'Salmonella in lactose "
        "from the Netherlands', product category 'feed materials', product type "
        "'feed', risk 'not serious', no human cases (re-checked 2026-12-20).",
    "webgate.ec.europa.eu/rasff-window/screen/notification/893475":
        "out_of_scope: animal feed - RASFF 2026.11175 'Salmonella in processed "
        "animal proteins (Ovis aries) from Australia', product category 'feed "
        "materials', product type 'feed', risk 'not serious', no human cases "
        "(re-checked 2026-12-20).",
    "webgate.ec.europa.eu/rasff-window/screen/notification/892924":
        "out_of_scope: animal feed - RASFF 2026.11128 'Salmonella Stanley and "
        "DDT in feed supplement from Switzerland', product category 'feed "
        "materials', product type 'feed', no human cases (re-checked 2026-12-20).",
    "recalls-rappels.canada.ca/en/alert-recall/quoriom-brand-probiotics-honey-herb-recalled-due-yeast-and-mold":
        "out_of_scope: quality/spoilage - CFIA hazard classification 'Food - "
        "Microbial contamination - Non harmful (quality or spoilage)', Class 3, "
        "no illness reported (re-checked 2026-12-20).",
    "blv.admin.ch/de/newnsb/c0i1wvfcle9n":
        "duplicate: same recall as the published recallswiss #1210 row "
        "(2026-12-07, Aldi Suisse, Happy Harvest Express Bulgur & Quinoa, "
        "chlorpyrifos). blv.admin.ch unreachable; judged from the register "
        "(re-applies operator PR #75).",
}

PENDING_OUT = {
    "aesan.gob.es/en/alertas/2026_26":
        "resubmission: AESAN page headed 'Ampliacion de informacion ... (Ref. "
        "ES2025/648)', an extension of a 2025 Listeria alert; Product is the "
        "page headline, no Company, no Date. Same URL already in Rejected.",
    "aesan.gob.es/alertas/2025_55_amp":
        "not_in_period: AESAN 2025_55 extension, a 2025 Listeria alert "
        "(ES2025/648); Product is the page's back-link and Spanish headline. "
        "Rejected before (Rejected sheet; operator 2026-12-18).",
    "recall-of-glenisk-baby-organic-fromage-frais":
        "duplicate + out_of_scope: the Glenisk fromage frais recall is already "
        "published from FSAI (2026-06-19); the SFA title reads mould growth and "
        "spoilage (quality); Product is the site's nav menu. Rejected before.",
    "sfa.gov.sg/news-publications/newsroom/recall-of-raw-milk-cheese":
        "resubmission: SFA raw-milk-cheese STEC recall (2026-10-09) rejected "
        "repeatedly since; this copy has the site's nav menu as Product and no "
        "date; the underlying RASFF notification (878695) is published.",
}


def _hdr(ws):
    return [str(c.value) if c.value is not None else "" for c in ws[1]]


def _match(url, table):
    u = str(url or "").lower()
    for k in table:
        if k in u:
            return k
    return None


def _to_weekly_rejected(wb, src: dict, reason: str) -> None:
    wr = wb["Weekly_Rejected"]
    h = _hdr(wr)
    out = [src.get(c) for c in h]

    def put(c, v):
        if c in h:
            out[h.index(c)] = v
    notes = str(src.get("Notes") or "")
    put("Notes", (f"[{BY}: REJECTED — {reason}] " + notes).strip())
    put("LastUpdated", TODAY)
    put("Week_Added", WEEK)
    put("RejectedBy", BY)
    put("RejectionReason", reason)
    put("Reviewed", "Y")
    wr.append(out)


def move_out(wb, sheet: str, table: dict) -> list:
    ws = wb[sheet]
    h = _hdr(ws)
    ui = h.index("URL") + 1
    done = []
    for r in range(ws.max_row, 1, -1):
        k = _match(ws.cell(r, ui).value, table)
        if not k:
            continue
        src = {c: ws.cell(r, i + 1).value for i, c in enumerate(h) if c}
        _to_weekly_rejected(wb, src, table[k])
        ws.delete_rows(r, 1)
        done.append(k)
    missing = set(table) - set(done)
    if missing:
        raise SystemExit(f"{sheet}: rows not found {missing} — nothing saved")
    if len(done) != len(table):
        raise SystemExit(f"{sheet}: matched {len(done)} rows for {len(table)} keys")
    return done


def drop_from_weekly_review(wb) -> int:
    ws = wb["Weekly_Review"]
    ui = _hdr(ws).index("URL") + 1
    n = 0
    for r in range(ws.max_row, 1, -1):
        if _match(ws.cell(r, ui).value, RECALLS_OUT):
            ws.delete_rows(r, 1)
            n += 1
    return n


def resort_recalls(wb) -> int:
    ws = wb["Recalls"]
    rows = [[c.value for c in row] for row in ws.iter_rows(min_row=2)]
    key = lambda r: str(r[0] or "")[:10]
    new = sorted(rows, key=key, reverse=True)
    moved = sum(1 for a, b in zip(rows, new) if a is not b)
    for i, r in enumerate(new, start=2):
        for j, v in enumerate(r, start=1):
            ws.cell(i, j).value = v
    return moved


def main() -> int:
    wb = openpyxl.load_workbook(XLSX)
    a = move_out(wb, "Recalls", RECALLS_OUT)
    b = move_out(wb, "Pending", PENDING_OUT)
    c = drop_from_weekly_review(wb)
    e = resort_recalls(wb)
    wb.save(XLSX)
    print(f"Recalls->Weekly_Rejected {len(a)}; Pending->Weekly_Rejected {len(b)}; "
          f"Weekly_Review dropped {c}; Recalls rows re-positioned {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
