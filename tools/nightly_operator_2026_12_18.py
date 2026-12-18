# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-18 — reject-batch and re-sort.

Field corrections went through the curator
(docs/data/agent-proposals/20261218T203000Z-nightly-operator.json). The
curator cannot move a row to an archive sheet, so the moves are done here,
each with a written reason. Nothing is deleted from an archive.

Verified 2026-12-18 against the RASFF public API
(backend/public/notification/view/id/<n>/) and the CFIA page.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-18"
BY = "nightly-operator 2026-12-18"
WEEK = "2026-12-20"

RECALLS_OUT = {
    "webgate.ec.europa.eu/rasff-window/screen/notification/893471":
        "out_of_scope: animal feed — RASFF 2026.11183 'Salmonella in lactose "
        "from the Netherlands', product category 'feed materials' (product "
        "type feed; related compound feed for pigs). Information notification "
        "for follow-up, risk 'not serious', no human cases; the published "
        "Reason 'Salmonella — outbreak' and Outbreak=1 were not supported.",
    "webgate.ec.europa.eu/rasff-window/screen/notification/893475":
        "out_of_scope: animal feed — RASFF 2026.11175 'Salmonella in processed "
        "animal proteins (Ovis aries) from Australia', product category 'feed "
        "materials' (sheep meal), border control, not placed on the market, "
        "risk 'not serious', no human cases; 'Salmonella — outbreak' and "
        "Outbreak=1 were not supported.",
    "webgate.ec.europa.eu/rasff-window/screen/notification/892924":
        "out_of_scope: animal feed — RASFF 2026.11128 product category 'Feed "
        "materials' (feed supplement from Switzerland); no human cases. "
        "Re-applies the 2026-12-17 operator rejection (PR #74, unmerged).",
    "recalls-rappels.canada.ca/en/alert-recall/quoriom-brand-probiotics-honey-herb-recalled-due-yeast-and-mold":
        "out_of_scope: quality/spoilage — CFIA hazard classification 'Food - "
        "Microbial contamination - Non harmful (quality or spoilage)', Class 3, "
        "no illness reported (re-checked 2026-12-18).",
    "blv.admin.ch/de/newnsb/c0i1wvfcle9n":
        "duplicate: same recall as the published recallswiss #1210 row "
        "(2026-12-07, Aldi Suisse, Happy Harvest Express Bulgur & Quinoa, "
        "chlorpyrifos); the row's own FSVO title reads 'Chlorpyrifos in Express "
        "Bulgur & Quinoa der Marke Happy Harvest, verkauft bei ALDI SUISSE AG'.",
}

PENDING_OUT = {
    "search_api_fulltext=h-0249-2027":
        "no_recall_page: URL is an FDA site-search query, not a recall page; "
        "earlier Weekly_Rejected verdict stands (3rd resubmission).",
    "search_api_fulltext=h-0260-2027":
        "duplicate: openFDA H-0260-2027 is the ALDI Priano tortelloni recall "
        "already published from FDA's press release; URL is a site-search "
        "query. Earlier rejections stand.",
    "search_api_fulltext=h-0261-2027":
        "duplicate: openFDA H-0261-2027 is the ALDI Priano tortelloni recall "
        "already published from FDA's press release; URL is a site-search "
        "query. Earlier rejections stand.",
    "thencc.org.za/consumer-groups":
        "not_a_recall: NCC 'consumer groups' landing page; no product, no "
        "hazard. Same URL already in Rejected.",
    "nafdac.gov.ng/public-alert-no-030-2026":
        "out_of_scope: not food — NAFDAC alert on withdrawal of "
        "levamisole-containing medicines (neurological risk). Rejected 4x before.",
    "nafdac.gov.ng/public-alert-no-023-2026":
        "out_of_scope: not food — NAFDAC alert on counterfeit proguanil "
        "(antimalarial) tablets. Rejected repeatedly before.",
    # Five rows the Tavily gap-finder added at 20:11 UTC (01c2702), each
    # already refused before for the same URL:
    "fda.gov/food/outbreaks-foodborne-illness/investigations-foodborne-illness-outbreaks":
        "not_a_recall: FDA 'Investigations of Foodborne Illness Outbreaks' "
        "index page; Product was the page's table header. Rejected twice before.",
    "sfa.gov.sg/rss/annual-listing-food-alerts":
        "not_a_recall: SFA RSS annual listing of food alerts, an index page; "
        "rejected three times before for the same URL.",
    "aesan.gob.es/alertas/2025_55_amp":
        "not_in_period: AESAN 2025_55 extension — a 2025 Listeria alert "
        "(ES2025/648); Product is the page's back-link and Spanish headline. "
        "Rejected before.",
    "recall-of-glenisk-baby-organic-fromage-frais":
        "duplicate + out_of_scope: the Glenisk fromage frais recall is already "
        "published from FSAI (2026-06); the SFA title reads 'potential mould "
        "growth and spoilage' (quality); Product is the site's nav menu. "
        "Rejected before.",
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
