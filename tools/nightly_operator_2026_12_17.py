# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-17 — reject-batch, restored verdicts, re-sort.

Field corrections went through the curator
(docs/data/agent-proposals/20261217T204000Z-nightly-operator.json). The
curator cannot move a row to an archive sheet, so the moves are done here,
each with a written reason. Nothing is deleted from an archive.

1. Three published rows leave Recalls for Weekly_Rejected:
   * RASFF 892924 (2026.11128) "Salmonella Stanley and DDT in feed supplement
     from Switzerland" — RASFF product category "Feed materials"; animal feed
     is out of scope. It was also published with Outbreak=1 and Reason
     "Salmonella — outbreak"; the notification reports no human cases.
   * CFIA Quoriom+ Probiotics Honey Herb — CFIA's own hazard classification is
     "Food - Microbial contamination - Non harmful (quality or spoilage)",
     Class 3. Quality/spoilage is out of scope.
   * BLV C0i1wvfClE9n, Happy Harvest Express Bulgur & Quinoa at ALDI SUISSE —
     the same recall as the recallswiss #1210 row published 2026-12-07.
2. Six Pending rows go to Weekly_Rejected (AESAN Codex meeting news item,
   two NAFDAC medicine alerts, three openFDA search-URL rows whose earlier
   rejections stand).
3. The Asia collector commit 6669407 dropped three verdict rows from Rejected
   (RappelConso 24321, the NCC Honda vehicle recall, the CFIA coalho English
   copy) — the verdicts that bar those URLs from coming back. They are
   restored verbatim from 6669407^.
4. Recalls is re-sorted newest-first (stable), as merge_master.sort_rows does.
"""
from __future__ import annotations

import subprocess
import sys
import tempfile
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-17"
BY = "nightly-operator 2026-12-17"
WEEK = "2026-12-20"

RECALLS_OUT = {
    "webgate.ec.europa.eu/rasff-window/screen/notification/892924":
        "out_of_scope: animal feed — RASFF 2026.11128 product category 'Feed "
        "materials' (feed supplement from Switzerland). The notification "
        "(information notification for follow-up, potentially serious) reports "
        "no human cases; the published Reason 'Salmonella — outbreak' and "
        "Outbreak=1 were not supported by the source.",
    "recalls-rappels.canada.ca/en/alert-recall/quoriom-brand-probiotics-honey-herb-recalled-due-yeast-and-mold":
        "out_of_scope: quality/spoilage — CFIA hazard classification 'Food - "
        "Microbial contamination - Non harmful (quality or spoilage)', Class 3, "
        "no illness reported.",
    "blv.admin.ch/de/newnsb/c0i1wvfcle9n":
        "duplicate: same recall as the published recallswiss #1210 row "
        "(2026-12-07, Aldi Suisse, Happy Harvest Express Bulgur & Quinoa, "
        "chlorpyrifos). The FSVO public warning is a second page for the same "
        "ALDI SUISSE recall.",
}

PENDING_OUT = {
    "aesan.gob.es/actualidad/actualidad-noticias/56-reunion-del-comite-del-codex":
        "not_a_recall: AESAN news item about Spain's participation in the 56th "
        "Codex Committee on Food Hygiene (CCFH56); Product was the page's "
        "'calendar_today' widget text.",
    "nafdac.gov.ng/public-alert-no-039-2026":
        "out_of_scope: not food — NAFDAC medicines alert on drug poisoning "
        "with gabapentinoids.",
    "nafdac.gov.ng/public-alert-no-023-2026":
        "out_of_scope: not food — NAFDAC alert on counterfeit proguanil "
        "(antimalarial) tablets.",
    "search_api_fulltext=h-0249-2027":
        "no_recall_page: URL is an FDA site-search query, not a recall page; "
        "the confirmer's earlier rejection (headline Product, no page) stands.",
    "search_api_fulltext=h-0260-2027":
        "duplicate: openFDA H-0260-2027 is the ALDI Priano tortelloni recall "
        "already published from FDA's press release (2026-11-17); URL is a "
        "site-search query. Earlier rejection stands.",
    "search_api_fulltext=h-0261-2027":
        "duplicate: openFDA H-0261-2027 is the ALDI Priano tortelloni recall "
        "already published from FDA's press release (2026-11-17); URL is a "
        "site-search query. Earlier rejection stands.",
    # Four rows the Tavily gap-finder added at 20:11 UTC (fb9d83e):
    "sfa.gov.sg/rss/annual-listing-food-alerts":
        "not_a_recall: SFA RSS annual listing of food alerts, an index page; "
        "already rejected twice for the same URL.",
    "cfs.gov.hk/english/multimedia/multimedia_pub/multimedia_pub_fsf_237_01":
        "not_a_recall: CFS 'Review of Food Incidents in 2025', a retrospective "
        "publication about 2025 incidents, not a recall notice.",
    "food.gov.uk/news-alerts/alert/fsa-prin-41-2025":
        "not_in_period: FSA-PRIN-41-2025 is a 2025 alert; the page now returns "
        "HTTP 410 Gone (checked 2026-12-17). Rejected twice before for the "
        "same URL.",
    "beta.sfa.gov.sg/news-publications/newsroom/recall-of-raw-milk-cheese":
        "resubmission: the SFA raw-milk-cheese STEC recall URL (beta host) has "
        "been rejected four times since 2026-10-09; this row carries the "
        "site's navigation menu as Product and no date. Prior rejections "
        "honoured; the underlying RASFF notification (878695) is published.",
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


def restore_rejected(wb) -> int:
    blob = subprocess.run(["git", "show", "6669407^:docs/data/recalls.xlsx"],
                          cwd=ROOT, capture_output=True, check=True).stdout
    with tempfile.NamedTemporaryFile(suffix=".xlsx") as f:
        f.write(blob)
        f.flush()
        old = list(openpyxl.load_workbook(f.name, read_only=True)["Rejected"]
                   .iter_rows(values_only=True))
    ws = wb["Rejected"]
    have = {tuple(c.value for c in row) for row in ws.iter_rows(min_row=2)}
    n = 0
    for row in old[1:]:
        if tuple(row) not in have:
            ws.append(list(row))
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
    d = restore_rejected(wb)
    e = resort_recalls(wb)
    wb.save(XLSX)
    print(f"Recalls->Weekly_Rejected {len(a)}; Pending->Weekly_Rejected {len(b)}; "
          f"Weekly_Review dropped {c}; Rejected restored {d}; Recalls rows re-positioned {e}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
