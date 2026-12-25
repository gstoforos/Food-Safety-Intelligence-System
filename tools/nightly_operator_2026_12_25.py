# -*- coding: utf-8 -*-
"""Nightly operator 2026-12-25: reject batch (13 published rows, 9 Pending rows), re-sort.

The curator applied the field corrections
(docs/data/agent-proposals/20261225T203000Z-nightly-operator.json). The
curator cannot move a row to an archive sheet, so this script does the moves,
each with a written reason. Nothing is deleted from an archive.

Evidence was fetched on 2026-12-25 from rappel.conso.gouv.fr, the RASFF public
API and fda.gov. For hosts this session cannot reach (inspection.canada.ca,
fsa, nafdac, nvwa), the reason rests on the row's own stored page text and on
the register's earlier verdict for the same URL.
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-25"
BY = "nightly-operator 2026-12-25"
WEEK = "2026-12-27"

_FEED = ("out_of_scope: animal feed. The RappelConso fiche sub-category is "
         "'Aliments pour animaux d'élevage' (farm-animal feed), recall for "
         "aflatoxin B1 above the limit, distributors 'Clients professionnels' "
         "(verified 2026-12-25).")

RECALLS_OUT = {
    **{f"rappel.conso.gouv.fr/fiche-rappel/{n}/": _FEED for n in
       ("24471", "24472", "24473", "24474", "24475", "24476", "24477",
        "24478", "24479")},
    "rasff-window/screen/notification/895681":
        "out_of_scope: animal feed. RASFF 2026.11579 'Salmonella in processed "
        "animal proteins (Ovis aries) from Australia': API productType 'feed', "
        "productCategory 'feed materials', risk 'not serious', border "
        "rejection (verified 2026-12-25).",
    "inspection.canada.ca/en/inspection-and-enforcement/actions-taken/licences/fromage-au-village-inc-1":
        "not_a_recall: a CFIA licence-cancellation notice ('CFIA cancels the "
        "Safe Food for Canadians licence of Le Fromage au Village Inc.'), "
        "not a product recall. The page headline is in Company/Brand/Product. "
        "The Listeria recalls it follows are already published (CFIA "
        "2026-12-05 Fleurs d'ail; 2026-12-10 cheese products). "
        "inspection.canada.ca is unreachable from this session; judged from "
        "the row's stored page text.",
    "inspection.canada.ca/fr/inspection-application/mesures-prises/permis/fromage-au-village-inc-1":
        "duplicate + not_a_recall: the French edition of the same CFIA "
        "licence-cancellation notice ('L'ACIA révoque la licence...'), with the "
        "French headline in Company/Brand/Product. Same verdict as the English "
        "edition.",
    "mpi.govt.nz/news/media-releases/arla-protein-pudding-recalled-due-to-possible-glass-fragments":
        "duplicate: MPI's media release for the recall already published from "
        "MPI's recall page (Hutchinsons Limited, Arla Protein Pudding Vanilla "
        "Cookie 200 g, glass fragments, 2026-10-24, added 2026-10-26, URL "
        "/food-safety-home/food-recalls-and-complaints/recalled-food-products/"
        "arla-protein-pudding-vanilla-cookie). The row's stored page text is "
        "MPI's 21 Dec 2026 'Accidental release' notice for the same product. "
        "Archived 2026-12-22 by confirm-agent; re-promoted 2026-12-24. "
        "mpi.govt.nz is unreachable from this session.",
}

PENDING_OUT = {
    "nvwa.nl/actueel/nieuws/2026/12/23/veiligheidswaarschuwing-goudkleurige-slangenketting":
        "out_of_scope: non-food article. NVWA safety warning for a gold-coloured "
        "snake chain necklace containing cadmium (row's stored page text: "
        "'Boland waarschuwt voor hun goudkleurige slangenketting').",
    "fda.gov/food/outbreaks-foodborne-illness/outbreak-investigation-listeria-monocytogenes-prepared-pa":
        "resubmission + wrong_url: points at the FDA June 2025 prepared-pasta-meals "
        "Listeria outbreak investigation. Product is the outbreak index page's "
        "table header. The same URL is in Rejected 3x (morning fix 2026-10-12: wrong_url).",
    "rappel.conso.gouv.fr/fiche-rappel/24409/":
        "out_of_scope: labelling / hygiene-plan compliance. Fiche motif 'Défaut "
        "d'étiquetage avec indication des mentions réglementaires - Absence de PMS "
        "(Plan de Maîtrise Sanitaire)'; no agent named (verified 2026-12-25).",
    "fda.gov/food/outbreaks-foodborne-illness/outbreak-investigation-listeria-monocytogenes-ready-eat-f":
        "resubmission: a Google News headline attached to the FDA May 2025 RTE-foods "
        "Listeria outbreak investigation; Product is the news headline. Already in "
        "Weekly_Rejected.",
    "fda.gov/safety/recalls-market-withdrawals-safety-alerts/ready-pac-foods-inc-recalls-four-salad-kit":
        "broken_url: the URL is truncated and returns HTTP 404 (fetched 2026-12-25). "
        "Product is a Martha Stewart news headline, with no Company and no lot.",
    "food.gov.uk/news-alerts/alert/fsa-prin-41-2025":
        "not_in_period + resubmission: a 2025 FSA alert (fsa-prin-41-2025) with no Date. "
        "Product notes are the site nav menu. Rejected before (URL agent: HTTP 410 Gone).",
    "alerts.food.gov.uk/article/6920/":
        "duplicate: FSA /article/ alias of FSA-PRIN-48-2026 (Greencore, Salmonella, "
        "2026-10-08), which is published at /news-alerts/alert/fsa-prin-48-2026. "
        "The same /article/6920 URL was rejected as a duplicate on 2026-11-04.",
    "alerts.food.gov.uk/article/6816/":
        "duplicate: FSA /article/ alias of FSA-PRIN-38-2026 (Greencore pasta, "
        "Listeria, 2026-08-07), published at /news-alerts/alert/fsa-prin-38-2026. "
        "Rejected as a duplicate on 2026-11-08 and again by the URL agent.",
    "alerts.food.gov.uk/article/3133/":
        "duplicate: FSA /article/ alias of FSA-PRIN-29-2026 (Prepworld fruit, "
        "Salmonella, 2026-06-23), published at /news-alerts/alert/fsa-prin-29-2026. "
        "Rejected before as duplicate_already_approved.",
}

# The curator filled Pathogen/Reason/Product on these from the fiche. This
# mirrors claude_check's pending_enrichment -> pending unlock, which cannot
# run while its API key fails, so the normal review path can publish them.
# Withdrawn 2026-12-25 21:00Z: reviewer 1 re-rejected the three THC rows while
# this run was in progress. Whether cannabis edibles are in scope is left to
# George (see the PR), so nothing is unlocked.
UNLOCK = ()


def _hdr(ws):
    return [str(c.value) if c.value is not None else "" for c in ws[1]]


def _match(url, table):
    u = str(url or "").lower()
    for k in table:
        if k.lower() in u:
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
    if missing or len(done) != len(table):
        raise SystemExit(f"{sheet}: matched {len(done)} for {len(table)} keys; "
                         f"missing {missing} — nothing saved")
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


def unlock(wb) -> int:
    ws = wb["Pending"]
    h = _hdr(ws)
    ui, si, ni = h.index("URL") + 1, h.index("Status") + 1, h.index("Notes") + 1
    n = 0
    for r in range(2, ws.max_row + 1):
        u = str(ws.cell(r, ui).value or "").lower()
        if any(k in u for k in UNLOCK) and ws.cell(r, si).value == "pending_enrichment":
            ws.cell(r, si).value = "pending"
            ws.cell(r, ni).value = (str(ws.cell(r, ni).value or "") +
                f" [{BY}: pending_enrichment → pending — Pathogen/Reason/Product "
                f"filled from the fiche by curator; THC is a chemical hazard the "
                f"register publishes (RappelConso 23594/23592)]").strip()
            n += 1
    if n != len(UNLOCK):
        raise SystemExit(f"unlock matched {n} of {len(UNLOCK)} — nothing saved")
    return n


SYNC_FIELDS = ("Company", "Brand", "Product", "Reason", "Class", "Country",
               "Region", "Notes", "LastUpdated")


def sync_weekly_review(wb) -> int:
    """Weekly_Review carries a copy of each recent Recalls row. Bring the
    copies of the rows the curator corrected tonight in line with Recalls."""
    rc, wr = wb["Recalls"], wb["Weekly_Review"]
    rh, wh = _hdr(rc), _hdr(wr)
    stamp = "applied 2026-12-25"
    by_url = {}
    for r in range(2, rc.max_row + 1):
        notes = str(rc.cell(r, rh.index("Notes") + 1).value or "")
        if "nightly-operator proposal" in notes and stamp in notes:
            by_url[str(rc.cell(r, rh.index("URL") + 1).value)] = r
    n = 0
    for r in range(2, wr.max_row + 1):
        src = by_url.get(str(wr.cell(r, wh.index("URL") + 1).value))
        if not src:
            continue
        for f in SYNC_FIELDS:
            if f in wh and f in rh:
                wr.cell(r, wh.index(f) + 1).value = rc.cell(src, rh.index(f) + 1).value
        n += 1
    return n


def resort_recalls(wb) -> int:
    ws = wb["Recalls"]
    rows = [[c.value for c in row] for row in ws.iter_rows(min_row=2)]
    new = sorted(rows, key=lambda r: str(r[0] or "")[:10], reverse=True)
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
    d = unlock(wb) if UNLOCK else 0
    e = resort_recalls(wb)
    f = sync_weekly_review(wb)
    wb.save(XLSX)
    print(f"Recalls->Weekly_Rejected {len(a)}; Pending->Weekly_Rejected {len(b)}; "
          f"Weekly_Review dropped {c}; unlocked {d}; Recalls rows re-positioned {e}; Weekly_Review rows synced {f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
