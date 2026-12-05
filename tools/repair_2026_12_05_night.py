# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-05. Base: main at 9185f85 (21:11 Athens).

Most of this repeats the 2026-12-04 review (PR #65), which was not merged: the
same rows were still wrong on main tonight. Each was checked again before replay.

Does only what the curator cannot; never deletes a row from the register
(rows MOVE from Pending/Recalls to Rejected with a written reason).

    python tools/repair_2026_12_05_night.py --phase reject     # Pending -> Rejected
    python tools/repair_2026_12_05_night.py --phase unpublish  # Recalls -> Rejected, stale Weekly_Review mirrors -> Weekly_Rejected
    python tools/repair_2026_12_05_night.py --phase mirror     # Weekly_Review URL follows Recalls
    python tools/repair_2026_12_05_night.py --phase stamps     # stale cleanup stamps
    python tools/repair_2026_12_05_night.py --phase sort       # Recalls newest-first
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-05"
BY = "nightly operator review 2026-12-05"
RC = "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne"

PENDING_REJECTS = {
    RC % 24244:
        f"out of scope — {BY}: labelling error, not a hazard finding. Fiche 24244 (ref "
        "2026-12-0017 version 1, 02/12/2026), read by the operator on 2026-12-03 (not re-read tonight): 'FILET DE "
        "SAUMON SOUS VIDE', sold by Supermarché Match Jarny; Motif 'ERREUR DE DLC (le produit a "
        "été étiqueté avec une DLC au 29/12/2026 au lieu du 04/12/202)'; Risques encourus "
        "'Anomalie d'étiquetage'. No pathogen was found or named. Labelling is outside the AFTS "
        "scope. Same verdict as the 2026-12-03 and 2026-12-04 reviews (PRs #64, #65, not merged).",
    "https://alerts.food.gov.uk/article/3176/OBrien-Fine-Foods-recalls-ham-products-because-of-possible-contamination-with-Listeria-monocytogenes":
        f"duplicate — {BY}: the FSA /article/<id>/<slug> address of FSA-PRIN-32-2026, published "
        "since 2026-07-01 at /news-alerts/alert/fsa-prin-32-2026 (O'Brien Fine Foods, Brady "
        "Family / Deluxe sliced ham, Listeria monocytogenes) — confirmed against the Recalls "
        "sheet tonight. Archived as 'duplicate_already_approved' on 2026-08-22; that reason "
        "still holds. The row has no Date. alerts.food.gov.uk was not readable from this session.",
    "https://www.aesan.gob.es/alertas/2025_55_Amp":
        f"stale — {BY}: AESAN alert 2025_55 (extension), 'Ref. ES2025/648', Listeria "
        "monocytogenes in a meat product from Spain — a 2025 alert, by its own number and "
        "reference. The row has no Date, no Company, and its Product is the page's navigation "
        "text ('arrow_back Volver atrás ...'). www.aesan.gob.es was not reachable from this "
        "session; the verdict rests on the alert's own year in the URL and the reference "
        "captured in the row's Notes.",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/green-lumber-holdings-llc-issues-recall-and-consumer-safety-alert":
        f"out of scope — {BY}: FDA classes this firm's product as a DRUG, not a food or a "
        "dietary supplement. openFDA drug enforcement, read by the operator on 2026-12-01: "
        "recall D-0304-2026, product_type 'Drugs', Class I, 'Green Lumber Natural Fuel For Men "
        "capsule', reason 'Marketed without an Approved NDA/ANDA: FDA analysis found this "
        "product to contain tadalafil'. The row has no Date and no hazard, and its Product and "
        "Reason are the page headline. Re-queued again by the FDA HTML fallback.",
    "https://nafdac.gov.ng/public-alert-no-023-2026-alert-on-counterfeit-brands-of-proguanil-projeanil-and-re-granil-tablet-b-p-100mg-with-fake-nafdac-registration-number-04-6433-found-in-nigeria/":
        f"out of scope — {BY}: counterfeit MEDICINE (Proguanil tablets B.P. 100 mg), not a food. "
        "Re-queued again by the Africa news gap-finder; it has been archived on every earlier "
        "night for the same reason.",
    "https://data.food.gov.uk/food-alerts/id.html?_limit=100&_offset=0&_sort=-created&_sort=notation&_view=full":
        f"duplicate — {BY}: the URL is the FSA linked-data LISTING of all alerts, not a recall "
        "page. The row's own Notes name the alert: FSA-PRIN-50-2026, SuperValu and Centra salmon "
        "and prawn cocktail products, Listeria monocytogenes — published since 2026-10-21 at "
        "https://alerts.food.gov.uk/news-alerts/alert/fsa-prin-50-2026 (confirmed against the "
        "Recalls sheet tonight). Still in Pending from the Tavily gap-finder run of 2026-12-04; rejected on 2026-12-03 and 2026-12-04 (PRs not merged).",
    "https://www.mpi.govt.nz/news/media-releases/recall-of-peaches-imported-from-the-usa-due-to-the-possible-presence-of-salmonella-enteritidis":
        f"stale — {BY}: an MPI media release from August 2020 (the Prima Wawona peach recall "
        "linked to the US Salmonella Enteritidis outbreak; the release says the peaches were sold "
        "'from 10 July to 25 August 2020', and RNZ reported the recall on 27 August 2020). The "
        "row has no Date and no Company. mpi.govt.nz is not reachable from this session: the "
        "year rests on the search-engine capture of the release and the contemporaneous press, "
        "not on a read of the page. Queued by the Tavily gap-finder on 2026-12-04; same verdict as the 2026-12-04 review (PR #65, not merged).",
    "https://www.mhlw.go.jp/content/001241427.pdf":
        f"stale — {BY}: MHLW's English notice on the Kobayashi Pharmaceutical red yeast rice "
        "(beni-koji) supplements, the recall of March 2024. The row has no Date and no Company, "
        "its Product is the notice's advice text, and 'Mold' is the extractor's reading of 'red "
        "mold rice', not a hazard finding. Archived twice before on this URL (Rejected, "
        "Weekly_Rejected). mhlw.go.jp is not reachable from this session: the identification "
        "rests on the search-engine capture of the PDF and the row's own text. Queued by the "
        "Tavily gap-finder at 20:11 UTC.",
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/novacab-sapi-de-cv-recalls-multiple-cake-products-because-possible-health-risk":
        f"stale and out of scope — {BY}: a 2025 allergen-labelling recall. openFDA food "
        "enforcement, read by the operator tonight: recalling_firm 'NOVACAB SAPI DE CV', event "
        "97244, recall numbers H-0338-2025 to H-0346-2025 (Suspiros cakes), reason_for_recall "
        "'Multiple cake products contain goat milk, which was labeled as milk' (the last word in quotation marks), Class III, "
        "recall_initiation_date 20250627, report_date 20250806. No pathogen or contaminant is "
        "named; allergen/labelling is outside the AFTS scope and the recall is 17 months old. "
        "The row has no Date and no hazard and its Product and Reason are the page headline. "
        "Queued by the FDA HTML fallback on 2026-12-05; fda.gov itself returned 401 here.",
}

UNPUBLISH = {
    RC % 24236:
        f"removed from Recalls — {BY}: duplicate of fiche 24247, published side by side as two "
        "identical Tier-1 rows (same Company, Product, Pathogen, Reason and Date). RappelConso "
        "issued this La Ferme de Charlin recall twice on 02/12/2026 — fiche 24236 (ref "
        "2026-12-0011) and fiche 24247 (ref 2026-12-0020). Both re-read tonight (2026-12-05): same title "
        "('Tartinables, lentilles et pois chiches cuisinés'), same brand, same three pack sizes, "
        "'Tous les lots', same sale period (01/10/2023 to 17/10/2026), same motif and risk. "
        "24236 carries one identifier ('41049002', the processor's health mark, not a GTIN); "
        "24247 carries the four GTINs, so 24247 is the copy that stays published. Same verdict "
        "as the 2026-12-02, 2026-12-03 and 2026-12-04 operator reviews (PRs #63, #64, #65, not merged).",
    # Mirrors only: rows that are in Weekly_Review but no longer in Recalls.
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/laubs-feeding-cubing-inc-expands-recall-grade-mini-hay-cubes-and-mini-3-way-mix-hay-cubes-because":
        f"mirror of a row already removed from Recalls — {BY}: Laub's Feeding & Cubing hay cubes "
        "are livestock feed (Rejected: 'not a food product: out of scope ... Product Type: Animal "
        "& Veterinary / Livestock Feed'). The Recalls row is gone; this Weekly_Review copy was "
        "left in the weekly mail queue.",
    "https://www.salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf":
        f"mirror of a row un-published by the morning fix 2026-12-03 — {BY}: the Recalls row "
        "(Poggino Salumi, the REVOCATION of a recall published as a Salmonella recall) was "
        "moved to Rejected; this Weekly_Review copy was left behind.",
}

MIRROR_URL = {RC % 24215: RC % 24225}
STAMP_FICHES = (24225, 24296, 24282, 24284, 24286, 24287, 24288, 24300, 24276, 24272, 24269, 24267, 24266, 24264, 24262, 24261)


def _head(ws):
    return [c.value for c in ws[1]]


def _key(u):
    from pipeline.merge_master import _normalize_url_for_dedup
    return _normalize_url_for_dedup(str(u or "").strip())


def _archive_row(arch, src_head, vals, why):
    first = dict(zip(src_head, vals))
    out = []
    for h in _head(arch):
        if h in ("RejectReason", "RejectionReason"):
            out.append(why)
        elif h == "RejectedBy":
            out.append(BY)
        elif h in ("RejectedAt", "Week_Added"):
            out.append(TODAY)
        elif h == "Status":
            out.append("rejected")
        elif h == "Reviewed":
            out.append("Y")
        else:
            out.append(first.get(h, ""))
    arch.append(out)


def reject(wb):
    ws, arch = wb["Pending"], wb["Rejected"]
    head = _head(ws)
    iu, ipr = head.index("URL"), head.index("Product")
    keys = {_key(u): w for u, w in PENDING_REJECTS.items()}
    n = 0
    for r in range(ws.max_row, 1, -1):
        vals = [c.value for c in ws[r]]
        why = keys.get(_key(vals[iu])) if vals[iu] else None
        if why:
            _archive_row(arch, head, vals, why)
            ws.delete_rows(r, 1)
            n += 1
            print(f"  Pending:{r} -> Rejected: {str(vals[ipr])[:60]}")
    print(f"REJECTED={n}")


def unpublish(wb):
    ws, arch = wb["Recalls"], wb["Rejected"]
    head = _head(ws)
    iu = head.index("URL")
    n = 0
    for url, why in UNPUBLISH.items():
        for r in range(ws.max_row, 1, -1):
            vals = [c.value for c in ws[r]]
            if _key(vals[iu]) == _key(url):
                _archive_row(arch, head, vals, why)
                ws.delete_rows(r, 1)
                n += 1
                print(f"  Recalls:{r} -> Rejected: {url}")
    # The Weekly_Review mirror of an un-published row is ARCHIVED to
    # Weekly_Rejected with the same reason, not dropped: no row is deleted.
    wr, warch = wb["Weekly_Review"], wb["Weekly_Rejected"]
    wh = _head(wr)
    why_by_key = {_key(u): w for u, w in UNPUBLISH.items()}
    for r in range(wr.max_row, 1, -1):
        vals = [c.value for c in wr[r]]
        why = why_by_key.get(_key(vals[wh.index("URL")]))
        if why:
            _archive_row(warch, wh, vals, why)
            wr.delete_rows(r, 1)
            print(f"  Weekly_Review:{r} -> Weekly_Rejected (mirror row)")
    print(f"UNPUBLISHED={n}")


def mirror(wb):
    wr = wb["Weekly_Review"]
    wh = _head(wr)
    iu = wh.index("URL") + 1
    n = 0
    for r in range(2, wr.max_row + 1):
        for old, new in MIRROR_URL.items():
            if _key(wr.cell(r, iu).value) == _key(old):
                wr.cell(r, iu).value = new
                n += 1
                print(f"  Weekly_Review:{r} URL -> {new}")
    print(f"MIRRORED={n}")


def stamps(wb):
    """Drop the 'needs cleanup' stamps from the rows the curator translated tonight."""
    ws = wb["Recalls"]
    h = _head(ws)
    iu, inn = h.index("URL") + 1, h.index("Notes") + 1
    want = {_key(RC % n) for n in STAMP_FICHES}
    n = 0
    for r in range(2, ws.max_row + 1):
        if _key(ws.cell(r, iu).value) not in want:
            continue
        cur = str(ws.cell(r, inn).value or "")
        new = cur
        for s in ("[needs cleanup: Product not in English]",
                  "[needs cleanup: Reason not in English]",
                  "[needs cleanup: Company/Brand not in English]"):
            new = new.replace(s, "")
        new = " ".join(new.split())
        if new != cur:
            ws.cell(r, inn).value = new
            n += 1
    print(f"STAMPS_CLEARED={n}")


def sort(wb):
    ws = wb["Recalls"]
    idate = _head(ws).index("Date")
    rows = [[c.value for c in row] for row in ws.iter_rows(min_row=2)]
    keyed = sorted(range(len(rows)),
                   key=lambda i: (str(rows[i][idate] or "")[:10], -i), reverse=True)
    if keyed == list(range(len(rows))):
        print("SORT: already newest-first")
        return
    for ri, i in enumerate(keyed, start=2):
        for ci, v in enumerate(rows[i], start=1):
            ws.cell(ri, ci).value = v
    print(f"SORT: {sum(1 for a, b in zip(keyed, range(len(rows))) if a != b)} rows moved")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True,
                    choices=("reject", "unpublish", "mirror", "stamps", "sort"))
    a = ap.parse_args()
    wb = openpyxl.load_workbook(XLSX)
    globals()[a.phase](wb)
    wb.save(XLSX)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
