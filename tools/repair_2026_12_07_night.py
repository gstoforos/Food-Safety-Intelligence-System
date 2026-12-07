# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-07. Base: main at f25751e (21:11 Athens).

PR #67 (2026-12-06) and #47-#66 are still unmerged, so their fixes were still
missing on main tonight. Each replayed verdict was re-checked tonight where the
source was reachable (rappel.conso.gouv.fr yes; fda.gov returned 401; blv.admin.ch,
recallswiss.admin.ch, aesan.gob.es, cdc.gov, fsai.ie not reachable).

Never deletes a row: rows MOVE from Pending/Recalls to Rejected with a written reason.

    python tools/repair_2026_12_07_night.py --phase reject
    python tools/repair_2026_12_07_night.py --phase unpublish
    python tools/repair_2026_12_07_night.py --phase mirror
    python tools/repair_2026_12_07_night.py --phase stamps
    python tools/repair_2026_12_07_night.py --phase sort
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-07"
BY = "nightly operator review 2026-12-07"
RC = "https://rappel.conso.gouv.fr/fiche-rappel/%s/interne"
PRIOR = " Same verdict as the 2026-12-06 review (PR #67, not merged)."

PENDING_REJECTS = {
    RC % 24244:
        f"out of scope — {BY}: labelling error, not a hazard finding. Fiche 24244 (ref "
        "2026-12-0017): product 'FILET DE SAUMON', Motif 'ERREUR DE DLC (le produit a été "
        "étiqueté avec une DLC au 29/12/2026 au lieu du 04/12/202)'; Risques encourus "
        "'Anomalie d'étiquetage'. No pathogen named. Labelling is outside the AFTS scope." + PRIOR,
    "https://www.fda.gov/food/outbreaks-foodborne-illness/outbreak-investigation-salmonella-deep-brand-frozen-products-july-2025":
        f"stale — {BY}: FDA page on a CLOSED 2025 outbreak investigation (Deep-brand frozen "
        "sprouted beans, Salmonella Anatum, July 2025; last update 25 September 2025, status "
        "'Ended', read on fda.gov on 2026-12-06). fda.gov returned 401 tonight; the URL slug "
        "itself carries 'july-2025'. The row's Date is the scrape date." + PRIOR,
    "https://www.cdc.gov/mmwr/volumes/75/wr/mm7547a2.htm":
        f"out of scope — {BY}: not a food event. The row's own Company/Notes carry the MMWR "
        "title 'Outbreak of Shiga Toxin-Producing Escherichia coli O157:H7 Infections "
        "Associated with Untreated Recreational Water — California, June-July 2025'. "
        "Recreational water, 2025. www.cdc.gov not reachable from this session." + PRIOR,
    "https://www.aesan.gob.es/alertas/2025_55_Amp":
        f"stale — {BY}: AESAN alert 2025_55 extension, 'Ref. ES2025/648' — a 2025 alert by its "
        "own number and reference. No Date, no Company; Product is page navigation text "
        "('arrow_back Volver atrás'). aesan.gob.es not reachable from this session." + PRIOR,
    "https://www.aesan.gob.es/alertas/2026_87_ampliacion":
        f"duplicate — {BY}: an 'Ampliación de información' (update) of AESAN alert 2026_87, "
        "which is already published in Recalls (https://www.aesan.gob.es/alertas/2026_87, "
        "2026-11-20, Salmonella Enteritidis in eggs from Spain). Both carry the same reference "
        "'Ref. ES2026/711' in their captured text, so this is the same event, not a new one. "
        "The Pending row is in Spanish with no Company. aesan.gob.es not reachable from this "
        "session; the verdict rests on the shared reference number held in both rows.",
    RC % 24304:
        f"out of scope — {BY}: sale of product past its use-by date, no hazard found. Fiche "
        "24304 (ref 2026-12-0076), read tonight: 'Foie gras de canard entier mi-cuit - Pot en "
        "verre 180g', Eco +, Motif 'Suspicion de commercialisation de produits dont la Date "
        "Limite de Consommation (DLC) est dépassée', lot EMB243288, DLC 28/04/2026 and "
        "05/05/2026. No organism or contaminant named; a stock-rotation/date failure.",
    RC % 24305:
        f"out of scope — {BY}: NOT A FOOD, and the row's product does not match the page. The "
        "row says 'aromatic jieling'; fiche 24305 (ref 2026-12-0077), read tonight, is "
        "'Boules de naphtaline (100 g)' (mothballs), category 'Autres' / 'Divers', GTIN "
        "6923481810255, lot 93237-A2BE, sold by Les petits bazars in La Réunion; risks "
        "'Asphyxie', 'Étouffement', 'Risque chimique'. A non-food article.",
    "https://www.gov.pl/web/gis/ostrzezenie-publiczne-dotyczace-wyrobu-do-kontaktu-z-zywnoscia-migracja-olowiu-z-talerzy-obiadowych":
        f"out of scope — {BY}: food-contact material, not a food. GIS public warning title "
        "(held in the row): 'Ostrzeżenie publiczne dotyczące wyrobu do kontaktu z żywnością: "
        "migracja ołowiu z talerzy obiadowych' — lead migration from dinner plates. Non-food "
        "articles are outside the AFTS scope (same class as the ceramic-plate rows named in "
        "the curator's scope rule).",
    "https://nafdac.gov.ng/public-alert-no-023-2026-alert-on-counterfeit-brands-of-proguanil-projeanil-and-re-granil-tablet-b-p-100mg-with-fake-nafdac-registration-number-04-6433-found-in-nigeria/":
        f"out of scope — {BY}: a medicine, not a food. NAFDAC Public Alert No. 023/2026 "
        "(title held in the row and in the URL): counterfeit proguanil antimalarial tablets "
        "(Projeanil, Re-granil, 100 mg) with a fake registration number. Pathogen field held "
        "'Fake NAFDAC Registration Number'.",
    "https://alerts.food.gov.uk/article/3176/OBrien-Fine-Foods-recalls-ham-products-because-of-possible-contamination-with-Listeria-monocytogenes":
        f"duplicate — {BY}: the FSA '/article/<id>/<slug>' address of alert FSA-PRIN-32-2026 "
        "(O'Brien Fine Foods ham, Listeria monocytogenes), which is published in Recalls at "
        "https://alerts.food.gov.uk/news-alerts/alert/fsa-prin-32-2026 (2026-07-01). This exact "
        "URL was already rejected as 'duplicate_already_approved' and re-arrived tonight from "
        "the Tavily gap-finder with no date.",
    "https://alerts.food.gov.uk/article/6816/Greencore-recalls-three-pasta-products-because-of-possible-contamination-with-Listeria-monocytogenes":
        f"duplicate — {BY}: the FSA '/article/<id>/<slug>' address of alert FSA-PRIN-38-2026 "
        "(Greencore pasta, Listeria monocytogenes), published in Recalls at "
        "https://alerts.food.gov.uk/news-alerts/alert/fsa-prin-38-2026 (2026-08-07). Already "
        "rejected as a duplicate on 2026-11-08; re-arrived tonight from the Tavily gap-finder.",
    "https://www.nvwa.nl/onderwerpen/voedselveiligheid/ziekteverwekkers-in-levensmiddelen/ziekteverwekkers":
        f"not a recall — {BY}: an NVWA topic page on pathogens in food ('Bacteriën als "
        "Campylobacter, Salmonella en Listeria monocytogenes kunnen mensen ziek maken', held in "
        "the row). No product, company, date or event. Tavily gap-finder.",
    "https://kontrollwiki.livsmedelsverket.se/artikel/127/atgarder-vid-fynd-av-listeria-i-livsmedel":
        f"not a recall — {BY}: a Livsmedelsverket Kontrollwiki guidance article ('Åtgärder vid "
        "fynd av Listeria i livsmedel', held in the row's Company field). Inspector guidance, "
        "no product or event. Tavily gap-finder.",
    "https://www.mhlw.go.jp/content/001241427.pdf":
        f"stale — {BY}: MHLW's English notice on the Kobayashi Pharmaceutical red yeast rice "
        "(beni-koji) supplements, the March 2024 recall. No Date, no Company; Product is the "
        "notice's advice text and 'Mold' is the extractor's reading of 'red mold rice'. Rejected "
        "on this URL several times before (latest the 2026-12-06 review); re-arrived tonight "
        "from the Tavily gap-finder. mhlw.go.jp not reachable from this session.",
}

UNPUBLISH = {
    RC % 24236:
        f"removed from Recalls — {BY}: duplicate of fiche 24247, published side by side as two "
        "identical rows (same Company, Product, Pathogen, Reason, Date). Fiche 24236 (ref "
        "2026-12-0011, 02/12/2026), re-read tonight: La Ferme de Charlin, the same three "
        "products, 'Tous les lots', sale 'Du 01/10/2023 au 17/10/2026', risk 'Clostridium "
        "botulinum (agent responsable du botulisme)'; identifier '41049002' is the health "
        "mark, not a GTIN. Fiche 24247 carries the four GTINs and stays published." + PRIOR,
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/laubs-feeding-cubing-inc-expands-recall-grade-mini-hay-cubes-and-mini-3-way-mix-hay-cubes-because":
        f"mirror of a row already removed from Recalls — {BY}: Laub's hay cubes are livestock "
        "feed (Rejected: 'not a food product'). The Recalls row is gone; this Weekly_Review "
        "copy was left in the weekly queue." + PRIOR,
    "https://www.salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/REVOCADIRICHIAMO_1796052800.pdf":
        f"mirror of a row un-published by the morning fix 2026-12-03 — {BY}: the Recalls row "
        "(Poggino Salumi, the REVOCATION of a recall) was moved to Rejected; this "
        "Weekly_Review copy was left behind." + PRIOR,
}

MIRROR_URL = {RC % 24215: RC % 24225}
STAMP_FICHES = (24225, 24296, 24282, 24284, 24286, 24287, 24288, 24300, 24309, 24297)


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
