# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-08 (c) — clear the Pending queue.

Ten Pending rows leave the queue with one archive row each in Rejected that
records the verdict. Every verdict was reached on the regulator's page (or,
for duplicates, against the published Recalls row). Nothing is deleted from an
archive, and nothing in Recalls is touched here — promotions and wording fixes
went through pipeline.agents.curator
(docs/data/agent-proposals/20261208T202000Z-nightly-operator.json).

Idempotent: a URL already gone from Pending is skipped.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
WHO = "nightly operator 2026-12-08"
DAY = "2026-12-08"

# URL fragment -> reason
VERDICTS = {
    "fiche-rappel/24304/": (
        "OUT OF SCOPE (quality / date marking) — fiche ref. 2026-12-0076 read "
        "at source: motif 'Suspicion de commercialisation de produits dont la "
        "Date Limite de Consommation (DLC) est dépassée'. Expired stock on "
        "sale at one store; no agent, toxin or foreign body is named."),
    "fiche-rappel/24244/": (
        "OUT OF SCOPE (labelling) — fiche ref. 2026-12-0017 read at source: "
        "motif 'ERREUR DE DLC', risk recorded by the regulator as 'Anomalie "
        "d'étiquetage'. A wrong use-by date on the label; no agent named."),
    "search_api_fulltext=H-0260-2027": (
        "DUPLICATE — the published copy wins. openFDA enforcement record "
        "H-0260-2027 (event 100383) is the ALDI Priano Protein Carbonara "
        "Tortelloni recall already in Recalls, dated 2026-11-17, on the FDA "
        "press release aldi-recalls-priano-protein-carbonara-tortelloni-and-"
        "priano-protein-herb-cheese-tortelloni-because. The URL on this row "
        "is a site-search query, not a notice."),
    "search_api_fulltext=H-0261-2027": (
        "DUPLICATE — the published copy wins. openFDA enforcement record "
        "H-0261-2027 (event 100383) is the ALDI Priano Protein Herb & Cheese "
        "Tortelloni recall already in Recalls, dated 2026-11-17, on the FDA "
        "press release aldi-recalls-priano-protein-carbonara-tortelloni-and-"
        "priano-protein-herb-cheese-tortelloni-because. The URL on this row "
        "is a site-search query, not a notice."),
    "alerts.food.gov.uk/article/3176/": (
        "DUPLICATE — the published copy wins. /article/3176 is the second FSA "
        "address for FSA-PRIN-32-2026 (O'Brien Fine Foods ham, Listeria "
        "monocytogenes), in Recalls dated 2026-07-01 at "
        "/news-alerts/alert/fsa-prin-32-2026. Same verdict as the operator "
        "review of 2026-08-22."),
    "alerts.food.gov.uk/article/6816/": (
        "DUPLICATE — the published copy wins. /article/6816 is the second FSA "
        "address for FSA-PRIN-38-2026 (Greencore pasta salads, Listeria "
        "monocytogenes), in Recalls dated 2026-08-07 at "
        "/news-alerts/alert/fsa-prin-38-2026. Same verdict as the morning fix "
        "pass of 2026-11-08."),
    "nvwa.nl/onderwerpen/voedselveiligheid/ziekteverwekkers": (
        "NOT A RECALL — NVWA consumer information page on bacteria in food. "
        "No product, firm, lot or date; the Product field holds page "
        "navigation text."),
    "kontrollwiki.livsmedelsverket.se/artikel/127/": (
        "NOT A RECALL — Livsmedelsverket Kontrollwiki guidance for inspectors "
        "on actions when Listeria is found in food. No product, firm, lot or "
        "date. Archived before for the same URL."),
    "mhlw.go.jp/content/001241427.pdf": (
        "STALE AND OUT OF SCOPE — the MHLW English notice on the 2024 "
        "Kobayashi Pharmaceutical red-yeast-rice dietary supplements. Not a "
        "2026 recall, and 'Mold' is not what the notice gives as the hazard. "
        "Archived twice before for the same URL."),
    "post-consumer-brands-recalls-select-cereal-products": (
        "OUT OF SCOPE — FDA notice of 2026-12-07 read at source: 'Due to a "
        "Potential Choking Hazard'; a cutting fault produced hard, compressed "
        "clumps of the cereal itself. Not a pathogen, toxin, chemical or "
        "foreign material; the hazard is the product's own texture."),
}


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    ws = wb["Pending"]
    head = [c.value for c in ws[1]]
    ucol = head.index("URL") + 1
    arch = wb["Rejected"]
    ahead = [c.value for c in arch[1]]

    moved, gone = 0, []
    for frag, why in VERDICTS.items():
        hit = [r for r in range(2, ws.max_row + 1)
               if frag in str(ws.cell(r, ucol).value or "")]
        if not hit:
            print(f"SKIP (not in Pending): {frag}")
            continue
        reason = f"{WHO}: {why}"
        for r in hit:
            src = {h: ws.cell(r, i + 1).value for i, h in enumerate(head)}
            out = []
            for h in ahead:
                if h in ("RejectReason", "RejectionReason"):
                    out.append(reason)
                elif h == "RejectedBy":
                    out.append(WHO)
                elif h in ("RejectedAt", "Week_Added"):
                    out.append(DAY)
                elif h == "Status":
                    out.append("rejected")
                elif h == "Reviewed":
                    out.append("Y")
                else:
                    out.append(src.get(h, ""))
            arch.append(out)
            gone.append(r)
            moved += 1
    for r in sorted(set(gone), reverse=True):
        ws.delete_rows(r, 1)
    wb.save(XLSX)
    wb.close()
    print(f"PENDING_ARCHIVED={moved}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
