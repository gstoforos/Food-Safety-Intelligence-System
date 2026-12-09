# -*- coding: utf-8 -*-
"""Nightly operator review 2026-12-09 — clear the Pending queue.

Eleven Pending rows leave the queue with one archive row each in Rejected
that records the verdict. Verdicts were reached on the regulator's page
tonight where the host is reachable from the review session; where it is not
(NAFDAC, Livsmedelsverket Kontrollwiki, MHLW), the row repeats a URL already
rejected on an earlier night for the reason given, and that verdict is
honoured. Nothing is deleted from an archive and nothing in Recalls is
touched here.

Same mechanics as the 2026-12-08 nightly script (PR #69), which was never
merged — so several verdicts below replay last night's.

Idempotent: a URL already gone from Pending is skipped.
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
WHO = "nightly operator 2026-12-09"
DAY = "2026-12-09"

# URL fragment -> reason
VERDICTS = {
    "fiche-rappel/24304/": (
        "OUT OF SCOPE (quality / date marking) — fiche ref. 2026-12-0076 re-read "
        "tonight: motif 'Suspicion de commercialisation de produits dont la Date "
        "Limite de Consommation (DLC) est dépassée'. Expired stock on sale; no "
        "agent, toxin or foreign body is named."),
    "fiche-rappel/24244/": (
        "OUT OF SCOPE (labelling) — fiche ref. 2026-12-0017 re-read tonight: "
        "motif 'ERREUR DE DLC'; the regulator records a labelling anomaly. A "
        "wrong use-by date on the label; no agent named."),
    "search_api_fulltext=H-0260-2027": (
        "DUPLICATE — the published copy wins. openFDA record H-0260-2027 is the "
        "ALDI Priano Protein Carbonara Tortelloni recall already in Recalls, "
        "dated 2026-11-17, on the FDA press release aldi-recalls-priano-protein-"
        "carbonara-tort…. The URL on this row is a site-search query, not a notice."),
    "search_api_fulltext=H-0261-2027": (
        "DUPLICATE — the published copy wins. openFDA record H-0261-2027 is the "
        "ALDI Priano Protein Herb & Cheese Tortelloni recall already in Recalls, "
        "dated 2026-11-17 (same FDA press release, both products on one row). "
        "The URL on this row is a site-search query, not a notice."),
    "alerts.food.gov.uk/article/3176/": (
        "DUPLICATE — /article/3176 is the second FSA address for FSA-PRIN-32-2026 "
        "(O'Brien Fine Foods ham, Listeria monocytogenes), published in Recalls "
        "dated 2026-07-01 at /news-alerts/alert/fsa-prin-32-2026."),
    "alerts.food.gov.uk/article/6816/": (
        "DUPLICATE — /article/6816 is the second FSA address for FSA-PRIN-38-2026 "
        "(Greencore pasta salads, Listeria monocytogenes), published in Recalls "
        "dated 2026-08-07 at /news-alerts/alert/fsa-prin-38-2026."),
    "kontrollwiki.livsmedelsverket.se/artikel/127/": (
        "NOT A RECALL — Livsmedelsverket Kontrollwiki guidance for inspectors on "
        "actions when Listeria is found in food; no product, firm, lot or date. "
        "Rejected on earlier nights for the same URL; host unreachable tonight, "
        "earlier verdict honoured."),
    "mhlw.go.jp/content/001241427.pdf": (
        "STALE — MHLW notice on the 2024 Kobayashi Pharmaceutical red-yeast-rice "
        "supplements, not a 2026 recall. Rejected at least three times before "
        "for the same URL; host unreachable tonight, earlier verdict honoured."),
    "post-consumer-brands-recalls-select-cereal-products": (
        "OUT OF SCOPE — FDA notice of 2026-12-07 re-read tonight: 'Due to a "
        "Potential Choking Hazard' from hard clumps of the cereal itself. Not a "
        "pathogen, toxin, chemical or foreign material."),
    "nafdac.gov.ng/public-alert-no-023-2026": (
        "OUT OF SCOPE (not food) — NAFDAC public alert 023/2026 on counterfeit "
        "proguanil 100 mg tablets (an antimalarial medicine), as the row's own "
        "Product and the regulator's URL slug state. Rejected on 2026-12-07 for "
        "the same reason; host unreachable tonight, earlier verdict honoured."),
    "food.gov.uk/news-alerts/alert/fsa-prin-41-2025": (
        "STALE / NOT VERIFIABLE — FSA reference FSA-PRIN-41-2025 is a 2025 alert, "
        "and the URL returned HTTP 410 Gone tonight. The row has no Date; the "
        "'outbreak' in Reason is not on any page that resolves. No La Sovrana "
        "Friarielli recall is in Recalls."),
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
