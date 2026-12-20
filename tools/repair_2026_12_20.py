# -*- coding: utf-8 -*-
"""Morning fix 2026-12-20.

THE ONE THAT MATTERED
---------------------
`https://www.cfs.gov.hk/tc_chi/` — the Centre for Food Safety's home page in
traditional Chinese — reached Recalls this morning as a Tier 1 Listeria
recall, with Product "主頁 - CFS" ("Homepage - CFS") and Company = Brand =
"食物安全中心" (the Centre itself). Reviewer 1 had archived it on discovery
("无法找到官方监管页面" — could not find the official regulatory page) and
`promote_gate_passing` re-promoted it at 04:27 UTC because `publish_blockers`
raised nothing against a bare language root. It was live in
docs/data/recalls.json and on docs/2026-W51.html.

What it was a garbled echo of is already published, correctly, from the
regulator's own notice: CFIA RA-83110, La Leyenda brand sheep cheese with
Espelette pepper, Listeria monocytogenes, 2026-12-12 (Recalls). So the fix is
a removal, not a repair: the row names no recall of its own, its verdict was
right, and the register already holds the recall.

The gate learned the shape in the same commit (pipeline/_publish_gate.py,
_is_language_root): a path that is nothing but a language segment is the
site's front door. Held by tests/test_morning_fix_2026_12_20.py.

ALSO IN THIS PASS
-----------------
* The five live [needs cleanup] rows translated against the authority's own
  page — three CAA (JP) notices and one CFS (HK) brand. CFS's English page
  says in as many words "Name not available in English" for both the product
  and the brand, so the brand is romanised, not invented.
* CAA 00000036322: the hazard was written "Foreign material (suspected
  juvenile pufferfish)". The notice says 有毒部位のひれの混入 — the toxic
  part, the fin, got into the product. Not a juvenile fish. Corrected.
* Weekly_Rejected: a CFIA row carrying four provinces in Region, and an ANSA
  (MD) row sharing a reused notice slug with a different published recall.
* Pending: the Danish chamomile row's hazard was in Danish, so no subscriber
  alert could reach it; the Ruokavirasto row said "Infant formula" for what
  the notice calls Nuby plastic first-feeding spoons; and the USDA FSIS
  outbreak-investigations STATUS PAGE has been sitting in Pending as a recall.
"""
from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
TODAY = "2026-12-20"
STAMP = f"morning fix {TODAY}"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Company/Brand not in English]",
          "[needs cleanup: Reason not in English]")

CFS_HOME = "https://www.cfs.gov.hk/tc_chi/"

# ── Published rows: translate against the authority's own page ──────────
RECALLS_FIXES: Dict[str, Dict[str, str]] = {
    "rcl=00000036314": {
        "Company": "Saitama Yoho",
        "Brand": "Saitama Yoho",
        "Product": "Minamijujisei pure honey",
        "Reason": ("Possible contamination with foreign matter (iron filings) "
                   "— business recall registered on the Consumer Affairs "
                   "Agency portal (refund / recall)"),
        "_note": ("Product and firm romanised/translated from the CAA notice "
                  "read 2026-12-20; the page carries no English name for "
                  "either, so the firm is romanised per the operator's "
                  "2026-10-01 rule. Reason completed from the notice's own "
                  "異物（鉄粉）混入のおそれ"),
        "_orig": ('[original reason (ja): "異物（鉄粉）混入のおそれ"]'),
    },
    "rcl=00000036322": {
        "Company": "Kaneshin",
        "Brand": "Kaneshin",
        "Product": "Skinned pufferfish (mukifugu)",
        "Pathogen": "Foreign material (toxic pufferfish fin)",
        "Reason": ("A fin — a toxic part of the fish — was found mixed into "
                   "the product; business recall registered on the Consumer "
                   "Affairs Agency portal (recall)"),
        "_note": ("Product and firm romanised/translated from the CAA notice "
                  "read 2026-12-20. The hazard said 'suspected juvenile "
                  "pufferfish'; the notice says 有毒部位のひれの混入 — the "
                  "toxic part, the fin. Corrected to what the notice says"),
        "_orig": ('[original reason (ja): "有毒部位のひれの混入"]'),
    },
    "rcl=00000036312": {
        "Company": "Yamasan Shokuhin Kogyo",
        "Brand": "Yamasan Shokuhin Kogyo",
        "Product": "Kurashi Ryoko cut sweet corn, 4 pieces",
        "Reason": ("Possible contamination with metal foreign matter — "
                   "business recall registered on the Consumer Affairs "
                   "Agency portal (refund / recall)"),
        "_note": ("Product and firm romanised/translated from the CAA notice "
                  "read 2026-12-20; the page carries no English name for "
                  "either. Reason completed from the notice's own "
                  "異物（金属異物）混入のおそれ"),
        "_orig": ('[original reason (ja): "異物（金属異物）混入のおそれ"]'),
    },
    "whatsnew_fa/2026_638.html": {
        "Brand": "Hoi Mei Kai",
        "_note": ("Brand romanised from the CFS English notice read "
                  "2026-12-20, which states in as many words 'Name not "
                  "available in English' for both the product and the brand, "
                  "so no English name exists to copy"),
        "_orig": "",
    },
}


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    if notes.strip().lower() in ("", "nan", "none"):
        return ""
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def _row_dict(ws, r, col) -> Dict[str, object]:
    return {name: ws.cell(r, idx).value for name, idx in col.items()}


def _archive(wb, src: Dict[str, object], reason: str, note: str) -> None:
    """Append a verdict row to Rejected. Never edits an existing one."""
    rej = wb["Rejected"]
    rcol = _cells(rej)
    out = [None] * len(rcol)
    for name, idx in rcol.items():
        if name in src:
            out[idx - 1] = src[name]

    def put(name, value):
        if name in rcol:
            out[rcol[name] - 1] = value

    put("Notes", (note + " || " + _strip_stamps(str(src.get("Notes") or ""))).strip())
    put("Status", "rejected")
    put("RejectedBy", STAMP)
    put("RejectedAt", TODAY)
    put("RejectReason", reason)
    put("RejectionReason", reason)
    put("Reviewed", "Y")
    rej.append(out)


def _find(ws, col, marker: str, exact: bool = False):
    marker = marker.lower()
    out = []
    for r in range(2, ws.max_row + 1):
        u = str(ws.cell(r, col["URL"]).value or "").strip().lower()
        if (u == marker) if exact else (marker in u):
            out.append(r)
    return out


def fix_published_rows(wb) -> int:
    """Translate the named published rows and drop their cleanup stamps."""
    ws = wb["Recalls"]
    col = _cells(ws)
    done = 0
    for marker, spec in RECALLS_FIXES.items():
        hits = _find(ws, col, marker)
        if len(hits) != 1:
            raise SystemExit(
                f"expected exactly 1 Recalls row for {marker!r}, found "
                f"{len(hits)} — main has moved under this repair; nothing "
                f"written")
        r = hits[0]
        notes = str(ws.cell(r, col["Notes"]).value or "")
        if STAMP in notes:
            continue
        bits = [_strip_stamps(notes)]
        for field in ("Company", "Brand", "Product", "Pathogen", "Reason"):
            if field not in spec:
                continue
            old = str(ws.cell(r, col[field]).value or "")
            new = str(spec[field])
            if old != new:
                bits.append(f"[original {field.lower()}: {old}]")
                ws.cell(r, col[field]).value = new
        if spec.get("_orig"):
            bits.append(spec["_orig"])
        bits.append(f"[{STAMP}: {spec['_note']}]")
        ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
        if "LastUpdated" in col:
            ws.cell(r, col["LastUpdated"]).value = TODAY
        done += 1
    return done


def drop_cfs_home_page(wb) -> int:
    """Remove the CFS home page from Recalls and from Weekly_Review.

    Archives are append-only, so the Recalls copy's own text is appended to
    Rejected before the row goes — the register must keep the record of what
    it published, even for half a day.
    """
    ws = wb["Recalls"]
    col = _cells(ws)
    hits = _find(ws, col, CFS_HOME, exact=True)
    if len(hits) > 1:
        raise SystemExit(
            f"expected at most 1 Recalls row for {CFS_HOME}, found "
            f"{len(hits)} — main has moved; nothing written")
    done = 0
    if hits:
        src = _row_dict(ws, hits[0], col)
        _archive(
            wb, src,
            (f"{STAMP}: REMOVED FROM Recalls — the URL is the CFS home page "
             f"in traditional Chinese, not a per-recall notice (R3). Product "
             f"'主頁 - CFS' is that page's title and Company = Brand = "
             f"'食物安全中心' is the Centre for Food Safety itself, so the row "
             f"names no recall. Reviewer 1's verdict of 2026-12-14 "
             f"('无法找到官方监管页面') stands. The recall it echoes is "
             f"published from the regulator's own notice: CFIA RA-83110, "
             f"La Leyenda brand sheep cheese with Espelette pepper, Listeria "
             f"monocytogenes, 2026-12-12."),
            (f"[{STAMP}] This is the copy that was live in Recalls, "
             f"docs/data/recalls.json and docs/2026-W51.html between the "
             f"04:27 UTC promote and this repair."))
        ws.delete_rows(hits[0], 1)
        done += 1
        print("  Recalls: CFS home page row removed, text appended to Rejected")

    if "Weekly_Review" in wb.sheetnames:
        wr = wb["Weekly_Review"]
        wcol = _cells(wr)
        if "URL" in wcol:
            for r in range(wr.max_row, 1, -1):
                if str(wr.cell(r, wcol["URL"]).value or "").strip().lower() == CFS_HOME:
                    wr.delete_rows(r, 1)
                    print(f"  Weekly_Review:{r}: CFS home page row removed "
                          f"(the register no longer publishes it)")
    return done


def uphold_cfs_archive_verdict(wb) -> int:
    """The Weekly_Rejected copy was right. Say so, rather than SUPERSEDED."""
    done = 0
    for name in ("Weekly_Rejected", "Rejected"):
        if name in wb.sheetnames:
            done += _uphold_cfs_in(wb[name])
    if done:
        print(f"  {done} CFS home page archive verdict(s) upheld")
    return done


def _uphold_cfs_in(ws) -> int:
    # Weekly_Rejected is wiped after the Sunday email; the permanent
    # Rejected copy must carry the same verdict.
    col = _cells(ws)
    done = 0
    for r in range(2, ws.max_row + 1):
        if str(ws.cell(r, col["URL"]).value or "").strip().lower() != CFS_HOME:
            continue
        for field in ("RejectionReason", "RejectReason"):
            if field not in col:
                continue
            prior = str(ws.cell(r, col[field]).value or "")
            if STAMP in prior:
                continue
            ws.cell(r, col[field]).value = (
                f"[UPHELD {TODAY} — duplicate] {prior} || This verdict "
                f"stands. The copy promoted into Recalls at 04:27 UTC on "
                f"{TODAY} was removed the same morning: the URL is the CFS "
                f"home page, not a per-recall notice. The recall is published "
                f"from CFIA RA-83110 (La Leyenda sheep cheese with Espelette "
                f"pepper, Listeria monocytogenes, 2026-12-12), so this row is "
                f"a duplicate of a published recall and not a live "
                f"contradiction.").strip()
        if "Reviewed" in col:
            ws.cell(r, col["Reviewed"]).value = "Y"
        done += 1
    return done


ANSA_URL = ("https://www.ansa.gov.md/media/rechemare-retragere/"
            "atentie-rechemare-de-produs-alimentar.html-5")


def annotate_ansa_slug_collision(wb) -> int:
    """ANSA reuses one notice slug, so a shared URL is not a contradiction.

    Weekly_Rejected holds a 2026-12-19 ANSA row — bakery products, undeclared
    allergen, refused as out of scope by gap_finder/md/rules.py — whose URL
    string is also carried by a PUBLISHED 2026-11-27 Salmonella recall at a
    Bălți café. Two different notices, one reused slug. The archive row's own
    verdict is right and must not be marked SUPERSEDED; it has to say why the
    URL is shared, or test_a_recall_is_not_both_published_and_rejected reads
    it as silence.
    """
    if "Weekly_Rejected" not in wb.sheetnames:
        return 0
    ws = wb["Weekly_Rejected"]
    col = _cells(ws)
    done = 0
    for r in range(2, ws.max_row + 1):
        if str(ws.cell(r, col["URL"]).value or "").strip().lower() != ANSA_URL.lower():
            continue
        if str(ws.cell(r, col["Date"]).value or "")[:10] != "2026-12-19":
            continue
        for field in ("RejectionReason", "RejectReason"):
            if field not in col:
                continue
            prior = str(ws.cell(r, col[field]).value or "")
            if STAMP in prior:
                continue
            ws.cell(r, col[field]).value = (
                f"[UPHELD {TODAY} — duplicate URL, different notice] {prior} "
                f"|| ANSA republishes under one reused slug "
                f"(.../atentie-rechemare-de-produs-alimentar.html-5). The "
                f"recall PUBLISHED under this URL is a different notice — "
                f"2026-11-27, Cafeneaua din Bălți, Salmonella in sushi sauce, "
                f"smoked shrimp and fish fillets. This row is ANSA's "
                f"2026-12-19 pastry warning, allergen-only and out of AFTS "
                f"scope, and that verdict stands.").strip()
        if "Reviewed" in col:
            ws.cell(r, col["Reviewed"]).value = "Y"
        done += 1
    if done:
        print(f"  Weekly_Rejected: {done} ANSA slug collision annotated")
    return done


WALNUT_URL = ("https://recalls-rappels.canada.ca/en/alert-recall/"
              "various-brands-walnuts-recalled-due-shell-fragments")


def fix_region_bucket(wb) -> int:
    """Region is a bucket, not a distribution area.

    The CFIA walnut row carries 'Alberta, British Columbia, Manitoba,
    Saskatchewan' — where the product went, not which bucket the row belongs
    to. merge_master.apply_label_aliases normalises this at the writer from
    the row's own Country; a row already in the workbook needs this.
    """
    done = 0
    for name in ("Weekly_Rejected", "Rejected", "Weekly_Review", "Pending",
                 "Recalls"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        col = _cells(ws)
        if "Region" not in col or "URL" not in col:
            continue
        for r in range(2, ws.max_row + 1):
            if str(ws.cell(r, col["URL"]).value or "").strip().lower() != WALNUT_URL:
                continue
            old = str(ws.cell(r, col["Region"]).value or "")
            if old == "North America":
                continue
            ws.cell(r, col["Region"]).value = "North America"
            if "Notes" in col:
                n = str(ws.cell(r, col["Notes"]).value or "")
                ws.cell(r, col["Notes"]).value = (
                    f"{n} [{STAMP}: Region held the distribution area "
                    f"{old!r}; set to the bucket for Country 'Canada']").strip()
            done += 1
            print(f"  {name}:{r}: Region {old!r} -> 'North America'")
    return done


# ── Pending ────────────────────────────────────────────────────────────
DK_URL = ("https://www.foedevarestyrelsen.dk/nyheder/tilbagekaldte-produkter/"
          "2026/dec/tilbagekald-kamille-the")
FI_URL = ("https://www.ruokavirasto.fi/elintarvikkeet/ohjeita-kuluttajille/"
          "takaisinvedot-2023-/paivitys-18.11.2026-muovisessa-ensilusikassa-"
          "kontaktimateriaalivirhe")
FSIS_LISTING = ("https://www.fsis.usda.gov/food-safety/"
                "foodborne-illness-and-disease/outbreaks/"
                "outbreak-investigations-response")

IT_LITHIUM_URL = ("https://www.salute.gov.it/new/sites/default/files/"
                  "external_data/avvisi_sicurezza_alimentare/"
                  "Cartello%20di%20richiamo_Gocce%20di%20Litio%20spray_"
                  "1796640015.pdf")
ES_2026_26_URL = "https://www.aesan.gob.es/en/alertas/2026_26"
ES_2025_55_URL = "https://www.aesan.gob.es/alertas/2025_55_Amp"

GOMACRO_URL = ("https://www.fda.gov/safety/recalls-market-withdrawals-"
               "safety-alerts/gomacro-voluntarily-recalls-select-lots-"
               "cherries-berries-macrobar-and-breakfast-variety-pack-due")

PENDING_FIXES = {
    GOMACRO_URL: {
        "Company": "GoMacro",
        "Date": "2026-12-18",
        "Product": ("Cherries + Berries MacroBar; Breakfast Variety Pack "
                    "(select lots)"),
        "Pathogen": "Foreign material (cherry pits)",
        "Reason": ("Possible presence of cherry pits or pit fragments, which "
                   "could pose a choking risk or cause a dental injury."),
        "_note": ("Arrived 2026-12-19 as an unenriched FDA HTML-fallback "
                  "title row (status pending_enrichment) whose Product was "
                  "the headline cut at 'Due' and whose Pathogen and Date were "
                  "empty — pipeline.enrich_pending_offline left it alone "
                  "because no hazard term is in the row's own text. Date, "
                  "product, hazard and reason read off FDA's own recall "
                  "listing (stored copy retrieved 2026-12-19 11:54 UTC), "
                  "where the entry is dated 12/18/2026"),
        "_orig": "",
        "_status": "pending",
    },
    IT_LITHIUM_URL: {
        "Reason": ("Withdrawal from the market because of the presence of an "
                   "unauthorized substance (lithium) in food supplements."),
        "_note": ("Reason was in Italian, which is what the "
                  "Reason-not-in-English cleanup stamp was for. Translated "
                  "faithfully; the hazard itself is reachable by a "
                  "subscriber alert as of this commit (tools/alert_vocab.py, "
                  "'Heavy metals' gained 'lithium'/'litio')"),
        "_orig": ('[original reason (it): "Ritiro dal mercato del prodotto '
                  'per presenza di una sostanza non autorizzata (litio) in '
                  'integratori alimentari."]'),
    },
    ES_2026_26_URL: {
        "Product": ("Further information on the alert concerning Listeria "
                    "monocytogenes in a meat product from Spain "
                    "(Ref. ES2025/648)"),
        "_note": ("Product was the AESAN page's own back-link chrome "
                  "('arrow_back Volver atras') followed by its heading — "
                  "page debris, not a food, and what the "
                  "Product-not-in-English cleanup stamp was reacting to. "
                  "Replaced "
                  "with the heading in English and left in Pending: the row "
                  "still names no firm and no product, so the publish gate "
                  "holds it. AESAN's own page has to be read before this one "
                  "can publish"),
        "_orig": "",
    },
    ES_2025_55_URL: {
        "Product": ("Further information on the alert concerning Listeria "
                    "monocytogenes in a meat product from Spain "
                    "(Ref. ES2025/648)"),
        "_note": ("Same page debris as the 2026_26 row above, on AESAN's "
                  "2025_55_Amp extension notice. Left in Pending for the "
                  "same reason"),
        "_orig": "",
    },
    DK_URL: {
        "Pathogen": "Pyrrolizidine alkaloids exceeding limit",
        "Reason": ("High content of pyrrolizidine alkaloids (PA) in the "
                   "product. Foods with a high content of pyrrolizidine "
                   "alkaloids can be harmful if eaten or drunk often. It is "
                   "important to limit our intake of these substances."),
        "_note": ("Hazard was written in Danish ('Pyrrolizidin alkaloider "
                  "exceeding limit'), which no term in tools/alert_vocab.py "
                  "matches, so the publish gate held the row as unalertable. "
                  "The vocabulary already offers 'Pyrrolizidine alkaloids'; "
                  "the defect was the language, not the vocabulary. Reason "
                  "was half Danish and is now translated in full"),
        "_orig": ('[original pathogen (da): "Pyrrolizidin alkaloider '
                  'exceeding limit"] [original reason (da): "Fødevarer med '
                  'et højt indhold af pyrrolizin alkaloider kan være '
                  'skadelige for dig, hvis du spiser eller drikker dem ofte."]'),
    },
    FI_URL: {
        "Date": "2026-11-18",
        "Product": ("Nuby plastic first-feeding spoons, pack of 3 (food "
                    "contact material)"),
        "Reason": ("Bisphenol AF (BPAF) migrating from the spoon above the "
                   "legal limit, found in German official sampling; the "
                   "product does not meet the requirements for food contact "
                   "materials. Also sold through the Lastentarvike chain."),
        "_note": ("Product said 'Infant formula'. Ruokavirasto's notice, read "
                  "2026-12-20, recalls Nuby plastic first-feeding spoons "
                  "('ensilusikat'), sold in threes — a food contact article, "
                  "not a food. Date said 2026-12-18; the notice is headed "
                  "'Paivitys 18.11.2026' and the page is dated 19 November "
                  "2026, the original notice 11.11.2026, so 2026-12-18 was "
                  "18.11 read as a December day. Same product issue as the "
                  "published BVL (DE) row of 2026-11-12 (Rossmann / Nuby "
                  "baby spoons, bisphenol AF), which is this register's "
                  "precedent for publishing a food-contact-material recall"),
        "_orig": "",
    },
}


def fix_pending_rows(wb) -> int:
    done = 0
    for url, spec in PENDING_FIXES.items():
        pend = wb["Pending"]
        hits = [(pend, r) for r in _find(pend, _cells(pend), url, exact=True)]
        if not hits:
            # Rebuild 2026-12-20: main's own pipeline promoted the row after
            # this patch was written, uncorrected. Apply the same correction
            # where it now lives.
            for name in ("Recalls", "Weekly_Review"):
                if name in wb.sheetnames:
                    w = wb[name]
                    hits += [(w, r) for r in _find(w, _cells(w), url, exact=True)]
        if not hits:
            # Rebuild 2026-12-20: main archived the row after this patch was
            # written. Not re-queued: the archive copies disagree on the firm
            # (Serenity+ lithium: 'Biomed S.r.l.' vs 'Biotrade Srl') and the
            # ministry's notice is not readable from here. Left archived.
            print(f"  not live, left archived: {url[-60:]}")
            continue
        if sum(1 for w, _ in hits if w.title in ("Pending", "Recalls")) != 1:
            raise SystemExit(
                f"expected exactly 1 Pending or Recalls row for {url[:70]!r}, found "
                f"{len(hits)} — main has moved; nothing written")
        for ws, r in hits:
            col = _cells(ws)
            notes = str(ws.cell(r, col["Notes"]).value or "") if "Notes" in col else ""
            if STAMP in notes:
                continue
            bits = [_strip_stamps(notes)]
            for field in ("Date", "Company", "Brand", "Product", "Pathogen",
                          "Reason"):
                if field not in spec or field not in col:
                    continue
                old = str(ws.cell(r, col[field]).value or "")
                new = str(spec[field])
                if old != new:
                    bits.append(f"[original {field.lower()}: {old}]")
                    ws.cell(r, col[field]).value = new
            if spec.get("_orig"):
                bits.append(spec["_orig"])
            bits.append(f"[{STAMP}: {spec['_note']}]")
            if "Notes" in col:
                ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
            if ws.title == "Pending" and spec.get("_status") and "Status" in col:
                ws.cell(r, col["Status"]).value = spec["_status"]
            done += 1
            print(f"  {ws.title}:{r}: corrected against the authority's own page")
    return done


def archive_fsis_status_page(wb) -> int:
    """A status page is not a recall (R3), and this one sat in Pending.

    FSIS's outbreak-investigations page is a TABLE of active investigations.
    Three of the row's fields are that table's own text: Company = Brand =
    'Outbreak Investigations: Response' and Product 'Food Safety and ...',
    cut mid-title. It can never promote and it is the row that makes
    tests/test_register_urls_pass_their_own_gate.py[us] red.
    """
    ws = wb["Pending"]
    col = _cells(ws)
    hits = _find(ws, col, FSIS_LISTING, exact=True)
    done = 0
    for r in sorted(hits, reverse=True):
        src = _row_dict(ws, r, col)
        _archive(
            wb, src,
            (f"{STAMP}: the URL is the FSIS outbreak-investigations STATUS "
             f"PAGE, a table of active investigations, not a per-recall "
             f"notice (R3) — us authority_item_url_regex requires "
             f"/recalls-alerts/<slug>. Company = Brand = 'Outbreak "
             f"Investigations: Response' and Product 'Food Safety and ...' "
             f"are that page's own text, the Product cut mid-title. The row "
             f"names no recall."),
            f"[{STAMP}] Removed from Pending, where it could never promote.")
        ws.delete_rows(r, 1)
        done += 1
        print(f"  Pending:{r}: FSIS status page archived and removed")
    return done


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    n_tr = fix_published_rows(wb)
    n_rm = drop_cfs_home_page(wb)
    n_up = uphold_cfs_archive_verdict(wb)
    n_an = annotate_ansa_slug_collision(wb)
    n_rg = fix_region_bucket(wb)
    n_pf = fix_pending_rows(wb)
    n_fs = archive_fsis_status_page(wb)
    wb.save(XLSX)
    wb.close()
    print(f"TRANSLATED={n_tr} RECALLS_REMOVED={n_rm} VERDICTS_UPHELD={n_up} "
          f"ANSA_ANNOTATED={n_an} REGION_FIXED={n_rg} PENDING_FIXED={n_pf} "
          f"PENDING_ARCHIVED={n_fs}")
    print(f"ROWS_REMOVED={n_rm}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
