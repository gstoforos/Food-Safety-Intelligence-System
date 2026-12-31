# -*- coding: utf-8 -*-
"""Morning fix 2026-12-31.

Every data edit of today's pass, in the order it is applied. Re-runnable:
each step is keyed on the row's own URL and skips a row already repaired.

1. FOUR FRENCH ROWS PUBLISHED UNTRANSLATED (fiches 24533, 24519, 24524 of
   30/12/2026 and 24509 of 29/12/2026). They are the whole reason the suite
   is red on main this morning: ALL FOURTEEN failing tests are the language
   and cleanup-stamp guards firing on these four rows and their
   Weekly_Review copies. Each fiche was read today; brand names, the Label
   Rouge quality mark, packaging wording and lot/date detail are kept as
   the fiche prints them, and the French original goes into Notes.

   FICHE 24509 IS THE ONE THE DETECTOR COULD NOT SEE AS A PRODUCT DEFECT AT
   ALL. Its stamp says only "Reason not in English"; the published Product
   was "label rouge 2 tranches", which is not a food — it is the fiche's
   `modeles_ou_references` field, holding a quality mark and a slice count.
   The food is in the fiche's Titre: "SAUMON ATLANTIQUE FUME LABEL ROUGE".
   The scraper's walk-on guard did not fire because
   scrapers/_product_text.is_identifier_only() counts a content word and
   "label"/"rouge"/"tranches" are content words. That is a scraper defect
   and it is NOT fixed here — see READ-ME-FIRST.md, recommendation 1: the
   fix needs "tranche(s)"/"slice(s)" added to _PACKAGING_WORDS, which is a
   lexicon change on the register's highest-volume source (95 RappelConso
   rows in 30 days) and must be measured against those rows before it
   lands, not guessed at in an unattended pass.

2. FSAI ALERT 2026.74 (EL AVION Pink Pepper) IS IN THE REGISTER SEVEN
   TIMES, UNDER TWO DEDUP KEYS. The recall is correctly PUBLISHED as
   Recalls[66], read on FSAI's own page by the daily-global review of
   2026-12-28. Beside it sit six more copies of the same alert: a live
   Pending row, two Weekly_Rejected rows and two Rejected rows (plus the
   published row's Weekly_Review copy, which is correct).

   The live Pending row is the one that matters: it is what the offline
   promoter reports every morning as "Company is empty", and it can never
   pass, because FSAI's alert names no recalling firm at all (read again
   today: the page carries the brand, the batches and the hazard, and no
   company, importer or distributor). The gate is right to hold it and the
   field must stay empty. But the recall it describes is already published,
   so the row is not a gap — it is a duplicate, and it is archived here as
   one, naming the row that survives.

   WHY THERE ARE TWO KEYS, which is the defect under all seven rows:
   FSAI's listing serves the alert at

     fsai.ie/News-and-Alerts/Food-Alerts/Recall-of-EL-AVION-Pink-Pepper-%28Botes-gigantes-pim

   and the official-feed collector addresses the same page as

     fsai.ie/news-and-alerts/food-alerts/recall-of-el-avion-pink-pepper-(botes-gigantes-pim

   merge_master._normalize_url_for_dedup already lowercases, so the case is
   not the split — "%28" against a literal "(" is. One percent-escape, and
   one alert takes two independent trips through the reviewers and comes
   back with a different verdict on each. Fixed in merge_master (narrow
   decode of the punctuation escapes only) and pinned by
   tests/test_morning_fix_2026_12_31.py. MEASURED before it was written,
   over all 6,281 URLs in all five sheets: exactly two dedup groups change,
   this one (two keys collapse to one, seven copies of one alert) and the
   Italian courgette-jam pair in step 3 (both rows re-keyed together, no
   merge). Nothing else in the register moves.

3. TWO RECALLS THAT ARE BOTH PUBLISHED AND REJECTED ON ONE URL, annotated
   SUPERSEDED. Archives are append-only: nothing is deleted and no
   rejection is reversed, the rows are marked so a reader and any audit can
   see which row survived.
     * FSAI 2026.74, the four rejected copies above.
     * Ministero della Salute (IT) 2026-12-02 courgette/lemon/mint extra
       jam, botulism risk: Recalls[309] is published and Rejected[6412] is
       the same notice on the same PDF, rejected when the extraction LLM
       timed out. The decode in step 2 is what makes the pair visible to a
       key-based sweep; it was already visible to a string compare.
"""
from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_OUT = ROOT / "docs" / "data" / "recalls.json"
TAG = "morning fix 2026-12-31"

LIVE_SHEETS = ("Recalls", "Weekly_Review", "Pending")

#: The live cleanup stamp reviewer 3 and the offline promoter write.
_STAMP = re.compile(r"\s*\[needs cleanup:[^\]]*\]")


def _k(u) -> str:
    """The pass's own row key: host-relative, lowercased, escapes decoded.

    Mirrors merge_master._normalize_url_for_dedup closely enough to key a
    repair on, including today's punctuation decode, so a row is matched
    whichever of FSAI's two addresses it carries.
    """
    s = re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())
    for esc, ch in (("%28", "("), ("%29", ")"), ("%27", "'"), ("%2c", ","), ("%21", "!")):
        s = s.replace(esc, ch)
    return s


# ── 1. the four untranslated French rows ────────────────────────────────
#
# {fiche key: (Product or None, Reason or None, note)}
TRANSLATIONS = {
    # Fiche réf. 2026-12-0299 • Version 1, published 30/12/2026.
    "rappel.conso.gouv.fr/fiche-rappel/24533/interne": (
        "Artisanal fish soup (soupes de poisson artisanale), 890 g, "
        "Weck glass bottle, lot 633616019",
        "Thermal processing defect (risk of microbial growth)",
        '[original product: "soupes de poisson artisanale 890g" (fr)] '
        '[original Reason (fr): "Défaut de traitement thermique (risque de '
        'développement de micro-organismes)"] [translated 2026-12-31 from '
        'fiche 24533 (Fiche réf. 2026-12-0299 • Version 1, 30/12/2026): '
        'Titre "soupes de poisson artisanale 890g", Marque "La Fabrique '
        'Chez Vincent", Origine de la fiche "SOVIMAR La Fabrique chez '
        'Vincent", Conditionnements "Bouteille Weck en verre", lot '
        '633616019, DDM 01/12/2028, sold 10/12/2026-14/12/2026] '
        '[morning fix 2026-12-31: the fiche names SIX hazards under '
        '"Risques encourus" — Bacillus cereus, Clostridium botulinum, '
        'Escherichia coli, Listeria monocytogenes, Salmonella spp and '
        'Staphylococcus aureus. Recorded since repair 2026-12-30 (operator '
        'request "fix everything") as loss of commercial sterility, Tier 3, '
        'as the Maison Ginisty verrines of 28/12/2026; this pass changes only '
        'Product and Reason]',
    ),
    # Fiche réf. 2026-12-0286 • Version 1, published 30/12/2026.
    "rappel.conso.gouv.fr/fiche-rappel/24519/interne": (
        "Pork forcemeat quenelles (godiveaux de porc), vacuum-packed, "
        "lot 08/12/2026, use-by 23/12/2026",
        None,
        '[original product: "Godiveaux de porc" (fr)] [translated '
        '2026-12-31 from fiche 24519 (Fiche réf. 2026-12-0286 • Version 1, '
        '30/12/2026): Titre "Godiveaux de porc", Marque "GAEC du Serre de '
        'Courpatas", Conditionnements "emballage sous vide", GTIN '
        '2603090011086, lot 08/12/2026, DLC 23/12/2026, Motif "présence de '
        'salmonelle". The Reason was already published in English]',
    ),
    # Fiche réf. 2026-12-0291 • Version 1, published 30/12/2026.
    "rappel.conso.gouv.fr/fiche-rappel/24524/interne": (
        "Herring salad (salade de harengs), tray, use-by between "
        "31/12/2026 and 03/01/2027",
        None,
        '[original product: "SALADE DE HARENGS" (fr)] [translated '
        '2026-12-31 from fiche 24524 (Fiche réf. 2026-12-0291 • Version 1, '
        '30/12/2026): Titre "SALADE DE HARENGS", Marque "SAINT NICOLAS '
        'GOURMET", Conditionnements "BARQUETTE SOUS/AT", GTIN '
        '3700502001013, DLC between 31/12/2026 and 03/01/2027, Motif '
        '"LISTERIA". The Reason was already published in English]',
    ),
    # Fiche réf. 2026-12-0276 • Version 1, published 29/12/2026.
    "rappel.conso.gouv.fr/fiche-rappel/24509/interne": (
        "Smoked Atlantic salmon, Label Rouge, 2 slices (saumon atlantique "
        "fumé Label Rouge), lot 34753B27, use-by 18/12/2026",
        "A microbiological check found Listeria monocytogenes in this "
        "product.",
        '[original product: "LABEL ROUGE 2 tranches" (fr) — the fiche\'s '
        '"Modèles ou références" field, which names no food] [original '
        'Reason (fr): "Un contrôle microbiologique a mis en évidence, dans '
        'ce produit, la présence de Listeria monocytogenes."] [translated '
        '2026-12-31 from fiche 24509 (Fiche réf. 2026-12-0276 • Version 1, '
        '29/12/2026): Titre "SAUMON ATLANTIQUE FUME LABEL ROUGE", Marque '
        '"CAPITAINE COOK", Origine de la fiche "SILVE INTERMARCHE", '
        'Conditionnements "2 tranches", GTIN 3250392269906, lot 34753B27, '
        'DLC 18/12/2026, sold 02/12/2026-18/12/2026. The Label Rouge '
        'quality mark is kept as the fiche prints it] [morning fix '
        '2026-12-31: this row carried NO "needs cleanup: Product not in '
        'English" stamp — the published Product was the reference field, '
        'not a French food name, so no language guard could see it. It was '
        'found by the by-hand read of every Product published in the last '
        '26 hours]',
    ),
}


def _translate(wb) -> int:
    n = 0
    for name in LIVE_SHEETS:
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Product", "Notes"} <= set(h):
            continue
        iu, ip, inn = (h.index(c) + 1 for c in ("URL", "Product", "Notes"))
        ir = h.index("Reason") + 1 if "Reason" in h else None
        for r in range(2, ws.max_row + 1):
            key = _k(ws.cell(r, iu).value)
            if key not in TRANSLATIONS:
                continue
            product, reason, note = TRANSLATIONS[key]
            if product and str(ws.cell(r, ip).value or "") != product:
                ws.cell(r, ip).value = product
            if reason and ir and str(ws.cell(r, ir).value or "") != reason:
                ws.cell(r, ir).value = reason
            cur = _STAMP.sub("", str(ws.cell(r, inn).value or ""))
            if "translated 2026-12-31" not in cur:
                cur = (cur.strip() + " " + note).strip()
            ws.cell(r, inn).value = re.sub(r"\s{2,}", " ", cur)[:8000]
            n += 1
            print(f"  {name}:{r}: translated + stamp removed ({key[-20:]})")
    return n


# ── 2. the live Pending duplicate of a published FSAI alert ─────────────
_EL_AVION_KEY = ("fsai.ie/news-and-alerts/food-alerts/"
                 "recall-of-el-avion-pink-pepper-(botes-gigantes-pim")

_EL_AVION_WHY = (
    "DUPLICATE of the published row Recalls — FSAI (IE) 2026-12-23, "
    "\"EL AVION Pink Pepper (Botes gigantes pimienta rosa) 400 g, batches "
    "7426 and 151026\", Abrus precatorius seeds (abrin) — which carries the "
    "SAME FSAI alert 2026.74 under FSAI's own capitalised address "
    "fsai.ie/News-and-Alerts/Food-Alerts/Recall-of-EL-AVION-Pink-Pepper-"
    "%28Botes-gigantes-pim. Read again today on FSAI's page: alert 2026.74, "
    "Wednesday 23 December 2026, Category 1 For Action, EL AVION Pink Pepper "
    "(Botes gigantes pimienta rosa) 400 g, batches 7426 and 151026, possible "
    "presence of Abrus precatorius seeds (abrin). THE PAGE NAMES NO "
    "RECALLING FIRM — no company, no manufacturer, no importer, no "
    "distributor — so the Company this row is held on can never be filled "
    "without inventing it, and the publish gate is right to refuse it. The "
    "recall itself is published. Archived so the recall is counted once. The "
    "two addresses split because %28 and a literal '(' gave one alert two "
    "dedup keys; fixed today in merge_master._normalize_url_for_dedup."
)


def _archive_pending_duplicate(wb) -> int:
    pend, rej = wb["Pending"], wb["Rejected"]
    hp = [c.value for c in pend[1]]
    hr = [c.value for c in rej[1]]
    if "URL" not in hp:
        return 0
    iu = hp.index("URL") + 1
    drop = [r for r in range(2, pend.max_row + 1)
            if _k(pend.cell(r, iu).value) == _EL_AVION_KEY]
    for r in drop:
        row = {h: pend.cell(r, i + 1).value for i, h in enumerate(hp) if h}
        out = []
        for h in hr:
            if h == "RejectionReason":
                out.append(_EL_AVION_WHY)
            elif h == "RejectedBy":
                out.append(TAG)
            elif h == "Status":
                out.append("DUPLICATE")
            elif h == "Notes":
                out.append((str(row.get("Notes") or "").strip()
                            + f" [archived by {TAG} from Pending: duplicate "
                              f"of the published FSAI 2026.74 row]"
                            ).strip()[:8000])
            else:
                out.append(row.get(h, ""))
        rej.append(out)
        print(f"  Pending:{r}: archived to Rejected as DUPLICATE (FSAI 2026.74)")
    for r in sorted(drop, reverse=True):
        pend.delete_rows(r)
    return len(drop)


# ── 3. published-and-rejected on one URL, annotated SUPERSEDED ──────────
#
# {key: the note appended to every REJECTED/Weekly_Rejected copy}
SUPERSEDED = {
    _EL_AVION_KEY: (
        f"[SUPERSEDED, {TAG}: this rejection is left standing and is not "
        "reversed, but the recall it refused — FSAI alert 2026.74, EL AVION "
        "Pink Pepper, 23 December 2026 — IS published in Recalls, read on "
        "FSAI's own page by the daily-global review of 2026-12-28. Every "
        "rejection on this URL cites a URL agent that could not resolve "
        "FSAI's per-alert page; the page resolves. Seven copies of this one "
        "alert reached the register under two dedup keys, split by %28 "
        "against a literal '('. See tools/repair_2026_12_31.py]"
    ),
    "salute.gov.it/new/sites/default/files/external_data/avvisi_sicurezza_alimentare/"
    "cartello%20di%20richiamo%20confettura%20extra%20di%20zucchine,%20limone%20e%20"
    "menta_1796216571.pdf": (
        f"[SUPERSEDED, {TAG}: this rejection is left standing and is not "
        "reversed, but the recall it refused — Ministero della Salute (IT) "
        "2026-12-02, Terra e Acqua Società Agricola Semplice, extra jam of "
        "courgette, lemon and mint, potential botulism risk from pH and "
        "water activity that do not guarantee microbiological stability — "
        "IS published in Recalls on this same PDF. This copy was rejected "
        "only because the extraction LLM timed out and the title-only "
        "fallback could not fill Company/Product/Reason; the published row "
        "carries all three. See tools/repair_2026_12_31.py]"
    ),
}


def _annotate_superseded(wb) -> int:
    n = 0
    for name in ("Rejected", "Weekly_Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if not {"URL", "Notes"} <= set(h):
            continue
        iu, inn = h.index("URL") + 1, h.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            key = _k(ws.cell(r, iu).value)
            note = SUPERSEDED.get(key)
            if not note:
                continue
            cur = str(ws.cell(r, inn).value or "")
            if f"SUPERSEDED, {TAG}" in cur:
                continue
            ws.cell(r, inn).value = (cur.strip() + " " + note).strip()[:8000]
            n += 1
            print(f"  {name}:{r}: annotated SUPERSEDED ({key[-30:]})")
    return n


def main() -> int:
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    print(f"{TAG}: repairing {XLSX}")
    t = _translate(wb)
    d = _archive_pending_duplicate(wb)
    s = _annotate_superseded(wb)
    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, JSON_OUT)

    print(f"\ntranslated={t} pending_duplicates_archived={d} superseded={s}")
    print(f"{TAG}: done")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
