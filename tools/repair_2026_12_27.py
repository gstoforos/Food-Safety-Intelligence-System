# -*- coding: utf-8 -*-
"""Morning fix 2026-12-27. Four repairs, each read on the regulator's own page.

1. NINE LIVESTOCK-FEED ROWS WERE PUBLISHED AS HUMAN-FOOD RECALLS.
   RappelConso fiches 24471-24479 (published 24/12/2026, aflatoxin B1 above
   the regulatory limit) are all filed by the portal under
   "Alimentation > Aliments pour animaux d'elevage", and every fiche states
   "Aliment destine a l'alimentation animale" / "Mais a destination de
   l'alimentation animale". Verified one fiche at a time on
   rappel.conso.gouv.fr. AFTS-FSIS is a HUMAN-food register (the standing
   pet_food_out_of_scope rule of 2026-10-05), so all nine leave Recalls and
   Weekly_Review and are archived.

   The scraper's own skip list already holds "animaux", but
   _is_non_food_category reads the TOP-LEVEL category only, and the
   top-level category of livestock feed is "Alimentation". The
   sub-category, which is the regulator's own scope statement, was read for
   a Product fallback and never consulted as a filter. Fixed at source in
   scrapers/europe_eu/rappelconso.py and at the gate in
   pipeline/_publish_gate.py.

2. ONE RECALL PUBLISHED TWICE. MPI (NZ) recalled Arla Protein Pudding
   Vanilla Cookie 200 g on 2026-10-24 for possible glass fragments, and the
   register carries it from both of MPI's own pages:
     Recalls, the per-recall page .../recalled-food-products/arla-protein-
       pudding-vanilla-cookie                                   (kept)
     Recalls, the media release .../news/media-releases/arla-protein-
       pudding-recalled-due-to-possible-glass-fragments      (archived)
   Same firm, same product, same date, same hazard. W43 counted it twice.

3. TWENTY-ONE PUBLISHED ROWS CARRIED A LIVE "[needs cleanup: ...]" STAMP.
   Nine of them are the feed rows above. The remaining twelve are the
   RappelConso batches of 23-24 December, published with the French Product
   and Reason as the portal wrote them. Translated faithfully here, with the
   regulator's own wording kept in Notes.

4. FOUR IN-SCOPE RECALLS WERE ARCHIVED AS "not a microbial pathogen".
   Queued back through tools/add_manual_row.py (rows_2026_12_27.json):
     BLV (CH) TRS Cinnamon Powder, lead above the legal maximum
     RappelConso 24465 / 24464 / 24463, delta-9-THC gummies
   Archive copies annotated SUPERSEDED. The guard that should have refused
   those rejections is widened in pipeline/_url_guard.py.

Removals: 10 rows leave Recalls (9 animal feed + 1 duplicate), so the commit
message must carry `remove-rows`.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
ROWS_JSON = ROOT / "tools" / "rows_2026_12_27.json"
TAG = "morning fix pass 2026-12-27"

# ── 1. animal feed ────────────────────────────────────────────────────────
#: fiche number -> the sub-category and destination line read on that fiche.
FEED_FICHES = {
    "24479": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (TRADIPONTE PERFO MI, EVIALIS)",
    "24478": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (TRADICOQ FIT DEM INI, EVIALIS)",
    "24477": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (VV PONDEUSE VE, VERT VALLON)",
    "24476": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (PONDEUSE REGAL, REGAL)",
    "24475": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (VV PONDEUSE VE, VERT VALLON)",
    "24474": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (ST ENTRETIEN FINITION, STARGIB)",
    "24473": "Aliments pour animaux d'elevage; \"Aliment destine a l'alimentation animale\" (CAPREMIS EQUIL INITI / TRADIPONTE PERFO INI, EVIALIS)",
    "24472": "Aliments pour animaux d'elevage; \"Mais a destination de l'alimentation animale\" (MAIS REGAL, REGAL)",
    "24471": "Aliments pour animaux d'elevage; \"Mais a destination de l'alimentation animale\" (MAIS AVIS NATURE, AVIS NATURE)",
}
FEED_REASON = (
    "animal_feed_out_of_scope - AFTS-FSIS is a HUMAN-food register. "
    "RappelConso files this fiche under \"Alimentation > Aliments pour "
    "animaux d'elevage\" and the fiche itself says the product is destined "
    "for animal feed. Read on the fiche by the %s." % TAG
)

# ── 2. the duplicate ──────────────────────────────────────────────────────
DUP_URL = ("https://www.mpi.govt.nz/news/media-releases/arla-protein-pudding-"
           "recalled-due-to-possible-glass-fragments")
KEPT_URL = ("https://www.mpi.govt.nz/food-safety-home/food-recalls-and-"
            "complaints/recalled-food-products/arla-protein-pudding-vanilla-cookie")
DUP_REASON = (
    "duplicate: the same MPI (NZ) recall of Arla Protein Pudding Vanilla "
    "Cookie 200 g (Hutchinsons Limited, 2026-10-24, possible glass "
    "fragments) is PUBLISHED in Recalls from MPI's own per-recall page "
    "%s. This row is MPI's media release for that recall, not a second "
    "recall. Archived by the %s." % (KEPT_URL, TAG)
)

# ── 3. the translations ───────────────────────────────────────────────────
_BOTULINUM_FR = ("Validation insuffisante du traitement thermique "
                 "(st\u00e9rilisation) au regard de la dur\u00e9e de conservation "
                 "indiqu\u00e9e. le risque de d\u00e9veloppement de Clostridium "
                 "botulinum ne peut \u00eatre \u00e9cart\u00e9. rappel effectu\u00e9 par mesure "
                 "de pr\u00e9caution")
_BOTULINUM_EN = ("Insufficient validation of the heat treatment "
                 "(sterilization) for the stated shelf life. The risk of "
                 "Clostridium botulinum growth cannot be ruled out. Recall "
                 "carried out as a precautionary measure.")
_AFLA_EN = ("Aflatoxin B1 content above the regulatory limit in a raw "
            "material used to make the product.")

#: fiche -> {field: (english, original)} for every value translated.
TRANSLATIONS = {
    "24494": {"Product": ("Octopus Proven\u00e7al style (poulpe \u00e0 la proven\u00e7ale), 2-portion and 4-portion", "poulpe \u00e0 la proven\u00e7ale 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24493": {"Product": ("Pieds et paquets, Proven\u00e7al tripe and trotter stew, 2-portion and 4-portion", "pieds paquets 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24492": {"Product": ("Beef daube (daube), 2-portion and 4-portion", "daube 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24491": {"Product": ("Camargue bull stew (gardianne de taureau), 2-portion and 4-portion", "gardianne de taureau 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24490": {"Product": ("Pork cheek Basque style (joue de porc \u00e0 la basquaise), 2-portion and 4-portion", "joue de porc \u00e0 la basquaise 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24489": {"Product": ("Veal blanquette (blanquette de veau), 2-portion and 4-portion", "blanquette de veau 2 parts et 4 parts"),
              "Reason": (_BOTULINUM_EN, _BOTULINUM_FR)},
    "24495": {"Reason": ("Histamine criterion above the regulatory threshold.", "Crit\u00e8re histamine sup\u00e9rieur au seuil r\u00e8glementaire.")},
    "24468": {"Product": ("Duck roast with honey and citrus, poultry stuffing, 800 g; capon roast with foie gras, poultry stuffing, 800 g; guinea fowl roast foresti\u00e8re, poultry stuffing, 800 g; capon roast foresti\u00e8re, poultry stuffing, 1.2 kg",
                          "roti de canard miel agrumes farce volaille 800g; roti de chapon foie gras farce volaille 800g; roti de pintade forestier farce volaille 800g; roti de chapon forestier farce volaille 1.2kg"),
              "Reason": ("Suspected presence of Salmonella spp. (presence established in a raw material by the supplier)",
                         "Suspicion pr\u00e9sence Salmonella spp. (pr\u00e9sence \u00e9tablie sur mati\u00e8re premi\u00e8re par fournisseur)")},
    # The usual "English (original)" shape still reads as French to
    # pipeline._language here, because the English half is two words and the
    # French half is four: the detector's two-hit threshold is reached and
    # nothing outweighs it. The original therefore goes to Notes only.
    "24467": {"Product": ("Coconut confectionery", "confiserie \u00e0 la noix de coco"),
              "Reason": ("Presence of mold", "Presence of moisissures")},
    "24460": {"Product": ("Fresh liver sausage (saucisse de foie fra\u00eeche)", "saucisse de foie fra\u00eeche"),
              "Reason": ("Microbiological non-compliance detected during the firm's own-check testing",
                         "Non-conformit\u00e9 microbiologique detected dans le cadre de nos autocontr\u00f4les")},
    "24466": {"Reason": ("Ochratoxin A content too high", "Teneur trop \u00e9lev\u00e9e en ochratoxine a")},
    "24462": {"Product": ("Pumpkin soup; butternut soup; pumpkin and chestnut soup; \"rouge vif d'Etampes\" pumpkin soup; Provence musqu\u00e9e pumpkin soup; asparagus velout\u00e9; cauliflower velout\u00e9; red lentil soup; sweet potato soup; winter vegetable soup",
                          "soupe potimarron; soupe butternut; soupe potimarron ch\u00e2taigne; soupe potiron rouge vif d'estampe; soupe potiron musqu\u00e9 de provences; velout\u00e9 asperges; velout\u00e9 chou fleur; soupe lentilles corail; soupe patate douce; soupe l\u00e9gumes d'hiver"),
              "Reason": ("Sterilization schedules not under control", "Non ma\u00eetrise des bar\u00e8mes de st\u00e9rilisation")},
}
# ── READ BY HAND, NOT BY THE DETECTOR (2026-12-27) ───────────────────────
#
# The standing morning job is to read every Product published in the last
# 26 h, because pipeline._language has a two-hit threshold and a short name
# never reaches it — "foie de poulet" is the example in the pass's own
# instructions. These five were published on 23-26 December and no test
# flags any of them; each was read on the regulator's own notice today.
TRANSLATIONS["24495"]["Product"] = (          # Super U Carpentras, mackerel
    "Mackerel fillets (filets de maquereaux)", "filets de maquereaux")
TRANSLATIONS["24466"]["Product"] = (          # El Riad, Algerian dates
    "Algerian dates, 1 kg, category 1 - El Riad",
    "dattes d'algerie 1kg cat 1 - el riad")
TRANSLATIONS["24482"] = {"Product": (         # bacon at the deli counter
    "Bacon sold at the delicatessen counter",
    "bacon vendu au rayon traditionnel")}
# Fiche 24409 sits in PENDING, archived by reviewer 1 as a labelling error —
# correctly, labelling is out of scope — and still carrying both cleanup
# stamps, which tests/test_morning_fix_2026_12_17.py and _12_23.py read
# across every live sheet, Pending included. Translating it does not change
# the verdict; it clears the stamp the verdict left behind.
TRANSLATIONS["24409"] = {
    "Product": ("Vacuum-packed smoked salmon (saumon fumes sous-vide)",
                "saumon fum\u00e9s sous-vide"),
    "Reason": ("- labelling defect: the mandatory regulatory particulars "
               "are missing; - no food-safety management plan in place",
               "- d\u00e9faut d'\u00e9tiquetage avec indication des mentions "
               "r\u00e9glementaires; - absence de pms (plan de ma\u00eetrise "
               "sanitaire)")}

#: Rows whose URL is not a RappelConso fiche, keyed on the whole URL.
TRANSLATIONS_BY_URL = {
    # AESAN 2026_97_amp, read 2026-12-27: "Aceite de oliva virgen extra
    # \"picantona\"" (Dona Tomasa, lots Q0929A and Q1123A) and "Aceite de
    # oliva virgen extra y GUINDILLA, LAUREL Y PIMIENTA" (Cap d'Urdet), both
    # 250 ml glass, recalled for "presencia de semillas de Abrus
    # precatorius, altamente toxicas". "hot olive oil" is not what the
    # notice says and names neither oil.
    "https://www.aesan.gob.es/alertas/2026_97_amp": {
        "Product": ("Extra virgin olive oil, picantona, 250 ml glass bottle, "
                    "lots Q0929A and Q1123A", "hot olive oil")},
    # FSAI, read 2026-12-27: Marca Regional CO pink pepper, 32 g.
    "https://www.fsai.ie/news-and-alerts/food-alerts/recall-of-a-batch-of-marca-regional-co-pimienta-ro": {
        "Product": ("Pink pepper (Pimienta Rosa), 32 g pack",
                    "Pimienta Rosa; pack size: 32g")},
}

# The nine feed fiches are removed, so their Reason never needs translating;
# _AFLA_EN is kept so a later audit can see what the English would have been.
assert _AFLA_EN


def _fiche(url) -> str:
    m = re.search(r"fiche-rappel/(\d+)", str(url or ""))
    return m.group(1) if m else ""


def _k(u) -> str:
    return re.sub(r"^https?://(www\.)?", "", str(u or "").strip().rstrip("/").lower())


def _hdr(ws):
    return [c.value for c in ws[1]]


def main() -> int:  # noqa: C901
    import openpyxl
    wb = openpyxl.load_workbook(XLSX)
    recalls = wb["Recalls"]
    h = _hdr(recalls)
    iurl = h.index("URL") + 1
    inotes = h.index("Notes") + 1

    # ---- 3. translate, before anything moves row numbers ------------------
    def _spec_for(url):
        return TRANSLATIONS.get(_fiche(url)) or TRANSLATIONS_BY_URL.get(
            str(url or "").strip())

    translated = 0
    for r in range(2, recalls.max_row + 1):
        spec = _spec_for(recalls.cell(r, iurl).value)
        if not spec:
            continue
        notes = str(recalls.cell(r, inotes).value or "")
        kept = []
        for field, (english, original) in spec.items():
            col = h.index(field) + 1
            cur = str(recalls.cell(r, col).value or "")
            # RappelConso writes the same motif with and without its final
            # full stop (fiches 24489/24490 lack it, 24491-24494 carry it),
            # so the identity check ignores trailing punctuation. It is
            # still an identity check: anything else about the value and the
            # row is left exactly as it was found.
            _same = (lambda x: x.strip().rstrip(".;").strip().lower())
            if _same(cur) != _same(original):
                print("  Recalls:%s %s is not the value this repair was "
                      "written against (%r) \u2014 left alone" % (r, field, cur[:60]))
                continue
            recalls.cell(r, col).value = english
            label = "Reason (fr)" if field == "Reason" else field.lower()
            kept.append('[original %s: "%s"]' % (label, original))
        if kept:
            notes = re.sub(r"\s*\[needs cleanup[^\]]*\]", "", notes).strip()
            notes = (notes + " " + " ".join(kept)
                     + " [translated %s: faithful English, regulator's own "
                       "wording kept above]" % TAG).strip()
            recalls.cell(r, inotes).value = notes[:2000]
            translated += 1
    print("Recalls: translated %d row(s)" % translated)

    # The Sunday review slice holds a copy of every row published in the
    # week, so the same values sit there untranslated. The language tests
    # read every sheet.
    wrev = wb["Weekly_Review"]
    hwr = _hdr(wrev)
    wr_url = hwr.index("URL") + 1
    wr_notes = hwr.index("Notes") + 1
    wtrans = 0
    for r in range(2, wrev.max_row + 1):
        spec = _spec_for(wrev.cell(r, wr_url).value)
        if not spec:
            continue
        kept = []
        for field, (english, original) in spec.items():
            if field not in hwr:
                continue
            col = hwr.index(field) + 1
            cur = str(wrev.cell(r, col).value or "")
            _same = (lambda x: x.strip().rstrip(".;").strip().lower())
            if _same(cur) != _same(original):
                continue
            wrev.cell(r, col).value = english
            label = "Reason (fr)" if field == "Reason" else field.lower()
            kept.append('[original %s: "%s"]' % (label, original))
        if kept:
            cur = re.sub(r"\s*\[needs cleanup[^\]]*\]", "",
                         str(wrev.cell(r, wr_notes).value or "")).strip()
            wrev.cell(r, wr_notes).value = (
                cur + " " + " ".join(kept)
                + " [translated %s]" % TAG).strip()[:2000]
            wtrans += 1
    print("Weekly_Review: translated %d row(s)" % wtrans)

    ptrans = 0
    pend = wb["Pending"]
    hp = _hdr(pend)
    p_url = hp.index("URL") + 1
    p_notes = hp.index("Notes") + 1
    for r in range(2, pend.max_row + 1):
        spec = _spec_for(pend.cell(r, p_url).value)
        if not spec:
            continue
        kept = []
        for field, (english, original) in spec.items():
            if field not in hp:
                continue
            col = hp.index(field) + 1
            cur = str(pend.cell(r, col).value or "")
            _same = (lambda x: x.strip().rstrip(".;").strip().lower())
            if _same(cur) != _same(original):
                continue
            pend.cell(r, col).value = english
            label = "Reason (fr)" if field == "Reason" else field.lower()
            kept.append('[original %s: "%s"]' % (label, original))
        if kept:
            cur = re.sub(r"\s*\[needs cleanup[^\]]*\]", "",
                         str(pend.cell(r, p_notes).value or "")).strip()
            pend.cell(r, p_notes).value = (
                cur + " " + " ".join(kept)
                + " [translated %s \u2014 the rejection verdict on this row "
                  "is unchanged]" % TAG).strip()[:2000]
            ptrans += 1
    print("Pending: translated %d row(s)" % ptrans)

    # ---- 1 + 2. remove, bottom-up so row numbers hold --------------------
    archive = []
    for r in range(recalls.max_row, 1, -1):
        url = str(recalls.cell(r, iurl).value or "")
        f = _fiche(url)
        why = ""
        if f in FEED_FICHES:
            why = FEED_REASON + " Sub-category read on the fiche: %s." % FEED_FICHES[f]
        elif _k(url) == _k(DUP_URL):
            why = DUP_REASON
        if not why:
            continue
        row = {h[i]: recalls.cell(r, i + 1).value for i in range(len(h))}
        row["__why__"] = why
        archive.append(row)
        recalls.delete_rows(r)
        print("  Recalls:%s removed (%s)" % (r, (f or _k(url))[-48:]))

    # the same rows sit in the Sunday review slice
    wr = wb["Weekly_Review"]
    hw = _hdr(wr)
    iwurl = hw.index("URL") + 1
    for r in range(wr.max_row, 1, -1):
        url = str(wr.cell(r, iwurl).value or "")
        if _fiche(url) in FEED_FICHES or _k(url) == _k(DUP_URL):
            wr.delete_rows(r)
            print("  Weekly_Review:%s removed (%s)" % (r, url[-44:]))

    # ---- archive the removals, append-only -------------------------------
    rej = wb["Rejected"]
    hr = _hdr(rej)
    for row in reversed(archive):
        why = row.pop("__why__")
        out = []
        for col in hr:
            if col == "Status":
                out.append("rejected")
            elif col == "RejectedBy":
                out.append(TAG)
            elif col == "RejectedAt":
                out.append("2026-12-27")
            elif col == "RejectReason":
                out.append(why)
            elif col == "ScrapedAt":
                out.append(row.get("DateAdded") or "")
            else:
                out.append(row.get(col, ""))
        rej.append(out)
    print("Rejected: archived %d removed row(s)" % len(archive))

    wb.save(XLSX)
    wb.close()

    # ---- 4. queue the four in-scope recalls back --------------------------
    rows = json.loads(ROWS_JSON.read_text(encoding="utf-8"))
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False,
                                     encoding="utf-8") as fh:
        json.dump(rows, fh, ensure_ascii=False)
        tmp = fh.name
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"), tmp,
         # Every one of the four was read on the regulator's own notice by
         # this pass; the archived verdicts are the scope error being fixed.
         "--override-terminal"],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout[-6000:])
    sys.stderr.write(proc.stderr[-6000:])
    if proc.returncode != 0:
        raise SystemExit("add_manual_row exited %d" % proc.returncode)

    # ---- annotate the archive copies of those four ------------------------
    wb = openpyxl.load_workbook(XLSX)
    wanted = {_k(r["URL"]) for r in rows}
    note = ("[SUPERSEDED %s \u2014 read on the regulator's own notice and queued "
            "back into Pending: the hazard named here (lead, delta-9-THC) is "
            "in the printed scope (R6), so \"not a microbial pathogen\" was "
            "not a ground for rejection.] " % TAG)
    stamped = 0
    for name in ("Weekly_Rejected", "Rejected"):
        ws = wb[name]
        hh = _hdr(ws)
        iu = hh.index("URL") + 1
        inn = hh.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            if _k(ws.cell(r, iu).value) in wanted:
                cur = str(ws.cell(r, inn).value or "")
                if "SUPERSEDED %s" % TAG in cur:
                    continue
                ws.cell(r, inn).value = (note + cur)[:2000]
                stamped += 1
                print("  %s:%s annotated SUPERSEDED" % (name, r))
    wb.save(XLSX)
    wb.close()
    print("Archives: annotated %d row(s) SUPERSEDED" % stamped)

    # recalls.json is a strict mirror of the Recalls sheet and the dashboard
    # at advfood.tech/fsis-recalls reads it, so a row removed or translated
    # here is still on the dashboard until it is rebuilt.
    from pipeline.merge_master import mirror_json_from_xlsx
    mirror_json_from_xlsx(XLSX, ROOT / "docs" / "data" / "recalls.json")
    print("recalls.json: mirrored from the Recalls sheet")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
