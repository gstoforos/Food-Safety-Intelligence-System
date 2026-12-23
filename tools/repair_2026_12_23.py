# -*- coding: utf-8 -*-
"""Morning fix 2026-12-23.

THE SUITE WAS RED ON MAIN BEFORE ANYTHING WAS TOUCHED
-----------------------------------------------------
20 tests failed on 1001974 at 08:52 Athens, and 17 of the 20 were one
defect wearing different names: published rows whose Product, Company,
Brand or Reason are not in English. Nothing in this script is a new
policy; it is the backlog the daily translate step is supposed to clear
and has not, plus the two archive contradictions and the one vocabulary
gap that the remaining three tests name.

WHAT WAS WRONG, MEASURED
------------------------
1. SIXTEEN PUBLISHED ROWS NOT IN ENGLISH. Eleven carried a
   "[needs cleanup: …]" stamp, which means reviewer 3 or the offline
   promoter saw the problem and had no model to fix it. FIVE carried NO
   stamp at all and were found only by the by-hand read of every Product
   published in the last 26 h that this pass is required to do:

     fiche 24451  'creste rigate'                       (2026-12-22)
     fiche 24432  'cochonette en gelee 600g / …'        (2026-12-22, Tier 1)
     fiche 24455  'mini saucissons secs nature 75g …'   (2026-12-22)
     fiche 24456  'filet de maquereau 80/100'           (2026-12-22, Product
                  stamped only on Reason)
     fiche 24120  'petit sale cuit en gelee'            (2026-11-20, Tier 1)

   The last of those had been on the dashboard for THIRTY-THREE DAYS. It
   was not found by reading today's rows — it is five weeks old. It was
   found because "gelee" was added to _FRENCH_FOOD_WORDS in
   pipeline/_language.py this morning and the detector was then re-run
   over the whole register. See that file for the measurement: the word
   hits exactly two Products in 3,240 and both are defective.

2. 'Lithium exceeding limit' — A HAZARD ADMITTED TO ONE GATE AND NOT THE
   OTHER. tools/alert_vocab.py gained "lithium"/"litio" on 2026-12-20 so a
   subscriber can reach the row; pipeline/_publish_gate.classify_hazard
   did not, so it returned the empty set for the hazard of a row the
   register has PUBLISHED since 2026-12-09 and the curator refused it.
   Fixed in the gate, not here. Fourth recurrence of that shape after
   nickel, thallium and "plastic part".

3. TWO ARCHIVE ROWS CONTRADICTING THE REGISTER, both on a generic
   regulator URL that is not a per-recall notice:
     * ANSA (MD) atentie-rechemare-de-produs-alimentar.html-5 — a FOURTH
       copy, in Weekly_Rejected, of a URL that is published in Recalls and
       already carries two SUPERSEDED archive rows (Rejected 5450 and
       6849). Annotated, not deleted.
     * SFA (SG) rss/annual-listing-food-alerts — the regulator's own
       syndication feed sitting in Pending as a recall, with Company
       "AVA Newsroom (Food" and Product "& Recalls)". It is a feed
       artifact, not a recall. Archived to Rejected.

4. FOUR RECALLS THE PIPELINE MISSED. Queued through
   tools/add_manual_row.py, not written here. See
   tools/rows_2026_12_23.json.

NOT CHANGED, DELIBERATELY
-------------------------
*  docs/data/weekly-updates-pending.json. Today is WEDNESDAY, so Step 2 of
   the brief requires it regenerated today — and it is dated 2026-11-18
   with anchor_week_end 2026-11-15. The workflow last committed on
   2026-09-09; FIFTEEN Wednesdays have passed since. The manifest is
   always written (generated_utc changes on every run), so a run that
   reached the python step would always have committed: it is the Apps
   Script dispatch that is not firing, and FsisScheduler.gs is not in this
   repo, so this pass cannot see or fix it. Regenerating the manifest by
   hand would ALSO arm the 10:00 subscriber update mailer with a week set
   this pass has not been asked to send. George's call; not touched.
   docs/data/monthly-updates-pending.json has the same history (last
   self-commit 2026-09-08) and its day — the 8th — is not today.
*  The ten structural URL problems pipeline.verify_urls reports. All ten
   are rows of January to June 2026 that cite a news host or a regulator
   landing page, every one of them long-standing and none of them touched
   by today's defect. Changing a published row's URL is a verdict on which
   copy of a recall the register holds, which is the operator's.
*  THE STATUS ON RappelConso FICHE 24461 — GEORGE'S CALL, NOT THIS PASS'S.
   The two French fields on that row ARE translated here, and the row then
   passes the full publish gate. It is still not published, because its
   Status reads 'rejected': the review agent refused it on 2026-12-22 with
   "Pathogen not in scope vocabulary" for Clostridium botulinum, which is
   Tier 1 in this register and always has been. merge_master.promote_approved
   promotes only rows whose Status is 'pending', so a row carrying a stale
   reviewer verdict stays out however well it passes the gate — it appeared
   in neither the promoted nor the kept list this run, which is how the
   defect surfaces.
   Clearing a reviewer's verdict on a Tier-1 botulism recall is a
   publication decision with a subscriber alert attached, so an unattended
   pass does not make it. Everything up to it is done: set Status to
   'pending' on that Pending row and the next promoter run publishes it.
*  Pending 'Alcoholic aperitif' (TanTan Srl, 11 Dec). Pathogen reads
   "Possible microbial alteration" — an unnamed microbial spoilage, which
   is the quality class the printed scope excludes. Left in Pending.
*  Pending 'Capon magro' (Ifex Group, 17 Dec). Reason is "Incorrect
   expiration date": labelling, out of scope. Correctly blocked.
*  Pending FSA (UK) 'three pasta products' (Greencore). VERIFIED today as
   a real recall — FSA-PRIN-38-2026, 7 August 2026 — but it is ALREADY
   PUBLISHED in Recalls at the canonical
   alerts.food.gov.uk/news-alerts/alert/fsa-prin-38-2026. This is the
   /article/<n>/<slug> form, which merge_master._normalize_url_for_dedup
   leaves alone ON PURPOSE (it carries no notation and cannot be mapped
   without fetching the page — see the 2026-11-08 note in that function).
   A known, documented limitation, not a new bug. The reviewer's stated
   reason is wrong, though — "Could not fetch the official regulator URL"
   when the page reads fine — and that is reported, not patched.
*  Pending FSA (UK) 'Vittoria Friarielli alla Napoletana' (La Sovrana).
   Also verified real: FSA-PRIN-41-2025, created 28 August 2025. The
   register's window is 2026 (earliest Date 2026-01-02, zero rows before
   2026), so a 2025 alert does not belong in it. Correctly held; again
   the reviewer's reason ("Could not fetch official regulator URL") is
   wrong, since data.food.gov.uk/food-alerts/id/FSA-PRIN-41-2025 serves it.
*  AESAN (ES) row 2026_95, Product "Five pink peppercorns". Only the
   Spanish Pathogen is corrected here, from the row's OWN English Reason.
   aesan.gob.es refused every request from this run (client_error on the
   alert page, the listing and the RSS), so the Product could not be read
   against the notice and is left exactly as published.
"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Dict, List

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

TODAY = "2026-12-23"
STAMP = "morning fix 2026-12-23"

STAMPS = ("[needs cleanup: Product not in English]",
          "[needs cleanup: Company/Brand not in English]",
          "[needs cleanup: Reason not in English]",
          "[needs cleanup: Reason not in English and no verified translation "
          "on file]")


# ─────────────────────────────────────────────────────────────────────────
# 1. PUBLISHED ROWS TRANSLATED
#
# Keyed on a marker that appears in the row's URL and nowhere else in the
# sheet. Every value below was read off the regulator's own notice IN THIS
# RUN, or — where the host refused this run — off the row's own text, and
# which of the two is said per row in `_note`. No fact is added that is not
# on the page or already on the row.
#
# House style, as the register has applied it since 2026-10-01: an English
# description, with the regulator's own name kept in parentheses, and the
# lot/weight/pack details as written. A non-Latin script is romanised out
# of the field entirely and kept in Notes, because the dashboard searches
# Notes and the publish gate refuses a non-Latin name.
# ─────────────────────────────────────────────────────────────────────────
TRANSLATIONS: Dict[str, Dict[str, str]] = {

    # ── RappelConso, read on the fiche today ─────────────────────────────
    "fiche-rappel/24441": {
        "Product": ("Head cheese (fromage de tête), packaged in halves, sold "
                    "sliced"),
        "_note": ("Product was the bare French 'fromage de tête' and carried "
                  "the Product cleanup stamp. Read on fiche 24441 today "
                  "(Fiche réf. 2026-12-0209 • Version 1, 22/12/2026): h1 "
                  "'Fromage de tête conditionné en 1/2', Nom de la marque "
                  "'la salaison du Champsaur', Modèles ou références "
                  "'Fromage de tête', Conditionnements 'en tranche', Motif "
                  "'LISTERIA', Risques 'Listeria monocytogenes (agent "
                  "responsable de la listériose)', Origine de la fiche "
                  "'SALAISON DU CHAMPSAUR', Distributeurs 'Auchan GAP'"),
        "_orig": '[original product: fromage de tête]',
    },

    "fiche-rappel/24456": {
        "Product": ("Mackerel fillets 80/100 (filet de maquereau), sold at "
                    "the traditional fish counter"),
        "Reason": ("Isère Distribution is recalling mackerel fillets sold at "
                   "the traditional fish counter under the Produits Cotiers "
                   "brand, after a histamine level above the regulatory "
                   "limits in force was found."),
        "_note": ("Reason was a whole French sentence and carried the Reason "
                  "stamp; the Product was wholly French and carried NO "
                  "stamp — found by the by-hand read of the last 26 h. Read "
                  "on fiche 24456 today (Fiche réf. 2026-12-0223 • Version "
                  "1, 22/12/2026): h1 'Filet de Maquereau 80/100', Nom de la "
                  "marque 'Produits cotier', Conditionnements 'Rayon "
                  "traditionnel', Risques 'Toxines endogènes : histamine', "
                  "Origine de la fiche 'ISERE DISTRIBUTION E. Leclerc', "
                  "Distributeurs 'E.Leclerc Chatte'. The fiche spells the "
                  "firm 'ISERE DITRIBUTION' in one place and 'ISERE "
                  "DISTRIBUTION' in another; the corrected spelling is used "
                  "in the English Reason and the fiche's own misspelling is "
                  "kept in the original below"),
        "_orig": ('[original product: filet de maquereau 80/100] '
                  '[original Reason (fr): "La société isere ditribution '
                  'procède à un rappel de filets de maquereau vendus au '
                  'rayon marée traditionnel de la marque produits cotiers '
                  'suite à la mise en évidence d\'un niveau d\'histamine '
                  'dépassant les seuils réglementaire en vigueur."]'),
    },

    "fiche-rappel/24452": {
        "Product": ("Poultry ballotine with fine champagne cognac "
                    "(ballottine volaille fine champagne), served at the "
                    "traditional delicatessen counter"),
        "_note": ("Product was wholly French and carried the Product stamp. "
                  "Read on fiche 24452 today (Fiche réf. 2026-12-0219 • "
                  "Version 1, 22/12/2026): h1 'Ballottine volaille fine "
                  "champagne', Nom de la marque 'BRIENT', Conditionnements "
                  "'Servi au rayon charcuterie traditionnelle', Motif "
                  "'Présence de Listeria Monocytogenes', Origine de la fiche "
                  "'KERTREG E.Leclerc', Distributeurs 'E.Leclerc Kerlouan'"),
        "_orig": '[original product: ballottine volaille fine champagne]',
    },

    "fiche-rappel/24445": {
        "Product": ("Green chicken curry, 300 g (curry vert poulet 300g), "
                    "single modified-atmosphere tray"),
        "Reason": "Presence of a foreign body (metal fragment)",
        "_note": ("Product and Reason were both French and both carried a "
                  "stamp; the Reason was a HALF-translation — 'Presence of "
                  "corps étranger (éclat de métal)'. Read on fiche 24445 "
                  "today (Fiche réf. 2026-12-0213 • Version 1, 21/12/2026): "
                  "h1 'CURRY VERT POULET 300G', Nom de la marque 'Marcel & "
                  "Fils', Conditionnements 'barquette individuelle sous "
                  "atmosphère modifiée', Motif 'Présence corps étranger "
                  "(éclat de métal)', Risques 'Inertes (verre, métal, "
                  "plastique, papier, textile…)' and 'Blessures', Origine de "
                  "la fiche 'CENTRALE MARCEL Marcel et FILS', Distributeurs "
                  "'Réseau magasins Marcel&Fils'"),
        "_orig": ('[original product: curry vert poulet 300g] '
                  '[original Reason (fr): "Présence corps étranger (éclat de '
                  'métal)"]'),
    },

    "fiche-rappel/24442": {
        "Product": ("Le Palais farmhouse sheep's-milk crottin cheese "
                    "(crottin de brebis fermier), tray with food-grade "
                    "plastic film"),
        "_note": ("Product was wholly French — and ended in the firm's own "
                  "name repeated — and carried the Product stamp. Read on "
                  "fiche 24442 today (Fiche réf. 2026-12-0210 • Version 1, "
                  "21/12/2026): h1 'LE PALAIS (crottin de brebis fermier)', "
                  "Nom de la marque 'SCEA LE BREBIS DU BERRY', "
                  "Conditionnements 'Barquette avec film plastique "
                  "alimentaire', Motif 'Présence de Salmonella spp.', "
                  "Origine de la fiche 'LE FROMAGER DES HALLES', "
                  "Distributeurs 'GRAND FRAIS, FRESH, MON MARCHE'"),
        "_orig": ('[original product: le palais (crottin de brebis fermier) '
                  'scea le brebis du berry]'),
    },

    "fiche-rappel/24436": {
        "Product": ("Tuna sold at the service counter and marinated tuna "
                    "sold self-service (thon vendu au rayon traditionnel et "
                    "thon mariné vendu en libre service)"),
        "Reason": "Presence of histamine",
        "_note": ("Product was wholly French and carried the Product stamp; "
                  "the Reason was the half-translation 'Presence of "
                  "d'histamine', with the French elision left in. Read on "
                  "fiche 24436 today (Fiche réf. 2026-12-0204, 21/12/2026): "
                  "h1 'Thon', Nom de la marque 'Sans marque', Modèles ou "
                  "références 'Thon vendu au rayon traditionnel et Thon "
                  "mariné vendu en libre service', Conditionnements "
                  "'Barquette plastique sous film et non conditionné pour "
                  "vente au rayon traditionnel', Motif 'Présence "
                  "d\\'Histamine', Risques 'Toxines endogènes : histamine', "
                  "Origine de la fiche 'CARREFOUR FRANCE CARREFOUR', "
                  "Distributeurs 'CARREFOUR HYPER VILLEURBANNE UNIQUEMENT'"),
        "_orig": ('[original product: thon vendu au rayon traditionnel et '
                  'thon mariné vendu en libre service] '
                  '[original Reason (fr): "Presence of d\'histamine"]'),
    },

    "fiche-rappel/24437": {
        "Product": "Galabart black pudding (boudin galabart)",
        "Reason": ("Following a non-compliant analysis on a product handled "
                   "in store (boudin galabart), Listeria was detected on the "
                   "vacuum-packed product."),
        "_note": ("Reason was a French sentence with one English word "
                  "translated into the middle of it ('la présence de "
                  "Listeria a été detected sur le produit mis sous-vide') "
                  "and carried the Reason stamp; the Product is French and "
                  "carried NO stamp — 'boudin' and 'galabart' are in no "
                  "list in pipeline/_language.py, and 'boudin' is "
                  "deliberately excluded there because English rows keep it "
                  "in parentheses. Read on fiche 24437 today (Fiche réf. "
                  "2026-12-0205 • Version 1, 21/12/2026): h1 'Boudin "
                  "Galabart', Nom de la marque 'Sans Marque - Fabrication "
                  "Maison', Motif 'Suite à une analyse non-conforme sur un "
                  "produit manipulé en magasin', Risques 'Listeria "
                  "monocytogenes (agent responsable de la listériose)', "
                  "Origine de la fiche 'CALANE LECLERC CALANE', "
                  "Distributeurs 'Leclerc Gramat'"),
        "_orig": ('[original product: boudin galabart] '
                  '[original Reason (fr): "Suite à une analyse non-conforme '
                  'sur un produit manipulé en magasin (boudin galabart) , la '
                  'présence de Listeria a été detected sur le produit mis '
                  'sous-vide"]'),
    },

    # ── Found by the by-hand read of the last 26 h; no stamp on any ──────
    "fiche-rappel/24451": {
        "Product": "Creste rigate pasta, 500 g box (Creste Rigate)",
        "Reason": "Mould",
        "_note": ("Product was the bare Italian pasta-shape name and Reason "
                  "the bare French 'Moisissures'; the row carried NO cleanup "
                  "stamp and no word in it can be added to "
                  "pipeline/_language.py safely — 'rigate' hits the "
                  "correctly-English 'Pezzullo penne rigate' row, so it was "
                  "measured and rejected there this morning. Found by the "
                  "by-hand read. Read on fiche 24451 today (Fiche réf. "
                  "2026-12-0218 • Version 1, 22/12/2026): h1 'Creste "
                  "Rigate', Nom de la marque 'Le Grain a Table', "
                  "Conditionnements 'boite 500 grammes', Motif "
                  "'Moisissures', Risques 'Risque microbiologique', Origine "
                  "de la fiche 'LES COMPTOIR DES FARINES', Distributeurs "
                  "'Moulin du Courneau'"),
        "_orig": ('[original product: creste rigate] '
                  '[original Reason (fr): "Moisissures"]'),
    },

    "fiche-rappel/24432": {
        "Product": ("Pork in aspic (cochonette en gelee), 600 g and "
                    "1.100 kg, vacuum-packed in a plastic box"),
        "_note": ("Tier 1 Listeria row whose Product was wholly French with "
                  "NO cleanup stamp. 'gelee' was added to "
                  "_FRENCH_FOOD_WORDS in pipeline/_language.py this morning "
                  "on the strength of this row; measured first on all 3,240 "
                  "published Products, where it hits this row and fiche "
                  "24120 and nothing else. Read on fiche 24432 today (Fiche "
                  "réf. 2026-12-0200 • Version 1, 22/12/2026): h1 "
                  "'COCHONETTE EN GELEE', Nom de la marque 'CHARCULOR', "
                  "Modèles ou références 'COCHONETTE EN GELEE 600G / "
                  "COCHONETTE EN GELEE 1.100KG', Conditionnements 'Sous vide "
                  "+ boite plastique', Motif 'Détection de listeria "
                  "monocytogenes', Origine de la fiche 'CHARCULOR', "
                  "Distributeurs 'CARREFOUR-INTERMARCHE-LECLERC'"),
        "_orig": ('[original product: cochonette en gelee 600g / cochonette '
                  'en gelee 1.100kg]'),
    },

    "fiche-rappel/24455": {
        "Product": ("Mini plain dry sausages, 75 g (mini saucissons secs "
                    "nature)"),
        "_note": ("Product was wholly French with NO cleanup stamp, and "
                  "cannot be reached by a word list: 'saucissons', 'secs' "
                  "and 'nature' were each measured this morning against all "
                  "3,240 published Products and each hits a GOOD row — "
                  "'Mini dry sausages with Parmesan (Mini saucissons secs au "
                  "parmesan), 75 g bag' is the register's own house style — "
                  "so none was added. Found by the by-hand read. Read on "
                  "fiche 24455 today (Fiche réf. 2026-12-0222 • Version 1, "
                  "22/12/2026): h1 'MINI SAUCISSONS SECS NATURE 75G LEADER "
                  "PRICE', Nom de la marque 'LEADER PRICE', Modèles ou "
                  "références '75G', Motif 'Salmonelles', Risques "
                  "'Salmonella spp (agent responsable de la salmonellose)', "
                  "Origine de la fiche 'ACHATS MARCHANDISES CASINO "
                  "LEADER-PRICE', Distributeurs 'FRANPRIX et réseaux de "
                  "distribution de Franprix CASINO, VIVAL, SPAR et réseaux "
                  "de distribution de Casino'"),
        "_orig": ('[original product: mini saucissons secs nature 75g leader '
                  'price]'),
    },

    "fiche-rappel/24120": {
        "Product": ("Cooked salt pork in aspic (petit sale cuit en gelee), "
                    "vacuum-packed"),
        "_note": ("THIRTY-THREE DAYS untranslated. Tier 1 Listeria, "
                  "published 2026-11-20 with NO cleanup stamp, and not "
                  "found by any by-hand read of a 26-hour window because it "
                  "is five weeks old: it surfaced only when 'gelee' was "
                  "added to pipeline/_language.py this morning and the "
                  "detector was re-run over the whole register. Read on "
                  "fiche 24120 today (Fiche réf. 2026-11-0129 • Version 1, "
                  "20/11/2026): h1 'PETIT SALE CUIT EN GELEE', Nom de la "
                  "marque 'MORVAN CHARCUTERIES SALAISON', Modèles ou "
                  "références 'petit sale cuit en gelee', Conditionnements "
                  "'EMBALLAGE SOUS VIDE', Motif 'LISTERIA', Risques "
                  "'Listeria monocytogenes (agent responsable de la "
                  "listériose)', Origine de la fiche 'ALBEN INTERMARCHE', "
                  "Distributeurs 'MORVAN CHARCUTERIES SALAISONS'"),
        "_orig": '[original product: petit sale cuit en gelee]',
    },

    # ── BLV (CH): the host is a single-page app this run cannot open, so ──
    #    the German is translated off the FSVO title the row already carries
    "recallswiss.admin.ch/customer-access/#Recalls/1223": {
        "Product": "Pine nuts, 75 g bag (Pinienkerne Beutel 75 g)",
        "_note": ("Product was German and carried the Product stamp. "
                  "recallswiss.admin.ch serves every notice from one "
                  "fragment-routed single-page app, which this run cannot "
                  "render, so NOTHING was read off the page: the translation "
                  "is of the FSVO title the scraper already stored in this "
                  "row's own Notes — 'Bio Partner Schweiz AG ruft das "
                  "Produkt «Pinienkerne Beutel 75 g» wegen Nachweis von "
                  "Salmonellen zurück'. No fact is added"),
        "_orig": '[original product: Pinienkerne Beutel 75 g]',
    },

    # ── CAA (JP): romanised out of the field, read on the notice today ───
    "rcl=00000036329": {
        "Company": "Kamifukuoka Seika Ichiba",
        "Brand": "Kamifukuoka Seika Ichiba",
        "Product": "Turnip",
        "_note": ("Company, Brand and Product were all Japanese script and "
                  "the row carried both cleanup stamps. The CAA publishes no "
                  "English name for 上福岡青果市場, so its standard "
                  "romanisation is used, per the 2026-10-01 operator rule. "
                  "Read on the CAA notice today (rcl=00000036329): title "
                  "'上福岡青果市場「かぶ」（松辰で販売）', 商品名 'かぶ' "
                  "(turnip), 回収理由 '農薬シペルメトリン 0.02ppmを検出"
                  "（基準値：0.01ppm）' — cypermethrin at 0.02 ppm against a "
                  "0.01 ppm limit — 対応開始日 2026年12月11日, retailer 松辰 "
                  "(Matsutatsu). The pesticide and the two figures are added "
                  "to Notes, not to Reason: the published Reason already "
                  "names the hazard class in English and this pass does not "
                  "rewrite a Reason that is already English"),
        "_orig": ('[original company: 上福岡青果市場] '
                  '[original brand: 上福岡青果市場] '
                  '[original product: かぶ] '
                  '[notice detail: pesticide cypermethrin detected at '
                  '0.02 ppm against the 0.01 ppm standard; retailer 松辰 '
                  '(Matsutatsu); response start 2026-12-11]'),
    },

    "rcl=00000036330": {
        "Product": ("Grape-loving Bear green grape flavour gummy candy"),
        "_note": ("Product was Japanese script and carried the Product "
                  "stamp. Read on the CAA notice today (rcl=00000036330): "
                  "商品名 'ぶどう好きなくま 青ぶどう味グミ', 回収理由 "
                  "'カビによる汚染' (mould contamination), 対応開始日 "
                  "2026年12月18日, sold at Daiso. 事業者名 is blank on the "
                  "notice; the heading gives only 'YD', which is what the "
                  "row already carries in Company and Brand, so neither is "
                  "touched"),
        "_orig": ('[original product: ぶどう好きなくま 青ぶどう味グミ] '
                  '[notice detail: sold at Daiso; response start '
                  '2026-12-18]'),
    },

    # ── Ministero della Salute (IT): translated off the row's own Reason ─
    "Gocce%20di%20Litio%20spray": {
        "Reason": ("Withdrawal of the product from the market because of the "
                   "presence of an unauthorised substance (lithium) in food "
                   "supplements."),
        "_note": ("Reason was wholly Italian and the row carried the cleanup "
                  "stamp TWICE, the second copy reading 'and no verified "
                  "translation on file'. The same translation is written in "
                  "tools/repair_2026_12_20.py and tools/repair_2026_12_21.py "
                  "— both of those scripts are on main and the row is still "
                  "Italian, which means the data zip of those passes was "
                  "not uploaded while the code zip was. www.salute.gov.it "
                  "serves this run a bot interstitial instead of the recall "
                  "PDF, so the Italian is translated exactly as the row "
                  "carries it and no fact is added. The hazard itself — "
                  "'Lithium exceeding limit' — is why "
                  "pipeline/_publish_gate.py gained 'lithium' this morning"),
        "_orig": ('[original Reason (it): "Ritiro dal mercato del prodotto '
                  'per presenza di una sostanza non autorizzata (litio) in '
                  'integratori alimentari."]'),
    },

    # ── GIS (PL): the hazard was in the row's own Reason all along ───────
    "gorzkich-pestek-moreli": {
        "Product": ("Tola bitter apricot kernels (Pestki moreli gorzkie "
                    "Tola), 250 g to 10 kg packs, best before 31.12.2027 "
                    "(all sizes) and 30.04.2027 (250 g)"),
        "Pathogen": "Hydrogen cyanide exceeding limit",
        "Reason": ("Public food warning: high level of hydrogen cyanide in "
                   "certain batches of bitter apricot kernels. Testing found "
                   "the permitted hydrogen cyanide level exceeded. Consumers "
                   "should not eat the batches named in the notice."),
        "_note": ("Product and Reason were both Polish — the Product was in "
                  "fact the HEADLINE, not a food — and Pathogen was empty, "
                  "which is what the publish gate held the row on, for a "
                  "recall whose own Reason names the contaminant. The URL "
                  "agent had refused it as 'Hazard is not a microbial "
                  "pathogen, but a high level of hydrogen cyanide': "
                  "chemical contaminants are in the printed AFTS scope, and "
                  "classify_hazard('Hydrogen cyanide') has returned "
                  "{'chemical'} all along, so the stated reason for the "
                  "refusal is the reason the row belongs. Read on the GIS "
                  "notice today: title 'Ostrzeżenie publiczne dotyczące "
                  "żywności: wysoki poziom cyjanowodoru w określonych "
                  "partiach gorzkich pestek moreli', product 'Pestki moreli "
                  "gorzkie Tola', the firm 'BIOSHI S.A.', best-before dates "
                  "31.12.2027 (250 g to 10 kg) and 30.04.2027 (250 g), "
                  "hazard 'stwierdzonym w wyniku badań przekroczeniem "
                  "dopuszczalnego poziomu cyjanowodoru', published "
                  "22.12.2026, action 'Nie należy spożywać ww. partii "
                  "produktu'. GIS does not label BIOSHI S.A. producer or "
                  "importer, only the firm the notice concerns, so Company "
                  "is NOT set from it — that is the operator's call"),
        "_orig": ('[original product: wysoki poziom cyjanowodoru w '
                  'określonych partiach gorzkich pestek moreli] '
                  '[original Reason (pl): "Ostrzeżenie publiczne dotyczące '
                  'żywności: wysoki poziom cyjanowodoru w określonych '
                  'partiach gorzkich pestek moreli"]'),
    },

    # ── RappelConso fiche 24409: translated, and OUT OF SCOPE ────────────
    "fiche-rappel/24409": {
        "Product": "Vacuum-packed smoked salmon (saumon fumés sous-vide)",
        "Reason": ("Labelling defect in the statutory particulars; no food "
                   "safety management plan (Plan de Maîtrise Sanitaire)."),
        "_note": ("Both fields were French and both carried a cleanup stamp. "
                  "Translated so no live row carries a stamp — NOT so that "
                  "it publishes. Read on fiche 24409 today (Fiche réf. "
                  "2026-12-0177 • Version 1, 22/12/2026): h1 'Saumon fumé', "
                  "Nom de la marque 'SANS MARQUE', Modèles ou références "
                  "'Saumon fumés sous-vide', Conditionnements 'SOUS VIDE', "
                  "Motif 'Défaut d'étiquetage avec indication des mentions "
                  "réglementaires - Absence de PMS (Plan de Maîtrise "
                  "Sanitaire)', Risques encourus par le consommateur "
                  "'Anomalie d'étiquetage', Origine de la fiche 'CROIX DE "
                  "VIE MAREE', Catégorie Alimentation / Produits de la pêche "
                  "et d'aquaculture. The fiche's OWN risk field says "
                  "labelling anomaly and names no hazard, so this is "
                  "labelling — out of the printed scope — and Pathogen stays "
                  "EMPTY, which keeps the publish gate holding it. A missing "
                  "PMS is a serious finding about the operator, but it is "
                  "not a hazard found in the food"),
        "_orig": ('[original product: saumon fumés sous-vide] '
                  '[original Reason (fr): "- défaut d\'étiquetage avec '
                  'indication des mentions réglementaires; - absence de pms '
                  '(plan de maîtrise sanitaire)"]'),
    },

    # ── RappelConso fiche 24461: the Tier-1 row of the morning ───────────
    #
    # Glass jars of parépou palm fruit, recalled 22/12/2026 because the
    # STERILISATION SCHEDULE WAS NOT VALIDATED, with the fiche's own
    # "Risques encourus par le consommateur" naming Clostridium botulinum.
    # The review agent rejected it as "Pathogen not in scope vocabulary" —
    # C. botulinum is Tier 1 in this register and has been since it was
    # written — and the publish gate then held it on a CONTRADICTION it was
    # right to report: classify_hazard('Barème de stérilisation non
    # validé') returns {'uninspected'} while the Pathogen returns
    # {'biological'}, so the two fields looked like they came from
    # different pages. They did not. The Reason was simply never
    # translated, and the French Motif alone does not carry the hazard the
    # fiche puts in the next field. Translating the Motif AND the Risques,
    # which is how this register writes a RappelConso Reason everywhere
    # else ("Presence of Listeria monocytogenes (the agent of
    # listeriosis)"), makes the two fields agree because they now say what
    # the page says.
    "fiche-rappel/24461": {
        "Product": ("Parépou palm fruit (parepous), 180 g and 200 g glass "
                    "jars"),
        "Reason": ("The sterilisation schedule was not validated. Risk to "
                   "the consumer: Clostridium botulinum (the agent of "
                   "botulism)."),
        "_note": ("Product and Reason were both French; the row carried the "
                  "Reason stamp and a safety hold, and the review agent had "
                  "rejected it as 'Pathogen not in scope vocabulary' for a "
                  "Tier-1 organism. Read on fiche 24461 today (Fiche réf. "
                  "2026-12-0228 • Version 1, 22/12/2026): h1 'PAREPOUS 180g "
                  "et 200g', Nom de la marque 'DELICES DE GUYANE', Modèles "
                  "ou références 'PAREPOUS 180g; PAREPOUS 200g', "
                  "Conditionnements 'Pot de verre en format 180g ou 200g', "
                  "Motif du rappel 'Barème de stérilisation non validé', "
                  "Risques encourus par le consommateur 'Clostridium "
                  "botulinum (agent responsable du botulisme)', Origine de "
                  "la fiche 'SAS DELICES DE GUYANE', Distributeurs 'cf : "
                  "liste des points de vente', Catégorie Alimentation / "
                  "Fruits et légumes. The Pathogen already on the row is "
                  "exactly what the fiche's risk field says, so it is not "
                  "touched; only the two French fields are"),
        "_orig": ('[original product: parepous 180g  parepous 200g] '
                  '[original Reason (fr): "Barème de stérilisation non '
                  'validé"]'),
    },

    # ── AESAN (ES): Pathogen only, from the row's own English Reason ─────
    "aesan.gob.es/alertas/2026_95": {
        "Pathogen": "Abrus precatorius seeds",
        "_note": ("Pathogen was the Spanish 'Semillas de Abrus precatorius' "
                  "while this row's OWN Reason already reads 'Presence of "
                  "Abrus precatorius seeds' in English, so the translation "
                  "is taken from the row and nothing is added. "
                  "aesan.gob.es refused every request from this run "
                  "(client_error on /alertas/2026_95, on the alert listing "
                  "and on the RSS feed), so the Product — 'Five pink "
                  "peppercorns', which reads like a mistranslation of a "
                  "brand — could NOT be checked against the notice and is "
                  "left exactly as published. Flagged for the operator"),
        "_orig": '[original pathogen (es): "Semillas de Abrus precatorius"]',
    },
}


# ─────────────────────────────────────────────────────────────────────────
# 2. ARCHIVE CONTRADICTIONS — annotated, never deleted
# ─────────────────────────────────────────────────────────────────────────
ANSA_URL = ("https://www.ansa.gov.md/media/rechemare-retragere/"
            "atentie-rechemare-de-produs-alimentar.html-5")

ANSA_NOTE = (
    "[SUPERSEDED 2026-12-23 — a FOURTH copy of this URL, refused as "
    "allergen-only while the same URL is PUBLISHED in Recalls (2026-11-27, "
    "ANSA (MD), Salmonella in sushi sauce, smoked shrimp and fish fillets). "
    "Rejected rows 5450 and 6849 are the same contradiction, already "
    "annotated on 2026-12-13 and 2026-12-20. The cause is not the verdict: "
    "gap_finder/md/rules.py attaches EVERY Moldovan discovery to this one "
    "generic ANSA page, which is a category landing page and not a per-recall "
    "notice, so unrelated news items — cream cakes, pastry, this one — all "
    "arrive on the published recall's key and are judged against it. The "
    "Recalls copy is what the register says. Kept as the audit trail of the "
    "original refusal.]")

SFA_URL = "https://www.sfa.gov.sg/rss/annual-listing-food-alerts"

SFA_REASON = (
    "Not a recall: the regulator's own syndication feed. Company reads "
    "'AVA Newsroom (Food' and Product '& Recalls)' — the two halves of the "
    "feed's channel title, split across two fields by the Tavily gap-finder's "
    "deterministic extract. Archived by the morning fix of 2026-12-23, which "
    "found it failing two tests on main at once: "
    "test_a_regulators_own_feed_is_not_a_recall_notice (a feed URL is never a "
    "per-recall notice, publish-gate rule R3) and "
    "test_register_urls_pass_their_own_gate[sg] (Singapore's own item regex "
    "refuses it, so the country runs, finds candidates, accepts none and "
    "reports success). The hazard on the row, Listeria monocytogenes, is "
    "real but belongs to whichever SFA notice the feed was listing; that "
    "notice is not identified by anything on this row, so no recall is lost "
    "by archiving it and none can be recovered from it.")


def _cells(ws) -> Dict[str, int]:
    head = [str(c.value) for c in ws[1]]
    return {name: head.index(name) + 1 for name in head}


def _strip_stamps(notes: str) -> str:
    if notes.strip().lower() in ("", "nan", "none"):
        return ""
    for stamp in STAMPS:
        notes = notes.replace(stamp, "")
    return " ".join(notes.split())


def _find(ws, col, marker: str) -> List[int]:
    marker = marker.lower()
    return [r for r in range(2, ws.max_row + 1)
            if marker in str(ws.cell(r, col["URL"]).value or "").strip().lower()]


def _apply(ws, col, r: int, spec: Dict[str, str]) -> bool:
    notes = str(ws.cell(r, col["Notes"]).value or "")
    if STAMP in notes:
        return False
    bits = [_strip_stamps(notes)]
    wrote = False
    for field in ("Company", "Brand", "Product", "Pathogen", "Reason"):
        if field not in spec or field not in col:
            continue
        old = str(ws.cell(r, col[field]).value or "")
        new = str(spec[field])
        if old != new:
            ws.cell(r, col[field]).value = new
            wrote = True
    if not wrote:
        return False
    if spec.get("_orig"):
        bits.append(spec["_orig"])
    bits.append(f"[{STAMP}: {spec['_note']}]")
    ws.cell(r, col["Notes"]).value = " ".join(b for b in bits if b)
    if "LastUpdated" in col:
        ws.cell(r, col["LastUpdated"]).value = TODAY
    return True


def translate_published(wb) -> int:
    """Every row of TRANSLATIONS, in every sheet that carries it.

    Weekly_Review holds a second copy of most of these rows (it is the
    Sunday review slice) and the language tests read it too, so the same
    translation is written to every sheet where the URL appears. A sheet
    that does not carry the row is not an error.
    """
    done = 0
    for marker, spec in TRANSLATIONS.items():
        seen = 0
        for name in ("Recalls", "Pending", "Weekly_Review"):
            if name not in wb.sheetnames:
                continue
            ws = wb[name]
            col = _cells(ws)
            if "URL" not in col or "Notes" not in col:
                continue
            hits = _find(ws, col, marker)
            if len(hits) > 2:
                raise SystemExit(
                    f"{name}: expected at most 2 rows for {marker!r}, found "
                    f"{len(hits)} — main has moved; nothing written")
            for r in hits:
                seen += 1
                if _apply(ws, col, r, spec):
                    done += 1
                    print(f"  {name}:{r} translated ({marker})")
        if not seen:
            print(f"  {marker}: not present in any sheet — skipped")
    return done


def annotate_ansa(wb) -> int:
    """The fourth copy of the generic ANSA URL, in Weekly_Rejected."""
    if "Weekly_Rejected" not in wb.sheetnames:
        return 0
    ws = wb["Weekly_Rejected"]
    col = _cells(ws)
    field = "RejectionReason" if "RejectionReason" in col else None
    if field is None:
        raise SystemExit("Weekly_Rejected has no RejectionReason column")
    done = 0
    for r in range(2, ws.max_row + 1):
        if str(ws.cell(r, col["URL"]).value or "").strip() != ANSA_URL:
            continue
        cur = str(ws.cell(r, col[field]).value or "")
        if "SUPERSEDED" in cur:
            continue
        ws.cell(r, col[field]).value = (cur.rstrip() + " " + ANSA_NOTE).strip()
        done += 1
        print(f"  Weekly_Rejected:{r} annotated SUPERSEDED (ANSA (MD))")
    return done


def archive_sfa_feed(wb) -> int:
    """Move the SFA syndication-feed artifact from Pending to Rejected.

    Append-only: the row is written to Rejected with a reason that names
    why, and only then removed from the live queue. Nothing is deleted.
    """
    if "Pending" not in wb.sheetnames or "Rejected" not in wb.sheetnames:
        return 0
    ws = wb["Pending"]
    col = _cells(ws)
    hits = [r for r in range(2, ws.max_row + 1)
            if str(ws.cell(r, col["URL"]).value or "").strip() == SFA_URL]
    # Rebuild 2026-12-23: main's own pipeline archived the row before this
    # ran; the archive copies still need the verdict, so they are annotated
    # either way and only the Pending removal is skipped.
    if len(hits) > 1:
        raise SystemExit(
            f"expected 1 Pending row on the SFA feed URL, found {len(hits)}")
    r = hits[0] if hits else None

    # The URL is ALREADY in Rejected (and in Weekly_Rejected) from an
    # earlier pass — but with RejectedBy 'unknown' and an EMPTY
    # RejectReason on both. Silence is not a verdict: that is the same
    # defect as the two annotated ANSA rows. So the verdict is written onto
    # the archive rows that exist rather than appended as a fourth copy,
    # and only then is the live queue row removed.
    annotated = 0
    for name in ("Rejected", "Weekly_Rejected"):
        if name not in wb.sheetnames:
            continue
        sheet = wb[name]
        scol = _cells(sheet)
        field = ("RejectReason" if "RejectReason" in scol else
                 "RejectionReason" if "RejectionReason" in scol else None)
        if field is None:
            continue
        for i in range(2, sheet.max_row + 1):
            if str(sheet.cell(i, scol["URL"]).value or "").strip() != SFA_URL:
                continue
            cur = str(sheet.cell(i, scol[field]).value or "")
            if STAMP in cur:
                continue
            sheet.cell(i, scol[field]).value = (
                (cur.rstrip() + " ") if cur.strip() else "") + SFA_REASON
            if "RejectedBy" in scol and str(
                    sheet.cell(i, scol["RejectedBy"]).value or ""
            ).strip().lower() in ("", "unknown", "none"):
                sheet.cell(i, scol["RejectedBy"]).value = f"{STAMP} (operator)"
            annotated += 1
            print(f"  {name}:{i} verdict written on the archived SFA row")
    if r is None:
        print(f"  Pending: SFA feed row already archived — {annotated} archive verdict(s) written")
        return annotated
    if not annotated:
        raise SystemExit(
            "the SFA feed row is in Pending but no archive copy was found to "
            "carry the verdict — refusing to remove it from the live queue")
    ws.delete_rows(r)
    print(f"  Pending:{r} removed (verdict recorded on the archive copies)")
    return annotated + 1


def main() -> int:
    import openpyxl

    if not XLSX.exists():
        print(f"no workbook at {XLSX}")
        return 1
    wb = openpyxl.load_workbook(XLSX)
    n = 0
    n += translate_published(wb)
    n += annotate_ansa(wb)
    n += archive_sfa_feed(wb)
    if n:
        wb.save(XLSX)
        print(f"{STAMP}: {n} change(s) written to {XLSX}")
    else:
        print(f"{STAMP}: nothing to write (already applied)")
    return queue_missed_recalls()


def queue_missed_recalls() -> int:
    """The four recalls the pipeline missed, through the real code path.

    Called from here rather than run by hand so that
    tools/rebase_and_verify.py, which re-runs this script against main's
    CURRENT workbook, queues them too. add_manual_row hands each row to
    merge_master.append_to_pending and lets its dedup, its terminal-
    rejection guard and the two review stages apply; a row that does not
    land says so and makes this script exit non-zero.

    Idempotent: append_to_pending skips a row already pending or already
    approved, and the promoter that runs after this script has already
    moved all four to Recalls on a second run, so the second run reports
    them as already approved and writes nothing.
    """
    import subprocess

    rows = ROOT / "tools" / "rows_2026_12_23.json"
    if not rows.exists():
        print(f"  no row file at {rows} — nothing queued")
        return 0
    print(f"\n{STAMP}: queueing the missed recalls via add_manual_row")
    proc = subprocess.run(
        [sys.executable, "-I", str(ROOT / "tools" / "add_manual_row.py"),
         str(rows)],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    if proc.stderr.strip():
        sys.stderr.write(proc.stderr)
    if proc.returncode != 0:
        if "already approved" in (proc.stdout + proc.stderr):
            print("  (already in Recalls from an earlier run of this "
                  "script — not an error)")
            return 0
        print(f"  add_manual_row exited {proc.returncode}")
        return proc.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
