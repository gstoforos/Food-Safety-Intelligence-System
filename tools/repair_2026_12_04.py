# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-04 — the data half.

WHAT THIS REPAIRS
=================

1. SEVEN RECALLS THE PIPELINE DID NOT HAVE
------------------------------------------
Four of them are one incident. RappelConso published ten food fiches on
03/12/2026; the register held four of them. The four it did not hold are
every notice from one producer whose canner lost control of the retort
process, each a Clostridium botulinum recall of shelf-stable jars:

    24242  Plats cuisinés de volaille          La ferme d'Aurélie
    24243  Plats cuisinés de BOEUF             La ferme d'Aurélie
    24249  Rillettes de Volaille               La ferme d'Aurélie
    24250  Terrines et Rillettes de Limousine  La ferme d'Aurélie

All four carry "Produits la Ferme d'aurélie portant le numéro d'estampille
41.049.002, appertisés par la SARL Crèches frères" and Motif "Défaut de
maitrise du process par le conserveur". The register already holds the
same failure at two other producers packed the same week — fiche 24256
(GAEC le Boel, 03/12, "defaut de maitrise du procédé d'appertisation") and
fiches 24236 / 24247 (La Ferme de Charlin, 02/12) — so the register had
the incident and was missing four of its notices.

    24274  Crevettes roses cuites 40/60        CARREFOUR FRANCE

is Listeria monocytogenes, published 04/12/2026, found by walking the
fiche numbers past the newest one the register held.

WHY THE SCRAPER DID NOT HAVE THEM. scrapers/europe_eu/rappelconso.py
reads data.economie.gouv.fr, and its own docstring says the open-data
endpoint "syncs from the consumer-facing site once every 24 hours", with
review/rappelconso_html_freshness.py named as the real-time backstop —
"the path that would have caught the 4 Listeria recalls on 28/04/2026
(fiches 22141, 22142, 22143, 22145) ... instead of George finding them by
hand at 23:22". That module is referenced by no workflow in .github/.
The backstop written for exactly this failure has never been dispatched,
which is why same-day French fiches keep arriving by hand. Wiring it needs
a workflow_dispatch entry AND a FsisScheduler.gs fire, so it is George's
call, not this script's.

Two more are Japanese, both posted 2026/12/04 on recall.caa.go.jp:

    00000036237  仁保の郷「しゅんぎく」  diazinon 0.91 ppm (limit 0.01), 回収命令
    00000036239  比嘉製茶「春ウコン+紫ウコン粉末 100g」  異物(シバンムシ)混入

The CAA's other 12/03–12/04 postings were checked and left out as
out-of-scope: 00000036238 (賞味期限の誤表示 — a best-before labelling error)
and 00000036229 (アレルゲン表示「ごま」の欠落 — a missing sesame allergen
declaration). The Hong Kong CFS notice of 3.12.2026 suspending poultry
imports from areas of Germany is a country-level trade measure with no
product, firm or lot, and the register has no precedent row of that shape,
so it is not queued either.

2. FIVE PRODUCTS AND THREE REASONS PUBLISHED IN FRENCH
------------------------------------------------------
Three rows carried live "[needs cleanup: …]" stamps (fiches 24256, 24246,
24235). Two more carried none at all and so were invisible to every gate
and to the whole suite — fiche 24255 'buchette cendree 150gr', found by
the by-hand read of every Product published in the last 26 h, and fiche
24215 'ravioles au chevre barquette 240 gr', published 2026-11-30 and
surfaced by the detector words added to pipeline/_language.py this morning.
Every value below is the English of the fiche's own fields, read today on
rappel.conso.gouv.fr, with the regulator's wording kept in Notes.

Fiche 24215 is the exception and says so in its own note: that URL serves
the site's listing shell today under both capitalisations, so its Product
is the English of the row's OWN published string and no fact is added to
it.

3. THREE JAPANESE ROWS THE PROVENANCE CHECK REJECTED ON AN ENGLISH WORD
------------------------------------------------------------------------
pipeline/_provenance.anchors_for read names with Latin letters only, so a
row whose Company, Brand and Product are all Japanese yielded no name
anchors, fell through to the Pathogen fallback, and tested the CAA's page
for the English word "pesticide". The CAA writes 農薬. Two rows were
rejected as describing "something other than this row" by their own
regulator's per-recall page. The code defect is fixed in this morning's
code half; here the rows are annotated and, with the gate already passing
them, promoted and translated.

4. ONE DUPLICATE IN THE SUNDAY REVIEW SLICE
-------------------------------------------
Weekly_Review carried an AGES (AT) row, 'Fried potatoes', Parmentine,
glycoalkaloids, whose URL was
https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq
— the agency's contacts-and-FAQ page. The recall is real but it is not
Austrian: lebensmittelwarnung.de notice 261121_22_BW, read today, is a
German notice created by Baden-Württemberg, "Parmentine Speisekartoffeln
rot festkochend,1,5 Kilogramm", sold "Bundesweit über Kaufland", and it
mentions neither Österreich nor AGES. That recall is already published as
Recalls 'Potatoes, cooking, red, 1.5 kg', BVL (DE), 2026-11-21, on the
German notice's own URL. So the Weekly_Review row is a duplicate with a
help-page URL and a wrong Product ("Speisekartoffeln" are table potatoes,
not fried ones). It is removed from the review slice. NOTHING IS DELETED
from the archives: its copy in Rejected keeps every word and gains a note.
"""
from __future__ import annotations

import json
import subprocess
import sys
import tempfile
from pathlib import Path

import openpyxl

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

XLSX = ROOT / "docs" / "data" / "recalls.xlsx"
JSON_OUT = ROOT / "docs" / "data" / "recalls.json"

STAMP = "morning fix 2026-12-04"

# ──────────────────────────────────────────────────────────────────────────
# 1. The seven rows the pipeline did not have.
#    Queued through tools/add_manual_row.py, which hands them to
#    merge_master.append_to_pending — same dedup, same validation, same two
#    review stages as any scraped row. Tier and Region are computed and
#    Pathogen is canonicalised there, so they are not set here.
# ──────────────────────────────────────────────────────────────────────────
_FERME_COMMON = (
    "Queued by the morning fix pass 2026-12-04 after the 03/12 RappelConso "
    "listing showed ten food fiches and the register held four. Read today "
    "on the fiche itself: Origine de la fiche \"BLANCHARD AURELIE La ferme "
    "d'aurélie\", Nature juridique \"Volontaire (sans arrêté préfectoral)\", "
    "Motif \"Défaut de maitrise du process par le conserveur\", Risques "
    "\"Clostridium botulinum (agent responsable du botulisme)\", lot \"Tous "
    "les lots\", Informations complémentaires \"Produits la Ferme d'aurélie "
    "portant le numéro d'estampille 41.049.002, appertisés par la SARL "
    "Crèches frères\", Température \"Produit à conserver à température "
    "ambiante\", commercialisation \"Du 01/06/2023 au 02/12/2026\", Régions "
    "Centre-Val de Loire. No GTIN and no date limite on the fiche. "
    "Distributors as listed on the fiche: Au p'tit Roubsi, Au chalet des "
    "délices, Scea la ferme du lieu Neuf, Intermarché Lamotte Beuvron, "
    "L'atelier du loup, Arts et Gourmandises, La cave se Rebiffe, Le Local, "
    "Terroir et Sologne, cocimarket, la maison des étangs Le Hameau de "
    "Céline DMZ."
)

NEW_ROWS = [
    {
        "Date": "2026-12-03",
        "Source": "RappelConso (FR)",
        "Company": "La ferme d'Aurélie",
        "Brand": "La ferme d'Aurélie",
        "Product": ("Cooked poultry dishes: chicken supreme in cream 750 g; "
                    "chicken legs in chasseur sauce 750 g; Basque-style chicken "
                    "750 g; chicken supreme with potatoes and mushrooms 350 g; "
                    "chicken with curried rice 350 g; chicken tagine 350 g — "
                    "all lots, 750 g and 350 g jars"),
        "Pathogen": "Clostridium botulinum",
        "Reason": ("Failure of process control by the canner (shelf-stable "
                   "appertised products)"),
        "Class": "Voluntary",
        "Country": "France",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24242/interne",
        "Notes": (_FERME_COMMON + " Fiche réf. 2026-12-0015 • Version 1, date "
                  "03/12/2026, catégorie Alimentation / Plats préparés et "
                  "snacks. [original product: Suprême de poulet crème 750gr "
                  "Cuisses de poulet sauce chasseur 750gr Poulet Basquaise "
                  "750 gr Suprême de poulet, pomme de terres, champignons "
                  "350gr Poulet riz curry 350gr Tajine de poulet 350gr] "
                  "[original Reason (fr): \"Défaut de maitrise du process par "
                  "le conserveur\"]"),
    },
    {
        "Date": "2026-12-03",
        "Source": "RappelConso (FR)",
        "Company": "La ferme d'Aurélie",
        "Brand": "La ferme d'Aurélie",
        "Product": ("Cooked beef dishes: beef bourguignon 750 g; Provençal beef "
                    "750 g; beef tripe 500 g; beef bolognese 350 g; beef "
                    "fondant with einkorn wheat 350 g; chilli con carne 350 g; "
                    "beef sausages with lentils 350 g — all lots, 750 g and "
                    "350 g jars"),
        "Pathogen": "Clostridium botulinum",
        "Reason": ("Failure of process control by the canner (shelf-stable "
                   "appertised products)"),
        "Class": "Voluntary",
        "Country": "France",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24243/interne",
        "Notes": (_FERME_COMMON + " Fiche réf. 2026-12-0016 • Version 1, date "
                  "03/12/2026, catégorie Alimentation / Plats préparés et "
                  "snacks. [original product: Bourguignon de Boeuf 750gr Boeuf "
                  "à la Provençale 750gr Tripes de Boeuf 500 gr Bolognaise de "
                  "Boeuf 350gr Fondant de Boeuf Petit épautre 350gr Chili con "
                  "Carné 350gr Saucisses lentilles de boeuf 350gr] "
                  "[original Reason (fr): \"Défaut de maitrise du process par "
                  "le conserveur\"]"),
    },
    {
        "Date": "2026-12-03",
        "Source": "RappelConso (FR)",
        "Company": "La ferme d'Aurélie",
        "Brand": "La ferme d'Aurélie",
        "Product": ("Poultry rillettes; roast chicken rillettes; chicken "
                    "rillettes with foie gras; guinea fowl rillettes — 185 g, "
                    "all lots"),
        "Pathogen": "Clostridium botulinum",
        "Reason": ("Failure of process control by the canner (shelf-stable "
                   "appertised products)"),
        "Class": "Voluntary",
        "Country": "France",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24249/interne",
        "Notes": (_FERME_COMMON + " Fiche réf. 2026-12-0022 • Version 1, date "
                  "03/12/2026, catégorie Alimentation / Viandes, "
                  "Conditionnements \"185gr\". [original product: Rillettes de "
                  "volailles Rillettes de Poulet Roti Rillette de poulet au "
                  "foie gras Rillette pintade] [original Reason (fr): "
                  "\"Défaut de maitrise du process par le conserveur\"]"),
    },
    {
        "Date": "2026-12-03",
        "Source": "RappelConso (FR)",
        "Company": "La ferme d'Aurélie",
        "Brand": "La ferme d'Aurélie",
        "Product": ("Beef terrine with ceps; beef terrine with honey and "
                    "chestnut; beef rillettes (Limousine) — 185 g, all lots"),
        "Pathogen": "Clostridium botulinum",
        "Reason": ("Failure of process control by the canner (shelf-stable "
                   "appertised products)"),
        "Class": "Voluntary",
        "Country": "France",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24250/interne",
        "Notes": (_FERME_COMMON + " Fiche réf. 2026-12-0023 • Version 1, date "
                  "03/12/2026, catégorie Alimentation / Viandes, "
                  "Conditionnements \"185gr\". \"Limousine\" is the cattle "
                  "breed as the fiche writes it and is kept. [original "
                  "product: Terrine de Boeuf aux cèpes Terrine de Boeuf Miel "
                  "Châtaigne Rillette de Boeuf] [original Reason (fr): "
                  "\"Défaut de maitrise du process par le conserveur\"]"),
    },
    {
        "Date": "2026-12-04",
        "Source": "RappelConso (FR)",
        "Company": "Carrefour France",
        "Brand": "Unbranded",
        "Product": ("Cooked pink prawns 40/60, sold in a filmed tray at the "
                    "fish counter, GTIN 0200837000000, sold between 25/11 and "
                    "29/11/2026, use-by between 27/11/2026 and 29/11/2026"),
        "Pathogen": "Listeria monocytogenes",
        "Reason": "Presence of Listeria",
        "Class": "Voluntary",
        "Country": "France",
        "URL": "https://rappel.conso.gouv.fr/fiche-rappel/24274/interne",
        "Notes": (
            "Queued by the morning fix pass 2026-12-04, found by walking the "
            "fiche numbers past the newest one in the register. Read today on "
            "the fiche: H1 \"Crevettes roses cuites 40/60\", sub-heading "
            "\"Sans marque\", Fiche réf. 2026-12-0047 • Version 1, date "
            "04/12/2026, Origine de la fiche \"CARREFOUR FRANCE CARREFOUR\", "
            "catégorie Alimentation / Produits de la pêche et d'aquaculture, "
            "Nom de la marque \"Sans marque\", Modèles ou références "
            "\"Crevettes roses cuites 40/60 vendues en barquette au rayon "
            "poissonnerie\", GTIN \"0200837000000\", Lot \"vendues entre le "
            "25/11 et le 29/11\", \"Date limite de consommation entre le "
            "27/11/2026 et le 29/11/2026\", Conditionnements \"Barquette "
            "filmée\", Température \"Produit à conserver au réfrigérateur\", "
            "Distributeurs \"CARRREFOUR HYPER CHAMPS SUR MARNE UNIQUEMENT\" "
            "(the triple R is the fiche's own spelling), Zone géographique "
            "\"Départements : SEINE-ET-MARNE (77)\", Motif \"Présence de "
            "Listeria\", Risques \"Listeria monocytogenes (agent responsable "
            "de la listériose)\", Nature juridique \"Volontaire (sans arrêté "
            "préfectoral)\". Company is the Origine de la fiche because the "
            "fiche publishes no manufacturer and the brand is \"Sans "
            "marque\"; it is written \"Carrefour France\" because that is the register's existing spelling for this firm (40 rows), and tests/test_firm_names_are_uniform.py holds one spelling per name. [original product: Crevettes roses cuites 40/60 "
            "vendues en barquette au rayon poissonnerie] [original brand: "
            "Sans marque] [original Reason (fr): \"Présence de Listeria\"]"),
    },
    {
        "Date": "2026-12-04",
        "Source": "CAA (JP)",
        "Company": "Niho-no-Sato",
        "Brand": "Niho-no-Sato",
        "Product": "Chrysanthemum greens (shungiku)",
        "Pathogen": "Diazinon (pesticide residue)",
        "Reason": ("Diazinon (insecticide) detected at 0.91 ppm against a "
                   "regulatory limit of 0.01 ppm; recall ordered"),
        "Class": "Recall",
        "Country": "Japan",
        "URL": ("https://www.recall.caa.go.jp/result/detail.php"
                "?rcl=00000036237&screenkbn=01"),
        "Notes": (
            "Queued by the morning fix pass 2026-12-04 from the CAA food "
            "recall listing (screenkbn=01, category=1), 掲載日 2026/12/04, "
            "対応開始日 2026年12月03日. Read on the CAA's own notice: title "
            "仁保の郷「しゅんぎく」（道の駅 仁保の郷で販売） - 回収命令, reason "
            "農薬ダイアジノン（殺虫剤）0.91ppmを検出（基準値0.01ppm）. Date is the "
            "掲載日, which is the field every other CAA row in this register "
            "uses. 回収命令 is a recall ORDER, not a voluntary action; Class is "
            "\"Recall\" to match every other CAA row rather than invent a "
            "value. The firm publishes no English name, so the Company is the "
            "standard romanization of 仁保の郷 (operator rule 2026-10-01). "
            "[original company: 仁保の郷] [original brand: 仁保の郷] "
            "[original product: しゅんぎく] [original Reason (ja): "
            "\"農薬ダイアジノン（殺虫剤）0.91ppmを検出（基準値0.01ppm）\"]"),
    },
    {
        "Date": "2026-12-04",
        "Source": "CAA (JP)",
        "Company": "Higa Seicha",
        "Brand": "Higa Seicha",
        "Product": ("Spring turmeric and purple turmeric powder, 100 g "
                    "(haru-ukon and murasaki-ukon)"),
        "Pathogen": "Foreign material (pest)",
        "Reason": ("Foreign matter found in the product: drugstore beetles "
                   "(シバンムシ)"),
        "Class": "Recall",
        "Country": "Japan",
        "URL": ("https://www.recall.caa.go.jp/result/detail.php"
                "?rcl=00000036239&screenkbn=01"),
        "Notes": (
            "Queued by the morning fix pass 2026-12-04 from the CAA food "
            "recall listing (screenkbn=01, category=1), 掲載日 2026/12/04, "
            "対応開始日 2026年10月26日. Read on the CAA's own notice: title "
            "比嘉製茶「春ウコン+紫ウコン粉末 100g」 - 交換/返金, reason "
            "異物(シバンムシ)混入. Date is the 掲載日, as for every other CAA row "
            "here; the 対応開始日 is earlier because the CAA posted this notice "
            "later. シバンムシ is the drugstore/cigarette beetle family "
            "(Anobiidae); the notice names the insect and no species, so no "
            "species is written here. The firm publishes no English name, so "
            "the Company is the standard romanization of 比嘉製茶. "
            "[original company: 比嘉製茶] [original brand: 比嘉製茶] "
            "[original product: 春ウコン+紫ウコン粉末 100g] "
            "[original Reason (ja): \"異物(シバンムシ)混入\"]"),
    },
]

# ──────────────────────────────────────────────────────────────────────────
# 2+3. Field repairs, keyed on the row's own URL. Every value is the
#      English of the regulator's own field, read today; the original is
#      kept in Notes so the row can still be matched to its page.
# ──────────────────────────────────────────────────────────────────────────
FIXES = {
    # fiche 24256 — GAEC le Boel, Clostridium botulinum
    "https://rappel.conso.gouv.fr/fiche-rappel/24256/interne": {
        "Product": ("Poultry rillettes / chicken rillettes, 180 g jar / 280 g "
                    "jar, all lots"),
        "Reason": ("Failure to control the retort sterilisation "
                   "(appertisation) process"),
        "note": (
            " [morning fix 2026-12-04: Product and Reason were both French and "
            "the row carried a stamp for each. Read on fiche 24256 today "
            "(Fiche réf. 2026-12-0029 • Version 1, date 03/12/2026): H1 "
            "\"Rillette de volailles\", Nom de la marque \"Gaec le boel\", "
            "Modèles ou références \"Rillette de volailles/rillette de "
            "poulet\", Origine de la fiche \"GAEC LE BOEL Volaille du boel\", "
            "catégorie Alimentation / Viandes, Motif \"defaut de maitrise du "
            "procédé d'appertisation\", Risques \"Clostridium botulinum (agent "
            "responsable du botulisme)\", Conditionnements \"pot de 180 g/pot "
            "de 280 g\", Lot \"Tous les lots\", Marque de salubrité "
            "\"41.049.002\", Distributeurs \"Boutique a la ferme\", "
            "Départements LOIR-ET-CHER (41), Nature juridique \"Volontaire "
            "(sans arrêté préfectoral)\", Température \"Produit à conserver à "
            "température ambiante\". No GTIN on the fiche. Pathogen and Tier 1 "
            "were already right and are untouched.] "
            "[original product: Rillette de volailles/rillette de poulet] "
            "[original Reason (fr): \"defaut de maitrise du procédé "
            "d'appertisation\"]"),
    },
    # fiche 24246 — GAEC des Bio Pres, Listeria monocytogenes
    "https://rappel.conso.gouv.fr/fiche-rappel/24246/interne": {
        "Product": ("Cooked ham, vacuum-packed pack of 3 slices, lot 4202, "
                    "use-by 03/12/2026"),
        "Reason": "Presence of Listeria monocytogenes detected",
        "note": (
            " [morning fix 2026-12-04: Product and Reason were both French and "
            "the row carried a stamp for each. Read on fiche 24246 today "
            "(Fiche réf. 2026-12-0019 • Version 1, date 03/12/2026): H1 "
            "\"JAMBON CUIT\", Nom de la marque \"GAEC DES BIO PRES\", Modèles "
            "ou références \"JAMBON CUIT\", Origine de la fiche \"DES BIO PRES "
            "GAEC DES BIO PRES\", catégorie Alimentation / Viandes, Motif "
            "\"Mise en évidence de la présence de Listeria monocytogenes\", "
            "Risques \"Listeria monocytogenes (agent responsable de la "
            "listériose)\", Lot \"4202\" with \"Date limite de consommation "
            "03/12/2026\", Informations complémentaires \"Paquet de 3 tranches "
            "de jambon sous vide\", Distributeurs \"La Ferme des Volonteux à "
            "Beaumont-Lès-Valence et Nos Champs à Eymeux\", Départements DROME "
            "(26), Nature juridique \"Volontaire (sans arrêté préfectoral)\", "
            "Température \"Produit à conserver au réfrigérateur\". No GTIN on "
            "the fiche.] [original product: JAMBON CUIT] "
            "[original Reason (fr): \"Mise en évidence de la présence de "
            "Listeria monocytogenes\"]"),
    },
    # fiche 24235 — Leclerc Dainville, aflatoxin B1
    "https://rappel.conso.gouv.fr/fiche-rappel/24235/interne": {
        "Product": ("Pistachio meat roulade (ROULADE PISTACHE FE), tray packed "
                    "under protective atmosphere, GTIN 0202089000000, lots 299 "
                    "to 331 inclusive, use-by between 26/10/2026 and "
                    "09/12/2026"),
        "Reason": ("Aflatoxin B1 in the pistachios — recall following a RASFF "
                   "alert relayed by the DDPP"),
        "note": (
            " [morning fix 2026-12-04: the Reason was French and stamped; the "
            "Product was French and NOT stamped — product_needs_english() had "
            "no hit on any word in \"roulade pistache fe barquette sous "
            "atmosphère protectrice\", because \"roulade\" is an English "
            "culinary word, \"sous\" is English in \"sous vide\", and the "
            "French vocabulary held neither \"barquette\" nor \"pistache\" nor "
            "\"protectrice\". Fixed in pipeline/_language.py this morning and "
            "pinned by tests/test_morning_fix_2026_12_04.py. Read on fiche "
            "24235 today (Fiche réf. 2026-12-0010 • Version 1, date "
            "03/12/2026): H1 \"ROULADE PISTACHE FE\", sub-heading \"Leclerc "
            "Dainville\", Origine de la fiche \"DAINVILLE DISTRIBUTION "
            "DAINVILDIS E. Leclerc\", catégorie Alimentation / Viandes, Nom de "
            "la marque \"Leclerc Dainville\", Modèles ou références \"ROULADE "
            "PISTACHE FE barquette sous atmosphère protectrice\", GTIN "
            "\"0202089000000\", Lot \"299 à 331 inclus\", \"Date limite de "
            "consommation entre le 26/10/2026 et le 09/12/2026\", "
            "Conditionnements \"sous atmosphère protectrice\", Informations "
            "complémentaires \"Barquette frais emballé\", Zone \"France "
            "entière\", Distributeurs \"E. Leclerc Dainville\", Motif "
            "\"Aflatoxine B1 sur pistaches - rappel suite alerte RASFF relayée "
            "par DDPP\", Risques \"Aflatoxines\", Description complémentaire "
            "\"Alerte européenne RASFF sur pistaches contenues dans les "
            "roulades pistaches\". \"FE\" is left exactly as the fiche writes "
            "it: the notice does not say what it abbreviates, so it is not "
            "expanded.] [original product: ROULADE PISTACHE FE barquette sous "
            "atmosphère protectrice] [original Reason (fr): \"Aflatoxine B1 "
            "sur pistaches - rappel suite alerte RASFF relayée par DDPP\"]"),
    },
    # fiche 24255 — Framages Bach, Listeria monocytogenes. NO STAMP.
    "https://rappel.conso.gouv.fr/fiche-rappel/24255/interne": {
        "Product": ("Ash-coated cheese log (bûchette cendrée), 150 g, sold at "
                    "the service counter, use-by 25/12/2026"),
        "note": (
            " [morning fix 2026-12-04: the published Product was the French "
            "\"buchette cendree 150gr\" and the row carried NO \"needs "
            "cleanup\" stamp, so no gate and no test in the suite could see "
            "it; the by-hand read of every Product published in the last 26 h "
            "found it. Three words, one a weight, no accents and no function "
            "word — the same shape as \"emmental râpé 200g\" on 2026-11-23. "
            "Read on fiche 24255 today (Fiche réf. 2026-12-0028 • Version 1, "
            "date 03/12/2026): H1 \"BUCHETTE CENDRE\", sub-heading \"FRAMAGES "
            "BACH\", Origine de la fiche \"SA ARGENTAN DISTRIBUTION "
            "LECLERC\", catégorie Alimentation / Lait et produits laitiers, "
            "Nom de la marque \"FRAMAGES BACH\", Modèles ou références "
            "\"BUCHETTE CENDREE 150GR\", \"Date limite de consommation "
            "25/12/2026\", Conditionnements \"AUCUN\", Informations "
            "complémentaires \"VENDU AU RAYON TRADITIONNEL\", Zone \"France "
            "entière\", Distributeurs \"LECLERC\", Motif \"PRESENCE LISTERIA "
            "MONOCYTOGENES\", Risques \"Listeria monocytogenes (agent "
            "responsable de la listériose)\", attachment "
            "\"_Affichette_Listeria_FROMAGE_BACH.pdf\", Nature juridique "
            "\"Volontaire (sans arrêté préfectoral)\", Température \"Produit à "
            "conserver au réfrigérateur\". The fiche gives no milk type, so "
            "none is written: \"cheese log\" is as far as the notice goes "
            "(the attachment filename says FROMAGE, and the category is milk "
            "and dairy). \"FRAMAGES BACH\" is kept exactly as the regulator "
            "publishes it. No GTIN and no lot on the fiche. Reason was already "
            "English and is untouched.] "
            "[original product: BUCHETTE CENDREE 150GR]"),
    },
    # fiche 24215 — Itinéraires de Nos Régions, Listeria monocytogenes.
    # The fiche is NOT readable today, so nothing is added from it.
    "https://rappel.conso.gouv.fr/fiche-rappel/24215/interne": {
        "Product": "Goat's cheese ravioles (ravioles au chèvre), 240 g tray",
        "note": (
            " [morning fix 2026-12-04: the published Product was the French "
            "\"ravioles au chevre barquette 240 gr\", published 2026-11-30 "
            "with no \"needs cleanup\" stamp and untranslated for four days. "
            "It was surfaced by the detector words added to "
            "pipeline/_language.py this morning — \"barquette\" is the word "
            "that reaches it. THE FICHE COULD NOT BE READ TODAY: "
            "https://rappel.conso.gouv.fr/fiche-rappel/24215/interne and the "
            "same URL with a capital I both return the site's listing shell "
            "(<title> \"Rappel Consommateur - Accueil\", no product H1), and "
            "fiche 24215 is not in the listing. So this Product is the English "
            "of the row's OWN published string and NOTHING is added to it — no "
            "lot, no GTIN, no milk type, no use-by. If the fiche becomes "
            "readable again the row should be re-read against it.] "
            "[original product: ravioles au chevre barquette 240 gr]"),
    },
    # ── the three CAA (JP) rows the provenance check judged in English ──
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036234&screenkbn=01": {
        "Company": "Ibaraki Asahimura Agricultural Cooperative",
        "Brand": "Ibaraki Asahimura Agricultural Cooperative",
        "Product": "Spinach (grower: LUSH GOLD Co., Ltd.)",
        "Reason": ("Lufenuron (pesticide) detected at 0.20 ppm against a "
                   "regulatory limit of 0.01 ppm"),
        "note": (
            " [morning fix 2026-12-04: Company, Brand and Product were "
            "Japanese and stamped; translated here. The firm publishes no "
            "English name, so the Company is the standard romanization of "
            "茨城旭村農協 (農協 = agricultural cooperative). The grower ㈱LUSH GOLD "
            "is already in Latin letters on the notice and is kept. Reason is "
            "the English of the notice's own 農薬ルフェヌロンを0.20ppm検出"
            "（基準値：0.01ppm）. Date 2026-12-03 is the 掲載日 and is untouched.] "
            "[original company: 茨城旭村農協] [original brand: 茨城旭村農協] "
            "[original product: ほうれんそう（生産者 ㈱LUSH GOLD）] "
            "[original Reason (ja): \"農薬ルフェヌロンを0.20ppm検出（基準値：0.01ppm）\"]"),
    },
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036235&screenkbn=01": {
        "Company": ("Fuji-Izu Agricultural Cooperative (Fuji City farm-produce "
                    "direct sales outlet)"),
        "Brand": ("Fuji-Izu Agricultural Cooperative (Fuji City farm-produce "
                  "direct sales outlet)"),
        "Product": "Sweet potato (kansho)",
        "Reason": ("Cyflumetofen (acaricide) detected at 0.08 ppm against a "
                   "regulatory limit of 0.01 ppm"),
        "note": (
            " [morning fix 2026-12-04: THE REJECT REASON WAS FALSE. This row "
            "carried \"URL agent: provenance: page does not mention any of "
            "['pesticide'] — the cited URL describes something other than this "
            "row\". The cited URL is the CAA's own per-recall page for "
            "管理番号 00000036235, and the word the check looked for is English "
            "while the page is Japanese: it says 農薬成分（殺ダニ剤シフルメトフェン）"
            "0.08ppmを検出(基準値：0.01ppm). anchors_for() read names with Latin "
            "letters only, so this row's Japanese Company, Brand and Product "
            "yielded no anchors at all and the check fell through to the "
            "English Pathogen word. Fixed in pipeline/_provenance.py this "
            "morning and pinned by tests/test_morning_fix_2026_12_04.py. "
            "NOTHING IS DELETED: the archive copies keep every word. Company, "
            "Brand and Product translated here; the romanization is used "
            "because the cooperative publishes no English name.] "
            "[original company: 富士伊豆農協（富士市農産物直売所）] "
            "[original brand: 富士伊豆農協（富士市農産物直売所）] "
            "[original product: かんしょ（サツマイモ）] "
            "[original Reason (ja): \"農薬成分（殺ダニ剤シフルメトフェン）0.08ppmを検出"
            "(基準値：0.01ppm)\"]"),
    },
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036236&screenkbn=01": {
        "Company": "Fukushima Mirai Agricultural Cooperative",
        "Brand": "Fukushima Mirai Agricultural Cooperative",
        "Product": "Chrysanthemum greens (shungiku)",
        "Reason": ("Malathion (pesticide) detected at 0.03 ppm against a "
                   "regulatory limit of 0.01 ppm"),
        "note": (
            " [morning fix 2026-12-04: THE REJECT REASON WAS FALSE, the same "
            "defect as 00000036235 above. This row carried \"URL agent: "
            "provenance: page does not mention any of ['pesticide']\" against "
            "the CAA's own per-recall page for 管理番号 00000036236, which says "
            "農薬成分マラチオン0.03ppmを検出（基準値：0.01ppm）. anchors_for() could not "
            "read a Japanese name, so the check tested a Japanese page for an "
            "English word. Fixed in pipeline/_provenance.py this morning. "
            "NOTHING IS DELETED. Company, Brand and Product translated here; "
            "the notice also names the sellers 郡山大新青果 and 多摩青果, which are "
            "distributors and are not written into the firm fields.] "
            "[original company: ふくしま未来農協] [original brand: ふくしま未来農協] "
            "[original product: しゅんぎく] "
            "[original Reason (ja): \"農薬成分マラチオン0.03ppmを検出（基準値：0.01ppm）\"]"),
    },
}

#: Stamps these repairs discharge. A stamp is a to-do; once the row reads in
#: English it is a lie, and tests/test_morning_fix_2026_12_01.py holds the
#: register to carrying none at all.
DISCHARGED_STAMPS = (
    "[needs cleanup: Product not in English]",
    "[needs cleanup: Company/Brand not in English]",
    "[needs cleanup: Reason not in English]",
)

# ──────────────────────────────────────────────────────────────────────────
# 4. The duplicate in the Sunday review slice.
# ──────────────────────────────────────────────────────────────────────────
AGES_FAQ_URL = "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq"
AGES_PRODUCT = "Fried potatoes"
AGES_ARCHIVE_NOTE = (
    " [RESOLVED 2026-12-04 morning fix — DUPLICATE of a published row, and "
    "the attribution on this row is wrong. The recall is real but it is "
    "German, not Austrian: lebensmittelwarnung.de notice 261121_22_BW, read "
    "today, is \"Parmentine Speisekartoffeln rot festkochend,1,5 Kilogramm\", "
    "Grund der Meldung \"Gesundheitsschädliche Substanz\", \"In den "
    "Kartoffeln wurden erhöhte Gehalte an Glykoalkaloiden nachgewiesen\", "
    "Hersteller \"Parmentine Z.I. du Voy 51230 Fere-Champenoise, "
    "Frankreich\", \"Vertrieb über: Bundesweit über Kaufland\", "
    "Erstveröffentlichung 21.11.2026, Meldungserstellung durch "
    "Baden-Württemberg, all 16 Bundesländer. The page mentions neither "
    "Österreich nor AGES. That recall is already PUBLISHED in Recalls as BVL "
    "(DE), 2026-11-21, 'Potatoes, cooking, red, 1.5 kg', Glycoalkaloids "
    "exceeding limit, on the German notice's own URL. This row's URL is the "
    "AGES contacts-and-FAQ page — not a recall notice — and its Product "
    "\"Fried potatoes\" mistranslates \"Speisekartoffeln\" (table potatoes). "
    "Its copy in Weekly_Review, re-promoted into the Sunday slice on "
    "2026-12-01, is removed so George is not asked to review a duplicate "
    "against a help page. THIS ARCHIVE ROW IS NOT DELETED and not reworded.]"
)


#: The two CAA URLs whose archived rejection is the false provenance verdict.
#: merge_master's re-promotion guard reads the reject-reason column AND Notes
#: and re-opens a URL whose archived reason is explicitly SUPERSEDED, provided
#: the row still passes the FULL publish gate (merge_master ~L3260). That is
#: the only sanctioned way back for a row archived on a verdict that turned
#: out to be false, and it is how the 2026-11-24 pass re-opened fiche 24127.
#: Nothing is deleted and nothing is reworded: the note is appended.
FALSE_PROVENANCE_VERDICTS = {
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036235&screenkbn=01":
        "農薬成分（殺ダニ剤シフルメトフェン）0.08ppmを検出(基準値：0.01ppm)",
    "https://www.recall.caa.go.jp/result/detail.php?rcl=00000036236&screenkbn=01":
        "農薬成分マラチオン0.03ppmを検出（基準値：0.01ppm）",
}

SUPERSEDE_NOTE = (
    " [SUPERSEDED 2026-12-04 — THE REJECT REASON IS FALSE. This row was "
    "archived as \"URL agent: provenance: page does not mention any of "
    "['pesticide'] — the cited URL describes something other than this row\". "
    "The cited URL is the Consumer Affairs Agency's OWN per-recall page for "
    "this 管理番号, it was opened and read today, and it states the hazard as "
    "\"{quote}\". The check looked for the English word \"pesticide\" on a "
    "page written in Japanese: pipeline/_provenance.anchors_for() read name "
    "tokens with [A-Za-zÀ-ÿ]{{5,}}, so this row's Japanese Company, Brand and "
    "Product yielded NO anchors and the check fell through to the English "
    "Pathogen word. Measured this morning: five CAA (JP) rows carry this "
    "verdict and all five are wrong. The defect is fixed in "
    "pipeline/_provenance.py and pinned by "
    "tests/test_morning_fix_2026_12_04.py. THIS ARCHIVE ROW IS NOT DELETED "
    "and not reworded; the verdict above stays on the record as written.]"
)


def _supersede_false_verdicts(wb) -> int:
    """Mark the archived false verdicts SUPERSEDED so the gate can re-read."""
    n = 0
    for name in ("Rejected", "Weekly_Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h or "Notes" not in h:
            continue
        iu, inotes = h.index("URL") + 1, h.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, iu).value or "").strip()
            quote = FALSE_PROVENANCE_VERDICTS.get(url)
            if quote is None:
                continue
            cell = ws.cell(r, inotes)
            text = str(cell.value or "")
            if "SUPERSEDED 2026-12-04" in text:
                continue
            cell.value = (text + SUPERSEDE_NOTE.format(quote=quote)).strip()
            n += 1
            print(f"   {name}:{r} verdict superseded  {url[-34:]}")
    return n


def _add_new_rows() -> int:
    """Queue the found recalls through the real code path."""
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False,
                                     encoding="utf-8") as fh:
        json.dump(NEW_ROWS, fh, ensure_ascii=False, indent=2)
        path = fh.name
    print(f"-- add_manual_row.py on {len(NEW_ROWS)} row(s)")
    proc = subprocess.run(
        [sys.executable, str(ROOT / "tools" / "add_manual_row.py"), path],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout)
    sys.stderr.write(proc.stderr)
    # A non-zero exit means at least one row did not land. That is reported,
    # not swallowed: a near-duplicate refusal is a legitimate outcome (an
    # extension of an already-published recall), and the caller reads the
    # per-row verdict lines above to tell which it was.
    if proc.returncode != 0:
        print(f"!! add_manual_row exit {proc.returncode} — see the per-row "
              f"verdicts above; a row refused as a near-duplicate is an "
              f"extension of a published recall and is accepted as refused")
    return proc.returncode


def _promote() -> int:
    print("-- promote_gate_passing --apply")
    proc = subprocess.run(
        [sys.executable, "-m", "pipeline.promote_gate_passing", "--apply"],
        cwd=str(ROOT), capture_output=True, text=True)
    sys.stdout.write(proc.stdout[-4000:])
    sys.stderr.write(proc.stderr[-2000:])
    return proc.returncode


def _apply_field_fixes(wb) -> int:
    n = 0
    for name in ("Recalls", "Pending", "Weekly_Review"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h:
            continue
        iu = h.index("URL") + 1
        for r in range(2, ws.max_row + 1):
            url = str(ws.cell(r, iu).value or "").strip()
            fix = FIXES.get(url)
            if fix is None:
                # The CAA URLs and the fiche URLs are both published with
                # varying capitalisation of the trailing path segment.
                for k, v in FIXES.items():
                    if url.lower() == k.lower():
                        fix = v
                        break
            if fix is None:
                continue
            for field, value in fix.items():
                if field == "note" or field not in h:
                    continue
                ws.cell(r, h.index(field) + 1).value = value
            if "Notes" in h:
                cell = ws.cell(r, h.index("Notes") + 1)
                text = str(cell.value or "")
                for stamp in DISCHARGED_STAMPS:
                    text = text.replace(stamp, "")
                if STAMP not in text:
                    text = (text + fix["note"])
                cell.value = " ".join(text.split())
            n += 1
            print(f"   {name}:{r} repaired  {url[-34:]}")
    return n


def _drop_ages_duplicate(wb) -> int:
    """Remove the Weekly_Review duplicate; annotate its archive copies."""
    dropped = 0
    if "Weekly_Review" in wb.sheetnames:
        ws = wb["Weekly_Review"]
        h = [c.value for c in ws[1]]
        iu, ip = h.index("URL") + 1, h.index("Product") + 1
        for r in range(ws.max_row, 1, -1):
            if (str(ws.cell(r, iu).value or "").strip() == AGES_FAQ_URL
                    and str(ws.cell(r, ip).value or "").strip() == AGES_PRODUCT):
                ws.delete_rows(r, 1)
                dropped += 1
                print(f"   Weekly_Review:{r} duplicate removed")
    annotated = 0
    for name in ("Rejected", "Weekly_Rejected"):
        if name not in wb.sheetnames:
            continue
        ws = wb[name]
        h = [c.value for c in ws[1]]
        if "URL" not in h or "Notes" not in h:
            continue
        iu, ip, inotes = h.index("URL") + 1, h.index("Product") + 1, h.index("Notes") + 1
        for r in range(2, ws.max_row + 1):
            if (str(ws.cell(r, iu).value or "").strip() != AGES_FAQ_URL
                    or str(ws.cell(r, ip).value or "").strip() != AGES_PRODUCT):
                continue
            cell = ws.cell(r, inotes)
            if "RESOLVED 2026-12-04" not in str(cell.value or ""):
                cell.value = (str(cell.value or "") + AGES_ARCHIVE_NOTE).strip()
                annotated += 1
                print(f"   {name}:{r} archive annotated")
    return dropped, annotated


def main() -> int:
    # The false verdicts have to be superseded BEFORE the promoter runs, or
    # its re-promotion guard blocks the two rows again.
    wb = openpyxl.load_workbook(XLSX)
    n_superseded = _supersede_false_verdicts(wb)
    wb.save(XLSX)
    wb.close()

    rc_add = _add_new_rows()
    rc_promote = _promote()

    wb = openpyxl.load_workbook(XLSX)
    n_fixed = _apply_field_fixes(wb)
    n_dropped, n_annotated = _drop_ages_duplicate(wb)
    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    rows = mirror_json_from_xlsx(XLSX, JSON_OUT)

    print(f"FALSE_VERDICTS_SUPERSEDED={n_superseded}")
    print(f"FIELD_ROWS_REPAIRED={n_fixed}")
    print(f"WEEKLY_REVIEW_DUPLICATES_REMOVED={n_dropped}")
    print(f"ARCHIVE_ROWS_ANNOTATED={n_annotated}")
    print(f"recalls.json re-mirrored: {rows} rows")
    # The add/promote exit codes are reported but do not fail this script:
    # a near-duplicate refusal is a correct outcome and the gate downstream
    # re-runs the whole suite over whatever actually landed.
    print(f"ADD_EXIT={rc_add} PROMOTE_EXIT={rc_promote}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
