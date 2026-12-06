# -*- coding: utf-8 -*-
"""Morning fix pass 2026-12-05 — the data half.

WHAT THIS REPAIRS
=================

1. ONE RECALL THE PIPELINE UNDERSTOOD AND THEN THREW AWAY
---------------------------------------------------------
CAA (JP) notice 00000036244, 武居商店「贅沢りんごソース」, 掲載日 2026/12/04,
対応開始日 2026年12月01日, reason カビによる汚染 — contamination by mould,
which R6 names in scope.

The collector read it correctly. pipeline/official_feeds/sources/japan.
map_caa_hazard has mapped カビ to "Mold" since it was written, and the row's
own Reason in Weekly_Rejected still begins "Mold | ...". But the row writer
in pipeline/official_feeds/main.py — the only one any workflow runs — did
not prefer rec.raw["hazard_en"], so the Pathogen column was filled from the
raw matcher needle instead, and that needle was `カヒ`: NFD splits the
dakuten off ビ. The publish gate then refused the row, correctly, because a
Pathogen no subscriber alert can reach is invisible; the confirm agent
archived it to Weekly_Rejected with RejectionReason "NO_REASON_RECORDED —
... treat as UNAUDITED, not as a confirmed rejection."

So the archived verdict is not a judgement on the recall. It is the residue
of a writer defect, which this morning's code half fixes in all three copies
of _row_for, with tests/test_morning_fix_2026_12_05.py holding every copy.
Here the archived verdict is marked SUPERSEDED — nothing is deleted — and
the recall is queued through the ordinary path with the hazard the collector
had already worked out.

2. EIGHT PRODUCTS AND SEVEN REASONS PUBLISHED IN FRENCH
-------------------------------------------------------
Fiches 24261, 24262, 24264, 24266, 24267, 24269, 24272 (La Ferme de la
Faubonnière) and 24276 (Carte Nature) were promoted on 2026-12-04 with live
"[needs cleanup: …]" stamps, which is reviewer 3 and the offline promoter
behaving as designed — they have no model and cannot translate. Eight tests
in the suite were red on main this morning because of these eight rows, so
unlike 2026-11-30 and 2026-12-03 the detector did see them. Every value
below is the English of the fiche's own fields, read today on
rappel.conso.gouv.fr, with the regulator's wording kept in Notes.

ONE INCIDENT, NOT SEVEN. All seven Faubonnière fiches carry "Marque de
salubrité: FR 41 049 002" and "Origine de la fiche: CRECHE FRERES La Ferme
de la Faubonnière". That is the same health mark and the same canner as
yesterday's four La ferme d'Aurélie fiches ("appertisés par la SARL Crèches
frères", estampille 41.049.002) and as fiche 24256, GAEC le Boel. One
canner's loss of retort control is now recalled under at least three brands
and twelve fiches. The register holds that as twelve rows with no link
between them; the EventID column exists and is empty on all twelve. Giving
them one EventID is a judgement about incident identity, so it is left for
George rather than taken here.

3. THREE ROWS BLOCKED ON A FIELD THEIR OWN TEXT ALREADY CARRIED
---------------------------------------------------------------
    Mattilsynet, VIET SAN Dried Whole Chilli, 02.12.2026
        Pathogen was "Plant vernemidler exceeding limit" — Norwegian
        "plantevernmidler" (plant protection products, i.e. pesticides)
        half-translated, the stem left in Norwegian. promote_gate_passing
        refused it: "matches no word any subscriber alert offers". The row's
        OWN Reason names the three actives in English — "ethion, fipronil
        (sum), tolfenpyrad" — and its own URL slug ends
        "...etter-funn-av-plantevernmidler-i-produktet". No fact is added.
        The same recall sits in Weekly_Rejected, rejected on 2026-12-04 as
        "no-authority-url: no official Mattilsynet press-release URL in the
        source article (news-only discovery)" — a correct verdict at the
        time, against a news.google.com URL. The re-discovery of 2026-12-05
        06:15 carries mattilsynet.no's own page, so that verdict no longer
        describes this row; it is marked SUPERSEDED.

    BLV (CH), GETROCKNETE FEIGEN, 02.12.2026, two rows (portal ids 1202 and
    1203)
        Pathogen AND Reason were both empty, so the gate held both rows —
        and filling the Pathogen only moved the hold onto the Reason. Both
        values are in each row's own Notes, in the FSVO's own title: "Lidl Schweiz ruft das
        Produkt «GETROCKNETE FEIGEN» wegen überschrittenem Höchstwert von
        Mykotoxinen zurück". Product is the German, translated.
        NOT RESOLVED, AND SAID SO: recallswiss.admin.ch/customer-access is a
        JavaScript portal that addresses each recall by URL fragment. Neither
        this pass nor any scraper under scrapers/ can render it, so what
        distinguishes portal id 1202 from 1203 — two different brands, two
        pack sizes, or a genuine double-post — is unknown. Both rows are
        repaired and offered to the ordinary promoter. If the near-duplicate
        rule refuses the second that is the correct outcome and is reported
        as refused; it is not worked around, and no distinguishing detail is
        invented to force both through.
        merge_master._normalize_url_for_dedup was checked and is NOT at
        fault here: it preserves the fragment, so 1202 and 1203 are distinct
        dedup keys.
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

STAMP = "morning fix 2026-12-05"

DISCHARGED_STAMPS = (
    "[needs cleanup: Product not in English]",
    "[needs cleanup: Company/Brand not in English]",
    "[needs cleanup: Reason not in English]",
    "[needs cleanup: Reason not in English and no verified translation on file]",
)

# ──────────────────────────────────────────────────────────────────────────
# 1. The recall the writer defect threw away. Queued through
#    tools/add_manual_row.py -> merge_master.append_to_pending, so it gets
#    the same dedup, validation and review stages as any scraped row. Tier
#    and Region are computed there and Pathogen is canonicalised there, so
#    they are not set here.
# ──────────────────────────────────────────────────────────────────────────
NEW_ROWS = [
    {
        "Date": "2026-12-04",
        "Source": "CAA (JP)",
        "Company": "Takei Shoten",
        "Brand": "Takei Shoten",
        "Product": "Luxury apple sauce",
        "Pathogen": "Mold",
        "Reason": "Contamination by mould",
        "Class": "Recall",
        "Country": "Japan",
        "URL": ("https://www.recall.caa.go.jp/result/detail.php"
                "?rcl=00000036244&screenkbn=01"),
        "Notes": (
            "Queued by the morning fix pass 2026-12-05 from the CAA food "
            "recall listing (screenkbn=01, category=1), 掲載日 2026/12/04, "
            "対応開始日 2026年12月01日, 管理番号 00000036244. Read on the CAA's "
            "own notice: title 武居商店「贅沢りんごソース」（南部市場直売所、"
            "神奈川県立商工高等学校 校内自動販売機、文化祭・各種イベントで販売） - "
            "返金／回収, reason カビによる汚染, 商品名 贅沢りんごソース. Date is "
            "the 掲載日, which is the field every other CAA row in this "
            "register uses. Class is \"Recall\" to match every other CAA row "
            "rather than invent a value for 返金／回収. The firm publishes no "
            "English name, so the Company is the standard romanization of "
            "武居商店 (operator rule 2026-10-01). The notice names mould and "
            "no organism, so no genus or species is written here. "
            "WHY THIS IS A MANUAL ROW: the collector already had this hazard "
            "— pipeline/official_feeds/sources/japan.map_caa_hazard maps カビ "
            "to \"Mold\" and the archived row's Reason still begins "
            "\"Mold | \" — but pipeline/official_feeds/main._row_for did not "
            "prefer rec.raw['hazard_en'], so the Pathogen was written from "
            "the raw matcher needle 'カヒ' (NFD splits the dakuten off ビ). "
            "The publish gate refused that correctly and the confirm agent "
            "archived the row with NO_REASON_RECORDED. The writer is fixed "
            "in all three copies of _row_for in this morning's code half; "
            "tests/test_morning_fix_2026_12_05.py holds every copy. "
            "[original company: 武居商店] [original brand: 武居商店] "
            "[original product: 贅沢りんごソース] "
            "[original Reason (ja): \"カビによる汚染\"]"),
    },
]

# ──────────────────────────────────────────────────────────────────────────
# 2+3. Field repairs, keyed on the row's own URL. Every value is the
#      English of the regulator's own field, read today, or — for the two
#      rows in section 3 — the English of a value already on the row.
#      The original is always kept in Notes.
# ──────────────────────────────────────────────────────────────────────────
_FAUB_REASON = ("No assurance of the retort sterilisation (appertisation) "
                "process")

_FAUB_COMMON = (
    "[morning fix 2026-12-05: Product and Reason were both French and the "
    "row carried a live stamp for each; eight tests in the suite were red on "
    "main because of this row and its siblings. Read today on the fiche "
    "itself: Marque \"La Ferme de la Faubonnière\", Lot \"Tous les lots\", "
    "commercialisation \"Du 01/06/2023 au 06/10/2026\", Motif \"Absence de "
    "garantie du process d'appertisation\", Risques \"Clostridium botulinum "
    "(agent responsable du botulisme)\", Marque de salubrité \"FR 41 049 "
    "002\", Origine de la fiche \"CRECHE FRERES La Ferme de la "
    "Faubonnière\", Nature juridique \"Volontaire (sans arrêté "
    "préfectoral)\", Distributeurs \"Voir document joint\" "
    "(Liste_des_magasins.pdf), Zone \"France entière\", Informations "
    "complémentaires \"Les produits sont retirés de la consommation en vertu "
    "du principe de précaution inscrit dans la loi depuis 2005.\" No GTIN "
    "and no date limite on the fiche. SAME CANNER AS 2026-12-04: health mark "
    "41 049 002 and \"CRECHE FRERES\" are the estampille and the conserveur "
    "named on the four La ferme d'Aurélie fiches of 03/12 and on fiche 24256 "
    "(GAEC le Boel), so these seven notices are the same loss of retort "
    "control under a third brand. Pathogen and Tier 1 were already right and "
    "are untouched.] ")

FIXES = {
    # ---- fiche 24272 — Graisse de canard -----------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24272/interne": {
        "Product": "Duck fat, 300 g glass jar with twist-off cap, all lots",
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0045 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Autres, H1 "
                 "\"Graisse de canard\", Conditionnements \"Bocal en verre "
                 "avec capsule twist off 300g\", Température \"Produit à "
                 "conserver à température ambiante\". "
                 "[original product: graisse de canard] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24269 — Foie gras de canard ----------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24269/interne": {
        "Product": ("Duck foie gras: fully sterilised (conserve) in 100 g, "
                    "180 g and 320 g twist-off glass jars; half-cooked "
                    "semi-preserved (mi-cuit) in 100 g, 180 g and 320 g \"Le "
                    "Parfait\" glass jars with orange rubber seal — all lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0042 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Viandes, H1 "
                 "\"Foie gras de canard\", Modèles ou références \"Foie gras "
                 "de canard (conserve), Foie gras de canard mi-cuit "
                 "(semi-conserve)\", Conditionnements \"Bocal en verre avec "
                 "capsule twist off (conserve) 100g, 180g, 320g Bocal en "
                 "verre \"Le Parfait\" avec caoutchouc orange (semi-conserve) "
                 "100g, 180g, 320g\", Température \"Produit à conserver au "
                 "réfrigérateur\" (this is the one fiche of the seven stored "
                 "chilled, because of the semi-conserve). \"Foie gras\" is "
                 "the food's standard English name and is kept. "
                 "[original product: foie gras de canard (conserve), foie "
                 "gras de canard mi-cuit (semi-conserve)] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24267 — Rillons de canard ------------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24267/interne": {
        "Product": ("Duck rillons, 180 g glass jar with twist-off cap, all "
                    "lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0040 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Viandes, H1 "
                 "\"Rillons de canard\", Conditionnements \"Bocal en verre "
                 "avec capsule twist off 180g\", Température \"Produit à "
                 "conserver à température ambiante\". \"Rillons\" has no "
                 "standard English name and is kept as the loanword with an "
                 "English modifier, as \"ravioles\" is on fiche 24215; the "
                 "fiche describes the food no further, so nothing is added. "
                 "[original product: rillons de canard] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24266 — Plats cuisinés ---------------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24266/interne": {
        "Product": ("Cooked dishes: coq au vin; duck sausages with beans; "
                    "duck sausages with lentils; duck civet; duck with morel "
                    "mushrooms; duck choucroute — 320 g to 2.8 kg glass "
                    "jars, all lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0039 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Plats préparés et "
                 "snacks, H1 \"Plats cuisinés Ferme de la Faubonnière\", "
                 "Modèles ou références \"Coq au vin, Saucisses de canard aux "
                 "haricots, Saucisses de canard aux lentilles, Civet de "
                 "canard, Canard aux morilles, Choucroute de canard\", "
                 "Conditionnements \"Bocal en verre avec capsule twist off "
                 "320g, 375g, 600g, 750g, 900g, 950g, 1.4kg, 2.8 kg\", "
                 "Température \"Produit à conserver à température ambiante\". "
                 "\"Coq au vin\", \"civet\" and \"choucroute\" are kept as "
                 "the dishes' standard English names. "
                 "[original product: coq au vin, saucisses de canard aux "
                 "haricots, saucisses de canard aux lentilles, civet de "
                 "canard, canard aux morilles, choucroute de canard] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24264 — Conserves de confit de canard ------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24264/interne": {
        "Product": ("Preserves made with duck confit: duck confit with "
                    "lentils; confited duck gizzards; confited duck gizzards "
                    "and hearts; confit of 2 legs; confit of 2 breasts "
                    "(magrets); duck confit with beans; cassoulet with duck "
                    "confit — 200 g to 950 g glass jars, all lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0037 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Viandes, H1 "
                 "\"Conserves à base de confit de canard\", Modèles ou "
                 "références \"Confit de canard aux lentilles, gésiers de "
                 "canard confits, gésiers et cœurs de canard confits, confit "
                 "2 cuisses, confit 2 magrets, confit de canard aux haricots, "
                 "cassoulet au confit de canard\", Conditionnements \"Bocal "
                 "en verre avec capsule twist off 200g, 650g, 750g, 900g, "
                 "950g\", Température \"Produit à conserver à température "
                 "ambiante\". \"Confit\", \"magret\" and \"cassoulet\" are "
                 "kept as the foods' standard English names. "
                 "[original product: confit de canard aux lentilles, gésiers "
                 "de canard confits, gésiers et cœurs de canard confits, "
                 "confit 2 cuisses, confit 2 magrets, confit de canard aux "
                 "haricots, cassoulet au confit de canard] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24262 — Terrines de volailles --------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24262/interne": {
        "Product": ("Poultry terrines: duck terrine with foie gras; duck "
                    "terrine with green peppercorns; guinea fowl terrine with "
                    "morel mushrooms; poultry liver terrine — 100 g and 180 g "
                    "glass jars, all lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0035 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Viandes, H1 "
                 "\"Terrines de volailles\", Modèles ou références \"Terrines "
                 "de canard au foie gras, terrine de canard au poivre vert, "
                 "terrine de pintade aux morilles, terrine de foie de "
                 "volaille\", Conditionnements \"Bocal en verre avec capsule "
                 "twist off 100 g, 180g,\" (the fiche's own trailing comma), "
                 "Température \"Produit à conserver à température ambiante\". "
                 "\"Terrine\" and \"foie gras\" are kept as the foods' "
                 "standard English names. "
                 "[original product: terrines de canard au foie gras, terrine "
                 "de canard au poivre vert, terrine de pintade aux morilles, "
                 "terrine de foie de volaille] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24261 — Rillettes de volailles -------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24261/interne": {
        "Product": ("Poultry rillettes: duck duo; duck grattons; duck "
                    "rillettes with Cheverny; chicken rillettes — 100 g, "
                    "150 g, 180 g and 280 g glass jars, all lots"),
        "Reason": _FAUB_REASON,
        "note": (" " + _FAUB_COMMON + "Fiche réf. 2026-12-0034 • Version 1, "
                 "date 04/12/2026, catégorie Alimentation / Viandes, H1 "
                 "\"Rillettes de volailles\", Modèles ou références \"Duo de "
                 "canard, grattons de canard, rillettes de canard au "
                 "Cheverny, rillettes de poulet,\" (the fiche's own trailing "
                 "comma), Conditionnements \"Bocal en verre avec capsule "
                 "twist off 100 g, 150g, 180g, 280g\", Température \"Produit "
                 "à conserver à température ambiante\". \"Rillettes\" is kept "
                 "as the food's standard English name; \"grattons\" has none "
                 "and the fiche describes it no further, so it is kept as "
                 "written and nothing is added; \"Cheverny\" is a protected "
                 "appellation and is kept as written. "
                 "[original product: duo de canard, grattons de canard, "
                 "rillettes de canard au cheverny, rillettes de poulet,] "
                 "[original Reason (fr): \"Absence de garantie du process "
                 "d'appertisation\"]"),
    },
    # ---- fiche 24276 — Carte Nature salad ----------------------------
    "https://rappel.conso.gouv.fr/fiche-rappel/24276/interne": {
        "Product": ("Balanced salad with green lentils and tofu, 160 g "
                    "plastic tray, GTIN 3760018883176, lot K316B, use-by "
                    "10/12/2026"),
        "note": (
            " [morning fix 2026-12-05: the Product was French and the row "
            "carried a live stamp for it; the Reason was already English and "
            "is untouched. Read today on fiche 24276 (Fiche réf. "
            "2026-12-0049 • Version 1, date 04/12/2026): H1 \"Salade "
            "équilibre aux lentilles vertes et tofu\", sub-heading \"Carte "
            "Nature\", Origine de la fiche \"BPC KAMBIO BPC KAMBIO\", "
            "catégorie Alimentation / Plats préparés et snacks, Marque "
            "\"Carte Nature\", Modèles ou références \"Salade équilibre aux "
            "lentilles vertes et tofu Carte Nature\", GTIN \"3760018883176\", "
            "Lot \"K316B\", \"Date limite de consommation 10/12/2026\", "
            "Conditionnements \"Barquette plastique 160g\", commercialisation "
            "\"Du 16/11/2026 au 10/12/2026\", Motif \"Détection Listeria "
            "monocytogenes <10 ufc/g\", Risques \"Listeria monocytogenes "
            "(agent responsable de la listériose)\", Numéro de contact "
            "\"0659164676\", Distributeurs \"Vitafrais Relais vert Boutique "
            "Léa Nature\", Zone \"France entière\". The brand name is dropped "
            "from the end of the Product because it is already the Brand and "
            "the Company; nothing else is removed. Company is left as "
            "\"Carte Nature\" — the fiche publishes no manufacturer, and "
            "\"BPC KAMBIO\" is the Origine de la fiche, not a name the fiche "
            "gives as the recalling firm.] "
            "[original product: salade équilibre aux lentilles vertes et tofu "
            "carte nature]"),
    },
    # ---- Mattilsynet — VIET SAN Dried Whole Chilli (Pending) ----------
    ("https://www.mattilsynet.no/tilbakekallinger/maci-as-kaller-tilbake-"
     "viet-san-dried-whole-chilli-torket-chilipepper-fra-vietnam-etter-funn-"
     "av-plantevernmidler-i-produktet"): {
        "Pathogen": ("Pesticide residues (ethion, fipronil, tolfenpyrad) "
                     "exceeding limit"),
        "Company": "Maci AS",
        "note": (
            " [morning fix 2026-12-05: Pathogen was \"Plant vernemidler "
            "exceeding limit\" — Norwegian \"plantevernmidler\" (plant "
            "protection products, i.e. pesticides) half-translated, with the "
            "stem left in Norwegian — and pipeline/promote_gate_passing "
            "refused the row: \"Pathogen 'Plant vernemidler exceeding limit' "
            "matches no word any subscriber alert offers\", which is the gate "
            "doing its job. The three actives are named in English on the "
            "row's OWN Reason, \"Found plant protection chemicals (ethion, "
            "fipronil (sum), tolfenpyrad) exceeding limits in the product. "
            "These chemicals are not approved for use in the EU and may pose "
            "an acute health risk.\", and the row's own URL slug ends "
            "\"...etter-funn-av-plantevernmidler-i-produktet\". No fact is "
            "added and no page was fetched: mattilsynet.no refuses this "
            "sandbox, and scrapers/europe_non_eu/mattilsynet.py is the "
            "pipeline's own reader for this host. The Pathogen is rewritten "
            "to the register's own convention for this hazard class, which "
            "reaches a subscriber through \"pesticide\" and \"residue\"; "
            "\"ethion\" and \"fipronil\" are added to "
            "tools/alert_vocab.py in this morning's code half so each active "
            "is also reachable alone, as \"tolfenpyrad\" and "
            "\"chlorpyrifos\" already were. Reason, Company, Brand, Product "
            "and Date were already right and are untouched. Company is "
            "re-spelled from the scraper's \"MACI AS\" to \"Maci AS\", "
            "which is the register's existing spelling for this firm — the "
            "same firm's Red Holy Basil recall published on 2026-12-04 uses "
            "it — because tests/test_firm_names_are_uniform.py holds one "
            "spelling per name and failed on the pair. Brand \"VIET SAN\" "
            "is the brand as Mattilsynet prints it and is left as written.]"),
    },
    # ---- BLV (CH) — dried figs, portal ids 1202 and 1203 (Pending) ----
    "https://www.recallswiss.admin.ch/customer-access/#Recalls/1202": {
        "Pathogen": "Mycotoxins exceeding limit",
        "Product": "Dried figs",
        "Reason": ("Maximum permitted level for mycotoxins exceeded - FSVO "
                   "public recall"),
        "note": (
            " [morning fix 2026-12-05: Pathogen was empty and the publish "
            "gate held the row on it, and with the Pathogen filled the gate held it "
            "on an empty Reason as well. Both values are in the row's OWN "
            "Notes, in the FSVO's own title: \"Lidl Schweiz ruft das Produkt "
            "«GETROCKNETE FEIGEN» wegen überschrittenem Höchstwert von "
            "Mykotoxinen zurück\" — the maximum level for mycotoxins "
            "exceeded. The notice names mycotoxins generically and no "
            "specific toxin, so none is written here. Product is the English "
            "of the row's own German. No page was fetched: "
            "recallswiss.admin.ch/customer-access is a JavaScript portal that "
            "addresses each recall by URL fragment and renders for no fetcher "
            "available to this pass. WHAT IS STILL UNKNOWN: this row and "
            "portal id 1203 carry identical Company, Product, date and FSVO "
            "title, and what distinguishes them — two brands, two pack sizes, "
            "or a double-post — cannot be read. Both are offered to the "
            "ordinary promoter with no invented distinguishing detail; if the "
            "near-duplicate rule refuses one, that refusal is accepted and "
            "reported. merge_master._normalize_url_for_dedup was checked and "
            "preserves the fragment, so 1202 and 1203 are distinct dedup "
            "keys and the collapse is not coming from there.] "
            "[original product: GETROCKNETE FEIGEN]"),
    },
    "https://www.recallswiss.admin.ch/customer-access/#Recalls/1203": {
        "Pathogen": "Mycotoxins exceeding limit",
        "Product": "Dried figs",
        "Reason": ("Maximum permitted level for mycotoxins exceeded - FSVO "
                   "public recall"),
        "note": (
            " [morning fix 2026-12-05: Pathogen was empty and the publish "
            "gate held the row on it, and with the Pathogen filled the gate held it "
            "on an empty Reason as well. Both values are in the row's OWN "
            "Notes, in the FSVO's own title: \"Lidl Schweiz ruft das Produkt "
            "«GETROCKNETE FEIGEN» wegen überschrittenem Höchstwert von "
            "Mykotoxinen zurück\". The notice names mycotoxins generically "
            "and no specific toxin, so none is written here. Product is the "
            "English of the row's own German. Portal id 1203; see the note on "
            "portal id 1202 for what is still unknown about the pair.] "
            "[original product: GETROCKNETE FEIGEN]"),
    },
}

# ──────────────────────────────────────────────────────────────────────────
# Archived verdicts that no longer describe their row. Keyed on the
# archived row's URL; nothing is deleted, each gains a note.
# ──────────────────────────────────────────────────────────────────────────
SUPERSEDE_NOTE = (
    " [SUPERSEDED {date} — the verdict below no longer describes this "
    "recall: {why} This row is kept as the audit trail of the defect, not as "
    "a judgement on the recall. Archives are append-only; nothing here is "
    "deleted.]")

SUPERSEDED_VERDICTS = {
    # CAA 00000036244 — archived on the writer defect, not on its merits.
    ("https://www.recall.caa.go.jp/result/detail.php"
     "?rcl=00000036244&screenkbn=01"): (
        "its RejectionReason is \"NO_REASON_RECORDED — ... treat as "
        "UNAUDITED, not as a confirmed rejection\", and the Pathogen it was "
        "refused on, 'カヒ', was never a hazard the regulator wrote: it is "
        "the NFD-flattened matcher needle for カビ (mould), written into the "
        "Pathogen column by pipeline/official_feeds/main._row_for because "
        "that module discarded rec.raw['hazard_en']='Mold'. The writer is "
        "fixed in all three copies in the code half of 2026-12-05 and the "
        "recall is published with the hazard the collector had already "
        "mapped."),
    # Mattilsynet VIET SAN chilli — rejected against a news URL.
    ("https://news.google.com/rss/articles/CBMi_AFBVV95cUxNRzExb1ROamRpZURr"
     "RUItMlJNUDhhUE5VSFNNSWRGd0ROYVdtOUdZVzhNQ056ZmVsd0ZVYTRQR19iQ0VEakls"
     "d0V4MWNfMENYWG95a2pxMkh3RWFwNE1Xck0zVHdEM2FSQU02VXlZazNsaTJaY0VZQ056"
     "Q1N4NFE0TnF4QUpJaTVVakgzazRtQ3VodlhxVE82b2o2UFJuZXJoSWs5eXRkREZWQ3lv"
     "a3FVNXJoNXJNTjJRaURBYm1kVDN5Rm1iek0zY2wxVHJ4cFF5NmZQejFDWjVZN0RmZmVJ"
     "NmVsUHVWVm1vNXJBWDREd3BpNUwwVS1LWFYyX2s?oc=5"): (
        "it reads \"no-authority-url: no official Mattilsynet press-release "
        "URL in the source article (news-only discovery)\", which was correct "
        "on 2026-12-04 against this news.google.com URL. The same recall was "
        "re-discovered on 2026-12-05 06:15 carrying mattilsynet.no's own "
        "page, so the stated cause no longer holds for it."),
}


def _supersede(wb) -> int:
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
            why = SUPERSEDED_VERDICTS.get(url)
            if why is None:
                for k, v in SUPERSEDED_VERDICTS.items():
                    if url.lower() == k.lower():
                        why = v
                        break
            if why is None:
                continue
            cell = ws.cell(r, inotes)
            text = str(cell.value or "")
            if "SUPERSEDED 2026-12-05" in text:
                continue
            cell.value = (text + SUPERSEDE_NOTE.format(
                date="2026-12-05", why=why)).strip()
            n += 1
            print(f"   {name}:{r} verdict superseded  {url[-40:]}")
    return n


def _add_new_rows() -> int:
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
    sys.stdout.write(proc.stdout[-6000:])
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
                    text = text + fix["note"]
                cell.value = " ".join(text.split())
            n += 1
            print(f"   {name}:{r} repaired  {url[-40:]}")
    return n


def main() -> int:
    # The superseding has to happen BEFORE the promoter runs, or the
    # re-promotion guard reads the stale verdicts and blocks the rows again.
    wb = openpyxl.load_workbook(XLSX)
    n_superseded = _supersede(wb)
    wb.save(XLSX)
    wb.close()

    # The Pending field repairs have to happen BEFORE the promoter too: the
    # Pathogen is the field the gate is holding those three rows on.
    wb = openpyxl.load_workbook(XLSX)
    n_pending = _apply_field_fixes(wb)
    wb.save(XLSX)
    wb.close()

    rc_add = _add_new_rows()
    rc_promote = _promote()

    # Re-run over Recalls, so a row promoted a moment ago by the promoter
    # gets its translation too.
    wb = openpyxl.load_workbook(XLSX)
    n_fixed = _apply_field_fixes(wb)
    wb.save(XLSX)
    wb.close()

    from pipeline.merge_master import mirror_json_from_xlsx
    rows = mirror_json_from_xlsx(XLSX, JSON_OUT)

    print(f"FALSE_VERDICTS_SUPERSEDED={n_superseded}")
    print(f"PENDING_ROWS_REPAIRED_PRE_PROMOTE={n_pending}")
    print(f"FIELD_ROWS_REPAIRED_POST_PROMOTE={n_fixed}")
    print(f"recalls.json re-mirrored: {rows} rows")
    print(f"ADD_EXIT={rc_add} PROMOTE_EXIT={rc_promote}")
    return 0


if __name__ == "__main__":                              # pragma: no cover
    raise SystemExit(main())
