"""English-output policy — one place, deterministic, zero tokens.

THE RULE (operator, 2026-08-02)
===============================
    "everything in English except brand / or product name"

Company, Brand and Product are NAMES. "Scic des Abattoirs du Comminges",
"brie a l'ail", "Χούμους" and "Freshona Bio Beerenmischung" are what the
product is actually called, and translating them would make the row harder to
match against the regulator's own page, not easier. They stay as published.

Every other field is DESCRIPTION and must read in English: Reason, Class,
Pathogen, Country, Region.

WHAT WAS WRONG (audit 2026-08-02)
=================================
157 published rows carried a non-English Reason. Three distinct causes, and
each needs a different fix — which is why this is a module and not a
find-and-replace:

  1. RASFF publishes its notification subject BILINGUALLY, native language and
     English separated by "//", "/", "/////" or ";", in either order:

         "Presencia de Salmonela spp en salchichón procedente de España //
          Presence of Salmonella spp. in cured sausage from Spain;
          risk: serious; category: meat and meat products"

         "Listeria in foie gras from Bulgaria / Listeria en bloc de foie gras
          de pato procedente de Bulgaria; risk: serious; ..."

     Note the second one puts English FIRST. Taking "the part after the
     slash" would have produced Spanish on half the corpus. split_bilingual()
     scores both sides and keeps the English one, preserving the
     "; risk: …; category: …" tail that is part of the house RASFF format.

  2. HALF-TRANSLATED FRENCH. The enricher translated the opening words and
     stopped:

         "Presence of salmonelle dans le produit"
         "Detection of Listeria monocytogenes suite à une analyse"
         "Suspected contamination with Listeria monocytogenes, associée à des
          instructions de cuisson jugées insuffisamment explicites"

     These are the worst kind, because they LOOK translated. They are handled
     by REASON_EN, a verified per-string table: every entry below was read and
     translated individually rather than pattern-substituted, because
     RappelConso motifs carry clinically meaningful distinctions —
     "suspicion de" (suspected) vs "mise en évidence de" (demonstrated) vs
     "présence présumée" (presumed present) are not interchangeable in a food
     safety brief.

  3. WHOLE-SENTENCE GERMAN, SPANISH, ITALIAN from BVL, BLV, AESAN and the
     Ministero della Salute — also in REASON_EN.

WHY A TABLE RATHER THAN A PHRASE ENGINE
---------------------------------------
A phrase engine that turns "présence de" into "presence of" would mangle
"présence présumée" and "absence de test d'étanchéité". These strings are
published to subscribers as the reason a food was recalled; a wrong tense or a
dropped "suspected" is a factual error about a public-health event. Every
translation here is auditable: the French is quoted next to the English.

New source strings that match nothing are NOT guessed at — to_english()
returns None and the caller leaves the row alone and reports it. Silence beats
a machine-translated hazard description.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Dict, Optional, Tuple

# ── Language detection ──────────────────────────────────────────────────────
# Function words only. Content words (pathogen names, food names) are shared
# across languages and would produce false positives on correct English rows.
_MARKERS: Dict[str, frozenset] = {
    "fr": frozenset("""
        à a l au aux d
        de du des la le les un une dans sur et est pour par avec sans
        presence présence détection detection produit produits rappel
        conforme suite raison teneur élevé eleve dépassement présent lié ainsi
        notre nos cette ce ces qui que été être sont fait mise évidence
        analyse échantillon lot lots seuil réglementaire vendu vendus
    """.split()),
    "es": frozenset("""
        por en presencia de la el los las una alerta procedentes debido
        productos retirada consumo alimentaria seguridad española agencia
        nutrición ampliación relativa encima límites permitidos supera
    """.split()),
    "de": frozenset("""
        der die das und von mit für nicht wurde kann rückruf produkt wurden
        nachgewiesen kontamination auf werden ruft zurück einer eines dem den
        aufgrund wird vom bei über
    """.split()),
    "it": frozenset("""
        di il la le dei della per con nel prodotto richiamo presenza dovuto
        lotto sono stato superiore limiti legge proveniente dall
    """.split()),
    "pt": frozenset("""
        de do da dos das para com produto recolha presença devido lote nao não
    """.split()),
    "nl": frozenset("""
        van het de een en met voor niet terugroeping product wordt kan bij
    """.split()),
    "pl": frozenset("""
        w na do nie oraz produkt partia wycofanie ze przez jest przekroczenia
        pochodzącej poziomie
    """.split()),
}

# Audit 2026-08-04: "a" and "à" are now French markers, so an English string
# using the article "a" must earn its keep here or it would be misread.
_ENGLISH_MARKERS = frozenset("""
    a an at by on it its
    the of in from and or with due to detected detection presence recalled
    recall because above level levels limit limits contamination possible
    potential risk category product products batch sold may been has have was
    were is are this that following after not present analysis compliant
    non-compliant testing sample samples exceeded during own-check demonstrated
    suspected withdrawn consumed manufacture supplier
""".split())

_GREEK = re.compile(r"[Ͱ-Ͽἀ-῿]")
_CYRILLIC = re.compile(r"[Ѐ-ӿ]")

_WORD = re.compile(r"[a-zà-ÿąćęłńóśźż']+")


def _words(text) -> frozenset:
    return frozenset(_WORD.findall(str(text or "").lower()))


# Two-letter tokens that are function words in one language and US state
# codes in another. Audit 2026-08-04: an FDA product description ending
# "...Distributed to Asian grocery stores in AZ, CA, FL, HI, IL, KS, LA, MD,
# MO, NC, NH, NV, NY, OK, PA, TX, UT (17 states)" was classified ITALIAN,
# because lowercasing turned IL and LA into the Italian articles "il" and
# "la" — two hits, threshold met. split_bilingual() then treated the comma
# clause as a foreign-language half and truncated the product.
#
# The test is precise rather than a blocklist: a marker is discarded only
# when EVERY occurrence of it in the ORIGINAL text is an all-caps two-letter
# token. "à la" in running text is untouched; "LA" in a state list is not a
# language signal.
_ALLCAPS2 = re.compile(r"\b[A-Z]{2}\b")


def _drop_abbreviation_markers(text: str, hits: frozenset) -> frozenset:
    raw = str(text or "")
    caps = {m.lower() for m in _ALLCAPS2.findall(raw)}
    if not caps:
        return hits
    keep = set()
    for word in hits:
        if len(word) != 2 or word not in caps:
            keep.add(word)
            continue
        # Present as an ordinary lowercase/Capitalised word somewhere too?
        if re.search(r"(?<![A-Za-z])" + re.escape(word) + r"(?![A-Za-z])",
                     raw.replace(word.upper(), "")):
            keep.add(word)
    return frozenset(keep)


def detect_language(text) -> Optional[str]:
    """Return a language code when `text` is confidently NOT English.

    Returns None for English and for anything too short to judge. Deliberately
    conservative: two independent function-word hits are required, so a single
    borrowed word ("saumure", "fiche") never trips it.
    """
    s = str(text or "")
    # A non-Latin script only makes the FIELD non-English when it carries the
    # message. An English sentence that quotes a Greek laboratory name or a
    # Greek product name is still an English sentence — that is the same
    # "names stay as published" principle the whole policy rests on. Require
    # the non-Latin script to be a real share of the letters, not a fragment.
    for rx, code in ((_GREEK, "el"), (_CYRILLIC, "ru")):
        foreign_chars = len(rx.findall(s))
        latin_chars = len(re.findall(r"[A-Za-zÀ-ÿ]", s))
        if foreign_chars >= 8 and foreign_chars >= 0.20 * (latin_chars + foreign_chars):
            return code
    w = _words(s)
    if len(w) < 2:
        return None
    best, score = None, 0
    for lang, markers in _MARKERS.items():
        hit = _drop_abbreviation_markers(s, w & markers)
        n = len(hit)
        if n > score:
            best, score = lang, n
    if score < 2:
        return None
    # A string can legitimately carry a few French words while being English
    # overall — "Fromagerie P. Jacquin & Fils brand Valençay AOP \"fromage de
    # chèvre au lait cru\" recalled due to generic E. coli" is an English
    # sentence quoting a French cheese name. The foreign side has to actually
    # win, not merely appear.
    if len(w & _ENGLISH_MARKERS) > score:
        return None
    return best


def looks_non_english(text) -> bool:
    return detect_language(text) is not None


# ── Product and firm names are published in English (operator 2026-10-01) ──
#
#     "ALL must be the product in english ... the firm must be in english if
#      available"                                      — operator, 2026-10-01
#
# This REPLACES the 2026-08-02 rule that Company, Brand and Product are names
# kept exactly as the regulator published them. The dashboard showed
# Japanese and Greek product and firm names and ~630 French product
# descriptions ("haché de boeuf", "perles des mers"); a reader of an English
# register cannot use them.
#
#   Product  — English. Translate the food description; keep brand names,
#              protected names (AOP/PDO/IGP) and lot / weight / date details.
#   Company, Brand — as published when written in Latin letters (a French
#              firm's name IS its name). In a non-Latin script, the firm's
#              own English name when one is published, otherwise the standard
#              romanization.
#   The original-language value is kept in Notes as
#   "[original product: …]" / "[original company: …]", so a row can still be
#   matched against the regulator's page.
#
# Translation needs a model, so it happens in reviewer 2 (self-hosted). The
# deterministic gates (reviewer 3, the offline promoter) cannot translate;
# they stamp "[needs cleanup: Product not in English]" and the daily Morning
# Fix pass translates what is stamped. Held by
# tests/test_product_and_firm_names_are_english.py.
_NON_LATIN = re.compile(
    r"[\u0370-\u03ff\u1f00-\u1fff\u0400-\u04ff\u0590-\u05ff\u0600-\u06ff"
    r"\u0e00-\u0e7f\u3040-\u30ff\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7af]")


def has_non_latin_script(text) -> bool:
    """Two or more letters of a non-Latin script. One is not enough: RASFF
    writes the Greek mu in "μg/kg"."""
    return len(_NON_LATIN.findall(str(text or ""))) >= 2


# A translated Product legitimately KEEPS foreign proper names — "Bouchée à
# la reine (chicken vol-au-vent)", "Tomme de Burdignes (whole, 1/8, 1/4)" —
# which the function-word detector reads as French. Any of these English
# words in the string means the description has been put into English.
_ENGLISH_PRODUCT_WORDS = frozenset("""
    with and of in the for from plain organic frozen fresh smoked dried dry
    cured cooked raw whole sliced ground grated salted unsalted spicy sweet
    chicken pork beef veal lamb duck turkey poultry ham sausage sausages
    bacon fish salmon trout tuna cod herring mackerel shrimp shrimps oysters
    mussels squid cheese cheeses milk butter cream yogurt eggs egg bread
    cake cakes pastry salad sauce soup juice juices tea coffee chocolate
    spread rice pasta noodles flour seeds nuts figs fruit fruits vegetables
    lettuce sprouts spices pepper oil honey jelly meal meals
    pie tray jar pack packs bag bags bottle bottles box
    sold counter approx lot lots batch best before use by all
""".split())
#
# "sandwich" AND "sandwiches" WERE HERE AND ARE FRENCH WORDS TOO
# (morning fix pass 2026-11-24). Exactly the "pâté" defect below, one list
# entry along: "sandwich" is the ordinary French word for a sandwich, so a
# wholly French RappelConso product list that happens to contain one scored
# as already-English and no gate stamped it. Published 2026-11-23, fiche
# 24150, E.Leclerc Atout Sud, Listeria monocytogenes, Tier 1:
#
#     'jambon cuit supérieur découenné dégraissé au torchon; cornet jambon
#      blanc, bruschetta jambon champignons, pizza reine, pizza fermière,
#      complet jambon, sandwich jambon beurre, sandwich jambon fromage,
#      croque monsieur, croissant au jambon;'
#
# TWO words in it are in _FRENCH_FOOD_WORDS ("jambon", "fromage", plus
# "fermière") and the detector still returned False, because every clause of
# product_needs_english() treats one English word as a veto on the whole
# detector and "sandwich" was that word. The row carried no cleanup stamp and
# the four language tests stayed green on main with it published.
#
# MEASURED before removing them, on all 2,491 published rows: dropping
# "sandwich"/"sandwiches" plus adding the "râpé" family below flags exactly
# the two defective rows of 2026-11-23 and NOTHING else. Zero false
# positives. Held by tests/test_morning_fix_2026_11_24_detector_gaps.py.
#
# "pâté" WAS HERE AND IS A FRENCH WORD (audit 2026-10-27).
#
# _FRENCH_FOOD_WORDS below leaves out words shared with English on purpose,
# so that a kept French proper name never trips the detector. The mirror of
# that rule was never applied: a word shared with French must not be counted
# as EVIDENCE OF ENGLISH. "pâté" — accents and all — is the French spelling,
# and every clause below treats one English word as a veto on the whole
# detector. So "pâté aux olives" (RappelConso fiche 23933, Listeria, Tier 1,
# published 2026-10-26) scored as already-English on the strength of the one
# word in it that is French, and no gate stamped it.
#
# MEASURED on all 2184 published rows before removing it: two rows carry
# "pâté" in Product, and the other one — "Garlic pâté 180 g" — still passes,
# because it has no French food word and no French structure word either.
# Nothing else in the register changes.


# Food nouns and adjectives that appear in French product designations and
# never in English ones. Words shared with English (sauce, filet, crème
# in "crème brûlée"…) are left out on purpose.
#
# THE PLURALS WERE MISSING (audit 2026-10-20). "haché" and "hachée" were
# here from the start; "hachés" and "hachées" were not, and "steaks hachés"
# is the single commonest meat designation RappelConso publishes. Three rows
# went out untranslated on 2026-10-19 — fiches 23864, 23865, 23866, every one
# of them a Tier-1 E. coli O157:H7 ground-beef recall — because the string
# "steaks hachés 12% 2x125g charolais" carries no French FUNCTION word at all
# (it is a name, two numbers and a breed), so the two-hit detector never
# fired and the gates never stamped it. A singular in a word list is half a
# word list.
#
# MEASURED BEFORE ADDING, on all 2104 published rows: these ten words hit
# exactly the three defective rows and nothing else. The wider set that was
# tried first — saucisson, rillettes, boudin, merguez, chipolatas — hit FIVE
# good rows whose English description legitimately keeps the French name
# ("Antillean black pudding (boudin noir) BN 80g", "Superior goose rillettes
# 1 kg Rustadou", "Saucisson Sec 200 g — Tesco-exclusive"), which is the
# false-positive mode this module's header warns about. They are left out.
_FRENCH_FOOD_WORDS = frozenset("""
    saucisse saucisses poulet crevette crevettes bouchée bouchées fermier
    fermière haché hachée hachés hachées façon facon boeuf bœuf porc jambon
    fromage fromages lait viande poisson saumon légumes pâtes salade oeufs
    œufs référence canard dinde agneau veau fumé fumée persil épinards miel
    farine chèvre brebis tarte gâteau beurre huile concombre moules
    huîtres crustacés volaille volailles cervelas caissette tranché
    tranchée persillé persillée
    râpé râpée râpés râpées rapé rapée
    barquette barquettes pistache pistaches protectrice protectrices
    bûchette bûchettes buchette buchettes cendré cendrée cendree
    pommes consommation
    gelee gelée
""".split())
#
# THE ASPIC (morning fix 2026-12-23). Two published Products carried the
# French "en gelee" and NEITHER carried a stamp:
#
#   fiche 24432, Charculor, Listeria monocytogenes, published 2026-12-22
#       'cochonette en gelee 600g / cochonette en gelee 1.100kg'
#   fiche 24120, Morvan Charcuteries Salaison, Listeria monocytogenes,
#       published 2026-11-20 — THIRTY-THREE DAYS untranslated
#       'petit sale cuit en gelee'
#
# Both are Tier 1. Neither reaches any list in this module: "cochonette",
# "petit", "sale" and "cuit" are in none of them, the accents are stripped
# in the source data so "gelée" never appears, and the two-hit function-word
# detector sees no French function word at all in either string. The first
# was found by the by-hand read of every Product published in the last 26 h;
# the second was found only because "gelee" was added here and the sweep was
# re-run over the whole register. That is the argument for adding the word
# rather than hand-fixing the row.
#
# MEASURED BEFORE ADDING, on all 3240 published rows: "gelee" hits exactly
# those two Products and nothing else, and "gelée" hits none (the register
# holds no accented form). The neighbouring words tried at the same time
# were REJECTED on the module's own false-positive rule: "saucissons" and
# "secs" each hit one defective row and one GOOD one — "Mini dry sausages
# with Parmesan (Mini saucissons secs au parmesan), 75 g bag" keeps the
# French name in parentheses exactly as this register's house style asks —
# and "rigate" hits "Pezzullo penne rigate" in a correctly-English Italian
# pasta row. "nature" hits nine Products, eight of them good. None of the
# four is added; the two rows they would have reached
# ('mini saucissons secs nature 75g leader price', 'creste rigate') are
# translated by hand in tools/repair_2026_12_23.py and said so there.
#
# THE POTATO (morning fix pass 2026-12-17). Published 2026-12-14, fiche
# 24385, Eco+, foreign material (metal):
#
#     Product 'pommes de terre de consommation - 5 kg - eco +'
#     Reason  'Risk of corps étrangers métalliques dans le sachet presence'
#
# The row carried the REASON stamp and NO Product stamp, so the Product sat
# wholly French on the dashboard for three days with every gate satisfied.
# Not one word in it reached any list here: "eco" and the weight are
# language-neutral, "de" is name-safe, and "pommes", "terre" and
# "consommation" were in no list at all, so the food-word clause had nothing
# to match and the two-hit function-word detector had nothing to count.
# That is the fifth measurement of this same hole — "pâté" (2026-10-27),
# "sandwich" (2026-11-24), "chantilly" (2026-11-26), "filet de hareng"
# (2026-11-28) — and each time the missing piece was a food noun RappelConso
# prints that English does not.
#
# MEASURED on all 2,776 published Products: "pommes" fires on this row and
# nothing else, and so does "consommation". The SINGULAR "pomme" is left out
# on purpose: it fires on four rows that are already correctly translated and
# keep the French inside brackets ('Apple and pear juice (Jus de pomme poire
# 1L)'), and although _unbracketed() lets those pass today, adding a word
# whose only live hits are bracketed originals buys nothing and risks the
# next such row. "terre" is left out for the same reason — it is a common
# segment of French farm and estate brand names.
#
# THE PACKAGING AND THE ASH (morning fix pass 2026-12-04). Published
# 2026-12-03, both from RappelConso, both Tier 1:
#
#     Product 'roulade pistache fe barquette sous atmosphère protectrice'
#             fiche 24235, aflatoxin B1 in the pistachios
#     Product 'buchette cendree 150gr'
#             fiche 24255, Listeria monocytogenes
#
# Neither had ONE hit in ANY list in this module — not a food word, not a
# structure word, not an accent count that reaches looks_non_english()'s
# floor. The second row carried no "needs cleanup" stamp at all, so it was
# invisible to every gate and to the suite; only the by-hand read of every
# Product published in the last 26 h found it. "roulade" is an English
# culinary word and "sous" is English in "sous vide", so both are left out
# deliberately — what is added is the vocabulary RappelConso prints that
# English never uses: its tray ("barquette"), its protective atmosphere,
# its pistachio spelling, and the ash-coated cheese family.
#
# MEASURED on all 2,633 published rows before adding: these thirteen words
# flag exactly three Products — the two above and 'ravioles au chevre
# barquette 240 gr' (fiche 24215, Listeria monocytogenes, published
# 2026-11-30 and untranslated for four days) — and NOTHING else. The two
# rows that keep the French name inside brackets, 'Vanilla praline rolled
# yule log / mini log (bûche / bûchette roulée pralinée vanille)' and the
# ash-coated-round row, still pass: the food-word clause reads
# _unbracketed() text, which is the whole point of that clause.
#
# THE "râpé" FAMILY WAS MISSING (morning fix pass 2026-11-24). Published
# 2026-11-23, fiche 24152, Top Budget, foreign material (glass):
#
#     Product 'emmental râpé 200g'
#
# Three words, one of them a weight and one ("emmental") shared with
# English, so there is no French FUNCTION word to find and the two-hit
# detector cannot fire — the same shape as "steaks hachés" in the note
# above. "râpé" is the second commonest preparation adjective RappelConso
# prints after "haché", and like "haché" it has no English homograph, so it
# is safe where "fromage râpé"'s noun already is. The unaccented spellings
# are included because RappelConso prints both.
#
# MEASURED on all 2,491 published rows together with the "sandwich" removal
# above: the pair flags the two defective rows of 2026-11-23 and nothing
# else.


# French STRUCTURE words that never appear inside a French food name
# (audit 2026-10-27).
#
# WHAT WAS WRONG
# --------------
# Two RappelConso rows published untranslated on 2026-10-26 and neither the
# confirm agent nor the offline promoter stamped them, because both carry
# exactly ONE French function word and the detector needs two:
#
#     'pâté aux olives'                                      fiche 23933
#     'noix st jacques lr usaveurs 200 g et 400 g pêchées ane'   fiche 23926
#
# _FRENCH_FOOD_WORDS cannot reach either: the food words in them ("pâté",
# "olives", "noix") are all shared with English, which is precisely the
# ground on which that list excludes them.
#
# WHY THE OBVIOUS WIDENING IS WRONG
# ---------------------------------
# "one French function word + no English word" was tried first and MEASURED
# on all 2184 published rows: it flags 24 rows that are correctly translated
# already, every one of them a protected or proper food name that keeps its
# French preposition —
#
#     'Reblochon de Savoie farmhouse AOP 450g'      (8 rows)
#     'Camembert de Normandie AOP 250g'
#     'Sainte Maure de Touraine AOP'
#     'Tome des Ouchettes'
#     'Gorgonzola D.O.P dolce 200 g'                (CFIA)
#     'Market baguette (baguette du marché)'
#
# — which is the false-positive mode this module's header warns about. The
# distinguishing fact is WHICH function word: a protected name carries an
# article or "de"/"du"/"des"/"au", never a conjunction or a clause word. So
# the articles and "de"-family are excluded, and the words left are ones no
# appellation contains.
#
# Six English homographs are excluded too — "est" (the RASFF country code
# and the USDA establishment number "EST. 21406"), "lot"/"lots",
# "detection", "presence" and the British "analyse" — so an English string
# cannot be read as French on a word it shares.
#
# MEASURED with those two exclusions, on all 2184 published rows: it flags
# the two defective rows above and NOTHING else, and loses nothing the old
# detector caught. Held by
# tests/test_a_short_french_product_name_is_caught.py.
#: GERMANIC AND NORDIC FOOD WORDS (morning fix pass 2026-11-15).
#:
#: This module's Latin-script detectors are French-centric — _FRENCH_FOOD_WORDS
#: and _FRENCH_STRUCTURE_WORDS — because every untranslated Product found up to
#: 2026-10-27 came from RappelConso. On 2026-11-13 BLV (CH) published, Tier 1,
#: Listeria:
#:
#:     Product 'Mini-Hähnchenbrust-Filetstücke; Mini Klassik, Mini Paprika
#:              und Mini Curry'
#:
#: product_needs_english() returned False for it: no French word, and the
#: two-hit function-word detector sees "Mini", "Klassik", "Paprika" and
#: "Curry" as perfectly good Latin-script tokens. It carried no cleanup stamp,
#: nothing flagged it, and it sat in the register and on the 13 November
#: daily brief for two days.
#:
#: Gated exactly as the French food-word rule is — a Germanic/Nordic food word
#: and NO English word anywhere — so the house convention of an English
#: description with the regulator's own words in brackets still passes:
#: "Savory, rubbed and dried (Bohnenkraut, gerebelt und getrocknet), 25 g" and
#: "Kägi Butterbiscuits (butter biscuits)" are both English rows and both
#: carry German, and neither fires.
#:
#: MEASURED BEFORE IT WAS WRITTEN: across all 2,404 published Products this
#: rule matches exactly the row above. One hit, no false positive.
_GERMANIC_FOOD_WORDS = frozenset("""
hähnchen haehnchen hühner huehner käse kaese fleisch wurst brot milch butter
salat gemahlen geschnitten getrocknet packung beutel scheiben rückruf rueckruf
stücke stuecke filetstücke filetstuecke sorten zurück zurueck wegen
hackfleisch leberwurst schinken speck sahne quark joghurt mehl zucker
geräuchert geraeuchert gekocht frisch tiefgekühlt tiefgekuehlt
kaas vlees melk gesneden gerookte stukjes
kött kylt fryst ost skivad grønnkål økologisk
""".split())

#: "choux" and "recette" (morning fix 2026-11-26).
#:
#: Published 2026-11-24, Tier 1, Listeria, RappelConso fiche 24157:
#:
#:     Product 'choux chantilly x2 (recette locale) fabrication'
#:
#: product_needs_english() returned False and the row carried NO cleanup
#: stamp. Every word in it defeated a different rule: "chantilly" and
#: "fabrication" are English too, "locale" is an English word in its own
#: right, and "choux" and "recette" were in no list at all — so there was
#: no French food word, no French structure word, and nothing for the
#: two-hit function-word detector to count. The row sat on the 24 November
#: daily brief for two days, and tests/test_language_policy.py saw nothing.
#:
#: Only these two words are added, and only these two. MEASURED BEFORE IT
#: WAS WRITTEN, over all 2,522 published Products plus Pending and
#: Weekly_Review: {"choux", "recette"} fires on exactly the row above (and
#: its Weekly_Review copy) and on nothing else. The five English rows that
#: keep "choux" as the culinary term it also is in English —
#:   'Milk-and-egg custard & whipped-cream choux buns; …'
#:   'Piémontaise salad with ham; choux trio'
#:   'Paris-Brest (choux pastry ring)'            (and its two variants)
#: are all held by the rule's existing "and NO English word anywhere"
#: guard, which is why they must keep passing: see the test.
#:
#: "chantilly", "fabrication", "locale", "andouille", "paupiette" and
#: "bûche" were each measured and DELIBERATELY LEFT OUT. The first three
#: are English words; the last three are kept verbatim inside already
#: translated English Products in this register ('… (paupiettes, roasting
#: joints, etc.)', 'Picodons, apérichèvre, cœur, brique, bûche, pyramide
#: …'), so adding them would fire on correct rows.
_FRENCH_FOOD_WORDS = frozenset(_FRENCH_FOOD_WORDS | {"choux", "recette"})
#
# THE "hareng"/"conditionné" PAIR WAS MISSING (morning fix pass 2026-11-28).
# Published 2026-11-27, fiche 24197, E.Leclerc, histamine, Tier 2:
#
#     Product 'filet de hareng (conditionné sous-vide)'
#
# Wholly French, and the row carried NO "needs cleanup: Product" stamp —
# only the Reason stamp — so neither the offline promoter nor the morning
# pass that reads what is stamped would ever have looked at it. This is the
# fourth time the same hole has been measured (the "pâté" row of 2026-10-27,
# "sandwich" of 2026-11-24, "chantilly" of 2026-11-26) and the cause is the
# same each time: every word in the value defeats a different rule.
#   • "hareng" was in no list at all, so there was no French FOOD word;
#   • "conditionné" was in no list either, so there was no French STRUCTURE
#     word for the two-hit detector to count;
#   • "filet" and "sous vide" are English culinary words in their own right,
#     and "de" is deliberately name-safe (_NAME_SAFE_FRENCH), so the
#     function-word detector had nothing to add up;
#   • looks_non_english() sees one accent, under the two-accent floor.
# Both words are French-only with no English homograph, which is what makes
# them safe to add where "râpé" and "haché" already sit. "hareng" is the
# fish RappelConso recalls most often for histamine, and "conditionné" is
# its standard packaging participle.
#
# MEASURED on all 2,557 published Products: the pair flags this one
# defective row and NOTHING else. Pinned by tests/test_morning_fix_2026_11_28.py.
_FRENCH_FOOD_WORDS = frozenset(_FRENCH_FOOD_WORDS | {
    "hareng", "harengs",
    "conditionné", "conditionnée", "conditionnés", "conditionnées",
})

#
# THREE MORE PRODUCTS AND THE REASON THAT CARRIED THEM (morning fix 2026-12-01).
# Published 2026-11-30, four RappelConso fiches, none of them stamped
# "[needs cleanup: Product not in English]":
#
#     'cacao en poudre fairtrade bio 125g'            (fiche 24200)
#     'soupe courge; lot s1020426'                    (fiche 24194)
#     'tablette noisette caramélisées noir 85g'        (fiche 24219)
#
# Measured causes, one per row, and the fifth consecutive morning on which
# the by-hand sweep found what the stamp did not:
#   • "poudre", "soupe", "courge", "tablette", "noisette" and "caramélisée"
#     were in no list at all, so there was no French FOOD word to count,
#     no French STRUCTURE word either, and nothing for the two-hit
#     function-word detector. Every one of them is French-only with no
#     English homograph ("powder", "soup", "squash", "tablet", "hazelnut",
#     "caramelised"), which is what makes them safe to add where "râpé",
#     "haché", "hareng" and "conditionné" already sit. "cacao" and "noir"
#     are NOT added: both are English words in their own right.
#   • 'soupe courge; lot s1020426' needed a second fix. The food-word rule
#     only fires when NO English word stands beside the French one, and
#     "lot" is in _ENGLISH_PRODUCT_WORDS — so a LOT NUMBER, which every
#     RappelConso row carries and which is French ("le lot") as readily as
#     English, was being counted as evidence that the description had been
#     translated. _ENGLISH_HOMOGRAPHS already excludes "lot"/"lots" from
#     the structure-word rule for exactly this reason; the food-word rule
#     had not learned it. It now reads the same evidence set.
#
# MEASURED on all 2,597 published Products: the additions and the homograph
# subtraction together flag the three rows above and NOTHING else.
# Pinned by tests/test_morning_fix_2026_12_01.py.
_FRENCH_FOOD_WORDS = frozenset(_FRENCH_FOOD_WORDS | {
    "poudre", "poudres",
    "soupe", "soupes",
    "courge", "courges",
    "noisette", "noisettes",
    "tablette", "tablettes",
    "caramélisé", "caramélisée", "caramélisés", "caramélisées",
})

_NAME_SAFE_FRENCH = frozenset("à a l au d de du des la le les un une".split())
_ENGLISH_HOMOGRAPHS = frozenset("est lot lots detection presence analyse".split())
#: The English product words that may be counted as EVIDENCE the description
#: was translated. A word that is French as readily as English — a lot
#: number above all — is not evidence of anything (2026-12-01; see the note
#: on 'soupe courge; lot s1020426' above).
_ENGLISH_PRODUCT_EVIDENCE = frozenset(_ENGLISH_PRODUCT_WORDS - _ENGLISH_HOMOGRAPHS)

#: Parenthesised and bracketed spans. House style keeps the regulator's own
#: wording beside the English one — "Black pudding, meat (boudin viande)",
#: "Garlic dry sausage (saucisson à l'ail)" — so a French food word INSIDE
#: brackets is a kept original, not an untranslated description. Dropping
#: these spans is what lets the food-word rule believe a bare French head
#: ("soupe courge") without flagging the 2026-10-20 boudin row, which is
#: correctly translated (2026-12-01).
_BRACKETED = re.compile(r"\([^()]*\)|\[[^\[\]]*\]|«[^«»]*»|\"[^\"]*\"")


def _unbracketed(text) -> str:
    """`text` with every parenthesised or quoted span removed."""
    return _BRACKETED.sub(" ", str(text or ""))
_FRENCH_STRUCTURE_WORDS = frozenset(
    w for w in _MARKERS["fr"]
    if w not in _NAME_SAFE_FRENCH and w not in _ENGLISH_HOMOGRAPHS)


def product_needs_english(text) -> bool:
    """Is this Product value not yet in English? Certain on any non-Latin
    script. On Latin script it fires on a French food word, on a single
    French structure word with no English word anywhere, or on the
    two-hit function-word detector — in each case only when no English word
    is present, so a kept proper name inside an English description
    passes."""
    if has_non_latin_script(text):
        return True
    w = _words(text)
    # A French FOOD word with no English one beside it (2026-10-02). The
    # function-word detector needs two hits, so short French names passed:
    # ten RappelConso rows of 2026-10-01 published untranslated —
    # "saucisse de filet de poulet halal", "bouchées aux crevettes",
    # "référence 3225164" — and neither the confirmer stamp nor the Morning
    # Fix (which reads what is stamped) ever saw them.
    if ((_words(_unbracketed(text)) & _FRENCH_FOOD_WORDS)
            and not (w & _ENGLISH_PRODUCT_EVIDENCE)):
        return True
    # The same rule for German, Dutch and the Nordic languages (2026-11-15).
    # Both English vocabularies have to come up empty, so an English
    # description that keeps the regulator's own words in brackets passes.
    if ((w & _GERMANIC_FOOD_WORDS)
            and not (w & _ENGLISH_PRODUCT_WORDS)
            and not (w & _ENGLISH_MARKERS)):
        return True
    # One French structure word, and no English word from EITHER English
    # vocabulary. Two independent English word lists have to come up empty
    # before a single French hit is believed (2026-10-27; see the note on
    # _FRENCH_STRUCTURE_WORDS for the measurement).
    if ((w & _FRENCH_STRUCTURE_WORDS)
            and not (w & _ENGLISH_PRODUCT_WORDS)
            and not (w & _ENGLISH_MARKERS)):
        return True
    # A dual-language Product that split_bilingual() can still resolve is
    # not in English yet, whatever the word lists make of either half
    # (2026-12-21; see the note on the 4+-slash boundary in
    # split_bilingual). Checked before the word-list rules below, because
    # those are exactly what missed the four rows that prompted it.
    if _has_language_divider(text):
        return True
    if not looks_non_english(text):
        return False
    return not (w & _ENGLISH_PRODUCT_WORDS)


# ── Bilingual splitting (RASFF) ─────────────────────────────────────────────
# The house RASFF format keeps a metadata tail that is already English and must
# survive the split.
_TAIL = re.compile(r"(;\s*risk:.*)$", re.IGNORECASE | re.DOTALL)
# NOTE the semicolon forms sit LAST and are gated hard below. Audit 2026-08-04:
# ";" is RappelConso's list separator and a normal punctuation mark in a
# product designation, so an ungated semicolon split truncates real names —
#   "merguez; chair farce; farce à tomate; chipolatas; chipolatas aux herbes"
#   "Hellas Meze Golden Smoked Whole Herring, vacuum-packaged; production date"
#   "Salame Nostrano (~800g; lot L6CCTD)"
# would each lose most of the product. Only ONE RASFF row in the corpus uses a
# semicolon as its language boundary, so the rule has to earn it.
# "; " REMOVED as a language divider (2026-10-01). Measured on the register:
# every split it decided was damage, none was a language boundary — rows
# 317/318 (the pumpkin-seed outbreak, 81 cases) went 311 -> 53 characters,
# keeping only "the notice cites this fiche ... by URL.", and a two-item
# French product list lost its first item. A semicolon separates CLAUSES and
# LIST ITEMS in every language; bilingual regulator subjects use slashes.
# recall_confirm_agent runs englishify_reason() on every Reason it publishes,
# so this was live. Held by tests/test_a_semicolon_is_not_a_language_border.py.
_SEPARATORS = ("/////", "////", "///", "//", " / ", "/ ", " /")


# A run of four or more slashes with substantial text on both sides: the
# divider a regulator leaves when it concatenates its national subject with
# the English one. Used by product_needs_english() so the detector sees the
# shape split_bilingual() resolves, and by the register test.
_LANGUAGE_DIVIDER = re.compile(r"/{4,}")


def _has_language_divider(text) -> bool:
    s = str(text or "")
    m = _LANGUAGE_DIVIDER.search(s)
    if not m:
        return False
    left, right = s[:m.start()].strip(), s[m.end():].strip()
    return len(left) >= 20 and len(right) >= 20


def _english_score(part: str) -> int:
    w = _words(part)
    foreign = 0
    for markers in _MARKERS.values():
        foreign = max(foreign, len(w & markers))
    if _GREEK.search(part):
        foreign += 3
    return len(w & _ENGLISH_MARKERS) - foreign


def split_bilingual(text) -> Optional[str]:
    """Return the English half of a bilingual regulator string, or None.

    Order is NOT assumed: RASFF publishes English-first about as often as
    native-first, so both sides are scored and the more English one wins. The
    "; risk: …; category: …" tail is detached before splitting and reattached
    afterwards, because it belongs to the row, not to either language half.
    """
    s = str(text or "").strip()
    if not s:
        return None
    tail = ""
    m = _TAIL.search(s)
    if m:
        tail = m.group(1)
        s = s[:m.start()]
    for sep in _SEPARATORS:
        if sep not in s:
            continue
        parts = [p.strip() for p in s.split(sep) if p.strip()]
        if len(parts) < 2:
            continue
        best = max(parts, key=_english_score)
        if best == s.strip() or looks_non_english(best):
            continue
        # ── A split must be a genuine LANGUAGE boundary ────────────────────
        # Audit 2026-08-04. The rule used to be "the winning half reads as
        # English", which is true of any list whose items are short. Applied
        # to Product — where the writer guard runs it on every write — that
        # silently truncated five real product designations, including a
        # five-item RappelConso charcuterie list and an English FDA name that
        # merely contained a semicolon.
        #
        # A bilingual regulator subject has TWO properties a list does not:
        # the discarded side is itself substantial, and it is identifiably a
        # DIFFERENT language. Requiring both keeps every genuine RASFF split
        # and rejects every list.
        others = [p for p in parts if p != best]
        if not others:
            continue
        longest_other = max(others, key=len)
        if len(best) < 20 or len(longest_other) < 20:
            continue
        # A RUN OF FOUR OR MORE SLASHES IS ITSELF THE BOUNDARY (2026-12-21).
        #
        # The language test below asks looks_non_english() to confirm the
        # discarded half, and detect_language() needs TWO function-word hits
        # from a fixed per-language list. Polish and Italian subjects clear
        # that bar only by luck, so the split was refused and the row was
        # published with BOTH languages in one field:
        #
        #   "Obecność bakterii Salmonella z grupy O:8 (C2-C3) w próbkach
        #    skórek z szyjek drobiowych////Presence of Salmonella bacteria
        #    from group O:8 (C2-C3) in poultry meat cuts"   (RASFF 2026.11294,
        #                                                    published 18 Dec)
        #
        # Measured on the 2026-12-21 register: 4 published Products carried a
        # 4+-slash divider, and product_needs_english() flagged none of them,
        # so neither gate nor detector ever saw the shape.
        #
        # The 2026-08-04 audit that added this test was about "; " and a
        # single "/" — both of which are LIST separators in real product
        # designations. A run of four or more slashes is not: it appears in
        # no list in the corpus, only where a regulator concatenated its
        # national subject with the English one. The length floor above still
        # applies, so debris cannot split a row.
        if sep in ("////", "/////"):
            best = best.strip().strip("/").strip()
            return (best + tail).strip()
        if not looks_non_english(longest_other):
            continue
        # Strip separator debris left when the regulator omits the space
        # around the divider ("...z Turcji//exceedance of the MRL...") — the
        # split otherwise leaves a dangling "/" on the kept half.
        best = best.strip().strip("/").strip()
        return (best + tail).strip()
    return None


# ── Verified translations ───────────────────────────────────────────────────
# Key: the published string, normalised by _norm_key(). Value: the English the
# source actually says. Each French original is kept in the key so the pair can
# be re-checked without going back to the workbook.

def _norm_key(text) -> str:
    s = unicodedata.normalize("NFD", str(text or "").strip().lower())
    s = "".join(c for c in s if unicodedata.category(c) != "Mn")
    s = re.sub(r"[‘’‛]", "'", s)
    return re.sub(r"\s+", " ", s).strip(" .;")


_RAW_TRANSLATIONS = {
    # ── RappelConso (FR) — motifs that reached Recalls untranslated in the
    #    week of 1–4 Sep 2026 (translated by hand in the register; kept here
    #    so the confirm-agent handles the next occurrence itself) ───────────
    "Détection salmonelle": "Salmonella detected",
    "Presence of Listeria <10 ufc/g sur un saucisson sec":
        "Presence of Listeria (<10 cfu/g) in a dry sausage",
    # ── W36 review, 2026-09-05: reached Recalls untranslated on 4 Sep ──────
    "Suspicion de Listeria monocytogenes": "Suspected Listeria monocytogenes contamination",
    "Présence e.coli": "Presence of E. coli (strain not specified)",
    "Présence de salmonelle": "Presence of Salmonella",
    "Contamination salmonelle": "Salmonella contamination",
    "Détection de Salmonella typhimurium": "Detection of Salmonella Typhimurium",
    "Presence of Listeria <10 UFC/g sur un saucisson sec":
        "Presence of Listeria (<10 cfu/g) on a dry sausage",
    "Présence Listeria sur un produit fini analysé lors d'un autocontrôle":
        "Listeria detected in a finished product during an own-check analysis",
    "Retrait préventif suite à détection Listeria dans un autre lot fabriqué "
    "le même jour":
        "Precautionary withdrawal following detection of Listeria in another "
        "batch made the same day",
    "Rappel préventif suite à détection Listeria dans un autre lot fabriqué "
    "le même jour":
        "Precautionary recall following detection of Listeria in another "
        "batch made the same day",
    "Presence of Listeria monocytogenes mise en évidence lors d'un "
    "autocontrôle microbiologique sur une préparation hachée de bœuf":
        "Listeria monocytogenes detected during a microbiological own-check "
        "on a minced beef preparation",
    "Une analyse a mis en évidence la présence d'E. coli producteurs de "
    "shiga toxines (stec).":
        "An analysis detected the presence of Shiga toxin-producing E. coli "
        "(STEC)",
    # ── RappelConso (FR) — half-translated or untranslated motifs ──────────
    "Presence of salmonelle dans le produit":
        "Presence of Salmonella in the product",
    "Presence of salmonelle spp dans le produit":
        "Presence of Salmonella spp. in the product",
    "Detection of salmonelle dans les produits":
        "Detection of Salmonella in the products",
    "Detection of salmonelle dans le cadre d'autocontrôle":
        "Detection of Salmonella during own-check testing",
    "détection de salmonelle": "Detection of Salmonella",
    "Détection salmonelle suite à analyse":
        "Salmonella detected following analysis",
    "présence de salmonelles": "Presence of Salmonella",
    "présence possible de salmonella": "Possible presence of Salmonella",
    "Suspicion de salmonelle suite à auto contrôle":
        "Suspected Salmonella following own-check testing",
    "Analyse d'autocontrôle avec une détection de Salmonella spp.":
        "Own-check analysis detected Salmonella spp.",
    "Une analyse a mis en évidence la présence de Salmonella spp.":
        "Analysis demonstrated the presence of Salmonella spp.",
    "Un contrôle microbiologique a mis en évidence dans un lot de ce produit "
    "la présence de salmonelle.":
        "Microbiological testing demonstrated the presence of Salmonella in a "
        "batch of this product",
    "L'analyse d'un échantillon de viande marinée au paprika a révélé la "
    "présence de salmonelle.":
        "Analysis of a sample of paprika-marinated meat revealed the presence "
        "of Salmonella",
    "Mise en évidence de Salmonella": "Salmonella demonstrated on testing",
    "Mise en évidence de Listeria monocytogenes":
        "Listeria monocytogenes demonstrated on testing",
    "Mise en évidence de la présence de listéria monocytogenes":
        "Presence of Listeria monocytogenes demonstrated on testing",
    "Mise en évidence de la présence de Listeria monocytogenes":
        "Presence of Listeria monocytogenes demonstrated on testing",
    "présence de listeria monocytogenes": "Presence of Listeria monocytogenes",
    "Presence of Listeria monocytogenes. il ne faut pas consommer le produit":
        "Presence of Listeria monocytogenes — the product must not be consumed",
    "Suspicion de Listeria monocytogenes sur la matière première. il ne faut "
    "pas consommer le produit.":
        "Suspected Listeria monocytogenes in the raw material — the product "
        "must not be consumed",
    "Suspected contamination with Listeria monocytogenes, associée à des "
    "instructions de cuisson jugées insuffisamment explicites pour garantir "
    "la maîtrise":
        "Suspected contamination with Listeria monocytogenes, together with "
        "cooking instructions judged insufficiently explicit to guarantee "
        "control of the hazard",
    "Suspicion de présence de Listeria monocytogenes":
        "Suspected presence of Listeria monocytogenes",
    "Suspicion de présence de Listeria monocytogenes à dlc":
        "Suspected presence of Listeria monocytogenes at the use-by date",
    "Suspicion de présence de Salmonella spp. et Listeria monocytogenes":
        "Suspected presence of Salmonella spp. and Listeria monocytogenes",
    "Info consommateur pour suspicion de listéria monocytogenes":
        "Consumer notice — suspected Listeria monocytogenes",
    "Presence of traces de listéria": "Traces of Listeria detected",
    "Presence of Listeria monocytogenes (agent responsable de la listeriose)":
        "Presence of Listeria monocytogenes (the agent of listeriosis)",
    "Presence of Listeria monocytogenes (agent responsable de la listériose)":
        "Presence of Listeria monocytogenes (the agent of listeriosis)",
    "Presence of Listeria suite à une analyse de laboratoire":
        "Presence of Listeria following laboratory analysis",
    "Presence of Listeria monocytogenes au dela du seuil reglementaire":
        "Listeria monocytogenes above the regulatory threshold",
    "Detection of Listeria monocytogenes suite à une analyse de produit semi "
    "fini":
        "Listeria monocytogenes detected on analysis of a semi-finished product",
    "Detection of la listéria monocytogénès en autocontrôle sur un produit fini":
        "Listeria monocytogenes detected during own-check testing on a "
        "finished product",
    "Detection of Listeria monocytogenes au stade de la mise sur le marché":
        "Listeria monocytogenes detected at the point of placing on the market",
    "Détection ou suspicion de Listeria monocytogenes au stade de la mise sur "
    "le marché":
        "Listeria monocytogenes detected or suspected at the point of placing "
        "on the market",
    "Detection of présence Listeria monocytogenes":
        "Presence of Listeria monocytogenes detected",
    "Detection of listéria monocytogène dans le cadre d'un autocontrôle":
        "Listeria monocytogenes detected during own-check testing",
    "Detection of Listeria monocytogenes sur l'andouille de guémené après "
    "analyses":
        "Listeria monocytogenes detected in the andouille de Guémené following "
        "analysis",
    "Détection Listeria monocytogenèse sur les ponts l'evêque du lot 2610098":
        "Listeria monocytogenes detected in the Pont-l'Évêque cheese from "
        "batch 2610098",
    "Une analyse a mis en évidence la présence de Listeria monocytogenes dans "
    "le produit.":
        "Analysis demonstrated the presence of Listeria monocytogenes in the "
        "product",
    "Possible contamination du taboulé par la listéria":
        "Possible contamination of the tabbouleh with Listeria",
    "Présence Listeria monocytogenes dans une barquette":
        "Presence of Listeria monocytogenes in one tray",
    "Listeria dans le lait de chevre": "Listeria in the goat's milk",
    "Suite à une mise en analyse de nos rillettes de porc vendues entre le "
    "16/06/2026 et le 29/06/2026, une contamination à la Listeria a été "
    "détectée.":
        "Analysis of pork rillettes sold between 16/06/2026 and 29/06/2026 "
        "detected Listeria contamination",
    "Presence of listéria monocytogenes dans 25g - < 10 ufc/ g  et une  aw "
    "0.935;":
        "Listeria monocytogenes present in 25 g at under 10 CFU/g, water "
        "activity 0.935",
    "Presence of Listeria monocytogenes (l.m.)  sur les  6 crêpes goût caramel "
    "beurre salé  fabriquées le 18/06/2026 (lot : 2169 / 62196005), analyses "
    "réalisées":
        "Listeria monocytogenes found on analysis of the 6-pack salted-caramel "
        "crêpes made on 18/06/2026 (batch 2169 / 62196005)",
    "Presence of listéria monocytogenes sur le lot à dlc du 27/06/2026; rappel "
    "et retrait par mesure de précaution pour les lots à dlc du 28/06/2026 et "
    "29/06/2026":
        "Listeria monocytogenes present in the batch with a 27/06/2026 use-by "
        "date; the batches with 28/06/2026 and 29/06/2026 use-by dates are "
        "recalled and withdrawn as a precaution",
    "Rappel du lot 11070 de jambon sec avec os 9 mois en provenance des "
    "salaisons limousines en raison d'un risque de contamination de Listeria "
    "monocytogenes":
        "Recall of batch 11070 of 9-month bone-in dry-cured ham from Salaisons "
        "Limousines because of a risk of Listeria monocytogenes contamination",
    "Rappel du lot 13084 de jambon sec avec os 9 mois en provenance des "
    "salaisons limousines en raison d'un risque de contamination de Listeria "
    "monocytogenes":
        "Recall of batch 13084 of 9-month bone-in dry-cured ham from Salaisons "
        "Limousines because of a risk of Listeria monocytogenes contamination",
    "Notre fournisseur de museaux en saumure : prestige de la sarthe procède "
    "au retrait et rappel des produits de charcuterie suite à une suspicion de "
    "Listeria":
        "Our supplier of brined pork muzzle, Prestige de la Sarthe, is "
        "withdrawing and recalling charcuterie products following a suspicion "
        "of Listeria",
    "Suspected contamination with Listeria monocytogenes d'une matière "
    "première fournie par prestige de la sarthe et qui rentre dans la "
    "fabrication de notre produit":
        "Suspected Listeria monocytogenes contamination of a raw material "
        "supplied by Prestige de la Sarthe and used in the manufacture of this "
        "product",
    # STEC / E. coli
    "présence de escherichia coli stec": "Presence of Shiga toxin-producing "
                                         "Escherichia coli (STEC)",
    "Présence présumée de e.coli stec o26:h11":
        "Presumed presence of E. coli STEC O26:H11",
    "Detection par le fabricant de reblochon farto de thones d'e.coli stec "
    "o26h11":
        "E. coli STEC O26:H11 detected by the manufacturer in Reblochon Farto "
        "de Thônes",
    "Detection of E. coli STEC dans le cadre d'auto-controle":
        "E. coli STEC detected during own-check testing",
    # Chemical / mycotoxin
    "Taux de t-2 toxine et ht-2 toxine supérieures à la valeur réglementaire":
        "T-2 and HT-2 toxin levels above the regulatory limit",
    "La teneur en zéaralénone et la somme de t-2 toxine et de ht-2 toxine":
        "Zearalenone content and the sum of T-2 and HT-2 toxins above limits",
    "Une analyse réalisée par notre fournisseur minoterie suire a révélé un "
    "dépassement de la norme réglementaire en mycotoxines t2-ht2 sur le lot "
    "susmentionné":
        "Analysis by our supplier Minoterie Suire showed the T-2/HT-2 mycotoxin "
        "regulatory limit exceeded in the batch named above",
    "Dépassement du seuil réglementaire en contaminant (aflatoxines)":
        "Regulatory contaminant limit exceeded (aflatoxins)",
    "Retrait de la vente et rappel du produit suite au dépassement du seuil "
    "réglementaire en contaminants (ochratoxines a).":
        "Product withdrawn from sale and recalled after the regulatory "
        "contaminant limit for ochratoxin A was exceeded",
    "La raison de ce rappel est le dépassement de la teneur maximale en "
    "aflatoxine b1. l'aflatoxine b1 est un contaminant génotoxique et "
    "cancérigène   le l":
        "The recall is due to the maximum level for aflatoxin B1 being "
        "exceeded. Aflatoxin B1 is a genotoxic and carcinogenic contaminant",
    "Presence of ochratoxine à un seuil supérieur à la réglementation":
        "Ochratoxin present above the regulatory limit",
    "Présence potentielle d'ochratoxine a au dessus du seuil réglementaire":
        "Potential presence of ochratoxin A above the regulatory limit",
    "non conformité chimique (détection d'ochratoxine).":
        "Chemical non-conformity — ochratoxin detected",
    "Autres contaminants chimiques (présence de mycotoxines)":
        "Other chemical contaminants — mycotoxins present",
    "Résultats d'analyses non conformes en aflatoxines sur un échantillon "
    "prélevé":
        "Non-compliant aflatoxin results on a sample taken",
    "Teneur en cadmium supérieure à la limite autorisée par la réglementation "
    "européenne.":
        "Cadmium content above the limit permitted by EU regulation",
    # Process / other
    "Rappel pour raison sanitaire": "Recall on public-health grounds",
    "Rappel imposé par arrêté préfectoral":
        "Recall ordered by prefectoral decree",
    "Absence de test d'étanchéité et de test de stabilité - barème de "
    "stérilisation non validé":
        "No seal-integrity test and no stability test — the sterilisation "
        "schedule was not validated",
    "Suspicion d'entérotoxine staphylococcique dans le produit.":
        "Suspected staphylococcal enterotoxin in the product",
    "Un contrôle a mis en évidence une teneur insuffisante en sel pouvant "
    "entrainer une mauvaise conservation et un développement microbien et des "
    "défauts":
        "Testing showed an insufficient salt content, which can lead to poor "
        "preservation, microbial growth and defects",
    "Suite à la réception d'un résultat d'analyse non satisfaisant dépassant "
    "un seuil sur un critère de sécurité et déclenchant une situation d'alerte "
    "sanitaire":
        "Following an unsatisfactory analytical result exceeding a food-safety "
        "criterion and triggering a public-health alert",
    "Analyse bactériologique non conforme : présence d'Escherichia coli "
    "(STEC). Vendu chez Intermarché Le Passage. RappelConso fiche 22664.":
        "Non-compliant bacteriological analysis — Escherichia coli (STEC) "
        "present. Sold at Intermarché Le Passage (RappelConso fiche 22664)",
    "RappelConso: chemical non-conformity — presence of mycotoxins in "
    "buckwheat flour (farine de sarrasin). Fiche 22679.":
        "Chemical non-conformity — mycotoxins present in buckwheat flour "
        "(RappelConso fiche 22679)",
    "Présence de Listeria monocytogenes (RappelConso fiche 22634). Raw-milk "
    "farm tomme. Original extraction captured the point-of-sale purchase-"
    "location st":
        "Presence of Listeria monocytogenes (RappelConso fiche 22634) — "
        "raw-milk farmhouse tomme",

    # ── BVL (DE) ──────────────────────────────────────────────────────────
    "Der Großhändler Asia Express Food ruft Enoki-Pilze der Marke Green Box "
    "Limited zurück. Im Rahmen einer Kontrolle wurde das Bakterium Listeria "
    "monocytogenes nachgewiesen, und vom Verzehr wird dringend abgeraten.":
        "Wholesaler Asia Express Food is recalling Green Box Limited brand "
        "enoki mushrooms. Listeria monocytogenes was detected during an "
        "inspection and consumption is strongly advised against",
    "Die Akar GmbH ruft den Brotaufstrich Gourmet Celebi Pistaziencreme im "
    "200g Glas zurück. Der Rückruf erfolgt aufgrund bestehender "
    "Gesundheitsgefahr durch Salmonellen, weshalb vom Verzehr dringend "
    "abgeraten wird.":
        "Akar GmbH is recalling Gourmet Celebi pistachio cream spread in 200 g "
        "jars because of a health risk from Salmonella; consumption is "
        "strongly advised against",
    "Die Orienta Foods GmbH ruft Rotes Chilipulver der Marke Rino (250g und "
    "500g Packungen, MHD E2028/1/1, Charge P2026/1/2) zurück. Bei einer "
    "Lebensmittelkontrolle wurden Aflatoxin-Werte über dem Grenzwert "
    "nachgewiesen.":
        "Orienta Foods GmbH is recalling Rino brand red chilli powder (250 g "
        "and 500 g packs, best before E2028/1/1, batch P2026/1/2). A food "
        "inspection found aflatoxin levels above the legal limit",
    "Die REWE Dortmund ruft vier verschiedene Schinken-Zwiebelmettwurst "
    "Artikel zurück. In einer einzelnen Probe wurden Shigatoxin-bildende "
    "Escherichia coli (STEC) nachgewiesen, weshalb vom Verzehr dringend "
    "abgeraten wird.":
        "REWE Dortmund is recalling four ham-and-onion Mettwurst products. "
        "Shiga toxin-producing Escherichia coli (STEC) was detected in a "
        "single sample; consumption is strongly advised against",

    # ── BLV (CH) ──────────────────────────────────────────────────────────
    "In tiefgekühlten Beeren wurden Noroviren nachgewiesen. Eine "
    "Gesundheitsgefährdung kann nicht ausgeschlossen werden.":
        "Norovirus was detected in frozen berries. A health risk cannot be "
        "ruled out",

    # ── AESAN (ES) ────────────────────────────────────────────────────────
    "Presencia de Salmonella": "Presence of Salmonella",
    "Presencia de Salmonella spp.": "Presence of Salmonella spp.",
    "Ampliación de la alerta alimentaria 33/2026 relativa a Salmonella en "
    "helado. AESAN.":
        "Extension of AESAN food alert 33/2026 concerning Salmonella in "
        "ice cream",

    # ── Ministero della Salute (IT) ───────────────────────────────────────
    "Presenza di Salmonella Typhimurium": "Presence of Salmonella Typhimurium",

    # ── FAVV (BE) ─────────────────────────────────────────────────────────
    "Aflatoxine au-dessus des limites légales dans des noix du Brésil (FAVV "
    "recall 139).":
        "Aflatoxin above legal limits in Brazil nuts (FAVV recall 139)",

    # ── Audit 2026-08-04 ──────────────────────────────────────────────────
    # Reached Recalls untranslated on 2026-08-04. Detection missed it because
    # the only marker it carried was "la" — one hit, below the two-hit
    # threshold — and "contamination" reads as English. "à" is now a marker.
    # Note the source's own spelling: "salmonellle", three l's.
    "Contamination à la salmonellle": "Contamination with Salmonella",
    "Contamination à la salmonelle": "Contamination with Salmonella",
    # ── 2026-10-27. THREE MORE ONE-MARKER MOTIFS. ─────────────────────────
    # Same shape as the row above and found the same way: a single French
    # marker, under the two-hit floor, so looks_non_english() scored them
    # English and the table was never consulted. All three were PUBLISHED.
    #
    #   'Presence of Salmonella détectée dans le produit'   2026-10-26
    #                                      RappelConso fiche 23897, Tier 1
    #   'Contamination potentielle par Salmonella'          2026-09-18
    #   'Contamination à e. coli / stec'                    2026-07-30 (x2)
    #
    # The first is the half-translated shape the module header names: the
    # verb was put into English and the rest of the clause left in French.
    # Both the regulator's own motif and the half-translated form that
    # reached Recalls are keyed, because either can arrive next time.
    "présence de salmonelle détectée dans le produit":
        "Presence of Salmonella detected in the product",
    "Presence of Salmonella détectée dans le produit":
        "Presence of Salmonella detected in the product",
    "Contamination potentielle par Salmonella":
        "Potential contamination with Salmonella",
    "Contamination potentielle par la salmonelle":
        "Potential contamination with Salmonella",
    "Contamination à e. coli / stec":
        "Contamination with E. coli / STEC",
    "Contamination à l'e. coli / stec":
        "Contamination with E. coli / STEC",
    # Widening the detector to catch the row above surfaced five more that
    # had been invisible for the same reason — one marker each, under the
    # threshold. "inférieur à 10 ufc/g" is the French rendering of a result
    # below the 100 CFU/g regulatory limit for Listeria in ready-to-eat food,
    # and it is kept because it is the substance of the recall notice.
    "Contamination potentielle à la Listeria monocytogenes":
        "Potential contamination with Listeria monocytogenes",
    "Presence of listéria monocytogènes inférieur à 10/g":
        "Listeria monocytogenes present at below 10 CFU/g",
    "Detection of listéria monocytogenes inférieure à 10 ufc/g":
        "Listeria monocytogenes detected at below 10 CFU/g",
    "Presence of Listeria (inférieure à 10)":
        "Listeria present at below 10 CFU/g",
    "Présence d'ochratoxine A": "Presence of ochratoxin A",

    # ── Audit 2026-08-06 (pre-Friday) ─────────────────────────────────────
    # Both reached Recalls on 2026-08-05 and both fall inside the W32 window,
    # so they would have rendered in Friday's weekly report. Same half-
    # translated shape as the rest of the RappelConso set: the enricher did
    # the opening clause and stopped. "dans 10g" is the French analytical
    # convention — Listeria/Salmonella results are reported per 25 g or, as
    # here, per 10 g of sample.
    "Presence of Salmonella spp. dans 10g":
        "Presence of Salmonella spp. in a 10 g sample",
    "Detection of Listeria monocytogenes dans les produits":
        "Detection of Listeria monocytogenes in the products",
    "E. coli STEC dans Crottin de Chavignol (AFSCA/FAVV rappel 133).":
        "E. coli STEC in Crottin de Chavignol (AFSCA/FAVV recall 133)",

    # ── RappelConso (FR), remainder ───────────────────────────────────────
    "Taux d'alcaloïdes d'ergot supérieur au seuil réglementaire.":
        "Ergot alkaloid level above the regulatory limit",

    # ── added 2026-08-28 ────────────────────────────────────────────────
    # Four strings the writer split leaves non-English. Three are simply
    # French/Italian; the first is HALF translated — an English head with the
    # French risk parenthetical still attached, which is why a whole-string
    # language test catches it but a token check on the organism name does
    # not. "agent responsable de la salmonellose" is the standard DGCCRF
    # risk phrasing and adds nothing the Pathogen column does not already
    # carry, so it is dropped rather than translated.
    "Presence of Salmonella spp. (agent responsable de la salmonellose)":
        "Presence of Salmonella spp.",
    "Présence possible de Listeria monocytogenes":
        "Possible presence of Listeria monocytogenes",
    "Présence possible de Listeria":
        "Possible presence of Listeria",
    "Possibile presenza di Listeria monocytogenes":
        "Possible presence of Listeria monocytogenes",
    # Fiche 23052 (2026-08-07). A precautionary recall: the trigger was a
    # non-conforming analysis on an INGREDIENT, not on the finished product,
    # so "concerning an ingredient used in making these products" is kept
    # explicit. The date range is the packing window, not a best-before.
    "Rappel préventif suite à une résultat d'analyse non conforme concernant un ingrédient utilisé dans la fabrication de ces produits.; l'ingrédient a été utilisé dans les préparations emballées entre le 15/07/2026 et le 22/07/2026":
        "Precautionary recall following a non-conforming analysis result on an ingredient used in making these products; the ingredient was used in preparations packed between 15/07/2026 and 22/07/2026",

    # ── HALF-TRANSLATED PATHOGEN NAMES (audit 2026-08-09) ─────────────────
    #
    # 26 published RappelConso Reasons read "Presence of salmonelle" — the
    # verb translated, the ORGANISM left in French. detect_language() cannot
    # see these: it needs two function-word hits and "Presence of salmonelle"
    # has none, so looks_non_english() returns False and the row passes the
    # writer's English-output guard untouched.
    #
    # Same failure shape as the bilingual Product split, one word smaller,
    # and fixed the same way: a verified table, not a rule. There are only
    # SEVEN distinct strings behind those 26 rows, so a transliteration
    # engine would be more machinery than the problem deserves — and it
    # would start guessing at the eighth.
    #
    # NOT added: a generic "salmonelle -> Salmonella" substring rewrite.
    # "Salmonela" appears legitimately inside the Spanish and Romanian halves
    # of RASFF bilingual subjects, where the English half is already there
    # after the "//" and the SPLITTER is the right fix. A substring rewrite
    # would tidy up half of a sentence that should be discarded whole.
    "Presence of salmonelle": "Presence of Salmonella",
    "Detection of salmonelle": "Detection of Salmonella",
    "Salmonelle": "Salmonella",
    "Presence salmonelle": "Presence of Salmonella",
    "Presence of salmonelle enteritidis":
        "Presence of Salmonella Enteritidis",
    "Presence salmonelle s. typhimurium":
        "Presence of Salmonella Typhimurium",
    "Salmonelle entéritidis": "Salmonella Enteritidis",

    # ── AUDIT 2026-08-30 ──────────────────────────────────────────────────
    # The 2026-08-09 table caught "Presence of salmonelle" but not the
    # bare-verb form the same RappelConso field also emits. "Détection …"
    # keeps BOTH the French verb and the French organism, so it was never a
    # near-miss of any existing key and no prefix rule would reach it. Each
    # string below is transcribed from the fiche it was published from.
    "Détection salmonelle": "Detection of Salmonella",
    "Detection salmonelle": "Detection of Salmonella",
    "Détection Listeria monocytogenes": "Detection of Listeria monocytogenes",
    "Detection Listeria monocytogenes": "Detection of Listeria monocytogenes",

    # "ufc/g" is unités formant colonie — the French rendering of CFU/g. The
    # 2026-08-09 entry translated the one long form then in the workbook; two
    # shorter forms have appeared since and neither is a prefix of it.
    "Detection of Listeria monocytogenes (<10ufc/g)":
        "Detection of Listeria monocytogenes (<10 CFU/g)",
    "Detection of Listeria monocytogenes <10 ufc/g":
        "Detection of Listeria monocytogenes at <10 CFU/g",

    # Same half-translation shape, caught by the test above once the 26
    # salmonelle rows stopped masking it: the count was translated, the
    # phrase after it was not. "ufc/g" is the French rendering of CFU/g.
    "Presence of Listeria monocytogenes <10 ufc/g dans une portion de ce lot":
        "Presence of Listeria monocytogenes at <10 CFU/g in one portion of "
        "this lot",

    # The one RASFF bilingual subject the splitter cannot resolve: BOTH
    # halves are non-English (Romanian // Romanian-inflected English), so
    # split_bilingual() correctly refuses to pick a winner rather than
    # guessing. Translated here instead, from the notification's own text.
    "Salmonella spp in care pasare, origine Brazilia // Salmonela spp in chicken meat from Brasil; risk: serious; category: poultry meat and poultry meat products":
        "Salmonella spp. in poultry meat from Brazil; risk: serious; category: poultry meat and poultry meat products",

    # 2026-10-02: the three RappelConso fiches of 2026-10-01 that published
    # with French Reasons (tests/test_language_policy.py failed on them).
    # Transcribed from the fiches.
    "Ce produit présente des traces de moisissures alors que sa date de péremption n’est pas encore atteinte. il est impropre à la consommation.":
        "The product shows traces of mold although its use-by date has not "
        "been reached; it is unfit for consumption.",
    "Presence of Salmonella dans le produit":
        "Presence of Salmonella in the product",
    "Auto contrôle microbiologique : présence confirmée de Salmonella":
        "Company's own microbiological testing: presence of Salmonella "
        "confirmed",
}

REASON_EN: Dict[str, str] = {_norm_key(k): v for k, v in _RAW_TRANSLATIONS.items()}

# Shared-prefix length required before a truncated published string is matched
# to a table entry. 60 normalised characters is well past the point where two
# different regulator motifs still agree.
_PREFIX_MIN = 60
# …and the ceiling on how much of it is compared, so a motif that had a note
# appended after publication still matches its own translation.
_PREFIX_MAX = 120


def to_english(text) -> Optional[str]:
    """Return an English rendering of `text`, or None if we do not know one.

    Order: exact verified translation, then a bilingual split. Never a guess.
    """
    s = str(text or "").strip()
    if not s:
        return None
    key = _norm_key(s)
    hit = REASON_EN.get(key)
    if hit:
        return hit
    # Published values are truncated at the column width, so the stored string
    # is often a PREFIX of the source string this table was built from (and
    # occasionally the other way round, when a later pass appended a note).
    # Match on the shared prefix, requiring enough of it that two different
    # motifs cannot collide — the shortest distinct RappelConso motif in the
    # corpus is well under this, and every entry here is far longer.
    if len(key) >= _PREFIX_MIN:
        for known, english in REASON_EN.items():
            if len(known) >= _PREFIX_MIN and (known.startswith(key[:_PREFIX_MIN])
                                              or key.startswith(known[:_PREFIX_MIN])):
                # Compare a bounded shared prefix, not the whole overlap: a
                # published value is sometimes the source motif PLUS a note
                # appended by a later pass, so the tails legitimately differ.
                n = min(len(known), len(key), _PREFIX_MAX)
                if known[:n] == key[:n]:
                    return english
    split = split_bilingual(s)
    if split:
        return split
    return None


def englishify_reason(text) -> Tuple[str, bool]:
    """(possibly translated text, changed?) — safe to call on every row.

    Leaves English untouched, leaves unknown non-English untouched (the caller
    reports it), and never invents.
    """
    s = str(text or "")
    if not s.strip():
        return s, False

    # THE TABLE IS CONSULTED FIRST (audit 2026-08-09).
    #
    # This used to read `if not looks_non_english(s): return s, False` — the
    # detector gated the table. That is backwards. looks_non_english() is a
    # STATISTICAL test: it needs two function-word hits before it will call a
    # string foreign, deliberately, so that "brie a l'ail" and a Greek lab
    # name are never mistaken for prose to translate.
    #
    # "Presence of salmonelle" has no French function words at all — the verb
    # was translated and only the ORGANISM was left behind. The detector
    # scored it English, so the table was never consulted, and 26 published
    # rows kept a French pathogen name that the table has an exact, verified
    # entry for.
    #
    # A verified exact-match table entry is stronger evidence than any
    # detector: someone wrote that mapping down deliberately. So it wins.
    # Unknown strings still fall through to the detector, so nothing is
    # guessed and the caller still gets its report.
    out = to_english(s)
    if out and out != s:
        return americanize(out), True
    if not looks_non_english(s):
        a = americanize(s)
        return a, a != s
    out = to_english(s)
    if out and out != s:
        return americanize(out), True
    a = americanize(s)
    return a, a != s


# ──────────────────────────────────────────────────────────────────────
# US spelling — the house language (added 2026-08-14)
# ──────────────────────────────────────────────────────────────────────
# Operator instruction: "mould must be mold to us US english".
#
# WHY THIS IS A WRITE-TIME RULE AND NOT A ONE-OFF DATA EDIT
# ---------------------------------------------------------
# Three FSANZ rows reached Recalls with Pathogen "Mould". They were
# removed on 2026-08-14 as out of scope, but nothing stopped the next
# FSANZ mould recall arriving spelled the same way — Australian and UK
# regulators write British English and always will. Fixing the rows
# without fixing the writer is fixing the symptom.
#
# It also matters for SCOPE, not just style: _publish_gate lists
# "mould" and "mold" as out-of-scope hazard terms, but the pair
# Pathogen "Mould" + Reason "Microbial (Mould) contamination." did not
# resolve to the quality/spoilage class while the US spelling does. So
# the British spelling was letting out-of-scope rows through a gate
# written in US English. Normalising at write time closes that.
#
# SUPERSEDED IN PART, 2026-09-07/08. Visible mould is now IN scope
# (operator decision) and _publish_gate gives it its own "mould" hazard
# class instead of filing it under quality/spoilage. The scope argument
# above no longer applies; the STYLE rule stands unchanged and is now
# what fixes the canonical label. Both spellings are recognised by the
# gate and by pipeline/_pathogen_scope.py, and the label written to the
# register is "Mold".
#
# TWO GUARDS, BOTH LEARNED THE HARD WAY
# --------------------------------------
# 1. PROPER NOUNS. "Programme" is NOT converted. The register cites
#    "2026 Official Microbiological Criteria for Food Safety Monitoring
#    Programme" (EFET) and "CFS Food Surveillance Programme" (Hong Kong
#    CFS). Those are the official names of named regulatory programmes;
#    renaming them is the same error as writing "US Ministry of
#    Defense". A blanket s/programme/program/ hit all three.
#
# 2. FALSE FRIENDS. "moulded" / "demoulded" are NOT converted here as
#    fungus words — they mean SHAPED IN A MOULD. The register carries
#    "Pork-head brawn (parsleyed) — both moulded and demoulded variants",
#    a charcuterie term rendered from the French "moulé / démoulé". A
#    naive s/mould/mold/ turns a description of how a terrine was formed
#    into an implied fungal contamination on a Product field that the
#    English-output rule exempts anyway. Only the standalone noun and
#    adjective forms are mapped.
import re as _re_us

_US_SPELLINGS = (
    # (compiled pattern, replacement) — word-bounded, case-preserving for
    # a leading capital only, which is all these fields ever use.
    (_re_us.compile(r"\bmould\b", _re_us.I), "mold"),
    (_re_us.compile(r"\bmoulds\b", _re_us.I), "molds"),
    (_re_us.compile(r"\bmouldy\b", _re_us.I), "moldy"),
    (_re_us.compile(r"\bpasteurisation\b", _re_us.I), "pasteurization"),
    (_re_us.compile(r"\bpasteurised\b", _re_us.I), "pasteurized"),
    (_re_us.compile(r"\bsterilised\b", _re_us.I), "sterilized"),
    (_re_us.compile(r"\banalysed\b", _re_us.I), "analyzed"),
    (_re_us.compile(r"\bcolour\b", _re_us.I), "color"),
    (_re_us.compile(r"\bcoloured\b", _re_us.I), "colored"),
    (_re_us.compile(r"\bodour\b", _re_us.I), "odor"),
    (_re_us.compile(r"\bodours\b", _re_us.I), "odors"),
    (_re_us.compile(r"\blabelling\b", _re_us.I), "labeling"),
    (_re_us.compile(r"\bmislabelling\b", _re_us.I), "mislabeling"),
    (_re_us.compile(r"\bfibre\b", _re_us.I), "fiber"),
    (_re_us.compile(r"\bfaecal\b", _re_us.I), "fecal"),
    (_re_us.compile(r"\bdiarrhoea\b", _re_us.I), "diarrhea"),
    (_re_us.compile(r"\boesophag", _re_us.I), "esophag"),
    (_re_us.compile(r"\bhaemolytic\b", _re_us.I), "hemolytic"),
    (_re_us.compile(r"\bhaemorrhagic\b", _re_us.I), "hemorrhagic"),
    # PREFIXED FORMS. \b...\b does not match inside a word, so "pasteurised"
    # leaves "unpasteurised" untouched — and "unpasteurised milk" is the single
    # most common British spelling in raw-milk cheese recalls (FR/UK/IE), the
    # exact rows this register carries most of. "non-pasteurised" and
    # "re-analysed" already worked because the hyphen creates a boundary; the
    # un-/mis-/dis- forms did not. Zero occurrences in the register today, so
    # this is closing the hole before it is used, not repairing damage.
    (_re_us.compile(r"\bunpasteurised\b", _re_us.I), "unpasteurized"),
    (_re_us.compile(r"\bunlabelled\b", _re_us.I), "unlabeled"),
    (_re_us.compile(r"\bmislabelled\b", _re_us.I), "mislabeled"),
    (_re_us.compile(r"\blabelled\b", _re_us.I), "labeled"),
    (_re_us.compile(r"\bdiscoloured\b", _re_us.I), "discolored"),
    (_re_us.compile(r"\bdiscolouration\b", _re_us.I), "discoloration"),
    (_re_us.compile(r"\bunanalysed\b", _re_us.I), "unanalyzed"),
    # NOT here on purpose: programme (proper nouns), moulded/demoulded
    # (shaped, not fungal), litre/flavour/yoghurt (Product and Brand are
    # exempt from the English-output rule and must match the pack).
)


def _match_case(original: str, replacement: str) -> str:
    if original[:1].isupper():
        return replacement[:1].upper() + replacement[1:]
    return replacement


def americanize(text) -> str:
    """British -> US spelling for this register's own analytical prose.

    Call on Reason / Pathogen / Class. Do NOT call on Product or Brand:
    the English-output rule exempts them and the text must match what is
    printed on the pack.
    """
    s = str(text or "")
    if not s:
        return s
    for pat, repl in _US_SPELLINGS:
        s = pat.sub(lambda m, _r=repl: _match_case(m.group(0), _r), s)
    return s


# ── A Reason is not in English either (morning fix pass 2026-11-24) ────────
#
# WHAT WAS WRONG
# --------------
# tests/test_reason_is_not_wholly_foreign.py has carried its own detector
# since 2026-10-03, deliberately, because detect_language() needs two
# function-word hits and a short regulator motif rarely has two. That test's
# rule is "two or more letters English does not use, AND fewer than two
# English words". The FIRST half is what fails: one accent is enough to be
# French.
#
# MEASURED on main at 8c964246, all 2,491 published rows, the test's own
# rule unchanged otherwise: it flags ONE row. The rule below flags 25 — the
# same row and twenty-four more that have been published in French and never
# stamped, the oldest since 2026-04-21:
#
#     17x 'Suspicion de contamination bactériologique (Listeria)'  2026-07-17
#      2x 'Eschérichia coli stec'                                  2026-06-05
#      1x 'Risque physique (suspicion de corps étranger)'          2026-11-20
#      1x 'Risque de corps étranger de type verre'                 2026-11-23
#      1x 'Suspicion de contamination bactériologique'             2026-09-21
#      1x 'Suspicion de contamination bactériologique;'            2026-06-09
#      1x 'Risques microbiologiques — Escherichia coli shiga ...'  2026-04-21
#
# Every one of the twenty-four is a true positive. There is not a single
# false positive in the 2,491.
#
# WHY THE FOUR-WORD FLOOR, AND WHY IT IS NOT A LOOSENING
# ------------------------------------------------------
# Dropping the accent floor to one WITHOUT a word floor would flag correct
# English Reasons that carry no word from the English list: 'Metal
# fragments' is two words, zero accents, zero list hits. So the accent floor
# falls to one only once the string is long enough for "fewer than two
# English words out of four or more" to be real evidence — an English
# sentence of four or more words essentially always contains two of
# "of / in / the / and / due / possible / presence / detected / risk / ...".
# Strings under four words keep the old two-accent floor exactly.
#
# This does NOT touch detect_language(). Its two-hit threshold is what
# protects an English sentence quoting a foreign name and is left alone;
# this is an additional, narrower signal for ONE field.
#
# Held by tests/test_reason_is_not_wholly_foreign.py (which now calls this
# function, so the test and the gates can no longer disagree) and by
# tests/test_morning_fix_2026_11_24_detector_gaps.py.

#: Letters English essentially does not use. Polish / Hungarian / Czech /
#: Romanian diacritics plus the French, Iberian, German and Nordic vowels.
REASON_FOREIGN_LETTER = re.compile(
    r"[ąćęłńśźżĄĆĘŁŃŚŹŻ"
    r"őűŐŰ"
    r"ěřůžščťďňĚŘŮŽŠČ"
    r"șțȘȚăĂ"
    r"àâçèéêëîïôöùûüÀÂÇÈÉÊËÎÏÔÖÙÛÜ"
    r"ñÑåäöøæÅÄÖØÆ]"
)

#: Function and hazard words that appear in essentially every English Reason
#: this register writes. Two of them is enough to call a string English even
#: when it quotes an accented name.
REASON_ENGLISH_WORDS = frozenset("""
a an the of in on for at to and or with without from by as is are was were be
been has have had not no due possible presence detected found above below
after before during product products batch batches lot lots recall recalled
recalling because risk level limit sold may contain contains contamination
exceeding this that its all other than over under per into out off own check
testing analyses laboratory suspected potential exceeds maximum permitted
""".split())

_REASON_WORD = re.compile(r"[a-z']+")

#: FRENCH HAZARD WORDS THAT CARRY NO ACCENT (morning fix 2026-11-26).
#:
#: Published 2026-11-25, Tier 1, RappelConso fiche 24179 (the Étang de Thau
#: shellfish harvesting ban):
#:
#:     Reason 'Biotoxines psp'
#:
#: reason_needs_english() returned False. The string is two words, so the
#: two-function-word detector has nothing to count; it carries no accent,
#: so the one-accent rule for four-or-more-word strings never applies and
#: the two-accent floor for short strings is not met either. A French
#: Reason reached the register and the daily brief with every language
#: rule agreeing it was English.
#:
#: Matched as a WHOLE WORD, on the French spelling only. That distinction
#: is the whole rule: the English plural "biotoxins" must keep passing,
#: and on this register it has to —
#:   'Fishing-zone closure — DSP (diarrhetic shellfish poisoning) marine
#:    biotoxins'                                   (0 English words counted)
#:   'Phytoplankton + biotoxins exceeding regulatory threshold'      (1)
#: would both be flagged by any stem or substring match. MEASURED over
#: every published Reason: this set fires on the one row above and on
#: nothing else.
_FRENCH_HAZARD_WORDS = frozenset({"biotoxines", "biotoxine"})

#: THE HOUSE PREFIX IS NOT A TRANSLATION (morning fix 2026-12-01).
#: Three Reasons published 2026-11-30 read as English to this function
#: because the pipeline's OWN template prefix supplies the two English
#: words that exempt the rest of the string:
#:
#:     'Presence of corps étrangers d'origine minérale'      (fiche 24221)
#:     'Presence of corps étranger d'origine minérale'       (fiche 24219)
#:     'Presence of listéria monocytogenes'                  (fiche 24208)
#:
#: "presence" and "of" are both in REASON_ENGLISH_WORDS, so every one of
#: them cleared the two-English-word escape with a wholly French tail. The
#: prefix is written by the extractor, not by a translator, so it cannot be
#: evidence that the regulator's wording was translated. It is stripped
#: before the English words are counted; the ACCENT floor still reads the
#: whole string, so nothing about English Reasons changes.
#:
#: "listéria" is added to the hazard set for the third row: with the prefix
#: gone it is two words and one accent, under the two-accent floor, and
#: "listéria" is the French spelling — the English genus is "Listeria",
#: unaccented, so the addition cannot touch an English Reason.
_REASON_HOUSE_PREFIX = re.compile(
    r"^\s*(?:presence|présence)\s+of\s+(?:a\s+|an\s+|the\s+)?",
    re.IGNORECASE)

#: ACCENTED FRENCH SPELLINGS OF A PATHOGEN THE REGISTER NAMES IN ENGLISH.
#: Checked as substrings, because _REASON_WORD matches ASCII letters only —
#: it tokenises "listéria" as "list" + "ria", so an accented word can never
#: reach _FRENCH_HAZARD_WORDS. 'Presence of listéria monocytogenes' (fiche
#: 24208, published 2026-11-30) is two words and one accent once the house
#: prefix is stripped, under the two-accent floor, so nothing else in this
#: function could see it. Every spelling here carries an accent the English
#: name does not, so none of them can appear in a correct English Reason.
#: MEASURED over all 1,771 non-RASFF published Reasons: fires on that one
#: row and nothing else.
#: ACCENT-BEARING ONLY. An accent-free French hazard word belongs in
#: _FRENCH_HAZARD_WORDS, which is checked after the English escape, because
#: an accent-free word can sit inside a correctly English Reason that
#: quotes the regulator's own notice title — "Detection of Salmonella.
#: Ministère de l'Agriculture, 'Cas groupés de salmonellose : retrait-rappel
#: …'" (two rows, 2026-08-28) is such a Reason, and "salmonellose" in this
#: decisive set flagged both of them.
_FRENCH_ACCENTED_HAZARDS = (
    "listéria", "listériose", "toxinogène", "ochratoxine",
)

#: Sources whose Reason is a Commission notification subject, kept verbatim.
REASON_VERBATIM_SOURCES = ("RASFF (EU)",)


def reason_needs_english(text) -> bool:
    """Is this Reason value still wholly in a foreign language?

    True on the two-function-word detector, and — for a string of four or
    more words — on a single letter English does not use together with
    fewer than two English words. See the note above for the measurement.
    """
    s = str(text or "")
    if looks_non_english(s):
        return True
    # The house prefix is stripped before the English words are counted —
    # the extractor writes it, so it is not evidence of a translation
    # (2026-12-01; see the note on _REASON_HOUSE_PREFIX).
    body = _REASON_HOUSE_PREFIX.sub("", s)
    # An accented French spelling of a hazard the register names in English
    # is decisive BEFORE the two-English-word escape: it cannot appear in a
    # correct English Reason, so the English words around it are beside the
    # point. Read outside brackets only, because house style keeps the
    # regulator's own term in brackets beside the English one (2026-12-01).
    low = _unbracketed(body).lower()
    if any(h in low for h in _FRENCH_ACCENTED_HAZARDS):
        return True
    w = frozenset(_REASON_WORD.findall(body.lower()))
    if len(w & REASON_ENGLISH_WORDS) >= 2:
        return False
    # An accent-free French hazard word, with fewer than two English words
    # beside it (2026-11-26). Checked AFTER the two-English-word escape
    # above, so a house-style English Reason that quotes the French term
    # keeps passing. See the note on _FRENCH_HAZARD_WORDS.
    if w & _FRENCH_HAZARD_WORDS:
        return True
    accents = len(REASON_FOREIGN_LETTER.findall(s))
    if len(w) >= 4:
        return accents >= 1
    return accents >= 2
