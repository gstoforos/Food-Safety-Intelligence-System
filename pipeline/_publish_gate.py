"""Deterministic publish gate — zero tokens, zero network.

WHY THIS EXISTS (audit 2026-08-01)
==================================
A subscriber alert went out on 2026-07-31 carrying this row:

    Date      2026-07-27
    Source    NCC
    Company   BM Foods (a member of Sea Harvest Group)
    Product   Deli Hummus range
    Pathogen  Listeria Monocytogenes
    Reason    Recall ID 842632
    Class     <empty>
    Region    Not specified in the article
    Notes     Discovered via news: timeslive.co.za
    URL       https://thencc.org.za/media-statement-deli-hummus-range-...

The recall is real. It is also from **16 September 2024** — the NCC media
statement is dated then, the best-before dates run 10 Sep to 08 Oct 2024, and
the timeslive article the row itself cites as its source is dated 2024-10-04.
It was published as a 2026-07-27 recall and emailed to subscribers, roughly
22 months stale. `_MIN_VALID_DATE` did not catch it because the fabricated
date is inside 2026.

That row carried SIX defects. Not one of them needed a language model to
spot:

    Reason is only a reference number ......... 'Recall ID 842632'
    Class empty ............................... ''
    Region not in the controlled vocabulary ... 'Not specified in the article'
    Source not the canonical label ............ 'NCC'  (established: 'NCC (ZA)')
    Brand holds the retailer, not the brand ... 'Shoprite Checkers'
    No review trail at all .................... 'Discovered via news: ...'

The same sweep found more of the same shape already published:

    8 rows with NO Pathogen in a pathogen-recall database, including
      'mg3, mg3 hybrid+ voiture de tourisme'  — a passenger CAR, recalled for
          seat movement in a collision (RappelConso fiche 49461)
      'jouet de baignoire à pulvérisation'    — a bath toy, choking hazard
      'petrole lampant'                        — lamp oil
      'mento sport bottle'                     — a drinks bottle
    1 row whose URL is the AESAN HOMEPAGE, with Company, Reason, Pathogen and
      Class all empty
    7 rows whose entire Reason is 'Recall ID <n>' — 5 of them the same number,
      leaked from the extractor prompt's own worked example

The lesson is not "the LLM reviewer failed". The lesson is that these rows
should never have reached an LLM reviewer at all. A schema gate rejects every
one of them for free, and keeps working when the Gemini quota is exhausted,
when the API is down, and when rappel.conso.gouv.fr refuses a TLS handshake.

Use `publish_blockers(row)` — it returns a list of human-readable reasons, one
per violated rule, or an empty list when the row is publishable.


SECOND INCIDENT (audit 2026-08-02) — WHY THE HAZARD CROSS-CHECK MOVED HERE
=========================================================================
On 2026-08-01 a subscriber alert went out carrying this row:

    Date      2026-07-29
    Source    FSANZ (AU)
    Company   UPDATED 30.07.26 | Auxico (Perth) Pty Ltd
    Product   LGM HOT CHILLI OIL 275G
    Pathogen  Listeria monocytogenes          <- appears NOWHERE on the page
    Reason    The recall is due to the presence of an undeclared allergen
              (peanuts).
    Tier      1
    URL       .../recall-alert/updated-300726-auxico-perth-pty-ltd-...

Verified against the live FSANZ notice: the hazard is an undeclared peanut
allergen, the word "Listeria" does not occur on the page at all, and the
correct row for the very same recall was ALREADY in Recalls, correct, at
Tier 2 with Pathogen "Undeclared allergen (peanuts)".

Three separate mechanisms had to fail together:

  1. FSANZ republishes an amended alert at a NEW slug, prefixing both the
     URL ("updated-300726-<slug>") and the <h1> ("UPDATED 30.07.26 | ...").
     The URL-keyed dedup saw a new address, so it minted a second row; the
     "Company - Product" title split put the page's status banner into
     Company.
  2. claude_check DID catch the contradiction and archived the row to
     Weekly_Rejected for "pathogen mismatch" — but the cross-check lived
     inside claude_check's clean-row shortcut, so it only ever guarded
     claude_check's own path. A later, weaker reviewer (the self-hosted
     Qwen review agent) re-approved the same row and promoted it.
  3. Nothing consulted Weekly_Rejected before promoting, so a row the
     binding reviewer had already killed got a fresh verdict every time a
     re-uploaded workbook snapshot put it back into Pending.

The cross-check therefore belongs HERE, in the deterministic gate every
promotion path funnels through, and as a hard blocker rather than a hint to
go ask a model. Pathogen "Listeria monocytogenes" against Reason "undeclared
allergen (peanuts)" is a contradiction visible from the row alone, for free,
with every API key revoked.

`claude_check` now imports the tables below instead of keeping its own copy,
so the classifier cannot drift between the two callers.
"""
from __future__ import annotations
import re
from typing import Any, Dict, List, Optional, Set
from urllib.parse import urlparse

# Controlled vocabularies. A value outside these is an extraction artifact,
# not a regional judgement call.
VALID_REGIONS = frozenset({
    "Europe", "North America", "Latin America", "Asia", "Africa",
    "Oceania", "Middle East", "Unknown",
})

# Free-prose tells: an LLM answering the question instead of filling the field.
_PROSE_MARKERS = (
    "not specified", "not stated", "not mentioned", "not provided",
    "not available", "unknown origin", "no information", "n/a in the",
    "in the article", "not found in", "could not determine", "unclear",
)

# A Reason that is nothing but a reference number.
_ID_ONLY_REASON = re.compile(
    r"^\s*(?:recall\s*id|id|allerta|pratica|ref(?:erence)?)\s*[:#]?\s*[0-9]{3,}\s*$",
    re.IGNORECASE,
)

# Regulator landing pages — never a specific recall notice.
#
# DELIBERATELY NARROW. The first draft of this rule tested "path ends with /"
# and "path contains /product-recalls", which flagged 20+ perfectly good
# notices whose slug happens to end in a slash
# (thencc.org.za/product-safety-recall-nutricia-aptamil-nutribiotik-2-.../).
# A gate that cries wolf on good rows gets switched off. A URL is only a
# landing page when its path, once the trailing slash is removed, is EMPTY or
# is exactly one of these listing paths — never on a substring match.
_LANDING_PATHS = frozenset({
    "",
    "/home",
    "/index.htm", "/index.html", "/index.php",
    "/aecosan/web/home/aecosan_inicio.htm",
    "/recalls", "/product-recalls", "/category/product-recalls",
    "/food-alerts", "/news-and-alerts", "/avisos", "/warnungen", "/rappels",
    "/index.php/el/enimerosi/deltia-typou",
    "/en/food-alerts", "/fr/rappels", "/nl/terugroepingen",
    # BLV's own recall board. The Swiss country config has refused this URL
    # as an item since 2026-09-23 and its comment says exactly why —
    # "'rappel' matched /fr/mises-en-garde-et-rappels-aliments, the BLV
    # LANDING PAGE — which is how a row reached Recalls with Company =
    # Brand = the page title and Product = 'aliments'" — but the fix was
    # made in the gap finder only. The publish gate never learned it, so on
    # 2026-11-04 a Pending row still held that URL with Company "Mises en
    # garde et rappels" and Product "aliments", and publish_blockers()
    # passed it: the ONLY thing keeping it out of the register was an
    # earlier copy of the same listing sitting in Rejected, which is a
    # coincidence of the archive and not a gate. Listed without a language
    # segment; _landing_path_variants() below supplies /de/, /fr/ and /it/.
    "/mises-en-garde-et-rappels-aliments",
})


# THE SAME LANDING PAGE IN ANOTHER LANGUAGE IS STILL A LANDING PAGE
# (2026-11-04).
#
# _LANDING_PATHS is a hand-kept list of exact paths, and three of its
# entries are already language-prefixed forms of other entries
# ("/en/food-alerts", "/fr/rappels", "/nl/terugroepingen") — written one at
# a time, each after a row cited that one spelling. Every multilingual
# regulator in this register serves its board under a two-letter language
# segment (blv.admin.ch/de|fr|it/…, favv-afsca.be/fr|nl/…,
# recalls-rappels.canada.ca/en|fr/…), so the list can only ever hold the
# languages that have already cost a row.
#
# Stripping ONE leading two-letter segment before the membership test is
# the general statement of that defect. It is deliberately narrow: it can
# only match a path whose remainder is ALREADY an acknowledged landing
# page, so it never widens the rule to a notice slug. Measured on the
# 2026-11-04 register: it refuses nothing that is published.
_LANG_SEGMENT = re.compile(r"^/[a-z]{2}(?=/)")


# A LANGUAGE ROOT IS THE SITE'S FRONT DOOR (morning fix 2026-12-20).
#
# _LANDING_PATHS holds "" — the bare host — and _LANG_SEGMENT above strips
# ONE two-letter segment before the membership test, so /en/food-alerts is
# refused. Neither reaches the shape in between: a path that is NOTHING BUT
# a language segment. `https://www.cfs.gov.hk/tc_chi/` is the Centre for
# Food Safety's home page in traditional Chinese, exactly as
# `https://www.cfs.gov.hk/` is in whatever language the host serves by
# default, and the gate passed it.
#
# THE ROW THAT FOUND IT: CFS (HK), 2026-12-14, Product "主頁 - CFS"
# ("Homepage - CFS"), Company = Brand = "食物安全中心" (the Centre itself),
# Pathogen Listeria monocytogenes, Tier 1. Reviewer 1 had archived it —
# "无法找到官方监管页面", could not find the official regulatory page — and
# promote_gate_passing re-promoted it on 2026-12-20 because publish_blockers
# raised nothing, so the ONLY brake on the whole publication path was absent.
# The recall it was a garbled echo of (CFIA RA-83110, La Leyenda sheep cheese
# with Espelette pepper) was already published from the CFIA's own notice.
#
# NARROW ON PURPOSE, and measured: the segment must BE a language token from
# the list below, so a notice slug can never match. Over every sheet of the
# 2026-12-20 workbook (2,805 published rows, 7,100 archived), the only
# single-segment path this refuses is /tc_chi — the defect itself. Two-letter
# ISO codes are handled by the pattern; the named forms are the ones Asian
# and Pacific regulators serve ("english", "tc_chi", "sc_chi", "en_chi"), and
# cfs.gov.hk alone uses three of them.
_LANGUAGE_ROOT_SEGMENT = re.compile(
    r"^/(?:[a-z]{2}(?:[-_][a-z]{2,4})?"
    r"|english|chinese|tc_chi|sc_chi|en_chi|tc|sc"
    r"|espanol|francais|deutsch|italiano|portugues|nederlands)$")


def _is_language_root(path: str) -> bool:
    """True when `path` is only a language segment — the site's own home."""
    return bool(_LANGUAGE_ROOT_SEGMENT.match(path))


def _is_landing_path(path: str) -> bool:
    """True when `path` is a regulator board, in any of its languages."""
    if path in _LANDING_PATHS or _INDEX_PATH_PREFIX.match(path):
        return True
    if _is_language_root(path):
        return True
    stripped = _LANG_SEGMENT.sub("", path, count=1)
    return stripped != path and stripped in _LANDING_PATHS

# A CMS INDEX PATH IS A LANDING PAGE WHATEVER IT INDEXES (2026-10-04).
#
# _LANDING_PATHS above already names "/category/product-recalls" — one
# WordPress category index, listed because one row cited it. The prefix is
# what makes it an index, not the words after it: /category/<anything> and
# /tag/<anything> are generated listing pages on every WordPress site and
# can never be a single recall notice.
#
# Found while widening _url_guard._NOT_FOUND_REASON to recognise the
# "no-authority-url" refusal that three extractors write. That change makes
# 42 archive rows eligible for re-promotion again, and merge_master's second
# brake is "the row must pass the FULL publish gate". One of the 42 cites
#     https://nafdac.gov.ng/category/recalls-and-alerts/
# and the gate did not refuse it, so the brake was not there. It is now.
_INDEX_PATH_PREFIX = re.compile(r"^/(?:category|tag|author|archive)(?:/|$)")

# A REGULATOR'S OWN FEED IS NOT A PER-RECALL NOTICE (2026-10-21).
#
# THE ROW THAT FOUND THIS. Recalls, DateAdded 2026-10-21, Source "CFIA",
# Date 2026-10-14, Tier 1, Listeria monocytogenes:
#
#   Company  "Health and safety"
#   Brand    "Health and safety"
#   Product  "and alerts"
#   URL      https://recalls-rappels.canada.ca/en/feed/cfia-alerts-recalls
#
# The three field values are the CFIA feed's own <channel><title>, "Health
# and safety recalls and alerts", cut at the word "recalls" — the Tavily
# gap-finder's deterministic extractor read the feed document as if it were
# one notice. The recall the feed was carrying is real and was ALREADY in
# the register on its own URL (/en/alert-recall/various-brands-organic-
# cheeses-recalled-due-listeria-monocytogenes, Fromagerie L'Ancêtre Inc.),
# so this row published a second, nameless copy of a recall the dashboard
# already had, pointing subscribers at an XML document.
#
# Nothing refused it. The feed path is not in _LANDING_PATHS, it is not a
# CMS index prefix, the host IS the regulator's own host (rule 6b), the
# path is long and slug-shaped, and the confirm agent's own note records
# "deterministic checks passed; reviewer 2 did NOT review this row".
#
# WHY THIS IS SCOPED TO REGULATOR HOSTS. R3 is "the regulator's OWN
# per-recall URL". A feed on the regulator's own host is the one shape that
# satisfies every host rule and still names no recall. News-mirror feed
# URLs are a DIFFERENT rule's business (pipeline/_news_mirror_blocklist.py,
# and rule 6b's host check), and one published row cites a news feed under
# a deliberate operator exception — NFSA (EG), 2026-10-11, Notes
# "News-authority source: see.news (no official NFSA per-recall portal)".
# Widening this rule to every host would refuse that row as a side effect
# of fixing a CFIA extraction bug, which is not a decision this gate gets
# to make. So: regulator host + feed path.
#
# DELIBERATELY ANCHORED. "feed" and "rss" appear inside perfectly good
# slugs ("...-animal-feed-recalled-due-to-salmonella"), so the path is only
# a feed when the FIRST segment — after an optional two-letter language
# segment, since CFIA serves /en/feed/... and /fr/fil-de-nouvelles/... — is
# a feed segment, or when the path ends in a feed FILE name. Measured over
# all five sheets of the register on 2026-10-21: 208 feed-shaped URLs, of
# which exactly one is on a regulator host — the row above, and its twin in
# the Sunday review slice.
_FEED_LANG_SEGMENT = re.compile(r"^/(?:[a-z]{2}|[a-z]{2}-[a-z]{2})(?=/)")
_FEED_PATH = re.compile(
    r"^/(?:feed|feeds|rss|rss-feeds|rssfeeds|atom|fil-de-nouvelles)(?:/|$)")
_FEED_FILE = re.compile(
    r"(?:^|/)(?:rss|atom|feed|index)\.(?:xml|rss)$|\.rss$")


def url_path_is_a_feed(path: str) -> bool:
    """True when a URL path is a syndication feed, not a notice.

    ``path`` is the lower-cased path with its trailing slash removed, as
    ``publish_blockers`` computes it.
    """
    if not path:
        return False
    bare = _FEED_LANG_SEGMENT.sub("", path) or path
    return bool(_FEED_PATH.match(path) or _FEED_PATH.match(bare)
                or _FEED_FILE.search(path))

# Audit 2026-08-02: '0' added. RappelConso fiche 23067 reached Recalls with
# Company and Brand both holding the literal string "0" — an extractor writing
# a falsy sentinel into a text field, not a company called zero. Every field
# _blank() guards (Pathogen, Reason, Company, Product, Class, Date, Source,
# URL) is free text where "0" can only ever be an artifact; the numeric
# columns Tier and Outbreak are checked elsewhere and never pass through here.
#
# Audit 2026-08-09: ditto markers added. RappelConso fiche 23108 (La Fumerie
# du Coin, Listeria) is published in Recalls with Product = "idem".
#
# Worth being precise about whose defect that is: it is NOT a scraper
# artifact. The DGCCRF open-data record for 23108 carries
# modeles_ou_references = "idem" verbatim — the notifier typed a ditto mark
# into the product-name field. The pipeline captured it faithfully. But a
# ditto referring to a field the reader cannot see names no product, so it is
# a placeholder in exactly the sense this set means, and a hazard row whose
# Product names no product should not publish.
_PLACEHOLDER_VALUES = frozenset({
    "", "none", "null", "n/a", "na", "-", "—", "tbd", "unknown", "nan", "0",
    "idem", "ditto", "id.", "same as above", "voir ci-dessus", "cf. ci-dessus",
    "s.o.", "idem que ci-dessus",
    # 2026-10-10: CFS (HK) press release 20261009_12660 (M&S salad and pesto,
    # Salmonella) reached Pending with Company = Brand = "Press Release" — the
    # page's section label, folded in by the daily search's deterministic
    # extract — and this gate passed it. A document type names no firm.
    "press release", "news release", "media release",
    #
    # THE NOTIFIER'S OWN WORD FOR "VARIOUS" (morning fix 2026-11-26).
    #
    # Published 2026-11-25, Tier 1, Marine biotoxin, RappelConso fiche
    # 24179 (the Étang de Thau shellfish harvesting ban):
    #
    #     Company  'Diverses'
    #     Brand    'Diverses'
    #     Product  'diverses'
    #
    # and that is what the dashboard showed. The fiche is a blanket ban on
    # a harvesting area, so DGCCRF's "Nom de la marque du produit" and
    # "Noms des modèles ou références" fields both read "Diverses" —
    # various. The pipeline captured it faithfully, exactly as it captured
    # "idem" from fiche 23108. It is the same defect in the same place: a
    # notifier placeholder meaning "no single value here", standing where
    # the register needs a firm and a food.
    #
    # It cost more than a bad-looking row. The same recall is ALREADY
    # published for fiche 24121 (2026-11-19, 'Comité Régional de la
    # Conchyliculture de Méditerranée' / 'Shellfish harvested in the Étang
    # de Thau from 16 November 2026'), and merge_master's near-duplicate
    # rule did not see the second one — because a dedup key built on
    # Company and Product cannot match 'Diverses'/'diverses' to the real
    # names. A placeholder in a name field defeats deduplication, which is
    # why holding it at the gate matters twice over.
    #
    # MEASURED BEFORE IT WAS WRITTEN, over every Company, Brand, Product,
    # Pathogen and Reason in the 2,522-row register: this set matches the
    # three fields of that one row, plus Brand 'Various' on the CFIA row of
    # 2026-03-02. Brand is not a _blank()-guarded field and that value is a
    # legitimate "no single brand", so it is added to _NAME_SENTINELS below
    # and stays legal. Nothing else in the register is touched.
    "diverses", "diverse", "divers", "various", "varios", "varias",
    "varie", "varié", "variés", "varia", "vari", "variée", "variées",
    "verschiedene", "diversi", "diversos", "olika", "forskellige", "flere",
})

# Regulator page-status banners that some scrapers fold into Company because
# the agency prepends them to the <h1>. FSANZ: "UPDATED 30.07.26 | Auxico
# (Perth) Pty Ltd - LGM HOT CHILLI OIL 275G".
_TITLE_STATUS_PREFIX = re.compile(
    r"^\s*(?:updated?|update|revised|corrected|amended|extended)\b[^|]{0,40}\|\s*",
    re.IGNORECASE,
)


def _blank(value: Any) -> bool:
    return str(value or "").strip().lower() in _PLACEHOLDER_VALUES


# ---------------------------------------------------------------------------
# Hazard-class classifier (canonical home — audit 2026-08-02)
# ---------------------------------------------------------------------------
# Moved here from claude_check.py so every promotion path shares one table.
# See the module docstring for the incident that forced the move.
HAZARD_CLASS_KEYWORDS = {
    "biological": (
        "listeria", "salmonella", "shiga toxin", "shigatoxi", "stec", "vtec",
        "e. coli", "ecoli", "escherichia", "botulinum", "botulism",
        "campylobacter", "shigella", "bacillus cereus", "cereulide",
        "staphylococcus", "staphyloc", "enterotoxin",
        "norovirus", "norwalk", "hepatitis a",
        # NOT a bare "hav" (audit 2026-08-04). It was intended as the
        # abbreviation for Hepatitis A virus and instead matched the word
        # "have": "Baked products HAVe potential for presence of aluminum
        # slivers" classified as BIOLOGICAL, which let a fabricated
        # "Hepatitis A virus" agree with a metal-fragment reason and pass
        # the contradiction rule. Spaced so it only matches the token.
        " hav ", "(hav)", "hav virus",
        "yersinia", "vibrio", "clostridium perfringens",
        # bare "perfringens" too (2026-09-13): regulators abbreviate to
        # "C. perfringens", which the two-word entry above does not match,
        # and an unclassified pathogen reads as a class MISMATCH against a
        # biological Reason — the failure the Vibrio comment below describes.
        "perfringens",
        # Vibrio species / disease names (added 2026-08-14). "vibrio" alone
        # covers "Vibrio vulnificus", but a source that writes only the
        # species or only "cholera" would not match it, and an unmatched
        # biological hazard reads as a class MISMATCH against a biological
        # Reason — which blocks the row and, via enforce_tier1's
        # contradiction guard, also suppresses its Tier-1 escalation.
        "vulnificus", "parahaemolyticus", "cholerae", "cholera",
        "alginolyticus",
        "cronobacter", "enterobacter", "enterohaem",
        # 2026-10-29: the first Pseudomonas row in the register — Ministero
        # della Salute (IT), San Zaccaria mineral water, Fonti Terme di
        # Brennero Srl, 2026-10-28, "Potential presence of Pseudomonas
        # aeruginosa". The hazard reached no class at all, so the curator
        # refused the hazard of a row the publish gate had just passed
        # (tests/test_curator_scope_2026_09_09.py). Both the genus and the
        # species name, because bottled-water notices write either.
        "pseudomonas", "aeruginosa",
        # PARASITES (audit 2026-09-09). "Cyclospora" was published with no
        # hazard class at all, which made the curator refuse to correct the
        # row. Parasitic infection is a pathogen hazard by every definition
        # the register uses — the curator's own HazardGroup vocabulary lists
        # "pathogen-parasitic" — it was simply missing here.
        "cyclospora", "cryptosporidium", "giardia", "trichinella",
        "anisakis", "toxoplasma", "taenia", "echinococcus",
        # AUDIT 2026-09-26 — a RappelConso row whose Pathogen names no
        # specific organism ("Unspecified microbiological contamination")
        # had no hazard class either, same failure shape as the parasite gap
        # above: a real biological hazard that just didn't name a genus.
        "unspecified microbiological", "autres contaminants biologiques",
        "other biological contaminant",
        # 2026-10-10 (operator: "add it with verbatim microbial risk", Tier 1):
        # RappelConso 23698, CHATKA canned king crab — "Suspicion de risque
        # microbiologique, risque de gonflement". A regulator stating a
        # microbiological risk without naming the organism, on a sealed
        # container that may swell, is a biological hazard.
        "microbiological risk", "risque microbiologique",
        "suspected microbiological",
        # ── SULPHITE-REDUCING ANAEROBES / ASR (audit 2026-10-25) ────────
        # RappelConso fiche 23918, published 23.10.2026: Ferme de Larcher,
        # "TETE DE VEAU EN GELEE", risques encourus "Autres contaminants
        # biologiques", motif "Risque de toxi-infections alimentaires
        # causées par la présence d'ASR … crampes et douleurs abdominales,
        # et une diarrhée."
        #
        # ASR is anaérobies sulfito-réducteurs — the sulphite-reducing
        # anaerobe count, a Clostridium-class group that includes
        # C. perfringens. Published, Tier 3, and classified as NOTHING: the
        # curator refused its hazard (tests/test_curator_scope_2026_09_09)
        # and no subscriber alert could reach it
        # (tests/test_alert_vocab.py), both RED on main at 9e2626da.
        #
        # Filed biological, not "fermentation" or a quality term, on the
        # same ground as "unspecified microbiological" above: the regulator
        # named a group of organisms AND an illness — foodborne toxi-
        # infection with cramps and diarrhoea. That is a microbiological
        # hazard whether or not the notice names a species. It is a closer
        # call than Listeria and further from a bare "Coliform / total
        # bacterial count" (still a KNOWN_OPEN policy case, with no stated
        # illness risk); if the operator disagrees, delete these needles and
        # the row joins KNOWN_OPEN instead.
        #
        # NO BARE "asr" NEEDLE, not even space-padded. Three reasons, and
        # the third is the one that decided it:
        #   1. "asr" as a substring matches inside words.
        #   2. A space-padded " asr " cannot be mirrored in
        #      pipeline/gap_finder/rules.py — that file matches with
        #      `needle in haystack` through a normaliser that strips the
        #      padding, which is why its own " hav " needle has sat in the
        #      drift ledger of
        #      tests/test_import_eligibility_is_in_gap_finder_scope.py
        #      since it was written. A needle live at one gate and dead at
        #      the other IS the drift that ledger exists to stop.
        #   3. It is not needed. scrapers/_models.PATHOGEN_RULES now
        #      normalises "ASR" to the full label, so what reaches this
        #      gate is "Sulphite-reducing anaerobes (ASR)" and the needles
        #      below match it twice over.
        # Accent-free for the same mirroring reason: rules.py strips
        # diacritics, and Pathogen and Reason must be English here anyway
        # (tests/test_language_policy.py).
        "sulphite-reducing anaerob", "sulfite-reducing anaerob",
        "sulphite reducing anaerob", "sulfite reducing anaerob",
        "anaerobies sulfito", "(asr)",
    ),
    "physical": (
        "foreign matter", "foreign material", "foreign body",
        "physical contamination", "physical hazard",
        "pieces of glass", "pieces of metal", "pieces of plastic",
        "metal fragment", "plastic fragment", "glass fragment",
        "rubber fragment", "wood fragment", "stone fragment",
        "shard", "splinter",
        # ── Audit 2026-08-04 ──────────────────────────────────────────
        # An FDA row reached Recalls with Pathogen "Hepatitis A virus" and
        # Reason "Baked products have potential for presence of aluminum
        # slivers from the pans that were used". The FDA permalink itself
        # ends "...due-possible-foreign-object", and the word Hepatitis
        # appears nowhere on the notice — a fabricated viral pathogen on a
        # metal-fragment recall. The contradiction rule stayed silent
        # because NONE of the vocabulary above matches "aluminum slivers",
        # so the Reason was unclassifiable and the rule failed safe.
        #
        # Worse, the always-Tier-1 guard then read the invented pathogen
        # and escalated the row from Tier 2 to Tier 1, stamping
        # "[tier-guard: Hepatitis A virus is always Tier 1]" into Notes.
        # A foreign-object recall was published as a Tier-1 viral event.
        #
        # NOTE the shapes below are all QUALIFIED. A bare "sliver" must
        # never go in this list: "slivered almonds" is an ingredient, and
        # classifying every almond recall as a physical hazard would
        # manufacture contradictions on correct rows.
        "foreign object", "foreign objects",
        "metal sliver", "aluminum sliver", "aluminium sliver",
        "slivers of", "sliver of",
        "aluminum fragment", "aluminium fragment",
        "metal contamination", "metal pieces", "pieces of wire",
        "wire fragment", "hard plastic", "sharp object",
        "corps etranger", "corps étranger",   # RappelConso
        "fremdkoerper", "fremdkörper",        # BVL / BLV
        "corpo estraneo",                     # Ministero della Salute
        "cuerpo extrano", "cuerpo extraño",   # AESAN
        # HYPHENATED FORMS (audit 2026-09-09). The class matched "foreign
        # body" and "physical contamination" but not the register's own
        # label "Physical/foreign-body contamination", which therefore
        # classified as nothing at all on three published rows.
        "foreign-body", "foreign-material", "foreign-object",
        # CFIA files every foreign-body recall under the category "Food -
        # Extraneous Material", and titles them "...due to shell fragments" /
        # "...plastic-like and gravel-like fragments" (2026-09-30: two
        # September CFIA recalls, walnuts and So Delicious, classified as
        # nothing). Qualified forms only, as above.
        "extraneous material", "extraneous matter", "shell fragment",
        "gravel-like", "gravel fragment",
        # ── Audit 2026-10-14 ──────────────────────────────────────────
        # "metal pieces" was here; "plastic pieces" and "glass pieces"
        # were not. The MAPAQ QC row of 2026-10-06 reads Pathogen
        # "Plastic", Reason "Presence of possible plastic pieces" — the
        # curator refused the hazard of a PUBLISHED row
        # (tests/test_curator_scope_2026_09_09.py was RED on main at
        # b80a59a4) purely because of the missing material word.
        # Qualified forms only, for the reason given above: a bare
        # "plastic" or "glass" token here would classify "sold in
        # plastic tubs" and "in a glass jar" as physical hazards, and
        # this class is matched against Reason as well as Pathogen.
        "plastic piece", "glass piece", "rubber piece", "wood piece",
        "plastic particle", "glass particle", "metal particle",
        "plastic shard", "pieces of rubber", "pieces of wood",
        # "plastic part" / "plastic parts" (morning fix 2026-12-13). BVL
        # (DE) published Lebkuchen-Schmidt "Fine Chocolate Lebkuchen" on
        # 2026-12-09, Pathogen exactly "Plastic part", Reason "Possible
        # presence of a small blue plastic part from a dough scraper in the
        # product". Every qualified plastic token beside this one — piece,
        # particle, shard, fragment, "pieces of plastic", "hard plastic" —
        # missed the regulator's own word, so classify_hazard returned no
        # class, pipeline/agents/curator.check_scope refused the hazard of a
        # PUBLISHED row, and the curator could not have corrected a typo on
        # it. Qualified exactly like its neighbours, so "sold in plastic
        # tubs" is still not a physical hazard.
        "plastic part", "plastic parts",
    ),
    "chemical": (
        "chemical contaminant", "chemical residue", "pesticide", "fungicide",
        "herbicide", "rodenticide", "antibiotic", "veterinary",
        "nitrofurazone", "chloramphenicol", "sulphonamide", "sulfonamide",
        "semicarbazide", " sem ", " sem)", " sem,",
        # "istamin" subsumes "histamine": Italian and Romanian drop the
        # initial H ("istamina"), and the Ministero della Salute sardine
        # notice of 17/12/2026 reached Pending with Pathogen "Istamina
        # exceeding limit", which classify_hazard() read as set().
        "istamin",
        "heavy metal", " mercury ", " cadmium ", " arsenic ",
        # ── TWO MORE METALS (audit 2026-11-08) ───────────────────────────
        # This class knew four metals; merge_master's own in-scope token
        # list (the "metals and contaminants" block) knows FIVE — it has
        # had "nickel" since it was written — so the two gates have
        # disagreed about nickel for as long as both have existed.
        #
        # THE ROW THAT FOUND IT. FDA, 2026-11-03, "Snack Right Super Foods,
        # Inc., doing business as Brad's Raw Chips Recalls Brad's Crunchy
        # Kale & Veggie Chips Due to Potential Thallium Contamination",
        # reason field "Product may contain thallium". Thallium is a heavy
        # metal, heavy metals are in the printed AFTS scope, and the hazard
        # classified as NOTHING: classify_hazard("Thallium") returned the
        # empty set, is_in_afts_scope said False, and
        # tests/test_curator_scope_2026_09_09.py went red the moment the row
        # was promoted — the curator refused the hazard of a published row,
        # so it could not have corrected a typo on it either.
        #
        # Measured the same morning by pushing metal names through
        # is_in_afts_scope: thallium, nickel, tin, antimony, chromium,
        # copper, aluminium, barium and cobalt were ALL out of scope as a
        # bare Pathogen. Only the two with evidence are added. "tin" in
        # particular must never become a bare token here — this class is
        # matched against Reason as well as Pathogen, and "180 g tin" and
        # "sold in tins" are everywhere in the register.
        "thallium", " nickel ",
        # ── LITHIUM: THE ALERT VOCABULARY GOT IT, THIS CLASS DID NOT ──────
        # (morning fix 2026-12-23.) "lithium" / "litio" were added to
        # tools/alert_vocab.py on 2026-12-20 for the Ministero della Salute
        # withdrawal of Biomed S.r.l. "SERENITY+ ENERGIA POSITIVA" lithium
        # spray (2026-12-09, "presenza di una sostanza non autorizzata
        # (litio) in integratori alimentari"). They were NOT added here.
        #
        # So the two halves of the gate disagreed: a subscriber could pick
        # "Heavy metals" and reach the row, while classify_hazard("Lithium
        # exceeding limit") returned the EMPTY SET, is_in_afts_scope said
        # False, and pipeline/agents/curator.check_scope refused the hazard
        # of a row the register has PUBLISHED since 2026-12-09 (Recalls,
        # salute.gov.it "Gocce di Litio spray"). Two tests were red on main
        # this morning because of it — test_curator_scope_2026_09_09 and
        # test_morning_fix_2026_12_13::test_the_curator_refuses_no_published
        # _hazard — which is the same failure mode as thallium above, and
        # the fourth time a hazard has been admitted to one gate and not
        # the other.
        #
        # Bare, like "thallium": "lithium" is not a word food prose uses.
        # A lithium BATTERY is not food and never reaches this class — the
        # gate's own non-food check answers that, as it does for mercury.
        #
        # REVERSED 2026-12-27 by operator ruling: "Remove 5 — it is not in
        # our scope." Lithium in a food supplement is an unauthorized
        # ingredient (a composition question), not a contaminant, so it is
        # no longer a chemical hazard here or in tools/alert_vocab.py, and
        # the Biomed S.r.l. row is archived with an out-of-scope verdict
        # (tools/repair_2026_12_27c.py). tests/test_morning_fix_2026_12_27b
        # holds the ruling.
        # ── ISOPROPYL ALCOHOL (morning fix 2026-12-23) ───────────────────
        # Added with the FSA "Bad Manners Vodka" alert FSA-FAFA-04-2026
        # (22 December 2026): the product "may contain Isopropyl alcohol,
        # an industrial solvent that is not intended for human
        # consumption". An industrial solvent in a drink is squarely the
        # printed AFTS chemical scope, and no token in this class — not
        # "chemical contaminant", not "chemical residue" — reaches the
        # regulator's own word. Both spellings the notices use.
        "isopropyl alcohol", "isopropanol", "isopropyl",
        # NOT a bare " lead " (audit 2026-08-02). Once the French motifs were
        # translated, "…can lead to poor preservation and microbial growth"
        # classified as CHEMICAL and manufactured a contradiction against a
        # correct Listeria row (RappelConso fiche 22408, whose official
        # risques_encourus names Listeria monocytogenes explicitly). The metal
        # sense needs its own context.
        "lead contamination", "lead content", "lead level", "excess lead",
        "plomb",
        "dioxin", "pcb", "acrylamide", "perchlorate", "melamine",
        "ethylene oxide", "chlorate",
        # ── BACKFILL AUDIT 2026-12-21 ─────────────────────────────────────
        # Three chemical hazards the regulators printed in 2026 and this
        # class could not see, so the Pending gate refused them as
        # "pathogen_out_of_scope":
        #   CFS (HK) 2026-08-29  formaldehyde 12 ppm in rice noodles;
        #   MAST (IS) / Foedevarestyrelsen (DK)  aluminum released into
        #     matcha tea from its can / measured too high in the tea;
        #   MAST (IS)  3-MCPD and glycidyl fatty-acid esters in noodles
        #     (process contaminants with EU maximum levels).
        "formaldehyde", "formaldehyd", "formol",
        "aluminum", "aluminium",
        "3-mcpd", "mcpd", "glycidyl",
        #   CAA (JP) 2026: hypochlorite left in bottled water after
        #     sterilization; Foedevarestyrelsen (DK): anthraquinone residues;
        #   SZPI (CZ): sodium hydroxide (lye, pH 14) found in a sample.
        "hypochlorite", "anthraquinone", "sodium hydroxide", "caustic soda",
        # ── INORGANIC BROMINE: BROMIDE AND BROMATE (audit 2026-10-22) ────
        # "chlorate" and "perchlorate" have been here since this class was
        # written; bromide, the third anion of the same kind and capped by
        # the same sort of EU reference value, was never added — and neither
        # was bromate, a flour treatment agent banned in the EU.
        #
        # THE ROW THAT FOUND IT. BLV (CH), 2026-10-20, Pending row 6:
        #   Product  'Sator geschält'
        #   Notes    FSVO title: "Asia Store ruft das Produkt «Sator
        #            geschält» aufgrund eines zu hohen Bromidgehalts zurück"
        #   REJECTED by reviewer 1: "No specific hazard or pathogen found on
        #            the official recall page"
        # The hazard is in the row's own Notes, in the regulator's own
        # headline. classify_hazard() returned the empty set for every
        # spelling of it, and pipeline/gap_finder/rules.classify() returned
        # category='unknown' -> reject, so no gate in the pipeline could
        # name it. Excess bromide in dried Asian vegetables comes from
        # methyl-bromide fumigation and is a recurring EU/CH finding, not a
        # one-off.
        #
        # NOT A BARE STEM. "bromid" alone would also match "hydrobromide",
        # the salt form of several drugs (dextromethorphan hydrobromide), so
        # the needles are whole words plus the compound forms the German and
        # Romance regulators actually print.
        "bromide", "bromide ion", "bromidgehalt", "bromidion",
        "bromuro", "bromure", "bromid ",
        "methyl bromide", "methylbromid", "brommethan", "bromure de methyle",
        "bromate", "bromat", "bromato", "potassium bromate",
        # ── MINERAL OIL HYDROCARBONS (audit 2026-09-30) ──────────────────
        # The fourth instance of the pattern the 2026-09-09 audit named:
        # a hazard the whole pipeline treats as in scope, that this one
        # class could not see. Mineral oil is collected by the FSA UK and
        # CFIA scrapers, listed in scrapers/_pathogen_vocab.py, named in
        # gap_finder_claude's scope prompt, and — this is the part that
        # bites — OFFERED TO SUBSCRIBERS. tools/alert_vocab.py and
        # tools/apps_script/AftsAlerts.gs both match "moah"/"mosh"/"mineral
        # oil" under "Industrial chemical contaminant", so a subscriber can
        # select the word and be told rows exist for it.
        #
        # Measured 2026-09-30: FSAI alert 2026.59, Dunnes Stores Potato
        # Waffles, 18 Sep 2026 — "elevated levels of mineral oil aromatic
        # hydrocarbons (MOAH)" — reached Recalls and classified as NOTHING,
        # failing test_curator_scope_2026_09_09.
        #
        # " mosh " is SPACE-BOUNDED and the others are not, deliberately.
        # A bare "mosh" substring hits the Mushmoshi enoki brand (a real
        # Listeria recall, Recalls row 1788) and the imoshion powerbank
        # rows in Weekly_Rejected — two false chemical classes on the
        # strength of a brand name. "moah" collides with nothing in the
        # register. Non-English spellings are listed because BVL,
        # RappelConso and NVWA all publish this hazard in their own
        # language and the Reason field keeps the original.
        "mineral oil", "mineral-oil", "moah", " mosh ", "(mosh", "mosh)",
        "mineralöl", "mineraloel", "mineralol",
        "huile minérale", "huile minerale", "huiles minérales",
        "huiles minerales", "minerale olie", "aceite mineral",
        "olio minerale", "oli minerali",
        # AUDIT 2026-09-09 — three groups the register already publishes and
        # this class could not see.
        # 1. Fluorinated contaminants.
        "pfas", "pfoa", "pfos", "perfluoro", "polyfluoroalkyl",
        # 2. Natural chemical toxicants of the food itself, as distinct from
        #    a biotoxin produced by an organism.
        "hydrocyanic", "cyanide", "cyanogenic",
        # ── PAH AND BENZO(a)PYRENE (audit 2026-11-27) ────────────────────
        # The same pattern as mineral oil above, and the second gate to miss
        # the SAME hazard on the SAME morning: tools/alert_vocab.py had no
        # term for it either, so the publish gate held the row and this
        # class would have refused it the moment it published.
        #
        # THE ROW THAT FOUND IT. Mattilsynet, 2026-11-26, Sunkost AS
        # "Sunkost Superfood kakaopulver", Pathogen "PAH and Benzo(a)pyrene
        # exceeding limit", Reason "Product contains Polysykliske aromatiske
        # hydrokarboner (PAH) and benzo(a)pyrene above the limit for cocoa
        # products". Polycyclic aromatic hydrocarbons and benzo(a)pyrene
        # have their own maximum levels in Reg. (EU) 2023/915 and are
        # chemical contaminants in the printed AFTS scope.
        # pipeline/gap_finder/rules.py has carried "pah" and "polycyclic
        # aromatic" since 2026-11-11, so the FINDER saw the hazard and the
        # two publishing gates did not — the gap was between them.
        #
        # " pah " IS SPACE- AND BRACKET-BOUNDED, DELIBERATELY. This class is
        # matched against Reason as well as Pathogen, as a substring, after
        # lower-casing; a bare "pah" would hit any word containing those
        # three letters. The bounded forms are what the regulators actually
        # print: "(PAH)", "PAH and …", "PAH,". The benzo needles are whole
        # compound forms for the same reason — "benzo" alone would hit
        # benzoate and benzoic acid, which are permitted preservatives.
        " pah ", "(pah)", " pah,", " pah/", " pah)", "pah-", "pahs",
        "polycyclic aromatic", "polyzyklische aromatische",
        "polysykliske aromatiske", "hydrocarbures aromatiques polycycliques",
        "idrocarburi policiclici aromatici",
        "benzo(a)pyren", "benzo[a]pyren", "benzoapyren", "benzopyren",
        "benzo(a)pireno", "benzo(a)pyrène",
        # 3. Undeclared pharmaceutical adulteration — IN SCOPE since
        #    2026-05-12 (see pipeline/_pathogen_scope.py) and notifiable to
        #    INFOSAN, but it had no hazard class, so the SUPPLX yohimbine row
        #    classified as nothing. "adulterant"/"adulterated" are the
        #    framing words; the named drugs cover notices that skip them.
        "undeclared drug", "undeclared pharmaceutical",
        "undeclared pharmacological", "adulterant", "adulterated",
        "sildenafil", "tadalafil", "vardenafil", "sibutramine",
        "yohimbine", "phenolphthalein",
        # 2026-09-30: FDA Lipofit (undeclared fluoxetine and DNP) and the Thai
        # FDA furosemide alert classified as nothing.
        "fluoxetine", "furosemide", "dinitrophenol", "2,4-dnp",
        # 2026-10-10: FDA Leader Formulas "Rapture" pre-workout powder
        # (2026-10-07) published with Pathogen "1, 3-Dimethylamylamine
        # (DMAA)" — a stimulant FDA treats as an unlawful supplement
        # ingredient — and classified as nothing, so the curator refused it.
        "dimethylamylamine", "dmaa",
        # 2026-10-01, from the daily global search: RappelConso 23655
        # (Royal Orient bamboo shoots, bisphenol A above the legal limit) and
        # 23592/23594 (hemp oil, delta-9-THC above the acute reference dose)
        # classified as nothing — both are chemical hazards over a limit.
        "bisphenol", "bisphénol", "bisfenol", "bisphenol a",
        "delta-9-thc", "delta-9 thc", "δ9-thc", "Δ9-thc",
        "tetrahydrocannabinol", "tétrahydrocannabinol", "tetraidrocannabinolo",
        # AUDIT 2026-10-30 — food additives over a permitted limit.
        #
        # The printed AFTS scope includes "unapproved additives over a
        # limit", and this class had 101 keywords and not one of them was
        # an additive, a colour or a dye. The cost is the asymmetry the
        # is_in_afts_scope docstring already describes: a recall arriving
        # with its hazard NAMED was refused at the Pending gate, while the
        # same recall arriving with an empty Pathogen was enriched later
        # and published.
        #
        # MEASURED. CAA (JP) 00000036069, エスビーケー・トヤマ
        # "パントテン酸300㎎", 事由 "パントテン酸カルシウムの食品添加物
        # 使用基準違反" — a breach of the food-additive usage standard for
        # calcium pantothenate — was refused by
        # merge_master.validate_pending_row with "pathogen_out_of_scope"
        # because classify_hazard() returned the empty set for both its
        # Pathogen and its Reason.
        #
        # And a row ALREADY PUBLISHED shows the gap was not new:
        # "Chlorpyrifos (pesticide residue) and unauthorized dye E 122"
        # classifies as chemical only through its PESTICIDE half. Its
        # unauthorised-dye half named a hazard this gate could not see.
        #
        # Kept to two-word forms plus specific substances. A bare
        # "additive" would match ordinary ingredient prose, and a bare
        # "colour"/"color" would match the colour of a product in half the
        # register's Reason fields.
        "food additive", "additive usage standard",
        "unauthorised additive", "unauthorized additive",
        "non-permitted additive", "prohibited additive",
        "unauthorised dye", "unauthorized dye",
        "unauthorised colour", "unauthorized color",
        "unauthorised colorant", "unauthorized colorant",
        "non-permitted colour", "non-permitted color",
        "additif non autorisé", "colorant non autorisé",
        "nicht zugelassener zusatzstoff",
        "additivo non autorizzato", "colorante no autorizado",
        "食品添加物使用基準",
        # ── THE NORDIC HALF OF THE SAME CLASS (morning fix 2026-11-29) ──
        #
        # Every additive form above is English, French, German, Italian,
        # Spanish or Japanese. A Nordic regulator writing the same verdict
        # in its own language named a hazard this class could not see —
        # and the generic shape ("an unapproved SUBSTANCE", with no
        # "additive"/"colour" noun anywhere) was missing in EVERY
        # language, English included: "unauthorised additive" is here,
        # "unapproved substance" was not.
        #
        # MEASURED 2026-11-29. Mattilsynet's own notice of 26.11.2026,
        # "11 varianter av Monster Energy i 500 ml bokser tilbakekalles
        # på grunn av innhold av et ulovlig stoff", recalls ELEVEN
        # variants of a mass-market energy drink because the importer's
        # own checks found L-karnitin-L-tartrat, "et stoff som ikke er
        # godkjent for bruk i energidrikker i Norge". classify_hazard()
        # returned the EMPTY SET for both the headline and that sentence,
        # so pipeline/gap_finder/rules.py — which imports this very class
        # — fell through every branch to "unknown: No matching hazard
        # category" and archived the row in Weekly_Rejected WITH
        # MATTILSYNET'S OWN PER-RECALL URL ALREADY ON IT. The register
        # has published the same class from CFIA all along (Cold Grind
        # organic turmeric, "non-permitted colour", 2026-11-12), so this
        # is the 2026-11-23 chlorpyrifos asymmetry exactly: same source,
        # same hazard class, one language over.
        #
        # Two-word forms only, like the additive block above: a bare
        # "ulovlig" would match "ulovlig import" and a bare "stoff" is
        # the ordinary Norwegian word for "substance".
        "ulovlig stoff", "ulovlige stoffer", "ulovligt stof",
        "ikke godkjent", "ikke er godkjent", "ikke godkjent for bruk",
        "ikke godkjent tilsetningsstoff",
        "ulovlig tilsetningsstoff", "forbudte stoffet", "forbudt stoff",
        "otillåtet tillsatsämne", "otillåten tillsats",
        "otillåtet ämne", "icke godkänd tillsats",
        "unapproved substance", "unauthorised substance",
        "unauthorized substance", "not approved for use",
        "not authorised for use", "not authorized for use",
        # ── THE ACTIVE SUBSTANCE ON ITS OWN (morning fix 2026-11-23) ──
        #
        # The note above already spotted half of this: "Chlorpyrifos
        # (pesticide residue) and unauthorized dye E 122" classifies as
        # chemical ONLY through its pesticide half. The other half is that
        # the parenthetical is the whole thread — "pesticide" and "chemical
        # residue" are the only pesticide keywords this class has, and both
        # are words the enrichment adds, not words a regulator writes.
        #
        # MEASURED 2026-11-23. Mattilsynet's own wording for the Hewad
        # Mohmand raisin recall of 18.11.2026 is "Chlorpyrifos exceeding
        # limit". classify_hazard() returned the EMPTY SET for it, so
        # pipeline.agents.curator.check_scope refused a hazard R6 names
        # explicitly, and merge_master.validate_pending_row would have
        # refused the same row at the Pending gate as
        # "pathogen_out_of_scope" — the exact asymmetry the additive note
        # above describes, one hazard class over.
        #
        # Only actives the register ALREADY holds are named, so each one
        # is grounded in a notice rather than guessed: chlorpyrifos x4
        # (incl. the Norwegian "klorpirifos"), acetamiprid x2, procymidone,
        # tolfenpyrad. Held by
        # tests/test_a_named_pesticide_is_reachable.py.
        "chlorpyrifos", "chlorpyriphos", "klorpirifos",
        "acetamiprid", "procymidone", "tolfenpyrad",
        # 2026-12-20: lebensmittelwarnung.de SCHANI chilli powder.
        "clothianidin", "thiamethoxam", "insecticide", "insektizid",
        # ── AN UNAPPROVED NOVEL FOOD (morning fix 2026-12-09) ────────────
        #
        # The block above covers an unapproved ADDITIVE and the generic
        # "unapproved substance". A NOVEL FOOD is neither word: it is a
        # substance that may not be placed on the EU market at all until
        # EFSA has assessed it (Regulation (EU) 2015/2283), so a regulator
        # recalling one writes "novel food", never "additive".
        #
        # MEASURED 2026-12-09. Ruokavirasto's own notice of 03.12.2026,
        # "Hyväksymätöntä uuselintarviketta ravintolisissä", recalls all
        # batches of THERA Nordic Oy's Rezcue and Healia supplements
        # because they contain sinkkikarnosiini (zinc carnosine), an
        # unapproved novel food whose safety as a food has not been
        # assessed. classify_hazard() returned the EMPTY SET for the
        # headline and for that sentence, in Finnish and in English alike
        # — the same shape as the 2026-11-29 L-carnitine note one block
        # up, one hazard class over.
        #
        # Two-word forms only, as everywhere else in this class: a bare
        # "novel" is an ordinary adjective and a bare "uusi" is the
        # Finnish word for "new".
        "novel food", "novel-food", "unapproved novel food",
        "unauthorised novel food", "unauthorized novel food",
        "uuselintarvike", "uuselintarviketta", "uuselintarvikkeita",
        "hyvaksymaton uuselintarvike", "hyväksymätön uuselintarvike",
        "nouvel aliment", "neuartiges lebensmittel",
        "nuovo alimento", "nuevo alimento",
        "ny mat", "nymat",
        # ── A COLORING AGENT THE LABEL DOES NOT STATE (morning fix
        #    2026-12-09) ────────────────────────────────────────────────
        #
        # The additive block above reaches a colour only through the word
        # "unauthorised"/"non-permitted". A regulator that names the
        # substance without that adjective — "表示にない着色料の検出", a
        # coloring agent not on the label — reached THIS class not at all,
        # and the only class it did reach was "allergen", through the
        # generic needle "not declared on the label". An undeclared
        # colorant is not an allergen, and allergen-only is out of AFTS
        # scope, so the hazard was classified into the one category that
        # removes the row.
        #
        # MEASURED 2026-12-09. CAA (JP) rcl=00000036262, DOCE MANIA
        # "清涼飲料 XAROPE DE GROSELHA", 回収理由 "清涼飲料水製造業の許可が
        # ないにも関わらずシロップを作成して販売、表示にない着色料の検出、
        # 原料原産地名欠落": the row was refused at the publish gate as
        # "Pathogen 'Uninspected product (hazard not assessed)' contradicts
        # Reason (['uninspected'] vs ['allergen'])" — the contradiction was
        # the classifier's, not the notice's. The register has published
        # this hazard since 2026-11-12 ("non-permitted colour", CFIA) and
        # holds "Chlorpyrifos (pesticide residue) and unauthorized dye
        # E 122", so it is the 2026-11-23 chlorpyrifos asymmetry again:
        # the parenthetical substance is the whole thread.
        #
        # TWO-WORD FORMS ONLY, and the one-word needle is a Japanese
        # compound. tests/test_an_additive_over_a_limit_is_in_scope.py
        # ::test_a_bare_additive_word_is_not_a_token forbids a bare
        # "colorant", "colour", "color" or "dye" here, and it is right to:
        # an ingredient statement naming a colorant is not a recall, and
        # half the register's Reason column describes the colour of a
        # product. The first attempt at this block carried bare "colorant",
        # "colourant" and "farbstoff" and that test caught all three.
        # Only words a notice actually printed: the CAA's own "着色料" and
        # the English forms the register's existing colour rows use.
        "coloring agent", "colouring agent",
        "color additive", "colour additive",
        "着色料",
    ),
    "mycotoxin": (
        "aflatoxin", "ochratoxin", "patulin", "fumonisin",
        "deoxynivalenol", " don ", "zearalenone", "mycotoxin", "alternaria",
        # AUDIT 2026-09-09. scrapers/_models.py tiers "T-2 / HT-2 toxin",
        # "Citrinin" and "Ergot alkaloids" as mycotoxins and the register
        # publishes eleven T-2/HT-2 rows, but this class named none of them.
        "t-2 toxin", "ht-2", "t-2 /", "t-2/", "citrinin", "ergot alkaloid",
    ),
    "fermentation": (
        "unintended fermentation", "yeast contamination", "wild yeast",
        "spoilage", "alcohol formation", "co2 formation", "fermenting",
    ),
    # ── PEST / VERMIN (added 2026-09-09) ─────────────────────────────────
    # The AFTS scope statement printed on every daily brief and every weekly
    # report has named pest contamination since 2026-07-29 — "Pathogens +
    # biotoxins + mycotoxins + foreign material + PEST + chemical hazards
    # only" — and the curator's own HazardGroup vocabulary offers "pest" as
    # a value it may write. There was no pest hazard class. Two published
    # rows ("Rodent contamination (physical/microbial hazard)", "Mouse
    # contamination (physical/biological hazard)") therefore classified as
    # nothing at all, which is what makes the curator refuse to correct
    # them.
    #
    # QUALIFIED FORMS ONLY, for the same reason the physical class uses
    # them. A bare "insect" is a substring of "insecticide" and would file
    # every pesticide recall as a pest infestation; a bare "rat" matches
    # "ratio" and "concentrate". Each entry below carries its own context.
    "pest": (
        "rodent", "vermin", "infestation", "insect infestation",
        "insect contamination", "insect fragment", "insect part",
        "mouse contamination", "mice contamination", "rat contamination",
        "rat droppings", "rodent droppings", "mouse droppings",
        "droppings", "excrement", "gnaw", "weevil", "maggot", "larvae",
        "nuisible", "nuisibles",              # RappelConso
        "schaedling", "schädling",            # BVL / BLV
        "infestazione",                       # Ministero della Salute
        "plaga", "plagas",                    # AESAN
        # 2026-12-27: Al Momtaz sweets (Ministero della Salute, 18.12.2026,
        # "escrementi di topo") were filed by gap_finder/it as an ALLERGEN
        # recall — the same notice also named undeclared allergens, and no
        # pest word here was Italian for droppings. Droppings and rodents
        # in the four languages the gap fleet reads most, qualified forms.
        "escrementi", "escrementi di topo", "escrementi di roditori",
        "feci di topo", "roditori",           # Italian
        "mäusekot", "mausekot", "rattenkot", "nagetier", "nagetiere",
        "nagerkot",                           # German
        "déjections", "dejections", "crottes de souris", "rongeur",
        "rongeurs",                           # French
        "excrementos de roedor", "excrementos de roedores", "roedor",
        "roedores",                           # Spanish
    ),
    "biotoxin": (
        "saxitoxin", "tetrodotoxin", "marine biotoxin", "ciguatoxin",
        "domoic acid", "okadaic acid", "azaspiracid", "palytoxin",
        "paralytic shellfish", "amnesic shellfish", "diarrhetic shellfish",
        "psp toxin", "asp toxin", "dsp toxin",
        # AUDIT 2026-09-09 — published rows this class could not see:
        # "Mushroom toxins (Amanita-class)", "Amanita muscaria toxin
        # (muscimol)", "Phytoplankton biotoxins", "Lipophilic biotoxins
        # (DSP)". A toxin made by a fungus or an alga is a biotoxin whether
        # or not the notice names the specific molecule.
        "amanita", "muscimol", "mushroom toxin", "phytoplankton",
        "lipophilic biotoxin", "shellfish toxin",
        # AUDIT 2026-09-26 — a GIS (PL) row named "Pyrrolizidine alkaloids"
        # (plant-produced toxins, e.g. in herbal teas) had no hazard class at
        # all and the curator refused to touch it, same failure shape as the
        # Amanita/mushroom-toxin gap above.
        "pyrrolizidine",
        # AUDIT 2026-09-29 — and the very next plant alkaloid did it again.
        # RappelConso fiche 23624, published 2026-09-25: TOP LEGUMES SAS,
        # "Epinards vrac bio" lots 264.1/266.3, Pathogen "Tropane alkaloids",
        # Reason "Présence d'alcaloïdes tropaniques (datura)", Tier 1. The row
        # is IN Recalls and the curator refuses its hazard, exactly as it
        # refused pyrrolizidine three days earlier —
        # tests/test_curator_scope_2026_09_09.py names it.
        #
        # Datura contamination of leaf crops is a recurring EU hazard, not a
        # one-off, so the class carries the molecule names as well as the
        # framing term: a notice may say "atropine and scopolamine" and never
        # print the word "alkaloid". Filed as biotoxin on the precedent set
        # one line above — a toxin a PLANT makes, like one a fungus or an alga
        # makes.
        "tropane", "tropanique",               # EN / RappelConso FR
        "tropanalkaloid", "tropan-alkaloid",   # BVL / BLV DE
        "tropanici", "tropanicos",             # Salute IT / AESAN ES-PT
        "datura", "stramonium", "jimsonweed",
        "atropine", "scopolamine", "hyoscyamine",
        # Opium alkaloids in poppy seed (2026-10-11: Mattilsynet, Sbselite
        # blue poppy seeds, morphine and codeine above the limit, archived as
        # an "allergen" because nothing here knew the words).
        "opium alkaloid", "morphine", "codeine", "thebaine", "noscapine",
        "opiumsalkaloid", "morfin", "kodein",
        # Plant cardiac glycosides (2026-09-30: FDA Niwali tejocote, "products
        # contain yellow oleander (Thevetia peruviana)", classified as nothing).
        "oleander", "thevetia", "cardiac glycoside",
        # 2026-11-22: RappelConso fiche 24142, Côté marché red potatoes
        # (lot 26128774, Lidl), "Présence excessive de glycoalcaloïdes
        # (substances naturelles de la pomme de terre)" — the same lot was
        # recalled in Germany via Kaufland the same day. Refused at the
        # Pending gate as pathogen_out_of_scope: the fourth plant toxin in
        # a row (after pyrrolizidine, tropane, opium alkaloids) that this
        # class could not see. tools/alert_vocab.py has carried "solanine"
        # under "Mushroom / plant toxins" since it was written.
        "glycoalkaloid", "glycoalcaloïde", "glycoalcaloide",   # EN / FR
        "glykoalkaloid",                                         # DE
        "glicoalcaloid", "glicoalcaloidi",                       # ES-PT / IT
        "solanine", "solanin", "chaconine",
        # 2026-12-17: AESAN 2026_90 (ES2026/747), Abrus precatorius seeds in
        # duck pâté — abrin, a plant toxin, the sixth this class could not see.
        "abrus", "abrin", "abrina", "rosary pea", "jequirity",
    ),
    # DELIBERATELY FRAMING-TOKEN ONLY. Bare food names ("milk", "nut",
    # "fish") must NOT appear here: RASFF Reason text routinely carries
    # "category: milk and milk products" on genuine Listeria and STEC
    # notifications, and a bare "milk" token would classify those as
    # allergen and manufacture a false mismatch on correct rows. Every
    # real allergen recall states the framing explicitly.
    "allergen": (
        "undeclared allergen", "undeclared allergens",
        "undeclared ingredient", "undeclared ingredients",
        "undeclared milk", "undeclared egg", "undeclared peanut",
        "undeclared soy", "undeclared gluten", "undeclared wheat",
        "undeclared sesame", "undeclared mustard", "undeclared sulphite",
        "undeclared sulfite", "undeclared nut", "undeclared fish",
        "undeclared shellfish", "undeclared celery", "undeclared lupin",
        "allergen not declared", "allergen labelling", "allergen labeling",
        "not declared on the label", "missing allergen",
        "incorrect allergen", "allergen mislabel",
        "misbranding", "misbranded", "mislabelled", "mislabeled",
        "mislabelling", "mislabeling", "incorrect label", "wrong label",
        "label error", "labelling error", "labeling error",
        # non-English regulators
        "allergene non declare", "allergène non déclaré",
        "allergene non dichiarato", "alergeno no declarado",
        "alérgeno no declarado", "nicht deklariertes allergen",
        "niet-gedeclareerd allergeen", "niet gedeclareerd allergeen",
        "allergeen niet vermeld",
    ),
    # MOULD IS ITS OWN HAZARD CLASS, AND IT IS IN SCOPE (2026-09-07).
    #
    # It used to be the "spoilage" class, which is what made a mould recall
    # read as a quality defect and get archived — FSANZ Mt Ossa spring water,
    # FSANZ Summer Snow apple juice, RappelConso Racines ginger drink and
    # EFET's Oikogeneia Christodoulou juices were all rejected that way.
    # Operator decision: mould growth in a food is a microbiological
    # contamination, so it classifies as "mould" and passes the scope test
    # below on its own. Only explicit mould vocabulary — a bare "microbial
    # contamination" must stay unclassifiable so the guard keeps failing safe
    # on vague text.
    "mould": (
        # BOTH spellings bare (fix 2026-09-08): the class listed "mould" on
        # its own but only "mold contamination" / "visible mold" / "moldy"
        # for the US spelling — and the US spelling is what the register
        # actually stores, because merge_master americanizes Pathogen at
        # write time. A row with Pathogen exactly "Mold" therefore had NO
        # hazard class and failed the scope test the mould rule was written
        # to let it pass.
        "mould", "moulds", "mold", "molds",
        "mould contamination", "mold contamination",
        "moisissure", "muffa", "moho", "schimmel", "mögel",
        "visible mould", "visible mold", "mouldy", "moldy",
        "ευρωτίασ", "μούχλα", "fungal growth", "fungal contamination",
        # VISIBLE YEAST GROWTH ON THE FOOD — operator ruling 2026-12-28:
        # CAA 00000036368 (Saga-n kimchi, "酵母による白い斑点", white spots
        # of yeast) is in scope, as visible mould is. Qualified forms only:
        # "yeast contamination" stays under "fermentation" (a fizzing or
        # re-fermenting drink is a quality defect), and a bare "yeast"
        # would match every bread and beer notice.
        "yeast growth", "visible yeast", "yeast colonies", "yeast spots",
        "white spots of yeast",
    ),
    # UNINSPECTED PRODUCT — in scope from 2026-09-25 (operator decision; see
    # scrapers/_pathogen_vocab.py and pipeline/merge_master._POLICY_REVERSALS).
    #
    # This class has to exist HERE, and not only in the collection
    # vocabulary, because of rule 8 below: a row is refused when
    # allergen/labelling is the ONLY class it resolves to. FSIS's own hazard
    # sentence on every one of these notices reads "may contain undeclared
    # allergens, harmful bacteria, or other contaminants" — so the Reason
    # classifies as {"allergen"}, and without a class of its own the row was
    # refused as allergen-only. That happened on the first build of FSIS
    # PHA-03252026-01 (Blackwing Meats): tests/test_publish_gate.py and
    # tests/test_auxico_regression.py both caught it, correctly.
    #
    # Quoting the regulator's hazard sentence is not optional — dropping the
    # word "allergens" to get past a gate would be editing the source to
    # suit the tool. The gate needed to learn the class instead.
    #
    # Deliberately narrow: only wording that states product was not
    # inspected or bore a false mark. A bare "inspection" must never be here
    # — "FSIS routine import re-inspection sampling" appears in the Prime
    # Line Listeria row, and "insanitary conditions found during inspection"
    # is a real phrase on genuine pathogen notices.
    "uninspected": (
        "uninspected", "without the benefit of inspection",
        "without the benefit of federal inspection",
        "without benefit of inspection", "produced without inspection",
        "not produced under inspection", "false inspection mark",
        "false mark of inspection", "false usda mark",
        "lack of federal inspection", "without federal inspection",
        "hazard not assessed",
        # Import violations, ruled in 2026-09-30 ("in scope, as uninspected").
        # QUALIFIED forms only: a bare "import re-inspection" matches the
        # Prime Line LISTERIA row ("confirmed by FSIS routine import
        # re-inspection sampling") and would give a pathogen recall an
        # uninspected class — tests/test_nrte_is_not_ready_to_eat.py.
        "without the benefit of import reinspection",
        "without the benefit of import re-inspection",
        "not presented for import reinspection",
        "not presented for import re-inspection",
        "ineligible for importation", "ineligible import",
        "not eligible to export",
        # Cold-chain failure, ruled in 2026-10-18 (operator: FSIS Kayem Foods,
        # Class I, "possible temperature abuse" of ready-to-eat meat and
        # poultry). Like uninspected product it names a CONDITION under which
        # a hazard may have grown, not a measured hazard. Qualified forms
        # only: a bare "temperature" appears in storage advice on every notice.
        "temperature abuse", "cold-chain deviation", "cold chain deviation",
        "cold-chain failure", "cold chain failure",
        # ── PROCESS DEVIATION, ruled in by measurement 2026-12-08 ──────
        #
        # A thermal process that was not validated or not delivered is
        # the same kind of thing as uninspected product and a cold-chain
        # failure: a CONDITION under which a hazard may have grown, named
        # without a measured organism. The register has published it
        # twice — CFS (HK) 2026-03-09, UCC Ueshima Coffee, Pathogen
        # "Inadequate sterilization (microbiological hazard)", and FDA
        # 2026-02-25, Saputo USA cottage cheese, "Possible incomplete
        # pasteurization (process deviation)" — and tools/alert_vocab.py
        # has offered subscribers the alert term "Process deviation
        # (sterilisation / pasteurisation)" since it was written.
        #
        # classify_hazard() returned the EMPTY SET for both of those
        # Pathogen values, so _pathogen_scope.is_in_afts_scope() was
        # False and merge_master.validate_pending_row refused the row:
        #
        #   Pending gate REJECT: pathogen_out_of_scope: 'Inadequate
        #   sterilization (microbiological hazard)'
        #
        # measured on the two RappelConso fiches of 07/12/2026 queued
        # this morning (24291, 24292, Le Fumoir de la Guib', "Absence
        # validation de bareme" on 750 g canned products with 2028/2029
        # use-by dates). A subscriber could subscribe to a hazard class
        # the Pending gate would not let into the register, and the only
        # reason the register holds any such row is that the earlier ones
        # arrived with a Tier-1 organism in Pathogen as well.
        #
        # DELIBERATELY NARROW, and measured over all 2,890 live rows of
        # Recalls + Pending + Weekly_Review: these words change the
        # classification of exactly the two rows named above (both
        # fields gain the class, so no contradiction) and nothing else.
        # "sterilisation schedule was not validated" IS NOT HERE, and
        # must not be added: four published Clostridium botulinum rows of
        # 2026-06-04 carry that sentence as their Reason, their Pathogen
        # classifies "biological", and the phrase would have given their
        # Reason "uninspected" alone — four fresh rule-7 contradictions
        # ("Pathogen contradicts Reason") on correct published rows.
        # A bare "sterilisation" or "pasteurised" is likewise excluded:
        # both appear on ordinary notices ("unpasteurised milk cheese").
        "inadequate sterilization", "inadequate sterilisation",
        "insufficient sterilization", "insufficient sterilisation",
        "incomplete sterilization", "incomplete sterilisation",
        "unvalidated sterilization", "unvalidated sterilisation",
        "inadequate pasteurization", "inadequate pasteurisation",
        "incomplete pasteurization", "incomplete pasteurisation",
        "fully pasteurized", "fully pasteurised",
        "process deviation", "commercial sterility",
        # LOSS OF COMMERCIAL STERILITY — operator ruling 2026-12-28 ("it's
        # aseptic spoilage; if food, yes"): Abbott's 52 lots of Ensure,
        # Glucerna, Osmolite, Vital, Nepro and others in 8 fl oz cartons,
        # recalled "due to the potential of spoilage" (FDA, 2026-12-26),
        # named no organism and were rejected as "Pathogen not in scope".
        # Spoilage of a shelf-stable aseptic or retorted food means it is no
        # longer commercially sterile — the process or the package failed.
        # Only sterility wording: plain "spoilage" stays under
        # "fermentation", so a stale or off-taste product is still quality.
        "commercially sterile", "loss of sterility", "sterility failure",
        "non-sterile", "not sterile", "aseptic spoilage",
        "aseptically packaged",
        "insufficient heat treatment", "inadequate heat treatment",
        "insufficient thermal process", "inadequate thermal process",
        # The French forms the source of both new rows prints.
        "absence validation de barème",
        "absence de validation de barème",
        "validation de barème", "barème non validé",
        "barème de stérilisation",
        "stérilisation insuffisante", "pasteurisation insuffisante",
        "traitement thermique insuffisant",
        # ── THE WORD ORDER THE REGULATOR ACTUALLY PRINTS (2026-12-29) ──
        #
        # Measured this morning, and it is the worst kind of gap: the
        # hazard statement of SIX ALREADY-PUBLISHED ROWS classified as
        # nothing. RappelConso fiches 24489-24494 (L'Autrefois, 24/12/2026,
        # Clostridium botulinum) carry Reason "Insufficient validation of
        # the heat treatment (sterilization) for the stated shelf life",
        # from Motif "Validation insuffisante du traitement thermique
        # (stérilisation) au regard de la durée de conservation indiquée."
        # classify_hazard() returned set() for both the French and the
        # English: the list had "stérilisation insuffisante" and
        # "unvalidated sterilization", and the regulator writes the two
        # words the other way round with four words in between. Those six
        # rows publish only because their Pathogen names the organism.
        #
        # WHAT IT COST. RappelConso published FOUR MORE recalls of this
        # class on 28/12/2026 — MAISON GINISTY fiches 24515 (FRITON DE
        # CANARD), 24516 (PATE DE FOIE CAMPAGNARD), 24517 (FRITON DE PORC)
        # and 24518 (PATE DE TETE), all verrines, all lots with a
        # best-before to 31/12/2030 — whose Motif is the ABBREVIATED form,
        # "VS insuffisante" (valeur stérilisatrice insuffisante), and whose
        # risk field names only a manufacturing/seal/packaging defect. No
        # list in this repo spoke either string, so a shelf-stable meat
        # product with a short sterilizing value read as packaging, which
        # is out of scope, and all four were missed.
        #
        # "VS insuffisante" is matched as the whole phrase, never the bare
        # token "vs". pipeline/gap_finder/rules.py takes its UNINSPECTED
        # set straight from this dict, so one edit covers both gates.
        "validation insuffisante du traitement thermique",
        "insufficient validation of the heat treatment",
        "insufficient validation of the thermal process",
        "vs insuffisante", "v.s. insuffisante",
        "valeur stérilisatrice insuffisante",
        "valeur sterilisatrice insuffisante",
        "valeurs stérilisatrices insuffisantes",
        "valeurs sterilisatrices insuffisantes",
        "insufficient sterilizing value", "insufficient sterilising value",
        "sterilizing value", "sterilising value",
    ),
}

# FALSE FRIEND. "moulded / demoulded / moulding" mean SHAPED IN A MOULD —
# the charcuterie sense the register carries in "Pork-head brawn (parsleyed)
# — both moulded and demoulded variants". Only Pathogen and Reason are ever
# classified, never Product, so today the words cannot reach the matcher;
# they are stripped anyway, because the keywords above match as substrings
# and a Reason that describes how a terrine was formed must not acquire a
# fungal hazard class.
_SHAPED_MOULD_RE = re.compile(r"\b(?:de)?mou?ld(?:ed|ing)\b")

# SECOND FALSE FRIEND, 2026-10-22, created by adding "bromide" above.
# "hydrobromide" is the salt form of a long list of drugs — dextromethorphan
# hydrobromide, scopolamine hydrobromide — and it CONTAINS "bromide", so a
# pharmaceutical recall would acquire a chemical-contaminant hazard class and
# reach the contradiction rule and the curator's scope test with it. Stripped
# first, the same way and for the same reason as the shaped-mould words above.
# A genuine bromide finding never spells it that way: the regulators print
# "Bromidgehalt", "bromide ion", "bromuro".
_HYDROBROMIDE_RE = re.compile(r"\bhydro-?bromid(?:e|es|um)?\b")


def classify_hazard(text: str) -> Set[str]:
    """Return the set of hazard classes whose keywords appear in `text`."""
    if not text:
        return set()
    s = _HYDROBROMIDE_RE.sub(" ", text.lower())
    s = " " + _SHAPED_MOULD_RE.sub(" ", s) + " "
    classes = set()
    for cls, kws in HAZARD_CLASS_KEYWORDS.items():
        for kw in kws:
            if kw in s:
                classes.add(cls)
                break
    return classes


# Bare allergen names, matched against the WHOLE Pathogen field only.
# These can never join HAZARD_CLASS_KEYWORDS: as substrings they would match
# RASFF's "category: milk and milk products" on genuine Listeria rows and
# manufacture a false hazard class. As a whole-field equality test on Pathogen
# they are unambiguous — nothing else writes "Peanut" into a pathogen column.
_BARE_ALLERGEN_PATHOGENS = frozenset({
    "peanut", "peanuts", "tree nut", "tree nuts", "nut", "nuts",
    "milk", "cow's milk", "cows milk", "dairy", "lactose",
    "egg", "eggs", "gluten", "wheat", "barley", "rye", "oats",
    "soy", "soya", "soybean", "sesame", "sesame seed",
    "mustard", "celery", "lupin", "molluscs", "crustaceans",
    "shellfish", "fish", "sulfite", "sulfites", "sulphite", "sulphites",
    # PENDING AUDIT 2026-08-07. The AFTS scope excludes "allergen-only,
    # labeling, quality issues" — but this set only knew ALLERGENS, so two
    # Pending rows passed every deterministic check with zero blockers:
    #   Capri-Sun Orange   Pathogen "Undeclared sugar"  — a labelling defect
    #   Yopokki cups       Pathogen "Spoilage"          — a quality defect
    # Neither is a hazard this database covers. Both had already been
    # rejected once by claude-check and had found their way back to Pending.
    # "mould"/"mold" REMOVED 2026-09-07: a Pathogen field of exactly
    # "Mould" is now a hazard in its own right, not a quality term.
    "undeclared sugar", "sugar", "spoilage",
    "off-odour", "off odour", "off-odor", "off odor",
    "quality", "quality defect", "labelling", "labeling",
    "mislabelling", "mislabeling", "undeclared ingredient",
})


def _is_bare_allergen(pathogen: str) -> bool:
    """True when the whole Pathogen field is just an allergen's name.

    Tolerates a trailing qualifier in brackets — 'Sulfites (undeclared)' and
    'Peanut (undeclared)' are the shapes seen in production.
    """
    p = str(pathogen or "").strip().lower()
    p = re.sub(r"\s*\((?:un)?declared\)\s*$", "", p)
    p = re.sub(r"^(?:un)?declared\s+", "", p).strip(" .")
    return p in _BARE_ALLERGEN_PATHOGENS


#: Hazard classes that are ONE family in the AFTS scope and must not be
#: read as contradicting each other.
#:
#: WHAT THIS CAUGHT (morning-fix 2026-10-06)
#: -----------------------------------------
#: The Japanese CAA notice for Kinokuniya miso peanuts (rcl 35916,
#: published 2026/10/05) gives its 回収理由 as 「虫（ノシメマダラメイガ）の混入」
#: — contamination with an insect. Queued as
#:
#:     Pathogen  "Foreign material (pest)"
#:     Reason    "Insect contamination: the Indian meal moth was found …"
#:
#: and refused by rule 7 as "Pathogen 'Foreign material (pest)' contradicts
#: Reason (['physical'] vs ['pest'])". Both fields say the same thing. The
#: Pathogen classifies 'physical' on "foreign material" and the Reason
#: classifies 'pest' on "insect", the two sets share nothing, and the rule
#: fired.
#:
#: 'physical' and 'pest' are not two hazards here. Rule 8's own scope line,
#: twenty lines below, prints the AFTS scope as "… foreign material + pest
#: + chemical hazards only" — one scope, listed together — and
#: "Foreign material (pest)" is the register's EXISTING published label for
#: this hazard, already carried by two FDA rows. Those two passed only
#: because their Reasons happen to contain the words "foreign objects"
#: alongside "pest", so they classified 'physical' on both sides. A row
#: whose source page says only "insect" could never pass, which means the
#: rule was refusing rows for the wording of the regulator's notice.
#:
#: Narrow on purpose. This pairs ONLY physical and pest. biological vs
#: allergen, biological vs physical and chemical vs allergen — the
#: mismatches rule 7 was written for, including the invented Listeria of
#: 2026-08-02 — are untouched.
_ONE_FAMILY = (frozenset({"physical", "pest"}),)


def pathogen_reason_class_mismatch(pathogen: str, reason: str) -> bool:
    """True if Pathogen and Reason describe DIFFERENT hazard classes.

    Conservative by construction: returns False whenever EITHER field is
    unclassifiable, False whenever the classes overlap at all, and False
    when the two sit in one `_ONE_FAMILY` group. It only fires when both
    fields classify cleanly and share nothing — e.g. biological vs
    allergen, biological vs physical.
    """
    p_cls = classify_hazard(pathogen)
    r_cls = classify_hazard(reason)
    if not p_cls or not r_cls:
        return False
    if p_cls & r_cls:
        return False
    for family in _ONE_FAMILY:
        if p_cls <= family and r_cls <= family:
            return False
    return True



# ---------------------------------------------------------------------------
# A SEARCH RESULTS PAGE IS NOT A RECALL NOTICE (audit 2026-08-13)
# ---------------------------------------------------------------------------
# Three rows were sitting in Pending, all passing every rule, all citing a
# query string instead of a notice:
#     fsis.usda.gov/recalls-alerts?search=015-2026
#     fsis.usda.gov/recalls-alerts?search=PHA-07302026-01
#     fda.gov/safety/recalls-market-withdrawals-safety-alerts
#         ?search_api_fulltext=H-1180-2026
#
# Rule 6 already refuses regulator LANDING pages, but it tests the path and
# these have a legitimate-looking path — the defect is entirely in the query
# string. A search URL is worse than a landing page: it looks specific, it
# even contains the recall number, and it renders a live result today. It
# stops resolving the moment the regulator re-indexes, and it is not the
# document that was published.
_SEARCH_QUERY_URL = re.compile(
    r"[?&](search|search_api_fulltext|q|query|keywords?|s)=", re.I)

# EXCEPTION: a query that PINS ONE RECORD is not a search (audit 2026-09-18).
#
# Eight Tier-1 rows cite
#     .../recalls-market-withdrawals-safety-alerts?search_api_fulltext=H-1181-2026
# and the rule above is right about them: that is a keyword search across a
# listing, and it shows whatever the site indexes today.
#
# But those eight are openFDA ENFORCEMENT REPORT rows (recall_number
# H-xxxx-2026, ev_id). FDA publishes no press release for an enforcement
# report — the record exists only in the enforcement database — so there is
# no slug to point at. The nearest thing to "the document that was
# published" is the record itself:
#
#     https://api.fda.gov/food/enforcement.json?search=recall_number:"H-1181-2026"
#
# That resolves exactly one record, by its permanent identifier, and keeps
# resolving after any re-index. It is a citation, not a search: the thing
# the rule exists to forbid is a query whose answer can change, and this
# one's cannot.
#
# Deliberately narrow. It matches only api.fda.gov/food/enforcement.json
# with a quoted exact recall_number, so a bare ?search=listeria on the same
# host is still refused.
_PINNED_RECORD_URL = re.compile(
    r"^https://api\.fda\.gov/food/enforcement\.json"
    r"\?search=recall_number:%22[A-Z]-\d{4}-\d{4}%22$"
    r"|^https://api\.fda\.gov/food/enforcement\.json"
    r'\?search=recall_number:"[A-Z]-\d{4}-\d{4}"$',
    re.I)


# ---------------------------------------------------------------------------
# COMPANY MUST BE A COMPANY, NOT THE NOTICE HEADLINE (audit 2026-08-13)
# ---------------------------------------------------------------------------
# Eleven Pending rows carried a scraped page title in Company:
#     'Terugroeping van Laerco BV'                     (FAVV, Dutch)
#     'Alerta por presencia de Salmonella...'          (AESAN, Spanish)
#     'rappel de fromages Cheddar blancs de marque...' (CFIA, French)
#     'Investigation Update: Salmonella...'            (CDC)
#     'Where People Got Sick: Salmonella...'           (CDC)
#     'Agencia Española de Seguridad Alimentaria...'   (AESAN — the AGENCY)
#     'Divya brand Cumin Powder recalled due to...'    (CFIA)
#
# This is the FSAI shape from 2026-08-09 in new clothes: the scraper takes the
# longest/first heading on the page and writes it into a name field.
#
# The operator rule is "everything in English except brand / product name" —
# Company IS allowed to be a foreign NAME. So this must not fire on
# 'Laiterie de Coaticook Limitée' or 'Wälchli'. It fires on SENTENCES: a
# value that opens with a recall/alert verb-phrase in any of the languages
# this pipeline ingests, or that contains a recall predicate.
_HEADLINE_COMPANY_START = re.compile(
    r"^\s*("
    r"terugroeping|terugroepen|rappel\s+(de|des|du|d')|retiro\s+de|"
    r"richiamo|r[uü]ckruf|ανάκληση|anakl[ie]si|"
    r"alerta|alerte|alert\b|aviso|avis\s+de\s+rappel|"
    r"recall\s+of|recall\s+for|recalls?\s+of|"
    r"investigation\s+update|outbreak\s+(of|investigation)|"
    r"where\s+people\s+got\s+sick|multistate\b|"
    r"agencia\s+espa|agence\s+|food\s+standards\s+agency|"
    r"rasff\s+window"
    r")", re.I)
_HEADLINE_COMPANY_BODY = re.compile(
    r"(recalled\s+due\s+to|recalls?\s+due\s+to|due\s+to\s+possible|"
    r"en\s+raison\s+de|por\s+presencia\s+de|wegen\s+m[oö]glicher|"
    r"a\s+cause\s+de|vanwege)", re.I)


# A Product that OPENS with a causal connector is a fragment of the notice
# headline, not a product. Found 2026-08-13 in a gate-passing Pending row:
#     Company  'Coaticook brand White Cheddar cheeses'
#     Product  'due to Listeria monocytogenes'
#     Reason   'Listeria monocytogenes — outbreak'
# The CFIA headline reads "Coaticook brand White Cheddar cheeses recalled due
# to Listeria monocytogenes"; the scraper split it across three fields and
# every one of them passed. Deliberately anchored to the START — a real
# product name never begins "due to".
_FRAGMENT_PRODUCT = re.compile(
    r"^\s*(due\s+to|because\s+of|owing\s+to|en\s+raison\s+de|"
    r"por\s+presencia\s+de|wegen|a\s+causa\s+de)\b", re.I)


def looks_like_a_fragment(product: str) -> bool:
    """True when Product opens with a causal connector — a split headline."""
    return bool(_FRAGMENT_PRODUCT.match(str(product or "")))


def looks_like_a_headline(company: str) -> bool:
    """True when Company holds a notice title/sentence rather than a name."""
    c = str(company or "").strip()
    if not c:
        return False
    return bool(_HEADLINE_COMPANY_START.search(c)
                or _HEADLINE_COMPANY_BODY.search(c))


from datetime import date as _date  # rule 6c


def host_matches_domain(host: str, domain: str) -> bool:
    """True when `host` IS `domain` or a genuine subdomain of it.

    THE ONE CANONICAL HOST TEST. Added 2026-09-27 to replace a three-way
    disjunction of: equality, a suffix test, and — the defect — a bare
    SUBSTRING containment test. The first two are
    correct; the third accepted any host that merely contained the domain
    anywhere, so an FDA-labelled row citing

        https://fda.gov.evil.example/recall/123

    passed the gate that exists to prove the regulator published the
    notice. `"fda.gov" in "fda.gov.evil.example"` is True, and a
    lookalike host is exactly what an authority-URL rule is for.

    Both sides are normalised: lowercased, port stripped, trailing dot
    stripped, and a leading "www." removed, because the allow-list mixes
    "fda.gov" with "www.fsis.usda.gov" and a host should match either
    spelling of its own domain. Nothing else is tolerated — in
    particular, a domain appearing as a PREFIX of a longer registrable
    name never matches.

    The same defect, in the same shape, was fixed in
    review/url_validator._is_tolerated_host on 2026-09-26; that one
    compared hostnames exactly where it should have matched suffixes,
    this one matched substrings where it should have matched suffixes.
    Both are now suffix tests, and both refuse the lookalike.
    """
    def _norm(x: str) -> str:
        x = (x or "").strip().lower().rstrip(".")
        x = x.split("://")[-1].split("/")[0].split(":")[0]
        return x[4:] if x.startswith("www.") else x

    h, d = _norm(host), _norm(domain)
    if not h or not d:
        return False
    return h == d or h.endswith("." + d)

# ─────────────────────────────────────────────────────────────────────────────
# NON-FOOD DOSAGE FORMS AND COMPOUNDING PHARMACIES (rule 10, 2026-10-04)
# ─────────────────────────────────────────────────────────────────────────────
#
# A food is eaten or drunk. These dosage forms are not, so a recall whose
# PRODUCT is one of them is not a food recall however the regulator filed it.
# Matched word-anchored on Product only — never on Reason or Notes, where
# "injection site" or "infusion" can appear in a legitimate food notice, and
# never on a substring, so "infusion" the herbal tea is safe because the
# pattern requires the dosage-form sense to be the product's own noun.
_NON_FOOD_DOSAGE_FORMS = (
    "injection", "injections", "injectable", "injectables",
    "intravenous", "iv bag", "iv bags", "infusion bag", "infusion bags",
    "ampoule", "ampoules", "ampule", "ampules", "vial", "vials",
    "prefilled syringe", "pre-filled syringe", "syringe", "syringes",
    "suppository", "suppositories", "eye drops", "ophthalmic",
    "nasal spray", "inhaler", "transdermal patch",
)
# "infusion" is excluded on purpose: in food it is a tea.

_NON_FOOD_FIRM_MARKERS = (
    "compounding pharmacy", "compounding pharmacies", "503a", "503b",
    "compounded",
)

#: A MEDICINE IDENTIFIED BY THE REGULATOR'S OWN FALSIFICATION LANGUAGE.
#: 2026-10-31. _NON_FOOD_DOSAGE_FORMS above tests HOW a product is taken,
#: which is what caught the Greenwich Rx injection on 2026-10-04. It cannot
#: see a drug that is swallowed. Recalls held, published 2026-10-30:
#:
#:     Date      2026-10-24        (the alert is dated 2026-08-19)
#:     Source    NAFDAC (NG)
#:     Company   South Africa Foods Company
#:     Product   Artemether/Lumefantrine 80mg/480mg
#:     Pathogen  Substandard and Falsified
#:     Reason    Seizure of suspected substandard and falsified BPPL
#:               Artemether/Lumefantrine 80mg/480mg
#:
#: Artemether-lumefantrine is an antimalarial. Read on the NAFDAC alert
#: today: a falsified medical product with a fake NAFDAC registration
#: number, made purportedly by Bandaram Pharma Packleh Ltd (BPPL), India,
#: seized in Kano State during post-market surveillance. "South Africa
#: Foods Company" appears nowhere on the page — the word "Foods" in a
#: mis-parsed company name is the only thing about the row that was food.
#:
#: It passed EVERY rule: no dosage form in Product (a tablet is not in that
#: list, and must not be — "capsules" and "tablets" are dietary-supplement
#: pack forms and those are IN scope), no compounding marker, a genuine
#: per-notice permalink on the regulator's own host, and a non-empty
#: Pathogen. The Pathogen was the string "Substandard and Falsified", which
#: no term in tools/alert_vocab.py can reach, and the schema sweep had
#: already filed it as HazardGroup "pathogen-bacterial".
#:
#: "Substandard and falsified" is the WHO's term of art for medical
#: products, used verbatim by NAFDAC and by every national medicines
#: regulator. It never describes a food. Neither does an INN drug class.
#: Measured on all 2261 published rows the morning this was written, these
#: markers match exactly one row — the one above.
#:
#: WHAT THIS MAY NOT COST, same boundary as the dosage-form rule: a food
#: supplement with an UNDECLARED drug in it is in scope (the 2026-05-12
#: expansion), and the register publishes those as "Undeclared drug (...)".
#: The markers are the falsification vocabulary and the drug CLASS, never
#: the word "drug" and never a molecule name on its own.
_FALSIFIED_MEDICINE_MARKERS = (
    "substandard and falsified", "substandard or falsified",
    "falsified medicine", "falsified medicines",
    "falsified medical product", "falsified medical products",
    "counterfeit medicine", "counterfeit medicines",
    "counterfeit drug", "counterfeit drugs",
    "antimalarial", "anti-malarial", "antiretroviral", "anti-retroviral",
)

#: A clinical or cosmetic event is not a food event, whatever the agent.
#: 2026-10-10 (operator: "the syringe — remove it, it's not food"): CDC MMWR
#: 75(39), "Investigation of Unapproved Botulinum Toxin Product Administered
#: at a Medical Spa — Colorado", published to Recalls as a Tier-1
#: Clostridium botulinum outbreak because the hazard word matched. Read in
#: Company, Brand, Product, Reason and the URL slug.
_NON_FOOD_EXPOSURE_MARKERS = (
    "medical spa", "med spa", "medspa", "botulinum toxin product",
    "botulinum neurotoxin product", "cosmetic injection", "administered at a",
)

_MIRROR_IN_SOURCE = re.compile(
    r"\(\s*(?:via\s+)?((?:google\s+news|news\s*feed|rss|google|bing|"
    r"duckduckgo|tavily|exa|brave|perplexity|openrouter)[^)]*)\)",
    re.IGNORECASE)


def _word_in(text: str, term: str) -> bool:
    return re.search(r"(?<![a-z0-9])" + re.escape(term) + r"(?![a-z0-9])",
                     text) is not None


def _resolved_source_hosts(source: Any, country: Any = None):
    """The hosts this Source label may cite, AFTER the writer's own aliasing.

    Returns a tuple of hosts, () when the label is exempt from the host
    check by name (news, aggregator, NOT_A_REGULATOR_SOURCE), or None when
    nothing in the repo can resolve the label to a regulator at all —
    which is the only case rule 12 refuses.

    The two normalisation steps are the writer's, not this gate's:
    merge_master.SOURCE_ALIASES (hand-written spellings) and
    merge_master.registry_source_label (the generic "X" -> "X (CC)" rule
    for the ~40 fleet configs). Asking before them refuses rows that
    promote perfectly well; asking after them refuses only an invented
    label. See rule 12 in publish_blockers.
    """
    from pipeline.verify_urls import (
        allowed_hosts_for_source, NOT_A_REGULATOR_SOURCE)
    from pipeline._source_canon import canonical_source

    label = str(source or "").strip()
    if not label:
        return ()

    candidates = [label]
    try:
        from pipeline.merge_master import SOURCE_ALIASES, registry_source_label
        aliased = SOURCE_ALIASES.get(label.lower())
        if aliased:
            candidates.append(aliased)
        derived = registry_source_label(label, str(country or "").strip())
        if derived:
            candidates.append(derived)
    except Exception:                                   # pragma: no cover
        pass

    for cand in candidates:
        canon, kind, _ = canonical_source(cand)
        if canon in NOT_A_REGULATOR_SOURCE or kind in ("news", "aggregator"):
            return ()
        hosts = allowed_hosts_for_source(cand)
        if hosts is not None:
            return hosts
    return None


def _non_food_drug_blockers(row: Dict[str, Any]) -> List[str]:
    """Refuse a row whose own Product or Company says it is not food.

    Separate function so the reviewers, the curator and the tests can ask
    the same question without re-implementing it — the Greenwich Rx row got
    through three reviewers, each with its own idea of scope.
    """
    out: List[str] = []
    product = str(row.get("Product") or "").strip().lower()
    company = str(row.get("Company") or "").strip().lower()
    brand = str(row.get("Brand") or "").strip().lower()
    url = str(row.get("URL") or "").strip().lower()
    slug = url.replace("-", " ").replace("/", " ").replace("_", " ")

    for term in _NON_FOOD_DOSAGE_FORMS:
        if _word_in(product, term):
            out.append(
                f"Product {str(row.get('Product'))[:60]!r} is a "
                f"non-food dosage form ({term!r}) — this is a FOOD recall "
                "register; a drug, device or cosmetic recall belongs in "
                "neither Recalls nor the subscriber reports")
            break

    firm_blob = f"{company} {brand} {slug}"
    for marker in _NON_FOOD_FIRM_MARKERS:
        if marker in firm_blob:
            out.append(
                f"the row's own text names a compounded-drug recall "
                f"({marker!r}) — a compounding pharmacy is not a food "
                "business; FDA files drug, device and food notices in one "
                "recalls bucket, so the host and path do not establish that "
                "a notice is about food")
            break

    blob = " ".join((company, brand, product,
                     str(row.get("Reason") or "").lower(), slug))
    for marker in _NON_FOOD_EXPOSURE_MARKERS:
        if marker in blob:
            out.append(
                f"the row's own text describes a clinical or cosmetic exposure "
                f"({marker!r}), not a food — an injected toxin is not a food "
                "recall, whatever hazard word it shares with one")
            break

    # A swallowed medicine has no dosage form this rule can see, so the
    # regulator's own falsification vocabulary is what names it. See
    # _FALSIFIED_MEDICINE_MARKERS for the NAFDAC antimalarial that found it.
    med_blob = " ".join((blob, str(row.get("Pathogen") or "").lower()))
    for marker in _FALSIFIED_MEDICINE_MARKERS:
        if marker in med_blob:
            out.append(
                f"the row's own text identifies a medicine, not a food "
                f"({marker!r}) — \"substandard and falsified\" is the WHO's "
                "term for medical products and a drug class is not a food "
                "category; a falsified medicine recall belongs in neither "
                "Recalls nor the subscriber reports. A food supplement with "
                "an undeclared drug in it is a different row and stays in "
                "scope")
            break
    return out


#: 2026-10-16 (review of the morning fix): AGES's weekly "Radar für
#: Infektionskrankheiten" bulletin, 15 Oct 2026, reached Pending twice through
#: the Exa daily search — German and English pages — with Company = Brand =
#: the bulletin's own title, Product = its date ("15 October 2026 - AGES"),
#: Pathogen "Salmonella", Outbreak 1. It passed every rule here. A disease
#: surveillance bulletin is not a recall: it names no product and no firm.
_SURVEILLANCE_BULLETIN_MARKERS = (
    "radar for infectious diseases", "radar für infektionskrankheiten",
    "radar fuer infektionskrankheiten", "epidemiological bulletin",
    "epidemiologisches bulletin", "weekly surveillance report",
    "communicable disease report", "communicable diseases report",
)
_MONTHS = (r"(?:jan(?:uary|uar)?|feb(?:ruary|ruar)?|m(?:arch|ärz|aerz|ar)|"
           r"apr(?:il)?|ma[iy]|jun[ei]?|jul[iy]?|aug(?:ust)?|sep(?:tember)?|"
           r"o[ck]t(?:ober)?|nov(?:ember)?|de[cz](?:ember)?|janvier|février|"
           r"mars|avril|mai|juin|juillet|août|septembre|octobre|novembre|"
           r"décembre)")
#: A Product that is nothing but a date, optionally followed by a site or
#: agency name ("15 October 2026 - AGES", "15. Oktober 2026 - AGES").
_DATE_ONLY_PRODUCT = re.compile(
    r"^\s*\d{1,2}\.?\s*" + _MONTHS + r"\.?\s+\d{4}\s*(?:[-–—|:]\s*[^\d]{0,40})?$",
    re.IGNORECASE)


def _bulletin_blockers(row: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    product = str(row.get("Product") or "").strip()
    if product and _DATE_ONLY_PRODUCT.match(product):
        out.append(f"Product {product!r} is a date, not a food — the row is a "
                   "dated page (bulletin, news digest), not a recall notice")
    url = str(row.get("URL") or "").lower()
    blob = " ".join((str(row.get("Company") or ""), str(row.get("Brand") or ""),
                     product, url.replace("-", " "))).lower()
    for m in _SURVEILLANCE_BULLETIN_MARKERS:
        if m in blob:
            out.append(f"the row is a disease-surveillance bulletin ({m!r}), not "
                       "a recall — it names no recalled product and no firm")
            break
    return out


#: 2026-10-17 (review of the morning fix). Three shapes that passed every
#: rule here and reached Pending in one day:
#:   * NAFDAC "public-alert-no-041-2024" — a 2024 EU Safety Gate (RAPEX) alert
#:     on a Nivea roll-on DEODORANT, Date set to the 2026 discovery day. Two
#:     more NAFDAC alerts numbered /2025 and /2022 had already been published
#:     the same way (removed by repair_2026_10_17). The row's own URL carries
#:     the alert's year; a Date in another year is the scrape date.
#:   * a cosmetic / non-food consumer product announced through the EU's
#:     non-food alert system.
#:   * an AGES English page whose Company was the site section heading
#:     "Product Warnings & Product (Recalls)".
_ALERT_NO_YEAR = re.compile(
    r"(?:public[-_]?alert|alert|alerta|aviso|notice|komunikat|ostrzezenie)"
    r"[-_a-z]*[-_]no?[-_]?(\d{1,4})[-/](20\d{2})", re.IGNORECASE)
_NON_FOOD_PRODUCT_MARKERS = (
    "deodorant", "antiperspirant", "shampoo", "sunscreen", "lipstick",
    "body lotion", "toothpaste", "non-food products", "rapex",
    "safety gate", "cosmetic product", "cosmetics",
)
_SECTION_HEADING_FIRMS = (
    "product warnings", "product recalls", "produktwarnungen",
    "produktrückrufe", "produktrueckrufe", "food alerts", "public alerts",
)


def alert_number_year_mismatch(row: Dict[str, Any]) -> Optional[str]:
    """The URL's own alert number names a year the Date contradicts.

    Return the reason, or None. Split out of ``_shape_blockers_2026_10_17``
    on 2026-10-24 so the PENDING gate can IMPORT it rather than copy the
    regex — ``pipeline.merge_master.validate_pending_row`` already imports
    ``_url_year.is_year_mismatch`` the same way, and that one returns None
    here: ``url_year()`` reads no year out of a NAFDAC slug.

    THE LOOP THIS CLOSES. The rule has lived in the publish gate since
    2026-10-17 and nowhere else, so NAFDAC's "public-alert-no-027-2022"
    (a May-2022 alert on adulterated Japata bitters) has been re-ingested
    into Pending by the Nigeria gap finder over and over — archived in
    Rejected on 2026-09-24, 2026-10-13 and in Weekly_Rejected on
    2026-10-23, and back in Pending with Date 2026-10-23 on the morning of
    2026-10-24, where it held
    tests/test_alert_number_year_matches_date[Pending] red. Refusing it one
    gate earlier means it never reaches Pending at all.

    Measured over the whole 2026-10-24 workbook before wiring it in: the
    shape appears in 0 published Recalls rows, 1 Pending row (the one
    above) and 37 rows that are already archived.
    """
    url = str(row.get("URL") or "")
    m = _ALERT_NO_YEAR.search(url)
    date = str(row.get("Date") or "")[:4]
    if m and date.isdigit() and m.group(2) != date:
        return (f"the URL's own alert number ({m.group(0)!r}) is from "
                f"{m.group(2)}, the Date from {date} — the Date is the "
                "discovery day, or the row re-publishes an old alert")
    return None


#: A NON-FOOD APPLIANCE, AND A HAZARD TO THE SOIL RATHER THAN TO THE
#: EATER (2026-11-06).
#:
#: This morning the register carried, PUBLISHED, Recalls row 12:
#:
#:     Date      2026-11-03
#:     Source    NKFH (HU)
#:     Company   Adler Sp. z o. o. (Lengyelország)
#:     Brand     Camry
#:     Product   Electric shaver
#:     Pathogen  Mercury (heavy metal)
#:     Reason    Serious environmental hazard! The internal power sources
#:               of the electric shavers contain an excessive amount of
#:               mercury. Mercury is difficult to dissolve and can
#:               permanently damage the soil and groundwater when the
#:               discarded products reach the ground.
#:     Tier      2
#:     URL       nkfh.gov.hu/hirek/termekvisszahivas-vezetek-nelkueli-
#:               elektromos-borotva-visszahivasa-sulyos-koernyezetvedelmi-
#:               kockazat-miatt-1
#:     Notes     Discovered via news: blikk.hu … [offline-enrich 2026-11-06:
#:               Pathogen '' -> 'Mercury (heavy metal)' …] [promote
#:               2026-11-06: … passes every publish-gate rule]
#:
#: A cordless electric shaver, recalled because the batteries inside it hold
#: too much mercury to be thrown away. It is not food, the hazard is not a
#: food hazard, and it was promoted into a food recall register this morning
#: by pipeline.promote_gate_passing with the gate's own blessing.
#:
#: WHY EVERY EXISTING NON-FOOD RULE MISSED IT. There are three, and each is
#: built for a different shape:
#:   * rule 1 refuses an EMPTY Pathogen — which is what stopped the
#:     passenger car and the bath toy in the 2026-08-01 audit. Here the
#:     offline enricher FILLED Pathogen, correctly: "mercury" really is the
#:     word on the page, and mercury in food is squarely in scope.
#:   * _non_food_drug_blockers tests dosage forms and pharmacy firms. A
#:     shaver is neither injected nor compounded.
#:   * _NON_FOOD_PRODUCT_MARKERS is a hand-kept list of COSMETICS terms
#:     ("deodorant", "shampoo", "lipstick", …), written one word at a time
#:     after a cosmetic cost a row. No electrical appliance has ever cost a
#:     row before, so no electrical word was on it.
#:
#: The general statement of the defect is that a correct hazard word does
#: not make a food row. Two independent tests, both on the row's own text:
#:
#:   A. the PRODUCT is a durable consumer good. Narrow and multi-word on
#:      purpose — bare "razor" would refuse razor CLAMS, bare "battery"
#:      would refuse battery-farmed eggs, bare "mat" and "toy" are too
#:      common. Every term here is either two words or unambiguous.
#:   B. the HARM the notice names is to soil, groundwater or "the
#:      environment" on DISPOSAL, not to the person who eats the product.
#:      This is what separates this row from the register's genuine mercury
#:      rows: "Mercury exceeding limit" in fish says nothing about
#:      groundwater.
#:
#: MEASURED ON THE 2026-11-06 REGISTER, over all five sheets. Each list
#: refuses exactly ONE published row — the shaver above — and nothing else
#: in Recalls, Pending or Weekly_Review. In Rejected they also catch two
#: rows a human had already refused by hand for being non-food: a BVL
#: MagSafe POWERBANK (2026-09-18) and a Ministero della Salute article on
#: end-of-life SMARTPHONES AND RAZORS (2026-10-15). So the shape recurs,
#: and these rules agree with verdicts already on the record.
_NON_FOOD_APPLIANCE_MARKERS = (
    "electric shaver", "electric razor", "electric toothbrush",
    "hair dryer", "hairdryer", "vacuum cleaner",
    "power bank", "powerbank", "charger", "battery charger",
    "washing machine", "dishwasher", "laptop",
    "mobile phone", "smartphone", "e-scooter", "e-bike",
    "bicycle helmet", "passenger car", "bath toy", "puzzle mat",
    "plush toy", "soft toy",
)

#: A MOTOR VEHICLE IS NOT A FOOD EITHER (morning fix 2026-12-13).
#:
#: THE ROW THAT FOUND IT. Published in Recalls, and promoted the same night:
#:
#:     Date      2026-12-12
#:     Source    NCC (ZA)
#:     Company   Honda Motor Southern Africa (Pty) Ltd
#:     Product   Honda Accord and Civic vehicles
#:     Pathogen  Foreign material (metal)
#:     Reason    Passenger-side airbag inflator propellant can degrade …
#:               the inflator to rupture … metal fragments may pass through
#:               the airbag cushion material and enter the vehicle cabin
#:     URL       https://thencc.org.za/product-safety-recalls-3180-honda-
#:               accord-and-civic-vehicles/
#:
#: A Takata-type airbag recall, in a food recall register, on the dashboard
#: at advfood.tech/fsis-recalls.
#:
#: WHY EVERY RULE WAS VACUOUS. _NON_FOOD_APPLIANCE_MARKERS above is the
#: DURABLE GOODS list and it holds "passenger car" — the wording South
#: Africa's NCC does not use. Nothing in it reaches "vehicles", "airbag" or
#: "inflator". _NON_FOOD_PRODUCT_MARKERS is COSMETICS and
#: _NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS is CLEANING CHEMICALS, so both were
#: vacuous as they were on the shaver and the enzyme cleaner before this.
#:
#: And rule 1 — the EMPTY-Pathogen rule that the 2026-10-04 note beside
#: _non_food_drug_blockers credits with having "stopped the car, the bath
#: toy and the lamp oil" — could not help either, because the confirm
#: agent's own self-repair had filled it:
#:
#:     [confirm-agent self-repair: Pathogen was empty and the hazard is
#:      named in the row's own text — filled 'Foreign material (metal)'
#:      (matched 'metal')]
#:
#: The word it matched is the "metal fragments" of a rupturing airbag
#: inflator. So the one guard that has always caught vehicles was disarmed
#: by a repair step acting on the same sentence, and a non-food row needs a
#: rule that reads what the thing IS, not whether a hazard word is present.
#:
#: WHAT THE RULE MAY NOT COST, AND THE MEASUREMENT. Over all five sheets of
#: the 2026-12-13 workbook (Recalls 2742, Pending 16, Weekly_Review 260,
#: Weekly_Rejected 2008, Rejected 4666):
#:   * "airbag", "air bag" and "inflator" match the Honda row and its
#:     Weekly_Review copy and NO other live row. In the archives they agree
#:     with verdicts already on the record — two RappelConso BMW airbag
#:     rows, an NCC VW Amarok airbag recall and an SFA (SG) Honda/Toyota
#:     Takata row, all already refused as non-food.
#:   * "propellant" is NOT used: a food aerosol has a propellant.
#:   * the bare nouns "car" and "van" are NOT used. "van" is Dutch for "of"
#:     and matches 14 published NVWA and AFSCA food rows ("Geitenkefir van
#:     De Bonte Weide"); "car" matched a NAFDAC row and Spanish prose.
#:   * "vehicle"/"vehicles" needs the EPIDEMIOLOGICAL sense excluded: the
#:     published AGES (AT) row of 2026-05-11 reads "Instant noodle meal
#:     (multi-country outbreak vehicle, UK…)", where the vehicle IS the
#:     food. _VEHICLE_SENSE_OK below is that exclusion, and with it the
#:     token matches the Honda row and nothing else live.
#: Read from Product and the URL slug for what the thing is, and from
#: Reason as well for the airbag words, which no food recall contains.
_NON_FOOD_VEHICLE_MARKERS_ANY = (
    "airbag", "air bag", "inflator",
)
_NON_FOOD_VEHICLE_MARKERS_PRODUCT = (
    "vehicle", "vehicles", "motor vehicle", "motorcycle", "moped",
    "seat belt", "seatbelt", "steering wheel", "brake pad",
    "windscreen", "windshield",
)
#: The word before "vehicle" when a FOOD is the vehicle of an outbreak.
_VEHICLE_SENSE_OK = ("outbreak", "transmission", "infection", "food",
                     "suspected", "likely", "probable")


def _non_food_vehicle_blockers(row: Dict[str, Any]) -> List[str]:
    """The thing recalled is a motor vehicle or a vehicle part.

    Reads Product and the URL slug for what the thing is, and Reason too
    for the airbag vocabulary. No network, no model.
    """
    product_url = (str(row.get("Product") or "").lower() + " "
                   + str(row.get("URL") or "").lower().replace("-", " "))
    everywhere = product_url + " " + str(row.get("Reason") or "").lower()
    for t in _NON_FOOD_VEHICLE_MARKERS_ANY:
        if _word_in(everywhere, t):
            return [
                f"the row's own text names an airbag component ({t!r}) — a "
                f"vehicle airbag recall is not a food recall, however the "
                f"consumer-protection authority files it, and this is a food "
                f"recall register"]
    for t in _NON_FOOD_VEHICLE_MARKERS_PRODUCT:
        if not _word_in(product_url, t):
            continue
        if t in ("vehicle", "vehicles"):
            # "outbreak vehicle" is epidemiology: there the FOOD is the
            # vehicle and the row is in scope. See _VEHICLE_SENSE_OK.
            import re as _re
            if _re.search(r"(?:%s)\s+vehicle" % "|".join(_VEHICLE_SENSE_OK),
                          product_url):
                continue
        return [
            f"the row's own Product or URL names a motor vehicle or a "
            f"vehicle part ({t!r}) — a car is not a food, however the "
            f"consumer-protection authority files it, and this is a food "
            f"recall register. If a food was recalled because of something "
            f"found in a vehicle, that belongs in Reason, not in Product"]
    return []
_ENVIRONMENTAL_ONLY_HAZARD_MARKERS = (
    "environmental hazard", "environmental risk", "environmental danger",
    "groundwater", "ground water", "soil and groundwater",
    "umweltgefahr", "umweltrisiko", "pollute the soil", "damage the soil",
)


#: A HOUSEHOLD CHEMICAL IS NOT A FOOD EITHER (morning fix 2026-11-22).
#:
#: THE ROW THAT FOUND IT. On the morning of 2026-11-22 the register carried,
#: PUBLISHED in Recalls and promoted the same night:
#:
#:     Date      2026-11-13
#:     Source    NKFH (HU)
#:     Company   Ardap Care GmbH (Németország)
#:     Brand     Bactador
#:     Product   Enzym cleaner
#:     Pathogen  Pseudomonas aeruginosa
#:     Reason    Pseudomonas aeruginosa contamination
#:     URL       https://nkfh.gov.hu/hirek/termekvisszahivas-szag-es-
#:               folteltavolito-tisztitoszer-visszahivasa-mikrobiologiai-
#:               fertozes-veszelye-miatt-1
#:
#: The NKFH notice, read on 2026-11-22, calls it "Geruchs- und
#: Fleckenentferner Enzymreiniger 750 ml" — a 750 ml spray bottle of enzyme
#: cleaner for cleaning up after pets, reported to Hungary through the EU
#: Safety Gate. A cleaning product, in a food recall register.
#:
#: SECOND INSTANCE FROM THE SAME COLLECTOR. The 2026-11-06 pass wrote
#: _NON_FOOD_APPLIANCE_MARKERS for the NKFH electric shaver; that list is
#: DURABLE GOODS and _NON_FOOD_PRODUCT_MARKERS beside it is COSMETICS.
#: A detergent is neither, so every non-food rule in this file was vacuous
#: on this row — exactly as they were on the shaver two weeks earlier.
#: Pathogen was filled and filled correctly (Pseudomonas aeruginosa is a
#: real contaminant and reaches an alert word), so rule 1 could not help.
#:
#: READ FROM Product AND THE URL SLUG ONLY — never from Reason. A food
#: recall may legitimately say "cleaning agent residue in milk" in its
#: Reason: there the detergent is the CONTAMINANT and the row is in scope.
#: Product names what was recalled, so it is the field that decides.
#:
#: MEASURED over the whole 2026-11-22 workbook before wiring it in
#: (Recalls 2481, Pending 17, Weekly_Review 63): the markers match the one
#: row above and nothing else — 0 other published rows, 0 Pending rows, and
#: 0 rows where only Reason matched. So it costs no publishable row.
_NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS = (
    # English
    "cleaner", "cleaning product", "cleaning agent", "detergent",
    "laundry detergent", "dishwashing liquid", "stain remover",
    "air freshener", "fabric softener", "disinfectant", "descaler",
    "floor cleaner", "oven cleaner", "hand sanitiser", "hand sanitizer",
    "nail polish", "lamp oil",
    # the words the collectors' own URL slugs carry
    "tisztitoszer", "tisztítószer", "mososzer", "mosószer",       # hu
    "reiniger", "waschmittel", "fleckenentferner",                # de
    "nettoyant", "lessive",                                       # fr
    "detergente", "limpiador",                                    # it / es
)


def _non_food_household_product_blockers(row: Dict[str, Any]) -> List[str]:
    """The thing recalled is a cleaning or household chemical product.

    Reads Product and the URL slug. No network, no model, no vocabulary
    that has to be kept in step with a regulator. Reason is deliberately
    NOT read — see the note above the marker list.
    """
    blob = str(row.get("Product") or "").lower() + " " \
        + str(row.get("URL") or "").lower().replace("-", " ")
    for t in _NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS:
        if _word_in(blob, t):
            return [
                f"the row's own Product or URL names a cleaning or household "
                f"chemical product ({t!r}) — a detergent is not a food, "
                f"however the regulator files it, and this is a food recall "
                f"register. If the row is really about a cleaning agent "
                f"found IN a food, that belongs in Reason, not in Product"]
    return []


#: A FIRM NAME THAT CARRIES A CALENDAR DATE IS A NOTICE SENTENCE
#: (morning fix 2026-11-22).
#:
#: THE ROW THAT FOUND IT. Published in Recalls on 2026-11-19:
#:
#:     Source   RappelConso (FR)
#:     Company  "En Attente des Résultats D'Analyses,  Blocage des
#:               Coquillages Récoltés Dans L'Étang de Thau à Partir du
#:               16 Novembre 2026"
#:     Brand    (the same 119-character sentence)
#:     URL      https://rappel.conso.gouv.fr/fiche-rappel/24121/interne
#:
#: Read on the fiche on 2026-11-22: RappelConso's own "Nom de la marque du
#: produit" field holds that sentence, because the prefectoral blocking
#: order has no brand. The scraper copied it faithfully into Company AND
#: Brand, and every firm-shape rule in this file passed it:
#: _SECTION_HEADING_FIRMS knows website section headings, _AGENCY_ACRONYMS
#: knows acronyms, the headline rule knows page titles. None knows a
#: sentence that is simply not a name.
#:
#: The shape with no false positives is the DATE. A company or a brand
#: never carries a calendar date; a notice sentence routinely does.
#: MEASURED across the whole 2026-11-22 workbook — Recalls 2481, Pending
#: 17, Weekly_Review 63, Rejected 4162, Weekly_Rejected 737, 7,460 rows in
#: all — the pattern matches exactly ONE row, the one above, and its copy
#: in Weekly_Review. Nothing else, in any sheet, in either field.
_FIRM_NAME_MONTHS = (
    r"(?:janvier|f[ée]vrier|mars|avril|mai|juin|juillet|ao[uû]t|septembre|"
    r"octobre|novembre|d[ée]cembre|january|february|march|april|may|june|"
    r"july|august|september|october|november|december|januar|februar|"
    r"m[aä]rz|dezember|gennaio|febbraio|maggio|giugno|luglio|agosto|"
    r"settembre|ottobre|dicembre|enero|febrero|marzo|abril|mayo|junio|"
    r"julio|septiembre|octubre|noviembre|diciembre)"
)
_DATE_IN_A_NAME = re.compile(
    r"\b\d{1,2}\s*(?:er\s+)?" + _FIRM_NAME_MONTHS + r"\s+\d{4}\b"
    r"|\b\d{1,2}[./]\d{1,2}[./]\d{2,4}\b"
    r"|\b" + _FIRM_NAME_MONTHS + r"\s+\d{1,2},?\s+\d{4}\b",
    re.I,
)


def _dated_sentence_firm_blockers(row: Dict[str, Any]) -> List[str]:
    """Company or Brand carries a calendar date, so it is not a name."""
    out: List[str] = []
    for field in ("Company", "Brand"):
        val = str(row.get(field) or "").strip()
        if not val:
            continue
        m = _DATE_IN_A_NAME.search(val)
        if m:
            out.append(
                f"{field} {val[:60]!r} carries a calendar date "
                f"({m.group(0)!r}) — a firm name never does, so this field "
                f"holds a sentence from the notice rather than a name. The "
                f"recalling party is on the notice (for a RappelConso fiche "
                f"with no brand, 'Origine de la fiche')")
            break
    return out


def _non_food_appliance_blockers(row: Dict[str, Any]) -> List[str]:
    """The product is a durable good, or the harm is to the environment.

    Both tests read only Product, Reason and the URL slug. No network, no
    model, no vocabulary that has to be kept in step with a regulator.
    """
    out: List[str] = []
    blob = " ".join(str(row.get(k) or "") for k in ("Product", "Reason")).lower() \
        + " " + str(row.get("URL") or "").lower().replace("-", " ")
    for t in _NON_FOOD_APPLIANCE_MARKERS:
        if _word_in(blob, t):
            out.append(
                f"the row's own text names a durable consumer good ({t!r}) "
                f"— an appliance is not a food, however the regulator files "
                f"it, and this is a food recall register")
            break
    for t in _ENVIRONMENTAL_ONLY_HAZARD_MARKERS:
        if _word_in(blob, t):
            out.append(
                f"the harm this notice names is to the environment ({t!r}), "
                f"not to the person who eats the product — a disposal "
                f"hazard is not a food-safety hazard. AFTS scope covers a "
                f"contaminant IN the food; mercury in a battery that will "
                f"reach the soil is not one")
            break
    return out


#: THE REGULATOR'S OWN SCOPE STATEMENT (morning fix 2026-12-27).
#:
#: THE ROWS THAT FOUND IT. Nine rows published on 2026-12-24 and counted in
#: W52, every one of them LIVESTOCK FEED:
#:
#:   Recalls  2026-12-24  RappelConso (FR)  fiches 24471 … 24479
#:     Product   "aa025522 - tradiponte perfo mi s25k", "aa014727 - pondeuse
#:               regal ve", "aa029491 - mais regal s20k", …
#:     Pathogen  Aflatoxin
#:     Reason    "Teneur en aflatoxine b1 superieure a la limite
#:               reglementaire …"
#:
#: Every one of those fiches is filed by the portal under "Alimentation >
#: Aliments pour animaux d'elevage" and says, in its own words, "Aliment
#: destine a l'alimentation animale" or "Mais a destination de
#: l'alimentation animale". AFTS-FSIS is a HUMAN-food register by the
#: standing pet_food_out_of_scope rule, so none of the nine belonged here.
#:
#: WHY EVERY EXISTING RULE WAS VACUOUS. is_pet_food_product() reads Product,
#: Company, Brand and Reason, and is_pet_food_url() reads the URL slug.
#: Nothing animal appears in any of them: the Product is a stock code, the
#: Reason is about aflatoxin, and a RappelConso URL is /fiche-rappel/24479/
#: interne. _PET_FOOD_RE itself is not at fault — hand it the string
#: "Aliments pour animaux d'elevage" and it matches at once. The fact was
#: simply never carried to any gate: the scraper read the sub-category for a
#: Product fallback and threw it away, and its own non-food skip list, which
#: does hold "animaux", is matched against the TOP-LEVEL category, which for
#: livestock feed reads "Alimentation".
#:
#: So the scraper now records the regulator's own sub-category in Notes and
#: this rule reads it. A classification the regulator published is better
#: evidence of scope than any word list, and it needs no vocabulary kept in
#: step with anybody: _PET_FOOD_RE already knows the phrases, in six
#: languages, and now gets to see them.
_SUBCATEGORY_NOTE = re.compile(
    r"\[(?:sous-cat[ée]gorie|subcategory|regulator subcategory)\s*:\s*([^\]]{1,200})\]",
    re.I)


def _regulator_subcategory(row: Dict[str, Any]) -> str:
    """The regulator's own sub-category, as a scraper recorded it in Notes."""
    m = _SUBCATEGORY_NOTE.search(str(row.get("Notes") or ""))
    return (m.group(1).strip() if m else "")


def _animal_feed_blockers(row: Dict[str, Any]) -> List[str]:
    """The regulator itself files this product as feed for animals."""
    sub = _regulator_subcategory(row)
    if not sub:
        return []
    try:
        from pipeline._pathogen_scope import is_pet_food_product
    except Exception:                                        # noqa: BLE001
        return []
    if not is_pet_food_product(sub):
        return []
    return [f"the regulator files this product under {sub!r} — animal feed "
            f"and pet food are out of scope; AFTS-FSIS is a human-food "
            f"register"]


#: A NECKLACE IS NOT A FOOD EITHER (morning fix 2026-12-27).
#:
#: The durable-goods list above is appliances, the list beside it cosmetics,
#: the next one cleaning chemicals, and none of the three holds a word for
#: jewellery or a worn accessory. NVWA publishes consumer-product warnings
#: on the same pages as its food ones, and on 2026-12-23 it warned about a
#: "Goudkleurige Slangenketting" — a gold-coloured snake-chain NECKLACE —
#: for cadmium. The row reached Weekly_Rejected with "Company is empty" as
#: its ONLY publish-gate blocker: fill a firm in and a necklace publishes.
#:
#: Added here rather than left alone because the same morning widened
#: pipeline/_url_guard.reject_refusal to stop reviewer 1 discarding rows on
#: "the hazard is cadmium, not a microbial pathogen" — a widening that is
#: right for food and would otherwise have parked this necklace in Pending
#: and, on a second refusal, offered it to the livelock escalation. A guard
#: that stops a false negative must not open a false positive beside it.
_NON_FOOD_WORN_ITEM_MARKERS = (
    # English
    "necklace", "bracelet", "earring", "pendant", "anklet", "brooch",
    "jewellery", "jewelry", "wristband", "watch strap", "sunglasses",
    "contact lens", "contact lenses",
    # the words the collectors' own titles and URL slugs carry
    "slangenketting", "ketting", "armband", "oorbel", "sieraden",   # nl
    "halskette", "armreif", "ohrring", "schmuck",                   # de
    "collier", "bracelet fantaisie", "bijoux",                      # fr
    "collar fantasia", "pulsera", "pendiente", "bisuteria",         # es
    "collana", "bracciale", "orecchino", "bigiotteria",             # it
)


def _non_food_worn_item_blockers(row: Dict[str, Any]) -> List[str]:
    """The thing recalled is jewellery or another worn accessory.

    Reads Product and the URL slug only. Reason is deliberately NOT read,
    for the reason given above _NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS: a food
    notice may mention a contaminant that also turns up in jewellery.
    """
    out: List[str] = []
    blob = str(row.get("Product") or "").lower() + " " \
        + str(row.get("URL") or "").lower().replace("-", " ")
    for t in _NON_FOOD_WORN_ITEM_MARKERS:
        if _word_in(blob, t):
            out.append(
                f"the row's own text names a worn accessory ({t!r}) — "
                f"jewellery is not a food, however the regulator files it, "
                f"and this is a food recall register")
            break
    return out


#: tools/alert_vocab.py, loaded once. `tools` is a namespace package with no
#: __init__.py, so `from tools import alert_vocab` works only when the repo
#: ROOT is on sys.path — true for pytest and for `python -m pipeline.…`, not
#: guaranteed for a workflow that puts only pipeline/ there. The file path is
#: the fallback, so the rule below is never vacuous in one doorway and live
#: in another.
_ALERT_VOCAB: List[Any] = []


def _load_alert_vocab():
    if _ALERT_VOCAB:
        return _ALERT_VOCAB[0]
    mod = None
    try:
        from tools import alert_vocab as mod       # type: ignore[no-redef]
    except Exception:                                   # noqa: BLE001
        try:
            import importlib.util
            import pathlib
            path = (pathlib.Path(__file__).resolve().parents[1]
                    / "tools" / "alert_vocab.py")
            if path.exists():
                spec = importlib.util.spec_from_file_location(
                    "_afts_alert_vocab", path)
                mod = importlib.util.module_from_spec(spec)
                spec.loader.exec_module(mod)            # type: ignore[union-attr]
        except Exception:                               # noqa: BLE001
            mod = None
    _ALERT_VOCAB.append(mod)
    return mod


def _unreachable_hazard_blockers(row: Dict[str, Any]) -> List[str]:
    """The Pathogen must be a hazard a subscriber alert can match.

    THE ROW NO ALERT COULD SEE (2026-11-07)
    ---------------------------------------
    docs/alerts.html offers a subscriber a fixed list of hazard words and
    the Apps Script mailer matches a new register row against them with the
    token lists in tools/alert_vocab.py. A published row whose Pathogen
    matches none of them is in the register and in every report, and no
    subscriber can ever be told about it.

    tests/test_alert_vocab::test_every_row_matches_at_least_one_pathogen_term
    has asserted that for months — but a test fires the morning AFTER the
    row is live. On 2026-11-07 the register carried, published at 03:45 UTC
    that night, a Tier-1 STEC salami recall (Norderstedter Fleisch- und
    Wurstwaren, BVL (DE), 2026-11-06) whose Pathogen read

        Bacillus

    — a bare genus, no species, which the gap finder's extractor had
    produced from the German news headline word "Bakterienfund" ("bacteria
    found"). The firm's own press release, which the same gap finder had
    already fetched into its verified.jsonl, says "Shigatoxin-bildende
    Escherichia coli (STEC)". So the value was both invented and the only
    hazard in 2306 published rows that no alert could reach.

    This closes the gap at the gate instead of at the test. An unreachable
    hazard is a real defect either way: either the value is wrong, as here,
    or the vocabulary is missing a word — and the message says which fix to
    make, because the second case is a one-line addition to
    tools/alert_vocab.py plus `python3 tools/gen_alert_vocab.py --write`.

    MEASURED on the 2026-11-07 register before wiring it in: 1 of 2306
    published rows (this one), 1 of 31 Weekly_Review rows (the same one),
    and in Pending the empty value plus 'Infection' and 'Substandard and
    Falsified' — the two NAFDAC medicine rows that rule 10 already refuses.
    So it costs no publishable row.

    An empty Pathogen is NOT reported here: rule 1 already refuses it, and
    two blockers for one defect reads as two defects.
    """
    pathogen = str(row.get("Pathogen") or "").strip()
    if not pathogen:
        return []
    _vocab = _load_alert_vocab()
    if _vocab is None:                                  # pragma: no cover
        # No vocabulary available (a trimmed checkout): say nothing rather
        # than refuse every row. "I could not read it" is not "it is gone".
        return []
    try:
        if any(_vocab.matches(row, "pathogen", t) for t in _vocab.PATHOGEN):
            return []
    except Exception:                                   # pragma: no cover
        return []
    return [
        f"Pathogen {pathogen!r} matches no word any subscriber alert offers "
        f"— a published hazard no alert can reach is invisible to every "
        f"subscriber. Either the value is wrong (check the regulator's own "
        f"notice: a bare genus such as 'Bacillus' is usually a misread "
        f"headline), or tools/alert_vocab.py needs the term and "
        f"`python3 tools/gen_alert_vocab.py --write` re-run"
    ]


def _shape_blockers_2026_10_17(row: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    url = str(row.get("URL") or "")
    _ay = alert_number_year_mismatch(row)
    if _ay:
        out.append(_ay)
    blob = " ".join(str(row.get(k) or "") for k in ("Product", "Reason")).lower() \
        + " " + url.lower().replace("-", " ")
    for t in _NON_FOOD_PRODUCT_MARKERS:
        if _word_in(blob, t):
            out.append(f"the row's own text names a non-food consumer product "
                       f"({t!r}) — this is a food recall register")
            break
    co = str(row.get("Company") or "").strip().lower()
    if co and any(h in co for h in _SECTION_HEADING_FIRMS):
        out.append(f"Company {row.get('Company')!r} is a website section "
                   "heading, not the recalling firm")
    return out


#: Agency acronyms that must never stand alone as a recalling firm.
_AGENCY_ACRONYMS = frozenset({
    "fss", "fsa", "fsai", "fda", "usda", "fsis", "cfia", "fsanz", "mpi", "cfs",
    "sfa", "caa", "mhlw", "mfds", "efet", "aesan", "bvl", "ages", "nvwa",
    "afsca", "favv", "blv", "osav", "usav", "dgccrf", "gis", "szpi", "nkfh",
    "nebih", "anvisa", "cofepris", "sfda", "nafdac", "ukhsa", "cdc", "rasff",
})


def _only_agency_acronyms(company: str) -> bool:
    toks = [t for t in re.split(r"[\s,;/&+()-]+|\band\b|\bet\b|\bund\b",
                                 company.lower()) if t and t.strip()]
    return bool(toks) and all(t.strip(". ") in _AGENCY_ACRONYMS for t in toks)


# ---------------------------------------------------------------------------
# A WEBSITE IS NOT A FIRM, A NUMBER IS NOT A FIRM, AND THE AUTHORITY IS NOT
# THE PRODUCT (audit 2026-10-19)
# ---------------------------------------------------------------------------
# Rule 2b closed the ACRONYM half of this gap on 2026-10-11 and wrote down
# why it had to exist: "the reviewer's regulator-name check knows full names,
# not acronyms, and the offline promoter asks only this gate." The full-name
# half stayed open for eight days. On 2026-10-19 at 03:27 UTC the offline
# promoter published this row into the register, Tier-1, inside week 42:
#
#     Date      2026-10-15
#     Source    Livsmedelsverket (SE)
#     Company   '121'
#     Brand     '121'
#     Product   'Edsviken - Livsmedelsverket'
#     Pathogen  'Escherichia coli (generic)'
#     Reason    'E. coli'
#     URL       https://www.livsmedelsverket.se/foretagande-regler-kontroll/
#               sa-kontrolleras-ditt-foretag/sok---muselkontroll-oppna-och-
#               stangda-produktionsomraden/edsviken
#     Notes     '... [via DDGS gap-finder, deterministic extract]
#                [promote 2026-10-19: ... passes every publish-gate rule]'
#
# The Notes are right, and that is the defect. The URL is Sweden's shellfish
# production-AREA classification page for Edsviken — the area is open with a
# restriction on oyster harvesting because of high E. coli in the water. It
# names no firm, no brand, no product, no lot, and announces no recall: it is
# a water-quality classification, not a regulatory action (R2), and the URL
# is a status page, not a per-recall notice (R3). Three of its fields are
# scrape debris: Product is the page's <title>, and Company and Brand hold
# the bare number 121.
#
# recall_review_agent._AGENCY_NAMES would have caught the Product. The
# offline promoter never runs the review agent. Ported here as three
# deterministic rules, each first measured against the whole live register
# (2091 Recalls rows, 31 Pending, both review sheets, 2196 Rejected):
#
#   (a) a name field with no letter anywhere in it. '121' names no firm.
#       One hit in the whole corpus — this row.
#   (b) a name field holding THE HOST OF THE ROW'S OWN URL.
#       'lebensmittelwarnung.de' (Recalls row 1026, BVL, 2026-07-07) is the
#       German portal that published the notice, not the dairy; that row's
#       own Notes name the firm: "Company (Hof Dannwisch)". One hit.
#
#       The first draft of (b) tested "the value looks like a bare
#       hostname" and flagged FIVE good rows: 'E.Leclerc' (×5, the French
#       retailer), 'F.Duvacher', 'G.D', 'Pawell.Co', 'SUPPLX.com'. A firm
#       name with a dot and no space is ordinary in French and in
#       e-commerce, and this file's own rule-6 note says it plainly: a gate
#       that cries wolf on good rows gets switched off. What actually makes
#       'lebensmittelwarnung.de' wrong is not its shape but its referent —
#       it is the publisher of the very URL on the row. Tested against the
#       host instead, (b) hits that one row and nothing else: E.Leclerc's
#       notices are published on rappel.conso.gouv.fr and SUPPLX.com's on
#       fda.gov, so neither can collide.
#   (c) the authority's own name inside PRODUCT. Product ONLY, deliberately.
#       All 689 RASFF rows carry 'Origin: <x> | Notifying: <y>' in Company by
#       established convention, and 'Notifying: European Commission' is a
#       correct value on RASFF #2026.8885, not a defect — checking Company
#       would refuse the entire RASFF series. Against Product the rule hits
#       exactly three published rows, every one of them a known defect the
#       reviewers had already written up and nobody had repaired:
#         row 42   'Edsviken - Livsmedelsverket'                   (removed)
#         row 2019 "... 400g | Food Standards Australia New Zealand" (suffix)
#         row 2065 '| Food Safety Authority of Ireland'           (no product)
#       The Rejected sheet holds 30 more of the same shape — Swedish job ads,
#       consultation notices ('Remiss'), Mattilsynet hearings — which is the
#       proof that the model-backed reviewers do refuse it and the
#       deterministic gate did not.
def _has_no_letter(value: str) -> bool:
    """True when the value contains no alphabetic character, in any script.

    str.isalpha() is Unicode-aware, so this is correct for a Japanese,
    Chinese, Korean, Greek, Cyrillic, Hebrew or Arabic firm name without
    this module having to carry a table of script ranges — an earlier draft
    spelled the ranges out by hand and was both longer and narrower.
    """
    return not any(ch.isalpha() for ch in str(value or ""))


def _is_own_url_host(value: str, url: str) -> bool:
    """True when `value` is the hostname that published `url`.

    Compared with the leading 'www.' dropped from both sides, so
    'lebensmittelwarnung.de' matches a URL on www.lebensmittelwarnung.de.
    """
    host = urlparse(str(url or "")).netloc.lower().split(":")[0]
    if not host:
        return False
    def _bare(h: str) -> str:
        return h[4:] if h.startswith("www.") else h
    candidate = _bare(str(value or "").strip().lower().rstrip("/"))
    return bool(candidate) and candidate == _bare(host)

#: Values that mean "no value" in this register and are never a defect.
#: 2026-11-26: the "various" placeholders are sentinels HERE as well as
#: _PLACEHOLDER_VALUES above. A Brand of "Various" is a real answer — the
#: CFIA row of 2026-03-02 carries one — so it must not be read as page
#: debris by the name checks. Company and Product are still held, by
#: _blank() in the required-identity-fields loop.
_NAME_SENTINELS = frozenset({"", "—", "-", "–", "n/a", "na", "none",
                             "unbranded", "not specified", "unknown",
                             "diverses", "diverse", "divers", "various",
                             "varios", "varias", "varie", "varié", "variés",
                             "verschiedene", "diversi", "diversos", "olika",
                             "forskellige", "flere"})

#: Food-authority proper names. The reviewer's own list
#: (recall_review_agent._AGENCY_NAMES), widened with every authority name
#: measured as having actually reached a name field in the live corpus.
_AUTHORITY_OWN_NAMES = (
    "agencia española", "agencia espanola", "food standards",
    "autorité", "bundesamt", "ministero della salute", "ministry of health",
    "food safety authority", "federal agency", "health canada",
    "food and drug administration", "livsmedelsverket", "mattilsynet",
    "ruokavirasto", "europese commissie", "european commission",
    "commission européenne", "centre for food safety",
    "food safety and inspection service",
    "produktwarnungen", "lebensmittelwarnung",
    "fødevarestyrelsen", "foedevarestyrelsen",
)


#: THE AGENCY IS THE SUBJECT OF ITS OWN HEADLINE (morning-fix 2026-11-15).
#:
#: Published that morning, Tier 1, through the DDGS gap-finder:
#:
#:     Date     2026-11-14                 Source   USDA FSIS
#:     Company  'FSIS Issues Public Health'
#:     Brand    'FSIS Issues Public Health'
#:     Product  'for Ready-to-Eat Meat ...'
#:     URL      fsis.usda.gov/recalls-alerts/fsis-issues-public-health-
#:              alert-ready-eat-meat-products-containing-biscuits-recalled
#:
#: The headline is "FSIS Issues Public Health Alert for Ready-to-Eat Meat
#: Products Containing Biscuits Recalled …". _TITLE_SPLIT_RX in
#: gap_finder_tavily matched the bare verb "Alert" out of the middle of it,
#: so everything to its left became Company (and, because that module sets
#: `Brand=company`, Brand too) and everything to its right became Product.
#:
#: _HEADLINE_COMPANY_START already refuses a headline that OPENS with a
#: recall verb, and _FRAGMENT_PRODUCT already refuses a Product that opens
#: with a causal connector — this split lands between both: the sentence
#: opens with the agency's own acronym, and the Product opens with "for",
#: which is a preposition and not a connector. Two more rules of the same
#: family, measured on the whole corpus before being written: each matches
#: exactly this row in Recalls and Weekly_Review, nothing else in 2,404
#: published rows, and in the Rejected archive only debris of the same kind
#: ("of Chlorella Powder | NZ Government", "and alerts").
_AGENCY_SUBJECT_HEADLINE = re.compile(
    r"\bissues?\s+(?:an?\s+)?(?:public\s+health|food\s+safety)\b"
    r"|\bissues?\s+(?:an?\s+)?(?:alert|notice|warning|advisory|recall)\b"
    r"|\bpublic\s+health\s+alert\b",
    re.IGNORECASE)

#: A Product that OPENS with a bare lowercase function word is the right-hand
#: side of a split headline. Deliberately case-SENSITIVE: "With fresh cheese
#: 140g; ktipiti 175g…" (Recalls row 963) is a real multi-item product list
#: and a capital opener, while a split leaves the word exactly as the
#: headline wrote it mid-sentence — lower case.
_FUNCTION_WORD_PRODUCT = re.compile(
    r"^(for|of|in|on|at|to|by|with|and|that|which|after|from|containing)\b")

#: A value that ENDS in a truncation ellipsis is page debris. A regulator
#: never names a food "… ..." — the search snippet was cut mid-title and
#: stored whole.
_TRUNCATION_ELLIPSIS = re.compile(r"(\.\.\.|\u2026)\s*$")


def _name_field_blockers_2026_10_19(row: Dict[str, Any]) -> List[str]:
    """Company/Brand must be a name; Product must not be the authority."""
    out: List[str] = []
    for field in ("Company", "Brand"):
        value = str(row.get(field) or "").strip()
        if value.lower() in _NAME_SENTINELS:
            continue
        if _has_no_letter(value):
            out.append(
                f"{field} {value!r} contains no letter — a firm name is not a "
                "number; the scraper wrote page debris into a name field")
        elif _is_own_url_host(value, row.get("URL")):
            out.append(
                f"{field} {value!r} is the website that published this "
                "notice, not the recalling firm — that host belongs in "
                "Source, and the firm is named on the notice itself")
        elif _AGENCY_SUBJECT_HEADLINE.search(value):
            out.append(
                f"{field} {value!r} is the authority's own headline with the "
                "agency as its subject, not the recalling firm — the page "
                "<title> was split on a recall verb in the middle of it")
        elif _TRUNCATION_ELLIPSIS.search(value):
            out.append(
                f"{field} {value!r} ends in a truncation ellipsis — that is a "
                "search snippet cut mid-title, not a name")
    product_raw = str(row.get("Product") or "").strip()
    if product_raw and product_raw.lower() not in _NAME_SENTINELS:
        if _FUNCTION_WORD_PRODUCT.match(product_raw):
            out.append(
                f"Product {product_raw[:70]!r} opens with a bare function "
                "word — this is the right-hand side of a split headline, not "
                "a food name")
        if _TRUNCATION_ELLIPSIS.search(product_raw):
            out.append(
                f"Product {product_raw[:70]!r} ends in a truncation ellipsis "
                "— that is a search snippet cut mid-title, not a product")
    product = str(row.get("Product") or "").strip().lower()
    if product and product not in _NAME_SENTINELS:
        for name in _AUTHORITY_OWN_NAMES:
            if name in product:
                out.append(
                    f"Product {str(row.get('Product'))[:70]!r} carries the "
                    f"authority's own name ({name!r}) — the page <title> or "
                    "its site-name suffix was parsed as the product")
                break
    out.extend(_product_is_an_identifier_blockers_2026_10_20(row))
    return out


#: A word: three or more consecutive letters, in any script. Three and not
#: two, because a reference code is letters-and-digits in short runs
#: ("MR10AE", "CR31AD", "PR06") while every food name on the register has at
#: least one three-letter word in it — "x6", "2kg" and "s/ATM" do not.
#:
#: The second alternative is there because three is the wrong floor for a
#: logographic script: Japanese and Chinese write whole foods in two
#: characters (豆腐 tofu, 牛乳 milk, 김치 kimchi) and a two-character product
#: name is a word, not a code. No row in the register needs it today — every
#: CAA (JP), SAMR and MFDS product name on the corpus is longer — so it is a
#: floor for the next one, not a workaround for an existing row.
_A_WORD = re.compile(
    r"[^\W\d_]{3,}"
    r"|[぀-ヿ㐀-䶿一-鿿가-힯]{2,}",
    re.UNICODE)


def _product_is_an_identifier_blockers_2026_10_20(
        row: Dict[str, Any]) -> List[str]:
    """Product must name the food, not identify the carton.

    THE HALF-BUILT RULE. _has_no_letter() above was written on 2026-10-19 for
    Company and Brand — "a firm name is not a number" — and was not applied
    to Product. The very next morning the register published, Tier 1:

        Date     2026-10-19          Source   RappelConso (FR)
        Company  'Filet de Poulet'   Product  '484565'
        URL      rappel.conso.gouv.fr/fiche-rappel/23842/interne

    '484565' is the fiche's "Modèles ou références" value. Rule 6g already
    asks whether Product holds a letter OR a digit, so a bare reference
    number satisfies it; nothing asked for a letter. A subscriber reading
    "484565" cannot tell that the recall is marinated chicken.

    THE SECOND SHAPE is the same field holding several codes, which defeats
    both the no-letter test and the bare-code regex in
    tests/test_product_is_not_a_bare_code.py (its pattern anchors on ONE
    code and a comma is not in its tail class):

        Product 'mr10ae, mr41ck'         fiche 23850 (PUBLISHED, Tier 1)
        Product 'cr31ad, cr30ac, ...'    fiche 23849 (Pending, 22 codes)
        Product 'x6 330g'                fiche 22635 (PUBLISHED 2026-06-26)

    So the test is "does Product contain a word", not "does it contain a
    letter" — the letter test alone still admits 'mr10ae, mr41ck'.

    MEASURED BEFORE WIRING IT IN, over the whole workbook: the word test
    refuses 3 of 2104 published rows (the three above, all repaired in the
    same upload), 1 of 27 Pending rows (fiche 23849, already refused on
    'Company is empty'), and 6 rows that are already in the archives. Zero
    good rows. Non-Latin scripts pass: ``[^\\W\\d_]`` is Unicode-aware, so a
    Japanese, Greek or Cyrillic product name has words like any other.
    """
    out: List[str] = []
    product = str(row.get("Product") or "").strip()
    if not product or product.lower() in _NAME_SENTINELS:
        return out
    if _has_no_letter(product):
        out.append(
            f"Product {product[:60]!r} contains no letter — a product name "
            "is not a reference number; the scraper wrote the notice's "
            "model/reference field into Product instead of the food")
    elif not _A_WORD.search(product):
        out.append(
            f"Product {product[:60]!r} is identifier codes only — it has no "
            "word in it, so it cannot tell a reader which food to avoid; "
            "read the food name off the notice's own heading")
    return out


def publish_blockers(row: Dict[str, Any]) -> List[str]:
    """Return every reason this row must not be published. Empty == publishable.

    Deterministic and offline by construction: no network, no model, no quota.
    Each rule below corresponds to a defect actually found in published data.
    """
    problems: List[str] = []

    # 1. Pathogen — this is a pathogen/hazard recall database. A row without
    #    one is either out of scope or a failed extraction. This alone rejects
    #    the car, the bath toy, the lamp oil and the sports bottle.
    if _blank(row.get("Pathogen")):
        problems.append(
            "Pathogen is empty — a hazard database row must name its hazard "
            "(this rule rejects non-food consumer-product recalls that arrive "
            "through RappelConso's other categories)")

    # 2. Reason must describe the hazard, never be a bare identifier.
    reason = str(row.get("Reason") or "").strip()
    if _blank(reason):
        problems.append("Reason is empty")
    elif _ID_ONLY_REASON.match(reason):
        problems.append(
            f"Reason is only a reference number ({reason!r}) — the hazard is "
            "not described. 'Recall ID 842632' was the extractor prompt's own "
            "worked example and leaked onto unrelated recalls")

    # 2b. The regulator is not the recalling firm (2026-10-11). Food Standards
    #     Scotland's news item on the Ukrainian-eggs alert reached Pending
    #     with Company = Brand = "FSS and FSA" and was promoted: the reviewer's
    #     regulator-name check knows full names, not acronyms, and the offline
    #     promoter asks only this gate. A Company made of nothing but agency
    #     acronyms names no firm.
    _co = str(row.get("Company") or "").strip()
    if _co and _only_agency_acronyms(_co):
        problems.append(
            f"Company {_co!r} is the regulator, not the recalling firm")

    # 2c. A surveillance bulletin is not a recall (2026-10-16, AGES radar).
    problems.extend(_bulletin_blockers(row))

    # 2d. Alert-year mismatch, non-food consumer product, section heading
    #     as Company (2026-10-17).
    problems.extend(_shape_blockers_2026_10_17(row))

    # 2e. The reviewer's FULL-NAME regulator check, ported (2026-10-19).
    problems.extend(_name_field_blockers_2026_10_19(row))

    # 3. Controlled vocabularies, and free prose leaking into them.
    region = str(row.get("Region") or "").strip()
    if region and region not in VALID_REGIONS:
        problems.append(
            f"Region {region!r} is not one of {sorted(VALID_REGIONS)}")
    # Prose leakage is only a blocker in Region, which is a CONTROLLED
    # vocabulary. In Company an honest "(not specified in FAVV notice)" is
    # better than an invented name — that is a disclosure, not a defect, and
    # blocking it would push the enricher back toward fabricating.
    region_lc = region.lower()
    if region_lc and any(marker in region_lc for marker in _PROSE_MARKERS):
        problems.append(
            f"Region contains free prose rather than a value "
            f"({region[:60]!r})")

    # 4. Required identity fields.
    for field in ("Company", "Product", "Class", "Date", "Source", "URL"):
        if _blank(row.get(field)):
            problems.append(f"{field} is empty")

    # 5. Date shape. Value-range checks stay with merge_master's
    #    _MIN_VALID_DATE; this only catches malformed dates.
    date = str(row.get("Date") or "").strip()
    if date and not re.match(r"^\d{4}-\d{2}-\d{2}$", date):
        problems.append(f"Date {date!r} is not YYYY-MM-DD")

    # 6. URL must point at a specific notice, not a regulator landing page.
    url = str(row.get("URL") or "").strip()
    if url:
        if not url.startswith(("http://", "https://")):
            problems.append(f"URL {url[:60]!r} is not absolute")
        else:
            tail = url.split("?", 1)[0].split("#", 1)[0]
            after_host = tail.split("://", 1)[-1]
            path = ("/" + after_host.split("/", 1)[1]) if "/" in after_host else ""
            path = path.rstrip("/").lower()
            if _is_landing_path(path):
                problems.append(
                    f"URL is a regulator landing page, not a recall notice "
                    f"({url[:80]!r})")

            # 6a-bis. A REGULATOR'S OWN FEED IS NOT A NOTICE. See
            # url_path_is_a_feed above for the row that found this.
            if url_path_is_a_feed(path):
                try:
                    from pipeline.regulatory_domains import is_regulator_url
                    _on_regulator = is_regulator_url(url)
                except Exception:                            # noqa: BLE001
                    _on_regulator = False
                if _on_regulator:
                    problems.append(
                        f"URL is the regulator's syndication feed, not a "
                        f"per-recall notice ({url[:80]!r}) — a feed is a "
                        f"document listing many recalls, so a row citing it "
                        f"names no recall and its fields are the feed's own "
                        f"channel title")

            # 6b. THE URL MUST BE ON THE REGULATOR'S OWN HOST.
            #
            # Audit 2026-08-09. FSIS recall 015-2026 (City Foods, Inc. /
            # Bea's Best Corned Beef, Listeria) was promoted into Recalls
            # with Source "USDA FSIS" and
            #     URL  https://www.usatoday.com/recalls/meat-and-poultry/...
            # It passed every reviewer, including the final one, and passed
            # this gate, because nothing here looked at the HOST. Three
            # sibling rows for the same recall were sitting in Pending at the
            # same moment carrying the correct fsis.usda.gov address — the
            # pipeline minted four rows for one recall and published the one
            # citing a newspaper.
            #
            # The check itself was not missing. pipeline/verify_urls.py has
            # had HOST_FOR_SOURCE since 2026-08-02 and names this row in one
            # line. But it is a standalone CLI meant for CI, so nothing on
            # the promotion path ever consulted it. A check that exists but
            # is not wired into the gate is a check that does not run.
            #
            # Imported, not copied — today's other finding was a fourth
            # private copy of a hazard table drifting out of sync. The import
            # is lazy because verify_urls imports publish_blockers back.
            #
            # Sources absent from the map are not checked: better silent than
            # wrong, same rule as in verify_urls.
            # 2026-10-26: resolved through allowed_hosts_for_source() rather
            # than the raw-label dict. Two labels in that dict matched no live
            # row any more ('FAVV (BE)', 'Ministero della Salute'), so this
            # gate was not host-checking Belgium or Italy at all, and 26 other
            # labels — 126 published rows — were never in the dict to begin
            # with. The resolver keys on the canonical regulator identity, so
            # a label rename cannot switch the check off again.
            try:
                from pipeline.verify_urls import allowed_hosts_for_source, _host
                _allowed = allowed_hosts_for_source(row.get("Source"))
                if _allowed:
                    _h = _host(url)
                    if not any(host_matches_domain(_h, a) for a in _allowed):
                        problems.append(
                            f"URL host {_h!r} does not belong to Source "
                            f"{str(row.get('Source'))!r} (expected one of "
                            f"{list(_allowed)}) — the row cites a regulator "
                            f"that did not publish it. AFTS publishes "
                            f"official regulator sources only")
            except ImportError:                        # pragma: no cover
                pass


            # 6c. THE URL MUST NOT CITE A DIFFERENT YEAR THAN THE RECALL.
            #
            # Audit 2026-08-13. On 2026-08-12 the North America recall agent
            # answered a 2026 cheese-Listeria row with
            #     .../listeria-announced-top-10-recalls-july-2023#listeria-cheese
            # a real, live, indexed FDA page — about a 2023 round-up. It was
            # blocked only by the agent's own "not in Searx results"
            # fabrication check, which is about invention rather than
            # staleness. A stale page that IS indexed passes that check.
            #
            # pipeline/_url_year.is_year_mismatch existed and would have been
            # the right test, but url_year() only read years from PATH
            # SEGMENTS (/2023/), never from slugs (-2023), so it returned
            # None and the caller is contractually required to treat None as
            # "no opinion". Two checks, both present, neither able to see it.
            # url_year now reads regulator slugs too; this rule wires the
            # result into the gate so it cannot depend on which reviewer ran.
            #
            # Imported, not copied — a fourth private copy of a shared table
            # is how the hazard-class drift happened.
            try:
                from pipeline._url_year import is_year_mismatch as _iym
                _d = row.get("Date")
                if isinstance(_d, str) and len(_d) >= 10:
                    try:
                        _d = _date.fromisoformat(_d[:10])
                    except ValueError:
                        _d = None
                elif hasattr(_d, "year"):
                    _d = _d if not hasattr(_d, "date") else _d.date()
                else:
                    _d = None
                if _d is not None:
                    _why = _iym(_d, url, str(row.get("Source") or ""))
                    if _why:
                        problems.append(
                            f"URL year conflicts with the recall date: {_why} "
                            f"({url[:80]!r}) — a citation must point at THIS "
                            f"recall's notice, not an older page about a "
                            f"similar one")
            except ImportError:                        # pragma: no cover
                pass

    # 6g. A RASFF citation must use the NUMERIC notifId (audit 2026-08-14).
    #
    # webgate.ec.europa.eu/rasff-window/screen/notification/<id> resolves a
    # numeric notifId. Seven rows cited the notification REFERENCE instead
    # — 2026.6859, 2026.4556, 2026.4544, 2026.4543, 2026.4499, 2026.4017,
    # 2026.4025 — and none of those pages loads. An accuracy review found
    # one of the seven by hand; the other six had been sitting since May.
    #
    # The reference form is the harder one to spot precisely BECAUSE it
    # looks right: it is the real notification's real identifier, printed
    # the way RASFF prints it in prose, just not the key the URL path
    # takes. A human reading the sheet sees a plausible RASFF link.
    if url and re.search(r"rasff-window/screen/notification/\d{4}\.\d+", url):
        problems.append(
            f"RASFF URL cites the notification reference, not the numeric "
            f"notifId ({url[:80]!r}) — /notification/<id> resolves a number, "
            f"so this link does not load")

    # 6d. The URL must not be a SEARCH QUERY. See _SEARCH_QUERY_URL above.
    if url and _SEARCH_QUERY_URL.search(url) and not _PINNED_RECORD_URL.match(url):
        problems.append(
            f"URL is a search query, not a recall notice ({url[:80]!r}) — it "
            f"renders today and breaks when the regulator re-indexes, and it "
            f"is not the document that was published")

    # 6d-bis. The URL slug must not EXTEND past the collector's source_id.
    #
    # AUDIT 2026-09-18 — the defect that reached a subscriber's inbox.
    #
    # The official-feed collector stamps the notice's true identifier into
    # Notes as source_id=<agency>-<slug>. FSAI truncates its slugs, so for
    # the Macroom Buffalo Cheese listeria recall the real page is
    #
    #   /food-alerts/recall-of-specific-batch-of-various-macroom-buffal
    #
    # and the row was published carrying
    #
    #   /food-alerts/recall-of-specific-batch-of-various-macroom-buffalo-
    #   cheese-products-due-to-the-presence-of-listeria-monocytogenes/
    #
    # — the truncated slug with the rest of the HEADLINE glued back on. It
    # is well-formed, it reads correctly, it contains the real slug as a
    # prefix, and it is not a page. FSAI serves the alerts listing for it,
    # so the alert email's "view" link took the subscriber to a general
    # index instead of the recall.
    #
    # Reviewer 1 stamped this row "URL confirmed" and the confirmer's
    # provenance check passed, because a prefix match is enough for both.
    # Nothing else in the pipeline compares the URL to the identifier the
    # collector already recorded.
    #
    # A trailing slash, a language segment, an anchor or a short query are
    # all normal; what is not normal is many more characters of slug.
    _sid = re.search(r"source_id=([^\s\]]+)", str(row.get("Notes") or ""))
    if url and _sid:
        _slug = re.sub(r"^[A-Z]{2,6}-", "", _sid.group(1)).lower()
        _low = url.lower()
        if len(_slug) >= 12 and _slug in _low:
            _tail = _low.split(_slug, 1)[1].strip("/")
            _tail = re.sub(r"^(\?|#).*$", "", _tail)
            if len(_tail) > 8:
                problems.append(
                    f"URL slug runs {len(_tail)} characters past the "
                    f"collector's source_id — the identifier is "
                    f"{_slug[-40:]!r} and the URL continues {_tail[:40]!r}. "
                    f"A truncated regulator slug with the rest of the "
                    f"headline appended is not a page; it resolves to the "
                    f"agency's listing")

    # 6d-ter. A JOURNAL ARTICLE IS NOT A RECALL (audit 2026-09-18).
    #
    # The Exa gap finder queued this as a Tier-1 US Salmonella recall:
    #
    #   Company  "Early Release"          <- the EID masthead banner
    #   Brand    "Early Release"
    #   Product  "Multiple Introductions and Cross-Sector Transmission of
    #             Salmonella enterica Serovar Infantis Carrying blaCTX-M-65
    #             Gene, South Korea, 2022-2024 - Volume 32..."
    #   Country  "United States"          <- it is about SOUTH KOREA
    #   Class    "Recall"
    #   URL      wwwnc.cdc.gov/eid/article/32/10/25-1758_article
    #
    # It is an Emerging Infectious Diseases paper. Nothing was recalled by
    # anyone. A literature search phrased as a recall search returns
    # literature, and every downstream check passes: the URL resolves, the
    # page is a real CDC page, and it genuinely does mention Salmonella.
    #
    # Surveillance and outbreak-investigation pages are a different matter
    # and stay in scope — this fires only on the journal article paths.
    _JOURNAL_URL = re.compile(
        r"(wwwnc\.cdc\.gov/eid/article/|/eid/articles?/|"
        r"pubmed\.ncbi\.nlm\.nih\.gov/|ncbi\.nlm\.nih\.gov/pmc/|"
        r"doi\.org/|sciencedirect\.com/|link\.springer\.com/|"
        r"onlinelibrary\.wiley\.com/|journals\.plos\.org/|"
        r"academic\.oup\.com/|/eurosurveillance\.org/content/)", re.I)
    if url and _JOURNAL_URL.search(url):
        problems.append(
            f"URL is a scientific paper, not a recall notice ({url[:80]!r}) — "
            f"a literature search phrased as a recall search returns "
            f"literature, and it passes every other check because the page is "
            f"real and does mention the pathogen")

    # "Early Release", "Volume 32", "Ahead of Print" and friends are journal
    # furniture that lands in Company/Brand when a paper is scraped as a row.
    _JOURNAL_FURNITURE = re.compile(
        r"^\s*(early release|ahead of print|online first|in press|"
        r"volume\s+\d+|issue\s+\d+|preprint)\s*$", re.I)
    for _f in ("Company", "Brand"):
        if _JOURNAL_FURNITURE.match(str(row.get(_f) or "")):
            problems.append(
                f"{_f} is {str(row.get(_f))!r} — journal furniture, not a "
                f"firm. This row is a paper that was scraped as a recall")

    # 6e. Company must be a company, not the page headline. See above.
    if looks_like_a_headline(row.get("Company")):
        problems.append(
            f"Company holds the notice headline, not a company name "
            f"({str(row.get('Company'))[:60]!r}) — the scraper wrote a page "
            f"title into a name field")

    # 6f. Product must be a product, not a fragment of the headline.
    if looks_like_a_fragment(row.get("Product")):
        problems.append(
            f"Product is a fragment of the notice headline "
            f"({str(row.get('Product'))[:60]!r}) — a product name does not "
            f"begin with a causal connector")

    # 6h. A ROW WHOSE PRODUCT AND REASON ARE ONE AGGREGATOR HEADLINE.
    #
    # Added 2026-12-29. _url_guard.row_text_is_an_aggregator_headline was
    # written yesterday for exactly this row and it works — but it is
    # consulted in ONE place, reject_refusal, which only reviewer 1 calls.
    # The row that found it had already escalated PAST reviewer 1 four
    # days earlier:
    #
    #   Pending, "FDA (via Google News)", Date 2026-12-21, Company empty,
    #   Product AND Reason both "Packaged Salad Recalled Over Listeria
    #   Risk—Check Your Fridge - Martha Stewart", Status pending_gap_v2,
    #   URL fda.gov/.../ready-pac-foods-inc-recalls-four-salad-kits-...
    #
    # pending_gap_v2 is not in recall-url-agent's AGENT1_STATUSES, so
    # reviewer 1 never looks at the row again and the new predicate can
    # never fire on it. The confirm agent holds it instead ("no recalling
    # firm on the row"), for ever, and the one thing that would release
    # that hold — writing a Company — is the one thing that would PUBLISH a
    # February-2024 Ready Pac recall into ISO week 52 of 2026. Read on
    # FDA's own page today: that notice is dated 8 February 2024, the firm
    # is Ready Pac Foods, Inc., and the recall the headline describes is
    # organicgirl 16 oz Baby Spring Mix, published in Recalls since
    # 2026-12-19 under its own FDA URL.
    #
    # So the test belongs at the gate, where every row passes whatever its
    # status: a row carrying a feed title in place of both a product and a
    # hazard describes no recall and is not publishable, and filling in the
    # missing firm must not change that. Measured over all five sheets of
    # the 2026-12-29 workbook: true of ONE row, the one above, and of NO
    # row in Recalls or Weekly_Review.
    try:
        from pipeline._url_guard import row_text_is_an_aggregator_headline
    except Exception:                                            # noqa: BLE001
        row_text_is_an_aggregator_headline = None                # type: ignore
    if row_text_is_an_aggregator_headline is not None \
            and row_text_is_an_aggregator_headline(row):
        problems.append(
            f"Product and Reason are one aggregator headline "
            f"({str(row.get('Product'))[:60]!r}) — the row carries a news "
            f"feed title in place of a product and a hazard, so it "
            f"describes no recall; filling in the firm cannot repair it")

    # 6g. Product must name something. Added 2026-09-27 after an operator
    #     spotted it on the live dashboard: RappelConso fiche 23602 (Super U
    #     de Truchtersheim, Listeria monocytogenes, 2026-09-25) is published
    #     with Product exactly "//". It passed every check above — it is not
    #     blank, it is not a headline fragment, it does not begin with a
    #     causal connector — because nothing asked whether it contains a
    #     single letter or digit.
    #
    #     A row whose Product is punctuation tells a subscriber nothing about
    #     what to avoid, which is the one thing a recall notice is for. The
    #     rule is deliberately narrow: at least one alphanumeric character,
    #     in any script, so Greek, Cyrillic, Chinese and Japanese product
    #     names all pass unchanged.
    _prod = str(row.get("Product") or "").strip()
    if _prod and not any(ch.isalnum() for ch in _prod):
        problems.append(
            f"Product contains no letter or digit ({_prod[:40]!r}) — it names "
            f"no product, and a recall row that cannot say what to avoid is "
            f"not publishable")

    #  6f-ter. …AND IT MUST NOT BE THE NAME OF THE REGULATOR.
    #     2026-09-27: the whole Pending queue was run through this gate to
    #     decide what could be promoted. Exactly ONE row of fifty passed —
    #     and it was the worst row in the queue:
    #
    #         Source "CDC" · Product "CDC" · Pathogen "Salmonella"
    #         Company "Salmonella Outbreaks Linked to Backyard Poultry"
    #         URL cdc.gov/salmonella/outbreaks/saintpaul-04-26/index.html
    #
    #     Every field was populated, so 6f-bis was satisfied ("CDC" has
    #     letters) and no other rule objected. The row is a scraper artifact
    #     whose Product is the agency's own acronym, and the notice is not
    #     even a food recall — it is a Salmonella outbreak from handling live
    #     backyard poultry. A gate that blocks forty-nine rows and admits
    #     that one is not measuring what it thinks it is.
    #
    #     So a Product that is nothing but the publisher's name, an agency
    #     acronym, or the bare word "recall"/"alert" is refused. Tokens are
    #     matched WHOLE and case-insensitively, so real products keep their
    #     names: "FDA-approved gummies", "CDC brand rice" and any product
    #     merely containing an acronym are untouched — only a Product that
    #     IS the token, alone, is rejected.
    _agency_only = {
        "cdc", "fda", "usda", "fsis", "cfia", "efsa", "efet", "aesan",
        "asae", "bvl", "favv", "nvwa", "gis", "mpi", "fsai", "fsa",
        "rasff", "salute", "mattilsynet", "livsmedelsverket", "anses",
        "recall", "alert", "recalls", "alerts", "notification", "advisory",
        "canada.ca", "gov.uk", "unknown", "n/a", "na", "none",
    }
    if _prod and _prod.strip(" .-—·|").lower() in _agency_only:
        problems.append(
            f"Product is the publisher's name or a bare notice word "
            f"({_prod[:40]!r}), not a product — this is the scraper's "
            f"fallback text, and it names nothing a subscriber could avoid")

    # 7. Pathogen and Reason must not describe different hazard classes.
    #    See the 2026-08-02 incident in the module docstring: an invented
    #    "Listeria monocytogenes" sat on a row whose own Reason said
    #    "undeclared allergen (peanuts)", and it reached subscribers because
    #    the only copy of this check lived inside one reviewer's fast path.
    pathogen = str(row.get("Pathogen") or "").strip()
    if pathogen and reason and pathogen_reason_class_mismatch(pathogen, reason):
        problems.append(
            f"Pathogen {pathogen[:40]!r} contradicts Reason "
            f"({sorted(classify_hazard(pathogen))} vs "
            f"{sorted(classify_hazard(reason))}) — one of the two fields is "
            f"not what the source page says")

    # 8. AFTS SCOPE — allergen-only recalls do not belong in this database.
    #
    #    Policy 2026-07-29, and the footer printed on every daily brief:
    #      "Pathogens + biotoxins + mycotoxins + foreign material + pest +
    #       chemical hazards only. Allergen-only, labeling, quality issues
    #       excluded per AFTS scope."
    #
    #    That policy shipped as a ONE-OFF script (pipeline/fix_allergen_rows.py)
    #    that removed two FSANZ rows by exact URL and was never wired into any
    #    gate. Both rows came back. By 2026-08-02 there were SEVEN allergen-only
    #    rows in Recalls, and one of them had been re-promoted carrying an
    #    invented "Listeria monocytogenes" at Tier 1 and mailed to subscribers.
    #
    #    A recall that carries a real hazard AND an allergen issue stays IN
    #    scope — the rule only fires when allergen/labelling is the ONLY class
    #    the row resolves to, across both Pathogen and Reason.
    #
    #    Two of the seven did not resolve to the allergen class at all,
    #    because their Pathogen field is a BARE allergen name with no framing
    #    token: "Peanut" (FSANZ garlic powder, verified — Problem reads "The
    #    presence of an undeclared allergen (Peanut)") and "Sulfites
    #    (undeclared)" (BLV). Bare food names must never go into
    #    HAZARD_CLASS_KEYWORDS — RASFF Reason text carries "category: milk and
    #    milk products" on genuine Listeria notifications — so they are matched
    #    here against the WHOLE Pathogen field only, never as a substring and
    #    never against Reason.
    if pathogen or reason:
        _classes = classify_hazard(pathogen) | classify_hazard(reason)
        # Was `if not _classes and _is_bare_allergen(pathogen)`. The Yopokki
        # row (audit 2026-08-07) got past it: Pathogen "Spoilage" classifies
        # as {"fermentation"}, so _classes was non-empty and this branch never
        # ran — a bare quality term counted as a hazard class of its own.
        # The condition that matters is not "did the PATHOGEN classify" but
        # "does the REASON name a hazard". When the whole Pathogen field is a
        # bare allergen/quality/labelling term and the Reason names no hazard
        # at all, there is no hazard on this row. A genuine fermentation-toxin
        # row — "Cereulide (B. cereus toxin)" — is not a whole-field match and
        # is untouched.
        if _is_bare_allergen(pathogen) and not classify_hazard(reason):
            _classes = {"allergen"}
        # OUT-OF-SCOPE CLASSES (widened 2026-09-07). "fermentation" — which
        # holds the spoilage vocabulary — is now a blocker here too. It was
        # not, and that is why the FSAI Yopokki row ("possible spoilage")
        # passed every deterministic check four times and had to be rejected
        # by hand on each pass: its class set was {"fermentation"}, which is
        # not a subset of {"allergen"}, so this branch never fired. Mould
        # left that bucket on the same day and has its own class, so the two
        # changes belong together: what remains under "fermentation" is
        # spoilage, wild yeast, alcohol and CO2 formation — quality defects
        # the policy excludes.
        if _classes and _classes <= {"allergen", "fermentation"}:
            _named = "allergen/labelling" if _classes <= {"allergen"} else (
                "quality/spoilage" if _classes <= {"fermentation"}
                else "allergen/labelling and quality/spoilage")
            problems.append(
                f"Out of AFTS scope: {_named} is the only hazard "
                "class this row resolves to (policy 2026-07-29, mould moved "
                "into scope 2026-09-07 — allergen-only, labelling and quality "
                "recalls are excluded; pathogens, biotoxins, mycotoxins, "
                "visible mould, foreign material, pest and chemical hazards "
                "only)")

    # 10. THIS IS A FOOD REGISTER. A DRUG RECALL IS NOT A FOOD RECALL.
    #
    #     Found 2026-10-04. On 2026-10-04 the register published
    #
    #       Greenwich Rx | Glutathione Injection | endotoxin | Tier 3
    #       fda.gov/.../greenwich-rx-issues-voluntary-nationwide-recall-
    #       compounded-glutathione-due-elevated-endotoxin-levels
    #
    #     Greenwich Rx is a 503A compounding pharmacy in Tomball, Texas and
    #     the product is a compounded sterile injectable. It is not food. It
    #     passed every rule above: Pathogen was filled ("endotoxin"), Reason
    #     described a hazard, the URL was a real per-notice permalink on the
    #     regulator's own host, and rule 8 only refuses a row whose hazard
    #     classes are a subset of allergen/fermentation — "endotoxin"
    #     resolves to NO class at all, so the subset test was vacuous and
    #     the row sailed through. Rule 1 is the only non-food defence here
    #     and it only catches an EMPTY Pathogen, which is why it stopped the
    #     car and the bath toy but not this.
    #
    #     fda.gov/safety/recalls-market-withdrawals-safety-alerts is one
    #     bucket for food, drugs, devices and cosmetics alike, so the host
    #     and the path prove nothing about which. The row's own words do:
    #     a dosage form that is injected or infused is not eaten, and a
    #     compounding pharmacy is not a food business. Both tests are on
    #     the row's own text — no network, no model.
    #
    #     Deliberately NOT caught here: dietary supplements, which ARE in
    #     scope (the 2026-05-12 undeclared-pharmaceutical expansion exists
    #     for exactly those), and a food recalled by a firm that happens to
    #     have "Pharma" in its name. Hence the dosage form, not the word
    #     "drug".
    _nonfood = _non_food_drug_blockers(row)
    problems.extend(_nonfood)

    # 10b. A CORRECT HAZARD WORD DOES NOT MAKE A FOOD ROW (2026-11-06).
    #
    #      Rule 10 above catches the shape where the product is a medicine.
    #      The NKFH electric shaver of 2026-11-03 is the other shape: an
    #      appliance whose batteries hold too much mercury to throw away.
    #      Pathogen was filled, and filled CORRECTLY — mercury is the word
    #      on the page, and mercury in food is in scope — so rule 1's
    #      empty-Pathogen test, the only non-food defence that stopped the
    #      2026-08-01 passenger car and bath toy, was vacuous here. See the
    #      measurement note above _NON_FOOD_APPLIANCE_MARKERS.
    problems.extend(_non_food_appliance_blockers(row))
    #      A MOTOR VEHICLE IS NOT A FOOD (2026-12-13). The Honda airbag
    #      recall that found it is named above _NON_FOOD_VEHICLE_MARKERS_ANY.
    problems.extend(_non_food_vehicle_blockers(row))

    # 10b-ii. A CLEANING PRODUCT IS NOT A FOOD EITHER (2026-11-22).
    #      The durable-goods list above and the cosmetics list beside it
    #      were both vacuous on the NKFH Bactador enzyme cleaner published
    #      on 2026-11-22. See _NON_FOOD_HOUSEHOLD_PRODUCT_MARKERS.
    problems.extend(_non_food_household_product_blockers(row))

    # 10b-iii. THE REGULATOR'S OWN SUB-CATEGORY SAYS ANIMAL FEED
    #      (2026-12-27). Nine livestock-feed rows published on 2026-12-24
    #      are named above _SUBCATEGORY_NOTE. A JEWELLERY WARNING IS NOT A
    #      FOOD RECALL either; the NVWA necklace that found it is named
    #      above _NON_FOOD_WORN_ITEM_MARKERS.
    problems.extend(_animal_feed_blockers(row))
    problems.extend(_non_food_worn_item_blockers(row))

    # 10b-iii. A FIRM NAME NEVER CARRIES A CALENDAR DATE (2026-11-22).
    #      See _DATE_IN_A_NAME for the Étang de Thau row and the
    #      measurement over all 7,460 rows of that morning's workbook.
    problems.extend(_dated_sentence_firm_blockers(row))

    # 10c. THE HAZARD MUST BE REACHABLE BY AN ALERT (2026-11-07).
    problems.extend(_unreachable_hazard_blockers(row))

    # 11. SOURCE NAMES THE REGULATOR, NEVER THE MIRROR THAT SURFACED IT.
    #
    #     Same morning, same pass: the register published
    #
    #       Source: "FDA (via Google News)"
    #
    #     for a Sierra Nevada Cheese row whose URL was an FDA outbreak
    #     INVESTIGATION page, carrying a Date of 2026-09-01 that appears
    #     nowhere on that page — it was read off the "september-2026" in the
    #     slug — while the firm's own recall notice was already published
    #     with the correct date of 2026-09-29. The discovery channel belongs
    #     in Notes, where every other collector puts it; in Source it breaks
    #     tools/monitored_sources.py (the dashboard's "Sources monitored"
    #     tile counts a source that is not a source) and it hides that the
    #     provenance is a news mirror rather than the authority.
    source = str(row.get("Source") or "").strip()
    _mirror = _MIRROR_IN_SOURCE.search(source)
    if _mirror:
        problems.append(
            f"Source {source[:60]!r} names a discovery channel "
            f"({_mirror.group(1)!r}) and not just the regulator — the mirror "
            "belongs in Notes; Source is the authority that published the "
            "notice")

    # 12. A SOURCE LABEL NOTHING CAN HOST-CHECK IS NOT A SOURCE.
    #
    #     THE NINTH RECURRENCE (2026-10-31). The ANVISA KF Embutidos
    #     linguiça recall of 2026-10-28 published with Source "National
    #     Authority" — pipeline/gap_finder_tavily's placeholder for
    #     "host known, agency not", mapped to gov.br, which is the whole
    #     Brazilian government. The consequences are the same three every
    #     time: _source_canon returns kind='unknown', so the label reaches
    #     no id in verify_urls.HOST_FOR_CANONICAL_SOURCE and NOTHING CHECKS
    #     that the row cites the regulator it names; the coverage
    #     denominator counts it as its own independent observer; and
    #     tools/monitored_sources does not count it, so the dashboard's
    #     "Sources monitored" tile is short by one.
    #
    #     The previous repairs are on the record in
    #     pipeline/_source_canon.CANONICAL and merge_master.SOURCE_ALIASES:
    #
    #         2026-10-03  Czechia   "SZPI"                found in Recalls
    #         2026-10-04  Italy     "Salute"              found in Recalls
    #         2026-10-07  Hungary   "NÉBIH"               found in Recalls
    #         2026-10-26  six registry labels             found in Recalls
    #         2026-10-27  NZ        "MPI NZ"              found in Recalls
    #         2026-10-27  thirty remaining registry labels
    #         2026-10-31  Brazil    "National Authority"  found in Recalls
    #
    #     EVERY ONE WAS FOUND BY A ROW THAT HAD ALREADY PUBLISHED, and
    #     every repair was a vocabulary addition: one more alias for
    #     whichever authority bit that morning.
    #     tests/test_every_collector_table_label_is_a_registry_label closed
    #     the tables, and this label is in that test's own NOT_A_REGULATOR
    #     set, described there as "a lead, never a Source on a Recalls row".
    #     Nothing enforced the sentence. This rule is that enforcement: a
    #     label with no host allow-list cannot publish at all, so the tenth
    #     invented label is a blocked row instead of a silent gap.
    #
    #     Deliberately NOT blocked: news and aggregator labels, which carry
    #     their own kind, and the ids exempted by name in
    #     verify_urls.NOT_A_REGULATOR_SOURCE — that exemption stays a
    #     decision on the record rather than an accident of spelling.
    #
    #     IT ASKS THE QUESTION AFTER THE WRITER'S OWN NORMALISATION, not
    #     before. The ~40 fleet configs and the collector tables write a
    #     BARE authority name on purpose — "FSANZ", "BLV", "FSAI" — and
    #     merge_master turns those into the registry label at write time,
    #     through SOURCE_ALIASES and the generic registry_source_label
    #     rule. A first cut of this rule read the raw label and blocked
    #     three such rows that would have promoted perfectly well (the
    #     FSANZ Maria's Pasta row then in Pending, and the FSAI fixture in
    #     tests/test_dedup). So the rule resolves the label the same two
    #     ways the writer does, and fires only on a label that NOTHING can
    #     resolve. That is also what keeps it narrow: it costs a correct
    #     row nothing, and it refuses only an invented one.
    if source:
        try:
            _hosts = _resolved_source_hosts(source, row.get("Country"))
        except Exception:                               # pragma: no cover
            _hosts = ()                     # a broken import stays silent
        if _hosts is None:
            problems.append(
                f"Source {source[:60]!r} resolves to no known regulator, so "
                "no host allow-list exists and nothing can check that this "
                "row cites the authority it names. Use the registry's own "
                "label from tools/monitored_sources.SOURCES, or give the "
                "writer an alias in merge_master.SOURCE_ALIASES and the "
                "identity in _source_canon.CANONICAL — a placeholder label "
                "is not a source")

    # 9. Company must not carry the page's status banner. FSANZ prepends
    #    "UPDATED DD.MM.YY | " to the <h1> of an amended alert, and a
    #    "Company - Product" title split folds it straight into Company.
    company = str(row.get("Company") or "").strip()
    if company and _TITLE_STATUS_PREFIX.match(company):
        problems.append(
            f"Company starts with a page status banner ({company[:50]!r}) — "
            f"the regulator's <h1> prefix was parsed as part of the name")

    return problems


def strip_title_status_prefix(value: Any) -> Any:
    """Remove a leading regulator status banner from a Company string.

    Identity for anything that does not carry one, so it is safe to run over
    every row on every write.
    """
    if not isinstance(value, str):
        return value
    cleaned = _TITLE_STATUS_PREFIX.sub("", value).strip()
    return cleaned if cleaned else value


def is_publishable(row: Dict[str, Any]) -> bool:
    """Convenience wrapper — True when the row violates no rule."""
    return not publish_blockers(row)
