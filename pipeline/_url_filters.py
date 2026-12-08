"""pipeline/_url_filters.py — single source of truth for URL classification.

WHY THIS MODULE EXISTS (audit 2026-05-06)
==========================================
Before this module, FSIS had FOUR places that maintained their own
"is this URL a generic listing/search/category page" filter:

  1. pipeline/merge_master.py       _GENERIC_URL_PATTERNS    (regex list)
  2. pipeline/gap_finder_tavily.py  _is_generic_url + _KNOWN_REGULATOR_LANDINGS
  3. pipeline/gap_finder_exa.py     imports from gap_finder_tavily (OK)
  4. pipeline/gap_finder_gemini.py  bad_substrings tuple in _post_filter_recalls

The four lists drifted apart. The 2026-05-05 audit found that
merge_master had been updated with 11 new patterns (search/site,
recherche?, page/N, etc.) but gap_finder_tavily and gap_finder_gemini
had not. Net effect: search-result-shell URLs (CFIA /search/site,
FSANZ /circulars/notification-circular-) sailed past the gap-finders'
own filters, got written to Pending, consumed reviewer slots, then
got rejected at merge_master's validate_pending_row gate days later.

This module hoists every filter to a single canonical implementation.
All callers import from here. Drift impossible.

PUBLIC API
==========
    is_generic_url(url) -> bool
        True if URL is a known generic listing / search / disease /
        transparency / pagination / circular page. False otherwise.

    KNOWN_REGULATOR_LANDINGS    frozenset[str]
        Whitelisted-domain bare landing pages that pass HOST_TO_SOURCE
        but are never specific recalls. Compared canonical (no trailing
        slash, no query, no fragment, lowercased).

    GENERIC_URL_PATTERNS        tuple[str]
        The regex patterns merge_master.validate_pending_row uses. Kept
        public so merge_master can iterate them; everyone else should
        use is_generic_url() instead.

CONTRACT FOR FUTURE EDITS
=========================
- Every new pattern added here is automatically picked up by every
  caller. No need to update gap_finder_tavily.py, gap_finder_gemini.py,
  daily_recall_search.py, scrapers/north_america/cfia.py, or
  scrapers/north_america/fda_press.py separately.
- Adding regulator-specific landing pages: append to
  KNOWN_REGULATOR_LANDINGS as a tuple of canonical URLs (lowercased,
  no trailing slash).
- Adding pattern matches: append to GENERIC_URL_PATTERNS as a regex
  string (will be compiled lazily). Use \\b for word boundaries.
- All matching is case-insensitive (the URL is lowered before matching).
"""
from __future__ import annotations
import re
from typing import Optional
from urllib.parse import urlsplit


# ─────────────────────────────────────────────────────────────────────────
# Whitelisted regulator landing pages — these return HTTP 200, live on a
# whitelisted host, but are NEVER specific recall pages. Compared against
# the URL stripped of query string, fragment, and trailing slash, lowered.
# ─────────────────────────────────────────────────────────────────────────
KNOWN_REGULATOR_LANDINGS = frozenset({
    # FSANZ (Australia)
    "https://www.foodstandards.gov.au/food-recalls",
    "https://www.foodstandards.gov.au/food-recalls/recalls",
    "https://www.foodstandards.gov.au/food-recalls/recall-alert",  # Tavily Row 10 leak (audit 2026-05-06)
    "https://www.foodstandards.gov.au/consumer/safety/recalls",
    # FDA (USA)
    "https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts",
    "https://www.fda.gov/safety/recalls",
    "https://www.fda.gov/food/recalls-outbreaks-emergencies",
    # USDA FSIS
    "https://www.fsis.usda.gov/recalls",
    "https://www.fsis.usda.gov/recalls-alerts",
    # CFIA (Canada) + search shells
    "https://recalls-rappels.canada.ca/en",
    "https://recalls-rappels.canada.ca/fr",
    "https://recalls-rappels.canada.ca/en/search/site",
    "https://recalls-rappels.canada.ca/fr/search/site",
    "https://recalls-rappels.canada.ca/en/recherche",
    "https://recalls-rappels.canada.ca/fr/recherche",
    "https://inspection.canada.ca/food-recall-warnings-and-allergy-alerts",
    # FSA (UK)
    "https://www.food.gov.uk/news-alerts",
    "https://www.food.gov.uk/about-us/recalls-and-alerts",
    # FSAI (Ireland)
    "https://www.fsai.ie/news-and-alerts/food-alerts",
    "https://www.fsai.ie/news-alerts/food",                  # Tavily Row 7 leak (audit 2026-05-06)
    "https://www.fsai.ie/news-and-alerts",
    "https://www.fsai.ie/news-and-alerts/latest-news",
    "https://www.fsai.ie/consumer-advice",                   # advice section root
    # RappelConso (FR)
    "https://rappel.conso.gouv.fr",
    "https://rappel.conso.gouv.fr/recherche",
    # AESAN (Spain), AGES (Austria), AFSCA (Belgium), NVWA (Netherlands)
    "https://www.aesan.gob.es/aecosan/web/seguridad_alimentaria/subseccion/alertas_alimentarias.htm",
    # AESAN "otras alertas" directory — Tavily/gap-finder leak (audit 2026-05-21,
    # surfaced "Alertas alimentarias de interés para toda la población" as a
    # fake company because the page section heading was extracted as the entity).
    "https://www.aesan.gob.es/aecosan/web/seguridad_alimentaria/subseccion/otras_alertas_alimentarias.htm",
    "https://www.ages.at/konsument/lebensmittelwarnungen",
    # AGES moved its product-warning section to /mensch/ at some point
    # before 2026-10; the listing root and its English twin were never
    # added beside the old /konsument/ path. Read today: the listing is
    # the index of every Austrian warning, food and non-food, and is the
    # page the per-product URLs
    # (/mensch/produktwarnungen-produktrueckrufe/produkt/<slug>) hang off.
    "https://www.ages.at/mensch/produktwarnungen-produktrueckrufe",
    "https://www.ages.at/en/human/product-warnings-product-recalls",
    "https://www.afsca.be/professionnels/publications/communications/rappels",
    "https://www.nvwa.nl/onderwerpen/voedselveiligheid/veiligheidswaarschuwingen",
    # Ministero della Salute (IT) — the food "avvisi e richiami" LISTING
    # index. Added 2026-11-23 after the Italian gap finder put it into
    # Weekly_Rejected again at 06:45 UTC (Product "Avvisi e richiami di
    # prodotti alimentari", discovered via ilmessaggero.it), where it
    # collided on the dedup key with the PUBLISHED row of 2026-04-14 (La
    # Vacje Salumerie Snc, Salame Nostrano, Listeria) and held
    # tests/test_a_recall_is_not_both_published_and_rejected red. The
    # morning fix of 2026-11-18 annotated the Rejected copy; the shape came
    # straight back because the URL itself was never refused. The published
    # row cites this index because a URL FIX on 2026-05-01 swapped a
    # news-mirror URL for it — see KNOWN_UNFIXED in
    # tests/test_section_index_url_is_not_a_recall.py.
    "https://www.salute.gov.it/new/it/avvisi/avvisi-e-richiami-di-prodotti-alimentari",
    # MPI New Zealand
    "https://www.mpi.govt.nz/food-safety-home/food-recalls",
    # CFS Hong Kong — multiple listing variants (Tavily/Exa Row 4 leak, audit 2026-05-08)
    "https://www.cfs.gov.hk/english/whatsnew/whatsnew_fa/whatsnew_fa.html",
    "https://www.cfs.gov.hk/english/rc/subject/fi_list.html",
    "https://www.cfs.gov.hk/english/whatsnew/whatsnew_fa",
    "https://www.cfs.gov.hk/english/whatsnew/whatsnew_act",
    "https://www.cfs.gov.hk/english/programme/programme_rafs/programme_rafs.html",
    # SFA Singapore — risk-at-a-glance is educational, not recall (audit 2026-05-08)
    "https://www.sfa.gov.sg/food-safety-tips/food-risk-concerns/risk-at-a-glance",
    "https://www.sfa.gov.sg/food-safety-tips",
    "https://www.sfa.gov.sg/food-information/recall",
    # RASFF Window (EU) — SPA shells
    "https://webgate.ec.europa.eu/rasff-window",
    "https://webgate.ec.europa.eu/rasff-window/screen",
    "https://webgate.ec.europa.eu/rasff-window/screen/search",
    "https://webgate.ec.europa.eu/rasff-window/screen/consumers",
    "https://webgate.ec.europa.eu/rasff-window/screen/list",
})


# ─────────────────────────────────────────────────────────────────────────
# Generic-listing patterns — regex strings. Compiled lazily on first use.
# Mirrors merge_master._GENERIC_URL_PATTERNS exactly. Keep in sync.
# ─────────────────────────────────────────────────────────────────────────
GENERIC_URL_PATTERNS = (
    r"vertexaisearch\.cloud\.google",        # Gemini grounding redirect
    r"fsai\.ie/news-alerts/food\?page=",     # FSAI paginated listing
    r"rasff-window/screen/list\?",           # RASFF list page
    r"quebec\.ca/.*/listeriosis",            # Quebec disease info
    r"quebec\.ca/.*/animal-disease",         # Quebec animal disease info
    r"quebec\.ca/.*/food-recalls$",          # Quebec generic recalls page
    r"regulatory-transparency-and-openness", # CFIA transparency pages
    r"food-safety-investigations/$",         # CFIA investigation index
    r"/categorie/[\d/]+/?$",                 # RappelConso category index
    r"/rubrik/[^/]+/?$",                     # produktwarnung.eu rubrik
    # ── A REGULATOR'S OWN SECTION INDEX (morning fix 2026-11-23) ──────────
    # On 2026-11-23 at 00:14 UTC the DDGS gap finder queued, and the offline
    # promoter published into Recalls at 04:27 UTC:
    #
    #     Date      2026-11-13
    #     Source    Ministero della Salute (IT)
    #     Company   'Ministero della Salute'
    #     Brand     'Ministero della Salute'
    #     Product   'Norme e atti'
    #     Pathogen  'Listeria monocytogenes'
    #     Tier      1
    #     URL       https://www.salute.gov.it/new/it/sezione/norme-e-atti/
    #     Notes     "Regolamento (UE) 2024/2895 ... per quanto riguarda
    #                Listeria monocytogenes negli alimenti pronti al consumo
    #                - Indicazioni per l'applicazione nell'ambito dei
    #                controlli ufficiali (0.4 Mb)"
    #
    # "Norme e atti" is Italian for "Rules and acts". The page is the
    # ministry's LEGISLATION section index, and the document the Notes
    # quote is guidance on applying Reg. (EC) 2073/2005 — a law, not a
    # recall. R2 (a real regulatory action) and R3 (the regulator's own
    # per-recall URL) both fail, and the row reached Tier 1 of the public
    # register and week 46's report.
    #
    # The list already knew the Spanish (/subseccion/<x>.htm, in
    # _gap_finder_guards) and the produktwarnung.eu (/rubrik/<x>/) forms of
    # exactly this shape. The Italian, Portuguese, German, Polish, Croatian
    # and English ones were missing — nafdac.gov.ng/category/recalls-and-
    # alerts/ is the same page in English and sits in Rejected four times
    # over, caught further downstream each time.
    #
    # MEASURED against the whole 2026-11-23 workbook — Recalls 2486,
    # Pending 16, Weekly_Review 2, Weekly_Rejected 165, Rejected 4651 — this
    # pattern matches the row above, its Weekly_Review copy, and the four
    # archived NAFDAC copies. Nothing else, in any sheet. It does not touch
    # /fiche-rappel/<id>/, /produkt/<slug>, /alertas/<id>, /alert/<id> or
    # /alert-recall/<slug>.
    r"/(?:sezione|sezioni|secci[oó]n|seccion|se[cç][aã]o|rubrique|"
    r"kategorie|kategoria|kategorija|categoria|category|"
    # ── A REGULATOR'S OWN TOPIC INDEX (morning fix 2026-12-03) ───────
    # The same shape as the section index above, under the other word
    # regulators use for it. salute.gov.it/new/it/tema/<slug>/ is the
    # Italian ministry's standing TOPIC page — "tema" is Italian for
    # theme/topic — and the DDGS gap finder queued
    #   /new/it/tema/valutazione-e-comunicazione-del-rischio-alimentare/
    # ("Food-risk assessment and communication") into Pending with the
    # page heading cut mid-title as the Product, "Valutazione e
    # comunicazione del ...", and Regulation (EU) 2024/2895 — a rule
    # change — as the Reason. The 2026-12-01 morning fix rejected it with
    # that reason written in. The gap finder queued THE SAME URL again at
    # 00:11:41Z the next night, because nothing refuses the URL itself,
    # and the re-queued row held
    # tests/test_an_agency_headline_is_not_a_firm_and_a_food.py red on
    # main this morning. A rejection that has to be repeated nightly is
    # not a filter.
    #
    # MEASURED against the whole 2026-12-03 workbook — Recalls 2618,
    # Pending 9, Weekly_Review 135, Weekly_Rejected 1228, Rejected 4661 —
    # the topic alternation matches exactly three rows, all of them this
    # shape and none of them a recall: Pending[6] and Rejected[4662] (the
    # row above, queued and rejected) and Rejected[222]
    # (/new/it/tema/sistema-di-controllo-della-sicurezza-alimentare,
    # "Food-safety control system", archived 2026-06-08). It matches no
    # published row, and it does not touch /fiche-rappel/<id>/,
    # /produkt/<slug>, /alertas/<id>, /alert/<id>, /alert-recall/<slug>
    # or any /new/sites/default/files/... recall PDF.
    r"tema|temi|thema|themen|theme|themes|topic|topics|argomento|argomenti"
    r")/[^/?#]+/?$",
    # ── A REGULATOR'S HELP, CONTACT OR FAQ PAGE (morning fix 2026-12-03)
    #
    # Not a listing and not a section index: a help page. It was the one
    # shape in this family nothing refused, and on 2026-11-21 it reached
    # the PUBLIC REGISTER. Recalls[119] was published as
    #
    #     Date     2026-11-21
    #     Source   AGES (AT)        Country  Austria   Tier 2
    #     Company  Parmentine       Product  "Fried potatoes"
    #     Pathogen Glycoalkaloids exceeding limit
    #     URL      https://www.ages.at/mensch/produktwarnungen-
    #              produktrueckrufe/kontakte-faq
    #
    # That URL is AGES's "Produktwarnungen & Produktrückrufe - Kontakte &
    # FAQ" page — read today, its own meta description is "Hier finden Sie
    # wichtige Kontakte sowie Fragen & Antworten zu den AGES
    # Produktwarnungen". It is the same page for every recall, so it
    # cannot identify one, and it collected unrelated rows: the FAQ URL is
    # also on Weekly_Rejected[494], a Wittenseer Quelle soft-drink row,
    # and on five further archive rows whose Product is the page title
    # itself, "Produktwarnungen Kontakte & FAQ". Seven rejections of this
    # one URL, and one publication.
    #
    # MEASURED against the whole 2026-12-03 workbook, the help/contact
    # alternation matches exactly twelve rows and every one is a help,
    # contact or "about this disease" page, never a recall: Recalls[119]
    # and its Weekly_Review[120] copy; Weekly_Rejected[72] and [494];
    # Rejected[489], [1098], [1568], [4083] and [4176] (all the same AGES
    # FAQ page); Rejected[3545] (livsmedelsverket.se/om-oss/kontakt/);
    # and Rejected[105] and [4427] (cdc.gov/<organism>/about/index.html).
    # Recalls[119] is removed from the register by
    # tools/repair_2026_12_03.py in the same pass, so after today this
    # pattern matches no live row at all.
    #
    # DELIBERATELY NARROW. The segment must be the help word itself (an
    # optional -suffix is allowed, for "kontakte-faq" and "about-us"), and
    # it must be the last path segment, or the one before a bare
    # index.html — which is the CDC shape, /<organism>/about/index.html.
    # "faq" inside a longer word, and a recall slug that merely contains
    # "contact" or "about", do not match.
    r"/(?:kontakte[-_]?faq|faqs?|kontakte?|contacts?|contatti|contacto|"
    r"about|about[-_]us|ueber[-_]uns|hilfe|help)(?:[-_][^/?#]*)?"
    r"(?:/index\.html?)?/?$",
    r"/news-and-alerts/food-alerts/?$",      # FSAI alerts root
    r"/safety/recalls-market-withdrawals-safety-alerts/?$",  # FDA root
    r"/animal-veterinary/news-events/outbreaks-and-advisories/?$",  # FDA pet root
    # ── FDA IMPORT ALERTS ARE NOT RECALL NOTICES (morning fix 2026-12-08) ─
    #
    # An FDA Import Alert page (accessdata.fda.gov/cms_ia/importalert_<n>.html)
    # is a standing "Detention Without Physical Examination" instruction to
    # FDA field staff: a Red List of firms and countries, revised in place,
    # with no recalled product, no lot and no single recall event. It is a
    # listing page in exactly the sense this module means, and until today
    # nothing in the repo said so.
    #
    # THE ROW THAT FOUND THIS. A Pending row carried
    # https://www.accessdata.fda.gov/cms_ia/importalert_1185.html with
    # Company "Import", Product "16-138" (the alert number), Pathogen
    # "Listeria monocytogenes" and Tier 1. The page was read on 2026-12-08:
    # its heading is "Import Alert 16-138", type DWPE, published 09/02/2026,
    # products "Various seafood products", and it names NO Listeria at all —
    # the hazard on the row was not on the page. Reviewer 1 had already
    # rejected the same URL once ("The URL is for a general import alert on
    # seafood products"); that wording matches no terminal marker in
    # merge_master._TERMINAL_REJECTION_MARKERS, so the archived verdict was
    # retryable and a gap finder queued the identical URL again. Refusing the
    # shape here stops it at every caller instead of re-litigating the
    # verdict: is_generic_url() is read by the gap finders and by
    # merge_master.validate_pending_row.
    #
    # Deliberately narrow: the cms_ia path (import alerts and their index)
    # and the bare IRES search root only. An IRES deep link that carries a
    # query identifies one enforcement report and is left alone.
    r"accessdata\.fda\.gov/cms_ia/",             # FDA import alerts (DWPE)
    r"accessdata\.fda\.gov/scripts/ires/?$",     # FDA IRES search root
    # CFIA recalls landing page (any locale path or bare host)
    r"recalls-rappels\.canada\.ca/(?:fr|en)/?$",
    r"recalls-rappels\.canada\.ca/?$",
    # FDA share-link wrapper duplicates
    r"/safety/recalls-market-withdrawals-safety-alerts/voluntary-recall\?permalink=",
    # 2026-05-05 audit additions
    r"/search/site",                                # CFIA "advanced search"
    r"/search\?",                                   # generic search query
    r"/recherche\?",                                # French generic search
    r"/recherche/",                                 # French search path
    r"/buscador",                                   # Spanish search
    r"/suche\?",                                    # German search
    r"/page/\d+/?(?:$|\?)",                         # /page/50/, /page/2/?...
    r"\bpage=\d+",                                  # ?page=50
    r"/notification-circulars?/?$",
    r"/notification-circulars?/index",
    r"/circulars?/notification-circular-",          # FSANZ circular ID
    r"/bulletins?/?$",
    r"/news-circulars?/?$",
    # 2026-05-08 audit additions (Tavily/Exa garbage suppression)
    r"sfa\.gov\.sg/food-safety-tips/food-risk-concerns/",     # SFA educational
    r"sfa\.gov\.sg/food-information/?$",                       # SFA listing root
    r"cfs\.gov\.hk/.*/whatsnew_fa/?$",                         # CFS HK what's new index
    r"cfs\.gov\.hk/.*/fi_list\.html",                          # CFS HK food incidents list
    r"cfs\.gov\.hk/.*/programme_rafs",                         # CFS HK RAFS programme root
    r"/risk-at-a-glance",                                      # any-regulator risk-explainer pages
)

# Lazy-compiled cache
_compiled_patterns: Optional[tuple] = None


def _compiled():
    global _compiled_patterns
    if _compiled_patterns is None:
        _compiled_patterns = tuple(
            re.compile(p, re.IGNORECASE) for p in GENERIC_URL_PATTERNS
        )
    return _compiled_patterns


# ─────────────────────────────────────────────────────────────────────────
# Public API
# ─────────────────────────────────────────────────────────────────────────
def is_generic_url(url: str) -> bool:
    """True if URL is a known generic listing / search / category /
    pagination / disease-info / transparency page — i.e. NOT a specific
    recall. Single source of truth used by every gap-finder and the
    merge_master validation gate.

    Matching:
      1. Whitelisted-landing exact match (canonical-form lowercase).
      2. RappelConso fiche-ID sanity (year-as-fid / non-numeric / sentinel).
      3. Regex match against GENERIC_URL_PATTERNS.
      4. Bare-domain (one-segment) heuristic.
    """
    if not url:
        return True
    u = url.lower()

    # 0. Sanity: must have an http(s) scheme. Anything else is garbage.
    if not u.startswith(("http://", "https://")):
        return True

    # 1. Canonical-form whitelist match.
    # Audit 2026-05-21: lowercase the PATH too. Several regulator sites
    # (AESAN, AECOSAN, parts of FSIS) serve URLs with mixed-case path
    # segments — e.g. /AECOSAN/web/... — but operators add blocklist
    # entries in lowercase. Prior to this fix, those production URLs
    # never matched the blocklist and slipped through is_generic_url()
    # to the gap-finder gate. Lowering the path here makes matching
    # case-insensitive end-to-end while keeping the blocklist entries
    # human-readable in their canonical (lowercase) form.
    try:
        sp = urlsplit(url)
        canonical = (
            f"{sp.scheme.lower()}://{sp.netloc.lower()}"
            f"{sp.path.rstrip('/').lower()}"
        )
    except Exception:
        canonical = u.split("?", 1)[0].split("#", 1)[0].rstrip("/")
    if canonical in KNOWN_REGULATOR_LANDINGS:
        return True

    # 2. RappelConso fiche-ID sanity
    if "rappel.conso.gouv.fr" in u or "rappelconso.gouv.fr" in u:
        m_fid = re.search(r"/fiche-rappel/([^/]+)", u)
        if not m_fid:
            return True
        fid = m_fid.group(1).strip()
        if not fid.isdigit():
            return True
        n = int(fid)
        if n < 1000 or (2000 <= n <= 2100):
            return True

    # 3. Pattern match — compiled cache
    for pat in _compiled():
        if pat.search(u):
            return True

    # 4. Bare-domain fallback
    try:
        path = (urlsplit(url).path or "").strip("/")
        if not path:
            return True
    except Exception:
        pass

    return False


__all__ = [
    "KNOWN_REGULATOR_LANDINGS",
    "GENERIC_URL_PATTERNS",
    "is_generic_url",
]
