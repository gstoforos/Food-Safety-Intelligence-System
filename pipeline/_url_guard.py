# -*- coding: utf-8 -*-
"""May a reviewer replace the URL on a row?

Shared by reviewer 1 (recall_url_agent) and reviewer 2
(recall_review_agent). It lives in its own module because both agents are
written to disk by their workflows from a heredoc, independently — a
helper defined inside one of them is not importable from the other.


"""

from __future__ import annotations

import re
from typing import Any, Dict
from urllib.parse import urlparse


#: Notes that say "this URL is an href read out of the regulator's own
#: markup", which is the strongest evidence available and not a reviewer's
#: to overwrite.
#:
#: WIDENED 2026-10-12. This matched the official-feed collector only. The
#: SCRAPERS have a second route to the same kind of href — the HTML listing
#: fallback (scrapers/europe_eu/fsai.py, scrapers/north_america/cfia.py),
#: which pulls `href="/news-and-alerts/food-alerts/<slug>"` straight out of
#: the listing page and stamps "<AGENCY> HTML listing fallback" in Notes.
#: Those rows carry no `source_id=`, so neither rule 1 nor rule 2 below
#: fired, and the Macroom shape went through again:
#:
#:   Pending, FSAI (IE), SuperValu Smoked Salmon, 2026-10-12
#:     collector href  .../food-alerts/recall-of-specific-batches-of-various-supervalu-sm
#:     reviewer 1 set  .../food-alerts/recall-of-specific-batches-of-various-supervalu-
#:                     smoked-salmon-products-due-to-the-presence-of-listeria-monocytogenes
#:     Notes           "[url-agent 2026-10-12: ... URL confirmed]"
#:
#: FSAI's own alert listing publishes the slug truncated at 49 characters —
#: verified 2026-10-12 against https://www.fsai.ie/news-and-alerts/all-alerts,
#: which renders the link as "...various-SuperValu-Sm", and the 98-character
#: URL is the page that serves the alert (11 October 2026, SuperValu Smoked
#: Salmon 40 g / 150 g, Listeria monocytogenes). The 164-character slug is
#: the headline glued back on and is not a page. It cost a duplicate Pending
#: row, which the confirmer then rejected for an empty Date — so a real
#: Tier-1 recall spent a day unpublished behind a URL nobody could read.
_COLLECTOR_SOURCED = re.compile(
    r"\[via official-feed collector\]"
    r"|\b(?:[A-Z][A-Za-z()]*\s+)?HTML\s+listing\s+fallback\b", re.I)

#: Paths that are an agency INDEX, never one notice. A proposed URL landing
#: on one of these is the failure above, whatever its anchors match.
_LISTING_PATH = re.compile(
    r"^/?("
    r"news-and-alerts/food-alerts|news-alerts|recalls?(-alerts)?|"
    r"safety/recalls-market-withdrawals-safety-alerts|"
    r"tilbakekallinger|web/gis/ostrzezenia\w*|fiche-rappel"
    r")/?$", re.I)


def url_overwrite_refusal(row: Dict[str, Any], proposed: str) -> str:
    """"" if reviewer 1 may set this URL, else the reason it may not."""
    cur = str(row.get("URL") or "").strip()
    new = str(proposed or "").strip()

    def _same(a: str, b: str) -> bool:
        """Equal once a trailing slash, a #fragment and a ?query are set
        aside. Those are presentation, not a different document, so
        adding one is not an overwrite and must not be refused."""
        strip = lambda s: re.split(r"[?#]", s.strip().lower(),
                                   maxsplit=1)[0].rstrip("/")
        return strip(a) == strip(b)

    if not new or _same(new, cur):
        return ""                       # no change proposed

    notes = str(row.get("Notes") or "")

    # 1. The row's URL is an href read out of the regulator's own markup —
    #    either by the official-feed collector or by a scraper's HTML
    #    listing fallback. Both are the regulator's own link.
    if cur and _COLLECTOR_SOURCED.search(notes):
        return ("row's URL is an href read out of the regulator's own markup "
                "(official-feed collector or HTML listing fallback) — a "
                "reviewer does not overwrite it")

    # 2. The proposed URL extends past the recorded identifier: a truncated
    #    slug with the headline glued back on.
    m = re.search(r"source_id=([^\s\]]+)", notes)
    if m:
        slug = re.sub(r"^[A-Z]{2,6}-", "", m.group(1)).lower()
        low = new.lower()
        if len(slug) >= 12 and slug in low:
            tail = re.sub(r"^[?#].*$", "", low.split(slug, 1)[1].strip("/"))
            if len(tail) > 8:
                return ("proposed URL runs %d characters past source_id %r — "
                        "a truncated regulator slug with the headline appended "
                        "is not a page" % (len(tail), slug[-36:]))

    # 2b. THE SAME SHAPE, WITHOUT A source_id (2026-10-12).
    #
    # Rule 2 needs `source_id=` in Notes to know what the regulator's own
    # slug was. Plenty of rows do not carry one — every scraper HTML-listing
    # fallback row, for a start — and for those the evidence is sitting in
    # the URL column itself: a proposal that keeps the whole of the current
    # path and then runs on past it is a truncated slug with the headline
    # appended, whatever Notes says.
    #
    # Rule 1 now also covers the listing-fallback rows, so this is belt and
    # braces for them; what it adds on its own is every OTHER row with no
    # source_id, and it is the general statement of the defect rather than
    # one more instance of it. Reviewer 1's job is to find a page, not to
    # lengthen the one it was given.
    #
    # NOT refused here: the current URL being an agency INDEX. Moving from a
    # listing to a notice under it is a real extension and the whole point
    # of the reviewer — rule 3 below is what keeps the move from going the
    # other way.
    try:
        if cur:
            p_old = (urlparse(cur).path or "/").rstrip("/")
            p_new = (urlparse(new).path or "/").rstrip("/")
            if (p_old and len(p_old) > 1
                    and not _LISTING_PATH.match(p_old.strip("/"))
                    and p_new.lower().startswith(p_old.lower())):
                tail = p_new[len(p_old):].strip("/")
                if len(tail) > 8:
                    return ("proposed URL keeps the whole of the row's own "
                            "path and runs %d characters past it (%r) — a "
                            "truncated regulator slug with the headline "
                            "appended is not a page"
                            % (len(tail), tail[:48]))
    except Exception:                                        # noqa: BLE001
        pass

    # 3. An agency index is never one notice.
    try:
        if _LISTING_PATH.match((urlparse(new).path or "/").strip("/")):
            return ("proposed URL is the agency's listing page, not a notice "
                    "— a listing names every alert it links to, so anchor "
                    "checks pass on it")
    except Exception:                                        # noqa: BLE001
        pass

    # 4. Never move a row to a different host than the one it came from.
    try:
        if cur:
            h_old = (urlparse(cur).netloc or "").lower().lstrip("www.")
            h_new = (urlparse(new).netloc or "").lower().lstrip("www.")
            if h_old and h_new and h_old != h_new:
                return ("proposed URL changes host from %r to %r" % (h_old, h_new))
    except Exception:                                        # noqa: BLE001
        pass

    return ""

# ==========================================================================
# THE REJECT SIDE (audit 2026-09-21)
# ==========================================================================
# url_overwrite_refusal above stops reviewer 1 REPLACING a regulator's own
# href with a guess. That was the Macroom incident. This is its mirror
# image, and it has been quietly costing rows ever since:
#
# Reviewer 1's contract lets it reject for "no official page findable". It
# decides "findable" by SEARCHING and FETCHING — and it does not look at
# the URL already sitting on the row. So when a collector has supplied the
# regulator's own href, which is the strongest evidence available, and the
# page happens to be unreachable from a GitHub runner, the model concludes
# the page does not exist and throws the row away.
#
# MEASURED 2026-09-21, from the live Weekly_Rejected sheet — every one of
# these was rejected as "no official page", with the official page in its
# own URL column:
#
#   FSAI (IE)  Dunnes Stores Potato Waffles   (rejected TWICE)
#     https://www.fsai.ie/news-and-alerts/food-alerts/recall-of-a-batch-of-
#     dunnes-stores-potato-waffles
#   FSAI (IE)  prepared Roast Chicken and Gravy
#   FDA        Gf Blends
#     https://www.fda.gov/safety/recalls-market-withdrawals-safety-alerts/
#     gf-blends-recalls-truly-aip-all-purpose-fl
#
# fda.gov, fsis.usda.gov, fda.gov.ph and gov.il are already known to return
# HTTP 403 to datacentre traffic for EVERY url — documented in this repo.
# "I could not fetch it" and "it does not exist" are different facts and
# the agent was reporting the second when it meant the first.
#
# This is not a licence to publish. The row goes back to the queue for a
# human or a later run; it is simply not DISCARDED on the strength of a
# fetch that a datacentre IP was never going to complete.

#: Hosts whose own domain is proof the page is official. Suffix match, so
#: a subdomain counts. Keep in step with the collectors in
#: pipeline/official_feeds/sources/.
_AUTHORITY_HOSTS = (
    "fsai.ie", "fda.gov", "fsis.usda.gov", "cfia-acia.canada.ca",
    "inspection.canada.ca", "recalls-rappels.canada.ca", "food.gov.uk",
    "rappel.conso.gouv.fr", "agriculture.gouv.fr", "mattilsynet.no",
    "livsmedelsverket.se", "ruokavirasto.fi", "nvwa.nl", "favv-afsca.be",
    "blv.admin.ch", "recallswiss.admin.ch",  # CH portal (2026-11-30): 21
                                             # PUBLISHED Recalls rows cite
                                             # it; its absence here meant
                                             # reject_refusal could not fire
                                             # on Rejected[4370], a Migros
                                             # foreign-material recall
                                             # discarded 2026-11-16 on
                                             # "Hazard is foreign material".
    "ages.at", "bvl.bund.de", "lebensmittelwarnung.de",
    "gov.pl", "efet.gr", "salute.gov.it", "aesan.gob.es", "asae.gov.pt",
    "webgate.ec.europa.eu", "ec.europa.eu", "foodstandards.gov.au",
    "mpi.govt.nz", "sfa.gov.sg", "cfs.gov.hk", "mfds.go.kr",
    "fda.gov.ph", "gov.il", "nafdac.gov.ng", "sahpra.org.za",
    # ── Country-fleet authorities (2026-09-30). Every authority domain a
    # gap_finder CountryConfig accepts must be recognised here too, or rows the
    # fleet correctly finds are rejected or unprotected downstream. NKFH
    # (Hungary) and CAA (Japan) were in NONE of the three lists. Enforced by
    # tests/test_every_country_authority_is_known_everywhere.py.
    # gov.br and gob.mx are deliberately NOT here: they are whole-government
    # umbrellas, and url_is_self_evidently_official() would treat any deep
    # page on them as a confirmed notice. See UMBRELLA_HOSTS below.
    "nebih.gov.hu", "nkfh.gov.hu", "caa.go.jp", "foodsafetykorea.go.kr",
    "samr.gov.cn", "fda.moph.go.th", "pom.go.id", "bpom.go.id",
    "fda.gov.tw", "vfa.gov.vn", "moccae.gov.ae", "adafsa.gov.ae",
    "dm.gov.ae", "moec.gov.ae", "sfda.gov.sa", "fsa.gov.ba",
    "hapih.hr", "pta.agri.ee", "ansa.gov.md", "fva.gov.mk",
    "mast.is", "securite-alimentaire.public.lu", "szpi.gov.cz", "potravinynapranyri.cz",
    "foedevarestyrelsen.dk", "invima.gov.co",
    "ispch.cl", "minsal.cl", "achipia.gob.cl", "kebs.org",
    "nfsa.gov.eg", "fdaghana.gov.gh", "thencc.org.za", "thencc.gov.za",
    "fssai.gov.in", "foscos.fssai.gov.in",   # India (2026-10-05)
    "mapaq.gouv.qc.ca",                      # MAPAQ Québec (2026-10-11); quebec.ca is an umbrella
)

#: Whole-government umbrella domains a country config accepts, kept OUT of
#: _AUTHORITY_HOSTS on purpose (escalation risk, above).
UMBRELLA_HOSTS = ("gov.br", "gob.mx", "quebec.ca")   # quebec.ca: whole Québec government (2026-10-11)

#: Reject reasons that are a claim about REACHABILITY, not about content.
#: Anything here is answerable by the URL already on the row.
# ── A BARE TRANSPORT VERDICT IS A REACHABILITY CLAIM TOO (2026-12-05) ────
#
# Everything in _NOT_FOUND_REASON below is a SENTENCE about reachability.
# The collectors also write the bare transport word on its own, with a
# prefix and nothing else: "unknown: network", "REJECTED: http_error". Those
# say the same thing in one token, and merge_master._NON_TERMINAL_MARKERS
# has listed http_error / timeout / unreachable / "did not resolve" as
# transient since the start — but THIS regex is the vocabulary the
# re-promotion reachability exception consults, and it recognised none of
# them. Two vocabularies for one question, disagreeing: the same shape
# merge_master.py documents finding five times.
#
# The row that found it: BLV (CH) «GETROCKNETE FEIGEN», Lidl Schweiz,
# 02.12.2026, recallswiss portal ids 1202 and 1203, archived with a
# RejectionReason of exactly "network" while holding a URL on
# recallswiss.admin.ch — the authority's own host. Barred for ever.
#
# ANCHORED ON PURPOSE. The token must BE the verdict — at the start, or
# after a ":" or "|" separator, and followed by the end or a separator — so
# ordinary prose that happens to contain the word ("sold through a network
# of distributors — out of scope") is still a content verdict and still
# reviewer 1's to make.
_TRANSPORT_VERDICT = re.compile(
    r"(?:^|[:|]\s*)(?:rejected\s*:\s*)?"
    r"(?:network|http[_ ]?error|timeout|connection\s+(?:error|reset|refused)"
    r"|fetch\s+failed|read\s+timed\s+out)"
    r"\s*(?:$|[|;,.])",
    re.I)

_NOT_FOUND_REASON = re.compile(
    r"no\s+(official|specific)?\s*(regulator|recall|agency)?\s*"
    r"(page|url|link|source)?\s*(was\s+)?(found|findable|located|"
    r"available|identified)"
    r"|could\s+not\s+(be\s+)?(find|locate|reach|access|verify)"
    r"|unable\s+to\s+(find|locate|reach|access|verify)"
    r"|(page|url|link)\s+(not\s+found|unreachable|inaccessible)"
    # ── THE COLLECTORS' OWN WORDING (fix 2026-10-04) ─────────────────────
    # Three extractors — pipeline/extractor.py, pipeline/gap_finder/
    # extractor.py and pipeline/official_feeds/extractor.py — all write
    #
    #   "no-authority-url: no official {AUTHORITY} press-release URL in
    #    the source article (news-only discovery)"
    #
    # for every country in the fleet. It is a not-found claim with no past
    # participle in it, so every alternative above missed it, and the
    # alternatives above are what merge_master's reachability exception
    # consults. Measured on the 2026-10-04 workbook: 535 archive rows carry
    # this refusal, 42 of them while HOLDING a URL on the authority's own
    # host, and all 42 were barred for ever.
    #
    # The clause is also specifically about where the collector LOOKED —
    # "in the source article" — not about whether the notice exists. Italy
    # is the clearest case: the Ministero della Salute publishes recalls as
    # "cartello di richiamo" / "modulo richiamo" PDFs under
    # salute.gov.it/.../avvisi_sicurezza_alimentare/ and not as press
    # releases at all, so the thing the collector went looking for does not
    # exist for that regulator while the notice itself plainly does. Eight
    # rows are already published on exactly that URL shape.
    #
    # The row that found it: Salumificio F.lli Costantini, salame
    # stagionato al tartufo, Listeria monocytogenes, Tier 1, Ministero
    # della Salute notice of 2026-09-22 — barred twelve days while holding
    # the ministry's own PDF.
    #
    # Deliberately narrow: it needs "no" immediately before an
    # authority/official/regulator word AND a url/page/link/notice word, so
    # a content verdict ("no matching hazard category", "pet_food_out_of_
    # scope", "no illnesses reported") still passes straight through. And
    # the two brakes on the far side are untouched — merge_master still
    # requires the row to pass the FULL publish gate, which is what keeps a
    # category listing page like nafdac.gov.ng/category/recalls-and-alerts/
    # out (publish-gate rule 6, regulator landing page).
    r"|no[\s_-]*(authority|official|regulator|agency)[\s_-]*"
    r"(url|page|link|notice)"
    r"|no\s+official\s+\S+\s+(press[\s-]?release\s+)?(url|page|link|notice)"
    # A challenge page is a statement about us, not the notice (2026-09-30).
    r"|bot[\s_-]?wall|challenge\s+page|captcha|browser[\s-]+validation"
    # ── DIGIT-BOUNDED HTTP CODES (fix 2026-09-30) ────────────────────────
    # These two alternatives used to be the bare strings `404|403`, which
    # match ANYWHERE — including inside a longer run of digits. This register
    # is full of longer runs of digits: RASFF notification ids, GTINs, lot
    # codes, alert numbers.
    #
    # Measured on the 2026-09-30 workbook, the bare form misreads TWELVE
    # strings, every one of them a number and not an HTTP code:
    #   Rejected[215]  "lot 24045"            (RejectReason AND Notes)
    #   Recalls[77]    "notifId=874035"
    #   Recalls[322]   "GTIN 3324040001436"
    #   Recalls[527]   "notifId=863403"
    #   Recalls[1192]  "notifId=844033"
    #   Recalls[1263]  "RASFF #2026.4042"
    #   Recalls[1361]  "notifId=840389"   Recalls[1362] "notifId=840339"
    #   Recalls[1374]  "notifId=839403"   Recalls[1427] "notifId=838404"
    #   Recalls[1433]  "RASFF #2026.3404"
    #
    # Rejected[215] is the one that is a live reject REASON, and it shows the
    # cost: "pet_food_out_of_scope — AFTS-FSIS is a HUMAN-food register.
    # Product reads 'Chicken Chips for Dogs (6 oz, lot 24045) - PET FOOD'."
    # is a CONTENT verdict, correct, and the guard reads the 404 inside
    # "24045" and calls it a statement about reachability. reject_refusal
    # then REFUSES a rejection that was right, the refusal is counted into
    # Notes, and on the SECOND such refusal the 2026-09-25 livelock
    # escalation promotes the row. A guard built to stop a false negative
    # becomes a route to a false positive, on nothing but a lot number.
    #
    # Digit boundaries, not word boundaries: the reviewers' own vocabulary
    # writes these codes as "http_404", "(http_404)", "404s", "HTTP 403",
    # "returns 404", and every one of those must keep matching. Only a 404
    # or 403 with a digit against it is rejected.
    r"|(?<!\d)40[34](?!\d)",
    re.I)


def host_is_authority(url: str) -> bool:
    """Is this URL on a regulator's own domain?"""
    try:
        host = urlparse(str(url or "").strip()).netloc.lower()
    except ValueError:
        return False
    if not host:
        return False
    host = host.split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    return any(host == a or host.endswith("." + a) for a in _AUTHORITY_HOSTS)


#: HAZARD CLASSES THAT ARE IN SCOPE, STATED AS A REASON TO REJECT
#: (morning fix 2026-11-26).
#:
#: This guard's docstring used to list "foreign body" among the content
#: verdicts reviewer 1 is entitled to make. It is not one. Foreign
#: material is squarely in scope for this register — glass, metal,
#: plastic, stones — and the register publishes it constantly: 'Foreign
#: material (glass)' on fiche 24087 and fiche 24159, 'Pieces Of Metal' on
#: the Card Factory candy canes, 'Glass fragments' on the Arla pudding,
#: 'Foreign material (plastic)' on the Koyo squid. Mould, pest, heavy
#: metals and chemical contaminants are in scope on exactly the same
#: footing.
#:
#: MEASURED ON THE 2026-11-26 WORKBOOK. Reviewer 1 has rejected five
#: distinct rows with the reason "Hazard is a foreign body (…)":
#:
#:   Rejected[4096]        fiche 24087, 'Foreign material (glass)'
#:   Recalls[123]          fiche 24087 — THE SAME FICHE, PUBLISHED
#:   Rejected[3429]        CFIA, 'BSA Wiberg brand dry mixes … pieces of
#:                         metal' (2026-11-04) — never published
#:   Weekly_Rejected[610]  CFIA, 'Yeshi brand … Dressing & Dip … pieces
#:   Pending[2]            of glass' (2026-11-24) — never published
#:   Rejected[2211]        FAVV, Listeria pudding
#:
#: Recalls[123] is the proof, standing on its own: the register publishes
#: the very fiche this reason was used to discard. Two real CFIA
#: foreign-material recalls were suppressed outright and reached no
#: subscriber. Both are queued back in by
#: tools/repair_2026_11_26.py.
#:
#: What this does NOT touch: allergen-only, labelling, packaging,
#: quality/spoilage, non-food, pet food, pre-2026 and "not a recall" are
#: all still reviewer 1's to decide, and every one of them passes through
#: untouched. The rule fires only on a reason that names an IN-SCOPE
#: hazard as the ground for rejecting — and, like the reachability rule
#: below it, only when the row already carries a URL on the authority's
#: own domain, so a row with nothing to contradict the model is left
#: alone.
#:
#: WIDENED 2026-11-30 — THE SAME DEFECT, ONE HAZARD FAMILY ALONG.
#:
#: The 2026-11-26 fix enumerated the hazard words it had seen reviewer 1
#: reject on. An enumeration only ever covers the instances that were
#: measured, and four days later reviewer 1 discarded a real recall on a
#: hazard word that was not in it:
#:
#:   Weekly_Rejected[932]  CFIA, 2026-11-27, "Cold Grind brand Organic
#:                         Turmeric Powder recalled due to non-permitted
#:                         colour", reason "URL agent: Hazard is
#:                         non-permitted color, not a microbial pathogen",
#:                         URL recalls-rappels.canada.ca/en/alert-recall/
#:                         cold-grind-...-recalled-due-non-permitted-colour
#:
#:   Recalls[196]          THE SAME PRODUCT AND UPC, PUBLISHED — CFIA
#:                         RA-78452 of 2026-11-12, Pathogen 'Sudan I
#:                         (unauthorised dye)'.
#:
#: Recalls[196] is the proof again: the register publishes this exact
#: hazard on this exact product, and reviewer 1 used the hazard as the
#: ground for throwing the follow-up recall away. An unapproved or
#: unauthorised additive, colour or dye is named in the register's own
#: scope rule (R6) alongside foreign material and heavy metals.
#:
#: Added here: unauthorised colour / dye / additive / substance, plain and
#: plant toxins, pyrrolizidine alkaloids, and "metallic contaminant" (the
#: CFS cadmium wording of 2026-10-21, Rejected[2588]).
#:
#: DELIBERATELY NOT ADDED: "undeclared additive". Six rows carry that
#: reason and every one of them is a CBD oil for cats or dogs
#: (Rejected[927], [928], [930], [931], [1008], [1009]) — PET FOOD, which
#: this guard leaves to reviewer 1 by design. Matching the phrase would
#: refuse six rejections that were right and park six out-of-scope rows in
#: Pending for good. "Undeclared drug" was already in the list and stays.
#: WIDENED AGAIN, SAME DAY: the reason does not always put the hazard
#: after "hazard is". Two of the measured rows state the scope verdict
#: first and the hazard after a "but":
#:
#:   Rejected[2210]  BLV, "Hazard is not a microbial pathogen, but a toxic
#:                   substance (Pyrrolizidinalkaloiden)" — savory, a plant
#:                   toxin, blv.admin.ch's own notice
#:   Rejected[3432]  RappelConso fiche 24003, "The hazard is not a
#:                   microbial pathogen, but a risk of toxin
#:                   contamination" — dried morels
#:
#: So the hazard vocabulary is factored out and matched under BOTH shapes:
#: "hazard is <HAZ>" and "not a microbial pathogen … <HAZ>" within the
#: same sentence. The second shape is bounded to 60 characters and stops
#: at a full stop so it cannot reach into an unrelated sentence, and it
#: still matches nothing when no in-scope hazard word is present — which
#: is why "but an undeclared additive", "but a defect in organoleptic
#: quality" and "but a sale after the expiration date" all still pass
#: through to reviewer 1 untouched.
_IN_SCOPE_HAZARD_WORDS = (
    r"(?:foreign\s+(?:body|bodies|material|matter|object)"
    r"|physical\s+(?:hazard|contaminant)"
    r"|glass|metal|plastic|wood|stone|rubber"
    r"|mould|mold|fungal\s+growth"
    r"|pest|insect|rodent"
    r"|heavy\s+metal|lead|cadmium|mercury|arsenic"
    r"|metallic\s+contaminant"
    r"|chemical\s+contaminant|pesticide\s+residue"
    r"|biotoxin|marine\s+biotoxin|mycotoxin|aflatoxin|histamine"
    r"|(?:plant\s+|natural\s+|toxic\s+)?toxins?\b"
    r"|toxic\s+substance|pyrrolizidin\w*|alkaloids?\b"
    r"|(?:non[- ]permitted|not\s+permitted|unauthorised|unauthorized"
    r"|unapproved|non[- ]approved|illegal|prohibited)\s+"
    r"(?:colou?r|dye|colouring|coloring|additive|substance|ingredient)"
    r"|glycoalkaloid|bisphenol|moah|undeclared\s+drug)"
)

_IN_SCOPE_HAZARD_REASON = re.compile(
    r"hazard\s+is\s+(?:a\s+|an\s+|the\s+)?" + _IN_SCOPE_HAZARD_WORDS
    + r"|not\s+a\s+microbial\s+pathogen[^.]{0,60}?" + _IN_SCOPE_HAZARD_WORDS,
    re.I)


# ── ONE QUESTION, ONE VOCABULARY (morning fix 2026-12-27) ────────────────
#
# _IN_SCOPE_HAZARD_REASON above answers "does this rejection name an in-scope
# hazard as its ground?". merge_master._microbial_only_refusal_excused
# answers the SAME question, for the re-promotion gate, from its own list —
# _NON_MICROBIAL_IN_SCOPE_HAZARDS. Two vocabularies for one question,
# disagreeing: the shape merge_master.py documents finding five times, and
# the shape the 2026-11-26, 2026-11-30 and 2026-12-08 widenings of the list
# above each fixed one instance of.
#
# merge_master's list is the broader and the better maintained of the two —
# it holds thc, cannabinoid, psychoactive, lead, cadmium, heavy metal,
# pesticide, mycotoxin, uninspected, process deviation — and it is matched
# as a PLAIN SUBSTRING anywhere in the text, with no positional rule at all.
# This module's regex demanded the hazard word sit immediately after
# "hazard is", or within 60 characters AFTER "not a microbial pathogen".
#
# MEASURED ON THE 2026-12-27 WORKBOOK. Four rejections made in the five days
# to 2026-12-27 state the hazard BEFORE the microbial verdict, or put a
# noun phrase between "hazard is" and the hazard, and the regex above
# matched none of them while merge_master's list matches all four:
#
#   Weekly_Rejected  BLV (CH), recallswiss 1225, TRS Cinnamon Powder
#     "URL agent: Hazard is a health risk due to heavy metals, not a
#      microbial pathogen"           — "heavy metals" is after "hazard is a
#                                      health risk due to", not against it
#   Weekly_Rejected  BLV (CH), blv.admin.ch/de/newnsb/Jkelbg0yBRXO, the SAME
#     recall from BLV's own public warning
#     "URL agent: The hazard is undeclared allergen (Blei) and not a
#      microbial pathogen."          — Blei is German for LEAD, read as an
#                                      allergen; "lead" never appears
#   Weekly_Rejected  RappelConso fiches 24465 and 24464, Lemonnade 10 mg D9
#     "URL agent: Hazard is THC, not a microbial pathogen"
#     "URL agent: Presence of THC, not a microbial pathogen"
#                                    — "thc" was in merge_master's list
#                                      since 2026-10-29 and never here
#   Weekly_Rejected  NVWA, 2026-12-23
#     "URL agent: The hazard is chemical contamination (cadmium) and not a
#      microbial pathogen."          — the list above holds "chemical
#                                      contaminant", not "contamination"
#
# The cost was a real recall reaching no subscriber: BLV's TRS Cinnamon
# Powder, lead above the legal maximum, published by the FSVO on
# 23.12.2026, was archived from BOTH of its pages on that reason and sits
# in no sheet but the archives. tools/repair_2026_12_27.py queues it back.
#
# So this guard now asks merge_master's list as well. The POSITIONAL rules
# are what failed, so the shared list is matched without them — but only
# inside the one shape that makes a hazard word a scope verdict rather than
# a passing mention: the rejection must rest on "not a microbial pathogen"
# or "no microbial hazard". That is exactly the condition
# _microbial_only_refusal_excused applies, so the two gates now agree by
# construction and tests/test_morning_fix_2026_12_27.py holds them level.
#
# What this does NOT widen: a rejection that says nothing about microbes.
# Allergen-only, labelling, packaging, quality, pet food, animal feed,
# non-food, pre-2026 and "not a recall" never mention a microbial verdict,
# so they pass through untouched, exactly as before — including the six
# CBD-for-pets rows the 2026-11-30 note deliberately left to reviewer 1.
_MICROBIAL_VERDICT = re.compile(
    r"not\s+a\s+microbial\s+pathogen|no\s+microbial\s+hazard"
    r"|not\s+a\s+pathogen\b", re.I)


def _shared_in_scope_hazard(why: str) -> bool:
    """Does merge_master's in-scope hazard list name a hazard in this text?

    Imported lazily and defensively: this module is also written to disk
    from a workflow heredoc, where merge_master may not be importable, and
    a guard that raises is a guard that stops protecting rows.
    """
    try:
        from pipeline.merge_master import names_non_microbial_in_scope_hazard
    except Exception:                                        # noqa: BLE001
        return False
    # 2026-12-27: the same matcher merge_master uses, which also reads the
    # hazard in German, French, Spanish and Italian (whole words).
    return names_non_microbial_in_scope_hazard(why)


def in_scope_hazard_reason(why: str) -> bool:
    """Is an IN-SCOPE hazard being given as the ground for rejection?"""
    if _IN_SCOPE_HAZARD_REASON.search(str(why or "")):
        return True
    return bool(_MICROBIAL_VERDICT.search(str(why or ""))
                and _shared_in_scope_hazard(why))


# ── A TRANSPORT FAILURE IS NOT A VERDICT (morning fix 2026-12-06) ───────
#
# _NOT_FOUND_REASON above catches the ways a reviewer SAYS it could not
# find the page. It does not catch the ways a reviewer records that the
# fetch itself failed, because those are not sentences — they are the
# client's one-word failure, written straight into the rejection column.
#
# THE ROWS THAT FOUND IT. Switzerland's FSVO register published two
# separate recalls on 02.12.2026, recallswiss notices 1202 and 1203, both
# "Lidl Schweiz ruft das Produkt <<GETROCKNETE FEIGEN>> wegen
# ueberschrittenem Hoechstwert von Mykotoxinen zurueck" — dried figs,
# mycotoxins over the maximum level, in scope by rule R6 and confirmed as
# two distinct entries on the BLV register page. Both reached
# Weekly_Rejected on 2026-12-06 with
#
#     RejectionReason  network
#     Notes            REJECTED: network | listing (deterministic parse);
#                      FSVO title: "..."  || unknown: Arrived already
#                      marked rejected; confirmer did not re-review
#
# — the whole verdict is the word "network", written while the row held a
# URL on admin.ch. Nothing in this module matched it, so the re-promotion
# guard in merge_master barred both recalls permanently.
#
# pipeline/claude_check._is_gone_for_good has had the reasoning right
# since 2026-09: "A timeout, a reset, a TLS failure or a 5xx is evidence
# about the network or the server's health, never about the recall." Only
# a response that PROVES the resource is gone (404/410) is evidence about
# the URL. The word list below is that function's, so the two gates cannot
# drift apart on what counts as transport.
#
# Exactly as narrow as the two refusals beside it: this only ever applies
# to a row whose URL is on the authority's own domain, and merge_master
# still requires the row to pass the FULL publish gate before it re-enters.
# A content verdict that happens to mention a network ("rejected: the
# notice is a labelling change, fetched over a flaky connection") is not
# matched, because the clause requires the transport word to be
# essentially the whole verdict.
_TRANSPORT_REASON = re.compile(
    r"^\W*(?:[\w./-]{1,24}\s*:\s*)?(?:"
    r"network|timeout|timed\s*out|connection(?:\s+(?:reset|refused|"
    r"error|aborted))?|ssl|tls|certificate|curl_cffi|max\s+retries|"
    r"read\s+error|http[\s_]?error|http\s*5\d\d|fetch\s+failed|"
    r"unreachable"
    r")\W*$", re.I)


#: THE VERDICT IS THE FIRST SEGMENT (2026-12-06, and 2026-10-04 before it).
#: merge_master.load_rejected_urls hands every re-promotion exception
#:
#:     f"{by}: {why} | {notes}"
#:
#: so the value these guards search is the verdict column WITH the row's
#: whole Notes field stapled to it. tests/test_a_guard_reads_the_whole_
#: reason.py records what that cost the other four exceptions. Here it
#: means an anchored whole-string test cannot see the verdict at all: the
#: two Swiss rows arrive as
#:
#:     "unknown: network | REJECTED: network | listing (deterministic
#:      parse); FSVO title: \"...\" || unknown: Arrived already marked
#:      rejected; confirmer did not re-review"
#:
#: Only the FIRST segment is read, because only the first segment is the
#: verdict column. Reading any segment would let a transport word sitting
#: in a row's Notes unbar a rejection that was made on the content, which
#: is the one thing this guard must never do.
def transport_refusal(reason: str) -> bool:
    """Is the VERDICT on this row a transport failure, not a judgement?"""
    first = str(reason or "").split("|", 1)[0].strip()
    return bool(_TRANSPORT_REASON.search(first))


# ── A NOT-FOUND CLAIM IS ONLY A VERDICT WHERE THE VERDICT IS WRITTEN
#    (morning fix 2026-12-13) ──────────────────────────────────────────────
#
# transport_refusal above already reads ONLY the first segment, and its own
# header says why: merge_master.load_rejected_urls hands these guards
#
#     f"{by}: {why} | {notes}"
#
# so the value they search is the verdict column with the row's whole Notes
# stapled to it, and "Reading any segment would let a transport word sitting
# in a row's Notes unbar a rejection that was made on the content, which is
# the one thing this guard must never do."
#
# _NOT_FOUND_REASON was still searching the WHOLE folded string, so the
# identical defect was live one function away.
#
# THE ROW THAT FOUND IT. RappelConso fiche 24321, E.Leclerc Océane,
# "ballotine belle époque / de dinde", Listeria monocytogenes, Tier 1. It is
# "Fiche réf. 2026-12-0086 • Version 2" of the recall published under fiche
# 24314, and the morning pass of 2026-12-10 removed it and archived it:
#
#     RejectedBy      morning fix pass 2026-12-10
#     RejectReason    duplicate: Fiche réf. 2026-12-0086 Version 2 of a
#                     recall already PUBLISHED in Recalls under fiche 24314
#     Notes           … [url-guard 2026-12-10: reviewer 1 tried to reject
#                     this row as 'No official recall page found for the
#                     given product and hazard'; refused — the official URL
#                     is on the row.] …
#
# On 2026-12-11 it was published again. The verdict segment is a DUPLICATE
# verdict with no not-found phrase in it; the not-found phrase is in Notes,
# where it is a REFUSED reviewer claim that this module itself overruled and
# recorded. Searching the folded string found that quotation, reject_refusal
# reported a reachability refusal, and merge_master's second exception
# re-promoted a known duplicate over an operator's removal. The register
# published one recall twice and W50 counted it twice.
#
# merge_master's duplicate veto could not help: it matches the single token
# "duplicate_of_published_recall", and an operator writes "duplicate:".
# Widening THAT would cost four legitimately published rows, all survivors
# of language-copy duplicates whose archive reasons also say "duplicate"
# (AESAN 2026_81, 2026_75, 2026_74 and FSAI 2026-10-20). The defect is not
# the veto's vocabulary; it is that the verdict was never read.
#
# MEASURED over all 6,674 archive rows of the 2026-12-13 workbook: the
# verdict changes for 144 rows, and for 15 of those the row also passes the
# full publish gate, so only those 15 can change behaviour. Of the 15:
#   * 5 re-promote through the SUPERSEDED exception regardless, which reads
#     the whole folded string and is untouched — they lose nothing, and
#     _repromote_kind now names the reason correctly;
#   * 8 are content verdicts that are currently re-promotable and must not
#     be: fiche 24321 above; two RappelConso rows archived
#     "cold_chain_no_pathogen_named" by an operator; a second RappelConso
#     "duplicate address for one recall"; an FSAI "RESOLVED … DUPLICATE";
#     a Ministero "REMOVED FROM Recalls — this is the REVOCATION of a
#     recall"; a CAA (JP) provenance verdict; and Lebensmittelwarnung
#     "fabricated_citation", whose own note records that the stored URL
#     "returns 404 and its slug was assembled" — a fabricated citation was
#     one new Pending row away from re-entering the register;
#   * 2 are rows whose verdict column holds only a dated stamp, so their
#     re-promotion path narrows: FSA (UK) Summit Foods PRIN-40-2026 and FSA
#     (UK) Greencore "three pasta products". Neither is published, neither
#     is re-promoting, and both are defective in other ways (one carries an
#     FSA boilerplate page as its Product). The 2026-09-01 Notes fold exists
#     because the reason COLUMN is often uninformative, so where the verdict
#     segment carries no verdict at all the whole string is still read —
#     that is the `_verdict_is_bare` branch below, and it is what keeps
#     those two from being the cost of this fix.
#: Words that are part of a who/when stamp and never a verdict on their own.
_STAMP_ONLY_WORDS = frozenset({
    "operator", "review", "reviewed", "pass", "morning", "fix", "unknown",
    "guard", "agent", "repromotion", "url", "the", "and", "for", "row",
})


def _verdict_is_bare(first: str) -> bool:
    """Does the verdict segment carry no verdict, only a `who/when` stamp?

    load_rejected_urls writes "{by}: {why}", and `by` never contains a
    colon, so everything after the FIRST colon is the reason column. The
    2026-09-01 audit found that column is frequently uninformative — 73
    Rejected rows read "unknown", others hold only "operator review
    2026-08-14" — and folded Notes in so the guards could still see the
    verdict. So where the column holds nothing but a stamp, the whole
    folded string is still searched; where it holds a verdict, only the
    verdict is read.
    """
    s = str(first or "")
    why = s.split(":", 1)[1] if ":" in s else s
    why = re.sub(r"\d{4}-\d{2}-\d{2}|\d{1,2}[./]\d{1,2}[./]\d{2,4}", " ", why)
    words = re.findall(r"[A-Za-z_][\w_]{2,}", why)
    return not [w for w in words if w.lower() not in _STAMP_ONLY_WORDS]


def _not_found_verdict(reason: str) -> bool:
    """Is the VERDICT on this row a not-found claim, not a judgement?"""
    whole = str(reason or "")
    first = whole.split("|", 1)[0].strip()
    if _NOT_FOUND_REASON.search(first):
        return True
    if _verdict_is_bare(first):
        return bool(_NOT_FOUND_REASON.search(whole))
    return False


# ── A ROW WHOSE OWN TEXT IS AN AGGREGATOR HEADLINE (audit 2026-12-28) ────
#
# THE ROW THAT FOUND THIS. Pending, Source "FDA (via Google News)", Date
# 2026-12-21, Company empty, and Product AND Reason both holding one string:
#
#   "Packaged Salad Recalled Over Listeria Risk—Check Your Fridge
#    - Martha Stewart"
#
# — a Google News item title, publisher attribution and all. The URL on the
# row is on FDA's own domain and is a specific recall page:
#
#   fda.gov/safety/recalls-market-withdrawals-safety-alerts/
#   ready-pac-foods-inc-recalls-four-salad-kits-due-possible-health-risk-
#   listeria-monocytogenes
#
# Read on that FDA page today: it is the READY PAC FOODS recall of four
# salad kits, use-by dates 12/27/2023 to 2/19/2024, published 8 February
# 2024, secondary to the Rizo-Lopez Foods cheese recall. It is not the
# recall the headline describes, and it is two years outside the window.
# The recall the headline DOES describe — organicgirl 16 oz Baby Spring
# Mix, Listeria monocytogenes, WSDA sample — has been published in Recalls
# since 2026-12-19 under its own FDA URL (organicgirl-recalls-limited...).
#
# WHY IT SURVIVED FOUR DAYS. Reviewer 1 rejected it on 2026-12-25 and again
# on 2026-12-26 as "No official regulator URL found". Both times
# reject_refusal below refused the rejection, because _not_found_verdict
# fired and host_is_authority(url) is true — FDA is an authority host and
# the page is specific, so by the guard's own test reviewer 1 was wrong
# about reachability. It was. But reachability was never this row's defect:
# the URL resolves to a DIFFERENT recall. The guard had no way to see that,
# and the 2026-09-25 livelock escalation then advanced the row to
# pending_gap_v2 and left reviewer 2 to "read the firm from the notice".
# Had reviewer 2 done so and written "Ready Pac Foods, Inc." into Company,
# every remaining publish-gate rule would have been satisfied and a
# February-2024 recall would have been published into ISO week 52 of 2026.
#
# THE NARROW RULE. An authority host proves the URL exists. On a row whose
# own Product and Reason are an aggregator's headline there is no recall
# description on the row to hold the notice to, so the host proves nothing
# about whether the notice is THIS row's recall, and the guard must not
# spend a refusal defending it. Reviewer 1's verdict stands and the row is
# archived like any other news-headline row.
#
# Measured over every row of all five sheets of the workbook of 2026-12-28:
# this predicate is true of ONE row — the Pending row above — and of no row
# in Recalls. Twenty-seven rows of this shape already sit in Rejected and
# four in Weekly_Rejected, which is what happens when the guard does not
# stand in the way; letting a rejection through on an already-rejected row
# changes nothing.
#
#: A news item title ends in the publisher's name after a dash: Google News
#: builds " - <Publisher>" and " – <Publisher>" that way. Anchored at the
#: end and capped at 40 characters so a product name containing a dash
#: ("Pieds et paquets - Provencal tripe") is not mistaken for one.
_HEADLINE_PUBLISHER_TAIL = re.compile(
    r"\s[-–—]\s[A-Z][A-Za-z0-9&.'’ ]{2,40}$"
)

#: Provenance markers the news and gap-finder paths write into Notes.
_NEWS_PROVENANCE = ("via google news", "news_src=")


def row_text_is_an_aggregator_headline(row: Dict[str, Any]) -> bool:
    """True when this row's Product AND Reason are one news headline.

    All three conditions must hold, so that a real recall description is
    never mistaken for a headline:

    * Product and Reason are both non-empty and are the SAME string. A row
      read from a notice has a product in one field and a hazard in the
      other; only a row built from a feed title has the title in both.
    * That string ends in a publisher attribution (" - Martha Stewart").
    * Notes carry a news-path provenance marker, so the row is known to
      have come from an aggregator rather than from a regulator's page.
    """
    product = str(row.get("Product") or "").strip()
    reason = str(row.get("Reason") or "").strip()
    if not product or not reason or product != reason:
        return False
    if not _HEADLINE_PUBLISHER_TAIL.search(reason):
        return False
    notes = str(row.get("Notes") or "").lower()
    return any(marker in notes for marker in _NEWS_PROVENANCE)


def reject_refusal(row: Dict[str, Any], reason: str) -> str:
    """"" if reviewer 1 may reject on this reason, else why it may not.

    Blocks TWO classes of rejection, and only these two:

    * "I could not find the page" — a statement about reachability, not
      about whether the notice exists;
    * "the hazard is a foreign body / mould / a heavy metal / …" — a
      statement that an IN-SCOPE hazard is a ground for rejection, which
      it is not (2026-11-26; see _IN_SCOPE_HAZARD_REASON).

    Every other reject on content — allergen-only, labelling, packaging,
    quality, pre-2026, not a recall, non-food, pet food — is reviewer 1
    doing its job and passes straight through, even on an authority URL.
    """
    why = str(reason or "").strip()
    if not why:
        return ""
    in_scope_hazard = in_scope_hazard_reason(why)
    transport = transport_refusal(why)
    if not in_scope_hazard and not transport \
            and not _not_found_verdict(why):
        return ""          # a content verdict; not this guard's business
    url = str(row.get("URL") or "").strip()
    if not url:
        return ""          # nothing on the row to contradict the model
    if not host_is_authority(url):
        return ""          # a news or unknown host proves nothing
    if in_scope_hazard:
        # Checked BEFORE the headline rule below, and deliberately so: this
        # refusal is about the GROUND reviewer 1 gave, not about the URL. An
        # in-scope hazard is not a reason to discard any row, whatever the
        # row's own text looks like, so the headline rule must not reach it.
        return (f"'{why[:90]}' names a hazard class this register PUBLISHES "
                f"— foreign material, mould, pest, heavy metals and chemical "
                f"contaminants are all in scope — so it is not a ground for "
                f"rejection. The notice is on the authority's own domain "
                f"({url}). Allergen-only, labelling, packaging, quality and "
                f"non-food remain yours to reject.")
    if row_text_is_an_aggregator_headline(row):
        # The remaining two refusals both rest on the URL being on the
        # authority's own domain. That proves the URL exists; it cannot prove
        # the notice is this row's recall, and this row carries no recall
        # description to hold it to. See the audit note above reject_refusal.
        # Reviewer 1's verdict stands.
        return ""
    if transport:
        return (f"the whole verdict on this row is {why[:60]!r} — a "
                f"transport failure, which is evidence about the network or "
                f"the server's health and never about the recall. The notice "
                f"is on the authority's own domain ({url}). Only a response "
                f"that proves the resource is gone (404/410) says anything "
                f"about the URL.")
    return (f"the row already carries an official regulator URL ({url}); "
            f"'{why[:90]}' is a statement about reachability, not about "
            f"whether the notice exists. Several regulator hosts return "
            f"403 to datacentre traffic for every page.")


# ── Breaking the refusal livelock (2026-09-25) ───────────────────────────
#
# reject_refusal above stops reviewer 1 discarding a row whose URL is
# already on a regulator's own domain. It has fired 15 times, and it was
# right every time. But refusing a rejection changed NOTHING ELSE: the row
# stayed at its input status, so the next pass asked the same model the
# same question about the same page and got the same answer, and the guard
# refused again. Three passes a day.
#
# The measured cost on 2026-09-25: ten rows stuck in Pending, the oldest
# since 2026-09-18 — roughly twenty-one wasted reviewer passes on a single
# RappelConso row, and a reviewer-1 queue that a freshness audit reads as
# STALE while the stage is in fact running perfectly and being overruled.
#
# The way out was sitting inside the refusal. Reviewer 1's job is to
# CONFIRM THE OFFICIAL URL. When the guard refuses a rejection it has
# already established, deterministically, that the row carries a URL on the
# authority's own domain — which is a stronger answer than the model was
# being asked for. So stop treating the refusal as "no verdict" and read it
# as the verdict it is.
#
# Two brakes, because a promotion on a negative deserves them:
#   * the URL must be a PER-RECALL url, not a board index — checked against
#     the country's own authority_item_url_regex where a config exists.
#     Without this, a landing page on the right host would be promoted, and
#     that is the Switzerland/Germany defect all over again.
#   * not on the first refusal. One refusal can be a transient fetch
#     failure, and one more pass costs nothing. It takes a SECOND refusal
#     for the pattern to be systematic.


def _item_url_regex_for(url: str):
    """The country config regex governing this host, or None.

    Matched on the authority_domain rather than a country code, because
    the row does not have to name a country we have a config for — France
    is the case in point: RappelConso is a native scraper and fr has no
    CountryConfig at all.
    """
    try:
        from urllib.parse import urlparse
        from pipeline.gap_finder.countries import get, all_codes
    except Exception:                                            # noqa: BLE001
        return None
    host = urlparse(str(url or "")).netloc.lower().split(":")[0]
    if host.startswith("www."):
        host = host[4:]
    if not host:
        return None
    for code in all_codes():
        try:
            cfg = get(code)
        except Exception:                                        # noqa: BLE001
            continue
        # Primary AND extra authority domains (2026-09-30). Checking only the
        # primary meant a second authority — NKFH for Hungary, the CAA
        # subdomains for Japan — fell through to the generic "any deep page"
        # fallback below instead of that country's per-recall pattern.
        doms = [str(getattr(cfg, "authority_domain", "") or "").lower()]
        doms += [str(d or "").lower()
                 for d in (getattr(cfg, "authority_domains_extra", None) or [])]
        for dom in doms:
            dom = dom[4:] if dom.startswith("www.") else dom
            if dom and (host == dom or host.endswith("." + dom)):
                return getattr(cfg, "authority_item_url_regex", None)
    return None


def url_is_self_evidently_official(url: str) -> str:
    """Why this URL needs no model to confirm it, or "" if it does.

    Deliberately conservative: an empty return means "ask again", never
    "reject". Nothing here can discard a row.
    """
    import re as _re
    u = str(url or "").strip()
    if not u or not host_is_authority(u):
        return ""
    rx = _item_url_regex_for(u)
    if rx:
        try:
            if not _re.search(rx, u, _re.I):
                # On the authority's own host but not a per-recall notice:
                # a board index, a category, or a shape the config does not
                # know. Not confirmable without reading it.
                return ""
        except _re.error:
            return ""
        return (f"the URL is on the authority's own domain AND matches that "
                f"authority's per-recall URL pattern")
    # No config for this host. Fall back to the shared listing check, so a
    # /categorie/1 or /food-alert-list link is never promoted this way.
    try:
        from review.url_validator import is_generic_url
        if is_generic_url(u):
            return ""
    except Exception:                                            # noqa: BLE001
        return ""       # cannot check → do not promote
    from urllib.parse import urlparse
    segs = [x for x in (urlparse(u).path or "").split("/") if x]
    if len(segs) < 2:
        return ""
    return ("the URL is on the authority's own domain and is a specific "
            "page, not a listing")


def refusal_count(notes: str) -> int:
    """How many times the guard has already refused a rejection on this row."""
    import re as _re
    return len(_re.findall(r"\[url-guard [\d-]+: reviewer 1 tried to reject",
                           str(notes or "")))

