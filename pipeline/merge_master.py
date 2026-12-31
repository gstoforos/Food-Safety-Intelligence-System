"""
Master merge logic (Pending-sheet architecture).

recalls.xlsx holds THREE sheets:
  - Recalls  : approved, published data (consumed by the weekly report)
  - Pending  : freshly scraped rows awaiting validation + review
  - NEWS     : unrelated news-feed sheet, preserved as-is

Daily pipeline flow:
  1. Scrapers write to Pending (via append_to_pending)
  2. Enrichment + URL validation + AI review run against Pending
  3. promote_approved() moves rows that pass all checks into Recalls
  4. Rejected rows stay in Pending with a rejection reason stored in Notes
     (prefixed "REJECTED: <reason> | <original notes>") so a human can triage.

Dedup:
  - Primary key: URL (lowercased, stripped)
  - Fallback:    date + company + pathogen
  - Dedup applies within Pending and across Pending->Recalls promotion.
"""
from __future__ import annotations
import json
import logging
import re
import unicodedata
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import List, Dict, Any, Tuple, Optional
from urllib.parse import urlparse
from openpyxl import load_workbook, Workbook
from openpyxl.styles import Font, PatternFill

from scrapers._models import Recall, infer_region
# The publish gate's controlled Region vocabulary, imported rather than
# copied so apply_label_aliases can never disagree with the gate that
# refuses the row (2026-11-19).
from pipeline._publish_gate import VALID_REGIONS


def _text(value: Any) -> str:
    """A cell's text, with a pandas EMPTY CELL read as "" (2026-11-10).

    ``pd.read_excel(...).to_dict("records")`` gives ``float('nan')`` for every
    empty cell, and **nan is truthy**, so the idiom used all over this module

        (row.get("RejectedBy") or "").strip()

    does not fall back — it calls ``.strip()`` on a float and raises
    ``AttributeError: 'float' object has no attribute 'strip'``. That is what
    killed ``pipeline.promote_gate_passing --apply`` on 2026-11-10, inside
    ``mark_rejected_with_counter``, while it was promoting seven verified
    rows: the whole run died and nothing was written.

    Wrapping in ``str()`` is NOT the fix for these columns, even though most
    of this module does exactly that: ``str(float('nan'))`` is the string
    ``"nan"``, and writing "nan" into RejectedBy would register a reviewer by
    that name and make the two-reviewer delete threshold fire on fiction.
    An empty cell means nothing was written, so it reads as "".
    """
    if value is None:
        return ""
    if isinstance(value, float) and value != value:       # NaN
        return ""
    t = str(value)
    return "" if t.strip().lower() in ("nan", "nat", "none") else t


log = logging.getLogger(__name__)

SCHEMA = ["Date", "Source", "Company", "Brand", "Product", "Pathogen", "Reason",
          "Class", "Country", "Region", "Tier", "Outbreak", "URL", "Notes"]

# ── Internal-only tracking columns (Recalls sheet only) ──────────────────
# These columns are appended to the Recalls sheet for internal bookkeeping
# and are EXCLUDED from the public-facing recalls.json that feeds the
# dashboard. See mirror_json_from_xlsx() for the filtering.
#
# DateAdded   — date the row was first promoted to Recalls (set once,
#               never changed). Used to distinguish original publication
#               date (Date) from when FSIS captured it.
# LastUpdated — date the row was last modified (any field changed). Set
#               by promote_approved on insert and by audit/fix code paths
#               that touch existing rows.
# LastChecked — date a URL gate (Gemini grounded check or url_guardian
#               reachability check) last validated this row's URL. Used
#               by url_guardian to skip rows checked recently and avoid
#               redundant Gemini grounded calls.
# report_week — sticky stamp identifying which weekly report this row
#               belongs to (e.g. "W19", "W20"). Set ONCE at promote time
#               from the row's Date using compute_report_week() and never
#               overwritten — even if the row is later edited or the URL
#               re-validated. The weekly builder filters by this stamp
#               instead of doing date-window math, so late-arriving rows
#               (e.g. scraped Wednesday for an event published the prior
#               Thursday) correctly land in the right week's report.
#               See compute_report_week() below for the rule.
#               Introduced 2026-05-10 per operator instruction.
# Analytical columns written by pipeline/enrich_schema.py. They exist for
# statistical stratification and are NOT part of what FSIS publishes:
# mirror_json_from_xlsx strips every name in this list from recalls.json,
# and the two public-xlsx builders use allow-lists that do not name them.
# Adding a column here is the ONLY thing that keeps it out of the dashboard.
_ENRICHMENT_COLUMNS = [
    "FoodCategory", "ProcessType", "ConsumptionState", "StorageCondition",
    "PackagingType", "PackagingForm", "PreservationSystem",
    "HazardGroup", "HazardCertainty",
    "NoticeType", "SeverityClass", "EventID",
    "EnrichedBy", "EnrichedAt", "EnrichmentTier",
]

RECALLS_INTERNAL_COLUMNS = ["DateAdded", "LastUpdated", "LastChecked",
                            "report_week"] + _ENRICHMENT_COLUMNS
RECALLS_SCHEMA = SCHEMA + RECALLS_INTERNAL_COLUMNS

# Pending sheet has the same columns plus three tracking columns.
# Audit 2026-05-05 — added RejectedBy column to track which reviewers have
# rejected this row. Stored as a comma-separated set of reviewer names
# (e.g. "claude-check,gemini-url-gate"). Used by mark_rejected_with_counter
# to physically delete rows once 2+ DIFFERENT reviewers have rejected.
PENDING_SCHEMA = SCHEMA + ["ScrapedAt", "Status", "RejectedBy"]

# ── Rejected sheet — DEPRECATED 2026-05-11 ─────────────────────────────
# The standalone "Rejected" sheet was removed (per operator decision)
# in favor of Weekly_Rejected as the single source of rejection truth.
# REJECTED_SCHEMA is kept here only because external scripts may still
# import the name. New code should reference WEEKLY_REJECTED_HEADERS
# in pipeline/weekly_rejected_capture.py instead.
REJECTED_SCHEMA = SCHEMA + ["ScrapedAt", "Status", "RejectedBy", "RejectedAt"]

NEWS_HEADERS = ["Published (UTC)", "Pathogen", "Event", "Source", "Title",
                "Link", "Retrieved (UTC)"]

# Status values used in the Pending sheet
STATUS_PENDING = "pending"
STATUS_APPROVED = "approved"   # transient — promoted rows are removed from Pending
STATUS_REJECTED = "rejected"

# ── Gap-finder gating state machine (audit 2026-04-29) ──────────────────
# Gap-finder rows (Tavily/Exa/Gemini/Claude/OpenAI search-based recall
# discovery) are LESS trustworthy than scraper rows because they come from
# search-engine indexes, not from authoritative regulator pages. Per
# operator policy, they must NOT be auto-promoted to Recalls. Instead,
# they sit in Pending under one of these gating states until they pass:
#   1. Two independent Gemini URL grounding checks (different runs,
#      different model invocations — non-determinism is the point), then
#   2. One Claude page-content verification.
# State transitions (see promote_gap_rows.py / url_gate_gemini.py /
# claude_check.py for the implementations):
#   pending_gap     -- written by gap-finders; first url_gate run will
#                      either advance to pending_gap_v1 or reject.
#   pending_gap_v1  -- one Gemini URL pass. Second url_gate run advances
#                      to pending_gap_v2 or rejects.
#   pending_gap_v2  -- two Gemini URL passes. claude_check advances to
#                      pending (eligible for normal merge) or rejects.
# promote_approved skips ANY pending_gap* row — they never reach Recalls
# until claude_check has flipped them back to plain "pending".
STATUS_PENDING_GAP    = "pending_gap"
STATUS_PENDING_GAP_V1 = "pending_gap_v1"
STATUS_PENDING_GAP_V2 = "pending_gap_v2"

# ── Enrichment gating (audit 2026-05-08) ───────────────────────────────
# Scraper rows that arrive with an empty Pathogen field — typically from
# HTML-listing fallback paths (FSAI, INVIMA, RappelConso "sans marque",
# CFIA L1 placeholder rows) — used to be hard-rejected at the pathogen
# scope gate. That meant signal got dumped on the floor whenever the
# orchestrator ran without claude_check (`ai=False, review=False`).
# Now they're admitted to Pending under this status. claude_check and
# the Gemini enrichers look for STATUS_PENDING_ENRICHMENT rows, fill in
# Pathogen from the page content, and flip the status back to plain
# "pending" (or rejected if the pathogen turns out to be out of scope).
# promote_approved skips this status — same structural guarantee that
# protects pending_gap* rows.
STATUS_PENDING_ENRICHMENT = "pending_enrichment"

# Sentinel reason returned by validate_pending_row for rows that pass
# every other gate but have an empty Pathogen field. append_to_pending
# converts this into Status=STATUS_PENDING_ENRICHMENT instead of the
# default Status=STATUS_PENDING.
OK_PENDING_ENRICHMENT = "OK_PENDING_ENRICHMENT"

# ── Transient-failure parking (audit 2026-07-28) ───────────────────────
# A row whose content check could not COMPLETE — the page fetch failed, the
# reviewer API errored, the response didn't parse — must not auto-promote
# (nothing verified it), but it is not a gap-finder row either.
#
# Before this status existed, claude_check parked such rows in
# STATUS_PENDING_GAP_V2. That was a DEMOTION: a normal scraper row got
# pushed into the gap-finder state machine, whose only exit is a
# successful Claude pass. When the fetch failure was permanent rather
# than transient the row could never escape:
#
#     fetch fails -> SKIP -> parked in pending_gap_v2 -> blocked from
#     promotion -> exit requires a Claude pass -> which requires the
#     fetch -> which still fails.
#
# 2026-07-24..28: rappel.conso.gouv.fr began serving an incomplete TLS
# chain. 24 rows locked solid — 16 Listeria, 3 STEC, 2 Salmonella,
# Norovirus, Ochratoxin, Aflatoxin — while every run reported a green
# "+0 promoted". Publication stopped for four days and nothing alarmed.
#
# STATUS_PENDING_RETRY keeps the fail-closed guarantee (still
# non-promotable) while preserving the row's identity as an ordinary
# pending row: claude_check flips it straight back to "pending" on the
# next successful pass, in the same run, so it promotes immediately.
STATUS_PENDING_RETRY = "pending_retry"

# ── Transient-failure parking (audit 2026-07-28) ───────────────────────
# A row whose verification could not COMPLETE (fetch failed, reviewer API
# errored) must not auto-promote, but it is not a gap-finder row either.
# Parking it in STATUS_PENDING_GAP_V2 was a DEMOTION whose only exit is a
# successful Claude pass — a closed loop when the fetch failure is
# permanent. This status is equally non-promotable but keeps the row's
# identity, so claude_check flips it straight back to "pending" on the
# next successful pass and it promotes in the same run.
STATUS_PENDING_RETRY = "pending_retry"

GAP_GATING_STATUSES = frozenset({
    STATUS_PENDING_GAP, STATUS_PENDING_GAP_V1, STATUS_PENDING_GAP_V2,
})

# Any non-promotable Pending status. promote_approved uses this set as
# the structural lock against auto-promotion. Add new gating statuses
# here, NOT to GAP_GATING_STATUSES (which retains its narrow gap-finder
# semantics for code that introspects it).
NON_PROMOTABLE_STATUSES = GAP_GATING_STATUSES | frozenset({
    STATUS_PENDING_ENRICHMENT,
    STATUS_PENDING_RETRY,
})


# ---------------------------------------------------------------------------
# Weekly-report stamping (audit 2026-05-10)
# ---------------------------------------------------------------------------
# Each row promoted to Recalls is stamped with `report_week` so the weekly
# builder can filter by the stamp instead of computing a date window. This
# matters for late-arriving rows: a row scraped Wednesday for an event
# published the prior Thursday must end up in LAST week's report — not this
# week's. Stamping at promote time (from the row's Date, not the scrape
# time) makes that automatic.
#
# RULE: report_week = "W{nn}" where nn = ISO week number of the SMALLEST
# Friday F such that F > row_date (strictly greater, not >=).
#
# Why "strictly greater": each weekly report ships Friday morning. A row
# dated Friday F itself isn't yet captured by F's AM scrape, so it lands
# in the NEXT week's report. Verifications (with date → next-Fri-strict
# → ISO week of that Friday):
#   2026-05-01  Fri  →  2026-05-08  →  W19
#   2026-05-02  Sat  →  2026-05-08  →  W19
#   2026-05-07  Thu  →  2026-05-08  →  W19
#   2026-05-08  Fri  →  2026-05-15  →  W20
#   2026-05-14  Thu  →  2026-05-15  →  W20
#
# The stamp is STICKY — once set, never recomputed. URL re-validation,
# pathogen enrichment, and any other audit-fix code paths that touch an
# existing Recalls row must NEVER overwrite report_week.
#
# All Recalls insertions go through promote_approved() — there's no other
# code path that writes to Recalls — so stamping there covers every row.
# That includes the audit-2026-05-11 pending_enrichment unlock path: when
# stranded rows get their Status flipped back to "pending" and Claude's
# clean-row shortcut approves them, they pass through promote_approved
# and get stamped from their own Date (not the scrape time), so a
# previously-stuck row published 2026-05-05 stamps as W19 even if the
# unlock happens in week 21.
# ─── The reporting week ────────────────────────────────────────────────────
# "thursday"  the original rule: report_week is the ISO week of the smallest
#             Friday STRICTLY AFTER the row date, so the week runs Fri->Thu
#             and the report ships Friday morning.
# "iso"       from 2026-09: report_week is the plain ISO week of the row's own
#             date. The week runs Mon->Sun and the report ships Monday.
#
# Why it changed: a Friday-morning build cannot see Friday's own recalls, and
# Thursday's have had less than a day to be confirmed, so late rows kept
# landing in the following week's report. Monday gives Thursday four days and
# Friday three, across a weekend when almost nothing is published.
#
# The stamp is written ONCE at promote time and never rewritten, so rows
# published under either rule keep the stamp they were given. Do not migrate
# historical rows: that would silently rewrite months of published weeks.
WEEK_RULE = "iso"


def compute_report_week(date_str: str) -> str:
    """Return the report_week stamp for a given row date.

    Args:
        date_str: ISO date string (YYYY-MM-DD) or anything coerce-able.

    Returns:
        "W{nn}" where nn is zero-padded ISO week of the next-Friday-after.
        Empty string if the date can't be parsed.
    """
    if not date_str:
        return ""
    try:
        d = datetime.strptime(str(date_str)[:10], "%Y-%m-%d").date()
    except (ValueError, TypeError):
        return ""
    if WEEK_RULE == "iso":
        # ISO week of the row's own date. The week runs Monday 00:00 to
        # Sunday 23:59 and the report is built on the Monday after it
        # closes, so a Friday-dated row belongs to the week it happened in
        # and the builder can still see it.
        return f"W{d.isocalendar()[1]:02d}"

    from datetime import timedelta as _td
    # Mon=0 .. Fri=4 .. Sun=6
    days_until_next_friday = (4 - d.weekday()) % 7
    if days_until_next_friday == 0:
        # d itself is Friday — strict next is +7
        days_until_next_friday = 7
    next_friday = d + _td(days=days_until_next_friday)
    return f"W{next_friday.isocalendar()[1]:02d}"


# ---------------------------------------------------------------------------
# Dedup
# ---------------------------------------------------------------------------
# Content-identity dedup for agencies with no stable alert id in the URL
# (audit 2026-07-09). Host-scoped: every other regulator is unaffected.
try:  # pragma: no cover
    from pipeline._url_identity import (
        has_stable_id as _identity_has_stable_id,
        content_key as _identity_content_key,
    )
except Exception:  # pragma: no cover
    def _identity_has_stable_id(url: str) -> bool:
        return True

    def _identity_content_key(row: Dict[str, Any]) -> str:
        return ""


#: Percent-escapes that are safe to decode in a dedup key: punctuation a
#: regulator's own CMS escapes in one address and prints literally in
#: another. Structural escapes (%2F %3F %23 %26 %3D %25) are NOT here on
#: purpose — see the note inside _normalize_url_for_dedup.
_PUNCT_ESCAPES = {"%28": "(", "%29": ")", "%27": "'", "%2c": ",", "%21": "!"}
_PUNCT_ESCAPE_RX = re.compile("|".join(_PUNCT_ESCAPES), re.IGNORECASE)


def _normalize_url_for_dedup(url: str) -> str:
    """Normalize a URL for dedup comparison.

    Audit 2026-05-06: previously the dedup key was just url.strip().lower().
    That missed http:// vs https:// duplicates — production showed a Tavily-
    sourced http://www.fsis.usda.gov/... slipping past the gate even though
    the https:// version was already in Recalls.

    Normalizations applied (all lowercase):
      • strip protocol (http:// → '', https:// → '')
      • strip leading 'www.'
      • strip trailing '/'
      • strip URL fragment '#...'
      • strip non-canonical query strings (utm_*, ref, etc.) but PRESERVE
        identifier-style query params (permalink, id, fiche, ref, recall_id,
        search_api_fulltext)

    Audit 2026-07-26 — TWO OVER-COLLAPSES FOUND, each discarding the only
    thing distinguishing one recall from another on the same host:

      1. FDA serves individual recalls off ONE search endpoint, with the
         recall number in `search_api_fulltext` (H-0700-2026 / H-0699 /
         H-0698 — three separate California Dairies recalls). That param
         was not a keeper, so all three collapsed to the bare search URL
         and two could be silently dropped as "duplicates" on a promote.
      2. Italy's Salute publishes several recalls inside ONE shared PDF,
         addressing each by fragment (flax seeds / hydrocyanic acid vs
         sheep cheese / Listeria). Stripping the fragment collapsed them.

    Fragments are normally presentation-only and must still be stripped
    (that is what makes ...page#section a duplicate of ...page). The narrow
    exception is a document URL: on a .pdf path the host serves a shared
    file and the fragment is the per-recall anchor, so it is identity-
    bearing and is preserved.
    """
    if not url:
        return ""
    s = url.strip().lower()
    base, sep, frag = s.partition("#")
    keep_frag = bool(sep and frag and base.split("?", 1)[0].endswith(".pdf"))
    # recallswiss.admin.ch (audit 2026-09-04) is a single-page application:
    # every notice lives at .../customer-access/#Recalls/<id>, so the
    # fragment IS the identity. Stripping it collapsed five distinct Swiss
    # recalls to one key. Kept only for that host and only for a routed id.
    if sep and frag and "recallswiss.admin.ch" in base and re.match(r"recalls/\d+", frag):
        keep_frag = True
    s = base
    if s.startswith("https://"):
        s = s[8:]
    elif s.startswith("http://"):
        s = s[7:]
    if s.startswith("www."):
        s = s[4:]
    # ── Percent-escaped punctuation (audit 2026-12-31) ────────────────────
    # The SAME identity-split as admin.ch, AESAN and FSA above, and this one
    # needs no language segment and no host rule: one percent-escape is
    # enough. FSAI's listing addresses alert 2026.74 as
    #
    #   fsai.ie/News-and-Alerts/Food-Alerts/Recall-of-EL-AVION-Pink-Pepper-
    #   %28Botes-gigantes-pim
    #
    # and the official-feed collector addresses the same page with a literal
    # "(". Lowercasing (above) already handles the case difference; "%28"
    # against "(" is what is left, and it gave one alert two dedup keys.
    # Measured on the workbook of 2026-12-31: SEVEN copies of that one alert
    # across five sheets, split 5/2 between the two keys — published as
    # Recalls[66], live in Pending, twice in Weekly_Rejected and twice in
    # Rejected — each copy having taken its own independent trip through the
    # reviewers and come back with a different verdict on the same recall.
    #
    # Only the punctuation escapes are decoded, and deliberately not %2F,
    # %3F, %23, %26, %3D or %25: those decode to the characters that give a
    # URL its structure, so decoding them could fold a query or a path
    # boundary into the key and collapse two genuinely different recalls.
    # Multi-byte escapes (%C3%A9 and the like) are left alone for the same
    # reason — a half-decoded UTF-8 sequence is not an identity.
    #
    # MEASURED BEFORE IT WAS WRITTEN, over all 6,281 URLs in all five sheets
    # of the 2026-12-31 workbook: exactly two dedup groups change. This FSAI
    # alert (two keys collapse to one) and the Italian courgette-jam PDF,
    # whose published and rejected copies are re-keyed together and do not
    # merge with anything. No other key in the register moves.
    s = _PUNCT_ESCAPE_RX.sub(lambda m: _PUNCT_ESCAPES[m.group(0).lower()], s)
    # admin.ch newsroom (2026-09-07): one federal release is served at
    # /de/, /fr/, /it/ (and mirrored on every department host) under the
    # same message id, e.g. blv.admin.ch/de/newnsb/vJOE6VgGBqlJ and
    # blv.admin.ch/fr/newnsb/vJOE6VgGBqlJ. The BLV scraper published the
    # German page of the OSAV Nautica trout warning beside the French page
    # already in Recalls. The language segment and the host are not
    # identity; the message id is.
    m = re.match(r"^[a-z0-9.-]*admin\.ch/(?:[a-z]{2}/)?newnsb/([a-z0-9]+)", s)
    if m:
        s = "admin.ch/newnsb/" + m.group(1)
    # ── AESAN (ES) language variants (audit 2026-10-28) ───────────────────
    # The SAME admin.ch bug, on Spain's agency, and this one cost a
    # Tier-1 row. AESAN serves one alert at
    #     aesan.gob.es/alertas/<id>          (Spanish, no segment)
    #     aesan.gob.es/{en,ca,eu,gl,va,fr}/alertas/<id>
    # — up to seven addresses for one notice. Measured on the workbook of
    # 2026-10-28: alert 2026_72 (Listeria in cooked mussels) was PUBLISHED
    # at the bare address while two further language copies waited in
    # Pending and three more sat in Rejected; alert 2026_75 (Salmonella in
    # Arkan sesame tahini) had SIX copies, 2026_74 two, 2026_73 one. Each
    # copy took its own independent trip through the reviewers and came
    # back with a different verdict on the same recall.
    #
    # The language segment is presentation; the alert id is the identity.
    # Host-scoped and limited to the language codes the site actually
    # serves, so a real first path segment ("alertas", "actualidad",
    # "aecosan") is never mistaken for one.
    m = re.match(r"^aesan\.gob\.es/(?:en|ca|eu|gl|va|fr|es)/(.+)$", s)
    if m:
        s = "aesan.gob.es/" + m.group(1)
    # ── FSA (UK) alert hosts (audit 2026-11-08) ───────────────────────────
    # The SAME identity-split as admin.ch and AESAN above, on the UK agency,
    # and this one is already sitting in the workbook six times over. One FSA
    # alert is addressable on three food.gov.uk hosts:
    #
    #   alerts.food.gov.uk/news-alerts/alert/fsa-prin-38-2026   (the page)
    #   data.food.gov.uk/food-alerts/id/FSA-PRIN-38-2026        (the API record)
    #   food.gov.uk/news-alerts/alert/fsa-prin-02-2026          (bare host)
    #
    # The PRIN notation is the identity — data.food.gov.uk returns it as the
    # record's own `notation`, and the two addresses carry the same title,
    # company, hazard and product list. The host is not identity.
    #
    # Measured on the workbook of 2026-11-08 by sweeping every food.gov.uk
    # URL in all five sheets through this function and grouping by notation:
    # 8 of 28 notations had more than one dedup key, and SIX of them —
    # fsa-prin-28, 38, 39, 40, 41 and 42 of 2026 — were PUBLISHED under one
    # host form while an independently-reviewed copy of the same alert sat
    # REJECTED under another. On 2026-11-08 a third copy of fsa-prin-38-2026
    # (the alerts.food.gov.uk/article/6816/… form) reached the front of the
    # publish gate and would have been promoted as a seventh row for a
    # recall the register has carried since 2026-08-07.
    #
    # The `-update-N` suffix is deliberately KEPT in the key. FSA republishes
    # an amended alert at its own slug and this register publishes those as
    # separate rows (fsa-prin-02-2026 plus update-1 and update-2; 28 plus
    # update-1; 47 plus update-1). Collapsing them would start discarding
    # extensions as duplicates, which is a different question and not one
    # this normalizer should answer on its own.
    #
    # The /article/<n>/<slug> form carries no notation and cannot be mapped
    # here without fetching the page; it is left alone on purpose.
    m = re.match(
        r"^(?:[a-z0-9-]+\.)?food\.gov\.uk/.*?"
        r"(fsa-(?:prin|aa|fafa)-\d+-\d{4}(?:-update-\d+)?)",
        s,
    )
    if m:
        s = "food.gov.uk/food-alerts/" + m.group(1)
    if "?" in s:
        path, _, query = s.partition("?")
        keepers = []
        for kv in query.split("&"):
            k = kv.split("=", 1)[0]
            # "search" joins the keepers ONLY for openFDA's enforcement
            # endpoint (audit 2026-09-18). Eight Tier-1 rows were moved off
            # fda.gov's ?search_api_fulltext= listing — a keyword search
            # whose answer changes on re-index — and onto
            #     api.fda.gov/food/enforcement.json?search=recall_number:"H-…"
            # which pins one permanent record. But "search" was not a
            # keeper, so all eight collapsed to the bare endpoint and any
            # later promotion could be dropped as a duplicate of any of
            # them. This is bug 1 in the 2026-07-26 audit above, recurring
            # on a new host: the query param IS the identity.
            # 2026-10-01: the same bug on three Asian hosts, found when a
            # verified CAA recall was dropped as "already approved". Their
            # recall id lives in the query string, so every recall after the
            # first collapsed to one key and was skipped without a word:
            #   recall.caa.go.jp  /result/detail.php?rcl=00000035897
            #   mfds.go.kr        /brd/m_61/view.do?seq=43210
            #   fda.moph.go.th    /media.php?name=09_2026_x.pdf
            # Host-scoped, so a "seq"/"name" anywhere else is still stripped.
            # 2026-10-05: the SAME bug, third recurrence, on two more
            # hosts — found by sweeping every URL in the workbook through
            # this function and asking which distinct URLs collapse to one
            # key (tests/test_a_query_param_recall_id_is_never_dropped.py
            # now does that sweep on every run):
            #   fsis.usda.gov  /recalls-alerts?search=015-2026
            #                  /recalls-alerts?search=019-020-2026
            #                  /recalls-alerts?search=PHA-08082026-01
            #     — three DIFFERENT USDA FSIS recalls, all collapsing to
            #       the bare listing endpoint "fsis.usda.gov/recalls-alerts".
            #       "search" was a keeper for api.fda.gov only, so the host
            #       that files recalls by number was not covered. All three
            #       sit in Rejected today, so nothing published is wrong —
            #       but the next FSIS recall arriving on that shape would
            #       be dropped as a duplicate of one of them, in silence.
            #   beaconbio.org  /en/report/?reportid=<uuid>&eventid=<uuid>
            #     — every report is served off one path with the identity
            #       entirely in the query string.
            # 2026-11-28: the SAME bug, FOURTH recurrence, caught by the
            # sweep in tests/test_a_query_param_recall_id_is_never_dropped.py
            # — which was RED on main this morning:
            #   pesquisa.in.gov.br /imprensa/jsp/visualiza/index.jsp
            #       ?jornal=515&pagina=106&data=17/11/2026
            #       ?jornal=515&pagina=197&data=25/11/2026
            #     — Brazil's Diário Oficial da União serves EVERY page of
            #       every edition off one index.jsp. ANVISA's resolutions
            #       (resoluções-RE) are addressed only by the triple
            #       (jornal, pagina, data), so without those three keepers
            #       every Brazilian recall notice after the first collapses
            #       to the bare endpoint. The two URLs above are both in
            #       Weekly_Rejected today, so nothing PUBLISHED is wrong —
            #       but the next ANVISA notice arriving on that shape would
            #       be dropped as a duplicate of one of them, in silence.
            #       ANVISA is a live source (3 rows, newest 2026-10-28).
            #   szpi.gov.cz /en/docDetail.aspx?docid
            #     — the same latent shape, found by the same sweep widened
            #       to "a query string all of whose params are stripped".
            #       SZPI addresses a document by `docid` and nothing else;
            #       the one URL in the workbook (Weekly_Rejected) carries a
            #       VALUELESS `docid`, so it has no collision partner yet
            #       and no test fires. SZPI is live (5 rows, newest
            #       2026-10-20), so the next docDetail URL would collide
            #       with it. Added now rather than after it costs a row.
            if k in ("permalink", "id", "fiche", "ref", "recall_id",
                     "search_api_fulltext") or (
                    k == "search" and "api.fda.gov" in path) or (
                    k == "search" and "fsis.usda.gov" in path) or (
                    k in ("reportid", "eventid") and "beaconbio.org" in path) or (
                    k == "rcl" and "caa.go.jp" in path) or (
                    k == "seq" and "mfds.go.kr" in path) or (
                    k in ("jornal", "pagina", "data")
                    and "in.gov.br" in path) or (
                    k == "docid" and "szpi.gov.cz" in path) or (
                    k == "name" and "fda.moph.go.th" in path):
                keepers.append(kv)
        s = path + (("?" + "&".join(keepers)) if keepers else "")
    if s.endswith("/"):
        s = s[:-1]

    # ── FSANZ amended-alert republication (audit 2026-08-02) ───────────────
    # Food Standards Australia New Zealand does not update a recall alert in
    # place. When an alert is amended it is republished at a NEW slug carrying
    # a status prefix, and BOTH pages stay live:
    #
    #   .../recall-alert/auxico-perth-pty-ltd-lgm-hot-chilli-oil-275g
    #   .../recall-alert/updated-300726-auxico-perth-pty-ltd-lgm-hot-chilli-oil-275g
    #
    # Same company, same product, same recall — one hazard, two addresses. The
    # URL-keyed dedup saw a second address and minted a second row, which then
    # took an independent trip through the reviewers and came back carrying an
    # invented Pathogen at Tier 1 while the correct original sat two rows away
    # in the same sheet. It went out in a subscriber alert.
    #
    # Stripping the status segment collapses the two. Scoped to the FSANZ host
    # and the /recall-alert/ path so no other regulator's slugs are touched,
    # and anchored at the START of the slug so a product legitimately named
    # "...updated..." mid-slug is unaffected.
    if s.startswith("foodstandards.gov.au/food-recalls/recall-alert/"):
        head, _, slug = s.rpartition("/")
        stripped = re.sub(r"^(?:updated?|update|revised|corrected|amended)"
                          r"-\d{4,8}-", "", slug)
        if stripped and stripped != slug:
            s = head + "/" + stripped

    if keep_frag:
        s = s + "#" + frag
    return s


def _dedup_key(row: Dict[str, Any]) -> str:
    """
    URL primary (normalized), fallback to date+company+pathogen.

    Exception (audit 2026-07-09): hosts that carry NO stable alert identifier
    in their URLs are keyed on row CONTENT instead. For those agencies the same
    alert is reachable at several distinct URLs, so a URL key mints a fresh row
    on every rediscovery. fsai.ie is the only such host today; every other
    regulator keeps the exact URL-keyed behaviour it had before.
    """
    raw_url = str(row.get("URL") or "").strip()
    if raw_url and not _identity_has_stable_id(raw_url):
        return _identity_content_key(row)
    url = _normalize_url_for_dedup(raw_url)
    if url:
        return url
    co = unicodedata.normalize("NFD", row.get("Company") or "").encode("ascii", "ignore").decode().lower()
    co = re.sub(r"[^a-z0-9]", "", co)[:30]
    return f"{row.get('Date','')}|{co}|{(row.get('Pathogen','') or '')[:30]}"


# ---------------------------------------------------------------------------
# Date-consistency check (audit 2026-05-06: defense-in-depth)
# ---------------------------------------------------------------------------
# Production failure 2026-05-06: two USDA FSIS recalls from 2018 ("Oct. 19,
# 2018" Envolve Foods Listeria + "March 29, 2018" Target Corp Listeria)
# were promoted from Pending to Recalls and surfaced on the public dashboard
# with Date=2026-05-06 (today's date stamped by the Tavily date-extractor
# fallback). Three independent gates failed:
#   1. Tavily date-extractor regex didn't accept "Oct." (period after abbrev)
#   2. URL gate Gemini returned prose; parse-failure path defaulted to PASS
#   3. Pending → Recalls promotion had NO date-sanity check at all
#
# This function is the third-line defense. It compares the Date field
# against any date pattern found in Notes. If Notes mentions a year that's
# more than 1 year older than Date's year, the promotion is rejected and
# the row stays in Pending for manual review.

# A details-table row label leaked into a firm-name value (FDA press pages:
# "Brand Name(s) No Brand"). Anchored at the start; see _write_sheet.
_FDA_FIELD_LABEL = re.compile(
    r"^\s*(?:brand\s+name\(s\)|brand\s+names?|company\s+name)\s*[:\-–]?\s+",
    re.IGNORECASE)

# Date-extraction regex used at the promotion gate. Matches:
#   "Oct. 19, 2018"   "March 29, 2018"   "2018-10-19"   "19 March 2018"
_PROMOTION_OLD_DATE_RX = re.compile(
    r"\b(?:"
    r"(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec|"
    r"january|february|march|april|june|july|august|"
    r"september|october|november|december)\.?\s+\d{1,2}[,\s]+(\d{4})"
    r"|"
    r"(\d{4})-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])"
    r"|"
    r"\d{1,2}\s+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec|"
    r"january|february|march|april|june|july|august|"
    r"september|october|november|december)\.?\s+(\d{4})"
    r")\b",
    re.IGNORECASE,
)


def _check_date_consistency(row: Dict[str, Any]) -> Optional[str]:
    """Reject promotion when Notes mentions a year far older than Date field.

    Returns None if the row is consistent (or no date found in Notes).
    Returns a rejection-reason string if inconsistent.

    Heuristic: scan Notes for date patterns; if the OLDEST year mentioned
    is more than 1 calendar year older than the Date field's year, the
    Date field is almost certainly a date-extractor fallback (today's
    date stamped on an old archived page).

    Conservative — only rejects when the gap is unambiguous (>1 year).
    Rows where Notes mentions e.g. "in 2025" while Date is 2026 will pass.
    """
    date_field = str(row.get("Date") or "")[:10]
    notes = _text(row.get("Notes"))
    if not date_field or not notes:
        return None
    try:
        date_year = int(date_field[:4])
    except ValueError:
        return None

    # Find all 4-digit years mentioned in date contexts in Notes
    #
    # ── A DISTRIBUTION DATE IS NOT A STALE PAGE. 2026-11-29. ────────────
    # This gate exists to catch today's date stamped on an ARCHIVED page.
    # It read every dated phrase in Notes as evidence of that, including
    # the one thing recall notices say most often: how long the product
    # had been on sale. Any note quoting a distribution start two or more
    # years back therefore killed the promotion — silently, because
    # promote_approved appends no reason on this path and
    # promote_gate_passing had already printed the row as gate-passing.
    #
    # MEASURED 2026-11-29. The operator row for FDA's PRE-FORMANCE BLACK
    # recall (undeclared DMAA, FDA publish date 27 Nov 2026) was refused
    # because its verification note quotes the FDA's own sentence
    # "distributed to consumers across the United States through
    # AdvancedSupps.com ... beginning May 6, 2023". Date 2026-11-27,
    # oldest year in Notes 2023, so the row was held as a date-extractor
    # fallback on an archived page. Nothing about it was stale: 2023 is
    # when the product went on sale, which is why the recall is wide.
    #
    # So a year in a DISTRIBUTION or SALE context is skipped. The stale-
    # page signal this gate wants is a PUBLICATION date, and those
    # phrases are not among the ones below. Narrow by construction: the
    # context word must sit within 60 characters before the match, so an
    # unqualified old date still trips the gate exactly as before.
    _DIST_CONTEXT = (
        "distribut", "sold", "sale", "on sale", "beginning", "since",
        "from ", "commercialis", "commercializ", "marketed", "supplied",
        "shipped", "produced", "manufactur", "packed", "vendu",
        "commercialisé", "commercialise", "verkauft", "vendido",
        "venduto", "solgt", "myyty", "sprzedaw",
    )
    years_found = []
    for m in _PROMOTION_OLD_DATE_RX.finditer(notes):
        lead = notes[max(0, m.start() - 60):m.start()].lower()
        if any(w in lead for w in _DIST_CONTEXT):
            continue
        for g in m.groups():
            if g and g.isdigit() and len(g) == 4:
                yr = int(g)
                if 2000 <= yr <= date_year + 1:
                    years_found.append(yr)
                break

    if not years_found:
        return None

    oldest = min(years_found)
    if oldest <= date_year - 2:
        return (f"date_inconsistent: Date field is {date_field} but Notes "
                f"mentions {oldest} (likely date-extractor fallback on an "
                f"archived page)")
    return None


# ---------------------------------------------------------------------------
# Near-duplicate detection (catches same-recall-different-URL cases)
# ---------------------------------------------------------------------------
# Why this exists: regulators sometimes publish the same recall under two
# URL formats (FDA's canonical company-slug URL vs. their share-link
# "?permalink=<hash>" wrapper). The OpenAI/search-based gap finders find
# the wrapper URL while the direct scraper finds the canonical URL —
# string dedup can't catch this because the URLs are entirely different
# paths. Even the date+company+pathogen fallback fails when the gap-finder
# discovers the recall N days after the scraper did (different Date field).
#
# The near-dup index keys on (source, normalized_company, pathogen) and
# stores a list of dates. A new row is rejected if there's already an
# entry with the same key dated within NEAR_DUP_WINDOW_DAYS days. This
# blocks rediscovery duplicates without blocking legitimate same-company
# recurring recalls (which are usually months apart).
NEAR_DUP_WINDOW_DAYS = 30


def _near_dup_key(row: Dict[str, Any]) -> str:
    """Normalized (source, company, pathogen) tuple — date-independent."""
    src = (row.get("Source") or "").strip().lower()
    co = unicodedata.normalize("NFD", row.get("Company") or "").encode("ascii", "ignore").decode().lower()
    co = re.sub(r"[^a-z0-9]", "", co)[:30]
    pa = (row.get("Pathogen") or "").strip().lower()[:50]
    if not (src and co and pa):
        return ""  # missing any of the three — can't make a meaningful match
    return f"{src}|{co}|{pa}"


# ── A SECOND, NARROWER KEY: THE SAME FIRM UNDER TWO LEGAL FORMS ────────────
# Audit 2026-10-27. One MPI (NZ) recall published TWICE, on 2026-10-24:
#
#   Hutchinsons Ltd      .../news/media-releases/arla-protein-pudding-recalled-…
#   Hutchinsons Limited  .../recalled-food-products/arla-protein-pudding-vanilla-cookie
#
# Same regulator, same date, same product string, same hazard, two of MPI's
# own pages for one recall — exactly the "same recall, different URL" case
# the key above exists to catch. It missed because the key strips
# punctuation but not the CORPORATE FORM: "hutchinsonsltd" and
# "hutchinsonslimited" are different strings.
#
# WHY THE COMPANY KEY ITSELF IS NOT LOOSENED. Stripping the legal form from
# _near_dup_key was tried first and MEASURED on all 2184 published rows: it
# would have caught this pair AND suppressed two real recalls — three
# separate RappelConso fiches (23016, 23018, 23033) from one Chevenet STEC
# incident, published as "CHEVENET SARL" and "Chevenet" for three DIFFERENT
# products (Satonnay 140 g, Tonnelet, fresh goat cheese). That key omits
# Product on purpose, so loosening the company half makes a blunt rule
# blunter and costs real notices.
#
# So this is a SECOND rule, strictly additive, that pays for the looser
# company match by requiring the PRODUCT to agree as well. MEASURED on the
# same 2184 rows: it matches the Hutchinsons pair and nothing else — the
# Chevenet fiches differ in Product and are untouched.
_CORPORATE_FORMS = frozenset("""
    limited ltd inc incorporated llc llp plc corp corporation company co
    gmbh mbh ag sa sas sarl srl spa bv nv as ab oy oyj aps kft sro zoo
    pty kg ohg eurl scea earl gaec snc sl slu lda doo dd
""".split())


def _company_base(company: Any) -> str:
    """Company with trailing corporate-form tokens removed, for matching only.

    "Hutchinsons Ltd" and "Hutchinsons Limited" -> "hutchinsons". Never
    written to a row: the Source column and the Company column keep the
    regulator's own wording.
    """
    s = unicodedata.normalize("NFD", str(company or "")).encode(
        "ascii", "ignore").decode().lower()
    toks = [t for t in re.split(r"[^a-z0-9]+", s) if t]
    while toks and toks[-1] in _CORPORATE_FORMS:
        toks.pop()
    return "".join(toks)[:30]


def _same_firm_same_product_key(row: Dict[str, Any]) -> str:
    """(source, legal-form-insensitive company, pathogen, product) or ""."""
    src = (row.get("Source") or "").strip().lower()
    co = _company_base(row.get("Company"))
    pa = (row.get("Pathogen") or "").strip().lower()[:50]
    pr = unicodedata.normalize("NFD", str(row.get("Product") or "")).encode(
        "ascii", "ignore").decode().lower()
    pr = re.sub(r"[^a-z0-9]", "", pr)[:60]
    if not (src and co and pa and pr):
        return ""
    return f"{src}|{co}|{pa}|{pr}"


def _build_near_dup_index(rows: List[Dict[str, Any]]) -> Dict[str, List[str]]:
    """Return {key: [date_str, ...]} for all rows, under BOTH near-dup keys.

    Both keys go into one index. They cannot collide: _near_dup_key has
    three fields and _same_firm_same_product_key has four, so a key of one
    kind never equals a key of the other.
    """
    idx: Dict[str, List[str]] = {}
    for r in rows:
        d = str(r.get("Date") or "")[:10]
        if not d:
            continue
        for k in (_near_dup_key(r), _same_firm_same_product_key(r)):
            if k:
                idx.setdefault(k, []).append(d)
    return idx


def _is_near_duplicate(
    row: Dict[str, Any], near_dup_index: Dict[str, List[str]],
) -> Tuple[bool, str]:
    """Check if `row` is a near-dup of anything in the index. Returns (is_dup, match_date)."""
    new_date_str = str(row.get("Date") or "")[:10]
    if not new_date_str:
        return False, ""
    try:
        new_date = datetime.strptime(new_date_str, "%Y-%m-%d").date()
    except ValueError:
        return False, ""
    for k in (_near_dup_key(row), _same_firm_same_product_key(row)):
        if not (k and k in near_dup_index):
            continue
        for old_date_str in near_dup_index[k]:
            try:
                old_date = datetime.strptime(old_date_str, "%Y-%m-%d").date()
                if abs((new_date - old_date).days) <= NEAR_DUP_WINDOW_DAYS:
                    return True, old_date_str
            except ValueError:
                continue
    return False, ""


# ---------------------------------------------------------------------------
# Pending-row validation gate
# ---------------------------------------------------------------------------
# This is the SINGLE chokepoint that blocks garbage from EVERY source
# (scrapers, gap finders, manual injects). Every row added to Pending must
# pass validate_pending_row() — see PIPELINE_FIX_SPEC.md.

# Generic / non-detail URL patterns we never want in Pending. These are
# regulator landing/listing/transparency pages, not specific recall fiches.
_GENERIC_URL_PATTERNS = (
    r"vertexaisearch\.cloud\.google",        # Gemini grounding redirect
    r"fsai\.ie/news-alerts/food\?page=",      # FSAI paginated listing
    r"rasff-window/screen/list\?",            # RASFF list page
    r"quebec\.ca/.*/listeriosis",             # Quebec disease info
    r"quebec\.ca/.*/animal-disease",          # Quebec animal disease info
    r"quebec\.ca/.*/food-recalls$",           # Quebec generic recalls page
    r"regulatory-transparency-and-openness",  # CFIA transparency pages
    r"food-safety-investigations/$",          # CFIA investigation index
    r"/categorie/[\d/]+/?$",                  # RappelConso category index
    # RappelConso's static fiche ASSET, same class as the FDA share-link
    # wrapper below: rappel.conso.gouv.fr/static/fiches/<uuid>.html is the
    # downloadable copy of a fiche, keyed on a UUID. Every one of the 923
    # published RappelConso rows cites the canonical per-notice page
    # /fiche-rappel/<id>/interne instead, and no published row has ever
    # carried the static shape.
    #
    # IT DEFEATS URL DEDUP (found 2026-10-31). URL is the primary dedup key
    # and a UUID cannot be matched to a fiche number, so one notice enters
    # Pending twice. Measured this morning, Pending held fiche 23937
    # ("boulgour fin à la libanaise 230g", Listeria monocytogenes,
    # 29/10/2026, brand Unbranded) under BOTH shapes, and the date +
    # company + pathogen fallback key could not catch it either because
    # Company was empty on both copies. Ten archived rows carry the static
    # shape; this is the first time two copies of one live notice did.
    r"rappel\.conso\.gouv\.fr/static/fiches/",
    r"/rubrik/[^/]+/?$",                      # produktwarnung.eu rubrik
    # A regulator's own SECTION INDEX. Mirror of the entry in
    # pipeline/_url_filters.py, which carries the full write-up:
    # salute.gov.it/new/it/sezione/norme-e-atti/ ("Rules and acts") was
    # published into Recalls as a Tier-1 Listeria recall on 2026-11-23.
    # A regulator's own TOPIC index and its HELP/CONTACT/FAQ page.
    # Mirror of pipeline/_url_filters.py (morning fix 2026-12-03), which
    # carries the measurement: salute.gov.it/new/it/tema/<slug>/ was
    # re-queued into Pending the night after it was rejected, and
    # ages.at/mensch/produktwarnungen-produktrueckrufe/kontakte-faq — the
    # AGES contacts & FAQ page — was PUBLISHED as Recalls[119] on
    # 2026-11-21 and rejected seven other times.
    r"/(?:sezione|sezioni|secci[oó]n|seccion|se[cç][aã]o|rubrique|"
    r"kategorie|kategoria|kategorija|categoria|category|"
    r"tema|temi|thema|themen|theme|themes|topic|topics|argomento|argomenti"
    r")/[^/?#]+/?$",
    r"/(?:kontakte[-_]?faq|faqs?|kontakte?|contacts?|contatti|contacto|"
    r"about|about[-_]us|ueber[-_]uns|hilfe|help)(?:[-_][^/?#]*)?"
    r"(?:/index\.html?)?/?$",
    r"/news-and-alerts/food-alerts/?$",       # FSAI alerts root
    r"/safety/recalls-market-withdrawals-safety-alerts/?$",  # FDA root
    r"/animal-veterinary/news-events/outbreaks-and-advisories/?$",  # FDA pet root
    # FDA IMPORT ALERTS ARE NOT RECALL NOTICES. An import-alert page is a
    # standing Detention-Without-Physical-Examination instruction (a Red
    # List of firms), revised in place, naming no recalled product and no
    # lot. Mirror of pipeline/_url_filters.py (morning fix 2026-12-08),
    # which carries the measurement; held in step by
    # tests/test_morning_fix_2026_12_08.py.
    r"accessdata\.fda\.gov/cms_ia/",             # FDA import alerts (DWPE)
    r"accessdata\.fda\.gov/scripts/ires/?$",     # FDA IRES search root
    # CFIA recalls landing page (any locale path or bare host). The CFIA
    # scraper finds specific recall slugs at recalls-rappels.canada.ca/<lang>/<slug>;
    # the bare /fr or /en URL is the listing page itself, never a recall.
    # Triggered by the audit 2026-04-28 leak where the French landing page
    # entered Recalls with the page H1 ("Trouvez des rappels...") as Company.
    r"recalls-rappels\.canada\.ca/(?:fr|en)/?$",
    r"recalls-rappels\.canada\.ca/?$",
    # FDA share-link wrapper format used by their "voluntary-recall" template.
    # Functionally a SPA route — same recall is also published at the
    # canonical /safety/recalls-market-withdrawals-safety-alerts/<slug> URL,
    # which the FDA scraper always finds. Reject the wrapper to prevent
    # duplicates from search-based gap finders (Tavily/Exa/OpenAI) that
    # return whichever URL Google indexed first.
    r"/safety/recalls-market-withdrawals-safety-alerts/voluntary-recall\?permalink=",
    # ── 2026-05-05 audit additions (gap-finder garbage patterns) ───────────
    # Generic full-text search query pages — these aren't recalls, they're
    # search-result lists. CFIA, RappelConso, EFSA, FSANZ all have these.
    r"/search/site",                                # CFIA "advanced search"
    r"/search\?",                                   # generic search query
    r"/recherche\?",                                # French generic search
    r"/recherche/",                                 # French search path
    r"/buscador",                                   # Spanish search
    r"/suche\?",                                    # German search
    # Pagination pages — never recall-specific
    r"/page/\d+/?(?:$|\?)",                         # /page/50/, /page/2/?...
    r"\bpage=\d+",                                  # ?page=50
    # Notification circulars / regulatory bulletins — these are notices ABOUT
    # things to come, not recalls themselves. FSANZ, ANSES, USDA-FSIS all have
    # circular indexes that should never appear in our recall feed.
    r"/notification-circulars?/?$",
    r"/notification-circulars?/index",
    r"/circulars?/notification-circular-",          # FSANZ specific circular ID
    r"/bulletins?/?$",
    r"/news-circulars?/?$",
)

# Company-field strings that the scraper has clearly bungled (they're page
# titles, section headers, or page text — never legitimate company names).
#
# IMPORTANT — what does NOT belong in this set:
#   • "Various brands" / "Various producers" / "Multiple brands"  → legit
#     descriptor when one recall covers many SKUs from different producers
#     (e.g. BLV Salmonellen-Weichkäse, RASFF multi-country alerts).
#   • "Unbranded" / "—" / "sans marque" / "No brand"              → legit
#     descriptor for RappelConso "sans marque" entries, generic raw products,
#     bulk commodity recalls.
#   • "Consult Food …", "Various Foods Ltd", etc.                 → real
#     company names that happen to start with normally-suspect words.
# Company-field cleanup beyond clear scraper bugs is the URL gate's job +
# downstream Claude review's job — not this gate's job.
_GARBAGE_COMPANIES = {
    "list of",                                       # FSAI/CFIA listing-page H1
    "food alerts",                                   # FSAI navigation
    "food alert",                                    # FSAI navigation
    "listeriosis",                                   # disease name as company
    "animals can catch and transmit salmonellosis",  # CFIA page text
    "food safety investigation:",                    # CFIA section header
    "timeline of events:",                           # CFIA section header
    "recall of",                                     # FSAI page-title leak (prefix)
}

# Hard cutoff: nothing dated before this enters Pending.
_MIN_VALID_DATE = "2026-01-01"

# ── AND NOTHING DATED AFTER TOMORROW (audit 2026-10-25) ────────────────────
#
# The floor above has been here since 2026-04-30. There was no ceiling, and a
# Date field is a PUBLICATION date: a recall cannot be published in the
# future. Everything downstream treats Date as the event's position in time —
# report_week, the daily brief, the weekly page, the monthly roll-up — so a
# future Date does not look like a defect, it looks like a recall that has
# not happened yet, filed into a report that has not been built yet.
#
# THE ROW THAT FOUND THIS. Recalls, DateAdded 2026-10-24, Source "BLV (CH)",
# Danforel A/S, "Forellenfilets geräuchert - Nature", Listeria monocytogenes,
# Tier 1:
#
#     Date         2026-11-01
#     report_week  W44
#     Notes        FSVO title: "DANFOREL A/S ruft das Produkt «Forellen-
#                  filets geräuchert - Nature» mit dem Mindesthaltbarkeits-
#                  datum 01.11.2026» wegen Listerien zurück"
#     Notes        [promote 2026-10-24: ... passes every publish-gate rule]
#
# 01.11.2026 is the product's BEST-BEFORE date, printed inside the listing's
# own link text. The FSVO published the recall on 23.10.2026 (confirmed on
# blv.admin.ch's own public listing). So a Tier-1 Listeria recall was absent
# from the week it happened in and filed into a November week nobody has
# built — and it "passes every publish-gate rule" is quoted from its own
# Notes, which is the measure of the gap.
#
# scrapers/europe_non_eu/blv_ch.py is fixed at its source for that listing.
# This is the net under every other source: the shelf-life date on a notice
# is always in the future, so a future Date is the signature of exactly this
# class of mis-parse, whatever regulator it comes from.
#
# ONE DAY OF TOLERANCE, not zero. Regulators in UTC+9..+13 (CAA JP, MFDS KR,
# MPI NZ, FSANZ) publish on a calendar date that is still "tomorrow" in UTC,
# and this gate runs in UTC. A day of slack admits that and still rejects the
# seven-day miss above.
_MAX_FUTURE_DAYS = 1


def _max_valid_date(today: Optional[date] = None) -> str:
    """Latest Date a row may carry: tomorrow, in UTC."""
    base = today or datetime.now(timezone.utc).date()
    return (base + timedelta(days=_MAX_FUTURE_DAYS)).isoformat()


# News-outlet hosts. Any URL whose host (or parent domain) matches lands in
# the NEWS sheet via scrapers/news.py — never in Recalls. Gap-finders
# (Tavily/Exa/Gemini) sometimes surface news-article URLs while searching for
# recall content; without this blocklist they would slip into Pending and
# get promoted to Recalls with the article <title> tag scraped as Company.
# Triggered by the audit 2026-04-28 leak (foodsafetynews.com articles
# appearing in Recalls).
# ── RASFF (EU) URL pattern (audit 2026-04-29) ──────────────────────────────
# RASFF rows are accepted only when the URL is a specific notification
# detail page. The Window app at /screen/search and /screen/consumers is
# a Vue/Angular SPA shell with no recall content. The notification deep-
# link route /screen/notification/<id> IS rendered server-side enough to
# carry the recall record. validate_pending_row enforces this constraint
# only when Source starts with "RASFF". See _missing_required in
# run_all.py for the equivalent check during scraper run.
_RASFF_NOTIFICATION_URL_RE = re.compile(
    r"^https://webgate\.ec\.europa\.eu/rasff-window/screen/notification/\d+/?$",
    re.IGNORECASE,
)

_NEWS_HOSTS = frozenset({
    "foodsafetynews.com",
    "foodpoisonjournal.com",
    "foodpoisoningbulletin.com",
    "outbreaknewstoday.com",
    "cidrap.umn.edu",
    "food-safety.com",
    "barfblog.com",
    "foodbusinessnews.net",
    "foodnavigator.com",
    "foodnavigator-usa.com",
    "just-food.com",
    "foodmanufacture.co.uk",
    "foodprocessing.com",
    "foodengineeringmag.com",
    "fooddive.com",
    "reuters.com",
    "apnews.com",
    "bbc.com",
    "bbc.co.uk",
    "bloomberg.com",
    "theguardian.com",
    "nytimes.com",
    "washingtonpost.com",
    "medicalxpress.com",
    "sciencedaily.com",
    "yahoo.com",
    "msn.com",
    "news.google.com",
})


def _host_is_news_outlet(url: str) -> bool:
    """True if the URL host (or any parent of it) is in _NEWS_HOSTS."""
    if not url:
        return False
    try:
        host = urlparse(url).netloc.lower()
    except Exception:
        return False
    if host.startswith("www."):
        host = host[4:]
    if host in _NEWS_HOSTS:
        return True
    # Subdomain match (e.g. recalls.reuters.com endswith .reuters.com)
    for h in _NEWS_HOSTS:
        if host.endswith("." + h):
            return True
    return False


def validate_pending_row(
    row: Dict[str, Any],
    existing_urls: set,
    gap_finder: bool = False,
) -> Tuple[bool, str]:
    """
    Return (is_valid, rejection_reason). Reject garbage before it enters
    Pending. Called by append_to_pending() for every candidate row, no
    matter the source (scrapers, gap finders, manual injects).

    Rules — see PIPELINE_FIX_SPEC.md for rationale:
      • REJECT vertexaisearch redirect URLs (Gemini grounding artifacts)
      • REJECT generic / category / paginated-listing pages
      • REJECT URLs that aren't http/https
      • REJECT garbage Company fields ("List of", "Food Alerts", etc.)
      • REJECT duplicate URLs already in Recalls or Pending
      • REJECT dates before 2026-01-01

    `existing_urls` is a set of already-seen lowercased URLs (Recalls +
    current Pending). Pass an empty set to skip the dedup check.

    NOTE on near-duplicate detection: helpers _near_dup_key /
    _build_near_dup_index / _is_near_duplicate exist above for use by
    standalone audit scripts. They are NOT wired into this gate because
    European regulators (especially RappelConso) routinely publish one
    fiche per SKU — same company, same pathogen, same day, different
    fiche IDs. A naive same-source/company/pathogen+30d gate would
    falsely reject those legitimate per-SKU rows. Use the helpers only
    when you've verified the URL host context makes near-dup detection
    safe (e.g. for FDA where wrapper URLs duplicate canonical URLs).
    """
    url = str(row.get("URL", "") or "").strip()
    company = str(row.get("Company", "") or "").strip()
    date_str_raw = str(row.get("Date", "") or "")
    # ── Defensive Date normalization (audit 2026-05-21) ─────────────────
    # Backstop for openFDA-style YYYYMMDD compact dates that bypass the
    # scrapers._base._new_recall normalizer (e.g. rows constructed via
    # Recall(...) directly, manual injects, or gap-finder rows that
    # carry a date stamp from the source page). Mutate the row dict
    # in place so all downstream consumers see the canonical YYYY-MM-DD.
    # See scrapers/_base._normalize_date_string for the source-level
    # normalizer that catches this at construction time.
    if re.fullmatch(r"20\d{6}", date_str_raw):
        y, mo, da = date_str_raw[:4], date_str_raw[4:6], date_str_raw[6:8]
        if 1 <= int(mo) <= 12 and 1 <= int(da) <= 31:
            normalized = f"{y}-{mo}-{da}"
            row["Date"] = normalized
            date_str_raw = normalized
            log.info(
                "validate_pending_row: normalized YYYYMMDD Date %s → %s "
                "(url=%s)",
                date_str_raw, normalized, url[:60],
            )
    date_str = date_str_raw[:10]
    source = str(row.get("Source", "") or "").strip()

    # ── RASFF (EU) schema awareness (audit 2026-04-29) ──────────────────
    # RASFF rows don't publish company names — they publish origin and
    # distributed countries instead. The Company field on a valid RASFF
    # row holds the formatted string "Origin: <X> | Distributed: <Y>".
    # That string contains a pipe, which would trip the news-article-
    # title leak check below. Detect RASFF up front so we can skip
    # company-garbage heuristics for these rows AND impose the inverse
    # constraint: RASFF URL must point to a /screen/notification/<id>
    # page, not a search/landing/consumer shell.
    is_rasff = source.upper().startswith("RASFF")

    # ── Final gate (locked 2026-04-30) — modules imported at function ──
    # Local imports to avoid circular deps (merge_master is imported by
    # both url_gate_gemini and claude_check, which import these too).
    try:
        from pipeline._url_year import is_year_mismatch
        from pipeline._pathogen_scope import (
            is_in_scope as _is_tier1_pathogen,
            is_in_afts_scope as _is_in_afts_scope,
            is_empty_pathogen as _is_empty_pathogen,
            is_pet_food_product as _is_pet_food,
            is_pet_food_url as _is_pet_food_url,
        )
        from pipeline._news_mirror_blocklist import is_news_mirror as _is_news_mirror
        from pipeline._cfs_aggregator_guard import is_foreign_cfs_repost as _is_foreign_cfs
    except ImportError:
        is_year_mismatch = None
        _is_tier1_pathogen = None
        _is_in_afts_scope = None
        _is_empty_pathogen = None
        _is_news_mirror = None
        _is_pet_food = None
        _is_pet_food_url = None
        _is_foreign_cfs = None

    if _is_news_mirror is not None and _is_news_mirror(url):
        return False, "news_mirror_domain (locked 2026-04-30)"

    # ── CFS aggregator guard (added 2026-07-14) ─────────────────────────
    # cfs.gov.hk "Food Incident Post" PDFs re-post other jurisdictions'
    # recalls. When the origin Country is NOT Hong Kong, the row is a
    # cross-source duplicate of the upstream regulator (RappelConso/FDA/
    # FSA/MPI/FSANZ/...) that FSIS already ingests directly. Reject it.
    # HK-origin CFS rows (CFS is the primary/sole source) are kept.
    if _is_foreign_cfs is not None and _is_foreign_cfs(url, row.get("Country", "")):
        return False, ("cfs_foreign_repost: cfs.gov.hk aggregator of a "
                       f"non-HK recall (Country={row.get('Country', '')!r}) "
                       "— upstream regulator row is the primary source")

    # ── Gap-finder-only guards (audit 2026-06-25) ───────────────────────
    # Recency (reject months-old / mis-dated rows), authority-allowlist
    # (reject news + non-government URLs the LLM returned), and product
    # hygiene (reject raw lot/date-code Products, de-dupe doubled Company).
    # SCOPED to gap-finder rows via the flag — scraper rows and manual
    # injects (gap_finder=False, the default) are never affected.
    if gap_finder:
        try:
            from pipeline._gap_finder_guards import check_gap_finder_row
        except ImportError:
            check_gap_finder_row = None
        if check_gap_finder_row is not None:
            gf_ok, gf_reason, gf_note = check_gap_finder_row(row)
            if gf_note:
                log.info("gap-finder guard note: %s (url=%s)", gf_note, url[:70])
            if not gf_ok:
                return False, f"gap_finder_guard: {gf_reason}"

    # ── Pathogen scope check (audit 2026-05-08) ─────────────────────────
    # This check runs AFTER all URL/garbage/dedup checks (further below)
    # so that an empty-pathogen row from a junk URL still gets rejected
    # by the URL gate first — we don't want claude_check wasting AI calls
    # trying to enrich pathogen on a vertexaisearch redirect or a news-
    # outlet URL.
    #
    # Outcome of this gate has three branches:
    #   1. Pathogen is empty/sentinel  → defer until end, accept into
    #      Pending with Status=pending_enrichment for AI enrichment.
    #   2. Pathogen is present but not Tier-1  → reject NOW. We already
    #      know what it is, no enrichment will change that.
    #   3. Pathogen is Tier-1  → continue to remaining gates.
    pathogen_str = str(row.get("Pathogen", "") or "")
    pathogen_empty = (
        _is_empty_pathogen is not None and _is_empty_pathogen(pathogen_str)
    )
    # 2026-09-30: the AFTS scope, not the Tier-1 list — see
    # _pathogen_scope.is_in_afts_scope. A foreign-body or chemical recall
    # used to be refused here when it arrived with its hazard named, and
    # published when it arrived empty and was enriched later.
    _scope_ok = (_is_in_afts_scope(pathogen_str, str(row.get("Reason") or ""))
                 if _is_in_afts_scope is not None
                 else (_is_tier1_pathogen is None
                       or _is_tier1_pathogen(pathogen_str)))
    if not pathogen_empty and not _scope_ok:
        return False, f"pathogen_out_of_scope: {pathogen_str!r}"

    # ── Pet / animal food gate (added 2026-05-23) ──────────────────────
    # AFTS-FSIS monitors HUMAN food only. Pet food / dog & cat treats /
    # animal feed / livestock feed are rejected regardless of pathogen.
    # Checks Product, Company, Brand, Reason in any language.
    if _is_pet_food is not None and _is_pet_food(
        row.get("Product", ""),
        row.get("Company", ""),
        row.get("Brand", ""),
        row.get("Reason", ""),
    ):
        return False, "pet_food_out_of_scope: pet / animal food not in AFTS-FSIS human-food scope"

    # The four fields above are what the SCRAPER extracted. When it extracts
    # only "Chicken Recipe" from a page titled "Two Raw Pet Food Products",
    # every one of them is silent and the regulator's own URL is the only
    # place the truth survives. Read it too. (audit 2026-08-30)
    if _is_pet_food_url is not None and _is_pet_food_url(url):
        return False, "pet_food_out_of_scope: regulator URL identifies this as pet / animal food"

    if is_year_mismatch is not None:
        try:
            row_d = (datetime.fromisoformat(date_str).date()
                     if date_str else None)
        except (TypeError, ValueError):
            row_d = None
        ym_reason = is_year_mismatch(row_d, url)
        if ym_reason:
            return False, f"url_year_mismatch: {ym_reason}"

    # ── THE ALERT NUMBER'S OWN YEAR (2026-10-24) ───────────────────────
    # is_year_mismatch above reads a year out of the URL PATH and returns
    # None for a regulator slug like
    # "nafdac.gov.ng/public-alert-no-027-2022-adulterated-lots-of-japata-…".
    # The publish gate has refused that shape since 2026-10-17 and this
    # gate had nothing for it, so the Nigeria gap finder re-queued that
    # one May-2022 alert into Pending again and again — already archived
    # three times — where it sat with Date 2026-10-23 holding
    # tests/test_alert_number_year_matches_date[Pending] red. Imported
    # rather than copied so the two gates cannot drift, exactly as
    # is_year_mismatch is above.
    try:
        from pipeline._publish_gate import alert_number_year_mismatch
    except ImportError:                                 # pragma: no cover
        alert_number_year_mismatch = None
    if alert_number_year_mismatch is not None:
        _an_reason = alert_number_year_mismatch(row)
        if _an_reason:
            return False, f"alert_number_year_mismatch: {_an_reason}"

    # ── A NON-FOOD CONSUMER APPLIANCE (2026-11-07) ─────────────────────
    # The publish gate has refused this shape since 2026-11-06, when a
    # cordless electric shaver recalled for the mercury in its batteries
    # was published with the line "passes every publish-gate rule". The
    # row was back in Pending the next night, so the rule belongs in the
    # intake doorways too. The gap finders use their own
    # (pipeline.gap_finder.main.refuse_non_food_appliances); this is the
    # one every scraper and manual inject passes through. Imported, not
    # copied, so the three cannot drift.
    try:
        from pipeline._publish_gate import _non_food_appliance_blockers
    except ImportError:                                 # pragma: no cover
        _non_food_appliance_blockers = None
    if _non_food_appliance_blockers is not None:
        _nf = _non_food_appliance_blockers(row)
        if _nf:
            return False, f"non_food_appliance: {_nf[0]}"

    # ── A CLEANING PRODUCT, AND A FIRM NAME THAT IS A DATED SENTENCE
    #    (2026-11-22) ─────────────────────────────────────────────────
    # Same doorway argument as the appliance rule above, and the same two
    # rows that forced it: the NKFH Bactador enzyme cleaner published on
    # 2026-11-22, and the RappelConso Étang de Thau fiche whose Company
    # and Brand both held the blocking notice's own sentence. Imported,
    # never copied, so the publish gate and this gate cannot drift.
    try:
        from pipeline._publish_gate import (
            _non_food_household_product_blockers,
            _dated_sentence_firm_blockers,
        )
    except ImportError:                                 # pragma: no cover
        _non_food_household_product_blockers = None
        _dated_sentence_firm_blockers = None
    if _non_food_household_product_blockers is not None:
        _hh = _non_food_household_product_blockers(row)
        if _hh:
            return False, f"non_food_household_product: {_hh[0]}"
    if _dated_sentence_firm_blockers is not None:
        _ds = _dated_sentence_firm_blockers(row)
        if _ds:
            return False, f"firm_name_is_a_dated_sentence: {_ds[0]}"

    # ── A MOTOR VEHICLE (2026-12-13) ────────────────────────────────────
    # Same doorway argument again, and the row that forced it is the NCC
    # (ZA) Honda Accord/Civic airbag-inflator recall published on
    # 2026-12-12. Imported, never copied.
    try:
        from pipeline._publish_gate import _non_food_vehicle_blockers
    except ImportError:                                 # pragma: no cover
        _non_food_vehicle_blockers = None
    if _non_food_vehicle_blockers is not None:
        _vh = _non_food_vehicle_blockers(row)
        if _vh:
            return False, f"non_food_vehicle: {_vh[0]}"

    # Extraction garbage
    company_lc = company.lower()
    brand_lc = str(row.get("Brand", "") or "").strip().lower()
    GARBAGE = {"home","index","page","recalls","alerts","alert","recall","welcome","main"}
    if company_lc and company_lc == brand_lc and company_lc in GARBAGE:
        return False, f"extraction_garbage: Company=Brand={company_lc!r}"
    if re.search(r"/(home|index|main|welcome)/?$", url.lower()):
        return False, "extraction_garbage: URL is landing page"

    # ── REJECT: vertexaisearch redirect URLs (Gemini grounding artifacts) ──
    if "vertexaisearch.cloud.google" in url:
        return False, "Gemini grounding redirect URL, not a real recall"

    # ── REJECT: URL host is a news outlet, not a regulator ──────────────
    # News articles belong in the NEWS sheet (populated by scrapers/news.py).
    # Gap-finders sometimes surface news-article URLs while searching for
    # recall content; reject them at the gate before they reach Recalls.
    if _host_is_news_outlet(url):
        return False, f"News outlet URL — belongs in NEWS sheet, not Recalls: {url[:60]}"

    # ── RASFF URL gate (audit 2026-04-29) ───────────────────────────────
    # RASFF rows must point to a specific notification page. Anything
    # else (the search SPA shell at /screen/search, the consumer portal
    # at /screen/consumers, or a bare /rasff-window root) is rejected
    # here. The notification page is the only URL that contains the
    # actual recall record. The gap-finder URL filter rejects the same
    # landing pages, but this is the structural gate at promotion time.
    if is_rasff:
        if not _RASFF_NOTIFICATION_URL_RE.match(url):
            return False, (f"RASFF row URL must be /screen/notification/<id>, "
                           f"got: {url[:80]}")

    # ── REJECT: generic / informational / listing pages ─────────────────
    for pat in _GENERIC_URL_PATTERNS:
        if re.search(pat, url, re.IGNORECASE):
            return False, f"Generic/info page URL: matches {pat}"

    # ── REJECT: URL is not http/https ───────────────────────────────────
    if url and not url.lower().startswith(("http://", "https://")):
        return False, f"Invalid URL scheme: {url[:30]}"

    # ── REJECT: company field is clearly a page title, not a company ────
    # Skipped for RASFF rows — their Company field legitimately contains
    # the "Origin: <X> | Distributed: <Y>" pattern.
    if not is_rasff:
        co_low = company.lower()
        if co_low in _GARBAGE_COMPANIES:
            return False, f'Company field is not a company: "{company}"'
        # Substring check for "Recall of …" / "List of …" leakage
        for bad in _GARBAGE_COMPANIES:
            if co_low.startswith(bad + " ") or co_low.startswith(bad + ":"):
                return False, f'Company field starts with garbage prefix "{bad}"'
        # Article-title leak: scraped <title> tags from news pages contain a
        # pipe + outlet name (e.g. "Salmonella outbreak ... | Food Safety News")
        # or HTML/JS fragments. Real company names never contain these.
        if " | " in company and re.search(
            r"\|\s*(food\s*safety\s*news|food\s*poison|outbreak\s*news|cidrap|"
            r"reuters|bbc|bloomberg|guardian)\b", company, re.I):
            return False, f'Company field is a news article <title> tag: "{company[:60]}"'
        if re.search(r"window\.\w+|document\.querySelector|<\s*script\b|"
                     r"\{socials\b|addEventListener\(", company, re.I):
            return False, f'Company field contains HTML/JS fragment: "{company[:60]}"'

    # ── REJECT: duplicate URL already in Recalls or Pending ─────────────
    # Audit 2026-11-13 — THE GATE DISAGREED WITH THE DEDUP KEY.
    # This check used a bare ``url.rstrip("/").lower()`` on both sides,
    # so every normalisation _normalize_url_for_dedup performs was lost
    # HERE and nowhere else: protocol, a leading "www.", the fragment,
    # non-canonical query strings, and the admin.ch / AESAN language
    # variants. _dedup_key uses the normaliser, so the two halves of the
    # same gate keyed URLs differently.
    #
    # Measured on the workbook of 2026-11-13: Pending held AESAN alert
    # 2026_81 (Listeria monocytogenes in Priégola dairy, Ref. ES2026/678)
    # TWICE — https://www.aesan.gob.es/en/alertas/2026_81 and
    # https://aesan.gob.es/en/alertas/2026_81, one "www." apart. Reviewer 2
    # indexes Pending as url_to_idx[url], one slot per URL, last write
    # wins, so the first copy was invisible to it: it could never be
    # corrected, promoted or refused, while reviewer 3 held it and the
    # offline promoter reported it every morning
    # (tests/test_pending_holds_one_row_per_url.py was RED on main).
    #
    # The normaliser is the register's single definition of "same recall".
    # Use it on both sides of this gate too.
    url_norm = _normalize_url_for_dedup(url)
    if url_norm and url_norm in existing_urls:
        return False, "Duplicate URL already exists"

    # ── REJECT: date is before 2026-01-01 ───────────────────────────────
    if date_str and date_str < _MIN_VALID_DATE:
        return False, f"Date before {_MIN_VALID_DATE}: {date_str}"

    # ── REJECT: date is in the future (audit 2026-10-25) ────────────────
    # See _MAX_FUTURE_DAYS for the incident. A publication date cannot be
    # in the future; a shelf-life date read out of a notice always is.
    _ceiling = _max_valid_date()
    if date_str and date_str > _ceiling:
        return False, (f"Date in the future: {date_str} (latest allowed "
                       f"{_ceiling}) — a publication date cannot be ahead of "
                       f"today; this is usually a best-before/use-by date "
                       f"read from the notice")

    # All other gates passed. If pathogen was empty, signal to caller
    # that this row should land in Pending with Status=pending_enrichment
    # so an AI enrichment step can fill in the Pathogen field. Otherwise
    # this is a fully-validated row ready for normal pending flow.
    if pathogen_empty:
        return True, OK_PENDING_ENRICHMENT
    return True, "OK"


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------
def _load_sheet(xlsx_path: Path, sheet: str, schema: List[str]) -> List[Dict[str, Any]]:
    if not xlsx_path.exists():
        return []
    wb = load_workbook(xlsx_path)
    if sheet not in wb.sheetnames:
        return []
    ws = wb[sheet]
    headers = [c.value for c in ws[1]]
    out = []
    # Defensive: openpyxl may return Date cells as datetime objects when a
    # cell was manually edited and Excel auto-typed it. Every downstream
    # consumer (gate, sort, dedup, JSON mirror) expects YYYY-MM-DD strings,
    # so coerce here at the single source of truth.
    from datetime import datetime as _dt, date as _dt_date
    for row in ws.iter_rows(min_row=2, values_only=True):
        if all(v in (None, "") for v in row):
            continue
        rec = {h: (v if v is not None else "") for h, v in zip(headers, row)}
        # Normalise Date column
        d = rec.get("Date")
        if isinstance(d, (_dt, _dt_date)):
            try:
                rec["Date"] = d.strftime("%Y-%m-%d")
            except (TypeError, ValueError):
                rec["Date"] = ""
        elif d not in (None, "") and not isinstance(d, str):
            # Excel serial number or other unexpected type
            rec["Date"] = str(d)[:10]
        # Backfill any schema cols missing from the sheet (schema evolution safety)
        for col in schema:
            rec.setdefault(col, "" if col not in ("Tier", "Outbreak") else 0)
        out.append(rec)
    return out


def load_existing(xlsx_path: Path) -> List[Dict[str, Any]]:
    """Read approved Recalls sheet -> list of dicts."""
    out = _load_sheet(xlsx_path, "Recalls", RECALLS_SCHEMA)
    log.info("Loaded %d approved rows from Recalls", len(out))
    return out


def load_pending(xlsx_path: Path) -> List[Dict[str, Any]]:
    """Read Pending sheet -> list of dicts. Empty if sheet doesn't exist yet."""
    out = _load_sheet(xlsx_path, "Pending", PENDING_SCHEMA)
    log.info("Loaded %d rows from Pending", len(out))
    return out


# ---------------------------------------------------------------------------
# Merge scraped rows into Pending
# ---------------------------------------------------------------------------
# ── TERMINAL REJECTION REASONS (audit 2026-08-31) ──────────────────────────
# A rejection is either TERMINAL (a property of the item that will never
# change: it is not food, it is out of AFTS scope, it duplicates a published
# row) or TRANSIENT (a property of the fetch: the URL 404'd, the page timed
# out, a field was missing). Only terminal verdicts may block a re-ingestion.
#
# WHY THIS EXISTS. load_rejected_urls() has always been consulted by
# promote_approved — but promote_approved only ever sees rows a REVIEWER
# reached. A scraped row lands in Pending at status 'pending_enrichment',
# reviewers skip that status until the row is enriched, and so a permanently
# rejected item re-entered Pending on every single scrape and parked there
# forever. Measured 2026-08-31: of 9 rows in Pending, FIVE were re-ingestions
# of items already carrying a permanent verdict — Baxter Anticoagulant Sodium
# Citrate (not_food, rejected 2026-08-27), Kosilum lighting (not_food),
# Capri-Sun (labelling), Yopokki (spoilage), Racines (spoilage).
#
# The guard is deliberately narrow. A transient rejection MUST still be
# retryable: giving a source the chance to fix a broken link is the whole
# point of the retry path documented in append_to_pending's docstring.
_TERMINAL_REJECTION_MARKERS = (
    # Explicit machine codes written by the operator-review path.
    "not_food", "not a food", "out_of_scope", "duplicate_of_published",
    "operator_decision_one_outbreak_one_source", "pet_food",
    # Bare category words. AUDIT 2026-09-01 — the first cut of this list held
    # only the machine codes above and blocked NOTHING, because
    # weekly_rejected_capture stores a SHORTENED reason in RejectionReason:
    # the Capri-Sun verdict "out_of_scope_labelling — ..." is stored as
    # "labelling — Capri-Sun Orange multipacks...". Four permanently-rejected
    # items (Capri-Sun, Yopokki, Racines, Kosilum) were therefore re-ingested
    # again on 2026-09-01, one day after the guard shipped. This list is now
    # built from the reason strings ACTUALLY present in the two rejection
    # sheets, not from the codes the writer was assumed to emit.
    "labelling", "spoilage", "quality/spoilage", "pet food", "allergen",
    "duplicate", "outside afts scope", "not a recall notice",
    # 2026-09-06: the operator-review path writes "out of scope: ..." with
    # spaces and "not a food product"; neither matched, so the merlan
    # (TVB-N) and Jelly's (choking) rows archived on 2026-09-05 were
    # re-ingested the next morning.
    "out of scope", "not a food product", "choking hazard", "tvb-n",
    # 2026-10-02: reviewer 1's wording for a notice with no microbial
    # hazard at all (RappelConso 23644, shelf-life extension of an
    # ingredient). A scope verdict, so as permanent as "out of scope".
    "not a microbial pathogen", "no microbial hazard",
)

# ── "NOT MICROBIAL" IS NOT "NOT IN SCOPE" (audit 2026-10-29) ──────────────
#
# The two microbial markers just above entered the list on 2026-10-02 for
# RappelConso 23644, a shelf-life extension with NO hazard at all. Reviewer
# 1 writes the same phrase for a notice whose hazard IS real and IS in
# scope but simply is not a bacterium:
#
#   GIS (PL) 2026-10-28, BRAIN WASH cannabis gummies, DR JOINT sp. z o.o.
#   "URL agent: Hazard is not a microbial pathogen, but an undeclared
#    psychoactive substance"
#
# That is THC over a reference dose — in AFTS scope since 2026-10-01, with
# six Delta-9-THC rows already published out of RappelConso and three
# "Undeclared pharmacological ingredient" rows out of the FDA. The marker
# made reviewer 1's scope error PERMANENT: the row passed the full publish
# gate after repair and the re-promotion guard still refused it. More than
# half this register's hazard classes are non-microbial — mycotoxins, heavy
# metals, pesticide residues, foreign material, mould, pest, uninspected
# product — so the phrase can lock out any of them.
#
# The narrow repair: the microbial markers stop being terminal when the SAME
# text also names an in-scope non-microbial hazard, AND no other terminal
# marker is present. "out of scope", "allergen", "labelling", "pet food"
# and every other marker keep their full force, so an operator who refuses
# a chemical-hazard row on any of those grounds still blocks it. The
# vocabulary below is read off the register's own published Pathogen column.
# Held by tests/test_a_non_microbial_hazard_is_in_scope.py.
_NON_MICROBIAL_IN_SCOPE_HAZARDS = (
    # chemical / drug
    "thc", "tetrahydrocannabinol", "cannabinoid", "psychoactive",
    "pharmacological", "undeclared drug", "sildenafil", "tadalafil",
    "yohimbine", "dimethylamylamine", "dmaa", "opium alkaloid",
    # mycotoxins and other toxins
    "aflatoxin", "ochratoxin", "mycotoxin", "toxin", "alkaloid",
    # "istamin" subsumes "histamine" (2026-12-29 sweep): Italian and
    # Romanian drop the initial H.
    "cereulide", "istamin", "scombrotoxin", "muscimol",
    # metals and contaminants
    "cadmium", "lead", "mercury", "arsenic", "heavy metal", "nickel",
    "pesticide", "residue", "chlorate", "ethylene oxide", "dioxin",
    "bisphenol", "moah", "mineral oil", "nitrate", "nitrite",
    "glycidyl", "3-mcpd", "migration of",
    # physical
    "foreign material", "foreign body", "foreign matter",
    "metal fragment", "glass fragment", "plastic fragment",
    # biological-but-not-a-pathogen, and inspection
    "mould", "mold", "rodent", "pest infestation", "insect",
    "uninspected", "without the benefit of inspection",
    # 2026-12-08: a process deviation is in scope and is NOT a microbe, so
    # reviewer 1's "not a microbial pathogen" refusal of one must not be
    # terminal — the same reversal the THC rows needed on 2026-10-29.
    "inadequate sterilization", "inadequate sterilisation",
    "incomplete pasteurization", "incomplete pasteurisation",
    "process deviation",
)

# ── THE SAME HAZARDS IN THE REGULATORS' OWN LANGUAGES (2026-12-27) ───────
#
# Operator ruling 2026-12-27 ("yes, fix it"), on the morning fix's open
# question. Reviewer 1 copies the regulator's word for the hazard into its
# English verdict: BLV's TRS Cinnamon Powder (lead over the legal maximum)
# was archived from its second page on "The hazard is undeclared allergen
# (Blei) and not a microbial pathogen" — Blei is German for lead, and no
# English word in the list above appears. The same happens with French
# (plomb), Spanish (plomo) and Italian (piombo) notices.
#
# These are matched as WHOLE WORDS, not substrings: "blei" is the start of
# "bleiben" (to remain), "verre" of "verrerie", "metal" of "metallic". The
# English list above keeps its plain-substring match unchanged. Accepted
# consequence (the operator's call): a "not a microbial pathogen" refusal
# that names one of these words no longer stands on that ground alone.
_NON_MICROBIAL_IN_SCOPE_HAZARDS_FOREIGN = (
    # lead, cadmium, mercury, arsenic, heavy metals
    "blei", "plomb", "plomo", "piombo",
    "quecksilber", "mercure", "mercurio",
    "arsen", "arsenic", "arsénico", "arsenico",
    "schwermetall", "schwermetalle", "métaux lourds", "metales pesados",
    "metalli pesanti",
    # mould
    "schimmel", "schimmelpilz", "schimmelbefall", "moisissure",
    "moisissures", "moho", "mohos", "muffa", "muffe",
    # foreign bodies
    "fremdkörper", "glassplitter", "glasscherben", "metallteile",
    "metallsplitter", "kunststoffteile", "corps étranger",
    "corps étrangers", "morceaux de verre", "fragments de verre",
    "cuerpo extraño", "cuerpos extraños", "fragmentos de vidrio",
    "corpo estraneo", "corpi estranei", "frammenti di vetro",
    "frammenti metallici",
    # pests
    "schädlinge", "schädlingsbefall", "mäusekot", "nagetiere", "nagetier",
    "nuisibles", "rongeurs", "déjections", "crottes de souris",
    "roedores", "excrementos", "plagas",
    "roditori", "escrementi", "escrementi di topo", "infestazione",
    # residues and chemical contaminants
    "pestizid", "pestizide", "pflanzenschutzmittel", "plaguicida",
    "plaguicidas", "pesticida", "pesticidi", "fitofarmaci",
    "ethylenoxid", "oxyde d'éthylène", "óxido de etileno",
    "ossido di etilene", "rückstände", "résidus", "residuos", "residui",
    # toxins
    "aflatoxine", "aflatoxina", "aflatossina", "aflatossine",
    "ochratoxine", "ocratoxina", "ocratossina", "mykotoxin", "mykotoxine",
    "mycotoxine", "micotoxina", "micotossine", "tropanalkaloide",
    "alcaloïdes tropaniques", "alcaloides tropánicos", "alcaloidi tropanici",
)
_FOREIGN_HAZARD_RE = re.compile(
    r"(?<![\wÀ-ÿ])(?:"
    + "|".join(re.escape(w) for w in sorted(
        _NON_MICROBIAL_IN_SCOPE_HAZARDS_FOREIGN, key=len, reverse=True))
    + r")(?![\wÀ-ÿ])",
    re.I)


def names_non_microbial_in_scope_hazard(text: str) -> bool:
    """Does this text name an in-scope non-microbial hazard, in English
    (substring, as since 2026-10-29) or in a regulator's own language
    (whole word, since 2026-12-27)?  The one question both the re-promotion
    gate and pipeline/_url_guard ask."""
    low = str(text or "").lower()
    if any(h in low for h in _NON_MICROBIAL_IN_SCOPE_HAZARDS):
        return True
    return bool(_FOREIGN_HAZARD_RE.search(low))


def _microbial_only_refusal_excused(desc: str) -> bool:
    """True when a "not microbial" refusal names an in-scope hazard anyway.

    Fires only when a microbial-only marker is the ONLY terminal marker in
    the text and an in-scope non-microbial hazard is named beside it. See
    the block above for the row that found this.
    """
    dl = (desc or "").lower()
    microbial = ("not a microbial pathogen", "no microbial hazard")
    if not any(m in dl for m in microbial):
        return False
    if any(m in dl for m in _TERMINAL_REJECTION_MARKERS
           if m not in microbial):
        return False
    return names_non_microbial_in_scope_hazard(dl)

# Rejection reasons that look terminal but must NOT block a re-ingestion any
# more, because the policy that produced them has since changed (2026-09-07:
# visible mould moved INTO scope). A reason matching one of these is treated
# as retryable even when it also matches a marker above.
# ── Scope reversals: one entry per policy change ─────────────────────────
#
# A rejection made under a policy that has since been REVERSED is not a
# permanent property of the item. Each entry is (vocabulary, date): the
# vocabulary identifies rejections made on that subject, and the date says
# when the rule changed, so the excuse applies to decisions taken under the
# OLD rule and not to the subject matter for ever. That distinction is the
# 2026-09-08 audit finding — as first written this was one flat list with no
# date at all, which made any rejection mentioning mould retryable for ever,
# including one an operator would make tomorrow with the new policy in hand.
#
# GENERALISED 2026-09-25, from one tuple plus one module-level date to a list
# of pairs. With a single shared date a second reversal could not be
# expressed: adding the uninspected-product vocabulary to the mould list
# would have judged it against 2026-09-07, so an operator rejecting an
# uninspected row between 09-07 and 09-25 — under the rule that was still in
# force then — would have been held to a reversal that had not happened yet,
# and that row would have stayed blocked for ever. The same bug the 09-08
# audit fixed, in the other direction.
_POLICY_REVERSALS = (
    # Visible mould moved INTO scope on 2026-09-07 (operator decision; see
    # the block in pipeline/_pathogen_scope.py).
    (("mould", "mold", "moisissure", "muffa", "moho", "schimmel"),
     "2026-09-07"),
    # Uninspected product moved INTO scope on 2026-09-25 (operator decision,
    # recorded in scrapers/_pathogen_vocab.py and in the fixture comment on
    # PHA-03252026-01 in tests/test_usda_fsis_scraper.py).
    #
    # This one exists because the operator had personally rejected FSIS
    # 016/017/018-2026 as "fabricated_pathogen_and_out_of_scope" on
    # 2026-08-20 and 08-27. Both halves of that verdict were right at the
    # time: the rows really did carry a fabricated Pathogen of "Hepatitis A
    # virus", and uninspected product really was out of scope. The fabricated
    # pathogen is fixed at source now, and the scope half is reversed — so
    # without this entry those URLs would stay permanently blocked by a
    # verdict whose grounds have both gone.
    (("uninspected", "without the benefit of inspection",
      "without benefit of inspection", "produced without inspection",
      "false inspection mark", "lack of federal inspection",
      "lack of inspection", "without federal inspection"),
     "2026-09-25"),
    # Import violations moved INTO scope on 2026-09-30 (operator ruling "in
    # scope, as uninspected"). Sempio (FSIS 2026-09-25) was removed on
    # 2026-09-29 as "out_of_scope_import_reinspection" — right under the
    # line as it then stood, and exactly the verdict this entry lifts.
    (("without the benefit of import reinspection",
      "without the benefit of import re-inspection",
      "not presented for import reinspection",
      "not presented for import re-inspection",
      "out_of_scope_import_reinspection", "ineligible import",
      "ineligible for importation", "ineligible siluriformes",
      "not eligible to export"),
     "2026-09-30"),
)

# Kept as derived aliases: nothing outside this module reads them today, but
# they were the public shape of this idea and a flat view of the vocabulary
# is still the useful thing to log.
_REVERSED_REJECTION_MARKERS = tuple(
    m for markers, _ in _POLICY_REVERSALS for m in markers)
_POLICY_REVERSAL_DATE = min(d for _, d in _POLICY_REVERSALS)


def _reversal_excuses(desc: str) -> bool:
    """True when some reversal covers this rejection and predates no stamp.

    For each reversal, the text must mention that reversal's subject AND
    carry no operator stamp dated on/after that reversal's own date. An
    undated note counts as older: the operator-review path has stamped its
    verdicts with a date since 2026-08-29, so anything undated is from
    before any of these rules changed.
    """
    import re as _re_rev
    d = desc or ""
    dl = d.lower()
    stamps = _re_rev.findall(r"operator\s+review\s+(\d{4}-\d{2}-\d{2})",
                             d, _re_rev.IGNORECASE)
    latest = max(stamps) if stamps else ""
    for markers, when in _POLICY_REVERSALS:
        if any(m in dl for m in markers) and (not latest or latest < when):
            return True
    return False


def _rejection_predates_policy_reversal(desc: str) -> bool:
    """Back-compatible name. Prefer _reversal_excuses.

    The old signature answered "is this stamp older than THE reversal date",
    which only made sense while there was exactly one. Callers wanted the
    question _reversal_excuses actually answers, so this now forwards to it.
    """
    return _reversal_excuses(desc)

# Checked FIRST. A reason that is transient, ambiguous, or explicitly not a
# rejection must stay retryable no matter what else it contains — giving a
# source the chance to fix a broken link is the documented purpose of the
# retry path in append_to_pending.
_NON_TERMINAL_MARKERS = (
    "unknown",              # 73 rows carry this; it decides nothing
    "not rejected",         # "verification. not rejected - unverified..."
    "http_error",
    "hazard not established",
    "broken provenance",
    "timeout",
    "did not resolve",
    "unreachable",
    # 2026-12-05. The one transport word its siblings did not cover. The
    # BLV (CH) dried-fig recalls of 02.12.2026 (recallswiss portal ids 1202
    # and 1203) are archived in Weekly_Rejected with a RejectionReason of
    # exactly "network" — a socket failure, not a verdict on the recall —
    # and "network" is in neither this tuple nor _url_guard._NOT_FOUND_
    # REASON, which is the vocabulary the re-promotion reachability
    # exception consults. So both rows read as TERMINAL and were barred for
    # ever, even once their Pathogen and Reason were supplied from their own
    # FSVO title and they passed the full publish gate. Measured on this
    # workbook: 2 of 6,084 archived rows carry a bare "network" verdict, so
    # this admits exactly those two, and condition 2 — the full publish gate
    # — still has to pass for either of them to land.
    "network",
)


# An explicit operator verdict stamped into Notes, e.g.
#   [operator review 2026-09-01: REJECTED — out_of_scope_no_hazard_named — ...]
#   [operator review 2026-08-31: UNPUBLISHED — not_food — ...]
_OPERATOR_VERDICT_RE = _re_verdict = None  # bound below


def _latest_operator_verdict(desc: str):
    """Return (verdict, code) of the LAST operator stamp in desc, or None.

    AUDIT 2026-09-01 — needed because descriptions are concatenations of a
    reason column plus the whole Notes history. Kofinas' note carries an old
    "REJECTED: http_error" AND the operator's scope verdict; the transient
    veto matched the historical http_error and cancelled the current verdict,
    so the row was read as retryable and re-entered Pending after being
    explicitly rejected. Twice. An explicit operator stamp is a decision, not
    a symptom, and the most recent one is the standing one.
    """
    import re as _re
    global _OPERATOR_VERDICT_RE
    if _OPERATOR_VERDICT_RE is None:
        _OPERATOR_VERDICT_RE = _re.compile(
            r"operator\s+review[^:]*:\s*"
            r"(REJECTED|UNPUBLISHED|APPROVED)\s*[\u2014\u2013-]\s*"
            # AUDIT 2026-09-08 — the code used to be a SINGLE token,
            # ([A-Za-z0-9_]+). The operator-review path writes its verdict in
            # words, not machine codes: "REJECTED - out of scope: choking
            # hazard ..." parsed to the code "out", which matches no terminal
            # marker and does not start with "out_of_scope", so the branch in
            # _is_terminal_rejection below declared a deliberate human
            # rejection retryable. The merlan (TVB-N, fiche 23399) and
            # Jelly's straws (choking, fiche 23409) rows came back four
            # nights running because of these three characters. Now up to
            # five space-separated words, stopping at ":" / "]" / a dash /
            # any punctuation, which leaves "not_food" and
            # "duplicate_of_published" parsing exactly as before.
            r"([A-Za-z0-9_]+(?: [A-Za-z0-9_]+){0,4})",
            _re.IGNORECASE)
    hits = _OPERATOR_VERDICT_RE.findall(desc or "")
    if not hits:
        return None
    verdict, code = hits[-1]
    return verdict.upper(), code.lower()


#: The RejectedBy label of a HUMAN rejection, as the archives actually spell
#: it. load_rejected_urls() builds its description as
#: ``f"{RejectedBy}: {reason} | {Notes} | {Reason}"``, so the label is the text
#: before the first colon; _is_terminal_rejection is also handed bare Notes
#: elsewhere, so the stamp is matched anywhere in the string, not anchored.
#:
#: Spellings present in the live archives (2026-10-22): "operator review
#: 2026-10-21", "operator-review-2026-08-28", "operator-review,unknown",
#: "operator-review", "morning fix 2026-10-12", "morning fix pass 2026-10-17".
_HUMAN_REJECTION_LABEL_RE = re.compile(
    r"\boperator[\s_-]*review\b|\bmorning[\s_-]*fix\b", re.IGNORECASE)


def _is_human_rejection(desc: str) -> bool:
    """True when this archived rejection was written by a person.

    AUDIT 2026-10-22 — MEASURED: 70 of the 123 archive rows whose RejectedBy
    names an operator review or a morning-fix pass were classified RETRYABLE
    by _is_terminal_rejection, because the function only ever recognised a
    human decision through _latest_operator_verdict(), whose regex demands a
    machine-shaped stamp:

        operator review <date>: REJECTED — <code> — <prose>

    An operator writing plain English never produces that shape. Both of
    2026-10-21's operator rejections are in the 70:

        Rejected idx2204  operator review 2026-10-21
          "url cites a different recall: this row is about CARREFOUR COD FISH
           FILLET ... and its own URL is the Ministero della Salute recall
           form for TAHINA ARKAN — tahini."
        Rejected idx2205  operator review 2026-10-21
          "url cites a different recall: ... PEDIAVIT COMPLESSO B SCIROPPO,
           lot 26040043 — a vitamin-B syrup."

    Neither sentence contains a word from _TERMINAL_REJECTION_MARKERS, so
    both verdicts were filed as transient. The cost is not theoretical: in
    load_rejected_urls the precedence rule is "a TERMINAL verdict outranks a
    transient one", so idx2204's human verdict LOST precedence to
    Weekly_Rejected idx304's classifier line ("allergen: Undeclared
    allergen — out of scope"). The row survived only because the line that
    replaced it happens to be terminal too. Had the other archive row named a
    repairable defect instead — "Pathogen is empty", "No matching hazard
    category" — the first re-promotion exception in promote_approved() would
    have tested THAT string, found a repairable defect, confirmed the row
    passes the full publish gate (it does: promote_gate_passing reports it
    gate-passing on this workbook) and republished a row a human had read
    the authority page for and refused the day before.

    This is the same shape this file has now found five times: a guard reads
    a fixed vocabulary and the writers put the verdict somewhere else — Notes
    (2026-09-01), the Reason column (2026-10-05), past a 160-character slice
    (2026-10-04). Here the verdict is in the right column, in prose.

    The function's own docstring already states the intended order of
    authority: "a human decision outranks any keyword heuristic". It had no
    way to see one.

    DELIBERATELY NOT a blanket override:
      * SUPERSEDED and a reversed policy are tested BEFORE this and still
        win, so a human verdict a later pass retired stays retired;
      * an operator APPROVED stamp still wins, via _latest_operator_verdict;
      * a transient marker in the reason still vetoes, so an operator who
        archived a row for a dead link ("http_error", "did not resolve")
        does not make it permanent.
    """
    return bool(_HUMAN_REJECTION_LABEL_RE.search(desc or ""))


# ── WHAT COUNTS AS A RETIRED ARCHIVE VERDICT (morning fix 2026-12-17) ──────
# This repo retires an archive verdict by opening a bracket with the word:
#   "[SUPERSEDED 2026-10-11 — the defect named in this row's Notes …]"
#   "[SUPERSEDED review 2026-11-30c — George approved this recall …]"
# It also uses the same word as ORDINARY PROSE *inside* a dated note, where
# it describes the RECALL, not the verdict:
#   "[morning fix 2026-12-10: SUPERSEDED — duplicate, and the published
#    copy wins. RappelConso re-issued fiche réf. 2026-12-0086 as Version 2
#    under fiche number 24321; Version 1 is published under fiche 24314 …]"
#
# Both the terminal-rejection test and the re-promotion exception below read
# the bare substring "superseded", so the second shape read as a retirement
# of the very verdict it was written to record.
#
# THE ROWS THAT FOUND IT. The duplicate-verdict veto was added on 2026-12-13
# for RappelConso fiche 24321 and carved out `_repromote_kind == "superseded"`.
# The archive row for 24321 carries the prose shape above, so on 2026-12-14
# the row was re-promoted straight past the one-day-old veto, and the morning
# of 2026-12-17 found fiche réf. 2026-12-0086 published twice (24314 and
# 24321) — the exact double count tests/test_morning_fix_2026_12_10.py and
# tests/test_outbreak_check_2026_12_13.py were written to stop. The NCC (ZA)
# Honda airbag recall came back into Pending by the same route on the same
# day, one day after it was removed as not-a-food.
#
# MEASURED over both archive sheets on 2026-12-17: 206 archive rows contain
# the word; 18 stop counting as retired under the dated-marker rule, and
# every one of the 18 is a verdict about the REGISTER that must keep barring
# its URL — twelve AESAN duplicate_language_copy rows (alerts 2026_72,
# 2026_74 and 2026_75), one FDA duplicate_of_published_recall, one Salute row
# whose own note reads "It is NOT superseded and NOT a duplicate", both
# thencc.org.za vehicle rows, RappelConso 24321, and one Ruokavirasto row.
# No legitimate retirement marker is stranded.
# The marker also carries a DATE or a dated review id. AESAN's nine language
# copies (2026-10-28) are stamped "[SUPERSEDED — duplicate_language_copy of
# AESAN alert 2026_72 …]": bracket-initial, but a DUPLICATE VERDICT with no
# date, and it must keep barring its URL. Every real retirement in both
# archives dates itself — "[SUPERSEDED 2026-10-11 —", "[SUPERSEDED review
# 2026-11-30c —", "[SUPERSEDED operator review 2026-11-19e —" — so the date
# is what separates a decision from a description.
_SUPERSEDED_MARKER_RE = re.compile(
    r"\[\s*superseded\b(?:\s+[\w.-]+){0,2}\s+20\d\d-\d\d-\d\d", re.I)


def _carries_superseded_marker(desc: str) -> bool:
    """True only for this repo's retirement marker, not for the bare word.

    The marker opens a bracket: ``[SUPERSEDED <date|review> — …]``. The word
    appearing later inside a dated note is that note's prose about the
    recall and retires nothing.
    """
    return bool(_SUPERSEDED_MARKER_RE.search(desc or ""))


def _is_terminal_rejection(desc: str) -> bool:
    """True when a recorded rejection is a permanent property of the item.

    Order of authority:
      1. the LAST explicit operator verdict, if any — a human decision
         outranks any keyword heuristic, and outranks stale transient
         markers left in the same Notes field by earlier automated passes;
      2. otherwise a transient marker vetoes, so a row rejected for a dead
         link is re-ingested and re-reviewed once the link works;
      3. otherwise the terminal vocabulary decides.
    """
    d = (desc or "")
    if not d.strip():
        return False
    # A rejection made under a policy that has since been REVERSED is not a
    # permanent property of the item (2026-09-07: visible mould moved into
    # scope). Checked before everything else, including an operator verdict:
    # the operator changed the policy, so their own earlier verdict under the
    # old one must not keep the row out.
    # Per-reversal: the subject must match a reversal AND no operator stamp
    # may be dated on/after THAT reversal. Previously this ANDed a flat
    # vocabulary against a single shared date, which cannot express two
    # reversals with different dates — see _POLICY_REVERSALS.
    if _reversal_excuses(d):
        return False
    # ── AN EXPLICITLY SUPERSEDED ARCHIVE ROW NO LONGER BLOCKS (2026-10-11) ──
    #
    # "[SUPERSEDED <date> — …]" is the marker this repo already uses to
    # retire an archive row whose verdict was wrong: it is what
    # tests/test_a_recall_is_not_both_published_and_rejected.py accepts as
    # saying which copy wins, and what three earlier morning passes wrote
    # (2026-10-05, -06, -08, -10). It had no effect here, so a wrong verdict
    # stayed PERMANENT no matter what a human wrote next to it.
    #
    # THE ROW THAT FOUND THIS. BAMA's kale recall (Mattilsynet, 2026-10-05)
    # was archived as "allergen: Undeclared allergen — out of scope (Rule B
    # reject)" because the classifier had no Norwegian word for a
    # plant-protection agent. "allergen" is in _TERMINAL_REJECTION_MARKERS,
    # so load_rejected_urls made the misclassification a permanent verdict:
    # tools/add_manual_row.py could not re-queue the recall even with the
    # authority page read and quoted, and reported only "Nothing queued —
    # append_to_pending skipped every row", which is indistinguishable from
    # a duplicate. A wrong classification must not be able to make itself
    # unappealable.
    #
    # UNRESOLVED is deliberately NOT listed. It marks a contradiction nobody
    # has decided yet; only SUPERSEDED is a decision.
    # ── EXCEPT A DUPLICATE VERDICT (outbreak check 2026-11-22) ──────────
    # The duplicate-verdict veto in promote_approved only fires when the
    # verdict the guard QUOTES carries "duplicate_of_published_recall". The
    # SUPERSEDED test just above made every such verdict non-terminal, and
    # load_rejected_urls keeps the first verdict unless a later one is
    # terminal — so an older "[SUPERSEDED … DUPLICATE — the published copy
    # wins …]" row (FSA article/6920, Greencore, morning fix 2026-11-04) was
    # quoted instead, the veto never saw its token, and the URL was
    # re-published on 2026-11-20. The token is now terminal even beside a
    # SUPERSEDED marker or a copied Notes stamp that says "superseded": a
    # duplicate verdict is about the register, not about a repairable defect.
    if "duplicate_of_published_recall" in d.lower():
        return True
    if _carries_superseded_marker(d):
        return False
    # A "not a microbial pathogen" refusal of a hazard that IS in scope is a
    # scope error, not a permanent property of the item. Checked here, beside
    # SUPERSEDED, because the phrase comes from reviewer 1 rather than from an
    # operator verdict, and because returning False only sends the row back
    # through review — it never publishes anything on its own.
    if _microbial_only_refusal_excused(d):
        return False
    # Lower-cased once. The reversal check above used to compute this as
    # `dl_all` on its way past; when that check moved into
    # _reversal_excuses (2026-09-25) the name went with it and the
    # terminal-vocabulary read further down was left holding an undefined
    # name — a NameError on any note carrying an operator verdict with an
    # inconclusive code. tests/test_no_undefined_names.py caught it.
    dl_all = d.lower()
    verdict = _latest_operator_verdict(d)
    if verdict is not None:
        kind, code = verdict
        if kind == "APPROVED":
            return False
        # The code may be written with spaces ("out of scope") or with
        # underscores ("out_of_scope"); the operator uses both. Compare on
        # both spellings rather than asking the operator to remember one.
        code_us = code.replace(" ", "_").replace("-", "_")
        code_sp = code.replace("_", " ")
        if (any(m in code_sp or m in code_us
                for m in _TERMINAL_REJECTION_MARKERS)
                or code_us.startswith("out_of_scope")
                or code_us in ("not_food", "pet_food")):
            return True
        # AUDIT 2026-09-08. This branch used to RETURN the line above, so an
        # operator verdict whose code was not conclusive on its own made the
        # row retryable — the opposite of what an explicit human rejection
        # means. Fall through to the terminal vocabulary read against the
        # WHOLE note instead. The transient veto is still skipped: a human
        # rejection must not be cancelled by a stale "http_error" that an
        # earlier automated pass left in the same Notes field, which is the
        # case this branch was written for.
        return any(m in dl_all for m in _TERMINAL_REJECTION_MARKERS)
    dl = d.lower()
    # "unknown:" at the front is the RejectedBy LABEL load_rejected_urls()
    # prefixes, not the reason (2026-10-02). The "unknown" transient marker
    # is meant for a reason that literally reads "unknown"; matched against
    # the label it made EVERY rejection by an unnamed reviewer retryable.
    # The RappelConso taboulé fiche 23644 — "URL agent: The hazard is not a
    # microbial pathogen, it is a prolongation of shelf life" — was archived
    # at 23:11 on 2026-10-01 and re-ingested by the 04:11 scrape for that
    # reason alone.
    # Several archive records are joined with " || ", each with its label.
    dl_reason = re.sub(r"(^|\|\|)\s*unknown\s*:\s*", r"\1 ", dl)
    if any(m in dl_reason for m in _NON_TERMINAL_MARKERS):
        return False
    # ── A HUMAN REJECTION IN PROSE IS STILL A HUMAN REJECTION (2026-10-22) ──
    # See _is_human_rejection() for the measurement (70 of 123) and the two
    # live rows. Placed HERE, after the transient veto and before the
    # keyword vocabulary, so every escape hatch above still wins: a
    # SUPERSEDED or policy-reversed verdict already returned False, an
    # operator APPROVED stamp already returned False, and an operator who
    # archived a row for a dead link ("http_error", "did not resolve",
    # "unreachable") is vetoed one line above. What is left is a person who
    # read the notice, refused the row and wrote why in a sentence.
    if _is_human_rejection(d):
        return True
    return any(m in dl for m in _TERMINAL_REJECTION_MARKERS)


def append_to_pending(
    existing_pending: List[Dict[str, Any]],
    approved: List[Dict[str, Any]],
    new_recalls: List[Recall],
    scraped_at: str,
    gap_finder: bool = False,
    *,
    outcomes: Optional[List[Dict[str, Any]]] = None,
    override_terminal: Optional[set] = None,
) -> List[Dict[str, Any]]:
    """
    Take new scraped+enriched Recall objects and append them to the pending list.

    Dedup rules:
      - If the key is already approved in Recalls  -> skip silently
      - If the key is currently in Pending with Status='pending'    -> skip (waiting)
      - If the key is currently in Pending with Status='rejected'   -> DELETE the
        old rejected row and insert the freshly scraped row for re-validation.
        This gives the source a chance to fix broken links / fill missing fields
        before the next run, and prevents rejected rows from being silently
        re-skipped forever.
      - Otherwise (brand new key) -> insert as Status='pending'.

    ``outcomes``, if a list is passed, receives ONE record per input row:
    ``{"key", "url", "outcome", "detail"}``, where ``outcome`` is one of
    ``queued`` / ``queued-enrichment`` / ``requeued`` / ``already-approved``
    / ``already-pending`` / ``gate-rejected`` / ``near-duplicate`` /
    ``terminal-rejection``. The aggregate counters in the log line below
    cannot name a row, so a caller that queued three rows and got two
    could not tell WHICH one it lost (audit 2026-10-28 — see
    tools/add_manual_row.py for the Tier-1 row this cost).

    ``override_terminal``, if given, is a set of normalised URLs for which
    the terminal-rejection guard is skipped. It exists for an operator who
    has just read the authority page and is deliberately re-queueing a row
    over an archived verdict; every override is logged at WARNING with the
    verdict it overrode. Nothing else is relaxed: the validation gate, the
    near-duplicate check and the already-approved/already-pending rules all
    still apply.
    """
    keys_in_approved = {_dedup_key(r) for r in approved}

    # ── Near-duplicate index (audit 2026-04-29) ──────────────────────────
    # Catches hallucinated-URL gap-finder duplicates that string dedup
    # can't see. Example: scraper has Listeria/LES ATELIERS DE SEBASTIEN/
    # 2026-04-28 at /fiche-rappel/22142/Interne (real). Gemini gap-finder
    # then hallucinates the same recall at /fiche-rappel/22185/Interne
    # (fake). _dedup_key() compares URLs → no match → both land in
    # Pending → URL gate runs once a day at 07:00 → in the meantime
    # merge_master promotes the hallucinated one to Recalls.
    #
    # _is_near_duplicate keys on (source, normalized_company, pathogen)
    # within a 30-day window — so the same (source, company, pathogen)
    # appearing at a different URL within 30 days is rejected as a near-
    # dup before it ever lands in Pending. This catches the leak at
    # ingest time, not promotion time.
    near_dup_index = _build_near_dup_index(approved + existing_pending)

    # Build set of all URLs already present (Recalls + current Pending) for
    # the validation gate's dedup check. Lowercased + trailing-slash-stripped
    # to match validate_pending_row()'s normalisation.
    #
    # IMPORTANT (audit 2026-04-29): exclude URLs of rows currently in
    # Status="rejected" from existing_urls. The retry path further down
    # promises that a freshly-scraped row matching a rejected row will
    # DELETE the old row and re-queue the new one. That promise was dead
    # because validate_pending_row's dup-URL check fired first (the URL
    # was in existing_urls regardless of Status), bouncing the retry
    # before the retry logic ever ran.
    # Keyed with _normalize_url_for_dedup, the same function _dedup_key
    # uses — see the audit note of 2026-11-13 in validate_pending_row.
    # A bare lowercase here let one alert queue twice, one "www." apart.
    existing_urls: set = set()
    for r in approved:
        u = _normalize_url_for_dedup(str(r.get("URL", "") or ""))
        if u:
            existing_urls.add(u)
    for r in existing_pending:
        if _text(r.get("Status")).lower() == STATUS_REJECTED:
            continue  # let the retry path handle this URL
        u = _normalize_url_for_dedup(str(r.get("URL", "") or ""))
        if u:
            existing_urls.add(u)

    # Index existing pending by key so we can drop rejected duplicates in place.
    # Multiple rows with the same key shouldn't happen, but if they do keep them
    # all (one will match; the others are untouched).
    pending_by_key: Dict[str, List[int]] = {}
    for i, r in enumerate(existing_pending):
        pending_by_key.setdefault(_dedup_key(r), []).append(i)

    # Decide which existing-pending rows to drop (rejected rows being re-scraped).
    indices_to_drop: set = set()
    fresh_rows: List[Dict[str, Any]] = []
    #: Keys queued by THIS call. See the 2026-11-22 note at the bottom of
    #: the loop: without it, one batch can queue the same recall twice.
    queued_keys_this_batch: set = set()
    retried = 0
    appended = 0
    appended_enrichment = 0
    already_pending = 0
    already_approved = 0
    rejected_by_gate = 0
    blocked_terminal = 0

    # Permanent verdicts, keyed by normalised URL. Loaded once per call.
    try:
        _terminal = {u: d for u, d in load_rejected_urls().items()
                     if _is_terminal_rejection(d)}
    except Exception:                                   # pragma: no cover
        _terminal = {}

    _overrides = {str(u) for u in (override_terminal or set())}

    def _record(d: Dict[str, Any], outcome: str, detail: str = "") -> None:
        """One verdict line per input row, for callers that need to name it."""
        if outcomes is None:
            return
        outcomes.append({
            "key": _dedup_key(d),
            "url": str(d.get("URL", "") or ""),
            "outcome": outcome,
            "detail": detail,
        })

    for r in new_recalls:
        d = r.to_dict() if isinstance(r, Recall) else dict(r)
        for col in SCHEMA:
            d.setdefault(col, "" if col not in ("Tier", "Outbreak") else 0)

        # ── HARD GATE: validate before any other logic. Blocks garbage from
        # ── ALL sources (scrapers, gap-finders, manual injects).
        ok, why = validate_pending_row(d, existing_urls, gap_finder=gap_finder)
        if not ok:
            log.warning(
                "Pending gate REJECT: %s | url=%s | company=%s",
                why, str(d.get("URL", ""))[:100], str(d.get("Company", ""))[:50],
            )
            rejected_by_gate += 1
            _record(d, "gate-rejected", why)
            continue

        # Sentinel from validate_pending_row: row passed every other gate
        # but Pathogen is empty. Land it in Pending under enrichment
        # status so claude_check / Gemini can fill the field in the next
        # AI pass. promote_approved skips this status — see
        # NON_PROMOTABLE_STATUSES.
        needs_enrichment = (why == OK_PENDING_ENRICHMENT)

        k = _dedup_key(d)

        if k in keys_in_approved:
            already_approved += 1
            _record(d, "already-approved", "a Recalls row already has this key")
            continue

        # ── TERMINAL-REJECTION GUARD (audit 2026-08-31) ─────────────────
        # Do not re-ingest an item that already carries a permanent verdict.
        # Logged per row, never silent: a guard that drops rows quietly is
        # indistinguishable from a scraper that stopped working.
        _u_term = _normalize_url_for_dedup(str(d.get("URL", "") or ""))
        if _u_term and _u_term in _terminal:
            if _u_term in _overrides:
                log.warning(
                    "Terminal rejection OVERRIDDEN by caller: %s | overridden "
                    "verdict: %s", str(d.get("URL", ""))[:100],
                    _terminal[_u_term][:200])
            else:
                log.info("Re-ingestion blocked (terminal rejection on file): "
                         "%s | %s", str(d.get("URL", ""))[:100],
                         _terminal[_u_term][:120])
                blocked_terminal += 1
                _record(d, "terminal-rejection", _terminal[_u_term][:300])
                continue

        # ── Near-duplicate check (audit 2026-04-29) ─────────────────────
        # Reject if a recall with the same (source, normalized_company,
        # pathogen) was already approved or pended within the last 30
        # days. This is the gate that stops gap-finder URL hallucinations
        # from ever entering Pending — even when their hallucinated URL
        # is structurally valid (5-digit fiche ID in the right range).
        is_near, match_date = _is_near_duplicate(d, near_dup_index)
        if is_near:
            log.warning(
                "Pending near-dup REJECT: same (source, company, pathogen) "
                "already exists dated %s | new url=%s | company=%s",
                match_date, str(d.get("URL", ""))[:100],
                str(d.get("Company", ""))[:50],
            )
            rejected_by_gate += 1
            _record(d, "near-duplicate",
                    "same (source, company, pathogen) already present dated "
                    "%s" % match_date)
            continue

        new_status = (STATUS_PENDING_ENRICHMENT
                      if needs_enrichment else STATUS_PENDING)

        if k in pending_by_key:
            # Look at the FIRST matching row's status (practically there's only one)
            existing_idx = pending_by_key[k][0]
            existing_status = (existing_pending[existing_idx].get("Status") or "").lower()
            if existing_status == STATUS_REJECTED:
                # Drop the old rejected row, re-queue the fresh scrape
                indices_to_drop.add(existing_idx)
                d["ScrapedAt"] = scraped_at
                d["Status"] = new_status
                fresh_rows.append(d)
                queued_keys_this_batch.add(k)
                _u_rq = _normalize_url_for_dedup(str(d.get("URL", "") or ""))
                if _u_rq:
                    existing_urls.add(_u_rq)
                retried += 1
                _record(d, "requeued",
                        "replaced the rejected Pending row with this key")
            else:
                # Still pending from a prior run — leave it alone
                already_pending += 1
                _record(d, "already-pending",
                        "a Pending row with this key is Status=%s"
                        % (existing_status or "pending"))
            continue

        # ── ONE ROW PER URL, WITHIN ONE BATCH TOO (2026-11-22) ─────────
        # `existing_urls` and `pending_by_key` are both built ONCE, before
        # this loop, from the workbook. Nothing in the loop updated them,
        # so two rows in the SAME batch that name the same recall both
        # passed every check above and both landed.
        #
        # THE ROWS THAT FOUND IT. On the morning of 2026-11-22 Pending
        # held AESAN alert 2026_86 twice — www.aesan.gob.es/alertas/2026_86
        # and aesan.gob.es/alertas/2026_86, one "www." apart, both with
        # ScrapedAt 2026-11-21T08:41:32Z, i.e. the same append call.
        # _normalize_url_for_dedup collapses that pair correctly; it was
        # simply never asked about a row queued a moment earlier.
        # Reproduced directly against this function: two rows with the
        # BYTE-IDENTICAL URL also both land.
        #
        # The cost is the one tests/test_pending_holds_one_row_per_url
        # names: reviewer 2 indexes Pending as url_to_idx[url] = i, one
        # slot per URL, last write wins — so every copy but the last is
        # invisible to it and can never be corrected, promoted or refused,
        # while reviewer 3 holds it and the offline promoter reports it
        # every morning.
        if k in queued_keys_this_batch:
            already_pending += 1
            _record(d, "already-pending",
                    "an earlier row in this same batch has this key")
            continue

        # Brand new key
        d["ScrapedAt"] = scraped_at
        d["Status"] = new_status
        fresh_rows.append(d)
        queued_keys_this_batch.add(k)
        _u_fresh = _normalize_url_for_dedup(str(d.get("URL", "") or ""))
        if _u_fresh:
            existing_urls.add(_u_fresh)
        if needs_enrichment:
            appended_enrichment += 1
            _record(d, "queued-enrichment",
                    "Pathogen empty — awaiting enrichment")
        else:
            appended += 1
            _record(d, "queued", "")

    # Assemble output: existing pending minus dropped + new/retried
    kept = [r for i, r in enumerate(existing_pending) if i not in indices_to_drop]
    out = kept + fresh_rows

    log.info(
        "Pending: kept %d (dropped %d rejected for retry), +%d new, "
        "+%d new awaiting enrichment, +%d retried "
        "(skipped: %d already-pending, %d already-approved, %d gate-rejected, "
        "%d blocked by a terminal rejection) = %d total",
        len(kept), len(indices_to_drop), appended, appended_enrichment, retried,
        already_pending, already_approved, rejected_by_gate, blocked_terminal,
        len(out),
    )
    return out


# ---------------------------------------------------------------------------
# Promotion: Pending -> Recalls
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# Rejection counter (audit 2026-05-05)
# ---------------------------------------------------------------------------
# Two-strikes-and-out: a Pending row is physically deleted once 2 DIFFERENT
# reviewers have rejected it. Single-reviewer rejections sit in Pending with
# Status=rejected, available for retry on the next scrape (the existing
# append_to_pending re-queue path).
#
# Reviewer name is parsed from the rejection reason via a `<reviewer>: <text>`
# convention. claude_check stamps "Claude check: <reason>", url_gate_gemini
# stamps "Gemini gate: <reason>", openrouter_check stamps "OpenRouter:
# <reason>", and merge_master itself uses "Pending gate: <reason>" for
# structural rejects (broken URLs, missing fields).
#
# Returns (should_delete, updated_row). Caller decides whether to drop the
# row from kept_in_pending based on should_delete.

def _reviewer_from_reason(reason: str) -> str:
    """Extract canonical reviewer name from rejection reason string.

    Maps the leading 'reviewer: ...' prefix to one of the canonical names:
      claude-check, gemini-url-gate, openrouter-check, pending-gate, manual.
    Returns 'unknown' if no recognised prefix is found — these are still
    counted (so the counter advances) but logged for investigation.
    """
    r = (reason or "").strip().lower()
    if r.startswith("claude check") or r.startswith("claude-check"):
        return "claude-check"
    if r.startswith("gemini gate") or r.startswith("gemini-url-gate") or \
            r.startswith("gemini url gate"):
        return "gemini-url-gate"
    if r.startswith("openrouter") or r.startswith("openrouter-check"):
        return "openrouter-check"
    if r.startswith("pending gate") or r.startswith("pending-gate"):
        return "pending-gate"
    if r.startswith("url validator") or r.startswith("url-validator"):
        return "url-validator"
    if r.startswith("manual"):
        return "manual"
    return "unknown"


# Who rejected a row, read from the reason it was rejected for (2026-10-02).
# This used to know only claude-check / openrouter-check — the reviewers that
# existed before the three-agent chain — so every rejection by the current
# reviewers was archived as RejectedBy "unknown" even though its own reason
# began "URL agent:" or "Confirmer:" (all 9 of the 2026-10-02 morning run).
# Same canonical names as weekly_rejected_capture._REVIEWER_CANONICAL.
_REJECTED_BY_PATTERNS = (
    # Reviewer 3 only ARCHIVES these; an earlier reviewer rejected them and
    # the reason does not say which. Naming reviewer 3 would be a guess.
    (r"arrived already marked rejected", "earlier reviewer (archived by reviewer 3)"),
    (r"\burl[- ]agent\b|\breviewer 1\b", "reviewer 1 (url-agent)"),
    (r"\breview[- ]agent\b|\breviewer 2\b", "reviewer 2 (review-agent)"),
    (r"\bconfirmer\b|\bconfirm[- ]agent\b", "reviewer 3 (confirm-agent)"),
    (r"claude-check", "claude-check"),
    (r"openrouter-check", "openrouter-check"),
)


def _rejected_by_from_reason(reason: str) -> str:
    text = str(reason or "")
    for pat, name in _REJECTED_BY_PATTERNS:
        if re.search(pat, text, re.IGNORECASE):
            return name
    return "unknown"


def mark_rejected_with_counter(row: Dict[str, Any], reason: str
                               ) -> Tuple[bool, Dict[str, Any]]:
    """Apply a rejection to a Pending row, tracking which reviewers reject it.

    Args:
        row    : the Pending row dict (mutated in place)
        reason : human-readable rejection reason, ideally prefixed with
                 reviewer name (e.g. "Claude check: company mismatch")

    Returns:
        (should_delete, updated_row)

        should_delete is True when 2+ DIFFERENT reviewers have rejected this
        row — caller is expected to drop the row from the Pending list.

        Repeat rejections by the SAME reviewer are idempotent: Notes is
        updated with the latest reason but the counter doesn't double-count.
    """
    reviewer = _reviewer_from_reason(reason)

    # Parse existing reviewer set from the RejectedBy column
    raw = _text(row.get("RejectedBy")).strip()
    rejected_by = set(filter(None, (s.strip() for s in raw.split(","))))

    # Same-reviewer repeat is idempotent (still update Notes for visibility)
    is_new_reviewer = reviewer not in rejected_by
    rejected_by.add(reviewer)

    row["RejectedBy"] = ",".join(sorted(rejected_by))
    row["Status"] = STATUS_REJECTED

    # Stamp reason into Notes (preserve any prior REJECTED: prefix history
    # by appending instead of overwriting if a previous reviewer already
    # tagged it).
    orig_notes = _text(row.get("Notes")).strip()
    new_stamp = f"REJECTED: {reason}"
    if orig_notes.startswith("REJECTED:"):
        # Already has a rejection stamp — append the new reviewer's reason
        # so the audit trail is preserved.
        if reason not in orig_notes:
            row["Notes"] = f"{orig_notes} || {reviewer}: {reason}"
    else:
        row["Notes"] = new_stamp + (f" | {orig_notes}" if orig_notes else "")

    # Two-strikes-and-out: only DIFFERENT reviewers count toward delete.
    should_delete = len(rejected_by) >= 2

    if should_delete:
        log.info(
            "Pending DELETE (2+ reviewers rejected): RejectedBy=%s | url=%s",
            row["RejectedBy"], str(row.get("URL", ""))[:100],
        )

    return should_delete, row


def cleanup_orphan_rejected(pending: List[Dict[str, Any]],
                            min_age_hours: int = 24
                            ) -> Tuple[List[Dict[str, Any]], int]:
    """Physically delete already-rejected Pending rows older than min_age_hours.

    Catches orphan rejections from before the RejectedBy counter was added —
    rows that have Status=rejected and a REJECTED: prefix in Notes but no
    RejectedBy column. After 24h these are unlikely to be re-validated, so
    we delete them to keep the Pending sheet clean.

    Returns (filtered_pending, n_deleted).
    """
    from datetime import datetime, timezone, timedelta
    cutoff = datetime.now(timezone.utc) - timedelta(hours=min_age_hours)

    filtered: List[Dict[str, Any]] = []
    n_deleted = 0
    for r in pending:
        if _text(r.get("Status")).lower() != STATUS_REJECTED:
            filtered.append(r)
            continue

        # If RejectedBy already tracks 2+ reviewers, mark_rejected_with_counter
        # would have deleted this row already — keep it as-is for the caller.
        rejected_by = set(filter(None, (
            s.strip() for s in _text(r.get("RejectedBy")).split(","))))
        if len(rejected_by) >= 2:
            n_deleted += 1
            continue  # delete (already past the counter threshold)

        # Otherwise, age-based delete: anything rejected >24h ago goes away.
        scraped_at = _text(r.get("ScrapedAt")).strip()
        try:
            sa = datetime.fromisoformat(scraped_at.replace("Z", "+00:00"))
            if sa.tzinfo is None:
                sa = sa.replace(tzinfo=timezone.utc)
        except (ValueError, TypeError):
            sa = None

        if sa is None or sa < cutoff:
            n_deleted += 1
            log.info(
                "Pending DELETE (orphan rejected, age>=%dh): url=%s",
                min_age_hours, str(r.get("URL", ""))[:100],
            )
            continue

        filtered.append(r)

    return filtered, n_deleted


# ---------------------------------------------------------------------------
# Re-promotion guard (audit 2026-08-02)
# ---------------------------------------------------------------------------
# A rejection was not sticky. Reconstructed from the commit history of
# docs/data/recalls.xlsx on 2026-08-01, for one FSANZ row:
#
#   07-31 21:10  Weekly_Rejected   claude-check: "fail; pathogen mismatch"
#   08-01 02:16  Pending           restored by an "Add files via upload" commit
#   08-01 03:10  Pending           gemini-enrich fills Brand
#   08-01 04:11  (evicted again by the automated run)
#   08-01 07:52  Pending           restored by the next manual upload
#   08-01 13:40  Pending           still there
#   08-01 14:16  Recalls           Qwen review agent APPROVED and promoted it
#   08-01 13:25  → subscriber alert email
#
# Two things are wrong in that trace and this guard fixes the second, which
# is the one that decides whether the first can hurt anyone:
#
#   1. Manually re-uploaded workbook snapshots resurrect rows the pipeline
#      already evicted. That is an operational hazard outside this module.
#   2. NOTHING consulted Weekly_Rejected before promoting. Every reviewer got
#      a clean slate on a row the binding reviewer had already killed, so a
#      resurrected row only had to find one reviewer willing to say yes — and
#      with several reviewers of differing strength in rotation, it did.
#
# Weekly_Rejected is the single source of rejection truth (see REJECTED_SCHEMA
# above). Once a URL is in it, promoting the same URL again is a decision that
# needs a human, not a second opinion from a weaker model. The row is archived
# straight back with the original verdict quoted, so the trail stays intact
# and nothing is silently deleted.
#
# Deliberately keyed on the NORMALISED URL only. Content keys drift as
# enrichment rewrites Company and Brand — that drift is exactly how the row
# escaped in the first place — whereas the address the regulator serves the
# notice at does not.
_REJECTED_URL_CACHE: Dict[str, Tuple[float, Dict[str, str]]] = {}

#: Which archive sheet each guard entry came from: normalised URL -> sheet.
#:
#: WHY A SIDE MAP AND NOT A PREFIX ON THE REASON (morning fix 2026-10-12).
#: The re-promotion guard's log line and its Notes stamp both said "already
#: in Weekly_Rejected" unconditionally, while load_rejected_urls reads
#: _REJECT_SHEETS — Rejected AND Weekly_Rejected. An operator sent to the
#: wrong sheet finds nothing and concludes the guard is lying about the row.
#:
#: Measured 2026-10-12: FSIS PHA-10062026-01 (Grace chicken Vienna
#: sausages) is in Rejected and in NO weekly sheet, and
#: `promote_gate_passing --apply` reported it as "already in
#: Weekly_Rejected".
#:
#: The sheet name does NOT go into the reason string. The note at the
#: "NOT TRUNCATED. 2026-10-04." block above is explicit about what happens
#: when anything is prepended to a stored reason: every re-promotion
#: exception is a substring search over that value, and padding it pushed
#: the real defect name out of reach and made 34 archive rows permanently
#: unre-promotable. So the provenance travels beside the reason, never
#: inside it.
_REJECTED_URL_SHEET: Dict[str, Dict[str, str]] = {}


# Sheets consulted, in order of precedence. "Rejected" is the PERMANENT
# archive written by tools/wipe_weekly_rejected.py; "Weekly_Rejected" is the
# rolling sheet the Thursday wipe empties.
#
# TWO DEFECTS FIXED HERE, 2026-08-18
# ---------------------------------
# 1. THE REASON COLUMN WAS NEVER READ. This function looked for a header
#    called "RejectionReason". The sheet's actual header — see
#    REJECTED_SCHEMA — is "RejectReason". `hdr.index` was guarded by an
#    `in hdr` test, so the mismatch did not raise; i_why was simply None on
#    every call and every entry came out as "a reviewer:" or
#    "gap_finder/za/rules.py:" with the explanation dropped. The guard still
#    blocked the URL, so it looked like it worked, but a human asking "why
#    was this rejected before?" got a colon. Both spellings are accepted now
#    rather than one being renamed, because the sheet is written by several
#    tools and is on disk in the operator's workbook.
#
# 2. ONLY THE ROLLING SHEET WAS READ. The Thursday wipe empties
#    Weekly_Rejected, so every rejection older than one cycle was forgotten
#    and the gap-finders re-found it. wipe_weekly_rejected.py was changed to
#    MOVE rows into a permanent "Rejected" sheet instead of deleting them —
#    but nothing ever read that sheet, so the archive was write-only and the
#    re-ingestion continued. Measured 2026-08-18: five Pending rows were
#    decisions a human had already made, two of them for the fifth time.
_REJECT_SHEETS = ("Rejected", "Weekly_Rejected")
_REJECT_REASON_HEADERS = ("RejectReason", "RejectionReason", "RejectedReason")


def load_rejected_urls(xlsx_path: Optional[Path] = None) -> Dict[str, str]:
    """Map normalised URL -> short description of the recorded rejection.

    Reads the permanent Rejected sheet AND the rolling Weekly_Rejected
    sheet. Returns {} on any problem: this guard must never be the reason a
    pipeline run dies.
    """
    if xlsx_path is None:
        xlsx_path = Path(__file__).resolve().parent.parent / "docs" / "data" / "recalls.xlsx"
    xlsx_path = Path(xlsx_path)
    try:
        stamp = xlsx_path.stat().st_mtime
    except OSError:
        return {}
    key = str(xlsx_path)
    cached = _REJECTED_URL_CACHE.get(key)
    if cached and cached[0] == stamp:
        return cached[1]
    _REJECTED_URL_SHEET.pop(key, None)
    out: Dict[str, str] = {}
    sheets: Dict[str, str] = {}
    no_url = 0
    try:
        wb = load_workbook(xlsx_path, read_only=True, data_only=True)
        for sheet in _REJECT_SHEETS:
            if sheet not in wb.sheetnames:
                continue
            rows = list(wb[sheet].values)
            if not rows:
                continue
            hdr = [str(h) for h in rows[0]]
            if "URL" not in hdr:
                log.warning("%s has no URL column; re-promotion guard cannot "
                            "use it", sheet)
                continue
            i_url = hdr.index("URL")
            i_by = hdr.index("RejectedBy") if "RejectedBy" in hdr else None
            i_why = next((hdr.index(h) for h in _REJECT_REASON_HEADERS
                          if h in hdr), None)
            # AUDIT 2026-09-01 — the reason COLUMN is frequently uninformative:
            # in the permanent Rejected sheet 73 rows read "unknown" and many
            # others carry only a bare stamp like "operator review 2026-08-14".
            # The actual verdict ("REJECTED: labelling — Capri-Sun Orange
            # multipacks...") lives in Notes. Reading the column alone made the
            # terminal-rejection guard blind: Capri-Sun, Yopokki and Kosilum
            # were re-ingested on 2026-09-01 with a permanent verdict on file.
            # Notes is folded into the description so the guard sees the verdict
            # wherever the writer happened to put it.
            i_notes = hdr.index("Notes") if "Notes" in hdr else None
            if i_why is None:
                log.warning("%s carries none of %s — rejection reasons will "
                            "not be shown to the next reviewer",
                            sheet, ", ".join(_REJECT_REASON_HEADERS))
            for r in rows[1:]:
                if not r or i_url >= len(r):
                    continue
                u = _normalize_url_for_dedup(str(r[i_url] or ""))
                if not u:
                    # A rejection with no URL cannot be matched against a
                    # future row. Counted and logged rather than dropped in
                    # silence — silent drops in this exact place are why
                    # Weekly_Rejected lost rows for months.
                    no_url += 1
                    continue
                by = str(r[i_by] or "") if i_by is not None and i_by < len(r) else ""
                why = str(r[i_why] or "") if i_why is not None and i_why < len(r) else ""
                notes = (str(r[i_notes] or "")
                         if i_notes is not None and i_notes < len(r) else "")
                # ── NOT TRUNCATED. 2026-10-04. ──────────────────────────
                # This read `why[:160] | notes[:400]`. The slices were there
                # to keep a LOG LINE short, but the value they produce is
                # also the value every re-promotion exception TESTS, and
                # each of those tests is a substring search:
                #
                #   REPAIRABLE_DEFECTS   "no matching hazard category", ...
                #   reject_refusal()     "no official recall page found", ...
                #   _reversal_excuses()  the reversed scope subjects
                #   _is_terminal_rejection()
                #
                # So any text PREPENDED to RejectionReason pushed the actual
                # defect name past character 160 and every one of those
                # searches went blind. The register does that to itself:
                # promote_gate_passing.supersede_archived_copies prepends a
                # ~250-character "[SUPERSEDED <date> — the defect named below
                # was repaired and this recall is PUBLISHED in Recalls...]"
                # block. The marker filled the window it was stored in, so
                # EVERY row the promoter has ever marked SUPERSEDED became
                # permanently unre-promotable — the exact dead end the first
                # exception was written to remove, reintroduced by the fix
                # for a different defect.
                #
                # Measured on the 2026-10-04 workbook: 34 archive rows carry
                # an annotation long enough to bury their own reason.
                #
                # The row that found it: Italy, Franchi Salumi salamella
                # dolce, archived "unknown: No matching hazard category" on
                # the FOREIGN_MATTER vocabulary gap fixed the same morning.
                # With the gap fixed and the archive row marked SUPERSEDED,
                # it still would not promote and said nothing about why.
                #
                # The whole reason is stored; every CALLER already slices
                # for display (`_prior[:120]`, `_prior_reason[:90]`).
                # ── THE VERDICT IN THE WRONG COLUMN. 2026-10-05. ────────
                # The gap-finder fleet writes its refusal into the archive
                # row's **Reason** column — the HAZARD field — and leaves
                # RejectReason empty:
                #
                #   Rejected idx904  Mattilsynet, Herbapol Pokrazywa
                #     Reason        "No matching hazard category — defer to
                #                    manual review."
                #     RejectReason  (empty)
                #     RejectedBy    gap_finder/no/rules.py
                #     Notes         "Discovered via news: mattilsynet.no"
                #
                # Measured on this workbook: 849 of 1,088 Rejected rows have
                # an empty RejectReason, and 685 of those have no verdict in
                # Notes either. The verdict is in Reason, which this function
                # has never read.
                #
                # The cost is NOT cosmetic. "No matching hazard category" is
                # the first entry in REPAIRABLE_DEFECTS, so that Mattilsynet
                # row should be re-promotable the moment the defect is
                # repaired. Instead the guard saw "gap_finder/no/rules.py: |
                # Discovered via news: mattilsynet.no", found no repairable
                # defect named, and blocked a verified Tier-2 pyrrolizidine-
                # alkaloid recall FOR EVER — demonstrated live on 2026-10-05,
                # when the row passed the full publish gate and was refused
                # anyway.
                #
                # This is the third place today with one shape: a guard reads
                # a fixed set of columns and the writers put the verdict
                # somewhere else. load_rejected_urls learned it about Notes on
                # 2026-09-01 ("the reason COLUMN is frequently
                # uninformative"); supersede_archived_copies had the same
                # blindness, found this morning. Reason is the third column.
                #
                # FOLDED IN LAST, so a real RejectReason still reads first and
                # nothing about precedence changes. On a live row Reason holds
                # the hazard, which names no defect and no scope verdict, so
                # folding it in adds noise to the description and matches
                # nothing — the substring searches above are all for defect
                # and verdict phrases, never for hazards.
                i_reason = hdr.index("Reason") if "Reason" in hdr else None
                reason_col = (str(r[i_reason] or "")
                              if i_reason is not None and i_reason < len(r)
                              else "")
                desc = f"{by or 'a reviewer'}: {why} | {notes} | {reason_col}"
                desc = desc.strip().rstrip("|").rstrip(":").strip()
                while desc.endswith("|"):
                    desc = desc[:-1].strip()
                # PRECEDENCE — AUDIT 2026-09-01.
                # This used to be a plain setdefault: the permanent Rejected
                # sheet is read first, so the FIRST verdict found won and any
                # newer verdict in Weekly_Rejected was discarded. That inverted
                # the intent whenever the older entry was TRANSIENT. Both
                # Lipofit and Kofinas carried a stale "REJECTED: http_error" in
                # Rejected; the operator's scope verdict landed in
                # Weekly_Rejected and lost to it, so the guard read them as
                # retryable and both rows re-entered Pending — twice — after
                # being explicitly rejected. That is the "we rejected them and
                # they keep coming back" loop.
                #
                # Rule: a TERMINAL verdict outranks a transient one wherever it
                # is recorded. Between two verdicts of the same kind, the first
                # (permanent sheet) still wins.
                cand = desc or f"{sheet} (no reason recorded)"
                prev = out.get(u)
                if prev is None:
                    out[u] = cand
                    sheets[u] = sheet
                elif _is_terminal_rejection(cand) and not _is_terminal_rejection(prev):
                    out[u] = cand
                    # Provenance follows the verdict that won, not the first
                    # sheet read — otherwise naming the sheet is worse than
                    # not naming it.
                    sheets[u] = sheet
        wb.close()
    except Exception as exc:  # pragma: no cover - defensive
        log.warning("Rejection re-promotion guard unavailable (%s: %s)",
                    type(exc).__name__, str(exc)[:80])
        return {}
    if no_url:
        log.warning("re-promotion guard: %d archived rejection(s) carry no "
                    "URL and cannot block a re-ingestion", no_url)
    _REJECTED_URL_CACHE[key] = (stamp, out)
    _REJECTED_URL_SHEET[key] = sheets
    return out


def rejected_sheet_for(normalised_url: str,
                       xlsx_path: Optional[Path] = None) -> str:
    """Which archive sheet holds the verdict the guard is quoting.

    Falls back to naming both sheets rather than guessing one: a wrong
    sheet name is worse than an honest "one of these", because it reads as
    a fact and sends the reader somewhere the row is not.
    """
    if xlsx_path is None:
        xlsx_path = (Path(__file__).resolve().parent.parent / "docs" / "data"
                     / "recalls.xlsx")
    got = _REJECTED_URL_SHEET.get(str(Path(xlsx_path)), {}).get(normalised_url)
    return got or " or ".join(_REJECT_SHEETS)


def promote_approved(
    pending: List[Dict[str, Any]],
    approved_existing: List[Dict[str, Any]],
    rejected_flags: Dict[int, str],
    *,
    archive_immediately: bool = False,
    previously_rejected: Optional[Dict[str, str]] = None,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Split the Pending list into
        (new_approved_rows_for_Recalls,
         rows_to_keep_in_Pending,
         rows_to_archive_to_Rejected).

    Two-reviewer architecture (locked 2026-05-09):
        Reviewer 1 = Gemini URL gate (pipeline/url_gate_gemini.py)
            • Enriches missing fields (Company / Brand / Pathogen)
            • Validates URLs, sets pass/fail tags
            • NEVER promotes to Recalls (verify-and-tag-only rule)
            • Calls this function with archive_immediately=False (default)

        Reviewer 2 = Claude (morning) OR OpenRouter (evening) — FINAL verdict
            • Per-row content verification, the binding pass/reject
            • Calls this function with archive_immediately=True
            • Eviction is final: row → Weekly_Rejected, removed from Pending
              (caller invokes weekly_rejected_capture.record_rejections
              before/at the moment this returns, so the row is captured
              before its Pending slot disappears)

    Eviction policy controlled by `archive_immediately`:
        False (default — first reviewer / janitor / orchestrator):
            Stamp Status='rejected' in Pending, append reason to Notes.
            Counter-driven 2-reviewer threshold still applies as a safety
            net for hypothetical first-reviewer-only call paths (backfill,
            MERGE_MASTER_PROMOTE=1) — protects against Gemini-only
            eviction if a future config change ever routes its
            rejected_flags here.
        True (second reviewer — Claude or OpenRouter):
            Single-pass eviction. Every row in rejected_flags is archived
            and removed from Pending immediately. The first reviewer has
            already had its say; this is the binding verdict.

    - `rejected_flags` maps pending-row-index -> rejection reason string.
    - Rows NOT in rejected_flags (and whose current Status is 'pending') are
      treated as approved and moved to Recalls, deduped against approved_existing.
    - Rows already marked 'rejected' in a prior run get archived
      out of Pending on the next call (legacy migration after the
      2026-05-09 single-reviewer-eviction policy change).

    Audit 2026-05-08: third return value (archive list) added per operator
    decision — previously second-rejector deletes were silent and untraceable.
    Now they accumulate in a Rejected sheet for human audit.

    Audit 2026-05-09: `archive_immediately` kw-only param added. Makes the
    "Claude/OR is the final reviewer" semantic explicit at the call site
    rather than implicit in caller knowledge.
    """
    approved_keys = {_dedup_key(r) for r in approved_existing}

    # Rejection registry for the re-promotion guard. Loaded once per call;
    # callers that already hold the workbook can pass it in. `{}` explicitly
    # disables the guard (used by the tests and by a deliberate operator
    # override), `None` means "look it up".
    if previously_rejected is None:
        previously_rejected = load_rejected_urls()

    # ── Secondary dedup axis: normalized URL ────────────────────────────
    #
    # AUDIT 2026-07-26 — the FSAI "Butchers Selection" duplicate, promoted
    # for the 5th time. Proven against the live rows:
    #
    #   Dunnes Stores       -> content|2026-06-30|dunnes|salmonella
    #   Butchers Selection  -> content|2026-06-30|butchers-selection|salmonella
    #
    # Both carry the SAME alert URL, differing only in case, so
    # _normalize_url_for_dedup collapses them cleanly. But fsai.ie is
    # registered in _url_identity as a host with no stable alert identifier,
    # so _dedup_key deliberately keys it on CONTENT — and the two rows
    # disagree on Company (retailer vs own-brand). Different content key =>
    # not a duplicate => promoted again.
    #
    # The 2026-07-09 content-key rule is correct and stays: it stops
    # fabricated FSAI URLs (the Horgans case) landing as new rows every pass.
    # The gap is that it REPLACED the URL axis instead of adding to it.
    #
    # Fix: check BOTH axes, reject on either. An identical normalized URL is
    # stronger evidence of sameness than a Company-string mismatch is of
    # difference — two rows cannot be different alerts if the regulator
    # serves them at the same address.
    approved_url_norms = {
        u for u in (_normalize_url_for_dedup(str(r.get("URL", "") or ""))
                    for r in approved_existing) if u
    }

    # ── THIRD AXIS: content, keyed per HOST (audit 2026-10-25) ───────────
    #
    # The same gap as 2026-07-26, one axis further along. Each approved row
    # contributes exactly ONE key to `approved_keys`: a URL key when its URL
    # carries an alert id, a CONTENT key when it does not. A candidate whose
    # URL has no id is therefore compared against the content keys of the
    # no-id rows only — it can never find a twin that was published under an
    # id-bearing URL.
    #
    # That is the Ferme de Larcher pair (see _url_identity.NO_STABLE_ID_PATHS):
    #
    #   approved   .../fiche-rappel/23918/interne   -> key = the URL
    #   candidate  .../static/fiches/<uuid>.html    -> key = the content
    #
    # Two keys in two different spaces, one recall, promoted twice.
    #
    # So every approved row contributes its content key here as well, in two
    # per-host indexes, and the axis fires whenever EITHER side of the pair
    # is the no-id address:
    #
    #   candidate has NO id  -> compare against EVERY approved row's content
    #                           key for that host (the mirror arriving after
    #                           the canonical row)
    #   candidate HAS an id  -> compare only against the content keys of
    #                           approved rows that THEMSELVES have no id
    #                           (the canonical row arriving after the
    #                           mirror — which is the order that actually
    #                           happened on 2026-10-24)
    #
    # Two id-bearing rows are never compared on content, which is what keeps
    # RappelConso's one-fiche-per-SKU rows safe: merge_master's own comment
    # on _near_dup_key explains why a same-source/company/pathogen rule
    # must not be applied to them.
    #
    # Scoped by host on purpose: content_key is date + company + pathogen,
    # and two regulators announcing one event on one day is a cross-source
    # question pipeline/daily_review_agent.py already owns.
    def _host_of(url: str) -> str:
        h = (urlparse(url).netloc or "").lower()
        return h[4:] if h.startswith("www.") else h

    approved_content_by_host: Dict[str, set] = {}
    approved_noid_content_by_host: Dict[str, set] = {}
    for _r in approved_existing:
        _u = str(_r.get("URL", "") or "").strip()
        if not _u:
            continue
        _h = _host_of(_u)
        _ck = _identity_content_key(_r)
        if not (_h and _ck):
            continue
        approved_content_by_host.setdefault(_h, set()).add(_ck)
        if not _identity_has_stable_id(_u):
            approved_noid_content_by_host.setdefault(_h, set()).add(_ck)

    def _is_same_host_content_dup(url: str, row: Dict[str, Any]) -> bool:
        """True when this URL repeats a recall the host already published at
        its other address. Only ever consulted where one of the two
        addresses carries no alert id."""
        if not url:
            return False
        ck = _identity_content_key(row)
        if not ck:
            return False
        index = (approved_noid_content_by_host
                 if _identity_has_stable_id(url)
                 else approved_content_by_host)
        return ck in index.get(_host_of(url), set())

    new_approved: List[Dict[str, Any]] = []
    kept_in_pending: List[Dict[str, Any]] = []
    archived_rejected: List[Dict[str, Any]] = []

    archive_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    def _archive(clean_row: Dict[str, Any]) -> None:
        """Stamp RejectedAt and append to archive list."""
        clean_row["RejectedAt"] = archive_ts
        archived_rejected.append(clean_row)

    for idx, row in enumerate(pending):
        # Strip runtime-only fields (e.g. _url_check) before persisting
        clean = {k: v for k, v in row.items() if not k.startswith("_")}

        # Previously-rejected rows in Pending should not exist after the
        # 2026-05-09 single-reviewer-eviction policy took effect — every
        # second-reviewer rejection archives immediately. This guard
        # handles legacy Status=rejected rows from before the policy
        # change (e.g. xlsx loaded from an older snapshot). When the
        # SECOND reviewer (Claude/OR) runs, migrate them out; when the
        # first reviewer / janitor runs, leave alone (they don't have
        # the authority to evict).
        if clean.get("Status") == STATUS_REJECTED and idx not in rejected_flags:
            if archive_immediately:
                # Second reviewer present — finalize the legacy rejection.
                # One-time migration; subsequent runs see an empty stream.
                _archive(clean)
                continue
            else:
                # First reviewer / janitor — preserve as-is.
                kept_in_pending.append(clean)
                continue

        # ── Non-promotable Pending statuses (gating lock) ─────────────
        # pending_gap / pending_gap_v1 / pending_gap_v2 — gap-finder rows
        #   awaiting Gemini URL grounding + Claude content verification.
        # pending_enrichment — scraper rows missing Pathogen, awaiting AI
        #   enrichment (claude_check / Gemini fills the field, then flips
        #   the status back to "pending").
        # All of these must NOT reach Recalls until the responsible AI
        # step has flipped them to plain "pending". Failures are still
        # routed through rejected_flags above by the gate scripts. This
        # is the structural guarantee that the FSANZ "Australian food"
        # landing-page incident cannot recur, and now also that empty-
        # pathogen rows can't accidentally promote.
        if clean.get("Status") in NON_PROMOTABLE_STATUSES and idx not in rejected_flags:
            kept_in_pending.append(clean)
            continue

        if idx in rejected_flags:
            reason = rejected_flags[idx]
            if archive_immediately:
                # ── SECOND REVIEWER (Claude / OpenRouter) — FINAL verdict ─
                # Single-pass eviction per the operator spec (audit
                # 2026-05-09). Mirror to Weekly_Rejected happens in the
                # CALLER (claude_check / openrouter_check), which invokes
                # weekly_rejected_capture.record_rejections immediately
                # after this function returns — capture-before-delete.
                #
                # Counter is still bumped (audit trail in Notes) so the
                # operator's Thursday review can spot rows rejected
                # multiple times across runs.
                mark_rejected_with_counter(clean, reason)
                if not clean.get("RejectedBy"):
                    clean["RejectedBy"] = _rejected_by_from_reason(reason)
                _archive(clean)
                continue
            else:
                # ── FIRST REVIEWER (Gemini) or janitor / orchestrator ────
                # Don't evict — let the second reviewer (Claude/OR) make
                # the binding call on the next session. Stamp Status=
                # rejected so url-gate skips re-checking the URL but
                # keep the row in Pending for Claude/OR to review.
                #
                # 2-reviewer threshold safety net: if the SAME row gets
                # rejected by 2 different reviewers without ever being
                # finalised by Claude/OR (e.g. Gemini twice in a row,
                # claude-check workflow broken), the counter trips and
                # the row is archived. Belt-and-suspenders for the case
                # where the Claude/OR step is failing silently.
                should_delete, _ = mark_rejected_with_counter(clean, reason)
                if should_delete:
                    _archive(clean)
                    continue
                kept_in_pending.append(clean)
                continue

        # ── Date-consistency gate (audit 2026-05-06: defense-in-depth) ──
        # Last-line defense against date-extractor fallback bugs. If
        # Notes mentions a year far older than the Date field, the
        # extractor probably stamped today's date on an archived page.
        # Honors archive_immediately like rejected_flags above —
        # second reviewer archives, first reviewer parks in Pending.
        date_problem = _check_date_consistency(clean)
        if date_problem:
            if archive_immediately:
                mark_rejected_with_counter(clean, date_problem)
                if not clean.get("RejectedBy"):
                    clean["RejectedBy"] = "date-consistency-gate"
                _archive(clean)
                continue
            should_delete, _ = mark_rejected_with_counter(clean, date_problem)
            if should_delete:
                _archive(clean)
                continue
            kept_in_pending.append(clean)
            continue

        # ── Re-promotion guard (audit 2026-08-02) ───────────────────────
        # A URL already recorded in Weekly_Rejected does not get a second
        # verdict from a different reviewer. See load_rejected_urls() above
        # for the trace that made this necessary.
        _u_now = _normalize_url_for_dedup(str(clean.get("URL", "") or ""))

        # ── EXCEPTION (audit 2026-09-27): A REPAIRED DEFECT IS NOT A
        #    SECOND VERDICT. ───────────────────────────────────────────────
        # The guard above is right about reviewers disagreeing, and wrong
        # about one case: a row archived for a REPAIRABLE data defect, whose
        # defect has since been repaired.
        #
        # Measured today: 14 rows sit in Weekly_Rejected with the reason
        # "Confirmer: row was at pending_gap_v2 (not reviewed by reviewer 2)
        # and Pathogen is empty". Every one of those hazards was written in
        # the row's own Reason field the whole time — "présence identifiée
        # d'ochratoxine a", "Presence of Salmonella", "elevated levels of
        # lead". pipeline/enrich_pending_offline.py copies the hazard the
        # notice already states into the field the gate requires, and then
        # ELEVEN real recalls — Ochratoxin A, Lead, Salmonella x4, Listeria,
        # two foreign-material and two seal-integrity rows — were refused
        # re-entry by this guard, because the archive remembers a defect that
        # no longer exists. Archived for a missing field; barred for ever
        # once the field is supplied. That is a dead end, not a policy.
        #
        # This is the third guard today with the same shape: the shrink guard
        # read a URL repair as a deleted row, and _url_guard refused a
        # reviewer's reject that was right about the URL. A correct rule plus
        # a repaired row equals a permanent loss unless the rule is told what
        # a repair looks like.
        #
        # The exception is deliberately narrow, and all three conditions must
        # hold:
        #   1. the archived reason names a defect from REPAIRABLE_DEFECTS
        #      below — a MISSING or MALFORMED FIELD, never a scope, content,
        #      duplicate or authority judgement;
        #   2. the row now passes the FULL publish gate, so the repair is
        #      demonstrated rather than asserted;
        #   3. the re-entry is stamped into Notes naming the old reason, so
        #      the round trip is readable from the sheet.
        # A row rejected as out of scope, not a food product, a duplicate or
        # lacking an authority URL is still barred for ever.
        _repromote_ok = False
        _repromote_kind = "defect"      # "defect" | "refusal" — see below
        if _u_now and _u_now in previously_rejected:
            _prior_reason = str(previously_rejected[_u_now] or "")
            REPAIRABLE_DEFECTS = (
                "pathogen is empty",
                "company is empty",
                "reason is empty",
                # ── 2026-12-21. THE REST OF THE "<FIELD> IS EMPTY" FAMILY. ─
                # Seventh instance of the 2026-10-05 Mattilsynet shape, and
                # the second time this exact lesson has been learned — the
                # first time it was learned on the OTHER list.
                #
                # Publish-gate rule 4 emits its message from ONE f-string,
                #     for field in ("Company", "Product", "Class", "Date",
                #                   "Source", "URL"):
                #         problems.append(f"{field} is empty")  <- ONE f-string
                # so it writes six verdicts, of which this tuple listed one.
                #
                # Keep no line of this comment ending in a closing bracket:
                # tests/test_a_region_is_a_bucket_not_a_distribution_area
                # reads this tuple as the source text up to the first ")\n"
                # and would stop here instead of at the tuple's own close.
                # promote_gate_passing hit the same wall on 2026-09-30 — an
                # FSAI Wrights of Marino row archived for "Date is empty"
                # matched nothing in SUPERSEDE_IF — and fixed it there by
                # replacing the subset with a regex over the gate's own field
                # list (_FIELD_EMPTY). That fix never reached this tuple, the
                # half that decides whether the row comes back AT ALL, so the
                # two lists have disagreed ever since.
                #
                # THE ROW THAT FOUND IT: FDA, organicgirl Baby Spring Mix
                # 16 oz, potential Listeria monocytogenes, announced and
                # published 2026-12-19, on the FDA's own per-recall URL —
                # the only in-scope recall of this sweep's window the
                # register did not hold. The confirmer archived it as "row
                # was at pending_gap_v2 (not reviewed by reviewer 2) and Date
                # is empty"; this morning's pass read the FDA notice and
                # filled the Date; the row then passed the FULL publish gate
                # and was refused anyway, with "already in Weekly_Rejected".
                #
                # tests/test_every_field_defect_is_repairable.py could not
                # catch it: it reads the gate's messages as LITERALS off the
                # source, and these six are an f-string over a loop
                # variable. test_morning_fix_2026_12_21 pins the family by
                # building a row that trips each one.
                #
                # The field list mirrors promote_gate_passing._FIELD_EMPTY
                # exactly, so the two lists now move together. Condition 2 —
                # the full publish gate must pass on the repaired row — is
                # unchanged, so a row still missing one of these fields stays
                # refused by the gate itself; a row with no URL can never
                # pass it at all.
                "brand is empty",
                "product is empty",
                "class is empty",
                "date is empty",
                "source is empty",
                "url is empty",
                "product is a fragment",
                "reason is only a reference number",
                "llm-extraction-failed",
                # 2026-09-30. Both are field defects, not verdicts:
                #  * the confirmer's "Company and Brand are the same long
                #    headline string" — CFIA R.J. King lobster (Staph aureus),
                #    archived on a parsing defect, not on the recall;
                #  * the gap-finder classifier's "No matching hazard
                #    category" — it could not NAME a hazard, which is a
                #    missing field. The Ambrosini Salmonella row was archived
                #    that way because its fields held a Gcore challenge page
                #    (pipeline/_bot_wall.py). An out-of-scope verdict reads
                #    "out of scope"/"allergen"/..., never this string.
                # Condition 2 (the full publish gate) still has to pass.
                "company and brand are the same",
                "no matching hazard category",
                # 2026-10-10. The confirmer's "Product looks like a headline"
                # is a judgement on the FIELD's shape, never on the recall:
                # FSA-PRIN-48-2026 (Greencore, Salmonella, Tier 1) was
                # archived on it twice for a five-product "; " list, which
                # recall_review_agent no longer calls a headline. Condition
                # 2 (the full publish gate) still has to pass.
                "product looks like a headline",
                # ── 2026-11-18. THE LIST HAD DRIFTED FROM THE GATE. ──────
                # This tuple is a hand-kept subset of the FIELD-SHAPE
                # defects pipeline/_publish_gate.py can emit, and the gate
                # has grown several it never learned. Measured on this
                # morning's workbook, the archives carry these publish-gate
                # verdicts, none of which matched anything above:
                #
                #   7x  "Company holds the notice headline, not a company
                #        name (…) — the scraper wrote a page title in"
                #   6x  "… the scraper wrote page debris into a name field"
                #   3x  "Company '…' contains no letter — a firm name is
                #        not a number"
                #   3x  "Brand '…' contains no letter …"
                #   2x  "Product is the publisher's fallback text, and it
                #        names nothing a subscriber could avoid"
                #   1x  "Product '…' carries the authority's own name
                #        ('fødevarestyrelsen') — the page <title> or its
                #        site-name suffix was parsed as the product"
                #
                # Every one of them is a judgement on the SHAPE OF A FIELD,
                # never on the recall — the same category as "company and
                # brand are the same" and "product looks like a headline",
                # which are already here.
                #
                # THE ROW THAT FOUND IT: Fødevarestyrelsen (DK) 13.11.2026,
                # Lidl Danmark / Eridanous Chicken gyros 330 g, Salmonella,
                # TIER 1, on the regulator's own per-recall URL. The scraper
                # had put the page <title> in Product and the Danish
                # headline in Company AND Brand; the gate archived it on the
                # Product defect on 2026-11-14; the morning fix pass of
                # 2026-11-18 read the Fødevarestyrelsen page and repaired
                # all three fields; the row then passed the FULL publish
                # gate — and this guard refused it anyway, because the one
                # defect the archive row happens to name was the one phrase
                # missing from this tuple. Third instance of the 2026-10-05
                # Mattilsynet shape: a verified recall blocked FOR EVER by a
                # reader that does not know what the writers write.
                #
                # Condition 2 — the full publish gate must pass on the
                # repaired row — is unchanged, so widening this list cannot
                # publish anything the gate still refuses.
                # tests/test_every_field_defect_is_repairable.py pins the
                # tuple against the gate's own messages so it cannot drift
                # again.
                "carries the authority's own name",
                "holds the notice headline",
                "wrote page debris into a name field",
                "contains no letter",
                "ends in a truncation ellipsis",
                "fallback text, and it names nothing",
                "contains no letter or digit",
                # ── 2026-11-19. THE ENUM VERDICT. ────────────────────────
                # The gate's one controlled-vocabulary message, "Region
                # 'Quebec' is not one of ['Africa', 'Asia', ...]", is a
                # judgement on a field's SHAPE in the purest sense: the
                # row's own Country already determines the right value and
                # apply_label_aliases now writes it. It was the only
                # publish-gate FIELD verdict in this workbook that nothing
                # above matched, so the row it archived — CFIA 2026-11-12,
                # Archibald Inc. beer, pieces of metal, on the CFIA's own
                # per-recall URL — could never be re-promoted after repair.
                # Fourth instance of the 2026-10-05 Mattilsynet shape.
                #
                # "is not one of" is the gate's exact wording and the gate
                # emits it for Region and nothing else, so the phrase cannot
                # swallow a scope verdict. Condition 2 — the full publish
                # gate must pass on the repaired row — is unchanged.
                "is not one of",
                # ── 2026-11-22. THE PUBLISHER IN THE NAME FIELD. ────────
                # Fifth instance of the 2026-10-05 Mattilsynet shape. The
                # gate's verdict "Company 'lebensmittelwarnung.de' is the
                # website that published this notice, not the recalling
                # firm" is a judgement on a FIELD's shape in the same
                # sense as "holds the notice headline" directly above: the
                # scraper put the publisher's host where the firm belongs,
                # and the firm is on the notice. Two BVL rows carry it in
                # this workbook and neither could be re-promoted after
                # repair; tests/test_every_field_defect_is_repairable
                # went red on exactly those two.
                #
                # The phrase is the gate's own wording and the gate emits
                # it only for Company and Brand, so it cannot swallow a
                # scope verdict. Condition 2 — the full publish gate must
                # pass on the repaired row — is unchanged.
                "is the website that published this notice",
                # ── 2026-11-29. THE ALERT-REACHABILITY VERDICT. ──────────
                # Sixth instance of the 2026-10-05 Mattilsynet shape. The
                # gate's verdict "Pathogen 'Not specified' matches no word
                # any subscriber alert offers — a published hazard no alert
                # can reach is invisible to every subscriber" is a judgement
                # on a FIELD's shape in the same sense as "contains no
                # letter": the hazard is named on the regulator's notice and
                # the row simply does not carry it yet. Repairing the
                # Pathogen — or adding the term to tools/alert_vocab.py, the
                # two remedies the verdict itself names — makes the row
                # publishable, which is the definition this tuple uses.
                #
                # It was the only publish-gate FIELD verdict in this
                # workbook that nothing above matched, so the row it
                # archived — EFET (GR) 2026-11-25, Hamburger, on EFET's own
                # per-recall URL — could never be re-promoted after repair.
                # tests/test_every_field_defect_is_repairable went red on
                # exactly that row this morning.
                #
                # The gate emits this phrase for Pathogen and nothing else
                # (pipeline/_publish_gate.py, _alert_reachability_blockers),
                # so it cannot swallow a scope verdict. Condition 2 — the
                # full publish gate must pass on the repaired row — is
                # unchanged, so a row whose hazard is still unreachable
                # stays refused.
                "matches no word any subscriber alert offers",
            )
            _low = _prior_reason.lower()
            if any(d in _low for d in REPAIRABLE_DEFECTS):
                try:
                    from pipeline._publish_gate import publish_blockers
                    if not publish_blockers(clean):
                        _repromote_ok = True
                except Exception:                       # pragma: no cover
                    _repromote_ok = False               # fail closed

            # ── SECOND EXCEPTION (2026-09-30): A REACHABILITY REFUSAL IS
            #    NOT A VERDICT EITHER. ──────────────────────────────────────
            # The exception above is about a MISSING FIELD that has since
            # been supplied. This one is about an archived reason that was
            # never a judgement on the recall at all: "No official recall
            # page found", "URL not found and no official page found" — a
            # datacentre IP failing to fetch a page whose URL is already on
            # the regulator's own domain.
            #
            # pipeline/_url_guard.reject_refusal has said so since
            # 2026-09-21, and it has been right every time it fired. It was
            # wired into reviewer 1 (2026-09-21) and reviewer 2 (2026-09-26)
            # so neither reviewer can CREATE such a rejection any more. It
            # was never wired in HERE, so every such rejection already in
            # the archive is still a permanent bar, and the recall can never
            # come back no matter what is later proved about it.
            #
            # Measured on the 2026-09-30 workbook: 19 archive rows carry a
            # not-found refusal while holding an authority URL. Two of them
            # are the FSAI rows this morning's pass enriched from FSAI's own
            # pages, and recall_review_agent.py's own comment at the
            # reachability guard already names one of them as a known
            # wrongful rejection:
            #   * Kilbride Classic Cuisine Roast Chicken & Gravy Dinner —
            #     Listeria monocytogenes, Tier 1, FSAI alert 2026.58,
            #     18 Sep 2026, archived "URL agent: No official regulator
            #     page found for this recall"
            #   * Dunnes Stores Potato Waffles — MOAH, FSAI alert 2026.59,
            #     18 Sep 2026, archived "URL agent: No official recall page
            #     found"
            # Both notices exist and were read on 2026-09-30. A Tier 1
            # Listeria recall sat barred for twelve days on a fetch failure.
            #
            # As narrow as the first exception, and for the same reasons.
            # All three conditions must hold:
            #   1. reject_refusal() says the archived reason is a not-found
            #      claim AND the row's URL is on a regulator's own domain —
            #      it checks both, and returns "" for any content verdict
            #      (out of scope, allergen, duplicate, non-food, pet food),
            #      so none of those is ever unbarred here;
            #   2. the row passes the FULL publish gate now, so re-entry is
            #      demonstrated and not asserted;
            #   3. it is stamped into Notes naming the old reason.
            if not _repromote_ok:
                try:
                    from pipeline._url_guard import reject_refusal as _rr
                    from pipeline._publish_gate import publish_blockers
                    if _rr(clean, _prior_reason) and not publish_blockers(clean):
                        _repromote_ok = True
                        _repromote_kind = "refusal"
                except Exception:                       # pragma: no cover
                    _repromote_ok = False               # fail closed

            # ── THIRD EXCEPTION (2026-09-30): A REVERSED POLICY IS NOT A
            #    VERDICT ANY MORE. ─────────────────────────────────────────
            # _POLICY_REVERSALS records scope lines the operator has moved
            # (mould 09-07, uninspected product 09-25, import violations
            # 09-30), and _reversal_excuses() already lets such a row back
            # into PENDING. This guard never asked it, so the row reached
            # Pending and was then refused at promotion — FSIS Sempio,
            # archived 2026-09-29 as "out_of_scope_import_reinspection" and
            # ruled in scope the next day. Same three conditions: the
            # archived reason names a reversed subject and predates the
            # reversal, the row passes the FULL publish gate now, and the
            # re-entry is stamped into Notes.
            if not _repromote_ok:
                try:
                    from pipeline._publish_gate import publish_blockers
                    if _reversal_excuses(_prior_reason) and not publish_blockers(clean):
                        _repromote_ok = True
                        _repromote_kind = "reversal"
                except Exception:                       # pragma: no cover
                    _repromote_ok = False               # fail closed

            # ── FOURTH EXCEPTION (2026-10-11): AN EXPLICITLY SUPERSEDED
            #    ARCHIVE ROW IS NOT A VERDICT ANY MORE. ────────────────────
            # "[SUPERSEDED <date> — …]" is already how this repo retires an
            # archive row whose verdict was wrong (four morning passes have
            # written it; test_a_recall_is_not_both_published_and_rejected
            # accepts it as saying which copy wins). _is_terminal_rejection
            # now reads it, which lets such a row back into Pending — and
            # this guard, like the reversal case above, never asked, so the
            # row reached Pending and was refused here instead.
            #
            # BAMA's kale recall (Mattilsynet, 2026-10-05, pesticide
            # residues above the limit) is the row: archived as "allergen:
            # Undeclared allergen — out of scope" because the classifier had
            # no Norwegian word for a plant-protection agent. Same three
            # conditions as every exception above — the archived reason is
            # explicitly superseded, the row passes the FULL publish gate
            # now, and the re-entry is stamped into Notes.
            if not _repromote_ok:
                try:
                    from pipeline._publish_gate import publish_blockers
                    if (_carries_superseded_marker(_prior_reason)
                            and not publish_blockers(clean)):
                        _repromote_ok = True
                        _repromote_kind = "superseded"
                except Exception:                       # pragma: no cover
                    _repromote_ok = False               # fail closed

            # ── DUPLICATE-VERDICT VETO (2026-11-08) ─────────────────────────
            # None of the exceptions above may re-open a URL that an
            # operator or outbreak check removed as a DUPLICATE of a row
            # already published at another URL. A duplicate verdict is
            # about the register, not about this page, so no field repair,
            # reachability reading, policy reversal or SUPERSEDED marker on
            # an older archive row answers it.
            #
            # THE ROW THAT FOUND IT. FDA's outbreak-investigation page for
            # the Sierra Nevada Graziers E. coli O26:H11 outbreak was
            # removed 2026-10-04 as "duplicate_of_published_recall" (the
            # firm's own FDA recall notice is published, Outbreak=1). On
            # 2026-10-28 it was re-promoted by the reachability exception:
            # reject_refusal() matched a stale "Unable to find the official
            # regulator URL" inside the archive row's Notes, which
            # load_rejected_urls folds into the description. It was then
            # counted as a second October outbreak and ranked #2 in the
            # October top-10. FSA-PRIN-47 update-1 came back the same way.
            if _repromote_ok and "duplicate_of_published_recall" in _prior_reason.lower():
                log.warning(
                    "re-promotion VETOED %s — the archive verdict is "
                    "duplicate_of_published_recall",
                    str(clean.get("URL", ""))[:90])
                _repromote_ok = False

            # ── PLAIN "duplicate:" VERDICTS (outbreak check 2026-12-13) ────
            # Morning-fix verdicts read "duplicate: …"; RappelConso 24321 was
            # re-promoted past one on 2026-12-10. Reads the verdict only.
            if _repromote_ok and _repromote_kind not in ("superseded",):
                _verdict_head = _prior_reason.split(" | ", 1)[0].lower()
                if re.search(r":\s*\[?\s*duplicate\b", _verdict_head):
                    log.warning(
                        "re-promotion VETOED %s — the archive verdict is a "
                        "duplicate verdict (%s)",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    _repromote_ok = False

            # ── REMOVAL-REVIEW VETO (2026-12-01) ────────────────────────────
            # The same principle, for the other verdict an operator writes:
            # a dated review that REMOVED the row from Recalls. "Removed
            # from Recalls" is a statement about this page — someone read
            # it and found it unpublishable — so no repairable-field
            # exception answers it either. Only a later review may, and a
            # later review says SUPERSEDED, which is handled above.
            #
            # THE ROW THAT FOUND IT. ANSA (MD)
            # .../atentie-rechemare-de-produs.html-6 was removed from
            # Recalls by review 2026-11-29d because "the cited ANSA notice
            # (27.11.2026) is two screenshot images with no readable text".
            # The Weekly_Rejected row was stamped "[UPHELD review
            # 2026-11-29d — the published copy was removed; this rejection
            # stands]". On 2026-11-30 the CATCH-ALL "repairable defect"
            # exception re-promoted it anyway: _prior_reason quoted the
            # removal note, nothing matched "superseded", and the row
            # passed the publish gate, so the generic branch fired and
            # wrote "[re-promotion allowed 2026-09-27: … that defect is
            # repaired]" over an operator's explicit removal. The morning
            # of 2026-12-01 found the register both publishing and
            # rejecting that URL. Pinned by
            # tests/test_morning_fix_2026_12_01.py.
            if _repromote_ok and _repromote_kind not in ("superseded",):
                _pr = _prior_reason.lower()
                if ("removed from recalls" in _pr
                        or "the published copy was removed" in _pr
                        or "this rejection stands" in _pr):
                    log.warning(
                        "re-promotion VETOED %s — the archive verdict is an "
                        "operator REMOVAL review (%s); only a later review "
                        "marked SUPERSEDED may re-open it",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    _repromote_ok = False

            if _repromote_ok:
                # Each exception tells a different story. The log and the
                # Notes stamp must say WHICH one fired, or the sheet records a
                # repaired field where the truth was an unfetchable page.
                if _repromote_kind == "superseded":
                    log.warning(
                        "re-promotion ALLOWED %s — the archive row is "
                        "explicitly SUPERSEDED (%s); the row passes the full "
                        "publish gate",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    clean["Notes"] = (
                        str(clean.get("Notes") or "").strip()
                        + f" [re-promotion allowed 2026-10-11: the archive row "
                          f"carrying {_prior_reason[:160]!r} is explicitly "
                          f"marked SUPERSEDED, and the row passes every "
                          f"publish-gate rule]"
                    ).strip()
                elif _repromote_kind == "reversal":
                    log.warning(
                        "re-promotion ALLOWED %s — archived under a scope line "
                        "the operator has since reversed (%s); the row passes "
                        "the full publish gate",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    clean["Notes"] = (
                        str(clean.get("Notes") or "").strip()
                        + f" [re-promotion allowed: was archived as "
                          f"{_prior_reason[:160]!r}, under a scope line the "
                          f"operator has since reversed (_POLICY_REVERSALS). "
                          f"The row now passes every publish-gate rule]"
                    ).strip()
                elif _repromote_kind == "refusal":
                    log.warning(
                        "re-promotion ALLOWED %s — archived on a REACHABILITY "
                        "refusal (%s) while holding a URL on the regulator's "
                        "own domain; the row passes the full publish gate",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    clean["Notes"] = (
                        str(clean.get("Notes") or "").strip()
                        + f" [re-promotion allowed 2026-09-30: was archived as "
                          f"{_prior_reason[:160]!r}, which _url_guard reads as a "
                          f"statement about REACHABILITY and not about whether "
                          f"the notice exists — the URL is on the regulator's "
                          f"own domain. The row now passes every publish-gate "
                          f"rule]"
                    ).strip()
                else:
                    log.warning(
                        "re-promotion ALLOWED %s — archived for a repairable "
                        "defect (%s) which is now repaired and the row passes "
                        "the full publish gate",
                        str(clean.get("URL", ""))[:90], _prior_reason[:90])
                    clean["Notes"] = (
                        str(clean.get("Notes") or "").strip()
                        + f" [re-promotion allowed 2026-09-27: was archived as "
                          f"{_prior_reason[:160]!r}; that defect is repaired and "
                          f"the row now passes every publish-gate rule]"
                    ).strip()

        if _u_now and _u_now in previously_rejected and not _repromote_ok:
            _prior = previously_rejected[_u_now]
            # NAME THE SHEET THE VERDICT IS ACTUALLY IN (2026-10-12). Both
            # of these read "Weekly_Rejected" unconditionally while the guard
            # loads Rejected as well, so an operator chasing a blocked row
            # was sent to a sheet that does not contain it — see
            # _REJECTED_URL_SHEET for the live row that showed it.
            _sheet = rejected_sheet_for(_u_now)
            log.warning("re-promotion BLOCKED %s — already in %s (%s)",
                        str(clean.get("URL", ""))[:90], _sheet, _prior[:120])
            clean["Notes"] = (
                str(clean.get("Notes") or "").strip()
                + f" [re-promotion blocked 2026-08-02: this URL is already in "
                  f"{_sheet} — {_prior[:200]}]"
            ).strip()
            if not clean.get("RejectedBy"):
                clean["RejectedBy"] = "repromotion-guard"
            _archive(clean)
            continue

        # Approved row: dedup against existing Recalls on BOTH axes —
        # content/dedup key AND normalized URL. See approved_url_norms above
        # for why one axis alone is not enough (FSAI, audit 2026-07-26).
        k = _dedup_key(clean)
        u = _normalize_url_for_dedup(str(clean.get("URL", "") or ""))
        raw_u = str(clean.get("URL", "") or "").strip()
        if (k in approved_keys or (u and u in approved_url_norms)
                or _is_same_host_content_dup(raw_u, clean)):
            # Already published — drop silently from Pending
            continue
        approved_keys.add(k)
        if u:
            approved_url_norms.add(u)
        if raw_u:
            _ck_new = _identity_content_key(clean)
            if _ck_new:
                approved_content_by_host.setdefault(
                    _host_of(raw_u), set()).add(_ck_new)
                if not _identity_has_stable_id(raw_u):
                    approved_noid_content_by_host.setdefault(
                        _host_of(raw_u), set()).add(_ck_new)

        # Strip pending-only tracking columns before inserting into Recalls.
        # Fill RECALLS_SCHEMA, including the internal tracking columns:
        #   DateAdded   = today (when row first promoted to Recalls)
        #   LastUpdated = today (initial insert counts as an update)
        #   LastChecked = "" (no URL re-validation has happened yet —
        #                     url_guardian/url_gate will fill this later)
        #   report_week = stamp from row Date (sticky — see compute_report_week)
        from datetime import date as _today_fn
        _today = _today_fn.today().isoformat()
        approved_row = {col: clean.get(col, "" if col not in ("Tier", "Outbreak") else 0)
                        for col in SCHEMA}

        # ── Deterministic publish gate (audit 2026-08-01) ────────────────
        # Runs BEFORE any language-model reviewer and needs neither tokens nor
        # network, so it keeps working when the Gemini quota is exhausted, when
        # the API is down, and when a regulator refuses a TLS handshake. It
        # exists because a 2024 South African recall was published as
        # 2026-07-27 and emailed to subscribers while carrying six defects that
        # no model was needed to see, and because a passenger car, a bath toy,
        # lamp oil, a plastic soup ladle and a sports bottle were all sitting in
        # a pathogen database. See pipeline/_publish_gate.py.
        try:
            from pipeline._publish_gate import publish_blockers  # noqa: WPS433
            _blockers = publish_blockers(clean)
            if _blockers:
                log.warning("publish gate BLOCKED %s: %s",
                            str(clean.get("URL", "<no-url>"))[:90],
                            "; ".join(_blockers))
                clean["Notes"] = (
                    str(clean.get("Notes") or "").strip()
                    + " [publish-gate 2026-08-01: " + "; ".join(_blockers) + "]"
                ).strip()
                _archive(clean)
                continue
        except ImportError:
            pass  # gate module absent — fall through to the old behaviour

        # ── Class language normalisation (audit 2026-05-12) ──────────────
        # Recall.__post_init__() runs _normalize_class_language() at
        # scraper time, but rows that enter Pending via gap-finders or
        # URL-gate enrichment paths bypass that constructor entirely —
        # they're built as plain dicts and travel through validate_pending_row
        # / claude_check / promote_approved without ever being instantiated
        # as a Recall dataclass. Consequence: French/Italian/Spanish/Portuguese/
        # German Class strings ("volontaire (sans arrêté préfectoral)",
        # "richiamo volontario", "rückruf", etc.) leaked all the way into
        # the public Recalls sheet, breaking the English-only convention
        # operators rely on for weekly-report rendering and the language
        # convention "only Company/Brand may stay in source language".
        # Normalising here — at the LAST gate before write — guarantees
        # every Class value in Recalls is the canonical English short form
        # ("Voluntary", "Mandatory", "Recall", "Alert", "Class I", etc.)
        # regardless of which scraper or gap-finder path admitted the row.
        # Local import avoids the merge_master ↔ scrapers cycle.
        try:
            from scrapers._models import _normalize_class_language  # noqa: WPS433
            approved_row["Class"] = _normalize_class_language(
                approved_row.get("Class") or "")
        except Exception as exc:
            # Never let normalisation crash promotion — log and fall through
            # with the original value. Worst case: an un-normalised Class
            # leaks (same as the pre-2026-05-12 behaviour).
            log.warning("Class normalisation skipped for %s: %s: %s",
                        approved_row.get("URL", "<no-url>"),
                        type(exc).__name__, str(exc)[:80])

        # ── Always-Tier-1 enforcement (added 2026-07-14) ────────────────
        # Operator rule: Listeria, Salmonella, E. coli/STEC, C. botulinum,
        # cereulide, Cronobacter, Hepatitis A are ALWAYS Tier 1 — no matter
        # what the source Class or an AI reviewer assigned. Rows were leaking
        # in at Tier 2/3 (RappelConso "voluntary" Listeria recalls tiered
        # from Class; Salmonella at Tier 2). This is the LAST gate before the
        # row is written to Recalls, so enforcing here catches every path
        # (scraper, gap-finder, URL-gate, AI enrichment) in one place.
        try:
            from pipeline._pathogen_scope import enforce_tier1 as _enforce_tier1
            _enforce_tier1(approved_row)
        except Exception as exc:  # never let this crash promotion
            log.warning("Tier-1 enforcement skipped for %s: %s: %s",
                        approved_row.get("URL", "<no-url>"),
                        type(exc).__name__, str(exc)[:80])

        approved_row["DateAdded"] = _today
        approved_row["LastUpdated"] = _today
        approved_row["LastChecked"] = ""
        approved_row["report_week"] = compute_report_week(approved_row.get("Date", ""))

        # ── Analytical schema, filled at promote time (audit 2026-08-28) ──
        # RECALLS_SCHEMA carries fourteen analytical columns, but
        # `approved_row` above is built from SCHEMA alone, so a newly
        # promoted row reached the Recalls sheet with all fourteen blank.
        # Nothing else filled them: pipeline/enrich_schema.py was written,
        # tested and registered, and then not invoked by any workflow. The
        # 1,532 rows enriched by hand on 2026-08-28 would therefore have
        # been the last enriched rows in the register — the corpus would
        # have kept growing while the statistical schema stopped.
        #
        # enrich_schema.derive() is pure: no network, no workbook, no model
        # call. It reads Reason/Notes/Class/Product/Pathogen off the row and
        # returns the RASFF taxonomy fields plus the four product axes. It
        # is cheap enough to run per row at promote time, which is the only
        # place guaranteed to see every row exactly once.
        #
        # The daily sweep (.github/workflows/enrich-schema.yml) is still
        # needed and does NOT duplicate this: it re-derives rows whose text
        # was edited after promotion by the url-gate, the review agents or
        # an operator. It skips any row whose EnrichedBy reads "human".
        try:
            from pipeline.enrich_schema import derive as _derive_schema
            _values, _tier = _derive_schema(approved_row)
            approved_row.update(_values)
            approved_row["EnrichedBy"] = "enrich-schema/1"
            approved_row["EnrichedAt"] = _today
            approved_row["EnrichmentTier"] = _tier
        except Exception as exc:  # never let enrichment block a promotion
            log.warning("Schema enrichment skipped for %s: %s: %s",
                        approved_row.get("URL", "<no-url>"),
                        type(exc).__name__, str(exc)[:80])
            for _col in _ENRICHMENT_COLUMNS:
                approved_row.setdefault(_col, "")

        new_approved.append(approved_row)

    rejected_kept = sum(1 for r in kept_in_pending if r.get("Status") == STATUS_REJECTED)
    log.info("Promotion: %d approved -> Recalls, %d kept in Pending (%d rejected, "
             "%d archived to Weekly_Rejected)",
             len(new_approved), len(kept_in_pending), rejected_kept,
             len(archived_rejected))
    return new_approved, kept_in_pending, archived_rejected


# ---------------------------------------------------------------------------
# Sort / Save
# ---------------------------------------------------------------------------
def sort_rows(rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Sort newest first by Date string (YYYY-MM-DD sorts lexically).

    Defensive: rows can land here with Date as a datetime/date object when
    a cell in the xlsx was manually edited and Excel auto-typed it as a
    date. Coerce every key to a YYYY-MM-DD string before comparing so the
    sort never crashes on mixed types.
    """
    def _key(r: Dict[str, Any]) -> str:
        d = r.get("Date")
        if d is None or d == "":
            return ""
        # datetime / date object → ISO string
        if hasattr(d, "strftime"):
            try:
                return d.strftime("%Y-%m-%d")
            except (TypeError, ValueError):
                return ""
        # Anything else → string (truncate to first 10 chars to drop time)
        return str(d)[:10]
    return sorted(rows, key=_key, reverse=True)


# ─── Transcription-artifact normalisation (audit 2026-07-30) ────────────────
# RappelConso's API emits U+00A4 (¤) where its source text had a LINE BREAK:
# as a list-item separator ("marque auchan le charcutier :¤salade museau boeuf
# 250g, ¤salade de museau…"), as a boundary between two run-together items
# ("saucisson sec pur porc 1 kg¤salade de museau 250g"), and as a stray
# trailing character ("Suspicion de contamination bactériologique
# (Listeria)¤"). 34 published rows carried it into Product, Reason and Notes,
# where it renders as a currency sign in the weekly reports and the daily
# briefs.
#
# The codebase already knew the character was an artifact —
# pipeline/_gap_finder_guards.py:161 uses it as a REJECT signal
# (`_ARTIFACT_RE = re.compile(r"[\u00A4\u00D7\uFFFD]")`) — but nothing ever
# stripped it from rows that arrived through the normal scraper path.
#
# Normalised HERE rather than in the RappelConso scraper for the same reason
# the Class guard lives here: rows are updated in place after promotion by
# url-gate and the enrichment passes, so a scraper-side clean can be undone.
# This is the one gate every published row passes through.
_TEXT_ARTIFACT = "\u00a4"


def _strip_text_artifacts(value: Any) -> Any:
    """Replace RappelConso's U+00A4 line-break artifact with real punctuation.

    Leaves any value without the character untouched (identity), so this is
    safe to run over every cell on every write.
    """
    if not isinstance(value, str) or _TEXT_ARTIFACT not in value:
        return value
    t = re.sub(r"\s*\u00a4\s*$", "", value)          # trailing -> drop
    t = re.sub(r"([,:;])\s*\u00a4\s*", r"\1 ", t)     # already punctuated
    t = re.sub(r"\s*\u00a4\s*", "; ", t)             # otherwise a boundary
    return re.sub(r"\s{2,}", " ", t).strip()


# ─────────────────────────────────────────────────────────────────────────────
# LABEL CANONICALISATION — MODULE LEVEL SINCE 2026-10-04
# ─────────────────────────────────────────────────────────────────────────────
#
# These two maps lived inside _write_sheet, which is described everywhere in
# this repo as "the writer choke point". It is not the only writer.
# pipeline/promote_gate_passing.py — the offline promoter that runs every day
# at 15:27 and publishes most of what reaches the register — writes with
#
#     R.append([r.get(h) for h in rh]); wb.save(...)
#
# so NONE of the guards in _write_sheet have ever run on the rows it
# publishes. That surfaced on 2026-10-04 as a Source label: the Italian gap
# finder writes a bare "Salute", the promoter published it verbatim, and
# tests/test_monitored_sources.py broke because the dashboard's registry
# calls that regulator "Ministero della Salute (IT)".
#
# Hoisting the maps lets the promoter canonicalise the rows it appends
# (apply_label_aliases below) without restructuring the central writer.
# THE WIDER BYPASS IS NOT FIXED HERE and is deliberately left visible: the
# Tier-1 guard, the family-label guard, the Class language normaliser, the
# English-output guard and the Date canonicaliser are all still inside
# _write_sheet and all still skipped by that path. Routing the promoter
# through _write_sheet would re-run every guard over all 1,912 rows, which
# is a change worth making on purpose and with its own review, not as a
# side effect of a label fix.
COUNTRY_ALIASES = {
    "usa": "United States", "u.s.a.": "United States", "us": "United States",
    "u.s.": "United States", "united states of america": "United States",
    "uk": "United Kingdom", "u.k.": "United Kingdom",
    "great britain": "United Kingdom", "england": "United Kingdom",
    "holland": "Netherlands", "the netherlands": "Netherlands",
    "czech republic": "Czechia", "turkiye": "Turkey", "türkiye": "Turkey",
    "republic of ireland": "Ireland", "south korea": "Korea, South",
    "russian federation": "Russia",
}

# Source labels carry the jurisdiction suffix so two agencies with the same
# acronym never collide, and so the reports read consistently. 'FSIS' alone
# is ambiguous; 'USDA FSIS' is the established label on all 9 US rows.
SOURCE_ALIASES = {
    "fsis": "USDA FSIS", "usda": "USDA FSIS", "usda-fsis": "USDA FSIS",
    "usda fsis (us)": "USDA FSIS",
    "ncc": "NCC (ZA)", "efet": "EFET (GR)", "aesan": "AESAN (ES)",
    "fsai": "FSAI (IE)", "fsa": "FSA (UK)",
    # ── 2026-10-04. ONE MINISTRY, FIVE SPELLINGS. ───────────────────────
    # The Italian gap finder writes a bare "Salute". This map did not know
    # it, so it reached Recalls verbatim the first time an Italian recall
    # was published from that collector (Franchi Salumi and Salumificio
    # Costantini, both 2026-10-04). pipeline/_source_canon.py, whose
    # docstring already counts three spellings of this one ministry, knew
    # neither the bare "Salute" nor the registry's own label: both returned
    # kind='unknown'.
    #
    # This map and tools/monitored_sources.SOURCES are two hand-written
    # lists that have to agree, and nothing made them.
    # tests/test_a_source_label_is_one_label.py now does.
    "salute": "Ministero della Salute (IT)",
    "salute (it)": "Ministero della Salute (IT)",
    "min. salute (it)": "Ministero della Salute (IT)",
    "ministero della salute": "Ministero della Salute (IT)",
    "ministero salute": "Ministero della Salute (IT)",
    # ── 2026-10-07. THE SIX CONFIGS THE GENERIC RULE CANNOT REACH. ──────
    # `registry_source_label` below was added on 2026-10-04 so the ~40 fleet
    # configs that write a bare short name would not each need an entry
    # here: a bare "X" becomes the registry label "X (CC)" when exactly one
    # such label exists for the row's Country. Measured today across all 46
    # configs in pipeline/gap_finder/countries/, it resolves 39 of them.
    #
    # SEVEN DID NOT RESOLVE, and six of those are not a spelling the rule
    # can derive — the regulator's registry label is a DIFFERENT NAME, so
    # "X (CC)" does not exist:
    #
    #     config              authority_short   registry label
    #     hu.py               NÉBIH             NKFH (HU)
    #     be.py               FAVV-AFSCA        AFSCA (BE)
    #     ee.py               PTA               VTA (EE)
    #     hr.py               HAPIH             HAH (HR)
    #     gh.py               FDA Ghana         FDA (GH)
    #     ph.py               FDA PH            FDA (PH)
    #
    # HUNGARY IS NOT HYPOTHETICAL. The seventh (kr.py) is fixed in
    # `registry_source_label` itself. Hungary reached **Recalls** this
    # morning: the SZEGA Camembert Kft. STEC recall of 2026-10-06
    # (nkfh.gov.hu/hirek/termekvisszahivas-camembert-bertrand-cremier-...)
    # published with Source "NÉBIH", and
    # test_monitored_sources::test_every_published_source_is_counted went
    # red asking for "NÉBIH" to be ADDED to the registry — which would have
    # been the wrong repair: NÉBIH was merged into NKFH, hu.py's own
    # docstring records the 2026-09-30 switch to nkfh.gov.hu, and the row's
    # URL is on that host. The registry is right; the writer had no alias.
    #
    # This is the third recurrence in five days of one defect — Italy
    # 2026-10-04 ("Salute"), Czechia 2026-10-03 ("SZPI", which the generic
    # rule now covers), Hungary 2026-10-07 — and each time it was found by
    # a row that had already published. The six below close the remaining
    # configs, and tests/test_every_collector_label_is_a_registry_label.py
    # derives the claim from the configs themselves, so config number 47
    # cannot be added without one.
    "nébih": "NKFH (HU)", "nebih": "NKFH (HU)",
    "favv-afsca": "AFSCA (BE)", "favv afsca": "AFSCA (BE)",
    "pta": "VTA (EE)",
    "hapih": "HAH (HR)",
    "fda ghana": "FDA (GH)",
    "fda ph": "FDA (PH)",
    # 2026-10-11: countries/ca.py writes "MAPAQ"; the registry label is
    # "MAPAQ QC" (no parentheses), so the generic "X (CC)" rule cannot reach it.
    "mapaq": "MAPAQ QC",
    # ── 2026-10-27. NEW ZEALAND. THE FOURTH RECURRENCE. ─────────────────
    # The three Tavily/domain tables wrote the label "MPI NZ" — a country
    # token with no parentheses, which is neither the registry label
    # "MPI (NZ)" nor a bare authority name. So BOTH repairs missed it:
    # `registry_source_label` indexes the registry short name "mpi" and
    # "MPI NZ" is not "MPI", and this map had no entry. Two rows reached
    # Recalls on 2026-10-24 labelled "MPI NZ", and because the label was
    # unknown to pipeline/_source_canon it was also unknown to
    # verify_urls.HOST_FOR_CANONICAL_SOURCE — so nothing checked that
    # either row cited mpi.govt.nz, which is the whole point of that map.
    # The three collector tables now write "MPI (NZ)" directly; this entry
    # catches anything already queued under the old label, and
    # tests/test_every_collector_table_label_is_a_registry_label.py derives
    # the claim from the tables themselves so table entry N+1 cannot
    # reintroduce it.
    "mpi nz": "MPI (NZ)",
}


_REGISTRY_BY_SHORT = None


def registry_source_label(raw: str, country: str) -> str:
    """The monitored-source label for a BARE gap-finder authority name, or "".

    2026-10-04: the Czech gap finder writes Source "SZPI"; the registry
    (tools/monitored_sources.SOURCES) calls that regulator "SZPI (CZ)". The
    first Czech recall published from that collector (MASO WEST, Listeria,
    2026-10-03) reached Recalls as "SZPI" and failed
    test_every_published_source_is_counted — the same defect as the bare
    "Salute" above, one country later. Thirty-odd gap finders write a bare
    short name, so rather than list them one by one: a bare name X maps to
    the registry label "X (CC)" when exactly one such label exists AND its
    country is the row's Country. Anything else is left alone.

    THE COUNTRY KEY IS CANONICALISED TOO (2026-10-07)
    -------------------------------------------------
    The index was keyed on the country string exactly as
    tools/monitored_sources.SOURCES spells it, while the caller passes the
    row's Country — which `apply_label_aliases` has ALREADY rewritten
    through COUNTRY_ALIASES by the time it gets here, because it does
    Country before Source in the same loop. Any regulator whose registry
    country is a COUNTRY_ALIASES *key* was therefore unreachable:

        SOURCES          ("MFDS (KR)", "South Korea", ...)
        COUNTRY_ALIASES  "south korea" -> "Korea, South"
        lookup           ("mfds", "Korea, South")  -> miss

    So kr.py's bare "MFDS" survived canonicalisation even though
    "MFDS (KR)" is in the registry and is exactly the label this rule was
    written to produce. Measured 2026-10-07 over all 46 configs in
    pipeline/gap_finder/countries/: Korea was the ONLY one failing for this
    reason rather than for a genuine rename (the other six are listed in
    SOURCE_ALIASES above), and 18 rows in Rejected already carry Country
    'South Korea'.

    Fixing it at the caller — looking the label up before the Country alias
    runs — would leave the index asymmetric and break again the next time
    two callers apply the maps in a different order. The index is built
    once, so it canonicalises its own country keys once, and then both
    spellings reach the same entry whatever order a caller uses.
    """
    global _REGISTRY_BY_SHORT
    raw, country = str(raw or "").strip(), str(country or "").strip()
    if not raw or not country or raw.endswith(")"):
        return ""
    if _REGISTRY_BY_SHORT is None:
        try:
            from tools.monitored_sources import SOURCES as _S
        except Exception:                                    # noqa: BLE001
            _S = ()
        _REGISTRY_BY_SHORT = {}
        for _label, _country, _dom in _S:
            m = re.match(r"^(.+?) \(([A-Z]{2})\)$", _label)
            if not m:
                continue
            _short = m.group(1).lower()
            _canon = COUNTRY_ALIASES.get(_country.lower(), _country)
            for _c in dict.fromkeys((_country, _canon)):
                _hits = _REGISTRY_BY_SHORT.setdefault((_short, _c), [])
                if _label not in _hits:
                    _hits.append(_label)
    hits = _REGISTRY_BY_SHORT.get((raw.lower(), country), [])
    return hits[0] if len(hits) == 1 else ""


# ─────────────────────────────────────────────────────────────────────────────
# THE EXTRACTOR'S EMPTY-IDENTIFIER TEMPLATE — 2026-10-05
# ─────────────────────────────────────────────────────────────────────────────
#
# pipeline/extractor.py rule 10 tells the model:
#
#     Format: '<hazard description> (Recall ID <the number printed in the
#     article>)'
#
# When the article prints no reference number the model fills the slot with
# a placeholder instead of omitting it, and the register publishes the
# placeholder verbatim to subscribers:
#
#     "…pyrrolizidine alkaloids (toxic plant substances) above the limit.
#      (Recall ID: N/A)"
#
# tools/repair_2026_10_04.py stripped three such rows yesterday as a ONE-OFF
# DATA FIX. Nothing was added to any writer or gate, so the defect simply
# recurred: a Mattilsynet row scraped 2026-10-05T05:14Z arrived in Pending
# carrying "(Recall ID: N/A)" again — and with a COLON, which yesterday's
# one-off regex (`\(Recall ID (N/A|…)\)`) would not even have matched.
#
# Publish-gate rule 2 does not catch it. That rule fires only when the
# ENTIRE Reason is a bare identifier ("Recall ID 842632"); here the hazard
# IS described and the template is trailing noise, so the row passes the
# gate and publishes.
#
# This is the permanent guard, at the writer, matching the colon and bracket
# variants. It removes ONLY the parenthesised/bracketed placeholder — a real
# reference number is never touched, which is the whole point of rule 10.
#
# 2026-10-11 — TWO MORE SPELLINGS, both already PUBLISHED when found.
#
#   "(Recall ID TBA)"   NKFH (HU), 2026-10-06, SZEGA Camembert Kft., STEC
#                       in raw-milk Camembert. The alternation above lists
#                       "tbd" and not "tba", so the row published the
#                       placeholder to subscribers. Added here with the
#                       spelled-out forms the same slot attracts
#                       ("to be advised/announced/confirmed", "pending").
#
#   "(Recall ID 1234567890)"
#                       Ruokavirasto (FI), 2026-10-09, Munax Oy. The model
#                       filled the slot with INVENTED DIGITS instead of a
#                       word, so every word-based alternative missed it and
#                       the row published a reference number that exists
#                       nowhere. A fabricated identifier is worse than an
#                       admitted blank: it looks checkable.
#
# Only an UNMISTAKABLE placeholder digit run is removed — one repeated digit
# ("000000", "11111") or a strict ascending/descending run of four or more
# ("1234567890", "987654321"). No regulator issues those. The guard must
# never touch a real reference, which is the whole point of rule 10, and the
# three KEEPERS in tests/test_empty_identifier_template_never_reaches_data.py
# ("842632", "FSA-PRIN-47-2026", "H-0700-2026") pin that.
# ── THE FLOOR WAS ONE DIGIT TOO HIGH (2026-12-29) ──────────────────────
#
# Both patterns here asked for FOUR digits before the placeholder judge was
# even consulted, so a three-digit dummy run was never tested. Found in
# Pending this morning, on the Ministero della Salute sardine notice of
# 17/12/2026 (Cucina Nostrana Srl Unipersonale, lots 26491-26494), whose
# Reason read:
#
#     "Istamina levels exceeded the regulatory limit (Recall ID 234)"
#
# No "234" appears on the ministry's notice, in its file name or in its
# URL. It is the extractor's own format example filled with an ascending
# run — the same defect as the Ruokavirasto "1234567890" row of 2026-10-09
# and the "(Recall ID AGES-12345)" row of 2026-10-16 — and
# _is_placeholder_digits() would have called it a placeholder on sight,
# because "234" IS an ascending run. Only the \d{4,} floor hid it.
#
# Lowered to three. MEASURED over all five sheets of the 2026-12-29
# workbook: the three-digit floor newly matches exactly ONE row, the one
# above, and nothing else; the three keepers pinned in
# tests/test_empty_identifier_template_never_reaches_data.py are untouched
# ("842632" is not an ascending, descending or repeated run, and
# "FSA-PRIN-47-2026" and "H-0700-2026" are not <prefix><digit-run> at all).
# Two digits is deliberately NOT included: a real reference can be two
# digits (an FSAI alert number), and no invented one has ever been that
# short.
_PLACEHOLDER_DIGITS = re.compile(r"^(?:(\d)\1{2,}|\d{3,})$")


def _is_placeholder_digits(digits: str) -> bool:
    """True for a digit run no authority would ever issue as a reference."""
    if not _PLACEHOLDER_DIGITS.match(digits or ""):
        return False
    if len(set(digits)) == 1:                       # 0000, 11111
        return True
    asc = "".join(str((int(digits[0]) + i) % 10) for i in range(len(digits)))
    desc = "".join(str((int(digits[0]) - i) % 10) for i in range(len(digits)))
    return digits in (asc, desc)                    # 1234567890, 987654321


# 2026-10-26 — TWO MORE SHAPES, both found PUBLISHED by the morning pass.
#
#   "(No Recall ID provided)"
#                       NFSA (EG), 2026-10-11, Yasensvit Ltd shell eggs,
#                       Salmonella Enteritidis. The alternation below is
#                       anchored on "recall id" coming FIRST, so it reads
#                       "(Recall ID not provided)" and misses the same
#                       sentence with the negation moved to the front. One
#                       word of word order and the placeholder published.
#                       The leading "no/without" is now optional-matched
#                       before the phrase.
#
#   "(Recall ID AGES-12345)"   AGES (AT), 2026-10-16, Lidl Milbona High
#   "(Recall ID MAST-123456)"  Protein Pudding, Bacillus cereus; and
#                              MAST (IS), 2026-10-13, Lifa ehf. Timur
#                              berry, Salmonella.
#                       Same class as the Ruokavirasto "1234567890" row of
#                       2026-10-09 — an INVENTED reference, which is worse
#                       than an admitted blank because it looks checkable
#                       — except that the model prefixed it with the
#                       agency's own short name, so the digits were no
#                       longer the whole captured group and the digit-run
#                       guard never saw them.
#
# The prefix is matched only as an optional group, and the placeholder test
# still applies to the DIGITS ALONE, so the three KEEPERS pinned in
# tests/test_empty_identifier_template_never_reaches_data.py are untouched:
# "842632" is not a placeholder run, and "FSA-PRIN-47-2026" and
# "H-0700-2026" are not <prefix><digit-run> at all.
_EMPTY_ID_WORDS = re.compile(
    r"\s*[(\[]\s*(?:no[\s_-]+|without[\s_-]+)?recall[\s_-]*id\s*[:\-]?\s*"
    r"(?:n\s*/?\s*a|(?:not|none)\s+(?:provided|specified|available|"
    r"printed|given|stated|listed)|"
    # The bare participle, for the "(No Recall ID provided)" word order
    # where the negation sits in front of the phrase instead of after it.
    r"(?:provided|specified|available|printed|given|stated|listed)|"
    r"unknown|none|null|tbd|tba|t\.?b\.?[ad]\.?|pending|"
    r"to\s+be\s+(?:advised|announced|confirmed|determined)|"
    r"-+|\?+)?\s*[)\]]\s*",
    re.IGNORECASE)

#: The digit-run variant. Kept separate so the callable above decides, and
#: combined into _EMPTY_ID_TEMPLATE below so every existing caller — and
#: every existing test that imports the name — keeps working unchanged.
#:
#: The optional ``<AGENCY>-`` prefix was added 2026-10-26; see the block
#: comment above. ``_is_placeholder_digits`` still judges group(1), the
#: digits on their own.
#:
#: The optional ``<YEAR>-`` segment after the prefix was added 2026-10-27:
#: "(Recall ID EFET-2026-12345)" reached Recalls on an invented EFET row,
#: the model having put the year between the agency and the dummy run.
#: A real dated id ("GIS-2026-08-19-001") still survives — its digit runs
#: are shorter than four and the pattern needs the bracket right after.
_EMPTY_ID_DIGITS = re.compile(
    r"\s*[(\[]\s*recall[\s_-]*id\s*[:\-]?\s*"
    r"(?:[A-Za-z][A-Za-z0-9]{1,9}[\s_-])?(?:(?:19|20)\d{2}[\s_-])?"
    # Three, not four — see the note above _PLACEHOLDER_DIGITS (2026-12-29).
    r"(\d{3,})\s*[)\]]\s*",
    re.IGNORECASE)


class _EmptyIdTemplate:
    """`_EMPTY_ID_TEMPLATE`: the word forms, plus placeholder digit runs.

    Exposes the `.search()` / `.sub()` surface of a compiled pattern because
    tests and callers use it as one.
    """

    def search(self, text: str):
        m = _EMPTY_ID_WORDS.search(text or "")
        if m:
            return m
        for m in _EMPTY_ID_DIGITS.finditer(text or ""):
            if _is_placeholder_digits(m.group(1)):
                return m
        return None

    def sub(self, repl: str, text: str) -> str:
        out = _EMPTY_ID_WORDS.sub(repl, text or "")
        return _EMPTY_ID_DIGITS.sub(
            lambda m: repl if _is_placeholder_digits(m.group(1)) else m.group(0),
            out)


_EMPTY_ID_TEMPLATE = _EmptyIdTemplate()


def strip_empty_identifier_template(rows, *, where: str = "") -> int:
    """Remove the extractor's empty-identifier placeholder from Reason.

    In place, on a list of row dicts. Returns the number of rows changed.
    Called from `_write_sheet` AND from the writers that bypass it, for the
    same reason `apply_label_aliases` is.
    """
    n = 0
    for row in rows:
        raw = str(row.get("Reason") or "")
        if not raw:
            continue
        cleaned = _EMPTY_ID_TEMPLATE.sub(" ", raw)
        cleaned = re.sub(r"\s{2,}", " ", cleaned).strip()
        if cleaned and cleaned != raw.strip():
            log.warning("empty-identifier template stripped from Reason%s: "
                        "%r -> %r", f" [{where}]" if where else "",
                        raw[-60:], cleaned[-60:])
            row["Reason"] = cleaned
            row["Notes"] = (
                _text(row.get("Notes")).strip() +
                " [reason-cleanup: the extractor's own empty-identifier "
                "template text was stripped from Reason — it names no "
                "identifier and would have been published verbatim. Same "
                "class of defect as the 'Recall ID 842632' prompt example "
                "named in publish-gate rule 2]").strip()
            n += 1
    return n


def apply_label_aliases(rows, *, where: str = "") -> int:
    """Canonicalise Country and Source on `rows`, in place. Returns changes.

    The same two maps _write_sheet applies, callable by the writers that do
    not go through it.
    """
    n = 0
    for row in rows:
        for field, aliases in (("Country", COUNTRY_ALIASES),
                               ("Source", SOURCE_ALIASES)):
            raw = str(row.get(field) or "").strip()
            canon = aliases.get(raw.lower())
            if canon and canon != raw:
                log.info("%s canonicalised%s: %r -> %r", field,
                         f" [{where}]" if where else "", raw, canon)
                row[field] = canon
                n += 1
        reg = registry_source_label(row.get("Source"), row.get("Country"))
        if reg:
            log.info("Source canonicalised to registry label%s: %r -> %r",
                     f" [{where}]" if where else "", row.get("Source"), reg)
            row["Source"] = reg
            n += 1
        # ── REGION IS A BUCKET, NOT A DISTRIBUTION AREA. 2026-11-19. ─────
        #
        # pipeline/_publish_gate.VALID_REGIONS is a controlled vocabulary of
        # eight buckets and its own comment says it: "A value outside these
        # is an extraction artifact, not a regional judgement call." Several
        # collectors write the notice's DISTRIBUTION AREA into the field
        # instead, and the gate then refuses the row on a string the row's
        # own Country already answers. Measured on this workbook:
        #
        #   Pending          'National'                       CFIA, 1 row
        #   Weekly_Rejected  'Quebec'                         CFIA, 1 row
        #   Rejected         'Poland' / 'Not specified in the
        #                    article' / 'Nationwide and online'       3 rows
        #
        # THE ROW THAT FOUND IT: CFIA 2026-11-12, Archibald Inc., "Nuit
        # Blanche White IPA and Désirée Session IPA recalled due to pieces
        # of metal", on the CFIA's own per-recall URL — archived by the
        # confirm agent with "NO_REASON_RECORDED … treat as UNAUDITED" and
        # carrying the gate's "Region 'Quebec' is not one of [...]". A real
        # foreign-material recall held out of the register by the word
        # "Quebec" in a field that wanted "North America". A second copy of
        # the same CFIA beer recall family sat in Pending on 'National'.
        #
        # scrapers._models.infer_region is the repo's own deterministic
        # Country -> bucket map and four collectors already call it
        # (daily_recall_search, gap_finder_tavily, gap_finder_claude,
        # gap_finder_gemini). Nothing is guessed or invented here: the
        # Country is on the row, the map is already the register's answer
        # for it, and a Region already in the vocabulary is never touched.
        # 'Unknown' is left as it is — it IS a valid bucket.
        raw_region = str(row.get("Region") or "").strip()
        if raw_region and raw_region not in VALID_REGIONS:
            bucket = infer_region(row.get("Country"))
            if bucket and bucket != raw_region:
                log.info("Region canonicalised%s: %r -> %r (from Country %r)",
                         f" [{where}]" if where else "", raw_region, bucket,
                         row.get("Country"))
                row["Notes"] = (
                    _text(row.get("Notes")).strip() +
                    f" [region-normalise: Region {raw_region!r} is not one of "
                    f"the publish gate's eight buckets — it is a distribution "
                    f"area, not a region. Replaced with {bucket!r}, read from "
                    f"this row's own Country ({row.get('Country')!r}) through "
                    f"scrapers._models.infer_region. No fetch, no model]"
                ).strip()
                row["Region"] = bucket
                n += 1
    return n


def _write_sheet(wb: Workbook,
                 sheet_name: str,
                 schema: List[str],
                 rows: List[Dict[str, Any]],
                 header_fill: PatternFill = None) -> None:
    """(Re)create a sheet with given schema + rows.

    Defensive: Date cells are forced to YYYY-MM-DD strings with General
    number_format so an upstream datetime never gets written back as a
    typed-date cell (which would re-introduce the Excel-serial-leak bug).
    """
    from datetime import datetime as _dt, date as _dt_date
    if sheet_name in wb.sheetnames:
        del wb[sheet_name]
    ws = wb.create_sheet(sheet_name)
    for i, h in enumerate(schema, 1):
        c = ws.cell(row=1, column=i, value=h)
        c.font = Font(bold=True)
        if header_fill is not None:
            c.fill = header_fill
    # ── ONE ROW PER URL IN PENDING (morning fix 2026-11-30) ──────────────
    # Reviewer 2 indexes the queue url_to_idx[url] = i, one slot per URL,
    # so a second copy of a queued row is invisible to it for good. See
    # pipeline/_url_identity.collapse_one_row_per_url for the measured pair
    # and why a content-keyed host mints the second copy. Pending only:
    # Recalls is an append-only register and is not folded here.
    if sheet_name == "Pending":
        try:
            from pipeline._url_identity import collapse_one_row_per_url
            _before = len(rows)
            rows = collapse_one_row_per_url(rows, _normalize_url_for_dedup)
            if len(rows) != _before:
                log.warning("writer [Pending]: folded %d duplicate queued "
                            "row(s) sharing a URL", _before - len(rows))
        except Exception as exc:                             # noqa: BLE001
            log.warning("one-row-per-URL fold skipped at writer: %s: %s",
                        type(exc).__name__, str(exc)[:80])

    # ── THE EXTRACTOR'S EMPTY-IDENTIFIER TEMPLATE (2026-10-05) ───────────
    # See strip_empty_identifier_template above. Runs first so no later
    # guard has to reason about "(Recall ID: N/A)" trailing a hazard.
    try:
        strip_empty_identifier_template(rows, where=sheet_name)
    except Exception as exc:                                 # noqa: BLE001
        log.warning("empty-identifier strip skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── A FAMILY LABEL IS NOT THE FINAL ANSWER (audit 2026-09-29) ─────────
    # Runs BEFORE the Tier-1 guard below, because the tier follows from the
    # organism and a family label and its specific member do not share one.
    #
    # THE ROW THAT FOUND THIS. FDA, 2026-09-29, Sierra Nevada Cheese Company,
    # Graziers raw milk cheese. Published as:
    #
    #     Pathogen  "Escherichia coli (generic)"
    #     Reason    "Potential to be contaminated with Shiga toxin-producing
    #                Escherichia coli (STEC)"
    #
    # The row contradicted itself in its own two adjacent fields. FDA's notice
    # names E. coli O26:H11 in an FDA/CDC outbreak investigation with 13
    # illnesses; the workbook's own NEWS sheet carried "E. coli / STEC ·
    # Outbreak · Sickens 13" the same morning.
    #
    # Nothing was broken in the normaliser — run it on that Reason and it
    # returns "Shiga toxin-producing E. coli (STEC)". The row was built by the
    # FDA HTML listing fallback (Layer 1), where the only token available is a
    # bare "E. coli", which canonicalises to the generic label CORRECTLY for
    # that input. Then the detail page filled Reason and nothing re-derived
    # Pathogen. It is the same failure as Country, Source and Class directly
    # below: a field normalised where it is CREATED, then updated in place
    # with no earlier gate running again.
    #
    # WHY THE TABLE IS EXPLICIT AND SHORT. This only ever REPLACES A FAMILY
    # LABEL WITH ONE OF ITS OWN MEMBERS, from the row's own text. It cannot
    # move Salmonella to Listeria, cannot generalise a specific organism back
    # to its family, and cannot invent anything the row does not say. Two
    # families qualify today and both are listed by hand rather than inferred,
    # so that widening this is a decision somebody makes on purpose.
    _PATHOGEN_FAMILIES = {
        # E. coli: the generic label is what a bare "E. coli" produces.
        "escherichia coli (generic)": (
            "Shiga toxin-producing E. coli (STEC)",
        ),
        # Vibrio: the bare genus is Tier 2, two of its members are Tier 1, so
        # leaving a row on the family label understates the hazard as well as
        # mislabelling it.
        "vibrio": (
            "Vibrio vulnificus",
            "Vibrio cholerae O1/O139",
            "Vibrio cholerae non-O1/non-O139",
            "Vibrio cholerae",
            "Vibrio parahaemolyticus",
            "Vibrio alginolyticus",
        ),
    }
    try:
        if "Pathogen" in schema and "Reason" in schema:
            from scrapers._models import normalize_pathogen as _norm_path
            for _row in rows:
                _cur = str(_row.get("Pathogen") or "").strip()
                _members = _PATHOGEN_FAMILIES.get(_cur.lower())
                if not _members:
                    continue
                _from_text = _norm_path(
                    str(_row.get("Reason") or "") + " " +
                    str(_row.get("Product") or ""))
                if not _from_text or _from_text not in _members:
                    continue
                log.warning(
                    "Pathogen specialised at writer [%s]: %r -> %r, from the "
                    "row's own Reason (%s)", sheet_name, _cur, _from_text,
                    str(_row.get("URL", ""))[:80])
                _row["Pathogen"] = _from_text
                if "Notes" in schema:
                    _row["Notes"] = (
                        str(_row.get("Notes") or "").strip() +
                        f" [pathogen-specialised: {_cur!r} -> {_from_text!r}, "
                        f"derived from this row's own Reason, which names the "
                        f"organism the family label does not]").strip()
    except Exception as exc:
        log.warning("Pathogen specialisation skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── ONE SPELLING PER FIRM (operator 2026-10-01) ───────────────────────
    # "LIDL" (RappelConso) and "Lidl" (NVWA), "CARREFOUR LE MARCHE" and
    # "Carrefour le Marché": the same name written several ways counted as
    # several firms. Same-name spellings (case, accents, punctuation folded)
    # converge on one form already in the register; "no brand" is
    # "Unbranded". RASFF is exempt. See pipeline/_firm_names.py.
    if sheet_name == "Recalls" and "Company" in schema:
        try:
            from pipeline._firm_names import unify_firm_names as _unify
            _n = _unify(rows)
            if _n:
                log.info("Firm names unified at writer [%s]: %d cell(s)",
                         sheet_name, _n)
        except Exception as exc:                             # noqa: BLE001
            log.warning("Firm-name unification skipped at writer [%s]: %s: %s",
                        sheet_name, type(exc).__name__, str(exc)[:80])

    # Absolute-final always-Tier-1 guard (added 2026-07-14). Applies only
    # to the Recalls sheet (never Pending/Weekly_Rejected). Catches any row
    # that reached the writer without passing through promote_approved —
    # e.g. a hand-edited xlsx re-saved by the pipeline, or a direct merge.
    if sheet_name == "Recalls":
        try:
            from pipeline._pathogen_scope import enforce_tier1 as _enforce_tier1
            for _row in rows:
                _enforce_tier1(_row)
        except Exception:
            pass  # writer must never crash on the guard


    # A list is not text (2026-10-01) — every sheet, every text column. A
    # model array written with str() reached Recalls as "['a', 'b']"; the
    # extractors are fixed at source, this catches any other route.
    try:
        from pipeline._list_text import as_text as _as_text
        for _row in rows:
            for _col in ("Product", "Reason", "Company", "Brand", "Pathogen"):
                _v = _row.get(_col)
                _n = _as_text(_v)
                if _n != _v:
                    _row[_col] = _n
    except Exception as exc:
        log.warning("List-to-text skipped at writer [%s]: %s", sheet_name, exc)

    # ── ONE SPACE BETWEEN WORDS IN A FIRM NAME (audit 2026-11-27) ─────────
    # A firm name is matched, grouped and SEARCHED as a string. A stray run
    # of whitespace inside one makes it a different string from the name the
    # regulator prints, and from every other spelling of itself.
    #
    # THE ROW THAT FOUND IT. RappelConso fiche 24191, published 2026-11-26,
    # Tier 1 Listeria:
    #
    #     Company / Brand  'Distralis - Bergers du Haut  Béarn'
    #     the fiche prints 'Distralis - Bergers du Haut Béarn'
    #
    # The dashboard searches Brand and Company, so a subscriber searching
    # "Haut Béarn" did not find the row, and unify_firm_names above — whose
    # whole job is one spelling per firm — folds case, accents and
    # punctuation but not whitespace, so it could not converge the two.
    # Measured on main at 1f2e319d: 24 Company/Brand cells carry an internal
    # run of whitespace — 10 in Recalls, 3 in Weekly_Review, 11 in Rejected.
    # The published ones are RappelConso fiches 24191 and 24175, "Aoste
    # Professionnel", "Huîtres de la Zone  Pointe de Saire  50-07", and one
    # Brand holding a leaked CDC page title (an older, separate defect).
    #
    # DELIBERATELY ONLY Company AND Brand, and deliberately only INTERNAL
    # runs collapsed, leading and trailing stripped. Product, Reason and
    # Notes are prose that can legitimately carry a run of spaces (an
    # aligned lot block, a quoted regulator table), and no firm name can.
    # This cannot change which characters a name is made of, only how many
    # spaces sit between them, so it cannot lose a fact. It runs BEFORE
    # unify_firm_names would be useful next time, and at the writer rather
    # than at any one scraper, because a row is updated in place after
    # promotion by routes that never re-enter the scraper.
    _space_hits = 0
    for _row in rows:
        for _col in ("Company", "Brand"):
            _v = _row.get(_col)
            if not isinstance(_v, str) or not _v:
                continue
            _n = " ".join(_v.split())
            if _n != _v:
                _row[_col] = _n
                _space_hits += 1
    if _space_hits:
        log.info("Collapsed internal whitespace in %d firm-name cell(s) [%s]",
                 _space_hits, sheet_name)

    # FDA press pages print a details table whose row LABEL ("Brand Name(s)",
    # "Company Name:") was read into the value on 2026-11-23 — Brand
    # "Brand Name(s) No Brand" for Prime Food Processing's dried herring,
    # published and ranked #4 in the W48 briefing. A firm name never starts
    # with its own field label, so the label is stripped here, at the writer.
    _label_hits = 0
    for _row in rows:
        for _col in ("Company", "Brand"):
            _v = _row.get(_col)
            if not isinstance(_v, str) or not _v:
                continue
            _n = _FDA_FIELD_LABEL.sub("", _v, count=1).strip()
            if _n and _n != _v:
                _row[_col] = _n
                _label_hits += 1
    if _label_hits:
        log.info("Stripped a leaked field label from %d firm-name cell(s) [%s]",
                 _label_hits, sheet_name)

    # Transcription artifacts — every sheet, every text column.
    _artifact_hits = 0
    for _row in rows:
        for _col in ("Product", "Reason", "Company", "Brand", "Notes", "Pathogen"):
            _v = _row.get(_col)
            _n = _strip_text_artifacts(_v)
            if _n is not _v and _n != _v:
                _row[_col] = _n
                _artifact_hits += 1
    if _artifact_hits:
        log.info("Stripped U+00A4 transcription artifact from %d cell(s) [%s]",
                 _artifact_hits, sheet_name)

    # ── Bot-wall titles (2026-09-30) ────────────────────────────────────────
    # A challenge page's <title> ("Gcore", "Just a moment...") stored as the
    # Product/Company/Brand. Eleven Italian rows carried Product "Gcore". The
    # fetchers now refuse walls (pipeline/_bot_wall.py); this is the writer
    # choke point, on every sheet, because a row can be updated after the
    # fetch by any route. Blanking is the true statement: we do not know the
    # product, and an empty Product holds the row from publication.
    try:
        from pipeline._bot_wall import scrub_fields as _scrub_wall
        for _row in rows:
            _hit = _scrub_wall(_row)
            if _hit:
                log.warning("Bot-wall title blanked at writer [%s]: %s (%s)",
                            sheet_name, ",".join(_hit),
                            str(_row.get("URL", ""))[:80])
                if "Notes" in schema and "bot-wall title" not in str(
                        _row.get("Notes") or ""):
                    _row["Notes"] = (
                        str(_row.get("Notes") or "").strip() +
                        f" [bot-wall title removed from {'/'.join(_hit)}: the "
                        f"fetch returned a challenge page, not the notice]"
                    ).strip()
    except Exception as exc:
        log.warning("Bot-wall scrub skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── Page furniture (2026-11-10) ─────────────────────────────────────────
    # The sibling of the bot wall: the fetch WORKED and the title extractor
    # took the chrome. 16 rows carried a consent heading ("Ihre
    # Datenschutzeinstellungen", AGES, 13 rows), a nav heading ("Navigation
    # und Service", BVL, 3), an FDA outbreak TABLE HEADER, or an SFA share
    # widget as their Product. Five of them were recalls already PUBLISHED
    # under the same URL, and two of those were the rows that turned
    # tests/test_a_recall_is_not_both_published_and_rejected.py red.
    #
    # Same choke point, same remedy, a DIFFERENT note: blanking is the true
    # statement, and an empty Product holds the row from publication.
    try:
        from pipeline._bot_wall import scrub_furniture_fields as _scrub_furn
        for _row in rows:
            _hit = _scrub_furn(_row)
            if _hit:
                log.warning("Page furniture blanked at writer [%s]: %s (%s)",
                            sheet_name, ",".join(_hit),
                            str(_row.get("URL", ""))[:80])
                if "Notes" in schema and "page furniture" not in str(
                        _row.get("Notes") or ""):
                    _row["Notes"] = (
                        str(_row.get("Notes") or "").strip() +
                        f" [page furniture removed from {'/'.join(_hit)}: the "
                        f"fetch succeeded but the extractor read the page's "
                        f"chrome, not the notice]"
                    ).strip()
    except Exception as exc:
        log.warning("Page-furniture scrub skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── Page status banners folded into Company (audit 2026-08-02) ─────────
    # FSANZ prefixes the <h1> of an amended alert with its own status banner:
    #
    #   "UPDATED 30.07.26 | Auxico (Perth) Pty Ltd - LGM HOT CHILLI OIL 275G"
    #
    # The scraper splits that title on the first " - " to get Company and
    # Product, so the banner lands in Company and the row is published naming
    # a company that does not exist. It also defeats every Company-keyed
    # comparison — content dedup, the FSAI-style identity key, and an
    # operator's eye scanning the sheet.
    #
    # Stripped at the writer, on every sheet, for the same reason the Class
    # and Country guards are: rows are updated in place after promotion by the
    # url-gate and enrichment passes, so a scraper-side clean can be undone,
    # and Pending/Weekly_Review are read by humans too.
    try:
        from pipeline._publish_gate import strip_title_status_prefix  # noqa
        if "Company" in schema:
            for _row in rows:
                _raw = _row.get("Company")
                _clean = strip_title_status_prefix(_raw)
                if isinstance(_raw, str) and _clean != _raw:
                    log.info("Company status banner stripped at writer [%s]: "
                             "%r -> %r", sheet_name, _raw[:60], _clean[:60])
                    _row["Company"] = _clean
    except Exception as exc:
        log.warning("Company banner strip skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── English-output policy (audit 2026-08-02) ───────────────────────────
    # Operator rule: "everything in English except brand / or product name".
    #
    # 157 published rows carried a non-English Reason. The single largest
    # cause was mechanical and is fixed here: RASFF writes its notification
    # subject BILINGUALLY into both Reason and Product —
    #
    #   "Presencia de Salmonela spp en salchichón procedente de España //
    #    Presence of Salmonella spp. in cured sausage from Spain;
    #    risk: serious; category: meat and meat products"
    #
    # — sometimes native-first, sometimes English-first, with "//", "/",
    # "/////" or ";" between. split_bilingual() scores both halves and keeps
    # the English one, preserving the "; risk: …; category: …" tail.
    #
    # Applied at the writer, on every sheet, for the same reason the Class and
    # Country guards are: rows are updated in place after promotion by the
    # url-gate and enrichment passes, so a scraper-side clean can be undone.
    #
    # ONLY the mechanical split runs here. Translating a whole-sentence French
    # or German motif needs the verified table in pipeline/_language.py and is
    # a deliberate, auditable act — never something a writer does silently. A
    # row that is still non-English after the split is LOGGED, not mangled.
    #
    # Product is included because RASFF puts the same subject string there,
    # and that is a description, not a name. A genuine foreign product name
    # ("brie a l'ail", "Χούμους", "Freshona Bio Beerenmischung") does not
    # split into two languages, so it is never touched — which is exactly the
    # brand/product-name exemption the rule asks for.
    # ── PATHOGEN LABEL NOTATION (audit 2026-08-09) ──────────────────────
    # Operator: "why in some we have listeria and others listeria mono..".
    #
    # Counting the register settles it — bare "Listeria" is not a convention,
    # it is an outlier:
    #     Listeria monocytogenes  494        Salmonella        382
    #     Listeria                  2        Salmonella spp.    11
    #                                        Salmonella spp      2
    #
    # Two different problems hide in that, and only ONE is safe to fix
    # mechanically:
    #
    #   NOTATION — "Salmonella spp." and "Salmonella spp" are the same claim
    #     as "Salmonella": genus named, species unspecified. Three spellings
    #     of one fact split the pathogen table in every weekly and monthly
    #     report — the same ambiguity the W32 reviewer raised about
    #     "Salmonella spp. 15" beside "Salmonella Javiana 1". Collapsed here.
    #
    #   SPECIFICITY — a bare "Listeria" where the source says "Listeria
    #     monocytogenes" is a LOST FACT, not a spelling. It is NOT repaired
    #     here: promoting a genus to a species is a claim about the world and
    #     belongs in an audited row-by-row fix against the source, never in a
    #     silent writer rewrite. Both offending rows were repaired that way on
    #     2026-08-09 — each one's own Reason text already named the species.
    #
    # A trailing "spp"/"spp." is stripped ONLY when it directly follows the
    # genus. "Salmonella Javiana" and "Listeria innocua" name a member of the
    # genus and are never touched — that distinction is the whole point.
    try:
        import re as _re_p                             # noqa: WPS433
        _SPP = _re_p.compile(
            r"^(Listeria|Salmonella|Escherichia|Campylobacter|Vibrio|"
            r"Bacillus|Clostridium|Shigella|Cronobacter|Yersinia)"
            r"\s+spp\.?$", _re_p.IGNORECASE)
        for _row in rows:
            _p = _row.get("Pathogen")
            if not isinstance(_p, str) or not _p.strip():
                continue
            # Multi-pathogen cells are comma-separated; normalise each part.
            _parts = [p.strip() for p in _p.split(",")]
            _fixed = [(_SPP.sub(r"\1", p) if _SPP.match(p) else p)
                      for p in _parts]
            _new = ", ".join(x for x in _fixed if x)
            if _new and _new != _p:
                _row["Pathogen"] = _new
    except Exception:                                  # pragma: no cover
        pass

    # ── HTML ENTITIES (audit 2026-08-09) ────────────────────────────────
    # Two USDA FSIS rows reached Pending as
    #     "City Foods, Inc./Bea&#039;s Best Corned Beef"
    #     "Mary&#039;s Harvest Fresh Foods, Inc."
    # — the scraper read the entity-encoded HTML source and never decoded it.
    # These render literally on the dashboard and in subscriber email, and
    # they break exact-match dedup against the same firm captured correctly
    # elsewhere.
    #
    # Decoded HERE rather than in each scraper because this is the single
    # writer every sheet write passes through, and because the fix must apply
    # to the rows already sitting in Pending, not only to future scrapes.
    # unescape() is idempotent and leaves a bare "&" alone, so re-running it
    # on already-clean text is a no-op.
    try:
        import html as _html_mod                       # noqa: WPS433
        for _row in rows:
            for _col in ("Company", "Brand", "Product", "Reason", "Notes"):
                _val = _row.get(_col)
                if isinstance(_val, str) and "&" in _val and ";" in _val:
                    _dec = _html_mod.unescape(_val)
                    if _dec != _val:
                        _row[_col] = _dec
    except Exception:                                  # pragma: no cover
        pass

    try:
        from pipeline._language import (  # noqa: WPS433
            split_bilingual as _split_bilingual,
            looks_non_english as _looks_non_english,
            reason_needs_english as _reason_needs_english,
        )
        _still_foreign = 0
        for _col in ("Reason", "Product"):
            if _col not in schema:
                continue
            for _row in rows:
                # PRODUCT IS SCOPED TO RASFF (audit 2026-08-04, second pass).
                # RASFF is the only source that writes a bilingual notification
                # SUBJECT into Product; everywhere else Product is a NAME, and
                # a name may contain "/" or ";" for entirely innocent reasons.
                # Running the splitter on all sources truncated two real
                # products before this scope was added:
                #   FDA   "Hellas Meze Golden Smoked Whole Herring, vacuum-
                #          packaged, refrigerated; production date 4/12/2025,
                #          best before 4/12/2026, lot L120425F54..."
                #          -> everything after "refrigerated" lost
                #   EFET  'Σαλάτα "ΜΑΡΟΥΛΕΝΙΑ" — μαρούλι romaine... (ΒΙ.ΠΕ. /
                #          Industrial Area, Central Macedonia)'
                #          -> reduced to "Industrial Area, Central Macedonia)."
                # The second is the worse one: the product name disappeared
                # entirely and what survived was a fragment of the address.
                if _col == "Product" and \
                        str(_row.get("Source") or "") != "RASFF (EU)":
                    continue
                _v = _row.get(_col)
                # 2026-10-18: no looks_non_english() precondition. A RASFF
                # subject carries a COMPLETE English half, so the whole
                # string never reads as non-English and the guard never fired
                # on the one shape it exists for (ten published rows, e.g.
                # "przekroczenie NDP ochratoksyny A w mące żytniej ... ///
                # exceedance of the maximum permitted level ..."). The split's
                # own guards (substantial other half, different language)
                # decide; looks_non_english() tests what REMAINS.
                if not isinstance(_v, str) or not _v.strip():
                    continue
                _en = _split_bilingual(_v)
                if _en and _en != _v:
                    log.info("Bilingual %s split at writer [%s]: kept the "
                             "English half (%r)", _col, sheet_name, _en[:70])
                    _row[_col] = _en
                # 2026-11-24: _reason_needs_english(), a superset of
                # _looks_non_english(), so a one-accent French motif is
                # stamped here too. See pipeline/_language.py.
                # 2026-12-01: never on a RASFF row. Its Reason is the
                # Commission's own notification subject, which the house
                # rule forbids translating, so a stamp there can never be
                # cleared by doing what it asks. The morning fix of
                # 2026-12-01 cleared three such stamps; this writer put all
                # three back on the next save.
                elif (_col == "Reason" and _reason_needs_english(_v)
                      and not str(_row.get("Source") or "").startswith("RASFF")):
                    _still_foreign += 1
                    # ── A LOG LINE IS NOT A HAND-OFF (2026-10-21) ────────
                    #
                    # This branch has counted non-English Reasons since
                    # 2026-08-02 and done nothing else with them. The
                    # warning below goes to a GitHub Actions log that
                    # nobody reads, so the row reaches Recalls, the
                    # dashboard and the subscriber mail with NOTHING on it
                    # to say it needs translating.
                    #
                    # The morning fix pass reads what is STAMPED
                    # ("[needs cleanup: …]", operator 2026-10-01). Two
                    # writers stamp: pipeline/recall_confirm_agent.py and
                    # pipeline/promote_gate_passing.py, and between them
                    # they cover Product and Company/Brand plus (the
                    # confirm agent only) Reason. This writer — the choke
                    # point every path goes through — stamped nothing.
                    #
                    # MEASURED, main at 0ae22b9c on 2026-10-21. Four
                    # RappelConso rows published 2026-10-20/21 with French
                    # text, three of them with a French Reason:
                    #   fiche 23874  "RESULTAT ANALYSE NON CONFORME"
                    #   fiche 23872  "Contamination du produit à l'histamine"
                    #   fiche 23876  "Détection de Listeria monocytogènes
                    #                 suite à une analyse produit"
                    # NOT ONE carried a Reason stamp, and fiche 23876 came
                    # through the hourly Pending->Recalls merge with no
                    # provenance note of any kind. All three hold
                    # tests/test_language_policy.py,
                    # tests/test_reason_is_not_wholly_foreign.py and
                    # tests/test_product_and_firm_names_are_english.py RED
                    # on main — CI finds them AFTER publication, which is
                    # the wrong end of the pipeline.
                    #
                    # This STAMPS, it does not block and it does not
                    # translate: there is no model here, the verified
                    # table in _language.py is a deliberate human act, and
                    # a gate that held the hourly merge for a French motif
                    # would stop the register. The stamp is idempotent.
                    if "Notes" in schema:
                        _stamp = "[needs cleanup: Reason not in English]"
                        _notes = str(_row.get("Notes") or "")
                        if _stamp not in _notes:
                            _row["Notes"] = (_notes.strip() + " "
                                             + _stamp).strip()

        # Product carries the same exposure and the same two-writer gap:
        # product_needs_english() is called in promote_gate_passing and in
        # the confirm agent, never here, so a Product that arrives by any
        # other path is unstamped. Fiche 23876's "boudin à la viande" is
        # that case — product_needs_english() returns True for it and no
        # stamp was ever applied, because the row did not pass either
        # stamping writer. Scoped to Product only; Company and Brand keep
        # the narrower non-Latin-script test the other two writers use,
        # since a Latin-script firm name is exempt by the operator rule.
        if "Product" in schema and "Notes" in schema:
            try:
                from pipeline._language import (  # noqa: WPS433
                    product_needs_english as _product_needs_english,
                    has_non_latin_script as _has_non_latin_script,
                )
                for _row in rows:
                    for _field, _stamp in (
                            ("Product",
                             "[needs cleanup: Product not in English]"),
                            ("__firm__",
                             "[needs cleanup: Company/Brand not in English]")):
                        if _field == "Product":
                            _hit = _product_needs_english(
                                str(_row.get("Product") or ""))
                        else:
                            _hit = any(
                                _has_non_latin_script(str(_row.get(_f) or ""))
                                for _f in ("Company", "Brand")
                                if _f in schema)
                        if not _hit:
                            continue
                        _notes = str(_row.get("Notes") or "")
                        if _stamp in _notes:
                            continue
                        _row["Notes"] = (_notes.strip() + " " + _stamp).strip()
            except Exception as exc:                         # noqa: BLE001
                log.warning("language stamp skipped at writer [%s]: %s: %s",
                            sheet_name, type(exc).__name__, str(exc)[:80])

        if _still_foreign:
            log.warning(
                "%d row(s) still carry a non-English Reason after the writer "
                "split [%s]. Add them to REASON_EN in pipeline/_language.py — "
                "they are NOT machine-translated on purpose.",
                _still_foreign, sheet_name)

        # ── US spelling at the writer (audit 2026-08-14) ────────────────
        # Operator: "mould must be mold to us US english". Applied HERE, on
        # every write, because the alternative is repairing rows after each
        # Australian or British recall arrives — FSANZ and the FSA write
        # British English and always will.
        #
        # It WAS a scope control as well as a style one: _publish_gate used
        # to list "mould"/"mold" among the out-of-scope hazard terms, and
        # three FSANZ rows with Pathogen "Mould" sat in Recalls until
        # 2026-08-14 because the British spelling did not resolve to the
        # quality/spoilage class. That part is superseded — visible mould is
        # in scope from 2026-09-07 and has its own hazard class. What the
        # pass does now is fix the LABEL: the canonical Pathogen string is
        # "Mold" (scrapers/_models.py) and this is what makes every row
        # arriving from FSANZ or the FSA read that way.
        #
        # Pathogen / Reason / Class ONLY. Product and Brand are exempt
        # under the English-output rule and must match the pack — and
        # "moulded / demoulded" in a Product means shaped in a mould, not
        # fungus (see the false-friend guard in _language.americanize).
        try:
            from pipeline._language import americanize as _us  # noqa: WPS433
            _n_us = 0
            for _row in rows:
                for _col in ("Pathogen", "Reason", "Class"):
                    _v = _row.get(_col)
                    if not isinstance(_v, str) or not _v:
                        continue
                    _a = _us(_v)
                    if _a != _v:
                        _row[_col] = _a
                        _n_us += 1
            if _n_us:
                log.info("US-spelling normalisation applied to %d field(s) "
                         "[%s]", _n_us, sheet_name)
        except Exception as _ue:                              # noqa: BLE001
            log.warning("US-spelling normalisation skipped [%s]: %s",
                        sheet_name, _ue)
    except Exception as exc:
        log.warning("English-output guard skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── Country-name canonicalisation (audit 2026-08-01) ───────────────────
    # Country is a join key: it drives Region, the country counts in the weekly
    # and monthly reports, and the per-country filters subscribers set on their
    # alert rules. Two spellings of one country silently split all of that.
    #
    # The workbook had 82 rows saying 'United States' and 15 saying 'USA' — and
    # the RASFF rows were self-contradictory, spelling it 'Origin: United
    # States' in their own Company field while Country said 'USA'. Same story
    # for the UK and a few others, so the aliases are canonicalised here at the
    # single writer choke point rather than in each scraper, exactly as the
    # Class guard below.
    _COUNTRY_ALIASES = COUNTRY_ALIASES
    # Source labels carry the jurisdiction suffix so two agencies with the same
    # acronym never collide, and so the reports read consistently. 'FSIS' alone
    # is ambiguous; 'USDA FSIS' is the established label on all 9 US rows.
    _SOURCE_ALIASES = SOURCE_ALIASES
    try:
        if "Country" in schema:
            for _row in rows:
                _raw = str(_row.get("Country") or "").strip()
                _canon = _COUNTRY_ALIASES.get(_raw.lower())
                if _canon and _canon != _raw:
                    log.info("Country canonicalised at writer [%s]: %r -> %r",
                             sheet_name, _raw, _canon)
                    _row["Country"] = _canon
        if "Source" in schema:
            for _row in rows:
                _raw = str(_row.get("Source") or "").strip()
                _canon = _SOURCE_ALIASES.get(_raw.lower())
                if _canon and _canon != _raw:
                    log.info("Source canonicalised at writer [%s]: %r -> %r",
                             sheet_name, _raw, _canon)
                    _row["Source"] = _canon
                # Published rows only: a bare gap-finder name takes the
                # registry label (see registry_source_label).
                if sheet_name == "Recalls":
                    _reg = registry_source_label(_row.get("Source"), _row.get("Country"))
                    if _reg:
                        log.info("Source canonicalised to registry label at writer: %r -> %r",
                                 _row.get("Source"), _reg)
                        _row["Source"] = _reg
    except Exception as exc:
        log.warning("Country canonicalisation skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── Absolute-final Class language normalisation (audit 2026-07-30) ──────
    # Same rationale as the Tier-1 guard above, but deliberately applied to
    # EVERY sheet, not just Recalls.
    #
    # promote_approved normalises Class at its own last gate (audit
    # 2026-05-12) and Recall.__post_init__ normalises at scraper time, yet 41
    # rows dated 2026-05-12..2026-07-28 still reached the published Recalls
    # sheet holding raw French. Distribution over the 535 RappelConso rows
    # when this was found:
    #
    #     394  'Voluntary'
    #      83  'Mandatory'
    #      38  'volontaire (sans arrete prefectoral)'   <- un-normalised
    #      17  'Recall'
    #       3  'impose par arrete prefectoral'          <- un-normalised
    #
    # All 41 carried a [url-gate ...] note: they were updated in place after
    # promotion, so neither earlier gate ran again.
    #
    # WHY ALL SHEETS (audit 2026-07-30, second pass). The first version of
    # this guard sat inside the `sheet_name == "Recalls"` block. Recalls went
    # clean and stayed clean — and four fresh RappelConso rows promptly
    # landed in Pending still holding 'volontaire (sans arrete prefectoral)'.
    # Class is a LANGUAGE normalisation, not a promotion decision: there is
    # no sheet on which raw French is the correct value, operators review
    # Pending and Weekly_Review by eye, and _normalize_class_language is
    # idempotent so running it everywhere costs nothing. Scoping it to one
    # sheet just moved the leak.
    try:
        from scrapers._models import (  # noqa: WPS433
            _normalize_class_language as _norm_cls,
        )
        if "Class" in schema:
            for _row in rows:
                _raw = _row.get("Class") or ""
                _norm = _norm_cls(_raw)
                if _norm and _norm != _raw:
                    log.info("Class normalised at writer [%s]: %r -> %r (%s)",
                             sheet_name, _raw, _norm,
                             str(_row.get("URL", ""))[:80])
                    _row["Class"] = _norm
    except Exception as exc:
        log.warning("Class normalisation skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    # ── Absolute-final Date canonicalisation (audit 2026-09-29) ────────────
    # Same choke-point rationale as Country, Source and Class above, and the
    # same cause: a value is normalised where it is CREATED, then something
    # updates the row in place afterwards and no earlier gate runs again.
    #
    # The block below already forced a datetime into YYYY-MM-DD, and this
    # function's docstring claimed Date cells were "forced to YYYY-MM-DD
    # strings" — but a value that was ALREADY a string went through
    # untouched, whatever it said. So detail-page enrichment, which reads the
    # date the regulator prints, wrote the regulator's DISPLAY string
    # straight into the column:
    #
    #     FDA    GF Blends           Date = "September 18, 2026"
    #     FSAI   Kilbride Classic    Date = "Friday, 18 September 2026"
    #
    # Neither could ever be published — publish_blockers refuses a Date that
    # is not YYYY-MM-DD, and did — but every window filter in this system
    # does a string or datetime comparison on this column, so both rows
    # sorted and filtered as nothing at all. A real 18-September recall
    # becomes INVISIBLE to the weekly builder rather than merely unpublished.
    # The second of the two is the same Kilbride alert whose date the FSAI
    # listing fallback had already got wrong once, the other way.
    #
    # WHY AN UNREADABLE VALUE IS NOT SIMPLY DROPPED: the original text is the
    # only record of what the regulator actually printed. It is copied into
    # Notes before the cell is cleared, so the row can be repaired by hand
    # rather than re-fetched.
    try:
        if "Date" in schema:
            from scrapers._listing import parse_any_date as _parse_any_date
            for _row in rows:
                _raw = _row.get("Date")
                if _raw in (None, "") or isinstance(_raw, (_dt, _dt_date)):
                    continue            # empty, or handled by the block below
                _txt = str(_raw).strip()
                if re.match(r"^\d{4}-\d{2}-\d{2}", _txt):
                    continue            # already ISO (a trailing time is fine)
                _iso = _parse_any_date(_txt)
                if _iso:
                    log.info("Date canonicalised at writer [%s]: %r -> %r (%s)",
                             sheet_name, _txt, _iso,
                             str(_row.get("URL", ""))[:80])
                    _row["Date"] = _iso
                    if "Notes" in schema:
                        _row["Notes"] = (
                            str(_row.get("Notes") or "").strip() +
                            f" [date-normalised {sheet_name}: {_txt!r} -> {_iso}]"
                        ).strip()
                else:
                    log.warning("Date UNREADABLE at writer [%s]: %r — cleared, "
                                "kept in Notes (%s)", sheet_name, _txt,
                                str(_row.get("URL", ""))[:80])
                    _row["Date"] = ""
                    if "Notes" in schema:
                        _row["Notes"] = (
                            str(_row.get("Notes") or "").strip() +
                            f" [date-unreadable {sheet_name}: regulator printed "
                            f"{_txt!r}; cleared so no window filter reads it as "
                            f"a date — the publish gate holds this row]"
                        ).strip()
    except Exception as exc:
        log.warning("Date canonicalisation skipped at writer [%s]: %s: %s",
                    sheet_name, type(exc).__name__, str(exc)[:80])

    for r_idx, row in enumerate(rows, 2):
        for c_idx, col in enumerate(schema, 1):
            v = row.get(col, "")
            if col in ("Tier", "Outbreak"):
                try:
                    v = int(v) if v not in ("", None) else 0
                except (ValueError, TypeError):
                    v = 0
            elif col == "Date":
                # Force every Date cell to a string + General format
                if isinstance(v, (_dt, _dt_date)):
                    try:
                        v = v.strftime("%Y-%m-%d")
                    except (TypeError, ValueError):
                        v = ""
                elif v not in (None, "") and not isinstance(v, str):
                    v = str(v)[:10]
            cell = ws.cell(row=r_idx, column=c_idx, value=v)
            if col == "Date":
                cell.number_format = "General"
    ws.freeze_panes = "A2"


def save_xlsx_with_pending(
    approved_rows: List[Dict[str, Any]],
    pending_rows: List[Dict[str, Any]],
    xlsx_path: Path,
    newly_rejected_rows: Optional[List[Dict[str, Any]]] = None,
) -> None:
    """
    Save BOTH sheets (Recalls + Pending), preserving NEWS sheet if present.
    Sheet order: Recalls (0), Pending (1), (auxiliary — Weekly_Review,
    Weekly_Rejected, etc.), NEWS (last).

    Audit 2026-05-08: optional `newly_rejected_rows` arg. These rows are
    not written here — callers mirror them into Weekly_Rejected via
    weekly_rejected_capture.record_rejections immediately after this
    returns. The kwarg is kept for API compatibility and is a no-op.

    Two rejection sheets exist and BOTH are preserved untouched by this
    function (see the note in the body, 2026-08-20):
        Weekly_Rejected   rolling; emptied every Thursday after the email
        Rejected          permanent; append-only; never wiped
    An earlier version of this docstring said the "Rejected" sheet "is
    removed". It was, by a line right below — which deleted 138 archived
    rejections the Thursday wipe had just written there.
    """
    if xlsx_path.exists():
        wb = load_workbook(xlsx_path)
    else:
        wb = Workbook()
        if wb.active and wb.active.max_row == 1 and wb.active.max_column == 1:
            wb.remove(wb.active)

    # Write Recalls (approved published data)
    _write_sheet(wb, "Recalls", RECALLS_SCHEMA, approved_rows)

    # Write Pending (amber-ish header fill to make the tab visually distinct)
    pending_fill = PatternFill(start_color="FFF3CD", end_color="FFF3CD", fill_type="solid")
    _write_sheet(wb, "Pending", PENDING_SCHEMA, pending_rows, header_fill=pending_fill)

    # ── Rejected sheet — REMOVED (audit 2026-05-11, per operator decision) ─
    # The standalone "Rejected" sheet was duplicate audit infrastructure.
    # Weekly_Rejected already captures every rejection with the same
    # schema + Thursday-review semantics, and is the single source the
    # Apps Script mailer reads. Keeping both meant rows could drift
    # between them (33 vs 44 dedup gap observed 2026-05-11 17:23 run).
    #
    # newly_rejected_rows is still accepted for backward compatibility
    # with callers that pass it, but it's now passed through to the
    # Weekly_Rejected mirroring done by callers (pipeline.claude_check /
    # pipeline.gemini_check invoke weekly_rejected_capture.record_rejections
    # immediately after this function returns). No sheet write here.
    #
    # ── THE "Rejected" SHEET IS NO LONGER LEGACY — DO NOT DELETE IT ─────
    # REVERSED 2026-08-20. This block used to read:
    #
    #     if "Rejected" in wb.sheetnames:
    #         del wb["Rejected"]
    #
    # a one-shot cleanup added on 2026-05-11 when "Rejected" really was
    # duplicate audit infrastructure. It is not any more, and the two
    # designs had started destroying each other:
    #
    #   * tools/wipe_weekly_rejected.py (2026-08-15) MOVES rows into a
    #     permanent "Rejected" sheet on the Thursday reset instead of
    #     deleting them, because the wipe was erasing the pipeline's only
    #     memory of what had been rejected and the gap-finders re-found
    #     every one of those rows within a cycle.
    #   * load_rejected_urls() (2026-08-18) reads BOTH sheets, so a
    #     rejection stays sticky past the Thursday reset.
    #   * This line then deleted the sheet on the very next save.
    #
    # Measured on the live workbook: the 2026-08-20 wipe archived 138 rows
    # into "Rejected" at 14:51, and the next save_xlsx_with_pending call
    # removed all 138 without a word. The rolling sheet had already been
    # emptied, so that is the whole rejection history gone in one step.
    #
    # The 2026-05-11 concern — two sheets drifting apart — no longer
    # applies: the sheets now have distinct, documented roles.
    #     Weekly_Rejected  rolling; emptied every Thursday after the email
    #     Rejected         permanent; append-only; never wiped
    #
    # The sheet is left exactly as found. This function writes Recalls and
    # Pending; it has no business editing the audit trail.
    if "Rejected" in wb.sheetnames:
        log.debug("Preserving permanent Rejected sheet (%d rows)",
                  wb["Rejected"].max_row - 1)

    # Ensure NEWS sheet exists (empty if it wasn't there before)
    if "NEWS" not in wb.sheetnames:
        news = wb.create_sheet("NEWS")
        for i, h in enumerate(NEWS_HEADERS, 1):
            c = news.cell(row=1, column=i, value=h)
            c.font = Font(bold=True)
        news.freeze_panes = "A2"

    # Reorder: Recalls, Pending, (others — Weekly_Review/Weekly_Rejected/etc.), NEWS last
    # (audit 2026-05-11: standalone "Rejected" sheet removed — rejections
    # are mirrored to Weekly_Rejected by callers, so it's no longer in
    # the explicit order list.)
    ordered = ["Recalls", "Pending"]
    others = [s for s in wb.sheetnames
              if s not in ("Recalls", "Pending", "NEWS")]
    ordered += others
    if "NEWS" in wb.sheetnames:
        ordered.append("NEWS")
    wb._sheets = [wb[s] for s in ordered]

    xlsx_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(xlsx_path)
    log.info("Saved xlsx: Recalls=%d, Pending=%d -> %s",
             len(approved_rows), len(pending_rows), xlsx_path)


def save_json(rows: List[Dict[str, Any]], json_path: Path) -> None:
    """
    DEPRECATED — writes recalls.json from an in-memory list of rows.

    Using this is an architectural violation: recalls.json MUST mirror what's
    on the Recalls sheet of recalls.xlsx, not an arbitrary in-memory list.
    If the xlsx write fails or gets interrupted, the json would diverge from
    the file that's actually committed.

    Use `mirror_json_from_xlsx(xlsx_path, json_path)` instead. Kept here only
    so legacy callers don't crash outright during the transition.
    """
    log.warning("save_json (in-memory) is deprecated; "
                "use mirror_json_from_xlsx for guaranteed xlsx->json sync")
    json_path.parent.mkdir(parents=True, exist_ok=True)
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=1, default=str)
    log.info("Saved %d approved rows to %s", len(rows), json_path)


def mirror_json_from_xlsx(xlsx_path: Path, json_path: Path) -> int:
    """
    Write recalls.json as a strict mirror of the Recalls sheet in recalls.xlsx.

    This is the ONLY sanctioned way to produce recalls.json. It guarantees
    that json can never drift from xlsx: we read the file that was just
    committed to disk, normalise types (dates to ISO strings), and serialise.

    INTERNAL columns (DateAdded, LastUpdated, LastChecked) are STRIPPED
    here so they don't leak into the public-facing dashboard. Only the
    14 SCHEMA columns make it to recalls.json.

    Returns the number of rows written.
    """
    rows = load_existing(xlsx_path)
    out = []
    for r in rows:
        rec = {}
        for k, v in r.items():
            # Skip internal-only tracking columns — public consumers never see these
            if k in RECALLS_INTERNAL_COLUMNS:
                continue
            if hasattr(v, "isoformat"):
                rec[k] = v.isoformat()[:10]
            elif v is None:
                rec[k] = ""
            else:
                rec[k] = v
        out.append(rec)
    json_path.parent.mkdir(parents=True, exist_ok=True)
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(out, f, ensure_ascii=False, indent=1, default=str)
    log.info("Mirrored %d rows from xlsx -> %s", len(out), json_path)
    return len(out)


# ---------------------------------------------------------------------------
# Daily-brief rebuild helper (used by url_gate, claude_check, merge_master CLI)
# ---------------------------------------------------------------------------
def rebuild_daily_briefs_for_promoted(
    new_approved: List[Dict[str, Any]],
    full_approved: List[Dict[str, Any]],
) -> Tuple[List[str], List[str]]:
    """
    After Pending → Recalls promotion, rebuild the per-date daily-brief HTML
    for every date that gained at least one new row. Without this, the
    dashboard's DAILY tab and rolling 7-day display stay stale until the
    next scheduled daily-recall-search run.

    Args:
        new_approved : rows just promoted to Recalls this run
        full_approved: the FULL Recalls sheet AFTER promotion (so we render
                       the complete day, not just the newly-added rows)

    Returns:
        (rebuilt_brief_paths, files_to_commit) — caller is responsible for
        adding `files_to_commit` to its git_commit_and_push call. Both lists
        are empty when nothing was promoted or the brief renderer module
        is unavailable.
    """
    files_to_commit: List[str] = []
    rebuilt_briefs: List[str] = []
    if not new_approved:
        return rebuilt_briefs, files_to_commit

    try:
        from pipeline.daily_recall_search import (  # noqa: WPS433
            render_daily_html, update_daily_index,
        )
        from scrapers._models import Recall as _Recall  # noqa: WPS433
    except ImportError as ie:
        log.warning("Cannot import brief renderer (%s) — skipping daily "
                    "brief rebuild", ie)
        return rebuilt_briefs, files_to_commit

    from collections import defaultdict
    from datetime import date as _date

    # ------------------------------------------------------------------
    # Audit 2026-05-13: today (Athens) must NEVER be rebuilt here.
    #
    # The daily-brief design rule (see pipeline.daily_recall_search.main,
    # ~line 1388) is explicit: the dashboard window is [target..target-6]
    # where target = yesterday Athens. Today's brief is rendered TOMORROW
    # at 10:00 Athens, when today becomes the new "target". Rendering it
    # earlier:
    #   • inflates the dashboard to 8 cards (today + yesterday + 6 back)
    #   • pushes the oldest day off the visible feed
    #   • writes a partial brief based on whatever rows happen to have
    #     been promoted before the day ends, instead of the complete day
    #
    # The bug: this helper iterated every Date present in `new_approved`
    # without filtering today/future. When the 17:11 claude_check promoted
    # rows dated 2026-05-13, docs/daily/2026-05-13.html got written and
    # daily-index.json got a 2026-05-13 entry — exactly what the 10:00
    # Thursday workflow is supposed to do, and what George explicitly
    # forbids today's runs from doing.
    #
    # Fix: compute today_athens once, skip any date_str >= today_athens
    # from the rebuild loop. Promoted rows dated today still land in the
    # Recalls sheet (xlsx) and in recalls.json — only the daily-brief HTML
    # + daily-index.json entry are deferred until tomorrow morning.
    # ------------------------------------------------------------------
    try:
        from zoneinfo import ZoneInfo  # noqa: WPS433
        _today_athens = datetime.now(ZoneInfo("Europe/Athens")).date()
    except Exception:  # noqa: BLE001 — fall back to UTC if tzdata missing
        _today_athens = datetime.now(timezone.utc).date()
    _today_iso = _today_athens.isoformat()

    # Group newly-promoted rows by Date, deferring today/future dates.
    # ------------------------------------------------------------------
    # Audit 2026-08-28: the window has a FAR side too.
    #
    # The guard above defers today/future. Nothing guarded the other end,
    # and update_daily_index computes its retention cutoff from the
    # target_date it is handed, not from today:
    #
    #     cutoff = target_date - (KEEP_DAYS - 1)
    #
    # So promoting a back-dated row — a gap-finder catching a June notice
    # in August — called update_daily_index(2026-06-19), which set the
    # cutoff to 2026-06-13 and RETAINED every entry after it. The rolling
    # 7-day feed grew to 9 entries, with stray briefs from June and July
    # on the dashboard beside the current week. Nothing errored; the index
    # was written successfully every time.
    #
    # Back-dated rows still land in Recalls and recalls.json — they are
    # real data. They have no place in a feed whose contract is "the last
    # seven days". Asserted in tests/test_daily_brief_window.py.
    #
    # The feed is anchored to YESTERDAY: the brief for date D is rendered
    # on D+1, so the visible span is [target .. target-6] with
    # target = today-1, making today-7 the oldest date still on screen.
    # Using today-6 here would skip rebuilding the oldest visible day and
    # leave it stale.
    # ------------------------------------------------------------------
    from datetime import timedelta as _timedelta  # noqa: WPS433
    _WINDOW_DAYS = 7
    _oldest_iso = (_today_athens - _timedelta(days=_WINDOW_DAYS)).isoformat()

    by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    _deferred: Dict[str, int] = {}
    _too_old: Dict[str, int] = {}
    for r in new_approved:
        d = str(r.get("Date") or "").strip()[:10]
        if not d:
            continue
        if d >= _today_iso:
            _deferred[d] = _deferred.get(d, 0) + 1
            continue
        if d < _oldest_iso:
            _too_old[d] = _too_old.get(d, 0) + 1
            continue
        by_date[d].append(r)

    if _deferred:
        for d_iso, n in sorted(_deferred.items()):
            log.info("Skip brief rebuild for %s (%d row(s)): today/future "
                     "Athens — will be rendered by tomorrow's 10:00 "
                     "daily-recall-search run (today_athens=%s)",
                     d_iso, n, _today_iso)

    if _too_old:
        for d_iso, n in sorted(_too_old.items()):
            log.info("Skip brief rebuild for %s (%d row(s)): older than the "
                     "%d-day daily window (oldest=%s). The row is in Recalls "
                     "and recalls.json; only the daily feed excludes it.",
                     d_iso, n, _WINDOW_DAYS, _oldest_iso)

    # Fast-lookup of ALL Recalls by date so we render the full day, not
    # only the newly-promoted rows.
    full_by_date: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for r in full_approved:
        d = str(r.get("Date") or "").strip()[:10]
        if d:
            full_by_date[d].append(r)

    for date_str in sorted(by_date.keys(), reverse=True):
        try:
            y, m, d = date_str.split("-")
            target = _date(int(y), int(m), int(d))
        except (ValueError, AttributeError):
            log.warning("Skip brief rebuild — bad date '%s'", date_str)
            continue

        day_rows = full_by_date.get(date_str, [])
        recalls_objs = []
        for row in day_rows:
            try:
                recalls_objs.append(_Recall(**{
                    k: (v if v is not None else "")
                    for k, v in row.items()
                    if k in _Recall.__annotations__
                }))
            except Exception as cce:  # noqa: BLE001
                log.debug("skip row coerce: %s", cce)

        try:
            # Audit 2026-05-12: this previously called render_daily_html()
            # but threw away its return value, never writing the HTML file
            # to disk — the function returns the rendered markup but the
            # caller is responsible for persisting it. Only update_daily_index
            # was actually doing IO, so the dashboard's daily-index.json
            # would reflect the new counts while docs/daily/{date}.html
            # stayed stale (or, for newly-promoted dates with no prior
            # brief, never existed at all). Most visible symptom: dashboard
            # DAILY tab showed total=N for a date but clicking it 404'd
            # because the HTML wasn't there. Fixed by capturing the returned
            # HTML and persisting it before the index update.
            html = render_daily_html(target, recalls_objs)
            # Resolve docs/daily path relative to this module file (ROOT
            # is only a local in main()). Mirrors the convention used in
            # pipeline.daily_recall_search.
            _root = Path(__file__).resolve().parent.parent
            brief_path = _root / "docs" / "daily" / f"{date_str}.html"
            brief_path.parent.mkdir(parents=True, exist_ok=True)
            # THE SUBSCRIBER GATE. 2026-11-18. This was `write_text(html)`.
            # docs/daily/<date>.html is subscriber content, and the two other
            # writers of it gate their output — daily_recall_search.py:1603
            # and tools/rebase_and_verify.py:402 both call add_gate(). This
            # path does not, and it runs on the HOURLY Pending->Recalls
            # merge: every brief this merge rebuilds after the 08:00 daily
            # search goes back to docs/ without <script src="/fsis-gate.js">
            # and opens unblurred until the next morning's search overwrites
            # it. The committed briefs look gated only because the gated
            # writer happens to run last. Idempotent, so safe either way.
            from pipeline._gate import add_gate
            brief_path.write_text(add_gate(html), encoding="utf-8")
            update_daily_index(target, recalls_objs)
            rebuilt_briefs.append(str(brief_path))
            files_to_commit.append(f"docs/daily/{date_str}.html")
            log.info("Rebuilt daily brief for %s (%d rows) -> %s",
                     date_str, len(recalls_objs), brief_path)
        except Exception as rerr:  # noqa: BLE001
            log.warning("Brief rebuild failed for %s: %s", date_str, rerr)

    if rebuilt_briefs:
        files_to_commit.append("docs/daily-index.json")

    return rebuilt_briefs, files_to_commit


# ---------------------------------------------------------------------------
# Back-compat shims (kept so legacy call sites don't break)
# ---------------------------------------------------------------------------
def save_xlsx(rows: List[Dict[str, Any]], xlsx_path: Path) -> None:
    """DEPRECATED: single-sheet save. Kept for any legacy caller."""
    log.warning("save_xlsx (single-sheet) is deprecated — use save_xlsx_with_pending")
    existing_pending = load_pending(xlsx_path)
    save_xlsx_with_pending(rows, existing_pending, xlsx_path)


def merge_new(existing: List[Dict[str, Any]], new_recalls: List[Recall]) -> List[Dict[str, Any]]:
    """
    DEPRECATED: direct merge into Recalls (pre-Pending-sheet behavior).
    Kept for any back-compat call; new code should use append_to_pending +
    promote_approved instead.
    """
    existing_keys = {_dedup_key(r) for r in existing}
    merged = list(existing)
    appended = 0
    for r in new_recalls:
        d = r.to_dict() if isinstance(r, Recall) else dict(r)
        for col in SCHEMA:
            d.setdefault(col, "" if col not in ("Tier", "Outbreak") else 0)
        k = _dedup_key(d)
        if k in existing_keys:
            continue
        existing_keys.add(k)
        merged.append(d)
        appended += 1
    log.info("merge_new (legacy): %d existing + %d new = %d total",
             len(existing), appended, len(merged))
    return merged


# ---------------------------------------------------------------------------
# NEWS sheet merge (for RSS news feed scrapers)
# ---------------------------------------------------------------------------
def _norm_news_link(u) -> str:
    """Canonical form of a NEWS link for dedup. See the audit note above."""
    s = str(u or "").strip().lower()
    if not s:
        return ""
    s = s.split("#", 1)[0].rstrip("/")
    for pre in ("https://", "http://"):
        if s.startswith(pre):
            s = s[len(pre):]
            break
    if s.startswith("www."):
        s = s[4:]
    return s


def _news_dedup_key(row: Dict[str, Any]) -> str:
    """Dedup key for a NEWS row: link URL (lowered, stripped)."""
    # AUDIT 2026-08-14 — TRAILING SLASH AND SCHEME ARE NOT IDENTITY.
    # Two Food Safety News items were re-added as duplicates because the
    # feed emitted them once without a trailing slash and once with:
    #   .../2026/08/states-say-cyclospora-outbreak-is-slowing
    #   .../2026/08/states-say-cyclospora-outbreak-is-slowing/
    # Same article, two keys, so the union kept both. The published
    # timestamps also differ in FORMAT ("2026-08-11 04:05 UT" vs
    # "2026-08-11T04:05:06"), which is the tell that they came from two
    # different fetch paths rather than two real postings.
    # Normalise the URL before keying: strip the trailing slash, drop a
    # leading "www.", and treat http/https as the same document.
    link = _norm_news_link(row.get("Link") or row.get("link"))
    if link:
        return link
    title = (row.get("Title") or row.get("title") or "").strip().lower()[:80]
    return f"{row.get('Published (UTC)', '')}|{title}"


def load_news(xlsx_path: Path) -> List[Dict[str, str]]:
    """Load existing NEWS rows from the xlsx."""
    if not xlsx_path.exists():
        return []
    try:
        wb = load_workbook(xlsx_path, read_only=True, data_only=True)
        if "NEWS" not in wb.sheetnames:
            wb.close()
            return []
        ws = wb["NEWS"]
        headers = [c.value for c in next(ws.iter_rows(min_row=1, max_row=1))]
        rows = []
        for row in ws.iter_rows(min_row=2, values_only=True):
            d = {}
            for i, v in enumerate(row):
                if i < len(headers) and headers[i]:
                    d[headers[i]] = str(v) if v is not None else ""
            if d.get("Title") or d.get("Link"):
                rows.append(d)
        wb.close()
        return rows
    except Exception as e:
        log.warning("Failed to load NEWS sheet: %s", e)
        return []


def append_news_to_xlsx(
    xlsx_path: Path,
    new_items: List[Dict[str, str]],
) -> int:
    """
    Append new NEWS items to the NEWS sheet, deduped against existing rows.
    Returns count of actually-appended items.
    """
    if not new_items:
        return 0

    existing = load_news(xlsx_path)
    seen_keys = {_news_dedup_key(r) for r in existing}

    to_add = []
    for item in new_items:
        k = _news_dedup_key(item)
        if k in seen_keys:
            continue
        seen_keys.add(k)
        to_add.append(item)

    if not to_add:
        log.info("NEWS merge: 0 new items (all duplicates)")
        return 0

    # Open the workbook and append rows to the NEWS sheet
    wb = load_workbook(xlsx_path)
    if "NEWS" not in wb.sheetnames:
        ws = wb.create_sheet("NEWS")
        for i, h in enumerate(NEWS_HEADERS, 1):
            c = ws.cell(row=1, column=i, value=h)
            c.font = Font(bold=True)
        ws.freeze_panes = "A2"
    else:
        ws = wb["NEWS"]

    for item in to_add:
        row_vals = [item.get(h, "") for h in NEWS_HEADERS]
        ws.append(row_vals)

    wb.save(xlsx_path)
    log.info("NEWS merge: appended %d new items (total now %d)",
             len(to_add), len(existing) + len(to_add))
    return len(to_add)



# =========================================================================
# CLI entry point — run by the hourly merge-master workflow.
#
# AUDIT 2026-04-29 — promotion semantics tightened:
#   The hourly CLI used to call promote_approved() with rejected_flags driven
#   only by review/url_validator (HTTP HEAD/GET reachability). That meant
#   ANY row with a 200-returning URL was promoted to Recalls — including
#   hallucinated RappelConso fiches (e.g. /fiche-rappel/22180/Interne) that
#   render a soft-200 page even when the fiche ID doesn't exist. This let
#   ~7 hallucinated Gemini gap-finder rows leak from the 07:34 Exa run into
#   Recalls before the once-daily 07:00 Gemini URL gate could catch them.
#
#   New rule (per George 2026-04-29):
#     "Only data from URL Gemini followed by Claude check must be allowed
#      1 or two times per day."
#
#   The hourly CLI is now a JANITOR ONLY — it cleans malformed URLs from
#   Pending and removes Pending rows whose URL has been confirmed dead,
#   but it NEVER promotes to Recalls. Promotion happens exclusively via:
#     1. pipeline/url_gate_gemini.py     (07:00 Athens — Gemini URL gate)
#     2. pipeline/claude_check.py        (07:45 Athens — Claude content check)
#
#   To override (e.g. backfill, manual catch-up), set MERGE_MASTER_PROMOTE=1.
# =========================================================================
if __name__ == "__main__":
    import sys, os
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    from pathlib import Path
    ROOT = Path(__file__).resolve().parent.parent
    XLSX = ROOT / "docs" / "data" / "recalls.xlsx"

    if not XLSX.exists():
        log.info("No recalls.xlsx found — nothing to merge.")
        sys.exit(0)

    approved = load_existing(XLSX)
    pending = load_pending(XLSX)
    log.info("State: %d approved, %d pending", len(approved), len(pending))

    if not pending:
        log.info("No Pending rows — nothing to do.")
        sys.exit(0)

    # ── URL reachability check (cheap janitor pass) ─────────────────────
    # We still validate URLs at every hourly run so dead URLs can be
    # marked rejected in Pending. We do NOT use the result to drive
    # promotion — that would re-create the leak this CLI is here to
    # prevent.
    from review.url_validator import validate_all
    log.info("Validating %d Pending URLs (janitor pass — no promotion)...",
             len(pending))
    validated = validate_all(pending, max_workers=5)

    # Mark broken-URL rows as rejected so they don't promote later.
    # Anything that's currently 'pending' AND has a confirmed bad URL
    # gets stamped REJECTED so the next gate pass skips it.
    rejected_flags = {}
    for idx, row in enumerate(validated):
        check = row.get("_url_check", {})
        # Only reject if the URL check says it's BROKEN. Reachable URLs
        # stay 'pending' until the URL gate validates them properly.
        if not check.get("ok", False):
            rejected_flags[idx] = check.get("reason", "URL check failed")

    # Strip the runtime _url_check field before persisting
    clean_pending = [{k: v for k, v in row.items() if k != "_url_check"}
                     for row in validated]

    # ── Cleanup orphan rejected rows (audit 2026-05-05) ─────────────────
    # Physically delete Pending rows that are already rejected and either:
    #   (a) have RejectedBy with 2+ different reviewers (counter triggered)
    #   (b) are older than 24h (orphaned from before the counter existed)
    # Runs every cycle so the Pending sheet doesn't accumulate stale
    # rejections forever.
    clean_pending, n_cleaned = cleanup_orphan_rejected(clean_pending)
    if n_cleaned > 0:
        log.info("Cleanup: physically deleted %d orphan rejected rows", n_cleaned)
        # Re-index rejected_flags after deletion: any flag pointing at a now-
        # deleted index is stale, but since we iterated by index BEFORE
        # the cleanup, the flags still match positions in `validated`. After
        # cleanup, `clean_pending` has fewer entries — rejected_flags must
        # be remapped or cleared. Simplest safe choice: clear it. The next
        # url-validator run will re-flag any remaining broken URLs.
        rejected_flags = {}

    # ── Promotion gate ──────────────────────────────────────────────────
    # OFF by default — only the once-daily Gemini URL gate (07:00) and
    # Claude check (07:45) workflows are permitted to promote rows to
    # Recalls. The hourly CLI just stamps rejections and exits.
    promote_enabled = os.environ.get("MERGE_MASTER_PROMOTE", "").strip() in (
        "1", "true", "yes")

    archived_rejected: List[Dict[str, Any]] = []
    if promote_enabled:
        log.info("MERGE_MASTER_PROMOTE=1 — promotion ENABLED for this run "
                 "(use only for backfill/manual catch-up)")
        new_approved, remaining, archived_rejected = promote_approved(
            clean_pending, approved, rejected_flags,
        )
        if new_approved:
            log.info("Promoted %d rows Pending → Recalls", len(new_approved))
            final_approved = sort_rows(approved + new_approved)
        else:
            log.info("No rows promoted this run.")
            final_approved = sort_rows(approved)
    else:
        log.info("Janitor mode (default): NOT promoting. Only the daily "
                 "Gemini URL gate + Claude check are allowed to advance "
                 "rows from Pending → Recalls.")
        # We still update Pending with rejection stamps for broken URLs.
        # Walk clean_pending; for any idx in rejected_flags, copy the
        # rejection note onto the row so the next gate pass skips it.
        # Audit 2026-05-08: when 2nd reviewer rejection lands here in
        # janitor mode, archive the row to Rejected sheet AND drop it
        # from remaining (was previously left orphaned for cleanup_orphan
        # to find on next run — now handled atomically).
        archive_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        survivors: List[Dict[str, Any]] = []
        for idx, row in enumerate(clean_pending):
            if idx in rejected_flags and row.get("Status") != STATUS_REJECTED:
                reason = rejected_flags[idx]
                should_delete, _ = mark_rejected_with_counter(row, reason)
                if should_delete:
                    row["RejectedAt"] = archive_ts
                    archived_rejected.append(row)
                    continue
            survivors.append(row)
        new_approved = []
        remaining = survivors
        final_approved = sort_rows(approved)
        if rejected_flags:
            log.info("Marked %d Pending row(s) as rejected; archived %d to "
                     "Rejected sheet (2nd-reviewer)",
                     len(rejected_flags), len(archived_rejected))

    save_xlsx_with_pending(final_approved, sort_rows(remaining), XLSX,
                           newly_rejected_rows=archived_rejected)
    mirror_json_from_xlsx(XLSX, ROOT / "docs" / "data" / "recalls.json")

    # Mirror promotions into the Weekly_Review sheet + refresh the JSON
    # slice consumed by the Apps Script Thursday-17:00 mailer. Captures
    # the (rare) backfill / MERGE_MASTER_PROMOTE=1 path too.
    if new_approved:
        try:
            from pipeline.weekly_review_capture import record_promotions  # noqa: E402
            n_wr = record_promotions(new_approved, xlsx_path=XLSX)
            if n_wr:
                log.info("Weekly_Review: appended %d row(s)", n_wr)
        except Exception as _wr_err:
            log.warning("Weekly_Review capture failed: %s", _wr_err)

    # Rebuild daily briefs for any date that gained newly-promoted rows.
    # Without this, the dashboard's rolling 7-day display stays stale.
    # In janitor mode (no promotion), new_approved is empty — this is a
    # cheap no-op.
    rebuilt_briefs, brief_files = rebuild_daily_briefs_for_promoted(
        new_approved, final_approved,
    )
    if rebuilt_briefs:
        log.info("Rebuilt %d daily brief(s)", len(rebuilt_briefs))

    log.info("Done. Recalls=%d, Pending=%d", len(final_approved), len(remaining))
