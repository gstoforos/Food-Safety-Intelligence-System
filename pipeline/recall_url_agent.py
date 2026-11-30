#!/usr/bin/env python3
"""
recall_url_agent.py  —  AGENT 1 (first reviewer, replaces Gemini url-gate)
=========================================================================

Runs on the self-hosted Qwen 2.5 7B (LlamaClient, Tailscale — no API key).
Full deep review of gap-finder candidates, focused on FINDING and CONFIRMING
the correct official regulator URL, then verifying the fields against it.

This is reviewer #1 in the two-reviewer model. It does a complete review
(not a light gate): it searches the web, confirms the authoritative URL,
checks every field against the page, enriches a missing Pathogen, and only
then advances the gap-gating status. If it cannot confirm a real recall, it
rejects.

Status transitions this agent drives (authoritative, from merge_master):
    pending_gap        → pending_gap_v1   (one reviewer pass)
    pending_gap_v1     → pending_gap_v2   (still first-reviewer lane; the
                                           original model ran url_gate twice)
    pending_enrichment → pending_gap_v2   (Pathogen filled + URL confirmed)
    (any)              → rejected          (not a recall / no confirmable URL)

Ending at pending_gap_v2 means "reviewer 1 passed"; Agent 2
(recall_review_agent) is reviewer 2 and does the final promote.

Tools given to Qwen:
    web_search(query)        — Searx over Tailscale (your existing box)
    fetch_page(url)          — curl_cffi Chrome TLS impersonation + BS4
Plus deterministic pre-step: if a regulator API can supply the canonical
URL (e.g. RappelConso repair_french_row), use that FIRST — 100% accurate,
no search needed.

CLI:
  python -m pipeline.recall_url_agent --xlsx docs/data/recalls.xlsx \\
      --commit false                 # dry-run: prints per-row decision
  --commit true                      # writes advanced statuses / rejects
  --limit N                          # cap rows
  --source-filter "RappelConso"      # restrict by Source

Env: LLAMA_BASE_URL, LLAMA_MODEL, SEARX_URL  (same as gap-finders)
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

# ── Pipeline infrastructure (same imports the gap-finders use) ───────────
try:
    from pipeline.official_feeds.agents import llama_client
except Exception:  # pragma: no cover
    llama_client = None
try:
    from pipeline.official_feeds.agents import searx_search
except Exception:  # pragma: no cover
    searx_search = None
try:
    from pipeline import regulator_apis
except Exception:  # pragma: no cover
    regulator_apis = None

# Status constants — mirror merge_master exactly.
S_GAP = "pending_gap"
S_GAP_V1 = "pending_gap_v1"
S_GAP_V2 = "pending_gap_v2"
S_ENRICH = "pending_enrichment"
S_PENDING = "pending"
S_REJECTED = "rejected"

# Statuses Agent 1 is responsible for (first-reviewer lane).
AGENT1_STATUSES = {S_GAP, S_GAP_V1, S_ENRICH}

# 3 500, not 5 000 (2026-09-22). llama-server runs with --ctx-size 8192;
# a 5 000-char page is a quarter of that before the system prompt, the
# row, the tool schema and any second page are counted, and two fetches
# produced "Context size has been exceeded" on four RappelConso rows in
# one run. Regulator notices put the recall facts — firm, product, lot,
# hazard, date — in the first screenful; what gets cut is boilerplate.
MAX_PAGE_CHARS = int(os.environ.get("REVIEW_MAX_PAGE_CHARS", "3500"))


# ─── Page fetch (self-contained, TLS-impersonated) ───────────────────────

def _fetch_page_text(url: str) -> Tuple[str, str]:
    headers = {
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                       "AppleWebKit/537.36 (KHTML, like Gecko) "
                       "Chrome/131.0 Safari/537.36"),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    }
    html = ""
    try:
        from curl_cffi import requests as cf  # type: ignore
        r = cf.get(url, headers=headers, timeout=30,
                   impersonate="chrome131", allow_redirects=True)
        html = r.text or ""
        if r.status_code >= 400:
            return "", f"http_{r.status_code}"
    except Exception:
        try:
            import requests as rq
            r = rq.get(url, headers=headers, timeout=30, allow_redirects=True)
            html = r.text or ""
            if r.status_code >= 400:
                return "", f"http_{r.status_code}"
        except Exception as e:  # noqa: BLE001
            return "", f"error_{type(e).__name__}"
    # A challenge page served with 200 is not the notice (2026-09-30). Tell
    # the model so, in words the url-guard recognises as reachability, so
    # the row is not rejected on the content of a Gcore/Cloudflare wall.
    try:
        from pipeline._bot_wall import is_bot_wall_html as _is_wall
        if _is_wall(html):
            return "", "bot_wall"
    except Exception:                                        # noqa: BLE001
        pass
    try:
        from bs4 import BeautifulSoup
        soup = BeautifulSoup(html, "html.parser")
        for t in soup(["script", "style", "nav", "header", "footer"]):
            t.decompose()
        text = "\n".join(ln.strip() for ln in
                         soup.get_text("\n").splitlines() if ln.strip())
    except Exception:
        text = html
    return text[:MAX_PAGE_CHARS], "ok"


# ─── Deterministic URL confirmation via regulator APIs ───────────────────

def _regulator_url(row: Dict[str, Any]) -> Optional[str]:
    """If a regulator API can supply the canonical URL, return it (100%
    authoritative, no search). Currently wired for RappelConso via the
    existing repair_french_row; extend as more repair helpers appear."""
    if regulator_apis is None:
        return None
    src = str(row.get("Source", "")).lower()
    try:
        if "rappelconso" in src or "rappel" in src:
            fn = getattr(regulator_apis, "repair_french_row", None)
            if fn:
                return fn(row) or None
    except Exception:
        return None
    return None


# ─── Tool schema + executor ──────────────────────────────────────────────

def _tools() -> List[Dict[str, Any]]:
    return [
        {"type": "function", "function": {
            "name": "web_search",
            "description": "Search the web (Searx) for the OFFICIAL regulator "
                           "recall page. Query with company + product + hazard "
                           "+ country. Returns title/url/snippet list.",
            "parameters": {"type": "object", "properties": {
                "query": {"type": "string"}}, "required": ["query"]}}},
        {"type": "function", "function": {
            "name": "fetch_page",
            "description": "Fetch readable text of a URL to confirm it is the "
                           "real recall page and read its fields.",
            "parameters": {"type": "object", "properties": {
                "url": {"type": "string"}}, "required": ["url"]}}},
    ]


# WHY THE SEARCH TOOL TALKS BACK (2026-09-17)
#
# A tool that answers {"results": []} six times teaches the model nothing,
# so it rewrites the query slightly and asks again until the loop cap ends
# the run. Observed exactly once on one row:
#
#   web_search "Prime Line Distributors ... Listeria United States"
#   web_search "... United States recall"
#   web_search "... United States FSIS"
#   web_search "... United States USDA FSIS"
#   web_search "... United States FSIS recall"
#   web_search "... United States FSIS official recall"
#
# Six calls, one recall, nothing published, the run exited 3. The model was
# not malfunctioning: nothing in those replies told it that searching was
# not working, so searching again was the reasonable move every time.
#
# So the tool now says what happened in words the model can act on: it
# reports an empty result set as an empty result set, and it refuses to run
# a query it has already run, naming the repeat. Both are instructions to
# stop searching and decide.
def _norm_q(q: str) -> str:
    """Normalise a query so trivial rewordings collide.

    Runs of whitespace MUST be collapsed: punctuation is replaced by a
    space, so "x  Y!" and "x y" only match once the doubled space is
    squeezed. Without that the dedupe silently never fires.
    """
    import re as _re
    q = _re.sub(r"[^a-z0-9 ]+", " ", str(q or "").lower())
    return _re.sub(r"\s+", " ", q).strip()


def _executor(seen: set) -> Callable[[str, dict], str]:
    asked: dict = {}

    def run(name: str, args: dict) -> str:
        if name == "web_search":
            q = (args or {}).get("query", "").strip()
            if searx_search is None:
                return json.dumps({"error": "searx unavailable"})
            key = _norm_q(q)
            if key in asked:
                return json.dumps({
                    "query": q,
                    "results": [],
                    "note": (f"You have already run this search; it returned "
                             f"{asked[key]} results. Repeating it will return "
                             f"the same thing. Do not search again — either "
                             f"fetch_page on a URL you already have, or give "
                             f"your final answer now."),
                })
            try:
                res = searx_search.search(q, max_results=8)
                slim = [{"title": r.get("title", ""), "url": r.get("url", ""),
                         "snippet": (r.get("content", "") or "")[:200]}
                        for r in (res or [])[:8]]
                asked[key] = len(slim)
                # Make the OUTCOME visible to the operator, not just to the
                # model (audit 2026-09-17). The log printed every tool CALL
                # and never its result, so six empty searches looked exactly
                # like six rich ones the model ignored. Searx fails SOFT —
                # every error path returns [] — which is how a dead search
                # box impersonates a dead model in a failure email.
                print("  [searx] %d result(s) for %r" % (len(slim), q[:70]))
                if not slim:
                    print("  [searx] EMPTY — the model is told not to reword; "
                          "if this repeats, check SEARX_URL.")
                if not slim:
                    return json.dumps({
                        "query": q,
                        "results": [],
                        "note": ("THE SEARCH ENGINE RETURNED ZERO RESULTS. "
                                 "This is a failure of the search box, not "
                                 "evidence about the recall. Rewording will "
                                 "not help. Give your final answer from what "
                                 "you already have; if that is not enough to "
                                 "confirm the official URL, say so."),
                    })
                return json.dumps({"query": q, "results": slim})
            except Exception as e:  # noqa: BLE001
                return json.dumps({"error": f"{type(e).__name__}: {e}"})
        if name == "fetch_page":
            url = (args or {}).get("url", "").strip()
            if not url:
                return json.dumps({"error": "no url"})
            text, status = _fetch_page_text(url)
            seen.add(url)
            return json.dumps({"url": url, "status": status, "text": text})
        return json.dumps({"error": f"unknown tool {name}"})
    return run


# ─── Prompt ──────────────────────────────────────────────────────────────

SYSTEM = (
    "You are the FIRST of two independent food-safety reviewers verifying a "
    "recall before publication. Your special responsibility is to FIND and "
    "CONFIRM the correct OFFICIAL regulator URL for this exact recall, then "
    "verify the fields against that page. You have web_search (to find the "
    "official page) and fetch_page (to read it). You never invent facts: if "
    "the page does not state something, leave it empty. You answer ONLY with "
    "the final JSON object the user specifies — no prose, no markdown."
)


def build_prompt(row: Dict[str, Any], suggested_url: Optional[str]) -> str:
    def g(k):
        return row.get(k, "") or ""
    hint = (f"\nA regulator API suggests this canonical URL — verify it first "
            f"with fetch_page: {suggested_url}\n" if suggested_url else "")
    return f"""Confirm the official URL and verify this candidate recall.
{hint}
═══ CANDIDATE (from gap-finder, may contain errors) ═══
Date     : {g('Date')}
Source   : {g('Source')}
Country  : {g('Country')}
Company  : {g('Company')}
Brand    : {g('Brand')}
Product  : {g('Product')}
Pathogen : {g('Pathogen')}
Reason   : {g('Reason')}
URL      : {g('URL')}   (may be missing, wrong, or a news mirror)

STEPS:
1. If a canonical URL was suggested above, fetch_page it first. Otherwise, or
   if it is wrong, web_search with company + product + hazard + country to
   find the OFFICIAL regulator page (not a news article, not a listing index).
2. fetch_page the candidate official URL. Confirm the page is THIS specific
   recall (same product + hazard + company). If it is a listing/index/news
   page or a different recall, search again.
3. Read the page and check each field. Note corrections but do NOT rewrite the
   row here — reviewer 2 does the final field correction. Your job: confirm a
   real, official recall page exists and the core identity (product + hazard)
   matches.
4. If the Pathogen field is empty, fill it from the page (this candidate may be
   an enrichment row that needs its hazard identified).
   NEVER fabricate Company or Brand. RASFF EXCEPTION: for RASFF sources the
   correct format is Company="Origin: <country> | Notifying: <country>",
   Brand=3-letter notifying-country ISO code (DEU, NLD…), Country=origin
   country — this is CORRECT, never change it to "Unbranded". For NON-RASFF
   rows: if the page names no brand (sold at the counter / à la coupe / sans
   marque / unbranded), the brand is "Unbranded". If a non-RASFF row already
   carries a brand/company that does NOT appear on the page, treat it as
   fabricated — do not confirm on the strength of it.
   DATE CHECK (known error class): read the ORIGINAL publication date off the
   page. Do not trust the row's Date — rows have arrived stamped with the
   scrape date while the notice itself is from a previous year (e.g. a 2024
   statement, or a December-2025 recall carrying a July-2026 date). If the
   page's original publication date is before 2026-01-01, REJECT as out of
   scope, even if it was later updated. An expansion counts only if the
   expansion itself was published in 2026.

5. Decide:
   - "confirm" : a real 2026+ food recall whose hazard is a MICROBIAL PATHOGEN
                 (Listeria, Salmonella, E. coli/STEC, Cronobacter, botulinum,
                 norovirus, hepatitis A, etc.) explicitly stated on a confirmed
                 OFFICIAL regulator page.
   - "reject"  : not a recall / pre-2026 / non-food / pet food / no official
                 page findable / duplicate / OR the hazard is an UNDECLARED
                 ALLERGEN (peanuts, milk, soy, gluten, sulphites, egg, sesame,
                 mustard…), a FOREIGN BODY (glass, plastic, metal), or a
                 chemical / quality / labelling-only issue with no microbial
                 pathogen. Those are OUT OF SCOPE — reject them here so they
                 never reach reviewer 2.
   AN OUTBREAK IS NOT REQUIRED (audit 2026-09-22). Most recalls are
   precautionary and no illness is ever linked to them. "No outbreak
   found", "no illnesses reported", "no specific outbreak for the given
   product and hazard" are NOT grounds to reject — they are the normal
   case. One live rejection read "No specific outbreak for the given
   product and hazard found" on a row with a valid regulator URL; that
   criterion appears nowhere above and was invented. Reject on the
   HAZARD TYPE and on the SOURCE, never on the absence of illness.

   "COULD NOT FETCH" IS NOT "DOES NOT EXIST" (audit 2026-09-21). If the
   row already carries a URL on the regulator's own domain and your
   searches cannot reach it, say so in those words and return "retry",
   not "reject". fda.gov, fsis.usda.gov, fda.gov.ph and gov.il return
   HTTP 403 to this runner for EVERY page; a fetch failure there is a
   fact about the network, not about the recall. Three good rows were
   discarded this way in one day.

   NAME THE HAZARD CORRECTLY in your reason — it goes into the audit trail.
   "undeclared allergen (<name>)" applies ONLY to recognised allergens
   (peanuts, tree nuts, milk, egg, soy, wheat/gluten, fish, crustaceans,
   molluscs, sesame, mustard, celery, lupin, sulphites). SUGAR IS NOT AN
   ALLERGEN. A wrong/swapped label, wrong nutrition or sugar declaration, or
   wrong variant in the pack is a "labelling error". Use "foreign body
   (<material>)", "chemical contamination (<substance>)", "biotoxin (<name>)"
   or "non-food product" as appropriate. Never invent a category.

Return ONLY this JSON:
{{
  "decision": "confirm" | "reject",
  "reason": "<one line>",
  "official_url": "<the confirmed official regulator URL>",
  "pathogen_if_found": "<pathogen from page if the row was missing it, else ''>",
  "identity_matches": true | false
}}"""


# ─── Agent core ──────────────────────────────────────────────────────────

def _provenance_ok(row: Dict[str, Any], url: str) -> List[str]:
    """Reviewer 1's job is to CONFIRM a URL. Confirming that a URL resolves
    on the right domain is not the same as confirming it is the notice for
    this row — fiche 22230 resolved perfectly and was a plush toy. Advancing
    a row on a URL nobody has read just moves the error downstream."""
    try:
        from pipeline import _provenance
        probe = dict(row)
        probe["URL"] = url
        return _provenance.check(probe, treat_unreachable_as_problem=False)
    except Exception:                                        # noqa: BLE001
        return []


try:
    from pipeline._url_guard import (url_overwrite_refusal,
                                 reject_refusal,
                                 url_is_self_evidently_official,
                                 refusal_count)           # noqa: E402
except Exception:                                                   # noqa: BLE001
    def url_overwrite_refusal(row, proposed):                       # type: ignore
        """Fail SAFE: with no guard module, refuse every replacement.

        A reviewer that cannot check whether it is entitled to rewrite a
        URL must not rewrite one. The failure mode this exists to prevent
        published a fabricated link to a subscriber; a missed correction
        is a smaller harm than a repeat of that.
        """
        cur = str((row or {}).get("URL") or "").strip()
        new = str(proposed or "").strip()
        if not new or not cur or new.rstrip("/") == cur.rstrip("/"):
            return ""
        return "pipeline/_url_guard.py is not importable — refusing to rewrite"

    def reject_refusal(row, reason):                                # type: ignore
        """Fail SAFE: with no guard module, do not DISCARD a row that
        carries a URL on the strength of 'I could not find the page'.

        Deliberately cruder than the real guard — it cannot tell an
        authority host from any other — and deliberately biased towards
        keeping the row. A row left in Pending is reviewed again
        tomorrow; a row discarded is gone.
        """
        import re as _re
        why = str(reason or "")
        if not str(row.get("URL") or "").strip():
            return ""
        if not _re.search(r"not\s+found|no\s+official|could\s+not\s+"
                          r"(find|locate|reach|access)|unable\s+to\s+"
                          r"(find|locate|reach|access)|404|403", why, _re.I):
            return ""
        return ("pipeline/_url_guard.py is not importable — refusing to "
                "discard a row that has a URL, on a not-found reason")

    def url_is_self_evidently_official(url):                    # type: ignore
        """Fail SAFE the other way: with no guard module, never promote.

        The escalation below advances a row on the strength of a refusal.
        That is only defensible when something has actually checked the
        URL's shape against the authority's own pattern. Without the guard
        module nothing has, so the row waits — which is the behaviour that
        existed before the escalation, and is merely slow rather than
        wrong.
        """
        return ""

    def refusal_count(notes):                                   # type: ignore
        import re as _re
        return len(_re.findall(r"\[url-guard [\d-]+: reviewer 1 tried to "
                               r"reject", str(notes or "")))


def review_url(row: Dict[str, Any]) -> Dict[str, Any]:
    infra = {"decision": "retry", "official_url": row.get("URL", ""),
             "pathogen_if_found": "", "identity_matches": False}
    if llama_client is None or not llama_client.is_configured():
        return {**infra, "reason": "INFRA: llama not configured (retry)"}
    if llama_client.is_open():
        return {**infra, "reason": "INFRA: llama circuit open (retry)"}

    suggested = _regulator_url(row)
    seen: set = set()
    msgs = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": build_prompt(row, suggested)},
    ]
    out = llama_client.chat(messages=msgs, tools=_tools(),
                            tool_executor=_executor(seen),
                            temperature=0.0, max_tokens=600)
    if not out:
        return {**infra, "reason": "INFRA: no llama response (retry)"}
    txt = out.strip()
    if txt.startswith("```"):
        txt = txt.strip("`")
        if txt.lower().startswith("json"):
            txt = txt[4:]
    try:
        parsed = json.loads(txt)
    except json.JSONDecodeError:
        import re
        m = re.search(r"\{.*\}", txt, re.DOTALL)
        if not m:
            return {**infra, "reason": f"INFRA: unparseable (retry): {txt[:80]}"}
        try:
            parsed = json.loads(m.group(0))
        except json.JSONDecodeError:
            return {**infra, "reason": "INFRA: json parse fail (retry)"}
    # Valid JSON: only confirm/reject accepted; any other → reject (no human).
    # PROVENANCE GATE (2026-09-01). Before accepting the model's decision,
    # read the page it is about to confirm. A URL that resolves on the right
    # domain is not necessarily the notice for this row.
    _u = str(parsed.get("official_url") or row.get("URL") or "").strip()
    _dec = str(parsed.get("decision", "")).strip().lower()

    # Refuse a URL replacement the model is not entitled to make, BEFORE the
    # provenance check runs on it — otherwise the fabricated URL is what gets
    # fetched, and an agency listing page happily corroborates any row.
    _refuse = url_overwrite_refusal(row, _u)
    if _refuse:
        print("  [url-guard] keeping the row's own URL — %s" % _refuse)
        parsed["official_url"] = row.get("URL", "")
        parsed["url_overwrite_refused"] = _refuse
        _u = str(row.get("URL") or "").strip()
    if _u and _dec in ("confirm", "approve", "accept"):
        _pp = _provenance_ok(row, _u)
        if _pp:
            parsed["decision"] = "reject"
            parsed["reason"] = "provenance: " + _pp[0][:180]

    _d = str(parsed.get("decision", "")).strip().lower()
    if _d not in ("confirm", "reject"):
        parsed["decision"] = "reject"
        parsed["reason"] = "could not confirm official recall: " + str(parsed.get("reason",""))[:150]
    parsed.setdefault("official_url", row.get("URL", ""))
    parsed.setdefault("pathogen_if_found", "")
    parsed.setdefault("identity_matches", False)
    # A regulator-supplied URL overrides if the model didn't find a better one
    if suggested and not parsed.get("official_url"):
        parsed["official_url"] = suggested
    return parsed


# ─── Status advance logic (mirrors the two-reviewer model) ───────────────

def next_status(cur: str, decision: str) -> Optional[str]:
    """Given current status + Agent-1 decision, return the new status,
    or None to leave unchanged. Reject → 'rejected'."""
    if decision == "reject":
        return S_REJECTED
    if decision != "confirm":
        return None  # retry (infra) → leave unchanged, next run tries again
    # confirm: advance one step in the first-reviewer lane
    if cur == S_GAP:
        return S_GAP_V1
    if cur == S_GAP_V1:
        return S_GAP_V2
    if cur == S_ENRICH:
        return S_GAP_V2   # enrichment confirmed → hand to reviewer 2
    return None


# ─── Sheet I/O ───────────────────────────────────────────────────────────

def _load_sheet(xlsx: Path, sheet: str) -> List[Dict[str, Any]]:
    import openpyxl
    wb = openpyxl.load_workbook(xlsx, read_only=True, data_only=True)
    if sheet not in wb.sheetnames:
        return []
    ws = wb[sheet]
    headers = [c.value for c in ws[1]]
    rows = []
    for r in ws.iter_rows(min_row=2, values_only=True):
        row = {h: ("" if v is None else v) for h, v in zip(headers, r) if h}
        if any(str(v).strip() for v in row.values()):
            rows.append(row)
    return rows


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--xlsx", type=Path, default=Path("docs/data/recalls.xlsx"))
    ap.add_argument("--commit", type=str, default="false")
    ap.add_argument("--source-filter", type=str, default=None)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--time-budget-min", type=int, default=20,
                    help="Stop reviewing after N minutes and SAVE what has "
                         "been done, so a workflow timeout cannot discard the "
                         "run. Remaining rows are picked up next run.")
    args = ap.parse_args()
    commit = args.commit.lower() in ("1", "true", "yes", "on")

    full_pending = _load_sheet(args.xlsx, "Pending")
    # Agent 1 acts only on its lane
    # ── Status matching is CASE-INSENSITIVE (2026-09-27) ─────────────────────
    #
    # Every lane test below lowercases before comparing. It used to be
    # `str(r.get("Status", "")).strip() in <lowercase set>` — strip but no lower —
    # and four collectors write their status capitalised:
    #
    #     pipeline/extractor.py:205                 "Status": "Pending"
    #     pipeline/gap_finder/extractor.py:205      "Status": "Pending"
    #     pipeline/gap_finder_gr/extractor.py:200   "Status": "Pending"
    #     pipeline/official_feeds/extractor.py:205  "Status": "Pending"
    #
    # So a row from the official-feeds collectors or the country fleet landed in
    # Pending with Status "Pending", which matches NO reviewer's lane, and sat
    # there permanently — invisible to reviewer 1, 2 and 3 alike.
    #
    # merge_master hid it: that module DOES lowercase when it compares
    # (`(r.get("Status") or "").lower() == STATUS_REJECTED`), so the row passed
    # the merge without complaint and only the reviewers could not see it.
    #
    # Measured on the 2026-09-27 workbook: 86 rows whose Status is canonical only
    # after lowercasing, across EIGHT countries — Spain (AESAN, 20), Greece
    # (EFET, 17), Portugal (ASAE, 16), Nigeria (NAFDAC, 13), South Africa (NCC,
    # 10), Italy (Salute, 8), Poland (GIS, 1), Norway (Mattilsynet, 1).
    #
    # The writers are fixed at source in the same change. This lowercasing is the
    # belt as well as the braces: a status is data from a collector, and a
    # reviewer that can only see one capitalisation of it is one typo away from
    # going blind to a whole country again.
    work_idx = [i for i, r in enumerate(full_pending)
                if str(r.get("Status", "")).strip().lower() in AGENT1_STATUSES]
    if args.source_filter:
        sf = args.source_filter.lower()
        work_idx = [i for i in work_idx
                    if sf in str(full_pending[i].get("Source", "")).lower()]
    if args.limit and args.limit > 0:
        work_idx = work_idx[:args.limit]

    print(f"Agent 1 (URL confirm / reviewer 1): {len(work_idx)} rows in lane "
          f"{sorted(AGENT1_STATUSES)} (commit={commit})")
    if not work_idx:
        print("Nothing in Agent 1's lane.")
        return 0

    today = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%d")
    # "refused" is a url-guard refusal: reviewer 1 wanted to reject, the guard
    # said no because the authority URL is on the row. That is a DECISION,
    # and it is recorded in Notes (refusal_count reads it back next run to
    # decide whether to escalate). It is NOT "retry" — see the write-back
    # comment below for what filing it as retry cost.
    counts = {"confirm": 0, "reject": 0, "retry": 0, "refused": 0}
    rejected_flags: Dict[int, str] = {}

    _deadline = (dt.datetime.now(dt.timezone.utc)
                 + dt.timedelta(minutes=max(1, args.time_budget_min)))
    _stopped_early = 0
    for n, idx in enumerate(work_idx, 1):
        if dt.datetime.now(dt.timezone.utc) >= _deadline:
            _stopped_early = len(work_idx) - n + 1
            print(f"\n  [time budget {args.time_budget_min}m reached] "
                  f"stopping after {n-1} rows; {_stopped_early} left for the "
                  f"next run. Saving progress now.")
            break
        row = full_pending[idx]
        cur = str(row.get("Status", "")).strip().lower()
        res = review_url(row)
        dec = res.get("decision", "retry")
        counts[dec if dec in counts else "retry"] += 1
        newstat = next_status(cur, dec)

        # Apply confirmed URL + enrichment pathogen in place
        if dec == "confirm":
            _prop = res.get("official_url")
            if _prop:
                _ref = url_overwrite_refusal(row, _prop)
                if _ref:
                    # Second, independent check at the only line that mutates
                    # row["URL"]. review_url() already refuses these, but this
                    # is the line that published a fabricated URL, so it does
                    # not take anyone's word for it.
                    print("  [url-guard] refused at write: %s" % _ref)
                    row["Notes"] = (str(row.get("Notes") or "") +
                                    " [url-guard %s: reviewer 1 proposed a "
                                    "different URL and it was refused — %s]"
                                    % (dt.date.today().isoformat(), _ref))[:2000]
                else:
                    row["URL"] = _prop
            if (not str(row.get("Pathogen", "")).strip()
                    and res.get("pathogen_if_found")):
                row["Pathogen"] = res["pathogen_if_found"]
            if newstat:
                row["Status"] = newstat
                note = str(row.get("Notes", "")).strip()
                row["Notes"] = (note + f" [url-agent {today}: {cur}→{newstat} "
                                f"URL confirmed]").strip()[:1000]
        elif dec == "reject":
            # A row is not discarded because a datacentre IP could not
            # fetch a page whose URL is already on the row. See
            # _url_guard.reject_refusal for the three live rows this cost
            # on 2026-09-21 — one of them rejected twice.
            _why = res.get("reason", "")
            _ref = reject_refusal(row, _why)
            if _ref:
                print("  [url-guard] reject refused: %s" % _ref)
                counts["reject"] -= 1
                note = str(row.get("Notes", "")).strip()
                # How many times has this already happened to this row?
                # Counted BEFORE today's tag is appended.
                _prior = refusal_count(note)
                _self = url_is_self_evidently_official(row.get("URL", ""))

                if _prior >= 1 and _self:
                    # ESCALATE. See _url_guard.url_is_self_evidently_official.
                    # The refusal is not an absence of a verdict — it IS the
                    # verdict reviewer 1 was asked for, reached
                    # deterministically instead of by reading a page a
                    # datacentre IP cannot reach. Leaving the row put means
                    # asking the same question a fourth, seventh, twenty-first
                    # time; ten rows were doing exactly that on 2026-09-25.
                    #
                    # Pathogen is deliberately NOT filled in here. Reviewer 1
                    # also enriches, and this path has confirmed only the URL.
                    # An empty Pathogen is a true statement about what we
                    # know; reviewer 2 and the confirm agent both hold rows
                    # on it, which is the correct outcome.
                    counts["confirm"] = counts.get("confirm", 0) + 1
                    newstat = next_status(cur, "confirm")
                    if newstat:
                        row["Status"] = newstat
                    tag = (f"[url-guard {today}: reviewer 1 tried to reject "
                           f"this row as {_why[:80]!r} for the "
                           f"{_prior + 1}{'st' if _prior == 0 else 'nd' if _prior == 1 else 'th'} "
                           f"time; refused AND escalated — {_self}. URL "
                           f"confirmed deterministically; Pathogen left "
                           f"empty because this path did not enrich.]")
                else:
                    counts["refused"] = counts.get("refused", 0) + 1
                    # The row is NOT rejected, so the per-row line must not
                    # print "→ rejected". next_status already returned
                    # S_REJECTED for dec="reject"; discard it.
                    newstat = None
                    tag = (f"[url-guard {today}: reviewer 1 tried to reject "
                           f"this row as {_why[:110]!r}; refused — the "
                           f"official URL is on the row. Left in Pending "
                           f"for a later run.]")
                # Append the stamp without cutting a bracket group in half, and
                # without the 1,000-char cap that threw away half the provenance
                # of every mature row: see pipeline/_notes.py (2026-11-30).
                from pipeline._notes import append_stamp as _append_stamp
                row["Notes"] = _append_stamp(note, tag)
            else:
                rejected_flags[idx] = f"URL agent: {_why[:280]}"

        print(f"  [{n}/{len(work_idx)}] {dec.upper():11s} {cur:18s} "
              f"→ {newstat or cur:16s} {str(row.get('Product',''))[:34]:34s}"
              f" | {res.get('reason','')[:44]}")

    if _stopped_early:
        print(f"NOTE: {_stopped_early} rows not reviewed this run (time budget).")
    print(f"\n{'='*60}")
    print(f"confirm: {counts['confirm']}  reject: {counts['reject']}  "
          f"guard-refused (noted, left in Pending): {counts['refused']}  "
          f"retry (infra, untouched): {counts['retry']}")
    print(f"{'='*60}")

    # ── NO REVIEW PERFORMED means NOTHING WAS DECIDED (2026-09-30) ──────────
    #
    # This used to fire when every row's *counter* said "retry", and a
    # url-guard refusal was counted as retry. So a run in which the guard
    # refused every rejection — Searx empty, model says "No official
    # regulator URL found", guard correctly keeps the row — returned 3 HERE,
    # above the write-back, and threw away the refusal tags already written
    # into row["Notes"]. refusal_count() therefore never saw a prior refusal,
    # `_prior >= 1` was never true, and the 2026-09-25 escalation could never
    # fire. Same four RappelConso rows, same question, every run: a livelock.
    #
    # A guard refusal is a decision, not an outage. Only a run in which no
    # row reached ANY decision is a run that performed no review; anything
    # else is written back, so the next run can see what this one decided.
    _reviewed = len(work_idx) - _stopped_early
    _decided = (counts["confirm"] + counts["reject"]
                + counts.get("refused", 0))
    if _reviewed and _decided == 0:
        print("\n" + "=" * 60)
        print(f"*** NO REVIEW PERFORMED — all {_reviewed} rows returned "
              f"retry. ***")
        # WHY THIS IS NOT "the model was unreachable" (audit 2026-09-17).
        # On 2026-09-17 this printed "unreachable" for a run in which llama
        # answered SIX times. llama_client prints "This is NOT an unreachable
        # model" one line earlier and records the real reason in
        # last_failure(); the summary overwrote both with a guess, and sent
        # the operator to a healthy VPS. Print what actually happened.
        try:
            from pipeline.official_feeds.agents import llama_client as _lc
            _why = _lc.failure_summary()
        except Exception:                                    # noqa: BLE001
            _why = ""
        if _why:
            print(f"Reason from the client: {_why}")
        else:
            print("No reason was recorded by the llama client.")
        _low = (_why or "").lower()
        if "never converged" in _low or "loop" in _low:
            print("The model REPLIED every turn — it is up. It kept asking")
            print("for another search instead of committing to an answer,")
            print("which is what an empty Searx result set looks like from")
            print("here. Check SEARX_URL before touching the VPS.")
        elif "network" in _low or "unreachable" in _low or "http" in _low:
            print("Check: curl $LLAMA_BASE_URL/models on the VPS.")
        else:
            print("Nothing was written. The queue is untouched.")
        print("=" * 60)
        return 3

    if _reviewed and counts.get("refused", 0) == _reviewed:
        # Written back (the refusals are the evidence the escalation needs),
        # but loud: every row refused in one run is what an empty Searx looks
        # like from here, not a verdict on the rows.
        print(f"\n*** WARNING: all {_reviewed} rows were rejected by the model "
              f"and refused by the url-guard. Refusals recorded in Notes; rows "
              f"whose URL is self-evidently official escalate on the next "
              f"refusal. If every search printed '[searx] EMPTY', check "
              f"SEARX_URL / the instance's engines on the VPS. ***")

    if not commit:
        print("\nDRY RUN — no writes. Set --commit true to advance statuses.")
        return 0

    # Write-back: apply rejects via promote_approved (first-reviewer mode →
    # archive_immediately=False, matching url_gate's original call), and save
    # the status advances we made in place.
    from pipeline.merge_master import (  # type: ignore
        promote_approved, sort_rows, save_xlsx_with_pending)
    approved_existing = _load_sheet(args.xlsx, "Recalls")

    new_approved, remaining, archived = promote_approved(
        pending=full_pending,
        approved_existing=approved_existing,
        rejected_flags=rejected_flags,
        archive_immediately=False,   # first reviewer: stamp, don't hard-evict
    )

    # ── REVIEWER 1 NEVER PUBLISHES (morning fix 2026-11-22) ─────────────
    # The verify-and-tag-only rule has been locked since 2026-04-30 and is
    # written down twice: in merge_master.promote_approved's own docstring
    # ("Reviewer 1 = URL gate … NEVER promotes to Recalls") and in
    # url_gate_gemini.py, the agent this file replaced, which ends its run
    # with `new_approved = []  # nothing promoted from this gate` and
    # `final_approved = sort_rows(approved)  # Recalls untouched`.
    #
    # THOSE TWO LINES WERE LOST IN THE REWRITE. `archive_immediately=False`
    # only softens the ARCHIVING half; promote_approved still returns rows
    # to publish, and this agent was saving them straight into Recalls.
    #
    # MEASURED over this agent's last 14 runs (2026-11-17 → 2026-11-22):
    # it published 14 rows into Recalls on 5 of those runs, every one of
    # them before reviewer 2 or reviewer 3 had seen the row.
    #
    # THE ROW THAT FOUND IT. On 2026-11-20 at 13:48 UTC this agent
    # published the NCC (ZA) "Deli Hummus range" media statement — dated
    # 3 October 2024 on the NCC's own page, carried into Recalls with
    # Date 2026-11-20, Tier 1, inside the open week W47 — over an operator
    # verdict of 2026-11-06 that archived the same URL as "TERMINAL,
    # UPHELD … roughly 22 months stale". The operator's note predicted it
    # in as many words: "every morning the only thing between it and
    # publication is merge_master's re-promotion guard."
    #
    # Rows that would have been promoted go BACK INTO PENDING at the
    # status reviewer 1 gave them, which is what the architecture says
    # happens: reviewer 3 (pipeline/recall_confirm_agent.py) publishes,
    # three times a day. Nothing is dropped and nothing is archived here.
    if new_approved:
        for _r in new_approved:
            _n = str(_r.get("Notes") or "").strip()
            _mark = "[reviewer-1 holds: verify-and-tag-only"
            if _mark not in _n:
                _r["Notes"] = (
                    _n + f" {_mark}; reviewer 3 publishes]").strip()[:1000]
        print(f"  reviewer 1 held {len(new_approved)} row(s) in Pending "
              f"rather than publishing them (verify-and-tag-only rule)")
    final_approved = sort_rows(approved_existing)   # Recalls untouched
    final_pending = sort_rows(remaining + new_approved)
    save_xlsx_with_pending(final_approved, final_pending, Path(args.xlsx),
                           newly_rejected_rows=archived)

    try:
        from pipeline.merge_master import mirror_json_from_xlsx, JSON_PATH  # type: ignore
        mirror_json_from_xlsx(Path(args.xlsx), JSON_PATH)
    except Exception:
        pass

    print(f"\n✓ Agent 1 complete: {counts['confirm']} advanced, "
          f"{len(archived)} rejected/archived, {len(remaining)} in Pending.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
