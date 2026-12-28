"""
pipeline/xlsx_merge.py — safe xlsx union-merge for push-retry conflicts.

THE BUG THIS FIXES
==================
news-feed.yml and merge-master.yml both had a "binary-safe push retry" that
copied the loser's stale local xlsx to /tmp, pulled the winner's remote, then
OVERWROTE the freshly-pulled remote with the stale /tmp copy. Result: any
rows the remote-winner had just added (e.g. an operator's manual upload of
recalls.xlsx with +11 new rows) got silently destroyed on the next news
or merge tick.

THE FIX
=======
On push-retry (and now on pre-emptive sync), instead of overwriting, do a
row-level union of:
  - Recalls         : remote ∪ ours; never shrinks. Remote wins on collision.
  - Pending         : remote ∪ ours, minus any row whose dedup_key already
                      appears in the merged Recalls.
  - Weekly_Review   : remote ∪ ours by URL+Date.
  - Weekly_Rejected : remote ∪ ours by URL+Date.
  - NEWS            : remote ∪ ours by NEWS dedup key.

Identity = the same _dedup_key used by merge_master:
URL primary, fallback to Date+Company+Pathogen.

THE CANARY (audit 2026-05-16)
=============================
Every sheet merge now asserts:

    len(merged) >= max(len(remote), len(ours))

If a merge would EVER shrink a sheet relative to either input, that's
mathematically impossible for a true union and indicates a logic bug
(or corrupted data). The assertion raises and the push aborts rather
than silently shipping a smaller file. commit_github.py catches the
assertion and refuses to fall back to ours-wins overwrite.

This is the structural guarantee that 2026-05-16's 6-row stomp class
of bug CANNOT happen again undetected — even if every other safety
layer fails (workflow concurrency, pre-emptive sync), a merge that
would lose rows now fails LOUD instead of silent.

Used by:
  pipeline/commit_github.py  (called from layer 1 pre-sync AND layer 2 retry)
  .github/workflows/news-feed.yml      (via inline Python in retry block)
  .github/workflows/merge-master.yml   (same pattern)
"""
from __future__ import annotations
import logging
import re
import sys
import unicodedata
from pathlib import Path
from typing import Any, Dict, List, Tuple

from openpyxl import Workbook, load_workbook

log = logging.getLogger(__name__)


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


def _normalize_url_for_dedup(url: str) -> str:
    """merge_master's normalizer, or a lower-cased fallback.

    DIVERGENCE FOUND 2026-11-30. _dedup_key below carried the docstring
    "Same logic as pipeline.merge_master._dedup_key" and was not: it keyed
    on `raw_url.lower()` while merge_master keys on
    _normalize_url_for_dedup(raw_url). Every normalisation that function
    performs was therefore absent from the retry merge — http:// vs
    https://, a leading www., a trailing slash, a utm_* query — so the
    union kept both halves of a pair merge_master would have collapsed.
    That is the exact production failure _normalize_url_for_dedup was
    written for (a Tavily http://www.fsis.usda.gov/... row slipping past
    the gate with the https:// version already in Recalls, audit
    2026-05-06), re-opened on the one code path that runs whenever two bot
    commits collide — which on 2026-11-30 was seven times in six hours.

    Imported lazily: merge_master does not import this module, so there is
    no cycle today, but a module-level import would create one the moment
    it did.
    """
    try:
        from pipeline.merge_master import (                  # noqa: WPS433
            _normalize_url_for_dedup as _mm_norm)
    except Exception:                                        # noqa: BLE001
        s = str(url or "").strip().lower()
        for pre in ("https://", "http://"):
            if s.startswith(pre):
                s = s[len(pre):]
        if s.startswith("www."):
            s = s[4:]
        return s.split("#", 1)[0].rstrip("/")
    return _mm_norm(str(url or ""))


def _dedup_key(row: Dict[str, Any]) -> str:
    """Same logic as pipeline.merge_master._dedup_key."""
    raw_url = str(row.get("URL") or "").strip()
    if raw_url and not _identity_has_stable_id(raw_url):
        return _identity_content_key(row)
    url = _normalize_url_for_dedup(raw_url)
    if url:
        return url
    co = unicodedata.normalize("NFD", str(row.get("Company") or "")) \
        .encode("ascii", "ignore").decode().lower()
    co = re.sub(r"[^a-z0-9]", "", co)[:30]
    return f"{row.get('Date','')}|{co}|{(str(row.get('Pathogen','')) or '')[:30]}"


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
    """Same logic as pipeline.merge_master._news_dedup_key."""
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
    link = _norm_news_link(row.get("Link"))
    if link:
        return link
    title = (str(row.get("Title") or "")).strip().lower()[:120]
    return f"{row.get('Published (UTC)','')}|{title}"


def _wr_dedup_key(row: Dict[str, Any]) -> str:
    """Weekly_Review dedup key — URL+Date, matching the rule used by
    pipeline.weekly_review_capture._existing_keys.

    A row is uniquely identified by its (URL, Date) pair within the
    Weekly_Review sheet. If two pushes both wrote the same recall to
    Weekly_Review (different timestamps, identical URL+Date), they
    collapse to one row in the merge — preserving the earlier-written
    one's Week_Added, Reviewed, and audit-trail fields.
    """
    _u = row.get("URL")
    url = (str(_u).strip().lower() if _u not in (None, "") else "")
    _d = row.get("Date")
    d = (str(_d)[:10] if _d not in (None, "") else "")
    if url:
        return f"{url}|{d}"
    # No URL: do NOT collapse all URL-less rows on the same date into one key
    # (that shrinks the union and trips the no-shrink canary). Build a richer
    # key from the row's distinguishing fields; if those are also empty, fall
    # back to the row's identity (id()) so each URL-less row stays distinct.
    def _f(field, n=None):
        v = row.get(field)
        if v in (None, ""):
            return ""
        v = str(v).strip().lower()
        return v[:n] if n else v
    parts = [
        _f("Pathogen"), _f("Company"), _f("Product", 40),
        _f("Brand"), _f("Reason", 40),
    ]
    sig = "|".join(parts)
    if sig.strip("|"):
        return f"||{d}|{sig}"
    # Completely empty row content — keep distinct by object identity so the
    # union never silently drops it.
    return f"||{d}|__rowid_{id(row)}__"


def _read_sheet(xlsx_path: Path, sheet: str) -> Tuple[List[str], List[Dict[str, Any]]]:
    if not xlsx_path.exists():
        return [], []
    wb = load_workbook(xlsx_path, read_only=True, data_only=True)
    if sheet not in wb.sheetnames:
        wb.close()
        return [], []
    ws = wb[sheet]
    headers = [c.value for c in ws[1] if c.value is not None]
    rows: List[Dict[str, Any]] = []
    for tup in ws.iter_rows(min_row=2, values_only=True):
        if all(v in (None, "") for v in tup):
            continue
        rec = {h: (v if v is not None else "") for h, v in zip(headers, tup)}
        rows.append(rec)
    wb.close()
    return headers, rows


def _write_sheet(ws, headers: List[str], rows: List[Dict[str, Any]]) -> None:
    for c, h in enumerate(headers, start=1):
        ws.cell(1, c, h)
    for r_idx, row in enumerate(rows, start=2):
        for c_idx, h in enumerate(headers, start=1):
            ws.cell(r_idx, c_idx, row.get(h, ""))


def _merge_unique(
    remote_rows: List[Dict[str, Any]],
    ours_rows: List[Dict[str, Any]],
    key_fn,
) -> List[Dict[str, Any]]:
    """Union by key_fn; remote wins on collision."""
    seen: Dict[str, Dict[str, Any]] = {}
    out: List[Dict[str, Any]] = []
    for r in remote_rows:
        k = key_fn(r)
        if k and k not in seen:
            seen[k] = r
            out.append(r)
    for r in ours_rows:
        k = key_fn(r)
        if k and k not in seen:
            seen[k] = r
            out.append(r)
    return out


def _assert_no_shrink(
    sheet_name: str,
    remote_rows: List[Dict[str, Any]],
    ours_rows: List[Dict[str, Any]],
    merged_rows: List[Dict[str, Any]],
    key_fn=None,
) -> None:
    """CANARY (audit 2026-05-16) — a true union cannot shrink either input.
    If the merged sheet has fewer rows than the larger input, raise so
    commit_github.py refuses the push.

    The invariant is about the deduped key-SETS, not raw row counts:
    _merge_unique collapses rows that share a dedup key WITHIN each input as
    well as across them, so an input that itself contains an internal
    duplicate (e.g. the same URL+Date written twice to Weekly_Rejected)
    legitimately produces fewer rows than its raw length. Comparing the merged
    size against raw len() therefore FALSE-FIRES on internal dups
    (audit 2026-06-19: Weekly_Rejected 79 < max(70, 80) where ours had one
    URL+Date dup, true set size 79). The correct reference is the larger of the
    two deduped key-set sizes — a true union can never be smaller than that,
    yet this still trips on real data loss such as a whole sheet being dropped
    (merged 0 < max set size N).

    When key_fn is None we fall back to raw counts (unchanged behaviour).

    NOTE: Pending is special-cased by the caller (we filter merged Pending
    against Recalls keys, which can legitimately shrink Pending). For all
    other sheets this canary is unconditional.
    """
    def _distinct(rows: List[Dict[str, Any]]) -> int:
        if key_fn is None:
            return len(rows)
        keys = set()
        for r in rows:
            k = key_fn(r)
            if k:  # _merge_unique skips falsy keys, so they don't count
                keys.add(k)
        return len(keys)

    n_remote = _distinct(remote_rows)
    n_ours = _distinct(ours_rows)
    n_merged = len(merged_rows)
    n_max = max(n_remote, n_ours)
    if n_merged < n_max:
        msg = (
            f"xlsx_merge CANARY: {sheet_name} merge would shrink "
            f"({n_merged} < max(remote={n_remote}, ours={n_ours}) distinct keys). "
            f"This is impossible for a true union — refusing to write."
        )
        log.error(msg)
        raise AssertionError(msg)


def merge_xlsx_with_remote(
    remote_path: Path,
    ours_path: Path,
    out_path: Path,
) -> Dict[str, int]:
    """Merge our local xlsx with the just-pulled remote, write to out_path.
    Every sheet merge is checked against the no-shrink canary; the
    function raises AssertionError if any merged sheet is smaller than
    either input.

    Returns counts dict for logging.
    """
    rec_headers, rec_remote = _read_sheet(remote_path, "Recalls")
    _, rec_ours = _read_sheet(ours_path, "Recalls")
    if not rec_headers:
        rec_headers = (
            ["Date", "Source", "Company", "Brand", "Product", "Pathogen",
             "Reason", "Class", "Country", "Region", "Tier", "Outbreak",
             "URL", "Notes"]
        )
    rec_merged_raw = _merge_unique(rec_remote, rec_ours, _dedup_key)
    _assert_no_shrink("Recalls", rec_remote, rec_ours, rec_merged_raw, _dedup_key)
    # A row the REMOTE side REMOVED from Recalls must not come back
    # (2026-10-18). On 2026-10-17 the operator's upload removed two NAFDAC
    # rows and archived two CFS (HK) duplicates; the next writer ("Recall
    # URL agent ... merge attempt 1") was in flight with the pre-upload
    # workbook, lost the push race, and this union appended all four back —
    # still published 16 hours later. Pending has had exactly this guard
    # since 2026-10-02 (below); Recalls never did. A union cannot tell
    # "deleted on purpose" from "not there yet", so the archive decides:
    # an OUR-side row is dropped only when its key is absent from the
    # remote's Recalls AND its URL is on record in the remote's Rejected or
    # Weekly_Rejected. Remote rows are never dropped, and an ours-only row
    # with no archive entry (an ordinary new row from the losing run) still
    # merges. The no-shrink canary checks the raw union, as for Pending.
    _, _rj_rows = _read_sheet(remote_path, "Rejected")
    _, _wj_rows_r = _read_sheet(remote_path, "Weekly_Rejected")
    _rec_archived = {str(r.get("URL") or "").strip().lower()
                     for r in list(_rj_rows) + list(_wj_rows_r)} - {""}
    _rec_remote_keys = {_dedup_key(r) for r in rec_remote}
    rec_merged = [
        r for r in rec_merged_raw
        if _dedup_key(r) in _rec_remote_keys
        or str(r.get("URL") or "").strip().lower() not in _rec_archived
    ]
    _resurrect = len(rec_merged_raw) - len(rec_merged)
    if _resurrect:
        log.warning("xlsx row-union: %d removed Recalls row(s) NOT resurrected "
                    "(absent from remote Recalls, archived on the remote)",
                    _resurrect)
    rec_keys = {_dedup_key(r) for r in rec_merged}

    pen_headers, pen_remote = _read_sheet(remote_path, "Pending")
    _, pen_ours = _read_sheet(ours_path, "Pending")
    if not pen_headers:
        # Audit 2026-05-06 — added RejectedBy column (Phase A counter
        # support). Without this, push-retry conflicts would silently
        # strip the RejectedBy column, breaking the 2-reviewer-rejection
        # delete logic in merge_master.cleanup_orphan_rejected.
        pen_headers = rec_headers + ["ScrapedAt", "Status", "RejectedBy"]
    pen_merged_raw = _merge_unique(pen_remote, pen_ours, _dedup_key)
    # SPECIAL CASE: Pending is filtered against the merged Recalls keys,
    # so it CAN legitimately shrink (a row promoted to Recalls by the
    # remote-winner is correctly dropped from our Pending). The no-shrink
    # canary therefore checks the RAW union, not the post-filter result.
    _assert_no_shrink("Pending (pre-filter)", pen_remote, pen_ours,
                      pen_merged_raw, _dedup_key)
    pen_merged = [r for r in pen_merged_raw if _dedup_key(r) not in rec_keys]

    # ── ONE ROW PER URL (morning fix 2026-11-30) ─────────────────────────
    # THIS UNION IS WHERE THE DUPLICATE WAS MINTED. _merge_unique keys both
    # sides with _dedup_key, and for a NO_STABLE_ID host that key is the
    # CONTENT key, which contains Company. A "row-merged" retry that unions
    # a copy of the sheet carrying the firm with one that does not therefore
    # sees two keys and keeps both rows. Measured 2026-11-30 04:27 on the
    # FSAI Card Factory candy-canes row; see
    # pipeline/_url_identity.collapse_one_row_per_url.
    #
    # Folded AFTER _assert_no_shrink above, so the union invariant is still
    # checked against the raw union and this fold cannot mask a lost row.
    try:
        from pipeline._url_identity import collapse_one_row_per_url
        _pen_before = len(pen_merged)
        pen_merged = collapse_one_row_per_url(pen_merged,
                                              _normalize_url_for_dedup)
        if len(pen_merged) != _pen_before:
            print("  [xlsx_merge] Pending: folded %d duplicate row(s) "
                  "sharing a URL" % (_pen_before - len(pen_merged)))
    except Exception as exc:                                 # noqa: BLE001
        print("  [xlsx_merge] one-row-per-URL fold skipped: %s: %s"
              % (type(exc).__name__, str(exc)[:80]))

    # A row the REMOTE side archived must not come back (2026-10-02). On the
    # night of 2026-10-01 reviewer 1 archived three re-scraped rows whose
    # URLs were already in Weekly_Rejected (FSANZ Sunlife, NCC BM Foods, FDA
    # H-1380-2026); reviewer 2, started from the older checkout, lost the
    # push race and this union put all three back into Pending, where
    # reviewer 3 rejected them a second time. "Remote archived it" means:
    # gone from remote's Pending AND its URL is in remote's Weekly_Rejected.
    # Only OUR-side rows are dropped, and only ones already on record in
    # Weekly_Rejected, so nothing leaves the workbook unrecorded.
    _, _wj_remote_rows = _read_sheet(remote_path, "Weekly_Rejected")
    _remote_rejected = {str(r.get("URL") or "").strip()
                        for r in _wj_remote_rows} - {""}
    _remote_pending = {str(r.get("URL") or "").strip() for r in pen_remote}
    pen_merged = [
        r for r in pen_merged
        if not ((u := str(r.get("URL") or "").strip())
                and u in _remote_rejected and u not in _remote_pending)
    ]

    news_headers, news_remote = _read_sheet(remote_path, "NEWS")
    _, news_ours = _read_sheet(ours_path, "NEWS")
    if not news_headers:
        news_headers = (
            ["Published (UTC)", "Pathogen", "Event", "Source",
             "Title", "Link", "Retrieved (UTC)"]
        )
    news_merged = _merge_unique(news_remote, news_ours, _news_dedup_key)
    _assert_no_shrink("NEWS", news_remote, news_ours, news_merged, _news_dedup_key)

    # ── Weekly_Review (audit 2026-05-06) ──────────────────────────────
    # Pre-2026-05-06 this module silently dropped the Weekly_Review sheet
    # on every push-retry conflict. The xlsx_merge.merge_xlsx_with_remote
    # path created a fresh workbook with only Recalls/Pending/NEWS, so any
    # operator-built or mailer-state Weekly_Review tab was destroyed on
    # the next news-feed or merge-master tick.
    #
    # Now we union both sides by URL+Date dedup (matches the rule that
    # weekly_review_capture.record_promotions uses). Headers come from
    # remote if present, else from ours, else from the Phase B canonical
    # template.
    wr_headers, wr_remote = _read_sheet(remote_path, "Weekly_Review")
    _, wr_ours = _read_sheet(ours_path, "Weekly_Review")
    if not wr_headers:
        # fall back to ours' headers if available
        wr_headers_local, _ = _read_sheet(ours_path, "Weekly_Review")
        if wr_headers_local:
            wr_headers = wr_headers_local
        else:
            # Canonical schema used by pipeline/weekly_review_capture.py
            wr_headers = rec_headers + [
                "DateAdded", "LastUpdated", "LastChecked",
                "Week_Added", "Reviewed",
            ]
    wr_merged_raw = _merge_unique(wr_remote, wr_ours, _wr_dedup_key)
    _assert_no_shrink("Weekly_Review", wr_remote, wr_ours, wr_merged_raw, _wr_dedup_key)
    # ── THE RECALLS RESURRECTION GUARD, FOR ITS COPY TOO (2026-12-27) ──
    # Weekly_Review holds a copy of every row published in the week, and
    # this union had no guard. On 2026-12-27 the operator's upload
    # (b1f02974d) removed nine RappelConso livestock-feed rows from Recalls
    # AND Weekly_Review and archived them; the Spanish gap finder, in flight
    # with the pre-upload workbook, merged ten minutes later (d3f744150) and
    # this union put all nine back into Weekly_Review — where the Sunday
    # review and the weekly report read them. Recalls stayed clean only
    # because of the 2026-10-18 guard above. Same rule, same evidence: an
    # OUR-side Weekly_Review row is dropped only when its key is absent from
    # the remote's Weekly_Review AND its URL is archived on the remote.
    _wr_remote_keys = {_wr_dedup_key(r) for r in wr_remote}
    wr_merged = [
        r for r in wr_merged_raw
        if _wr_dedup_key(r) in _wr_remote_keys
        or str(r.get("URL") or "").strip().lower() not in _rec_archived
    ]
    if len(wr_merged) != len(wr_merged_raw):
        log.warning("xlsx row-union: %d removed Weekly_Review row(s) NOT "
                    "resurrected (absent from remote, archived on the remote)",
                    len(wr_merged_raw) - len(wr_merged))

    # ── Weekly_Rejected (audit 2026-05-12) ────────────────────────────
    # Pre-2026-05-12 this module silently dropped the Weekly_Rejected
    # sheet on every push-retry conflict — same bug class as the
    # 2026-05-06 Weekly_Review case, missed because Weekly_Rejected was
    # added later (audit 2026-05-09) and never propagated here.
    # Observed in production: every gap-finder cascade / news-feed run
    # that hit a non-fast-forward and fell back to xlsx_merge ended with
    # a fresh workbook containing only Recalls/Pending/Weekly_Review/NEWS.
    # The 30-row Weekly_Rejected sheet that claude-check had written
    # minutes earlier was gone after the merge, breaking the operator's
    # Thursday review email.
    #
    # Same union logic and dedup_key as Weekly_Review (URL+Date), since
    # passes and rejects share the same identity rule.
    wj_headers, wj_remote = _read_sheet(remote_path, "Weekly_Rejected")
    _, wj_ours = _read_sheet(ours_path, "Weekly_Rejected")
    if not wj_headers:
        wj_headers_local, _ = _read_sheet(ours_path, "Weekly_Rejected")
        if wj_headers_local:
            wj_headers = wj_headers_local
        else:
            # Canonical schema used by pipeline/weekly_rejected_capture.py
            wj_headers = rec_headers + [
                "DateAdded", "LastUpdated", "LastChecked",
                "Week_Added", "RejectedBy", "RejectionReason", "Reviewed",
            ]
    wj_merged = _merge_unique(wj_remote, wj_ours, _wr_dedup_key)
    _assert_no_shrink("Weekly_Rejected", wj_remote, wj_ours, wj_merged, _wr_dedup_key)

    # ── THE PERMANENT "Rejected" ARCHIVE (added 2026-08-26) ─────────────
    # This function rebuilds the workbook from scratch and creates only the
    # sheets named below it. "Rejected" was never in that list, so every
    # row-merge silently dropped the entire permanent rejection archive.
    #
    # Traced on the live repo: the archive was restored (138 rows) at
    # 2026-08-22 11:44 and was gone at the very next writer. The commits
    # that killed it say "(retry 1, row-merged)" — that is this code path.
    # It had already destroyed the same 138 rows twice before, and each
    # time the loss was invisible: the sheet simply was not in the output.
    #
    # Merged with the same no-shrink assertion as the other audit sheets.
    # "Rejected" is append-only by design — it is where the Thursday wipe
    # moves rows so a rejection survives the reset — so a merge that
    # produces fewer rows than either input is always a bug.
    rj_headers, rj_remote = _read_sheet(remote_path, "Rejected")
    _, rj_ours = _read_sheet(ours_path, "Rejected")
    if not rj_headers:
        rj_headers_local, _ = _read_sheet(ours_path, "Rejected")
        rj_headers = rj_headers_local or (rec_headers + [
            "ScrapedAt", "Status", "RejectedBy", "RejectedAt", "RejectReason"])
    rj_merged = _merge_unique(rj_remote, rj_ours, _wr_dedup_key)
    _assert_no_shrink("Rejected", rj_remote, rj_ours, rj_merged, _wr_dedup_key)

    wb = Workbook()
    rec_ws = wb.active
    rec_ws.title = "Recalls"
    _write_sheet(rec_ws, rec_headers, rec_merged)
    pen_ws = wb.create_sheet("Pending")
    _write_sheet(pen_ws, pen_headers, pen_merged)
    if wr_merged or wr_remote or wr_ours:
        # Only create Weekly_Review if at least one side had data.
        # If both sides had ZERO Weekly_Review rows AND no Weekly_Review
        # sheet existed, don't create an empty one — record_promotions
        # will create it on the next promotion.
        wr_ws = wb.create_sheet("Weekly_Review")
        _write_sheet(wr_ws, wr_headers, wr_merged)
    if wj_merged or wj_remote or wj_ours:
        # Same gating logic as Weekly_Review — only materialize the sheet
        # if at least one side had a row. Empty Weekly_Rejected sheets
        # are recreated by weekly_rejected_capture.record_rejections.
        wj_ws = wb.create_sheet("Weekly_Rejected")
        _write_sheet(wj_ws, wj_headers, wj_merged)
    if rj_merged or rj_remote or rj_ours:
        rj_ws = wb.create_sheet("Rejected")
        _write_sheet(rj_ws, rj_headers, rj_merged)
    news_ws = wb.create_sheet("NEWS")
    _write_sheet(news_ws, news_headers, news_merged)

    # ── BACKSTOP: never drop a sheet this function has not heard of ─────
    # The Rejected loss happened because the output sheet list is
    # hardcoded, so a sheet added anywhere else in the pipeline is deleted
    # by the next merge without a word. Copy across anything present in
    # either input that is not already written, and say so — a new sheet
    # surviving with a log line is recoverable, a new sheet vanishing
    # silently is the bug we just spent three days on.
    _known = set(wb.sheetnames)
    for _src in (remote_path, ours_path):
        try:
            _in = load_workbook(_src, read_only=True, data_only=True)
        except Exception:                                     # noqa: BLE001
            continue
        for _name in _in.sheetnames:
            if _name in _known:
                continue
            _hdr, _rows = _read_sheet(_src, _name)
            if not _hdr:
                continue
            print(f"  [xlsx_merge] carrying over unrecognised sheet "
                  f"{_name!r} ({len(_rows)} rows) from {_src.name} — it is "
                  f"not in this function's output list and would otherwise "
                  f"have been dropped")
            _ws = wb.create_sheet(_name)
            _write_sheet(_ws, _hdr, _rows)
            _known.add(_name)
        _in.close()

    wb.save(out_path)

    counts = {
        "recalls_remote": len(rec_remote),
        "recalls_ours":   len(rec_ours),
        "recalls_merged": len(rec_merged),
        "pending_remote": len(pen_remote),
        "pending_ours":   len(pen_ours),
        "pending_merged": len(pen_merged),
        "weekly_review_remote": len(wr_remote),
        "weekly_review_ours":   len(wr_ours),
        "weekly_review_merged": len(wr_merged),
        "weekly_rejected_remote": len(wj_remote),
        "weekly_rejected_ours":   len(wj_ours),
        "weekly_rejected_merged": len(wj_merged),
        "news_remote":    len(news_remote),
        "news_ours":      len(news_ours),
        "news_merged":    len(news_merged),
    }
    log.info("xlsx merge: %s", counts)
    return counts


# ---------------------------------------------------------------------------
# CLI for use from inside YAML retry blocks:
#     python -m pipeline.xlsx_merge <remote_path> <ours_path> <out_path>
# ---------------------------------------------------------------------------
def _cli() -> int:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
    if len(sys.argv) != 4:
        print("usage: python -m pipeline.xlsx_merge <remote> <ours> <out>",
              file=sys.stderr)
        return 2
    try:
        counts = merge_xlsx_with_remote(
            Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]),
        )
    except AssertionError as ae:
        # Canary tripped — exit with a distinctive code so the caller
        # (YAML retry block) can distinguish "no-shrink violation" from
        # other failures.
        print(f"CANARY: {ae}", file=sys.stderr)
        return 3
    print(f"merged: Recalls={counts['recalls_merged']} "
          f"Pending={counts['pending_merged']} NEWS={counts['news_merged']}")
    return 0


if __name__ == "__main__":
    sys.exit(_cli())
