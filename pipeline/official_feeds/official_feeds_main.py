"""
Official-feed collector orchestrator.

Usage:
  python -m pipeline.official_feeds.main --source uk --dry-run
  python -m pipeline.official_feeds.main --source ireland --max-age-days 14

Flow per source:
  1. fetch()        — pull structured records from authority API/RSS/HTML
  2. age filter     — keep records published within --max-age-days
  3. classify       — tier via gap_finder rules on the clean hazard text
  4. dedup          — exact match on source_id (authority notation)
  5. xlsx append    — Pending rows in docs/data/recalls.xlsx
"""

from __future__ import annotations

import re

import argparse
from datetime import datetime, timezone

from .base import get, all_codes
from .classify import classify_record


def run_source(code: str, max_age_days: int = 14, dry_run: bool = False,
               xlsx_path: str = "docs/data/recalls.xlsx") -> dict:
    src = get(code)
    print(f"=== AFTS Official-Feed Collector ({code}/{src.name_en}) "
          f"started {datetime.now(timezone.utc).isoformat()} ===")
    print(f"  authority: {src.authority_short}")
    print(f"  xlsx:      {xlsx_path}")
    print(f"  dry-run:   {dry_run}")

    print("\n=== Stage 1: Fetch official feed ===")
    records = src.fetcher()
    print(f"  official records: {len(records)}")
    for rec in records:
        if not rec.region:
            rec.region = src.region

    # Stage 1b: Google News supplement (insurance against flaky official feeds)
    if src.gnews_authority:
        print("\n=== Stage 1b: Google News supplement ===")
        from .gnews import fetch_gnews
        gn = fetch_gnews(
            authority=src.gnews_authority,
            country_code=records[0].country_code if records else src.code[:2],
            country_name=src.name_en,
            authority_short=src.authority_short,
            pathogen_terms=list(src.gnews_terms),
            hl=src.gnews_hl, gl=src.gnews_gl, ceid=src.gnews_ceid,
            days_back=src.gnews_days_back,
            country_keywords=src.gnews_country_keywords,
            country_domains=src.gnews_country_domains,
            block_title_keywords=src.gnews_block_title_keywords,
            use_description=src.gnews_use_description,
            authority_aliases=src.gnews_authority_aliases,
        )
        records = _merge_dedup(records, gn)
        for rec in records:
            if not rec.region:
                rec.region = src.region
        print(f"  combined after merge+dedup: {len(records)}")

    print("\n=== Stage 2: Age filter ===")
    now = datetime.now(timezone.utc)
    kept = []
    too_old = no_date = 0
    for rec in records:
        age = rec.age_days(now)
        if age is None:
            no_date += 1
            kept.append(rec)          # keep undated; authority listing is recent
        elif age <= max_age_days:
            kept.append(rec)
        else:
            too_old += 1
    print(f"  kept: {len(kept)}  (too old: {too_old}, no date: {no_date})")

    print("\n=== Stage 3: Classify ===")
    accepted = []
    rejected = 0
    for rec in kept:
        c = classify_record(rec)
        tag = f"{c['verdict']}/{c['category']}"
        tier = c["tier"]
        short = (rec.title or "")[:60]
        print(f"  [{tag} tier={tier} m={c['matched']!r}] {short}")
        if c["verdict"] == "accept":
            rec.raw["_tier"] = tier
            rec.raw["_category"] = c["category"]
            rec.raw["_matched"] = c["matched"]
            accepted.append(rec)
        else:
            rejected += 1
    print(f"  accepted: {len(accepted)}, rejected: {rejected}")

    # ── Stage 3b: Resolve authority URLs for GNews-surfaced accepts ──
    # For every accepted record whose source_id starts with "GN-" (came
    # from Google News, not the official feed), follow the news article
    # and try to extract the regulator's own URL from the article body.
    # If found, rec.url is REPLACED with the authority URL — that's the
    # one stored in Pending. If not found, rec.url keeps the news URL
    # but is flagged so the operator can resolve manually.
    if accepted and src.authority_domain:
        print("\n=== Stage 3b: Resolve authority URLs ===")
        import re as _re
        pat = _re.compile(src.authority_url_pattern) if src.authority_url_pattern else None

        # Route to the market-specific AI agent if this source is wired to one
        use_agent = bool(src.market_agent and src.regulator_code)
        if use_agent:
            if src.market_agent == "north_america":
                from .agents.north_america import find_url as agent_find_url
                print(f"  [Agent] AFTS North America Recall Agent "
                      f"(regulator: {src.regulator_code})")
            else:
                # Unknown market agent — fall back to legacy path
                use_agent = False
                print(f"  [WARN] unknown market_agent {src.market_agent!r}, "
                      f"falling back to legacy resolver")

        if not use_agent:
            from .url_resolver import resolve_authority_url

        resolved = unresolved = 0
        for rec in accepted:
            if not rec.source_id.startswith("GN-"):
                continue   # official-feed records already have authority URL
            news_url = rec.url
            pub_iso = (rec.published.strftime("%Y-%m-%d")
                       if rec.published else "")

            if use_agent:
                auth_url = agent_find_url(rec.title, src.regulator_code)
            else:
                auth_url = resolve_authority_url(
                    news_url, rec.title, src.authority_domain, pat,
                    bulk_index_queries=src.bulk_index_queries,
                    authority_short=src.authority_short,
                    published_iso=pub_iso)

            if auth_url:
                rec.raw["_news_url"] = news_url   # keep original for audit
                rec.url = auth_url
                resolved += 1
                print(f"  ✓ {auth_url[:90]}")
            else:
                rec.raw["_news_url"] = news_url
                rec.raw["_pending_no_auth_url"] = True
                unresolved += 1
                print(f"  ✗ no {src.authority_domain} URL — "
                      f"{rec.title[:60]}")
        print(f"  resolved: {resolved}, unresolved (kept news URL + flag): {unresolved}")

    # ── Stage 3c: Authority / news-mirror / recency guard ───────────────
    # Stage 3b flags GNews rows it could NOT resolve to an official regulator
    # URL (_pending_no_auth_url=True) but historically did nothing to enforce
    # that flag — Stage 4 appended them anyway, with the news URL intact. That
    # is how news-site articles (castanet.net, themalaysianreserve.com,
    # torontosun.com, meatpoultry.com, freshplaza.com, …) and months-old
    # recalls reached Pending and then subscriber alerts.
    #
    # Run every accepted record through the shared, self-contained
    # check_gap_finder_row guard (stdlib only — cannot fail to import). It:
    #   • rejects non-regulator / news hosts via an allowlist (drops news sites
    #     even when no blocklist names them),
    #   • applies a recall-DATE age gate against `published` (drops stale
    #     recalls surfaced months later — the Stage-2 filter only covers rows
    #     that HAVE a date, and undated GNews rows slip past it),
    #   • drops regulator homepage / generic-index URLs with no specific alert.
    # Records that fail are removed from `accepted` and never written.
    try:
        from pipeline._gap_finder_guards import check_gap_finder_row
    except Exception as _e:           # pragma: no cover - guard must never crash the run
        check_gap_finder_row = None
        print(f"  [WARN] gap-finder guard unavailable ({_e}); skipping Stage 3c")
    if check_gap_finder_row is not None and accepted:
        print("\n=== Stage 3c: Authority / news / recency guard ===")
        guarded, dropped = [], 0
        for rec in accepted:
            guard_row = {
                "URL": rec.url,
                "Date": (rec.published.strftime("%Y-%m-%d")
                         if rec.published else ""),
                "Company": rec.company,
                "Product": rec.product or rec.title,
            }
            ok, reason, note = check_gap_finder_row(guard_row)
            if note:
                print(f"  [note] {note}")
            if ok:
                rec.company = guard_row.get("Company", rec.company)
                guarded.append(rec)
            else:
                dropped += 1
                print(f"  ✗ dropped [{rec.source_id}] {reason} — "
                      f"{(rec.company or rec.title)[:50]}")
        print(f"  kept: {len(guarded)}, dropped: {dropped}")
        accepted = guarded

    print("\n=== Stage 4: Write to xlsx ===")
    appended = skipped = 0
    if dry_run:
        print(f"  DRY RUN — would append {len(accepted)} pending")
        for rec in accepted:
            print(f"    + [{rec.source_id}] {rec.company} | {rec.product or rec.title[:40]} "
                  f"| tier {rec.raw.get('_tier')}")
    else:
        appended, skipped = _append_xlsx(accepted, xlsx_path)
        print(f"  appended: {appended}, skipped (dupe): {skipped}")

    print("\n" + "=" * 60)
    print("RUN SUMMARY")
    print("=" * 60)
    print(f"  source:            {code} ({src.name_en})")
    print(f"  total candidates:  {len(records)}")
    print(f"  after age filter:  {len(kept)}")
    print(f"  accepted:          {len(accepted)}")
    print(f"  rejected:          {rejected}")
    print(f"  → appended:        {appended}")
    print(f"  → skipped (dupe):  {skipped}")
    print("=" * 60)
    print(f"✓ {code} completed\n")
    return {"candidates": len(records), "accepted": len(accepted),
            "appended": appended, "skipped": skipped}


def _merge_dedup(official: list, gnews: list) -> list:
    """
    Merge official + Google News records. Official records win. Drop a
    Google News record if its title is near-duplicate (Jaccard >= 0.6 on
    word sets) of any official record — the authority record is cleaner.
    """
    def words(s: str) -> set:
        return {w for w in "".join(
            c.lower() if c.isalnum() else " " for c in (s or "")
        ).split() if len(w) > 2}

    official_word_sets = [words(r.title) for r in official]
    merged = list(official)
    for g in gnews:
        gw = words(g.title)
        if not gw:
            continue
        dup = False
        for ow in official_word_sets:
            if not ow:
                continue
            inter = len(gw & ow)
            union = len(gw | ow)
            if union and inter / union >= 0.5:
                dup = True
                break
        if not dup:
            merged.append(g)
    return merged


def _append_xlsx(records, xlsx_path):
    """
    Append accepted records as rows on the 'Pending' sheet, matching the
    exact AFTS schema. Dedup on URL against BOTH Pending and Recalls sheets
    (don't re-add something already pending or already promoted).

    URL comparison is case-insensitive + whitespace-stripped, matching the
    convention used by `pipeline.xlsx_merge._dedup_key` and
    `pipeline.merge_master._dedup_key`. Without this, a row written here
    with mixed-case URL collides with an existing lowercased remote URL
    only at merge time — that produces an intra-union shrink (e.g.
    103 → 102) which trips the xlsx_merge no-shrink CANARY and aborts
    safe_push entirely. Root cause of the 2026-06-15 NA-collector CI
    failure on the "Pending (pre-filter) merge would shrink (102 < ...)"
    assertion.
    """
    import openpyxl
    try:
        wb = openpyxl.load_workbook(xlsx_path)
    except FileNotFoundError:
        print(f"  [WARN] {xlsx_path} not found — skipping write")
        return 0, 0

    if "Pending" not in wb.sheetnames:
        print("  [WARN] no 'Pending' sheet — skipping write")
        return 0, 0
    ws = wb["Pending"]
    header = [c.value for c in ws[1]]

    # Collect existing URLs from Pending + Recalls for dedup.
    # IMPORTANT: lowercase + strip to match xlsx_merge._dedup_key.
    existing_urls = set()
    for sheet_name in ("Pending", "Recalls"):
        if sheet_name not in wb.sheetnames:
            continue
        sh = wb[sheet_name]
        sh_header = [c.value for c in sh[1]]
        try:
            url_idx = sh_header.index("URL")
        except ValueError:
            continue
        for row in sh.iter_rows(min_row=2):
            v = row[url_idx].value
            if v:
                existing_urls.add(str(v).strip().lower())

    appended = skipped = 0
    for rec in records:
        url_key = (rec.url or "").strip().lower()
        if url_key and url_key in existing_urls:
            skipped += 1
            continue
        ws.append(_row_for(rec, header))
        # Add lowercased key to prevent intra-batch case-variant duplicates
        # (the Google-News supplement can return the same article twice
        # under different query branches with slightly different casing in
        # query parameters or redirect chains).
        if url_key:
            existing_urls.add(url_key)
        appended += 1
    if appended:
        wb.save(xlsx_path)
    return appended, skipped


_CLASS_MAP = {"recall": "Recall", "allergy": "Alert", "action": "Alert"}

_PATHOGEN_DISPLAY = {
    "salmonella": "Salmonella", "salmonell": "Salmonella",
    "listeria": "Listeria", "listeria monocytogenes": "Listeria monocytogenes",
    "stec": "STEC", "e.coli": "E. coli", "e. coli": "E. coli",
    "cereulide": "Cereulide (Bacillus cereus)",
    "botulism": "Clostridium botulinum", "clostridium": "Clostridium botulinum",
    "hepatitis": "Hepatitis", "norovirus": "Norovirus",
    "campylobacter": "Campylobacter",
    "aflatoxin": "Aflatoxin", "aflatoksiini": "Aflatoxin",
    "ochratoxin": "Ochratoxin", "okratoksiini": "Ochratoxin",
    "hometoksiini": "Mycotoxin", "mycotoxin": "Mycotoxin",
}


def _pathogen_name(rec) -> str:
    """Human-readable pathogen for the Pathogen column."""
    matched = (rec.raw.get("_matched") or "").lower().strip()
    if matched in _PATHOGEN_DISPLAY:
        return _PATHOGEN_DISPLAY[matched]
    if matched:
        # A needle that carries no Latin letter can never reach a subscriber
        # alert: every token in tools/alert_vocab.py is Latin, and the
        # matcher compares on word boundaries, so a Japanese, Chinese,
        # Korean, Thai, Greek, Cyrillic or Arabic needle matches nothing.
        # Writing it into Pathogen does not hold information the row lacks —
        # the row's own Reason already carries the mapped English hazard —
        # it only converts a clean "Pathogen is empty" hold into an
        # "unreachable hazard" rejection, which is how CAA 00000036244
        # (カビによる汚染 — mould, explicitly in scope) was thrown away on
        # 2026-12-04 under the Pathogen 'カヒ'. Fall through instead.
        # (morning fix 2026-12-05)
        if re.search(r"[A-Za-z]", matched):
            return matched.title()
    cat = rec.raw.get("_category", "")
    return "Mycotoxin" if cat == "microbial_toxin" else "Pathogen"


def _row_for(rec, header):
    """Map a Record to a row in the exact order of the Pending sheet header."""
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    prov = []
    if rec.source_id:
        prov.append(f"source_id={rec.source_id}")
    if rec.raw.get("gnews_query"):
        prov.append(f"[via Google News: {rec.raw['gnews_query']}]")
    else:
        prov.append("[via official-feed collector]")
    # Audit trail: when URL resolution rewrote the URL from news →
    # authority, keep the original news URL in Notes so the operator can
    # cross-check during review.
    if rec.raw.get("_news_url") and rec.raw["_news_url"] != rec.url:
        prov.append(f"[news_src={rec.raw['_news_url']}]")
    if rec.raw.get("notes_extra"):
        prov.append(rec.raw["notes_extra"])
    notes = " ".join(prov)

    # Status flag: if URL resolution found no authority URL for a GNews
    # accept, mark the row so the operator can manually find the regulator
    # link before promotion. Pipeline correctly identified the recall but
    # couldn't resolve the authoritative URL — needs human assist.
    status = ("pending_no_auth_url" if rec.raw.get("_pending_no_auth_url")
              else "pending_gap")

    mapping = {
        "Date": rec.published.strftime("%Y-%m-%d") if rec.published else "",
        "Source": rec.authority,
        "Company": rec.company,
        "Brand": rec.company,
        "Product": rec.product or rec.title,
        # A source that already mapped its native hazard onto the register's
        # English vocabulary (CAA portal, 2026-11-29) keeps that wording —
        # the matched classifier term drops detail such as "(metal)".
        "Pathogen": rec.raw.get("hazard_en") or _pathogen_name(rec),
        "Reason": rec.raw.get("reason_en") or rec.hazard or rec.title,
        "Class": rec.recall_class or _CLASS_MAP.get(rec.alert_type, "Recall"),
        "Country": rec.country_name,
        "Region": rec.region,
        "Tier": rec.raw.get("_tier"),
        "Outbreak": rec.outbreak or 0,
        "URL": rec.url,
        "Notes": notes,
        "ScrapedAt": now_iso,
        "Status": status,
        "RejectedBy": None,
    }
    return [mapping.get(col, "") for col in header]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", required=True,
                    help=f"one of: {', '.join(all_codes())}")
    ap.add_argument("--max-age-days", type=int, default=14)
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--xlsx", default="docs/data/recalls.xlsx")
    args = ap.parse_args()
    run_source(args.source, max_age_days=args.max_age_days,
               dry_run=args.dry_run, xlsx_path=args.xlsx)


if __name__ == "__main__":
    main()
