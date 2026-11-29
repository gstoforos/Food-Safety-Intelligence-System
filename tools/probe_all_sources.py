#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Run every official-feed collector once, live, and say which ones work.

    python3 -m tools.probe_all_sources                 # all registered sources
    python3 -m tools.probe_all_sources --only japan,colombia
    python3 -m tools.probe_all_sources --markdown out.md --json out.json

WHY (2026-11-29)
----------------
"I want all agents from all countries in one pass, test also" — operator.

The register said nine official collectors (ANMAT, INVIMA, COFEPRIS, MSP,
MFDS, VFA, FDA PH, NCC, COMESA) had produced nothing for 223-326 days, while
every collector workflow exited green. A green run is not evidence that a
source works: a fetcher that gets a WAF page, a JS shell or an empty list
returns [] and the job still succeeds. This probe asks each fetcher directly
and reports, per source:

    fetched    records the regulator's own feed returned (GNews NOT used —
               this measures the official feed, not the news fallback)
    official   how many of those carry a URL on the regulator's own domain
    accepted   how many pass the same classifier the collector uses
    newest     the newest publication date among them
    last row   the newest Date this source has in the published register
    verdict    WORKING (fetched > 0) / EMPTY (ran, returned nothing) /
               ERROR (raised) / TIMEOUT

It writes nothing to docs/data. It is read-only by construction: it calls
each FeedSource.fetcher and classify_record, never run_source.
"""
from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import sys
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

WORKING, EMPTY, ERROR, TIMEOUT = "WORKING", "EMPTY", "ERROR", "TIMEOUT"


def _host_ok(url: str, domain: str) -> bool:
    from urllib.parse import urlparse
    if not url or not domain:
        return False
    host = (urlparse(url).hostname or "").lower()
    d = domain.lower().lstrip(".")
    return host == d or host.endswith("." + d) or host.endswith(d)


def probe_one(src, classify, timeout: int) -> dict:
    """Run one source's fetcher in a worker thread; never raises."""
    out = dict(code=src.code, name=src.name_en, authority=src.authority_short,
               region=src.region, fetched=0, official=0, accepted=0,
               newest="", sample="", verdict=EMPTY, error="")
    pool = cf.ThreadPoolExecutor(max_workers=1)
    fut = pool.submit(src.fetcher)
    try:
        recs = fut.result(timeout=timeout) or []
    except cf.TimeoutError:
        out.update(verdict=TIMEOUT, error="no answer in %ds" % timeout)
        pool.shutdown(wait=False, cancel_futures=True)
        return out
    except Exception as exc:                               # noqa: BLE001
        out.update(verdict=ERROR,
                   error=("%s: %s" % (type(exc).__name__, exc))[:200],
                   trace=traceback.format_exc(limit=3)[-600:])
        pool.shutdown(wait=False)
        return out
    pool.shutdown(wait=False)
    out["fetched"] = len(recs)
    dom = getattr(src, "authority_domain", "") or ""
    dates = []
    for r in recs:
        if _host_ok(getattr(r, "url", ""), dom):
            out["official"] += 1
        try:
            if classify(r).get("verdict") == "accept":
                out["accepted"] += 1
        except Exception:                                  # noqa: BLE001
            pass
        if getattr(r, "published", None):
            dates.append(r.published.date().isoformat())
    if dates:
        out["newest"] = max(dates)
    if recs:
        out["sample"] = getattr(recs[0], "url", "")[:160]
        out["verdict"] = WORKING
    return out


def last_published(path: Path) -> dict:
    """Newest Date per Source label in the Recalls sheet."""
    from openpyxl import load_workbook
    if not path.exists():
        return {}
    wb = load_workbook(path, read_only=True, data_only=True)
    it = wb["Recalls"].iter_rows(values_only=True)
    hdr = [str(c or "") for c in next(it)]
    i_s, i_d = hdr.index("Source"), hdr.index("Date")
    best: dict = {}
    for r in it:
        s, d = r[i_s], str(r[i_d] or "")[:10]
        if s and d and d > best.get(s, ""):
            best[s] = d
    wb.close()
    return best


def _register_label(res: dict, last: dict) -> str:
    """Best-effort match of a feed source to its published Source label."""
    a = (res.get("authority") or "").lower()
    for label, d in last.items():
        l = label.lower()
        if a and (l.startswith(a.split(" /")[0].split(" ")[0]) or a in l):
            return d
    return ""


def to_markdown(results: list, today: str) -> str:
    order = {ERROR: 0, TIMEOUT: 1, EMPTY: 2, WORKING: 3}
    rows = sorted(results, key=lambda r: (order.get(r["verdict"], 9),
                                          r.get("region", ""), r["code"]))
    n = {v: sum(1 for r in results if r["verdict"] == v)
         for v in (WORKING, EMPTY, ERROR, TIMEOUT)}
    lines = [
        "# Official-feed probe — %s" % today, "",
        "**%d sources** · %d working · %d empty · %d error · %d timeout"
        % (len(results), n[WORKING], n[EMPTY], n[ERROR], n[TIMEOUT]), "",
        "| Verdict | Source | Region | Fetched | Official URL | Accepted "
        "| Newest fetched | Last published row | Note |",
        "|---|---|---|---:|---:|---:|---|---|---|",
    ]
    for r in rows:
        lines.append("| %s | %s (%s) | %s | %d | %d | %d | %s | %s | %s |" % (
            r["verdict"], r["name"], r["authority"], r.get("region", ""),
            r["fetched"], r["official"], r["accepted"], r["newest"] or "—",
            r.get("last_row") or "—",
            (r.get("error") or r.get("sample") or "").replace("|", "/")[:90]))
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", default="", help="comma-separated source codes")
    ap.add_argument("--timeout", type=int, default=240,
                    help="seconds per source (default 240)")
    ap.add_argument("--workers", type=int, default=6)
    ap.add_argument("--markdown", metavar="PATH")
    ap.add_argument("--json", metavar="PATH")
    args = ap.parse_args(argv)

    from pipeline.official_feeds.base import all_codes, get
    from pipeline.official_feeds.classify import classify_record

    codes = all_codes()
    if args.only:
        want = {c.strip().lower() for c in args.only.split(",") if c.strip()}
        codes = [c for c in codes if c in want]
    print("probing %d official-feed source(s): %s" % (len(codes), ", ".join(codes)))

    results = []
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        futs = {ex.submit(probe_one, get(c), classify_record, args.timeout): c
                for c in codes}
        for f in cf.as_completed(futs):
            r = f.result()
            print("  %-8s %-14s fetched=%-3d official=%-3d accepted=%-3d newest=%s %s"
                  % (r["verdict"], r["code"], r["fetched"], r["official"],
                     r["accepted"], r["newest"] or "-", r.get("error", "")[:80]))
            results.append(r)

    last = last_published(ROOT / "docs" / "data" / "recalls.xlsx")
    for r in results:
        r["last_row"] = _register_label(r, last)

    today = dt.date.today().isoformat()
    md = to_markdown(results, today)
    print("\n" + md)
    if args.markdown:
        Path(args.markdown).write_text(md, encoding="utf-8")
    if args.json:
        Path(args.json).write_text(json.dumps(results, ensure_ascii=False,
                                              indent=1), encoding="utf-8")
    return 0                       # a report, not a gate: never fails the run


if __name__ == "__main__":
    raise SystemExit(main())
