# -*- coding: utf-8 -*-
"""tools/probe_all_sources reports each collector truthfully and never writes.

2026-11-29: nine official collectors were silent for 223-326 days while their
workflows exited green. The probe must call each fetcher, tell WORKING from
EMPTY / ERROR / TIMEOUT, count URLs on the regulator's own domain, and never
let one broken source stop the pass.
"""
import time
from datetime import datetime, timezone
from types import SimpleNamespace

from tools.probe_all_sources import (EMPTY, ERROR, TIMEOUT, WORKING,
                                     probe_one, to_markdown)


def _src(fetcher, domain="caa.go.jp"):
    return SimpleNamespace(code="xx", name_en="Testland", authority_short="TA",
                           region="Asia", fetcher=fetcher,
                           authority_domain=domain)


def _rec(url, day):
    return SimpleNamespace(url=url, published=datetime(2026, 11, day,
                                                       tzinfo=timezone.utc))


def _accept(r):
    return {"verdict": "accept" if "recall" in r.url else "reject"}


def test_working_source_counts_official_urls_and_accepted_rows():
    recs = [_rec("https://www.recall.caa.go.jp/result/detail.php?rcl=1", 26),
            _rec("https://news.example.com/recall/2", 27),
            _rec("https://www.caa.go.jp/other", 20)]
    r = probe_one(_src(lambda: recs), _accept, timeout=5)
    assert r["verdict"] == WORKING
    assert (r["fetched"], r["official"], r["accepted"]) == (3, 2, 2)
    assert r["newest"] == "2026-11-27"


def test_an_empty_answer_is_reported_as_empty_not_working():
    r = probe_one(_src(lambda: []), _accept, timeout=5)
    assert r["verdict"] == EMPTY and r["fetched"] == 0


def test_a_raising_fetcher_is_an_error_and_does_not_propagate():
    def boom():
        raise RuntimeError("403 Forbidden")
    r = probe_one(_src(boom), _accept, timeout=5)
    assert r["verdict"] == ERROR and "403" in r["error"]


def test_a_hanging_fetcher_times_out():
    r = probe_one(_src(lambda: time.sleep(3) or []), _accept, timeout=1)
    assert r["verdict"] == TIMEOUT


def test_markdown_lists_broken_sources_first():
    rows = [dict(code="a", name="A", authority="A", region="X", fetched=5,
                 official=5, accepted=2, newest="2026-11-28", verdict=WORKING,
                 last_row="2026-11-27"),
            dict(code="b", name="B", authority="B", region="X", fetched=0,
                 official=0, accepted=0, newest="", verdict=ERROR,
                 error="403", last_row="2026-01-07")]
    md = to_markdown(rows, "2026-11-29")
    assert "1 working · 0 empty · 1 error" in md
    assert md.index("| ERROR |") < md.index("| WORKING |")
