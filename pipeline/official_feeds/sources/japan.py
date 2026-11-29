"""
Japan source — Consumer Affairs Agency (CAA) + Ministry of Health,
Labour and Welfare (MHLW).

Japan's consolidated food-recall portal is hosted by the Consumer
Affairs Agency at recall.caa.go.jp. Its food listing
(result/index.php?screenkbn=01&category=1) is server-rendered HTML and is
read directly since 2026-11-29 (fetch_caa_portal); the earlier note that
"results pages are JS-rendered" was wrong for that listing. MHLW publishes
English food-safety alerts at mhlw.go.jp/english/.

GNews supplement (regulator-only filter on caa.go.jp / mhlw.go.jp)
carries most of the load — similar to the FSIS pattern for the US.
"""

from __future__ import annotations

import re
import time
from datetime import datetime, timezone
from urllib.parse import urljoin

from bs4 import BeautifulSoup
import requests

from ..base import Record, FeedSource, register
from ..fetch import DEFAULT_HEADERS

LISTING_URLS = (
    "https://www.mhlw.go.jp/english/topics/foodsafety/",          # English food-safety topics
    "https://www.caa.go.jp/en/policy/consumer_safety/recall/",    # CAA English recall page
)
BASE = "https://www.mhlw.go.jp"

_DETAIL_TIMEOUT = 8
_DETAIL_CAP = 20

_DATE_RE = re.compile(r"(\d{4})[-./](\d{1,2})[-./](\d{1,2})")


def _parse_date(text: str):
    if not text:
        return None
    m = _DATE_RE.search(text)
    if not m:
        return None
    try:
        return datetime(int(m.group(1)), int(m.group(2)),
                        int(m.group(3)), tzinfo=timezone.utc)
    except (KeyError, ValueError):
        return None


def _clean_title(t: str) -> str:
    if not t:
        return ""
    return re.sub(r"\s+", " ", t).strip(" |·-—")


# ── Resilient fetch (audit 2026-06-30) ──────────────────────────────────────
# These authority hosts were fetched with plain `requests` at a 15s timeout —
# no TLS impersonation, no retry — so they failed from GitHub-Actions IPs:
# connect-timeouts (mfds.go.kr, vfa.gov.vn) and WAF 403s (caa.go.jp,
# fda.gov.ph). Route through curl_cffi Chrome-131 TLS (clears many WAF 403s)
# with a longer timeout + retries, falling back to plain requests if curl_cffi
# is unavailable. A true geo/IP block may still fail — that needs an in-region
# proxy, not a header tweak.
try:
    from curl_cffi import requests as _cffi  # type: ignore
    _IMPERSONATE = "chrome131"
except Exception:  # noqa: BLE001
    _cffi = None
    _IMPERSONATE = None

_LISTING_TIMEOUT = 30
_LISTING_RETRIES = 3


def _http_get(url: str, *, timeout: int, retries: int, label: str) -> str | None:
    """GET `url` with Chrome-131 TLS impersonation + retries; None on failure."""
    last = None
    for i in range(retries):
        try:
            if _cffi is not None:
                r = _cffi.get(url, headers=DEFAULT_HEADERS, timeout=timeout,
                              impersonate=_IMPERSONATE)
            else:
                r = requests.get(url, headers=DEFAULT_HEADERS, timeout=timeout)
            r.raise_for_status()
            return r.text
        except Exception as e:  # noqa: BLE001
            last = e
            if i + 1 < retries:
                time.sleep(2 * (i + 1))
    print(f"  [WARN] {label} fetch failed: {url} — {last}")
    return None


def _try_fetch(url: str) -> str | None:
    return _http_get(url, timeout=_LISTING_TIMEOUT,
                     retries=_LISTING_RETRIES, label="CAA/MHLW")


def _fetch_detail(url: str):
    html = _http_get(url, timeout=_DETAIL_TIMEOUT, retries=1,
                     label="CAA/MHLW detail")
    if not html:
        return "", None
    soup = BeautifulSoup(html, "html.parser")
    page_title = soup.title.get_text(strip=True) if soup.title else ""
    title_clean = re.split(r"\s*\|\s*", page_title, maxsplit=1)[0].strip()
    for tag in soup(["script", "style", "nav", "header", "footer",
                     "noscript", "aside"]):
        tag.decompose()
    body = (soup.find("article") or soup.find("main")
            or soup.body or soup).get_text(" ", strip=True)
    body = re.sub(r"\s+", " ", body)
    return (title_clean + " " + body[:400]).strip(), _parse_date(body)


# ── CAA recall portal listing (2026-11-29) ──────────────────────────────────
# The consolidated portal's food listing is plain server-rendered HTML — a
# <table> whose rows carry カテゴリー / 画像 / 件名 / 掲載日 / 対応開始日, with
# the 件名 linking to result/detail.php?rcl=<11-digit id>&screenkbn=01.
# The old LISTING_URLS read only English topic pages that never list the
# notices, so between 2026-11-18 and 2026-11-26 four batches of CAA recalls
# (rcl 36138-36201) had to be added by hand in the morning pass. This reads
# the listing itself, one record per rcl, and maps the detail page's Japanese
# reason onto the register's English hazard vocabulary — the classifier,
# the publish gate and the alert vocabulary all work in English, and the
# gap-finder lexicon reads Japanese for pathogens and mould but not for
# 異物 (foreign matter) or フグ (pufferfish fry).
CAA_LISTING_URL = ("https://www.recall.caa.go.jp/result/index.php"
                   "?screenkbn=01&category=1")
CAA_DETAIL_FMT = ("https://www.recall.caa.go.jp/result/detail.php"
                  "?rcl={rcl}&screenkbn=01")
_RCL_RE = re.compile(r"detail\.php\?rcl=(\d{6,})")
_JP_DATE_RE = re.compile(r"(\d{4})\s*[/年.-]\s*(\d{1,2})\s*[/月.-]\s*(\d{1,2})")
_TITLE_RE = re.compile(r"^(?P<company>.*?)「(?P<product>.+?)」(?P<rest>.*)$")
_CAA_DETAIL_CAP = 30

# (Japanese markers, English hazard). Order matters: the first group whose
# marker occurs in the reason text wins, so specific pathogens come before
# generic contamination words. A reason that matches nothing (labelling,
# best-before misprint, undeclared allergen, colour/flavour complaints,
# radiocaesium — an open scope question, 2026-11-24) maps to "" and the
# record keeps its Japanese reason, which the classifier rejects.
_CAA_HAZARDS = (
    (("リステリア",), "Listeria monocytogenes"),
    (("サルモネラ",), "Salmonella"),
    (("腸管出血性大腸菌", "O157", "O26", "O111"), "STEC (Shiga toxin-producing E. coli)"),
    (("ボツリヌス",), "Clostridium botulinum"),
    (("セレウス", "セレウリド"), "Bacillus cereus"),
    (("ノロウイルス",), "Norovirus"),
    (("黄色ブドウ球菌", "エンテロトキシン"), "Staphylococcus aureus enterotoxin"),
    (("ヒスタミン",), "Histamine"),
    (("貝毒", "麻痺性"), "Shellfish toxin (PSP)"),
    (("アフラトキシン",), "Aflatoxins"),
    (("フグ", "ふぐ"), "Foreign material (suspected juvenile pufferfish)"),
    (("残留農薬", "農薬"), "Pesticide residue exceeding limit"),
    (("カビ", "かび", "真菌"), "Mold"),
)
_CAA_FOREIGN = (
    (("金属",), "Foreign material (metal)"),
    (("ガラス",), "Foreign material (glass)"),
    (("プラスチック", "樹脂", "ビニール"), "Foreign material (plastic)"),
    (("ゴム",), "Foreign material (rubber)"),
    (("小石", "石片", "石粒"), "Foreign material (stone)"),
    (("虫", "昆虫"), "Foreign material (pest)"),
)


def map_caa_hazard(text: str) -> str:
    """English hazard for a CAA reason, or "" when it is out of scope / unknown.

    A foreign-matter notice ("異物") maps to the material it names, else to the
    generic "Foreign material". Labelling, date and allergen notices map to ""
    even if a pathogen word appears elsewhere on the page, because their 回収
    reason is the label, not the food."""
    t = text or ""
    for marks, en in _CAA_HAZARDS:
        if any(m in t for m in marks):
            return en
    if "異物" in t:
        for marks, en in _CAA_FOREIGN:
            if any(m in t for m in marks):
                return en
        return "Foreign material"
    return ""


def _jp_date(text: str):
    m = _JP_DATE_RE.search(text or "")
    if not m:
        return None
    try:
        return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)),
                        tzinfo=timezone.utc)
    except ValueError:
        return None


def parse_caa_listing(html: str) -> list[dict]:
    """One dict per rcl on the listing page, in page order.

    Keys: rcl, url, title, company, product, action, posted (datetime|None),
    started (datetime|None). The first date in a row is 掲載日 (posted), the
    second 対応開始日 (response start) — the column order of the table."""
    soup = BeautifulSoup(html or "", "html.parser")
    out: list[dict] = []
    seen: set[str] = set()
    for a in soup.find_all("a", href=True):
        m = _RCL_RE.search(a["href"])
        if not m:
            continue
        rcl = m.group(1)
        title = _clean_title(a.get_text(" ", strip=True))
        if not title:
            continue                       # the image link; the 件名 link follows
        if rcl in seen:
            continue
        seen.add(rcl)
        row = a.find_parent("tr")
        row_text = row.get_text(" ", strip=True) if row is not None else ""
        dates = [_jp_date(x.group(0)) for x in _JP_DATE_RE.finditer(row_text)]
        dates = [d for d in dates if d is not None]
        tm = _TITLE_RE.match(title)
        company = product = action = ""
        if tm:
            company = tm.group("company").strip()
            product = tm.group("product").strip()
            rest = tm.group("rest")
            if " - " in rest:
                action = rest.rsplit(" - ", 1)[1].strip()
        out.append(dict(
            rcl=rcl, url=CAA_DETAIL_FMT.format(rcl=rcl), title=title,
            company=company, product=product, action=action,
            posted=dates[0] if dates else None,
            started=dates[1] if len(dates) > 1 else None))
    return out


def _caa_detail_text(url: str) -> str:
    html = _http_get(url, timeout=_DETAIL_TIMEOUT, retries=2,
                     label="CAA detail")
    if not html:
        return ""
    soup = BeautifulSoup(html, "html.parser")
    for tag in soup(["script", "style", "nav", "header", "footer",
                     "noscript", "aside"]):
        tag.decompose()
    body = (soup.find("main") or soup.body or soup).get_text(" ", strip=True)
    return re.sub(r"\s+", " ", body)


_CAA_ACTIONS = (("回収命令", "recall order"), ("回収", "recall"),
                ("返金", "refund"), ("交換", "exchange"))


def _action_en(action: str) -> str:
    """'返金／回収' -> 'refund / recall'; unknown parts are dropped."""
    parts = re.split(r"[／/・]", action or "")
    out = []
    for p in parts:
        for jp, en in _CAA_ACTIONS:
            if jp in p:
                out.append(en)
                break
    return " / ".join(out)


def fetch_caa_portal(limit: int = 30) -> list[Record]:
    """Records from the CAA recall portal's food listing (page 1)."""
    html = _try_fetch(CAA_LISTING_URL)
    if not html:
        return []
    entries = parse_caa_listing(html)[:limit]
    print(f"  CAA portal: {len(entries)} listing row(s)")
    records: list[Record] = []
    for i, e in enumerate(entries):
        detail = _caa_detail_text(e["url"]) if i < _CAA_DETAIL_CAP else ""
        hazard_en = map_caa_hazard(detail) or map_caa_hazard(e["title"])
        act = _action_en(e["action"])
        reason_en = ""
        if hazard_en:
            reason_en = (f"{hazard_en} — business recall registered on the "
                         f"Consumer Affairs Agency portal"
                         + (f" ({act})" if act else ""))
        records.append(Record(
            source_id=f"CAA-{e['rcl']}",
            country_code="jp", country_name="Japan",
            authority="CAA (JP)",
            title=e["title"], company=e["company"], product=e["product"],
            # English hazard first so the classifier and gates read it; the
            # Japanese reason follows for the reviewer and the Notes.
            hazard=(hazard_en + " | " if hazard_en else "") + detail[:300],
            alert_type="recall", region="Asia",
            published=e["posted"] or e["started"],
            url=e["url"],
            raw={"rcl": e["rcl"], "action": e["action"],
                 "hazard_en": hazard_en, "reason_en": reason_en,
                 "notes_extra": (f"[CAA portal rcl {e['rcl']}: 件名 "
                                 f"\"{e['title']}\"; reason text "
                                 f"\"{detail[:200]}\"] "
                                 f"[original product: {e['product']}]"),
                 "started": e["started"].strftime("%Y-%m-%d")
                 if e["started"] else ""}))
    return records


def fetch(limit: int = 20) -> list[Record]:
    records: list[Record] = fetch_caa_portal()
    seen: set[str] = {r.url for r in records}
    links: list[tuple] = []

    for listing_url in LISTING_URLS:
        html = _try_fetch(listing_url)
        if not html:
            continue
        soup = BeautifulSoup(html, "html.parser")
        for a in soup.find_all("a", href=True):
            href = a["href"]
            text = _clean_title(a.get_text(" ", strip=True))
            # Looking for English food-safety/recall items
            if not text or len(text) < 12:
                continue
            # Skip MHLW admin/structure/responsibility pages and other
            # generic nav (these have "food safety" in them but aren't recalls)
            text_l = text.lower()
            if any(k in text_l for k in (
                    "structure and responsibilit", "organization chart",
                    "about food safety", "overview", "department of food saf")):
                continue
            tl = text.lower()
            if not any(k in tl for k in (
                    "recall", "alert", "advisory", "warning",
                    "food safety", "contamination", "withdraw")):
                continue
            slug = re.sub(r"[^A-Za-z0-9_=&-]+", "-",
                          href.split("?", 1)[0].split("#", 1)[0])[:120]
            if not slug or slug in seen:
                continue
            seen.add(slug)
            url_full = urljoin(listing_url, href)
            if url_full in seen or _RCL_RE.search(url_full):
                continue                      # already read from the portal
            links.append((slug, text, url_full))
            if len(links) >= limit:
                break
        if len(links) >= limit:
            break

    fetched = 0
    print(f"  enriching up to {min(len(links), _DETAIL_CAP)} CAA/MHLW detail "
          f"pages ({_DETAIL_TIMEOUT}s timeout each)…")
    for slug, list_title, url_full in links:
        d_hazard = ""
        d_date = None
        if fetched < _DETAIL_CAP:
            d_hazard, d_date = _fetch_detail(url_full)
            fetched += 1
        hazard = d_hazard or list_title
        rec = Record(
            source_id=f"CAA-{slug}",
            country_code="jp",
            country_name="Japan",
            authority="CAA / MHLW",
            title=list_title, company="", product="",
            hazard=hazard, alert_type="recall",
            region="Asia", published=d_date,
            url=url_full, raw={"slug": slug},
        )
        records.append(rec)
    return records


JAPAN = FeedSource(
    code="japan",
    name_en="Japan",
    authority_short="CAA / MHLW",
    fetcher=fetch,
    region="Asia",
    timezone="Asia/Tokyo",
    run_local_hour=9,
    cron_utc_offsets=(0,),         # JST UTC+9, no DST → 09:00 = 00:00 UTC
    gnews_authority="Japan",
    gnews_terms=(
        "salmonella", "listeria", "listeria monocytogenes",
        "E. coli", "STEC", "hepatitis A",
        "Bacillus cereus", "cereulide",
        "undeclared allergen", "outbreak",
    ),
    gnews_hl="en", gnews_gl="JP", gnews_ceid="JP:en",
    gnews_days_back=7,
    gnews_country_keywords=(
        "japan",
        "japanese",
        "tokyo",
        "mhlw",
        "caa",
        "consumer affairs",
    ),
    gnews_country_domains=(
        "caa.go.jp",
        "mhlw.go.jp",
        "recall.caa.go.jp",
        "japantimes.co.jp",          # Japan Times
        "mainichi.jp",               # Mainichi English
        "japannews.yomiuri.co.jp",   # Yomiuri English
    ),
    gnews_block_title_keywords=(
        "fda announces", "us fda", "u.s. fda", "fda warns shoppers",
        "usda", "fsis",
        "walmart", "kroger", "sam's club", "sams club",
        "trader joe", "whole foods", "kirkland",
        "u.s.", "united states",
    ),
    gnews_authority_aliases=(
        "MHLW Japan",
        "Consumer Affairs Agency Japan",
    ),
    authority_domain=".go.jp",
    authority_url_pattern=r"(recall|food|alert|notice|attention|consumer_safety)",
    gnews_use_description=True,
)

register(JAPAN)
