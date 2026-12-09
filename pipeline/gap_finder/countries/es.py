"""
AFTS Food Safety Intelligence — Gap Finder
Country config: Spain (AESAN — Spanish Food Safety & Nutrition Agency)

Spanish food-recall regime:
  - AESAN (Agencia Española de Seguridad Alimentaria y Nutrición) publishes
    recall and alert notices at:
      https://www.aesan.gob.es/AECOSAN/web/seguridad_alimentaria/alertas_alimentarias/
  - Each alert has a year-numbered ID (e.g. 2026_03)
  - Spanish recall vocabulary:
      "retirada"          = withdrawal/recall
      "alerta alimentaria"= food alert
      "aviso"             = notice
      "no consumir"       = do not consume
      "alérgeno"          = allergen
"""

from .base import CountryConfig, RssSource, register


SPAIN = CountryConfig(
    # ── Identity ────────────────────────────────────────────────────────────
    code="es",
    name_en="Spain",
    name_local="España",

    # ── Authority ───────────────────────────────────────────────────────────
    authority_short="AESAN",
    authority_full="Agencia Española de Seguridad Alimentaria y Nutrición",
    authority_domain="aesan.gob.es",
    # REWRITTEN 2026-12-09 (morning fix pass), same defect as fi.py and at.py
    # found in the same sweep. It read
    #
    #     r"(alertas_alimentarias|aecosan)"
    #
    # which is the LEGACY AECOSAN path. Every AESAN alert published today
    # lives at the short modern path, with the alert number in it:
    #
    #     https://www.aesan.gob.es/alertas/2026_88
    #     https://www.aesan.gob.es/en/alertas/2026_81     (English mirror)
    #
    # Neither spelling contains "alertas_alimentarias" or "aecosan", so the
    # item regex refused the authority's own per-alert page and the gate
    # archived the row as "no-authority-url … (news-only discovery)".
    #
    # MEASURED on 2026-12-09: ELEVEN of the 28 AESAN rows in Recalls carry a
    # /alertas/<year>_<n> URL that the old regex rejects — the largest count
    # of any country in the sweep. The newest is 2026_88 (25.11.2026).
    #
    # The alternative requires the numeric alert id, so no AESAN listing or
    # section index can match it.
    authority_item_url_regex=r"(alertas/\d{4}_\d+|alertas_alimentarias|aecosan)",
    # The legacy AECOSAN LISTING is on the authority domain and still matches
    # the "alertas_alimentarias" alternative above, so name it as the index:
    # url_is_index() then refuses it before the item regex is consulted, the
    # same guard at.py and gr.py already rely on. Without this the register's
    # own alert listing passes as if it were a single alert — the defect
    # it.py's 2026-09-26 note measured for the Ministero della Salute.
    authority_index_url=(
        "https://www.aesan.gob.es/AECOSAN/web/seguridad_alimentaria/"
        "alertas_alimentarias/"
    ),

    # ── News sources ────────────────────────────────────────────────────────
    # Focus on consumer-rights orgs (high recall density) + major dailies.
    rss_sources=[
        # CONSUMER-FOCUSED (highest recall signal density)
        RssSource("65ymas.com", [
            "https://www.65ymas.com/rss/seguridad-alimentaria",
            "https://www.65ymas.com/rss",
        ]),
        RssSource("consumer.es", [
            "https://www.consumer.es/feed",
            "https://www.consumer.es/seguridad-alimentaria/feed",
        ]),
        RssSource("ocu.org", [
            "https://www.ocu.org/alimentacion/rss",
        ]),
        # MAJOR DAILIES (broader coverage, occasional big-recall stories)
        RssSource("elpais.com", [
            "https://feeds.elpais.com/mrss-s/pages/ep/site/elpais.com/portada",
        ]),
        RssSource("elmundo.es", [
            "https://e00-elmundo.uecdn.es/elmundo/rss/portada.xml",
        ]),
        RssSource("20minutos.es", [
            "https://www.20minutos.es/rss/",
        ]),
        RssSource("lavanguardia.com", [
            "https://www.lavanguardia.com/mvc/feed/rss/home",
        ]),
    ],
    google_news_domains=[
        "65ymas.com", "consumer.es", "ocu.org",
        "elpais.com", "elmundo.es", "abc.es", "lavanguardia.com",
        "20minutos.es", "elperiodico.com", "elconfidencial.com",
        "heraldo.es", "larazon.es",
    ],
    google_news_keywords=[
        "alerta alimentaria AESAN",
        "retirada producto alimentario",
        "alerta sanitaria Salmonella",
        "alerta alimentaria Listeria",
        "no consumir alérgeno no declarado",
    ],

    # ── DDG bulk index queries ──────────────────────────────────────────────
    bulk_index_queries=[
        "site:aesan.gob.es alerta alimentaria 2026",
        "site:aesan.gob.es alerta alimentaria 2025",
        "site:aesan.gob.es alertas alimentarias retirada",
        "site:aesan.gob.es notificación RASFF",
        "site:aesan.gob.es alerta Salmonella OR Listeria",
    ],

    # ── LLM extraction context ──────────────────────────────────────────────
    language_name="Spanish",
    language_code="es",
    brand_handling_note=(
        "Spanish brands are typically written in Latin script. "
        "Preserve original casing (e.g. 'Mercadona', 'Carrefour España', "
        "'Hacendado', 'Lactalis')."
    ),

    # ── Title prefilter ─────────────────────────────────────────────────────
    # Strict: require actual recall vocabulary. Drop generic 'alerta' alone
    # because it matches earthquake/weather/political alerts.
    recall_signal_terms=[
        "retirada", "retirado", "retirados", "retirada", "retira", "retiran",
        "alerta alimentaria", "alerta sanitaria",
        "aesan", "agencia española seguridad alimentaria",
        "no consumir", "no consuma",
        "aviso seguridad",
        "alérgeno no declarado", "alergeno no declarado",
        "ministerio sanidad",
    ],

    # ── Scheduling ──────────────────────────────────────────────────────────
    timezone="Europe/Madrid",
    run_local_hour=21,
    # Madrid: CEST=UTC+2 (summer), CET=UTC+1 (winter)
    # 21:00 Madrid → 19:00 UTC (CEST) / 20:00 UTC (CET)
    cron_utc_offsets=(19, 20),
)


register(SPAIN)
