from __future__ import annotations

import asyncio
import os
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

import feedparser
import httpx
import websockets

from .db import connect, upsert_feed_status

SYMBOL = "BTCUSDT"
REST = os.getenv("BINANCE_REST_BASE", "https://api.binance.com")
WS_URL = os.getenv("BINANCE_WS_URL", "wss://stream.binance.com:9443/ws/btcusdt@trade")
INTERVAL = os.getenv("HISTORICAL_INTERVAL", "1m")
DEFAULT_NEWS_FEEDS = [
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "https://cointelegraph.com/rss",
    "https://www.federalreserve.gov/feeds/press_all.xml",
    "https://www.bls.gov/feed/bls_latest.rss",
]
NEWS_URLS = [u.strip() for u in os.getenv("NEWS_FEEDS", ",".join(DEFAULT_NEWS_FEEDS)).split(",") if u.strip()]

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

async def backfill_candles(days: int = 30, interval: str | None = None) -> int:
    """Refresh a bounded recent window; full multi-year backfill is a separate resumable job."""
    selected_interval = interval or INTERVAL
    start = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp() * 1000)
    inserted = 0
    params = {"symbol": SYMBOL, "interval": selected_interval, "startTime": start, "limit": 1000}
    async with httpx.AsyncClient(timeout=30) as client:
        while True:
            response = await client.get(f"{REST}/api/v3/klines", params=params)
            response.raise_for_status()
            rows = response.json()
            if not rows:
                break
            with connect() as conn:
                conn.executemany(
                    """INSERT INTO candles(symbol,interval,open_time_ms,open,high,low,close,volume,close_time_ms)
                       VALUES(?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(symbol,interval,open_time_ms) DO UPDATE SET
                       open=excluded.open,high=excluded.high,low=excluded.low,
                       close=excluded.close,volume=excluded.volume,close_time_ms=excluded.close_time_ms""",
                    [(SYMBOL, selected_interval, int(r[0]), float(r[1]), float(r[2]), float(r[3]),
                      float(r[4]), float(r[5]), int(r[6])) for r in rows],
                )
            inserted += len(rows)
            if len(rows) < 1000:
                break
            params["startTime"] = int(rows[-1][0]) + 1
            await asyncio.sleep(0.2)
    upsert_feed_status(f"recent_{selected_interval}_candles", "connected", utc_now())
    return inserted

async def market_stream():
    """Persist public trade events; reconnect with bounded exponential backoff."""
    delay = 1
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                upsert_feed_status("market_stream", "connected", utc_now())
                delay = 1
                async for raw in ws:
                    import json
                    msg = json.loads(raw)
                    received = utc_now()
                    with connect() as conn:
                        conn.execute(
                            "INSERT INTO market_ticks(symbol,price,quantity,trade_time_ms,received_at) VALUES(?,?,?,?,?)",
                            (SYMBOL, float(msg["p"]), float(msg["q"]), int(msg["T"]), received),
                        )
                    upsert_feed_status("market_stream", "connected", received)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            upsert_feed_status("market_stream", "disconnected", error=str(exc)[:500])
            await asyncio.sleep(delay)
            delay = min(delay * 2, 60)

def _sentiment(title: str, summary: str) -> str:
    text = f"{title} {summary}".lower()
    positive = ("surge", "rally", "approval", "adoption", "inflow", "record high", "bullish")
    negative = ("crash", "ban", "hack", "lawsuit", "outflow", "bearish", "liquidation")
    score = sum(w in text for w in positive) - sum(w in text for w in negative)
    return "positive" if score > 0 else "negative" if score < 0 else "neutral"

def _classify_event(title: str, summary: str) -> tuple[str, int, str, str]:
    """Transparent keyword taxonomy; labels are triage metadata, not causal conclusions."""
    text = f"{title} {summary}".lower()
    groups = {
        "monetary_policy": ("federal reserve", "fed ", "interest rate", "rate decision", "fomc", "monetary policy", "powell"),
        "macro_economics": ("inflation", "cpi", "ppi", "nonfarm payroll", "unemployment", "jobs report", "gdp", "treasury yield"),
        "regulation": ("sec ", "sec:", "regulation", "regulatory", "lawsuit", "court ruling", "etf approval", "legislation"),
        "security_incident": ("hack", "exploit", "breach", "stolen", "ransomware", "vulnerability"),
        "institutional_adoption": ("institutional", "etf", "exchange-traded fund", "corporate treasury", "adoption", "custody"),
        "crypto_market": ("bitcoin", "btc", "crypto", "cryptocurrency", "mining", "exchange", "stablecoin"),
    }
    matches = [(category, [word for word in words if word in text]) for category, words in groups.items()]
    matches = [(category, words) for category, words in matches if words]
    if not matches:
        return "general", 0, "normal", ""
    priority = {"security_incident": 6, "monetary_policy": 5, "macro_economics": 4, "regulation": 4, "institutional_adoption": 3, "crypto_market": 2}
    category, words = max(matches, key=lambda item: priority[item[0]])
    btc_terms = ("bitcoin", "btc", "crypto", "cryptocurrency", "digital asset", "blockchain", "etf")
    relevance = min(100, 25 + 15 * sum(term in text for term in btc_terms) + 8 * len(words))
    severity = "high" if category in ("security_incident", "monetary_policy") else "elevated" if category in ("macro_economics", "regulation") else "normal"
    return category, relevance, severity, ",".join(words)

def _published_at(entry) -> str | None:
    parsed = entry.get("published_parsed") or entry.get("updated_parsed")
    if parsed:
        from datetime import datetime, timezone
        import calendar
        return datetime.fromtimestamp(calendar.timegm(parsed), timezone.utc).isoformat()
    raw = entry.get("published") or entry.get("updated")
    if not raw:
        return None
    try:
        return parsedate_to_datetime(raw).astimezone(timezone.utc).isoformat()
    except Exception:
        try:
            return datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc).isoformat()
        except Exception:
            return None

async def collect_news_once() -> int:
    saved = 0
    async with httpx.AsyncClient(timeout=25, headers={"User-Agent": "BTCResearchDashboard/0.2 contact=local-research-project"}) as client:
        for feed_url in NEWS_URLS:
            source = urlparse(feed_url).netloc
            try:
                response = await client.get(feed_url)
                response.raise_for_status()
                parsed = feedparser.parse(response.content)
                for entry in parsed.entries:
                    title = (entry.get("title") or "").strip()
                    url = (entry.get("link") or "").strip()
                    if not title or not url:
                        continue
                    summary = (entry.get("summary") or entry.get("description") or "")[:6000]
                    published_at = _published_at(entry)
                    fetched_at = utc_now()
                    sentiment = _sentiment(title, summary)
                    category, relevance, severity, keywords = _classify_event(title, summary)
                    with connect() as conn:
                        cur = conn.execute(
                            """INSERT OR IGNORE INTO news_items(source,title,url,published_at,fetched_at,summary,sentiment_label)
                               VALUES(?,?,?,?,?,?,?)""",
                            (source, title, url, published_at, fetched_at, summary, sentiment),
                        )
                        saved += cur.rowcount
                        row = conn.execute("SELECT id FROM news_items WHERE url=?", (url,)).fetchone()
                        if row and category != "general" and relevance >= 25:
                            conn.execute(
                                """INSERT OR IGNORE INTO global_events
                                   (news_id,category,title,source,url,published_at,detected_at,relevance_score,severity,keywords)
                                   VALUES(?,?,?,?,?,?,?,?,?,?)""",
                                (row["id"], category, title, source, url, published_at, fetched_at, relevance, severity, keywords),
                            )
                upsert_feed_status(f"news:{source}", "connected", utc_now())
            except Exception as exc:
                upsert_feed_status(f"news:{source}", "disconnected", error=str(exc)[:500])
    return saved

async def news_loop():
    interval = int(os.getenv("NEWS_POLL_SECONDS", "120"))
    while True:
        await collect_news_once()
        await asyncio.sleep(max(60, interval))


async def context_candle_loop():
    """Refresh recent 1h and 1d bars so longer-timeframe charts do not go stale."""
    while True:
        for interval, days in (("1h", 3), ("1d", 10)):
            try:
                await backfill_candles(days=days, interval=interval)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                upsert_feed_status(f"recent_{interval}_candles", "disconnected", error=str(exc)[:500])
        await asyncio.sleep(60)


def _gdelt_datetime(raw: str | None) -> str | None:
    if not raw:
        return None
    try:
        return datetime.strptime(raw, "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc).isoformat()
    except Exception:
        return None

async def collect_gdelt_once(timespan: str = "1d") -> int:
    """Collect a rolling window of global Bitcoin coverage from the free GDELT DOC API."""
    endpoint = "https://api.gdeltproject.org/api/v2/doc/doc"
    params = {
        "query": os.getenv("GDELT_QUERY", "(bitcoin OR BTC OR cryptocurrency)"),
        "mode": "ArtList",
        "format": "json",
        "maxrecords": 250,
        "timespan": timespan,
        "sort": "DateDesc",
    }
    saved = 0
    try:
        async with httpx.AsyncClient(timeout=45, headers={"User-Agent": "BTCResearchDashboard/0.2"}) as client:
            response = await client.get(endpoint, params=params)
            response.raise_for_status()
            payload = response.json()
        articles = payload.get("articles", []) if isinstance(payload, dict) else []
        for article in articles:
            title = (article.get("title") or "").strip()
            url = (article.get("url") or "").strip()
            if not title or not url:
                continue
            domain = (article.get("domain") or urlparse(url).netloc).strip()
            source = f"gdelt:{domain}"
            published_at = _gdelt_datetime(article.get("seendate"))
            fetched_at = utc_now()
            summary = ""
            sentiment = _sentiment(title, summary)
            category, relevance, severity, keywords = _classify_event(title, summary)
            with connect() as conn:
                cur = conn.execute(
                    """INSERT OR IGNORE INTO news_items(source,title,url,published_at,fetched_at,summary,sentiment_label)
                       VALUES(?,?,?,?,?,?,?)""",
                    (source, title, url, published_at, fetched_at, summary, sentiment),
                )
                saved += cur.rowcount
                row = conn.execute("SELECT id FROM news_items WHERE url=?", (url,)).fetchone()
                if row and category != "general" and relevance >= 25:
                    conn.execute(
                        """INSERT OR IGNORE INTO global_events
                           (news_id,category,title,source,url,published_at,detected_at,relevance_score,severity,keywords)
                           VALUES(?,?,?,?,?,?,?,?,?,?)""",
                        (row["id"], category, title, source, url, published_at, fetched_at, relevance, severity, keywords),
                    )
        upsert_feed_status("news:gdelt", "connected", utc_now())
        return saved
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        upsert_feed_status("news:gdelt", "disconnected", error=str(exc)[:500])
        return 0

async def gdelt_loop():
    interval = int(os.getenv("GDELT_POLL_SECONDS", "300"))
    while True:
        await collect_gdelt_once(timespan="1d")
        await asyncio.sleep(max(60, interval))
