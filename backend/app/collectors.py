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
NEWS_URLS = [
    "https://www.coindesk.com/arc/outboundfeeds/rss/",
    "https://cointelegraph.com/rss",
]

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()

async def backfill_candles(days: int = 30) -> int:
    """Fetch recent one-minute candles; subsequent runs can safely upsert."""
    start = int((datetime.now(timezone.utc) - timedelta(days=days)).timestamp() * 1000)
    inserted = 0
    params = {"symbol": SYMBOL, "interval": INTERVAL, "startTime": start, "limit": 1000}
    async with httpx.AsyncClient(timeout=20) as client:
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
                    [(SYMBOL, INTERVAL, int(r[0]), float(r[1]), float(r[2]), float(r[3]),
                      float(r[4]), float(r[5]), int(r[6])) for r in rows],
                )
            inserted += len(rows)
            if len(rows) < 1000:
                break
            params["startTime"] = int(rows[-1][0]) + 1
            await asyncio.sleep(0.15)
    upsert_feed_status("historical_candles", "connected", utc_now())
    return inserted

async def market_stream():
    """Persist public aggregate trade events. Reconnect with bounded backoff."""
    delay = 1
    while True:
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                upsert_feed_status("market_stream", "connected", utc_now())
                delay = 1
                async for raw in ws:
                    import json
                    from datetime import datetime, timezone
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

async def collect_news_once() -> int:
    saved = 0
    async with httpx.AsyncClient(timeout=20, headers={"User-Agent": "BTCResearchDashboard/0.1"}) as client:
        for feed_url in NEWS_URLS:
            try:
                response = await client.get(feed_url)
                response.raise_for_status()
                parsed = feedparser.parse(response.text)
                source = urlparse(feed_url).netloc
                for entry in parsed.entries:
                    title = (entry.get("title") or "").strip()
                    url = (entry.get("link") or "").strip()
                    if not title or not url:
                        continue
                    summary = (entry.get("summary") or "")[:4000]
                    published = entry.get("published")
                    try:
                        published_at = parsedate_to_datetime(published).astimezone(timezone.utc).isoformat() if published else None
                    except Exception:
                        published_at = None
                    with connect() as conn:
                        cur = conn.execute(
                            """INSERT OR IGNORE INTO news_items(source,title,url,published_at,fetched_at,summary,sentiment_label)
                               VALUES(?,?,?,?,?,?,?)""",
                            (source, title, url, published_at, utc_now(), summary, _sentiment(title, summary)),
                        )
                        saved += cur.rowcount
                upsert_feed_status(f"news:{source}", "connected", utc_now())
            except Exception as exc:
                upsert_feed_status(f"news:{urlparse(feed_url).netloc}", "disconnected", error=str(exc)[:500])
    return saved

async def news_loop():
    interval = int(os.getenv("NEWS_POLL_SECONDS", "120"))
    while True:
        await collect_news_once()
        await asyncio.sleep(max(60, interval))
