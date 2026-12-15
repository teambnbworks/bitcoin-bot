from __future__ import annotations

import argparse
import asyncio
import os
from datetime import datetime, timezone, timedelta

import httpx
from dotenv import load_dotenv

load_dotenv("backend/.env")

from .db import connect, init_db, upsert_feed_status
from .collectors import _classify_event, _sentiment, _gdelt_datetime, utc_now

ENDPOINT = "https://api.gdeltproject.org/api/v2/doc/doc"

async def backfill_day(client: httpx.AsyncClient, day_start: datetime) -> int:
    day_end = day_start + timedelta(days=1)
    params = {
        "query": os.getenv("GDELT_QUERY", "(bitcoin OR BTC OR cryptocurrency)"),
        "mode": "ArtList",
        "format": "json",
        "maxrecords": 250,
        "sort": "DateDesc",
        "startdatetime": day_start.strftime("%Y%m%d%H%M%S"),
        "enddatetime": day_end.strftime("%Y%m%d%H%M%S"),
    }
    response = await client.get(ENDPOINT, params=params)
    if response.status_code == 429:
        raise RuntimeError("GDELT rate limit reached; rerun later to continue the missing date range")
    response.raise_for_status()
    payload = response.json()
    articles = payload.get("articles", []) if isinstance(payload, dict) else []
    saved = 0
    for article in articles:
        title = (article.get("title") or "").strip()
        url = (article.get("url") or "").strip()
        if not title or not url:
            continue
        domain = (article.get("domain") or "").strip()
        source = f"gdelt:{domain or 'unknown'}"
        published_at = _gdelt_datetime(article.get("seendate"))
        fetched_at = utc_now()
        sentiment = _sentiment(title, "")
        category, relevance, severity, keywords = _classify_event(title, "")
        with connect() as conn:
            cur = conn.execute(
                """INSERT OR IGNORE INTO news_items(source,title,url,published_at,fetched_at,summary,sentiment_label)
                   VALUES(?,?,?,?,?,?,?)""",
                (source, title, url, published_at, fetched_at, "", sentiment),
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
    return saved

async def main():
    parser = argparse.ArgumentParser(description="Backfill recent global Bitcoin news from GDELT DOC 2.0")
    parser.add_argument("--days", type=int, default=30, help="Number of recent days to scan; API window is limited to roughly 3 months")
    parser.add_argument("--pause", type=float, default=6.0, help="Delay between requests to respect public API rate limits")
    args = parser.parse_args()
    days = max(1, min(args.days, 89))
    init_db()
    start = (datetime.now(timezone.utc) - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    total = 0
    async with httpx.AsyncClient(timeout=60, headers={"User-Agent": "BTCResearchDashboard/0.2"}) as client:
        for offset in range(days):
            day = start + timedelta(days=offset)
            try:
                count = await backfill_day(client, day)
                total += count
                upsert_feed_status("news:gdelt_backfill", "running", utc_now())
                print(f"{day.date()}: saved {count} new articles; total {total}")
            except Exception as exc:
                upsert_feed_status("news:gdelt_backfill", "disconnected", error=str(exc)[:500])
                raise
            if offset < days - 1:
                await asyncio.sleep(max(5.0, args.pause))
    upsert_feed_status("news:gdelt_backfill", "complete", utc_now())
    print(f"Finished: {total} new articles. GDELT returns at most 250 articles per daily query; this is a partial archive, not an exhaustive news history.")

if __name__ == "__main__":
    asyncio.run(main())
