from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone

import httpx
from dotenv import load_dotenv

load_dotenv("backend/.env")

from .db import connect, init_db, upsert_feed_status
from .collectors import SYMBOL, REST, INTERVALS, utc_now

async def backfill_interval(interval: str) -> int:
    """Import Kraken's available recent OHLC window (up to 720 bars per interval)."""
    if interval not in INTERVALS:
        raise ValueError(f"Unsupported interval: {interval}")
    init_db()
    async with httpx.AsyncClient(timeout=35, headers={"User-Agent": "BTCResearchHistoricalImporter/0.2"}) as client:
        response = await client.get(f"{REST}/0/public/OHLC", params={"pair": "XBTUSD", "interval": INTERVALS[interval]})
        response.raise_for_status()
        payload = response.json()
    if payload.get("error"):
        raise RuntimeError("Kraken OHLC API: " + "; ".join(payload["error"]))
    result = payload.get("result", {})
    pair_key = next((key for key in result if key != "last"), None)
    rows = result.get(pair_key, []) if pair_key else []
    duration_ms = INTERVALS[interval] * 60 * 1000
    values = []
    for row in rows:
        open_ms = int(float(row[0]) * 1000)
        values.append((SYMBOL, interval, open_ms, float(row[2]), float(row[1]), float(row[3]),
                       float(row[4]), float(row[6]), open_ms + duration_ms - 1, "kraken_rest"))
    with connect() as conn:
        conn.execute(
            """INSERT INTO backfill_progress(symbol,interval,next_start_ms,updated_at,rows_saved,status,last_error)
               VALUES(?,?,?,?,?,'running',NULL)
               ON CONFLICT(symbol,interval) DO UPDATE SET updated_at=excluded.updated_at,
               rows_saved=excluded.rows_saved,status='running',last_error=NULL""",
            (SYMBOL, interval, 0, utc_now(), 0),
        )
        if values:
            conn.executemany(
                """INSERT INTO candles(symbol,interval,open_time_ms,open,high,low,close,volume,close_time_ms,source)
                   VALUES(?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(symbol,interval,open_time_ms) DO UPDATE SET
                   open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
                   volume=excluded.volume,close_time_ms=excluded.close_time_ms,source=excluded.source""",
                values,
            )
        conn.execute(
            "UPDATE backfill_progress SET rows_saved=?,status='complete',updated_at=?,last_error=NULL WHERE symbol=? AND interval=?",
            (len(values), utc_now(), SYMBOL, interval),
        )
    upsert_feed_status(f"history:{interval}", "complete", utc_now(),
                       error="Kraken OHLC endpoint provides at most 720 recent candles per interval" if len(values) >= 720 else None)
    print(f"{interval}: imported {len(values)} available recent Kraken candles; API cap is 720 per interval")
    return len(values)

async def main():
    parser = argparse.ArgumentParser(description="Import recent BTC/USD OHLC history from Kraken public market data")
    parser.add_argument("--intervals", default="1d,1h,1m", help="Comma-separated intervals: 1m,5m,15m,1h,4h,1d")
    args = parser.parse_args()
    for interval in [x.strip() for x in args.intervals.split(",") if x.strip()]:
        await backfill_interval(interval)

if __name__ == "__main__":
    asyncio.run(main())
