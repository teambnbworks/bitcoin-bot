from __future__ import annotations

import argparse
import asyncio
import os
from datetime import datetime, timezone

import httpx
from dotenv import load_dotenv

load_dotenv("backend/.env")

from .db import connect, init_db, upsert_feed_status

SYMBOL = "BTCUSDT"
REST = os.getenv("BINANCE_REST_BASE", "https://api.binance.com")
EARLIEST_BINANCE_BTCUSDT_MS = int(datetime(2017, 8, 17, tzinfo=timezone.utc).timestamp() * 1000)

async def backfill_interval(interval: str, start_ms: int, pause: float = 0.25) -> int:
    """Resumable OHLCV backfill. Checkpoint is committed after each page."""
    init_db()
    with connect() as conn:
        state = conn.execute(
            "SELECT next_start_ms,status FROM backfill_progress WHERE symbol=? AND interval=?",
            (SYMBOL, interval),
        ).fetchone()
        if state:
            cursor = int(state["next_start_ms"])
        else:
            cursor = start_ms
            conn.execute(
                """INSERT INTO backfill_progress(symbol,interval,next_start_ms,updated_at,rows_saved,status)
                   VALUES(?,?,?,?,0,'pending')""",
                (SYMBOL, interval, cursor, datetime.now(timezone.utc).isoformat()),
            )

    total = 0
    async with httpx.AsyncClient(timeout=35, headers={"User-Agent": "BTCResearchHistoricalImporter/0.1"}) as client:
        while True:
            params = {"symbol": SYMBOL, "interval": interval, "startTime": cursor, "limit": 1000}
            try:
                response = await client.get(f"{REST}/api/v3/klines", params=params)
                if response.status_code in (418, 429):
                    retry = int(response.headers.get("Retry-After", "5"))
                    await asyncio.sleep(max(5, min(retry, 120)))
                    continue
                response.raise_for_status()
                rows = response.json()
            except Exception as exc:
                with connect() as conn:
                    conn.execute(
                        "UPDATE backfill_progress SET status='error',last_error=?,updated_at=? WHERE symbol=? AND interval=?",
                        (str(exc)[:1000], datetime.now(timezone.utc).isoformat(), SYMBOL, interval),
                    )
                upsert_feed_status(f"history:{interval}", "disconnected", error=str(exc)[:500])
                raise

            if not rows:
                with connect() as conn:
                    conn.execute(
                        "UPDATE backfill_progress SET status='complete',updated_at=?,last_error=NULL WHERE symbol=? AND interval=?",
                        (datetime.now(timezone.utc).isoformat(), SYMBOL, interval),
                    )
                upsert_feed_status(f"history:{interval}", "complete", datetime.now(timezone.utc).isoformat())
                print(f"{interval}: complete; {total} rows added this run")
                return total

            next_cursor = int(rows[-1][0]) + 1
            values = [
                (SYMBOL, interval, int(r[0]), float(r[1]), float(r[2]), float(r[3]),
                 float(r[4]), float(r[5]), int(r[6]), "binance_rest")
                for r in rows
            ]
            now = datetime.now(timezone.utc).isoformat()
            with connect() as conn:
                conn.executemany(
                    """INSERT INTO candles(symbol,interval,open_time_ms,open,high,low,close,volume,close_time_ms,source)
                       VALUES(?,?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(symbol,interval,open_time_ms) DO UPDATE SET
                       open=excluded.open,high=excluded.high,low=excluded.low,
                       close=excluded.close,volume=excluded.volume,close_time_ms=excluded.close_time_ms,
                       source=excluded.source""",
                    values,
                )
                conn.execute(
                    """UPDATE backfill_progress SET next_start_ms=?,updated_at=?,rows_saved=rows_saved+?,
                       status='running',last_error=NULL WHERE symbol=? AND interval=?""",
                    (next_cursor, now, len(rows), SYMBOL, interval),
                )
            total += len(rows)
            cursor = next_cursor
            print(f"{interval}: imported {total} rows this run; cursor={cursor}")
            if len(rows) < 1000:
                with connect() as conn:
                    conn.execute(
                        "UPDATE backfill_progress SET status='complete',updated_at=? WHERE symbol=? AND interval=?",
                        (datetime.now(timezone.utc).isoformat(), SYMBOL, interval),
                    )
                upsert_feed_status(f"history:{interval}", "complete", now)
                return total
            await asyncio.sleep(pause)

async def main():
    parser = argparse.ArgumentParser(description="Resumable Binance BTCUSDT historical OHLCV importer")
    parser.add_argument("--intervals", default="1d,1h", help="Comma-separated Binance kline intervals; default 1d,1h")
    parser.add_argument("--start", default="2017-08-17", help="UTC start date; default is initial BTCUSDT listing-era history")
    parser.add_argument("--pause", type=float, default=0.25, help="Pause between API pages to reduce request pressure")
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start).replace(tzinfo=timezone.utc)
    start_ms = max(EARLIEST_BINANCE_BTCUSDT_MS, int(start.timestamp() * 1000))
    for interval in [x.strip() for x in args.intervals.split(",") if x.strip()]:
        print(f"Starting {SYMBOL} {interval} backfill from {datetime.fromtimestamp(start_ms/1000, timezone.utc).isoformat()}")
        await backfill_interval(interval, start_ms, max(0.1, args.pause))

if __name__ == "__main__":
    asyncio.run(main())
