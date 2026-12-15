from __future__ import annotations

import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse

load_dotenv("backend/.env")

from .db import connect, init_db, upsert_feed_status
from .collectors import backfill_candles, market_stream, news_loop

BASE = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
WEB_DIR = os.path.join(BASE, "backend", "web")

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    try:
        await backfill_candles(int(os.getenv("HISTORICAL_DAYS", "30")))
    except Exception as exc:
        upsert_feed_status("historical_candles", "disconnected", error=str(exc)[:500])
    tasks = [
        asyncio.create_task(market_stream(), name="market-stream"),
        asyncio.create_task(news_loop(), name="news-collector"),
    ]
    app.state.tasks = tasks
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(title="BTC Research Intelligence", version="0.1.0", lifespan=lifespan)

@app.get("/api/health")
def health():
    with connect() as conn:
        feeds = [dict(r) for r in conn.execute("SELECT * FROM feed_status").fetchall()]
    return {"service": "btc-research", "server_time": datetime.now(timezone.utc).isoformat(), "feeds": feeds}

@app.get("/api/summary")
def summary():
    with connect() as conn:
        tick = conn.execute("SELECT * FROM market_ticks ORDER BY id DESC LIMIT 1").fetchone()
        candle_count = conn.execute("SELECT COUNT(*) n FROM candles").fetchone()["n"]
        news = [dict(r) for r in conn.execute("SELECT source,title,url,published_at,fetched_at,sentiment_label FROM news_items ORDER BY id DESC LIMIT 20")]
        tick_count = conn.execute("SELECT COUNT(*) n FROM market_ticks").fetchone()["n"]
        feeds = [dict(r) for r in conn.execute("SELECT * FROM feed_status ORDER BY feed_name").fetchall()]
    return {
        "symbol": "BTCUSDT",
        "latest_tick": dict(tick) if tick else None,
        "candle_count": candle_count,
        "tick_count": tick_count,
        "news": news,
        "feeds": feeds,
        "server_time": datetime.now(timezone.utc).isoformat(),
    }

@app.get("/api/candles")
def candles(limit: int = 300):
    limit = max(1, min(limit, 1000))
    with connect() as conn:
        rows = conn.execute(
            "SELECT open_time_ms,open,high,low,close,volume FROM candles WHERE symbol='BTCUSDT' AND interval='1m' ORDER BY open_time_ms DESC LIMIT ?",
            (limit,),
        ).fetchall()
    return {"candles": [dict(r) for r in reversed(rows)]}

@app.get("/", response_class=HTMLResponse)
def dashboard():
    path = os.path.join(WEB_DIR, "index.html")
    try:
        with open(path, encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return "<h1>BTC Research Intelligence</h1><p>Dashboard UI is being initialized.</p>"

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    try:
        while True:
            await ws.send_json(summary())
            await asyncio.sleep(5)
    except WebSocketDisconnect:
        pass
