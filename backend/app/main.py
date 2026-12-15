from __future__ import annotations

import asyncio
import json
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query, HTTPException
from pydantic import BaseModel, Field
from fastapi.responses import HTMLResponse

load_dotenv("backend/.env")

from .db import connect, init_db, upsert_feed_status
from .collectors import backfill_candles, market_stream, news_loop, context_candle_loop, gdelt_loop

BASE = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))
WEB_DIR = os.path.join(BASE, "backend", "web")

@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    async def startup_backfill():
        for interval in ("1m", "1h", "1d"):
            try:
                saved = await backfill_candles(interval=interval)
                with connect() as conn:
                    conn.execute(
                        """INSERT INTO backfill_progress(symbol,interval,next_start_ms,updated_at,rows_saved,status,last_error)
                           VALUES('BTCUSD',?,0,?,?,'complete',NULL)
                           ON CONFLICT(symbol,interval) DO UPDATE SET updated_at=excluded.updated_at,
                           rows_saved=excluded.rows_saved,status='complete',last_error=NULL""",
                        (interval, datetime.now(timezone.utc).isoformat(), saved),
                    )
            except Exception as exc:
                upsert_feed_status(f"recent_{interval}_candles", "disconnected", error=str(exc)[:500])
    tasks = [
        asyncio.create_task(startup_backfill(), name="startup-backfill"),
        asyncio.create_task(market_stream(), name="market-stream"),
        asyncio.create_task(news_loop(), name="news-collector"),
        asyncio.create_task(context_candle_loop(), name="context-candle-refresh"),
        asyncio.create_task(gdelt_loop(), name="gdelt-news-collector"),
    ]
    app.state.tasks = tasks
    yield
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

app = FastAPI(title="BTC Research Intelligence", version="0.3.0", lifespan=lifespan)

@app.get("/api/health")
def health():
    with connect() as conn:
        feeds = [dict(r) for r in conn.execute("SELECT * FROM feed_status ORDER BY feed_name").fetchall()]
    return {"service": "btc-research", "market_data_provider": "Kraken Spot public market data", "server_time": datetime.now(timezone.utc).isoformat(), "feeds": feeds}

@app.get("/api/summary")
def summary():
    with connect() as conn:
        tick = conn.execute("SELECT * FROM market_ticks ORDER BY id DESC LIMIT 1").fetchone()
        candle_counts = [dict(r) for r in conn.execute("SELECT interval,COUNT(*) AS rows FROM candles GROUP BY interval ORDER BY interval").fetchall()]
        news_count = conn.execute("SELECT COUNT(*) n FROM news_items").fetchone()["n"]
        event_count = conn.execute("SELECT COUNT(*) n FROM global_events").fetchone()["n"]
        news = [dict(r) for r in conn.execute("SELECT source,title,url,published_at,fetched_at,sentiment_label FROM news_items ORDER BY COALESCE(published_at,fetched_at) DESC LIMIT 20")]
        tick_count = conn.execute("SELECT COUNT(*) n FROM market_ticks").fetchone()["n"]
        feeds = [dict(r) for r in conn.execute("SELECT * FROM feed_status ORDER BY feed_name").fetchall()]
        history_jobs = [dict(r) for r in conn.execute("SELECT interval,status,rows_saved,updated_at,last_error FROM backfill_progress ORDER BY interval").fetchall()]
    return {
        "symbol": "BTC/USD",
        "market_data_provider": "Kraken Spot",
        "latest_tick": dict(tick) if tick else None,
        "candle_counts": candle_counts,
        "news_count": news_count,
        "event_count": event_count,
        "tick_count": tick_count,
        "news": news,
        "feeds": feeds,
        "history_jobs": history_jobs,
        "server_time": datetime.now(timezone.utc).isoformat(),
    }

@app.get("/api/trades")
def trades(limit: int = Query(100, ge=1, le=500)):
    """Return the latest real executed BTC/USD prints received from Kraken."""
    with connect() as conn:
        rows = conn.execute(
            """SELECT id,symbol,price,quantity,side,trade_time_ms,received_at
               FROM market_ticks ORDER BY id DESC LIMIT ?""",
            (limit,),
        ).fetchall()
    return {"symbol": "BTC/USD", "provider": "Kraken Spot", "trades": [dict(r) for r in rows]}


@app.get("/api/flow")
def trade_flow(window: int = Query(5, ge=1, le=60)):
    """Descriptive executed-volume split by exchange-reported aggressor side."""
    with connect() as conn:
        row = conn.execute(
            """SELECT COUNT(*) AS trade_count,
                 COALESCE(SUM(CASE WHEN side='buy' THEN quantity ELSE 0 END),0) AS buy_volume,
                 COALESCE(SUM(CASE WHEN side='sell' THEN quantity ELSE 0 END),0) AS sell_volume,
                 COALESCE(SUM(CASE WHEN side NOT IN ('buy','sell') THEN quantity ELSE 0 END),0) AS unknown_volume,
                 COALESCE(SUM(CASE WHEN side='buy' THEN price*quantity ELSE 0 END),0) AS buy_notional,
                 COALESCE(SUM(CASE WHEN side='sell' THEN price*quantity ELSE 0 END),0) AS sell_notional
               FROM market_ticks WHERE trade_time_ms >= ?""",
            (int(datetime.now(timezone.utc).timestamp()*1000)-window*60*1000,),
        ).fetchone()
    buy=float(row["buy_volume"]); sell=float(row["sell_volume"]); total=buy+sell
    return {"window_minutes":window,"trade_count":int(row["trade_count"]),
        "buy_volume_btc":buy,"sell_volume_btc":sell,"unknown_volume_btc":float(row["unknown_volume"]),
        "buy_pct":round(100*buy/total,2) if total else None,
        "sell_pct":round(100*sell/total,2) if total else None,
        "buy_notional_usd":float(row["buy_notional"]),"sell_notional_usd":float(row["sell_notional"]),
        "basis":"Kraken-reported aggressor side of executed spot trades; not trader positioning or a price forecast"}


@app.get("/api/orderbook")
def order_book(depth: int = Query(10, ge=1, le=25)):
    """Return current Kraken spot bid/ask depth; these are resting orders, not executions."""
    with connect() as conn:
        bids = conn.execute(
            "SELECT price,quantity,updated_at FROM order_book_levels WHERE side='bid' ORDER BY price DESC LIMIT ?",
            (depth,),
        ).fetchall()
        asks = conn.execute(
            "SELECT price,quantity,updated_at FROM order_book_levels WHERE side='ask' ORDER BY price ASC LIMIT ?",
            (depth,),
        ).fetchall()
    bid_rows=[dict(r) for r in bids]; ask_rows=[dict(r) for r in asks]
    bid_depth=sum(float(r["quantity"]) for r in bid_rows)
    ask_depth=sum(float(r["quantity"]) for r in ask_rows)
    total=bid_depth+ask_depth
    return {"provider":"Kraken Spot","bids":bid_rows,"asks":ask_rows,
        "bid_depth_btc":bid_depth,"ask_depth_btc":ask_depth,
        "bid_depth_pct":round(100*bid_depth/total,2) if total else None,
        "ask_depth_pct":round(100*ask_depth/total,2) if total else None,
        "updated_at":max([r["updated_at"] for r in bid_rows+ask_rows],default=None),
        "basis":"Resting spot limit orders in the visible book; not executed trades or trader long/short positions"}


class PaperTradeInput(BaseModel):
    direction: str
    entry_price: float = Field(gt=0)
    take_profit: float = Field(gt=0)
    stop_loss: float = Field(gt=0)
    quantity: float = Field(gt=0)
    source: str = "research"
    rationale: str = ""

@app.post("/api/paper-trades")
def create_paper_trade(item: PaperTradeInput):
    direction = item.direction.upper()
    if direction not in ("LONG", "SHORT"):
        raise HTTPException(400, "direction must be LONG or SHORT")
    valid = (item.take_profit > item.entry_price > item.stop_loss) if direction == "LONG" else (item.take_profit < item.entry_price < item.stop_loss)
    if not valid:
        raise HTTPException(400, "TP/SL must be on the correct sides of entry for the selected direction")
    created = datetime.now(timezone.utc).isoformat()
    with connect() as conn:
        cur = conn.execute(
            """INSERT INTO paper_trades(created_at,direction,entry_price,take_profit,stop_loss,quantity,source,rationale)
               VALUES(?,?,?,?,?,?,?,?)""",
            (created,direction,item.entry_price,item.take_profit,item.stop_loss,item.quantity,item.source[:80],item.rationale[:2000]),
        )
        trade_id = cur.lastrowid
    return {"id":trade_id,"status":"OPEN","created_at":created,"paper_only":True}

@app.get("/api/paper-trades")
def list_paper_trades(limit: int = Query(200, ge=1, le=1000)):
    with connect() as conn:
        rows = [dict(r) for r in conn.execute("SELECT * FROM paper_trades ORDER BY id DESC LIMIT ?",(limit,)).fetchall()]
        total = conn.execute("SELECT COUNT(*) n FROM paper_trades").fetchone()["n"]
        stats = dict(conn.execute("""SELECT
          SUM(CASE WHEN status='CLOSED' THEN 1 ELSE 0 END) closed,
          SUM(CASE WHEN status='OPEN' THEN 1 ELSE 0 END) opened,
          SUM(CASE WHEN status='CLOSED' AND pnl_net>0 THEN 1 ELSE 0 END) wins,
          SUM(CASE WHEN status='CLOSED' AND pnl_net<=0 THEN 1 ELSE 0 END) losses,
          COALESCE(SUM(CASE WHEN status='CLOSED' THEN pnl_net ELSE 0 END),0) net_pnl
          FROM paper_trades""").fetchone())
    closed=int(stats.get("closed") or 0); wins=int(stats.get("wins") or 0)
    stats["win_rate_pct"]=round(wins*100/closed,2) if closed else None
    stats["total_records"]=total
    return {"trades":rows,"stats":stats,"paper_only":True}

@app.post("/api/paper-trades/evaluate")
def evaluate_paper_trades():
    with connect() as conn:
        tick=conn.execute("SELECT price,trade_time_ms FROM market_ticks ORDER BY id DESC LIMIT 1").fetchone()
        if not tick:
            return {"evaluated":0,"message":"No live market tick available"}
        price=float(tick["price"]); now=datetime.now(timezone.utc).isoformat()
        rows=conn.execute("SELECT * FROM paper_trades WHERE status='OPEN'").fetchall()
        closed=0
        for trade in rows:
            direction=trade["direction"]
            reason=None
            if direction=="LONG":
                if price>=trade["take_profit"]: reason="TP"
                elif price<=trade["stop_loss"]: reason="SL"
            else:
                if price<=trade["take_profit"]: reason="TP"
                elif price>=trade["stop_loss"]: reason="SL"
            if reason:
                entry=float(trade["entry_price"]); qty=float(trade["quantity"])
                gross=((price-entry)*qty) if direction=="LONG" else ((entry-price)*qty)
                # Illustrative 0.1% fee per side; configurable only by editing backend code.
                fees=(entry*qty+price*qty)*0.001
                conn.execute("""UPDATE paper_trades SET status='CLOSED',exit_price=?,exit_reason=?,closed_at=?,
                    pnl_gross=?,fees=?,pnl_net=? WHERE id=?""",
                    (price,reason,now,gross,fees,gross-fees,trade["id"]))
                closed+=1
    return {"evaluated":len(rows),"closed":closed,"last_price":price,"checked_at":now,"paper_only":True}

@app.get("/api/candles")
def candles(interval: str = "1m", limit: int = Query(300, ge=1, le=1000)):
    allowed = {"1m", "5m", "15m", "1h", "4h", "1d"}
    if interval not in allowed:
        return {"error": "Unsupported interval", "allowed": sorted(allowed)}
    with connect() as conn:
        rows = conn.execute(
            "SELECT open_time_ms,open,high,low,close,volume FROM candles WHERE symbol='BTCUSD' AND interval=? ORDER BY open_time_ms DESC LIMIT ?",
            (interval, limit),
        ).fetchall()
    return {"interval": interval, "candles": [dict(r) for r in reversed(rows)]}

@app.get("/api/news")
def news(limit: int = Query(50, ge=1, le=200), offset: int = Query(0, ge=0)):
    with connect() as conn:
        total = conn.execute("SELECT COUNT(*) n FROM news_items").fetchone()["n"]
        rows = conn.execute(
            "SELECT id,source,title,url,published_at,fetched_at,summary,sentiment_label FROM news_items ORDER BY COALESCE(published_at,fetched_at) DESC LIMIT ? OFFSET ?",
            (limit, offset),
        ).fetchall()
    return {"total": total, "items": [dict(r) for r in rows]}

@app.get("/api/events")
def events(limit: int = Query(50, ge=1, le=200), category: str | None = None):
    with connect() as conn:
        if category:
            rows = conn.execute(
                "SELECT * FROM global_events WHERE category=? ORDER BY COALESCE(published_at,detected_at) DESC LIMIT ?",
                (category, limit),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM global_events ORDER BY COALESCE(published_at,detected_at) DESC LIMIT ?",
                (limit,),
            ).fetchall()
    return {"events": [dict(r) for r in rows]}

@app.get("/api/history-progress")
def history_progress():
    with connect() as conn:
        rows = conn.execute("SELECT * FROM backfill_progress ORDER BY interval").fetchall()
    return {"jobs": [dict(r) for r in rows]}

@app.get("/api/dossier")
def dossier():
    path = os.path.join(BASE, "data", "btc_deep_research_dossier_2026-12-15.json")
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        return {"error": "Research dossier is not available"}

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
