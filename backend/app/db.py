from __future__ import annotations

import os
import sqlite3
from pathlib import Path
from contextlib import contextmanager

DB_PATH = Path(os.getenv("DATABASE_PATH", "./data/bitcoin_research.db"))
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS market_ticks (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    symbol TEXT NOT NULL,
    price REAL NOT NULL,
    quantity REAL,
    side TEXT NOT NULL DEFAULT 'unknown',
    trade_time_ms INTEGER NOT NULL,
    received_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ticks_time ON market_ticks(trade_time_ms);

CREATE TABLE IF NOT EXISTS order_book_levels (
    side TEXT NOT NULL,
    price REAL NOT NULL,
    quantity REAL NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY(side, price)
);
CREATE INDEX IF NOT EXISTS idx_book_side_price ON order_book_levels(side, price);

CREATE TABLE IF NOT EXISTS candles (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    open_time_ms INTEGER NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    close_time_ms INTEGER NOT NULL,
    source TEXT NOT NULL DEFAULT 'binance',
    PRIMARY KEY(symbol, interval, open_time_ms)
);
CREATE INDEX IF NOT EXISTS idx_candles_time ON candles(open_time_ms);

CREATE TABLE IF NOT EXISTS news_items (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    title TEXT NOT NULL,
    url TEXT NOT NULL UNIQUE,
    published_at TEXT,
    fetched_at TEXT NOT NULL,
    summary TEXT,
    sentiment_label TEXT NOT NULL DEFAULT 'unclassified'
);
CREATE INDEX IF NOT EXISTS idx_news_published ON news_items(published_at);

CREATE TABLE IF NOT EXISTS global_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    news_id INTEGER UNIQUE,
    category TEXT NOT NULL,
    title TEXT NOT NULL,
    source TEXT NOT NULL,
    url TEXT NOT NULL,
    published_at TEXT,
    detected_at TEXT NOT NULL,
    relevance_score INTEGER NOT NULL DEFAULT 0,
    severity TEXT NOT NULL DEFAULT 'normal',
    keywords TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_events_published ON global_events(published_at);
CREATE INDEX IF NOT EXISTS idx_events_category ON global_events(category);

CREATE TABLE IF NOT EXISTS backfill_progress (
    symbol TEXT NOT NULL,
    interval TEXT NOT NULL,
    next_start_ms INTEGER NOT NULL,
    updated_at TEXT NOT NULL,
    rows_saved INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'pending',
    last_error TEXT,
    PRIMARY KEY(symbol, interval)
);

CREATE TABLE IF NOT EXISTS paper_trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    direction TEXT NOT NULL CHECK(direction IN ('LONG','SHORT')),
    entry_price REAL NOT NULL,
    take_profit REAL NOT NULL,
    stop_loss REAL NOT NULL,
    quantity REAL NOT NULL,
    status TEXT NOT NULL DEFAULT 'OPEN',
    exit_price REAL,
    exit_reason TEXT,
    closed_at TEXT,
    pnl_gross REAL,
    fees REAL NOT NULL DEFAULT 0,
    pnl_net REAL,
    source TEXT NOT NULL DEFAULT 'research',
    rationale TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS idx_paper_status ON paper_trades(status, created_at);

CREATE TABLE IF NOT EXISTS research_observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    created_at TEXT NOT NULL,
    horizon_minutes INTEGER NOT NULL,
    reference_price REAL NOT NULL,
    research_label TEXT NOT NULL,
    rationale TEXT NOT NULL,
    model_version TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    evaluated_at TEXT,
    observed_price REAL,
    price_change_pct REAL
);

CREATE TABLE IF NOT EXISTS feed_status (
    feed_name TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    last_event_at TEXT,
    last_error TEXT
);
"""

@contextmanager
def connect():
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()

def init_db() -> None:
    with connect() as conn:
        conn.executescript(SCHEMA)
        # Safe additive migrations for databases created by earlier commits.
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(news_items)")}
        tick_columns = {row["name"] for row in conn.execute("PRAGMA table_info(market_ticks)")}
        if "side" not in tick_columns:
            conn.execute("ALTER TABLE market_ticks ADD COLUMN side TEXT NOT NULL DEFAULT 'unknown'")
        if "sentiment_label" not in columns:
            conn.execute("ALTER TABLE news_items ADD COLUMN sentiment_label TEXT NOT NULL DEFAULT 'unclassified'")

def upsert_feed_status(name: str, status: str, last_event_at: str | None = None, error: str | None = None):
    with connect() as conn:
        conn.execute(
            """INSERT INTO feed_status(feed_name,status,last_event_at,last_error)
               VALUES(?,?,?,?)
               ON CONFLICT(feed_name) DO UPDATE SET
               status=excluded.status,last_event_at=excluded.last_event_at,last_error=excluded.last_error""",
            (name, status, last_event_at, error),
        )
