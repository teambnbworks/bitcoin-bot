# Bitcoin Research Intelligence

A Bitcoin-only, zero-budget-first research dashboard. The initial implementation focuses on reliable data collection, provenance, persistence, and transparent evaluation. It does not connect to an exchange account or place orders.

## Current scope

- Public BTCUSDT market data from Binance public REST + WebSocket feeds.
- Historical OHLCV backfill (bounded initial window; extendable incrementally).
- RSS news ingestion with source URL, publication time, fetch time, and deduplication.
- SQLite persistence for a no-cost local prototype.
- Five-second dashboard refresh; market stream remains event-driven.
- Research observations and paper-evaluation records; no real-money execution.

## Run locally

1. Install Python 3.11+.
2. Create and activate a virtual environment.
3. Install dependencies: `pip install -r backend/requirements.txt`
4. Copy `backend/.env.example` to `backend/.env` if desired.
5. Run: `uvicorn backend.app.main:app --host 127.0.0.1 --port 8000`
6. Open http://127.0.0.1:8000

The backend must remain running and have internet access to collect live external data. A browser refresh interval does not make a sleeping/free-tier host run continuously.

## Data integrity

- Store exchange event time and local receive time separately.
- Mark feed health and last-seen timestamps.
- Never label stale or disconnected data as live.
- Preserve original news URL, source, published time, and fetched time.
- Predictions/outcomes must be timestamped and evaluated only after their horizon closes.
- Keep unresolved/expired observations separate from successes and failures.

## Roadmap

1. Data ingestion + persistent storage (current foundation).
2. Historical news/event archive and source reliability metadata.
3. Research feature generation and walk-forward validation.
4. Paper-only prediction ledger and performance analytics.
5. Dashboard expansion and deployment evaluation.

## Important

This is an educational research and paper-simulation project, not financial advice. Model outputs are uncertain and must not be treated as instructions to trade.