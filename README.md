# Bitcoin Research Intelligence

A Bitcoin-only, zero-budget-first research dashboard. The project prioritizes data provenance, historical context, news/event knowledge, and reproducible paper research. It does not connect to exchange accounts or place orders.

## Current implementation

- Public Binance BTCUSDT trade stream with reconnect/backoff.
- Recent one-minute OHLCV import on backend startup (default 30 days).
- Resumable historical OHLCV importer for full available Binance BTCUSDT daily and hourly history, starting from the pair's listing-era history.
- SQLite persistence for local zero-cost development.
- RSS collection from crypto and selected macroeconomic publishers.
- GDELT global news collection for Bitcoin coverage, plus a bounded recent-news backfill utility.
- Transparent keyword-based sentiment and event classification.
- API endpoints for market summary, candles, news, events, feed health, and backfill progress.
- Dashboard refresh every five seconds; market collection runs independently of the browser.

## Run locally

1. Install Python 3.11+.
2. From the repository root, create and activate a virtual environment.
3. Install dependencies: `pip install -r backend/requirements.txt`
4. Copy `backend/.env.example` to `backend/.env` if desired.
5. Start the backend: `uvicorn backend.app.main:app --host 127.0.0.1 --port 8000`
6. Open http://127.0.0.1:8000

## Import recent global news archive

GDELT DOC 2.0 can search a rolling window of approximately three months of global news coverage. To seed recent article metadata, run:

\`\`\`bash
python -m backend.app.backfill_gdelt --days 30
\`\`\`

Use \`--days 89\` for a longer recent window. The script waits between requests and deduplicates article URLs. GDELT's article-list response is capped at 250 records per request, so this is a partial archive, not a complete capture of every article. The live collector polls the latest rolling window periodically. GDELT provides article metadata; it does not guarantee full article text.

## Import historical data

In a second terminal, from the repository root, run:

```bash
python -m backend.app.backfill_history --intervals 1d,1h
```

The importer checkpoints each page in SQLite and resumes from the saved cursor if interrupted. It uses public Binance REST market data and does not require an API key. To request other supported Binance kline intervals, pass them explicitly, for example `--intervals 4h,1d`. Full one-minute history is intentionally not the default because it involves millions of rows and thousands of API pages; the live trade stream plus recent 1m candles cover the initial prototype.

## Contributor-supplied research dossier

A structured archive of the December 15, 2026 dossier is stored at
`data/btc_deep_research_dossier_2026-12-15.json` and exposed read-only at
`/api/dossier`. The dashboard labels it as user-supplied and unverified.
It preserves historical eras, cycle reference values, major event claims,
research domains, and truth-audit handling rules. The supplied snapshot and
2025-2026 claims are not promoted to verified/live market data. Scenario
probabilities and price-level narratives are not used to generate trade calls.

## Data coverage caveats

- Binance BTCUSDT history begins with that exchange pair's listing-era coverage, not Bitcoin's genesis in 2009.
- The 1d and 1h backfill covers the available Binance pair history. The startup 1m import is bounded to the most recent 30 days by default.
- RSS feeds expose only the publisher's retained feed window. GDELT adds broad multilingual global coverage over a rolling recent window, but article-list results are capped and are not exhaustive. The event table classifies collected articles; it does not prove that an event caused a price move.
- Keyword sentiment/event tags are triage baselines, not trained AI predictions.
- Free endpoints can throttle, change, or become unavailable. Feed health and timestamps must be checked before treating data as current.

## Data integrity

- Store exchange event time and local receive time separately.
- Mark feed health and last-seen timestamps.
- Never label stale or disconnected data as live.
- Preserve original news URL, source, publication time, and fetch time.
- Keep unresolved/expired research observations separate from resolved outcomes.
- Do not calculate success rates from pending observations or use future data in model features.

## Operations

The backend process must remain running and have internet access to collect external data. A five-second browser refresh does not keep a sleeping/free-tier host alive. SQLite is appropriate for a single-process local prototype; a hosted multi-worker deployment should use persistent storage and a database designed for concurrent access.

## Important

This is an educational research and paper-simulation project, not financial advice. Model outputs are uncertain and are not instructions to trade.