# Data pipeline and integrity rules

## Live market data
- Instrument: Binance spot BTCUSDT public trade stream.
- Each trade event is stored with exchange trade time and local receive time.
- The backend reconnects with bounded exponential backoff.
- The UI must mark the feed stale when the latest event is old; a disconnected feed is never presented as live.

## Historical OHLCV
- Startup imports recent one-minute candles (default 30 days).
- `python -m backend.app.backfill_history --intervals 1d,1h` imports available Binance BTCUSDT daily and hourly history from 2017-08-17 onward.
- Every API page is committed with a persistent cursor in `backfill_progress`; rerunning resumes safely.
- Binance BTCUSDT coverage is not Bitcoin's complete history since genesis. Additional source adapters are needed for pre-listing history.
- Full one-minute history is not the default because it requires millions of rows and thousands of API requests. It can be requested explicitly after storage and rate-limit capacity are assessed.

## News and global events
- RSS feeds are polled on a separate schedule (default 120 seconds).
- Configurable feed list is set through `NEWS_FEEDS`.
- Each article retains publisher host, title, URL, publication timestamp when supplied, fetch timestamp, summary, and a basic sentiment label.
- Event taxonomy currently tags monetary policy, macroeconomics, regulation, security incidents, institutional adoption, and crypto-market headlines.
- Relevance and severity are keyword-based triage metadata. They are not an impact forecast or evidence of causality.
- RSS retention varies by publisher; this collector does not create a complete all-time news archive.

## Research and evaluation
- `research_observations` is reserved for timestamped, non-executable research classifications.
- A future evaluator must define horizon and resolution rules before measuring outcomes.
- Pending, resolved, expired, and invalidated observations must be reported separately.
- Avoid future-data leakage with time-based splits and walk-forward evaluation.

## Operations
- Backend process must stay running and have network access to collect public feeds.
- Browser polling every five seconds only refreshes the UI; it does not keep the backend alive.
- SQLite is suitable for a local single-process prototype. A hosted multi-worker deployment should migrate to persistent managed storage.
