# Data pipeline and integrity rules

## Market data
- Instrument: Binance spot BTCUSDT public market stream.
- Live collector stores each public trade event with exchange trade time and local receive time.
- Historical collector imports one-minute OHLCV candles and upserts by (symbol, interval, open_time).
- Current bootstrap default is 30 days, configurable with HISTORICAL_DAYS. This is intentionally bounded for the first zero-cost run; full-history backfill is a separate rate-limited job to avoid long startup and API pressure.
- Never treat a missing or stale stream as live. The UI marks the latest trade stale after 15 seconds.

## News
- RSS sources are polled on a separate slower schedule (default 120 seconds).
- Each item retains source host, title, canonical URL, publication timestamp when supplied, fetch timestamp, summary, and a baseline sentiment label.
- RSS history is limited by each publisher's feed retention. This is not a complete historical news archive.
- Keyword sentiment is a baseline label only; it is not an impact forecast.

## Prediction research
- The schema reserves research_observations for timestamped, non-executable research classifications.
- A future evaluator must define horizon and resolution rules before measuring outcomes.
- Pending, resolved, expired, and invalidated observations must be reported separately.
- Do not calculate a success rate from unresolved observations or use future data in model features.

## Operations
- Backend process must stay running and have network access to collect public feeds.
- Browser polling every five seconds only refreshes the UI; it does not keep the backend alive.
- SQLite is suitable for a local prototype. A hosted multi-worker deployment should migrate to a managed database with persistent storage.