# Implementation roadmap

## Phase 1 — ingestion foundation (initial commit)
- FastAPI service and local SQLite schema.
- Binance public BTCUSDT trade stream with reconnect/backoff.
- Bounded historical one-minute candle import.
- RSS news collector with URL deduplication.
- Five-second dashboard refresh and feed health.

## Phase 2 — knowledge archive
- Rate-limited, resumable full historical candle backfill.
- Historical event/news ingestion where licensed public datasets exist.
- Source metadata, article deduplication, and event taxonomy.
- Data-quality checks and feed-lag monitoring.

## Phase 3 — research and evaluation
- Reproducible feature pipelines.
- Time-based train/validation/test splits and walk-forward evaluation.
- Research observations with fixed horizons and predeclared resolution criteria.
- Outcome ledger, uncertainty, and transparent performance metrics.

## Phase 4 — dashboard and operations
- Candlestick/volume visualization, news-event timeline, and research drill-down.
- Exportable tables and model-version comparisons.
- Deployment only after confirming persistent storage, uptime, and free-tier limits.

No exchange credentials, order endpoints, or real-money execution are part of this project.