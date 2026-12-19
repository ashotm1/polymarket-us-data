# Polymarket US Data

Tools for working with Polymarket US market data: record live order books, trades and scores around the clock, store
them compactly, download history and the exchange's daily reports, read a market's book back at any moment, and build
clean tables from all of it.

An independent project, not affiliated with or endorsed by Polymarket.

## What is in it

| Package | What it does |
|---|---|
| `polymarket/` | Exchange access on the `polymarket_us` SDK: signed websockets, subscription pools, polling rules, a one-market snapshot |
| `runtime/` | Long-running programs: one copy at a time, restart after a crash, `.env` loading, a shared log format |
| `recorder/` | The websocket and score recorders, hourly zstd storage, and the hourly Parquet builder |
| `fetch/` | Downloads: market list, minute price history, settlements, the exchange's daily Time & Sales tape and market report |
| `orderbook/` | Reading a recorded book: which hours hold a market, recorder gaps, depth near the best, the cost of walking N contracts |
| `derive/` | Tables built from the raw data: markets, price history, results, fee schedule, scores, and fills (the tape joined to the websocket trades, with taker side). `derive.daily` is the nightly run |
| `charts/` | Interactive price charts and book replay pages |

Recorders and downloads write append-only files to `data/raw/`. Everything in `data/derived/` can be rebuilt from them.
`data/` is local and not under version control.

## Quick start

Python 3.14, from the repo root:

```
uv venv .venv
uv pip install -r requirements.txt -r requirements-dev.txt
cp .env.example .env          # API keys
```

| Command | What it does |
|---|---|
| `python -m polymarket.snapshot SLUG` | One market's details and book |
| `python -m recorder.ws`, `python -m recorder.scores` | The recorders |
| `python -m recorder.ws_to_parquet --watch` | Builds each finished hour into Parquet |
| `python fetch/<script>.py` | One download |
| `python -m derive.daily` | The nightly build |
| `python -m charts --source ws` | Charts a recorded market |

## Checks

```
python -m pytest -q
python -m mypy
```

Tests on real data skip when `data/` is absent.
