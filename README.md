# Polymarket US Data

Tools for working with Polymarket US market data, sports and the Bitcoin up/down markets: record live order books, trades
and scores around the clock, store them compactly, download history and the exchange's daily reports, read a market's book back at any moment, and build
clean tables from all of it.

An independent project, not affiliated with or endorsed by Polymarket.

## What is in it

| Package | What it does |
|---|---|
| `polymarket/` | Exchange access on the `polymarket_us` SDK: signed websockets, subscription pools, polling rules, a one-market snapshot, the Bitcoin up/down windows and the index they settle on |
| `runtime/` | Long-running programs: one copy at a time, restart after a crash, `.env` loading, a shared log format |
| `recorder/` | The websocket and score recorders, hourly zstd storage, and the hourly Parquet builder |
| `fetch/` | Downloads: market list, minute price history, settlements, the exchange's daily Time & Sales tape and market report, the up/down windows with their index second by second |
| `orderbook/` | Reading a recorded book: which hours hold a market, recorder gaps, depth near the best, the cost of walking N contracts |
| `derive/` | Tables built from the raw data: markets, price history, results, fee schedule, scores, and fills (the tape joined to the websocket trades, with taker side). `derive.daily` is the nightly run |
| `charts/` | Interactive price charts and book replay pages |
| `deploy/` | Running the recorders on a rented Linux server: one-time setup, shipping committed code, copying finished hours back |
| `bench/` | Measuring a server: build speed at several worker counts, and reads from the provider's bucket against its own disk |

Recorders and downloads write append-only files to `data/raw/`. Everything in `data/derived/` can be rebuilt from them.
`data/` is local and not under version control. The Bitcoin up/down markets (5 min, 15 min, 1 h and 1 day, around the
clock) have a tree of their own, `data/updown/{raw,derived}`, laid out the same way, so what reads a match's book reads
theirs with that folder.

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
| `python fetch/fetch_updown.py --since 2026-09-22`, then `python -m derive.updown` | Bitcoin up/down: every window, its index and its fills |
| `python -m charts --sport crypto --league 5m` | Charts one of those windows against the index |

## Recorders on a server

For an Ubuntu server reached by an alias in `~/.ssh/config` (`HostName`, `User app`, `IdentityFile`):

```
python -m deploy.provision HOST [--login ubuntu]   # once: updates, firewall, keys-only SSH, user app, Python
python -m deploy.ship HOST --role recorders        # the committed code and the scope file; restarts on change
python -m deploy.pull HOST                         # finished hours into data/servers/HOST/raw/
python -m deploy.push HOST PATH...                 # files of data/ to the server, at the same paths
```

The recorders run there as systemd user services (`deploy/services/`), restarted after any exit. The websocket
recorder needs the API key in `~/app/secrets.env` on the server (mode 600). Details: `deploy/__init__.py`.

## Checks

```
python -m pytest -q
python -m mypy
```

Tests on real data skip when `data/` is absent.
