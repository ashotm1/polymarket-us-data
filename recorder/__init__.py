"""The recorders: market data from the websocket (ws.py) and live scores (scores.py), saved as received,
and the Parquet tables built from the recordings (ws_to_parquet.py).

ws:            the matches into data/raw/ws/, and the Bitcoin up/down markets, on connections of their own, into
               data/updown/raw/ws/.
scores:        the live scores into data/raw/.
storage:       how both are stored (hourly zstd files for the websocket, gzip for scores) and the readers of both.
ws_to_parquet: hourly tables, sorted by market, then arrival.
recompress:    the websocket's gzip hours to zstd, byte for byte; run once, on 2026-12-05.
compare:       two recordings of the same hours (a laptop's and a server's copy): messages each lacks, markets in one
               only, which heard first.
The programs start at login by Startup shortcuts (install_startup.ps1).
"""
