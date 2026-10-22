r"""Windowless launcher for the hourly Parquet build (pythonw). Used by the Startup shortcut.

    .venv\Scripts\pythonw.exe recorder\run_parquet.pyw

Runs `ws_to_parquet --watch` with no console, so it keeps going after terminals
and editors close: every finished hour of the websocket recording is built,
then again five minutes after each UTC hour turns. Logs go to
data/derived/ws/logs/. To stop it, end its pythonw.exe processes; an hour cut
off mid-build is only a .tmp file and is built again on the next start.
pythonw has no console, so errors raised before the builder's own logging
starts go to logs/stderr.log instead of nowhere.
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)      # the repository, so the packages import as they do under -m
os.chdir(ROOT)
os.makedirs(os.path.join("data", "derived", "ws", "logs"), exist_ok=True)
sys.stderr = open(os.path.join("data", "derived", "ws", "logs", "stderr.log"), "a", encoding="utf-8", buffering=1)

from recorder.ws_to_parquet import watch  # noqa: E402

watch()
