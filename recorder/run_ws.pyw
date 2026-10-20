r"""Windowless launcher for the websocket recorder (pythonw). Used by the Startup shortcut.

    .venv\Scripts\pythonw.exe recorder\run_ws.pyw

Runs recorder/ws.py with no console, so it keeps going after terminals and
editors close. Logs go to data/raw/ws/logs/ as usual. To stop it, end the
pythonw.exe process (Task Manager); at most a minute of unflushed data is lost.
pythonw has no console, so errors raised before the recorder's own logging
starts (a broken import, say) go to logs/stderr.log instead of nowhere.
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)      # the repository, so the recorder's packages import as they do under -m
os.chdir(ROOT)
os.makedirs(os.path.join("data", "raw", "ws", "logs"), exist_ok=True)
sys.stderr = open(os.path.join("data", "raw", "ws", "logs", "stderr.log"), "a", encoding="utf-8", buffering=1)

from recorder.ws import main  # noqa: E402

main()
