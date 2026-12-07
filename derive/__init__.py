"""Building the tables in data/derived from what recorder/ and fetch/ saved in data/raw.

Each module reads raw recordings or downloads and writes rebuildable tables (not in git); research reads
the tables, never the raw files.

markets:        the market list pages -> markets.csv (one row per market) and per-league stats.
price_history:  the minute price history files -> one Parquet table per sport and month.
own_trades:     the account's activity dump -> trades.csv and a market lookup.
results:        settlements per market, from markets.csv and the exchange's daily market report.
fees:           the taker fee coefficient charged by sport and date (fee_at), from the account's own fills.
market_info:    each finished match winner's market as saved within a day of its close (fees, teams, status).
fills:          the tape, the ws trades and the ws book -> every fill of the recorded markets per business day,
                with its taker side and each side's intent and route.
book_levels:    the ws book -> every OPEN message of each closed market with its level columns, one block per
                market, one file per close day.
score_lines:    the raw score files -> the score feed's lines of the tracked sports, one file per day, read once.
tennis_scores:  the score feed's tennis lines -> one row per score change (parsed sets, games, points).
market_stats:   the ws book, the tape and the score feed -> one row per in-play match-winner market, and
                one row per tennis score change.
daily:          the evening run: fetch the new report days and market info (and weekly the market list), build
                the new fills days, then rebuild results, book_levels, market_stats, set_ends and moments_joined.
"""
import ast
import ctypes
import hashlib
import json
import os
import sys

import pandas as pd

from runtime import ROOT

DATA = os.path.join(ROOT, "data")


def data(*parts: str) -> str:
    return os.path.join(DATA, *parts)


def write_parquet(df: pd.DataFrame, path: str) -> None:
    """Write a table through a temporary file and rename it into place, so a run stopped mid-write (the
    scheduled task's time limit, a crash) leaves the old table, never a cut-off file that will not open."""
    tmp = path + ".tmp"
    df.to_parquet(tmp, index=False)
    os.replace(tmp, path)


def write_json(obj: object, path: str) -> None:
    """write_parquet's rule for a JSON file."""
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(obj, fh, indent=1)
    os.replace(tmp, path)


def memory() -> tuple[float, float]:
    """(GB of RAM available on the machine, GB this process has held in RAM at most: its peak working set), for the
    build logs: a build slows sharply once its workers no longer fit in RAM (notes on the market_stats build,
    2026-12-07). NaN where they cannot be read (not Windows)."""
    if sys.platform != "win32":
        return float("nan"), float("nan")

    class Status(ctypes.Structure):
        _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong), ("total", ctypes.c_ulonglong),
                    ("avail", ctypes.c_ulonglong), ("page_total", ctypes.c_ulonglong),
                    ("page_avail", ctypes.c_ulonglong), ("virtual_total", ctypes.c_ulonglong),
                    ("virtual_avail", ctypes.c_ulonglong), ("extended", ctypes.c_ulonglong)]

    class Counters(ctypes.Structure):
        _fields_ = [("cb", ctypes.c_ulong), ("faults", ctypes.c_ulong), ("peak_ws", ctypes.c_size_t),
                    ("ws", ctypes.c_size_t), ("quota_peak_paged", ctypes.c_size_t), ("quota_paged", ctypes.c_size_t),
                    ("quota_peak_nonpaged", ctypes.c_size_t), ("quota_nonpaged", ctypes.c_size_t),
                    ("pagefile", ctypes.c_size_t), ("peak_pagefile", ctypes.c_size_t)]
    win = getattr(ctypes, "windll")
    s = Status()
    s.length = ctypes.sizeof(Status)
    avail = s.avail / 1e9 if win.kernel32.GlobalMemoryStatusEx(ctypes.byref(s)) else float("nan")
    c = Counters()
    c.cb = ctypes.sizeof(Counters)
    k32 = win.kernel32
    k32.GetCurrentProcess.restype = ctypes.c_void_p
    ok = win.psapi.GetProcessMemoryInfo(ctypes.c_void_p(k32.GetCurrentProcess()), ctypes.byref(c), c.cb)
    return avail, (c.peak_ws / 1e9 if ok else float("nan"))


def source_hash(sources: list[str]) -> str:
    """A short hash of Python source code with its docstrings and comments left out: the code parsed, every
    docstring dropped, the tree dumped. A build stamps its tables with it, so a sentence fixed in a docstring does
    not start a rebuild, while any change to the code does."""
    h = hashlib.sha1()
    for src in sources:
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                body = node.body
                if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant) \
                        and isinstance(body[0].value.value, str):
                    node.body = body[1:] or [ast.Pass()]
        h.update(ast.dump(tree).encode())
    return h.hexdigest()[:16]
