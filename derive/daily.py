"""The evening run: fetch the exchange's new report days, build their fills, then rebuild results and book_levels.

    python -m derive.daily            # what derive/install_task.ps1 schedules (with pythonw: no window)
    python -m derive.daily --api-user "-m mybot"   # skip steps 3 and 4 while a program run that way is running

Another evening script can run these steps (run_steps) and add its own after them, under the same log and lock.

Steps, logged to data/derived/logs/daily-<local date>.log:
  1. fetch/fetch_exchange_reports.py --since 20261017: the tape and the daily market report, missing days
     only. They are static files, not the API, so this never shares the API's per-IP rate limit.
  2. derive.fills: the tape's business days not built yet (every fill of the recorded markets with its taker
     side and route), about 15 s a day. Every websocket fill has its twin on the tape, so a new day where some
     found none is logged as a WARNING: the websocket table then holds fills twice, or fills the tape lacks.
  3. fetch/fetch_market_info.py saves each match winner that finished in the last 3 days, once (~700
     requests, a few minutes), then derive.market_info builds the table; a fee coefficient read there that
     differs from the exchange's posted one (derive.fees.POSTED) is logged as a WARNING. Skipped
     while an API user runs, like step 4.
  4. Once a week (the newest complete snapshot over 7 days old): fetch/fetch_markets.py downloads the closed-
     market list again (~12 min of API requests, ~180 MB a snapshot), then derive.markets rebuilds
     markets.csv. Skipped while an API user runs (a program whose command line matches an --api-user pattern),
     since the download shares its per-IP rate limit; it is tried again the next evening. derive.markets reads every snapshot, so its build slows as they accumulate.
  5. fetch/fetch_updown.py and derive.updown: the Bitcoin up/down windows settled since, their index's seconds (about
     30 requests a day, so an API user does not stop it) and the day's fills of these markets.
  6. derive.results: settlements from markets.csv, the reports and the up/down windows (with its checks).
  7. derive.book_levels build: the level columns of each new book hour, stored once (orderbook.cache), so a
     reader of many markets' books takes them rather than computing them from the depth lists (about a minute a
     night).
A step that fails is logged and the next one still runs. Every step runs on WORKERS (3) processes; the free
RAM at the start is logged, since a run beside the recorders and other programs can crowd them. A lock file
makes a second copy exit. derive/install_task.ps1 schedules it daily at 19:30 New York time (the day's files appear
around 17:45); a run missed while the laptop slept starts at the next wake. The task stops a run after 4 h; every
table is written through a temporary file (derive.write_parquet), so a stopped run leaves the old tables.
"""
import argparse
import calendar
import os
import subprocess
import sys
import time
import traceback

from derive import book_levels, data, fees, fills, market_info, memory, results, updown
from runtime import ROOT
from runtime.process import single_instance

LOGS = data("derived", "logs")
SINCE = "20261017"          # the first day of the ws recordings; older report days are not needed
WORKERS = 3                 # the default pool size
MARKET_LIST_DAYS = 7        # the closed-market list is downloaded again once a week
NO_WINDOW = getattr(subprocess, "CREATE_NO_WINDOW", 0)


def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def market_list_age_days():
    """Days since the newest complete market-list snapshot (a dated folder holding its summary.json)."""
    root = data("raw", "markets")
    done = [d for d in os.listdir(root)
            if len(d) == 10 and d[4] == "-" and os.path.exists(os.path.join(root, d, "summary.json"))]
    if not done:
        return float("inf")
    return (time.time() - calendar.timegm(time.strptime(max(done), "%Y-%m-%d"))) / 86400


def running(pattern):
    """Whether a python process whose command line matches the regex pattern is running. Read from the process
    list, not by taking that program's lock, which would make a copy starting at that moment exit."""
    if sys.platform != "win32":
        return False
    ps = ("(Get-CimInstance Win32_Process -Filter \"Name like 'python%'\" | "
          "Where-Object { $_.CommandLine -match $env:DAILY_PATTERN } | Measure-Object).Count")
    r = subprocess.run(["powershell", "-NoProfile", "-Command", ps], capture_output=True, text=True, timeout=60,
                       creationflags=NO_WINDOW, env={**os.environ, "DAILY_PATTERN": pattern})
    return r.stdout.strip() not in ("", "0")


def step(name, fn):
    t0 = time.time()
    log(f"--- {name}")
    try:
        fn()
        log(f"--- {name} done in {time.time() - t0:.0f} s")
        return True
    except BaseException as e:       # SystemExit from a build counts as a failure, not as the end of the run
        if isinstance(e, KeyboardInterrupt):
            raise
        log(f"--- {name} FAILED after {time.time() - t0:.0f} s:\n{traceback.format_exc()}")
        return False


def unmatched(built, days):
    """(day, websocket fills, how many found no twin on the tape) for those of days that have any. built: the table
    fills.build returns, which holds every day built so far."""
    if not len(built):
        return []
    b = built[built.day.isin(days) & (built.ws_matched != built.ws_fills)]
    return [(r.day, int(r.ws_fills), int(r.ws_fills - r.ws_matched)) for r in b.itertuples()]


def open_run():
    """Send stdout and stderr to the day's log file and take the run's lock: (log file, lock), or None when another
    run holds the lock. The caller keeps the lock until it ends."""
    os.makedirs(LOGS, exist_ok=True)
    out = open(os.path.join(LOGS, f"daily-{time.strftime('%Y-%m-%d')}.log"), "a", buffering=1, encoding="utf-8")
    sys.stdout = sys.stderr = out
    lock = single_instance(os.path.join(LOGS, "daily.lock"))
    if lock is None:
        log("another daily run holds the lock; exiting")
        return None
    log(f"start: {WORKERS} workers ({memory()[0]:.1f} GB available)")
    return out, lock


def run_steps(w, out, api_users=()):
    """Steps 1-7 on w workers, their subprocesses writing to the log file out. api_users: command-line patterns
    of programs that share the API's per-IP rate limit; steps 3 and 4 are skipped while one of them runs."""

    def api_user_running():
        return next((p for p in api_users if running(p)), None)

    def run(*args):
        r = subprocess.run([sys.executable, *args], cwd=ROOT, stdout=out, stderr=subprocess.STDOUT,
                           creationflags=NO_WINDOW)
        if r.returncode:
            raise RuntimeError(f"{' '.join(args)} exited {r.returncode}")

    def fetch():
        run(os.path.join("fetch", "fetch_exchange_reports.py"), "--since", SINCE)

    def fills_step():
        days = fills.todo()
        for day, n, lost in unmatched(fills.build(workers=w), days):
            log(f"WARNING fills {day}: {lost:,} of {n:,} websocket fills found no twin on the tape; look for trade ids "
                f"held twice in data/derived/ws/trades (the fills table itself is made from the tape)")

    def market_info_step():
        if (who := api_user_running()) is not None:
            log(f"market info: {who!r} is running (the requests share its API rate limit); tried next evening")
            return
        run(os.path.join("fetch", "fetch_market_info.py"))
        t = market_info.build()
        t = t[t.fee_read_at >= time.time() - 2 * 86400]
        t = t.dropna(subset=["fee_coefficient_first"])
        off = t[(t.fee_coefficient_first - fees.POSTED).abs() > 1e-6]
        for sport, g in off.groupby("sport"):
            log(f"WARNING fee change? {sport}: {len(g)} of {(t.sport == sport).sum()} markets read in the last 2 days "
                f"have θ {sorted(float(x) for x in g.fee_coefficient_first.unique())}, POSTED in derive/fees.py is "
                f"{fees.POSTED}; read the exchange's fee page, check own taker fills and update derive/fees.py")
        if not len(off):
            log(f"fees: {len(t)} markets read in the last 2 days all show the posted θ {fees.POSTED}")

    def market_list():
        age = market_list_age_days()
        if age < MARKET_LIST_DAYS:
            log(f"market list: newest snapshot {age:.1f} days old, downloaded again after {MARKET_LIST_DAYS}")
            return
        if (who := api_user_running()) is not None:
            log(f"market list: {who!r} is running (the download shares its API rate limit); tried next evening")
            return
        run(os.path.join("fetch", "fetch_markets.py"))
        run("-m", "derive.markets")

    def updown_step():
        run(os.path.join("fetch", "fetch_updown.py"))
        updown.build(workers=w)

    step("fetch the exchange's report days", fetch)
    step("fills (taker side and route of each fill)", fills_step)
    step("market info (each finished match winner, once)", market_info_step)
    step("market list (weekly)", market_list)
    step("up/down markets (windows, index, fills)", updown_step)
    step("results", lambda: results.build(workers=w))
    step("book_levels (the level columns of each book hour)", lambda: book_levels.build(workers=w))


def main():
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--api-user", action="append", default=[], metavar="PATTERN",
                    help="command-line regex of a program sharing the API rate limit (repeatable)")
    a = ap.parse_args()
    opened = open_run()
    if opened is None:
        return
    run_steps(WORKERS, opened[0], a.api_user)
    log("end")


if __name__ == "__main__":
    main()
