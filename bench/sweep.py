"""A day's builds at a series of worker counts: where adding workers stops paying (the server trial's tests 2 and 3).

    python -m bench.sweep --day 2026-12-15 [--workers 1,2,3,4,6,8] [--repeat 1]

For each worker count (and repeat), two jobs run over the day's hours from scratch into data/bench/tmp (removed
after each):
- parquet: the raw websocket hours into Parquet tables (recorder.ws_to_parquet.build): JSON parsing, CPU-bound.
- levels: those book tables into the level cache (derive.book_levels): NumPy over the book rows.
A job is one task per hour on a pool of that many processes. The workers ask the kernel to kill them first when
memory runs out (oom_score_adj 500), so a run that overreaches loses itself, not the recorders.

One row per job into data/bench/sweep.csv: start and end (UTC), job, workers, hours, seconds, hours_per_min, and
min_avail_mb, the least memory available during the job (sampled each second; Linux only, empty elsewhere).
The knee is the worker count past which hours_per_min stops rising, the recorder falls behind (recorder.compare over
the run's hours), or memory runs low. On a burstable plan (Lightsail) a long series also spends the CPU allowance:
the later runs then slow down whatever their worker count (whether that shows as steal in data/raw/machine is to be
seen).
"""
import argparse
import csv
import glob
import os
import shutil
import threading
import time
from collections.abc import Callable, Iterable
from datetime import datetime, timezone
from functools import partial
from multiprocessing import Pool
from typing import Any

from derive.book_levels import write_one
from recorder.ws_to_parquet import build, raw_hours
from runtime import ROOT

OUT = os.path.join(ROOT, "data", "bench")
TMP = os.path.join(OUT, "tmp")


def kill_me_first() -> None:
    """Pool initializer: when memory runs out, the kernel kills this process before the recorders (Linux)."""
    try:
        with open("/proc/self/oom_score_adj", "w") as f:
            f.write("500")
    except OSError:
        pass


def mem_available_mb() -> float | None:
    try:
        with open("/proc/meminfo") as f:
            for line in f:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) / 1024
    except OSError:
        pass
    return None


class LeastMemory:
    """The least MemAvailable seen while the block runs, sampled each second in a thread (None off Linux)."""

    def __enter__(self) -> "LeastMemory":
        self.low = mem_available_mb()
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()
        return self

    def sample(self) -> None:
        while not self.stop.wait(1.0):
            m = mem_available_mb()
            if m is not None and (self.low is None or m < self.low):
                self.low = m

    def __exit__(self, *exc: object) -> None:
        self.stop.set()
        self.thread.join()


def timed(job: str, workers: int, fn: Callable[[Any], Any], tasks: Iterable[Any]) -> dict[str, Any]:
    tasks = list(tasks)
    start = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    with LeastMemory() as mem, Pool(workers, initializer=kill_me_first) as pool:
        for _ in pool.imap_unordered(fn, tasks):
            pass
    secs = time.perf_counter() - t0
    return {"start": start.isoformat(timespec="seconds"),
            "end": datetime.now(timezone.utc).isoformat(timespec="seconds"), "job": job, "workers": workers,
            "hours": len(tasks), "seconds": round(secs, 1), "hours_per_min": round(len(tasks) / secs * 60, 2),
            "min_avail_mb": None if mem.low is None else round(mem.low)}


def save(row: dict[str, Any]) -> None:
    path = os.path.join(OUT, "sweep.csv")
    new = not os.path.exists(path)
    with open(path, "a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--day", required=True, help="the recorded UTC day to build (YYYY-MM-DD)")
    ap.add_argument("--workers", default="1,2,3,4,6,8", help="worker counts, in order (default 1,2,3,4,6,8)")
    ap.add_argument("--repeat", type=int, default=1, help="how many times to run the whole series")
    ap.add_argument("--hours", type=int, help="only the day's first N hours (a quick check of the setup)")
    a = ap.parse_args()
    hours = [(d, hh, files) for (d, hh), files in sorted(raw_hours().items()) if d == a.day][:a.hours]
    if not hours:
        raise SystemExit(f"no raw websocket hours of {a.day} under data/raw/ws (send them with deploy.push)")
    print(f"{a.day}: {len(hours)} hours; workers {a.workers}, {a.repeat} time(s); rows into {OUT}/sweep.csv",
          flush=True)
    os.makedirs(OUT, exist_ok=True)
    ws, levels = os.path.join(TMP, "ws"), os.path.join(TMP, "levels")
    for _ in range(a.repeat):
        for workers in map(int, a.workers.split(",")):
            shutil.rmtree(TMP, ignore_errors=True)
            rows = [timed("parquet", workers, partial(build, out=ws), hours)]
            books = sorted(glob.glob(os.path.join(ws, "book", a.day, "*.parquet")))
            rows.append(timed("levels", workers, write_one, [(p, os.path.join(ws, "book"), levels) for p in books]))
            for r in rows:
                save(r)
                print(f"{r['job']:8} {workers} workers: {r['seconds']:7.1f} s, {r['hours_per_min']:6.2f} hours/min, "
                      f"least memory available {r['min_avail_mb']} MB", flush=True)
    shutil.rmtree(TMP, ignore_errors=True)


if __name__ == "__main__":
    main()
