"""The machine's load at intervals (Linux, from /proc): CPU busy and stolen, memory, disk and network traffic, and
each recorder's own CPU and memory.

    python -m deploy.monitor [--every 60]

One row per interval into data/raw/machine/<UTC date>.csv, each over the interval since the row before:
- cpu_pct: the busy share of all cores (user, nice, system, irq, softirq; 100 = every core busy).
- steal_pct: the share of time the machine's virtual cores were ready to run while the provider's host ran
  something else: a crowded host, or a burstable plan held down to its baseline (whether Lightsail's limit shows
  here is to be seen).
- iowait_pct: idle while waiting for the disk. load1: the 1-minute load average.
- mem_used_mb (total minus available), mem_avail_mb, swap_used_mb.
- disk_read_mbs, disk_write_mbs: MB/s over the whole disks. net_rx_mbs, net_tx_mbs: MB/s over every interface but
  loopback.
- <program>_cpu_pct (of one core) and <program>_rss_mb for each program in WATCH (found by its `python -m` module),
  empty while it is not running or when it restarted within the interval.
"""
import argparse
import os
import re
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from runtime import ROOT
from runtime.logfile import LogFile, append_csv
from runtime.process import keep_running, single_instance

OUT = os.path.join(ROOT, "data", "raw", "machine")
WATCH = {"ws": "recorder.ws", "scores": "recorder.scores"}
DISK = re.compile(r"(sd[a-z]+|vd[a-z]+|xvd[a-z]+|nvme\d+n\d+)")     # whole disks, not their partitions
MB = 1e6


def cpu_fields(stat: str) -> dict[str, int]:
    """The machine's CPU time (ticks) by state, from /proc/stat's first line (guest time is inside user)."""
    names = ("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal")
    return dict(zip(names, map(int, stat.split("\n", 1)[0].split()[1:9])))


def meminfo(text: str) -> dict[str, int]:
    """/proc/meminfo in kB."""
    return {k: int(v.split()[0]) for k, _, v in (line.partition(":") for line in text.splitlines()) if v}


def disk_bytes(text: str) -> tuple[int, int]:
    """(read, written) bytes over the whole disks, from /proc/diskstats (sectors of 512 bytes)."""
    r = w = 0
    for line in text.splitlines():
        f = line.split()
        if len(f) > 9 and DISK.fullmatch(f[2]):
            r, w = r + int(f[5]) * 512, w + int(f[9]) * 512
    return r, w


def net_bytes(text: str) -> tuple[int, int]:
    """(received, sent) bytes over every interface but loopback, from /proc/net/dev."""
    rx = tx = 0
    for line in text.splitlines()[2:]:
        name, _, rest = line.partition(":")
        if name.strip() != "lo":
            f = rest.split()
            rx, tx = rx + int(f[0]), tx + int(f[8])
    return rx, tx


def proc_cpu_ticks(stat: str) -> int:
    """utime + stime of a process, from /proc/<pid>/stat (the name in brackets may hold spaces)."""
    f = stat.rpartition(")")[2].split()
    return int(f[11]) + int(f[12])


def units() -> tuple[int, int]:
    """(clock ticks per second, page size in bytes)."""
    if sys.platform == "win32":
        raise OSError("deploy.monitor reads /proc: Linux only")
    return os.sysconf("SC_CLK_TCK"), os.sysconf("SC_PAGE_SIZE")


def read(path: str) -> str:
    with open(path, encoding="utf-8", errors="replace") as f:
        return f.read()


def find_programs() -> dict[str, int]:
    """{name in WATCH: pid} of the running `python -m <module>` processes."""
    found = {}
    wanted = {m: n for n, m in WATCH.items()}
    for pid in filter(str.isdigit, os.listdir("/proc")):
        try:
            args = read(f"/proc/{pid}/cmdline").split("\0")
        except OSError:
            continue
        for i, a in enumerate(args[:-1]):
            if a == "-m" and args[i + 1] in wanted:
                found[wanted[args[i + 1]]] = int(pid)
    return found


@dataclass
class Snapshot:
    at: float
    cpu: dict[str, int]
    disk: tuple[int, int]
    net: tuple[int, int]
    procs: dict[str, tuple[int, int]] = field(default_factory=dict)     # name -> (pid, cpu ticks)

    @classmethod
    def take(cls) -> "Snapshot":
        snap = cls(time.monotonic(), cpu_fields(read("/proc/stat")), disk_bytes(read("/proc/diskstats")),
                   net_bytes(read("/proc/net/dev")))
        for name, pid in find_programs().items():
            try:
                snap.procs[name] = (pid, proc_cpu_ticks(read(f"/proc/{pid}/stat")))
            except OSError:
                pass
        return snap


def row(before: Snapshot, after: Snapshot) -> dict[str, Any]:
    dt = after.at - before.at
    d = {k: after.cpu[k] - before.cpu[k] for k in after.cpu}
    total = sum(d.values()) or 1
    mem = meminfo(read("/proc/meminfo"))
    out: dict[str, Any] = {
        "cpu_pct": round(100 * (d["user"] + d["nice"] + d["system"] + d["irq"] + d["softirq"]) / total, 1),
        "steal_pct": round(100 * d["steal"] / total, 2), "iowait_pct": round(100 * d["iowait"] / total, 2),
        "load1": float(read("/proc/loadavg").split()[0]),
        "mem_used_mb": round((mem["MemTotal"] - mem["MemAvailable"]) / 1024),
        "mem_avail_mb": round(mem["MemAvailable"] / 1024),
        "swap_used_mb": round((mem.get("SwapTotal", 0) - mem.get("SwapFree", 0)) / 1024),
        "disk_read_mbs": round((after.disk[0] - before.disk[0]) / MB / dt, 3),
        "disk_write_mbs": round((after.disk[1] - before.disk[1]) / MB / dt, 3),
        "net_rx_mbs": round((after.net[0] - before.net[0]) / MB / dt, 3),
        "net_tx_mbs": round((after.net[1] - before.net[1]) / MB / dt, 3)}
    tick, page = units()
    for name in WATCH:
        out[f"{name}_cpu_pct"] = out[f"{name}_rss_mb"] = None
        if name in before.procs and name in after.procs and before.procs[name][0] == after.procs[name][0]:
            pid = after.procs[name][0]
            out[f"{name}_cpu_pct"] = round(100 * (after.procs[name][1] - before.procs[name][1]) / tick / dt, 2)
            try:
                out[f"{name}_rss_mb"] = round(int(read(f"/proc/{pid}/statm").split()[1]) * page / MB)
            except OSError:
                pass
    return out


def every(seconds: float) -> None:
    log = LogFile(os.path.join(OUT, "logs"), "monitor", ()).write
    os.makedirs(OUT, exist_ok=True)
    lock = single_instance(os.path.join(OUT, "monitor.lock"))
    if lock is None:
        log("START", f"pid {os.getpid()}: another monitor is already running, exiting")
        return

    def run() -> None:
        log("START", f"pid {os.getpid()}, one row every {seconds:.0f} s into {OUT}")
        before = Snapshot.take()
        while True:
            time.sleep(seconds - time.time() % seconds)
            after = Snapshot.take()
            now = datetime.now(timezone.utc)
            append_csv(OUT, {"time": now.isoformat(timespec="seconds"), **row(before, after)}, now)
            before = after

    keep_running(run, crashed=lambda tb: log("ERROR", "monitor crashed, restarting in 30 s: " + tb),
                 stopped=lambda: log("STOP", "monitor stopped"))


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--every", type=float, default=60, help="seconds between rows (default 60)")
    every(ap.parse_args().every)


if __name__ == "__main__":
    main()
