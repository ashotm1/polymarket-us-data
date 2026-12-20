"""How long the exchange takes to answer from this machine, split into its parts.

    python -m polymarket.latency [--samples 10]     # a batch, printed with its medians
    python -m polymarket.latency --every 60         # one sample a minute into data/raw/latency/<UTC date>.csv

The exchange sits behind Cloudflare: a machine talks to Cloudflare's nearest edge, which talks to the exchange's
servers (in the US; where exactly is not published). Each sample opens a new connection to the gateway and times:
- dns_ms: the name lookup (usually answered from this machine's cache).
- connect_ms: the TCP handshake, one round trip to the edge.
- tls_ms: the TLS handshake, one more round trip plus the crypto.
- wait_ms: from the request sent to the first byte back: a round trip to the edge, the edge's round trip to the
  exchange (cf_cache shows Cloudflare did not answer from its cache), and the exchange's own work.
- server_ms: the exchange's own work, from its x-pm-server-latency header.
- origin_ms = wait_ms - connect_ms - server_ms: about the edge's round trip to the exchange.
- colo: the edge's airport code, from cf-ray (IAD is Washington Dulles).
A message on an open websocket takes about half of connect_ms + origin_ms to arrive. The request asks for the book
of a market that does not exist (a 404 the exchange answers itself), so it reads no data. From a laptop on Wi-Fi on
2026-12-20 (medians of 4): connect 29 ms, wait 69 ms, server 5.5 ms, origin 33 ms; curl's timings of the same request
agreed.
"""
import argparse
import os
import secrets
import socket
import ssl
import statistics
import time
from datetime import datetime, timezone
from typing import Any

from polymarket import GATEWAY
from runtime import ROOT
from runtime.logfile import LogFile, append_csv
from runtime.process import keep_running, single_instance

HOST = GATEWAY.removeprefix("https://")
TIMEOUT = 5.0
OUT = os.path.join(ROOT, "data", "raw", "latency")
TIMES = ("dns_ms", "connect_ms", "tls_ms", "wait_ms", "server_ms", "origin_ms")


def sample(host: str = HOST, timeout: float = TIMEOUT) -> dict[str, Any]:
    """One timed request; the times are None from the step that failed on (error says why)."""
    row: dict[str, Any] = {"colo": None, "status": None, "cf_cache": None, **dict.fromkeys(TIMES), "error": None}
    path = f"/v1/markets/latency-probe-{secrets.token_hex(4)}/book"
    try:
        t0 = time.perf_counter()
        addr = str(socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)[0][4][0])
        t1 = time.perf_counter()
        with socket.create_connection((addr, 443), timeout) as raw:
            t2 = time.perf_counter()
            # send each write at once (as curl does): with Nagle's rule the request waits for the acknowledgement of
            # the handshake's last message, which added ~60 ms to wait_ms on 2026-12-20
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            with ssl.create_default_context().wrap_socket(raw, server_hostname=host) as s:
                t3 = time.perf_counter()
                s.sendall(f"GET {path} HTTP/1.1\r\nHost: {host}\r\nUser-Agent: latency-probe\r\n"
                          "Connection: close\r\n\r\n".encode())
                head = s.recv(1)
                t4 = time.perf_counter()
                while b"\r\n\r\n" not in head and len(head) < 65536:
                    more = s.recv(4096)
                    if not more:
                        break
                    head += more
    except OSError as e:
        row["error"] = f"{type(e).__name__}: {e}"[:200]
        return row
    lines = head.split(b"\r\n\r\n")[0].decode("latin-1").split("\r\n")
    headers = {k.strip().lower(): v.strip() for k, _, v in (h.partition(":") for h in lines[1:])}
    ms = [round((b - a) * 1000, 1) for a, b in ((t0, t1), (t1, t2), (t2, t3), (t3, t4))]
    row.update(dns_ms=ms[0], connect_ms=ms[1], tls_ms=ms[2], wait_ms=ms[3],
               status=int(lines[0].split()[1]) if len(lines[0].split()) > 1 else None,
               colo=headers.get("cf-ray", "").rpartition("-")[2] or None, cf_cache=headers.get("cf-cache-status"))
    try:
        row["server_ms"] = float(headers["x-pm-server-latency"])
        row["origin_ms"] = round(ms[3] - ms[1] - row["server_ms"], 1)
    except (KeyError, ValueError):
        pass
    return row


def every(seconds: float) -> None:
    """One sample each `seconds`, on the clock, appended to OUT/<UTC date>.csv, until stopped."""
    log = LogFile(os.path.join(OUT, "logs"), "latency", ()).write
    os.makedirs(OUT, exist_ok=True)
    lock = single_instance(os.path.join(OUT, "latency.lock"))
    if lock is None:
        log("START", f"pid {os.getpid()}: another latency sampler is already running, exiting")
        return

    def run() -> None:
        log("START", f"pid {os.getpid()}, one sample every {seconds:.0f} s into {OUT}")
        while True:
            time.sleep(seconds - time.time() % seconds)
            now = datetime.now(timezone.utc)
            append_csv(OUT, {"time": now.isoformat(timespec="seconds"), **sample()}, now)

    keep_running(run, crashed=lambda tb: log("ERROR", "latency sampler crashed, restarting in 30 s: " + tb),
                 stopped=lambda: log("STOP", "latency sampler stopped"))


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("--samples", type=int, default=10, help="how many to take and print (default 10)")
    ap.add_argument("--every", type=float, help="seconds between samples, kept up until stopped, into files")
    a = ap.parse_args()
    if a.every:
        every(a.every)
        return
    rows = []
    for i in range(a.samples):
        rows.append(sample())
        r = rows[-1]
        print(r["error"] or "  ".join(f"{k} {r[k]}" for k in ("colo", "status", *TIMES)), flush=True)
        if i < a.samples - 1:
            time.sleep(1)
    good = [r for r in rows if not r["error"]]
    if good:
        print("median  " + "  ".join(f"{k} {statistics.median(r[k] for r in good if r[k] is not None):.1f}"
                                     for k in TIMES if any(r[k] is not None for r in good)))


if __name__ == "__main__":
    main()
