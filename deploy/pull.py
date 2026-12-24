"""Copy finished hour files, the logs and the probes' CSV files from a server to the laptop.

    python -m deploy.pull HOST [--to DIR] [--min-age 10] [--dry-run]

From the server's ~/app/data/raw/{ws,scores,latency,machine}/ into DIR, in the same layout, and from its
~/app/data/updown/raw/ws/ (the up/down markets) into updown/raw/ beside DIR. DIR defaults to data/servers/HOST/raw/,
kept apart from the laptop's own recordings while the two are compared (both write files of the same names).

Copied: each hour file (`<date>/<hour>[.n].jsonl.zst`, `.jsonl.gz`) whose hour ended at least --min-age minutes ago
and that DIR lacks or holds at another size, and each log or CSV file whose size differs. An hour file is complete
about a minute after its hour (the recorders write once a minute and close an hour at their first write after it),
so 10 minutes leaves room; a file copied earlier could be half-written. An hour file arrives as .part and takes its
name only when its sha256 matches the server's; a log or CSV file is copied as it is (it may grow during the copy,
and the next pull copies it again). Files keep the server's modification time.

Three connections for each of the two folders: a listing (path, size), the sha256 of the hour files to copy, then one sftp batch.
"""
import argparse
import os
import re
import time
from datetime import UTC, datetime, timedelta

from deploy import ssh
from runtime import ROOT

REMOTE = {"app/data/raw": "ws scores latency machine", "app/data/updown/raw": "ws"}    # under the server's home
HOUR = re.compile(r"(\d{4}-\d{2}-\d{2})/(\d{2})(?:\.\d+)?\.jsonl\.(?:zst|gz)$")


def hour_end(path: str) -> datetime | None:
    """When the hour a file holds ends (UTC), or None if the path is not an hour file."""
    m = HOUR.search(path)
    if m is None:
        return None
    return datetime.strptime(m[1] + m[2], "%Y-%m-%d%H").replace(tzinfo=UTC) + timedelta(hours=1)


def pick(remote: dict[str, int], local: dict[str, int], now: datetime,
         min_age: timedelta) -> tuple[list[str], list[str]]:
    """(hour files to copy, logs and CSV files to copy), from the sizes on the server and in DIR."""
    hours, logs = [], []
    for path, size in sorted(remote.items()):
        if local.get(path) == size:
            continue
        if path.endswith((".log", ".csv")):
            logs.append(path)
        else:
            end = hour_end(path)
            if end is not None and now - end >= min_age:
                hours.append(path)
    return hours, logs


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("host", help="ssh destination (an alias in ~/.ssh/config, user app)")
    ap.add_argument("--to", help="folder to copy into (default data/servers/HOST/raw)")
    ap.add_argument("--min-age", type=float, default=10, help="minutes since an hour ended before it is copied")
    ap.add_argument("--dry-run", action="store_true", help="say what would be copied, copy nothing")
    a = ap.parse_args()
    to = a.to or os.path.join(ROOT, "data", "servers", a.host, "raw")
    bad = [p for remote in REMOTE for p in copy(a.host, remote, folder(to, remote), a.min_age, a.dry_run)]
    if bad:
        raise SystemExit(f"{len(bad)} files differ from the server's sha256 and were not kept: {bad[:5]}")


def folder(to: str, remote: str) -> str:
    """Where a folder of the server goes: laid out around DIR as around ~/app/data/raw."""
    return os.path.normpath(os.path.join(to, os.path.relpath(remote, "app/data/raw")))


def copy(host: str, base: str, to: str, min_age: float, dry_run: bool) -> list[str]:
    """Copy what is missing from the server's folder `base` into `to`; returns the files that arrived damaged."""
    listing = ssh.run(host, f"cd ~/{base} 2>/dev/null && find {REMOTE[base]} -type f "
                            "\\( -name '*.jsonl.*' -o -name '*.log' -o -name '*.csv' \\) "
                            "-printf '%p\\t%s\\n' 2>/dev/null || true", capture=True).decode()
    remote = {p: int(s) for p, s in (line.split("\t") for line in listing.splitlines())}
    local = {p: os.path.getsize(os.path.join(to, p)) for p in remote if os.path.isfile(os.path.join(to, p))}
    hours, logs = pick(remote, local, datetime.now(UTC), timedelta(minutes=min_age))
    size = sum(remote[p] for p in hours + logs)
    print(f"{host} {base}: {len(remote)} files on the server; to copy {len(hours)} hour files and {len(logs)} logs, "
          f"{size / 1e6:.1f} MB, into {to}")
    if dry_run or not hours + logs:
        return []

    want = {}
    if hours:
        out = ssh.run(host, f"cd ~/{base} && xargs -0 sha256sum --", stdin="\0".join(hours).encode(),
                      capture=True).decode()
        want = {p: h for h, p in (line.split("  ", 1) for line in out.splitlines())}
    for p in hours + logs:
        os.makedirs(os.path.dirname(os.path.join(to, p)), exist_ok=True)
    t0 = time.time()
    ssh.sftp(host, "".join(f'get -p "{base}/{p}" "{p}.part"\n' for p in hours + logs), cwd=to)
    bad = []
    for p in hours + logs:
        part = os.path.join(to, p + ".part")
        if p in want and ssh.file_sha256(part) != want[p]:
            bad.append(p)
            os.remove(part)
        else:
            os.replace(part, os.path.join(to, p))
    took = time.time() - t0
    print(f"copied {len(hours) + len(logs) - len(bad)} files in {took:.0f} s ({size / 1e6 / max(took, 1e-3):.1f} MB/s)")
    return bad


if __name__ == "__main__":
    main()
