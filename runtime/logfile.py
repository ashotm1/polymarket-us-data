"""The plain-text log every program writes, in one format.

Both recorders and the other long-running programs write
"<local date time> <KIND, padded to 9> <text>" to <prefix>-<local date>.log,
and also to problems.log unless the kind is routine, so problems.log holds
only what needs attention.

Measurements taken at intervals (the exchange's latency, the machine's load) go to CSV instead, one file per UTC day
(append_csv).
"""
import csv
import os
from collections.abc import Collection, Mapping
from datetime import datetime


class LogFile:
    def __init__(self, folder: str, prefix: str, routine: Collection[str], echo: bool = True) -> None:
        self.folder, self.prefix, self.routine, self.echo = folder, prefix, routine, echo

    def write(self, kind: str, text: str, now: datetime | None = None) -> None:
        now = now or datetime.now()
        line = f"{now:%Y-%m-%d %H:%M:%S} {kind:9} {text}"
        if self.echo:
            print(line, flush=True)
        os.makedirs(self.folder, exist_ok=True)
        for name in [f"{self.prefix}-{now:%Y-%m-%d}.log"] + ([] if kind in self.routine else ["problems.log"]):
            with open(os.path.join(self.folder, name), "a", encoding="utf-8") as f:
                f.write(line + "\n")


def append_csv(folder: str, row: Mapping[str, object], now: datetime) -> None:
    """Add one row to folder/<date of now>.csv (pass a UTC time), with the header first in a new file. A file's
    columns are those of its first row."""
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, f"{now:%Y-%m-%d}.csv")
    new = not os.path.exists(path)
    with open(path, "a", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(row))
        if new:
            w.writeheader()
        w.writerow(row)
