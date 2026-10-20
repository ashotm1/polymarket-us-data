"""How the recorders save data: hourly gzip files that only ever grow.

Lines are buffered in memory and each flush (once a minute) appends them as
one gzip member to <folder>/<UTC date>/<UTC hour>.jsonl.gz. A crash loses at
most the unflushed lines, a file cut off mid-write still reads up to its last
whole member, and files go by write time, so an hour's file can start with up
to a minute of the previous hour (every line carries its own times).
"""
import gzip
import os
from datetime import datetime, timezone


class HourlyGzip:
    def __init__(self, folder: str) -> None:
        self.folder = folder
        self.lines: list[str] = []
        self.bytes = 0            # uncompressed bytes written so far

    def add(self, line: str) -> None:
        self.lines.append(line)

    def flush(self) -> None:
        if self.lines:
            data = "".join(self.lines).encode("utf-8")
            now = datetime.now(timezone.utc)
            d = os.path.join(self.folder, f"{now:%Y-%m-%d}")
            os.makedirs(d, exist_ok=True)
            with open(os.path.join(d, f"{now:%H}.jsonl.gz"), "ab") as f:
                f.write(gzip.compress(data))
            self.bytes += len(data)
        self.lines = []
