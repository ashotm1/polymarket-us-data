"""The score feed's lines, read from the raw files once: what the tennis and table-tennis score parsers (and any
other reader of the feed) take from data/raw/scores, kept so that a build does not decompress and decode every raw line again.

    python -m derive.score_lines build     # the day folders changed since the last build (the readers do it too)

Why (2026-12-07): each build of a downstream table decoded the whole score history three times (its score feed and
the two parsers, about 1.2 s, 0.7 s and 0.7 s of one core per day of files), and the parsers then looped over pandas rows;
together about 4 of the build's 6 minutes of setup on 2026-12-06.

Layout: data/derived/score_lines/<day>.parquet, one file per raw day folder (data/raw/scores/<day>/<hour>.jsonl.gz),
one row per line of a tracked sport (SPORTS), in the order of the raw files (by name) and of the lines in them. Its
Parquet metadata holds the stamp of the code that made it and the size and modification time of every raw file it
was read from; a day is read again when either changed (the hour being written grows, so today's file is redone each
build) or a raw file was added or removed. A raw file still being written is read up to its last whole line, and a
cut-off or damaged file up to where it breaks, as the readers always did.

Columns (each as the readers took it; `s` is the line's event: the line itself, or its `event` for a "new" line):
  sport, new (the line's kind is "new"), slug, recv (our arrival time), upd (s.eventState.updatedAt, as text),
  score, period (s.period, "" when missing), live, ended (s.live, s.ended as booleans),
  server (tennis only: s.eventState.tennisState.servingTeamId as text, "None" when missing),
  teams2 (a "new" line listing exactly two teams), and for those lines only: team0_id, team1_id, team0, team1 (ids
  and names in the listed order), series (seriesSlug), start (startTime).
Text fields that are not text in the JSON (never seen) are kept as their JSON text.
"""
import argparse
import glob
import gzip
import inspect
import json
import os
import time
from multiprocessing import Pool

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from derive import data, source_hash

RAW = data("raw", "scores")
OUT = data("derived", "score_lines")
SPORTS = ("tennis", "table-tennis", "esports")
WORKERS = 3
FORMAT = 1
_T = pa.string()
SCHEMA = pa.schema([("sport", _T), ("new", pa.bool_()), ("slug", _T), ("recv", pa.float64()), ("upd", _T),
                    ("score", _T), ("period", _T), ("live", pa.bool_()), ("ended", pa.bool_()), ("server", _T),
                    ("teams2", pa.bool_()), ("team0_id", _T), ("team1_id", _T), ("team0", _T), ("team1", _T),
                    ("series", _T), ("start", _T)])


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def text(x):
    """A JSON value kept as text: None stays None, a string as it is, anything else as its JSON."""
    return x if x is None or isinstance(x, str) else json.dumps(x)


def file_lines(path):
    """The tracked sports' lines of one raw score file, as rows in SCHEMA order."""
    rows = []
    try:
        for line in gzip.open(path, "rt"):
            if not any(f'"{s}"' in line for s in SPORTS):
                continue
            try:
                d = json.loads(line)
            except ValueError:
                continue
            sport = d.get("sport")
            if sport not in SPORTS:
                continue
            new = d.get("kind") == "new"
            s = (d.get("event") or {}) if new else d
            es = s.get("eventState") or {}
            teams = (s.get("teams") or []) if new else []
            two = len(teams) == 2
            t0, t1 = (teams[0], teams[1]) if two else ({}, {})
            server = str((es.get("tennisState") or {}).get("servingTeamId")) if sport == "tennis" else None
            rows.append((sport, new, text(s.get("slug")), float(d["recv"]), text(es.get("updatedAt")),
                         text(s.get("score")), text(s.get("period") or ""), bool(s.get("live")),
                         bool(s.get("ended")), server, two,
                         str(t0.get("id")) if two else None, str(t1.get("id")) if two else None,
                         text(t0.get("name")) if two else None, text(t1.get("name")) if two else None,
                         text(s.get("seriesSlug")) if two else None, text(s.get("startTime")) if two else None))
    except (EOFError, OSError):
        pass
    return rows


def stamp():
    """Hash of the extraction code (docstrings and comments left out): a change rebuilds every day."""
    schema = [(f.name, str(f.type)) for f in SCHEMA]
    return source_hash([inspect.getsource(f) for f in (text, file_lines)] + [repr((FORMAT, SPORTS, schema))])


def day_folders():
    """{day: [raw files of that day, by name]}: every dated folder of data/raw/scores."""
    out: dict[str, list[str]] = {}
    for f in sorted(glob.glob(os.path.join(RAW, "????-??-??", "*.jsonl.gz"))):
        out.setdefault(os.path.basename(os.path.dirname(f)), []).append(f)
    return out


def sources(files):
    """The signature of a day's raw files: [[name, size, modification time in ns]] in name order."""
    out = []
    for f in files:
        st = os.stat(f)
        out.append([os.path.basename(f), st.st_size, st.st_mtime_ns])
    return out


def day_path(day):
    return os.path.join(OUT, f"{day}.parquet")


def built(day):
    """(stamp, sources) a day file was made with, or None."""
    try:
        md = pq.read_schema(day_path(day)).metadata or {}
        return md[b"stamp"].decode(), json.loads(md[b"sources"])
    except (OSError, KeyError, ValueError):
        return None


def day_job(job):
    """Read one day's raw files and write its day file (through a temporary file)."""
    day, files, code, src = job
    rows = [r for f in files for r in file_lines(f)]
    cols = list(zip(*rows)) if rows else [()] * len(SCHEMA)
    t = pa.Table.from_arrays([pa.array(c, f.type) for c, f in zip(cols, SCHEMA)], schema=SCHEMA)
    t = t.replace_schema_metadata({"stamp": code, "sources": json.dumps(src)})
    tmp = os.path.join(OUT, f".{day}.parquet.tmp")
    pq.write_table(t, tmp, compression="zstd")
    os.replace(tmp, day_path(day))
    return day, len(rows)


def update(workers=WORKERS):
    """Read the day folders that changed since their day file was written (or whose file is missing, or made by other
    code); remove day files whose folder is gone. Returns the days on disk."""
    os.makedirs(OUT, exist_ok=True)
    code = stamp()
    folders = day_folders()
    todo = []
    for day, files in folders.items():
        src = sources(files)
        if built(day) != (code, src):
            todo.append((day, files, code, src))
    for f in glob.glob(os.path.join(OUT, "????-??-??.parquet")):
        if os.path.basename(f)[:10] not in folders:
            os.remove(f)
    if todo:
        t0 = time.time()
        if len(todo) == 1 or workers <= 1:
            n = sum(day_job(j)[1] for j in todo)
        else:
            with Pool(min(workers, len(todo))) as pool:
                n = sum(k for _, k in pool.imap_unordered(day_job, todo))
        log(f"score lines: {len(todo)} day folders read again ({n:,} lines, {time.time() - t0:.0f} s)")
    return sorted(folders)


def lines(sports, lo=None, hi=None, columns=None, workers=WORKERS):
    """The lines of these sports from the day folders lo..hi (inclusive, 'YYYY-MM-DD'; None = no bound), in raw
    order, after bringing the day files up to date (update)."""
    days = [d for d in update(workers) if (lo is None or d >= lo) and (hi is None or d <= hi)]
    cols = None if columns is None else list(dict.fromkeys(["sport", *columns]))
    want = pa.array(list(sports), _T)
    parts = []
    for d in days:
        t = pq.read_table(day_path(d), columns=cols)
        parts.append(t.filter(pc.is_in(t.column("sport"), value_set=want)))
    t = pa.concat_tables(parts) if parts else SCHEMA.empty_table().select(cols or SCHEMA.names)
    df = t.to_pandas()
    return df if columns is None or "sport" in columns else df.drop(columns="sport")


def iso_one(x):
    """pd.Timestamp(x).timestamp(), NaN where that fails: the parsers' time of an updatedAt text."""
    try:
        return pd.Timestamp(x).timestamp()
    except (TypeError, ValueError):
        return float("nan")


def iso_seconds(values):
    """iso_one of each value, vectorised: the texts parsed in one call, then Timestamp.timestamp's own arithmetic
    (microseconds / 1e6, rounded to 6 places, Python's round); a text that call cannot parse, or that has more than 6
    decimals (pd.Timestamp keeps nanoseconds then), goes through iso_one. Equal to iso_one on every value of the
    history (checked 2026-12-07)."""
    s = pd.Series(values, dtype=object)
    v = pd.to_datetime(s, utc=True, errors="coerce", format="ISO8601")
    us = v.dt.as_unit("us").to_numpy("datetime64[us]").view("int64")
    bad = (v.isna() & s.notna()).to_numpy() | s.astype(str).str.contains(r"\.\d{7,}", regex=True).to_numpy()
    out = [round(u / 1e6, 6) for u in us.tolist()]
    for i in np.flatnonzero(v.isna().to_numpy()):
        out[i] = float("nan")
    for i in np.flatnonzero(bad):
        out[i] = iso_one(s.iat[i])
    return np.array(out, dtype=float)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["build"])
    ap.add_argument("--workers", type=int, default=WORKERS)
    a = ap.parse_args()
    days = update(a.workers)
    log(f"score lines: {len(days)} days in {OUT}")


if __name__ == "__main__":
    main()
