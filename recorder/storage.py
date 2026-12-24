"""How the recorders save data, hourly files that only ever grow, and how to read them back.

Both writers buffer lines in memory and write them once a minute to <folder>/<UTC date>/<UTC hour>.jsonl.*.
Files go by write time, so an hour's file can start with up to a minute of the previous hour (every line
carries its own times). A crash loses at most the unflushed minute.

HourlyZstd (the websocket recorder, since 2026-12-05) keeps one zstd frame per file: each minute's lines are
compressed into it and flushed as whole blocks, so everything written can be read even if the frame is never
finished. Level 9 with long-range matching over a 128 MB window, because a book message nearly repeats its
market's previous message and, with every market interleaved, that one is usually more than gzip's 32 KB back:
on 10 hour files from 2026-10-17 to 12-04 (1.31 GB of gzip) the zstd files came out 8.7x smaller than the gzip
ones (5-9.5x per book hour, the busy hours most; flushing each minute cost nothing against compressing the whole
hour at once), byte for byte the same content. A book compressor holds ~160 MB, a PLAIN one ~15 MB. An unfinished frame cannot be continued, so a
new writer (a restart) never appends to an existing hour file: it starts the next part, <hour>.1.jsonl.zst,
<hour>.2.jsonl.zst, and so on, and readers take an hour's parts in that order. close() finishes the frame.

HourlyGzip (the score recorder) appends each minute as its own gzip member to <hour>.jsonl.gz; a file cut off
mid-write still reads up to its last whole member. The websocket recorder used it until 2026-12-05; its gzip
hours were then recompressed as zstd (recorder/recompress.py).

gzip_members and zstd_pieces read the two formats the same way for every reader (the Parquet builder, the
recompression), each saying how the file ended: "ok", "truncated" (cut off mid-write) or "corrupt".
"""
import gzip
import io
import os
import re
import zlib
from collections.abc import Iterator, Mapping
from datetime import datetime, timezone

from compression import zstd

P = zstd.CompressionParameter
LONG: Mapping[int, int] = {P.compression_level: 9, P.enable_long_distance_matching: 1, P.window_log: 27,
                           P.checksum_flag: 1}
PLAIN: Mapping[int, int] = {P.compression_level: 9, P.checksum_flag: 1}
PART = re.compile(r"^(\d{2})(?:\.(\d+))?\.jsonl\.(gz|zst)$")


def part_of(name: str) -> int:
    """The part number in an hour file's name: 0 for <hour>.jsonl.*, n for <hour>.n.jsonl.*."""
    m = PART.match(name)
    if m is None:
        raise ValueError(f"not an hour file: {name}")
    return int(m.group(2) or 0)


def next_part(folder: str, hour: str) -> str:
    """The path a new writer uses for this hour: <hour>.jsonl.zst if the hour has no file yet in either format,
    else the part after the highest one there."""
    parts = [part_of(n) for n in os.listdir(folder) if (m := PART.match(n)) and m.group(1) == hour] \
        if os.path.isdir(folder) else []
    name = f"{hour}.jsonl.zst" if not parts else f"{hour}.{max(parts) + 1}.jsonl.zst"
    return os.path.join(folder, name)


class HourlyZstd:
    def __init__(self, folder: str, options: Mapping[int, int] = LONG) -> None:
        self.folder, self.options = folder, options
        self.lines: list[str] = []
        self.bytes = 0            # uncompressed bytes written so far
        self.path: str | None = None
        self.hour = ""            # "<date> <hour>" of the open file
        self.comp: zstd.ZstdCompressor | None = None

    def add(self, line: str) -> None:
        self.lines.append(line)

    def take(self) -> list[str]:
        """The lines not written yet, which the caller now has to write. Call it on the thread that adds: a swap made
        on another one can lose a line being added at that moment."""
        lines, self.lines = self.lines, []
        return lines

    def write(self, lines: list[str], now: datetime | None = None) -> None:
        """Compress and append these lines. It touches nothing `add` does, so it can run on another thread meanwhile
        (compressing lets the other threads run); one write at a time, in the order the lines were taken."""
        if not lines:
            return
        data = "".join(lines).encode("utf-8")
        now = now or datetime.now(timezone.utc)
        hour = f"{now:%Y-%m-%d %H}"
        if self.comp is None or self.path is None or hour != self.hour:
            self.close()
            d = os.path.join(self.folder, f"{now:%Y-%m-%d}")
            os.makedirs(d, exist_ok=True)
            self.path, self.hour = next_part(d, f"{now:%H}"), hour
            self.comp = zstd.ZstdCompressor(options=self.options)
        out = self.comp.compress(data) + self.comp.flush(zstd.ZstdCompressor.FLUSH_BLOCK)
        with open(self.path, "ab") as f:
            f.write(out)
        self.bytes += len(data)

    def flush(self, now: datetime | None = None) -> None:
        self.write(self.take(), now)

    def close(self) -> None:
        """Finish the open file's frame (its end mark and checksum); the next flush opens a new file."""
        if self.comp is not None and self.path is not None:
            with open(self.path, "ab") as f:
                f.write(self.comp.flush(zstd.ZstdCompressor.FLUSH_FRAME))
        self.comp, self.path, self.hour = None, None, ""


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


def gzip_members(source: bytes | str, piece: int = 1 << 20) -> Iterator[tuple[bytes, str]]:
    """(content, how it ended) per gzip member of a file (a path) or of bytes: "ok" for a whole member,
    "truncated" for the readable start of a member cut off mid-write, "corrupt" (with no content) where a
    member does not decompress, which ends the file. The file is read 1 MB at a time, so only one member's
    content is held (a minute of the recorder's output, up to ~100 MB)."""
    with io.BytesIO(source) if isinstance(source, bytes) else open(source, "rb") as f:
        buf = f.read(piece)
        while buf:
            d, out = zlib.decompressobj(31), []
            try:
                while True:
                    out.append(d.decompress(buf))
                    if d.eof:
                        buf = d.unused_data or f.read(piece)
                        break
                    buf = f.read(piece)
                    if not buf:
                        break                   # the file ended inside this member
            except zlib.error:
                yield b"", "corrupt"
                return
            yield b"".join(out), ("ok" if d.eof else "truncated")


def zstd_pieces(path: str, piece: int = 1 << 18) -> Iterator[tuple[bytes, str]]:
    """(content, "") for the decompressed pieces of a zstd file of one or more frames, read 256 KB at a time
    (a piece is at most ~100x that), then (b"", how it ended): "ok" at the end of a frame, "truncated" inside an
    unfinished frame (its whole blocks were returned), "corrupt" where the data does not decompress."""
    d, fed = zstd.ZstdDecompressor(), 0        # fed: bytes given to the current frame's decoder
    with open(path, "rb") as f:
        while buf := f.read(piece):
            try:
                while buf:
                    fed += len(buf)
                    out = d.decompress(buf)
                    if out:
                        yield out, ""
                    if d.eof:
                        buf, d, fed = d.unused_data, zstd.ZstdDecompressor(), 0
                    else:
                        buf = b""
            except zstd.ZstdError:
                yield b"", "corrupt"
                return
    yield b"", ("ok" if fed == 0 else "truncated")
