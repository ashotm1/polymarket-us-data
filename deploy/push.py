"""Copy files from the laptop's data/ to a server's ~/app/data, at the same paths (pull's opposite).

    python -m deploy.push HOST PATH... [--dry-run]

PATH: files or folders, given as paths under data/ (raw/ws/book/2026-12-15) or from the repo root
(data/raw/ws/book/2026-12-15). Sent: each file the server lacks or holds at another size. A file arrives as .part and
takes its name only when its sha256 matches the laptop's, so a program on the server never reads half a file.
Files keep the laptop's modification time. For inputs too big for `ship` (it holds a shipment in memory), such as
the recorded day the bench builds.

Three connections: one that makes the folders and lists the sizes the server holds, one sftp batch, one that checks
each copy and renames it.
"""
import argparse
import os
import time

from deploy import ssh
from runtime import ROOT

DATA = os.path.join(ROOT, "data")
REMOTE = "app/data"     # under the server's home


def local_files(paths: list[str]) -> dict[str, int]:
    """{path under data/, with / separators: size} of the files under the given paths."""
    out = {}
    for p in paths:
        full = os.path.join(ROOT, p) if p.replace("\\", "/").startswith("data/") else os.path.join(DATA, p)
        found = [full] if os.path.isfile(full) else [
            os.path.join(folder, f) for folder, _, files in os.walk(full) for f in files]
        if not found:
            raise SystemExit(f"{p}: no such file or folder under data/")
        for f in found:
            out[os.path.relpath(f, DATA).replace(os.sep, "/")] = os.path.getsize(f)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("host", help="ssh destination (an alias in ~/.ssh/config, user app)")
    ap.add_argument("paths", nargs="+", help="files or folders under data/")
    ap.add_argument("--dry-run", action="store_true", help="say what would be sent, send nothing")
    a = ap.parse_args()
    local = local_files(a.paths)
    listing = ssh.run(a.host, f"cd ~/{REMOTE} && while IFS= read -r -d '' f; do mkdir -p \"$(dirname \"$f\")\"; "
                              "printf '%s\\t%s\\n' \"$(stat -c %s \"$f\" 2>/dev/null || echo -1)\" \"$f\"; done",
                      stdin="".join(p + "\0" for p in sorted(local)).encode(), capture=True).decode()
    remote = {p: int(s) for s, p in (line.split("\t", 1) for line in listing.splitlines())}
    send = [p for p in sorted(local) if remote.get(p) != local[p]]
    size = sum(local[p] for p in send)
    print(f"{a.host}: {len(local)} files given, {len(send)} to send ({size / 1e6:.1f} MB)")
    if a.dry_run or not send:
        return
    t0 = time.time()
    ssh.sftp(a.host, "".join(f'put -p "{p}" "{REMOTE}/{p}.part"\n' for p in send), cwd=DATA)
    took = time.time() - t0
    check = "".join(f"{ssh.file_sha256(os.path.join(DATA, p))}  {p}\n" for p in send)
    bad = ssh.run(a.host, f"cd ~/{REMOTE} && while read -r h f; do "
                          "if [ \"$(sha256sum < \"$f.part\" | cut -d' ' -f1)\" = \"$h\" ]; then mv \"$f.part\" \"$f\"; "
                          "else rm -f \"$f.part\"; echo \"$f\"; fi; done", stdin=check.encode(), capture=True).decode()
    print(f"sent {len(send)} files in {took:.0f} s ({size / 1e6 / max(took, 1e-3):.1f} MB/s)")
    if bad.strip():
        raise SystemExit(f"these arrived different from the laptop's and were removed: {bad.split()[:5]}")


if __name__ == "__main__":
    main()
