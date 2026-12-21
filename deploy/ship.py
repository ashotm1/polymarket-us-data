"""Send a role's committed code and its data files to a server, and switch the server to them.

    python -m deploy.ship HOST --role recorders [--dry-run]

What is sent is what the commits hold, never the working tree: a release made from uncommitted edits could not be
told apart from the commit it names, so ship refuses while a role path has uncommitted changes. Each path comes
from the history that tracks it (the public repo or .private.git), so a role can mix both; files come as git stores
them (LF line ends, whatever this checkout shows). The role's data files are read from the laptop's data/ as they
are now.

One gzip tar goes over one ssh connection straight into `tar -x` on the server, and deploy/activate.sh from that tar
installs it (it says what changed, then each service's state). The release is named by the UTC time and the start
of its code hash (sha256 over every code file's path and bytes). When the hash equals the one in use, no new release
is made and the services restart only if a data file changed, so a commit elsewhere in the repo costs the recorders
no restart (each restart leaves a gap of a few seconds and starts a new part of the hour file).
"""
import argparse
import hashlib
import io
import os
import subprocess
import tarfile
import time

from deploy import ssh
from deploy.roles import ROLES, Role
from runtime import ROOT

PRIVATE = os.path.join(ROOT, ".private.git")


def git(args: list[str], private: bool) -> bytes:
    pre = ["git"] + (["--git-dir", PRIVATE, "--work-tree", ROOT] if private else [])
    return subprocess.run(pre + args, cwd=ROOT, capture_output=True, check=True).stdout


def uncommitted(paths: list[str], private: bool) -> list[str]:
    """`git status` lines of the paths, under the checkout's own line-ending setting: a file on disk with CRLF
    where the commit has LF (autocrlf=true on Windows) is unchanged, not modified."""
    return git(["status", "--porcelain", "--", *paths], private).decode().splitlines()


def split_by_history(paths: tuple[str, ...]) -> dict[bool, list[str]]:
    """The paths by the history tracking them: {False: public, True: private}."""
    out: dict[bool, list[str]] = {False: [], True: []}
    for path in paths:
        for private in (False, True):
            if (not private or os.path.isdir(PRIVATE)) and git(["ls-files", "--", path], private).strip():
                out[private].append(path)
                break
        else:
            raise SystemExit(f"{path}: tracked by neither history")
    return out


def committed_files(paths: list[str], private: bool) -> dict[str, tuple[bytes, int]]:
    """{path: (bytes, mode)} of every file under the paths at HEAD, as stored (LF), whatever the checkout's
    autocrlf, since they run on Linux."""
    raw = git(["-c", "core.autocrlf=false", "archive", "--format=tar", "HEAD", "--", *paths], private)
    files = {}
    with tarfile.open(fileobj=io.BytesIO(raw)) as t:
        for m in t.getmembers():
            if m.issym() or m.islnk():
                raise SystemExit(f"{m.name}: links are not shipped")
            f = t.extractfile(m) if m.isfile() else None
            if f is not None:
                files[m.name] = (f.read(), m.mode)
    return files


def code_hash(files: dict[str, tuple[bytes, int]]) -> str:
    h = hashlib.sha256()
    for path in sorted(files):
        h.update(path.encode() + b"\0" + hashlib.sha256(files[path][0]).digest())
    return h.hexdigest()


def pack(code: dict[str, tuple[bytes, int]], data: dict[str, bytes], stamp: str) -> bytes:
    """The shipment: release/<code paths>, release/STAMP and data/<data paths>, as a gzip tar."""
    buf = io.BytesIO()
    now = int(time.time())
    with tarfile.open(fileobj=buf, mode="w:gz") as t:
        items = [("release/" + p, b, mode) for p, (b, mode) in sorted(code.items())]
        items += [("release/STAMP", stamp.encode(), 0o644)]
        items += [("data/" + p, b, 0o644) for p, b in sorted(data.items())]
        for name, content, mode in items:
            info = tarfile.TarInfo(name)
            info.size, info.mode, info.mtime = len(content), mode, now
            t.addfile(info, io.BytesIO(content))
    return buf.getvalue()


def build(role_name: str, role: Role) -> tuple[str, bytes]:
    """(release name, shipment) from HEAD; exits if a role path has uncommitted changes."""
    by_history = split_by_history(role.code)
    code: dict[str, tuple[bytes, int]] = {}
    heads = []
    for private, paths in by_history.items():
        if not paths:
            continue
        dirty = uncommitted(paths, private)
        if dirty:
            raise SystemExit("uncommitted changes in the role's code, commit them first:\n  " + "\n  ".join(dirty))
        code.update(committed_files(paths, private))
        heads.append(f"{'private' if private else 'public'}={git(['rev-parse', 'HEAD'], private).decode().strip()}")
    crlf = [p for p, (b, _) in code.items() if p.endswith((".sh", ".service")) and b"\r" in b]
    if crlf:
        raise SystemExit(f"CRLF line ends would break these on the server: {crlf}")
    data = {}
    for p in role.data:
        with open(os.path.join(ROOT, "data", p), "rb") as f:
            data[p] = f.read()
    digest = code_hash(code)
    shipped = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    stamp = "\n".join([f"role={role_name}", f"code={digest}", f"shipped={shipped}", *heads]) + "\n"
    name = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + digest[:8]
    return name, pack(code, data, stamp)


def main() -> None:
    ap = argparse.ArgumentParser(description=(__doc__ or "").split("\n")[0])
    ap.add_argument("host", help="ssh destination (an alias in ~/.ssh/config, user app)")
    ap.add_argument("--role", required=True, choices=sorted(ROLES))
    ap.add_argument("--dry-run", action="store_true", help="build the shipment and list it, send nothing")
    a = ap.parse_args()
    role = ROLES[a.role]
    name, blob = build(a.role, role)
    with tarfile.open(fileobj=io.BytesIO(blob)) as t:
        names = t.getnames()
    print(f"{name}: {len(names)} files, {len(blob) / 1e6:.2f} MB; services {', '.join(role.services)}")
    if a.dry_run:
        tops: dict[str, int] = {}
        for n in names:
            top = "/".join(n.split("/")[:2])
            tops[top] = tops.get(top, 0) + 1
        print("\n".join(f"  {top}: {k}" for top, k in sorted(tops.items())))
        return
    folder = f"~/app/incoming/{name}"
    ssh.run(a.host, f"set -e; mkdir -p {folder}; tar -xzf - -C {folder}; "
                    f"bash {folder}/release/deploy/activate.sh {name} {' '.join(role.services)}", stdin=blob)


if __name__ == "__main__":
    main()
