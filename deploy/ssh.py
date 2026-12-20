"""Commands and file copies on a server, over the system's ssh and sftp (Windows OpenSSH or Git's: both read
~/.ssh/config and ~/.ssh/known_hosts).

Every call uses keys only (BatchMode: a password or passphrase prompt fails at once instead of waiting), 10 s to
connect, a dead connection noticed within a minute (ServerAlive), and a new server's host key accepted on first
contact and checked from then on (accept-new: a changed key stops every later call).
"""
import hashlib
import subprocess

OPTIONS = ("-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15",
           "-o", "ServerAliveCountMax=4", "-o", "StrictHostKeyChecking=accept-new")


def run(host: str, command: str, stdin: bytes | None = None, capture: bool = False,
        login: str | None = None) -> bytes:
    """Run a shell command on the server; raise if it fails. Output goes to the console unless captured (then
    returned). login replaces the user that ~/.ssh/config gives for the host."""
    args = ["ssh", *OPTIONS, *(["-l", login] if login else []), host, command]
    done = subprocess.run(args, input=stdin, stdout=subprocess.PIPE if capture else None, check=True)
    return done.stdout if capture else b""


def sftp(host: str, batch: str, cwd: str) -> None:
    """Run sftp commands (one per line) with cwd as the local folder; raise on the first that fails."""
    subprocess.run(["sftp", *OPTIONS, "-q", "-b", "-", host], input=batch.encode(), cwd=cwd, check=True)


def file_sha256(path: str) -> str:
    """The sha256 of a local file, as sha256sum prints it on the server (to check a copy)."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()
