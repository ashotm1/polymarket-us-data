"""One copy at a time, a restart after a crash, and the API key from .env.

Shared by the recorders and any other long-running program, so they all lock,
restart and read .env the same way.
"""
import os
import sys
import time
import traceback
from collections.abc import Callable
from typing import IO

from . import ROOT

ENV = os.path.join(ROOT, ".env")


def load_env(path: str = ENV) -> None:
    """KEY=value lines from .env into the environment (existing variables win)."""
    if not os.path.exists(path):
        return
    with open(path, encoding="utf-8") as f:
        for line in f:
            key, sep, value = line.strip().partition("=")
            if sep and key and not key.startswith("#") and value.strip() and key.strip() not in os.environ:
                os.environ[key.strip()] = value.strip()


def single_instance(path: str) -> IO[str] | None:
    """Lock a file for the life of the process, so a second copy exits instead of doubling every
    subscription or order. Returns the open file (keep it), or None if another process holds the lock."""
    f = open(path, "a")
    try:
        if sys.platform == "win32":
            import msvcrt
            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        f.close()
        return None
    return f


def keep_running(once: Callable[[], object], crashed: Callable[[str], None],
                 stopped: Callable[[], None] | None = None, wait: float = 30.0) -> None:
    """Call once() until it returns or Ctrl+C stops it. After a crash, crashed() gets the end of the
    traceback, then stopped() runs (as it does on any way out), and once() is called again `wait` s later."""
    while True:
        try:
            once()
            return
        except KeyboardInterrupt:
            return
        except Exception:
            crashed(traceback.format_exc()[-1500:])
        finally:
            if stopped:
                stopped()
        time.sleep(wait)
