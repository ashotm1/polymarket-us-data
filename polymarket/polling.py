"""Polling GET /v2/sports/<sport>/events: the rules the runner and recorder/scores.py share.

The runner polls it asynchronously (events_feed.py, httpx) and the score
recorder from threads (urllib), so only the rules are shared, not the I/O.

- Paging: live events come first in the list, so the first page normally
  holds all of them. The next page is needed only while a whole page is live.
- Failures: a sport whose poll keeps failing is logged when it starts, then
  at most every ERROR_EVERY seconds while it lasts, and once when it recovers,
  instead of once per poll (every 2 s).
"""
from collections.abc import Callable
from typing import Any

PAGE = 50             # events per request
ERROR_EVERY = 300     # while a sport keeps failing, log it at most this often


def last_page(page: list[dict[str, Any]], limit: int = PAGE) -> bool:
    """True when no later page can hold a live event."""
    return len(page) < limit or not all(e.get("live") for e in page)


class FailureLog:
    def __init__(self, log: Callable[[str], None], every: float = ERROR_EVERY) -> None:
        self.log, self.every = log, every
        self.failing: dict[str, tuple[float, float]] = {}   # key -> (failing since, last logged)

    def failed(self, key: str, err: BaseException, now: float) -> None:
        since, logged = self.failing.get(key, (now, 0.0))
        if now - logged >= self.every:
            self.log(f"{key}: {type(err).__name__}: {str(err)[:200]} (failing for {now - since:.0f}s)")
            logged = now
        self.failing[key] = (since, logged)

    def recovered(self, key: str, now: float) -> None:
        if key in self.failing:
            since, _ = self.failing.pop(key)
            self.log(f"{key}: recovered after {now - since:.0f}s")
