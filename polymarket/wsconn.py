"""Opening an authenticated websocket.

open_ws's defaults suit a program that trades: pings every 5 s with a 5 s timeout,
so a dead connection (a Wi-Fi drop kills one silently) is noticed within ~10 s
and it stops trading on a book it can no longer see. The recorder
(recorder/ws.py) passes the library's defaults (20 s) instead; a trading
program needs to know sooner.
"""
import os
from typing import Any

from polymarket_us.auth import create_auth_headers
from websockets.asyncio.client import ClientConnection, connect

from . import WS_URL

FAST: dict[str, Any] = {"open_timeout": 10, "ping_interval": 5, "ping_timeout": 5, "max_size": 8 * 2 ** 20}


async def open_ws(path: str, **options: Any) -> ClientConnection:
    """options (any keyword of websockets' connect) override FAST."""
    headers = create_auth_headers(os.environ["POLYMARKET_KEY_ID"], os.environ["POLYMARKET_SECRET_KEY"], "GET", path)
    return await connect(WS_URL + path, additional_headers=headers, **(FAST | options))
