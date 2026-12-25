"""Our layer on top of the polymarket_us SDK: what the recorders and any other program need to talk to Polymarket US.

The SDK signs requests and wraps the REST endpoints. This adds what it does
not have: authenticated websocket connections with our settings (wsconn),
keeping hundreds of markets subscribed within the server's limits (wspool),
the rules for polling the events list (polling), the exchange's timestamps
(isotime), and a look at one market from the command line (snapshot).

latency:     the exchange's round trip from this machine, split into its parts; a batch printed, or one a minute into
             data/raw/latency/.
updown:      the Bitcoin up/down markets (category crypto): their windows of 5m, 15m, 1h and 1d worked out from the clock,
             slugs both ways, is_updown(slug). Another coin is one line in ASSETS.
index_price: the index they settle on, second by second; the target is the price of the second before the start.
"""
GATEWAY = "https://gateway.polymarket.us"     # public REST, no key needed
WS_URL = "wss://api.polymarket.us"           # websockets, signed with the API key
