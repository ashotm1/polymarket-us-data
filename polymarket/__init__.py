"""Our layer on top of the polymarket_us SDK: what the recorders and any other program need to talk to Polymarket US.

The SDK signs requests and wraps the REST endpoints. This adds what it does
not have: authenticated websocket connections with our settings (wsconn),
keeping hundreds of markets subscribed within the server's limits (wspool),
the rules for polling the events list (polling), the exchange's timestamps
(isotime), and a look at one market from the command line (snapshot).
"""
GATEWAY = "https://gateway.polymarket.us"     # public REST, no key needed
WS_URL = "wss://api.polymarket.us"           # websockets, signed with the API key
