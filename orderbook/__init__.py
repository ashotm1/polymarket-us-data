"""The websocket book as recorded in data/derived/ws/book, one file per hour of writing, sorted by market
(recorder/ws_to_parquet.py), and what every reader of it shares.

levels: the level columns of a message (depth, walks, real levels), computed from its depth lists alone.
files:  the hour files and the arrival times they hold, the recorder's silences, which markets' books are complete.
cache:  the level columns of each hour stored once (data/derived/book_levels), used only while they match the hour
        file and the code.
read:   one market's messages across the hour files, with the level columns, as market_stats and research load them.

Why one layer (notes/book_layer_plan.md, 2026-12-10): files keyed by the hour of arrival are complete when the hour
ends, so nothing waits for a market to close and nothing is rewritten; sorted by market, a reader decodes little
beyond its own markets.
"""
