"""The websocket book as recorded in data/derived/ws/book, one file per hour of writing, sorted by market
(recorder/ws_to_parquet.py), and what every reader of it shares.

levels: the level columns of a message (depth, walks, real levels), computed from its depth lists alone.
files:  the hour files and the arrival times they hold, the recorder's silences, which markets' books are complete.
cache:  the level columns of each hour stored once (data/derived/book_levels), used only while they match the hour
        file and the code.
read:   one market's messages across the hour files, with the level columns, as a per-market reader loads them.
levels_numba: the same level columns for one message, compiled with Numba: the live path (the cache and levels.level_rows
        use the NumPy code). In a file of its own because the match tables' stamp hashes levels.py whole.
tree:   the hour files and the silences of any folder laid out like derived/ws/book, for the up/down markets' own. `files`
        knows only the matches', and any edit to it rebuilds the match tables.

Why one layer (2026-12-10): files keyed by the hour of arrival are complete when the hour
ends, so nothing waits for a market to close and nothing is rewritten; sorted by market, a reader decodes little
beyond its own markets.
"""
