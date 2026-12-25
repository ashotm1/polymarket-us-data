"""Charts of a market's prices over time, from the minute history or the recorded websocket data.

    .venv/Scripts/python.exe -m charts [--sport S] [--league L] [--date YYYY-MM-DD] [--slug SLUG]
                                       [--source minute|ws] [--n N] [--hours H] [--no-open]

Every flag is optional; the markets are picked at random among those that fit. One interactive
HTML page (Plotly) is written to data/charts/ and opened in the browser.

- `pick` chooses the markets (market list cached in data/derived/markets_lite.parquet).
- `sources` loads one market's prices: `minute` (data/raw/price_history) or `ws`
  (data/derived/ws), both into the same Book (and Trades for the websocket).
- `draw` turns a Book into a figure; `marks` lets other code put points on it.
- `replay` writes replay pages: a market's book (top 10 levels), every fill and the score as they happened, opened frozen
  at a moment and played back at any speed, with an alert when the playhead reaches one of the user's orders and notes
  saved in the browser as they are typed (template replay_page.html). A caller can add stretches of the match (`spans`),
  shaded on demand up to the playhead.

A Bitcoin up/down window is charted over its length with the index against the target (`pick.windows`; `pick.root(slug)`
is the data folder a market is in). Windows before 2026-12-24 have the tape's fills and no book.
"""
