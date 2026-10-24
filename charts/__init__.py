"""Charts of a market's prices over time, from the minute history or the recorded websocket data.

    .venv/Scripts/python.exe -m charts [--sport S] [--league L] [--date YYYY-MM-DD] [--slug SLUG]
                                       [--source minute|ws] [--n N] [--hours H] [--no-open]

Every flag is optional; the markets are picked at random among those that fit. One interactive
HTML page (Plotly) is written to data/charts/ and opened in the browser.

- `pick` chooses the markets (market list cached in data/derived/markets_lite.parquet).
- `sources` loads one market's prices: `minute` (data/raw/price_history) or `ws`
  (data/derived/ws), both into the same Book (and Trades for the websocket).
- `draw` turns a Book into a figure; `marks` lets other code put points on it.
"""
