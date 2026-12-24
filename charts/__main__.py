"""python -m charts: pick markets, chart them, write one page to data/charts/ and open it.

Without flags: one random market that has minute history. Flags narrow the pick (sport, league, the
UTC date of the scheduled start, or one slug) and choose the source (minute history, or the recorded
websocket book and trades, which add the volume panel). Markets without data for the source are
skipped until --n charts are made. A chart opens on --pre hours before the start to the end of play
(--hours after the start at most); the slider below it reaches the rest of the history.

--sport crypto charts the Bitcoin up/down windows (--league 5m, 15m, 1h or 1d) over their window: the recorded book and
trades, or for a window before the recorder kept them the fills of the exchange's tape alone, with Bitcoin's price
against the target underneath.
"""
import argparse
import os
import time
import webbrowser
from pathlib import Path

import plotly.io as pio
from plotly.offline import get_plotlyjs

from charts import draw, pick, sources
from polymarket import updown

OUT = os.path.join(pick.DATA, "charts")


def page(figs: list, title: str) -> str:
    body = "\n".join(pio.to_html(f, full_html=False, include_plotlyjs=False) for f in figs)
    return (f"<!doctype html><html><head><meta charset='utf-8'><title>{title}</title>"
            f"<script src='plotly.min.js'></script></head><body>{body}</body></html>")


def main() -> None:
    ap = argparse.ArgumentParser(prog="python -m charts", description=__doc__.splitlines()[0])
    ap.add_argument("--sport", help="e.g. tennis, 'table tennis', soccer, crypto (Bitcoin up/down)")
    ap.add_argument("--league", help="e.g. wta, itfm, setkameua, 5m")
    ap.add_argument("--date", help="scheduled start date (UTC), YYYY-MM-DD, or a prefix such as 2026-10")
    ap.add_argument("--slug", help="one market")
    ap.add_argument("--source", choices=["minute", "ws"], default="minute")
    ap.add_argument("--n", type=int, default=1, help="how many charts (one page)")
    ap.add_argument("--pre", type=lambda s: None if s == "all" else float(s), default=1.0,
                    help="hours before the start the chart opens on, or 'all' (websocket: also what is loaded)")
    ap.add_argument("--hours", type=float, default=6.0,
                    help="hours after the start the chart opens on at most (websocket: also what is loaded)")
    ap.add_argument("--no-open", action="store_true", help="write the page without opening it")
    args = ap.parse_args()

    if updown.is_updown(args.slug or "") or pick.norm_sport(args.sport or "") == updown.CATEGORY:
        found = pick.windows(args.league, args.date, args.slug)
    else:
        found = pick.candidates(pick.market_table(), pick.with_history() if not args.slug else set(), args.sport,
                                args.league, args.date, args.slug, args.source)
    if not found:
        raise SystemExit("no market fits those flags")
    figs, names = [], []
    for m in found:
        try:
            span = draw.view(m, args.pre, args.hours)
            if m.window:
                try:
                    (book, trades), source = sources.ws(m), "websocket"
                except LookupError:
                    (book, trades), source = sources.tape(m), "the exchange's tape"
                figs.append(draw.figure(m, book, trades, source=source, span=span, index=sources.index(m)))
            elif args.source == "minute":
                figs.append(draw.figure(m, sources.minute(m), source="minute history", span=span))
            else:
                book, trades = sources.ws(m, args.hours, args.pre)
                figs.append(draw.figure(m, book, trades, source="websocket", span=span))
        except LookupError as e:
            print(f"skipped: {e}")
            continue
        names.append(m.slug)
        print(f"{m.slug}  ({m.sport} {m.league}, {draw.result_text(m)})")
        if len(figs) == args.n:
            break
    if not figs:
        raise SystemExit("none of the markets that fit has data for this source")
    os.makedirs(OUT, exist_ok=True)
    js = os.path.join(OUT, "plotly.min.js")
    if not os.path.exists(js):
        Path(js).write_text(get_plotlyjs(), encoding="utf-8")
    name = names[0] if len(names) == 1 else time.strftime("charts-%Y%m%d-%H%M%S")
    path = os.path.join(OUT, name + ".html")
    Path(path).write_text(page(figs, name), encoding="utf-8")
    print(path)
    if not args.no_open:
        webbrowser.open(Path(path).as_uri())


if __name__ == "__main__":
    main()
