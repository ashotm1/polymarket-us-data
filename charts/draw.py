"""Drawing one market's chart (Plotly).

Both players' asks, as the exchange's own chart shows them, each with its bid as a shaded band (the
spread): player A is the long side (YES ask, YES bid), player B the short side (B's ask is 1 - YES bid,
B's bid is 1 - YES ask). Dashed lines mark the scheduled start and the settlement; stretches without a
price (paused, crossed, settled, not recorded) are shaded. With trades (websocket only) each trade is a
dot on the line of the player the taker bought, sized by quantity, and a lower panel shows the volume
per minute split the same way. Marks (time, price, label) go on top: the hook for the caller's own points
(a pre-match price, an event) without this package knowing what they mean.

An up/down market is drawn over its window, with the price it settles on in a panel of its own, in dollars above or
below the target. Fills whose taker is unknown are grey, at the YES price.
"""
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone

import numpy as np
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from charts.pick import Market
from charts.sources import EDGE, Book, Index, Trades

A, B, UNKNOWN = "#1f77b4", "#ff7f0e", "#8a8a8a"
BAND_A, BAND_B = "rgba(31,119,180,0.18)", "rgba(255,127,14,0.18)"


@dataclass(frozen=True)
class Mark:
    time: float           # unix seconds
    price: float
    label: str


def utc(t: float) -> datetime:
    return datetime.fromtimestamp(t, timezone.utc).replace(tzinfo=None)


def names(m: Market) -> tuple[str, str]:
    """The long and short side's names; a 3-way market (one per team or the draw) has no short name."""
    a = m.yes_name or "YES"
    return (a, m.no_name) if m.no_name else (f"{a}: yes", f"{a}: no")


def result_text(m: Market) -> str:
    a, b = names(m)
    prices = f": from ${m.target:,.2f} to ${m.final:,.2f}" if m.target == m.target and m.final == m.final else ""
    if m.result_yes in ("1", "1.0"):
        return f"{a} won{prices}" if m.no_name else a
    if m.result_yes in ("0", "0.0"):
        return f"{b} won{prices}" if m.no_name else b
    return f"settled {a} at {m.result_yes}" if m.result_yes else "not settled"


def view(m: Market, pre: float | None = 1.0, hours: float = 6.0) -> tuple[float, float] | None:
    """The time span a chart opens on: `pre` hours before the start to the end of play (the settlement,
    or `hours` after the start if that comes first). None (pre = all, or no start known): everything. An up/down
    market: its window."""
    if m.window:
        return m.start - EDGE, m.closed + EDGE
    if pre is None or not m.start:
        return None
    end = m.start + hours * 3600
    if m.start < m.closed < end:
        end = m.closed + 300
    return m.start - pre * 3600, end


def figure(m: Market, book: Book, trades: Trades | None = None, marks: Sequence[Mark] = (),
           source: str = "", span: tuple[float, float] | None = None, index: Index | None = None) -> go.Figure:
    """The chart; `span` is the time span it opens on (all the data stays in, see the slider)."""
    a, b = names(m)
    volume = trades is not None and len(trades.time) > 0
    heights = [0.78] + [0.22] * volume + [0.3] * (index is not None)
    rows = len(heights)
    fig = make_subplots(rows=rows, cols=1, shared_xaxes=True, vertical_spacing=0.04, row_heights=heights)
    since = (book.time.astype("datetime64[ms]").astype(float) / 1000 - m.start) / 60 if m.start else None
    for name, lo, hi, color, band in ((a, book.bid, book.ask, A, BAND_A), (b, 1 - book.ask, 1 - book.bid, B, BAND_B)):
        fig.add_trace(go.Scatter(x=book.time, y=lo, name=f"{name} bid", line=dict(color=color, width=0.6),
                                 line_shape="hv", showlegend=False, hovertemplate="%{y:.3f}"), 1, 1)
        fig.add_trace(go.Scatter(x=book.time, y=hi, name=f"{name} ask", line=dict(color=color, width=1.8),
                                 line_shape="hv", fill="tonexty", fillcolor=band, customdata=since,
                                 hovertemplate="%{y:.3f}" + (" (min %{customdata:.0f})" if since is not None else "")),
                      1, 1)
    if volume:
        assert trades is not None
        known = np.ones(len(trades.time), bool) if trades.known is None else trades.known
        for name, sel, color in ((f"bought {a}", known & trades.taker_yes, A),
                                 (f"bought {b}", known & ~trades.taker_yes, B),
                                 ("taker unknown", ~known, UNKNOWN)):
            if color == UNKNOWN and not sel.any():
                continue
            px = 1 - trades.price[sel] if color == B else trades.price[sel]   # the price of the side bought
            q = trades.qty[sel]
            size = 2 + 12 * np.sqrt(q / trades.qty.max()) if m.window else np.clip(4 + 3 * np.sqrt(q), 4, 22)
            fig.add_trace(go.Scatter(x=trades.time[sel], y=px, mode="markers", name=name,
                                     marker=dict(color=color, size=size, opacity=0.55,
                                                 line=dict(width=0.5, color="white")),
                                     customdata=q, hovertemplate="%{y:.2f} x %{customdata:.2f}"), 1, 1)
            mins = trades.time[sel].astype("datetime64[m]")
            u, inv = np.unique(mins, return_inverse=True)
            fig.add_trace(go.Bar(x=u, y=np.bincount(inv, weights=q), name=f"volume, {name}", marker_color=color,
                                 showlegend=False, hovertemplate="%{y:.2f}"), 2, 1)
        fig.update_layout(barmode="stack")
        fig.update_yaxes(title_text="contracts / min", row=2, col=1)
    if index is not None:
        base = index.target if index.target == index.target else 0.0
        fig.add_trace(go.Scatter(x=index.time, y=index.price - base, customdata=index.price, name="index less the target",
                                 line=dict(color="#444", width=1.4), hovertemplate="%{y:+,.2f} (%{customdata:,.2f})"),
                      rows, 1)
        if base:
            fig.add_hline(y=0, line=dict(dash="dot", width=1, color="black"), row=rows, col=1)
        fig.update_yaxes(title_text="$ from the target" if base else "index, $", row=rows, col=1)
    for x0, x1, label in book.gaps:
        fig.add_vrect(x0=utc(x0), x1=utc(x1), fillcolor="grey", opacity=0.15, line_width=0, layer="below",
                      row=1, col=1)
        fig.add_annotation(x=utc(x0), y=1.0, yref="y domain", text=label, showarrow=False, xanchor="left",
                           font=dict(size=9, color="grey"))
    for t, label in ((m.start, "opens" if m.window else "scheduled start"), (m.closed, "closes" if m.window else "settled")):
        if t and (m.window or book.time.size
                  and np.datetime64(int(t * 1000), "ms") <= book.time[-1] + np.timedelta64(1, "h")):
            fig.add_vline(x=utc(t), line=dict(dash="dash", width=1, color="black"))
            fig.add_annotation(x=utc(t), y=0.0, yref="y domain", text=label, showarrow=False, xanchor="left",
                               yanchor="bottom", font=dict(size=10))
    if marks:
        fig.add_trace(go.Scatter(x=[utc(k.time) for k in marks], y=[k.price for k in marks], mode="markers+text",
                                 text=[k.label for k in marks], textposition="top center", name="marks",
                                 marker=dict(symbol="x", size=10, color="crimson")), 1, 1)
    start = utc(m.start).strftime("%Y-%m-%d %H:%M UTC") if m.start else "start unknown"
    fig.update_layout(
        title=dict(text=f"{m.title or f'{a} vs {b}'}<br><sup>{m.slug} · {m.sport} {m.league} · {start} · {result_text(m)}"
                        + (f" · {source}" if source else "") + "</sup>"),
        template="plotly_white", hovermode="x unified", height=680 + 140 * (rows - 1),
        legend=dict(orientation="h", y=-0.22), margin=dict(l=60, r=30, t=80, b=60))
    fig.update_yaxes(range=[0, 1], dtick=0.1, tickformat=".2f", title_text="price", row=1, col=1)
    # the slider under the bottom panel shows the whole history; the chart opens on `span`
    fig.update_xaxes(rangeslider=dict(visible=True, thickness=0.06), row=rows, col=1)
    if span:
        fig.update_xaxes(range=[utc(span[0]), utc(span[1])])
    return fig
