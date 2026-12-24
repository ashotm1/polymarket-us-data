"""Flatten the raw market-list pages into one table, plus per-prefix stats.

Reads every market-list page once, in parallel: the first download directly in
data/raw/markets/ and each later snapshot in data/raw/markets/<YYYY-MM-DD>/
(written by fetch_markets.py). A market found in several snapshots takes its
newest copy, so a later status or result replaces an earlier one, while
markets the API no longer returns are kept from the older pages. Writes:

  data/derived/markets.csv        one row per market, only the columns we use
  data/derived/prefix_stats.csv   one row per bet type + league, e.g. aec-atp
  data/derived/league_stats.csv   one row per league, all bet types together

Slugs look like <bettype>-<league>-..., e.g. aec-atp-... is an ATP match
winner. The API gives league codes but no sport family. sportsMarketType names
one for most markets (tennis_match_winner, soccer_player_goals, ...), so each
league takes the family most of its markets name; leagues whose markets only say
"moneyline" or "futures" fall back to the SPORT table below. result_yes is the settled price of the first
outcome: 1 or 0, or a fraction for a manual last-fair-price settlement. yes_team / no_team are the teams
on the YES and NO sides; a 3-way match (soccer, efootball: one market per team plus one for the draw)
names the outcome's team on both sides and none on the draw, so there yes_team is that team or "Draw"
and no_team is empty (NO is either of the other two outcomes).

The raw pages stay the source of truth; this table is rebuilt from them, so it
is not in git. Re-run after any new download.
"""
import collections
import csv
import glob
import gzip
import json
import os
import time
from multiprocessing import Pool

from derive import data

RAW = data(os.path.join("raw", "markets"))
OUT = data("derived")
WORKERS = 3     # the default pool size

SPORT = {
    "tennis": {"atp", "wta", "itfme", "itfwo", "itfm", "itfw", "utr", "atpcq", "atpdb", "wtadb"},
    "table tennis": {"wtt", "ttelite", "ttcup", "ttstar", "ttchallenger", "czechligapro"},
    "esports": {"cs2", "csgo", "lol", "dota2", "valorant", "val", "r6", "ow", "cod", "rl"},
    "soccer": {"epl", "ucl", "uel", "uefa", "mls", "lal", "sea", "bun", "fl1", "fra2", "spl"},
    "crypto": {"btc"},
}
LEAGUE_SPORT = {k: s for s, ks in SPORT.items() for k in ks}

COLUMNS = ["slug", "id", "bet_type", "league", "sport", "game_start", "closed_at", "listed_at",
           "status", "market_type", "sports_market_type", "line", "yes_label", "no_label",
           "yes_team", "no_team", "result_yes", "fee_coefficient"]


def sport_of(league):
    if league in LEAGUE_SPORT:
        return LEAGUE_SPORT[league]
    if league.startswith("setka"):
        return "table tennis"
    if league.startswith(("itf", "atpch", "wtach")):
        return "tennis"
    if league.startswith("fwc"):
        return "soccer"
    return "other"


def row(m):
    parts = m["slug"].split("-")
    league = parts[1] if len(parts) > 1 else ""
    outcomes = json.loads(m.get("outcomes") or "[]")
    prices = json.loads(m.get("outcomePrices") or "[]")
    sides = {s.get("long"): s for s in m.get("marketSides") or []}
    team = lambda long: ((sides.get(long) or {}).get("team") or {}).get("name", "")
    yes_team, no_team = team(True), team(False)
    if m.get("marketType") == "drawable_outcome":
        yes_team, no_team = yes_team or "Draw", ""
    return [m["slug"], m.get("id", ""), parts[0], league, sport_of(league),
            m.get("gameStartTime") or "", m.get("endDate") or "", m.get("startDate") or "",
            (m.get("status") or "").replace("MARKET_STATUS_", ""), m.get("marketType") or "",
            m.get("sportsMarketType") or "", m.get("line", ""),
            outcomes[0] if outcomes else "", outcomes[1] if len(outcomes) > 1 else "",
            yes_team, no_team, prices[0] if prices else "",
            m.get("feeCoefficient", "")]


def read_page(job):
    snapshot, path = job
    with gzip.open(path) as f:
        return snapshot, [row(m) for m in json.loads(f.read().decode("utf-8")).get("markets", [])]


def page_jobs():
    """(snapshot rank, path) for every page; the first download in RAW itself is rank 0."""
    folders = [RAW] + sorted(p for p in glob.glob(os.path.join(RAW, "????-??-??")) if os.path.isdir(p))
    return [(rank, p) for rank, folder in enumerate(folders)
            for p in sorted(glob.glob(os.path.join(folder, "closed_sports_*.json.gz")))]


FAMILIES = ["table_tennis", "efootball", "tennis", "esports", "soccer", "football", "baseball",
            "basketball", "hockey", "darts", "ufc", "boxing", "pickleball", "golf", "cricket"]


def family(sports_market_type):
    return next((f.replace("_", " ") for f in FAMILIES if sports_market_type.startswith(f + "_")), "")


def set_sports(rows):
    """Give each league the sport family most of its markets name."""
    votes: collections.defaultdict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
    for r in rows:
        f = family(r[10])
        if f:
            votes[r[3]][f] += 1
    for r in rows:
        if votes[r[3]]:
            r[4] = votes[r[3]].most_common(1)[0][0]


def month(r):
    return (r[5] or r[6])[:7]   # game start, else close time


def stats(groups, key_cols):
    """One summary row per group of market rows."""
    out = []
    for key, rs in groups.items():
        months = sorted(m for m in map(month, rs) if m)
        settled = [float(r[16]) for r in rs if r[16] in ("0", "1")]
        out.append(list(key) + [
            rs[0][4], len(rs),
            sum(r[8] == "RESOLVED" for r in rs),
            f"{100 * sum(settled) / len(settled):.1f}" if settled else "",
            months[0] if months else "", months[-1] if months else "",
            months[0][:4] if months else "", months[-1][:4] if months else "",
            len(set(months)), f"{len(rs) / max(len(set(months)), 1):.0f}",
            collections.Counter(r[10] for r in rs).most_common(1)[0][0],
            collections.Counter(r[9] for r in rs).most_common(1)[0][0],
            rs[0][0]])
    out.sort(key=lambda r: -r[len(key_cols) + 1])
    return [key_cols + ["sport", "markets", "resolved", "yes_won_pct", "first_month",
                        "last_month", "first_year", "last_year", "active_months",
                        "markets_per_active_month", "top_sports_market_type",
                        "top_market_type", "example_slug"]] + out


def write(name, rows):
    with open(os.path.join(OUT, name), "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(rows)


if __name__ == "__main__":
    t0 = time.time()
    pages = page_jobs()
    print(f"reading {len(pages):,} pages from {pages[-1][0] + 1 if pages else 0} snapshots "
          f"with {WORKERS} processes", flush=True)
    newest: dict[str, tuple] = {}   # slug -> (snapshot, row); within a snapshot a market can sit on two pages
    with Pool(WORKERS) as pool:
        for i, (snapshot, page_rows) in enumerate(pool.imap_unordered(read_page, pages, chunksize=8), 1):
            for r in page_rows:
                if r[0] not in newest or snapshot > newest[r[0]][0]:
                    newest[r[0]] = (snapshot, r)
            if i % 250 == 0 or i == len(pages):
                print(f"[{time.time() - t0:4.0f}s] {i:,}/{len(pages):,} pages, {len(newest):,} markets", flush=True)
    rows = [r for _, r in newest.values()]

    set_sports(rows)
    os.makedirs(OUT, exist_ok=True)
    rows.sort(key=lambda r: (r[5] or r[6], r[0]))
    write("markets.csv", [COLUMNS] + rows)

    by_prefix, by_league = collections.defaultdict(list), collections.defaultdict(list)
    for r in rows:
        by_prefix[(r[2] + "-" + r[3], r[2], r[3])].append(r)
        by_league[(r[3],)].append(r)
    write("prefix_stats.csv", stats(by_prefix, ["prefix", "bet_type", "league"]))
    write("league_stats.csv", stats(by_league, ["league"]))
    print(f"DONE: {len(rows):,} markets, {len(by_prefix):,} prefixes, {len(by_league):,} leagues, "
          f"{time.time() - t0:.0f}s -> {OUT}", flush=True)
