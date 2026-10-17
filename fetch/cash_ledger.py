#!/usr/bin/env python3
"""Durable deposit/withdrawal ledger that survives refetches.

Why this exists instead of reading `polymarket_activities.json` directly:

  * The activities dump freezes status. `fetch_trades.py` filters a page down to
    keys it has not seen, so a row saved as PENDING is discarded when it returns
    as COMPLETED and the stale copy survives the merge. Any PENDING row there is
    untrustworthy.
  * The API stores only the *last* transition, so PENDING -> COMPLETED collapses
    to one stamp. The intermediate history is not recoverable from the API and
    only exists if we record it ourselves as we observe it.

So this keeps its own store, keyed by `transactionId`, and *upserts*: a movement
is never deleted or overwritten in place. Each observed (status, updateTime) is
appended to `status_history` with the wall-clock time we saw it, which builds the
timeline the API will not give us.

Refetch strategy relies on terminal states being final:

  * COMPLETED / REJECTED / FAILED never change, so they are never re-requested.
  * PENDING is non-terminal, so every known pending movement is re-checked on
    every update until it resolves.
  * Paging stops once a page adds no new cash rows and no pending movement is
    still unresolved. If the page cap is hit first, that is logged, never silent.

Money is Decimal end to end and stored as strings; floats are not used for cash.

Usage:
    python cash_ledger.py --seed        # bootstrap from the local activities dump
    python cash_ledger.py --update      # paced live refresh (fixes stale PENDING)
    python cash_ledger.py --report      # print the ledger + totals
    python cash_ledger.py --export-csv  # flat cash_ledger.csv for eyeballing
    python cash_ledger.py --export-simple  # cash_simple.csv: completed, signed
"""
import argparse
import csv
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import paths

LEDGER = paths.data("cash_ledger.json")
SCHEMA_VERSION = 1
EDT = timezone(timedelta(hours=-4))

CASH_TYPES = {
    "ACTIVITY_TYPE_ACCOUNT_DEPOSIT",
    "ACTIVITY_TYPE_ACCOUNT_ADVANCED_DEPOSIT",
    "ACTIVITY_TYPE_ACCOUNT_WITHDRAWAL",
    "ACTIVITY_TYPE_TRANSFER",
}
TERMINAL = {"COMPLETED", "REJECTED", "FAILED", "CANCELLED"}
REQUEST_INTERVAL = 0.4   # deliberately slow; unpaced loops got us CF-blocked
MAX_RETRIES = 5
DEFAULT_PAGE_CAP = 20


def short(s):
    return (s or "").replace("ACTIVITY_TYPE_ACCOUNT_", "").replace("ACTIVITY_TYPE_", "")


def short_status(s):
    return (s or "").replace("ACCOUNT_BALANCE_CHANGE_STATUS_", "")


def now_iso():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def parse(ts):
    if not ts:
        return None
    return datetime.fromisoformat(ts.replace("Z", "+00:00").split(".")[0] + "+00:00")


def direction(kind):
    return "out" if "WITHDRAWAL" in kind else "in"


def classify(kind):
    """Capital vs income. TRANSFER inflows are liquidity rewards or remediation
    credits, not capital, so they must not inflate net deposits."""
    return "capital" if ("DEPOSIT" in kind or "WITHDRAWAL" in kind) else "income"


def extract(activity):
    """Pull the fields worth keeping out of one raw activity record."""
    b = activity.get("accountBalanceChange") or {}
    txid = b.get("transactionId")
    if not txid:
        return None
    kind = activity.get("type") or ""
    amt = (b.get("amount") or {}).get("value")
    src = re.search(r"src_[a-z0-9]+", json.dumps(b))
    return {
        "txid": txid,
        "type": short(kind),
        "direction": direction(kind),
        "amount": str(Decimal(str(amt))) if amt is not None else "0",
        "currency": (b.get("amount") or {}).get("currency") or "USD",
        "initiated": b.get("createTime"),
        "status": short_status(b.get("status")),
        "status_update_time": b.get("updateTime"),
        "external_id": b.get("externalId") or "",
        "funding_source": src.group(0) if src else None,
        "failure_code": b.get("failureCode") or "",
        "failure_reason": b.get("failureReason") or "",
        "kind_class": classify(kind),
    }


def load():
    if not os.path.exists(LEDGER):
        return {"schema_version": SCHEMA_VERSION, "movements": {}}
    with open(LEDGER) as f:
        return json.load(f)


def save(led):
    tmp = LEDGER + ".tmp"
    with open(tmp, "w") as f:
        json.dump(led, f, indent=1, sort_keys=True)
    os.replace(tmp, LEDGER)   # atomic; a crash mid-write cannot truncate the ledger


def upsert(led, rec, observed):
    """Merge one observation. Never deletes; appends to status_history only when
    the status or its update stamp actually changed."""
    mv = led["movements"].get(rec["txid"])
    if mv is None:
        led["movements"][rec["txid"]] = {
            **rec,
            "terminal": rec["status"] in TERMINAL,
            "first_seen": observed,
            "last_checked": observed,
            "status_history": [
                {
                    "status": rec["status"],
                    "update_time": rec["status_update_time"],
                    "observed_at": observed,
                }
            ],
        }
        return "new"

    mv["last_checked"] = observed
    changed = (
        mv.get("status") != rec["status"]
        or mv.get("status_update_time") != rec["status_update_time"]
    )
    if not changed:
        return "same"

    # Terminal states are final. A stale source (an old dump re-seeded) can still
    # report an earlier PENDING; record that we saw it, but never regress the
    # current status backwards out of a terminal state.
    if mv.get("terminal") and rec["status"] not in TERMINAL:
        mv["status_history"].append(
            {
                "status": rec["status"],
                "update_time": rec["status_update_time"],
                "observed_at": observed,
                "ignored_stale": True,
            }
        )
        return "same"

    mv["status_history"].append(
        {
            "status": rec["status"],
            "update_time": rec["status_update_time"],
            "observed_at": observed,
        }
    )
    # Later observation wins for current state, but history keeps the old one.
    for k in ("external_id", "failure_code", "failure_reason", "funding_source"):
        if rec.get(k):
            mv[k] = rec[k]
    mv["status"] = rec["status"]
    mv["status_update_time"] = rec["status_update_time"]
    mv["terminal"] = rec["status"] in TERMINAL
    return "changed"


def group(led):
    """Collapse retry clusters and ADVANCED_DEPOSIT pairs so one real money
    movement is counted once. Same direction + class + amount, initiated within
    10 minutes, is treated as one attempt."""
    buckets = {}
    for txid, mv in sorted(led["movements"].items(),
                           key=lambda kv: kv[1].get("initiated") or ""):
        t = parse(mv.get("initiated"))
        if t is None:
            buckets[txid] = [txid]
            continue
        key = None
        for k, members in buckets.items():
            ref = led["movements"][members[0]]
            rt = parse(ref.get("initiated"))
            if (
                rt is not None
                and ref["direction"] == mv["direction"]
                and ref["amount"] == mv["amount"]
                and ref["kind_class"] == mv["kind_class"]
                and abs((rt - t).total_seconds()) <= 600
            ):
                key = k
                break
        if key:
            buckets[key].append(txid)
        else:
            buckets[txid] = [txid]
    return buckets


def settled(led):
    """Net capital, counting one COMPLETED row per group. ADVANCED_DEPOSIT is an
    instant credit against a still-pending deposit, so counting both would
    double count the pair."""
    inflow = outflow = income = Decimal(0)
    counted = []
    for members in group(led).values():
        rows = [led["movements"][t] for t in members]
        done = [r for r in rows if r["status"] == "COMPLETED"]
        if not done:
            continue
        # prefer the real deposit/withdrawal over the advanced credit
        done.sort(key=lambda r: ("ADVANCED" in r["type"], r["initiated"] or ""))
        pick = done[0]
        amt = Decimal(pick["amount"])
        if pick["kind_class"] == "income":
            income += amt
        elif pick["direction"] == "in":
            inflow += amt
        else:
            outflow += amt
        counted.append(pick["txid"])
    return inflow, outflow, income, counted


def cmd_seed(args):
    if not os.path.exists(args.src):
        sys.exit(f"{args.src} not found")
    led = load()
    observed = now_iso()
    with open(args.src) as f:
        acts = json.load(f)
    stats = {"new": 0, "same": 0, "changed": 0}
    for a in acts:
        if a.get("type") not in CASH_TYPES:
            continue
        rec = extract(a)
        if rec:
            stats[upsert(led, rec, observed)] += 1
    save(led)
    print(f"seeded from {args.src}: {stats}")
    print(f"ledger holds {len(led['movements'])} movements")
    print("NOTE: statuses from the dump may be stale. Run --update to refresh.")


def cmd_update(args):
    from fetch_trades import load_dotenv
    from polymarket_us import PolymarketUS, RateLimitError

    led = load()
    pending_before = {t for t, m in led["movements"].items() if not m.get("terminal")}
    load_dotenv()
    kid = os.environ.get("POLYMARKET_KEY_ID")
    sec = os.environ.get("POLYMARKET_SECRET_KEY")
    if not kid or not sec:
        sys.exit("Set POLYMARKET_KEY_ID and POLYMARKET_SECRET_KEY (env or .env)")

    client = PolymarketUS(key_id=kid, secret_key=sec)
    observed = now_iso()
    stats = {"new": 0, "same": 0, "changed": 0}
    seen, cursor, pages, hit_cap = set(), None, 0, False
    try:
        while True:
            if pages >= args.page_cap:
                hit_cap = True
                break
            params = {"limit": 100, "sortOrder": "SORT_ORDER_DESCENDING"}
            if cursor:
                params["cursor"] = cursor
            for attempt in range(MAX_RETRIES):
                try:
                    page = client.portfolio.activities(params)
                    break
                except RateLimitError:
                    wait = 2 ** attempt
                    print(f"  rate limited, backing off {wait}s")
                    time.sleep(wait)
            else:
                sys.exit("still rate limited after retries; wait before rerunning")
            pages += 1

            page_new = 0
            for a in page.get("activities", []):
                if a.get("type") not in CASH_TYPES:
                    continue
                rec = extract(a)
                if not rec:
                    continue
                seen.add(rec["txid"])
                r = upsert(led, rec, observed)
                stats[r] += 1
                if r == "new":
                    page_new += 1

            unresolved = pending_before - seen
            print(f"  page {pages}: +{page_new} new cash rows, "
                  f"{len(unresolved)} known pending still unseen")
            # Terminal rows never change, so once a page adds nothing new and
            # every known pending row has been re-observed, we are done.
            if page_new == 0 and not unresolved:
                break
            cursor = page.get("nextCursor")
            if page.get("eof") or not cursor:
                break
            time.sleep(REQUEST_INTERVAL)
    finally:
        client.close()
        save(led)

    print(f"\nupdate: {stats} over {pages} pages")
    if hit_cap:
        left = len(pending_before - seen)
        print(f"WARNING: stopped at the {args.page_cap}-page cap. Coverage is INCOMPLETE.")
        print(f"         {left} known pending row(s) were not re-checked.")
        print("         Rerun with a higher --page-cap to go deeper.")
    resolved = [t for t in pending_before if led["movements"][t].get("terminal")]
    if resolved:
        print(f"\n{len(resolved)} previously-pending movement(s) resolved:")
        for t in resolved:
            m = led["movements"][t]
            print(f"  {t}  ${m['amount']:>8}  {m['type']:<18} -> {m['status']}")


def cmd_report(args):
    led = load()
    if not led["movements"]:
        sys.exit("ledger is empty; run --seed first")
    mvs = sorted(led["movements"].values(), key=lambda m: m.get("initiated") or "")
    groups = group(led)
    gof = {t: k for k, members in groups.items() for t in members}
    inflow, outflow, income, counted = settled(led)

    print(f"{'initiated (EDT)':<16}{'type':<18}{'amount':>10}  {'status':<10}"
          f"{'lag':>8}  {'ext':<5}{'cnt':<5}grp")
    for m in mvs:
        c, u = parse(m.get("initiated")), parse(m.get("status_update_time"))
        lag = f"{(u - c).total_seconds()/3600:.1f}h" if (c and u and m["terminal"]) else "-"
        cl = c.astimezone(EDT).strftime("%m-%d %H:%M") if c else "?"
        ext = "yes" if m.get("external_id") else "no"
        cnt = "*" if m["txid"] in counted else ""
        nh = len(m.get("status_history", []))
        print(f"{cl:<16}{m['type']:<18}${m['amount']:>9}  {m['status']:<10}"
              f"{lag:>8}  {ext:<5}{cnt:<5}{gof[m['txid']][-6:]}"
              + (f"  [{nh} obs]" if nh > 1 else ""))

    print("\n" + "-" * 72)
    print(f"movements tracked      {len(mvs)}")
    print(f"pending (non-terminal) {sum(1 for m in mvs if not m['terminal'])}")
    print(f"groups (real attempts) {len(groups)}")
    print(f"\ncapital in  (completed deposits)     ${inflow:>10,.2f}")
    print(f"capital out (completed withdrawals)  ${outflow:>10,.2f}")
    print(f"net capital deposited                ${inflow - outflow:>10,.2f}")
    print(f"income (transfers/credits, separate) ${income:>10,.2f}")
    print("\n'cnt *' = row counted for totals in its group (pairs/retries counted once)")
    print("'ext'   = payment-provider reference present")


def cmd_export(args):
    led = load()
    groups = group(led)
    gof = {t: k for k, members in groups.items() for t in members}
    _, _, _, counted = settled(led)
    cols = ["txid", "type", "direction", "kind_class", "amount", "currency",
            "initiated", "status", "status_update_time", "terminal",
            "external_id", "funding_source", "failure_code", "failure_reason",
            "group_id", "counted_for_totals", "observations",
            "first_seen", "last_checked"]
    with open(paths.data("cash_ledger.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for m in sorted(led["movements"].values(), key=lambda x: x.get("initiated") or ""):
            row = {k: m.get(k) for k in cols if k in m}
            row["group_id"] = gof[m["txid"]]
            row["counted_for_totals"] = m["txid"] in counted
            row["observations"] = len(m.get("status_history", []))
            w.writerow(row)
    print(f"wrote cash_ledger.csv ({len(led['movements'])} rows)")


def cmd_export_simple(args):
    """Minimal view: all completed movements, one row per real movement, signed
    amount instead of a type column. Includes transfers (liquidity rewards,
    remediation credits), so this sums to the account's net cash change rather
    than net capital deposited. Pairs and retries are already collapsed, so
    nothing double counts."""
    led = load()
    _, _, _, counted = settled(led)
    rows = []
    for txid in counted:
        m = led["movements"][txid]
        c, u = parse(m.get("initiated")), parse(m.get("status_update_time"))
        amt = Decimal(m["amount"])
        if m["direction"] == "out":
            amt = -amt
        rows.append(
            {
                "initiated": c.astimezone(EDT).strftime("%Y-%m-%d %H:%M") if c else "",
                "finished": u.astimezone(EDT).strftime("%Y-%m-%d %H:%M") if u else "",
                "amount": f"{'+' if amt >= 0 else ''}{amt:.2f}",
            }
        )
    rows.sort(key=lambda r: r["initiated"])
    with open(paths.data("cash_simple.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["initiated", "finished", "amount"])
        w.writeheader()
        w.writerows(rows)
    total = sum(Decimal(r["amount"]) for r in rows)
    print(f"wrote cash_simple.csv ({len(rows)} completed movements, "
          f"net {total:+,.2f})")


def main():
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", action="store_true", help="bootstrap from local activities dump")
    p.add_argument("--update", action="store_true", help="paced live refresh")
    p.add_argument("--report", action="store_true", help="print ledger and totals")
    p.add_argument("--export-csv", action="store_true", help="write cash_ledger.csv")
    p.add_argument("--export-simple", action="store_true",
                   help="write cash_simple.csv (completed only, signed amounts)")
    p.add_argument("--src", default=paths.data("polymarket_activities.json"))
    p.add_argument("--page-cap", type=int, default=DEFAULT_PAGE_CAP)
    a = p.parse_args()
    if not any([a.seed, a.update, a.report, a.export_csv, a.export_simple]):
        p.print_help()
        return
    if a.seed:
        cmd_seed(a)
    if a.update:
        cmd_update(a)
    if a.report:
        cmd_report(a)
    if a.export_csv:
        cmd_export(a)
    if a.export_simple:
        cmd_export_simple(a)


if __name__ == "__main__":
    main()
