"""Collect and compare public funding quotes for a fixed top-OI universe."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime
from decimal import Decimal
from itertools import combinations
import json
from math import ceil, floor
from pathlib import Path
import sqlite3
import time

from .__main__ import collect, encode
from .markets import HOUR, VENUES, decimal, markets_for
from .strategy import BPS, MAX_MARKET_AGE, rank_assets

SAMPLE_SECONDS = 300
MIN_COVERAGE = Decimal("0.90")


def _snapshot(executor):
    return collect(executor, markets_for, {venue: venue for venue in VENUES})


def _store_sample(database, slot, now, cohort, snapshots, errors):
    markets = {market.key: market for rows in snapshots.values() for market in rows}
    rates = {}
    for asset, keys in cohort.items():
        quoted = {}
        for venue, market_id in keys:
            market = markets.get((venue, market_id))
            if market and 0 <= now - market.observed <= MAX_MARKET_AGE and now < market.settlement:
                quoted[venue] = market.hourly_rate * BPS
        rates[asset] = quoted
    database.execute("INSERT OR IGNORE INTO samples VALUES (?, ?, ?, ?)", (slot, now, encode(rates), encode(errors)))


def run_watch(database, hours):
    database.execute("CREATE TABLE IF NOT EXISTS watch (start REAL, end REAL, cohort TEXT)")
    database.execute("CREATE TABLE IF NOT EXISTS samples (slot INTEGER PRIMARY KEY, observed REAL, rates TEXT, errors TEXT)")
    with ThreadPoolExecutor(max_workers=len(VENUES)) as executor:
        config = database.execute("SELECT start, end, cohort FROM watch").fetchone()
        if config is None:
            snapshots, errors = _snapshot(executor)
            if errors:
                raise ValueError(f"initial snapshot needs all three venues: {encode(errors)}")
            ranked = rank_assets(market for rows in snapshots.values() for market in rows)
            cohort = {asset: [market.key for market in markets] for asset, _, markets in ranked}
            if not cohort:
                raise ValueError("no cross-listed assets in the initial snapshot")
            start = time.time()
            end = start + hours * HOUR
            with database:
                database.execute("INSERT INTO watch VALUES (?, ?, ?)", (start, end, encode(cohort)))
                _store_sample(database, 0, start, cohort, snapshots, errors)
            print(encode({"started_at": start, "ends_at": end, "assets": list(cohort)}), flush=True)
        else:
            start, end, payload = config
            cohort = json.loads(payload)

        saved = database.execute("SELECT max(slot) FROM samples").fetchone()[0]
        next_slot = saved + 1 if saved is not None else 0
        while True:
            now = time.time()
            slot = max(next_slot, floor((now - start) / SAMPLE_SECONDS))
            due = start + slot * SAMPLE_SECONDS
            if due >= end:
                break
            time.sleep(max(0, due - now))
            now = time.time()
            if now >= end:
                break
            slot = floor((now - start) / SAMPLE_SECONDS)
            snapshots, errors = _snapshot(executor)
            with database:
                _store_sample(database, slot, time.time(), cohort, snapshots, errors)
            next_slot = slot + 1


def summarize(database, now, hours=None):
    row = database.execute("SELECT start, end, cohort FROM watch").fetchone()
    if row is None:
        raise ValueError("watch has no initial snapshot")
    start, end, cohort = row
    total_slots = ceil((end - start) / SAMPLE_SECONDS)
    upper = min(total_slots, max(0, floor((now - start) / SAMPLE_SECONDS) + 1))
    lower = max(0, ceil((min(now, end) - hours * HOUR - start) / SAMPLE_SECONDS)) if hours else 0
    expected = upper - lower
    totals = {}
    polls = 0
    errors = 0
    for rates_json, errors_json in database.execute(
        "SELECT rates, errors FROM samples WHERE slot >= ? AND slot < ?", (lower, upper)
    ):
        polls += 1
        errors += bool(json.loads(errors_json))
        for asset, rates in json.loads(rates_json).items():
            for first, second in combinations(sorted(rates), 2):
                key = asset, first, second
                total, count = totals.get(key, (Decimal(0), 0))
                totals[key] = total + decimal(rates[second]) - decimal(rates[first]), count + 1

    pairs = []
    for (asset, first, second), (total, count) in totals.items():
        long, short = (first, second) if total >= 0 else (second, first)
        coverage = Decimal(count) / expected
        pairs.append({
            "asset": asset, "long": long, "short": short, "samples": count, "coverage": coverage,
            "average_bps_per_hour": abs(total) / count, "rankable": coverage >= MIN_COVERAGE,
        })
    pairs.sort(key=lambda pair: (-pair["average_bps_per_hour"], -pair["samples"], pair["asset"], pair["long"], pair["short"]))
    return {
        "started_at": datetime.fromtimestamp(start).astimezone().isoformat(),
        "ends_at": datetime.fromtimestamp(end).astimezone().isoformat(),
        "through": datetime.fromtimestamp(min(now, end)).astimezone().isoformat(),
        "assets": list(json.loads(cohort)), "samples": polls, "planned_samples": expected, "polls_with_feed_errors": errors,
        "complete": now >= end, "pairs": pairs,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("collect", "summary"))
    parser.add_argument("database", type=Path)
    parser.add_argument("--hours", type=int, help="Collection duration or trailing review window in hours.")
    args = parser.parse_args(argv)
    if args.hours is not None and args.hours <= 0:
        parser.error("--hours must be positive")
    try:
        if args.mode == "collect":
            with closing(sqlite3.connect(args.database, timeout=15)) as database:
                run_watch(database, args.hours or 24)
        else:
            with closing(sqlite3.connect(args.database.resolve().as_uri() + "?mode=ro", uri=True)) as database:
                print(encode(summarize(database, time.time(), args.hours)))
    except (ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")


if __name__ == "__main__":
    main()
