"""Run with PYTHONPATH=src python3 -m monte.funding_arbitrage."""
import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict
from decimal import Decimal
from http.client import HTTPException
import json
import os
from pathlib import Path
import sqlite3
import sys
import time

from .entry_history import average_entry_rates, record_entry_sample
from .funding_ledger import EXCHANGE_SETTLEMENT_VENUES, apply_leg_settlements, fetch_leg_settlements
from .markets import HOUR, VENUES, decimal, markets_for, order_book
from .observations import funding_alternative, read_observations
from .settled_history import SettledEntryHistory
from .strategy import (
    BPS, TOP_ASSETS, PaperRisk, Position, Settings, candidates, paper_closing_quote, paper_tick, rank_assets,
    rolling_funding,
)
from .terminal import render_observations, render_report


def collect(executor, func, items):
    futures = {executor.submit(func, item): key for key, item in items.items()}
    results, errors = {}, {}
    for future in as_completed(futures):
        key = futures[future]
        try:
            results[key] = future.result()
        except (OSError, HTTPException, ValueError, TypeError, KeyError, ArithmeticError) as error:
            errors[key] = str(error)
    return results, errors


def encode(value):
    return json.dumps(value, default=str, allow_nan=False)


def init_state(path):
    database = sqlite3.connect(path, timeout=60)
    database.execute("CREATE TABLE IF NOT EXISTS position (id INTEGER PRIMARY KEY CHECK (id = 1), data TEXT NOT NULL)")
    database.execute(
        "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, timestamp REAL NOT NULL, data TEXT NOT NULL)"
    )
    return database


def restore_funding_history(database, position, cutoff):
    """Seed a position saved before rolling funding was tracked in its state."""
    opening = database.execute(
        "SELECT id, timestamp FROM events WHERE json_extract(data, '$.type') = 'paper_open' "
        "ORDER BY id DESC LIMIT 1"
    ).fetchone()
    if opening is None:
        return
    opening_id, position.opened_at = opening
    legs = {leg.key: leg for leg in (position.long, position.short)}
    rows = database.execute(
        "SELECT data FROM events WHERE id > ? AND timestamp > ? AND json_extract(data, '$.type') = 'paper_funding'",
        (opening_id, cutoff),
    )
    for (payload,) in rows:
        event = json.loads(payload)
        leg = legs.get((event["venue"], event["market_id"]))
        if leg is not None and event["settlement"] > cutoff:
            leg.recent_funding[event["settlement"]] = decimal(event["estimated_cashflow_usd"])


def tick(executor, venues, settings, database, *, settled_history=None):
    snapshots, errors = collect(executor, markets_for, {venue: venue for venue in venues})
    markets = {market.key: market for rows in snapshots.values() for market in rows}
    ranked = rank_assets(markets.values(), settings.top_assets)
    pairs = candidates(ranked, settings.min_hourly_bps)
    report = {
        "venue_market_counts": {venue: len(snapshots.get(venue, ())) for venue in venues},
        "venue_errors": errors,
        "top_assets": [
            {
                "rank": rank, "asset": asset, "open_interest_usd": oi,
                "venues": sorted(market.venue for market in instruments),
                "funding_bps_per_hour": {market.venue: market.hourly_rate * BPS for market in instruments},
            }
            for rank, (asset, oi, instruments) in enumerate(ranked, 1)
        ],
        "funding_candidates": [{"asset": pair.long.asset, "long": pair.long.venue, "short": pair.short.venue,
                                "hourly_spread_bps": pair.spread_bps}
                               for pair in pairs],
    }
    if database is None:
        return report

    with database:
        database.execute("BEGIN IMMEDIATE")
        row = database.execute("SELECT data FROM position WHERE id = 1").fetchone()
        position = Position.from_dict(json.loads(row[0])) if row else None
        if position and any(leg.venue not in venues for leg in (position.long, position.short)):
            raise ValueError("selected venues must include both venues of the open paper position")
        entry_pairs = pairs
        window = settings.entry_funding_window_hours
        if window:
            report["paper_entry_funding"] = {
                "window_hours": window, "ranked_assets": len(ranked), "status": "venue_feed_error",
            }
            if not errors:
                sampled_at = time.time()
                cutoff = record_entry_sample(database, ranked, sampled_at, window)
                status = "collecting_while_open"
                if not position:
                    if settled_history is None:
                        averages = average_entry_rates(database, cutoff, sampled_at)
                    else:
                        averages, history_status = settled_history.update(executor, ranked, sampled_at, window)
                        report["paper_entry_funding"].update(history_status)
                    entry_pairs = candidates(ranked, settings.min_hourly_bps, averages)
                    complete_pair = any(sum(market.key in averages for market in instruments) >= 2
                                        for _, _, instruments in ranked)
                    if settled_history is not None and history_status["remaining_markets"]:
                        status = "fetching_settlements"
                    elif not complete_pair:
                        status = "waiting_for_history"
                    else:
                        status = "scanning" if entry_pairs else "no_qualifying_spread"
                    report["paper_entry_funding"]["eligible_pairs"] = len(entry_pairs)
                report["paper_entry_funding"]["status"] = status
        if position:
            needed = {leg.key for leg in (position.long, position.short)}
        elif not errors:
            needed = {market.key for pair in entry_pairs for market in (pair.long, pair.short)}
        else:
            needed = set()
        now = time.time()
        if position and position.opened_at is None:
            restore_funding_history(database, position, now - settings.funding_window_hours * HOUR)
        exchange_funding_venues = EXCHANGE_SETTLEMENT_VENUES if settled_history is not None else ()
        funding_events, funding_errors = [], {}
        if position and position.opened_at is not None and exchange_funding_venues:
            legs = {leg.key: (leg, sign) for leg, sign in ((position.long, -1), (position.short, 1))
                    if leg.venue in exchange_funding_venues}
            settlements, funding_errors = collect(
                executor, lambda leg: fetch_leg_settlements(leg, position.opened_at, now, markets.get(leg.key)),
                {key: leg for key, (leg, _) in legs.items()},
            )
            for key, periods in settlements.items():
                leg, sign = legs[key]
                try:
                    funding_events.extend(apply_leg_settlements(database, position, leg, sign, periods))
                except ValueError as error:
                    funding_errors[key] = str(error)
        books, book_errors = collect(executor, order_book, {key: markets[key] for key in needed & markets.keys()})
        now = time.time()
        position, events = paper_tick(
            position, markets, books, entry_pairs, settings, now, allow_entry=not errors, record_entry_rejections=True,
            exchange_funding_venues=exchange_funding_venues,
        )
        events = funding_events + events
        if settled_history is not None:
            for event in events:
                if event["type"] == "paper_open":
                    event["entry_funding_source"] = "settlements"
        if row is None and errors:
            events.append({"type": "paper_entry_scan_blocked", "reason": "venue_feed_error", "venue_errors": errors})
        if row is not None and position is not None and not errors:
            observation = funding_alternative(position, markets, books, pairs, now)
            if observation is not None:
                events.append(observation)
        if position:
            database.execute("INSERT OR REPLACE INTO position (id, data) VALUES (1, ?)", (encode(asdict(position)),))
        elif row:
            database.execute("DELETE FROM position WHERE id = 1")
        database.executemany("INSERT INTO events (timestamp, data) VALUES (?, ?)",
                             [(now, encode(event)) for event in events])
    risk_status = None
    if position and position.risk != PaperRisk():
        quote = paper_closing_quote(position, markets, books, now)
        risk_status = {
            "initial_margin_usd": position.initial_margin,
            "estimated_close_pnl_usd": quote.net_pnl if quote and quote.full_depth else None,
            "return_on_margin_pct": quote.net_pnl * 100 / position.initial_margin if quote and quote.full_depth else None,
        }
        if exchange_funding_venues and quote and quote.full_depth:
            risk_status.update(basis_pnl_usd=quote.price_pnl, funding_usd=quote.funding, fees_usd=quote.fees)
    report.update(
        paper_events=events,
        paper_risk=risk_status,
        paper_position=asdict(position) if position else None,
        book_errors={f"{venue}:{market_id}": error for (venue, market_id), error in book_errors.items()},
        funding_window_hours=settings.funding_window_hours,
        funding_window_usd=rolling_funding(position, markets, settings, now) if position else None,
    )
    if exchange_funding_venues:
        report["funding_settlement_errors"] = {":".join(key): error for key, error in funding_errors.items()}
    return report


def cli_decimal(value):
    try:
        return decimal(value)
    except (ArithmeticError, ValueError) as error:
        raise argparse.ArgumentTypeError("expected a finite decimal") from error


def main(argv=None):
    parser = argparse.ArgumentParser(description="Scan or paper trade cross-venue perpetual funding spreads.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true", help="Run one polling cycle and exit.")
    mode.add_argument("--review", action="store_true",
                      help="Review saved funding alternatives without polling the feeds.")
    parser.add_argument("--json", action="store_true", help="Print one JSON object per poll.")
    parser.add_argument("--paper", type=Path, metavar="SQLITE_FILE", help="Persist a paper position and audit events.")
    parser.add_argument(
        "--venue", action="append", choices=VENUES, help="Select at least two venues. Default is all three."
    )
    parser.add_argument("--notional", type=cli_decimal, metavar="USD", help="Maximum notional per paper leg.")
    parser.add_argument("--leverage", type=cli_decimal, default=Decimal(1),
                        help="Paper leverage applied to new positions. Notional remains the per-leg exposure cap.")
    parser.add_argument("--stop-loss-pct", type=cli_decimal,
                        help="Close both legs at this combined loss percentage of initial margin.")
    parser.add_argument("--take-profit-pct", type=cli_decimal,
                        help="Close both legs at this combined profit percentage of initial margin.")
    parser.add_argument("--poll-seconds", type=int, default=45)
    parser.add_argument("--min-hourly-bps", type=cli_decimal, default=Decimal("0.1"))
    parser.add_argument("--exit-hourly-bps", type=cli_decimal, default=Decimal(0))
    parser.add_argument("--expected-hold-hours", type=cli_decimal, default=Decimal(168),
                        help="Hours used for the entry cost-recovery estimate.")
    parser.add_argument("--funding-window-hours", type=int, default=24,
                        help="Hours of modeled funding required before evaluating a carry-based exit.")
    parser.add_argument("--entry-funding-window-hours", type=int, default=0,
                        help="Require this many hours of funding snapshots before opening a paper position.")
    parser.add_argument("--settled-entry-funding", action="store_true",
                        help="Use exchange funding history for entry and for RISEx and Lighter paper cash flows.")
    parser.add_argument("--top-assets", type=int, default=TOP_ASSETS,
                        help="Maximum number of cross-listed assets to rank by open interest.")
    parser.add_argument("--min-funding-events", type=int, default=1, help="Minimum modeled settlements on each leg.")
    args = parser.parse_args(argv)
    if args.review:
        if args.paper is None:
            parser.error("--review requires --paper SQLITE_FILE")
        try:
            if args.json:
                for observation in read_observations(args.paper):
                    print(encode(observation))
            else:
                print(render_observations(list(read_observations(args.paper, limit=25))))
        except sqlite3.Error as error:
            parser.exit(1, f"{parser.prog}: {error}\n")
        return 0

    venues = tuple(dict.fromkeys(args.venue or VENUES))
    if len(venues) < 2:
        parser.error("select at least two different venues")
    if args.paper and (args.notional is None or args.notional <= 0):
        parser.error("--paper requires a positive --notional")
    if args.notional is not None and not args.paper:
        parser.error("--notional requires --paper")
    if args.entry_funding_window_hours < 0 or (args.entry_funding_window_hours and not args.paper):
        parser.error("--entry-funding-window-hours must be nonnegative and requires --paper when set")
    if args.settled_entry_funding and not args.entry_funding_window_hours:
        parser.error("--settled-entry-funding requires --entry-funding-window-hours")
    if args.top_assets < 1:
        parser.error("--top-assets must be positive")
    if (args.poll_seconds < 10 or args.expected_hold_hours <= 0 or args.min_funding_events < 1
            or args.funding_window_hours < 1 or args.min_hourly_bps < 0 or args.exit_hourly_bps > args.min_hourly_bps):
        parser.error("invalid polling, funding threshold, or holding settings")
    risk = PaperRisk(args.leverage, args.stop_loss_pct, args.take_profit_pct)
    if args.leverage < 1 or any(pct is not None and pct <= 0 for pct in (args.stop_loss_pct, args.take_profit_pct)):
        parser.error("leverage must be at least 1 and exit percentages must be positive")
    if risk != PaperRisk() and not args.paper:
        parser.error("leverage and combined P&L exits require --paper")
    settings = Settings(args.notional or Decimal(0), args.min_hourly_bps, args.exit_hourly_bps,
                        args.expected_hold_hours, args.min_funding_events, args.funding_window_hours,
                        risk, entry_funding_window_hours=args.entry_funding_window_hours, top_assets=args.top_assets)
    database = None
    settled_history = SettledEntryHistory() if args.settled_entry_funding else None
    refresh_screen = (
        not args.json and not args.once and sys.stdout.isatty() and os.environ.get("TERM", "dumb") != "dumb"
    )
    prefix = "\x1b[2J\x1b[H" if refresh_screen else ""
    try:
        if args.paper:
            database = init_state(args.paper)
        with ThreadPoolExecutor(max_workers=8) as executor:
            while True:
                start = time.monotonic()
                report = tick(executor, venues, settings, database, settled_history=settled_history)
                output = encode(report) if args.json else render_report(report)
                print(prefix + output, flush=True)
                if args.once:
                    return int(bool(report["venue_errors"]))
                time.sleep(max(0, args.poll_seconds - (time.monotonic() - start)))
    except KeyboardInterrupt:
        return 0
    except (ValueError, sqlite3.Error) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")
    finally:
        if database:
            database.close()


if __name__ == "__main__":
    raise SystemExit(main())
