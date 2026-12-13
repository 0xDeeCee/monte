"""Record and review quoted funding alternatives for an open paper hedge."""
from contextlib import closing
import json
import sqlite3

from .strategy import BPS, MAX_BOOK_AGE, MAX_MARKET_AGE, Candidate

EVENT_TYPE = "paper_funding_alternative"


def _market_is_fresh(market, now):
    return market is not None and 0 <= now - market.observed <= MAX_MARKET_AGE and now < market.settlement


def _estimated_close_pnl(position, current, books, now):
    long_book = books.get(current.long.key)
    short_book = books.get(current.short.key)
    if any(book is None or not 0 <= now - book.observed <= MAX_BOOK_AGE for book in (long_book, short_book)):
        return None
    qty = position.quantity
    if (qty > min(long_book.bid_size, short_book.ask_size)
            or position.long.missed_events or position.short.missed_events):
        return None
    long_price, short_price = long_book.bid, short_book.ask
    funding = position.long.funding_total + position.short.funding_total
    basis_pnl = qty * (long_price - position.long.entry_price + position.short.entry_price - short_price)
    exit_fees = qty * (long_price * current.long.taker_bps + short_price * current.short.taker_bps) / BPS
    return funding + basis_pnl - position.entry_fees - exit_fees


def funding_alternative(position, markets, books, pairs, now):
    long, short = markets.get(position.long.key), markets.get(position.short.key)
    if not (_market_is_fresh(long, now) and _market_is_fresh(short, now)):
        return None
    current = Candidate(long, short)
    for pair in pairs:
        if pair.spread_bps <= current.spread_bps:
            break
        if (pair.long.key, pair.short.key) == (long.key, short.key):
            continue
        if not (_market_is_fresh(pair.long, now) and _market_is_fresh(pair.short, now)):
            continue
        return {
            "type": EVENT_TYPE,
            "held_asset": position.asset,
            "held_long": long.venue,
            "held_short": short.venue,
            "held_bps_per_hour": current.spread_bps,
            "alternative_asset": pair.long.asset,
            "alternative_long": pair.long.venue,
            "alternative_short": pair.short.venue,
            "alternative_bps_per_hour": pair.spread_bps,
            "advantage_bps_per_hour": pair.spread_bps - current.spread_bps,
            "held_close_pnl_usd": _estimated_close_pnl(position, current, books, now),
        }
    return None


def read_observations(path, *, limit=-1):
    uri = path.resolve().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True)) as database:
        rows = database.execute(
            "SELECT timestamp, data FROM events WHERE json_extract(data, '$.type') = ? ORDER BY id DESC LIMIT ?",
            (EVENT_TYPE, limit),
        )
        for timestamp, data in rows:
            yield {"observed_at": timestamp, **json.loads(data)}
