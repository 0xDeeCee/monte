"""Record and review quoted funding alternatives for an open paper hedge."""
from contextlib import closing
import json
import sqlite3

from .strategy import MAX_MARKET_AGE, Candidate, paper_closing_quote

EVENT_TYPE = "paper_funding_alternative"


def _market_is_fresh(market, now):
    return market is not None and 0 <= now - market.observed <= MAX_MARKET_AGE and now < market.settlement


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
        quote = paper_closing_quote(position, markets, books, now)
        complete_funding = not (position.long.missed_events or position.short.missed_events)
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
            "held_close_pnl_usd": quote.net_pnl if quote and quote.full_depth and complete_funding else None,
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
