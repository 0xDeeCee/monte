"""Rolling entry rates from timestamped, normalized funding quotes."""
from decimal import Decimal
import json

from .markets import HOUR
from .strategy import MAX_MARKET_AGE

MAX_SAMPLE_GAP = 180


def record_entry_sample(database, ranked, now, window_hours):
    database.execute(
        "CREATE TABLE IF NOT EXISTS entry_funding_samples (observed REAL PRIMARY KEY, rates TEXT NOT NULL)"
    )
    cutoff = now - window_hours * HOUR
    database.execute("DELETE FROM entry_funding_samples WHERE observed < ?", (cutoff - MAX_SAMPLE_GAP,))
    rates = [
        (market.venue, market.market_id, str(market.hourly_rate))
        for _, _, instruments in ranked for market in instruments
        if 0 <= now - market.observed <= MAX_MARKET_AGE and now < market.settlement
    ]
    database.execute("INSERT OR REPLACE INTO entry_funding_samples VALUES (?, ?)", (now, json.dumps(rates)))
    return cutoff


def average_entry_rates(database, cutoff, now):
    """Time-weight each market's rates across the window, rejecting incomplete coverage."""
    start = database.execute(
        "SELECT max(observed) FROM entry_funding_samples WHERE observed <= ?", (cutoff,)
    ).fetchone()[0]
    if start is None:
        return {}
    rows = database.execute(
        "SELECT observed, rates FROM entry_funding_samples WHERE observed BETWEEN ? AND ? ORDER BY observed",
        (start, now),
    )
    history = {}
    for observed, payload in rows:
        for venue, market_id, rate in json.loads(payload):
            key = (venue, market_id)
            if observed <= cutoff:
                history[key] = (observed, Decimal(rate), Decimal(0))
            elif key in history:
                previous_time, previous_rate, total = history[key]
                if observed - previous_time > MAX_SAMPLE_GAP:
                    del history[key]
                    continue
                seconds = Decimal(str(observed - max(previous_time, cutoff)))
                history[key] = (observed, Decimal(rate), total + previous_rate * seconds)
    duration = Decimal(str(now - cutoff))
    return {key: total / duration for key, (observed, _, total) in history.items() if observed == now}
