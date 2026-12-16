"""Fetch and validate funding settlements for paper entry decisions."""
from collections import Counter
from concurrent.futures import as_completed
from dataclasses import dataclass
from decimal import Decimal
from http.client import HTTPException

from .markets import HOUR, HYPERLIQUID, LIGHTER, RISEX, decimal, request_json

REQUESTS_PER_VENUE_PER_SCAN = 16
RETRY_SECONDS = 180


@dataclass(frozen=True, order=True)
class FundingSettlement:
    start: int
    end: int
    rate: Decimal
    usd_per_unit: Decimal | None = None


def funding_settlements(venue, market_id, start, end, request=request_json):
    if venue == "hyperliquid":
        rows = request(HYPERLIQUID, body={
            "type": "fundingHistory", "coin": market_id,
            "startTime": start * 1000, "endTime": (end + 60) * 1000,
        })
        for row in rows:
            observed = int(row["time"]) // 1000
            settled_at = ((observed + HOUR // 2) // HOUR) * HOUR
            if row["coin"] != market_id or abs(observed - settled_at) > 60:
                raise ValueError("unexpected Hyperliquid funding settlement")
            yield FundingSettlement(settled_at - HOUR, settled_at, decimal(row["fundingRate"]))
    elif venue == "lighter":
        rows = request(f"{LIGHTER}/fundings", query={
            "market_id": market_id, "resolution": "1h",
            "start_timestamp": start, "end_timestamp": end + 1, "count_back": 0,
        })["fundings"]
        for row in rows:
            settled_at = int(row["timestamp"])
            direction = row["direction"]
            if direction not in ("long", "short"):
                raise ValueError("unexpected Lighter funding direction")
            # Lighter history returns an unsigned percent per hour and the payer.
            sign = 1 if direction == "long" else -1
            rate = abs(decimal(row["rate"])) * sign / 100
            value = abs(decimal(row["value"])) * sign
            yield FundingSettlement(settled_at - HOUR, settled_at, rate, value)
    elif venue == "risex":
        payload = request(f"{RISEX}/markets/id/{market_id}/funding-rate-history", query={
            "start_time": (start - HOUR) * 10**9, "end_time": (end + 1) * 10**9, "limit": 1000,
        })["data"]
        if str(payload["market_id"]) != market_id:
            raise ValueError("unexpected RISEx market ID")
        for row in payload["records"]:
            rate = decimal(row["funding_rate"])
            yield FundingSettlement(
                int(row["start_time"]) // 10**9, int(row["end_time"]) // 10**9,
                rate, rate * decimal(row["index_price"]),
            )
    else:
        raise ValueError(f"unsupported history venue {venue}")


def average_settled_rate(market, start, end, request=request_json):
    """Return the signed hourly rate only when every part of the window is covered."""
    periods = sorted(set(funding_settlements(*market.key, start, end, request)))
    cursor = start
    total = 0
    for period in periods:
        begins, ends, rate = period.start, period.end, period.rate
        if ends <= start or begins >= end:
            continue
        duration = ends - begins
        begins = max(begins, start)
        if begins != cursor or not 0 < ends - begins <= duration or ends > end:
            raise ValueError("incomplete or overlapping funding settlements")
        total += rate * (ends - begins) / duration
        cursor = ends
    if cursor != end:
        raise ValueError("incomplete funding settlement window")
    return total * HOUR / (end - start)


class SettledEntryHistory:
    """Cache one completed window while fetching a limited batch each scan."""

    def __init__(self):
        self.bounds = None
        self.rates = {}
        self.errors = {}
        self.retry_at = {}

    def update(self, executor, ranked, now, hours):
        end = int(now) // HOUR * HOUR
        bounds = (end - hours * HOUR, end)
        if bounds != self.bounds:
            self.bounds = bounds
            self.rates.clear()
            self.errors.clear()
            self.retry_at.clear()
        markets = {market.key: market for _, _, instruments in ranked for market in instruments}
        counts = Counter()
        pending = {}
        for key, market in markets.items():
            if key in self.rates or now < self.retry_at.get(key, 0) or counts[market.venue] >= REQUESTS_PER_VENUE_PER_SCAN:
                continue
            counts[market.venue] += 1
            pending[executor.submit(average_settled_rate, market, *bounds)] = key
        for future in as_completed(pending):
            key = pending[future]
            try:
                self.rates[key] = future.result()
                self.errors.pop(key, None)
                self.retry_at.pop(key, None)
            except (OSError, HTTPException, ValueError, KeyError, TypeError, ArithmeticError) as error:
                self.errors[key] = str(error)
                self.retry_at[key] = now + RETRY_SECONDS
        remaining = markets.keys() - self.rates.keys() - self.errors.keys()
        status = {
            "source": "settlements", "window_end": end, "remaining_markets": len(remaining),
            "markets_with_history": len(markets.keys() & self.rates.keys()),
            "history_errors": {":".join(key): self.errors[key] for key in markets.keys() & self.errors.keys()},
        }
        return self.rates if not remaining else {}, status
