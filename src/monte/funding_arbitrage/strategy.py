"""Rank funding spreads and model paired limit orders and funding settlements."""
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_FLOOR
from itertools import permutations
from math import lcm

from .markets import HOUR, Book, Market, decimal

BPS = Decimal(10_000)
TOP_ASSETS = 25
MAX_PRICE_GAP_BPS = 20
MAX_BOOK_AGE = 15
MAX_MARKET_AGE = 60
MAX_SETTLEMENT_QUOTE_AGE = 180
ENTRY_BUFFER = 15


@dataclass(frozen=True)
class Candidate:
    long: Market
    short: Market

    @property
    def spread_bps(self):
        return (self.short.hourly_rate - self.long.hourly_rate) * BPS


def rank_assets(markets):
    by_asset = defaultdict(dict)
    for market in markets:
        if not market.can_open:
            continue
        existing = by_asset[market.asset].get(market.venue)
        if existing is None or (market.oi_usd, market.market_id) > (existing.oi_usd, existing.market_id):
            by_asset[market.asset][market.venue] = market
    rows = [
        (asset, sum(market.oi_usd for market in venues.values()), tuple(venues.values()))
        for asset, venues in by_asset.items() if len(venues) >= 2
    ]
    return sorted(rows, key=lambda row: (-row[1], row[0]))[:TOP_ASSETS]


def candidates(ranked, min_spread_bps):
    return sorted(
        (pair for _, _, markets in ranked for long, short in permutations(markets, 2)
         if (pair := Candidate(long, short)).spread_bps > min_spread_bps),
        key=lambda pair: (-pair.spread_bps, pair.long.asset, pair.long.venue, pair.short.venue),
    )


@dataclass(frozen=True)
class LimitOrder:
    venue: str
    market_id: str
    side: str
    price: Decimal
    quantity: Decimal
    fee: Decimal
    order_type: str = "limit"
    time_in_force: str = "IOC"
    reduce_only: bool = False


@dataclass
class Leg:
    venue: str
    market_id: str
    entry_price: Decimal
    next_settlement: int = 0
    quote_time: float = 0
    quoted_cashflow: Decimal = Decimal(0)
    funding_events: int = 0
    funding_total: Decimal = Decimal(0)
    missed_events: int = 0
    recent_funding: dict[int, Decimal] = field(default_factory=dict)

    @property
    def key(self):
        return self.venue, self.market_id

    def update_funding(self, market, now, quantity, sign):
        event = None
        # Require venue time to roll past the modeled settlement before crediting it.
        if self.next_settlement and now >= self.next_settlement:
            timestamp = self.next_settlement
            if market is None or market.observed < timestamp or market.settlement <= timestamp:
                return event
            is_observed = 0 <= timestamp - self.quote_time <= MAX_SETTLEMENT_QUOTE_AGE
            skipped = (market.settlement - timestamp - 1) // market.interval
            self.missed_events += skipped + int(not is_observed)
            if is_observed:
                self.funding_events += 1
                self.funding_total += self.quoted_cashflow
                self.recent_funding[timestamp] = self.quoted_cashflow
            event = {
                "type": "paper_funding" if is_observed else "funding_quote_missed",
                "venue": self.venue,
                "market_id": self.market_id,
                "settlement": timestamp,
                "subsequent_settlements_missed": skipped,
                "estimated_cashflow_usd": self.quoted_cashflow if is_observed else None,
            }
            self.next_settlement = 0
        if (market is not None and 0 <= now - market.observed <= MAX_MARKET_AGE
                and self.quote_time <= market.observed < market.settlement and now < market.settlement):
            self.next_settlement = market.settlement
            self.quote_time = market.observed
            self.quoted_cashflow = quantity * market.funding_price * market.rate * sign
        return event


@dataclass
class Position:
    asset: str
    quantity: Decimal
    long: Leg
    short: Leg
    entry_fees: Decimal
    opened_at: float | None = None

    @classmethod
    def from_dict(cls, data):
        def leg(fields):
            fields = fields.copy()
            for key in ("entry_price", "quoted_cashflow", "funding_total"):
                fields[key] = decimal(fields[key])
            fields["recent_funding"] = {
                int(timestamp): decimal(amount) for timestamp, amount in fields.get("recent_funding", {}).items()
            }
            return Leg(**fields)

        return cls(data["asset"], decimal(data["quantity"]), leg(data["long"]), leg(data["short"]),
                   decimal(data["entry_fees"]), data.get("opened_at"))

    @property
    def entry_notional(self):
        return self.quantity * (self.long.entry_price + self.short.entry_price) / 2


@dataclass(frozen=True)
class Settings:
    notional: Decimal
    min_hourly_bps: Decimal = Decimal("0.1")
    exit_hourly_bps: Decimal = Decimal(0)
    expected_hold_hours: Decimal = Decimal(168)
    min_funding_events: int = 1
    funding_window_hours: int = 24


def _spread_bps(price_a, price_b):
    return (price_a - price_b) * BPS * 2 / (price_a + price_b)


def _fresh_books(books, long, short, now):
    a, b = books.get(long.key), books.get(short.key)
    if (a is not None and b is not None and 0 <= now - a.observed <= MAX_BOOK_AGE
            and 0 <= now - b.observed <= MAX_BOOK_AGE):
        return a, b
    return None


def _common_size_step(a, b):
    exponent = min(a.as_tuple().exponent, b.as_tuple().exponent)
    unit = Decimal(1).scaleb(exponent)
    return unit * lcm(int(a / unit), int(b / unit))


def _limit(market, side, price, quantity, closing=False):
    return LimitOrder(market.venue, market.market_id, side, price, quantity,
                      price * quantity * market.taker_bps / BPS, reduce_only=closing)


def _hourly_carry(long, short, quantity):
    return quantity * (short.hourly_rate * short.funding_price - long.hourly_rate * long.funding_price)


def rolling_funding(position, markets, settings, now):
    """Return net cashflow only after observing every settlement in a full window."""
    cutoff = now - settings.funding_window_hours * HOUR
    if position.opened_at is None or position.opened_at > cutoff:
        return None
    total = Decimal(0)
    for leg in (position.long, position.short):
        market = markets.get(leg.key)
        if market is None or not 0 <= now - market.observed <= MAX_MARKET_AGE:
            return None
        latest = market.settlement - market.interval
        if not 0 <= now - latest < market.interval:
            return None
        expected = range(latest, int(cutoff), -market.interval)
        if not expected or any(timestamp not in leg.recent_funding for timestamp in expected):
            return None
        total += sum(leg.recent_funding[timestamp] for timestamp in expected)
    return total


def _entry(pair, books, settings, now):
    long, short = pair.long, pair.short
    if any(not 0 <= now - market.observed <= MAX_MARKET_AGE or market.settlement - now <= ENTRY_BUFFER
           for market in (long, short)):
        return None
    quotes = _fresh_books(books, long, short, now)
    if quotes is None:
        return None
    a, b = quotes
    if abs(_spread_bps(a.mid, b.mid)) > MAX_PRICE_GAP_BPS:
        return None
    if _spread_bps(a.ask, b.bid) > MAX_PRICE_GAP_BPS:
        return None
    step = _common_size_step(long.size_step, short.size_step)
    size_limit = min(settings.notional / max(a.ask, b.bid), a.ask_size, b.bid_size)
    qty = (size_limit / step).to_integral_value(rounding=ROUND_FLOOR) * step
    if (qty <= 0 or qty < max(long.min_size, short.min_size)
            or qty * a.ask < long.min_value or qty * b.bid < short.min_value):
        return None
    buy = _limit(long, "buy", a.ask, qty)
    sell = _limit(short, "sell", b.bid, qty)
    entry_fees = buy.fee + sell.fee
    exit_fees = _limit(long, "sell", a.bid, qty).fee + _limit(short, "buy", b.ask, qty).fee
    current_round_trip = qty * (a.ask - a.bid + b.ask - b.bid) + entry_fees + exit_fees
    hourly_cashflow = _hourly_carry(long, short, qty)
    if hourly_cashflow * settings.expected_hold_hours <= current_round_trip:
        return None
    position = Position(
        long.asset, qty, Leg(*long.key, buy.price), Leg(*short.key, sell.price), entry_fees, opened_at=now,
    )
    position.long.update_funding(long, now, qty, -1)
    position.short.update_funding(short, now, qty, 1)
    return position, [buy, sell]


def paper_tick(position, markets, books: dict[tuple[str, str], Book], pairs, settings, now, *, allow_entry):
    """Advance one persisted position and return its new state and audit events."""
    if position is None:
        if allow_entry:
            for pair in pairs:
                result = _entry(pair, books, settings, now)
                if result is not None:
                    position, orders = result
                    return position, [{"type": "paper_open", "asset": position.asset,
                                       "hourly_spread_bps": pair.spread_bps, "orders": [asdict(o) for o in orders]}]
        return None, []

    long, short = markets.get(position.long.key), markets.get(position.short.key)
    qty = position.quantity
    events = []
    if position.opened_at is None:
        position.opened_at = now
    cutoff = now - settings.funding_window_hours * HOUR
    for leg, market, sign in ((position.long, long, -1), (position.short, short, 1)):
        event = leg.update_funding(market, now, qty, sign)
        if event is not None:
            events.append(event)
        leg.recent_funding = {timestamp: amount for timestamp, amount in leg.recent_funding.items()
                              if timestamp > cutoff}
    if min(position.long.funding_events, position.short.funding_events) < settings.min_funding_events:
        return position, events
    funding_window = rolling_funding(position, markets, settings, now)
    if funding_window is None:
        return position, events
    hourly_threshold = position.entry_notional * settings.exit_hourly_bps / BPS
    if (funding_window > hourly_threshold * settings.funding_window_hours
            or _hourly_carry(long, short, qty) > hourly_threshold):
        return position, events
    quotes = _fresh_books(books, long, short, now)
    if quotes is None:
        return position, events
    a, b = quotes
    if qty > min(a.bid_size, b.ask_size):
        return position, events
    sell = _limit(long, "sell", a.bid, qty, closing=True)
    buy = _limit(short, "buy", b.ask, qty, closing=True)
    basis_pnl = qty * (sell.price - position.long.entry_price + position.short.entry_price - buy.price)
    funding = position.long.funding_total + position.short.funding_total
    fees = position.entry_fees + sell.fee + buy.fee
    events.append({
        "type": "paper_close", "asset": position.asset, "orders": [asdict(sell), asdict(buy)],
        "estimated_funding_usd": funding, "funding_window_usd": funding_window,
        "funding_window_hours": settings.funding_window_hours, "basis_pnl_usd": basis_pnl,
        "fees_usd": fees, "estimated_net_pnl_usd": funding + basis_pnl - fees,
        "missed_funding_events": position.long.missed_events + position.short.missed_events,
    })
    return None, events
