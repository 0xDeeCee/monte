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
    average_rates: tuple[Decimal, Decimal] | None = None

    @property
    def spread_bps(self):
        long_rate, short_rate = self.hourly_rates
        return (short_rate - long_rate) * BPS

    @property
    def hourly_rates(self):
        return self.average_rates or (self.long.hourly_rate, self.short.hourly_rate)


def rank_assets(markets, limit=TOP_ASSETS):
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
    return sorted(rows, key=lambda row: (-row[1], row[0]))[:limit]


def candidates(ranked, min_spread_bps, average_rates=None):
    pairs = []
    for _, _, markets in ranked:
        for long, short in permutations(markets, 2):
            if average_rates is None:
                pair = Candidate(long, short)
            elif long.key in average_rates and short.key in average_rates:
                pair = Candidate(long, short, (average_rates[long.key], average_rates[short.key]))
            else:
                continue
            if pair.spread_bps > min_spread_bps:
                pairs.append(pair)
    return sorted(pairs, key=lambda pair: (-pair.spread_bps, pair.long.asset, pair.long.venue, pair.short.venue))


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
    confirmed_through: int | None = None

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


@dataclass(frozen=True)
class PaperRisk:
    leverage: Decimal = Decimal(1)
    stop_loss_pct: Decimal | None = None
    take_profit_pct: Decimal | None = None

    def exit_reason(self, return_pct):
        if self.stop_loss_pct is not None and return_pct <= -self.stop_loss_pct:
            return "stop_loss"
        if self.take_profit_pct is not None and return_pct >= self.take_profit_pct:
            return "take_profit"
        return None


@dataclass
class Position:
    asset: str
    quantity: Decimal
    long: Leg
    short: Leg
    entry_fees: Decimal
    opened_at: float | None = None
    risk: PaperRisk = PaperRisk()
    pending_exit: str | None = None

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

        risk = PaperRisk(**{key: decimal(value) if value is not None else None
                            for key, value in data.get("risk", {}).items()})
        return cls(data["asset"], decimal(data["quantity"]), leg(data["long"]), leg(data["short"]),
                   decimal(data["entry_fees"]), data.get("opened_at"), risk, data.get("pending_exit"))

    @property
    def entry_notional(self):
        return self.quantity * (self.long.entry_price + self.short.entry_price) / 2

    @property
    def initial_margin(self):
        return self.entry_notional * 2 / self.risk.leverage


@dataclass(frozen=True)
class Settings:
    notional: Decimal
    min_hourly_bps: Decimal = Decimal("0.1")
    exit_hourly_bps: Decimal = Decimal(0)
    expected_hold_hours: Decimal = Decimal(168)
    min_funding_events: int = 1
    funding_window_hours: int = 24
    risk: PaperRisk = PaperRisk()
    entry_funding_window_hours: int = 0
    top_assets: int = TOP_ASSETS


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


@dataclass(frozen=True)
class ClosingQuote:
    orders: tuple[LimitOrder, LimitOrder]
    price_pnl: Decimal
    funding: Decimal
    fees: Decimal
    full_depth: bool

    @property
    def net_pnl(self):
        return self.funding + self.price_pnl - self.fees


def paper_closing_quote(position, markets, books, now):
    long, short = markets.get(position.long.key), markets.get(position.short.key)
    if long is None or short is None:
        return None
    quotes = _fresh_books(books, long, short, now)
    if quotes is None:
        return None
    a, b = quotes
    qty = position.quantity
    sell = _limit(long, "sell", a.bid, qty, closing=True)
    buy = _limit(short, "buy", b.ask, qty, closing=True)
    price_pnl = qty * (sell.price - position.long.entry_price + position.short.entry_price - buy.price)
    funding = position.long.funding_total + position.short.funding_total
    fees = position.entry_fees + sell.fee + buy.fee
    return ClosingQuote((sell, buy), price_pnl, funding, fees, qty <= min(a.bid_size, b.ask_size))


def _hourly_carry(long, short, quantity, rates=None):
    long_rate, short_rate = rates or (long.hourly_rate, short.hourly_rate)
    return quantity * (short_rate * short.funding_price - long_rate * long.funding_price)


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


def _entry(pair, books, settings, now, *, rejections=None):
    long, short = pair.long, pair.short

    def reject(reason, **details):
        if rejections is not None:
            a, b = books.get(long.key), books.get(short.key)
            rejections.append({
                "type": "paper_entry_rejected", "asset": long.asset, "reason": reason,
                "long_venue": long.venue, "long_market_id": long.market_id,
                "short_venue": short.venue, "short_market_id": short.market_id,
                "hourly_spread_bps": pair.spread_bps, "per_leg_notional_cap_usd": settings.notional,
                "long_book": asdict(a) if a else None, "short_book": asdict(b) if b else None,
                "details": details,
            })
        return None

    market_ages = [now - market.observed for market in (long, short)]
    if any(not 0 <= age <= MAX_MARKET_AGE for age in market_ages):
        return reject("stale_market_quote", long_age_s=market_ages[0], short_age_s=market_ages[1],
                      max_age_s=MAX_MARKET_AGE)
    if min(long.settlement, short.settlement) - now <= ENTRY_BUFFER:
        return reject("funding_settlement_too_close", long_seconds_to_settlement=long.settlement - now,
                      short_seconds_to_settlement=short.settlement - now, min_buffer_s=ENTRY_BUFFER)
    quotes = _fresh_books(books, long, short, now)
    if quotes is None:
        return reject("missing_or_stale_order_book", max_book_age_s=MAX_BOOK_AGE)
    a, b = quotes
    midpoint_gap = abs(_spread_bps(a.mid, b.mid))
    if midpoint_gap > MAX_PRICE_GAP_BPS:
        return reject("midpoint_gap", gap_bps=midpoint_gap, max_gap_bps=MAX_PRICE_GAP_BPS)
    executable_gap = _spread_bps(a.ask, b.bid)
    if executable_gap > MAX_PRICE_GAP_BPS:
        return reject("adverse_entry_gap", gap_bps=executable_gap, max_gap_bps=MAX_PRICE_GAP_BPS)
    step = _common_size_step(long.size_step, short.size_step)
    size_limit = min(settings.notional / max(a.ask, b.bid), a.ask_size, b.bid_size)
    qty = (size_limit / step).to_integral_value(rounding=ROUND_FLOOR) * step
    if (qty <= 0 or qty < max(long.min_size, short.min_size)
            or qty * a.ask < long.min_value or qty * b.bid < short.min_value):
        return reject("below_minimum_order_size", quantity=qty, common_size_step=step, raw_size_limit=size_limit,
                      long_min_quantity=long.min_size, short_min_quantity=short.min_size,
                      long_min_notional_usd=long.min_value, short_min_notional_usd=short.min_value,
                      long_notional_usd=qty * a.ask, short_notional_usd=qty * b.bid)
    buy = _limit(long, "buy", a.ask, qty)
    sell = _limit(short, "sell", b.bid, qty)
    entry_fees = buy.fee + sell.fee
    exit_fees = _limit(long, "sell", a.bid, qty).fee + _limit(short, "buy", b.ask, qty).fee
    current_round_trip = qty * (a.ask - a.bid + b.ask - b.bid) + entry_fees + exit_fees
    hourly_cashflow = _hourly_carry(long, short, qty, pair.hourly_rates)
    projected_funding = hourly_cashflow * settings.expected_hold_hours
    if projected_funding <= current_round_trip:
        return reject(
            "funding_does_not_cover_costs", quantity=qty, projected_funding_usd=projected_funding,
            round_trip_cost_usd=current_round_trip, expected_hold_hours=settings.expected_hold_hours,
        )
    position = Position(
        long.asset, qty, Leg(*long.key, buy.price), Leg(*short.key, sell.price), entry_fees, opened_at=now, risk=settings.risk,
    )
    position.long.update_funding(long, now, qty, -1)
    position.short.update_funding(short, now, qty, 1)
    return position, [buy, sell]


def paper_tick(
    position, markets, books: dict[tuple[str, str], Book], pairs, settings, now, *,
    allow_entry, record_entry_rejections=False, exchange_funding_venues=(),
):
    """Advance one persisted position and return its new state and audit events."""
    if position is None:
        events = []
        if allow_entry:
            for pair in pairs:
                result = _entry(pair, books, settings, now, rejections=events if record_entry_rejections else None)
                if result is not None:
                    position, orders = result
                    event = {"type": "paper_open", "asset": position.asset,
                             "hourly_spread_bps": pair.spread_bps, "orders": [asdict(o) for o in orders],
                             "risk": asdict(position.risk), "initial_margin_usd": position.initial_margin}
                    if pair.average_rates is not None:
                        event["entry_funding_window_hours"] = settings.entry_funding_window_hours
                        event["spot_hourly_spread_bps"] = Candidate(pair.long, pair.short).spread_bps
                    events.append(event)
                    return position, events
        return None, events

    long, short = markets.get(position.long.key), markets.get(position.short.key)
    qty = position.quantity
    events = []
    if position.opened_at is None:
        position.opened_at = now
    cutoff = now - settings.funding_window_hours * HOUR
    for leg, market, sign in ((position.long, long, -1), (position.short, short, 1)):
        if leg.venue not in exchange_funding_venues:
            event = leg.update_funding(market, now, qty, sign)
            if event is not None:
                events.append(event)
        leg.recent_funding = {timestamp: amount for timestamp, amount in leg.recent_funding.items()
                              if timestamp > cutoff}
    quote = paper_closing_quote(position, markets, books, now)
    if quote is None:
        return position, events

    net_return_pct = quote.net_pnl * 100 / position.initial_margin
    if position.pending_exit is None:
        reason = position.risk.exit_reason(net_return_pct)
        if reason and (reason == "stop_loss" or quote.full_depth):
            position.pending_exit = reason
            events.append({"type": "paper_exit_trigger", "asset": position.asset,
                           "reason": position.pending_exit, "estimated_net_pnl_usd": quote.net_pnl,
                           "return_on_margin_pct": net_return_pct})
    if not quote.full_depth:
        return position, events

    funding_window = rolling_funding(position, markets, settings, now)
    if position.pending_exit is None:
        if min(position.long.funding_events, position.short.funding_events) < settings.min_funding_events:
            return position, events
        if funding_window is None:
            return position, events
        hourly_threshold = position.entry_notional * settings.exit_hourly_bps / BPS
        if (funding_window > hourly_threshold * settings.funding_window_hours
                or _hourly_carry(long, short, qty) > hourly_threshold):
            return position, events

    events.append({
        "type": "paper_close", "asset": position.asset, "orders": [asdict(order) for order in quote.orders],
        "reason": position.pending_exit or "funding_convergence",
        "estimated_funding_usd": quote.funding, "funding_window_usd": funding_window,
        "funding_window_hours": settings.funding_window_hours, "basis_pnl_usd": quote.price_pnl,
        "fees_usd": quote.fees, "estimated_net_pnl_usd": quote.net_pnl,
        "initial_margin_usd": position.initial_margin, "return_on_margin_pct": net_return_pct,
        "missed_funding_events": position.long.missed_events + position.short.missed_events,
    })
    return None, events
