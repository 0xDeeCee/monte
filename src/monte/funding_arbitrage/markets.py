"""Public perpetual market snapshots for the funding arbitrage tool."""
from dataclasses import dataclass
from decimal import Decimal
import json
import re
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

HOUR = 3600
HYPERLIQUID = "https://api.hyperliquid.xyz/info"
LIGHTER = "https://mainnet.zklighter.elliot.ai/api/v1"
RISEX = "https://api.rise.trade/v1"
VENUES = ("hyperliquid", "risex", "lighter")


def decimal(value):
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError("non-finite market data")
    return result


@dataclass(frozen=True)
class Market:
    venue: str
    asset: str
    market_id: str
    mark: Decimal
    oi_usd: Decimal
    rate: Decimal
    interval: int
    settlement: int
    size_step: Decimal
    min_size: Decimal
    min_value: Decimal
    taker_bps: Decimal
    observed: float
    funding_price: Decimal
    can_open: bool = True

    @property
    def key(self):
        return self.venue, self.market_id

    @property
    def hourly_rate(self):
        return self.rate * HOUR / self.interval


@dataclass(frozen=True)
class Book:
    bid: Decimal
    bid_size: Decimal
    ask: Decimal
    ask_size: Decimal
    observed: float

    @property
    def mid(self):
        return (self.bid + self.ask) / 2


def request_json(url, *, query=None, body=None):
    if query:
        url += "?" + urlencode(query)
    data = None if body is None else json.dumps(body).encode()
    headers = {"Accept": "application/json", "User-Agent": "monte-funding-arbitrage/0.1"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = Request(url, data=data, headers=headers)
    with urlopen(request, timeout=8) as response:
        payload = json.load(response, parse_float=Decimal)
    if isinstance(payload, dict) and payload.get("code") not in (None, 200, "200"):
        raise ValueError(f"exchange response code {payload['code']}")
    return payload


def next_hour(observed):
    return (int(observed) // HOUR + 1) * HOUR


def _hyperliquid(payload, observed):
    meta, contexts = payload
    for item, context in zip(meta["universe"], contexts, strict=True):
        if item.get("isDelisted") or not context.get("markPx"):
            continue
        asset = item["name"]
        mark = decimal(context["markPx"])
        yield Market(
            "hyperliquid", asset, asset, mark, mark * decimal(context["openInterest"]),
            decimal(context["funding"]), HOUR, next_hour(observed),
            Decimal(1).scaleb(-item["szDecimals"]), Decimal(0), Decimal(10),
            Decimal("4.5"), observed, decimal(context["oraclePx"]),
        )


def _lighter(details, rates, observed):
    # The REST comparison endpoint quotes eight-hour fractions. Lighter settles hourly.
    funding = {row["market_id"]: row["rate"] for row in rates["funding_rates"] if row["exchange"] == "lighter"}
    for item in details["order_book_details"]:
        market_id = item["market_id"]
        if (item["status"] != "active" or item["market_type"] != "perp" or market_id not in funding
                or not item.get("mark_price") or decimal(item.get("multiplier", 1)) != 1
                or item.get("is_frozen") or item.get("market_deployer", "lighter") != "lighter"):
            continue
        mark = decimal(item["mark_price"])
        config = item.get("market_config", {})
        yield Market(
            "lighter", item["symbol"], str(market_id), mark, mark * decimal(item["open_interest"]),
            decimal(funding[market_id]) / 8, HOUR, next_hour(observed),
            Decimal(1).scaleb(-item["size_decimals"]), decimal(item["min_base_amount"]),
            decimal(item["min_quote_amount"]), max(decimal(item["taker_fee"]) * 100, Decimal("2.8")),
            observed, decimal(item["index_price"]),
            not config.get("force_reduce_only"),
        )


def _risex(payload, observed):
    observed = min(observed, int(payload["cached_at"]))
    for item in payload["markets"]:
        config = item["config"]
        if not item.get("active", True) or not config.get("unlocked", False):
            continue
        if item.get("quote_asset_symbol") not in ("USD", "USDC"):
            continue
        rate = item.get("current_funding_rate")
        if rate in (None, "") or not item.get("mark_price") or not item.get("open_interest"):
            continue
        interval = int(item["funding_interval"]) // 10**9
        settlement = int(item["next_funding_time"]) // 10**9
        mark = decimal(item["mark_price"])
        asset, _, suffix = item["base_asset_symbol"].partition("/")
        if suffix and suffix != item["quote_asset_symbol"]:
            continue
        yield Market(
            "risex", asset, str(item["market_id"]), mark,
            mark * decimal(item["open_interest"]), decimal(rate), interval, settlement,
            decimal(config["step_size"]), decimal(config["min_order_size"]), Decimal(0),
            Decimal(3), observed, mark, not (item.get("reduce_only") or item.get("post_only")),
        )


def markets_for(venue, request=request_json):
    # Use request start time so retries or responses across an hour boundary
    # cannot make an older quote look newer than it is.
    observed = time.time()
    match venue:
        case "hyperliquid":
            markets = _hyperliquid(request(HYPERLIQUID, body={"type": "metaAndAssetCtxs"}), observed)
        case "lighter":
            details = request(f"{LIGHTER}/orderBookDetails")
            rates = request(f"{LIGHTER}/funding-rates")
            markets = _lighter(details, rates, observed)
        case "risex":
            payload = request(f"{RISEX}/markets", query={"force_refresh": "true"})
            markets = _risex(payload["data"], observed)
        case _:
            raise ValueError(f"unknown venue {venue}")

    result = [
        market for market in markets
        if re.fullmatch(r"[A-Z0-9]+", market.asset)
        and market.mark > 0 and market.funding_price > 0
        and market.oi_usd >= 0 and market.interval > 0 and market.size_step > 0
        and market.min_size >= 0 and market.min_value >= 0 and market.taker_bps >= 0
        and market.settlement > observed
    ]
    if not result:
        raise ValueError("exchange returned no eligible perpetual markets")
    return result


def order_book(market, request=request_json):
    observed = time.time()
    match market.venue:
        case "hyperliquid":
            payload = request(HYPERLIQUID, body={"type": "l2Book", "coin": market.market_id})
            bids, asks = payload["levels"]
            observed = min(observed, int(payload["time"]) / 1000)
            price, size = "px", "sz"
        case "lighter":
            payload = request(f"{LIGHTER}/orderBookOrders", query={"market_id": market.market_id, "limit": 1})
            bids, asks = payload["bids"], payload["asks"]
            price, size = "price", "remaining_base_amount"
        case "risex":
            payload = request(f"{RISEX}/orderbook", query={"market_id": market.market_id, "limit": 1})
            bids, asks = payload["data"]["bids"], payload["data"]["asks"]
            price, size = "price", "quantity"
        case _:
            raise ValueError(f"unknown venue {market.venue}")
    if not bids or not asks:
        return None
    book = Book(decimal(bids[0][price]), decimal(bids[0][size]),
                decimal(asks[0][price]), decimal(asks[0][size]), observed)
    if 0 < book.bid < book.ask and book.bid_size > 0 and book.ask_size > 0:
        return book
    return None
