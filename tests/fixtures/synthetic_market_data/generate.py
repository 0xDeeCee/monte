"""Rewrite the Binance, Bybit, OKX, Coinbase, Kraken, Hyperliquid, and
Lighter segments under `tests/fixtures/market_data` with synthetic data.

Recordings from these venues may not be redistributed, so every price,
size, trade side, hash, and wallet in them is synthetic. What each segment
keeps is its skeleton: its rows' times, event types, and sequence and
update-ID chains, and its file metadata, so replay meets the same
snapshots, gaps, and resyncs it met in the recording.

The prices are consistent across venues. For each window (a risk asset over
a stretch of time; see `segments.py`):

1. A hidden fair price follows the anchor's midpoint (`anchors/`, once a
   second, from `calibrate.py`), with a Brownian bridge between seconds.
   The anchor is a recording that stays real where one shares the window,
   such as an on-chain book, so the synthetic venues agree with it.
2. Each instrument's fair price is the window's, times its basis to the
   anchor, shifted by its venue's lag behind price discovery, with a little
   noise of its own.
3. Each instrument's book (`book.py`) follows its fair price with the
   spread, depth, and sizes `params.json` measured, and its trades take
   shown size from it, on the side the fair price leans toward.

It also rewrites Kraken's raw websocket captures under `tests/fixtures/kraken`
(`kraken_messages.py`).

Run it from the repository root; it reads only `params.json`, `anchors/`,
`change_counts.json`, and the segments' skeletons, which it writes back
unchanged, so rerunning it rewrites the same bytes:

    python3 tests/fixtures/synthetic_market_data/generate.py

Then rerun the tests and review the fixture diffs.
"""

from __future__ import annotations

import csv
import hashlib
import json
import math
import random
import sys
import uuid
from pathlib import Path

import fastavro

sys.path.insert(0, str(Path(__file__).resolve().parent))

import kraken_messages  # noqa: E402
from book import Book, from_rank  # noqa: E402
from segments import MAKER_SIDE_VENUES, MARKET_DATA, SYNTHETIC, VENUE_LAG_NS, decode_counts  # noqa: E402

GRID_NS = 10_000_000
# Each instrument's own noise around the window's fair price: its standard
# deviation in half-spreads, and how fast it fades.
NOISE_HALF_SPREADS = 0.6
NOISE_SECONDS = 3.0
# How long before its trades a venue's book shows them. Hyperliquid sends a
# block's book a tenth of a millisecond before its trades, and Coinbase's
# book leads its trades by under 90 ms for 99 in 100; the rest show a trade
# after it.
BOOK_LEAD_NS = {"HYPERLIQUID": 2_000_000, "COINBASE": 90_000_000}
# On a venue whose trades lead its book, a book row this soon before a trade
# leaves the price move to that trade.
TRADE_MOVES_NS = 1_000_000_000
# Venues whose update stream covers only the depth their snapshots show,
# and venues whose snapshots show the whole book.
DEPTH_LIMITED_UPDATES = {"BYBIT", "OKX", "KRAKEN"}
FULL_BOOK_VENUES = {"COINBASE", "LIGHTER"}
# Venues whose recordings subscribe to a fixed depth, whatever any one
# snapshot shows: Kraken's recorder keeps 1000 levels a side and archives
# the removal of each level that falls below them.
SUBSCRIBED_DEPTH = {"KRAKEN": 1000}
SYNC_MARKER = b"synthetic-market"


class FairPath:
    """The window's fair price on a 10 ms grid: the anchor's midpoint
    interpolated in log space, with a Brownian bridge between its samples."""

    def __init__(self, key: str, anchor: list[tuple[int, float]]) -> None:
        rng = random.Random(f"fair:{key}")
        logs = [math.log(v) for _, v in anchor]
        moves = sorted(abs(b - a) for a, b in zip(logs, logs[1:])) or [1e-5]
        # The typical one-second move, which sizes the wiggle between seconds.
        sigma = 0.5 * math.sqrt(sum(m * m for m in moves) / len(moves))
        self.start = anchor[0][0] - 5_000_000_000
        end = anchor[-1][0] + 5_000_000_000
        knots = [(self.start, logs[0])] + list(zip((t for t, _ in anchor), logs)) + [(end, logs[-1])]
        scale = sigma * math.sqrt(GRID_NS / 1e9)
        path: list[float] = []
        for (t0, x0), (t1, x1) in zip(knots, knots[1:]):
            steps = max(1, (t1 - t0) // GRID_NS)
            walk = [0.0]
            for _ in range(steps):
                walk.append(walk[-1] + rng.gauss(0.0, scale))
            for i in range(steps):
                share = i / steps
                path.append(x0 + (x1 - x0) * share + walk[i] - share * walk[-1])
        path.append(knots[-1][1])
        self.path = path
        # The root-mean-square one-second move, in log price.
        self.sigma = 2 * sigma

    def log_at(self, ts: int) -> float:
        index = (ts - self.start) // GRID_NS
        return self.path[max(0, min(len(self.path) - 1, index))]


class InstrumentFair:
    """One instrument's fair price, in ticks."""

    def __init__(self, fair: FairPath, params: dict, anchor: str, instrument: str, seed: str) -> None:
        self.fair = fair
        self.basis = math.log(params["basis"])
        self.shift = VENUE_LAG_NS.get(anchor.split(".")[0], 0) - VENUE_LAG_NS.get(instrument.split(".")[0], 0)
        self.tick = float(params["tick"])
        spread = params["spread"] or [[1, 1]]
        typical = max(spread, key=lambda s: s[1])[0]
        self.noise_sd = 0.0 if instrument == anchor else NOISE_HALF_SPREADS * typical / 2
        self.rng = random.Random(f"noise:{seed}")
        self.noise = 0.0
        self.noise_ts: int | None = None

    def ticks(self, ts: int) -> float:
        price = math.exp(self.fair.log_at(ts + self.shift) + self.basis) / self.tick
        if self.noise_sd:
            if self.noise_ts is None:
                self.noise = self.rng.gauss(0.0, self.noise_sd)
            elif ts > self.noise_ts:
                keep = math.exp(-(ts - self.noise_ts) / 1e9 / NOISE_SECONDS)
                self.noise = self.noise * keep + self.rng.gauss(0.0, self.noise_sd * math.sqrt(1 - keep * keep))
            self.noise_ts = ts
        return price + self.noise


def payload(row: dict) -> tuple[str | None, dict]:
    value = row["payload"]
    if isinstance(value, tuple):
        return value
    return None, value


def wrap(name: str | None, body: dict):
    return (name, body) if name else body


def hex_like(rng: random.Random, template: str) -> str:
    prefix = "0x" if template.startswith("0x") else ""
    return prefix + "".join(rng.choice("0123456789abcdef") for _ in range(len(template) - len(prefix)))


class Run:
    """One instrument over one window: its segments, in order, with one book."""

    def __init__(self, key: str, instrument: str, params: dict, fair: InstrumentFair) -> None:
        self.venue = instrument.split(".")[0]
        self.params = params
        self.fair = fair
        self.rng = random.Random(f"book:{key}:{instrument}")
        self.book = Book(params, self.rng)
        self.snapshot_depth = None if self.venue in FULL_BOOK_VENUES else params["snapshot_depth"] or None
        self.snapshot_depth = SUBSCRIBED_DEPTH.get(self.venue, self.snapshot_depth)
        self.update_depth = self.snapshot_depth if self.venue in DEPTH_LIMITED_UPDATES else None
        # A recording whose book filled its subscription keeps levels below
        # it in reserve (`Book.keep_depth`).
        at_depth = self.venue in SUBSCRIBED_DEPTH and params["snapshot_depth"] >= SUBSCRIBED_DEPTH[self.venue]
        self.reserve = int(1.2 * SUBSCRIBED_DEPTH[self.venue]) if at_depth else 0
        self.last_view: tuple[dict[int, int], dict[int, int]] | None = None
        self.seeded = False
        self.book_ts = 0
        self.track_ts = 0
        self.last_touch: tuple[int, int, int, int] | None = None
        self.last_image: tuple[list, list] | None = None
        self.trades: dict[int, tuple[str, int, int]] = {}
        self.last_trade_price: int | None = None
        self.tick_direction = "ZeroPlusTick"
        self.order_size = params.get("order_size")
        # A book with a tick small against its moves jumps several ticks at a
        # time, as often as the recording's midpoint changed: a random walk
        # leaves a band of half-width h about (sigma / h)^2 times a second.
        anchor_price = math.exp(fair.fair.path[len(fair.fair.path) // 2])
        sigma_ticks = fair.fair.sigma * anchor_price / float(params["tick"])
        rate = max(0.05, params["mid_changes_per_second"])
        self.book.hysteresis = max(0.25, sigma_ticks / math.sqrt(rate) - 0.5)
        # Where the book shows a fill before its trade, the fills that left
        # the level at the touch are the ones the trade did not take whole.
        self.sweep = 0.0 if self.venue not in BOOK_LEAD_NS else 1.0 - params["touch_fraction"]

    # Fair price and book.

    @staticmethod
    def now(row: dict) -> int:
        return row.get("receivedTimestampNs") or row["timestampNs"]

    def advance(self, ts: int, churn: int, move: bool = True) -> None:
        fair = self.fair.ticks(ts)
        if not self.seeded:
            self.book.seed(fair)
            self.seeded = True
            self.track_ts = ts
        self.book.track(fair, max(0.0, (ts - self.track_ts) / 1e9), move)
        self.track_ts = ts
        self.book.churn(churn, fair)
        if self.reserve:
            self.book.keep_depth(self.reserve)

    def churn_count(self, ts: int) -> int:
        """A Poisson draw of the level changes since the last book row, at
        the recording's rate."""
        elapsed = min(2.0, max(0.0, (ts - self.book_ts) / 1e9)) if self.book_ts else 0.0
        limit, k, p = math.exp(-self.params["changes_per_second"] * elapsed), 0, self.rng.random()
        while p > limit and k < 10_000:
            k += 1
            p *= self.rng.random()
        return k

    # Trades.

    def execute(self, rows: list[tuple[int, dict]]) -> None:
        """Fill one taker order: the trade rows that share an exchange time."""
        first = rows[0][1]
        fair = self.fair.ticks(first.get("timestampNs") or self.now(first))
        book = self.book
        mid = (book.best_bid + book.best_ask) / 2
        lean = (fair - mid) / max(1.0, book.best_ask - book.best_bid)
        buy = self.rng.random() < max(0.1, min(0.9, 0.5 + 0.8 * lean))
        aggressor = "Buy" if buy else "Sell"
        reach = book.hysteresis
        ran_over = fair >= book.best_ask + reach if buy else fair <= book.best_bid - reach
        quantiles = self.params["trade_log_size_quantiles"]
        for index, _ in rows:
            wanted = book.steps_of(from_rank(quantiles, self.rng.random()))
            # An order that arrives with the fair price past the touch takes
            # every level on its way there: trades, not cancels, move the
            # price through the levels it runs over.
            touch = book.best_ask if buy else book.best_bid
            short_of_fair = touch <= fair if buy else touch >= fair
            sweep = (ran_over and short_of_fair) or self.rng.random() < self.sweep
            self.trades[index] = (aggressor, *book.take(aggressor, wanted, sweep))

    # Payloads.

    def orders(self, size: float) -> int:
        return max(1, round(size / self.order_size)) if self.order_size else 1

    def emit_levels(self, levels: list[tuple[int, int]], template: list[dict]) -> list[dict]:
        with_orders = bool(template) and "numOrders" in template[0]
        out = []
        for price, steps in levels:
            level = {"price": self.book.price(price), "size": self.book.size(steps)}
            if with_orders:
                level["numOrders"] = self.orders(level["size"])
            out.append(level)
        return out

    def snapshot(self, body: dict) -> dict:
        bids, asks = self.book.view(self.snapshot_depth)
        tries = 0
        while self.params["image"] and (bids, asks) == self.last_image and tries < 50:
            # An image venue sends a book only when it changed.
            self.book.churn(1, self.fair.ticks(self.book_ts))
            bids, asks = self.book.view(self.snapshot_depth)
            tries += 1
        self.last_image = (bids, asks)
        self.last_view = (dict(bids), dict(asks)) if self.update_depth else None
        self.book.dirty.clear()
        return {
            **body,
            "bids": self.emit_levels(bids, body.get("bids") or []),
            "asks": self.emit_levels(asks, body.get("asks") or []),
        }

    def changes(self) -> list[tuple[str, int, int]]:
        book = self.book
        if self.update_depth is None:
            found = []
            for side, price in book.dirty:
                levels = book.bids if side == "Buy" else book.asks
                found.append((side, price, levels.get(price, 0)))
            book.dirty.clear()
            return found
        bids, asks = book.view(self.update_depth)
        view = (dict(bids), dict(asks))
        old = self.last_view or ({}, {})
        found = []
        for side, new_levels, old_levels in (("Buy", view[0], old[0]), ("Sell", view[1], old[1])):
            for price in set(new_levels) | set(old_levels):
                if new_levels.get(price, 0) != old_levels.get(price, 0):
                    found.append((side, price, new_levels.get(price, 0)))
        self.last_view = view
        book.dirty.clear()
        return found

    def pending(self) -> int:
        """How many levels the next update would change in the view."""
        bids, asks = self.book.view(self.update_depth)
        old = self.last_view or ({}, {})
        return sum(
            1
            for new_levels, old_levels in ((dict(bids), old[0]), (dict(asks), old[1]))
            for price in set(new_levels) | set(old_levels)
            if new_levels.get(price, 0) != old_levels.get(price, 0)
        )

    def update(self, body: dict) -> dict:
        found = self.changes()
        tries = 0
        while not found and tries < 50:
            # Every recorded update changed something.
            self.book.churn(1, self.fair.ticks(self.book_ts))
            found = self.changes()
            tries += 1
        best = {"Buy": self.book.best_bid, "Sell": self.book.best_ask}
        found.sort(key=lambda c: (c[0] != "Buy", abs(c[1] - best[c[0]]), c[1]))
        return {
            **body,
            "changes": [
                {"side": side, "price": self.book.price(price), "size": self.book.size(steps)}
                for side, price, steps in found
            ],
        }

    def touch(self) -> tuple[int, int, int, int]:
        book = self.book
        return book.best_bid, book.bids[book.best_bid], book.best_ask, book.asks[book.best_ask]

    def bbo(self, body: dict) -> dict:
        book = self.book
        # The venue sends a top of book only when it changed.
        while self.touch() == self.last_touch:
            side = "Buy" if self.rng.random() < 0.5 else "Sell"
            levels = book.bids if side == "Buy" else book.asks
            price = book.best_bid if side == "Buy" else book.best_ask
            book.put(side, price, book.resized(0, levels[price], 0.0))
        self.last_touch = self.touch()

        def level(price: int, steps: int) -> dict:
            size = book.size(steps)
            return {"price": book.price(price), "size": size, "numOrders": self.orders(size)}

        return {
            **body,
            "bid": level(book.best_bid, book.bids[book.best_bid]),
            "ask": level(book.best_ask, book.asks[book.best_ask]),
        }

    def trade(self, index: int, body: dict) -> dict:
        aggressor, price, steps = self.trades[index]
        side = aggressor
        if self.venue in MAKER_SIDE_VENUES:
            side = "Sell" if aggressor == "Buy" else "Buy"
        out = {**body, "side": side, "price": self.book.price(price), "size": self.book.size(steps)}
        if "buyerIsMaker" in out:
            out["buyerIsMaker"] = aggressor == "Sell"
        if "isMakerAsk" in out:
            out["isMakerAsk"] = aggressor == "Buy"
        if "tickDirection" in out:
            if self.last_trade_price is not None and price != self.last_trade_price:
                self.tick_direction = "PlusTick" if price > self.last_trade_price else "MinusTick"
            elif self.last_trade_price is not None:
                rising = self.tick_direction in ("PlusTick", "ZeroPlusTick")
                self.tick_direction = "ZeroPlusTick" if rising else "ZeroMinusTick"
            out["tickDirection"] = self.tick_direction
        self.last_trade_price = price
        for key in ("hash", "txHash"):
            if isinstance(out.get(key), str):
                out[key] = hex_like(self.rng, out[key])
        if isinstance(out.get("users"), list):
            out["users"] = [hex_like(self.rng, user) for user in out["users"]]
        trade_id = out.get("tradeId")
        if isinstance(trade_id, str) and not trade_id.isdigit():
            out["tradeId"] = str(uuid.UUID(int=self.rng.getrandbits(128), version=4))
        for key in ("askAccountId", "bidAccountId", "askOrderId", "bidOrderId"):
            value = out.get(key)
            if isinstance(value, int) and not isinstance(value, bool):
                out[key] = self.rng.randrange(1, 1 << 53)
        return out

    # The run.

    def rewrite(self, rows: list[dict], counts: list[int]) -> list[dict]:
        """Rewrite `rows`, whose updates changed `counts` levels each in the
        recording."""
        lead = BOOK_LEAD_NS.get(self.venue, 0)
        recorded_counts = iter(counts)
        # Consecutive trade rows with one exchange time are one taker order.
        groups: list[list[tuple[int, dict]]] = []
        group_of: dict[int, int] = {}
        for index, row in enumerate(rows):
            if row["eventType"] != "Trade":
                continue
            previous = groups[-1] if groups else None
            if previous and previous[-1][0] == index - 1 and previous[-1][1].get("timestampNs") == row.get("timestampNs"):
                previous.append((index, row))
            else:
                groups.append([(index, row)])
            group_of[index] = len(groups) - 1
        executed: set[int] = set()
        next_group = 0
        out = []
        for index, row in enumerate(rows):
            kind = row["eventType"]
            ts = self.now(row)
            name, body = payload(row)
            if kind == "Trade":
                group = group_of[index]
                if group not in executed:
                    if not self.seeded:
                        self.advance(ts, 0)
                    self.execute(groups[group])
                    executed.add(group)
                body = self.trade(index, body)
            else:
                # An update changes as many levels as the recorded one did, so
                # bursts land where they did; other book rows churn at the
                # recording's rate.
                recorded = next(recorded_counts) if kind == "L2Update" else None
                churn = self.churn_count(ts) if recorded is None else 0
                self.book_ts = ts
                first_update = not self.seeded and kind == "L2Update"
                while next_group < len(groups) and groups[next_group][0][0] < index:
                    next_group += 1
                # Where trades lead the book, a trade due soon moves the price
                # and this venue's changes show it after.
                trade_due = (
                    not lead
                    and next_group < len(groups)
                    and self.now(groups[next_group][0][1]) - ts <= TRADE_MOVES_NS
                )
                self.advance(ts, churn, move=not trade_due)
                if first_update:
                    # A recording that starts mid-stream: the consumer knows
                    # only the levels updates touch from here on.
                    self.book.dirty.clear()
                    if self.update_depth:
                        bids, asks = self.book.view(self.update_depth)
                        self.last_view = (dict(bids), dict(asks))
                if recorded is not None and self.reserve:
                    # At its subscribed depth, most changes push a level out
                    # of the view, and the archive counts that removal too.
                    tries = 0
                    while self.pending() < recorded and tries < 4 * recorded:
                        self.book.churn(1, self.fair.ticks(ts))
                        tries += 1
                elif recorded is not None:
                    wanted = max(1 if first_update else 0, recorded - len(self.book.dirty))
                    self.book.churn(wanted, self.fair.ticks(ts))
                if lead:
                    # Show the trades about to arrive before they do.
                    probe = next_group
                    while probe < len(groups) and self.now(groups[probe][0][1]) <= ts + lead:
                        if probe not in executed:
                            self.execute(groups[probe])
                            executed.add(probe)
                        probe += 1
                if kind in ("Snapshot", "L2Book"):
                    body = self.snapshot(body)
                elif kind == "L2Update":
                    body = self.update(body)
                elif kind == "Bbo":
                    body = self.bbo(body)
            out.append({**row, "payload": wrap(name, body)})
        return out


class CaptureRun(Run):
    """A run over a raw websocket capture, which, unlike the recorder's
    archive, never names a level that only fell below the subscribed depth.
    Each update marks those removals for the capture writer to leave out."""

    def update(self, body: dict) -> dict:
        out = super().update(body)
        out["displaced"] = [
            (change["side"], change["price"])
            for change in out["changes"]
            if change["size"] == 0
            and round(change["price"] / float(self.params["tick"]))
            in (self.book.bids if change["side"] == "Buy" else self.book.asks)
        ]
        return out


def rewrite_captures(params: dict) -> None:
    captures: dict[str, list[dict]] = {}
    for key, window in sorted(params.items()):
        for instrument, measured in sorted(window["instruments"].items()):
            name = measured.get("capture")
            if name is None:
                continue
            messages = captures.setdefault(name, kraken_messages.read(name))
            fair = FairPath(key, anchor_series(key))
            instrument_fair = InstrumentFair(fair, measured, window["anchor"], instrument, f"{key}:{instrument}")
            run = CaptureRun(key, instrument, measured, instrument_fair)
            counts = decode_counts(CHANGE_COUNTS[f"kraken/{name}#{measured['symbol']}"])
            rewritten = run.rewrite(kraken_messages.rows(messages, measured["symbol"]), counts)
            kraken_messages.Writer(measured["symbol"], measured["tick"], measured["size_step"]).write(
                messages, rewritten
            )
    for name, messages in sorted(captures.items()):
        path = kraken_messages.KRAKEN / name
        path.write_text(kraken_messages.dump(messages))
        digest = hashlib.sha256(path.read_bytes()).hexdigest()[:12]
        print(f"kraken/{name}: {len(messages)} messages ({digest})")


def read(path: Path) -> tuple[dict, list[dict]]:
    with path.open("rb") as handle:
        reader = fastavro.reader(handle, return_record_name=True)
        rows = list(reader)
        header = {
            "schema": reader.writer_schema,
            "codec": reader.codec,
            "metadata": {k: v for k, v in reader.metadata.items() if not k.startswith("avro.")},
        }
    return header, rows


def write(path: Path, header: dict, rows: list[dict]) -> None:
    with path.open("wb") as handle:
        fastavro.writer(
            handle,
            fastavro.parse_schema(header["schema"]),
            rows,
            codec=header["codec"],
            metadata=header["metadata"],
            sync_marker=SYNC_MARKER,
        )


def anchor_series(key: str) -> list[tuple[int, float]]:
    with (SYNTHETIC / "anchors" / f"{key}.csv").open() as handle:
        return [(int(r["timestamp"]), float(r["midpoint"])) for r in csv.DictReader(handle)]


CHANGE_COUNTS: dict[str, str] = {}


def main() -> None:
    params = json.loads((SYNTHETIC / "params.json").read_text())
    CHANGE_COUNTS.update(json.loads((SYNTHETIC / "change_counts.json").read_text()))
    for key, window in sorted(params.items()):
        fair = FairPath(key, anchor_series(key))
        for instrument, measured in sorted(window["instruments"].items()):
            if "capture" in measured:
                continue
            instrument_fair = InstrumentFair(fair, measured, window["anchor"], instrument, f"{key}:{instrument}")
            run = Run(key, instrument, measured, instrument_fair)
            files = [(MARKET_DATA / rel, *read(MARKET_DATA / rel)) for rel in measured["segments"]]
            rows = [row for _, _, segment_rows in files for row in segment_rows]
            counts = [n for rel in measured["segments"] for n in decode_counts(CHANGE_COUNTS[rel])]
            rewritten = run.rewrite(rows, counts)
            offset = 0
            for path, header, segment_rows in files:
                write(path, header, rewritten[offset: offset + len(segment_rows)])
                offset += len(segment_rows)
            digest = hashlib.sha256(b"".join(p.read_bytes() for p, _, _ in files)).hexdigest()[:12]
            print(f"{key} {instrument}: {len(rows)} rows in {len(files)} segments ({digest})")
    rewrite_captures(params)


if __name__ == "__main__":
    main()
