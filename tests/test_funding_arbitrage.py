from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from dataclasses import asdict, replace
from decimal import Decimal as D
from http.client import IncompleteRead
from io import StringIO
import json
from tempfile import TemporaryDirectory
from pathlib import Path
import unittest
from unittest.mock import patch

from monte.funding_arbitrage.__main__ import encode, init_state, main, restore_funding_history, tick
from monte.funding_arbitrage.entry_history import record_entry_sample
from monte.funding_arbitrage.funding_ledger import apply_leg_settlements, fetch_leg_settlements
from monte.funding_arbitrage.markets import HOUR, Book, Market, _lighter, _risex, order_book
from monte.funding_arbitrage.observations import EVENT_TYPE, read_observations
from monte.funding_arbitrage.settled_history import FundingSettlement, average_settled_rate
from monte.funding_arbitrage.strategy import PaperRisk, Position, Settings, candidates, paper_tick, rank_assets
from monte.funding_arbitrage.terminal import render_report


NOW = 1000
SETTINGS = Settings(D("1000"))


def market(venue, rate, **changes):
    initial = Market(venue, "BTC", "1", D(100), D(10_000), D(rate), 3600, 1100,
                     D("0.001"), D(0), D(0), D(0), NOW, D(100))
    return replace(initial, **changes)


def book(bid="99.99", ask="100.01", observed=NOW, size="20"):
    return Book(D(bid), D(size), D(ask), D(size), observed)


class FundingArbitrageTests(unittest.TestCase):
    def setUp(self):
        self.long = market("hyperliquid", "-0.0004")
        self.short = market("risex", "0.0006", size_step=D("0.003"), settlement=1120)
        self.markets = {m.key: m for m in (self.long, self.short)}
        self.books = {key: book() for key in self.markets}
        self.pairs = candidates(rank_assets(self.markets.values()), D("0.1"))

    def open(self, books=None, allow_entry=True, settings=SETTINGS):
        return paper_tick(None, self.markets, books if books is not None else self.books,
                          self.pairs, settings, NOW, allow_entry=allow_entry)

    def test_ranks_only_cross_listed_assets_by_combined_dollar_open_interest(self):
        rows = [market(venue, 0, asset=f"A{n}", oi_usd=D(n) * weight)
                for n in range(1, 28)
                for venue, weight in (("hyperliquid", 2), ("risex", 3))]
        rows.append(market("lighter", 0, asset="A1", oi_usd=D(1000)))
        rows.append(market("lighter", 0, asset="ONLY", oi_usd=D(1_000_000)))
        ranked = rank_assets(rows)
        self.assertEqual(len(ranked), 25)
        self.assertEqual([(asset, oi) for asset, oi, _ in ranked[:2]], [("A1", D(1005)), ("A27", D(135))])
        self.assertEqual(ranked[-1][0], "A4")

    def test_compares_hourly_funding_and_places_equal_sized_limit_orders(self):
        eight_hour = replace(self.short, rate=D("0.0008"), interval=28800)
        pair, = candidates(rank_assets([self.long, eight_hour]), D("0.1"))
        self.assertEqual(pair.spread_bps, D(5))
        position, [event] = self.open()
        self.assertEqual(position.quantity, D("9.999"))
        self.assertEqual(event["hourly_spread_bps"], D(10))
        buy, sell = event["orders"]
        self.assertEqual((buy["side"], sell["side"]), ("buy", "sell"))
        self.assertEqual((buy["price"], sell["price"]), (D("100.01"), D("99.99")))
        self.assertTrue(all(order["order_type"] == "limit" and order["time_in_force"] == "IOC"
                            and order["quantity"] == position.quantity for order in (buy, sell)))

    def test_entry_waits_for_a_complete_24h_average_and_uses_it_over_spot(self):
        settings = replace(SETTINGS, entry_funding_window_hours=24)
        now = 100 * HOUR
        long = replace(self.long, rate=D("0.0007"), observed=now, settlement=now + HOUR)
        short = replace(self.short, rate=D("-0.0008"), observed=now, settlement=now + HOUR)
        historical = [replace(long, rate=D("-0.0004")), replace(short, rate=D("0.0006"))]
        with TemporaryDirectory() as directory, ThreadPoolExecutor() as executor:
            db = init_state(Path(directory) / "paper.sqlite")
            self.addCleanup(db.close)
            with (patch("monte.funding_arbitrage.__main__.time.time", return_value=now),
                  patch("monte.funding_arbitrage.__main__.markets_for", side_effect=lambda venue:
                        [m for m in (long, short) if m.venue == venue]),
                  patch("monte.funding_arbitrage.__main__.order_book", return_value=book(observed=now))
                  as order_book_mock):
                report = tick(executor, (long.venue, short.venue), settings, db)
                self.assertEqual(report["paper_entry_funding"]["status"], "waiting_for_history")
                order_book_mock.assert_not_called()
                with db:
                    for observed in range(now - 24 * HOUR, now, 120):
                        if observed == now - HOUR:
                            continue
                        sample = [replace(m, observed=observed) for m in historical]
                        record_entry_sample(db, rank_assets(sample), observed, 24)
                report = tick(executor, (long.venue, short.venue), settings, db)
                self.assertEqual(report["paper_entry_funding"]["status"], "waiting_for_history")
                order_book_mock.assert_not_called()
                with db:
                    sample = [replace(m, observed=now - HOUR) for m in historical]
                    record_entry_sample(db, rank_assets(sample), now - HOUR, 24)
                report = tick(executor, (long.venue, short.venue), settings, db)
            event, = report["paper_events"]
            self.assertEqual(event["type"], "paper_open")
            self.assertEqual(event["entry_funding_window_hours"], 24)
            self.assertEqual(event["hourly_spread_bps"], D(10))
            self.assertEqual(event["spot_hourly_spread_bps"], D(-15))
            self.assertEqual([order["venue"] for order in event["orders"]], [long.venue, short.venue])

    def test_settled_entry_history_normalizes_exchange_rates_and_rejects_missing_hours(self):
        start = 100 * HOUR
        end = start + 24 * HOUR
        closes = list(range(start + HOUR, end + 1, HOUR))
        hyperliquid = [{"coin": "1", "time": ts * 1000 + 123, "fundingRate": "0.00002"} for ts in closes]
        risex = {"data": {"market_id": "1", "records": [
            {"start_time": (ts - HOUR) * 10**9, "end_time": ts * 10**9, "funding_rate": "0.00003",
             "index_price": "100"}
            for ts in reversed(closes)
        ]}}
        lighter_rows = [{"timestamp": ts, "rate": "0.004", "direction": "short", "value": "0.004"}
                        for ts in closes]
        for venue, data, expected in (
            ("hyperliquid", hyperliquid, D("0.00002")),
            ("risex", risex, D("0.00003")),
            ("lighter", {"fundings": lighter_rows}, D("-0.00004")),
        ):
            with self.subTest(venue=venue):
                self.assertEqual(average_settled_rate(market(venue, 0), start, end,
                                                     request=lambda *_, **__: data), expected)
        with self.assertRaisesRegex(ValueError, "incomplete"):
            average_settled_rate(market("lighter", 0), start, end,
                                 request=lambda *_, **__: {"fundings": lighter_rows[:5] + lighter_rows[6:]})

    def test_exchange_settlements_replace_estimates_and_resume_without_duplicate_credit(self):
        position, [opening] = self.open()
        leg = position.short
        settled_at = 1120
        later = settled_at + HOUR
        period = FundingSettlement(settled_at - HOUR, settled_at, D("0.0002"), D("0.02"))
        with TemporaryDirectory() as directory:
            db = init_state(Path(directory) / "paper.sqlite")
            self.addCleanup(db.close)
            leg.funding_total = D("-0.50")
            leg.funding_events = 1
            leg.recent_funding[settled_at] = D("-0.50")
            with db:
                db.execute("INSERT INTO events (timestamp, data) VALUES (?, ?)", (NOW, encode(opening)))
                db.execute("INSERT INTO events (timestamp, data) VALUES (?, ?)", (settled_at, encode({
                    "type": "paper_funding", "venue": leg.venue, "market_id": leg.market_id,
                    "settlement": settled_at, "estimated_cashflow_usd": leg.funding_total,
                })))
                reconciliation, = apply_leg_settlements(db, position, leg, 1, [period])
            self.assertEqual(reconciliation["replaced_estimates"], 1)
            self.assertEqual(leg.funding_total, position.quantity * D("0.02"))
            record = json.loads(db.execute("SELECT data FROM events WHERE id=2").fetchone()[0])
            self.assertEqual(record["funding_source"], "exchange_settlement")
            self.assertEqual(record["previous_estimated_cashflow_usd"], "-0.50")
            position = Position.from_dict(json.loads(encode(asdict(position))))
            leg = position.short
            new_period = FundingSettlement(settled_at, later, D("-0.0001"), D("-0.01"))
            with patch("monte.funding_arbitrage.funding_ledger.funding_settlements", return_value=[period, new_period]):
                periods = fetch_leg_settlements(leg, position.opened_at, later, self.short)
                event, = apply_leg_settlements(db, position, leg, 1, periods)
                self.assertEqual(event["settlement"], later)
                self.assertEqual(leg.funding_events, 2)
                self.assertEqual(leg.funding_total, position.quantity * D("0.01"))
                self.assertEqual(fetch_leg_settlements(leg, position.opened_at, later, self.short), [])

    def test_uses_twenty_bps_for_midpoints_and_adverse_limit_prices(self):
        cases = [
            (book("100.10", "100.13"), book("99.88", "99.89")),  # midpoint gap > 20 bps
            (book("99.90", "100.20"), book("99.90", "100.20")),  # same mid, poor executable basis
            (book(observed=984), book()),  # stale book
            (book(size="0.001"), book()),  # below common step
        ]
        for long_book, short_book in cases:
            with self.subTest(long_book=long_book, short_book=short_book):
                self.assertEqual(self.open({self.long.key: long_book, self.short.key: short_book}), (None, []))
        boundary = {self.long.key: book("100.09", "100.10"), self.short.key: book("99.90", "99.91")}
        self.assertIsNotNone(self.open(boundary)[0])
        self.assertEqual(self.open(allow_entry=False), (None, []))
        self.assertEqual(self.open(settings=replace(SETTINGS, expected_hold_hours=D("0.1"))), (None, []))

    def test_entry_allows_positive_carry_that_needs_more_than_one_day_to_cover_costs(self):
        long = replace(self.long, rate=D(0), taker_bps=D("4.5"))
        short = replace(self.short, rate=D("0.00007"), taker_bps=D("4.5"))
        markets = {m.key: m for m in (long, short)}
        pairs = candidates(rank_assets(markets.values()), SETTINGS.min_hourly_bps)
        self.assertEqual(
            paper_tick(None, markets, self.books, pairs, replace(SETTINGS, expected_hold_hours=D(24)), NOW,
                       allow_entry=True),
            (None, []),
        )
        position, [event] = paper_tick(None, markets, self.books, pairs, SETTINGS, NOW, allow_entry=True)
        self.assertIsNotNone(position)
        self.assertEqual(event["type"], "paper_open")

    def test_holds_when_the_spread_converges_after_only_one_settlement(self):
        position, _ = self.open()

        def update(now, long_settlement, short_settlement, short_rate):
            long = replace(self.long, rate=D(0), observed=now, settlement=long_settlement)
            short = replace(self.short, rate=D(short_rate), observed=now, settlement=short_settlement)
            return {m.key: m for m in (long, short)}, {m.key: book(observed=now) for m in (long, short)}

        markets, books = update(1101, 4700, 1120, "0")
        position, [event] = paper_tick(position, markets, books, [], SETTINGS, 1101, allow_entry=True)
        self.assertEqual(event["type"], "paper_funding")
        self.assertEqual(event["estimated_cashflow_usd"], position.quantity * D("0.04"))
        self.assertEqual(position.short.funding_events, 0)
        markets, books = update(1121, 4700, 4720, "0.001")
        position, [event] = paper_tick(position, markets, books, [], SETTINGS, 1121, allow_entry=True)
        self.assertEqual(event["venue"], "risex")
        self.assertEqual(position.short.funding_events, 1)
        markets, books = update(1122, 4700, 4720, "0")
        position, events = paper_tick(position, markets, books, [], SETTINGS, 1122, allow_entry=True)
        self.assertIsNotNone(position)
        self.assertEqual(events, [])

    def test_funding_exit_requires_a_complete_nonpositive_window_and_no_recovery(self):
        now = NOW + 25 * HOUR + 21
        latest = now - 21
        long = replace(self.long, observed=now, settlement=latest + HOUR, rate=D(0))
        short = replace(self.short, observed=now, settlement=latest + HOUR + 20, rate=D("-0.0001"))
        position, _ = self.open()
        for leg, last, cashflow in ((position.long, latest, D("-0.03")), (position.short, latest + 20, D("0.10"))):
            leg.funding_events = 24
            leg.next_settlement = 0
            leg.recent_funding = {last - hour * HOUR: cashflow for hour in range(24)}
        position = Position.from_dict(json.loads(encode(asdict(position))))

        def advance(held, short_market):
            markets = {m.key: m for m in (long, short_market)}
            books = {key: book(observed=now) for key in markets}
            return paper_tick(held, markets, books, [], SETTINGS, now, allow_entry=True)

        # $0.07 per hour on roughly $1,000 per leg is around 5% per 30 days.
        position, events = advance(position, short)
        self.assertIsNotNone(position)
        self.assertEqual(events, [])

        position.short.recent_funding = dict.fromkeys(position.short.recent_funding, D("0.01"))
        gap = min(position.short.recent_funding)
        position.short.recent_funding.pop(gap)
        position, events = advance(position, short)
        self.assertIsNotNone(position)
        self.assertEqual(events, [])

        position.short.recent_funding[gap] = D("0.01")
        position, events = advance(position, replace(short, rate=D("0.00007")))
        self.assertIsNotNone(position)
        self.assertEqual(events, [])

        position, [event] = advance(position, short)
        self.assertIsNone(position)
        self.assertEqual(event["type"], "paper_close")
        self.assertEqual(event["funding_window_usd"], D("-0.48"))
        self.assertTrue(all(order["reduce_only"] for order in event["orders"]))

    def test_leveraged_take_profit_closes_both_legs_before_funding_exit_window(self):
        settings = replace(SETTINGS, risk=PaperRisk(D(10), D(2), D(2)))
        position, _ = self.open(settings=settings)
        self.assertEqual(position.initial_margin * 10, position.entry_notional * 2)
        position.long.funding_total = D("0.15")
        position.entry_fees = D("0.20")
        books = {**self.books, self.long.key: book("100.50", "100.51")}
        closed, events = paper_tick(position, self.markets, books, [], settings, NOW, allow_entry=True)
        self.assertIsNone(closed)
        self.assertEqual([event["type"] for event in events], ["paper_exit_trigger", "paper_close"])
        event = events[-1]
        self.assertEqual(event["reason"], "take_profit")
        self.assertEqual(event["estimated_net_pnl_usd"], position.quantity * D("0.47") + D("0.15") - D("0.20"))
        self.assertGreater(event["return_on_margin_pct"], D(2))
        self.assertEqual([(o["side"], o["quantity"]) for o in event["orders"]],
                         [("sell", position.quantity), ("buy", position.quantity)])
        self.assertTrue(all(o["reduce_only"] and o["order_type"] == "limit" for o in event["orders"]))

    def test_leveraged_stop_persists_and_does_not_close_a_single_leg(self):
        settings = replace(SETTINGS, risk=PaperRisk(D(10), D(2), D(2)))
        position, _ = self.open(settings=settings)
        thin = {**self.books, self.long.key: book("99.50", "99.51", size="0.001")}
        held, [event] = paper_tick(position, self.markets, thin, [], settings, NOW, allow_entry=True)
        self.assertEqual(event["type"], "paper_exit_trigger")
        self.assertEqual(held.pending_exit, "stop_loss")
        held = Position.from_dict(json.loads(encode(asdict(held))))
        closed, [event] = paper_tick(held, self.markets, self.books, [], SETTINGS, NOW, allow_entry=False)
        self.assertIsNone(closed)
        self.assertEqual((event["type"], event["reason"]), ("paper_close", "stop_loss"))
        self.assertEqual(len(event["orders"]), 2)
        self.assertEqual(event["initial_margin_usd"], position.initial_margin)

    def test_unfillable_take_profit_does_not_turn_into_a_late_exit_at_a_loss(self):
        settings = replace(SETTINGS, risk=PaperRisk(D(10), D(2), D(2)))
        position, _ = self.open(settings=settings)
        thin = {**self.books, self.long.key: book("100.50", "100.51", size="0.001")}
        held, events = paper_tick(position, self.markets, thin, [], settings, NOW, allow_entry=True)
        self.assertIsNone(held.pending_exit)
        self.assertEqual(events, [])
        held, events = paper_tick(held, self.markets, self.books, [], settings, NOW, allow_entry=True)
        self.assertIsNotNone(held)
        self.assertEqual(events, [])

    def test_does_not_credit_a_stale_quote_after_an_outage(self):
        position, _ = self.open()
        position.long.quote_time = 800
        now = 4701
        updated = replace(self.long, observed=now, settlement=8300)
        position, [event] = paper_tick(position, {updated.key: updated}, {}, [], SETTINGS, now, allow_entry=False)
        self.assertEqual(event["type"], "funding_quote_missed")
        self.assertEqual(event["subsequent_settlements_missed"], 1)
        self.assertEqual(position.long.missed_events, 2)
        self.assertEqual(position.long.funding_events, 0)
        self.assertEqual(position.long.funding_total, 0)

    def test_sqlite_resume_keeps_one_position_and_does_not_duplicate_audit_events(self):
        with TemporaryDirectory() as directory, ThreadPoolExecutor() as executor, (
            patch("monte.funding_arbitrage.__main__.markets_for", side_effect=lambda venue: [
                m for m in self.markets.values() if m.venue == venue
            ])
        ), patch("monte.funding_arbitrage.__main__.order_book", return_value=book()), (
            patch("monte.funding_arbitrage.__main__.time.time", return_value=NOW)
        ):
            path = Path(directory) / "paper.sqlite"
            venues = ("hyperliquid", "risex")
            db = init_state(path)
            first = tick(executor, venues, SETTINGS, db)
            db.close()
            db = init_state(path)
            try:
                resumed = tick(executor, venues, SETTINGS, db)
                self.assertEqual(first["paper_position"], resumed["paper_position"])
                self.assertEqual(resumed["paper_events"], [])
                screen = render_report(resumed)
                self.assertIn("Open paper trades  |  BTC", screen)
                self.assertIn("Long   Hyperliquid", screen)
                self.assertIn("Short  RISEx", screen)
                self.assertIn("Settlements", screen)
                self.assertIn("Funding watch | No higher-funding alternative recorded this poll.", screen)
                self.assertEqual(db.execute("SELECT count(*) FROM events").fetchone()[0], 1)
            finally:
                db.close()

    def test_old_paper_position_restores_its_open_time_and_only_its_own_settlements(self):
        position, _ = self.open()
        fields = asdict(position)
        fields.pop("opened_at")
        for side in ("long", "short"):
            fields[side].pop("recent_funding")
        fields["long"]["funding_total"] = "0.04"
        position = Position.from_dict(json.loads(encode(fields)))
        self.assertIsNone(position.opened_at)

        def funding(timestamp):
            return {"type": "paper_funding", "venue": position.long.venue, "market_id": position.long.market_id,
                    "settlement": timestamp, "estimated_cashflow_usd": "0.04"}

        db = init_state(":memory:")
        try:
            db.executemany("INSERT INTO events (timestamp, data) VALUES (?, ?)", [
                (900, encode({"type": "paper_open"})),
                (951, encode(funding(950))),
                (NOW, encode({"type": "paper_open"})),
                (1101, encode(funding(1100))),
            ])
            restore_funding_history(db, position, cutoff=900)
        finally:
            db.close()

        self.assertEqual(position.opened_at, NOW)
        self.assertEqual(position.long.recent_funding, {1100: D("0.04")})
        self.assertEqual(position.long.funding_total, D("0.04"))

    def test_logs_a_higher_funding_alternative_without_switching_the_held_pair(self):
        snapshots = {"hyperliquid": [self.long], "risex": [self.short]}
        with TemporaryDirectory() as directory, ThreadPoolExecutor() as executor, (
            patch("monte.funding_arbitrage.__main__.markets_for", side_effect=snapshots.__getitem__)
        ), patch("monte.funding_arbitrage.__main__.order_book", return_value=book()), (
            patch("monte.funding_arbitrage.__main__.time.time", return_value=NOW)
        ):
            path = Path(directory) / "paper.sqlite"
            venues = ("hyperliquid", "risex")
            db = init_state(path)
            try:
                first = tick(executor, venues, SETTINGS, db)
                snapshots["hyperliquid"].append(replace(self.long, asset="ETH", market_id="2", rate=D(0)))
                snapshots["risex"].append(replace(self.short, asset="ETH", market_id="2", rate=D("0.0016")))
                second = tick(executor, venues, SETTINGS, db)
            finally:
                db.close()

            self.assertEqual(first["paper_position"], second["paper_position"])
            [event] = second["paper_events"]
            self.assertEqual(event["type"], EVENT_TYPE)
            self.assertEqual((event["held_asset"], event["alternative_asset"]), ("BTC", "ETH"))
            self.assertEqual(event["advantage_bps_per_hour"], D(6))
            self.assertEqual(event["held_close_pnl_usd"], D("-0.39996"))
            self.assertIn("Funding watch | ETH long Hyperliquid / short RISEx (+6.000 bps/h vs. held)",
                          render_report(second))

            [saved] = read_observations(path)
            self.assertEqual(saved["observed_at"], NOW)
            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["--review", "--paper", str(path)]), 0)
            self.assertIn("Recent quoted funding alternatives", output.getvalue())
            self.assertIn("ETH Hyperliquid/RISEx", output.getvalue())
            self.assertIn("-0.4000", output.getvalue())

    def test_paper_poll_saves_rejected_books_before_fallback_entry(self):
        ena_long = replace(self.long, asset="ENA", market_id="ena", rate=D("-0.001"))
        ena_short = replace(self.short, asset="ENA", market_id="ena", rate=D("0.001"))
        snapshots = {"hyperliquid": [self.long, ena_long], "risex": [self.short, ena_short]}
        books = {**self.books, ena_long.key: book("100.99", "101.01"), ena_short.key: book()}

        with ThreadPoolExecutor() as executor, (
            patch("monte.funding_arbitrage.__main__.markets_for", side_effect=snapshots.__getitem__)
        ), patch("monte.funding_arbitrage.__main__.order_book", side_effect=lambda market: books[market.key]), (
            patch("monte.funding_arbitrage.__main__.time.time", return_value=NOW)
        ):
            db = init_state(":memory:")
            try:
                report = tick(executor, ("hyperliquid", "risex"), SETTINGS, db)
                rows = [json.loads(data) for (data,) in db.execute("SELECT data FROM events ORDER BY id")]
            finally:
                db.close()

        self.assertEqual(report["paper_position"]["asset"], "BTC")
        skipped, opened = rows
        self.assertEqual((skipped["asset"], skipped["reason"]), ("ENA", "midpoint_gap"))
        self.assertEqual(skipped["long_book"]["ask"], "101.01")
        self.assertGreater(D(skipped["details"]["gap_bps"]), D(skipped["details"]["max_gap_bps"]))
        self.assertEqual(opened["type"], "paper_open")

    def test_paper_poll_logs_incomplete_feed_response_without_opening(self):
        with ThreadPoolExecutor() as executor, (
            patch("monte.funding_arbitrage.__main__.markets_for", side_effect=IncompleteRead(b""))
        ):
            db = init_state(":memory:")
            try:
                report = tick(executor, ("hyperliquid", "risex"), SETTINGS, db)
                stored = db.execute("SELECT data FROM events").fetchone()[0]
            finally:
                db.close()

        self.assertIsNone(report["paper_position"])
        event = json.loads(stored)
        self.assertEqual(event["type"], "paper_entry_scan_blocked")
        self.assertIn("IncompleteRead", event["venue_errors"]["risex"])

    def test_cli_defaults_to_terminal_table_and_preserves_json_mode(self):
        markets = {"hyperliquid": [self.long], "risex": [self.short], "lighter": []}
        with patch("monte.funding_arbitrage.__main__.markets_for", side_effect=markets.__getitem__):
            screen = StringIO()
            with redirect_stdout(screen):
                self.assertEqual(main(["--once"]), 0)
            self.assertIn("Funding in bps/hour", screen.getvalue())
            self.assertRegex(screen.getvalue(), r"1 +BTC +20,000 +-4\.000 +\+6\.000 +-")
            self.assertIn("Paper trading is off.", screen.getvalue())

            output = StringIO()
            with redirect_stdout(output):
                self.assertEqual(main(["--once", "--json"]), 0)
            asset, = json.loads(output.getvalue())["top_assets"]
            self.assertEqual(asset["asset"], "BTC")
            self.assertEqual({venue: D(rate) for venue, rate in asset["funding_bps_per_hour"].items()},
                             {"hyperliquid": D(-4), "risex": D(6)})

    def test_risex_market_and_book_wire_format(self):
        payload = {
            "cached_at": str(NOW),
            "markets": [{
                "market_id": "1", "config": {"unlocked": True, "step_size": "0.001", "min_order_size": "0.002"},
                "category": "crypto", "base_asset_symbol": "BTC/USDC", "quote_asset_symbol": "USDC",
                "mark_price": "100", "open_interest": "123", "current_funding_rate": "-0.0005",
                "funding_interval": "3600000000000", "next_funding_time": "1100000000000",
            }],
        }
        normalized, = _risex(payload, NOW)
        self.assertEqual((normalized.asset, normalized.oi_usd, normalized.hourly_rate), ("BTC", D(12300), D("-0.0005")))
        quote = order_book(normalized, request=lambda *_, **kwargs: {"data": {
            "bids": [{"price": "99.99", "quantity": "1"}],
            "asks": [{"price": "100.01", "quantity": "2"}],
        }})
        self.assertEqual((quote.bid, quote.ask_size), (D("99.99"), D(2)))

    def test_lighter_selects_its_own_funding_and_uses_hourly_units(self):
        details = {"order_book_details": [{
            "symbol": "BTC", "market_id": 1, "status": "active", "market_type": "perp", "mark_price": "100",
            "index_price": "101", "open_interest": 10, "min_base_amount": "0.001", "min_quote_amount": "10",
            "size_decimals": 3, "taker_fee": "0",
        }]}
        rates = {"funding_rates": [
            {"market_id": 1, "exchange": "lighter", "rate": "0.000096"},
            {"market_id": 1, "exchange": "hyperliquid", "rate": "0.000005"},
        ]}
        normalized, = _lighter(details, rates, NOW)
        self.assertEqual(normalized.hourly_rate, D("0.000012"))
        self.assertEqual(normalized.funding_price, D(101))


if __name__ == "__main__":
    unittest.main()
