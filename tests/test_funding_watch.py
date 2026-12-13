from contextlib import closing
from decimal import Decimal
import sqlite3
import unittest

from monte.funding_arbitrage.watch import summarize


class FundingWatchTests(unittest.TestCase):
    def test_matches_venues_per_poll_and_keeps_one_direction_for_the_window(self):
        with closing(sqlite3.connect(":memory:")) as database:
            database.execute("CREATE TABLE watch (start REAL, end REAL, cohort TEXT)")
            database.execute("CREATE TABLE samples (slot INTEGER, rates TEXT, errors TEXT)")
            database.execute("INSERT INTO watch VALUES (1000, 1900, '{\"BTC\": [], \"ETH\": []}')")
            database.executemany("INSERT INTO samples VALUES (?, ?, ?)", [
                (0, '{"BTC":{"risex":"-2","lighter":"2"},"ETH":{"risex":"-10","lighter":"10"}}', '{}'),
                (1, '{"BTC":{"risex":"3","lighter":"0"},"ETH":{"risex":"-10"}}', '{}'),
                (2, '{"BTC":{"risex":"0","lighter":"2"}}', '{"hyperliquid":"unavailable"}'),
            ])
            report = summarize(database, now=1900)

        self.assertTrue(report["complete"])
        self.assertEqual(report["planned_samples"], 3)
        self.assertEqual(report["polls_with_feed_errors"], 1)
        eth, btc = report["pairs"]
        self.assertFalse(eth["rankable"])
        self.assertEqual(eth["samples"], 1)
        self.assertTrue(btc["rankable"])
        self.assertEqual((btc["long"], btc["short"]), ("risex", "lighter"))
        self.assertEqual(btc["average_bps_per_hour"], Decimal(1))


if __name__ == "__main__":
    unittest.main()
