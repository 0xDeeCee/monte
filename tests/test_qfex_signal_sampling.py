"""QFEX signal sampling tests on recorded live data."""
from __future__ import annotations

import csv
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from monte.signal_sampling import (
    BookSampler,
    SignalSampling,
    SignalSamplingSpec,
    TradeSampler,
)
from monte.signals import BookField, Microprice, TradeAttrImpulse
from tests.signal_sampling_fixture import assert_matches_fixture

REPO = Path(__file__).resolve().parents[1]
MARKET_DATA_ROOT = REPO / "tests" / "fixtures" / "market_data"
FIXTURES_DIR = REPO / "tests" / "fixtures"

# 60-second live 2026-12-12 recording covering 500 ms 20-level snapshots and
# 3 real-time aggressor-side trades on QFEX.AAPLUSDP.
START_NS = 1797060278870000000
END_NS = 1797060338728378278


def _sample_instrument(
    instrument: str, start_ns: int, end_ns: int, output_path: Path
) -> str:
    signals = [
        BookField(instrument, "bid", "price", 0),
        BookField(instrument, "bid", "quantity", 0),
        BookField(instrument, "ask", "quantity", 0),
        BookField(instrument, "ask", "price", 0),
        Microprice(instrument, exclude_own_orders=True),
        TradeAttrImpulse(instrument, "signed_quantity"),
        TradeAttrImpulse(instrument, "price"),
    ]
    samplers = [BookSampler(instrument), TradeSampler(instrument)]
    spec = SignalSamplingSpec(
        signals=signals,
        output_signals=signals,
        samplers=samplers,
        start_ts=start_ns,
        end_ts=end_ns,
        output_path=str(output_path),
        output_format="csv",
    )
    SignalSampling.run(
        spec,
        env={"MARKET_DATA_ROOT": str(MARKET_DATA_ROOT)},
    )
    return output_path.read_text(encoding="utf-8")


class QfexSignalSamplingTests(unittest.TestCase):

    def test_qfex_aaplusdp_signal_sampling(self) -> None:
        instrument = "QFEX.AAPLUSDP"
        with TemporaryDirectory() as tmp:
            out1 = Path(tmp) / "run1.csv"
            out2 = Path(tmp) / "run2.csv"
            csv1 = _sample_instrument(instrument, START_NS, END_NS, out1)
            csv2 = _sample_instrument(instrument, START_NS, END_NS, out2)

        # Replay must be byte-for-byte deterministic.
        self.assertEqual(csv1, csv2)

        rows = list(csv.DictReader(csv1.splitlines()))
        self.assertGreaterEqual(len(rows), 100, f"{instrument} needs >= 100 rows")

        trade_rows = 0
        for row in rows:
            bp = float(row["best_bid_price_0"])
            bq = float(row["best_bid_quantity_0"])
            aq = float(row["best_ask_quantity_0"])
            ap = float(row["best_ask_price_0"])
            self.assertGreater(bp, 0.0)
            self.assertGreater(ap, bp, f"{instrument} crossed/locked at {row['timestamp']}")
            self.assertGreater(bq, 0.0)
            self.assertGreater(aq, 0.0)
            tq = float(row["trade_signed_quantity"])
            if tq != 0.0:
                trade_rows += 1
                self.assertGreater(float(row["trade_price"]), 0.0)

        self.assertGreaterEqual(trade_rows, 3, f"{instrument} needs >= 3 trade rows")
        assert_matches_fixture(self, csv1, FIXTURES_DIR / "qfex_aaplusdp_2026-12-12.csv")


if __name__ == "__main__":
    unittest.main()
