import os
import unittest
from datetime import date
from unittest.mock import patch

import numpy as np
import pandas as pd

from db_config import get_database_url
from market_calendar import is_trading_day, next_trading_day
from portfolio_costs import round_trip
from pooled_model_experiment import build_panel, run_date_grouped_experiment


class PlanFeatureTests(unittest.TestCase):
    def test_dev_database_never_falls_back_to_production(self):
        with patch.dict(os.environ, {"APP_ENV": "dev", "DATABASE_URL": "postgresql://prod"}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "DATABASE_URL_DEV"):
                get_database_url()

    def test_nse_2027_holiday_and_next_trading_day(self):
        self.assertFalse(is_trading_day(date(2027, 1, 26)))
        self.assertEqual(next_trading_day(date(2027, 1, 25)), date(2027, 1, 27))
        self.assertEqual(next_trading_day(date(2027, 3, 25)), date(2027, 3, 29))

    def test_delivery_costs_are_itemized_and_net_less_than_gross(self):
        trade = round_trip(500, 100, 102)
        self.assertGreater(trade["shares"], 0)
        self.assertGreaterEqual(trade["fees"]["buy_total"], 0)
        self.assertGreaterEqual(trade["fees"]["sell_total"], 0)
        self.assertGreater(trade["gross_pnl"], trade["net_pnl"])
        self.assertLessEqual(trade["spend"], 500.001)

    def test_pooled_holdout_has_disjoint_dates(self):
        rng = np.random.default_rng(11)
        dates = pd.bdate_range("2025-01-01", periods=100)
        rows = []
        for ticker, offset in (("AAA", 0), ("BBB", 10)):
            close = 100 + offset + np.cumsum(rng.normal(0, 1, len(dates)))
            for day, price in zip(dates, close):
                rows.append({
                    "Ticker": ticker, "Date": day, "Open": price * 0.999,
                    "High": price * 1.01, "Low": price * 0.99,
                    "Close": price, "Volume": 10000,
                })
        panel = build_panel(pd.DataFrame(rows))
        metrics = run_date_grouped_experiment(panel)
        self.assertGreater(metrics["train_dates"], 0)
        self.assertGreater(metrics["test_dates"], 0)
        self.assertLess(metrics["train_end"], metrics["test_start"])
        self.assertEqual(metrics["test_rows"], metrics["test_dates"] * 2)


if __name__ == "__main__":
    unittest.main()
