import unittest

import numpy as np

from evaluation_metrics import calculate_price_metrics
from evaluation_metrics import calculate_return_metrics


class EvaluationMetricsTests(unittest.TestCase):
    def test_baseline_uses_current_close_and_same_valid_rows(self):
        current_close = np.array([100.0, 200.0, 300.0, np.nan])
        actual_next_close = np.array([102.0, 198.0, 303.0, 400.0])
        model_prediction = np.array([101.0, 201.0, 302.0, 399.0])

        result = calculate_price_metrics(actual_next_close, model_prediction, current_close)

        self.assertEqual(result["sample_size"], 3)
        self.assertAlmostEqual(result["baseline"]["mae"], (2 + 2 + 3) / 3)
        self.assertAlmostEqual(result["model"]["mae"], (1 + 3 + 1) / 3)
        self.assertGreaterEqual(result["baseline"]["rmse"], 0)
        self.assertGreaterEqual(result["model"]["rmse"], 0)

    def test_constant_actual_has_finite_r2(self):
        result = calculate_price_metrics([10.0, 10.0], [10.0, 11.0], [10.0, 10.0])
        self.assertTrue(np.isfinite(result["model"]["r2"]))
        self.assertEqual(result["baseline"]["r2"], 1.0)

    def test_constant_mean_return_prediction_has_zero_r2(self):
        result = calculate_return_metrics([-0.02, 0.01, 0.02], [1 / 300, 1 / 300, 1 / 300])
        self.assertAlmostEqual(result["r2"], 0.0, places=12)


if __name__ == "__main__":
    unittest.main()
