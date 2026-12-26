"""Shared price evaluation metrics for model and no-change forecasts."""

import numpy as np
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score


def calculate_price_metrics(actual, prediction, baseline_prediction):
    """Calculate model and baseline metrics on one identical finite row set."""
    frame = np.column_stack((actual, prediction, baseline_prediction)).astype(float)
    valid = np.isfinite(frame).all(axis=1)
    actual_values = frame[valid, 0]
    model_values = frame[valid, 1]
    baseline_values = frame[valid, 2]

    def metrics(values):
        if len(actual_values) == 0:
            return {"mae": 0.0, "rmse": 0.0, "r2": 0.0}
        return {
            "mae": float(mean_absolute_error(actual_values, values)),
            "rmse": float(np.sqrt(mean_squared_error(actual_values, values))),
            "r2": float(r2_score(actual_values, values, force_finite=True)) if len(actual_values) >= 2 else 0.0,
        }

    return {
        "model": metrics(model_values),
        "baseline": metrics(baseline_values),
        "sample_size": int(len(actual_values)),
    }


def calculate_return_metrics(actual_return, predicted_return):
    actual = np.asarray(actual_return, dtype=float)
    predicted = np.asarray(predicted_return, dtype=float)
    valid = np.isfinite(actual) & np.isfinite(predicted)
    actual = actual[valid]
    predicted = predicted[valid]
    if len(actual) == 0:
        return {"directional_accuracy": 0.0, "r2": 0.0, "sample_size": 0}
    return {
        "directional_accuracy": float(np.mean(np.sign(actual) == np.sign(predicted)) * 100),
        "r2": float(r2_score(actual, predicted, force_finite=True)) if len(actual) >= 2 else 0.0,
        "sample_size": int(len(actual)),
    }
