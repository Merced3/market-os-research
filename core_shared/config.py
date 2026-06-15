"""Configuration for systematic research engine features.

These constants describe the current Market OS feature grid:
timeframe x indicator x rolling Z-score bucket.
"""

import itertools


# Rolling evaluation window size.
X_NUM_SAMPLES = 100

# Forward label horizon used by research validation.
Y_FORWARD_WINDOW = 10

# Realistic execution drag used by the research simulator.
FRICTION_COST = 0.0005

# Active timeframes.
TIMEFRAMES = ["1m", "5m", "15m"]

# Active extractor targets.
INDICATORS = ["VOLUME", "EMA", "RSI", "ATR", "MACD", "VWAP"]

# White paper Z-score buckets.
Z_SCORE_BUCKETS = [
    "lt_neg2",
    "lt_neg1",
    "baseline",
    "gt_1",
    "gt_2",
    "gt_3",
]

FEATURE_MANIFEST = {}

for timeframe, indicator, bucket in itertools.product(
    TIMEFRAMES,
    INDICATORS,
    Z_SCORE_BUCKETS,
):
    feature_id = f"{timeframe}_{indicator}_{bucket}"
    FEATURE_MANIFEST[feature_id] = {
        "timeframe": timeframe,
        "indicator": indicator,
        "bucket": bucket,
        "description": f"{timeframe} {indicator} {bucket}",
    }

MATRIX_COLUMNS = list(FEATURE_MANIFEST.keys())
