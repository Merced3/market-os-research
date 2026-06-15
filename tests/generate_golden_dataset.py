"""Generate the deterministic golden OHLCV dataset for DIST audits.

DIST = Deterministic Inverse Simulation Testing.

Purpose/Why: I need to build deterministic data to know if the metrics
outputed by the pipeline are correct. This is critical for understanding
if what I built really works. 

This script creates one synthetic 1-minute OHLCV path with an engineered
trigger candle and a hardcoded 10-bar forward outcome window.
"""

from pathlib import Path

import numpy as np
import pandas as pd


ROW_COUNT = 200
TRIGGER_ROW = 120
FORWARD_WINDOW = 10
ENTRY_CLOSE = 360.00
BASE_PRICE = 350.00
BASE_VOLUME = 100_000
START_TIMESTAMP = "2026-01-02 09:30:00"


def build_golden_ohlcv() -> pd.DataFrame:
    timestamps = pd.date_range(
        START_TIMESTAMP,
        periods=ROW_COUNT,
        freq="min",
    )
    rows = np.arange(ROW_COUNT, dtype=float)

    close = BASE_PRICE + 0.025 * np.sin(rows / 5.0) + 0.01 * np.cos(rows / 11.0)
    open_ = close + 0.006 * np.sin(rows / 3.0)
    high = np.maximum(open_, close) + 0.045
    low = np.minimum(open_, close) - 0.045
    volume = BASE_VOLUME + ((rows.astype(int) % 7) - 3) * 250

    # Phase 2: one unmistakable anomaly after the 100-sample lookback is full.
    open_[TRIGGER_ROW] = close[TRIGGER_ROW - 1]
    close[TRIGGER_ROW] = ENTRY_CLOSE
    high[TRIGGER_ROW] = ENTRY_CLOSE + 2.00
    low[TRIGGER_ROW] = close[TRIGGER_ROW - 1] - 2.00
    volume[TRIGGER_ROW] = BASE_VOLUME * 5

    # Phase 3: rows 121-130 define exact forward MFE/MAE for row 120.
    upward_rows = np.arange(TRIGGER_ROW + 1, TRIGGER_ROW + 6)
    reversal_rows = np.arange(TRIGGER_ROW + 6, TRIGGER_ROW + 11)
    upward_closes = ENTRY_CLOSE * (1.0 + np.linspace(0.004, 0.020, 5))
    reversal_closes = ENTRY_CLOSE * np.linspace(1.015, 0.995, 5)
    engineered_closes = np.concatenate([upward_closes, reversal_closes])

    for row, engineered_close in zip(
        np.concatenate([upward_rows, reversal_rows]),
        engineered_closes,
    ):
        open_[row] = close[row - 1]
        close[row] = engineered_close
        high[row] = max(open_[row], close[row])
        low[row] = min(open_[row], close[row])
        volume[row] = BASE_VOLUME + 8_000 + (row - TRIGGER_ROW) * 500

    # Calm post-event continuation so the file remains useful past the audit.
    post_rows = np.arange(TRIGGER_ROW + FORWARD_WINDOW + 1, ROW_COUNT)
    post_offsets = np.arange(len(post_rows), dtype=float)
    post_close = ENTRY_CLOSE * 0.995 + 0.02 * np.sin(post_offsets / 4.0)
    for row, engineered_close in zip(post_rows, post_close):
        open_[row] = close[row - 1]
        close[row] = engineered_close
        high[row] = max(open_[row], close[row]) + 0.035
        low[row] = min(open_[row], close[row]) - 0.035
        volume[row] = BASE_VOLUME + 2_500 + (row % 5) * 200

    data = pd.DataFrame(
        {
            "timestamp": timestamps,
            "open": open_,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume.astype(int),
        }
    )

    _assert_engineered_window(data)
    return data


def _assert_engineered_window(data: pd.DataFrame) -> None:
    if len(data) != ROW_COUNT:
        raise AssertionError(f"Expected {ROW_COUNT} rows, got {len(data)}.")

    entry_close = data.loc[TRIGGER_ROW, "close"]
    forward_slice = data.loc[
        TRIGGER_ROW + 1 : TRIGGER_ROW + FORWARD_WINDOW,
        ["high", "low"],
    ]
    mfe = (forward_slice["high"].max() - entry_close) / entry_close
    mae = (forward_slice["low"].min() - entry_close) / entry_close

    if not np.isclose(mfe, 0.02, atol=1e-12):
        raise AssertionError(f"Engineered MFE mismatch: expected 0.02, got {mfe}.")
    if not np.isclose(mae, -0.005, atol=1e-12):
        raise AssertionError(f"Engineered MAE mismatch: expected -0.005, got {mae}.")


def main() -> None:
    output_path = Path(__file__).with_name("golden_ohlcv.csv")
    output_path.parent.mkdir(parents=True, exist_ok=True)

    data = build_golden_ohlcv()
    data.to_csv(output_path, index=False)

    print(f"Wrote {len(data)} rows to {output_path}")
    print("Engineered audit slice, rows 115-130:")
    print(data.loc[115:130].to_string(index=True))


if __name__ == "__main__":
    main()
