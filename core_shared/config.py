"""Core execution constants for the Market OS research engine.

The active Information-Space pipeline keeps asset selection at the ingestion
edge. Downstream processors, transformers, matrix nodes, miners, and validators
must operate only on standardized stream payloads.
"""

# Top-level ingestion target. Downstream computation nodes must remain
# completely asset-blind.
TARGET_ASSET = "QQQ"

# Rolling evaluation window size used by statistical research guardrails.
X_NUM_SAMPLES = 100

# Forward label horizon used by research validation.
Y_FORWARD_WINDOW = 10

# Realistic execution drag used by the research simulator.
FRICTION_COST = 0.0005

# Universal Z-score discretization buckets from ENGINE_WHITE_PAPER.md Section 4.
Z_SCORE_BUCKETS = [
    "lt_neg2",
    "lt_neg1",
    "baseline",
    "gt_1",
    "gt_2",
    "gt_3",
]


__all__ = [
    "FRICTION_COST",
    "TARGET_ASSET",
    "X_NUM_SAMPLES",
    "Y_FORWARD_WINDOW",
    "Z_SCORE_BUCKETS",
]
