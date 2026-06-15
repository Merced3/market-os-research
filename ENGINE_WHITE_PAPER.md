# Research Engine Framework

**Document Status:** Draft / Transient Blueprint
**Author:** Merced Gonzales III
**Target Asset:** QQQ (Extensible to high-liquidity vectors)
**System Paradigm:** Non-Discretionary, Autonomous Feature Discretization and Pattern Discovery

## 1. Executive Summary & Philosophy

The sole objective of the Market OS Research Engine is the autonomous, 24/7 identification of **Pure Delta-Neutral Alpha** within highly liquid financial markets (initially QQQ). The engine is entirely agnostic to broad market directional trends (Beta).

This engine is strictly decoupled from live execution layers. It functions purely as a systematic microstructural information filter. It ingests raw transaction data streams, isolates passing mathematical anomalies created by institutional order execution queues, converts price physics into unitless states, and uses frequent pattern mining to discover stable, cross-lookback strategic combinations.

## 2. Evolution of the Architectural Paradigm & Core Assumptions

To preserve the systematic "Why" and defend against architectural drift, the engineering history and mutations of the system's foundational assumptions are strictly cataloged below.

### Phase 1: The Retail Blueprint (The Overfitting Trap)

**Initial Presumption:** The system would hardcode traditional technical analysis rules matching specific retail strategies (e.g., "Volume is greater than 100,000 shares on the 1-minute chart" or "Close crossed above the 13 EMA").

**The First-Principles Failure:** This approach overfits the engine to a single asset's price and liquidity profile. 100,000 shares on QQQ represents a standard liquidity pocket; on a lower-volume ticker, it represents an extreme anomaly. Hardcoding absolute metrics requires constant human maintenance as market prices scale.

### Phase 2: The Parameter Optimization Pitfall (The Chasing-Noise Defect)

- **The Next Shifting Goalpost:** To fix the absolute value problem, we attempted to build a system that calculated the "best parameters" for conventional indicators over a short sampling window (e.g., dynamically hunting to see if a 9-period, 14-period, or 21-period indicator configuration worked best over the last 100 samples).
- **The Mathematical Failure:** This was discovered to be an algorithmic form of pure curve-fitting (Data Dredging). If an engine tests enough random parameter adjustments against a short history of 100 rows, it will mathematically guarantee a "perfect" parameter setting purely by random coincidence. The optimized parameter possesses zero forward-looking predictive capability; it is merely an echo of historical noise.

**The Pivot:** Indicators must never be treated as "magic entry lines." They must be treated as **Feature Extractors** that simplify raw price physics into mathematical transforms.

**New Information:** In alignment with institutional frameworks—specifically Dr. Marcos López de Prado’s *Advances in Financial Machine Learning* and Dr. Ernest P. Chan’s *Quantitative Trading*—raw financial data must be stripped of its nominal units (dollars and share counts) and converted into statistical relationships (unitless features) before any pattern recognition takes place.

### Phase 3: Structural Decoupling (The Final Pivot)

- **The Resolution:** We shifted the core framework model completely:
  - **Old Model:** *“Find a combination of indicators matching whatever customized parameters or timeframes happen to look best in hindsight.”*
  - **New Model:** *“Find a combination of multi-timeframe structural states using fixed, asset-agnostic statistical distances.”*
- **The Intuition:** Indicators must never be treated as magic entry targets. They are **Feature Extractors** that simplify raw price physics into mathematical transforms. In alignment with institutional quantitative frameworks, data must be stripped of its nominal units (dollars and share counts) and converted into unitless statistical relationships (Z-scores) before any pattern recognition takes place.

### Phase 4: The Information-Space Transition (Active Core Baseline)

- **The Chronological Friction:** While Phase 3 successfully introduced unitless statistical features (Z-scores), calculating them over traditional time intervals (1m, 5m, 15m OHLCV bars) created severe structural distortions. Low-activity periods produced "ghost candles" filled with empty information noise, while intense transaction bursts were artificially smeared across rigid minute boundaries. Attempting to align multiple distinct timeframes inside the binary feature matrix caused irreversible look-ahead warming bias and chronological misalignment.
- **The Core Resolution:** The artificial construct of the human clock is permanently abandoned. The underlying coordinate system of the engine is shifted from Time-Space to **Information-Space (Volume or Dollar Bars)**, sampling data every time a fixed mass of $V$ shares trades.
- **The Multi-Scale Paradigm:** To maintain perfect chronological synchronization across a flat feature matrix, multi-timeframe charts are completely eliminated. Structural perspective is achieved via **Information-Scale Multi-Lookbacks**—calculating unitless rolling deviations over varying bar-windows (e.g., a short 5-bar window vs. a macro 50-bar window) utilizing a single, unified vertical timeline.
- **The Agnostic Leaderboard:** The engine remains completely blind to descriptive strategy names ("Trend" vs. "Mean Reversion"). It treats all discovered combinations as anonymous serial numbers, utilizing a continuous out-of-sample feedback loop to rank them strictly by their standard error of the mean benefit, instantly purging decaying states.

---

## 3. The Core Thesis (The Information-Space Paradigm)

The foundational thesis of the Market OS Research Engine rests on three structural market realities:

### A. The Origin of Structural Micro-Regimes

Short-term directional tendencies exist within highly liquid electronic matching engines (initially QQQ) due to the mechanics of execution. Large institutional participants do not execute multi-million-share orders instantaneously; they utilize execution algorithms to slice massive orders into thousands of micro-transactions, distributing them over hours or blocks of volume.

This creates temporary, repeating "drag" or structural bias within individual order queues. The engine functions as a mathematical toll booth, detecting the distinct microstructural footprints left behind by these algorithmic flows.

### B. Multi-Scale Information Over Time-Space

While individual technical transforms provide weak, noisy signals when evaluated through human clocks, specific combinations of unitless statistical measurements (Pairs and Triplets) drastically maximize information content when sampled uniformly by capital throughput.

By calculating rolling Z-score deviations across varying volume horizons (Information-Scale Multi-Lookbacks, such as a localized 5-bar window versus a structural 50-bar window), the engine captures the immediate velocity of order flow against its broader background memory. Because all features are derived from a single, un-fragmented volume stream, chronological alignment is perfectly preserved across the matrix without look-ahead or warming artifacts.

### C. The Reality of Fleet Return Space

Because the market is non-stationary and highly adaptive, these micro-regimes are inherently fleeting—constantly emerging as institutional blocks enter the queues, and decaying the moment execution targets are fulfilled or arb-ed out.

The system treats these environments as transient hidden states. By running an automated, continuous frequent-itemset mining loop across an out-of-sample leaderboard, the engine isolates these brief, high-probability structural anomalies, harvests the variance premium via strict Triple-Barrier brackets, and systematically purges patterns the exact moment their standard error widens.

## 4. The Discretization Strategy (The X-Axis Logic)

The machine cannot reliably read raw continuous data fields without experiencing dimensional bloating or clustering failures. We must translate continuous values into distinct digital states.

### Step 1: Extractors vs. Evaluators

The logic is cleanly split into two agnostic processes:

1) **Extractors:** Modules that calculate the raw mathematical transform over a standardized lookback window ($X = 100$ samples).
2) **Evaluators:** Modules that map the extractor's output into a binary state (1 or 0) based on statistical boundaries.

### Step 2: The Z-Score Standardization

To create unitless features, we utilize the rolling Z-score formula:

$$Z = \frac{x - \mu_{100}}{\sigma_{100}}$$

Where:

- $x$ = The current value of the raw metric (e.g., volume, price distance from an EMA).
- $\mu_{100}$ = The rolling mean calculated strictly across the lookback window dictated by `X_NUM_SAMPLES = 100`.
- $\sigma_{100}$ = The rolling standard deviation calculated strictly across the same lookback window dictated by `X_NUM_SAMPLES = 100`.

#### Critical Context & Implementation Guardrails

When translating this formula into vectorized execution blocks, we must calculate an independent, moving standard deviation ($\sigma$) matching the exact window size of the moving mean ($\mu$).

Failing to compute a rolling standard deviation will cause severe structural distortion: during hyper-volatile events (such as market opens or news catalysts), a static historical standard deviation will fail to scale, causing the generated Z-scores to explode into unrealistic, non-standardized values, breaking the matrix evaluators. Both statistical inputs MUST update continuously in memory candle-by-candle.

### Step 3: Mapping the Feature Matrix (The Bucketing Process)

To capture the entire distribution of market signals without manual tuning, every indicator is broken down into 6 separate binary columns (Nodes).

An indicator like `VOLUME` is mapped across the matrix as:

| Column Key (Feature ID) | Mathematical True Condition | Operational Interpretation |
| :--- | :---: | ---: |
| `[TF]_VOLUME_lt_neg2` | $Z \le -2.0$ | Institutional absence / extreme dry volume |
| `[TF]_VOLUME_lt_neg1` | $-2.0 < Z \le -1.0$ | Below average volume |
| `[TF]_VOLUME_baseline` | $-1.0 < Z < 1.0$ | The Normal Zone (Baseline/Average Activity) |
| `[TF]_VOLUME_gt_1` | $1.0 \le Z < 2.0$ | Above average volume accumulation |
| `[TF]_VOLUME_gt_2` | $2.0 \le Z < 3.0$ | High-intensity volume surge |
| `[TF]_VOLUME_gt_3` | $Z \ge 3.0$ | Volumetric outlier spike / capitulation |

Every timeframe (`1m`, `5m`, `15m`) runs this exact mapping for all active indicators (`VOLUME`, `EMA`, `RSI`, `ATR`, `MACD`, `VWAP`).

#### Matrix Synchronization and Timeline Anchoring

To prevent Multi-Timeframe Lookahead Bias, the matrix must explicitly anchor its index to the highest-frequency timeline (the lowest active timeframe, e.g., `1m`). Higher timeframe features (`5m`, `15m`) must be mapped onto this base index using strict historical step-synchronization (forward-filling closed bars only). The engine must never allow a lower timeframe candle to read a higher timeframe value before that higher timeframe bar has fully closed in time.

## 5. Combinatorial Complexity & Hardware Scaling

To maintain structural agility, we must ensure the engine can run within strict hardware bounds. The configuration relies on automated itemset generation via Python's `itertools` library to prevent code hardcoding.

### The Scaling Math

Let $N$ equal the total number of unique binary nodes generated by the system:
$$N = \text{Timeframes} \times \text{Indicators} \times \text{Z-Score Buckets}$$
The number of possible $K$-feature combinations to be evaluated by the optimization loop is determined by the binomial coefficient:
$$\binom{N}{K} = \frac{N!}{K!(N - K)!}$$

### Current Baseline Configuration

- **Timeframes:** 3 (1m, 5m, 15m)
- **Indicators:** 6 (VOLUME, EMA, RSI, ATR, MACD, VWAP)
- **Buckets:** 6
- **Total Features ($N$):** $3 \times 6 \times 6 = 108 \text{ columns}$

Evaluating all possible **3-feature combinations** ($K = 3$):

$$\binom{108}{3} = \frac{108 \times 107 \times 106}{3 \times 2 \times 1} = 204,156 \text{ strategies}$$

*Execution Penalty:* At 204,156 combinations, computation via vector math (NumPy/Pandas) takes approximately 2–3 seconds on a standard consumer laptop. Expanding to $K = 4$ generates 5,404,131 combinations, at which point the system crosses into a high compute/RAM-intensive profile requiring parallel processing and explicit memory optimization.

## 5.5 Out-of-Sample Walk-Forward Guardrails (Milestone 5)

To eliminate look-ahead bias, data leakage, and training-set dredging, the system enforces a strict chronological **Temporal Split** across all ingested data streams.

1. **The Temporal Split Rule:** Dataframes must never be shuffled or randomly partitioned. Given a `train_ratio` (default `0.70`), the data is partitioned sequentially by index timestamp. The first $70\%$ forms the In-Sample (IS) training stream; the remaining $30\%$ forms the Out-of-Sample (OOS) verification stream.
2. **The Discovered Alpha Manifest:** Discovered patterns that pass the rolling hurdles within the In-Sample window are serialized into an in-memory or JSON structure tracking their structural signature:
   - `serial_number`
   - `features`
   - `depth`
3. **The Pure Forward Guardrail:** During OOS evaluation, the pipeline *re-normalizes* and *re-discretizes* the out-of-sample data cleanly, but it **completely bypasses combinatorial itemset mining**. It instead performs direct key-lookups for the absolute presence of the serialized combinations in the OOS binary matrix, mapping their forward performance statistics purely out-of-sample.

## 6. The Data-Dredging Guardrails (The Y-Axis Logic)

The primary existential threat to this project is **Data Dredging (Type I Error Inflation)**. If a machine tests 204,156 combinations against a short history, it will inevitably find a combination that looks "perfect" purely due to chance.

Market OS combats this through a rigorous three-tiered filtering pipeline executing at runtime.

```monospace
                      [ 204,156 Raw Combinations ]
                                   │
                                   ▼
    Hurdle 1: In-Sample Stability ─► Must clear the Variance-Driven Filter.
                                   │
                                   ▼
    Hurdle 2: Net Edge ───────────► Realized Expectancy > Friction Penalty.
                                   │
                                   ▼
    Hurdle 3: Out-of-Sample Replay ─► Stable Forward Metrics over unseen data.
                                   │
                                   ▼
                      [ Valid Serial Numbers Only ]
```

### 6.1 Hurdle 1: The Variance-Driven Adaptive Filter

Instead of checking if a strategy triggers a fixed, arbitrary number of times (e.g., $N \ge 30$), the In-Sample discovery gate adapts dynamically to market variance. The engine tracks the **Standard Error of the Mean Benefit ($SE$)** of each pattern's historical forward returns through time to determine when a sample size is statistically sufficient:

$$SE = \frac{\sigma}{\sqrt{N}}$$

Where:

- $\sigma$ = The standard deviation of the pattern's triggered historical forward returns (trade-to-trade chaos).
- $N$ = The dynamic, real-time trigger count of that specific pattern serial number.

#### Boundary Conditions & Stopping Parameters

1. **The Minimum Sample Floor (`HARD_MIN_TRIGGER_FLOOR = 12`):** Below 12 triggers, the calculation of standard deviation is mathematically unstable. Enforcing a hard floor of 12 ensures that a pattern's variance can settle down before the adaptive filter opens the gate.
2. **The Signal-to-Noise Gate (`STABILITY_THRESHOLD = 0.20`):** A pattern is added to the serialized Alpha Manifest if and only if its Standard Error drops below 20% of its absolute Net Edge:
   $$SE \le 0.20 \times |\text{Net Edge}|$$
   This condition enforces a minimum **t-statistic threshold of $\ge 5.0$**, representing a confidence level of $99.99994\%$. This severe barrier systematically suppresses random statistical ghosts generated by our 204,156 combinations.
3. **The Non-Stationary Ceiling (`HARD_MAX_TRIGGER_CEILING = 200`):** If a pattern triggers over 200 times and its $SE$ still fails to stabilize, it represents a high-variance, non-stationary structural shift. The pattern is permanently discarded.

### 6.2 Hurdle 2: The Net Edge & Friction Cost Penalty

Instead of tracking simple raw percentage gains, the Y-label maps market expectancy via Maximum Favorable Excursion (MFE) and Maximum Adverse Excursion (MAE) over a fixed forward window ($Y = 10$ candles ahead). To survive, a candidate must generate a mathematical expectancy that out-scales realistic execution drag:

$$\text{Net Edge} = \text{Avg}(\text{MFE}) - \text{Avg}(|\text{MAE}|) - \text{Friction}$$

- **Friction Penalty (`FRICTION_COST = 0.0005`):** Explicitly handles bid-ask spread wide-outs, exchange fees, and execution slippage per trade.

### 6.3 Hurdle 3: Out-of-Sample Verification Replay

Patterns that clear Hurdles 1 and 2 are serialized into a static Manifest and tracked over the $30\%$ Out-of-Sample block. During this phase, the engine completely bypasses combinatorial itemset mining. It instead performs direct key-lookups for the absolute presence of the serialized combinations in the OOS binary matrix. If an edge's out-of-sample win rate or net expectancy decays rapidly during this un-mined phase, it is classified as an over-fitted statistical anomaly and systematically purged.

## 7. The Systematic Risk Checklist (Unintended Consequences)

1. **The Moving Average Lag Trap:** Because the Z-score normalizer relies on a 100-sample lookback window, a permanent, structural increase in market volume or volatility will cause the engine to misclassify data as "extreme" for the duration of the lookback window until the mean catches up.
2. **Regime Blindness:** A combination that scores highly over a 100-sample period might be a "bull market only" anomaly. The system must continuously rank and demote combinations to survive fast regime shifts.
3. **Execution Churn:** Because the engine constantly shifts its rankings, the user faces the risk of over-rotating strategies, resulting in transaction fee bleed if the live execution module attempts to chase every new serial number.

## 8. Development Roadmap

- [x] **Milestone 1:** Build the abstract configuration engine using combinatorial itertools (`config.py`).
- [x] **Milestone 2:** Develop the math normalizer module to ingest raw OHLCV updates and calculate rolling Z-scores dynamically.
- [x] **Milestone 3:** Create the in-memory binary matrix matrix builder (`matrix_builder.py`).
- [x] **Milestone 4:** Integrate the Frequent Pattern calculation loop for strategy ranking (`pattern_miner.py`).
- [x] **Milestone 5:** Implement the rolling Out-of-Sample validation guardrails and Variance-Driven Adaptive Filter (`walk_forward_validator.py`).
