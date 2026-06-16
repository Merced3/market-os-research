# Market OS Research Engine (Information-Space Core)

An autonomous, non-discretionary microstructural data filter designed to isolate transient statistical anomalies within highly liquid financial markets (initially QQQ) and rank them on an unbiased, variance-adjusted leaderboard.

## The Plain English Overview (No Math Required)

The core objective of this system is simple: **discover what combinations of market conditions have a temporary statistical edge, rank them on an out-of-sample leaderboard, and systematically purge them the exact moment they decay.**

Most mathematical trading frameworks fail because they get hardcoded to human calendar clocks (e.g., 1-minute or 5-minute bars). This creates severe structural distortions: high-activity institutional volume gets smeared across rigid time boundaries, while low-activity periods create empty data noise.

This engine permanently abandons the human clock. It plugs directly into a raw transaction stream, counting every single trade executing on the matching engine. It aggregates transactions into a single, continuous timeline only when a precise mass of capital throughput (Volume or Dollar bar threshold) passes through the tape. This transforms chronological time into **Information-Space**.

The engine translates this volume-balanced stream into a matrix of simple binary states (True/False switches). It evaluates millions of unique combinatorial pairs and triplets of these features across multi-scale volume lookback horizons to isolate brief structural habits. The strategies are treated strictly as anonymous **Serial Numbers**, stripping away all human emotion or narrative.

### The Adaptive Capital Allocation Loop

Because the engine continuously re-evaluates and re-orders the out-of-sample leaderboard based on standard error deviations, it forms an automated structural feedback loop:

- When an institutional order execution concludes and the resulting queue imbalance decays, the corresponding pattern serial number falls down the leaderboard.
- When new structural constraints emerge in the matching engine, fresh pattern combinations rise to the top.

This continuous rotation provides the data layer required to dynamically scale capital out of fading micro-regimes and into emerging structural anomalies.

**CRITICAL SYSTEM BOUNDARY WARNING:** This engine is strictly an information filter and feature discovery platform. It is decoupled from all live execution layers, order routing, portfolio optimization, or capital management scripts. It evaluates statistical variance; it does not execute trades.

---

## Technical Architecture & Blueprint

This codebase isolates operational code from mathematical and theoretical definitions:

- **Theoretical Integrity:** For exact statistical formulas, boundary allocations, and guardrails protecting against data dredging, refer to **`ENGINE_WHITE_PAPER.md`**.
- **Combinatorial Schema:** For the active boolean feature arrays and state discretization layouts, see **`config.py`**.
- **Data Flow Pipeline:** `raw trade stream` $\rightarrow$ `volume-bar aggregator` $\rightarrow$ `rolling Z-score transform` $\rightarrow$ `binary matrix builder` $\rightarrow$ `frequent itemset miner` $\rightarrow$ `walk-forward validation leaderboard`.

---

## Active Development State & Sprint Tracker

*The system is currently operating in an isolated branch (`feature/information-space-bars`) migrating the core pipeline from time-series primitives to an asynchronous Information-Space ingestion engine.*

### Verified Core Architecture (Historical Baseline Preserved on `main`)

- [x] **Milestone 1:** Abstract Combinatorial Configuration Engine (`config.py`)
- [x] **Milestone 2:** Dynamic Data Normalizer & Rolling Z-Score Module
- [x] **Milestone 3:** In-Memory Binary Matrix Builder (`matrix_builder.py`)
- [x] **Milestone 4:** Frequent Itemset Calculation Loop & Leaderboard Ranking (`pattern_miner.py`)
- [x] **Milestone 5:** Forward-Testing Walk-Forward Verification & Variance-Driven Statistical Guardrails (`walk_forward_validator.py`)

### Active Sprint (Information-Space Migration)

- [ ] **Task 1:** Deprecate time-indexed ingestion (`golden_ohlcv.csv`) and build an asynchronous trade-by-trade transaction aggregator.
- [ ] **Task 2:** Refactor the rolling Z-score feature extractors to calculate metrics across multi-scale lookback steps (e.g., 5-bar vs. 50-bar windows) on a single unified vertical timeline.
- [ ] **Task 3:** Update the Triple-Barrier labeling method within the validation loop to utilize volume-bar intervals rather than chronological time horizons.
