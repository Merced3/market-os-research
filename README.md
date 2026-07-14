# Market OS Research Engine (Information-Space Core)

An autonomous, non-discretionary microstructural data filter designed to isolate transient statistical anomalies within configured highly liquid markets and rank them on an unbiased, variance-adjusted leaderboard.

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

### Verified Core Architecture (Information-Space Migration Complete)

- [x] **Task 1: Agnostic Raw Stream Digestion (`data_stream.py`, `data_providers.py`, `data_processors.py`)**
  - **What:** Establish parallel processing pipelines that map raw trades into self-contained Information Bars.
  - **Shift:** Erase human-inputted boundary constants. Refactor logic to allow the internal data stream's rolling statistics to determine dynamic bar boundaries.
- [x] **Task 2: Rolling Z-Score Transformations (`data_transformers.py`)**
  - **What:** Construct a microstructural transformer class that consumes completed Information Bars and instantly normalizes Price Velocity, Imbalance Intensity, and Activity Density.
  - **Shift:** Erase historical lookup arrays. Leverage pure multi-scale lookback windows to output unitless statistical z-scores ($Z \in [-4.0, +4.0]$) ready for binary discretization.
- [x] **Task 3: State-Space Discretization & Binary Matrix Construction (`matrix_builder.py`)**
  - **The Thesis:** Continuous statistical market states (Z-scores) cannot be combinatorially mined. They must be transformed into a finite, deterministic binary state-space. This converts unpredictable microstructural breathing patterns into a rigid digital grid, allowing the logic engine to efficiently evaluate simultaneous, invariant structural conditions.
  - **The Shift:** Deprecate legacy time-based indicator arrays (RSI, MACD, Timeframes) and batch Pandas dataframe masking. Refactor the builder into a streaming state-machine that ingests asynchronous Z-score dictionary packets and immediately routes them through static gating buckets to construct an append-only boolean matrix.
- [x] **Task 4: Combinatorial Pattern Discovery & Frequent Itemset Mining (`pattern_miner.py`)**
  - **The Thesis:** Single variables rarely hold stable alpha. True market edge exists in high-dimensional microstructural interactions (e.g., Extreme Price Expansion happening simultaneously with Order-Flow Exhaustion). By exhaustively generating binary state combinations (Pairs & Triplets) and filtering them through strict probability thresholds (Support), the engine autonomously surfaces invariant structural rules without human hypothesis bias.
  - **The Shift:** Deprecate heuristic "if-this-then-that" trading rules. Engineer a vectorized, combinatorial miner that processes the discrete binary matrix, calculates forward Information-Space outcomes (Volume-Bar returns), and ranks surviving structural combinations on a variance-adjusted leaderboard.
- [x] **Task 5: Walk-Forward Validation & Variance Guardrails (`walk_forward_validator.py`)**
  - **The Thesis:** Patterns discovered in-sample are mathematically guaranteed to contain overfit noise. A structural combination only possesses true alpha if its statistical significance survives across completely unseen, chronologically isolated data blocks. The system must autonomously enforce a strict variance gate ($SE \le 0.20 \times |\text{Net Edge}|$) to graduate signals from the incubator or ruthlessly discard them.
  - **The Shift:** Deprecate static, chronological backtesting. Engineer a dynamic, out-of-sample walk-forward validator that splits the Information-Space matrix, tests the pattern miner's in-sample leaderboard against the unseen out-of-sample environment, and outputs the final, surviving Alpha Manifest.

## Upcoming Sprints (The Path Forward)

- [x] **Sprint A:** Advanced Y-Axis Alpha (The Adaptive Communication Layer):
  - **Objective:** Upgrade the pattern miner's "USB Port" to calculate forward edges dynamically based on market regimes.
  - **Action:** Implement the `TripleBarrierCalculator` inside `pattern_miner.py`. Use the asset's rolling volatility ($\sigma$) to create elastic Profit, Loss, and Time-Expiration bands, allowing the system to autonomously adapt its exit rules to changing market speeds.
  - **Future Note:** Could implement a trailing stop plug in for the miner.
- [x] **Sprint B:** Data Persistence & Execution Handoff
  - **Objective:** Give the Research Engine a permanent memory to bridge the gap between historical research and live execution.
  - **Action:** Engineer `database_adapter.py` using SQLite/PostgreSQL to permanently store out-of-sample Alpha Manifests, including their serial numbers, asset tags, and expiry dates.
- [ ] **Sprint C:** The Monte Carlo Stress-Tester (Fuzzing)
  - **Objective:** Prove the asynchronous pipeline is bulletproof against real-world exchange failures.
  - **Action:** Upgrade the `simulate` mode in `live_data.py` to act as a Monte Carlo data poisoner—intentionally injecting flash-crashes, missing timestamps, and liquidity vacuums to stress-test the `DynamicVolumeProcessor`.
