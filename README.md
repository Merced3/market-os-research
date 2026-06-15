# Automated Pattern Discovery Engine

An autonomous research project designed to strip human emotion out of data evaluation, find brief market habits, and rank them on an unbiased leaderboard.

## The Plain English Overview (No Math Required)

The core objective of this project is simple: **discover what combinations of market conditions have a temporary winning streak, rank them on a leaderboard, and throw them in the trash the moment they stop working.**

Most human traders fail because they get emotionally attached to a specific strategy name or chart drawing. This engine removes human bias entirely by treating every strategy as a meaningless **Serial Number**.

Instead of looking at visual charts, the engine evaluates a continuous stream of market data and translates it into simple binary states (True/False switches). It evaluates thousands of these serial numbers over a short, rolling window (defaulting to the past 100 samples) to look for pairs or triplets of conditions that display real predictive value.

### The "Happy Accident" Capital Allocation Logic

Because the engine constantly updates and re-orders the leaderboard based on the latest data stream, it creates an automated feedback loop:

- When a specific pattern begins to lose its predictive value, its ranking decays on the leaderboard.
- When a new pattern gains predictive strength due to a shifting market environment, it rises to the top.

In practice, this means an operator can allocate less capital to fading strategies and scale capital into rising strategies dynamically, matching the market's current structural personality.

**CRITICAL RISK WARNING:** This is a systematic information filter; it is **not** a trading execution system or an automated bot. It generates structured data and ranks statistical tendencies over a specified rolling window. Any live execution, risk management, or capital allocation must be handled independently.

## Technical Architecture & Blueprint

This codebase is strictly split between operational implementation and theoretical design rules:

- For the underlying mathematical formulas, Z-score boundary allocations, and algorithmic guardrails preventing data dredging, refer to the **`ENGINE_WHITE_PAPER.md`** in the root directory.
- For the active feature layouts and sample window definitions, see **`config.py`**.

---

## How To Use

*System infrastructure is currently in the active development phase.* ### Current Milestones:

- [x] Milestone 1: Abstract Combinatorial Configuration Engine (`config.py`)
- [x] Milestone 2: Dynamic Data Normalizer & Rolling Z-Score Module
- [x] Milestone 3: In-Memory Binary Matrix Builder (`matrix_builder.py`)
- [x] Milestone 4: Frequent Itemset Calculation Loop & Leaderboard Ranking
- [x] Milestone 5: Forward-Testing Walk-Forward Verification & Adaptive Statistical Guardrails
