# Market OS Research Engine (Information-Space Core)

An autonomous microstructural research system designed to search configured liquid markets for transient statistical candidates, challenge them with adversarial validation, and emit `NO_ACTION` when evidence is insufficient.

## The Plain English Overview (No Math Required)

The core objective is simple: **continuously search, distrust every apparent winner, and report only candidates that survive pre-registered statistical and economic tests.** The current implementation is a research prototype; it has not yet demonstrated tradeable alpha.

Most mathematical trading frameworks fail because they get hardcoded to human calendar clocks (e.g., 1-minute or 5-minute bars). This creates severe structural distortions: high-activity institutional volume gets smeared across rigid time boundaries, while low-activity periods create empty data noise.

This engine permanently abandons the human clock. It plugs directly into a raw transaction stream, counting every single trade executing on the matching engine. It aggregates transactions into a single, continuous timeline only when a precise mass of capital throughput (Volume or Dollar bar threshold) passes through the tape. This transforms chronological time into **Information-Space**.

The engine translates this activity-balanced stream into a matrix of simple binary states (True/False switches). It evaluates combinatorial pairs and triplets as anonymous **Serial Numbers**, avoiding strategy narratives during measurement. Configurable multi-scale feature horizons are part of the Phase 5 validity work; the current pipeline must not be described as having proven that representation or an economic edge.

### The Candidate-Ranking Feedback Loop

The research engine periodically re-evaluates and re-orders candidate patterns. This changes research rank only; it does not allocate capital, open or close positions, or implement trailing-stop or continuous-regime exits.

- When an institutional order execution concludes and the resulting queue imbalance decays, the corresponding pattern serial number falls down the leaderboard.
- When new structural constraints emerge in the matching engine, fresh pattern combinations rise to the top.

Any future execution engine may consume only a separately validated, versioned signal contract. Capital allocation and position management remain outside this project.

### Separating The Research Engine From Execution

**CRITICAL SYSTEM BOUNDARY WARNING:** This project is strictly a research engine. Live execution, order routing, portfolio optimization, capital allocation, and position management belong in separately reviewed systems so operational concerns cannot silently change research evidence.

**This engine/project does not execute trades.**

```text
market data
    ↓
research engine
    ↓
validated signal contract
    ↓
execution engine
    ↓
orders and position management
```

---

## Technical Architecture & Blueprint

This codebase isolates operational code from mathematical and theoretical definitions:

- **Theoretical Intent:** `ENGINE_WHITE_PAPER.md` describes the research model; proposed safeguards are not implementation claims.
- **Constitutional Validation:** `RESEARCH_VALIDATION_PROTOCOL.md` defines the gates required before evidence may be called confirmatory.
- **Known Gaps:** `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md` distinguishes evidence-invalidating defects, safety work, and future hypotheses.
- **Trial Accounting:** `RESEARCH_TRIAL_LEDGER.md` records every pre-registered research attempt, including failures.
- **Active Configuration:** `core_shared/config.py` contains current execution constants; Phase 5 will separate feature, label, and validation horizons explicitly.
- **Data Flow Pipeline:** `raw trade stream` $\rightarrow$ `volume-bar aggregator` $\rightarrow$ `rolling Z-score transform` $\rightarrow$ `binary matrix builder` $\rightarrow$ `frequent itemset miner` $\rightarrow$ `walk-forward validation leaderboard`.

---

## Project Documentation & History

For a detailed view, granular audit trail of development for the system's evolution, past sprints, milestones, and active development roadmap, please refer to the [DEVELOPMENT_LOG.md](DEVELOPMENT_LOG.md).

For technical specifications, math assumptions, and research intent, see [ENGINE_WHITE_PAPER.md](ENGINE_WHITE_PAPER.md).

For the Phase 5 research constitution and open risks, see [RESEARCH_VALIDATION_PROTOCOL.md](RESEARCH_VALIDATION_PROTOCOL.md) and [KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md](KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md).
