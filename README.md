# Market OS Research Engine

Market OS is an exploratory research prototype for one controlled question: **does a small, pre-registered set of trade-derived QQQ market states contain reproducible short-horizon directional information after pessimistic execution costs?** The current system has not demonstrated tradeable alpha, and no output is authorized for capital allocation. The architecture may later be applied to another asset, but that asset must be registered and evaluated as a separate experiment; QQQ remains the first controlled target.

The intended operating rule is simple: continuously search, distrust every apparent winner, and produce `NO_ACTION` whenever the evidence does not clear frozen statistical and economic standards.

## What The Current Prototype Does

The pipeline consumes standardized trade messages, groups them into one sequential activity-derived bar stream, computes rolling statistical transforms, maps those values into binary states, mines supported pairs and triplets, and ranks them with a legacy exploratory evaluator.

Activity-based sampling is a **research hypothesis under audit**, not a proven replacement for clock-time sampling. The standard pipeline currently constructs `DynamicVolumeProcessor` with a one-bar lookback and a 10-share bootstrap threshold. After a 10-share first bar, the implemented `rolling_mean × 0.0005` rule produces a 0.005-share threshold and can degenerate toward one trade per bar. Deterministic diagnostics preserve this behavior so it cannot be overlooked; no replacement formula has been selected. See `RISK-P0-005` in `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md`.

`Information Bar` and related code identifiers are legacy terminology and may imply more representational content than has been demonstrated. Research prose therefore prefers **experimental sampling row**, **activity-derived row**, or **volume-derived row**. A coordinated rename of classes, APIs, schemas, files, logs, tests, and documentation is deferred until the sampling contract stabilizes.

The initial feed contains trades only. It does not reveal participant identity, parent-order intent, true aggressor side, the executable spread, or order-book depth. Signed volume is a tick-rule-derived measurement hypothesis, not proof of institutional activity.

### Exploratory Candidate Ranking

The running system can periodically snapshot recent bars, apply a simple chronological split, and persist rows ranked by descriptive forward-label statistics. Those rows may generate hypotheses, but they are not research-validated candidates. Database and API identifiers containing `alpha` or `AlphaManifest` are legacy schema names, not claims of demonstrated edge.

A change in rank means only that the legacy calculation changed. It does not identify why the market moved, allocate capital, open or close a position, or implement trailing-stop or continuous-regime exits.

The persistence layer marks an inserted or rediscovered row with the legacy flag `is_active = 1`; rediscovery updates and can reactivate that row. A serial number missing from a later exploratory manifest is not deactivated. The flag therefore means neither “currently working” nor economically valid nor Research-Validated. No decay window, missing-evaluation count, degradation rule, suspension rule, or reactivation policy has been frozen; see `RISK-P2-007`.

### Research Engine / Execution Engine Boundary

**This project does not execute trades.** Live order routing, sizing, portfolio allocation, and position management belong in separately reviewed systems.

```text
market data
    ↓
exploratory research engine
    ↓
future research-validated signal contract
    ↓
separately reviewed execution engine
    ↓
orders and position management
```

## Current Technical Path

```text
standardized trade stream
    → experimental volume-derived bar aggregator
    → rolling Z-score transformer
    → binary matrix builder
    → pair/triplet pattern miner
    → legacy exploratory candidate evaluator
```

The current implementation still has evidence-invalidating defects, including the Information-Bar threshold collapse, warm-up zeros that look like genuine baseline states, an optional raw-dollar Triple-Barrier implementation that diverges from the intended dimensionless contract, overlapping activations, repeated evidence across overlapping snapshots, a standard evaluator that does not apply costs, and no search-wide empirical-null gate. Passing engineering tests shows what the code does; it does not validate the research method.

## Documentation Map

- `RESEARCH_VALIDATION_PROTOCOL.md` governs what evidence would be required for a confirmatory claim once its decisions are frozen.
- `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md` is the consequence-ranked blocker list.
- `RESEARCH_TRIAL_LEDGER.md` is append-only memory for research attempts; no Phase 5 confirmatory trial is registered yet.
- `ENGINE_WHITE_PAPER.md` records the working thesis and intended mathematical contracts, not implementation or validation proof.
- `DEVELOPMENT_LOG.md` records engineering history and the active Phase 5 roadmap.
- Source code and tests are authoritative for currently implemented behavior.

Some runtime constants live in `core_shared/config.py`; research-critical bar values are also hardcoded in `data_processors.py` and `core_shared/pipeline_factory.py`. Several scientifically important choices remain explicitly Pending Audit. The exact next Phase 5 milestone is **Milestone 1 — Information-Bar Research Contract**.
