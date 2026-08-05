# Known Limitations And Research Backlog

This is the consequence-ranked research and integrity backlog. It is not proof that an item works merely because a remedy is proposed.

## Priority Definitions

- **P0 — Invalidates evidence:** Existing measurements or confidence claims cannot be trusted.
- **P1 — Threatens system/data integrity:** The runtime can lose, corrupt, or misrepresent its input stream.
- **P2 — Required before economic claims:** No candidate may be called tradeable until resolved.
- **P3 — Future hypothesis:** Plausible extension that is not implemented and must not affect current scoring.
- **P4 — Operational polish:** Useful work that does not improve evidentiary validity.

## P0 — Evidence-Invalidating Defects

### RISK-P0-001: Dimensionally Invalid Triple-Barrier Volatility

- **Problem:** `TripleBarrierCalculator` estimates volatility from raw `close.diff()` dollar changes and then applies that value proportionally to price.
- **Why it matters:** The same percentage move receives different labels at different nominal price levels; current barrier outcomes are not dimensionally trustworthy.
- **Status:** Confirmed; open. Percentage/log-return mandate adopted in the draft protocol.
- **Evidence affected:** All current Triple-Barrier labels and statistics derived from them.
- **Acceptance test:** Scale an identical return path by several price constants and prove labels remain identical; prove volatility uses only information available at activation.
- **Implementation link:** Phase 5, Milestone 2; `engine_research/pattern_miner.py`.
- **Rerun required:** Yes. Invalidate and regenerate all Triple-Barrier evidence.

### RISK-P0-002: Warm-Up Zeros Masquerade As Baseline States

- **Problem:** Unready rolling features emit `0.0`, which is also a valid baseline Z-score.
- **Why it matters:** Missing history can create false baseline activations and distorted support denominators.
- **Status:** Confirmed; open. Explicit readiness mandate adopted.
- **Evidence affected:** Matrix rows and every pattern evaluated across transformer warm-up periods.
- **Acceptance test:** Prove no unavailable feature can activate a bucket or enter a combination and that eligible denominators include ready observations only.
- **Implementation link:** Phase 5, Milestone 3; `data_transformers.py`, `engine_research/matrix_builder.py`.
- **Rerun required:** Yes.

### RISK-P0-003: Overlapping Activations Inflate Sample Size

- **Problem:** Repeated activations of one serial number can share the same future price path and be counted as independent outcomes.
- **Why it matters:** Inflated `N` makes standard error and confidence appear stronger than the evidence supports.
- **Status:** Confirmed; open. Discrete-event serial lockout is mandatory.
- **Evidence affected:** Support, standard error, win rate, net edge, and graduation decisions.
- **Acceptance test:** Consecutive activations during one unresolved path produce one event; another serial remains eligible; a new event becomes eligible only after resolution.
- **Implementation link:** Phase 5, Milestone 4; `engine_research/pattern_miner.py`, `engine_research/walk_forward_validator.py`.
- **Rerun required:** Yes.

### RISK-P0-004: Repeated Evidence Across Overlapping Evaluation Snapshots

- **Problem:** Episodic 10,000-row snapshots overlap. Serial lockout within a snapshot does not prevent the same historical activation from being mined or persisted again in a later snapshot.
- **Why it matters:** Rediscovery can be mistaken for new confirmation even though it reuses the same market event.
- **Status:** Confirmed design gap; open.
- **Evidence affected:** Live leaderboard persistence, rediscovery counts, and any claim of accumulating independent evidence.
- **Acceptance test:** Stable activation/evidence-window IDs prevent duplicate resolved events across overlapping episodes while permitting genuinely new events.
- **Implementation link:** Phase 5, Milestone 4; evaluation heartbeat and manifest persistence.
- **Rerun required:** Yes for any evidence aggregated across episodes.

## P1 — System And Data Integrity

### RISK-P1-001: Unbounded Or Silently Evicting Live Tick Buffer

- **Problem:** An unbounded live queue can exhaust RAM; a bounded `collections.deque(maxlen=...)` silently discards unprocessed ticks.
- **Why it matters:** Either failure can terminate the engine or build Information Bars from an incomplete stream without an explicit integrity failure.
- **Status:** Application-level backpressure implemented in Phase 5's immediate safety repair; sustained-overload and provider-internal buffering remain monitored limitations.
- **Evidence affected:** Any session containing silent tick loss, an unrecorded provider gap, or unresolved overload is invalid.
- **Acceptance test:** A deliberately full queue blocks the producer, resumes FIFO, reports backpressure, and processes every accepted tick exactly once. Sustained overload must surface as unhealthy rather than disappear silently.
- **Implementation link:** `data_stream.py`, `tests/test_data_stream_pipeline.py`.
- **Rerun required:** Only sessions whose feed integrity cannot be proven.

### RISK-P1-002: Trades-Only Feed Cannot Observe Executable Spread

- **Problem:** The first QQQ experiment receives trades without NBBO quotes or order-book depth.
- **Why it matters:** Spread, available size, aggressor side, and executable fill quality must be modeled rather than observed.
- **Status:** Accepted limitation for the first falsification attempt; not evidence that trades alone are sufficient.
- **Evidence affected:** Economic-return and execution-feasibility claims.
- **Acceptance test:** Apply a documented pessimistic proxy and reject the trades-only thesis if it fails; quote/L2 evaluation requires a new pre-registered data study.
- **Implementation link:** Phase 5, Milestones 7 and 9.
- **Rerun required:** Yes if the thesis changes to quote/L2-derived features or fills.

### RISK-P1-003: Alpaca's Provider-Internal Thread Bridge Is Unbounded

- **Problem:** `AlpacaTradeStreamer` and its raw diagnostic path bridge a provider thread through separate unbounded `asyncio.Queue` instances using `put_nowait`.
- **Why it matters:** Bounded application backpressure cannot protect RAM if an upstream provider adapter continues buffering without a limit.
- **Status:** Open. Polygon now has a finite WebSocket message queue; Alpaca requires a provider-specific, shutdown-safe bounded bridge before it can claim end-to-end backpressure.
- **Evidence affected:** Any Alpaca session that experiences sustained producer/consumer imbalance.
- **Acceptance test:** Saturate the adapter bridge, prove pressure reaches the provider callback without lost messages or a lost shutdown sentinel, and verify explicit degraded-feed behavior under sustained overload.
- **Implementation link:** `data_providers.py`; separate P1 follow-up before Alpaca is used for confirmatory research.
- **Rerun required:** Only Alpaca sessions whose complete feed integrity cannot be proven.

### RISK-P1-004: Queue Capacity And Maximum Tolerable Lag Are Provisional

- **Problem:** `LIVE_TICK_QUEUE_MAXSIZE = 10_000` is an explicit safety bound, but it has not been derived from measured QQQ peak rate, Warm Boot duration, memory per tick, or provider slow-consumer limits.
- **Why it matters:** A bound prevents application RAM growth but may supply only seconds of runway at the market open; blocking indefinitely can make the engine stale or cause an upstream disconnect.
- **Status:** Open operational calibration. The value is not a research parameter and must not be optimized for profitability.
- **Evidence affected:** Any session that exceeds the pre-registered maximum queue age or experiences saturation/disconnection.
- **Acceptance test:** Measure peak ingestion/consumption rates, oldest-tick age, saturation duration, and memory usage through opening-burst and Warm Boot stress tests; define a degraded-feed cutoff and gap-reconciliation policy.
- **Implementation link:** `core_shared/config.py`, queue/watchdog telemetry, provider integration tests.
- **Rerun required:** Sessions breaching the integrity cutoff are invalid.

## P2 — Required Before Economic Claims

### RISK-P2-001: No Search-Wide Multiple-Testing Control

- **Problem:** The current variance gate evaluates a candidate without accounting for the strongest accidents produced by the complete combinatorial and human-guided search.
- **Why it matters:** Large searches are expected to manufacture convincing winners from noise.
- **Status:** Open; empirical-null maximum-statistic approach adopted in principle. FDR deferred.
- **Acceptance test:** The production-equivalent pipeline achieves a pre-registered false-positive rate across block-permuted and pure-noise datasets.
- **Implementation link:** Phase 5, Milestones 5 and 6.
- **Rerun required:** Yes; all prior graduation claims are exploratory.

### RISK-P2-002: Validation Lacks Purge, Embargo, And Multiple Folds

- **Problem:** A simple chronological split can share label paths across its boundary and can be flattered by one favorable period.
- **Why it matters:** Leakage and period selection exaggerate repeatability.
- **Status:** Open.
- **Acceptance test:** Several chronological folds enforce purge/embargo, keep rules fixed, and publish worst-fold as well as aggregate results.
- **Implementation link:** Phase 5, Milestones 4 and 8.
- **Rerun required:** Yes.

### RISK-P2-003: Cost Semantics Are Ambiguous

- **Problem:** `FRICTION_COST = 0.0005` does not state one-way versus round-trip treatment or whether spread, fees, slippage, and latency are included.
- **Why it matters:** Costs can be omitted, double-counted, or applied in inconsistent units.
- **Status:** Open; the user supplied a provisional pessimistic-fill intent, not a complete executable contract.
- **Acceptance test:** Unit-tested entry/exit examples reconcile gross labels to net returns under one documented convention.
- **Implementation link:** Phase 5, Milestones 2 and 7.
- **Rerun required:** Yes for every economic result.

### RISK-P2-004: Sealed Holdout Power And Quarantine Are Not Finalized

- **Problem:** Thirty recent trading days may contain too few independent activations or too little regime coverage, and no immutable holdout manifest exists yet.
- **Why it matters:** A small or repeatedly inspected final test cannot confirm or reject the thesis reliably.
- **Status:** Open; 30 trading days is provisional.
- **Acceptance test:** Pre-register exact timestamps/hash/access policy plus minimum independent-event and coverage requirements before release.
- **Implementation link:** Phase 5, Milestone 9.
- **Rerun required:** A viewed holdout cannot be reused to confirm a modified thesis.

### RISK-P2-005: Information-Bar Threshold Can Become A Hidden Optimizer

- **Problem:** Trying 10k, 50k, adaptive, or other bar thresholds and retaining whichever backtest wins adds an uncounted degree of freedom.
- **Why it matters:** Bar construction can overfit before the pattern miner even begins.
- **Status:** Open; selection rule pending audit.
- **Acceptance test:** Pre-register one threshold/construction per confirmatory trial, include every attempted alternative in the null search family, and require robustness across a small predeclared neighboring range rather than one sharp optimum.
- **Implementation link:** Phase 5, Milestones 1, 6, and 8.
- **Rerun required:** Yes when threshold selection used observed outcomes.

### RISK-P2-006: Trade Direction Is Inferred Without Quotes

- **Problem:** Signed-volume imbalance is inferred from trade-price changes rather than observed aggressor side or contemporaneous quote context.
- **Why it matters:** Flat-price trades and trades inside the spread can be misclassified, changing both Information Bars and downstream features.
- **Status:** Accepted measurement hypothesis for the trades-only audit; accuracy is unknown on the target feed.
- **Acceptance test:** Document the exact signing rule, measure sensitivity to ambiguous/flat trades, and compare a representative sample against quote-aware classification before treating imbalance as a stable economic feature.
- **Implementation link:** `data_processors.py`; Phase 5, Milestones 1 and 7.
- **Rerun required:** Yes if the signing rule or data source changes.

## P3 — Future Hypotheses (Not Implemented)

### HYP-P3-001: Information Density Skew

- **Problem/Hypothesis:** Long wall-clock durations per Information Bar may cause neutral outcomes to cluster during illiquid periods and may identify candidates that depend on temporal stagnation.
- **Why it may matter:** Volume bars normalize activity per row but intentionally remove elapsed-time uniformity.
- **Current status:** **Not implemented. The leaderboard records no Information Density Skew score and applies no density penalty.**
- **Evidence affected today:** None; it must not be cited as a current mitigation.
- **Future acceptance test:** Pre-register the elapsed-time feature and any penalty, compare the unchanged baseline against the proposed model under the full empirical null and purged multi-fold protocol, and never tune it on the sealed holdout.
- **Decision link:** Deferred until Phase 5 completes.
- **Rerun required:** Adding it creates a new trial family and requires rerunning all affected discovery evidence.

### HYP-P3-002: Continuous-Regime And Trailing-Stop Exits

- **Problem/Hypothesis:** After a candidate is independently discovered, holding exposure while a pattern remains active, exiting when it disappears, or using a trailing stop may improve execution outcomes.
- **Why it may matter:** Persistent conditions may describe one continuous regime rather than repeated entry events.
- **Current status:** **Not implemented. There is no execution engine. Current Triple-Barrier outcomes are fixed discrete-event research labels, not trailing stops or live trade management.**
- **Evidence affected today:** None; these variants do not participate in discovery or leaderboard scoring.
- **Future acceptance test:** Freeze a candidate first, pre-register a small set of execution policies, apply full costs, count every variant as a new trial, and prohibit feeding the winning exit back into the original discovery evidence.
- **Decision link:** Separate future execution-engine study.
- **Rerun required:** Existing discovery need not rerun unless the discovery label or score is changed; execution evidence must be newly validated.

## P4 — Operational Polish

### OPS-P4-001: Documentation Organization

- **Problem:** Root-level research documents are growing and may become difficult to navigate.
- **Status:** Deferred until Phase 5 references stabilize; moving files now would create avoidable link churn.
- **Acceptance test:** Introduce a documented `docs/` information architecture, update every repository link atomically, and keep `README.md` at root as the entrypoint.

### OPS-P4-002: Terminal And Convenience Cleanup

- **Problem:** Deferred items in `tools/terminal_keys.txt` and minor operator ergonomics remain.
- **Status:** Deferred; cannot displace P0–P2 validity work.
