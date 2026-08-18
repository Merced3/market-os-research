# Known Limitations And Research Backlog

This is the consequence-ranked research and integrity backlog. It is not proof that an item works merely because a remedy is proposed.

## Priority Definitions

- **P0 — Invalidates evidence:** Existing measurements or confidence claims cannot be trusted.
- **P1 — Threatens system/data integrity:** The runtime can lose, corrupt, or misrepresent its input stream.
- **P2 — Required before economic claims:** No candidate may be called tradeable until resolved.
- **P3 — Future hypothesis:** Plausible extension that is not implemented and must not affect current scoring.
- **P4 — Operational polish:** Useful work that does not improve evidentiary validity.

## P0 — Evidence-Invalidating Defects

### RISK-P0-001: Triple-Barrier Contract Is Raw-Dollar And Diverges From Specification

- **Problem:** `TripleBarrierCalculator` compares future dollar price changes with thresholds derived from the rolling standard deviation of dollar `close.diff()` values and emits dollar-valued outcomes. That calculation is internally dollar-versus-dollar; it does not implement the intended dimensionless proportional-barrier contract. The eventual outcome encoding is itself unresolved.
- **Why it matters:** Outcome magnitudes and economic interpretation remain tied to nominal price units. Results cannot be treated as evidence for the intended dimensionless specification or for categorical semantics that have not been frozen.
- **Status:** Confirmed; open. A percentage/log-return contract is adopted in principle, but its estimator and parameters remain Pending Audit. The optional calculator exists; the standard pipeline currently uses `FixedHorizonCalculator` instead.
- **Evidence affected:** Every result produced with `TripleBarrierCalculator`. Standard-pipeline fixed-horizon output has a different, still-exploratory raw-dollar outcome contract.
- **Acceptance test:** Freeze and implement the dimensionless barrier and outcome contracts; prove causal volatility estimation, normalized scale behavior, correct first-touch ordering, and unresolved trailing-edge handling across price-scaled fixtures.
- **Implementation link:** Phase 5, Milestone 3; `engine_research/pattern_miner.py`.
- **Rerun required:** Yes. Invalidate and regenerate all evidence produced under the old Triple-Barrier contract.

### RISK-P0-002: Warm-Up Zeros Masquerade As Baseline States

- **Problem:** Unready rolling features emit `0.0`, which is also a valid baseline Z-score.
- **Why it matters:** Missing history can create false baseline activations and distorted support denominators.
- **Status:** Confirmed; open. Explicit readiness mandate adopted.
- **Evidence affected:** Matrix rows and every pattern evaluated across transformer warm-up periods.
- **Acceptance test:** Prove no unavailable feature can activate a bucket or enter a combination and that eligible denominators include ready observations only.
- **Implementation link:** Phase 5, Milestone 2; `data_transformers.py`, `engine_research/matrix_builder.py`.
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

### RISK-P0-005: Information-Bar Threshold Collapse

- **Problem:** The standard pipeline constructs `DynamicVolumeProcessor` with `lookback_window=1` and `initial_volume_floor=10.0`. Once the first bar completes, the active rule becomes `rolling_volume.mean × 0.0005`; a 10-share first bar therefore sets the next threshold to 0.005 shares.
- **Observed mechanism:** A normal subsequent trade is much larger than 0.005 shares, so it completes a bar by itself. The processor absorbs the whole trade rather than splitting at the threshold, and that overshot one-trade bar becomes the entire next rolling reference when the lookback is one.
- **Why it matters:** The emitted sequence can behave like trade/tick bars rather than the intended comparable-activity sampling. Every downstream transform, matrix state, label, support count, split, and candidate statistic inherits that construction.
- **Status:** Confirmed by deterministic unit and standard-pipeline integration diagnostics; open. This appended stable ID is the first causal Phase 5 research blocker despite appearing after earlier P0 entries.
- **Evidence affected:** All production-like Information-Bar-derived evidence created with this wiring. Existing candidate rows are exploratory and cannot be interpreted as evidence for an activity-balanced representation.
- **Acceptance test:** A separately pre-registered construction must remain positive, finite, causal, and deterministic; define whole-trade overshoot behavior; and avoid unintended sub-unit/one-trade collapse across declared fixtures. Distribution diagnostics must report threshold trajectory, volume, trades per bar, and wall-clock duration without selecting the most profitable construction.
- **Implementation link:** `data_processors.py`, `core_shared/pipeline_factory.py`, `tests/test_data_processors.py`, `tests/test_pipeline.py`; Phase 5, Milestone 1 — Information-Bar Research Contract.
- **Rerun required:** Yes. Invalidate and regenerate all affected downstream evidence after the bar contract changes.
- **Pending research decision:** The replacement formula, threshold, lookback, session behavior, overshoot policy, and any permitted one-trade-bar semantics are unresolved. The Preliminary Integrity Audit deliberately selects none of them.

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

### RISK-P1-005: Non-Finite Trade Sizes Pass Processor Validation

- **Problem (historical):** Before this repair, `_tick_size()` rejected negative values but did not explicitly reject `NaN` or positive/negative infinity. Non-finite values could reach `InformationBarState` even though prices already required finiteness.
- **Why it mattered:** A `NaN` volume could prevent the current bar from ever satisfying its threshold; infinity could emit a non-finite bar and poison the rolling threshold. Either path could corrupt or halt the research stream without an honest feed-integrity decision.
- **Status:** Repaired and verified by deterministic black-box tests. All non-finite sizes are rejected at the validation boundary before state mutation; existing negative-size rejection remains, zero-size behavior is unchanged, and the next valid tick resumes from the exact preceding processor and rolling state.
- **Evidence affected:** Any session containing a non-finite size that was accepted by the processor.
- **Acceptance test (passed):** Reject `NaN`, positive infinity, and negative infinity before state mutation; verify every current-bucket field, direction/size count, prior-tick state, `bar_id`, rolling reference, threshold, and health pulse remain unchanged; then prove the following valid tick completes from that exact prior state.
- **Implementation link:** `data_processors.py`, `tests/test_data_processors.py`.
- **Rerun required:** Yes for any affected session.

### RISK-P1-006: Downstream Sink Failure Can Advance And Lose A Bar

- **Problem (historical):** Before this repair, `DynamicVolumeProcessor.process_tick()` reset the completed bucket and updated rolling statistics before awaiting its sink. A sink exception was then caught by the broad invalid-tick handler and reported as a dropped tick even though processor state had already advanced.
- **Why it mattered:** The processor could lose a completed bar while its next threshold and `bar_id` moved forward, desynchronizing downstream evidence from the construction state.
- **Status:** Repaired and verified by deterministic black-box tests. Synchronous and asynchronous sink failures now raise a fatal `BarDeliveryError`, bypass invalid-tick/drop accounting, retain the completed bucket, and leave `bar_id`, rolling-volume reference, next threshold, and processed pulse unadvanced. The processor then refuses every later tick until restart/rehydration. Successful delivery commits local state exactly once.
- **Evidence affected:** Any session in which a processor sink failed during bar delivery.
- **Acceptance test (passed):** Prove the fail-stop contract for synchronous and asynchronous sinks, unchanged local construction state on failure, no invalid-tick classification, refusal of subsequent ticks, and exactly-once local state advancement after successful delivery.
- **Implementation link:** `data_processors.py`, `tests/test_data_processors.py`.
- **Integrity boundary:** A sink could perform an external side effect and then raise. This local contract cannot prove end-to-end exactly-once delivery or roll back an external consumer; it stops further local mutation so restart/Warm Boot recovery can handle the ambiguous session explicitly.
- **Rerun required:** Yes for sessions with an unproven delivery gap.

### RISK-P1-007: Historical Ordering And Warm-Boot Seam Remain Unresolved

- **Problem:** For Massive/Polygon, M1A preserves provider-native timestamps, sequence, and trade identity, but Warm Boot still sorts using compatibility `t` and still removes live overlap using timestamp-only logic. Historical SIP precision and provider ordering evidence are preserved for later analysis; they are not yet used to order or deduplicate events.
- **Why it matters:** Distinct trades can share a compatibility-millisecond timestamp, and evidence preservation alone cannot prove that historical replay and live continuation present the processor with an equivalent ordered stream.
- **Status:** Open for M1B production-contract work; empirical characterization is complete enough to proceed. Two independent 500-trade QQQ live/history samples from materially different regular-session periods were analyzed by the Massive seam-parity diagnostic and independently cross-checked by `tools/m1b_verify_report.py`. Across 1,000 captured trades, candidate identity, live `q` versus REST `sequence_number`, and live SIP-millisecond versus historical SIP-nanosecond mapping showed no contradictions. Historical SIP-nanosecond and sequence ordering reproduced every complete observed same-millisecond live collision bucket: 66 / 66 in the first sample and 96 / 96 in the second. The second sample also demonstrated boundary clipping: three additional REST events occurred only in the final captured millisecond, with zero strict-interior unmatched historical records. The only native record mismatches across both samples were four conditions-array ordering differences (`[10, 2, 41]` live versus `[2, 10, 41]` historical). No correction-bearing records were observed. This evidence supports moving to a frozen M1B seam contract, but production Warm Boot remains unrepaired and provider-wide behavior is not claimed.
- **Evidence affected:** Any future claim that Warm Boot reproduces the same live information state or that the historical/live seam is complete and order-equivalent.
- **Acceptance test:** Freeze and deterministically test the observation/replay clock, timestamp-resolution handling, ordering and tie-break rules, sequence scope and exceptional behavior, and identity-aware historical/live overlap contract. Seam-boundary fixtures must explicitly prove that first/last timestamp buckets may be incomplete and must distinguish boundary clipping from strict-interior missing, duplicate, or unmatched evidence. Unsupported correction, reconnect, reset/decrease/duplicate, missing-sequence, or ambiguous-identity states must not be silently normalized into successful parity.
- **Implementation link:** Phase 5, Milestone 1, work package M1B; primary diagnostic `tools/m1b_massive_seam_probe.py`, independent verifier `tools/m1b_verify_report.py`, and their focused tests. The future production repair belongs at the audited `data_providers.py` / `core_shared/pipeline_factory.py` Warm Boot seam.
- **Rerun required:** Yes for confirmatory evidence produced before the M1B replay/seam contract is implemented.

### RISK-P1-008: Durable Provider-Evidence Retention Is Unresolved

- **Problem:** M1A preserves Massive/Polygon provider evidence while an event moves through the in-memory ingestion boundary, but the repository has no durable raw/provider-event archive.
- **Why it matters:** In-memory event preservation does not create historical accumulation for newly introduced provider fields. Once an event leaves memory, later registered research cannot assume those observations are locally recoverable.
- **Status:** Open and deliberately outside M1A. The M1B probe's small, operator-created capture file is a reusable artifact for one bounded seam comparison, not the general production/research archive contemplated here. No database technology, file format, compression, retention period, or archival schema has been selected for that archive.
- **Evidence affected:** Future research that requires provider evidence not retained by an upstream historical interface or requires exact reproduction of the originally observed live event record.
- **Acceptance test:** Define the research retention objective and integrity requirements before selecting an implementation; then prove preserved individual-trade evidence can be reproduced without exposing it automatically to features or changing a frozen experiment.
- **Implementation link:** Future provider-evidence archive decision; M1A establishes in-memory preservation only.
- **Rerun required:** Pending the future research question and source-data availability.

## P2 — Required Before Economic Claims

### RISK-P2-001: No Search-Wide Multiple-Testing Control

- **Problem:** The current variance gate evaluates a candidate without accounting for the strongest accidents produced by the complete combinatorial and human-guided search.
- **Why it matters:** Large searches are expected to manufacture convincing winners from noise.
- **Status:** Open; empirical-null maximum-statistic approach adopted in principle. FDR deferred.
- **Acceptance test:** The production-equivalent pipeline achieves a pre-registered false-positive rate across block-permuted and pure-noise datasets.
- **Implementation link:** Phase 5, Milestone 6.
- **Rerun required:** Yes; all prior graduation claims are exploratory.

### RISK-P2-002: Validation Lacks Purge, Embargo, And Multiple Folds

- **Problem:** The standard evaluator uses one fixed 70/30 chronological row split with no purge or embargo. It can share label paths across its boundary and be flattered by one favorable period.
- **Why it matters:** Leakage and period selection exaggerate repeatability.
- **Status:** Open.
- **Acceptance test:** Several chronological folds enforce purge/embargo, keep rules fixed, and publish worst-fold as well as aggregate results.
- **Implementation link:** Phase 5, Milestones 4 and 5.
- **Rerun required:** Yes.

### RISK-P2-003: Cost Semantics Are Ambiguous

- **Problem:** `FRICTION_COST = 0.0005` is defined but the standard evaluator does not apply it. It also does not state one-way versus round-trip treatment or whether spread, fees, slippage, and latency are included.
- **Why it matters:** Costs can be omitted, double-counted, or applied in inconsistent units.
- **Status:** Open; the user supplied a provisional pessimistic-fill intent, not a complete executable contract.
- **Acceptance test:** Unit-tested entry/exit examples reconcile gross labels to net returns under one documented convention.
- **Implementation link:** Phase 5, Milestones 3 and 7.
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
- **Status:** Open; selection rule pending audit. This is distinct from the confirmed current-formula failure in `RISK-P0-005`: fixing that defect does not authorize searching alternatives until one looks profitable.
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

### RISK-P2-007: Candidate Active/Inactive Semantics Are Undefined

- **Problem:** Persistence can mark or upsert a discovered candidate with legacy `is_active = 1`, and rediscovery can update or reactivate it. Absence from a later exploratory manifest does not create a deactivation event; an empty manifest performs no status write.
- **Implemented behavior:** The flag is a sticky persistence/query state. It does not mean “currently working,” economically valid, or Research-Validated. Concurrent evaluations are persisted in completion order rather than guaranteed snapshot order, so the last stored metrics do not by themselves prove recency.
- **Why it matters:** No decay window, missing-evaluation count, statistical degradation rule, suspension threshold, deactivation event, or reactivation policy is frozen.
- **Status:** Open. This does not block the earliest falsification work, but it must be resolved before candidate status supports forward research handoff, economic claims, or future execution use.
- **Acceptance test:** Freeze and test explicit status transitions, evidence-window identity and ordering, degradation/suspension rules, and reactivation semantics without treating absence from one exploratory manifest as implicit evidence.
- **Implementation link:** `core_shared/database_adapter.py`, `core_shared/pipeline_factory.py`, `tools/observer.py`; Phase 5, Milestones 8 and 10.
- **Rerun required:** No for the earliest representation audit; yes before persisted status is interpreted longitudinally or economically.

## P3 — Future Hypotheses (Not Implemented)

### HYP-P3-001: Information Density Skew

- **Problem/Hypothesis:** Long wall-clock durations per Information Bar may cause neutral outcomes to cluster during illiquid periods and may identify candidates that depend on temporal stagnation.
- **Why it may matter:** Volume bars are intended to make activity per row more comparable while removing elapsed-time uniformity; the current threshold-collapse defect prevents assuming that objective is achieved.
- **Current status:** **Not implemented. The leaderboard records no Information Density Skew score and applies no density penalty.**
- **Evidence affected today:** None; it must not be cited as a current mitigation.
- **Future acceptance test:** Pre-register the elapsed-time feature and any penalty, compare the unchanged baseline against the proposed model under the full empirical null and purged multi-fold protocol, and never tune it on the sealed holdout.
- **Decision link:** Deferred until Phase 5 completes.
- **Rerun required:** Adding it creates a new trial family and requires rerunning all affected discovery evidence.

### HYP-P3-002: Continuous-Regime And Trailing-Stop Exits

- **Problem/Hypothesis:** After a candidate is independently discovered, holding exposure while a pattern remains active, exiting when it disappears, or using a trailing stop may improve execution outcomes.
- **Why it may matter:** Persistent conditions may describe one continuous regime rather than repeated entry events.
- **Current status:** **Not implemented. There is no execution engine. The standard pipeline currently uses fixed-horizon research labels; the optional Triple-Barrier calculator also lacks serial lockout. Neither path implements trailing stops or live trade management.**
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

### OPS-P4-003: Neutral Sampling-Row Terminology Migration

- **Problem:** `Information Bar` is a legacy project term that may imply an information-equivalence or predictive property the research has not established.
- **Current convention:** Research-facing prose should prefer `experimental sampling row`, `activity-derived sampling row`, or `volume-derived sampling row` for the current construction. Existing Python classes, schemas, APIs, database names, files, logs, and test identifiers remain unchanged.
- **Status:** Deferred documentation/compatibility cleanup. This is not Phase 5 science and must not displace P0–P2 work.
- **Future scope:** After the sampling contract stabilizes, evaluate one coordinated terminology migration covering `InformationBar`, `InformationPipeline`, logs, tests, and documentation, with compatibility implications made explicit.
- **Acceptance test:** Research-facing terminology no longer attributes unvalidated properties to rows, and any runtime rename is coordinated rather than performed piecemeal.
