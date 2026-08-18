# Development Log & Architectural Evolution

To defend against architectural drift and provide clear context for future codebase audits, the development *roadmap* is explicitly decoupled into historical foundational *phases/Milestones/tasks* and the current active production track.

## Status Vocabulary

- **Implemented:** Code or documentation exists and its engineering behavior may be covered by tests. This is not scientific validation.
- **Exploratory:** Output may generate a hypothesis but cannot support a confirmatory claim or capital allocation.
- **Research-Validated:** The result passed every applicable gate in a frozen, pre-registered protocol and its complete trial family is preserved.
- **Rejected:** A hypothesis or candidate failed a declared acceptance/abandonment rule.
- **Superseded:** A design was replaced while its historical record remains intact.

A checked box, `CLOSED` phase, or completed milestone records engineering/history only. It does not mean the method is profitable, tradeable, or **Research-Validated**. Unless an entry is explicitly marked otherwise, all candidate evidence produced before completion of Phase 5 is **Exploratory**.

## Architectural Baseline (Historical Context)

*The following checklist describes implemented historical capabilities, not validated research claims.*

- [x] **Milestone 1:** Abstract Combinatorial Configuration Engine (`config.py`)
- [x] **Milestone 2:** Dynamic Data Normalizer & Rolling Z-Score Module
- [x] **Milestone 3:** In-Memory Binary Matrix Builder (`matrix_builder.py`)
- [x] **Milestone 4:** Frequent Itemset Calculation Loop & Leaderboard Ranking (`pattern_miner.py`)
- [x] **Milestone 5:** Forward-Testing Walk-Forward Verification & Variance-Driven Statistical Guardrails (`walk_forward_validator.py`)

## Phase/Milestones Log

### Phase 1: The Legacy Foundation (The Retail Blueprint) — CLOSED

*This phase demonstrated engineering execution of the research loop end to end: describe a feature universe, normalize observations, convert them into states, discover recurring combinations, and score them on later data. It did not validate those measurements or candidates. It used conventional clock-time OHLCV bars and retail indicators; Phase 2 later replaced those inputs without discarding the loop itself.*

- [x] **Milestone 1: Combinatorial Feature Configuration (`core_shared/config.py`)**
  - **The Thesis:** The engine should search a declared universe of market conditions instead of relying on a person to hand-pick a favorite chart setup. A single configuration contract makes that search space visible, repeatable, and auditable.
  - **Tasks:**
    - [x] Defined the original clock-time feature axes—timeframes, indicators, and Z-score buckets—in one configuration module.
    - [x] Used `itertools.product` to generate deterministic feature identifiers and matrix columns from every configured combination.
    - [x] Centralized research constants for the rolling sample window, forward horizon, and execution-friction assumption.
  - **Historical Note:** Phase 2 removed the `TIMEFRAMES`, `INDICATORS`, and generated `FEATURE_MANIFEST` model. The current `core_shared/config.py` configures the Information-Space pipeline instead, but the original implementation remains preserved in Git history at commit `ddeab0a`.

- [x] **Milestone 2: OHLCV Normalization & Rolling Z-Scores (`core_shared/normalizer.py`, historical)**
  - **The Thesis:** Prices, volumes, and indicators use different units, so their raw values cannot be compared fairly. Expressing each observation by how unusual it is relative to its recent history gives the discovery engine a common language.
  - **Tasks:**
    - [x] Built validated OHLCV normalization utilities for multiple clock-time dataframes.
    - [x] Calculated rolling Z-scores and feature transforms for the original indicator set, including volume, EMA, RSI, ATR, MACD, and VWAP distance.
    - [x] Preserved chronological alignment and rejected invalid or incomplete inputs before they could enter the binary matrix.
  - **Historical Note:** `core_shared/normalizer.py` was intentionally removed during the Information-Space migration in commit `88a3e72`. Its role is now split between `data_processors.py` and `data_transformers.py`.

- [x] **Milestone 3: Clock-Time Binary Matrix Builder (`engine_research/matrix_builder.py`)**
  - **The Thesis:** The original combinatorial miner was designed to enumerate true/false states. Mapping normalized observations into declared buckets made that search finite and auditable; it did not establish that a binary representation was superior to continuous alternatives.
  - **Tasks:**
    - [x] Synchronized normalized feature frames from the configured `1m`, `5m`, and `15m` timelines.
    - [x] Bucketed each rolling Z-score into deterministic binary columns using the configured state boundaries.
    - [x] Enforced stable column ordering, numeric validation, and removal of rows that had not completed their rolling warm-up.
  - **Historical Note:** The file path is still active, but Phase 2 replaced the original batch `BinaryMatrixBuilder` with the streaming `MatrixBuilder` that consumes Information-Space Z-score packets.

- [x] **Milestone 4: Frequent Pattern Mining & Leaderboard Ranking (`engine_research/pattern_miner.py`)**
  - **The Thesis:** A useful market condition may only appear when several ordinary states happen together. Exhaustively testing supported combinations lets the data reveal those interactions without giving familiar indicator names special treatment.
  - **Tasks:**
    - [x] Enumerated feature pairs and triplets from the binary matrix in bounded chunks to control memory use.
    - [x] Filtered combinations by minimum occurrence/support requirements before scoring their forward outcomes.
    - [x] Assigned anonymous serial numbers and ranked eligible combinations by measured forward performance rather than strategy narratives.
  - **Historical Note:** Phase 2 retained this combinatorial purpose but rewrote the miner around synchronized Information Bars and `bar_id` values. Phase 2's initial fixed-horizon outcomes were later extended by the `TripleBarrierCalculator`.

- [x] **Milestone 5: Walk-Forward Verification & Variance Guardrails (`engine_research/walk_forward_validator.py`)**
  - **The Thesis:** Finding a pattern in the same observations used to discover it does not prove that it can survive new conditions. The engine needs a separate later-data test and a stability requirement before a pattern deserves a place on the leaderboard.
  - **Tasks:**
    - [x] Split the original chronological dataset into isolated training and out-of-sample evaluation segments.
    - [x] Applied the adaptive sample rules—minimum trigger floor, maximum trigger ceiling, and the standard-error-to-edge stability gate—to the training manifest.
    - [x] Re-evaluated each surviving serial number on the unseen segment and reported its forward support and performance independently from training.
  - **Historical Note:** Phase 2 rewrote this module to accept synchronized Information Bars and matrix rows instead of rebuilding clock-time features internally; the underlying train-then-test boundary remains intact.

### Phase 2: The High-Dimensional Upgrade (The Information-Space Pivot) — CLOSED

*This phase replaced clock-time inputs with one sequential volume-derived pipeline. Raw trades close bars under an adaptive rule, and downstream components share one `bar_id` timeline. Activity-balanced sampling and multi-scale predictive value were historical hypotheses, not validated outcomes; the standard factory currently uses one two-row feature lookback and has a confirmed threshold-collapse defect. The Phase 1 discovery/evaluation loop survived, but its data contract was rebuilt.*

- [x] **Milestone 1: Vendor-Neutral Trade Ingestion (`data_stream.py`, `data_providers.py`)**
  - **The Thesis:** Research logic should not depend on one data vendor or block while waiting for the next market message. Separating the feed from the rest of the engine lets the same pipeline consume live, historical, or simulated trades without rewriting its mathematics.
  - **Tasks:**
    - [x] Defined a common asynchronous trade-stream contract and normalized provider payloads into a shared tick shape.
    - [x] Added Polygon and Alpaca provider adapters while keeping authentication, subscription, and vendor-specific parsing outside the research engine.
    - [x] Routed normalized ticks through the `TickDeque` queue abstraction and processor interface so ingestion and downstream work could advance independently; the original Phase 2 live wiring did not configure a bound. Phase 5 later implemented bounded application-level backpressure, while provider-specific limitations remain tracked separately.
  - **Later Integrity Note (Phase 5 M1A):** The `{p,s,t}` projection successfully served as the implemented shared Phase 2 transport shape. Phase 5 later found that it was too destructive for a confirmatory research-data preservation boundary because provider identity, ordering, timing, condition, and provenance evidence was discarded. For the current Massive/Polygon research path, M1A supersedes that preservation boundary while temporarily retaining the compatibility fields so the preservation refactor can be isolated from later ordering, eligibility, and sampling decisions.

- [x] **Milestone 2: Adaptive Information-Bar Construction (`data_processors.py`)**
  - **The Thesis:** A minute can contain either a flood of trading or almost nothing, so activity-triggered sampling might create more comparable research rows. That benefit is a hypothesis under audit, not a consequence guaranteed by closing on volume.
  - **Tasks:**
    - [x] Replaced fixed time-bar aggregation with `DynamicVolumeProcessor`, which groups validated trades into sequential Information Bars.
    - [x] Used rolling Welford statistics to derive the active volume threshold from the stream instead of requiring a permanently hand-tuned bar size.
    - [x] Emitted synchronized bar records containing price movement, signed volume/imbalance, tick activity, and stable `bar_id` values for downstream joins.
  - **Integrity Audit Note:** The standard `lookback_window=1`, 10-share bootstrap, and `rolling_mean × 0.0005` rule collapses to approximately 0.005 shares after a 10-share first bar and can produce one-trade bars. `RISK-P0-005` invalidates downstream evidence from this wiring until Milestone 1 defines a research contract.

- [x] **Milestone 3: Multi-Scale Statistical Transformation (`data_transformers.py`)**
  - **The Thesis:** The engine needs to recognize whether the newest bar is ordinary or extreme across both short and longer memories. Comparing each feature with its own recent history produces unitless states that remain meaningful as price level and market activity change.
  - **Tasks:**
    - [x] Implemented `RollingStatisticalTransformer` to consume completed Information Bars rather than raw clock-time OHLCV frames.
    - [x] Calculated rolling Z-scores for price velocity, signed-volume imbalance, and tick activity across configurable information lookbacks.
    - [x] Emitted a complete packet on every bar, using `0.0` while a lookback warms or has zero variance so downstream row alignment remains intact. Phase 5 classifies this shared encoding as the evidence-invalidating `RISK-P0-002`, because unavailable history is not a genuine baseline state.

- [x] **Milestone 4: Streaming State-Space Matrix (`engine_research/matrix_builder.py`, `core_shared/config.py`)**
  - **The Thesis:** The current pair/triplet miner requires a declared true/false input vocabulary. Fixed buckets provide that representation, but their human-specified boundaries and predictive value remain research assumptions.
  - **Tasks:**
    - [x] Replaced the legacy multi-timeframe dataframe builder with a streaming `MatrixBuilder` that accepts one Z-score packet at a time.
    - [x] Mapped each configured Z-score key through the shared bucket definitions and generated deterministic binary feature names.
    - [x] Preserved `bar_id` synchronization, rejected malformed or non-finite inputs, and exposed matrix rows in append order for mining and validation.
  - **Later Evolution:** Phase 3 bounded this append-only storage with a ring buffer; the Information-Space row contract established here remains current.

- [x] **Milestone 5: Information-Space Pattern Discovery (`engine_research/pattern_miner.py`)**
  - **The Thesis:** The move away from clocks only matters if pattern discovery evaluates conditions on the same ordered row timeline. Mining synchronized pairs and triplets makes each activation refer to a completed activity-derived row; whether those rows are comparable or predictive remains under audit.
  - **Tasks:**
    - [x] Reworked `FrequentPatternMiner` to join completed bars and binary states by `bar_id` and reject missing, duplicate, or misaligned rows.
    - [x] Exhaustively evaluated supported feature pairs and triplets, assigned stable serial numbers, and ranked them by forward return, win rate, and support.
    - [x] Introduced an injectable forward-outcome contract so the discovery engine would not be permanently coupled to one labeling method.
  - **Later Evolution:** `TripleBarrierCalculator` was added after the core migration (commit `276cff3`) as an injectable raw-dollar option, but it does not implement the intended dimensionless contract, its eventual outcome encoding remains unresolved, and the standard factory currently uses `FixedHorizonCalculator`. A trailing-stop outcome remains a future execution hypothesis, not a completed Phase 2 deliverable.

- [x] **Milestone 6: Information-Space Walk-Forward Validation (`engine_research/walk_forward_validator.py`)**
  - **The Thesis:** Changing the input timeline does not remove overfitting. Patterns must still earn their place on earlier observations and then survive a separate, unseen sequence of completed Information Bars.
  - **Tasks:**
    - [x] Rebuilt the chronological train/test split around synchronized bar and matrix-row sequences rather than clock-time dataframes.
    - [x] Preserved the legacy gate's 12-trigger minimum and standard-error-to-edge comparison. A 200-trigger ceiling constant exists but is not enforced by the active gate; none of these values has search-wide validation.
    - [x] Evaluated trained serial numbers on a later downstream slice and produced a legacy exploratory manifest with separate support, win-rate, and net-edge measurements. Phase 5 later identified missing purge, embargo, multiple folds, lockout, and search-wide correction.
  - **Later Evolution:** Phase 4 connected this completed validator to an episodic live heartbeat and permanent SQLite storage; those deployment concerns were not part of the Phase 2 migration.

### Phase 3: Robustness & Microstructural Integrity — CLOSED

*Focused on testing resilience to feed anomalies, bounding selected in-memory state, and adding operational health checks. `CLOSED` records the engineering work, not a guarantee of continuous stability.*

- [x] **Milestone: The Stochastic Stress Harness**
  - **The Thesis:** *Deterministic unit tests only catch anticipated logical errors. A dynamic, high-speed environment that generates many edge cases can surface additional breaking points before live deployment; it reduces unknowns but cannot guarantee systemic stability.*
  - **Tasks:**
    - [x] **Stochastic Fuzzer:** Implemented a Monte Carlo anomaly generator (`--fuzz` in `harness.py`) to inject non-finite prices, negative volumes, and liquidity vacuums into standard tick streams.
    - [x] **High-Speed Execution Pipeline:** Engineered the `--mode stress_test` execution path to bypass terminal I/O, routing fuzzed ticks directly into the active processor chain.

- [x] **Milestone: Resilience to Microstructural Noise**
  - **The Thesis:** *Financial data feeds are structurally unclean. Exchanges output corrupted packets, gaps, and sequencing errors. If the core math engine consumes this data without validation, it generates "Data Ghosts"—false state combinations born from bad inputs rather than market reality. The system must immunize its ingestion layer by treating all incoming websocket data as hostile.*
  - **Tasks:**
    - [x] **Fault-Tolerant Ingestion:** Refactored `process_tick` in `DynamicVolumeProcessor` to act as an asynchronous shock-absorber for malformed payloads.
    - [x] **Centralized Dead-Letter Telemetry:** Engineered `core_shared/system_logger.py` to decouple anomaly auditing, capturing raw payload failures in `telemetry.log` without degrading terminal render speeds.

- [x] **Milestone: Temporal Stagnation & Feed Health**
  - **The Thesis:** *Because volume-derived bars do not close on a clock, the bar stream alone cannot reveal a stalled feed. An external, time-aware supervisor can detect staleness and force an explicit integrity response; it cannot guarantee feed completeness or synchronization by itself.*
  - **Tasks:**
    - [x] **Watchdog Ingestion Monitor:** Implement an asynchronous heartbeat loop that continuously evaluates `last_tick_timestamp` against the system clock, raising a critical alert if data staleness exceeds the maximum acceptable latency threshold (e.g., 500ms).
    - **Note:** Through thorough unit testing with the harness test script, we found weak unit tests hence the creation of `tests\TESTING_STANDARDS.md` for dev's and AI's to adhere too.

- [x] **Milestone: State-Space Memory & Resource Lifecycle**
  - **The Thesis:** *Continuous ingestion pipelines theoretically run indefinitely without termination. If state-tracking objects (matrices, tick buffers) utilize unbounded dynamic arrays (e.g., Python `list`), the memory allocation will scale linearly until the operating system executes a fatal Out-Of-Memory (OOM) termination. System stability requires a strictly bounded, deterministic memory footprint.*
  - **Tasks:**
    - [x] **Ring Buffer Matrix Restructuring:** Refactor the core `MatrixBuilder` sink from an infinite `list` to a `collections.deque` with a strict `maxlen`, automatically flushing expired volume-bar states from RAM.
    - [x] **Object Lifecycle Audit:** Verify that all `RollingWelford` instances appropriately release stale references and maintain horizontal heap allocation during extended stress-test simulations.

- [x] **Milestone: Idempotent Rehydration & The Warm Boot**
  - **The Thesis:** *A restart destroys rolling memory, while restoring opaque serialized state can reintroduce stale assumptions. Replaying a causally ordered historical window through the same pipeline can reconstruct implemented state, provided the fetch is complete and overlap handling is correct; those conditions still require feed-integrity checks.*
  - **Tasks:**
    - [x] **Historical REST API Adapter:** Engineer a one-shot ingestion module (e.g., in `data_providers.py`) to query the broker for the exact trailing ticks/trades required to fully saturate the `RollingWelford` and `MatrixBuilder` Ring Buffers.
    - [x] **Idempotent Startup Sequence:** Modify the `harness.py` execution pipeline to run the historical REST payload through the `DynamicVolumeProcessor` at maximum CPU speed, seamlessly and automatically swapping to the live `asyncio` WebSocket stream the moment the historical timeline reaches the present millisecond.
  - **Later Integrity Note (Phase 5):** The Phase 5 data-contract audit found that provider sequence and trade identity were discarded, historical SIP timestamps were reduced to compatibility-millisecond precision, and the live overlap seam used timestamp-only logic. M1A preserves the provider evidence needed to investigate those boundaries; it does not repair the seam. M1B must re-establish historical/live replay ordering and overlap parity before confirmatory evidence is permitted.

### Phase 4: Live Deployment & The Leaderboard — CLOSED

**The Goal:** Transform the implemented prototype pipeline into a headless, continuously running daemon that mines exploratory patterns, calculates descriptive statistics, and stores its findings in a decoupled database. This phase established operations, not research validity.

- [x] **Milestone 1: Episodic Candidate Extraction (The Evaluation Heartbeat)**
  - **The Thesis:** The live ingestion stream cannot pause to evaluate many permutations tick-by-tick. The engine periodically snapshots its bounded memory and hands that data to the existing miner in an isolated background thread. The legacy train/test calculation produces exploratory candidate rows for storage; it does not prove out-of-sample edge.
  - **Tasks:**
    - [x] **The Evaluation Heartbeat:** Engineer a synchronous coordinator inside the live stream loop that counts completed Information Bars. Every $X$ bars (e.g., every 1,000 bars), it triggers an evaluation cycle without pausing the ingestion of new live ticks.
    - [x] **Non-Blocking Snapshot Handoff:** Build a mechanism to safely pull a `.snapshot()` from the `MatrixBuilder` (avoiding thread race conditions) and execute the `pattern_miner.py` and `walk_forward_validator.py` pipelines in a background thread (`asyncio.to_thread`), returning the legacy-named exploratory `AlphaManifest` dataframe.

- [x] **Milestone 2: Persistent Research Memory (The Decoupled Database)**
  - **The Thesis:** Synchronous disk writes can block ingestion. A separate bounded writer reduces that coupling and makes persistence health observable, while queue saturation and database failures still require explicit handling.
  - **Tasks:**
    - [x] **Storage Contract Integration:** Wire up the existing `SQLiteManifestAdapter` (from `database_adapter.py`) to act as the primary local persistence layer.
    - [x] **Asynchronous Batch Writer:** Engineer a non-blocking background worker (e.g., an `asyncio.Queue` with `run_in_executor`) that collects the pattern outputs from the Miner and flushes them to disk safely in batches, completely insulated from the high-speed live WebSocket thread.

- [x] **Milestone 3: The Headless Production Daemon**
  - **The Thesis:** The engine must run continuously on a remote server (or local machine) without human intervention. Terminal UI output (like the harness) is a bottleneck and a liability in production that steals CPU cycles from the math engine.
  - **Tasks:**
    - [x] **The Daemon Script (`main.py`):** Wire the entire pipeline (Live Provider + Warm Boot + Processors + Miner + Async Database Writer) into a single, headless executable script. This script must construct the primary `asyncio` event loop and explicitly manage the Walk-Forward Heartbeat coordinator.
    - [x] **Strict Telemetry Integration:** Wire the pipeline to route all outputs through the existing `core_shared/system_logger.py`, enforcing strict file-based rotating logging for critical state shifts and suppressing all `stdout` console printing. Also included the watchdog. (`core_shared\watchdog.py`)
    - [x] **Harness Clean-up (Pipeline Extraction):** Right now, `tools/harness.py` is a "God Object" doing too much: parsing CLI arguments, mocking fake data, running the live pipeline, managing background threads, etc. Because `main.py` will require the exact same pipeline initialization, we must extract the core pipeline construction into a shared module. This "shares the load" by shrinking both scripts, enforcing DRY (Don't Repeat Yourself) principles, and guaranteeing that our offline Monte Carlo harness is stress-testing the exact same code path used in live production.

- [x] **Milestone 4: The Decoupled Observer Interface**
  - **The Thesis:** The visual representation of the system must not impact its execution speed. A read-only interface exposes persisted exploratory rows and their last stored legacy statistics without touching the core engine. Parameterizing the data source also lets the UI monitor offline simulations without injecting simulated rows into the live database.
  - **Bonus:** A `rich` terminal UI can be opened over SSH to inspect exploratory candidate statistics without exposing a web port or sharing process state with the engine.
  - **Tasks:**
    - [x] **The Leaderboard Query:** Write a decoupled script that safely connects to the `SQLite` database in read-only mode, extracting and formatting permutations sorted by the legacy descriptive out-of-sample statistics.
    - [x] **The Parameterized Observer UI:** Create a simple terminal dashboard (e.g., using `rich` or `curses`) that periodically polls the database query. It must accept a target database path argument so it can instantly switch between watching live production data and offline simulation data.
  - **Later Integrity Note:** Observer and persistence “active” fields are legacy storage semantics. Upsert or rediscovery can set `is_active = 1`, but absence from a later exploratory manifest does not deactivate a row, and the flag does not establish current efficacy, economic validity, or Research-Validated status. See `RISK-P2-007`.

### Phase 5: Research Integrity & Falsification — ACTIVE

**The Goal:** Convert the working research pipeline into an adversarial laboratory that assumes every apparent winner may be luck. The engine may report a candidate only after its measurements are honest, the complete search has beaten a realistic null model, and the result survives costs and untouched future data. Finding no valid pattern is a successful outcome; when evidence is insufficient, the valid research decision is `NO_ACTION`.

- [x] **Immediate P1 Safety Repair: Lossless Bounded Live Ingestion (`data_stream.py`)**
  - **The Thesis:** A temporary market-data burst must not consume unlimited memory, but silently throwing away unseen trades would corrupt every bar that follows. The live buffer must slow the producer when full, preserve every accepted tick in order, and expose sustained overload instead of disguising it as valid research data.
  - **Tasks:**
    - [x] Separate the live ingestion-buffer contract from intentionally evicting mathematical rolling windows such as `RollingWelford`.
    - [x] Replace the live buffer's silent-eviction storage with a bounded `asyncio.Queue` and await capacity during provider ingestion.
    - [x] Record queue-capacity and backpressure telemetry while preserving warm-boot overlap filtering, batch consumption, and clean shutdown behavior.
    - [x] Add focused tests proving a full queue pauses ingestion, resumes in FIFO order, and loses no ticks.
  - **Boundary:** Backpressure absorbs temporary bursts; it cannot make a permanently slower consumer sustainable. Sustained overload or a provider disconnect remains a feed-integrity failure that must stop candidate generation and trigger recovery rather than permit silent gaps.
  - **Known Limitation:** Polygon now propagates pressure through a finite WebSocket message buffer. Alpaca's separate cross-thread message bridge remains unbounded and is tracked as `RISK-P1-003`; Alpaca sessions are not eligible for confirmatory research until that adapter is repaired and stress-tested.

- [x] **Preliminary Integrity Audit (Unnumbered Preparatory Work) — IMPLEMENTED; RESEARCH CLAIMS REMAIN EXPLORATORY**
  - **Status Note:** This implements the execution brief's “Milestone 0: Research-Integrity Baseline,” but it is intentionally not a numbered Phase 5 roadmap milestone.
  - **The Thesis:** Before choosing a better sampling rule, the repository must show what the current rule actually does and stop presenting prototype output as proven evidence.
  - **Tasks:**
    - [x] Narrow the controlled mission to a small, pre-registered set of trade-derived QQQ states tested for short-horizon direction after pessimistic costs.
    - [x] Separate implemented behavior, exploratory hypotheses, and Research-Validated claims across the README, white paper, protocol, backlog, ledger, and development history.
    - [x] Record `RISK-P0-005` and expose `DynamicVolumeProcessor.active_completion_threshold` as a read-only diagnostic without changing the formula.
    - [x] Add deterministic unit and standard-factory integration tests showing the 10-share bootstrap, 0.005-share next threshold, and one-trade-bar degeneration.
    - [x] Mark evaluator logs and observer presentation as exploratory while preserving legacy database/API schema identifiers.
  - **Decision Boundary:** No replacement Information-Bar formula, threshold, lookback, or overshoot policy was selected. Those scientific choices remain **Pending Audit**.

- [x] **Focused P1 Engineering-Integrity Repair (Unnumbered): Processor Input and Delivery Atomicity (`data_processors.py`) — IMPLEMENTED**
  - **The Thesis:** Invalid trade sizes must never alter a bar, and a completed bar is not safely committed until its downstream consumer accepts it. If delivery fails, the engine must stop visibly with construction state unadvanced rather than silently skipping evidence.
  - **Tasks:**
    - [x] Reject `NaN`, positive infinity, and negative infinity trade sizes before processor mutation, preserve zero-size behavior, and prove the next valid tick resumes from unchanged state (`RISK-P1-005`).
    - [x] Make synchronous and asynchronous sink failures raise a fatal delivery error without entering the invalid-tick/drop path or advancing the completed bucket, `bar_id`, rolling-volume reference, next threshold, or processed pulse; latch the processor until restart and verify successful delivery commits local state exactly once (`RISK-P1-006`).
  - **Evidence Status:** Implemented engineering behavior verified by deterministic tests; not Research-Validated evidence, not a research trial, and not the start of Milestone 1.

- [ ] **Ongoing Governance Prerequisite: Research Constitution & Trial Accountability (`RESEARCH_VALIDATION_PROTOCOL.md`, `RESEARCH_TRIAL_LEDGER.md`)**
  - **The Thesis:** If rules change after results are visible, the test can quietly become designed around the desired answer. Every required decision and every executed attempt must be frozen and remembered before evidence can be confirmatory.
  - **Tasks:**
    - [x] Create the validation protocol, consequence-ranked backlog, and append-only trial ledger.
    - [ ] Resolve each **Pending Audit** decision needed for the first experiment without choosing values from observed profitability.
    - [ ] Freeze a small complexity budget: QQQ trades-only input, pairs/triplets, and one generic discovery label.
    - [ ] Mark every pre-Phase-5 result exploratory and preserve every actually executed alternative or rerun in its declared search family.
    - [ ] Do not register `RVA-0001` until the bar, readiness, label, cost, null, fold, and data contracts required by the protocol are frozen.

- [ ] **Milestone 1 — Information-Bar Research Contract (`data_stream.py`, `data_providers.py`, queue transport, Warm Boot inputs, `data_processors.py`, pipeline configuration, diagnostics)**
  - **The Thesis:** Every later conclusion is built on the rows the bar constructor creates. If those rows collapse into accidental one-trade snapshots, the engine is measuring a different experiment than the one we think we designed.
  - **Research Design Principle:** Start small, establish that the representation/research pipeline behaves honestly, and expand only when evidence or a specific diagnosed failure mode justifies additional complexity.
  - [x] **M1A — Trade-Event Evidence Preservation — IMPLEMENTED**
    - **The Thesis:** The engine cannot make honest later decisions about a trade if ingestion has already erased what the provider reported. Preserve the evidence first, while keeping it isolated from the mathematics until the research policy decides whether any part of it matters.
    - **Tasks:**
      - [x] Retain current common processing fields `p`, `s`, and `t`, and place provider identity, ingestion source, and a deep-copied individual trade record in an isolated `provider_evidence` area when supplied.
      - [x] For Massive/Polygon trades, preserve provider-native identity, timestamp precision, sequence, exact additional size representations, conditions, corrections, venue/TRF provenance, and unknown future individual-trade fields without manufacturing absent values or interpreted booleans.
      - [x] Carry provider evidence through extraction, normalization, `TickDeque`, the live consumer, Warm Boot inputs, and the `DynamicVolumeProcessor` input boundary without changing FIFO, capacity, backpressure, shutdown, or current compatibility mathematics.
      - [x] Prove with deterministic regression tests that provider evidence does not enter completed sampling rows, transformer packets, matrix columns, or candidate features and does not change bar or downstream mathematical output for identical compatibility values.
    - **Boundary:** This implements an in-memory evidence-preservation boundary only. The implemented envelope is currently populated only by the Massive/Polygon live and historical trade adapters; Alpaca remains on the compatibility-only Phase 2 path and is outside M1A. This does not freeze the complete data contract, authorize provider metadata as a feature, interpret conditions, select eligibility or sampling rules, repair ordering/overlap behavior, or create durable provider-event storage.
  - [ ] **M1B — Historical Ordering & Warm-Boot Seam**
    - **The Thesis:** Preserving timestamps, sequence, and identity makes a trustworthy replay possible, but the engine still needs an explicit rule for reconstructing what could have been known and for separating true overlap from a different trade at the same time.
    - [x] **First-Step Diagnostic — Live/Historical Seam-Parity Probe (`tools/m1b_massive_seam_probe.py`) — IMPLEMENTED**
      - **The Thesis:** Before changing replay behavior, save what the live adapter actually presented and compare that same bounded period with later historical evidence. A disagreement, an ambiguous match, or history that is not available yet must remain visible instead of being hidden by a convenient ordering rule.
      - **Tasks:**
        - [x] Implement capture mode to write a reusable, versioned JSON artifact containing each provider-native Massive trade record in observed adapter/FIFO order with a diagnostic capture index; do not reorder the capture or persist credentials and unrelated provider messages.
        - [x] Implement compare mode to fetch the corresponding Massive historical REST window later, preserve unknown provider-native trade fields, and compare scoped identity plus the supplied SIP time, participant time, sequence, quantity representations, conditions, venue/TRF provenance, and correction evidence without manufacturing absent values or semantic equivalence.
        - [x] Implement analyses for same-millisecond collisions, sequence gaps/decreases/duplicates, identity collisions, native representation mismatches, correction-bearing history, and whether historical evidence can reproduce observed live order.
        - [x] Keep `HISTORICAL OVERLAP NOT YET AVAILABLE` distinct from a completed parity analysis so the same capture can be compared again after historical coverage becomes available.
        - [x] Add deterministic offline fixtures for capture order, time/sequence disagreement, scoped identity, native value/type parity, corrections, availability, deterministic reruns, and unchanged production Warm Boot behavior.
      - **Boundary:** This is a provider-specific evidence diagnostic, not real QQQ market evidence, a provider-universal contract, a research trial, the future general provider-evidence archive, or a repaired seam. It does not choose the canonical clock, production order, tie-break, sequence semantics, deduplication identity, condition policy, or correction policy; production Warm Boot sorting and timestamp-only overlap filtering remain unchanged.
    - [x] **Empirical Seam-Evidence Checkpoint — 2026-08-17 / 2026-08-18 — EVIDENCE CROSS-CHECKED**
      - **Purpose:** Challenge whether later Massive historical REST evidence can reproduce the identity and ordering evidence actually observed through the live Massive interface before installing any production Warm Boot ordering or deduplication rule. This checkpoint tests the provider seam; it is engineering/research-method characterization, not a registered alpha-research trial.
      - **Evidence Collected:**
        - 2026-08-17: 500 captured QQQ live trades covering approximately 15:48:05.150–15:48:32.950 ET market time, with a later historical REST comparison over the same captured SIP-millisecond window.
        - 2026-08-18: 500 captured QQQ live trades covering approximately 10:48:19.846–10:48:33.563 ET market time, providing a deliberately different regular-session replication.
        - Both primary comparison reports were subsequently checked by the independent read-only `tools/m1b_verify_report.py` verifier.
        - The independent verifier has deterministic hand-checkable fixtures for perfect correspondence, sequence contradiction, same-millisecond ordering contradiction, boundary-only historical extras, strict-interior extras, native conditions-array ordering differences, missing evidence, identity cardinalities, and deliberately corrupted report counters.
      - **Frozen Evidence Artifacts:**
        - `artifacts/qqq-m1b-capture-2026-08-17.json`
          - SHA-256: `a7f860d4eb6e1e821b37ab49194459fffe4b39ab8ce8cf8d72f68d737120d978`
        - `artifacts/qqq-m1b-report-2026-08-17-01.json`
          - SHA-256: `7793328d73794b395f7185a9554a9dc3c8a836ee4e54b1b19d88f5ee2225102e`
        - `artifacts/qqq-m1b-capture-2026-08-18-midmorning.json`
          - SHA-256: `a96f3c761f3c81c2acd298204eb24071532131cd36583c7a411f2acff0fa7ac7`
        - `artifacts/qqq-m1b-report-2026-08-18-midmorning-01.json`
          - SHA-256: `48f75b1bf995861d3dc67ac881c1af32524568a612e8b1590950a3d6f368e902`
        - These JSON artifacts remain local/generated evidence rather than Git-tracked source. The hashes bind this development record to the exact evidence files used for the conclusions below.
      - **Verified Findings:**
        - Across both captures, 1,000 / 1,000 captured live trades formed unambiguous one-to-one candidate identity matches with historical evidence.
        - Across those matches, 1,000 / 1,000 live `q` values equaled historical REST `sequence_number`; no sequence contradiction or missing sequence evidence was observed.
        - 1,000 / 1,000 matched live SIP-millisecond values equaled historical `sip_timestamp // 1_000_000`; no SIP-time contradiction was observed.
        - The 2026-08-17 sample contained 66 complete live same-millisecond collision buckets; historical SIP-nanosecond order and historical sequence order reproduced observed live FIFO in all 66.
        - The 2026-08-18 sample contained 97 live collision buckets. Ninety-six complete buckets reproduced live FIFO with zero ordering contradictions. One final-millisecond bucket was boundary-clipped/incomplete because the fixed 500-event capture ended inside that timestamp bucket.
        - The 2026-08-18 REST comparison contained three historical events not present in the 500-event live capture. All three were confined to the final captured SIP millisecond; zero unmatched historical records occurred strictly inside the captured interval.
        - Each 500-trade sample contained exactly two native record-field mismatches. All four mismatches across both samples were the same conditions-array ordering difference: live `[10, 2, 41]` versus historical `[2, 10, 41]`. No policy decision is inferred from this difference.
        - No correction-bearing historical records were observed in either sample, so correction behavior remains empirically unresolved.
        - The independent verifier reproduced the persisted factual report calculations for both evidence pairs and returned `REPORT CONSISTENCY: VERIFIED`. Its scope is arithmetic over persisted evidence; it does not independently authenticate provider REST retrieval completeness or decide whether M1B passes.
      - **Interpretation:** These two materially different regular-session samples provide strong bounded empirical support that Massive historical evidence can reproduce the observed identity and ordering of captured live QQQ trades in the cases exercised. They do not prove universal provider behavior.
      - **Sufficiency Decision:** Untargeted additional 500-trade replication stops here. More ordinary captures are not justified merely to increase sample count. Additional empirical probing should occur only if a specific unresolved production failure mode requires it.
      - **Warm Boot Contract Note:** A seam window cannot assume that the first or last timestamp bucket is complete merely because its timestamp lies inside the requested interval. Capture or query boundaries can clip a timestamp bucket, so boundary-only count differences must remain distinguishable from strict-interior missing, duplicate, or unmatched evidence.
      - **Still Unresolved:** Production handling of corrections, reconnects, sequence reset/decrease/duplicate or missing-sequence cases, final overlap identity semantics, condition semantics, and conservative behavior when required evidence is incomplete remain to be frozen and tested.
      - **Decision Consequence:** M1B now moves from empirical characterization to an explicit production seam decision contract. Production Warm Boot behavior remains unchanged until that contract is reviewed, frozen, implemented, and deterministically tested.
    - **Tasks:**
      - [ ] Freeze the canonical observation/replay clock and its resolution without inventing precision the provider did not supply.
      - [ ] Decide and test ordering and tie-break behavior, including sequence reset, gap, duplicate, decrease, and reconnect semantics.
      - [ ] Replace timestamp-only historical/live overlap assumptions with a frozen identity and deduplication contract, then prove replay parity at the Warm Boot seam.
  - [ ] **M1C — Sampling-Row Time / Integrity Metadata**
    - **The Thesis:** A completed row must retain enough honest context to reveal duration, session changes, gaps, and report-integrity boundaries without silently turning that context into a predictive feature.
    - **Tasks:**
      - [ ] Define which time and integrity metadata belongs on a completed sampling row and which provider evidence must stop at the processor boundary.
      - [ ] Keep missing, late, corrected, session, and gap states distinguishable without choosing trade-eligibility policy or translating provider conditions into convenient booleans.
      - [ ] Add deterministic diagnostics for wall-clock duration, session boundaries, feed gaps, corrections, and large atomic trades before interpreting downstream output.
  - [ ] **M1D — Small Sampling Comparison & Acceptance Rule**
    - **The Thesis:** The replacement sampling rule must be selected because it creates stable, causal, interpretable rows—not because one attempted construction happens to produce the most attractive candidates.
    - **Tasks:**
      - [ ] Define a versioned sampling specification, including required inputs, threshold state, session behavior, trade corrections, feed gaps, and whole-trade overshoot semantics.
      - [ ] Keep operational safety bounds such as queue capacity/backpressure separate from research representation choices such as construction and threshold.
      - [ ] Begin with a deliberately small proposed comparison family: a clock-time baseline, fixed-volume sampling, and potentially fixed-dollar-volume sampling. These remain proposals, not frozen decisions or parameter values.
      - [ ] Defer adaptive-volume, entropy, imbalance, run-bar, and other specialized constructions unless evidence or a specifically diagnosed failure mode later justifies the added complexity.
      - [ ] Count every construction actually executed, and compare the initial family using outcome-independent representation and integrity diagnostics—not by selecting whichever construction produces the most profitable candidates.
      - [ ] Require positive/finite thresholds, causal updates, deterministic results for identical streams, and no unintended sub-unit/one-trade collapse unless the frozen contract explicitly permits it.
      - [ ] Examine what one completed row represents; whether construction is deterministic and causal; whether it collapses into one-trade rows; how volume, trade count, wall-clock duration, and overshoot are distributed; how behavior changes across sessions and around the open/close; whether gaps and corrections remain observable; and how large atomic trades affect boundaries.
      - [ ] Define an acceptance/abandonment rule from representation and data-integrity properties before candidate outcomes are inspected.
  - **Pending Audit:** The final bar family, formula, parameters, and overshoot/session policies require research input; this roadmap does not select them.

- [ ] **Milestone 2: Honest Feature Readiness (`data_transformers.py`, `engine_research/matrix_builder.py`)**
  - **The Thesis:** Missing history is not a normal market condition. The engine must wait for a feature to become ready instead of turning absence into a fake baseline signal.
  - **Tasks:**
    - [ ] Represent an unwarmed feature as unavailable with explicit readiness metadata—not as the valid Z-score `0.0`.
    - [ ] Distinguish warm-up, zero variance, invalid input, and a genuine baseline observation in the transformer-to-matrix contract.
    - [ ] Permit a combination only when every constituent feature is ready, and compute support from eligible observations only.
    - [ ] Make feature/standardization horizons explicit without treating horizon selection as free evidence; every executed horizon set belongs to the trial family.
    - [ ] Add staggered-readiness and zero-variance tests that would catch synthetic baseline activations.

- [ ] **Milestone 3: Dimensionless, Causal Triple Barrier (`engine_research/pattern_miner.py`)**
  - **The Thesis:** A percentage move should mean the same thing at different nominal prices. Otherwise outcome magnitudes can reflect nominal price scale rather than repeatable market behavior.
  - **Tasks:**
    - [ ] Replace raw dollar-difference volatility with a strictly historical log/percentage-return estimator.
    - [ ] Construct proportional upper/lower barriers and exclude unresolved trailing-edge activations.
    - [ ] Separate feature horizons, volatility estimation, forward exhaustion, and evaluator windows into narrow configuration fields.
    - [ ] Define a percentage-unit volatility floor separately from the economic cost gate; do not substitute an unresolved round-trip cost for volatility.
    - [ ] Define cost units and entry timing before interpreting labels economically.
    - [ ] Prove scale invariance, causality, zero-volatility behavior, path ordering, and trailing-edge exclusion with deterministic tests.

- [ ] **Milestone 4: Independent Event Boundaries (`pattern_miner.py`, `walk_forward_validator.py`, persistence identities)**
  - **The Thesis:** Several snapshots of the same move are not several independent proofs. Each event must resolve once, and later evaluation episodes must not recycle it as fresh evidence.
  - **Tasks:**
    - [ ] Enforce per-serial lockout from accepted activation through barrier resolution/exhaustion.
    - [ ] Store stable activation, resolution, and evidence-window identities.
    - [ ] Exclude unresolved trailing-edge events rather than labeling partial paths neutral.
    - [ ] Prevent overlapping evaluation snapshots from persisting the same resolved activation more than once.
    - [ ] Add adversarial tests for repeated bars, different serials, resolution boundaries, and replayed snapshots.

- [ ] **Milestone 5: Purged Multi-Fold Walk-Forward Falsification**
  - **The Thesis:** One favorable period can flatter a fragile pattern, and future label paths can leak across a simple split. Candidates must face several later periods under rules that stay fixed.
  - **Tasks:**
    - [ ] Replace the fixed 70/30 split with several chronological walk-forward folds.
    - [ ] Purge training activations whose paths reach a validation fold and embargo following rows by at least the maximum label horizon.
    - [ ] Preserve rolling warm-up state without allowing warm-up rows to contribute labels or selection across a boundary.
    - [ ] Freeze features, labels, costs, and gates before folds run; any change creates a new trial family.
    - [ ] Report every fold, worst fold, dispersion, event coverage, and dependence on period/bar construction.
    - [ ] Keep the sealed holdout inaccessible throughout fold design.

- [ ] **Milestone 6: Search-Wide Empirical Null & Multiple-Testing Gate**
  - **The Thesis:** The more ideas the engine tries, the more convincing accidents it will manufacture. A winner must beat the luckiest useless result produced by the complete search, not a pattern viewed alone.
  - **Tasks:**
    - [ ] Pre-register a block-permutation/bootstrap method that breaks feature-to-future relationships while retaining declared serial dependence.
    - [ ] Run the production-equivalent construction, feature, mining, labeling, and fold pipeline for every null replicate.
    - [ ] Include every executed bar, horizon, bucket, label, dataset, and human/AI-requested rerun in the declared experiment family.
    - [ ] Derive graduation from null maximum statistics and report the family-wise false-positive rate; defer FDR.
    - [ ] Validate calibration with pure-noise and planted-signal fixtures and record power as well as false positives.
    - [ ] Reassess the 12-trigger minimum, unenforced 200-trigger ceiling, and legacy `SE <= 0.20 × |Net Edge|` rule rather than treating them as universal truths.
    - [ ] Fail closed when null artifacts, seeds, search size, protocol hash, or pipeline version do not match the candidate run.

- [ ] **Milestone 7: Execution-Aware Economic Reality Gate**
  - **The Thesis:** A directional label is not a profitable trade. A candidate matters only if it survives a pessimistic, causally executable estimate of entry, exit, and total cost.
  - **Tasks:**
    - [ ] Define one generic, non-optimized discovery entry/exit convention and keep execution-policy optimization outside discovery.
    - [ ] Use the first causally available price after activation rather than assuming the completed activation close was fillable.
    - [ ] Define and unit-test spread proxy, friction, fees, slippage, and latency without pretending trades-only data observed quotes.
    - [ ] Report net return, turnover, exposure, drawdown, uncertainty, event count, and fold results.
    - [ ] Compare with cash, matched random entries, unconditional same-horizon direction, simple pre-registered baselines, and passive QQQ context.
    - [ ] Reject candidates that cannot clear pessimistic round-trip costs by the frozen margin.

- [ ] **Milestone 8: Trial & Run Manifest Automation**
  - **The Thesis:** A protocol cannot protect us if important details are copied by hand or favorable reruns overwrite failures. The system must make every experiment reconstructable and every attempt permanent.
  - **Tasks:**
    - [ ] Generate immutable trial/run manifests before execution with data, code, dirty-patch, protocol, bar, feature, label, cost, fold, null, seed, metric, and threshold identities.
    - [ ] Refuse confirmatory execution when required fields remain unresolved or hashes cannot be reproduced.
    - [ ] Assign immutable run IDs to retries and unchanged-parameter reruns; preserve their reason and sibling relationships.
    - [ ] Persist complete null/candidate/fold artifacts, failures, deviations, and holdout access without best-run filtering.
    - [ ] Attach evidence-status metadata to exploratory candidate records while preserving legacy schema compatibility deliberately.

- [ ] **Milestone 9: Sealed Holdout Confirmation**
  - **The Thesis:** The final untouched period is a one-use exam. Once inspected and used to change the system, it becomes research data and cannot confirm the changed thesis.
  - **Tasks:**
    - [ ] Quarantine an immutable QQQ holdout with timestamps, content hash, access record, and frozen code/protocol identity.
    - [ ] Treat 30 trading days as provisional; require pre-registered independent-event and condition-coverage sufficiency before release.
    - [ ] Run the frozen system once and publish all candidates and aggregate results, including failures and `NO_ACTION`.
    - [ ] Apply the abandonment rule: candidates that pass prior gates but consistently lose after costs reject the current trades-only QQQ thesis.
    - [ ] Never debug, tune, calibrate the null, choose a threshold, or design folds on the holdout.
    - [ ] Relabel the viewed period as ordinary research data and require a new future holdout for a changed thesis.

- [ ] **Milestone 10: Forward Paper Observation & Research Handoff**
  - **The Thesis:** Historical survival still does not show that live data quality and fill assumptions behave as expected. Candidates must operate without capital and without quiet retuning before a separate execution system can review them.
  - **Tasks:**
    - [ ] Publish only versioned contracts that passed all prior frozen gates; the valid empty output remains `NO_ACTION`.
    - [ ] Observe forward paper signals with shadow fills, data-integrity/cost telemetry, and no capital allocation.
    - [ ] Pre-register duration, independent events, degradation rules, suspension/reactivation policy, and kill criteria.
    - [ ] Treat any rule change as a new trial that restarts the applicable validation sequence.
    - [ ] Keep trailing stops, disappearance exits, sizing, portfolios, and continuous-regime exposure in a separate execution research family.
    - [ ] Require explicit human review of the frozen evidence package before any future execution engine can consume a candidate; Phase 5 authorizes no live trading.
