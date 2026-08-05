# Development Log & Architectural Evolution

To defend against architectural drift and provide clear context for future codebase audits, the development *roadmap* is explicitly decoupled into historical foundational *phases/Milestones/tasks* and the current active production track.

## Architectural Baseline (Historical Context)

- [x] **Milestone 1:** Abstract Combinatorial Configuration Engine (`config.py`)
- [x] **Milestone 2:** Dynamic Data Normalizer & Rolling Z-Score Module
- [x] **Milestone 3:** In-Memory Binary Matrix Builder (`matrix_builder.py`)
- [x] **Milestone 4:** Frequent Itemset Calculation Loop & Leaderboard Ranking (`pattern_miner.py`)
- [x] **Milestone 5:** Forward-Testing Walk-Forward Verification & Variance-Driven Statistical Guardrails (`walk_forward_validator.py`)

## Phase/Milestones Log

### Phase 1: The Legacy Foundation (The Retail Blueprint) — CLOSED

*This phase proved that the complete research loop could work end to end: describe a large feature universe, normalize market observations, convert them into comparable states, discover recurring combinations, and challenge those combinations on later data. It used conventional clock-time OHLCV bars and retail indicators; Phase 2 later replaced those inputs without discarding the research loop itself.*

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
  - **The Thesis:** The miner cannot efficiently compare an unlimited range of continuous values. Turning normalized observations into consistent true/false states creates a finite grid where many conditions can be tested together without inventing a story for each one.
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

*This phase replaced the clock-time research inputs with one sequential Information-Space pipeline. Raw trades now close bars by activity, rolling transforms describe each completed bar across several information lookbacks, and every downstream component shares the same `bar_id` timeline. The Phase 1 discovery and validation loop survived, but its data contract was rebuilt.*

- [x] **Milestone 1: Vendor-Neutral Trade Ingestion (`data_stream.py`, `data_providers.py`)**
  - **The Thesis:** Research logic should not depend on one data vendor or block while waiting for the next market message. Separating the feed from the rest of the engine lets the same pipeline consume live, historical, or simulated trades without rewriting its mathematics.
  - **Tasks:**
    - [x] Defined a common asynchronous trade-stream contract and normalized provider payloads into a shared tick shape.
    - [x] Added Polygon and Alpaca provider adapters while keeping authentication, subscription, and vendor-specific parsing outside the research engine.
    - [x] Routed normalized ticks through the `TickDeque` queue abstraction and processor interface so ingestion and downstream work could advance independently; the abstraction supports an optional capacity bound, although the current live entry points do not configure one.

- [x] **Milestone 2: Adaptive Information-Bar Construction (`data_processors.py`)**
  - **The Thesis:** A minute can contain either a flood of trading or almost nothing, yet a clock-time candle treats both as equal observations. Closing a bar after the market supplies enough activity gives every row a more comparable amount of information.
  - **Tasks:**
    - [x] Replaced fixed time-bar aggregation with `DynamicVolumeProcessor`, which groups validated trades into sequential Information Bars.
    - [x] Used rolling Welford statistics to derive the active volume threshold from the stream instead of requiring a permanently hand-tuned bar size.
    - [x] Emitted synchronized bar records containing price movement, signed volume/imbalance, tick activity, and stable `bar_id` values for downstream joins.

- [x] **Milestone 3: Multi-Scale Statistical Transformation (`data_transformers.py`)**
  - **The Thesis:** The engine needs to recognize whether the newest bar is ordinary or extreme across both short and longer memories. Comparing each feature with its own recent history produces unitless states that remain meaningful as price level and market activity change.
  - **Tasks:**
    - [x] Implemented `RollingStatisticalTransformer` to consume completed Information Bars rather than raw clock-time OHLCV frames.
    - [x] Calculated rolling Z-scores for price velocity, signed-volume imbalance, and tick activity across configurable information lookbacks.
    - [x] Emitted a complete packet on every bar, using neutral `0.0` states while a lookback warms or has zero variance so downstream row alignment remains intact.

- [x] **Milestone 4: Streaming State-Space Matrix (`engine_research/matrix_builder.py`, `core_shared/config.py`)**
  - **The Thesis:** Continuous statistical readings still need a stable yes/no vocabulary before combinations can be counted. Applying the same fixed buckets to every completed packet turns a changing market into a deterministic state grid without reintroducing clock-time alignment problems.
  - **Tasks:**
    - [x] Replaced the legacy multi-timeframe dataframe builder with a streaming `MatrixBuilder` that accepts one Z-score packet at a time.
    - [x] Mapped each configured Z-score key through the shared bucket definitions and generated deterministic binary feature names.
    - [x] Preserved `bar_id` synchronization, rejected malformed or non-finite inputs, and exposed matrix rows in append order for mining and validation.
  - **Later Evolution:** Phase 3 bounded this append-only storage with a ring buffer; the Information-Space row contract established here remains current.

- [x] **Milestone 5: Information-Space Pattern Discovery (`engine_research/pattern_miner.py`)**
  - **The Thesis:** The move away from clocks only matters if pattern discovery evaluates conditions on the same information timeline. Mining synchronized pairs and triplets preserves the original unbiased search while making every activation refer to a completed, comparable market event.
  - **Tasks:**
    - [x] Reworked `FrequentPatternMiner` to join completed bars and binary states by `bar_id` and reject missing, duplicate, or misaligned rows.
    - [x] Exhaustively evaluated supported feature pairs and triplets, assigned stable serial numbers, and ranked them by forward return, win rate, and support.
    - [x] Introduced an injectable forward-outcome contract so the discovery engine would not be permanently coupled to one labeling method.
  - **Later Evolution:** `TripleBarrierCalculator` was added after the core migration (commit `276cff3`) and now supplies volatility-scaled path labels. A trailing-stop outcome calculator remains a possible future plug-in, not a completed Phase 2 deliverable.

- [x] **Milestone 6: Information-Space Walk-Forward Validation (`engine_research/walk_forward_validator.py`)**
  - **The Thesis:** Changing the input timeline does not remove overfitting. Patterns must still earn their place on earlier observations and then survive a separate, unseen sequence of completed Information Bars.
  - **Tasks:**
    - [x] Rebuilt the chronological train/test split around synchronized bar and matrix-row sequences rather than clock-time dataframes.
    - [x] Preserved the adaptive graduation gate: at least 12 triggers, rejection at 200 unstable triggers, and standard error no greater than 20% of absolute net edge.
    - [x] Evaluated trained serial numbers on the untouched downstream slice and produced an out-of-sample manifest with separate support, win-rate, and net-edge measurements.
  - **Later Evolution:** Phase 4 connected this completed validator to an episodic live heartbeat and permanent SQLite storage; those deployment concerns were not part of the Phase 2 migration.

### Phase 3: Robustness & Microstructural Integrity — CLOSED

*Focusing on immunizing the pipeline against exchange-level anomalies, bounding the system's hardware resource footprint, and verifying continuous 24/7 structural stability.*

- [x] **Milestone: The Stochastic Stress Harness**
  - **The Thesis:** *Deterministic unit tests only catch anticipated logical errors. To guarantee systemic stability, the engine requires a dynamic, high-speed execution environment capable of generating infinite edge-cases. By engineering a pluggable stress-tester that bombards ingestion modules with millions of poisoned, fuzzed ticks at maximum CPU throughput, we mathematically surface breaking points prior to live deployment.*
  - **Tasks:**
    - [x] **Stochastic Fuzzer:** Implemented a Monte Carlo anomaly generator (`--fuzz` in `harness.py`) to inject non-finite prices, negative volumes, and liquidity vacuums into standard tick streams.
    - [x] **High-Speed Execution Pipeline:** Engineered the `--mode stress_test` execution path to bypass terminal I/O, routing fuzzed ticks directly into the active processor chain.

- [x] **Milestone: Resilience to Microstructural Noise**
  - **The Thesis:** *Financial data feeds are structurally unclean. Exchanges output corrupted packets, gaps, and sequencing errors. If the core math engine consumes this data without validation, it generates "Data Ghosts"—false state combinations born from bad inputs rather than market reality. The system must immunize its ingestion layer by treating all incoming websocket data as hostile.*
  - **Tasks:**
    - [x] **Fault-Tolerant Ingestion:** Refactored `process_tick` in `DynamicVolumeProcessor` to act as an asynchronous shock-absorber for malformed payloads.
    - [x] **Centralized Dead-Letter Telemetry:** Engineered `core_shared/system_logger.py` to decouple anomaly auditing, capturing raw payload failures in `telemetry.log` without degrading terminal render speeds.

- [x] **Milestone: Temporal Stagnation & Feed Health**
  - **The Thesis:** *Because Information-Space (Volume Bars) is completely decoupled from chronological time, the engine possesses no intrinsic temporal awareness. If the raw websocket feed silently stalls or drops, the pipeline will infinitely await the next tick without raising an error. The system requires an external, time-aware supervisor to guarantee its market view remains synchronized with the live exchange.*
  - **Tasks:**
    - [x] **Watchdog Ingestion Monitor:** Implement an asynchronous heartbeat loop that continuously evaluates `last_tick_timestamp` against the system clock, raising a critical alert if data staleness exceeds the maximum acceptable latency threshold (e.g., 500ms).
    - **Note:** Through thorough unit testing with the harness test script, we found weak unit tests hence the creation of `tests\TESTING_STANDARDS.md` for dev's and AI's to adhere too.

- [x] **Milestone: State-Space Memory & Resource Lifecycle**
  - **The Thesis:** *Continuous ingestion pipelines theoretically run indefinitely without termination. If state-tracking objects (matrices, tick buffers) utilize unbounded dynamic arrays (e.g., Python `list`), the memory allocation will scale linearly until the operating system executes a fatal Out-Of-Memory (OOM) termination. System stability requires a strictly bounded, deterministic memory footprint.*
  - **Tasks:**
    - [x] **Ring Buffer Matrix Restructuring:** Refactor the core `MatrixBuilder` sink from an infinite `list` to a `collections.deque` with a strict `maxlen`, automatically flushing expired volume-bar states from RAM.
    - [x] **Object Lifecycle Audit:** Verify that all `RollingWelford` instances appropriately release stale references and maintain horizontal heap allocation during extended stress-test simulations.

- [x] **Milestone: Idempotent Rehydration & The Warm Boot**
  - **The Thesis:** *The engine calculates unitless states using trailing samples (e.g., 100-bar lookback for Z-scores). If the server crashes, this rolling memory is destroyed. Persisting state to disk (SQLite/JSON) introduces severe risks of injecting stale, "poisoned" data upon restart. Instead, the system must utilize strictly Stateless Idempotency: it boots completely blank, fetches the requisite trailing historical ticks via REST API, and fast-forwards them through the mathematical pipeline to natively reconstruct its exact view of reality before opening the live stream.*
  - **Tasks:**
    - [x] **Historical REST API Adapter:** Engineer a one-shot ingestion module (e.g., in `data_providers.py`) to query the broker for the exact trailing ticks/trades required to fully saturate the `RollingWelford` and `MatrixBuilder` Ring Buffers.
    - [x] **Idempotent Startup Sequence:** Modify the `harness.py` execution pipeline to run the historical REST payload through the `DynamicVolumeProcessor` at maximum CPU speed, seamlessly and automatically swapping to the live `asyncio` WebSocket stream the moment the historical timeline reaches the present millisecond.

### Phase 4: Live Deployment & The Leaderboard — CLOSED

**The Goal:** Transform the mathematically sound pipeline into a headless, continuously running production daemon that mines patterns, calculates statistical edges, and safely stores its findings into a permanent, decoupled database.

- [x] **Milestone 1: Episodic Alpha Extraction (The Walk-Forward Heartbeat)**
  - **The Thesis:** The live ingestion stream cannot pause to evaluate millions of mathematical permutations tick-by-tick without crashing the websocket. To bridge the gap between raw matrix data and the permanent database, the engine must extract alpha episodically. It will periodically take a "snapshot" of its short-term memory (the 10,000-bar Ring Buffer) and hand that data off to the existing Pattern Miner in a completely isolated background thread. The Miner will run a rigid Walk-Forward validation (Train/Test split) over the snapshot, extracting only the patterns that prove out-of-sample statistical edge, and yield them for database storage.
  - **Tasks:**
    - [x] **The Evaluation Heartbeat:** Engineer a synchronous coordinator inside the live stream loop that counts completed Information Bars. Every $X$ bars (e.g., every 1,000 bars), it triggers an evaluation cycle without pausing the ingestion of new live ticks.
    - [x] **Non-Blocking Snapshot Handoff:** Build a mechanism to safely pull a `.snapshot()` from the `MatrixBuilder` (avoiding thread race conditions) and execute the `pattern_miner.py` and `walk_forward_validator.py` pipelines in a background thread (`asyncio.to_thread`), returning the surviving out-of-sample `AlphaManifest` dataframe.

- [x] **Milestone 2: Institutional Memory (The Decoupled Database)**
  - **The Thesis:** The engine processes data at lightning speed. If it pauses to write its discoveries to a hard drive, the live market data will pile up and crash the system. Therefore, the engine's long-term pattern evidence must be permanently stored locally in a completely decoupled, background manner. This lightweight local memory ensures the engine never bottlenecks, while acting as an independent node that can later be synced to a central PostgreSQL brain.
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
  - **The Thesis:** The visual representation of the system must not impact its execution speed. A read-only interface provides human insight into the live edge without touching the core engine. By parameterizing the data source, this same UI can safely monitor offline Monte Carlo stress tests without risking the injection of fake simulated data into the live production database.
  - **Bonus:** By using a `rich` Terminal UI, we can just SSH into the server, type python `tools/observer.py`, watch the edge accumulate in real-time, and close the window when you're done. Zero open ports, zero web servers, and negligible CPU footprint. Frontend doesn't matter, and it saves resources. (looks good too)
  - **Tasks:**
    - [x] **The Leaderboard Query:** Write a decoupled script that safely connects to the `SQLite` database in read-only mode, extracting and formatting the top permutations sorted by out-of-sample statistical significance.
    - [x] **The Parameterized Observer UI:** Create a simple terminal dashboard (e.g., using `rich` or `curses`) that periodically polls the database query. It must accept a target database path argument so it can instantly switch between watching live production data and offline simulation data.

### Phase 5: Research Integrity & Falsification — ACTIVE

**The Goal:** Convert the working research pipeline into an adversarial laboratory that assumes every apparent winner may be luck. The engine may report a candidate only after its measurements are honest, the complete search has beaten a realistic null model, and the result survives costs and untouched future data. Finding no valid pattern is a successful outcome; the system must remain inactive when evidence is insufficient.

- [x] **Immediate P1 Safety Repair: Lossless Bounded Live Ingestion (`data_stream.py`)**
  - **The Thesis:** A temporary market-data burst must not consume unlimited memory, but silently throwing away unseen trades would corrupt every bar that follows. The live buffer must slow the producer when full, preserve every accepted tick in order, and expose sustained overload instead of disguising it as valid research data.
  - **Tasks:**
    - [x] Separate the live ingestion-buffer contract from intentionally evicting mathematical rolling windows such as `RollingWelford`.
    - [x] Replace the live buffer's silent-eviction storage with a bounded `asyncio.Queue` and await capacity during provider ingestion.
    - [x] Record queue-capacity and backpressure telemetry while preserving warm-boot overlap filtering, batch consumption, and clean shutdown behavior.
    - [x] Add focused tests proving a full queue pauses ingestion, resumes in FIFO order, and loses no ticks.
  - **Boundary:** Backpressure absorbs temporary bursts; it cannot make a permanently slower consumer sustainable. Sustained overload or a provider disconnect remains a feed-integrity failure that must stop candidate generation and trigger recovery rather than permit silent gaps.
  - **Known Limitation:** Polygon now propagates pressure through a finite WebSocket message buffer. Alpaca's separate cross-thread message bridge remains unbounded and is tracked as `RISK-P1-003`; Alpaca sessions are not eligible for confirmatory research until that adapter is repaired and stress-tested.

- [ ] **Milestone 1: The Research Constitution & Trial Accountability (`RESEARCH_VALIDATION_PROTOCOL.md`, `RESEARCH_TRIAL_LEDGER.md`)**
  - **The Thesis:** If we change the rules after seeing a result, we can unknowingly design the test around the answer we wanted. We must write down the rules and every attempt before treating any result as evidence.
  - **Tasks:**
    - [x] Create the constitutional validation protocol, known-limitations backlog, and append-only research trial ledger.
    - [ ] Classify every material assumption as **Decided**, **Hypothesized**, or **Pending Audit**, with a named acceptance or abandonment rule.
    - [ ] Pre-register QQQ dataset boundaries, feature horizons, volume-bar construction, label rules, costs, combination depths, null method, and validation folds before the first confirmatory run.
    - [ ] Record every horizon, threshold, feature, label, exit, dataset, and rerun as part of the searched trial family—including unsuccessful experiments.
    - [ ] Mark all results produced before Phase 5 as exploratory and ineligible for capital allocation.
    - [ ] Freeze a small complexity budget: pairs/triplets and one generic discovery label; defer adaptive exits and continuous-regime policies to a separately trial-counted execution study.

- [ ] **Milestone 2: Dimensionally Valid Percentage-Based Triple Barrier (`engine_research/pattern_miner.py`)**
  - **The Thesis:** A price move must mean the same thing whether QQQ trades at $400 or another asset trades at $4,000. Otherwise the engine can award wins and losses created by mismatched units instead of market behavior.
  - **Tasks:**
    - [ ] Calculate trailing volatility from strictly historical log or percentage returns rather than raw dollar differences.
    - [ ] Construct proportional upper and lower barriers from the activation price and percentage-based volatility without using future rows.
    - [ ] Define separate, semantically narrow configuration fields for feature horizons, volatility estimation, forward exhaustion, and evaluation windows.
    - [ ] Replace the undocumented absolute volatility assumption with an explicit percentage-unit floor and a separate economic tradeability check informed by tick size, spread proxy, and round-trip costs.
    - [ ] Define `FRICTION_COST` unambiguously as one-way or round-trip, state whether it includes spread, and prevent double counting.
    - [ ] Prove scale invariance, trailing-edge exclusion, zero-volatility handling, and no-lookahead behavior with deterministic tests.

- [ ] **Milestone 3: Honest Feature Readiness (`data_transformers.py`, `engine_research/matrix_builder.py`)**
  - **The Thesis:** Missing history is not a normal market condition. The engine must wait for a feature to become ready instead of turning absence into a fake baseline signal.
  - **Tasks:**
    - [ ] Represent an unwarmed feature as unavailable with an explicit readiness mask—not as the valid Z-score `0.0`.
    - [ ] Distinguish warm-up, zero variance, invalid input, and a genuine baseline observation in the transformer-to-matrix contract.
    - [ ] Permit a combination only when every constituent feature is ready, and compute its support denominator from eligible observations only.
    - [ ] Restore configurable multi-scale feature horizons without treating horizon selection as free evidence; every tested horizon set belongs in the trial ledger.
    - [ ] Add staggered-lookback tests proving shorter ready features may proceed without allowing unavailable features to create activations.

- [ ] **Milestone 4: Independent Event Boundaries (`pattern_miner.py`, `walk_forward_validator.py`)**
  - **The Thesis:** Several snapshots of the same move are not several independent proofs. Each pattern event must resolve once, and shared future data must not leak across validation boundaries or repeated evaluation episodes.
  - **Tasks:**
    - [ ] Enforce a per-serial lockout from an accepted activation through its barrier-resolution or exhaustion index.
    - [ ] Store activation and resolution identities so support counts represent resolved discrete events rather than repeated bars within one regime.
    - [ ] Exclude unresolved trailing-edge activations until enough future bars exist; never label a partial path as neutral.
    - [ ] Purge training activations whose label paths cross a fold boundary and embargo the following rows by at least the maximum forward horizon.
    - [ ] Assign stable evidence-window and activation IDs so overlapping 10,000-row evaluation snapshots cannot persist the same observation as fresh independent evidence.
    - [ ] Add adversarial tests for consecutive activations, cross-boundary paths, repeated snapshots, and serial-specific—not global—lockout behavior.

- [ ] **Milestone 5: The Empirical Null Sandbox**
  - **The Thesis:** Before trusting a winner, we need to know how impressive the luckiest useless pattern looks when no real relationship exists. The full engine must beat the statistical ghosts it creates from deliberately broken data.
  - **Tasks:**
    - [ ] Define a block-permutation or block-bootstrap method that preserves realistic feature autocorrelation and outcome clustering while breaking the feature-to-future relationship.
    - [ ] Pre-register block construction, random seeds, repetitions, and summary statistics before inspecting candidate results.
    - [ ] Run the complete feature, mining, labeling, and validation pipeline on every null dataset—not isolated textbook tests per pattern.
    - [ ] Persist each run's search size and strongest null outcomes, including maximum edge, stability statistic, support, and any economically net-positive result.
    - [ ] Verify with synthetic pure-noise and planted-signal fixtures that the sandbox rejects ghosts while retaining known signals at a measurable rate.
    - [ ] Fail closed if the null calibration is incomplete, irreproducible, or based on a different pipeline version than the candidate search.

- [ ] **Milestone 6: Search-Wide Multiple-Testing Graduation Gate**
  - **The Thesis:** The more ideas the engine tries, the more convincing accidents it will find. Graduation must become harder based on the strongest accidents produced by the complete search, not a single pattern viewed alone.
  - **Tasks:**
    - [ ] Replace the standalone `SE <= 0.20 × |Net Edge|` claim as sufficient proof with a search-wide threshold calibrated from empirical-null maxima.
    - [ ] Define the experiment family to include combinations, horizon sets, bucket definitions, bar thresholds, label variants, datasets, and human-requested reruns.
    - [ ] Calibrate and report the pipeline's family-wise false-positive rate on null data; keep FDR as a future exploratory option rather than the initial graduation rule.
    - [ ] Reassess the 12-trigger minimum and 200-trigger ceiling using null power/error simulations instead of treating them as universal truths.
    - [ ] Require every manifest to carry the null distribution ID, search size, protocol version, code commit, and threshold it defeated.

- [ ] **Milestone 7: Execution-Aware Economic Reality Gate**
  - **The Thesis:** A correct directional guess is not necessarily a profitable trade. A candidate matters only if its expected movement survives a deliberately pessimistic estimate of the price and costs an executable order would face.
  - **Tasks:**
    - [ ] Define a single generic, non-optimized discovery entry/exit convention and keep execution-policy optimization outside the discovery loop.
    - [ ] Anchor hypothetical entry to the first causally available price after an activation is known; do not assume the already-completed activation close was fillable.
    - [ ] Apply explicitly unit-tested spread, friction, fees, slippage, and latency assumptions to both entry and exit without using unavailable quote data as if it were observed.
    - [ ] Report net returns, turnover, exposure time, drawdown, and uncertainty in addition to barrier labels and win rate.
    - [ ] Reject barriers and candidates whose expected movement cannot clear pessimistic round-trip costs by a pre-registered safety margin.
    - [ ] Use cash as the primary absolute-return benchmark while also reporting return per unit of exposure and a passive QQQ reference for context.
    - [ ] Compare against matched random entries, unconditional direction over identical holding periods, and simple pre-registered velocity/imbalance baselines so ordinary QQQ drift is not mislabeled as pattern alpha.
    - [ ] Record the trades-only feed as a limitation; failing the sealed holdout under conservative costs triggers evaluation of quote/L2 data rather than post-hoc parameter tuning.

- [ ] **Milestone 8: Purged Multi-Fold Walk-Forward Falsification**
  - **The Thesis:** One favorable stretch can flatter a fragile pattern. A candidate must survive several later periods under rules that stay fixed before we call it repeatable.
  - **Tasks:**
    - [ ] Replace reliance on one train/test split with several chronological, purged, embargoed walk-forward folds.
    - [ ] Freeze all feature, label, cost, and graduation rules before folds run; changing them starts a new ledgered experiment family.
    - [ ] Report every fold, the worst fold, dispersion, activation coverage, and regime dependence—not only an aggregate average.
    - [ ] Require pre-registered stability across folds and reject candidates whose result depends on one short interval or one volume-bar threshold.
    - [ ] Keep the sealed holdout inaccessible throughout fold design and selection.

- [ ] **Milestone 9: Sealed Holdout Confirmation**
  - **The Thesis:** The final untouched period is our one honest exam. Once we inspect it and adjust the system, it becomes practice data and can no longer confirm the same thesis.
  - **Tasks:**
    - [ ] Quarantine an immutable QQQ holdout with exact timestamps, data hash, access record, and a code/protocol version frozen before release.
    - [ ] Treat 30 recent trading days as a provisional duration, then require adequate independent activations and market-condition coverage before claiming the holdout has statistical power.
    - [ ] Run the holdout once under the frozen rules and publish all candidates and aggregate results, including failures.
    - [ ] Pre-commit the abandonment rule: if candidates that clear prior gates consistently lose after costs, reject the current trades-only QQQ thesis rather than tune on the holdout.
    - [ ] After inspection, permanently relabel that period as ordinary research data and require a new future holdout for any changed thesis.

- [ ] **Milestone 10: Forward Paper Observation & Research Handoff**
  - **The Thesis:** Passing historical tests still does not prove that live data and fills behave as expected. Candidates must operate without real capital and without quiet retuning before they are eligible for an execution system.
  - **Tasks:**
    - [ ] Publish only versioned signal contracts that passed every prior Phase 5 gate; the valid empty output remains `NO_ACTION`.
    - [ ] Run candidates in forward paper observation with shadow fills, live data-quality checks, cost telemetry, and no capital allocation.
    - [ ] Pre-register observation duration, minimum independent events, degradation limits, and kill criteria before paper results are viewed.
    - [ ] Prohibit quiet retuning; any rule change creates a new trial and restarts the applicable validation sequence.
    - [ ] Keep trailing stops, pattern-disappearance exits, sizing, portfolio construction, and continuous-regime exposure in a separate future execution-engine study.
    - [ ] Permit a future execution engine to consume a candidate only after an explicit human review of the frozen evidence package; Phase 5 itself does not authorize live trading.
