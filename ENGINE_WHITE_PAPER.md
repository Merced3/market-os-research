# Research Engine Framework

> **Specification status:** This paper records the research thesis and intended mathematical contracts; it is not, by itself, evidence that every safeguard is implemented. Current deviations and future hypotheses are tracked in `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md`. `RESEARCH_VALIDATION_PROTOCOL.md` is authoritative for Phase 5 evidence requirements, and current source code remains authoritative for implemented behavior.

**Document Status:** Draft / Transient Blueprint
**Author:** Merced Gonzales III
**Target Asset:** QQQ (Extensible to high-liquidity vectors)
**System Paradigm:** Non-Discretionary, Autonomous Feature Discretization and Pattern Discovery

## 1. Executive Summary & Philosophy

The sole objective of the Market OS Research Engine is the autonomous, 24/7 identification of **Pure Delta-Neutral Alpha** within highly liquid financial markets (initially QQQ). The engine is entirely agnostic to broad market directional trends (Beta).

This engine is strictly decoupled from live execution layers. It functions purely as a systematic microstructural information filter. It ingests raw transaction data streams, isolates passing mathematical anomalies created by institutional order execution queues, converts price physics into unitless states, and uses frequent pattern mining to discover stable, cross-lookback strategic combinations.

### 1.1 Core Architectural Principles

To ensure continuous uptime and prevent architectural degradation, all code must adhere to the following systemic principles:

* **Stateless Idempotency & Idempotent Rehydration (The Warm Boot):** The engine must be entirely agnostic to how or when it started. It does not attempt to manually "stitch" interrupted data streams together. Upon a crash or restart, it reconstructs its view of reality by "rehydrating" through a high-speed ingestion of historical data (REST API) before seamlessly attaching to the live stream (WebSocket). It relies on a single source of truth, eliminating the risk of "poisoned" or ghost data.
* **Bounded, Deterministic Memory (Resource Lifecycle):** The engine is designed for infinite continuous runtime. Unbounded data structures (e.g., infinitely growing `list` objects) are strictly prohibited. All historical state tracking (Matrices, Rolling Windows) must utilize O(1) accumulators or strict Ring Buffers (`collections.deque` with a `maxlen`) to guarantee a flat, deterministic RAM footprint that will never trigger an Out-Of-Memory (OOM) termination.
* **Domain-Driven Isolation:** Mathematical logic (Information-Space aggregators), network ingestion (WebSockets), and downstream analysis (Pattern Mining) are strictly decoupled. Processors do not know about network sockets; Watchdogs do not know about trading math.

## 2. Evolution of the Architectural Paradigm & Core Assumptions

To preserve the systematic "Why" and defend against architectural drift, the engineering history and mutations of the system's foundational assumptions are strictly cataloged below.

### Phase 1: The Retail Blueprint (The Overfitting Trap)

**Initial Presumption:** The system would hardcode traditional technical analysis rules matching specific retail strategies (e.g., "Volume is greater than 100,000 shares on the 1-minute chart" or "Close crossed above the 13 EMA").

**The First-Principles Failure:** This approach overfits the engine to a single asset's price and liquidity profile. 100,000 shares on QQQ represents a standard liquidity pocket; on a lower-volume ticker, it represents an extreme anomaly. Hardcoding absolute metrics requires constant human maintenance as market prices scale.

### Phase 2: The Parameter Optimization Pitfall (The Chasing-Noise Defect)

* **The Next Shifting Goalpost:** To fix the absolute value problem, we attempted to build a system that calculated the "best parameters" for conventional indicators over a short sampling window (e.g., dynamically hunting to see if a 9-period, 14-period, or 21-period indicator configuration worked best over the last 100 samples).
* **The Mathematical Failure:** This was discovered to be an algorithmic form of pure curve-fitting (Data Dredging). If an engine tests enough random parameter adjustments against a short history of 100 rows, it will mathematically guarantee a "perfect" parameter setting purely by random coincidence. The optimized parameter possesses zero forward-looking predictive capability; it is merely an echo of historical noise.

**The Pivot:** Indicators must never be treated as "magic entry lines." They must be treated as **Feature Extractors** that simplify raw price physics into mathematical transforms.

**New Information:** In alignment with institutional frameworks—specifically Dr. Marcos López de Prado’s *Advances in Financial Machine Learning* and Dr. Ernest P. Chan’s *Quantitative Trading*—raw financial data must be stripped of its nominal units (dollars and share counts) and converted into statistical relationships (unitless features) before any pattern recognition takes place.

### Phase 3: Structural Decoupling (The Final Pivot)

* **The Resolution:** We shifted the core framework model completely:
  * **Old Model:** *“Find a combination of indicators matching whatever customized parameters or timeframes happen to look best in hindsight.”*
  * **New Model:** *“Find a combination of multi-timeframe structural states using fixed, asset-agnostic statistical distances.”*
* **The Intuition:** Indicators must never be treated as magic entry targets. They are **Feature Extractors** that simplify raw price physics into mathematical transforms. In alignment with institutional quantitative frameworks, data must be stripped of its nominal units (dollars and share counts) and converted into unitless statistical relationships (Z-scores) before any pattern recognition takes place.

### Phase 4: The Information-Space Transition (Active Core Baseline)

* **The Chronological Friction:** While Phase 3 successfully introduced unitless statistical features (Z-scores), calculating them over traditional time intervals (1m, 5m, 15m OHLCV bars) created severe structural distortions. Low-activity periods produced "ghost candles" filled with empty information noise, while intense transaction bursts were artificially smeared across rigid minute boundaries. Attempting to align multiple distinct timeframes inside the binary feature matrix caused irreversible look-ahead warming bias and chronological misalignment.
* **The Core Resolution:** The artificial construct of the human clock is permanently abandoned. The underlying coordinate system of the engine is shifted from Time-Space to **Information-Space (Volume or Dollar Bars)**, sampling data every time a fixed mass of $V$ shares trades.
* **The Multi-Scale Paradigm:** To maintain perfect chronological synchronization across a flat feature matrix, multi-timeframe charts are completely eliminated. Structural perspective is achieved via **Information-Scale Multi-Lookbacks**—calculating unitless rolling deviations over varying bar-windows (e.g., a short 5-bar window vs. a macro 50-bar window) utilizing a single, unified vertical timeline.
* **The Agnostic Leaderboard:** The engine remains completely blind to descriptive strategy names ("Trend" vs. "Mean Reversion"). It treats discovered combinations as anonymous serial numbers and may remove candidates whose evidence degrades. Removal changes research status only; it is not a position exit or capital-allocation action. Phase 5 replaces standard error alone as proof with a search-wide empirical-null gate.

---

## 3. The Core Thesis (The Information-Space Paradigm)

The foundational thesis of the Market OS Research Engine rests on three structural market realities:

### A. The Origin of Structural Micro-Regimes

Short-term directional tendencies exist within highly liquid electronic matching engines (initially QQQ) due to the mechanics of execution. Large institutional participants do not execute multi-million-share orders instantaneously; they utilize execution algorithms to slice massive orders into thousands of micro-transactions, distributing them over hours or blocks of volume.

This creates temporary, repeating "drag" or structural bias within individual order queues. The engine functions as a mathematical toll booth, detecting the distinct microstructural footprints left behind by these algorithmic flows.

### B. Multi-Scale Information Over Time-Space

The working hypothesis is that specific pairs and triplets of unitless measurements may contain more short-horizon forward information when sampled by market activity than individual clock-time transforms. This is an empirical claim to falsify, not an established benefit of volume-time sampling.

By calculating rolling Z-score deviations across varying volume horizons (Information-Scale Multi-Lookbacks, such as a localized 5-bar window versus a structural 50-bar window), the engine captures the immediate velocity of order flow against its broader background memory. Because all features are derived from a single, un-fragmented volume stream, chronological alignment is perfectly preserved across the matrix without look-ahead or warming artifacts.

### C. The Reality of Fleet Return Space

Because the market is non-stationary and highly adaptive, these micro-regimes are inherently fleeting—constantly emerging as institutional blocks enter the queues, and decaying the moment execution targets are fulfilled or arb-ed out.

The system treats these environments as possible transient hidden states. It uses fixed Triple-Barrier outcomes strictly as research labels to test whether mined combinations contain forward information. It neither harvests returns, places trades, nor implements trailing-stop or continuous-regime exits; those outcomes remain unproven until Phase 5 falsification and later paper observation succeed.

## 4. The Discretization Strategy (The X-Axis Logic)

The machine cannot reliably read raw continuous data fields without experiencing dimensional bloating or clustering failures. We must translate continuous multi-scale values into distinct, unitless digital states.

### Step 1: Extractors vs. Evaluators

The logic is cleanly split into two agnostic, sequential pipeline processes:

1) **Extractors:** Modules that calculate raw mathematical transforms over dynamic structural lookback horizons ($H$) defined as an array in `config.py` (e.g., `LOOKBACK_HORIZONS = [5, 13, 34, 89]`). This multi-scale approach serves as an array of agnostic statistical probes, eliminating human bias by allowing the underlying data to determine which horizons possess active predictive value.
2) **Evaluators:** Modules that map the extractor's output into a binary state (1 or 0) based on fixed standard deviation boundaries relative to a baseline standardization window ($X = 100$ bars).

### Step 2: The Z-Score Standardization

To strip out nominal financial units (dollars, transaction sizes) and create completely asset-agnostic features, we utilize the rolling Z-score formula:

$$Z = \frac{x - \mu_{100}}{\sigma_{100}}$$

Where:

* $x$ = The current value of the raw metric transform calculated at horizon $H$ (e.g., `PRICE_Z_SCORE`, `BAR_RANGE_Z_SCORE`, `VELOCITY`, `LIQUIDITY_COMPRESSION`).
* $\mu_{100}$ = The rolling mean calculated strictly across the baseline standardization lookback window dictated by `X_NUM_SAMPLES = 100`.
* $\sigma_{100}$ = The rolling standard deviation calculated strictly across the same baseline standardization lookback window dictated by `X_NUM_SAMPLES = 100`.

#### Critical Context & Implementation Guardrails

When translating this formula into vectorized execution blocks, we must calculate an independent, moving standard deviation ($\sigma$) matching the exact baseline window size of the moving mean ($\mu$).

Both statistical inputs ($\mu$ and $\sigma$) MUST update continuously in memory volume-bar-by-volume-bar upon the close of each information block.

To prevent architectural "Cold Starts" at the regular session market open, the streaming ingestion pipeline remains continuously active 24/7, processing pre-market and after-hours trade data pushed via Polygon's extended-hours WebSocket feed. This ensures lookback arrays are completely populated and mathematically stable at the exact millisecond of the opening bell.

### Step 3: Mapping the Feature Matrix (The Bucketing Process)

To capture the entire distribution of market signals without manual tuning or curve-fitting, metrics are completely stripped of directional or nominal context and treated strictly as **Mathematical Feature Normalizers**. Every single feature transform is discretized into 6 separate, mutually exclusive binary columns (Nodes) based on its rolling statistical distance.

For example, a rolling feature transform like `VOLUME_VOLATILITY` measured over a lookback horizon ($H$) is dynamically mapped across the matrix using the following operational boundaries:

| Column Key (Feature ID) | Mathematical True Condition | Operational Interpretation |
| :--- | :---: | ---: |
| `H[X]_[FEAT]_lt_neg2` | $Z \le -2.0$ | Microstructural exhaustion / extreme dry activity |
| `H[X]_[FEAT]_lt_neg1` | $-2.0 < Z \le -1.0$ | Below average variance / quiet consolidation |
| `H[X]_[FEAT]_baseline` | $-1.0 < Z < 1.0$ | The Normal Zone (Mean Activity Baseline) |
| `H[X]_[FEAT]_gt_1` | $1.0 \le Z < 2.0$ | Active institutional expansion |
| `H[X]_[FEAT]_gt_2` | $2.0 \le Z < 3.0$ | High-intensity micro-momentum burst |
| `H[X]_[FEAT]_gt_3` | $Z \ge 3.0$ | Statistical outlier spike / execution capitulation |

Every completed Information-Space block (Volume Bar of size $V$) runs this exact mapping layout across all active mathematical transforms (e.g., `VOLUME_VOLATILITY`, `PRICE_VELOCITY`, `LIQUIDITY_COMPRESSION`) across multiple lookback windows specified in the dynamic `config.py` array.

#### Information-Scale Multi-Lookback Realignment (Elimination of Lookahead Bias)

By shifting from human calendar intervals to a single, unified Information-Space stream, Multi-Timeframe Lookahead Bias is fundamentally eliminated by architecture. The binary matrix no longer attempts to anchor or synchronize disparate timelines.

Instead, structural perspective is achieved via **Multi-Scale Lookback Horizons ($H$)** computed on a flat, uniform vertical index array. Short-term microstructural momentum (e.g., a rolling lookback horizon of $H=5$ bars) and macro structural background trends (e.g., a rolling lookback horizon of $H=89$ bars) are derived from the exact same sequence of closing volume bars.

Features are populated only upon the hard close of the current information block, ensuring the downstream binary matrix remains perfectly synchronous, strictly sequential, and completely protected against look-ahead artifacts, leaks, or warm-up initialized anomalies.

## 5. Combinatorial Complexity & Hardware Scaling

To maintain structural agility and prevent execution lag, the engine operates within strict hardware bounds. The framework relies on automated frequent itemset generation via Python's `itertools` library to eliminate code hardcoding.

### The Scaling Math

Let $N$ equal the total number of unique binary nodes (columns) generated by the discretization layer:
$$N = \text{Lookback Horizons } (H) \times \text{Feature Transforms} \times \text{Z-Score Buckets}$$
The number of possible $K$-feature combinations evaluated by the mining loop is determined by the binomial coefficient:
$$\binom{N}{K} = \frac{N!}{K!(N - K)!}$$

**Simplistic Explanation:** Think of your total matrix columns ($N$) as a deck of unique cards, and a strategy combination ($K$) as a 3-card hand dealt from that deck. The Binomial Coefficient is simply the mathematical formula that tells us exactly how many unique 3-card hands can possibly be dealt from that deck. It guarantees we calculate and test every single unique combination without missing any or repeating duplicates.

### Dynamic Baseline Configuration (Information-Space Core)

Instead of forcing a rigid set of lookbacks on the engine, the columns of the matrix scale automatically based on the checklist provided in `config.py`. For example, using our standard initialization array:

* **Lookback Horizons List ($H$):** Dynamic sizing via `len([5, 13, 34, 89])` = 4 Horizons
* **Feature Transforms:** 4 (`PRICE_Z_SCORE`, `BAR_RANGE_Z_SCORE`, `VELOCITY`, `LIQUIDITY_COMPRESSION`)
* **Z-Score Buckets:** 6
* **Total Matrix Columns ($N$):** $4 \times 4 \times 6 = 96 \text{ binary columns}$

Evaluating all possible **3-feature combinations** ($K = 3$):

$$\binom{96}{3} = \frac{96 \times 95 \times 94}{3 \times 2 \times 1} = 142,880 \text{ unique strategic serial numbers}$$

*Operational Efficiency:* By utilizing a flat binary matrix structure, expanding the lookback array from 2 horizons to 4 horizons causes the search space to scale smoothly to 142,880 combinations. High-speed computation via vectorized operations (NumPy) processes this expanded universe across the historical array in milliseconds on standard consumer hardware, providing significant headroom to capture multi-scale structural dependencies without experiencing RAM overflow or thread thrashing.

### 5.5 Out-of-Sample Walk-Forward Guardrails (Milestone 5)

To eliminate data leakage, look-ahead artifacts, and training-set dredging, the system enforces a strict sequential **Information-Space Split** governed by activation-density limits rather than arbitrary chronological date lines or blanket database row percentages.

1. **The Minimum Sample Thresholding Rule:** To protect the system against the Sparsity Trap (evaluating rare patterns with insufficient data), data splits are isolated per pattern based on absolute activation counts (the number of completed volume bars where all $K$ conditions in a combination simultaneously return `True`).
2. **The In-Sample (IS) Accumulator:** A specific combination must record a minimum threshold of 100 unique sample triggers within the sequential historical volume-bar stream before it can be considered statistically valid. Once a combination clears this 100-sample training hurdle and passes basic predictive value filters, its structural logic is graduated and serialized into an in-memory JSON manifest tracking its metadata signature:
   * `serial_number`
   * `features` (e.g., `["H5_PRICE_Z_SCORE_gt_2", "H50_VELOCITY_lt_neg1", "H5_LIQUIDITY_COMPRESSION_gt_1"]`)
   * `depth` ($K=3$)
3. **The Pure Forward Guardrail:** For any graduated combination, the subsequent unseen volume-bar stream forms its strict Out-of-Sample (OOS) testing zone. The engine processes these upcoming volume blocks sequentially, utilizing the tail end of the training slice purely as a safe, non-leaking "Warm-Up Initialization" runway to stabilize moving averages and Z-scores. Combinatorial itemset mining is completely deactivated during this phase. The engine runs high-speed key-lookups checking for the absolute presence of the pre-discovered manifest serial numbers, tracking their forward variance until they record an additional 100 out-of-sample activations to confirm true structural consistency.

## 6. The Forward-Testing & Labeling Module (The Y-Axis Logic)

To assess the true predictive value of discovered binary pattern vectors without human trade execution bias or retrospective backtesting smoothing, the engine pairs every structural activation index with a mathematical **Triple-Barrier Labeling Framework**.

Instead of tracking calendar intervals, the labeling engine operates strictly on future vertical row sequence indices within the immutable volume-bar database array.

### Step 1: Dynamic Coordinate Allocation & Volatility Elasticity

The moment a combinatorial pattern's condition array evaluates to `True` at a specific volume bar row index (the Activation Index, $t_0$), the engine registers the current close price ($P_0$) and projects three independent, unitless mathematical boundaries:

1. **The Upper Barrier (Profit Capture / Outperformance Catalyst):** Set at an elastic multiple of the rolling historical baseline standard deviation ($\sigma_{100}$) calculated over the preceding 100 volume bars at $t_0$:
   $$Upper\_Barrier = P_0 \times (1 + [Multiplier_{upper} \times \sigma_{100}])$$
2. **The Lower Barrier (Structural Invalidation / Risk Exhaustion):** Set symmetrically or independently below the close price using the identical rolling volume-bar volatility profile:
   $$Lower\_Barrier = P_0 \times (1 - [Multiplier_{lower} \times \sigma_{100}])$$
3. **The Vertical Index Barrier (Information Exhaustion Limit):** A strict row-count constraint defined in `config.py` as a maximum forward lookahead distance (e.g., `BAR_EXHAUST_LIMIT = 50` volume bars). It acts as an information exhaust valve, completely independent of calendar time.

**Equation Definitions:**

* **$P_0$ (Activation Close Price):** The anchor point. It is the closing price of the exact volume bar where your pattern evaluated to `True`.
* **$\sigma_{100}$ (Information-Space Volatility):** The rolling standard deviation of percentage returns over the last 100 volume bars. This measures how violently the market is moving through the lens of transaction volume, not clock time.
* **$\text{Multiplier}_{\text{upper}} / \text{Multiplier}_{\text{lower}}$:** User-defined tuning weights (e.g., `2.0`).

**Meaning & Benefit:** By multiplying the anchor price $P_0$ by $(1 \pm [\text{Multiplier} \times \sigma_{100}])$, the barriers become elastic bands. If the market becomes volatile, $\sigma_{100}$ expands, pushing the upper and lower barriers wide. If the market becomes calm, $\sigma_{100}$ compresses, drawing the barriers tight. This ensures your pattern's forward path is evaluated against the current structural noise level of the market.

*Architectural Benefit:* Utilizing $\sigma_{100}$ prevents regime-blindness. During high-volatility regimes, the horizontal barriers automatically expand to avoid capturing market noise; during low-volatility regimes, they contract to capture tight microstructural micro-trends.

### Step 2: Vectorized Horizon Scanning & Overlap Guardrails

The engine extracts a slice of the downstream matrix from index $t_0 + 1$ up to the boundary index $t_0 + BAR\_EXHAUST\_LIMIT$. It monitors the path of future volume bar closing prices to determine which of the three barriers was structurally breached first:

* **The Positive Target Outcome ($+1$):** If the close price path touches or exceeds the Upper Barrier before hitting the lower or vertical boundaries.
* **The Invalidation Outcome ($-1$):** If the close price path touches or falls below the Lower Barrier before hitting the upper or vertical boundaries.
* **The Stagnant Information Outcome ($0$):** If the price path fails to breach either horizontal barrier before the forward row counter matches $t_0 + BAR\_EXHAUST\_LIMIT$. The pattern has run out of information momentum, and the label is assigned a neutral value.

#### Critical Implementation Constraints

> **Phase 5 status:** These are constitutional requirements, not descriptions of the current implementation. Both controls remain open in `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md`.

1. **Array Boundary Protection (required):** A forward path cannot be scanned or labeled if the available index length of the data array slice is less than `BAR_EXHAUST_LIMIT`. An activation within this trailing edge must remain unresolved until enough future data exists; it cannot be converted into a neutral label from a partial slice.
2. **Serial Multi-Activation Lockout (required):** To prevent double-counting, once an activation at $t_0$ is accepted, subsequent triggers of that same serial number must be bypassed until the event resolves. This creates non-overlapping event episodes; it does not prove that separate episodes or correlated patterns are statistically independent.

The path is evaluated by monitoring future volume bar closing prices to determine which of the three barriers was structurally breached first:

* **The Positive Target Outcome ($+1$):** If the close price path touches or exceeds the Upper Barrier before hitting the lower or vertical boundaries.
* **The Invalidation Outcome ($-1$):** If the close price path touches or falls below the Lower Barrier before hitting the upper or vertical boundaries.
* **The Stagnant Information Outcome ($0$):** If the price path fails to breach either horizontal barrier before the forward row counter matches $t_0 + BAR\_EXHAUST\_LIMIT$. The pattern has run out of information momentum, and the label is assigned a neutral value.

### Step 3: The Variance-Driven Adaptive Filter (The Graduation Gate)

Instead of moving a pattern directly from discovery to the active leaderboard based on an arbitrary, static sample count, the engine routes all pattern paths into an In-Sample Incubator. The engine tracks the **Standard Error of the Mean Benefit ($SE$)** of each pattern's unique historical forward returns ($Y \in \{-1, 0, 1\}$) dynamically through time:

$$SE = \frac{\sigma}{\sqrt{N}}$$

Where:

* $\sigma$ = The standard deviation of the pattern's triggered historical forward returns (trade-to-trade chaos).
* $N$ = The dynamic, real-time trigger count of that specific pattern serial number.

#### Boundary Conditions & Stopping Parameters

1. **The Minimum Sample Floor (`HARD_MIN_TRIGGER_FLOOR = 12`):** Below 12 triggers, the calculation of standard deviation is mathematically unstable. Enforcing a hard floor of 12 ensures that a pattern's variance can settle down before the adaptive filter opens the gate.
2. **The Signal-to-Noise Gate (`STABILITY_THRESHOLD = 0.20`):** A pattern graduates from the incubator and is serialized into the active Alpha Manifest if and only if its Standard Error drops below 20% of its absolute Net Edge:
   $$SE \le 0.20 \times |\text{Net Edge}|$$

   Where **Net Edge** is calculated as the non-parametric directional skew:
   $$\text{Net Edge} = \frac{\text{Count}(+1) - \text{Count}(-1)}{N}$$

   *Interpretation limit:* The ratio resembles an individual-pattern t-statistic only under assumptions that the current overlapping, high-dimensional search does not satisfy. It is not proof of a $99.99994\%$ confidence level and does not control search-wide false discoveries. Phase 5 retains it only as a descriptive stability statistic until the full search defeats a dependence-preserving empirical null.
3. **The Non-Stationary Ceiling (`HARD_MAX_TRIGGER_CEILING = 200`):** If a pattern triggers over 200 times and its $SE$ still fails to stabilize, it represents a high-variance, non-stationary structural shift. The pattern is permanently discarded.

### Step 4: Pure Statistical Validation Metrics

For every graduated pattern serial number that has cleared the Step 3 statistical hurdle, its subsequent out-of-sample forward labels are aggregated to continuously calculate three core performance metrics on the active leaderboard:

1. **Forward Activation Precision (Hit Rate):**
   $$\text{Precision} = \frac{\text{Count}(+1)}{\text{Count}(+1) + \text{Count}(-1)}$$
   *Note: Neutral labels ($0$) are explicitly bypassed in the denominator of this specific metric to isolate pure binary outcome directionality.*
   * **$\text{Count}(+1)$:** The total number of times this specific pattern hit the upper barrier first.
   * **$\text{Count}(-1)$:** The total number of times this specific pattern hit the lower barrier first.
2. **Structural Edge Coefficient ($E$):** Measures the absolute return skew generated per activation across all resolved states, ensuring the pattern does not rely on a few outlier bars.
3. **Forward Label Variance Stability:** Tracked via the Out-of-Sample Walk-Forward Guardrail to ensure the ratio of $+1$ to $-1$ labels does not undergo variance degradation when migrating across independent sample streams.

### Step 1-4 Mathematical Cohesion

**Step 1** sets up the coordinates using rolling volatility ($\sigma_{100}$). **Step 2** protects array slices and labels the price paths ($+1, 0, -1$). **Step 3** uses those exact labels to calculate the Net Edge and Standard Error ($SE$) to determine if the strategy is allowed to graduate. **Step 4** tracks the graduated metrics on the leaderboard.

## 7. The Systematic Risk Checklist (Unintended Consequences)

Operating in Information-Space does not insulate the research engine from execution slippage, selection bias, or other empirical failure modes. Its abstraction also introduces three material risks. The sections below distinguish implemented behavior from unresolved or proposed controls; no proposed control may be described as evidence protection until it is implemented and validated.

### 1. The Multi-Testing Data Mining Mirage (The Ghost Parade)

* **The Risk:** Due to the sheer scale of the combinatorial search space engineered in `config.py`, the engine evaluates thousands of unique logic hands simultaneously. Under the laws of family-wise error rate (FWER, is the probability of making at least one Type I error, *a false positive*, when conducting multiple statistical tests simultaneously), pure random noise will occasionally generate a pattern that satisfies the Variance-Driven Adaptive Filter ($SE \le 0.20 \times |\text{Net Edge}|$) by statistical coincidence.
* **Required Mitigation (Phase 5; not yet complete):** A chronological out-of-sample guardrail remains necessary but is not sufficient after searching many correlated combinations. The complete feature, mining, labeling, and validation process must also beat a dependence-preserving empirical-null distribution of the strongest search-wide accidents, followed by purged multi-fold testing and a sealed holdout. Candidates that fail any gate are excluded from the research manifest.

### 2. Microstructural Volatility Compression Trap (The Penny Noise Vulnerability)

* **The Risk:** During extended periods of extreme market compression (e.g., pre-holiday holiday tape or overnight low-activity blocks), the rolling information-space standard deviation ($\sigma_{100}$) collapses toward zero. Because the Upper and Lower Barriers are elastic expressions of $\sigma_{100}$:
   $$Upper/Lower = P_0 \times (1 \pm [Multiplier \times \sigma_{100}])$$
  An ultra-low volatility profile draws the horizontal barriers microscopic distances away from $P_0$. Under these conditions, random sub-penny bid-ask quote bouncing can breach a barrier within a few rows, assigning false $+1$ or $-1$ structural labels based on microstructural white noise.
* **Required Mitigation (not implemented):** A percentage-unit volatility floor must be defined and validated before the barrier calculation can be trusted. The statistical floor must remain distinct from an economic tradeability gate based on tick size, spread proxy, and pessimistic round-trip costs; neither may be tuned on the sealed holdout.

### 3. Information Density Asymmetry (P3 Future Hypothesis — Not Implemented)

* **The Risk:** While volume bars perfectly normalize transaction density per row, they create massive distortions in chronological time. During institutional liquidation events, 50 volume bars may execute within 60 seconds of human clock-time. Conversely, during low-liquidity periods, 50 volume bars may stretch across multiple hours. Because the forward scanning horizon is fixed strictly to a row count (`BAR_EXHAUST_LIMIT = 50`), a pattern that activates immediately prior to a low-liquidity block is structurally starved of the directional momentum required to breach a horizontal barrier, causing an artificial inflation of stagnant ($0$) labels.
* **Proposed Future Mitigation (not implemented):** A future, pre-registered experiment may record each Information Bar's elapsed wall-clock duration and test whether prolonged low-activity intervals systematically distort neutral outcomes. The current leaderboard does not calculate Information Density Skew and applies no density-based score penalty. Any future penalty must be trial-counted, validated against the empirical null, and confirmed without using the sealed holdout for tuning.
