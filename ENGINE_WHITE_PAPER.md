# Research Engine Framework

> **Specification status:** This paper records the research thesis and intended mathematical contracts; it is not, by itself, evidence that every safeguard is implemented. Current deviations and future hypotheses are tracked in `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md`. `RESEARCH_VALIDATION_PROTOCOL.md` is authoritative for Phase 5 evidence requirements, and current source code remains authoritative for implemented behavior.

**Document Status:** Draft / Transient Blueprint
**Author:** Merced Gonzales III
**Target Asset:** QQQ (first controlled experiment)
**System Paradigm:** Exploratory Feature Discretization and Pattern Discovery

## 1. Executive Summary & Philosophy

The first controlled objective of the Market OS Research Engine is to determine whether a small, pre-registered set of trade-derived QQQ market states contains reproducible short-horizon directional information after pessimistic execution costs. Pure delta-neutrality is not an objective or demonstrated property of the current experiment. The architecture may later support other assets, but each asset requires a separately registered experiment; evidence from QQQ does not transfer automatically.

This engine is strictly decoupled from live execution layers. The prototype ingests trade messages, builds experimental activity-derived rows, converts observable price/tick-rule measurements into statistical states, and mines pairs and triplets for exploratory forward relationships. Trades-only data does not identify institutions, reconstruct parent orders, prove true aggressor side, or establish stable predictive combinations.

### 1.1 Core Architectural Principles

To ensure continuous uptime and prevent architectural degradation, all code must adhere to the following systemic principles:

* **Stateless Idempotency & Idempotent Rehydration (The Warm Boot):** The engine aims to reconstruct rolling state from a causally ordered historical fetch before attaching to the live stream. This reduces dependence on stale serialized state, but it does not by itself prove feed completeness or eliminate poisoned/ghost data.
* **Bounded, Observable Memory (Resource Lifecycle):** Long-lived state should use explicit bounds or constant-space accumulators, with overload surfaced as an integrity event. Bounds reduce OOM risk; they do not guarantee infinite uptime or protect against every upstream buffer.
* **Domain-Driven Isolation:** Mathematical logic (sampling-row aggregators), network ingestion (WebSockets), and downstream analysis (Pattern Mining) are strictly decoupled. Processors do not know about network sockets; Watchdogs do not know about trading math.

> **Terminology note:** `Information Bar`, `InformationPipeline`, and related identifiers are legacy project terms and may overstate what the current representation contains. Research-facing language should prefer **experimental sampling row**, **activity-derived row**, or **volume-derived row**. No class, API, schema, database, file, or test identifier is renamed here; any coordinated migration is deferred until the sampling contract stabilizes.

## 2. Evolution of the Architectural Paradigm & Core Assumptions

To preserve the systematic "Why" and defend against architectural drift, the engineering history and mutations of the system's foundational assumptions are strictly cataloged below.

### Phase 1: The Retail Blueprint (The Overfitting Trap)

**Initial Presumption:** The system would hardcode traditional technical analysis rules matching specific retail strategies (e.g., "Volume is greater than 100,000 shares on the 1-minute chart" or "Close crossed above the 13 EMA").

**The First-Principles Failure:** This approach overfits the engine to a single asset's price and liquidity profile. 100,000 shares on QQQ represents a standard liquidity pocket; on a lower-volume ticker, it represents an extreme anomaly. Hardcoding absolute metrics requires constant human maintenance as market prices scale.

### Phase 2: The Parameter Optimization Pitfall (The Chasing-Noise Defect)

* **The Next Shifting Goalpost:** To fix the absolute value problem, we attempted to build a system that calculated the "best parameters" for conventional indicators over a short sampling window (e.g., dynamically hunting to see if a 9-period, 14-period, or 21-period indicator configuration worked best over the last 100 samples).
* **The Mathematical Failure:** This creates an algorithmic form of curve-fitting (data dredging). Broad parameter searches over short histories make impressive chance fits increasingly likely; an optimized in-sample parameter is not forward evidence.

**The Pivot:** Indicators must never be treated as "magic entry lines." They must be treated as **Feature Extractors** that simplify raw price physics into mathematical transforms.

**New Working Design:** Inspired by statistical-finance literature, the engine tests unitless transforms so nominal price and activity levels do not dominate comparisons. Standardization is a design choice to validate, not proof of predictability.

### Phase 3: Structural Decoupling (The Final Pivot)

* **The Resolution:** We shifted the core framework model completely:
  * **Old Model:** *“Find a combination of indicators matching whatever customized parameters or timeframes happen to look best in hindsight.”*
  * **New Model:** *“Find a combination of multi-timeframe structural states using fixed, unitless statistical distances.”*
* **The Intuition:** Indicators are treated as **Feature Extractors**, not magic entry targets. Unitless statistical relationships such as Z-scores are candidate representations whose readiness and predictive value still require testing.

### Phase 4: The Information-Space Transition (Implemented Sampling Hypothesis)

* **The Chronological Friction:** The project hypothesized that fixed clock intervals can represent very different activity levels and that cross-timeframe joins add alignment risk.
* **The Implemented Pivot:** The active prototype replaced clock-time aggregation with one volume-derived sequence. This removes cross-timeframe joins from the active path, but it does not prove activity-balanced sampling is superior or eliminate warm-up, boundary-leakage, or look-ahead risks. Dollar bars are an unimplemented alternative, not current behavior.
* **The Intended Multi-Scale Paradigm:** Multiple rolling lookbacks on one ordered row sequence remain an intended experiment. The standard factory currently hardcodes only `lookback_scales=[2]`; horizon selection and readiness are unresolved Phase 5 decisions.
* **The Agnostic Leaderboard:** The engine remains completely blind to descriptive strategy names ("Trend" vs. "Mean Reversion") and treats discovered combinations as anonymous serial numbers. Persistence currently upserts a discovered serial with legacy `is_active = 1`, and rediscovery can update and reactivate that row. Absence from a later exploratory manifest does not deactivate it, and the flag does not mean that a candidate is currently working, economically valid, or Research-Validated. No decay, degradation, suspension, or reactivation policy is frozen; `RISK-P2-007` must be resolved before this status can support forward handoff or execution decisions. The Phase 5 roadmap requires replacing standard error alone with a search-wide empirical-null gate before any candidate can support a research claim.

---

## 3. The Core Thesis (Hypotheses To Falsify)

The research program tests three working hypotheses. None is established by the current prototype.

### A. Possible Short-Horizon Structure

Short-term directional tendencies may exist in QQQ trade-derived states. Order splitting, temporary pressure, inventory effects, and liquidity changes are possible latent explanations, but the trades-only feed cannot identify which participants traded or whether any observed sequence belongs to one parent order.

The controlled experiment asks only whether observable states contain reproducible forward information after costs. It does not claim to detect institutional footprints or infer a causal narrative from a winning pattern.

### B. Multi-Scale Information Over Time-Space

The working hypothesis is that specific pairs and triplets of unitless measurements may contain more short-horizon forward information when sampled by market activity than individual clock-time transforms. This is an empirical claim to falsify, not an established benefit of volume-time sampling.

Intended future experiments may calculate rolling deviations across a small, pre-registered set of volume-derived horizons. A single ordered sequence simplifies row alignment, but it does not prevent a defective bar rule, warm-up contamination, label overlap, fold leakage, or downstream look-ahead.

### C. The Reality of Fleet Return Space

If short-lived relationships exist, they may change or disappear. The current data cannot attribute their beginning or end to institutional blocks, execution targets, or any specific participant class.

The system treats these environments as possible transient hidden states. The standard evaluator currently uses fixed-horizon price differences as exploratory outcomes; a dimensionless Triple-Barrier rule is an intended Phase 5 contract, not active production behavior. The engine neither harvests returns, places trades, nor implements trailing-stop or continuous-regime exits.

## 4. The Discretization Strategy (The X-Axis Logic)

The current combinatorial miner enumerates co-occurring true/false feature states; it does not accept arbitrary continuous vectors as candidate items. The present architecture therefore maps declared continuous statistics into Z-score buckets before enumerating pairs and triplets. This is a project-specific representation choice, not a limitation of computers, a claim that continuous data must be binary, or evidence that discretization is inherently superior to continuous modeling.

### Step 1: Extractors vs. Evaluators

The logic is cleanly split into two agnostic, sequential pipeline processes:

1) **Extractors (intended contract):** Modules calculate transforms over an explicit, pre-registered set of lookback horizons ($H$). The illustrative `LOOKBACK_HORIZONS = [5, 13, 34, 89]` array is not present in the active `config.py`; the standard factory currently uses only `[2]`. Trying multiple horizon sets expands the search family and does not eliminate human bias.
2) **Evaluators (intended contract):** Modules map ready extractor outputs into declared binary states. The exact standardization horizons remain Pending Audit; the active transformer uses the factory's two-row scale, not `X_NUM_SAMPLES = 100`.

### Step 2: The Z-Score Standardization

To reduce dependence on nominal financial units (dollars and transaction sizes), the intended design uses the rolling Z-score formula:

$$Z = \frac{x - \mu_H}{\sigma_H}$$

Where:

* $x$ = The current value of a declared raw transform. The feature examples in this intended contract are not all active production fields.
* $\mu_H$ = The rolling mean over the pre-registered standardization horizon $H$.
* $\sigma_H$ = The rolling standard deviation over the same horizon $H$.

The active factory currently supplies `lookback_scales=[2]` directly to the transformer. `X_NUM_SAMPLES = 100` is currently passed to the miner as `min_support`; it is not the transformer's baseline window. Phase 5 must separate these meanings before the formula can be treated as an implementation specification.

#### Critical Context & Implementation Guardrails

When translating this formula into vectorized execution blocks, we must calculate an independent, moving standard deviation ($\sigma$) matching the exact baseline window size of the moving mean ($\mu$).

Both statistical inputs ($\mu$ and $\sigma$) MUST update continuously in memory, sampling-row by sampling-row, after each experimental row completes.

Warm Boot and extended-hours ingestion are operational attempts to populate rolling state before the regular session. They do not ensure complete, stable features at the opening bell; feed completeness and explicit feature readiness remain separate requirements.

### Step 3: Mapping the Feature Matrix (The Bucketing Process)

For the current miner, each ready feature transform is mapped into one of six human-specified Z-score regions and represented by mutually exclusive binary columns (nodes). This produces the true/false vocabulary required by the pair/triplet enumerator and reduces nominal-unit dependence after standardization. It does not capture an entire distribution, eliminate tuning or curve-fitting, remove directional context, or establish an advantage over continuous alternatives. The number of buckets and their boundaries are research parameters chosen by people; their predictive value is unvalidated and every executed alternative belongs to the declared trial family.

For illustration, an intended rolling feature transform such as `VOLUME_VOLATILITY`, measured over a lookback horizon ($H$), would be mapped using the following declared boundaries:

| Column Key (Feature ID) | Mathematical True Condition | Operational Interpretation |
| :--- | :---: | ---: |
| `H[X]_[FEAT]_lt_neg2` | $Z \le -2.0$ | Extreme low statistical state |
| `H[X]_[FEAT]_lt_neg1` | $-2.0 < Z \le -1.0$ | Below-baseline statistical state |
| `H[X]_[FEAT]_baseline` | $-1.0 < Z < 1.0$ | The Normal Zone (Mean Activity Baseline) |
| `H[X]_[FEAT]_gt_1` | $1.0 \le Z < 2.0$ | Above-baseline statistical state |
| `H[X]_[FEAT]_gt_2` | $2.0 \le Z < 3.0$ | High positive statistical state |
| `H[X]_[FEAT]_gt_3` | $Z \ge 3.0$ | Extreme positive statistical state |

The active transformer emits price-velocity, tick-rule signed-volume, and tick-count Z-scores before the matrix applies configured buckets. The current factory uses one two-row lookback, and warm-up values are incorrectly emitted as `0.0`; the broader multi-feature/multi-horizon layout remains an intended contract.

#### Information-Scale Sequencing (Narrow Alignment Property)

Using one ordered bar sequence removes the active system's need to anchor disparate timeframes. It does not eliminate look-ahead bias by architecture.

The intended multi-scale experiment would compute every pre-registered horizon on the same ordered bar sequence. The active pipeline does not yet implement that horizon set.

Features are evaluated after a bar completes and share its `bar_id`. Causal completion is necessary but not sufficient: the current threshold collapse, warm-up-zero behavior, overlapping labels, and unpurged split remain open evidence defects.

## 5. Combinatorial Complexity & Hardware Scaling

To maintain structural agility and prevent execution lag, the engine operates within strict hardware bounds. The framework relies on automated frequent itemset generation via Python's `itertools` library to eliminate code hardcoding.

### The Scaling Math

Let $N$ equal the total number of unique binary nodes (columns) generated by the discretization layer:
$$N = \text{Lookback Horizons } (H) \times \text{Feature Transforms} \times \text{Z-Score Buckets}$$
The number of possible $K$-feature combinations evaluated by the mining loop is determined by the binomial coefficient:
$$\binom{N}{K} = \frac{N!}{K!(N - K)!}$$

**Simplistic Explanation:** Think of your total matrix columns ($N$) as a deck of unique cards, and a strategy combination ($K$) as a 3-card hand dealt from that deck. The Binomial Coefficient is simply the mathematical formula that tells us exactly how many unique 3-card hands can possibly be dealt from that deck. It guarantees we calculate and test every single unique combination without missing any or repeating duplicates.

### Illustrative Multi-Horizon Configuration (Not Active Production Wiring)

The following example shows how a declared feature universe would scale. It is not the standard pipeline's current initialization and is not a pre-registered Phase 5 search family:

* **Lookback Horizons List ($H$):** Dynamic sizing via `len([5, 13, 34, 89])` = 4 Horizons
* **Feature Transforms:** 4 (`PRICE_Z_SCORE`, `BAR_RANGE_Z_SCORE`, `VELOCITY`, `LIQUIDITY_COMPRESSION`)
* **Z-Score Buckets:** 6
* **Total Matrix Columns ($N$):** $4 \times 4 \times 6 = 96 \text{ binary columns}$

Evaluating all possible **3-feature combinations** ($K = 3$):

$$\binom{96}{3} = \frac{96 \times 95 \times 94}{3 \times 2 \times 1} = 142,880 \text{ unique strategic serial numbers}$$

*Operational implication:* Expanding from two to four horizons can create 142,880 triplets in this illustration. Runtime, memory use, and statistical search cost must be measured on declared datasets; no unrecorded benchmark or predictive benefit is implied.

### 5.5 Intended Walk-Forward Guardrails Versus Current Behavior

The earlier intended design used activation-density limits. The current standard evaluator does **not** implement that design: it uses one fixed 70/30 row split, a fixed-horizon price-difference label, and the legacy standard-error gate, with no purge, embargo, multiple folds, or search-wide correction.

The following is retained as historical/intended design, not implemented or validated behavior:

1. **Activation-based sampling:** A future contract may define eligibility by independent resolved activations rather than arbitrary row percentages.
2. **In-sample candidate record:** A combination that passes frozen discovery requirements may be serialized with metadata such as:
   * `serial_number`
   * `features` (e.g., `["H5_PRICE_Z_SCORE_gt_2", "H50_VELOCITY_lt_neg1", "H5_LIQUIDITY_COMPRESSION_gt_1"]`)
   * `depth` ($K=3$)
3. **Future forward guardrail:** Any later-data test must preserve readiness without allowing warm-up rows, label paths, or repeated snapshots to leak evidence across a boundary. Exact activation requirements remain Pending Audit; 100 in-sample or out-of-sample activations are not current constitutional values.

## 6. The Forward-Testing & Labeling Module (The Y-Axis Logic)

The intended Phase 5 discovery contract uses a dimensionless **Triple-Barrier Labeling Framework** to test forward direction under one shared rule. The exact outcome encoding remains Pending Audit. This section is a required design, not current production behavior: `core_shared/pipeline_factory.py` presently wires `FixedHorizonCalculator`, while the optional `TripleBarrierCalculator` uses internally consistent dollar changes/thresholds and emits dollar outcomes rather than implementing the intended dimensionless contract.

Instead of tracking calendar intervals, the labeling engine operates strictly on future vertical row sequence indices within the immutable volume-bar database array.

### Step 1: Dynamic Coordinate Allocation & Volatility Elasticity

Under the intended contract, when a combination activates at row $t_0$, the evaluator would register the activation price ($P_0$) and project three boundaries. Exact parameters remain Pending Audit:

1. **The Upper Barrier (Profit Capture / Outperformance Catalyst):** One illustrative dimensionless form applies a causal return-volatility estimate ($\sigma_H$) over a pre-registered history ending at $t_0$:
   $$Upper\_Barrier = P_0 \times e^{k_{upper}\sigma_H}$$
2. **The Lower Barrier (Structural Invalidation / Risk Exhaustion):** The corresponding illustrative lower boundary is:
   $$Lower\_Barrier = P_0 \times e^{-k_{lower}\sigma_H}$$
3. **The Vertical Index Barrier (Information Exhaustion Limit):** An intended strict row-count constraint (for example, a future semantically narrow exhaustion field). `BAR_EXHAUST_LIMIT` is not defined in the current `config.py`; the active fixed-horizon evaluator uses `Y_FORWARD_WINDOW = 10`, while the optional Triple-Barrier class defaults to 30 rows.

**Equation Definitions:**

* **$P_0$ (Activation Close Price):** The anchor point. It is the closing price of the exact volume bar where your pattern evaluated to `True`.
* **$\sigma_H$ (Information-Space Volatility):** A causal percentage-return volatility estimate over an unresolved, pre-registered history $H$. No value for $H$ is selected in this audit.
* **$k_{upper} / k_{lower}$:** Pre-registered multipliers. No values are selected in this audit.

**Mechanical intent:** Under a dimensionless implementation, increasing estimated volatility would widen the barriers and decreasing it would narrow them. The exact barrier mapping, estimator, history, and multipliers remain Pending Audit; the equations above are an admissible example, not a frozen implementation choice.

*Research hypothesis:* A causal volatility-scaled rule may make labels more comparable across volatility regimes. Whether it reduces noise, and what floor is valid, must be tested rather than assumed.

### Step 2: Vectorized Horizon Scanning & Overlap Guardrails

The intended evaluator would inspect rows after $t_0$ through the frozen exhaustion boundary and determine which boundary was reached first:

* **Upper-barrier resolution:** The path touches/exceeds the upper boundary before the lower or exhaustion boundaries.
* **Lower-barrier resolution:** The path touches/falls below the lower boundary before the upper or exhaustion boundaries.
* **Vertical exhaustion:** The full frozen horizon ends without a horizontal touch. Whether this becomes a neutral category, a signed terminal return, or another pre-registered encoding remains Pending Audit. A trailing partial path remains unresolved.

#### Critical Implementation Constraints

> **Phase 5 status:** These are constitutional requirements, not descriptions of the current implementation. Both controls remain open in `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md`.

1. **Array Boundary Protection (required):** A forward path cannot be labeled if the available slice is shorter than the frozen exhaustion horizon. An activation within this trailing edge must remain unresolved until enough future data exists; it cannot be converted into a neutral label from a partial slice.
2. **Serial Multi-Activation Lockout (required):** To prevent double-counting, once an activation at $t_0$ is accepted, subsequent triggers of that same serial number must be bypassed until the event resolves. This creates non-overlapping event episodes; it does not prove that separate episodes or correlated patterns are statistically independent.

### Step 3: The Legacy Variance Filter (Exploratory Only)

The implemented evaluator computes a standard-error statistic over triggered forward outcomes. Activations are not yet unique because serial lockout and stable evidence IDs are absent, so this statistic is descriptive rather than a graduation proof:

$$SE = \frac{\sigma}{\sqrt{N}}$$

Where:

* $\sigma$ = The standard deviation of the pattern's triggered historical forward returns (trade-to-trade chaos).
* $N$ = The dynamic, real-time trigger count of that specific pattern serial number.

#### Boundary Conditions & Stopping Parameters

1. **The Legacy Minimum Sample Floor (`HARD_MIN_TRIGGER_FLOOR = 12`):** The active OOS gate refuses fewer than 12 outcomes. Twelve is an inherited engineering value, not a universal statistical sufficiency result; Phase 5 must evaluate its false-positive and power behavior inside the declared search.
2. **The Legacy Signal-to-Noise Gate (`STABILITY_THRESHOLD = 0.20`):** The current code retains a candidate row when Standard Error is no greater than 20% of absolute Net Edge:
   $$SE \le 0.20 \times |\text{Net Edge}|$$

   In the active standard evaluator, **Net Edge** is the arithmetic mean of raw fixed-horizon dollar price differences:
   $$\text{Net Edge}_{current} = \frac{1}{N}\sum_{i=1}^{N} (P_{i+Y} - P_i)$$

   *Interpretation limit:* The `SE / |Net Edge|` comparison does not control the overlapping, high-dimensional search, does not incorporate costs, and is not a validated confidence level. Phase 5 retains it only as a descriptive statistic until the full search defeats a dependence-preserving empirical null.
3. **The Documented Ceiling (`HARD_MAX_TRIGGER_CEILING = 200`):** The constant exists, but the active `evaluate_adaptive_gate()` does not enforce it. Its earlier rationale is not validated and must not be described as current protection.

### Step 4: Exploratory Evaluator Metrics

For each candidate retained by the legacy gate, the evaluator reports descriptive metrics on the later 30% row slice. These outputs are not independent confirmation and do not account for costs or the complete search:

1. **Later-Slice Hit Rate:** `count(outcome > 0) / N`; zero outcomes remain in the denominator.
2. **Mean Outcome:** Arithmetic mean of the raw fixed-horizon dollar differences, stored under the legacy `oos_net_edge` name.
3. **Descriptive Standard Error:** Sample standard deviation divided by `sqrt(N)` over overlapping triggered outcomes.

The later slice is not independent research confirmation because costs, purge, embargo, multiple folds, lockout, and search-wide calibration are absent.

### Step 1-4 Intended Cohesion And Current Gap

The intended contract connects causal percentage-volatility barriers, discrete resolved events, search-wide calibration, and later-data economic evaluation. The current standard pipeline instead combines a fixed-horizon price difference with overlapping activations and a per-pattern legacy gate; its rows remain exploratory.

## 7. The Systematic Risk Checklist (Unintended Consequences)

Operating in Information-Space does not insulate the research engine from execution slippage, selection bias, or other empirical failure modes. Its abstraction also introduces three material risks. The sections below distinguish implemented behavior from unresolved or proposed controls; no proposed control may be described as evidence protection until it is implemented and validated.

### 1. The Multi-Testing Data Mining Mirage (The Ghost Parade)

* **The Risk:** Due to the sheer scale of the combinatorial search space engineered in `config.py`, the engine evaluates thousands of unique logic hands simultaneously. Under the laws of family-wise error rate (FWER, is the probability of making at least one Type I error, *a false positive*, when conducting multiple statistical tests simultaneously), pure random noise will occasionally generate a pattern that satisfies the Variance-Driven Adaptive Filter ($SE \le 0.20 \times |\text{Net Edge}|$) by statistical coincidence.
* **Required Mitigation (Phase 5; not yet complete):** A chronological out-of-sample guardrail remains necessary but is not sufficient after searching many correlated combinations. The complete feature, mining, labeling, and validation process must also beat a dependence-preserving empirical-null distribution of the strongest search-wide accidents, followed by purged multi-fold testing and a sealed holdout. Candidates that fail any gate are excluded from the research manifest.

### 2. Microstructural Volatility Compression Trap (The Penny Noise Vulnerability)

* **The Risk:** During extended periods of extreme market compression, a rolling return-volatility estimate ($\sigma_H$) can collapse toward zero. In an illustrative exponential mapping, $P_0 \times e^{\pm k\sigma_H}$ then contracts toward $P_0$. An ultra-low estimate can therefore make ordinary price noise resolve an event too easily.
* **Required Mitigation (not implemented):** A percentage-unit volatility floor must be defined and validated before the barrier calculation can be trusted. The statistical floor must remain distinct from an economic tradeability gate based on tick size, spread proxy, and pessimistic round-trip costs; neither may be tuned on the sealed holdout.

### 3. Information Density Asymmetry (P3 Future Hypothesis — Not Implemented)

* **The Risk:** Volume bars are intended to make activity per row more comparable, but the current adaptive rule fails that objective and activity-derived rows still vary in wall-clock duration. A fixed future row count can therefore represent very different elapsed times and conditions. Participant identity or institutional liquidation cannot be inferred from trades alone.
* **Proposed Future Mitigation (not implemented):** A future, pre-registered experiment may record each Information Bar's elapsed wall-clock duration and test whether prolonged low-activity intervals systematically distort neutral outcomes. The current leaderboard does not calculate Information Density Skew and applies no density-based score penalty. Any future penalty must be trial-counted, validated against the empirical null, and confirmed without using the sealed holdout for tuning.
