# Research Validation Protocol

> **Status: DRAFT — NOT YET FROZEN**
>
> This document is the research constitution for Phase 5. A result is exploratory and cannot support capital allocation until this protocol is reviewed, versioned, frozen before the experiment, and followed without post-result edits.

## Documentation Authority

When repository documents disagree, apply these boundaries rather than silently choosing the most convenient claim:

1. A frozen trial registration and its immutable run artifacts govern what was actually attempted in that experiment.
2. This protocol governs whether evidence may support a research claim once its required decisions are frozen.
3. Source code and deterministic tests govern what the current implementation does; they do not prove that the method is scientifically valid.
4. `KNOWN_LIMITATIONS_AND_RESEARCH_BACKLOG.md` governs the status and consequence order of known blockers.
5. `ENGINE_WHITE_PAPER.md` records hypotheses and intended mathematical contracts.
6. `DEVELOPMENT_LOG.md` and `README.md` provide engineering history and orientation, not research authority.

`RESEARCH_TRIAL_LEDGER.md` is append-only experiment memory across this hierarchy. Failed, invalid, and repeated attempts remain visible.

## Mission And Research Boundary

The first controlled research target is deliberately narrow: determine whether a small, pre-registered set of trade-derived QQQ market states contains reproducible short-horizon directional information after pessimistic execution costs. QQQ remains the first controlled experiment. Applying the architecture to another asset requires a separately registered experiment and does not inherit evidence from QQQ. A future continuous search may emit a candidate only when evidence exceeds a frozen standard. Insufficient evidence must produce `NO_ACTION`.

The initial controlled thesis is:

> Observable trade-derived QQQ states may contain reproducible directional information over short horizons after pessimistic costs.

Temporary liquidity exhaustion or short-term price pressure is one possible explanation to test, not an observed cause. A trades-only feed cannot identify institutions, reconstruct parent orders, prove true aggressor side, or observe executable quotes and depth.

The engine constructs and challenges exploratory candidates. It does not place orders, size positions, allocate capital, optimize trailing stops, or manage continuous exposure.

## Decision Vocabulary

- **Decided:** Adopted for the next pre-registered experiment. Changing it creates a new trial.
- **Hypothesized:** Plausible but unproven. It must not be described as functioning or beneficial.
- **Pending Audit:** Required decision or evidence that remains unresolved. Confirmatory testing cannot pass while a required item is pending.

## Current Decision Register

| Topic | Status | Current position |
| --- | --- | --- |
| First controlled asset | **Decided** | QQQ; every other asset requires a separately registered experiment |
| Discovery interpretation | **Decided requirement; not implemented** | Discrete, resolved pattern events; repeated activations must be locked out per serial number |
| Candidate combination depth | **Decided for initial audit** | Pairs and triplets only |
| Feature data | **Decided for initial audit** | Trades-only experiment; quote/L2 absence is a known limitation |
| Provider-Evidence Preservation Boundary | **DECIDED REQUIREMENT / IMPLEMENTED** | Provider trade evidence required to reconsider identity, ordering, timing, quantity, report semantics, or provenance must survive normalization. Preserving evidence does not authorize feature use, eligibility decisions, sampling use, or interpretation. For M1A, the implemented `provider_evidence` envelope applies to the Massive/Polygon live and historical trade paths beside compatibility `{p,s,t}`; this is neither a provider-universal nor frozen complete data contract. |
| Canonical observation/replay clock | **Pending Audit** | Compatibility `t` remains temporarily, while provider-native timestamps and their honest resolutions are preserved. The M1B seam-parity diagnostic measures live FIFO, SIP-time, participant-time, and sequence relationships without selecting among them. M1B must still decide the canonical clock without manufacturing precision. |
| Historical ordering and live-overlap identity | **Pending Audit** | Ordering/tie-break policy, sequence reset/gap/duplicate/decrease/reconnect semantics, and the historical/live overlap identity rule remain unresolved for M1B. The implemented Massive-specific seam-parity diagnostic can classify bounded comparison evidence, but it does not install an order, identity, or deduplication rule or repair the Warm Boot seam. |
| Canonical trade-size semantics | **Pending Audit** | Conventional and fractional/decimal provider representations are preserved when supplied; the canonical sampling quantity has not been selected. |
| Trade eligibility and report semantics | **Pending Audit** | Condition, correction, venue/TRF, late/out-of-sequence, odd-lot, and session policies remain unresolved. The M1B diagnostic may expose raw native values, container/type mismatches, and correction-bearing history for comparison; it does not interpret or filter them. Missing metadata must not be interpreted as a false, zero, or normal state. |
| Provider-evidence feature authorization | **Pending Audit** | No preserved provider metadata is currently authorized as a feature. Any future use must be explicit, pre-registered, and counted in the research family. |
| Research horizon | **Pending Audit** | Short-horizon only; the first experiment must define whether the forward horizon is governed by sampling-row count, elapsed wall-clock time, or both. Multi-day prediction is outside the initial thesis. |
| Multi-scale feature horizons | **Pending Audit** | Must be explicit and pre-registered; no post-result horizon optimization |
| Information-Bar construction | **Pending Audit** | Sampling family, rule, parameters, session behavior, and whole-trade overshoot policy remain unresolved. Current production wiring has a confirmed threshold-collapse defect and is not a valid default. |
| Z-score bucket boundaries | **Pending Audit** | Human-specified discretization parameters required by the current combinatorial miner; predictive value and superiority to continuous representations are unvalidated |
| Discovery label | **Decided in principle; not implemented in production** | One dimensionless percentage-based Triple Barrier shared by every candidate; exact event/outcome encoding is Pending Audit, and the standard pipeline currently uses a fixed-horizon price difference |
| Cost model | **Pending Audit** | `FRICTION_COST = 0.0005` exists but is not applied by the standard evaluator; one-way/round-trip units and spread inclusion must be defined before economic testing |
| Multiple-testing control | **Decided in principle** | Search-wide empirical-null threshold; FDR deferred |
| Final holdout | **Decided in principle** | Quarantined QQQ period; 30 trading days is provisional pending power/activation analysis |
| Primary benchmark | **Decided** | Cash/net-positive return after costs, with exposure-normalized and passive QQQ context also reported |
| Information Density Skew | **Hypothesized** | P3 future experiment; no current score or penalty |
| Candidate active/inactive semantics | **Pending Audit** | `is_active = 1` is a sticky legacy persistence flag, not current efficacy or validity; see `RISK-P2-007` |
| Trailing/continuous-regime exits | **Hypothesized** | Future execution study; excluded from discovery and current scoring |

## Constitutional Mandates

### 1. Pre-Registration And Trial Accounting

Every meaningful research run receives a trial ID before execution. Its dataset boundaries, hashes, feature horizons, Information-Bar definition, bucket definitions, label parameters, cost assumptions, combination depths, null construction, folds, seeds, and decision thresholds must be recorded in `RESEARCH_TRIAL_LEDGER.md`.

Every alternative that is actually executed, scored, or used to choose a design counts—including failed configurations, unchanged-parameter reruns, and human- or AI-requested reruns. Merely recording an unresolved option is not an executed trial. A favorable run cannot erase prior trials from the search family.

Changing the controlled asset creates a separate registered experiment. Results, parameters, and status from QQQ must not be silently transferred to another asset.

The deterministic Preliminary Integrity Audit diagnostics characterize engineering behavior. They do not register `RVA-0001`, calibrate a research parameter, or produce confirmatory evidence.

The M1B live/historical seam-parity probe is likewise an engineering diagnostic, not a research trial or a production seam policy. It preserves live adapter/FIFO order in a bounded artifact and can compare that artifact later with Massive REST evidence while keeping historical unavailability distinct from parity failure. Its finding classifications—**SUFFICIENTLY SUPPORTED**, **OBSERVED BUT NOT DOCUMENTED**, **DOCUMENTED BUT NOT EMPIRICALLY VERIFIED**, **CONTRADICTED**, and **UNRESOLVED**—describe evidence for the bounded comparison only. They do not by themselves change any **Pending Audit** decision, authorize provider metadata as a feature, establish a provider-universal contract, or register `RVA-0001`.

### 2. Information-Bar Research Contract

Information-Bar construction is a sampling hypothesis and the first causal dependency of every downstream row. The current standard wiring uses `lookback_window=1`, `initial_volume_floor=10.0`, and, after readiness, `rolling_mean × 0.0005`. A roughly 10-share first bar therefore produces a roughly 0.005-share next threshold and can collapse toward one-trade bars. The Preliminary Integrity Audit preserves this behavior in deterministic tests; it does not endorse it.

`Information Bar` is retained here only as a legacy roadmap and implementation term. Until a coordinated terminology migration is justified, research descriptions should prefer **experimental sampling row**, **activity-derived row**, or **volume-derived row**.

The proposed Milestone 1 comparison family is deliberately small: a clock-time baseline, fixed-volume sampling, and potentially fixed-dollar-volume sampling. These are proposals, not selected methods or parameter values. Adaptive-volume, entropy, imbalance, and run-bar variants are deferred unless later evidence or a diagnosed failure mode justifies adding them.

> Start small, establish that the representation/research pipeline behaves honestly, and expand only when evidence or a specific diagnosed failure mode justifies additional complexity.

Initial comparison is limited to outcome-independent representation and integrity diagnostics—not candidate profitability. The research design must ask:

- What does one completed row represent?
- Is construction deterministic and causal for an identical ordered trade stream?
- Does it collapse unintentionally toward one trade per row?
- What are the distributions of completed volume, trade count, and wall-clock duration?
- How is whole-trade overshoot represented?
- How do session boundaries and open/close conditions change those distributions?
- Are feed gaps and corrections observable rather than silently absorbed?
- How are trades larger than the active threshold represented?

Milestone 1 must not answer these questions by selecting a convenient formula or parameter from candidate returns.

Before any confirmatory mining:

- Freeze a versioned, causal bar-construction specification and distinguish its research parameters from operational queue/backpressure limits.
- Require positive, finite thresholds, deterministic output for identical tick streams, and no future information in threshold computation.
- Define what happens when one trade overshoots a boundary and how feed gaps, session boundaries, and corrections affect a bar.
- Report threshold trajectory, trades per bar, volume per bar, and wall-clock duration per bar as diagnostics.
- Count every construction actually tried in the declared experiment family; do not select a rule because its candidates look most profitable.

The replacement construction and all scientific parameter values remain **Pending Audit**. Until this contract is frozen, implemented, and tested, all downstream candidate evidence is exploratory and must be rerun after the construction changes.

### 3. Feature Readiness

Unavailable history is not the valid Z-score `0.0`.

- Warm-up state must be represented explicitly as unavailable/readiness metadata.
- Zero variance, invalid input, and a genuine zero Z-score are distinct states.
- A pattern is eligible only when every constituent feature is ready.
- Support denominators count eligible observations only.
- No confirmatory mining may begin until these rules are implemented and tested.

### 4. Percentage-Based Triple Barrier

Barrier volatility must be dimensionless. For completed prices (P_t), the default return definition is:

$$r_t = \ln\left(\frac{P_t}{P_{t-1}}\right)$$

At activation (t_0), estimate volatility only from returns available at or before (t_0). A dimensionally valid proportional form is:

$$\sigma_{eff} = \max(\sigma_{log}, \sigma_{floor})$$

$$P_{upper} = P_0 \times e^{k_{upper}\sigma_{eff}}$$

$$P_{lower} = P_0 \times e^{-k_{lower}\sigma_{eff}}$$

The exact barrier mapping, estimator, history window, multipliers, exhaustion horizon, and percentage-unit floor must be pre-registered. They may not be optimized separately for each pattern.

The statistical volatility floor and the economic-cost gate are separate concepts. A candidate must also have enough expected movement to exceed pessimistic round-trip costs by a pre-registered margin. Round-trip cost is not silently substituted for volatility without a documented unit conversion and validation test.

### 5. Serial Multi-Activation Lockout

Pattern discovery uses discrete events:

1. The first eligible activation for a serial number opens one hypothetical event.
2. Further activations of that same serial number are ignored until the event reaches an upper barrier, lower barrier, or vertical exhaustion index.
3. Exactly one resolved outcome and one activation/resolution identity are recorded.
4. Other serial numbers remain independently eligible; the lockout is not global.
5. A path lacking enough future rows remains unresolved and cannot be labeled neutral.

Serial lockout does **not** by itself prevent repeated evidence across overlapping evaluation snapshots. Stable activation IDs and evidence-window IDs must prevent the same resolved event from being persisted or counted again as new proof.

### 6. Purging And Embargo

- Any training activation whose forward label path reaches into a validation fold is purged.
- Each validation boundary is followed by an embargo at least as long as the maximum forward labeling horizon unless a stricter pre-registered rule applies.
- Rolling feature state may use prior rows for warm-up, but those rows cannot contribute labels or candidate selection across the boundary.
- Fold construction remains chronological.

### 7. Empirical Null And Search-Wide Graduation

The complete search must be calibrated against data in which the feature-to-future relationship has deliberately been broken while realistic serial dependence is retained.

- Use a pre-registered block permutation or block bootstrap of outcomes relative to features.
- Run the entire production-equivalent construction, mining, labeling, and validation pipeline for every null replicate.
- Record reproducible seeds, block rules, repetitions, pipeline commit, search size, and maximum null statistics.
- The graduation threshold is derived from the strongest results produced by the full null search, not from a pattern viewed alone.
- The current `SE <= 0.20 × |Net Edge|` rule may remain a descriptive statistic but is not sufficient evidence of alpha.
- FDR is deferred. The initial audit targets strict search-wide false-positive control.
- Null calibration must include every tried horizon set, bar threshold, bucket definition, label variant, and rerun in the declared experiment family.

### 8. Economic Evaluation

- Label imbalance and win rate are not profit.
- Entry and exit prices must be executable conventions defined before testing. Because an activation is known only after its bar closes, the completed activation close cannot be assumed fillable; the initial convention must use the first causally available subsequent price plus pessimistic costs.
- Spread, friction, fees, slippage, and latency assumptions must be explicit, pessimistic, unit-tested, and applied without double counting.
- Because the initial feed contains trades but no quotes, any spread assumption is a model limitation—not observed truth.
- Report net return, exposure, turnover, drawdown, activation count, uncertainty, and fold-level results.
- Compare candidates with cash, matched random entries, unconditional direction over identical holding periods, simple pre-registered velocity/imbalance rules, and passive QQQ context.
- One generic label/exit contract applies during discovery. Exit optimization belongs to a later, separately trial-counted execution study.

### 9. Walk-Forward Falsification

- Use multiple chronological folds with purge and embargo, not one favorable split.
- Freeze the full experiment before running folds.
- Report every fold, the worst fold, dispersion, and coverage.
- A pre-registered pass rule must reject candidates that depend on one period, horizon, or bar threshold.
- Overlapping live snapshots are operational evaluations, not independent folds.

### 10. Sealed Holdout

- Record exact timestamps, source, data hash, access history, protocol version, and code commit before release.
- Do not use the holdout for feature selection, null calibration, threshold setting, debugging, or fold design.
- Thirty recent QQQ trading days is a provisional minimum, not proof of adequate power. The release plan must also specify a minimum number of independent eligible activations and reasonable condition coverage.
- Run the frozen system once and publish failures as well as successes.
- If prior-stage candidates consistently lose after costs on the sealed holdout, reject the current trades-only QQQ thesis. Do not tune on that holdout.
- Once inspected, the period becomes ordinary research data. A changed thesis requires a new future holdout.

### 11. Paper Observation And Capital Boundary

Only candidates passing all prior mandates may enter forward paper observation. Paper observation uses versioned signals, shadow fills, live data-integrity telemetry, pre-registered duration/event requirements, and no quiet retuning.

The current persistence flag is not an eligibility decision. An upsert can set or restore `is_active = 1`, while omission from a later exploratory manifest has no defined effect. No decay window, missing-evaluation count, degradation rule, suspension rule, or reactivation policy is frozen. This ambiguity does not block the earliest falsification work, but `RISK-P2-007` must be resolved before persistence status can support forward handoff, economic claims, or execution review.

Phase 5 does not authorize live capital. A separate execution-engine review is required after paper evidence.

## Complexity Budget

For the first audit, simplicity is enforced by contract:

- Pairs and triplets only.
- One pre-registered Information Bar construction per confirmatory trial.
- One shared discovery label and barrier policy.
- No per-pattern horizon, stop, target, trailing exit, or duration optimization.
- No new feature is added because it improves the current holdout.
- Every additional knob expands the declared trial family and raises the empirical-null hurdle.

## Failure Is A Valid Result

The protocol succeeds when it accurately rejects unsupported candidates. `NO_ACTION`, rejection of every pattern, or abandonment of the trades-only thesis are valid outputs and must not trigger post-hoc relaxation of the gates.
