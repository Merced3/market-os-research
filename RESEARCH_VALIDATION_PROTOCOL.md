# Research Validation Protocol

> **Status: DRAFT — NOT YET FROZEN**
>
> This document is the research constitution for Phase 5. A result is exploratory and cannot support capital allocation until this protocol is reviewed, versioned, frozen before the experiment, and followed without post-result edits.

## Mission And Research Boundary

The research engine continuously searches for temporary, short-horizon microstructural relationships and may emit a candidate only when evidence exceeds a pre-registered standard. Insufficient evidence must produce `NO_ACTION`.

The initial controlled thesis is:

> Temporary liquidity exhaustion or short-term price pressure may be detectable from QQQ trade-derived Information Bars over minutes-to-hours horizons and may contain forward information after pessimistic costs.

The engine discovers and validates candidates. It does not place orders, size positions, allocate capital, optimize trailing stops, or manage continuous exposure.

## Decision Vocabulary

- **Decided:** Adopted for the next pre-registered experiment. Changing it creates a new trial.
- **Hypothesized:** Plausible but unproven. It must not be described as functioning or beneficial.
- **Pending Audit:** Required decision or evidence that remains unresolved. Confirmatory testing cannot pass while a required item is pending.

## Current Decision Register

| Topic | Status | Current position |
| --- | --- | --- |
| First controlled asset | **Decided** | QQQ |
| Discovery interpretation | **Decided** | Discrete, resolved pattern events; repeated activations are locked out per serial number |
| Candidate combination depth | **Decided for initial audit** | Pairs and triplets only |
| Feature data | **Decided for initial audit** | Trades-only experiment; quote/L2 absence is a known limitation |
| Research horizon | **Hypothesized** | Minutes to hours measured in Information Bars, not multi-day prediction |
| Multi-scale feature horizons | **Pending Audit** | Must be explicit and pre-registered; no post-result horizon optimization |
| Information Bar threshold | **Pending Audit** | Must be selected without optimizing on confirmatory or holdout results |
| Discovery label | **Decided in principle** | One percentage-based Triple Barrier shared by every candidate |
| Cost model | **Pending Audit** | `FRICTION_COST = 0.0005` exists, but one-way/round-trip and spread inclusion must be defined before economic testing |
| Multiple-testing control | **Decided in principle** | Search-wide empirical-null threshold; FDR deferred |
| Final holdout | **Decided in principle** | Quarantined QQQ period; 30 trading days is provisional pending power/activation analysis |
| Primary benchmark | **Decided** | Cash/net-positive return after costs, with exposure-normalized and passive QQQ context also reported |
| Information Density Skew | **Hypothesized** | P3 future experiment; no current score or penalty |
| Trailing/continuous-regime exits | **Hypothesized** | Future execution study; excluded from discovery and current scoring |

## Constitutional Mandates

### 1. Pre-Registration And Trial Accounting

Every meaningful run receives a trial ID before execution. Its dataset boundaries, hashes, feature horizons, Information Bar definition, bucket definitions, label parameters, cost assumptions, combination depths, null construction, folds, seeds, and decision thresholds must be recorded in `RESEARCH_TRIAL_LEDGER.md`.

Every attempted variation counts—including failed configurations, human-requested reruns, and changes suggested after inspecting results. A favorable run cannot erase prior trials from the search family.

### 2. Feature Readiness

Unavailable history is not the valid Z-score `0.0`.

- Warm-up state must be represented explicitly as unavailable/readiness metadata.
- Zero variance, invalid input, and a genuine zero Z-score are distinct states.
- A pattern is eligible only when every constituent feature is ready.
- Support denominators count eligible observations only.
- No confirmatory mining may begin until these rules are implemented and tested.

### 3. Percentage-Based Triple Barrier

Barrier volatility must be dimensionless. For completed prices (P_t), the default return definition is:

$$r_t = \ln\left(\frac{P_t}{P_{t-1}}\right)$$

At activation (t_0), estimate volatility only from returns available at or before (t_0). A dimensionally valid proportional form is:

$$\sigma_{eff} = \max(\sigma_{log}, \sigma_{floor})$$

$$P_{upper} = P_0 \times e^{k_{upper}\sigma_{eff}}$$

$$P_{lower} = P_0 \times e^{-k_{lower}\sigma_{eff}}$$

The exact estimator, history window, multipliers, exhaustion horizon, and percentage-unit floor must be pre-registered. They may not be optimized separately for each pattern.

The statistical volatility floor and the economic-cost gate are separate concepts. A candidate must also have enough expected movement to exceed pessimistic round-trip costs by a pre-registered margin. Round-trip cost is not silently substituted for volatility without a documented unit conversion and validation test.

### 4. Serial Multi-Activation Lockout

Pattern discovery uses discrete events:

1. The first eligible activation for a serial number opens one hypothetical event.
2. Further activations of that same serial number are ignored until the event reaches an upper barrier, lower barrier, or vertical exhaustion index.
3. Exactly one resolved outcome and one activation/resolution identity are recorded.
4. Other serial numbers remain independently eligible; the lockout is not global.
5. A path lacking enough future rows remains unresolved and cannot be labeled neutral.

Serial lockout does **not** by itself prevent repeated evidence across overlapping evaluation snapshots. Stable activation IDs and evidence-window IDs must prevent the same resolved event from being persisted or counted again as new proof.

### 5. Purging And Embargo

- Any training activation whose forward label path reaches into a validation fold is purged.
- Each validation boundary is followed by an embargo at least as long as the maximum forward labeling horizon unless a stricter pre-registered rule applies.
- Rolling feature state may use prior rows for warm-up, but those rows cannot contribute labels or candidate selection across the boundary.
- Fold construction remains chronological.

### 6. Empirical Null And Search-Wide Graduation

The complete search must be calibrated against data in which the feature-to-future relationship has deliberately been broken while realistic serial dependence is retained.

- Use a pre-registered block permutation or block bootstrap of outcomes relative to features.
- Run the entire production-equivalent construction, mining, labeling, and validation pipeline for every null replicate.
- Record reproducible seeds, block rules, repetitions, pipeline commit, search size, and maximum null statistics.
- The graduation threshold is derived from the strongest results produced by the full null search, not from a pattern viewed alone.
- The current `SE <= 0.20 × |Net Edge|` rule may remain a descriptive statistic but is not sufficient evidence of alpha.
- FDR is deferred. The initial audit targets strict search-wide false-positive control.
- Null calibration must include every tried horizon set, bar threshold, bucket definition, label variant, and rerun in the declared experiment family.

### 7. Economic Evaluation

- Label imbalance and win rate are not profit.
- Entry and exit prices must be executable conventions defined before testing. Because an activation is known only after its bar closes, the completed activation close cannot be assumed fillable; the initial convention must use the first causally available subsequent price plus pessimistic costs.
- Spread, friction, fees, slippage, and latency assumptions must be explicit, pessimistic, unit-tested, and applied without double counting.
- Because the initial feed contains trades but no quotes, any spread assumption is a model limitation—not observed truth.
- Report net return, exposure, turnover, drawdown, activation count, uncertainty, and fold-level results.
- Compare candidates with cash, matched random entries, unconditional direction over identical holding periods, simple pre-registered velocity/imbalance rules, and passive QQQ context.
- One generic label/exit contract applies during discovery. Exit optimization belongs to a later, separately trial-counted execution study.

### 8. Walk-Forward Falsification

- Use multiple chronological folds with purge and embargo, not one favorable split.
- Freeze the full experiment before running folds.
- Report every fold, the worst fold, dispersion, and coverage.
- A pre-registered pass rule must reject candidates that depend on one period, horizon, or bar threshold.
- Overlapping live snapshots are operational evaluations, not independent folds.

### 9. Sealed Holdout

- Record exact timestamps, source, data hash, access history, protocol version, and code commit before release.
- Do not use the holdout for feature selection, null calibration, threshold setting, debugging, or fold design.
- Thirty recent QQQ trading days is a provisional minimum, not proof of adequate power. The release plan must also specify a minimum number of independent eligible activations and reasonable condition coverage.
- Run the frozen system once and publish failures as well as successes.
- If prior-stage candidates consistently lose after costs on the sealed holdout, reject the current trades-only QQQ thesis. Do not tune on that holdout.
- Once inspected, the period becomes ordinary research data. A changed thesis requires a new future holdout.

### 10. Paper Observation And Capital Boundary

Only candidates passing all prior mandates may enter forward paper observation. Paper observation uses versioned signals, shadow fills, live data-integrity telemetry, pre-registered duration/event requirements, and no quiet retuning.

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
