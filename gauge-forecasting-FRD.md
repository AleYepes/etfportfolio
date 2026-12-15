# FDR-001: Gauge Change Forecasting (`[forecast]` Stage — Historical Gauge-Space Panel Model)

**Status:** Proposed / Ready for Implementation  
**Scope:** Downstream forecasting of `empire_total` (`strength_determinants`) and `empire_quality` (`df_empire_quality`)  
**Pipeline Placement:** New `[forecast]` stage executing strictly *after* `[prep]` (`df_node_scores`, `df_quality_scores`, `df_empire_quality`) and quarantined from `[qa / audit]`.

---

## 1. Objective & Problem Statement

The Sovereign Country Gauge pipeline currently produces a longitudinal cross-sectional panel (`YEAR_FLOOR = 2000` through `TARGET_END_YEAR = CURRENT_YEAR`) scoring countries on structural power (`empire_total`, `empire_quality`) and forward/structural determinants (`future_growth`, `productivity_gauge`, `indebtedness_gauge`, `infrastructure_and_investment`, etc.).

This FDR specifies a forecasting layer (`[forecast]`) to:
1. **Generate $h$-year forward forecasts** ($h \in \{1, 3, 5\}$) of cross-sectional `score_z` and derived `0–100` percentile ranks (`score`) for `empire_total` and `empire_quality`.
2. **Empirically test predictability** via a strict, leakage-free walk-forward ablation study—verifying whether historical gauge levels, smoothed derivatives (rates of change), and Dalio’s structural leading pillars actually predict future changes ($\Delta Z_{i, t \to t+h}$) better than a naive persistence baseline (or whether `score_z` changes behave like noisy, unpredictable return series).

---

## 2. Settled Design Decisions & Rationale

### D1. Preserve Carry-Forward (`ffill`) in `[prep]`—Do Not Refactor Into Extrapolation
* **Decision:** `[prep]` (`run_gauge_engine`, Step 1) must keep `interpolate(limit_area="inside")` + `ffill(limit=carry_limit)` unchanged. No trend extrapolation may be introduced into `[prep]`.
* **Why:**
  1. `[prep]` is a **nowcasting** measurement of current structural standing. Extrapolating trailing missing years across volatile/event components (e.g., GDP growth, fiscal balances, strikes, disaster mortality) amplifies endpoint noise and degrades `2025 -> 2026` operational continuity.
  2. Baking extrapolations into `df_node_scores` would contaminate historical "actuals" with model assumptions, creating circularity and data leakage in `[forecast]`.
  3. `[forecast]` handles trailing `ffill` plateaus cleanly instead by (a) computing trailing derivatives over multi-year windows (`SLOPE_WINDOW = 5`) and (b) capping backtest ground-truth evaluation at `EVAL_END_YEAR = TARGET_END_YEAR - 2` (where lagging annual sources such as PWT, WDI, and V-Dem predominantly have real observations rather than `ffill` carry-forwards).

### D2. Gauge-Space Panel Modeling (Approach 1) Over Raw-Projection Replay
* **Decision:** Forecast directly in standardized gauge space (`df_node_scores`, `df_quality_scores`, `df_empire_quality`) using only the completed historical gauge panel—do **not** rely on external forward projections (such as IMF WEO `is_projection == True` rows) to drive the composite forecast.
* **Why:**
  1. Avoids anchoring the entire multi-pillar framework to a handful of external macro consensus projections (`IMF.PPPGDP`, `IMF.PPPPC`) while leaving remaining pillars static or extrapolated independently.
  2. Uses the full, harmonized historical gauge dataset consistently across every pillar.
  3. Directly tests the core thesis: whether historical gauge trajectories and leading structural pillars (`future_growth`, `productivity_gauge`, `indebtedness_gauge`, etc.) carry out-of-sample predictive power for future shifts in `empire_total` and `empire_quality`.

### D3. Predict Cross-Sectional Changes ($\Delta Z$) and Re-Standardize on the Single Z-Score Spine
* **Decision:** Model the $h$-year change $\Delta Z_{i, t \to t+h} = Z_{i, t+h} - Z_{i, t}$ rather than raw levels $Z_{i, t+h}$, then compute $\tilde{Z}_{i, t+h} = Z_{i, t} + \widehat{\Delta Z}_{i, t \to t+h}$ and pass the resulting cross-section through `_zscore_panel` and `_rank_from_z_panel`.
* **Why:**
  1. Structural power levels are highly persistent ($\rho(Z_t, Z_{t+3}) > 0.97$). Evaluating models on levels masks poor change prediction because a trivial random walk scores ~0.98. Modeling and evaluating on $\Delta Z$ isolates genuine predictive signal.
  2. `score_z` is zero-sum cross-sectionally each year. Re-applying `_zscore_panel` (`winsor_pct=(1.0, 99.0)`, `z_clip=4.5`) and `_rank_from_z_panel` enforces unit variance, tail clipping, and exact rank monotonicity with `score` (`0–100`) per Section 3.1 of the Methodology Manual.

### D4. Regularized Linear Panel Models Without Unregularized Country Fixed Effects
* **Decision:** Use `RidgeCV` (with internal `StandardScaler`) pooled across countries, **without** country fixed-effect dummy variables $\alpha_i$.
* **Why:**
  1. With ~20–25 annual time steps (`2000..EVAL_END_YEAR`) and overlapping $h$-year horizons, unregularized country fixed effects absorb cross-sectional variance and severely overfit historical country-specific drifts.
  2. Dalio’s structural pillars (`productivity_gauge`, `competitiveness`, `infrastructure_and_investment`, `governance_rule_of_law`) are correlated; $L_2$ regularization (`RidgeCV`) stabilizes weights across rolling windows.
  3. Because `z_level` (`std ≈ 1.0`) and `z_slope_5y` (`std ≈ 0.05–0.20`) live on different numerical scales, `StandardScaler` **must** be fit inside each training fold prior to Ridge penalization so slope features are not over-penalized.

### D5. Decompose `future_growth` Into Its Underlying Orthogonal Pillars in Feature Matrix
* **Decision:** Use `future_growth/working_age_growth`, `productivity_gauge/what_you_pay_vs_what_you_get`, `productivity_gauge/culture`, and `indebtedness_gauge` as predictors rather than feeding the aggregated `future_growth` node alongside its sub-nodes.
* **Why:** `future_growth` is an exact weighted Z-aggregation of those four sub-pillars. Passing them separately avoids exact collinearity and allows the model to learn empirically whether demographics, cost-adjusted productivity, culture, or debt actually lead changes in `empire_total` / `empire_quality`.

---

## 3. Pipeline Boundaries & Stage Isolation Contract

1. **Tag & Placement:** All forecasting code lives in dedicated `[forecast]` cell(s) executed after `[prep]` (`6a`/`6b`).
2. **Read-Only Inputs:**
   * `df_node_scores`, `df_quality_scores`, `df_empire_quality`
   * `UNIVERSE`, `TARGET_SET`, `DALIO_35`, `OBS_WEIGHTS`, `EMPIRE_RAW`
   * `YEAR_FLOOR`, `TARGET_END_YEAR`, `MIN_CROSS_SECTION`, `OUT_DIR`
   * `_zscore_panel`, `_rank_from_z_panel`, `_aggregate_weighted_z`
3. **Immutability:** `[forecast]` must **never** mutate `df_node_scores`, `df_quality_scores`, `df_empire_quality`, `df_comp_scores`, or overwrite `[prep]` parquet files (`component_scores.parquet`, `node_scores.parquet`, `rank_support.parquet`).
4. **Optional Persistence:** If persisted (`WRITE_FORECAST_OUTPUTS = True`), write strictly to separate artifacts:
   * `OUT_DIR / "forecast_backtest_metrics.parquet"`
   * `OUT_DIR / "forecast_backtest_preds.parquet"`
   * `OUT_DIR / "forecast_scores.parquet"`

---

## 4. Technical Specification

### 4.1 Calendar & Horizon Constants
* `FORECAST_HORIZONS = (1, 3, 5)`
* `SLOPE_WINDOW = 5` (trailing years `[t - 4 .. t]`; requires at least `SLOPE_MIN_OBS = 3` valid annual values)
* `EVAL_END_YEAR = TARGET_END_YEAR - 2` (e.g., `2024` when `TARGET_END_YEAR == 2026`)
* `LIVE_ORIGIN_YEAR = TARGET_END_YEAR` (with optional diagnostic comparison at `EVAL_END_YEAR`)
* `MIN_TRAIN_YEARS = 5` (minimum number of distinct origin years $t$ with $t + h \le T$ required before starting walk-forward evaluation at cutoff $T$)
* `MIN_WEIGHT_PRESENT = 0.70` (provenance floor on target nodes for training and evaluation)

### 4.2 Target Series Definitions
1. **Headline Targets:**
   * `empire_total`: `df_node_scores[df_node_scores["node_path"] == "strength_determinants"]`
   * `empire_quality`: `df_empire_quality`
2. **Sub-Determinant Targets (for Model 4):**
   * For `empire_total`: the 8 child nodes `strength_determinants/{k}` for $k \in \text{EMPIRE\_RAW}$, aggregated via `_aggregate_weighted_z` using `EMPIRE_RAW` weights.
   * For `empire_quality`: the 6 intensity-enabled determinants in `df_quality_scores` (`economic_output`, `financial_center`, `military`, `innovation_and_technology`, `trade`, `education`), aggregated via `_aggregate_weighted_z` using renormalized `EMPIRE_RAW` weights (matching `empire_quality_scores` in cell `6b`).

### 4.3 Feature Construction (Strictly Observable at Origin $t$)
For any target series $Z_{i, t}$ (country $i$, origin year $t$):

1. **Target State & Smoothed Derivative:**
   * `z_level`: $Z_{i, t}$
   * `z_slope_5y`: OLS slope of $Z_{i, s}$ against $s$ over $s \in [t - 4, t]$ (using only available non-NaN points in the window; NaN if fewer than `SLOPE_MIN_OBS = 3` points exist):
     $$\text{Slope}_5(Z_{i,t}) = \frac{\sum_{s \in W_t} (s - \bar{s})(Z_{i,s} - \bar{Z}_i)}{\sum_{s \in W_t} (s - \bar{s})^2}$$
     Units: Z-score change per year. *(Using a 5-year OLS slope rather than a 1-year difference suppresses single-year data-release and FX noise.)*

2. **Cross-Lens Level:**
   * `z_other_lens`: `empire_quality` `score_z` at $(i, t)$ when the target is `empire_total` (or a `strength_determinants/*` sub-node); `empire_total` `score_z` at $(i, t)$ when the target is `empire_quality` (or a `df_quality_scores` sub-node). Captures scale-vs-intensity catch-up or gap dynamics.

3. **Leading Structural Gauges (`score_z` from `df_node_scores` at $(i, t)$):**
   * `future_growth/working_age_growth`
   * `productivity_gauge/what_you_pay_vs_what_you_get`
   * `productivity_gauge/culture`
   * `indebtedness_gauge`
   * `infrastructure_and_investment`
   * `resource_allocation_efficiency`
   * `governance_rule_of_law`
   * `internal_conflict`
   * `wealth_values_gap`

   *(All feature series are already cross-sectionally standardized per year in `df_node_scores`, ensuring no look-ahead bias from future cross-sectional moments.)*

### 4.4 Sample Eligibility & Provenance Filtering
* **Training & Backtest Ground-Truth Filtering:**
  * Country must belong to `TARGET_SET` (the 109 investable markets from DuckDB `silver.observations`, or `DALIO_35` fallback). This prevents microstates with high KNN-imputation shares from distorting cross-country regression weights.
  * Target `weight_present >= MIN_WEIGHT_PRESENT` (`0.70`) at **both** origin $t$ and target $t + h$.
  * All required features for the given model must be non-NaN at origin $t$.
* **Live Inference Filtering (at `LIVE_ORIGIN_YEAR`):**
  * Predict for all viable countries in `UNIVERSE` with non-NaN `z_level`, `z_slope_5y`, and leading features (report results segmented by `UNIVERSE`, `TARGET_SET`, and `DALIO_35`, carrying forward `weight_present` and `imputed_share` provenance from `LIVE_ORIGIN_YEAR` for auditability).

### 4.5 Model Ablation Ladder
For each `(target_name, horizon h)` pair, implement and evaluate 5 models on identical walk-forward test splits:

| Model ID | Name | Feature Set | Estimator | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **M0** | `persistence` | *(none)* | $\widehat{\Delta Z}_{i, t \to t+h} = 0.0$ | Zero-change benchmark to beat. |
| **M1** | `momentum_only` | `["z_level", "z_slope_5y"]` | `Pipeline([StandardScaler(), RidgeCV(alphas=...)])` | Tests whether target level + smoothed derivative alone predict future change. |
| **M2** | `leading_gauges` | `["z_level", "z_other_lens"] + LEADING_PILLARS` | `Pipeline([StandardScaler(), RidgeCV(alphas=...)])` | Tests whether Dalio’s structural leading indicators alone predict future change. |
| **M3** | `combined_ridge` | `["z_level", "z_slope_5y", "z_other_lens"] + LEADING_PILLARS` | `Pipeline([StandardScaler(), RidgeCV(alphas=...)])` | Combines momentum + structural drivers. |
| **M4** | `subdet_ridge` | Same features as M3, fit per sub-determinant (with target determinant’s own `z_level` and `z_slope_5y`) | Per-determinant `Pipeline([StandardScaler(), RidgeCV(...)])` $\to$ `_aggregate_weighted_z` | Tests whether modeling the 8 (or 6) determinants separately improves headline accuracy. |

* **Hyperparameter Grid:** `ALPHAS = np.logspace(-1, 4, 25)` (covering near-OLS to strong shrinkage).
* **Internal CV Inside Each Training Window:** Use **origin-year-blocked cross-validation** (`LeaveOneGroupOut` / `GroupKFold(n_splits=min(5, n_train_years))` or `TimeSeriesSplit` over sorted unique training origin years $t$, with `groups=train_df["year"]`). **Never** use random row-level K-Fold, because overlapping $h$-year targets share macro shocks across countries in the same year.
  *(Implementation note: `RidgeCV(..., cv=GroupKFold(...).split(X_tr, y_tr, groups=t_tr))` or `GridSearchCV` with `GroupKFold` ensures year-grouped CV works cleanly inside an sklearn `Pipeline`.)*

---

## 5. Leakage-Free Walk-Forward Backtest Protocol

### 5.1 Causal Training Boundary
Let `t_first = YEAR_FLOOR + SLOPE_WINDOW - 1` (`2004`).  
For each horizon $h \in \{1, 3, 5\}$, iterate over test origin years:
$$T \in \text{range}(\text{t\_first} + h + \text{MIN\_TRAIN\_YEARS},\ \text{EVAL\_END\_YEAR} - h + 1)$$

At cutoff origin $T$:
1. **Training Set:** Select all eligible `(country_code, t)` rows where:
   $$t \ge \text{t\_first} \quad \text{AND} \quad t + h \le T$$
   *(Strict causal invariant: no target realization from any year $> T$ may enter feature scaling, Ridge fitting, or `alpha` selection.)*
2. **Test Prediction:** Predict $\widehat{\Delta Z}_{i, T \to T+h}$ for all eligible countries at origin $T$, and record actual $\Delta Z_{i, T \to T+h} = Z_{i, T+h} - Z_{i, T}$.
3. **Spine Reconstruction (per test year $T$):** Compute $\tilde{Z}_{i, T+h} = Z_{i, T} + \widehat{\Delta Z}_{i, T \to T+h}$, and standardize cross-sectionally via `_zscore_panel` + `_rank_from_z_panel` across all scored countries at $T$ (with `min_cross_section=MIN_CROSS_SECTION`) to obtain $\hat{Z}_{i, T+h}$ and $\widehat{\text{score}}_{i, T+h}$.
   * For **M4 (`subdet_ridge`)**, first reconstruct $\tilde{Z}_{i, d, T+h}$ per determinant $d$, then run `_aggregate_weighted_z` with `EMPIRE_RAW` weights to obtain the headline $\hat{Z}_{i, T+h}$ and $\widehat{\text{score}}_{i, T+h}$ (and define effective $\widehat{\Delta Z}^{\text{M4}}_{i, T \to T+h} = \hat{Z}_{i, T+h} - Z_{i, T}$).

### 5.2 Evaluation Metrics
Compute pooled out-of-sample (OOS) metrics across all test origins $T$, reported separately for **`TARGET_SET`** and **`DALIO_35`**:

1. **$\text{OOS } R^2_{\Delta Z}$ (Primary Signal Gate):**
   $$R^2_{\Delta Z} = 1 - \frac{\sum (\widehat{\Delta Z} - \Delta Z)^2}{\sum (0 - \Delta Z)^2}$$
   * **Interpretation:** Must be strictly $> 0$ to prove the model beats naive persistence ($\widehat{\Delta Z} = 0$) in squared error.
2. **OOS $\Delta Z$ Spearman Rank Correlation ($\rho_{\Delta Z}$):**
   $\text{spearmanr}(\widehat{\Delta Z}, \Delta Z)$ — measures whether the model correctly ranks which countries rise faster vs. fall relative to peers.
3. **OOS $\Delta Z$ RMSE & Per-Origin Win Rate:**
   $\text{RMSE}(\widehat{\Delta Z}, \Delta Z)$ and fraction of test origins $T$ where Model $m$'s RMSE is strictly lower than Model 0's RMSE.
4. **Top/Bottom Mover Directional Hit Rate (`DALIO_35`):**
   Per test year $T$, take the 5 countries in `DALIO_35` with highest $\widehat{\Delta Z} > 0$ and 5 with lowest $\widehat{\Delta Z} < 0$; compute the pooled fraction where $\text{sign}(\Delta Z) == \text{sign}(\widehat{\Delta Z})$.
5. **Post-Standardization Level Accuracy:**
   $\text{RMSE}(\hat{Z}_{T+h}, Z_{T+h})$ and $\text{spearmanr}(\widehat{\text{score}}_{T+h}, \text{score}_{T+h})$ compared against Model 0 ($Z_T$, $\text{score}_T$).

---

## 6. Live Forward Forecast Generation & Decision Rule

After completing the backtest for each `(target_name, horizon h)`:

1. **Model Selection & Empirical Gate:**
   * Rank candidate models `M1–M4` by `OOS R^2_{\Delta Z}` on `TARGET_SET`.
   * **Signal Gate:** Select the highest-ranking model with `OOS R^2_{\Delta Z} > 0` and $\rho_{\Delta Z} > 0$.
   * **Null-Signal Fallback:** If **no** model beats persistence (`OOS R^2_{\Delta Z} <= 0` for all `M1–M4`), explicitly flag `signal_status = "NO_GAIN_OVER_PERSISTENCE"` in the summary table, emit `M0` (persistence) as the conservative `selected_model` (or clearly label `M3` forecasts as `"EXPLORATORY_UNVALIDATED"`), and do not present noisy extrapolations as high-confidence forecasts.
2. **Final Training & Live Inference:**
   * Fit the models on **all** eligible pairs `(country_code, t)` satisfying $t \ge \text{t\_first}$ and $t + h \le \text{EVAL\_END\_YEAR}$ (`2024`).
   * Evaluate at `LIVE_ORIGIN_YEAR = TARGET_END_YEAR` (`2026`) to generate projected `score_z` and `score` (`0–100`) for `TARGET_END_YEAR + h` ($h \in \{1, 3, 5\}$), standardized across `UNIVERSE` via `_zscore_panel` and `_rank_from_z_panel`.
   * Also display a `DALIO_35` summary table showing: `current_score (2026)`, `current_z`, `z_slope_5y`, `pred_delta_z (+1y, +3y, +5y)`, `forecast_score (+1y, +3y, +5y)`, and `forecast_rank_change`.
   * *(Recommended diagnostic)* Compare live predictions generated from `LIVE_ORIGIN_YEAR = TARGET_END_YEAR` vs. `EVAL_END_YEAR` (`2024 -> 2024+h`) to verify `2025–2026` `ffill` plateaus do not induce erratic swings.

---

## 7. Required Verification Invariants (For Implementing Agent)

The `[forecast]` implementation must assert the following before returning or displaying results:
1. **Zero `[prep]` Mutation:** `df_node_scores`, `df_quality_scores`, `df_empire_quality`, and `[prep]` parquet files remain byte-for-byte / value-identical before and after running `[forecast]`.
2. **Causal Split Invariant:** Inside every walk-forward iteration $T$ and horizon $h$, `assert (train_df["year"] + h <= T).all()` and `assert test_df["year"].eq(T).all()`.
3. **Single-Spine Output Invariant:** On forecasted outputs for each `(target_name, horizon_year)`:
   * Zero NaNs in `score` or `score_z` for scored rows.
   * `0.0 <= score <= 100.0` and `-4.5 <= score_z <= 4.5`.
   * `abs(spearmanr(score, score_z) - 1.0) < 1e-9` cross-sectionally.
4. **Reproducibility:** Deterministic output across repeated runs (no stochastic K-Fold shuffling; deterministic `GroupKFold` / `TimeSeriesSplit`).

---

### Summary of Deliverables Expected From Implementation
1. **`df_forecast_backtest`**: One row per `(target, horizon, model, cohort)` with `n_origins`, `n_obs`, `oos_r2_dz`, `oos_rho_dz`, `oos_rmse_dz`, `m0_rmse_dz`, `origin_win_rate`, `mover_hit_rate`, `level_rmse_z`, `level_rho_score`, and `beats_persistence` boolean.
2. **`df_forecast_scores`**: Long table of live forward forecasts across `(country_code, target, origin_year, horizon, forecast_year, model, current_z, current_score, pred_delta_z, forecast_z, forecast_score, rank_change, weight_present, signal_status)`.
3. **Notebook Display**: Side-by-side ablation table (`df_forecast_backtest`) followed by the `DALIO_35` forward projection table for `empire_total` and `empire_quality`.