# Regression Repair Plan

## 1. Objective & Baseline Context

The current notebook pipeline (`YEAR_FLOOR = 2000`, `TARGET_END_YEAR = 2026`, `PROJ_FROM = 2027`, `STALE_BEFORE = 2022`, `UNIVERSE = 250`, `BLOC_CODES = {'EUR', 'XM'}`, `knn_neighbors = 10`) improved most `HIST_ASOF_YEAR = 2023` validation metrics in `df_val` (Cell `# 7b`)—including `EcoT` (`0.466 -> 0.911`), `Indebtedness (Z)` (`-0.017 -> 0.705`), `Happiness (Z)` (`0.642 -> 0.787`), `FinQ` (`0.729 -> 0.811`), and `CmpT` (`0.025 -> 0.743`, note that `# 7b` also changed `CmpT` to a 3-pillar composite of `WYPvG + Culture + Infra`).

However, several `HIST_ASOF_YEAR = 2023` benchmarks regressed relative to the prior baseline. Before editing, keep **true modeling/data regressions** strictly separated from **non-regression evaluation shifts**, and **keep `knn_neighbors = 10` fixed** (`k = 10` was already empirically tuned over `3..30` and must not be changed or re-tested).

### A. True Regressions to Target (`HIST_ASOF_YEAR = 2023`)
| Benchmark (`# 7b` `df_val`) | Prior Baseline | Current | Primary Suspects in Current Code |
|---|---:|---:|---|
| `p.4 Culture: Self-Sufficiency (Z)` | `0.888` (`r=0.848`) | `0.782` (`r=0.751`) | `min_non_synth_obs=5` / no macro-anchor gate + `OECD.EFFECTIVE_RETIREMENT_AGE` inclusion + possible `log1p` trigger in `mode="ols"` |
| `p.4 Culture: Innovation (Z)` | `0.859` (`r=0.871`) | `0.808` (`r=0.800`) | `log1p` added inside `prepare_income_adjusted(..., mode="ols")` compressing tail leaders (`KOR/CHE/NLD/SWE`) + native 2023 `WIPO.NEW_MAJOR_WEBSITES` TLD outliers |
| `p.4 Financial Center (Z)` | `0.935` (`r=0.758`) | `0.886` (`r=0.672`) | 3 BIS/GDP intensity series diluted `CM.MKT.LCAP.GD.ZS` & `CM.MKT.TRNR` (`25% -> 10%` each) and shifted weight toward small open hubs (`CHE/SGP/NLD/GBR`) |
| `p.2 Average 4-Pillar (Z)` | `0.868` (`r=0.865`) | `0.800` (`r=0.857`) | Z-scale shifts across pillars reshuffling 13 tightly clustered countries (`0.23–0.58` in `p2_average`); `pearson_z` barely moved |
| `p.135 Education Total (EduT)` | `0.883` (`rho_z`) | `0.870` | Donor-pool expansion (`min_non_synth_obs=5`, no macro-anchor gate, `250` UNIVERSE, `276` features) |
| `p.4 Education (Z)` | `0.885` (`rho_z`, `r=0.821`) | `0.881` (`r=0.819`) | Same donor-pool drift |
| `p.4 Character/Civility (Z)` | `0.858` (`rho_z`, `r=0.811`) | `0.860` (`r=0.776`) | Shares `OECD.EFFECTIVE_RETIREMENT_AGE` + donor-pool drift with `Self-Sufficiency` |

### B. Evaluation Artifacts & Intentional Trade-offs (**Do NOT Roll Back**)
1. **`p.135 Education Quality (EduQ)` (`0.959 -> 0.883`) & `p.4 Acts of Nature (Z)` (`0.802 -> 0.742`):** The prior pipeline computed `0–100` rank scores by averaging component ranks independently of `score_z` (`rho_pct` was `0.959` / `0.802`, while `rho_z` was `0.877` / `0.740`). The current engine derives `score` directly from `score_z` via `_rank_from_z_panel` (single-spine monotonicity `spearmanr(score, score_z) == 1.0`), so on the Z-spine both actually *improved* slightly (`0.877 -> 0.883` and `0.740 -> 0.742`). **Keep the single Z-score spine.**
2. **`p.180 Culture: Innovation (35)` (`0.808 -> 0.753`) & `p.182 Culture: Self-Sufficiency (35)` (`0.856 -> 0.808`):** `# 7b` intentionally switched these benchmarks from *World* orderings (`p180_innovation`, `p182_self_suff`) to *Similar Income* Z-scores (`p180_innovation_sim_inc`, `p182_self_suff_sim_inc`), matching the residualized gauges. **Keep the `*_sim_inc` reference vectors.**
3. **`p.4 Debt Burden (Z)` (`0.714 -> 0.686`):** Intentional trade-off from `REMEDIATION_FLAGS["debt_pruning"] = True` (drops `debt_growth_minus_income` and `debt_service`; uses an `80/20` stock/flow split), which fixed `p.4 Indebtedness (Z)` from `-0.017` to `0.705`. **Keep `debt_pruning = True`.**
4. **Keep all other active settings & structural improvements untouched:**
   - **`knn_neighbors = 10`** (empirically selected over `3..30`; do **not** modify or test other `k` values)
   - `_STEP3_SQRT_UNWINSORED_CODES = {"IMF.PPPGDP", "NY.GDP.MKTP.PP.KD"}` and `leaf_winsor = None` on `strength_determinants/economic_output`
   - `REMEDIATION_FLAGS`: `culture_institutional=True`, `culture_resid_spline=True`, `savoring_bundle="2part"`, `investing_cost_tilt=True`, `monetary_redesign=True`, `unified_rate_code="DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND"`, `debt_pruning=True`, `indebtedness_split=(0.75, 0.25)`, `monetary_internal_split=(0.50, 0.50)`, `debt_stock_flow_split=(0.80, 0.20)`, `rae_redesign=True`, `wvg_pruning=True`, `happiness_owid=True`
   - Bronze caches, `YEAR_FLOOR = 2000`, `TARGET_END_YEAR = 2026`, `STALE_BEFORE = 2022`, `UNIVERSE = 250`, `BLOC_CODES`, `fetch_wipo_gii()` (2022–2025 workbooks), and `df_screen` (`# 5a`).

---

## 2. Workstreams & Exact Code Changes

Implement every lever behind `REMEDIATION_FLAGS` (`# 5b`) or explicit `run_gauge_engine` parameters (`# 6a`) so each change can be ablated independently without touching bronze caches or `knn_neighbors = 10`.

### Workstream A — Decouple Un-Logged `"ols"` from `"ols_log1p"` in `prepare_income_adjusted` (`# 5b`, `# 6a`, `# 7b`)
**Target gauges:** `p.4 Culture: Innovation (Z)`, `p.180 Culture: Innovation (35)`, and (only if skewness triggers) `p.4 Culture: Self-Sufficiency (Z)`.

**Current behavior in `# 6a`:** `prepare_income_adjusted` runs:
```python
if float(yv.min()) >= 0.0:
    sk = yv.skew()
    if pd.notna(sk) and float(sk) > 2.0:
        yv = np.log1p(yv)
```
for **all** OLS modes (`"ols"`, `"ols_target"`, `"ols_spline"`, `"ols_target_spline"`, `"ols_quad"`, `"ols_target_quad"`). Almost every component in `productivity_gauge/culture/innovation` (`DERIVED.PER_CAPITA.IP.PAT.RESD`, `DERIVED.ROYL_PAY_PCT_GDP`, `DERIVED.PER_CAPITA.IC_BUS_NREG`, `IC.BUS.NDNS.ZS`, `DERIVED.PER_CAPITA.IP_TMK_RSCT`, `WIPO.NEW_MAJOR_WEBSITES`) is right-skewed (`skew > 2.0`), so `log1p` before OLS compresses exponential tail leaders (`KOR`, `CHE`, `NLD`, `SWE`) and amplifies differences near zero.

**Change:**
1. **First run a quick read-only skewness audit** on `2023` post-Step-1/Step-2b values for every resolved component of `culture/innovation`, `culture/self_sufficiency`, and `culture/savoring_life_vs_achieving` (`min >= 0` and `skew > 2.0`). Record which exact series trigger `log1p`—do not assume `self_sufficiency` triggers it without checking.
2. In `# 5b`, add flag `"culture_ols_log1p": False` to `REMEDIATION_FLAGS` (and, if ablation shows mixed effects across leaves, allow toggling `innovation` vs `self_sufficiency` independently).
3. In `# 6a`, update `prepare_income_adjusted`:
   - Add `"ols_log1p"` and `"ols_target_log1p"` to the valid `mode` allowlist.
   - Apply the `if float(yv.min()) >= 0.0 and pd.notna(sk) and float(sk) > 2.0: yv = np.log1p(yv)` pre-transform **only** when `any(tok in mode for tok in ("log1p", "spline", "quad"))`. Leave `"ols"` and `"ols_target"` strictly un-logged linear OLS.
4. In `# 6a`, update `make_resid_mode_fn(flags)`:
   - For the non-spline culture leaves (`leaf_path.startswith("productivity_gauge/culture/")` after the `corruption`/`bureaucracy`/`rule_of_law` branch), return `"ols_log1p"` if `flags.get("culture_ols_log1p", False)` else `"ols"`.
   - Leave `corruption`, `bureaucracy`, and `rule_of_law` on `cult_mode` (`"ols_spline"`).
5. In `# 7b`, update the `note` strings inside `_build_val_table` for `p.180` and `p.4 Culture: Innovation (Z)` so they dynamically reflect `"ols"` vs `"ols_log1p"` instead of hardcoding `"uniform log1p OLS resid"`. (Do not change `_rs_cmp`—it already reads `_resid_mode(lp, cn)` dynamically.)

---

### Workstream B — Restore Macro-Anchor Donor Gate & Ablate `min_non_synth_obs` (`# 6a`, keeping `knn_neighbors=10`)
**Target gauges:** `p.4 Culture: Self-Sufficiency (Z)`, `p.4 Character/Civility (Z)`, `p.135 Education Total (EduT)`, `p.4 Education (Z)`, `p.4 Financial Center (Z)`.

**Current behavior in `# 6a`:** `run_gauge_engine` is called with `knn_neighbors=10, min_non_synth_obs=5`, and Step 2a builds `viable_by_year[y]` using only `non_synth_obs >= gate_req` across `_is_base_non_synth_col` (with no positive GDP/population macro-anchor requirement). This lets `230` entities enter the donor pool—including tiny/sparse territories with only 5–9 observations and zero/missing GDP or population—distorting KNN distances and donor pools for OECD-only (`OECD.EPL`, `OECD.EFFECTIVE_RETIREMENT_AGE`) and partially reported series (`SE.SEC.CUAT.UP.ZS`, `DERIVED.PISA_MEAN`, `CM.MKT.*`).

**Change:**
1. Keep **`knn_neighbors=10` unchanged** everywhere (signature default and call site).
2. Add `require_macro_anchor=True` to the `run_gauge_engine` signature in `# 6a`.
3. Inside Step 2a (while **preserving** `ucdp_native_obs.loc[y]` handling for `UCDP.INTERNAL_CONFLICT_DEATHS`), gate `viable_by_year[y]` when `require_macro_anchor` is `True`:
   ```python
   macro_anchor_codes = [
       c for c in ("_INCOME_PROXY", "IMF.NGDPD", "NY.GDP.MKTP.CD", "IMF.PPPGDP", "NY.GDP.MKTP.PP.KD", "SP.POP.TOTL", "IMF.LP")
       if c in wide
   ]
   if require_macro_anchor and macro_anchor_codes:
       has_macro = pd.Series(False, index=countries)
       for mc in macro_anchor_codes:
           obs_m = was_observed[mc].loc[y] if mc in was_observed else wide[mc].loc[y].notna()
           has_macro = has_macro | (obs_m & wide[mc].loc[y].gt(0).fillna(False))
       is_viable = (non_synth_obs >= gate_req) & has_macro
   else:
       is_viable = non_synth_obs >= gate_req
   viable_by_year[y] = {c for c in countries if bool(is_viable.loc[c])}
   ```
   - Confirm `TWN` remains viable via `IMF.LP` / `IMF.NGDPD` (checked by `# 7b`).
   - Confirm zero-macro / ultra-sparse territories (`ATA`, `BVT`, `HMD`, `VAT`, etc.) are masked cleanly to `NaN` in Step 2b before KNN and ranking (reducing active entities from `230` to roughly `~217`).
4. **Important call-site trap:** In `# 6a`, update **both** the `run_gauge_engine` signature defaults **and** the explicit module-level call arguments (`min_non_synth_obs=..., require_macro_anchor=...`, keeping `knn_neighbors=10`) when committing the winning configuration.
5. **Ablate the two donor-gate levers with `knn_neighbors=10` fixed:**
   - `(require_macro_anchor=True, min_non_synth_obs=5)` — isolates the macro-anchor gate
   - `(require_macro_anchor=True, min_non_synth_obs=10)` — restores the stricter `>= 10` real-observation threshold alongside the macro-anchor gate
6. **Check S-3 side effects:** After tightening `viable_by_year[y]`, check `df_resolution` for any newly `inactive` component-years in `2022..2025` (triggers `_not_live_recent` / `_empty_recent` in `# 7b`) or `2026` (beyond the existing 3: `ER.H2O.INTR.K3`, `OWID.HAPPY`, `LP.LPI.OVRL.XQ`).

---

### Workstream C — Gate & Ablate `OECD.EFFECTIVE_RETIREMENT_AGE` (`# 5b` & `# 7a`)
**Target gauges:** `p.4 Culture: Self-Sufficiency (Z)`, `p.4 Character/Civility (Z)`.

**Why:** `OECD.EFFECTIVE_RETIREMENT_AGE` (citation `"RETIRE"`) covers only ~38 OECD countries, so ~180–190 non-OECD sovereigns (including half of Dalio-24) are 100% KNN-imputed on it. Previously `"RETIRE"` appeared in `PRUNED_GAP_PROVENANCE` as `("dropped", "LOW_COVERAGE")`; in the current build it was removed from `PRUNED_GAP_PROVENANCE`, passes S-2, and is live in both `self_suff_comps` and `char_comps`.

**Change:**
1. Add `"include_oecd_retire": False` to `REMEDIATION_FLAGS` in `# 5b`.
2. In `build_gauge_trees` (`# 5b`), guard both `self_suff_comps` and `char_comps`:
   ```python
   if flags.get("include_oecd_retire", False) and s2_pass_fn("OECD.EFFECTIVE_RETIREMENT_AGE"):
       ...
   ```
   - No weight-lock update is needed (`norm(...)` renormalizes both lists to `1.0`, and `# 7b` `APPENDIX_WEIGHTS` does not lock `self_sufficiency` or `character_determination_civility`).
   - Note that `run_gauge_engine` receives `df_full` (not `df_master`), so omitting `RETIRE` from `TREE_CODES` removes it as a *scored component* while keeping it in the KNN feature pool.
3. In `# 7a`, update `PRUNED_GAP_PROVENANCE` **dynamically** from `REMEDIATION_FLAGS` so `assert not (df_ledger["reason"] == "NO_CONSUMER").any()` passes regardless of flag value:
   ```python
   if not REMEDIATION_FLAGS.get("include_oecd_retire", False):
       PRUNED_GAP_PROVENANCE["RETIRE"] = ("dropped", "LOW_COVERAGE")
   ```
4. Ablate `include_oecd_retire=False` vs `True` on top of Workstreams A & B; keep whichever gives the strongest `p.4 Culture: Self-Sufficiency (Z)`, `p.182`, and `p.4 Character/Civility (Z)` without hurting `p.170 Culture impact`.

---

### Workstream D — Rebalance `financial_center` Intensity Weights vs. BIS % of GDP (`# 5b`)
**Target gauges:** `p.4 Financial Center (Z)` (recover `0.886 -> >= 0.92`) while keeping `p.135 Financial Center Quality (FinQ) >= 0.79` (up from `0.729` prior baseline).

**Why:** In `# 5b`, `financial_center` (`size_share = 0.50`) currently splits the `0.50` intensity budget equally (`0.10` each) across `market_cap_gdp`, `turnover_ratio`, `intl_debt_sec_gdp`, `banking_claims_gdp`, and `fx_turnover_gdp`. The 3 BIS/GDP series cover only ~30–45 BIS jurisdictions and explode for small open hubs (`CHE`, `SGP`, `NLD`, `GBR`), so giving them `30%` of total weight (vs `20%` for WDI market breadth) pulls `p.4 Financial Center (Z)` down (`pearson_z 0.758 -> 0.672`).

**Change:**
`kinded(size_share, comps)` in `# 5b` already normalizes unequal positive weights within `kind="size"` and `kind="intensity"` (and computes `quality_weight` from the intensity weights alone).
1. Add `"fin_center_mode": "weighted"` (`"balanced"` | `"weighted"` | `"weighted_s60"` | `"wdi_only"`) to `REMEDIATION_FLAGS`.
2. Implement and ablate all three repair options in `build_gauge_trees`:
   - **Option D1 (`"weighted"`, recommended first test):** Keep `size_share = 0.50` (and size components equal with `weight=0`, giving `0.10` each); set intensity weights to `market_cap_gdp=0.20`, `turnover_ratio=0.15`, `intl_debt_sec_gdp=0.05`, `banking_claims_gdp=0.05`, `fx_turnover_gdp=0.05` (`70/30` WDI vs BIS inside `FinQ`).
   - **Option D2 (`"weighted_s60"`):** Same intensity weights as D1, with `size_share = 0.60` (`0.12` per size component; intensity final weights `0.16, 0.12, 0.04, 0.04, 0.04`). `quality_weight` inside `FinQ` stays identical to D1.
   - **Option D3 (`"wdi_only"`):** Remove `intl_debt_sec_gdp`, `banking_claims_gdp`, and `fx_turnover_gdp` entirely, leaving only `market_cap_gdp` and `turnover_ratio` (`0.25` each at `size_share=0.50`) as the upper-bound comparison for `p.4 Financial Center (Z)` vs `FinQ`.
   - *(Note for D3: citations `[5]`, `[38]`, and `"BIS_FX"` are still consumed by the 3 BIS size components `banking_claims`, `fx_turnover`, and `intl_debt_sec`, so no `PRUNED_GAP_PROVENANCE` change is needed.)*
3. Pick the option that preserves `FinQ >= 0.79` and `FinT >= 0.86` while lifting `p.4 Financial Center (Z) >= 0.92`.

---

### Workstream E — Conditionally Isolate `WIPO.NEW_MAJOR_WEBSITES` (`# 5b` & `# 7a`)
**Target gauges:** `p.4 Culture: Innovation (Z)` and `p.180 Culture: Innovation (35)`.

**Why:** `fetch_wipo_gii()` (`# 2ad`) now fetches 2022–2025 Excel workbooks. **Do NOT revert `fetch_wipo_gii()`**—we need 2022–2023 observations for `WIPO.GII_SCORE`, `WIPO.IN.1.3.1`, and `WIPO.IN.1.3.2` (used by `bureaucracy`, `rule_of_law`, `rae`, and `innov_tech`). Only `outputs_major_websites` (`WIPO.NEW_MAJOR_WEBSITES`, TLDs per 1k pop. 15–69) in `innov_outputs` (note exact variable name: no leading underscore) is suspect for introducing ccTLD outliers directly in 2023.

**Change (only if Workstream A leaves `p.4 Culture: Innovation (Z) < 0.85`):**
1. Add `"innovation_include_tlds": False` to `REMEDIATION_FLAGS` in `# 5b`.
2. In `build_gauge_trees` (`# 5b`), guard the append to `innov_outputs`:
   ```python
   if flags.get("innovation_include_tlds", True) and s2_pass_fn("WIPO.NEW_MAJOR_WEBSITES"):
       innov_outputs.append(comp("outputs_major_websites", 0.0625, [alt("WIPO.NEW_MAJOR_WEBSITES", "exact", +1)], "appendix", 179, [64]))
   ```
   (`norm_group(0.50, innov_outputs)` keeps the `50/50` inputs/outputs split intact.)
3. In `# 7a`, dynamically update `PRUNED_GAP_PROVENANCE` so `df_ledger` has no `NO_CONSUMER` assertion failure:
   ```python
   if not REMEDIATION_FLAGS.get("innovation_include_tlds", True):
       PRUNED_GAP_PROVENANCE[64] = ("skipped", "CONSTRUCT_REPLACED")
   ```

---

### Workstream F — Re-Evaluate `p.2 Average 4-Pillar (Z)` After Workstreams A–E (`# 7b`)
**Target gauge:** `p.2 Average 4-Pillar (Z)`.

**Why:** In `# 7b`, `p1_avg_z` is an unweighted `mean(axis=1)` across the `UNIVERSE`-standardized `score_z` values of `strength_determinants`, `health_index`, `happiness_index`, and `future_growth`. Because `13` of `23` countries sit inside a tight `0.23–0.58` band in `p2_average`, small relative spread changes among those 4 pillars easily reshuffle Spearman `rho` (`0.868 -> 0.800`) even though `pearson_z` barely moved (`0.865 -> 0.857`).

**Change:**
1. Re-measure `p.2 Average 4-Pillar (Z)` after Workstreams A–E without altering `strength_determinants/economic_output`.
2. Only if `rho` remains below `0.84`, run a read-only diagnostic in `# 7b` comparing the standard deviations of each of the 4 pillars *within the 23 Dalio-24 countries* and checking whether equalizing their variance before averaging explains the gap vs `p2_average`. Do **not** alter the underlying gauge engine or `_STEP3_SQRT_UNWINSORED_CODES`.

---

## 3. Execution & Sequential Ablation Protocol

Do **not** apply every change simultaneously, and **keep `knn_neighbors=10` fixed across all runs**. Run a sequential ablation in a temporary cell calling `run_gauge_engine(df_full, trees_ab, ..., knn_neighbors=10, write_outputs=False, resid_mode_fn=rmode_ab)`—always passing `df_full` (never `df_master`), rebuilding `trees_ab = build_gauge_trees(flags_ab)` and `rmode_ab = make_resid_mode_fn(flags_ab)`, calling `quality_only_scores(comp_ab, trees_ab)` and `empire_quality_scores(qual_ab)`, and passing `flags=flags_ab` to `_build_val_table(node_ab, qual_ab, empq_ab, HIST_ASOF_YEAR, flags=flags_ab)`.

Log a side-by-side table at `HIST_ASOF_YEAR = 2023` covering **all regressed gauges plus key guard gauges** (`empT`, `empQ`, `EcoT`, `FinQ`, `Indebtedness (Z)`, `p.151`, `Happiness (Z)`, `Health (Z)`, `Productivity (Z)`, `Future Growth`, `RAE`, `WVG`, `Culture`, `Corruption`, `Bureaucracy`, `Rule of Law`, `Military (Z)`, `Trade (Z)`, `Infra (Z)`, `Governance (Z)`, `Geology (Z)`, `Internal Conflict (Z)`):

1. **Step 0 (Baseline + Skewness Audit):** Record current `df_val` and print which components of `culture/innovation`, `culture/self_sufficiency`, and `culture/savoring_life_vs_achieving` trigger `min >= 0` & `skew > 2.0` in `2023`.
2. **Step 1 (+ Workstream A):** Test `culture_ols_log1p=False` (and per-leaf if needed).
3. **Step 2 (+ Workstream B, with `knn_neighbors=10` fixed):** Test `(require_macro_anchor=True, min_non_synth_obs=5)` and `(require_macro_anchor=True, min_non_synth_obs=10)`. Confirm `S-3` leaves/components remain live in `2022..2025` and `TWN` stays observed.
4. **Step 3 (+ Workstream C):** Test `include_oecd_retire=False` vs `True` on top of the best Step 2 config.
5. **Step 4 (+ Workstream D):** Test `fin_center_mode` in `{"weighted", "weighted_s60", "wdi_only"}` on top of the best Step 3 config.
6. **Step 5 (+ Workstream E, only if needed):** Test `innovation_include_tlds=False` if `p.4 Culture: Innovation (Z) < 0.85`.
7. **Step 6 (+ Workstream F):** Re-evaluate `p.2 Average 4-Pillar (Z)` and inspect all 73 rows of `df_val`.
8. **Final Commit:** Write the chosen configuration into:
   - `# 5b`: `REMEDIATION_FLAGS` and `build_gauge_trees`
   - `# 6a`: `prepare_income_adjusted`, `make_resid_mode_fn`, `run_gauge_engine` signature defaults **and** its module-level call arguments (keeping `knn_neighbors=10`, and ensuring `_resid_mode` stays synchronized with `df_rank_support`)
   - `# 7a`: conditional `PRUNED_GAP_PROVENANCE` entries for `"RETIRE"` and `64`
   - `# 7b`: dynamic `note` strings in `_build_val_table`
   Then execute **`# 5b -> # 6a -> # 6b -> # 7a -> # 7b`** cleanly from top to bottom with `write_outputs=True`.

---

## 4. Verification & Acceptance Criteria

The repair is complete only when **all** of the following pass on a clean run of `# 5b -> # 6a -> # 6b -> # 7a -> # 7b`:

1. **All `# 7a` / `# 7b` hard invariants pass:**
   - `knn_neighbors == 10` unchanged
   - `len(QA_FAILURES) == 0` (`INFO: V-1 QA invariant summary: 0 warnings/failures logged.`)
   - `assert not (df_ledger["reason"] == "NO_CONSUMER").any()` passes in `# 7a`
   - Zero `dead` or `dropped` rows in `df_resolution`; all components `live` in `2022..2025`; all leaves have `>= 1` live component in `2022..2026`
   - Single-spine monotonicity (`spearmanr(score, score_z) == 1.0`), zero NaNs in persisted parquet files, `rank_support` alignment using global `_resid_mode`, `TWN` observed in `DERIVED.PER_CAPITA.*`, zero-macro/sparse entities excluded, and `2025 -> 2026` continuity diagnostic clean.
2. **No regressions in improved/guard gauges (`HIST_ASOF_YEAR = 2023`):**
   - `p.135 Empire Total (empT) >= 0.81`, `Empire Quality (empQ) >= 0.95`
   - `p.135 Economic Output Total (EcoT) >= 0.90`
   - `p.135 Financial Center Quality (FinQ) >= 0.79` (with D1/D2), `FinT >= 0.86`
   - `p.4 Indebtedness (Z) >= 0.68`, `p.151 Indebtedness impact >= 0.58`
   - `p.4 Happiness Index (Z) >= 0.77`, `p.4 Health Index (Z) >= 0.96`, `p.4 Resource Alloc Eff (Z) >= 0.70`, `p.4 Wealth/Values Gap (Z) >= 0.69`
   - `p.4 Culture: Corruption / Bureaucracy / Rule of Law (Z)` remain `>= 0.59 / 0.46 / 0.44`
   - `p.159 WYPvG >= 0.92`, `p.170 Culture impact >= 0.80`, `p.146 Future Growth >= 0.81`, `p.165 Working Hard >= 0.87`, `p.166 Investing >= 0.78`
   - `p.4 Military (Z) >= 0.82`, `Trade (Z) >= 0.97`, `Infra & Inv (Z) >= 0.90`, `Governance/RoL (Z) >= 0.84`, `Geology (Z) >= 0.84`, `Internal Conflict (Z) >= 0.65`.
3. **Target regressions recovered (`HIST_ASOF_YEAR = 2023`):**
   - `p.4 Culture: Self-Sufficiency (Z)`: **`>= 0.86`** (from `0.782`; `p.182` `>= 0.82`)
   - `p.4 Culture: Innovation (Z)`: **`>= 0.85`** (from `0.808`; `p.180` `>= 0.753`)
   - `p.4 Financial Center (Z)`: **`>= 0.92`** (from `0.886`)
   - `p.135 Education Total (EduT)` & `p.4 Education (Z)`: **`>= 0.88`** (from `0.870` / `0.881`)
   - `p.4 Character/Civility (Z)`: **`rho >= 0.86`** and **`pearson_z >= 0.80`** (from `r=0.776`)
   - `p.2 Average 4-Pillar (Z)`: improved above `0.800` (target **`>= 0.84`**) without distorting constituent pillars.