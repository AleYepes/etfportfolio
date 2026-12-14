# Functional Requirements Document (Revised): Sovereign Country Gauge Pipeline Simplification, Alignment, and Continuity Remediation

## 1. Purpose, Scope & Governing Principles

This document specifies the complete functional, data-pipeline, refactoring, and documentation requirements for the Sovereign Country Gauge notebook (cells `0`–`7b`) and its companion **Methodology Manual**.

### 1.1 Primary Objectives
1. **Fix bugs, eliminate operational continuity cliffs, & isolate the KNN pool:** Fix the duplicate `rigidity_min_wage` component append in `5b` (eliminating the `7b` `rank_support` mismatch warning), fix the `2025 -> 2026` component dropouts (`OWID.HAPPY`, `LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`), isolate the KNN feature pool to `df_master`, and reduce excessive `UNIVERSE` KNN imputation on `indebtedness_gauge` (`imp_mean = 0.484`) where A/B validation permits.
2. **Preserve & improve 2023 reference alignment while fixing 2026 distortions:** Execute targeted, gated one-at-a-time A/B tests on `indebtedness_gauge` (`TUR = 100`, `ARG = 77`), `productivity_gauge/culture`, `resource_allocation_efficiency`, narrow-coverage `OECD.*` series (`MIN_WAGE_RATIO`, `EFFECTIVE_RETIREMENT_AGE`), and `economic_output` calibration—while strictly enforcing empirically proven anti-rollback guardrails (§2).
3. **Condense & harden `[prep]` and `[qa / audit]` without premature `[ingest]` consolidation:** Delete only confirmed dead ingestors/series, break circular dependencies between tree definition and `S-2` screening, replace `S-2` IQR dispersion fences with fixed domain floors, collapse `REMEDIATION_FLAGS` into a single declarative tree backed by a compact `DESIGN_DECISIONS` registry, unify Step 5 aggregation (`6a`/`6b`), prune obsolete `7b` diagnostics (`Workstream F`, `V-3`), and keep the Methodology Manual strictly conceptual.

### 1.2 Governing Design Principles (Settled Policy)
* **Gated One-at-a-Time A/B Pragmatism (+ Optional Read-Only `nevergrad` Check):** Default to simpler, uniform rules and broader-coverage feeds, testing each candidate change individually against a **clean frozen Phase 1A/1B baseline** (`2023` `df_val`, `2025 -> 2026` continuity, `2026` `DALIO_35` headline ranks, and `2026` `UNIVERSE` provenance). An optional read-only `nevergrad` sweep over approved non-weight flags may be run off-path during Phase 2 to check for coupled interactions, but Dalio's cited weights remain locked and `nevergrad` must not remain in the production notebook.
* **Coverage-First for Broad Macro Feeds:** Where `S-3` currently selects a ~40-country `exact` series over a ~180–195-country `substitute_source`/`proxy_concept` series, test prioritizing broad global feeds to cut `UNIVERSE` KNN imputation (targeting `imp_mean < 0.25`), subject to A/B verification on `DALIO_35` `2023` `rho`.
* **Minimal Cache Footprint & Conservative `[ingest]` Scope:** Do **not** consolidate active redundant or scraping ingestors (`2a`/`2b` `wbgapi` vs. REST, `2c` EdStats vs. OWID PISA, `2l` WHR vs. `WHR.CANTRIL_LADDER`, `2ae` Wikipedia/CIA-WFB military personnel) in this pass. Delete only confirmed unused ingestors and dead/discontinued series. Treat `data/dalitest/` as disposable local cache/output storage (distinct from `data/etf.duckdb`'s medallion architecture, which is read-only for this notebook), relying on `KEEP_CODES` (`df_master`) runtime filtering for multi-series caches rather than forcing slow live re-fetches.

## 2. Settled Hard Constraints & Anti-Rollback Guardrails

An agent implementing this FRD **must NOT** re-introduce any of the following previously tested and failed configurations or violate any settled locks:

1. **Do NOT revert `productivity_gauge/culture` (`corruption`, `bureaucracy`, `rule_of_law`) to `V-Dem + WGI + TI CPI`:**
   * *Prior tested result (`2023`, `ols_target`):* `Rule of Law rho = 0.114` (`p.176`) / `0.225` (`p.4`), `Bureaucracy = 0.305` / `0.336`, `Corruption = 0.401` / `0.353`; `Culture = 0.638`, `Productivity = 0.757`, `GPW = 0.669`, `CmpT = 0.664`.
   * *Why banned:* V-Dem measures executive/political constraints rather than commercial predictability (`v2cltrnslw = -0.037`, `v2x_jucon = -0.071`, `v2clrspct = -0.015`, `v2excrptps = 0.232`, `v2exthftps = 0.323`), WGI alone correlates weakly (`0.208–0.318`), and 50% V-Dem weight diluted `TI.CPI`.
2. **Do NOT add `WIPO.IN.1.1.2` or `WIPO.IN.1.2.2` to `2ad` (`fetch_wipo_gii`):**
   * *Why banned:* Per WIPO Index Structure metadata, `1.1.2` and `1.2.2` simply wrap standardized WGI `GE.EST` and `RL.EST` across ~141 countries (excluding micro-states, altering regression fits) and start in `2022`, creating an artificial `2022` `S-3` break.
3. **Do NOT pair inflation (`IMF.PCPIPCH` / `FP.CPI.TOTL.ZG`, `-1`) with `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND` (`+1`) inside `indebtedness_gauge/monetary_policy`:**
   * *Why banned:* Because `UNIFIED_REAL_POLICY_RATE_NOLEND = policy_rate - CPI`, adding `-CPI` at 50/50 double-counts `-CPI` (`rate - 2 * CPI`) and halves the weight on `real_policy_rate` (`+0.644` correlation) in favor of inflation's weak `+0.100` correlation.
4. **Do NOT prune `DERIVED.QEDS_EXT_DEBT_PCT_GDP` from `indebtedness_gauge/debt_levels_and_flow`:**
   * *Why banned:* `QEDS` is the #1 standalone debt predictor (`0.685` on `p.4`, `0.549` on `p.151`, `0.634` on `p.151_unadj`); prior removal collapsed every Indebtedness metric (`p.4: 0.576 -> 0.508`, `p.151: 0.539 -> 0.457`). (`SGP`'s low debt score originates from gross public debt `BIS.TC.G.PCT_GDP`, not `QEDS`.)
5. **Do NOT remove `cost_tilt` (`working_hard`, `investing`), `ols_spline` (`corruption`, `bureaucracy`, `rule_of_law`), or `OWID.HAPPY` (`happiness_index`):**
   * *Why banned:* Removing `cost_tilt` or `OWID.HAPPY` failed `2023` alignment. Retain `cost_tilt:0.35` (`working_hard`), `cost_tilt:0.50` (`investing`), `ols_spline` (`corruption`, `bureaucracy`, `rule_of_law`), and `OWID.HAPPY` unconditionally.
6. **Do NOT delete `2af` (`fetch_wjp`):**
   * `WJP` (`WJP.2_1`, `2_4`, `6_3`, `7_5`) is actively used by `culture` (`corruption`, `bureaucracy`, `rule_of_law`) and must be retained.
7. **Lock Settled Structural Defaults & Protect `OECD.EPL`:**
   * Lock `fin_center_mode = "weighted_s60"`, `innovation_include_tlds = False`, `culture_ols_log1p = False`, and `include_oecd_retire_in_self_suff = False`.
   * Keep `OECD.EPL` protected in `productivity_gauge/culture/self_sufficiency` as the sole surviving hiring/firing rigidity series.
   * Keep `min_non_synth_obs = 10`, `knn_neighbors = 10`, and `require_macro_anchor = True` in `run_gauge_engine` (`6a`).

## 3. Functional Requirements

### FR-1: Pipeline Integrity, Bug Fixes & Temporal Continuity

* **FR-1.1 — Isolate KNN Feature Pool (`6a`, `5b`):**
  * Pass `df_master` (filtered to `KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES`) into `run_gauge_engine(...)` in `6a` instead of `df_full`.
  * Retain `min_non_synth_obs = 10`, `knn_neighbors = 10`, and `require_macro_anchor = True`.
  * This removes ~30 unassigned `IC.BRE.*` B-READY sub-indicators and pruned/discontinued indicators from `knn_cols` (`276` -> clean `df_master` pool) so they stop distorting `2024–2026` Euclidean KNN distances.
  * Inspect any resulting shift in Step 2 entity gating or `2023`/`2026` scores relative to the clean Phase 1A baseline.

* **FR-1.2 — Align Step 1 Carry-Forward Limit with `STALE_BEFORE` (`6a`):**
  * Fix the off-by-1 mismatch between `S-2`'s recency cutoff (`STALE_BEFORE = CURRENT_YEAR - 4`, i.e., `2022` in `2026`) and Step 1's carry-forward limit (`w.ffill(limit=3)`, which stops in `2025`).
  * Set Step 1 forward carry-forward limit dynamically to **`max(3, CURRENT_YEAR - STALE_BEFORE)`** (`4` years in `2026`), and update the `ucdp_native_obs` fill in `6a` consistently (`ffill(limit=max(3, CURRENT_YEAR - STALE_BEFORE))`).
  * *Expected effect:* `OWID.HAPPY`, `LP.LPI.OVRL.XQ`, and `ER.H2O.INTR.K3` (all last observed in `2022`) remain `live` in `2026`, eliminating all three `2025 -> 2026` `S-3` transitions (`happiness_index` `rho_25_26_universe` rising from `0.649` to `>= 0.90`).

* **FR-1.3 — Fix `COFER_ISSUERS` Set Comprehension Bug (`7b`):**
  * `COFER_ISSUERS` (`2e`) maps currency strings to 3-character ISO3 strings (`{"USD": "USA", ...}`), not iterables of ISO3 codes.
  * Replace `{c for cs in COFER_ISSUERS.values() for c in cs}` (which currently iterates individual characters) with `set(COFER_ISSUERS.values())`, and replace `all("LIE" not in cs for cs in COFER_ISSUERS.values())` with `all(v != "LIE" for v in COFER_ISSUERS.values())`.

* **FR-1.4 — Fix Duplicate `rigidity_min_wage` Component Append Bug (`5b`):**
  * In `5b` (`self_suff_comps`), remove the duplicate unconditional `if s2_pass_fn("OECD.MIN_WAGE_RATIO"):` block that runs immediately after `if flags.get("include_oecd_min_wage", False) and s2_pass_fn("OECD.MIN_WAGE_RATIO"):`. Currently `rigidity_min_wage` is appended twice (rows 46 and 47 of `df_tree_spec`), doubling `OECD.MIN_WAGE_RATIO`'s weight in `self_sufficiency` and causing the lone `QA_FAILURES` warning (`rank_support mismatches found` on `OECD.MIN_WAGE_RATIO`, where `n_comp_scored = 432` vs `_mult * n_ranked = 1 * 216`).
  * Fix this in Phase 1A before freezing the clean baseline for Phase 1B/Phase 2 comparisons.

### FR-2: Dead-Code & Conservative `[ingest]` Cleanup

* **FR-2.1 — Delete Confirmed Unused Ingestors (`2ac`, `2o`, `2aa`) and `WB-HCI` (`2b`):**
  * Delete cells **`2ac`** (`fetch_wb_bready` / `df_wb_bready`), **`2o`** (`fetch_oecd` / `df_oecd` — `OECD.HH_SAVINGS_RATE`, `0.365` agreement with `NY.GNS.ICTR.ZS`), and **`2aa`** (`fetch_uis` / `df_uis` — `UIS.CR3`, `0.427` agreement with PISA).
  * Remove `df_wb_bready`, `df_oecd`, `df_uis` from `all_raw_frames` (`3b`) and delete `BREADY_CANDIDATES` / `BREADY_DEFAULT_CODES` references (`5a`).
  * Remove the `("WB-HCI", 63, ["HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS"], {})` block from `2b` (`fetch_wb_other`), updating `expected_series` from `10` to `7`.
  * **Minimal runtime filtering for caches:** Delete the three orphaned directories `data/dalitest/raw/{wb_bready,oecd,uis}` (optional/tidy cleanup), and leave multi-series cached parquets (`wb_wdi`, `wb_other`, `ilostat`, `bis`, `pwt`, `imf_fin`, `oecd_lab`, `oecd_work`, `wipo_gii`) untouched on disk without requiring live re-fetches or offline parquet rewrites—relying on `KEEP_CODES` (`df_master`) runtime filtering until routine refreshes occur.
  * **Retain intact:** `2a`/`2b` `wbgapi` structure, `2c` (`fetch_wb_edstats`), `2l` (`fetch_whr`), `2ad` (`fetch_wipo_gii`), `2ae` (`fetch_mil_personnel`), and `2af` (`fetch_wjp`).

* **FR-2.2 — Prune Discontinued & Unused Series (`2a`, `2j`, `2k`, `2q`, `2t`, `2x`, `2y`, `2ad`, `3b`, `5a`, `5b`):**
  * **Remove unused `5b` fallback alternatives:** `SN.ITK.MSFI.ZS`, `HD.HCI.HLOS`, `HD.HCI.EYRS`, `HDR.EYS`, `SE.TER.CUAT.BA.ZS`, `ILO.HOURS_WEEKLY_TOTAL`, `DERIVED.PWT_HOURS_WEEKLY`, `OECD.HOURS_WEEKLY`, `NY.GDS.TOTL.ZS`, `DERIVED.ROYL_REC_PCT_GDP`, `BIS.TC.N.PCT_GDP`, `GC.DOD.TOTL.GD.ZS`, `WHR.POSITIVE_AFFECT`, `WHR.SOCIAL_SUPPORT`, `SH.STA.SUIC.P5`, `IS.RRS.TOTL.KM`, `IS.RRS.GOOD.MT.K6`, `IS.SHP.GCNW.XQ`, `NY.GDP.TOTL.RT.ZS`, `EG.IMP.CONS.ZS`, `SL.GDP.PCAP.EM.KD`, `ILO.COLLECTIVE_BARGAINING_COVERAGE`, `WIPO.NEW_MAJOR_WEBSITES`, and `MS.MIL.TOTL.P1` (remove from `5b` `alts` only—**keep** `MS.MIL.TOTL.P1` in `WDI_CODES` and `DERIVED_INPUTS` because `3b` uses it for `2000–2020` history in `DERIVED.MIL_PERSONNEL_ACTIVE`).
  * **Remove permanently discontinued or unreferenced series from `[ingest]` and `3b` (updating `expected_series` where passed):**
    * `2a` (`WDI_CODES`, update `len(WDI_CODES)`): `AG.PRD.FOOD.XD`, `FM.LBL.BMNY.ZG`, `FR.INR.LEND`, `FR.INR.RINR`, `GC.XPN.INTP.RV.ZS`, `GC.XPN.INTP.ZS`, `DT.DOD.DECT.GN.ZS`, `DT.TDS.DECT.EX.ZS`, `IS.RRS.TOTL.KM`, `IS.RRS.GOOD.MT.K6`, `IS.SHP.GCNW.XQ`, `NY.GDP.TOTL.RT.ZS`, `SH.STA.SUIC.P5`, `EG.IMP.CONS.ZS`, `SL.GDP.PCAP.EM.KD`, `SN.ITK.MSFI.ZS`, `SE.TER.CUAT.BA.ZS`, `NY.GDS.TOTL.ZS`, `GC.DOD.TOTL.GD.ZS`.
    * `2j` (`fetch_ilostat`): `ILR_CBCT_NOC_RT_A` (`ILO.COLLECTIVE_BARGAINING_COVERAGE`) and `ILO.HOURS_WEEKLY_TOTAL` (`SEX_T` branch, keeping `SEX_M` for `ILO.HOURS_WEEKLY_MALE`).
    * `2k` (`fetch_bis`): `BIS.CBPOL.POLICY_RATE_AVG`, and `TC_BORROWERS == "N"` (`BIS.TC.N.PCT_GDP`); update `expected_series` from `5` to `3` (or `1` if `BIS.TC.G/P` are later removed in FR-3.3).
    * `2q` (`fetch_pwt`): `PWT.AVH` (`PWT_VARS = ["rgdpo", "emp", "rkna"]`, `expected_series = 3`).
    * `2t` (`fetch_oecd_labour`): `OECD.UNEMP_LONGTERM_SHARE` (`DSD_DUR@DF_DUR_I` block, unused in `5b`); update `expected_series` from `3` to `2` (keeping `OECD.EPL` and, pending FR-3.4, `OECD.MIN_WAGE_RATIO`).
    * `2x` (`fetch_imf_fin`): `IMF.MFS_IR_DEPOSIT_RATE`, `IMF.MFS_IR_LENDING_RATE`, `IMF.MFS_IR_TBILL_RATE`, `IMF.MFS_IR_BOND_YIELD`, and `IMF.MFS_MA` (`IMF.MFS_BROAD_MONEY_YOY`).
    * `2y` (`fetch_oecd_work`): `OECD.HOURS_WEEKLY` block; update `expected_series` from `2` to `1` (keeping `OECD.EFFECTIVE_RETIREMENT_AGE` pending FR-3.4).
    * `2ad` (`fetch_wipo_gii`): Prune unused `WIPO.NEW_MAJOR_WEBSITES` and `WIPO.IN.1.3.2` (updating `expected_series` from `4` to `2`: `WIPO.IN.1.3.1` and `WIPO.GII_SCORE`).
    * `3b` (`build_derived` & `DERIVED_INPUTS`): Remove unused `DERIVED.*` computations: `DERIVED.WORKING_AGE_GROWTH_YOY`, `DERIVED.PWT_HOURS_WEEKLY`, `DERIVED.ROYL_REC_PCT_GDP`, `DERIVED.PER_CAPITA.NE.EXP.GNFS.CD`, `DERIVED.PER_CAPITA.MS.MIL.TOTL.P1`, `DERIVED.MFS_REAL_RATE`, `DERIVED.UNIFIED_REAL_POLICY_RATE`, `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH`.
  * **Preservation Guards (Do NOT Delete):**
    * Retain `NY.GDP.MKTP.KD.ZG` in `WDI_CODES` and `DERIVED_INPUTS` (required by `DERIVED.GDP_GROWTH_VOL10` and `DERIVED.CAPITAL_PRODUCTIVITY`, plus `monetary_policy` control baseline).
    * Retain `IMF.NGDPDPC` and `NY.GDP.PCAP.CD` (`_INCOME_PROXY`).
    * Retain `IMF.MFS_IR_POLICY_RATE` and `IMF.MFS_IR_MONEY_MARKET_RATE` in `2x` and `DERIVED_INPUTS` (required by `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND`).
    * Retain `MS.MIL.TOTL.P1` in `2a` and `DERIVED_INPUTS` (required by `DERIVED.MIL_PERSONNEL_ACTIVE`).
    * Retain `DERIVED.CAPITAL_PRODUCTIVITY`, `FS.AST.PRVT.GD.ZS`, and `OECD.EPL`.

* **FR-2.3 — Remove Dead Telemetry (`0`–`2af`) & Dead Calibration Modes (`6a`):**
  * Delete `FETCH_LOG`, `PROBE_NOTES`, `record_probe()`, and all `record_probe(...)` calls across `0`–`2af` (keep `log_fetch` console print formatting).
  * Delete dead calibration modes `"ols_quad"`, `"ols_target"`, `"ols_target_spline"`, and `"ols_target_quad"` from `prepare_income_adjusted(...)` in `6a` (along with the now-unused `fit_countries` / `fit_universe` regression-subset plumbing in `prepare_income_adjusted` and `run_gauge_engine`), leaving only `"cost_ratio_log"`, `"ols"`, and `"ols_spline"` (plus `"cost_tilt:*"` and `"none"`).

### FR-3: Controlled Phase 2 A/B Remediations

Run each A/B test below individually against the **clean Phase 1B baseline** (after the `FR-1.4` duplicate `rigidity_min_wage` fix) on four surfaces:
(a) `2023` `df_val` (`rho`, `pearson_z`, `mae_z`),
(b) `2025 -> 2026` continuity,
(c) `2026` `DALIO_35` headline ranks (`6b`), and
(d) `2026` `UNIVERSE` & `DALIO_35` provenance (`wp_mean`, `imp_mean`).
Optionally run a read-only off-path `nevergrad` check across the Phase 2 switches afterward to verify no coupled interactions were missed, then verify the combined winning configuration.

*(Current pre-fix notebook `2023` `df_val` reference points for orientation—re-freeze exact values after `FR-1.4` and Phase 1B: `empT=0.841`, `EcoT=0.892 / 0.885`, `p.170/p.4 Culture=0.793 / 0.784`, `p.150/p.4 Productivity=0.816 / 0.813`, `p.146 Future Growth=0.823`, `p.151=0.615`, `p.151_unadj=0.650`, `p.4 Indebtedness=0.705`, `p.4 Debt Burden=0.695`, `p.4 RAE=0.730`, `p.4 Character/Civility=0.860`.)*

* **FR-3.1 — `productivity_gauge/culture`: 2-Way Institutional A/B & `savoring` Ablation (`5b`):**
  1. **2-Way Institutional Test (`bureaucracy`, `rule_of_law` — `ols_spline` retained):**
     * *Control:* `WJP` (`2_1`, `2_4`, `6_3`, `7_5`) + `WIPO.IN.1.3.1` + `TI.CPI` + `ols_spline` (pre-fix `p.4`: `0.613 / 0.466 / 0.441`; `p.172/174/176`: `0.597 / 0.529 / 0.563`).
     * *Variant:* Drop `WIPO.IN.1.3.1` from `bureaucracy` (`policy_stability_reg` -> `RQ.EST`) and `rule_of_law` (`legal_predictability` -> `RL.EST`), keeping `WJP` + `TI.CPI` + `ols_spline`. *(Never revert to V-Dem, and never add `WIPO.IN.1.1.2/1.2.2`.)*
     * *Decision rule:* Adopt the variant if it eliminates the `2022` `S-3` switch without materially degrading `bureaucracy`/`rule_of_law` or downstream `Culture`/`Productivity` `rho`; otherwise keep `WIPO.IN.1.3.1`.
  2. **`savoring_life_vs_achieving` Test (5-Pillar vs. 6-Pillar `culture`):**
     * *Control:* 6 equal pillars (`1/6` each; `savoring` uses `ILO.HOURS_WEEKLY_MALE` + `SL.TLF.CACT.MA.ZS` at `0.50/0.50`).
     * *Variant:* Delete `savoring_life_vs_achieving` from `productivity_gauge/culture`, leaving **5 equal pillars** (`0.20` each: `corruption`, `bureaucracy`, `rule_of_law`, `innovation`, `self_sufficiency`), eliminating triple-counting of hours worked and male LFPR.
     * *Decision rule:* Adopt 5-pillar `culture` if `2023` `p.4/p.170 Culture`, `p.4/p.150 Productivity`, and `p.146 Future Growth` `rho` hold or improve (`delta >= -0.02`). If `Culture` drops materially, retain `savoring` (`2part`).

* **FR-3.2 — `resource_allocation_efficiency` (`RAE`): Drop `WIPO.IN.1.3.1` Post-KNN A/B Test (`5b`):**
  * *Control:* 5 components (`unemployment_rate`, `youth_unemployment`, `capital_productivity`, `private_credit_depth`, `business_policy_stability` via `WIPO.IN.1.3.1` `2022–2026`, `0.20` each; `p.4 RAE = 0.730`).
  * *Variant:* Remove `business_policy_stability` (`WIPO.IN.1.3.1`), leaving 4 full-span (`2000–2026`) components at `0.25` each.
  * *Decision rule:* Drop `WIPO.IN.1.3.1` if post-KNN `2023` `p.4 RAE` `rho` remains `>= 0.70` (eliminating the `2022` `S-3` break); otherwise retain `WIPO.IN.1.3.1` in `RAE`.

* **FR-3.3 — `indebtedness_gauge`: Validated 2-Lever A/B Suite (`5b`):**
  *Strictly obeying §2 guardrails (no `-CPI` in `monetary_policy`, no pruning of `DERIVED.QEDS_EXT_DEBT_PCT_GDP`):*
  1. **Lever 1 — Monetary Policy `Sweep A` (Rate-Only Anchor):**
     * *Control:* `50%` `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND` (`+1`) + `50%` `NY.GDP.MKTP.KD.ZG` (`+1`).
     * *Variant:* `(1.0, 0.0)` rate-only anchor (`w_gdp = 0.0`), removing `NY.GDP.MKTP.KD.ZG` from `monetary_policy`.
     * *Decision rule:* Adopt `(1.0, 0.0)` if it resolves the `2026` `TUR = 100` / `ARG = 77` distortion while preserving or improving `2023` `p.151`, `p.151_unadj`, and `p.4 Indebtedness`. *(Retain `NY.GDP.MKTP.KD.ZG` in `WDI_CODES` and `DERIVED_INPUTS` regardless.)*
  2. **Lever 2 — Debt Coverage Priority (`Coverage-First`):**
     * *Control:* `gov_debt_gdp` (`BIS.TC.G.PCT_GDP > IMF.GGXWDG_NGDP`), `private_debt_gdp` (`BIS.TC.P.PCT_GDP > FS.AST.PRVT.GD.ZS`), `ext_debt_gdp` (`QEDS`, `0.20`), `debt_rel_assets` (`IMF.GGXWDN_NGDP`, `0.20`), `budget_balance` (`0.10`), `current_account` (`0.10`).
     * *Variant A (Priority Swap):* Reorder `gov_debt_gdp` to `IMF.GGXWDG_NGDP > BIS.TC.G.PCT_GDP` and `private_debt_gdp` to `FS.AST.PRVT.GD.ZS > BIS.TC.P.PCT_GDP`. Watch `DALIO_35` `p.151` / `p.4 Debt Burden` / `p.4 Indebtedness` `rho` (noting `FS.AST.PRVT.GD.ZS` covers domestic bank credit only whereas `BIS.TC.P` includes broader private credit) and `SGP` ranking.
     * *Variant B (Conditional Down-Weight Only If Needed):* Only if Variant A leaves `UNIVERSE` `indebtedness_gauge` `imp_mean > 0.30`, test mildly down-weighting `QEDS` (`128` countries) and `IMF.GGXWDN_NGDP` (`~90` countries) while keeping `QEDS` active (never deleted).
     * *Decision rule:* Adopt coverage swaps only if `UNIVERSE` `imp_mean` drops materially from `0.484` (target `< 0.25`) without materially degrading `2023` `p.151`, `p.4 Debt Burden`, or `p.4 Indebtedness`. If `BIS.TC.G` and `BIS.TC.P` are no longer selected/needed, optionally prune `WS_TC` from `2k` (leaving `WS_CBPOL` in `2k`).

* **FR-3.4 — Narrow OECD Series A/B Pruning (`OECD.MIN_WAGE_RATIO`, `OECD.EFFECTIVE_RETIREMENT_AGE` in `5b`):**
  * Keeping `OECD.EPL` protected, test dropping `OECD.MIN_WAGE_RATIO` (~33 observed countries, `productivity_gauge/culture/self_sufficiency`) and `OECD.EFFECTIVE_RETIREMENT_AGE` (~52 countries, `self_sufficiency` + `character_determination_civility`), individually and together, against the clean single-weight baseline (post-`FR-1.4`).
  * *Decision rule:* Prune each series if removing it keeps `2023` `p.4/p.182 Self-Sufficiency` and `p.4 Character/Civility` within `delta >= -0.03` (eliminating KNN imputation across ~170–185 non-OECD countries). Remove `OECD.MIN_WAGE_RATIO` from `2t` and/or `OECD.EFFECTIVE_RETIREMENT_AGE` from `2y` if pruned.

* **FR-3.5 — `economic_output` Calibration Exception A/B Check (`6a`):**
  * Lock `cost_tilt:0.35` (`working_hard`), `cost_tilt:0.50` (`investing`), `ols_spline` (`corruption`/`bureaucracy`/`rule_of_law`), and `OWID.HAPPY` (`happiness_index`) unconditionally (per §2).
  * A/B test removing `_STEP3_SQRT_UNWINSORED_CODES = {"IMF.PPPGDP", "NY.GDP.MKTP.PP.KD"}` and `leaf_winsor = None` on `strength_determinants/economic_output` in favor of uniform `log1p` + `[1%, 99%]` winsorization.
  * *Decision rule:* Retain `sqrt` + `leaf_winsor = None` if uniform `log1p` degrades `2023` `EcoT` or `empT` by compressing `USA`/`CHN` scale spread relative to smaller high-PPP-per-capita economies; otherwise adopt uniform `log1p` + `[1%, 99%]` winsorization.

### FR-4: Architectural Refactoring (`5a`–`6b`) & Edge-Case Safeguards

* **FR-4.1 — Break `5a <-> 5b` Circularity While Preserving `OWID.HAPPY` `2027+` Fallback:**
  * Restructure `5a`/`5b` execution order cleanly:
    1. Define the declarative tree (`RAY_DALIO_GAUGE_TREES`) **above** `S-2` screening (`5a`), removing all `s2_pass_fn` conditionals from `build_gauge_trees` (hardcode `DERIVED.MIL_PERSONNEL_ACTIVE` and `DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE` directly in `mil_comps`; let `S-3` handle dynamic activation/renormalization for `WIPO.GII_SCORE`, `LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`, etc.).
    2. Derive `CANDIDATE_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES` directly from the tree (deleting the hardcoded `CORE_AND_PROBE_CANDIDATES` set). Because `RAY_DALIO_GAUGE_TREES["happiness_index"]` includes `OWID.HAPPY` (`(0.45, 0.45, 0.10)`), `OWID.HAPPY` is automatically included in `CANDIDATE_CODES` for `S-2`.
    3. Run `S-2` screening to compute `_S2_PASS_SET`.
    4. **Post-`S-2` `happiness_index` Weight Gate:** Immediately after `S-2`, check `if "OWID.HAPPY" not in _S2_PASS_SET:`: drop `share_reported_happy` from `RAY_DALIO_GAUGE_TREES["happiness_index"]["components"]` and normalize `life_satisfaction` and `suicide_rate` to exact `(0.90, 0.10)` weights (instead of letting `S-3` renormalize `(0.45, 0.10)` to `(81.8%, 18.2%)` in `2027+` when `OWID.HAPPY`'s `2022` actuals age past `STALE_BEFORE`).
    5. Construct `df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)]` before `6a`.

* **FR-4.2 — Replace `S-2` IQR Fences with Fixed Domain Floors (`5a`):**
  * Replace the candidate-distribution-sensitive Tukey fences (`median - 3 * IQR`) in `5a` with fixed domain floors for `weighted_cov_%` and `weighted_recent_%`, alongside `latest_actual_year >= STALE_BEFORE` and `rankable_recent`.
  * Calibrate the fixed floors (e.g., `weighted_cov_% >= 60.0` and `weighted_recent_% >= 25.0`, noting all currently passing active tree series clear `>= 66.1%` / `>= 29.6%` while `GC.DOD.TOTL.GD.ZS` at `50.79%` and `FR.INR.*` at `21.34%` remain flagged) so `_S2_PASS_SET` maintains exact parity on all surviving active tree series regardless of candidate pool changes. Document the fixed thresholds in `DESIGN_DECISIONS`.

* **FR-4.3 — Collapse `REMEDIATION_FLAGS` Into Single Declarative Tree + `DESIGN_DECISIONS` Registry (`5b`, `6a`, `7b`):**
  * *In Phase 1B:* Remove the already-settled unused `else:` branches in `5b` (`culture_institutional=False`, `debt_pruning=False`, `rae_redesign=False`, `wvg_pruning=False`, `happiness_owid=False`, `investing_cost_tilt=False`, non-`weighted_s60` `fin_center_mode` modes, `innovation_include_tlds=True`, `include_oecd_retire_in_self_suff`) so dead indicators (`GC.XPN.INTP.*`, `IC.BRE.*`, `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH`, `WIPO.NEW_MAJOR_WEBSITES`, `WIPO.IN.1.3.2`, etc.) are gone before `df_master` construction. Keep only clean parameters needed for Phase 2 A/B toggles.
  * *In Phase 3 (after Phase 2 settles):* Delete `REMEDIATION_FLAGS` and all remaining toggle branches in `build_gauge_trees`, `make_resid_mode_fn`, and `APPENDIX_WEIGHTS`.
  * Store a compact, structured **`DESIGN_DECISIONS` / `REJECTED_EXPERIMENTS` registry** in the notebook documenting every locked choice and every rejected alternative—including §2's tested `2023` failures and the Phase 2 A/B results—to prevent future accidental rollbacks.

* **FR-4.4 — Unify Step 5 Weighted-Z Aggregation Across `6a` and `6b`:**
  * Extract a single reusable helper (e.g., `_aggregate_weighted_z(...)`) encapsulating:
    1. Weighted `score_z` summation (`num_z / den_z`) over active eligible inputs (`score_z.notna()`).
    2. Per-year re-standardization ONLY when `>= 2` active inputs contribute in year $y$ (`active_cnt >= 2`), using `[1%, 99%]` winsorized $(\mu_t, \sigma_t)$ (`ddof=0`) and `[-4.5, +4.5]` tail clipping—preserving `leaf_winsor=None` on `strength_determinants/economic_output` if retained by FR-3.5 (and skipping pass-through / `@reference` nodes).
    3. Derived `0–100` `score` via `_rank_from_z_panel` (`min_cross_section=30`).
    4. Eligible-weight provenance (`weight_present`, `imputed_share`) relative to active eligible weights (`den_elig` at leaves; `den_z` at composite nodes, `quality_only_scores`, and `empire_quality_scores`).
  * Use this helper across `6a` (leaves & composite nodes) and `6b` (`quality_only_scores`, `empire_quality_scores`), removing duplicate `groupby` + `pivot` + `merge` roundtrips while preserving exact numerical equivalence (`max_abs_diff < 1e-12`) with the unmodified Phase 1A logic.

### FR-5: `[qa / audit]` (`7a`, `7b`) & Methodology Manual Synchronization

* **FR-5.1 — Update `7a` Audit Ledger (`PRUNED_GAP_PROVENANCE` & `APPENDIX_SOURCES`):**
  * Keep `APPENDIX_SOURCES` and `build_ledger()` intact, ensuring zero `NO_CONSUMER` items:
    * Update `PRUNED_GAP_PROVENANCE` for all finalized Phase 1B / Phase 2 exclusions (e.g., `"OECD_SAV"` `("dropped", "LOW_AGREEMENT")`, `"WVS"` if `savoring` is removed in FR-3.1, `"RETIRE"` / `"ILO_MINW"` if pruned in FR-3.4, `64` / `WIPO.NEW_MAJOR_WEBSITES` `("skipped", "CONSTRUCT_REPLACED")`).
    * Ensure `df_ledger` accurately classifies every Appendix ID with zero `NO_CONSUMER` errors.

* **FR-5.2 — Update `7b` Weight Locks, Assertions, Validation Table & Diagnostic Pruning:**
  * Prune the one-off `Workstream F` conditional diagnostic and the `V-3` sensitivities output (`Comp+Culture+Invest` already duplicates `df_val` row 6).
  * Simplify `APPENDIX_WEIGHTS` (no `REMEDIATION_FLAGS` conditionals) to lock the winning Phase 2 weights (`culture` 5 vs. 6 pillars, `bureaucracy`/`rule_of_law`, `indebtedness_gauge/monetary_policy`, `RAE`, `happiness_index`).
  * Update `_build_val_table(...)` (e.g., removing `p.4/p.178 Culture: Savoring` rows if `savoring` is deleted in FR-3.1, and updating diagnostic `note` strings to reflect winning calibration modes/weights).
  * Add assertions in `7b` verifying §2 and FR-4.1/4.2 design locks:
    * `indebtedness_gauge/monetary_policy` contains no CPI series alongside real policy rate;
    * `DERIVED.QEDS_EXT_DEBT_PCT_GDP` is active in `indebtedness_gauge/debt_levels_and_flow`;
    * Unit test on the post-`S-2` `happiness_index` weight gate confirming that when `"OWID.HAPPY"` is excluded from `_S2_PASS_SET`, weights become `{"life_satisfaction": 0.90, "suicide_rate": 0.10}` (sum `= 1.0`).

* **FR-5.3 — Keep Methodology Manual Conceptual & Synchronize High-Level Context:**
  * Keep the Methodology Manual strictly conceptual (`Sections 1–5`) without re-introducing low-level indicator codes, weights, or tuning parameters (which live in code and `DESIGN_DECISIONS`).
  * Update Manual §1–§2 terminology to replace `"raw bronze snapshots"` / `"gold score and provenance tables"` with `"disposable local raw caches"` / `"output score and provenance tables"`, clarifying that `data/etf.duckdb` is read-only *for this notebook* (without prohibiting future production DB writes).
  * Only adjust high-level conceptual prose in Sections 3–4 if Phase 2 changes a conceptual principle (e.g., `S-2` fixed domain floors replacing dispersion fences in §3.4, or removing `savoring`/GDP growth from conceptual gauge summaries in §4 if dropped by FR-3.1/FR-3.3).

## 4. Phased Implementation Sequence & Acceptance Criteria

### Execution Sequence
1. **Phase 1A (Zero-Score-Impact Cleanup + Clean Baseline Freeze):** Implement FR-1.3 (`COFER_ISSUERS`), FR-2.3 (delete `PROBE_NOTES`/`FETCH_LOG`/`record_probe`, delete dead `ols_quad`/`ols_target*`), FR-4.4 (shared Step 5 helper), and FR-5.2 diagnostic pruning (`Workstream F`/`V-3`), verifying exact numerical parity (`max_abs_diff < 1e-12`) against the unmodified notebook; then fix FR-1.4 (duplicate `rigidity_min_wage` append) and freeze the clean reference baseline (`df_val` `2023`, `2025 -> 2026` continuity, `DALIO_35` `2026`, provenance `2026`, `_S2_PASS_SET`).
2. **Phase 1B (Continuity, KNN Isolation & Confirmed Dead-Code Cuts):** Implement FR-1.1 (`df_master` into `run_gauge_engine`), FR-1.2 (`ffill` limit = `max(3, CURRENT_YEAR - STALE_BEFORE)`), FR-2.1 & FR-2.2 (delete `2ac`, `2o`, `2aa`, `WB-HCI`, orphaned cache folders, dead `WDI_CODES`/deriveds/fallbacks/`WIPO.NEW_MAJOR_WEBSITES`/`WIPO.IN.1.3.2`), FR-4.3 Phase 1B dead-branch cleanup, and FR-4.1/FR-4.2 (`5b` above `5a`, post-`S-2` `OWID.HAPPY` gate, fixed domain floors preserving `_S2_PASS_SET` parity). Verify `_S2_PASS_SET` parity on all active series, zero `2025 -> 2026` transitions, and inspect any minor KNN delta vs. the clean Phase 1A baseline.
3. **Phase 2 (Controlled A/B Remediations):** Run and evaluate FR-3.1 through FR-3.5 individually against Phase 1B on all four benchmark surfaces (plus an optional read-only off-path `nevergrad` sanity check), then verify the combined winning configuration.
4. **Phase 3 (Consolidation & Documentation Sync):** Implement FR-4.3 final collapse (`REMEDIATION_FLAGS` -> single declarative tree + `DESIGN_DECISIONS`), FR-5.1 (`7a` ledger), FR-5.2 (`7b` locks/assertions/`_build_val_table`), and FR-5.3 (conceptual Methodology Manual sync). Execute a clean end-to-end run from cell `0` through `7b`.

### Acceptance Criteria
1. **Structural & QA Invariants (`7b`):** `QA_FAILURES == []` (including zero `rank_support` mismatches after fixing `rigidity_min_wage`, zero `dead` or `dropped` `S-3` components, single-spine `spearmanr(score, score_z) == 1.0`, zero `NaN` persisted rows, `BLOC_CODES` isolation, `LANDLOCKED` & `BGR=2026` checks pass, zero `NO_CONSUMER` items in `df_ledger`).
2. **Fence & Fallback Safety (`5a`, `5b`, `7b`):** Fixed-floor `_S2_PASS_SET` preserves all active Phase 1A tree series (`FR-4.2`); `happiness_index` unit test verifies exact `(0.90, 0.10)` weighting when `OWID.HAPPY` is excluded from `_S2_PASS_SET`.
3. **Operational Continuity (`7b`):** Zero `2025 -> 2026` `S-3` component state/code transitions (`happiness_index` `rho_25_26_universe >= 0.90`, up from `0.649`).
4. **Benchmark Alignment & Global Provenance (`7b`, `6b`):**
   * Winning Phase 2 configuration holds or improves `2023` `df_val` alignment without violating any §2 guardrail.
   * `2026` `TUR`/`ARG` distortion on `indebtedness_gauge` is resolved if `Sweep A` wins, and `UNIVERSE` `imp_mean` on `indebtedness_gauge` improves from `0.484` (target `< 0.25`) if broad debt coverage swaps pass `DALIO_35` validation.
5. **Code & Manual Synchronization:** `2ac`, `2o`, `2aa`, `WB-HCI`, orphaned cache folders, `REMEDIATION_FLAGS`, `CORE_AND_PROBE_CANDIDATES`, `PROBE_NOTES`, `Workstream F`/`V-3`, and dead `ols_quad`/`ols_target*` branches are removed; `DESIGN_DECISIONS` documents all locked and rejected paths; and the conceptual Methodology Manual reflects the finalized pipeline without low-level code coupling.