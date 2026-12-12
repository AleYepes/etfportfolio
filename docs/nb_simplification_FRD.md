# Functional Requirements Document (FRD v3): Sovereign Country Gauge Pipeline Simplification, Alignment, and Continuity Remediation

## 1. Purpose, Scope & Governing Principles

This document specifies the complete functional, data-pipeline, refactoring, and documentation requirements for the Sovereign Country Gauge notebook (cells `0`–`7b`) and its companion **Methodology Manual**.

### 1.1 Primary Objectives
1. **Eliminate operational continuity cliffs & KNN pool pollution:** Fix the `2025 -> 2026` component dropouts (`OWID.HAPPY`, `LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`), isolate the KNN feature pool to `df_master`, and reduce excessive `UNIVERSE` KNN imputation on `indebtedness_gauge` (`imp_mean = 0.516`) where A/B validation permits.
2. **Preserve & improve 2023 reference alignment while fixing 2026 distortions:** Execute targeted, gated A/B tests on `indebtedness_gauge` (`TUR = 100`, `ARG = 77`), `productivity_gauge/culture`, `resource_allocation_efficiency`, narrow-coverage `OECD.*` series, and `economic_output` calibration—while strictly enforcing empirically proven anti-rollback guardrails (§2).
3. **Condense & harden `prep` and `qa / audit` without premature `ingest` consolidation:** Delete only confirmed dead ingestors/series, break circular dependencies between tree definition and `S-2` screening, collapse `REMEDIATION_FLAGS` into a single declarative tree backed by a compact `DESIGN_DECISIONS` registry, unify Step 5 aggregation (`6a`/`6b`), fix `7b` bugs, and synchronize the Methodology Manual.

### 1.2 Governing Design Principles (Settled Policy)
* **A/B-Gated Pragmatism:** Default to simpler, uniform rules and broader-coverage feeds, testing each candidate removal or simplification individually against a **frozen Phase 1A baseline** (`2023` `df_val`, `2025 -> 2026` continuity, `2026` `DALIO_35` headline ranks, and `2026` `UNIVERSE` provenance). Retain special cases or narrow feeds only where removal causes a material alignment drop or clearly distorted rankings; update the Methodology Manual to match the final winning configuration.
* **Coverage-First for Broad Macro Feeds:** Where `S-3` currently selects a ~40-country `exact` series over a ~180–195-country `substitute_source`/`proxy_concept` series, test prioritizing broad global feeds to cut `UNIVERSE` KNN imputation (targeting `imp_mean < 0.25`), subject to A/B verification on `DALIO_35` `2023` `rho`.
* **Conservative `ingest` Scope (Deferred Consolidation):** Do **not** consolidate active redundant or scraping ingestors (`2a`/`2b` `wbgapi` vs. REST, `2c` EdStats vs. OWID PISA, `2l` WHR vs. `WHR.CANTRIL_LADDER`, `2ae` Wikipedia/CIA-WFB military personnel) in this pass; those consolidations are explicitly deferred to a future ingestion pass. Delete only confirmed unused ingestors and dead/discontinued series.

---

## 2. Settled Hard Constraints & Anti-Rollback Guardrails

A fresh agent implementing this FRD **must NOT** re-introduce any of the following previously tested and failed configurations:

1. **Do NOT revert `productivity_gauge/culture` (`corruption`, `bureaucracy`, `rule_of_law`) to `V-Dem + WGI + TI CPI`:**
   * *Prior tested result (`2023`, `ols_target`):* `Rule of Law rho = 0.114` (`p.176`) / `0.225` (`p.4`), `Bureaucracy = 0.305` / `0.336`, `Corruption = 0.401` / `0.353`; `Culture = 0.638`, `Productivity = 0.757`, `GPW = 0.669`, `CmpT = 0.664`.
   * *Why it failed:* V-Dem measures executive/political constraints rather than commercial predictability (`v2cltrnslw = -0.037`, `v2x_jucon = -0.071`, `v2clrspct = -0.015`, `v2excrptps = 0.232`, `v2exthftps = 0.323`), WGI alone correlates weakly (`0.208–0.318`), and 50% V-Dem weight diluted `TI.CPI`.
2. **Do NOT add `WIPO.IN.1.1.2` or `WIPO.IN.1.2.2` to `2ad` (`fetch_wipo_gii`):**
   * *Why banned:* Per WIPO Index Structure metadata, `1.1.2` and `1.2.2` simply wrap standardized WGI `GE.EST` and `RL.EST` scores across ~141 countries (excluding micro-states, which alters the `ols_spline` regression fit) and only start in `2022`, creating an artificial `2022` `S-3` break on top of a WGI construct.
3. **Do NOT pair inflation (`IMF.PCPIPCH` / `FP.CPI.TOTL.ZG`, `-1`) with `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND` (`+1`) inside `indebtedness_gauge/monetary_policy`:**
   * *Why banned:* Because `UNIFIED_REAL_POLICY_RATE_NOLEND = policy_rate - CPI`, adding `-CPI` at 50/50 double-counts `-CPI` (`rate - 2 * CPI`) and halves the weight on `real_policy_rate` (`+0.644` correlation) in favor of inflation's weak `+0.100` correlation.
4. **Do NOT prune `DERIVED.QEDS_EXT_DEBT_PCT_GDP` from `indebtedness_gauge/debt_levels_and_flow`:**
   * *Why banned:* `QEDS` is the #1 standalone public debt predictor (`0.685` on `p.4`, `0.549` on `p.151`, `0.634` on `p.151_unadj`). Prior removal collapsed every Indebtedness metric (`p.4: 0.576 -> 0.508`, `p.151: 0.539 -> 0.457`, `2026: 0.487 -> 0.376`). Note also that `SGP`'s `-3.717` distortion originated from gross public debt (`BIS.TC.G.PCT_GDP`, issued for CPF/reserves management and normally offset by `IMF.GGXWDN_NGDP` net debt), not `QEDS`.
5. **Do NOT remove `cost_tilt` (`working_hard`, `investing`), `ols_spline` (`corruption`, `bureaucracy`, `rule_of_law`), or `OWID.HAPPY` (`happiness_index`):**
   * *Why banned:* Removing `cost_tilt` and `OWID.HAPPY` was already tested and failed on `2023` alignment. Retain `cost_tilt:0.35` (`working_hard`), `cost_tilt:0.50` (`investing`), `ols_spline` (`corruption`, `bureaucracy`, `rule_of_law`), and `OWID.HAPPY` unconditionally (documenting them in `DESIGN_DECISIONS` and the Methodology Manual).
6. **Do NOT delete `2af` (`fetch_wjp`):**
   * `WJP` (`WJP.2_1`, `2_4`, `6_3`, `7_5`) is actively used by `culture` (`corruption`, `bureaucracy`, `rule_of_law`) and must be retained.

---

## 3. Functional Requirements

### FR-1: Pipeline Integrity, Bug Fixes & Temporal Continuity

* **FR-1.1 — Isolate KNN Feature Pool (`6a`, `5b`):**
  * Pass `df_master` (filtered to `KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES`) into `run_gauge_engine(...)` in `6a` instead of `df_full`.
  * This removes ~30 unassigned `IC.BRE.*` B-READY sub-indicators and pruned/discontinued indicators from `knn_cols` (`276` -> clean `df_master` pool) so they stop distorting `2024–2026` Euclidean KNN distances.
  * Inspect any resulting shift in Step 2's `min_non_synth_obs >= 5` entity gating or `2023`/`2026` scores relative to the Phase 1A baseline.

* **FR-1.2 — Align Step 1 Carry-Forward Limit with `STALE_BEFORE` (`6a`):**
  * Fix the off-by-1 mismatch between `S-2`'s recency cutoff (`STALE_BEFORE = CURRENT_YEAR - 4`, i.e., `2022` in `2026`) and Step 1's carry-forward limit (`w.ffill(limit=3)`, which stops in `2025`).
  * Set Step 1 forward carry-forward limit dynamically to **`max(3, CURRENT_YEAR - STALE_BEFORE)`** (`4` years in `2026`), and update the `ucdp_native_obs` fill in `6a` consistently (`ffill(limit=max(3, CURRENT_YEAR - STALE_BEFORE))`).
  * *Expected effect:* `OWID.HAPPY`, `LP.LPI.OVRL.XQ`, and `ER.H2O.INTR.K3` (all last observed in `2022`) remain `live` in `2026`, eliminating all three `2025 -> 2026` `S-3` transitions and lifting `happiness_index` `rho_25_26_universe` from `0.590` to `>= 0.90`.

* **FR-1.3 — Fix `COFER_ISSUERS` Set Comprehension Bug (`7b`):**
  * `COFER_ISSUERS` (`2e`) maps currency strings to 3-character ISO3 strings (e.g., `{"USD": "USA"}`), not iterables of ISO3 codes.
  * Replace `{c for cs in COFER_ISSUERS.values() for c in cs}` (which iterated individual characters `'U', 'S', 'A', ...`) with `set(COFER_ISSUERS.values())`, and replace `all("LIE" not in cs for cs in COFER_ISSUERS.values())` with `all(v != "LIE" for v in COFER_ISSUERS.values())`.

---

### FR-2: Dead-Code & Conservative `ingest` Cleanup

* **FR-2.1 — Delete Confirmed Unused Ingestors (`2ac`, `2o`, `2aa`) and `WB-HCI` (`2b`):**
  * Delete cells **`2ac`** (`fetch_wb_bready` / `df_wb_bready`), **`2o`** (`fetch_oecd` / `df_oecd` — `OECD.HH_SAVINGS_RATE`, `0.365` agreement with `NY.GNS.ICTR.ZS`), and **`2aa`** (`fetch_uis` / `df_uis` — `UIS.CR3`, `0.427` agreement with PISA).
  * Remove `df_wb_bready`, `df_oecd`, `df_uis` from `all_raw_frames` (`3b`) and delete `BREADY_CANDIDATES` / `BREADY_DEFAULT_CODES` references (`5a`).
  * Remove the `("WB-HCI", 63, ["HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS"], {})` block from `2b` (`fetch_wb_other`), updating `expected_series` from `10` to `7`.
  * **Bronze cache note (`0`, `7b`):** Because `REFRESH = {}` reads cached parquets in `data/dalitest/raw/*/data.parquet` when running offline/cached, deleting `2ac`/`2o`/`2aa` removes them from `all_raw_frames` immediately; optionally delete or ignore stale `data/dalitest/raw/{wb_bready,oecd,uis}` directories so `7b`'s `RAW_DIR.glob("*/data.parquet")` audit does not inspect orphaned caches. Cached `wb_wdi` / `ilostat` / `bis` / `pwt` / `imf_fin` / `oecd_work` parquets may still hold pruned codes until refreshed, which `df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)]` cleanly excludes at runtime.
  * **Retain intact:** `2a`/`2b` `wbgapi` structure, `2c` (`fetch_wb_edstats`), `2l` (`fetch_whr`), `2ad` (`fetch_wipo_gii`), `2ae` (`fetch_mil_personnel`), and `2af` (`fetch_wjp`).

* **FR-2.2 — Prune Discontinued & Unused Series (`2a`, `2j`, `2k`, `2q`, `2t`, `2x`, `2y`, `3b`, `5a`, `5b`):**
  * **Remove unused `5b` fallback alternatives:** `SN.ITK.MSFI.ZS`, `HD.HCI.HLOS`, `HD.HCI.EYRS`, `HDR.EYS`, `SE.TER.CUAT.BA.ZS`, `ILO.HOURS_WEEKLY_TOTAL`, `DERIVED.PWT_HOURS_WEEKLY`, `OECD.HOURS_WEEKLY`, `NY.GDS.TOTL.ZS`, `DERIVED.ROYL_REC_PCT_GDP`, `BIS.TC.N.PCT_GDP`, `GC.DOD.TOTL.GD.ZS`, `WHR.POSITIVE_AFFECT`, `WHR.SOCIAL_SUPPORT`, `SH.STA.SUIC.P5`, `IS.RRS.TOTL.KM`, `IS.RRS.GOOD.MT.K6`, `IS.SHP.GCNW.XQ`, `NY.GDP.TOTL.RT.ZS`, `EG.IMP.CONS.ZS`, `SL.GDP.PCAP.EM.KD`, `ILO.COLLECTIVE_BARGAINING_COVERAGE`, and `MS.MIL.TOTL.P1` (remove from `5b` `alts` only—**keep** `MS.MIL.TOTL.P1` in `WDI_CODES` and `DERIVED_INPUTS` because `3b` uses it for `2000–2020` history in `DERIVED.MIL_PERSONNEL_ACTIVE`).
  * **Remove permanently discontinued or unreferenced series from `ingest` and `3b` (updating `expected_series` where passed):**
    * `2a` (`WDI_CODES`, update `len(WDI_CODES)`): `AG.PRD.FOOD.XD`, `FM.LBL.BMNY.ZG`, `FR.INR.LEND`, `FR.INR.RINR`, `GC.XPN.INTP.RV.ZS`, `GC.XPN.INTP.ZS`, `DT.DOD.DECT.GN.ZS`, `DT.TDS.DECT.EX.ZS`, `IS.RRS.TOTL.KM`, `IS.RRS.GOOD.MT.K6`, `IS.SHP.GCNW.XQ`, `NY.GDP.TOTL.RT.ZS`, `SH.STA.SUIC.P5`, `EG.IMP.CONS.ZS`, `SL.GDP.PCAP.EM.KD`, `SN.ITK.MSFI.ZS`, `SE.TER.CUAT.BA.ZS`, `NY.GDS.TOTL.ZS`, `GC.DOD.TOTL.GD.ZS`.
    * `2j` (`fetch_ilostat`): `ILR_CBCT_NOC_RT_A` (`ILO.COLLECTIVE_BARGAINING_COVERAGE`) and `ILO.HOURS_WEEKLY_TOTAL` (`SEX_T` branch, keeping `SEX_M` for `ILO.HOURS_WEEKLY_MALE`).
    * `2k` (`fetch_bis`): `BIS.CBPOL.POLICY_RATE_AVG`, and `TC_BORROWERS == "N"` (`BIS.TC.N.PCT_GDP`); update `expected_series` from `5` to `3` (or `1` if `BIS.TC.G/P` are later removed).
    * `2q` (`fetch_pwt`): `PWT.AVH` (`PWT_VARS = ["rgdpo", "emp", "rkna"]`, `expected_series=3`).
    * `2t` (`fetch_oecd_labour`): `OECD.UNEMP_LONGTERM_SHARE` (`DSD_DUR@DF_DUR_I` block, completely unused in `5b`); update `expected_series` from `3` to `2` (keeping `OECD.EPL` and, pending FR-3.4, `OECD.MIN_WAGE_RATIO`).
    * `2x` (`fetch_imf_fin`): `IMF.MFS_IR_DEPOSIT_RATE`, `IMF.MFS_IR_LENDING_RATE`, `IMF.MFS_IR_TBILL_RATE`, `IMF.MFS_IR_BOND_YIELD`, and `IMF.MFS_MA` (`IMF.MFS_BROAD_MONEY_YOY`).
    * `2y` (`fetch_oecd_work`): `OECD.HOURS_WEEKLY` block; update `expected_series` from `2` to `1` (keeping `OECD.EFFECTIVE_RETIREMENT_AGE` pending FR-3.4).
    * `3b` (`build_derived` & `DERIVED_INPUTS`): Remove unused `DERIVED.*` computations: `DERIVED.WORKING_AGE_GROWTH_YOY`, `DERIVED.PWT_HOURS_WEEKLY`, `DERIVED.ROYL_REC_PCT_GDP`, `DERIVED.PER_CAPITA.NE.EXP.GNFS.CD`, `DERIVED.PER_CAPITA.MS.MIL.TOTL.P1`, `DERIVED.MFS_REAL_RATE`, `DERIVED.UNIFIED_REAL_POLICY_RATE`, `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH`.
  * **Preservation Guards (Do NOT Delete):**
    * Retain `NY.GDP.MKTP.KD.ZG` in `WDI_CODES` and `DERIVED_INPUTS` (required by `DERIVED.GDP_GROWTH_VOL10` and `DERIVED.CAPITAL_PRODUCTIVITY`, plus `monetary_policy` control baseline).
    * Retain `IMF.NGDPDPC` and `NY.GDP.PCAP.CD` (`_INCOME_PROXY`).
    * Retain `IMF.MFS_IR_POLICY_RATE` and `IMF.MFS_IR_MONEY_MARKET_RATE` in `2x` and `DERIVED_INPUTS` (required by `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND`).
    * Retain `MS.MIL.TOTL.P1` in `2a` and `DERIVED_INPUTS` (required by `DERIVED.MIL_PERSONNEL_ACTIVE`).
    * Retain `DERIVED.CAPITAL_PRODUCTIVITY`, `FS.AST.PRVT.GD.ZS`, and `OECD.EPL` (active in `investing`/`RAE`/`indebtedness_gauge`/`self_sufficiency`).

* **FR-2.3 — Remove Dead Telemetry (`0`–`2af`) & Dead Calibration Modes (`6a`):**
  * Delete `FETCH_LOG`, `PROBE_NOTES`, `record_probe()`, and all `record_probe(...)` calls across `0`–`2af` (keep `log_fetch` console print formatting).
  * Delete dead calibration modes `"ols_quad"`, `"ols_target"`, `"ols_target_spline"`, and `"ols_target_quad"` from `prepare_income_adjusted(...)` in `6a`, leaving only `"cost_ratio_log"`, `"ols"`, and `"ols_spline"` (plus `"cost_tilt:*"` and `"none"`).

---

### FR-3: Controlled Phase 2 A/B Remediations

Run each A/B test below individually against the **Phase 1B baseline** on:
(a) `2023` `df_val` (`rho`, `pearson_z`, `mae_z`),
(b) `2025 -> 2026` continuity,
(c) `2026` `DALIO_35` headline ranks (`6b`), and
(d) `2026` `UNIVERSE` & `DALIO_35` provenance (`wp_mean`, `imp_mean`).
Then run a combined verification of all winning Phase 2 changes before Phase 3 consolidation.

* **FR-3.1 — `productivity_gauge/culture`: 2-Way Institutional A/B & `savoring` Ablation (`5b`):**
  1. **2-Way Institutional Test (`bureaucracy`, `rule_of_law` — `ols_spline` retained):**
     * *Control:* Current `WJP + WIPO.IN.1.3.1 + TI.CPI + ols_spline` (`0.595 / 0.466 / 0.440` on `p.4`).
     * *Variant:* Drop `WIPO.IN.1.3.1` from `bureaucracy` (`policy_stability_reg` -> `RQ.EST`) and `rule_of_law` (`legal_predictability` -> `RL.EST`), keeping `WJP` (`2_1`, `2_4`, `6_3`, `7_5`) + `TI.CPI` + `ols_spline`. *(Do **not** re-test V-Dem on these 3 pillars, and do **not** add `WIPO.IN.1.1.2/1.2.2`.)*
     * *Decision rule:* Adopt the variant if it eliminates the `2022` `S-3` switch without materially degrading `bureaucracy`/`rule_of_law` or downstream `Culture`/`Productivity` `rho`; otherwise keep `WIPO.IN.1.3.1`.
  2. **`savoring_life_vs_achieving` Test (5-Pillar vs. 6-Pillar `culture`):**
     * *Control:* Current 6 equal pillars (`1/6` each, `savoring` using `ILO.HOURS_WEEKLY_MALE` + `SL.TLF.CACT.MA.ZS` at `0.50/0.50`).
     * *Variant:* Delete `savoring_life_vs_achieving` from `productivity_gauge/culture`, leaving **5 equal pillars** (`0.20` each: `corruption`, `bureaucracy`, `rule_of_law`, `innovation`, `self_sufficiency`), eliminating triple-counting of hours worked and male LFPR.
     * *Decision rule:* Adopt 5-pillar `culture` if `2023` `p.4/p.170 Culture` (`0.785 / 0.817`), `p.4/p.150 Productivity`, and `p.146 Future Growth` `rho` hold or improve (`delta >= -0.02`). If `Culture` drops materially, retain `savoring` (`2part`).

* **FR-3.2 — `resource_allocation_efficiency` (`RAE`): Drop `WIPO.IN.1.3.1` Post-KNN A/B Test (`5b`):**
  * *Control:* 5 components (`unemployment_rate`, `youth_unemployment`, `capital_productivity`, `private_credit_depth`, `business_policy_stability` via `WIPO.IN.1.3.1` `2022–2026`, `0.20` each, `p.4 RAE = 0.730`).
  * *Variant:* Remove `business_policy_stability` (`WIPO.IN.1.3.1`), leaving 4 full-span (`2000–2026`) components at `0.25` each.
  * *Decision rule:* Drop `WIPO.IN.1.3.1` if post-KNN `2023` `p.4 RAE` `rho` remains `>= 0.70` (eliminating the `2022` `S-3` break); otherwise retain `WIPO.IN.1.3.1` in `RAE`.

* **FR-3.3 — `indebtedness_gauge`: Validated 2-Lever A/B Suite (`5b`):**
  *Strictly obeying §2 guardrails (no `-CPI` in `monetary_policy`, no pruning of `DERIVED.QEDS_EXT_DEBT_PCT_GDP`):*
  1. **Lever 1 — Monetary Policy `Sweep A` (Rate-Only Anchor):**
     * *Control:* `50%` `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND` (`+1`) + `50%` `NY.GDP.MKTP.KD.ZG` (`+1`).
     * *Variant:* `(1.0, 0.0)` rate-only anchor (`w_gdp = 0.0`), removing `NY.GDP.MKTP.KD.ZG` from `monetary_policy`.
     * *Decision rule:* Adopt `(1.0, 0.0)` if it fixes the `2026` `TUR = 100` / `ARG = 77` distortion while preserving or improving `2023` `p.151` (`0.610`), `p.151_unadj` (`0.634`), and `p.4 Indebtedness` (`0.705`). *(If `NY.GDP.MKTP.KD.ZG` is dropped here, retain it in `WDI_CODES` and `DERIVED_INPUTS`.)*
  2. **Lever 2 — Debt Coverage Priority (`Coverage-First`):**
     * *Control:* `gov_debt_gdp` (`BIS.TC.G.PCT_GDP > IMF.GGXWDG_NGDP`), `private_debt_gdp` (`BIS.TC.P.PCT_GDP > FS.AST.PRVT.GD.ZS`), `ext_debt_gdp` (`QEDS`, `0.20`), `debt_rel_assets` (`IMF.GGXWDN_NGDP`, `0.20`), `budget_balance` (`0.10`), `current_account` (`0.10`).
     * *Variant A (Priority Swap):* Reorder `gov_debt_gdp` to `IMF.GGXWDG_NGDP > BIS.TC.G.PCT_GDP` and `private_debt_gdp` to `FS.AST.PRVT.GD.ZS > BIS.TC.P.PCT_GDP`. Watch `DALIO_35` `p.151` / `p.4 Debt Burden` / `p.4 Indebtedness` `rho` (because `FS.AST.PRVT.GD.ZS` covers domestic bank credit only, whereas `BIS.TC.P` includes non-bank/bond private debt) and `SGP` ranking.
     * *Variant B (Conditional Down-Weight Only If Needed):* Only if Variant A leaves `UNIVERSE` `indebtedness_gauge` `imp_mean > 0.30`, test mildly down-weighting `QEDS` (`128` countries) and `IMF.GGXWDN_NGDP` (`~90` countries) while keeping `QEDS` active (never deleted).
     * *Decision rule:* Adopt coverage swaps only if `UNIVERSE` `imp_mean` drops materially (target `< 0.25`) without materially degrading `2023` `p.151` (`0.610`) or `p.4 Debt Burden` (`0.686`) / `Indebtedness` (`0.705`). If `BIS.TC.G` and `BIS.TC.P` are no longer selected/needed, optionally prune `WS_TC` from `2k` (leaving `WS_CBPOL` in `2k`).

* **FR-3.4 — Narrow OECD Series A/B Pruning (`OECD.MIN_WAGE_RATIO`, `OECD.EFFECTIVE_RETIREMENT_AGE` in `5b`):**
  * Test dropping `OECD.MIN_WAGE_RATIO` (~35–40 countries, `productivity_gauge/culture/self_sufficiency`) and `OECD.EFFECTIVE_RETIREMENT_AGE` (~52 countries, `self_sufficiency` + `character_determination_civility`), individually and together.
  * *Decision rule:* Prune each series if removing it keeps `2023` `p.4/p.182 Self-Sufficiency` (`0.782 / 0.808`) and `p.4 Character/Civility` (`0.860`) within `delta >= -0.03` (eliminating KNN imputation across ~180–195 non-OECD countries). Remove `OECD.MIN_WAGE_RATIO` from `2t` and/or `OECD.EFFECTIVE_RETIREMENT_AGE` from `2y` if pruned.

* **FR-3.5 — `economic_output` Calibration Exception A/B Check (`6a`):**
  * Lock `cost_tilt:0.35` (`working_hard`), `cost_tilt:0.50` (`investing`), `ols_spline` (`corruption`/`bureaucracy`/`rule_of_law`), and `OWID.HAPPY` (`happiness_index`) unconditionally (per §2).
  * A/B test removing `_STEP3_SQRT_UNWINSORED_CODES = {"IMF.PPPGDP", "NY.GDP.MKTP.PP.KD"}` and `leaf_winsor=None` on `strength_determinants/economic_output` in favor of uniform `log1p` + `[1%, 99%]` winsorization.
  * *Decision rule:* Retain `sqrt` + `leaf_winsor=None` if uniform `log1p` degrades `2023` `EcoT` (`0.911` `p.135`, `0.903` `p.4`) or `empT` (`0.816`) by compressing `USA`/`CHN` scale spread relative to smaller high-PPP-per-capita economies; otherwise adopt uniform `log1p` + `[1%, 99%]` winsorization.

---

### FR-4: Architectural Refactoring (`5a`–`6b`) & Edge-Case Safeguards

* **FR-4.1 — Break `5a <-> 5b` Circularity While Preserving `OWID.HAPPY` `2027+` Fallback:**
  * Restructure `5a`/`5b` execution order cleanly:
    1. Define the declarative tree (`RAY_DALIO_GAUGE_TREES`) **above** `S-2` screening (`5a`), removing all `s2_pass_fn` conditionals from `build_gauge_trees` (hardcode `DERIVED.MIL_PERSONNEL_ACTIVE` and `DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE` directly in `mil_comps`; let `S-3` handle dynamic activation/renormalization for `WIPO.GII_SCORE`, `WIPO.NEW_MAJOR_WEBSITES`, `LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`, etc.).
    2. Derive `CANDIDATE_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES` directly from the tree (deleting the hardcoded `CORE_AND_PROBE_CANDIDATES` set). Because `RAY_DALIO_GAUGE_TREES["happiness_index"]` includes `OWID.HAPPY` (`(0.45, 0.45, 0.10)`), `OWID.HAPPY` is automatically included in `CANDIDATE_CODES` for `S-2`.
    3. Run `S-2` screening to compute `_S2_PASS_SET`.
    4. **Post-`S-2` `happiness_index` Weight Gate:** Immediately after `S-2`, check `if "OWID.HAPPY" not in _S2_PASS_SET:`: drop `share_reported_happy` from `RAY_DALIO_GAUGE_TREES["happiness_index"]["components"]` and normalize `life_satisfaction` and `suicide_rate` to exact `(0.90, 0.10)` weights (instead of letting `S-3` renormalize `(0.45, 0.10)` to `(81.8%, 18.2%)` in `2027+` when `OWID.HAPPY`'s `2022` actuals age past `STALE_BEFORE`).
    5. Construct `df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)]` before `6a`.

* **FR-4.2 — Stabilize `S-2` Dynamic Fences Against Lower-Tail Trimming (`5a`):**
  * Deleting ~30 unassigned `IC.BRE.*` (`52.73%`) and dead probe series from `CANDIDATE_CODES` trims the lower tail of `df_screen`, which compresses `IQR` and can shift `fence_cov = median - 3 * IQR` and `fence_rec = median - 3 * IQR` upward, risking false rejection of borderline active tree series.
  * Assert exact `_S2_PASS_SET` parity on all surviving `KEEP_CODES` against the Phase 1A baseline.
  * **Guard rule:** Stabilize `fence_cov` and `fence_rec` against lower-tail trimming (e.g., if `fence_cov` / `fence_rec` rises above pre-trimming thresholds and rejects a previously passing active series, cap the fence at a documented ceiling or widen the `IQR` multiplier / floor guard—while keeping `latest_actual_year >= STALE_BEFORE` and `rankable_recent` intact—so `_S2_PASS_SET` parity holds on all active tree series). Document the exact guard in `DESIGN_DECISIONS` and Manual §5.2.

* **FR-4.3 — Collapse `REMEDIATION_FLAGS` Into Single Declarative Tree + `DESIGN_DECISIONS` Registry (`5b`, `6a`, `7b`):**
  * *In Phase 1B:* Remove the already-settled unused `else:` branches in `5b` (`culture_institutional=False`, `debt_pruning=False`, `rae_redesign=False`, `wvg_pruning=False`, `happiness_owid=False`, `investing_cost_tilt=False`) so dead indicators (`GC.XPN.INTP.*`, `IC.BRE.*`, `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH`, etc.) are completely gone from `5b` before `df_master` construction. Keep only clean parameters needed for Phase 2 A/B toggles.
  * *In Phase 3 (after Phase 2 settles):* Delete `REMEDIATION_FLAGS` and all remaining toggle branches in `build_gauge_trees`, `make_resid_mode_fn`, and `APPENDIX_WEIGHTS`.
  * Store a compact, structured **`DESIGN_DECISIONS` / `REJECTED_EXPERIMENTS` registry** (e.g., right above `build_gauge_trees` or in `7a`) documenting every locked choice and every rejected alternative—including §2's tested `2023` `rho`/`pearson_z` failures and the Phase 2 A/B results—to prevent future accidental rollbacks.

* **FR-4.4 — Unify Step 5 Weighted-Z Aggregation Across `6a` and `6b`:**
  * Extract a single reusable helper (e.g., `_aggregate_weighted_z(...)`) encapsulating:
    1. Weighted `score_z` summation (`num_z / den_z`) over active eligible inputs (`score_z.notna()`).
    2. Per-year re-standardization ONLY when `>= 2` active inputs contribute in year $y$ (`active_cnt >= 2`), using `[1%, 99%]` winsorized $(\mu_t, \sigma_t)$ (`ddof=0`) and `[-4.5, +4.5]` tail clipping—preserving `leaf_winsor=None` on `strength_determinants/economic_output` if retained by FR-3.5 (and skipping pass-through / `@reference` nodes).
    3. Derived `0–100` `score` via `_rank_from_z_panel` (`min_cross_section=30`).
    4. Eligible-weight provenance (`weight_present`, `imputed_share`) relative to active eligible weights (`den_elig` at leaves; `den_z` at composite nodes, `quality_only_scores`, and `empire_quality_scores`).
  * Use this helper across `6a` (leaves & composite nodes) and `6b` (`quality_only_scores`, `empire_quality_scores`), removing duplicate `groupby` + `pivot` + `merge` roundtrips while preserving exact numerical equivalence (`max_abs_diff < 1e-12`) with Phase 1A.

---

### FR-5: `qa / audit` (`7a`, `7b`) & Methodology Manual Synchronization

* **FR-5.1 — Update `7a` Audit Ledger (`PRUNED_GAP_PROVENANCE` & `APPENDIX_SOURCES`):**
  * Keep `APPENDIX_SOURCES` and `build_ledger()` intact, ensuring zero `NO_CONSUMER` items:
    * Update `PRUNED_GAP_PROVENANCE` for all finalized Phase 1B / Phase 2 exclusions (e.g., `"OECD_SAV"` `("dropped", "LOW_AGREEMENT")`, `"WAGE"` / `"UIS.CR3"` notes as applicable, `"WVS"` if `savoring` is removed in FR-3.1, `"RETIRE"` / `"ILO_MINW"` if pruned in FR-3.4, and any `WIPO` / `51` / `"W13"` status accuracy).
    * Ensure `df_ledger` accurately classifies every Appendix ID with zero `NO_CONSUMER` errors.

* **FR-5.2 — Update `7b` Weight Locks, Assertions & Validation Table:**
  * Simplify `APPENDIX_WEIGHTS` (no `REMEDIATION_FLAGS` conditionals) to lock the winning Phase 2 weights (`culture` 5 vs. 6 pillars, `bureaucracy`/`rule_of_law`, `indebtedness_gauge/monetary_policy`, `RAE`, `happiness_index`).
  * Update `_build_val_table(...)` (e.g., removing `p.4/p.178 Culture: Savoring` rows if `savoring` is deleted in FR-3.1, and updating diagnostic `note` strings to reflect winning calibration modes/weights).
  * Add assertions in `7b` verifying §2 and FR-4.1/4.2 design locks:
    * `indebtedness_gauge/monetary_policy` contains no CPI series alongside real policy rate;
    * `DERIVED.QEDS_EXT_DEBT_PCT_GDP` is active in `indebtedness_gauge/debt_levels_and_flow`;
    * Unit test on the post-`S-2` `happiness_index` weight gate confirming that when `"OWID.HAPPY"` is excluded from `_S2_PASS_SET`, weights become `{"life_satisfaction": 0.90, "suicide_rate": 0.10}` (sum `= 1.0`).

* **FR-5.3 — Synchronize Methodology Manual:**
  * Update the Methodology Manual so there is zero drift between documentation and the winning production notebook, explicitly reconciling:
    1. **§3.3 `productivity_gauge/culture`:** Final pillar count (5 vs. 6 per FR-3.1), `WJP` + `TI.CPI` (+ `WIPO.IN.1.3.1` or WGI per FR-3.1) institutional sources (removing stale B-READY / V-Dem claims on `corruption`/`bureaucracy`/`rule_of_law`), `WIPO.NEW_MAJOR_WEBSITES` (`2022+`), and `OECD.MIN_WAGE_RATIO` status (FR-3.4).
    2. **§3.3 `indebtedness_gauge`:** Actual `debt_levels_and_flow` series (`gov_debt_gdp`, `private_debt_gdp`, `QEDS` external debt, `IMF.GGXWDN_NGDP` net debt, `budget_balance`, `current_account`, removing stale references to `debt-growth-minus-income-growth` and `interest service`), winning debt source priority (FR-3.3), and winning `monetary_policy` design (`Sweep A` `(1.0, 0.0)` rate-only vs. `(0.50, 0.50)` with `NY.GDP.MKTP.KD.ZG`), noting why `-CPI` is excluded alongside `real_policy_rate`.
    3. **§3.2–§3.4 Other Gauges:** `military` (`DERIVED.MIL_PERSONNEL_ACTIVE`), `education` (`UIS.CR3` removed), `RAE` (actual components + FR-3.2 outcome), `character_determination_civility` (`OECD.EFFECTIVE_RETIREMENT_AGE` outcome per FR-3.4), and `happiness_index` (`WHR.LIFE_LADDER` + `OWID.HAPPY` + `WHO.SUICIDE_RATE` with explicit `(0.90, 0.10)` post-`S-2` fallback).
    4. **§5.1, §5.2 & §6 Pipeline & Calibration:** Aligned Step 1 carry-forward (`max(3, CURRENT_YEAR - STALE_BEFORE)` = 4 years), stabilized `S-2` fence guard (`FR-4.2`), `ols_spline` (`corruption`/`bureaucracy`/`rule_of_law`), `cost_tilt:0.35`/`0.50` (`working_hard`/`investing`), and `economic_output` (`sqrt` + `leaf_winsor=None` if retained by FR-3.5).

---

## 4. Phased Implementation Sequence & Acceptance Criteria

### Execution Sequence
1. **Baseline Freeze:** Run the unmodified notebook and save frozen snapshots of `df_val` (`2023`), `2025 -> 2026` continuity, `DALIO_35` (`2026`), provenance summary (`2026`), and `_S2_PASS_SET`.
2. **Phase 1A (True Zero-Score-Impact Cleanup):** Implement FR-1.3 (`COFER_ISSUERS`), FR-2.3 (delete `PROBE_NOTES`/`FETCH_LOG`/`record_probe`, delete dead `ols_quad`/`ols_target*`), and FR-4.4 (shared Step 5 helper). Verify exact numerical parity (`max_abs_diff < 1e-12`) against the frozen baseline.
3. **Phase 1B (Continuity, KNN Isolation & Confirmed Dead-Code Cuts):** Implement FR-1.1 (`df_master` into `run_gauge_engine`), FR-1.2 (`ffill` limit = `max(3, CURRENT_YEAR - STALE_BEFORE)`), FR-2.1 & FR-2.2 (delete `2ac`, `2o`, `2aa`, `WB-HCI`, dead `WDI_CODES`/deriveds/fallbacks), FR-4.3 Phase 1B dead-branch cleanup, and FR-4.1/FR-4.2 (`5b` above `5a`, post-`S-2` `OWID.HAPPY` gate, `_S2_PASS_SET` parity + stabilized fence guard). Verify `_S2_PASS_SET` parity on all active series, zero `2025 -> 2026` transitions, and inspect any minor KNN delta vs. Phase 1A.
4. **Phase 2 (Controlled A/B Remediations):** Run and evaluate FR-3.1 through FR-3.5 individually against Phase 1B on all four benchmark surfaces, then verify the combined winning configuration.
5. **Phase 3 (Consolidation & Documentation Sync):** Implement FR-4.3 final collapse (`REMEDIATION_FLAGS` -> single declarative tree + `DESIGN_DECISIONS`), FR-5.1 (`7a` ledger), FR-5.2 (`7b` locks/assertions/`_build_val_table`), and FR-5.3 (Methodology Manual sync). Execute a clean end-to-end run from cell `0` through `7b`.

### Acceptance Criteria
1. **Structural & QA Invariants (`7b`):** `QA_FAILURES == []` (zero `dead` or `dropped` `S-3` components, exact `rank_support` alignment, single-spine `spearmanr(score, score_z) == 1.0`, zero `NaN` persisted rows, `BLOC_CODES` isolation, `LANDLOCKED` & `BGR=2026` checks pass, zero `NO_CONSUMER` items in `df_ledger`).
2. **Fence & Fallback Safety (`5a`, `5b`, `7b`):** `_S2_PASS_SET` preserves all active Phase 1A tree series (`FR-4.2`); `happiness_index` unit test verifies exact `(0.90, 0.10)` weighting when `OWID.HAPPY` is excluded from `_S2_PASS_SET`.
3. **Operational Continuity (`7b`):** Zero `2025 -> 2026` `S-3` component state/code transitions (`happiness_index` `rho_25_26_universe >= 0.90`, up from `0.590`).
4. **Benchmark Alignment & Global Provenance (`7b`, `6b`):**
   * Winning Phase 2 configuration holds or improves `2023` `df_val` alignment without violating any §2 guardrail.
   * `2026` `TUR`/`ARG` distortion on `indebtedness_gauge` is resolved if `Sweep A` wins, and `UNIVERSE` `imp_mean` on `indebtedness_gauge` improves (target `< 0.25`) if broad debt coverage swaps pass `DALIO_35` validation.
5. **Code & Manual Synchronization:** `2ac`, `2o`, `2aa`, `WB-HCI`, `REMEDIATION_FLAGS`, `CORE_AND_PROBE_CANDIDATES`, `PROBE_NOTES`, and dead `ols_quad`/`ols_target*` branches are removed; `DESIGN_DECISIONS` documents all locked and rejected paths; and the Methodology Manual matches the production code 100%.