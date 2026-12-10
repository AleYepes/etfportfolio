# Remediation & Alignment of the Great Powers Gauge Pipeline

- **Target Artifact:** `test_dalio_gauges.md` (Cells `0`–`7b`, plus two temporary diagnostic cells under `## Step 2 testing` at the bottom of the notebook)
- **Reference Baseline:** *The Great Powers Index: 2024* (Ray Dalio) — all required reference vectors, weights, and methodological rules not already present in `7b` are **embedded directly in Section 4** so no external access to the original report is required.
- **Universe & Vintage Scope:** `250` sovereign ISO3 economies (`UNIVERSE`, `2000..2026`, `STALE_BEFORE = 2022`), with `HIST_ASOF_YEAR = 2023` for report-vintage validation and `TARGET_END_YEAR = 2026` for live scoring.
- **Current Pipeline State (Post-Partial Step 2):** `219` active series in `df_master` (`763,666` rows), `275` series in `df_full` (`845,991` rows), `204 / 258` S-2 passing, `3,487` live / `185` inactive per-year S-3 entries (`0` dead, `0` dropped), and **`0` `V-1` QA failures** (`QA_FAILURES == []`).
- **Scope Caveat:** The notebook models `250` countries (`~3` years past the report's vintage) using transparent, reproducible public data rather than Bridgewater's proprietary datasets (`p. 157`). The 2024 report serves as a directional grading benchmark, **not** a target for 24-country curve-fitting. Every change must make economic sense across all `250` economies.

---

## 1. Current Pipeline Status: Completed Work vs. Open Issues

### Already Completed & Verified (Do NOT Redo)
1. **Benchmark Registry Fixes (`7b`, prior Step 1 / Phase 1A):**
   - `APPENDIX_REFERENCE` already splits `Culture` into `*_sim_inc` (`35` countries, *Similar Income*) and `*_world` (*Relative to World*).
   - `p.135 Competitiveness Total (CmpT)` tests the 3-pillar `Comp + Culture + Invest` composite (`0.732` in `2023`).
   - `p.6 Per Capita Competitiveness (%)` already includes both `competitiveness` and `[vs Productivity]` diagnostic rows; `_eval_row()` already reports `mae_z_24`.
2. **Spec 1C — `IMF.PPPGDP` / `NY.GDP.MKTP.PP.KD` Step-3 Exemption (`6a`):**
   - `_STEP3_SQRT_UNWINSORED_CODES = {"IMF.PPPGDP", "NY.GDP.MKTP.PP.KD"}` applies `raw_row ** 0.5` with `winsor_bounds = None` in Step 3 while retaining `log1p` in Step 2b KNN.
   - Result: `p.135 EcoT` jumped `0.535 -> 0.911` (`p.4 Eco (Z)` = `0.903`, `pearson_z = 0.899`, `2026 = 0.906`; `EcoQ = 0.990`).
3. **Spec 1D — `Military` Explicit Weights & `BIS/GDP` Financial Intensity (`3b`, `5a`, `5b`):**
   - `kinded()` in `5b` preserves explicit `size` weights (`0.60` `mil_spend_usd`, `0.15` `nuclear_stockpile`, `0.25` `mil_spend_pc`, `size_share = 0.75`, `quality_weight = 1.0`). Result: `p.135 MilT` improved `0.674 -> 0.735` (`MilQ = 0.939`).
   - `build_derived()` (`3b`) emits `DERIVED.BIS_CLAIMS_PCT_GDP` (`62.41%` median), `DERIVED.BIS_DEBT_SEC_PCT_GDP` (`13.48%`), and `DERIVED.BIS_FX_TURNOVER_PCT_GDP` (`3.12%`), all registered in `5a`/`5b` (`5` size + `5` intensity components in `financial_center`). Result: `p.135 FinQ` jumped `0.478 -> 0.812` (`2026 = 0.815`).
   - Headline rollups improved (`empQ`: `0.946 -> 0.952`; `empT`: `0.812 -> 0.819`; `p.2 Avg 4-Pillar`: `0.828 -> 0.871`).

### Open Problems & Regressions (Current `df_val` State)

| Gauge / Benchmark | Pre-Step-2 (`2023`) | Current (`2023`) | Current (`2026`) | Status / Root Cause |
| :--- | :---: | :---: | :---: | :--- |
| **`p.4 Debt Burden (Z)`** | `0.731` | `0.719` | `0.622` | Near-neutral after `QEDS` removal. |
| **`p.4 Indebtedness (Z)`** | `0.576` | **`0.254`** (`r=0.266`) | **`-0.151`** | **REGRESSION (Spec 1B):** `nominal_policy_rate (-1)` at `50/50` + `QEDS` removal. |
| **`p.151 Indebtedness impact`** | `0.539` | **`0.392`** | **`0.175`** | **REGRESSION (Spec 1B):** pulled down by `nominal_policy_rate (-1)` and `QEDS` removal. |
| **`p.149 GPW` / `p.146 FG`** | `0.636` / `0.736` | **`0.514` / `0.541`** | `0.384` / `0.406` | Pulled down by `Indebtedness` regression (`35%` weight in `GPW`). |
| **`p.170 Culture` / `p.4 Culture`** | `0.491` / `0.458` | `0.489` / `0.458` | `0.509` / `0.505` | `IC.BRE.*` blocked by S-2; 250-country linear OLS flattening; missing `Savoring`. |
| **`p.172–176` `Corr`/`Bur`/`RoL` (`Sim. Inc.`)** | — | `0.288`/`0.310`/`0.082` | `0.295`/`0.313`/`0.132` | Raw series match `World` (`0.880` Corr, `0.638` RoL), but linear 250-country OLS flattens income slope. |
| **`p.4 Working Hard` / `p.4 Investing`** | `0.649` / `0.335` | `0.661` / `0.319` | `0.573` / `0.328` | Pure linear OLS strips EM cost arbitrage (`pp. 165–166`); `income_volatility` has inverted `-1` sign (`p. 158`). |
| **`p.2` / `p.4 Happiness`** | `0.645` / `0.642` | `0.645` / `0.642` | `0.625` / `0.621` | Only `1` live series (`WHR.LIFE_LADDER`); `SH.STA.SUIC.P5` discontinued (`2021`); WHR affect/support missing. |
| **`p.4 Resource Alloc. Eff.`** | `0.475` | `0.502` | `0.514` | `50%` weight is OECD-only (`OECD.UNEMP_LONGTERM_SHARE`, `OECD.EPL`), forcing KNN imputation on non-OECD EMs. |
| **`p.4 Internal Conflict`** (`n=9`) | `0.368` | `0.368` | `0.025` | `40%` weight on sparse `ILO.STRIKES_*` (`DALIO_35` `imp_p90 = 0.400`); missing WGI `PV.EST`. |
| **`p.135 MilT` / `p.4 Military`** | `0.674` / `0.671` | `0.735` / `0.735` | `0.708` / `0.708` | Phase 1 weights applied; `MS.MIL.TOTL.P1` discontinued (`2020`), needs active personnel replacement. |

*(All other core benchmarks remain strong in `2023`/`2026`: `Health = 0.976`, `InnT = 0.965`, `TrdT = 0.951`, `EduT = 0.870`, `ResT = 0.835`, `WYPvG = 0.868`, `Governance/RoL = 0.852`, `Geology = 0.855`, `Char/Civility = 0.858`, `Acts of Nature = 0.740`.)*

---

## 2. Diagnostic Analysis of Step 2 (`Indebtedness` / Spec 1B)

Two diagnostic cells appended under `## Step 2 testing` (`_eval_indebt_ablation()` and `_indebt_component_diag(2023)`) explain why Spec 1B failed and correct a misconception in the original remediation plan.

### Observed Diagnostic Data

**1. `_eval_indebt_ablation()` (run with `QEDS` already removed from `RAY_DALIO_GAUGE_TREES`):**
- `50/50 nom(-1) [current]`: `p4_indebt_23 = 0.254` (`rz = 0.266`), `p151_23 = 0.392`, `gpw_23 = 0.514`, `fg_23 = 0.541`, `p4_indebt_26 = -0.151`
- `50/50 real(-1) [1B.2a]`: `p4_indebt_23 = 0.015` (`rz = 0.016`), `p151_23 = 0.318`, `gpw_23 = 0.566`, `fg_23 = 0.616`, `p4_indebt_26 = -0.209`
- `50/50 real(+1)`: `p4_indebt_23 = 0.530` (`rz = 0.566`), `p151_23 = 0.345`, `gpw_23 = 0.573`, `fg_23 = 0.668`, `p4_indebt_26 = 0.521`
- `75/25 real(+1) [no-QEDS]`: `p4_indebt_23 = 0.508` (`rz = 0.570`), `p151_23 = 0.457`, `gpw_23 = 0.597`, `fg_23 = 0.687`, `p4_indebt_26 = 0.376`
- `50/50 inflation(-1) only`: `p4_indebt_23 = 0.491` (`rz = 0.483`), `p151_23 = 0.502`, `gpw_23 = 0.602`, `fg_23 = 0.655`, `p4_indebt_26 = 0.264`
- `75/25 inflation(-1) only`: `p4_indebt_23 = 0.526` (`rz = 0.503`), `p151_23 = 0.516`, `gpw_23 = 0.615`, `fg_23 = 0.683`, `p4_indebt_26 = 0.254`
- *(Compare Pre-Step-2 Baseline `75/25 real(+1) + QEDS`: `p4_indebt_23 = 0.576`, `p151_23 = 0.539`, `gpw_23 = 0.636`, `fg_23 = 0.736`, `p4_indebt_26 = 0.487`.)*

**2. `_indebt_component_diag(2023)` (Spearman `rho` of individual components/candidates):**
- `cand:qeds_ext_debt (-1)`: `p4_debt_burden = 0.368`, **`p4_indebt = 0.685`**, **`p151 = 0.549`**
- `cand:real_policy_rate (+1)`: `0.338`, **`0.644`**, `0.203`
- `comp:private_debt_gdp (-1)`: `0.258`, **`0.538`**, `0.178`
- `comp:gov_debt_gdp (-1)`: **`0.624`**, **`0.499`**, **`0.478`**
- `cand:cbpol_rate (+1)`: `0.157`, `0.464`, `0.107`
- `comp:debt_growth_minus_income (-1)`: `-0.043`, `0.371`, `0.250`
- `comp:debt_rel_assets (-1)`: **`0.679`**, `0.282`, `0.342`
- `comp:inflation (-1)`: `0.160`, `0.100`, `0.119`
- `comp:budget_balance (+1)`: `0.411`, `-0.073`, `0.126`
- `comp:current_account (+1)`: `0.374`, `-0.081`, `0.204`
- `comp:debt_service (-1)`: `0.179`, `-0.283`, `0.086`
- `comp:nominal_policy_rate (-1)`: `-0.089`, **`-0.470`**, `-0.117`

### Synthesized Conclusions (Correcting Both the Prior Plan & Prior Session)

1. **Both `nominal_policy_rate (-1)` and `real_policy_rate (-1)` invert Dalio's `Indebtedness` ranking:**
   - The original plan misread `p. 140` (*"easier monetary policies grow faster"*) as "lower nominal/real policy rate = better."
   - Empirically, `nominal_policy_rate (-1)` (`-0.470` alone) rewards low-rate/ZLB developed economies (`JPN`, `CHE`, `EUR`) and penalizes positive-rate EMs (`IDN`, `IND`, `SAU`, `MEX`, `BRA`, `RUS`)—crushing `BRA (0)`, `USA (5)`, `ZAF (8)`, and `IND (9)` in the `2026` `6b` table and flipping to `-0.151` on `p.4`. `real_policy_rate (-1)` (`0.015` in `2023`, `-0.209` in `2026`) rewards negative-real-rate inflation crises (`ARG`, `TUR`).
   - By contrast, **`DERIVED.REAL_POLICY_RATE (+1)`** correlates **`+0.644`** with `p4_indebt(23)` (`+0.338` on `p4_debt_burden`, `+0.203` on `p151_debt_ea`), because positive real policy rates reflect unused rate-cut headroom (`MP1` above `0%`) combined with contained inflation.

2. **Removing `QEDS` (`DERIVED.QEDS_EXT_DEBT_PCT_GDP`) was a mistake (missed by the prior session):**
   - `cand:qeds_ext_debt (-1)` is the **#1 single predictor** for both `p4_indebt` (`0.685`) and `p151` (`0.549`), and removing it dropped `75/25 real(+1)` across every metric (`0.576 -> 0.508` on `p.4`, `0.539 -> 0.457` on `p.151`, `0.487 -> 0.376` in `2026`).
   - `_eval_indebt_ablation()` missed this because it cloned `RAY_DALIO_GAUGE_TREES` *after* `QEDS` had already been removed.
   - Conceptually, `QEDS` matches `p. 133`, where Dalio explicitly states the index **excludes reserve-currency funding status** so that external/total leverage of reserve issuers (`USA`, `GBR`, `DEU`, `JPN`, `CHE`) is not masked. Note that `DERIVED.QEDS_EXT_DEBT_PCT_GDP` is **already built in `3b`**, registered in `CORE_AND_PROBE_CANDIDATES` (`5a`), and passes S-2.

3. **Why `Monetary Policy` at `50%` weight & `inflation` dilution hurt `p.151`:**
   - Dalio explicitly states (`p. 157`) that his indebtedness inputs are **proprietary**, and in his `p. 143` table, `Monetary Policy` has only **`15%` growth correlation** (vs. `32%` for `Debt Levels and Flow`), driven largely by proprietary MP1/MP2 (QE/monetization) dynamics.
   - In public data, pairing `inflation (-1)` (`0.100` on `p4_indebt`) with `real_policy_rate (+1)` (`0.644`) double-counts `-CPI` (`rate - 2·CPI`) and halves `real_policy_rate`'s weight. Meanwhile, giving `monetary_policy` `50%` weight without an MP2 variable can dilute `debt_levels_and_flow` on `p.151`. Both `50/50` and `75/25` **with `QEDS` restored** and `DERIVED.REAL_POLICY_RATE (+1)` (with vs. without `inflation (-1)`) must be ablated cleanly before locking Step 2.

4. **Structural split inside `debt_levels_and_flow`:**
   - `p4_debt_burden` (`0.719`) rewards `debt_rel_assets`, `gov_debt_gdp`, `budget_balance`, and `current_account`, whereas `p4_indebt` is driven by `qeds_ext_debt`, `real_policy_rate (+1)`, `private_debt_gdp`, `gov_debt_gdp`, and `debt_growth_minus_income` (while `debt_service (-1)`, `budget_balance`, and `current_account` slightly penalize high-rate/CA-deficit EMs). Keep `budget_balance`, `current_account`, and `debt_service` for conceptual balance and `p4_debt_burden >= 0.72`, and use a realistic public-data target for `Indebtedness` (`>= 0.55–0.65`) rather than overfitting.

---

## 3. Scope, Design Principles & Explicit Non-Goals

### Design Principles & Pipeline Guardrails
- **Preserve the `V-1` Spine & Invariants:** Maintain the single `score_z` spine (`0..100` rank derived monotonically from `score_z`), `250` sovereign `UNIVERSE`, `BLOC_CODES` isolation post-expansion, `min_non_synth_obs >= 5` KNN gating, and zero-NaN parquet contracts (`QA_FAILURES == []`).
- **Keep `5a`, `5b`, and `7a`/`7b` Synchronized:**
  - Any newly added or derived indicator code **must** be added to `CORE_AND_PROBE_CANDIDATES` (`5a`), or it will be filtered out before S-2 and trigger a `dead` (`NO_ROWS`) `V-1` failure.
  - Any new `5b` component must carry valid `basis` (`"appendix"`, `"appendix_concept"`, or `"appendix_source"`), integer `page`, and `cites` registered in `APPENDIX_SOURCES` (`7a`). Never leave a component whose alternatives all fail S-2 active in `5b` (`state == "dropped"` fails `V-1`; use `if _s2_pass(...)` only when optional).
  - Keep `APPENDIX_WEIGHTS` in `7b` synced whenever component names/weights in locked paths (`indebtedness_gauge`, `indebtedness_gauge/monetary_policy`, `productivity_gauge/culture*`, etc.) change.
- **Keep `kinded()` Contracts Intact:** Never remove `"size_share"` from kinded leaves (`6b` uses it for `empire_quality`), and ensure `quality_weight` sums to `1.0` across `intensity` components (`7a` checks `_qw_bad`).
- **Separate `HIST_ASOF_YEAR = 2023` from `TARGET_END_YEAR = 2026`:** Validate structural alignment on `2023` (report vintage); inspect `2026` only for stability, provenance coverage (`DALIO_35` `wp_mean`), and absence of rank inversions or S-2/S-3 regressions.
- **No Overfitting to 24/35 Countries:** Every rule change must generalize cleanly across all `250` sovereigns.

### Explicit Non-Goals (What NOT to Pursue)
1. **Do NOT hunt all `32` non-live/unmapped `df_ledger` items (`7a`):** `7` are intentional `OWNER_SKIP`, `7` are `DISCONTINUED` (Doing Business, NBER CHAT, CLIO Infra), `5` are `PROPRIETARY` (Bloomberg, WEF, VentureSource, Rating agencies, Thomson Reuters), and `3` are `HEAVY` (GDELT). Only **WHO suicide rate**, **WHR affect/support**, **WGI `PV.EST`**, **active military personnel**, and **ILOSTAT/WDI global unemployment** merit ingestion work.
2. **Do NOT probe replacements for all `29` S-2 flagged series (`df_health`):** Most are superseded legacy fallbacks (`BAR.SCHL.25UP -> HDR.MYS`, `LO.PISA.* -> DERIVED.PISA_MEAN`, `IS.SHP.GCNW.XQ -> UNCTAD.LSCI`, `IMF.MFS_IR_* -> BIS.CBPOL`).
3. **Do NOT remediate unused `df_agree_low` fallback pairs:** Only live `alt_1` winners matter (`IC.BRE.*` vs. WGI and `NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE`).
4. **Do NOT alter `log1p` on `InnT`, `TrdT`, `EduT`, or `FinT`:** Keep the Step-3 `sqrt` exemption strictly limited to `IMF.PPPGDP` and `NY.GDP.MKTP.PP.KD`.
5. **Do NOT alter `strength_determinants/competitiveness`:** Already `0.858` on `p.4` (`0.894` in `2026`) and `0.732` on `p.135 CmpT`. `p. 6` will improve naturally once `Working Hard`, `Investing`, and `Culture` are fixed.

---

## 4. Embedded Reference Ground Truth (From *The Great Powers Index: 2024*)

> *Note: Country codes are normalized to ISO3; `EUR` is excluded from sovereign ISO3 checks. Exact Part 1 `p. 4` Z-scores cover 23 sovereigns; `Similar Income` (`pp. 172–182`) and `pp. 165–166` extend to 35 sovereigns (with the 12 non-Part-1 magnitudes visually estimated, so evaluate 35-country benchmarks with `is_z_ref=False`).*

### 4.1 `Indebtedness` & `Productivity` Weights and Rules (`pp. 133, 140–143, 151, 157`)
- **Top-level Growth Formula (`p. 143`):**
  - `Growth Per Worker = 65.0% Productivity + 35.0% Indebtedness`
  - `Productivity = 70.0% What You Pay vs. What You Get + 30.0% Culture` (`45.5%` / `19.5%` of GPW)
  - `What You Pay vs. What You Get`: 4 equal pillars (`25%` each = `17.5%` of Productivity): `Education`, `Labor Productivity`, `Working Hard`, `Investing`.
  - `Culture`: **6 equal pillars** (`1/6` each = `5.0%` of Productivity): `Corruption`, `Bureaucracy`, `Rule of Law`, `Savoring Life vs Achieving`, `Innovation`, `Self Sufficiency`.
  - `Indebtedness`: `50%` `Debt Levels and Flow` + `50%` `Monetary Policy` (`17.5%` / `17.5%` of GPW; note `p. 143` empirical `Corr. to Growth` is `32%` for `Debt Levels and Flow`, `15%` for `Monetary Policy`, `34%` combined; `p. 157` states underlying statistics are proprietary).
- **`Indebtedness` Scope (`p. 133`):** *"a) debt levels relative to asset levels, b) external and internal surpluses and deficits, c) debt service costs relative to GDP, d) debt in own vs. foreign currency, e) held by citizens vs. foreigners, [f)] credit rating... We constructed this index to **not include the reserve currency status** of the currency so that we could separately see the debt burden from the ability to fund it because it has a reserve currency."*
- **`p. 4` `Indebtedness` (23 sovereigns, exact Z-scores):** `IDN 1.6, IND 1.0, SAU 0.8, RUS 0.5, ZAF 0.4, MEX 0.3, AUS 0.0, BRA -0.2, TUR -0.3, CHN -0.7, ESP -0.7, CAN -0.8, ITA -0.8, NLD -0.9, SGP -0.9, FRA -1.0, KOR -1.0, CHE -1.0, ARG -1.0, JPN -1.3, USA -1.3, DEU -1.7, GBR -1.9`.
- **`p. 4` `Debt Burden` (23 sovereigns, exact Z-scores):** `SAU 1.7, DEU 0.8, IDN 0.7, KOR 0.6, SGP 0.4, MEX 0.4, IND 0.3, CHE 0.2, TUR 0.2, ZAF 0.2, NLD 0.0, RUS 0.0, CHN -0.2, CAN -0.3, BRA -0.3, AUS -0.4, ITA -0.5, ARG -0.8, JPN -0.9, ESP -0.9, FRA -1.0, USA -1.9, GBR -1.9`.
- **`p. 151` `Indebtedness Impact on Future Growth` (35 sovereigns, `Error Adjusted`):** `ARE 5.2, IDN 4.4, POL 4.3, IND 3.8, CHN 3.1, RUS 2.7, PRT 2.6, AUS 2.5, CZE 2.1, THA 2.0, TUR 2.0, HUN 1.9, SAU 1.8, KOR 1.8, CHL 1.6, COL 1.5, BEL 1.5, NOR 1.4, MEX 1.4, ESP 1.3, NLD 1.3, SWE 1.3, SGP 1.2, BRA 1.1, ITA 1.1, ZAF 1.0, CAN 1.0, CHE 1.0, FRA 0.9, JPN 0.7, GRC 0.7, USA 0.4, DEU -0.3, GBR -0.4, ARG -0.6`.

### 4.2 `Working Hard` (`p. 165`) & `Investing` (`pp. 158, 166`)
- **`Working Hard` (`p. 165`, 35 sovereigns):** `IND 2.2, IDN 1.2, MEX 0.4, CHN 0.2, ARE 0.1, ARG 0.1, SAU 0.0, COL -0.1, THA -0.3, RUS -0.3, TUR -0.6, CHL -0.7, ZAF -0.7, POL -0.7, BRA -0.8, SGP -0.9, HUN -1.1, CZE -1.1, JPN -1.3, KOR -1.3, GBR -1.5, GRC -1.5, SWE -1.6, PRT -1.6, AUS -1.6, USA -1.6, CAN -1.6, BEL -1.9, FRA -1.9, ESP -1.9, ITA -2.0, NOR -2.0, CHE -2.0, NLD -2.0, DEU -2.2`.
  - Rule (`p. 165`): *"We expect a country with a hardworking society **that is low-cost** to be more competitive and grow faster than a country with a population that prefers leisure **and is expensive**."*
- **`Investing` (`p. 166`, 35 sovereigns):** `IND 3.6, IDN 2.6, CHN 1.6, ZAF 1.4, THA 1.3, BRA 1.0, TUR 0.9, COL 0.8, RUS 0.5, SAU 0.3, HUN 0.2, POL 0.2, CZE 0.1, CHL 0.1, JPN 0.0, MEX 0.0, PRT 0.0, ARG 0.0, KOR -0.1, ARE -0.1, SGP -0.2, GRC -0.2, ESP -0.4, ITA -0.5, AUS -0.5, FRA -0.5, SWE -0.5, USA -0.6, NLD -0.6, DEU -0.7, BEL -0.7, CHE -0.8, CAN -0.9, GBR -0.9, NOR -1.2`.
  - Rule (`p. 166`): *"investments that yield the most productivity gains occur in emerging countries... **the investments are not just inexpensive**... Investing is measured by looking at 1) the rate of total non-residential fixed investment in a given economy and 2) the **household savings rate**."*
  - **Component Correlations (`p. 158` table):**
    - `Investment Pct`: Corr **`+48%`**, Weight `3.1%`
    - `Savings Rate`: Corr **`+44%`**, Weight `3.1%`
    - `Income Volatility`: Corr **`+14%`** *(positive! currently `-1` in `5b`)*, Weight `2.6%`
    - `Inflation Volatility`: Corr **`-21%`**, Weight `2.6%`
    - `Productivity of Capital Investments`: Corr **`+21%`**, Weight `3.1%`
    - `Growth in Capital Stock`: Corr **`+35%`**, Weight `3.1%`

### 4.3 `Culture` (`pp. 171–182`) & Missing `Savoring Life vs Achieving` Vectors
*(Vectors for `Corruption`, `Bureaucracy`, `Rule of Law`, `Innovation`, and `Self-Sufficiency` are already embedded in `APPENDIX_REFERENCE` in `7b`. Below are the key methodological rules plus the missing `Savoring` vectors to add to `7b`.)*
- **Income Adjustment Rule (`p. 171`):** *"Notably, the relationship [for raw Corruption] is slightly negative without this adjustment."* All 6 Culture sub-pillars are scored **relative to countries with similar income**.
- **`Savoring Life vs Achieving` (`pp. 177–178` & `p. 4`):**
  - Structure (`p. 177`): `Observed Outcomes (50% = Average Hours Worked)` + `Expressed Values (50% = 7 WVS items)`.
  - **`p. 4` Exact Z-score Vector (23 sovereigns, none clipped, evaluate with `is_z_ref=True`):** `USA 0.6, CHN 0.7, DEU -1.2, JPN -0.5, KOR 0.3, IND 0.9, GBR -1.4, FRA -2.5, RUS -0.8, SGP 2.1, AUS -0.7, TUR -1.0, CAN -0.9, CHE -1.3, BRA -2.2, NLD -1.5, IDN 0.5, ITA -2.0, ESP -1.5, SAU 2.0, MEX 0.4, ZAF -1.5, ARG -1.7`.
  - **`p. 178` Similar Income (35 sovereigns; `ARE 4.5` clipped `>4.00`, evaluate with `is_z_ref=False`):** `ARE 4.5, SGP 2.1, SAU 2.0, IND 0.9, CHN 0.7, USA 0.6, IDN 0.5, MEX 0.4, KOR 0.3, JPN -0.5, POL -0.6, AUS -0.7, RUS -0.8, SWE -0.8, CAN -0.9, TUR -1.0, DEU -1.2, HUN -1.2, NOR -1.3, THA -1.3, CHE -1.3, CZE -1.3, GBR -1.4, COL -1.4, ESP -1.5, NLD -1.5, ZAF -1.5, CHL -1.6, ARG -1.7, ITA -2.0, PRT -2.1, BRA -2.2, FRA -2.5, BEL -2.6, GRC -2.7`.

### 4.4 Phase 3 Target Gauge Rules (`pp. 132–136`)
- **`Happiness Index` (`p. 136`):** `Share Reported Happy (22.5%)`, `Share Reported Daily Enjoyment (22.5%)`, `Reported Life Satisfaction 1-10 (22.5%)`, `Good Social Support Network (22.5%)`, `Suicide Rate per 100k (10.0%)`.
- **`Resource Allocation Efficiency` (`p. 133`):** Chronically high unemployment, debt growth vs. income growth, and labor market rigidity / ease of getting loans.
- **`Internal Conflict` (`p. 133` & `p. 4` fn. 1):** Actual conflict events (protests), political conflict (partisanship), and general discontent (`p. 4` benchmark currently covers only `9` sovereigns, making `rho` noisy).
- **`Military` (`p. 132`):** Absolute military spending, number of personnel, nuclear weapons, and external capability indices.

---

## 5. Detailed Remediation Specifications (From Step 2 Cleanup Onwards)

### Phase 1B-Fix (Immediate): Remediate the `Indebtedness` Regression (`Cells 5b`, `7b`)
- **Goal:** Reverse the Spec 1B regression (`0.254` in `2023`, `-0.151` in `2026`) without overfitting.
- **Note on Existing Code:** `DERIVED.QEDS_EXT_DEBT_PCT_GDP` and `DERIVED.REAL_POLICY_RATE` are already built in `3b`, listed in `CORE_AND_PROBE_CANDIDATES` (`5a`), and passing S-2, so this fix only edits `5b` and `APPENDIX_WEIGHTS` in `7b`.
- **Steps:**
  1. Using `_eval_indebt_ablation` in `## Step 2 testing`, run an ablation **with `DERIVED.QEDS_EXT_DEBT_PCT_GDP (-1)` restored** in `_debt_comps` comparing:
     - `(A)` `75/25` (`debt_levels_and_flow` / `monetary_policy`) + `QEDS` + `inflation (-1)` & `real_policy_rate (+1)` *(pre-Step-2 baseline: `0.576 / 0.539`)*
     - `(B)` `50/50` + `QEDS` + `inflation (-1)` & `real_policy_rate (+1)`
     - `(C)` `50/50` + `QEDS` + `real_policy_rate (+1)` alone *(avoids `-CPI` double-counting and stops diluting `real_policy_rate`'s `0.644` signal with `inflation`'s `0.100`)*
     - `(D)` `75/25` + `QEDS` + `real_policy_rate (+1)` alone
  2. *(Quick check)*: inspect `df_bis_fin` / `df_imf_fin` (`df_full`) solely to confirm whether any central-bank balance-sheet / monetary-base (`MP2`) series is already present; if not, keep out of Phase 1 scope.
  3. Select the cleanest non-regressing setup (evaluating `2023` `p.4 Debt Burden`, `p.4 Indebtedness`, `p.151`, `GPW`, `FG`, and `2026` Dalio-35 rankings in `6b` to verify EMs like `IND`/`IDN`/`BRA` are not artificially crushed by policy-rate levels).
  4. Update `5b` (`_debt_comps`, `_monetary_comps`, and `indebtedness_gauge` weights) and `APPENDIX_WEIGHTS["indebtedness_gauge*"]` in `7b` to match, re-run `5b`–`7b`, verify `QA_FAILURES == []`, and delete the two temporary `## Step 2 testing` cells.

### Phase 2A: `Culture` Residualization, `WB-BREADY` & `Savoring` (`Cells 5a`, `5b`, `6a`, `7b`)
- **Steps:**
  1. **Whitelist `BREADY_CANDIDATES` in `_S2_PASS_SET` (`5a`):** Allow `IC.BRE.*` (`100` countries, `52.73%` coverage, `2025`) to pass S-2 so `Culture: Bureaucracy` and `Culture: Rule of Law` use objective B-READY indicators in `2024..2026` (while `2000..2023` cleanly falls back to `RQ.EST` / `GE.EST` / `RL.EST`). Audit `DALIO_35` native coverage and `imputed_share` in `2026`.
  2. **Fix 250-Country Linear OLS Flattening (`6a`):** In `_resid_mode()` / `prepare_income_adjusted(..., mode="ols")`, test fitting the income curve across **`TARGET_SET`** (`109` investable economies, then applying the fitted curve to all `250` countries) and/or adding a **quadratic `ln(NGDPDPC)^2` / piecewise spline term** for `culture/*` perception indices (`Corruption`, `Bureaucracy`, `Rule of Law`). This prevents ~150 low-income nations on `TI.CPI` / `VDEM` / `WGI` from flattening the slope across middle-to-high-income economies.
  3. **Restore `savoring_life_vs_achieving` (`5b`, `7b`):**
     - Add `savoring_life_vs_achieving` under `productivity_gauge/culture` (`weight = 1/6` across all `6` Culture children) using `HOURS_WORKED_WEEKLY()`, `basis="appendix"`, `page=177`, `cites=[28]` (so `cites` matches `APPENDIX_SOURCES` in `7a`).
     - Add `"productivity_gauge/culture"` (`1/6` each across all 6 children) to `APPENDIX_WEIGHTS` in `7b`, and add `p4_savoring` (`is_z_ref=True`) and `p178_savoring_sim_inc` (`is_z_ref=False`) from Section 4.3 to `APPENDIX_REFERENCE` and `df_val` in `7b`.

### Phase 2B: `Working Hard` & `Investing` Cost-Arbitrage & Sign Fixes (`Cells 5b`, `6a`, `7b`)
- **Steps:**
  1. **Run a component-level diagnostic** correlating each sub-series of `working_hard` (`2` components) and `investing` (`6` components)—both unadjusted (`rmode="none"`) and OLS-adjusted (`rmode="ols"`)—against `p. 165` (`Working Hard`) and `p. 166` (`Investing`).
  2. **Preserve EM Cost-Arbitrage (`6a`):** In `_resid_mode()`, test replacing `rmode="ols"` on `working_hard` and `investing` with `rmode="none"` or a cost-tilted adjustment (`-ln(NGDPDPC)` blend) consistent with `pp. 165–166`. *(Note: keep `culture/savoring_life_vs_achieving` and `culture/self_sufficiency` income-adjusted under `culture/*`.)*
  3. **Fix `income_volatility` Sign & Audit `Investing` (`5b`):** Per `p. 158` (`Income Volatility = +14%` correlation to growth vs. `Inflation Volatility = -21%`), test flipping `DERIVED.GDP_GROWTH_VOL10` in `investing` from `direction=-1` to `+1` (or verify its empirical sign in the diagnostic). Also check `NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE` (only promote/blend `OECD.HH_SAVINGS_RATE` if `DALIO_35` `imputed_share` stays bounded, since OECD covers ~32 countries).
  4. **Regression Guardrail:** Adopt changes to `working_hard` / `investing` **only if** `what_you_pay_vs_what_you_get` remains `>= 0.85` on both `p. 4` and `p. 159`.

### Phase 3: Targeted Source Additions (4 High-ROI Items Only — `Cells 2*`, `5a`, `5b`, `7a`, `7b`)
For every new code: add ingestion in `2*`, register in `CORE_AND_PROBE_CANDIDATES` (`5a`) and `RAY_DALIO_GAUGE_TREES` (`5b`, removing any `_s2_pass(...)` gate only if guaranteed S-2 passing, and using valid `basis`/`page`/`cites` in `APPENDIX_SOURCES`), and refresh only touched caches (`REFRESH = {...}`, then reset to `set()`):

1. **`Happiness` (`2*`, `5a`, `5b`):** Ingest `WHO.SUICIDE_RATE` (`SDGSUICIDE` / `MH_12`) in `fetch_who` ahead of discontinued `SH.STA.SUIC.P5`, and fix `WHR.POSITIVE_AFFECT` / `WHR.SOCIAL_SUPPORT` parsing in `df_whr`, aligning weights to `p. 136` (`0.225` each for life satisfaction, daily enjoyment, social support + `0.10` suicide, renormalized).
2. **`Resource Allocation Efficiency` (`2*`, `5a`, `5b`, `7b`):** Probe `df_ilostat` (already ingested) or WDI youth unemployment (`SL.UEM.1524.ZS`) so non-OECD powers (`CHN`, `IND`, `IDN`, `SAU`, `SGP`, `RUS`, `BRA`) do not have `50%` of this gauge KNN-imputed. Add `"resource_allocation_efficiency"` to `_prov_nodes` in `7b` to track `DALIO_35` `wp_mean` and `imp_p90`.
3. **`Internal Conflict` (`2b`, `5a`, `5b`):** Add WGI Political Stability (`PV.EST`) to the existing WGI ingestion cell and include it in `internal_conflict` while capping/down-weighting sparse `ILO.STRIKES_*` from `40%` combined to `15–20%` combined.
4. **`Military` (`2*`, `5a`, `5b`):** Probe an active public source (e.g., OWID / SIPRI / CIA World Factbook) for `armed_forces_personnel` to restore `mil_personnel` (`size`) and `mil_personnel_pc` (`intensity`), replacing discontinued `MS.MIL.TOTL.P1` (`2020`) while keeping `nuclear_stockpile <= 0.15` via `kinded()` explicit weights.

---

## 6. Verification & Acceptance Criteria (`HIST_ASOF_YEAR = 2023`)

Every step must maintain **`QA_FAILURES == []`** (`0` V-1 failures, `spearmanr == 1.0`, zero-NaN parquets, `UNIVERSE = 250`, `EUR/BGR = 2026`, provenance in `[0, 1]`) and meet these targets:

| Check / Gauge | Current (`2023`) | Target (`2023`) | Notes |
| :--- | :---: | :---: | :--- |
| **`V-1` QA Invariants** | `0` failures | **`0` failures** | Must hold after every step. |
| **`p.135 EcoT` / `FinQ` / `CmpT`** | `0.911` / `0.812` / `0.732` | **Keep `>= 0.85` / `>= 0.75` / `>= 0.72`** | Already passed in Steps 1–2; do not regress. |
| **`p.4 Debt Burden` / `p.4 Indebtedness` / `p.151`** | `0.719` / `0.254` / `0.392` | **`>= 0.72` / `>= 0.55–0.65` / `>= 0.50+`** | Restore `QEDS` + `real_policy_rate (+1)`; realistic ceiling given proprietary `p. 157` inputs; verify sensible `2026` ranks. |
| **`p.170 Culture` & `p.172–178` (`Sim. Income`)** | `0.489` / `0.082–0.310` | **`>= 0.60–0.75`** | Preserve `Innovation >= 0.80`, `Self-Sufficiency >= 0.84`; restore `Savoring` (`>= 0.70`). |
| **`p.4 Investing` & `p.4 Working Hard`** | `0.319` / `0.661` | **`>= 0.65–0.70`** | Keep `WYPvG >= 0.85` on `p. 4` & `p. 159`. |
| **`p.2` / `p.4 Happiness`** | `0.645` / `0.642` | **`>= 0.72`** | Multi-component (`WHR` affect/support + `WHO` suicide). |
| **`p.135 MilT` & `p.4 Military`** | `0.735` / `0.735` | **`>= 0.78`** | Via active `armed_forces_personnel` in Phase 3. |
| **`p.4 Resource Alloc. Eff.` & `Internal Conflict`** | `0.502` / `0.368` | **`>= 0.65`** / improved (`n=9`) | Reduce `DALIO_35` `imp_p90 <= 0.15` on `resource_allocation_efficiency` and `internal_conflict`. |
| **Downstream Rollups (`Prod`, `GPW`, `FG`)** | `0.712` / `0.514` / `0.541` | **`>= 0.78` / `>= 0.70` / `>= 0.76`** | Restored once `Indebtedness`, `Culture`, and `Investing` are fixed. |
| **`DALIO_35` `wp_mean` (`2026`)** | `0.834–0.990` | **`>= 0.90`** across headline gauges | Check `PROVENANCE SUMMARY` including `resource_allocation_efficiency`. |

---

## 7. Revised Execution Checklist (Starting From Current Notebook State)

1. **Step 1 — Finalize Step 2 (`Indebtedness` / Phase 1B-Fix):**
   - Run the `QEDS`-restored ablation in `## Step 2 testing` (`75/25` vs `50/50`, `inflation (-1) + real_policy_rate (+1)` vs `real_policy_rate (+1)` alone), plus a quick check of `df_bis_fin`/`df_imf_fin` for any existing MP2 series.
   - Commit the winning non-regressing configuration in `5b` and `APPENDIX_WEIGHTS` in `7b`, re-run `5b`–`7b`, verify `QA_FAILURES == []` and `2026` Dalio-35 rankings (`6b`), and delete the two temporary `## Step 2 testing` cells.
2. **Step 2 — Execute Phase 2A–2B (`Culture`, `Working Hard`, `Investing`):**
   - Whitelist `BREADY_CANDIDATES` (`5a`), test `TARGET_SET`-anchored / quadratic `ln(NGDPDPC)^2` residualization for `culture/*` (`6a`), and restore `savoring_life_vs_achieving` (`1/6` weights in `5b`, `APPENDIX_WEIGHTS` + `p4_savoring` / `p178_savoring_sim_inc` in `7b`).
   - Run the `working_hard` / `investing` component diagnostic, test preserving EM cost-arbitrage (`pp. 165–166`) and flipping `DERIVED.GDP_GROWTH_VOL10` to `+1` (`p. 158`), check `NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE` coverage, and enforce `WYPvG >= 0.85`.
   - Re-run `5a`–`7b` and record `V-2` / provenance deltas.
3. **Step 3 — Execute Phase 3 (4 Targeted Ingestion Additions):**
   - Add `WHO.SUICIDE_RATE`, fix `WHR.POSITIVE_AFFECT` / `WHR.SOCIAL_SUPPORT`, add WGI `PV.EST` (capping `ILO.STRIKES_*`), add global unemployment coverage for `resource_allocation_efficiency`, and add active `armed_forces_personnel` for `military`.
   - Register every new code in `CORE_AND_PROBE_CANDIDATES` (`5a`) and `5b` with valid `basis`/`page`/`cites` in `APPENDIX_SOURCES` (`7a`); add `"resource_allocation_efficiency"` to `_prov_nodes` (`7b`); refresh only touched bronze caches (`REFRESH = {...}`, then reset to `set()`).
4. **Step 4 — Final End-to-End Sign-Off:**
   - Re-run the full notebook `0`–`7b` cleanly, verify `QA_FAILURES == []`, inspect `df_health`, `df_tree_spec`, `df_val`, and `PROVENANCE SUMMARY`, and confirm `DALIO_35` `wp_mean >= 0.90` across all headline gauges.