# Design & Implementation Spec (FDR): Great Powers Index Gauge Remediation

**Status:** Approved / Ready for Implementation  
**Scope:** Country & Empire Gauge Pipeline (`data/dalitest`, `UNIVERSE = 250` sovereign ISO3 economies, `2000..CURRENT_YEAR` where `CURRENT_YEAR = 2026`, `STALE_BEFORE = 2022`, `HIST_ASOF_YEAR = 2023`, `TARGET_SET = 109` ETF-observed countries)

---

## 1. Executive Summary & Settled Decisions

This document specifies the complete remediation plan for the underperforming country gauges in the Ray Dalio *Great Powers Index: 2024* emulation notebook.

While structural, health, economic output, military, trade, innovation, and cost-competitiveness gauges already correlate strongly (`Spearman rho = 0.74–0.99`) with the 2023 publication benchmarks (`APPENDIX_REFERENCE` in cell `7b`), weak or moderate alignment concentrates in six gauge clusters:

1. **Institutional Culture** (`Rule of Law = 0.114`, `Bureaucracy = 0.305`, `Corruption = 0.401`) and **`Culture: Savoring vs. Achieving`** (`0.233`), dragging downstream `Culture (0.638)`, `Productivity (0.757)`, `GPW (0.669)`, and `CmpT (0.664)`.
2. **Indebtedness Gauge** (`p.151_ea = 0.524`, `p.4 = 0.601`) and its sub-pillars (`monetary_policy`, `debt_levels_and_flow`).
3. **Investing** (`p.166 = 0.639`, `p.4 = 0.705`).
4. **Resource Allocation Efficiency (RAE)** (`p.4 = 0.581`).
5. **Wealth & Values Gap (WVG)** (`p.4 = 0.616`).
6. **Happiness Index** (`p.2 = 0.663`, `p.4 = 0.660`).

### Settled Design Principles
1. **Pragmatic Dalio Alignment:** Preserve Dalio’s economic intent and core pillar constructs, while deviating from exact appendix weights or replacing proprietary/discontinued, empirically inverted, or OECD-only proxies with higher-signal global public indicators and calibrated transforms where doing so improves `2023` benchmark alignment.
2. **New Bronze Public Ingestions:** Add **World Justice Project (WJP)**, **WIPO GII 2022–2025** sub-indicators (`tind.wipo.int`), and **OWID Share Happy**. All three pass `S-2` coverage/recency fences naturally without whitelisting.
3. **Standalone Proportion & Fallback Sweeps (`Sweep A`):** In a standalone experiment cell before locking defaults, test `Indebtedness` proportions (`75/25`, `50/50`, `25/75`), `monetary_policy` internal splits (including a `(1.0, 0.0)` rate-only anchor), `with_lend` vs. `no_lend` unified real policy rate variants, and `debt_levels_and_flow` stock-vs-flow weights. Enforce a **`p.149 GPW` + `p.146 Future Growth` non-regression gate** to prevent overfitting (`n = 23..35`) and trailing-growth leakage.
4. **Modular Ablation & Clean Rollback (`REMEDIATION_FLAGS` + `Ablation Cell B`):** Gate every cluster modification behind an independent switchboard (`REMEDIATION_FLAGS`). Evaluate each cluster individually and jointly at `HIST_ASOF_YEAR = 2023` against a true pre-ingest baseline (`df_full` excluding new codes). Any toggle that worsens its target `2023` `Spearman rho` (or degrades direct parent composites) is cleanly reverted to `False` without compromising winning changes.
5. **`2023`-Only Report Alignment + `2025 -> 2026` Operational Stability Diagnostic:** Restrict `df_val` report-benchmark comparisons in cell `7b` strictly to `HIST_ASOF_YEAR = 2023` (removing all `2026` report-comparison columns), while retaining `S-2`/`S-3` screening and `V-1` invariants across `[2000..2026]` and adding a lightweight `V-1` `2025 -> 2026` active-component-diff and rank-continuity check.

---

## 2. Pipeline Architecture & Non-Negotiable Constraints

The notebook mirrors a two-layer medallion architecture across numbered cells:
- **Bronze `ingest` (`0`, `1`, `2*`):** Raw ingestion only. Every fetch function must return `STD_COLS = ["country_code", "indicator_code", "year", "value", "source", "is_projection"]`, deduplicated on `(country_code, indicator_code, year)`, normalized via `tidy(..., universe=UNIVERSE)`, and persisted via `cached(...)` to `data/dalitest/raw/<source>/data.parquet`. **Never** filter ingest to `TARGET_SET` (`109` countries) and **never** compute `DERIVED.*` series inside `2*` cells.
- **Silver `prep` (`3a`–`3b`, `5a`–`5b`, `6a`–`6b`, `7a`–`7b`):** All derived series (`3b`), S-2 screening (`5a`), tree specs (`5b`), temporal filling / KNN / income calibration / single-Z-score spine scoring (`6a`–`6b`), and audit/QA validation (`7a`–`7b`).

### Operational Mechanics to Respect
1. **Candidate Registration (`5a`):** Every indicator referenced by `RAY_DALIO_GAUGE_TREES` must be listed in `CORE_AND_PROBE_CANDIDATES` (`5a`), or `df_cand` drops it before `S-2` and `S-3` logs `NO_ROWS`.
2. **S-2 Screening Fences (`5a`):** Indicators must pass ETF-observation-weighted coverage (`weighted_cov_% >= 69.17%`), weighted recency (`weighted_recent_% >= 19.55%`), `rankable_recent` (`>= 30` countries in `>= 1` year `>= STALE_BEFORE`), and `latest_actual_year >= STALE_BEFORE` (`2022`). Do **not** whitelist failing indicators.
3. **Bounded Temporal Fill (`6a`):** Step 1 performs interior linear interpolation + `ffill(limit=3)` **only** (no backward fill). Indicators affecting `2023` scores must have actual data in `<= 2023` (or within `2020–2023`).
4. **KNN Imputation (`6a`):** Step 2b runs `KNNImputer(n_neighbors=10)` per year on viable entities (`>= 5` non-synthetic base observations), after `_select_knn_columns()` constructs `knn_cols` from `all_non_proj_codes` in `df_full` and prunes near-duplicates (`|r| > 0.999`).
5. **In-Memory Ablation Support (`6a`):** `run_gauge_engine(df, trees, ..., write_outputs=False, resid_mode_fn=...)` runs cleanly in memory without overwriting `data/dalitest/out/*.parquet`.
6. **Verified Non-Issues (Do Not Alter):**
   - `p.6 Per Capita Competitiveness (%)` (`rho = 0.502`): In the report, this table measures a distinct construct from `p.4 Competitiveness (Z)` (`rho = 0.879`, `pearson_z = 0.946`) and `p.159` (`0.932`). Do not tune toward `p.6`.
   - `p.4 Internal Conflict (Z)` (`rho = 0.669`, `pearson_z = 0.740`, `n = 9`): Only 9 report sovereigns; already solid with GDELT/Cline excluded.

---

## 3. Baseline Benchmark Summary (`HIST_ASOF_YEAR = 2023`)

| Gauge / Sub-Gauge | `2023` Benchmark (`n`) | Baseline `rho` | Baseline `pearson_z` | Primary Root Cause |
| :--- | :--- | :---: | :---: | :--- |
| `Culture: Rule of Law` | `p.176 Sim. Inc.` (`35`) / `p.4` (`23`) | `0.114` / `0.225` | `0.144` | `VDEM.v2cltrnslw` (`-0.037`) measures political constraints vs. commercial predictability; `ols_target` linear under-fit. |
| `Culture: Savoring` | `p.178 Sim. Inc.` (`35`) / `p.4` (`23`) | `0.233` / `0.330` | `0.377` | `ILO.HOURS_WEEKLY_MALE` alone omits labor participation & achieving/entrepreneurial culture (`WVS` absent). |
| `Culture: Bureaucracy` | `p.174 Sim. Inc.` (`35`) / `p.4` (`23`) | `0.305` / `0.336` | `0.377` | `IC.BRE.*` fails S-2 (`52.73%`), falling back to coarse `RQ.EST`/`GE.EST` (`~0.30`) + linear `ols_target`. |
| `Culture: Corruption` | `p.172 Sim. Inc.` (`35`) / `p.4` (`23`) | `0.401` / `0.353` | `0.271` | `TI.CPI` (`0.621`) diluted `50%` by weak V-Dem proxies (`-0.015..0.323`) + linear `ols_target`. |
| `Indebtedness Gauge` | `p.151_ea` (`35`) / `p.4` (`23`) | `0.524` / `0.601` | `0.678` | Rate-only `monetary_policy` (`54.9%` UNIVERSE imputed, misses `ARE`/`SGP`); `debt_service` (`-0.251`) & `debt_growth` dilute stocks. |
| `Resource Alloc. Eff.` | `p.4 RAE (Z)` (`23`) | `0.581` | `0.591` | `debt_growth_minus_income` (`-0.136`) & OECD-only `OECD.EPL` (`25/35`, clips `USA`/`CAN`, KNN-distorts `SGP`). |
| `Wealth & Values Gap` | `p.4 WVG (Z)` (`23`) | `0.616` | `0.707` | `VDEM.v2cacamps` (`0.122`) scores autocracies as low-gap; `VDEM.v2xeg_eqdr` (`0.377`) adds political noise. |
| `Investing` | `p.166` (`35`) / `p.4` (`23`) | `0.639` / `0.705` | `0.820` | Shared `cost_tilt:0.35` under-weights EM cost-of-capital arbitrage (`BRA`/`ZAF`/`COL` remain negative). |
| `Happiness Index` | `p.2` (`23`) / `p.4` (`23`) | `0.663` / `0.660` | `0.765` / `0.757` | Missing 3 of 5 Appendix pillars (`WHR` fallback yields only `Life Ladder`). |

---

## 4. Detailed Specifications by Pipeline Layer

### 4.1 Bronze Ingestion (`2*` Ingest Cells)

#### A. New Cell: `fetch_wjp()` -> `cached("wjp", fetch_wjp, refresh="wjp" in REFRESH, expected_series=5)`
- **Source URL:** `https://worldjusticeproject.org/rule-of-law-index/data/{yr}.csv` for `yr` in `range(2019, CURRENT_YEAR + 1)` (`2019–2026` verified HTTP 200). Skip non-200 HTTP responses gracefully (e.g., if a future year's CSV is not yet published).
- **Parsing Rules:**
  - The WJP CSV is factor-by-country transposed and contains occasional ragged rows; parse with Python's `csv.reader` (not naive `pd.read_csv`).
  - Map country column headers via `to_iso3(...)`, dropping non-sovereign/regional labels so only `UNIVERSE` ISO3s remain.
  - Edition labels change punctuation across years (e.g., `"7.6. Civil justice is effectively enforced"` in `<=2024` vs. `"7.6 Civil justice is effectively enforced"` in `2025–2026`). Match strictly on normalized leading factor-code regex: `r"^\s*(2\.1|2\.4|6\.3|7\.5|7\.6)\.?\s+"`.
  - Explicitly call `.drop_duplicates(subset=["country_code", "indicator_code", "year"])` after `to_iso3` mapping before calling `tidy(..., source="WJP", universe=UNIVERSE)` (preventing `tidy()` duplicate-key `ValueError` if two raw headers map to the same ISO3).
- **Output Codes (`STD_COLS`, `source="WJP"`, `is_projection=False`, all higher = better / `direction = +1`):**
  - `2.1` (*Absence of corruption — executive branch*) -> `WJP.2_1` (`2023` `ols_spline` vs. `p.172`: `0.770`)
  - `2.4` (*Absence of corruption — legislative branch*) -> `WJP.2_4` (`2023` `ols_spline` vs. `p.172`: `0.776`)
  - `6.3` (*Administrative proceedings without unreasonable delay*) -> `WJP.6_3` (`2023` `ols_spline`: `0.670` `Bur`, `0.691` `RoL`)
  - `7.5` (*Civil justice not subject to unreasonable delay*) -> `WJP.7_5` (`2023` `ols_spline` vs. `p.176`: `0.575`)
  - `7.6` (*Civil justice effectively enforced*) -> `WJP.7_6` (ingested for completeness/diagnostics; `2023` `ols_spline`: `0.481`)
- **Expected Coverage:** `141` `UNIVERSE` countries (`32/35` `DALIO_35`; missing `CHE`, `SAU`, `TUR`), `weighted_cov_% = 86.60%`, `latest_actual_year = 2026`.

#### B. Extend `fetch_wipo_gii()` -> `cached("wipo_gii", fetch_wipo_gii, refresh="wipo_gii" in REFRESH, expected_series=4)`
- **URLs (`tind.wipo.int` mirrors; note `wipo.int/edocs/...` and `wipo.int/documents/...` return `404`):**
  - `2022`: `https://tind.wipo.int/record/50141/files/wipo-pub-2000-2022-tech1.xlsx`
  - `2023`: `https://tind.wipo.int/record/49356/files/wipo-pub-2000-2023-tech1.xlsx`
  - `2024`: `https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx`
  - `2025`: `https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx`
- **Parsing Rules:**
  - Read the `Data` sheet (`ISO3`, `NUM`, `SCORE`). Verify whether rows stamp the workbook edition year or underlying indicator reference year; preserve the existing year-stamping convention used for `WIPO.GII_SCORE` / `WIPO.NEW_MAJOR_WEBSITES` so all 4 series stay aligned and pass `S-2`.
  - Normalize `NUM` by stripping optional `"IN."` prefix and extract `SCORE` (`0–100`, higher = better / `direction = +1`).
  - Keep `WIPO.GII_SCORE` and `WIPO.NEW_MAJOR_WEBSITES`, and add:
    - `1.3.1` -> `WIPO.IN.1.3.1` (*WEF Policy stability for doing business*, `136` `UNIVERSE`, `35/35` `DALIO_35`, `92.93%` w_cov; `2023` `ols_spline`: `0.640` `Bur`, `0.605` `RoL`; `0.649` raw `RAE`).
    - `1.3.2` -> `WIPO.IN.1.3.2` (*GEM Entrepreneurship policies & culture*, `93` `UNIVERSE`, `33/35` `DALIO_35`, `88.55%` w_cov; `2023` `ols_target` vs. `p.178`: `+0.396`).
  - Deduplicate on `["country_code", "indicator_code", "year"]` before calling `tidy(..., universe=UNIVERSE)` and verify `expected_series=4` matches emitted series count.
  - **Exclusion:** Do **not** route `WIPO.IN.1.1.2` or `WIPO.IN.1.2.2` into the live tree (they wrap standardized WGI `GE.EST`/`RL.EST`).
- **Cache Refresh:** Temporarily add `"wipo_gii"` to `REFRESH`, rebuild `data/dalitest/raw/wipo_gii/data.parquet`, then reset `REFRESH = {}`.

#### C. Extend `fetch_owid()` -> `cached("owid", ...)`
- **Additional Grapher CSV:** `https://ourworldindata.org/grapher/share-of-people-who-say-they-are-happy.csv?v=1&csvType=full&useColumnShortNames=true`
- **Parsing:** Columns are lowercase `['entity', 'code', 'year', 'happy']`. Filter `code` to `UNIVERSE`, map to `indicator_code = "OWID.HAPPY"` (`direction = +1`), explicitly `.drop_duplicates(subset=["country_code", "indicator_code", "year"])` before `tidy(...)`, and increment `expected_series` on `cached("owid", ...)` by `+1`.
- **Expected Coverage:** `113` `UNIVERSE` countries (`34/35` `DALIO_35`, missing `SAU`, `ZAF` at `2023`), `weighted_cov_% = 94.68%`, `weighted_recent_% = 84.93%`, `latest_actual_year = 2022`.
- **Cache Refresh:** Temporarily add `"owid"` to `REFRESH`, rebuild `data/dalitest/raw/owid/data.parquet`, then reset `REFRESH = {}`.

#### D. Assembly (`3b`)
- Include `df_wjp` in `all_raw_frames` alongside the refreshed `df_wipo_gii` and `df_owid`.

---

### 4.2 Derived Series (`3b`) & Candidate Registration (`5a`)

#### A. New Derived Series in `build_derived()` (`3b`)
- **Keep `DERIVED.REAL_POLICY_RATE` untouched** (`cb_pol - cpi_comb`) so baseline ablation remains cleanly isolated.
- **Emit both unified real policy rate variants** in section `# 16` of `build_derived()` (reusing existing `cb_pol`, `mfs_pol`, `mfs_mm`, `mfs_lend`, and `cpi_comb`):
  - `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND`:
    ```python
    mfs_nolend = mfs_pol.combine_first(mfs_mm) if not mfs_pol.empty else mfs_mm
    unified_pol_nolend = cb_pol.combine_first(mfs_nolend) if not cb_pol.empty else mfs_nolend
    if not unified_pol_nolend.empty and not cpi_comb.empty:
        _emit(unified_pol_nolend - cpi_comb, "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND", proj_flag=False)
    ```
  - `DERIVED.UNIFIED_REAL_POLICY_RATE` *(includes commercial lending fallback)*:
    ```python
    unified_pol = cb_pol.combine_first(mfs_base) if not cb_pol.empty else mfs_base
    if not unified_pol.empty and not cpi_comb.empty:
        _emit(unified_pol - cpi_comb, "DERIVED.UNIFIED_REAL_POLICY_RATE", proj_flag=False)
    ```
  - **Rationale:** Commercial lending rates (`IMF.MFS_IR_LENDING_RATE`) embed +3 to +15 pp credit intermediation spreads, which can artificially inflate `monetary_policy (+1)` for countries lacking policy/money-market rates. Emitting both lets Sweep A inspect which `DALIO_35` economies hit `mfs_lend` in `2023`, verify `S-2` pass status for `NOLEND`, and select the cleaner variant empirically.

#### B. Candidate Registration (`5a`)
- Add to `CORE_AND_PROBE_CANDIDATES`:
  - `"WJP.2_1"`, `"WJP.2_4"`, `"WJP.6_3"`, `"WJP.7_5"`, `"WJP.7_6"`
  - `"WIPO.IN.1.3.1"`, `"WIPO.IN.1.3.2"`
  - `"OWID.HAPPY"`
  - `"DERIVED.UNIFIED_REAL_POLICY_RATE"`, `"DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND"`
  - `"NY.GDP.MKTP.KD.ZG"` *(already in `DERIVED_INPUTS`, also include explicitly in `CORE_AND_PROBE_CANDIDATES` for clarity)*

---

### 4.3 `REMEDIATION_FLAGS` Switchboard, Tree Refactoring (`5b`), & Calibration (`6a`)

Define a central `REMEDIATION_FLAGS` dictionary prior to `5b` and encapsulate tree and residualization construction in `build_gauge_trees(flags)` and `make_resid_mode_fn(flags)`:

```python
REMEDIATION_FLAGS = {
    "culture_institutional": True,
    "culture_resid_spline": True,
    "savoring_bundle": "3part",              # "3part" | "2part" | False
    "investing_cost_tilt": True,
    "monetary_redesign": True,
    "unified_rate_code": "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND",  # selected by Sweep A
    "debt_pruning": True,
    "indebtedness_split": (0.75, 0.25),      # (debt_levels_and_flow, monetary_policy) — set by Sweep A
    "monetary_internal_split": (0.50, 0.50), # (unified_real_policy_rate, gdp_growth_headroom) — set by Sweep A
    "debt_stock_flow_split": (0.80, 0.20),   # (4 stocks total, 2 flows total) — set by Sweep A
    "rae_redesign": True,
    "wvg_pruning": True,
    "happiness_owid": True,
}
```
- **Tuple Sum Guard (`5b`):** Inside `build_gauge_trees(flags)`, assert `abs(sum(flags[k]) - 1.0) < 1e-9` for `indebtedness_split`, `monetary_internal_split`, and `debt_stock_flow_split`.
- **Mandatory `_resid_mode` Sync (`6a` -> `7b`):** In cell `6a`, bind **both**:
  ```python
  CULTURE_PERCEPTION_RESID_MODE = "ols_spline" if REMEDIATION_FLAGS["culture_resid_spline"] else "ols_target"
  INVESTING_COST_RESID_MODE = "cost_tilt:0.50" if REMEDIATION_FLAGS["investing_cost_tilt"] else WYP_COST_RESID_MODE
  _resid_mode = make_resid_mode_fn(REMEDIATION_FLAGS)
  ```
  and pass `resid_mode_fn=_resid_mode` to `run_gauge_engine(...)`. Because cell `7b` calls the module-level `_resid_mode(lp, cn)` directly to validate `rank_support`, binding `_resid_mode` keeps both `culture_resid_spline` and `investing_cost_tilt` 100% synchronized with `7b`.

#### Cluster-by-Cluster Specifications

1. **Institutional Culture (`productivity_gauge/culture/{corruption, bureaucracy, rule_of_law}`):**
   - **Why income-residualized:** Dalio’s Culture sub-pillars (`pp. 172–182`, `p. 4`) explicitly score *"Relative to Countries w/ Similar Income"*. Unadjusted institutional metrics correlate ~0.85 with GDP/capita (`TI.CPI` raw drops to `0.213` vs. `p.172`), inverting the gauge.
   - **When `culture_resid_spline=True` (`6a`):** `make_resid_mode_fn` returns `"ols_spline"` (1-knot continuous spline at median `ln(GDP/pc)` across `UNIVERSE` with monotonicity guard, already implemented in `prepare_income_adjusted()`) for `corruption`, `bureaucracy`, and `rule_of_law`, and `"ols"` for `savoring_life_vs_achieving`, `innovation`, and `self_sufficiency`.
   - **When `culture_institutional=True` (`5b`):** Purge V-Dem (`v2exthftps`, `v2excrptps`, `v2clrspct`, `v2cltrnslw`, `v2x_jucon`) and `IC.BRE.*` (`B-READY`, failed S-2); use `WJP` (`tier="substitute_source"`) + `WIPO.IN.1.3.1` (`tier="exact"`) + `TI.CPI`, retaining WGI only as `2000–2018/2021` `proxy_concept` historical fallbacks:
     - **`corruption`:**
       - `0.50` `transparency_index`: `TI.CPI (exact, +1) > CC.EST (proxy_concept, +1)`, `cites=["W10"]`
       - `0.25` `exec_corruption`: `WJP.2_1 (substitute_source, +1)`, `cites=[46, "W11"]` *(2000–2018 resolves on `TI.CPI`/`CC.EST` at 100% active weight)*
       - `0.25` `legis_corruption`: `WJP.2_4 (substitute_source, +1)`, `cites=[46, "W12"]`
     - **`bureaucracy`:**
       - `0.50` `policy_stability_reg`: `WIPO.IN.1.3.1 (exact, +1) > RQ.EST (proxy_concept, +1)`, `cites=["W14"]`
       - `0.50` `admin_efficiency`: `WJP.6_3 (substitute_source, +1) > GE.EST (proxy_concept, +1)`, `cites=[12, 55, "W14"]`
     - **`rule_of_law`:**
       - `1/3` `legal_predictability`: `WIPO.IN.1.3.1 (exact, +1) > RL.EST (proxy_concept, +1)`, `cites=[19, 44, "W16"]`
       - `1/3` `admin_justice_delay`: `WJP.6_3 (substitute_source, +1)`, `cites=[61, "W15"]`
       - `1/3` `civil_justice_delay`: `WJP.7_5 (substitute_source, +1)`, `cites=[61, "W15"]`
     - *Note:* Pairing `WIPO.IN.1.3.1` (`35/35` `DALIO_35`) with `WJP` (`32/35`) directly anchors `CHE`, `SAU`, and `TUR` on observed data rather than KNN. Step 1 `ffill(limit=3)` carries `WIPO` `2025` through `2026`.

2. **Culture: Savoring Life vs. Achieving (`productivity_gauge/culture/savoring_life_vs_achieving`):**
   - **When `savoring_bundle == "3part"` (`5b`):** Equal 3-way bundle (`1/3` each):
     - `avg_hours_savoring`: `HOURS_WORKED_WEEKLY()` (`ILO.HOURS_WEEKLY_MALE` primary for `2024–2026` recency), `cites=[28]`
     - `male_lfpr_savoring`: `[alt("SL.TLF.CACT.MA.ZS", "substitute_source", +1)]`, `cites=[33]` (`+0.614` labor-engagement proxy for missing WVS items)
     - `entrepreneurship_culture`: `[alt("WIPO.IN.1.3.2", "proxy_concept", +1)]`, `cites=["GEM"]` (`+0.396` GEM achieving culture; `2000–2021` resolves on `Hours + Male LFPR`).
   - **When `savoring_bundle == "2part"` (`5b` fallback if `WIPO.IN.1.3.2` hurts `Culture`/`Productivity` due to `93/250` coverage):** `0.50` `avg_hours_savoring` + `0.50` `male_lfpr_savoring`.

3. **Investing (`productivity_gauge/what_you_pay_vs_what_you_get/investing`):**
   - **When `investing_cost_tilt=True` (`6a`):** Decouple `investing` in `make_resid_mode_fn()` from `WYP_COST_RESID_MODE = "cost_tilt:0.35"` (which stays on `working_hard`) and set `investing` to **`"cost_tilt:0.50"`** (`2023` sweep: `p.166 = 0.832`, `p.4 = 0.876`). Keep `income_volatility` at `direction = +1` and `NY.GNS.ICTR.ZS` ahead of `OECD.HH_SAVINGS_RATE`.

4. **Indebtedness Gauge (`indebtedness_gauge`):**
   - **When `monetary_redesign=True` (`5b`):** Replace `[real_policy_rate: DERIVED.REAL_POLICY_RATE (+1)]` with `(w_rate, w_gdp) = flags["monetary_internal_split"]` and `rate_code = flags["unified_rate_code"]`:
     - If `w_gdp == 0.0` (rate-only anchor), emit only `unified_real_policy_rate` (`1.0`).
     - Otherwise emit `unified_real_policy_rate` (`w_rate`, `[alt(rate_code, "exact", +1)]`) and `gdp_growth_headroom` (`w_gdp`, `[alt("NY.GDP.MKTP.KD.ZG", "proxy_concept", +1)]`).
   - **When `debt_pruning=True` (`5b`):** Drop `debt_service` (`GC.XPN.INTP.RV.ZS`, `-0.251` inverted under ZIRP) and `debt_growth_minus_income` (`-0.043` noisy 5y credit-delta). Let `(W_stock, W_flow) = flags["debt_stock_flow_split"]`, allocating `W_stock / 4` to each stock and `W_flow / 2` to each flow across the 6 retained components:
     - **4 Stocks:**
       - `gov_debt_gdp`: `BIS.TC.G.PCT_GDP (-1) > IMF.GGXWDG_NGDP (-1) > GC.DOD.TOTL.GD.ZS (-1)`
       - `private_debt_gdp`: `BIS.TC.P.PCT_GDP (-1) > BIS.TC.N.PCT_GDP (-1) > FS.AST.PRVT.GD.ZS (-1)`
       - `ext_debt_gdp`: `DERIVED.QEDS_EXT_DEBT_PCT_GDP (-1)` *(must be retained; #1 standalone predictor)*
       - `debt_rel_assets`: `IMF.GGXWDN_NGDP (proxy_concept, -1)` *(offsets `SGP` gross CPF/reserve debt)*
     - **2 Flows:**
       - `budget_balance`: `IMF.GGXCNL_NGDP (+1) > GC.NLD.TOTL.GD.ZS (+1)`
       - `current_account`: `IMF.BCA_NGDPD (+1) > BN.CAB.XOKA.GD.ZS (+1)`
   - **Top-level split:** `(W_debt, W_mon) = flags["indebtedness_split"]`. *(Keep `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH` in `3b`/`5a` because it is still referenced when `debt_pruning=False` or `rae_redesign=False`.)*

5. **Resource Allocation Efficiency (`resource_allocation_efficiency`):**
   - **When `rae_redesign=True` (`5b`):** Drop `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH` (`-0.136`) and `OECD.EPL` (OECD-only, clips `USA`/`CAN` at `+4.5`, KNN-distorts `SGP`). Score equally (`1/5` each) across 5 global indicators:
     - `unemployment_rate`: `SL.UEM.TOTL.ZS (exact, -1)`
     - `youth_unemployment`: `SL.UEM.1524.ZS (substitute_source, -1)`
     - `capital_productivity`: `DERIVED.CAPITAL_PRODUCTIVITY (proxy_concept, +1)` (`+0.462`)
     - `private_credit_depth`: `FS.AST.PRVT.GD.ZS (proxy_concept, +1)` (`+0.448`, ease of getting loans)
     - `business_policy_stability`: `WIPO.IN.1.3.1 (proxy_concept, +1)` (`+0.649` raw; `2000–2021` resolves on the 4 global series at `25%` each, `2022–2026` on all 5 at `20%` each).

6. **Wealth & Values Gap (`wealth_values_gap`):**
   - **When `wvg_pruning=True` (`5b`):** Drop `VDEM.v2cacamps` (`0.122`) and `VDEM.v2xeg_eqdr` (`0.377`). Score equally (`1/5` each) across the 5 objective inequality metrics:
     - `gini` (`SI.POV.GINI (-1) > PIP.GINI (-1)`, `cites=[20]`)
     - `top1_income` (`WID.TOP1_INCOME (-1)`, `cites=[58]`)
     - `top10_income` (`WID.TOP10_INCOME (-1) > SI.DST.10TH.10 (-1) > PIP.DECILE10 (-1)`, `cites=[30, 58]`)
     - `top1_wealth` (`WID.TOP1_WEALTH (-1)`, `cites=[59]`)
     - `top10_wealth` (`WID.TOP10_WEALTH (-1)`, `cites=[59]`)

7. **Happiness Index (`happiness_index`):**
   - **When `happiness_owid=True` (`5b`):** Gate with `_s2_pass("OWID.HAPPY")`:
     - If passing S-2: `0.45` `life_satisfaction` (`WHR.LIFE_LADDER > WHR.CANTRIL_LADDER`, `+1`, `cites=["WHR_AFF", "W03"]`), `0.45` `share_reported_happy` (`OWID.HAPPY`, `substitute_source, +1`, `cites=["WHR_AFF"]`), `0.10` `suicide_rate` (`WHO.SUICIDE_RATE > SH.STA.SUIC.P5`, `-1`, `cites=[56]`).
     - If failing S-2 (e.g., if `2022` survey ages out in `CURRENT_YEAR >= 2027`): falls back cleanly to `0.90 WHR.LIFE_LADDER + 0.10 (-WHO.SUICIDE_RATE)`.
     - *Note:* `OWID.HAPPY` (`latest_actual_year = 2022 == STALE_BEFORE`) passes S-2 in `2026`; Step 1 `ffill(limit=3)` carries `2022` through `2025` (`live` across `2022..2025`), passing `V-1`, and becomes `inactive` in `2026`.

---

### 4.4 Validation, Audit Ledger & `V-1` Updates (`7a` & `7b`)

1. **Add `p151_unadj` (`7b`):**
   - In `APPENDIX_REFERENCE`, the `p151_debt_ea` string already encodes both Error-Adjusted (`pair_idx=0`) and Unadjusted (`pair_idx=1`) values per country: `"UAE 5.2 5.7; ...; CHN 3.1 1.4; ...; ARG -0.6 1.0"`. Add `"p151_unadj"` using `pair_idx=1` on that exact string (`CHN = 1.4`, `KOR = 0.9`, `ZAF = 3.1`, `ARG = 1.0`, etc.).
   - Add `("p.151 Indebtedness (Unadjusted)", *_n_pair("indebtedness_gauge"), APPENDIX_REFERENCE["p151_unadj"], False, "Unadjusted formula output (no historical error adj.)")` to `val_specs` inside `_build_val_table()`.
2. **`2023`-Only Validation Table (`7b`):**
   - Remove `df_val_cur` (`TARGET_END_YEAR = 2026`) and the merge creating `*_2026` columns from `7b`. Evaluate and display `df_val = _build_val_table(df_node_scores, df_quality_scores, df_empire_quality, HIST_ASOF_YEAR)` strictly for `2023`.
   - Keep `V-1` operational checks (`S-3`, `rank_support`, Euro Area/`BGR=2026`, `UCDP`, `LANDLOCKED`, rank monotonicity, zero-NaN persistence, provenance bounds, `APPENDIX_GAUGE_MAP` non-empty checks) across `[YEAR_FLOOR..TARGET_END_YEAR]`.
3. **New `V-1` `2025 -> 2026` Operational Continuity Diagnostic (`7b`):**
   - Add a lightweight `V-1` diagnostic comparing `2025` vs. `2026` (strictly internal engine continuity, **never** report-benchmark alignment):
     - Detect any leaf component where the active `resolved_code` or `state` (`live` vs. `inactive`) changes between `2025` and `2026` (e.g., `happiness_index` when `OWID.HAPPY` ages out in `2026`).
     - Print the `2025 vs. 2026` `Spearman rho` across `DALIO_35` and `UNIVERSE` for each affected headline gauge (`happiness_index`, etc.) so `2026` regime shifts remain visible.
4. **Audit Ledger & Dynamic `APPENDIX_WEIGHTS` Sync (`7a` & `7b`):**
   - **Prevent `NO_CONSUMER` assertion failure (`7a`):** Removing `surveys_favoritism` (`VDEM.v2clrspct`) under `culture_institutional=True` orphans both cite `51` and cite `"W13"`. Add `51: ("skipped", "CONSTRUCT_REPLACED")` and `"W13": ("skipped", "CONSTRUCT_REPLACED")` to `PRUNED_GAP_PROVENANCE` in `7a` (note `build_ledger()` checks active tree consumers first and only checks `PRUNED_GAP_PROVENANCE` when unconsumed, so both `True` and `False` flag states pass).
   - Remove stale `"RETIRE": ("dropped", "LOW_COVERAGE")` from `PRUNED_GAP_PROVENANCE` (`7a`) since `OECD.EFFECTIVE_RETIREMENT_AGE` is live in `5b`.
   - Dynamically construct `APPENDIX_WEIGHTS` (`7b`) for `productivity_gauge/culture/corruption`, `indebtedness_gauge`, and `indebtedness_gauge/monetary_policy` directly from `REMEDIATION_FLAGS` so `V-1` weight-lock checks pass with `0` failures.

---

## 5. Standalone Sweep & Ablation Workflow

Implement two **standalone cells** using `run_gauge_engine(..., write_outputs=False)` (never touching `data/dalitest/out/*.parquet` until sweeps and ablation conclude):

### Standalone Cell A: Indebtedness & Debt Levels/Flow Sweeps (Anti-Overfitting Gated)
1. **Lending-Rate Diagnostic & Variant Comparison (`2023`):**
   - List which `DALIO_35` countries resolve to `IMF.MFS_IR_LENDING_RATE` in `2023` inside `DERIVED.UNIFIED_REAL_POLICY_RATE`, and verify whether `DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND` passes `S-2`.
   - Compare `with_lend` vs. `no_lend` across `2023` `p.151_unadj`, `p.4 Indebtedness`, `p.149 GPW`, and `p.146 Future Growth`.
2. **`debt_stock_flow_split` Sweep (under `debt_pruning=True`):**
   - Compare `(2/3, 1/3)` (equal 1/6 across all 6), `(0.75, 0.25)`, `(0.80, 0.20)`, and `(0.85, 0.15)` on `p.4 Debt Burden`, `p.4 Indebtedness`, `p.151_unadj`, `p.149 GPW`, and `p.146 Future Growth`.
3. **`indebtedness_split` x `monetary_internal_split` Grid (under `monetary_redesign=True` + winning `unified_rate_code` & `debt_stock_flow_split`):**
   - `indebtedness_split`: `(0.75, 0.25)`, `(0.50, 0.50)`, `(0.25, 0.75)`.
   - `monetary_internal_split`: `(1.0, 0.0)` *(rate-only anchor, zero trailing GDP growth)*, `(0.70, 0.30)`, `(0.50, 0.50)`, `(0.30, 0.70)`.
4. **Anti-Overfitting & Trailing-Growth Leakage Gate:**
   - Only adopt `NY.GDP.MKTP.KD.ZG` (`w_gdp > 0`) or shift `indebtedness_split` away from `(0.75, 0.25)` if doing so demonstrably improves **`p.149 GPW`** and **`p.146 Future Growth`** in `2023` alongside `p.151_unadj`/`p.4`; otherwise favor conservative `(0.75, 0.25)` or `(1.0, 0.0)`.
   - Lock the winning `unified_rate_code`, `debt_stock_flow_split`, `indebtedness_split`, and `monetary_internal_split` into `REMEDIATION_FLAGS`.

### Standalone Cell B: Per-Cluster `2023` Ablation & Clean Rollback
Evaluate `2023` `df_val` (`Spearman rho` & `pearson_z`) across:
- **Row 0a (True Pre-Ingest Baseline):** Filter the 8 newly ingested codes (`WJP.2_1`, `WJP.2_4`, `WJP.6_3`, `WJP.7_5`, `WJP.7_6`, `WIPO.IN.1.3.1`, `WIPO.IN.1.3.2`, `OWID.HAPPY`) out of `df_full` and run with all boolean `REMEDIATION_FLAGS = False` (`savoring_bundle=False`, `ols_target` on Culture perception, `cost_tilt:0.35` on investing). This prevents `knn_cols` (`all_non_proj_codes`) from shifting the baseline.
- **Row 0b (Post-Ingest `Flags=False`):** Full `df_full` with all flags `False` to isolate KNN feature-pool effects.
- **Single-Toggle Runs:** Flip one cluster at a time:
  - `culture_institutional=True`
  - `culture_resid_spline=True` *(plus diagnostic comparisons vs. `"none"` unadjusted and `"ols_target"`)*
  - `savoring_bundle="3part"` and `savoring_bundle="2part"` *(Hours + Male LFPR without `WIPO.IN.1.3.2`)*
  - `investing_cost_tilt=True`
  - `monetary_redesign=True` *(using Sweep A winner)*
  - `debt_pruning=True` *(using Sweep A winner)*
  - `rae_redesign=True`
  - `wvg_pruning=True`
  - `happiness_owid=True`
- **Combined Winning Run:** Enable all winning flags simultaneously.
- **Acceptance / Rollback Rules:**
  - Keep `savoring_bundle="3part"` only if it improves `p.178` **without** hurting `p.170 Culture` or `p.150 Productivity` (else test `"2part"` or revert to `False`).
  - Keep every other cluster enabled only if it improves (or preserves within noise while improving construct/global coverage) its target `2023` `Spearman rho` without regressing direct parent composites (`Culture`, `Productivity`, `GPW`, `Future Growth`, `Average 4-Pillar`).
  - Flip any regressive toggle to `False`, re-run `6a`–`6b` with `write_outputs=True` (ensuring module-level `_resid_mode` is synchronized), and verify `7a`–`7b`.

---

## 6. Anti-Regression Guardrails (Do Not Reintroduce)

| Excluded Approach | Affected Gauge | Empirical Reason Excluded |
| :--- | :--- | :--- |
| Whitelisting `IC.BRE.*` (`BREADY_CANDIDATES`) in `S-2` | `Culture: Bur / RoL` | `52.73%` coverage `< 69.17%` fence; zero `2023` data; causes `2023 -> 2024` regime jump. |
| `"ols_quad"` or `"ols_target_quad"` residualization | `Culture` | Fragile boundary extrapolation across `250` sovereigns; use `"ols_spline"`. |
| `nominal_policy_rate (-1)` or `real_policy_rate (-1)` | `Indebtedness` | Severe ranking inversion (`p.4`: `0.254` / `0.015` in `2023`). |
| Pairing `inflation (-1)` with `real_policy_rate (+1)` | `Monetary Policy` | Double-counts `-CPI` (`rate - 2*CPI`) and halves `real_policy_rate` signal. |
| Removing `DERIVED.QEDS_EXT_DEBT_PCT_GDP` | `Debt Levels & Flow` | Drops all Indebtedness metrics (`0.576 -> 0.508` on `p.4`; `0.539 -> 0.457` on `p.151`). |
| `50/50` split under rate-only `monetary_policy` | `Indebtedness` | Drops `p.151` (`0.524 -> 0.426`); only test `50/50` / `25/75` with redesigned `monetary_policy`. |
| `rmode="none"` (`cost_tilt:0.0`) or `rmode="ols"` | `Investing` / `Working Hard` | Strips EM cost-of-capital arbitrage (`p.166` drops to `0.204` / `0.313`). |
| Promoting `OECD.HH_SAVINGS_RATE` over `NY.GNS.ICTR.ZS` | `Investing` | Forces KNN imputation on ~195 non-OECD countries (`IND`, `IDN`, `CHN`, `BRA`, etc.). |
| Flipping `income_volatility` back to `-1` | `Investing` | Dalio p.158 explicitly reports `+14%` growth correlation for Income Volatility. |
| `OECD.UNEMP_LONGTERM_SHARE` or retaining `OECD.EPL` | `Resource Alloc. Eff.` | OECD-only coverage forces KNN imputation across major non-OECD powers (`SGP`, `CHN`, `IND`). |
| WHR `"Explained by: Social support"` | `Happiness Index` | GDP-confounded regression term (`rho = 0.261` vs. `p.2`). |
| `WIPO.IN.1.1.2` / `WIPO.IN.1.2.2` in live tree | `Culture: Bur / RoL` | Wraps standardized WGI `GE.EST`/`RL.EST` (redundant with WGI historical fallback). |

---

## 7. Verification Checklist (Definition of Done)

- [ ] Bronze caches `wjp`, `wipo_gii`, and `owid` populated cleanly (`UNIVERSE`-filtered, `[2000..2026]`, deduplicated prior to `tidy()`, `REFRESH = {}` reset).
- [ ] All new series pass `S-2` naturally (`_S2_PASS_SET`) with `0` dead/dropped `S-3` components.
- [ ] Standalone Sweep A executed (including `with_lend` vs. `no_lend` and `(1.0, 0.0)` rate-only anchor); winning `Indebtedness` parameters satisfy the `GPW` + `Future Growth` non-regression gate and are locked into `REMEDIATION_FLAGS`.
- [ ] Standalone Ablation Cell B executed against Row 0a (true pre-ingest baseline) and Row 0b; every retained flag improves or preserves target `2023` `rho` without parent regression, and any regressive flag is cleanly reverted via `REMEDIATION_FLAGS`.
- [ ] Module-level `_resid_mode` in `6a` is bound via `make_resid_mode_fn(REMEDIATION_FLAGS)` and matches `7b`'s `rank_support` alignment check.
- [ ] `df_val` in `7b` evaluates **only** `HIST_ASOF_YEAR = 2023` (no `2026` report-comparison columns) and includes `p151_unadj`.
- [ ] `V-1` invariant suite passes across `[2000..2026]` with **`0` warnings/failures** (including dynamic `APPENDIX_WEIGHTS`, `NO_CONSUMER` with `51`/`"W13"`, rank monotonicity `spearmanr == 1.0`, zero-NaN persistence, provenance bounds, and the `2025 -> 2026` operational continuity diagnostic).