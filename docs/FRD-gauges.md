# FRD: Sovereign Country Gauge Methodology & Pipeline Refinement

**Target Artifacts:** `test_dalio_gauges.ipynb` (canonical executable notebook), `test_dalio_gauges.md` (exported markdown mirror), and `docs/country_gauge_manual.md` (methodology manual)  
**Output Artifacts:** `data/dalitest/raw/*/data.parquet`, `data/dalitest/out/{component_scores,node_scores,rank_support}.parquet`

---

## 1. Objective & Design Principles
Refine the sovereign country gauge pipeline (`test_dalio_gauges.ipynb` / `.md`) and its methodology manual (`docs/country_gauge_manual.md`) to eliminate mathematical distortions, over-imputation, package-boundary violations, and structural redundancies while keeping the pipeline lean, transparent, and production-ready.

Core architectural principles:
1. **Strict `[ingest]` vs. `[prep]` Separation:** `[ingest]` fetches and persists pure, bloc-agnostic raw external series (plus `EUR`/`XM` bloc rows where published); `[prep]` owns all universe filtering, Euro Area accession attribution, ECB policy-rate broadcasting, reserve-currency non-issuer and `UCDP` zero-filling, quality screening, imputation, calibration, and scoring. *(Existing sparse/non-occurrence zero-fills in `2i` `FAS.NUCLEAR_STOCKPILE`, `2p` `ARWU.*`, and `2ab` `OWID.EMDAT_DISASTER_DEATHS` remain in their ingestors unless moved in a separate cleanup.)*
2. **Single Z-Score Aggregation Spine:** All component, leaf, and composite aggregation occurs strictly in standardized `score_z` space (with node-level re-standardization). The `0–100` `score` at every node is derived directly as the cross-sectional percentile rank of that node's final `score_z`, eliminating dual-pipeline divergence and tail compression.
3. **Per-Year Global Single-Source Consistency:** Each `(component, year)` resolves to a single global winning series across all countries for that year, avoiding cross-source unit/methodology mixing within any cross-section while allowing newer datasets (e.g., `WIPO.GII_SCORE`, future `WB-BREADY`) to activate from their release year onward.
4. **Full 250-Territory Inclusion with Minimal Non-Synthetic Guard:** All 250 valid 3-character `ISO3` entities from `country_converter` enter `[ingest]` and `[prep]` without `UNIVERSE_EXCLUDE` or `has_macro` (`GDP > 0` / `POP > 0`) exclusions, gated per year solely on having `>= 5` real non-synthetic base observations across KNN feature series.

---

## 2. Dynamic Calendar Horizon & Historical Scope

Update calendar constants in cell `0` and propagate consistently across `[ingest]`, `[prep]`, and `[qa / audit]`:

| Parameter | Updated Definition | Rationale |
|---|---|---|
| `CURRENT_YEAR` | `datetime.date.today().year` (e.g., `2026`) | Dynamic execution anchor |
| `TARGET_END_YEAR` | `CURRENT_YEAR` (changed from `CURRENT_YEAR - 1`) | Score through the current calendar year (`2026`) |
| `PROJ_FROM` | `CURRENT_YEAR + 1` (changed from `CURRENT_YEAR`) | Treat strictly future years (`> CURRENT_YEAR`) as forecast-only |
| `YEAR_FLOOR` | `2000` (changed from `1950`, no pre-2000 buffer) | Eliminate pre-2000 sparse historical bloat in `[ingest]` and `[prep]` |
| `STALE_BEFORE` | `CURRENT_YEAR - 4` (e.g., `2022` in `2026`) | Prevent valid `2022`-lagging global feeds (`LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`) from failing recency under `TARGET_END_YEAR = CURRENT_YEAR` |

### Rules:
1. **Ingest Year Bounds (`>= YEAR_FLOOR`):** Trim all `[ingest]` queries, parsers, and date filters (including hardcoded `1960` bounds in `2a` WDI and `2c` EdStats) to start at `YEAR_FLOOR` (`2000`), and enforce `year >= int(year_floor)` inside `tidy(..., year_floor=YEAR_FLOOR)` so pre-2000 rows (`vdem`, `wid`, `bis`, `emdat`, `pwt`, `unhcr`, `owid`, etc.) are uniformly excluded.
   - *Derived Window Startup:* With no pre-2000 buffer, 10-year rolling (`DERIVED.GDP_GROWTH_VOL10`, `DERIVED.INFLATION_VOL10`, `DERIVED.CAPITAL_PRODUCTIVITY`), 5-year lagged (`DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH`), 5-year rolling (`DERIVED.EMDAT_DISASTER_MORT_5Y_PC`), and YoY (`DERIVED.WORKING_AGE_GROWTH_YOY`) series naturally begin once their `min_periods` / lag windows fill (`2001–2007`); per-year `S-3` handles early-year absence cleanly.
2. **Actuals-Only Scoring Through `TARGET_END_YEAR`:** Historical and `CURRENT_YEAR` (`2026`) gauge scoring uses **only** rows with `is_projection == False` and `YEAR_FLOOR <= year <= TARGET_END_YEAR`, relying on Step 1 bounded carry-forward (`ffill(limit=3)`) to project `2023–2025` actuals into `CURRENT_YEAR` alongside any native `2026` actuals (such as IMF WEO `2026` estimates, which now carry `is_projection = False` because `2026 < PROJ_FROM`).
3. **Demographic Forward Projections (`WB-PROJ`):** In `fetch_wb_other` (`2b`), query `WB-PROJ` (`SP.POP.1564.TO`, `SP.POP.DPND`) from `CURRENT_YEAR - 2` through `proj_end = TARGET_END_YEAR + 10` (`2024–2036` when `CURRENT_YEAR = 2026`) so `wa.combine_first(wa_proj)` seamlessly bridges any >1-year WDI population lag while populating 10-year forward demographic derivations (`DERIVED.WORKING_AGE_GROWTH_FWD10`, `DERIVED.DEPENDENCY_RATIO_CHG_FWD10`) through `TARGET_END_YEAR` (`2026 + 10 = 2036`). In `build_derived` (`3b`), keep `is_projection = int(y) >= int(proj_from)` so `2026` derived values (`2026 < 2027`) are marked `is_projection = False` and enter scoring.
4. **Bronze Cache Behavior & Required Refresh:** Leave `cached()` logic in cell `0` unchanged (do not add automatic year-rollover cache invalidation). Manually refresh affected bronze caches via `REFRESH` when deploying these changes—at minimum `{"imf_weo", "imf_cofer", "bis", "bis_fin"}` (required for the updated `PROJ_FROM = 2027` flag on `2026` WEO rows and pure-ingest `EUR`/`XM` bloc rows), plus any remaining sources to strip pre-2000 rows on disk.

---

## 3. Sovereign Universe & `[ingest]` / `[prep]` Package Boundaries

### 3.1 Full 250-Entity Universe (`UNIVERSE`)
- Remove `UNIVERSE_EXCLUDE` completely from cell `1`.
- Populate `UNIVERSE` with all valid 3-character `ISO3` codes from `country_converter` (`cc.data["ISO3"]`, stripping only null / `"not_found"` entries), yielding all `250` global countries and territories (including `GGY`, `JEY`, `GLP`, `GUF`, `MTQ`, `ATA`, `BVT`, etc.).
- Define `BLOC_CODES = {"EUR", "XM"}` and assert `BLOC_CODES.isdisjoint(UNIVERSE)` (`EUR` and `XM` are not in `cc.data["ISO3"]`).

### 3.2 Pure `[ingest]` Boundary (Moving Euro / ECB Logic to `[prep]`)
Move `get_euro_area_accession()`, `EURO_ACCESSION`, Euro reserve-share attribution, non-issuer `0.0` reserve expansion, and ECB `XM` policy-rate broadcasting **out of `[ingest]`** (`1`, `2e`, `2k`, `2u`) and **into `[prep]`** (`3b`):

1. **`[ingest]` (`2e` `fetch_imf_cofer`, `2k` `fetch_bis`, `2u` `fetch_bis_fin`):**
   - Emit raw external observations as published, with zero reference to `EURO_ACCESSION` or `UNIVERSE` zero-expansion.
   - Pass `universe=set(UNIVERSE) | BLOC_CODES` to `tidy(...)` only for these feeds so raw Euro-bloc observations are retained in bronze caches:
     - `2e` (`fetch_imf_cofer`): store raw national currency issuer shares (`IMF.COFER_SHARE`) only on the issuer ISO3 codes in `COFER_ISSUERS` (`USA`, `GBR`, `JPN`, `CHN`, `CHE`, `AUS`, `CAN`)—do **not** emit `0.0` rows for non-issuers—and store the Euro aggregate share (`y >= YEAR_FLOOR`) as `country_code="EUR"`, `indicator_code="IMF.COFER_SHARE_EUR_BLOC"`.
     - `2u` (`fetch_bis_fin`): store raw currency issuer shares (`BIS.FX_TURNOVER_SHARE`, `BIS.INTL_DEBT_CCY_SHARE`) only on mapped issuer ISO3 codes (`BIS_CCY_COUNTRY` / `LEGACY_EUR_CCY_COUNTRY`, without `UNIVERSE` zero-expansion or `ea_y` checks), and store Euro aggregate shares as `country_code="EUR"` on `BIS.FX_TURNOVER_SHARE_EUR_BLOC` and `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`.
     - `2k` (`fetch_bis`): store raw national policy rates on their national ISO3 codes and store Euro Area policy-rate rows (`REF_AREA == "XM"`) as `country_code="XM"` on `BIS.CBPOL.POLICY_RATE_END` and `BIS.CBPOL.POLICY_RATE_AVG`.
   - Never expand `EUR` or `XM` rows across individual Eurozone member states inside `[ingest]`.

2. **`[prep]` (`3b` pre-derived expansion & `build_derived`):**
   - Compute `EURO_ACCESSION` (`{iso3: accession_year}`) dynamically in `[prep]` (from `coco` `EURO` metadata + ECB `EXR` currency termination dates; e.g., `BGR: 2026`).
   - **ECB `XM` Policy-Rate Broadcast:** For `BIS.CBPOL.POLICY_RATE_END` and `BIS.CBPOL.POLICY_RATE_AVG`, broadcast `country_code == "XM"` rows (for `y >= max(1999, accession_year)`) to active Euro Area members in `UNIVERSE` lacking a national entry for year `y` **before** `build_derived` computes `DERIVED.REAL_POLICY_RATE`.
   - **Reserve-Currency Non-Issuer Zeros & Option A EUR Attribution:**
     - Across `UNIVERSE` x `all_yrs`, assign non-active-Euro-Area countries (`c not in ea_y`) their native issuer share if present (overwriting any legacy national currency rows once `c in ea_y`) and `0.0` otherwise.
     - For active Euro Area members (`y >= accession_year`), when `EUR` bloc data exists for year `y` and positive EA GDP sum exists (`ea_gdp.sum() > 0`), apportion `country_code == "EUR"` bloc shares (`IMF.COFER_SHARE_EUR_BLOC`, `BIS.FX_TURNOVER_SHARE_EUR_BLOC`, `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`) in proportion to nominal USD GDP (`IMF.NGDPD` combined with `NY.GDP.MKTP.CD`):
       $$\text{share}_{c,y} = \text{EUR\_share}_y \times \frac{\text{GDP}_{c,y}}{\sum_{k \in \text{EA}(y)} \text{GDP}_{k,y}}$$
       emitting `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE` (leaving pre-accession years such as `BGR` in `2000–2025` and non-Eurozone sovereigns with their own national currency share or `0.0`).
   - Filter out all `BLOC_CODES` (`EUR`, `XM`) rows from `df_raw_master` and `df_full` immediately after this expansion so only `UNIVERSE` entities enter screening, KNN, and scoring.

### 3.3 Minor `[ingest]` Fixes
- **`2ad` (`fetch_wipo_gii`):** Fix `_parse_wipo_gii_excel` so `WIPO.GII_SCORE` does **not** use stringified `NUM_STR == "nan"` as a lookup key in `target_nums` (which collides with any unrelated row with missing `NUM`). Instead, inspect the indicator-name column on the `Data` sheet (e.g., `NAME` / `INDICATOR_NAME`) and match `WIPO.GII_SCORE` explicitly via `(NUM is null/blank AND indicator_name matches r"(?i)^global innovation index")` (assigning an explicit synthetic key such as `"__GII_SCORE__"`) rather than matching bare `"nan"`, asserting 0 duplicate `(country_code, indicator_code, year)` keys.
- **`0` (Setup):** Remove the unused `EIA_API_KEY` environment-loading and warning block since `2f` (`fetch_eia_bulk`) uses the unauthenticated bulk ZIP endpoint.

---

## 4. Gauge Tree & Indicator Refinements (`5b` & `3b`)

### 4.1 `indebtedness_gauge` Redesign
1. **Rebalance Sub-Gauge Weights:** Change `indebtedness_gauge` from `0.50 / 0.50` to:
   - `debt_levels_and_flow`: **`0.75`**
   - `monetary_policy`: **`0.25`**
2. **Eliminate Algebraic Cancellation & Fix Sign in `monetary_policy`:**
   - Remove `policy_rate` from `monetary_policy` (keep `BIS.CBPOL.POLICY_RATE_END` and `IMF.MFS_IR_POLICY_RATE` in `DERIVED_INPUTS` so `3b` still builds `DERIVED.REAL_POLICY_RATE` and `DERIVED.MFS_REAL_RATE`).
   - Retain two equal-weighted (`0.50 / 0.50`), non-canceling components:
     - `inflation`: `[alt("IMF.PCPIPCH", "exact", -1), alt("FP.CPI.TOTL.ZG", "substitute_source", -1)]` (`-1`: lower inflation = healthier).
     - `real_policy_rate`: `[alt("DERIVED.REAL_POLICY_RATE", "exact", +1), alt("DERIVED.MFS_REAL_RATE", "substitute_source", +1), alt("FR.INR.RINR", "substitute_source", +1)]` (**`+1`**: higher positive real rate = monetary discipline & policy easing buffer).

### 4.2 `strength_determinants/reserve_currency` (`ResT` Only)
1. Retain `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE` as the 3 equal-weighted components of `strength_determinants/reserve_currency`.
2. **Drop all `ResQ` (`intensity`) sub-components** (`DERIVED.RES_COFER_PCT_GDP`, `DERIVED.RES_FX_PCT_GDP`, `DERIVED.RES_DEBT_PCT_GDP`) from `RAY_DALIO_GAUGE_TREES`, `build_derived` (`3b`), `CORE_AND_PROBE_CANDIDATES`, and `SYNTHETIC_ZERO_CODES`.
3. Remove `size_share` / `kind="intensity"` from `reserve_currency` so `quality_only_scores` (`6c`) skips `reserve_currency` (just like `competitiveness`), and `empire_quality_scores` (`6c`) aggregates using renormalized `EMPIRE_RAW` weights over the **6** remaining intensity-enabled determinants (`economic_output`, `financial_center`, `military`, `innovation_and_technology`, `trade`, `education`).
4. Keep `INELIGIBLE` strictly as `{"UNCTAD.LSCI": LANDLOCKED}` (all countries are scored uniformly on `reserve_currency`).

### 4.3 `productivity_gauge/culture` Cleanup
- Remove `savoring_life_vs_achieving` completely from `productivity_gauge/culture` to eliminate triple-counting `ILO.HOURS_WEEKLY_MALE`.
- Renormalize `culture` equally across the remaining **5** sub-pillars (`0.20` each): `corruption`, `bureaucracy`, `rule_of_law`, `innovation`, `self_sufficiency`.

### 4.4 `strength_determinants/military` (`MS.MIL.TOTL.P1` Handling)
- Add `DERIVED.PER_CAPITA.MS.MIL.TOTL.P1` derivation in `3b` (`MS.MIL.TOTL.P1 / pop_pos`) and register `MS.MIL.TOTL.P1` + `DERIVED.PER_CAPITA.MS.MIL.TOTL.P1` in `CORE_AND_PROBE_CANDIDATES` / `DERIVED_INPUTS`.
- Wire `mil_personnel` (`MS.MIL.TOTL.P1`, `size`) and `mil_personnel_pc` (`DERIVED.PER_CAPITA.MS.MIL.TOTL.P1`, `intensity`) into `strength_determinants/military` **gated behind `_s2_pass("MS.MIL.TOTL.P1") and _s2_pass("DERIVED.PER_CAPITA.MS.MIL.TOTL.P1")`** before calling `kinded(0.75, ...)` (so `size_share = 0.75` is always preserved).
  - *Note:* In current WDI data, `MS.MIL.TOTL.P1` terminates at `2020` (`DISCONTINUED` under `STALE_BEFORE = 2022`), so `_s2_pass` keeps `military` cleanly on `mil_spend_usd`, `nuclear_stockpile`, and `mil_spend_pc` unless WDI resumes publishing personnel series, avoiding a `dropped` S-3 failure in `7b`.

### 4.5 `investing` (`household_savings_rate`) Feed Priority
- In `productivity_gauge/what_you_pay_vs_what_you_get/investing`, promote global macro national savings (`NY.GNS.ICTR.ZS` / `IMF.NGSD_NGDP`, covering 171–180 economies) ahead of narrow `OECD.HH_SAVINGS_RATE` (35 economies, demoted to `proxy_concept` fallback):
  - `[alt("NY.GNS.ICTR.ZS", "exact", +1), alt("IMF.NGSD_NGDP", "substitute_source", +1), alt("NY.GDS.TOTL.ZS", "proxy_concept", +1), alt("OECD.HH_SAVINGS_RATE", "proxy_concept", +1)]`.

### 4.6 Scope Guardrails
- Keep `strength_determinants/competitiveness` linked via `@reference` to `productivity_gauge/what_you_pay_vs_what_you_get`.
- Do not integrate heavy, fragile, or manual external feeds (e.g., GDELT, WVS, Cline Center, Global Firepower).

---

## 5. Missingness, Screening (`S-2`) & Per-Year Resolution (`S-3`)

### 5.1 Event-Data Zero-Filling Policy (`internal_conflict`)
- In `[prep]` (immediately prior to `build_derived` computing `DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS`):
  - **Zero-fill `UCDP.INTERNAL_CONFLICT_DEATHS`** across `UNIVERSE` x `[YEAR_FLOOR .. ucdp_max_year]` (where `ucdp_max_year = int(ucdp_df["year"].max())`) so countries/years without UCDP conflict events inside UCDP's published coverage window receive `0.0` deaths rather than being interpolated or KNN-imputed from conflict-affected countries.
  - **Do not** zero-fill years after `ucdp_max_year` (`ucdp_max_year + 1 .. TARGET_END_YEAR`); let Step 1 `ffill(limit=3)` carry each country's latest value (including active conflict deaths) into `TARGET_END_YEAR`.
  - **Synthetic Zero Tracking:** Record which `(country_code, year)` cells on `UCDP.INTERNAL_CONFLICT_DEATHS` (and `DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS`) were zero-filled vs. natively reported, so synthetic zero-filled UCDP cells do **not** count toward the `min_non_synth_obs >= 5` viability gate in Step 2 (while genuine native UCDP rows do count).
- Leave `ILO.STRIKES_DAYS_NOT_WORKED` and `ILO.STRIKES_COUNT` **un-zero-filled** (missingness reflects absent labor reporting rather than zero strikes).

### 5.2 Quality Screening (`S-2`)
- Evaluate all `CANDIDATE_CODES` over eligible `UNIVERSE` entities using `OBS_WEIGHTS` and `STALE_BEFORE = CURRENT_YEAR - 4` (`2022`):
  - Flag `DISCONTINUED` if `latest_actual_year < STALE_BEFORE`.
  - Flag `LOW_COVERAGE` if `weighted_cov_% < median - 3*IQR`, `weighted_recent_% < median - 3*IQR`, or `not rankable_recent` (`< MIN_CROSS_SECTION` = `30` eligible reporting countries in all years `>= STALE_BEFORE`).
- Retain `OBS_WEIGHTS` screening without adding an unweighted coverage floor.

### 5.3 Per-Year Global Single-Winner Resolution (`S-3`)
Replace fixed all-years global winner resolution with **per-year global single-winner resolution (`(component, year)`)**:
1. Retain all `KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES` in `df_master` and pivot all non-projection series in `run_gauge_engine`.
2. Run `S-2` screening to identify the set of globally viable series (`_S2_PASS_SET`).
3. Run Step 1 bounded temporal filling (`interp(limit_area="inside") + ffill(limit=3)`) across all series (applying `INELIGIBLE`), and determine each year $y$'s Step-2 viable entity mask (`is_viable`: `non_synth_obs >= 5` in year $y$).
4. For every `(leaf_path, component_name)` and every year $y \in [\text{YEAR\_FLOOR}, \text{TARGET\_END\_YEAR}]$:
   - Scan `alts` ordered by `(tier_rank, alt_index)` (`exact` < `substitute_source` < `proxy_concept`).
   - Select the **single** highest-priority alternative `a` that (a) is in `_S2_PASS_SET` **and** (b) has at least `MIN_CROSS_SECTION` (`30`) **viable eligible** post-Step-1 non-`NaN` countries in year $y$ (`(UNIVERSE - INELIGIBLE.get(a.code, set())) & viable_countries(y)`).
   - Every scored country in year $y$ uses that single winning series for `(leaf_path, component_name, y)` (zero within-year source mixing).
   - If no alternative meets criteria (a) and (b) in year $y$ (e.g., `WIPO.GII_SCORE` before `2024`, `DERIVED.INFLATION_VOL10` before `2007`, or `LP.LPI.OVRL.XQ` / `ER.H2O.INTR.K3` in `2026` once their 3-year carry-forward expires), that component has no active feed in year $y$ and drops out of the leaf's active denominator for year $y$ (automatically renormalizing sibling weights in Step 5).
5. Emit `df_resolution` at `(gauge, leaf_path, component, year, resolved_code, resolved_tier, state, reason, rejected)` granularity (summarized across years in `7a`).

---

## 6. Temporal Fill, KNN Gating, Calibration & Single-Spine Scoring Engine (`6` & `6c`)

For each consecutive year $y \in [\text{YEAR\_FLOOR}, \text{TARGET\_END\_YEAR}]$:

### Step 1: Bounded Temporal Filling (Per Country-Indicator)
- Linearly interpolate strictly interior gaps (`limit_area="inside"`).
- Carry forward trailing lags up to 3 years (`ffill(limit=3)`).
- Never extrapolate backward prior to a country's first observed year.
- Record `was_observed[code]` boolean mask (`True` for native or Step-1 filled cells).

### Step 2: Expanded-Feature KNN Imputation with `min_non_synth_obs >= 5` Gate
- **Feature Pool:** Retain `_INCOME_PROXY` (`IMF.NGDPDPC` combined with `NY.GDP.PCAP.CD`) and **all** non-projection ingested/derived series (excluding `KNN_EXCLUDE_CODES` and near-exact duplicates with `|r| > 0.999`), regardless of whether an indicator passed `S-2` or sits in `RAY_DALIO_GAUGE_TREES`.
- **Viability Gate (No `has_macro` Requirement):**
  - Remove the `has_macro` (`GDP > 0` or `POP > 0`) gate completely.
  - Gate entities in year $y$ strictly on **`min_non_synth_obs = 5`**: count non-`NaN` real observations in year $y$ across **base** non-synthetic KNN feature columns—excluding `SYNTHETIC_ZERO_CODES` (`ARWU.TOP100_COUNT`, `ARWU.TOP500_COUNT`, `FAS.NUCLEAR_STOCKPILE`, `DERIVED.RES_*_SHARE`, raw reserve shares), excluding synthetic zero-filled `UCDP` cells, and excluding derived transforms (`DERIVED.*`, `EIA.ENERGY.SELF_SUFF`) so derived ratios never double-count raw inputs.
  - Entities with `>= 5` real non-synthetic observations in year $y$ participate in KNN imputation (`KNNImputer(n_neighbors=5, weights="distance")`, `log1p` on `min >= 0` & `skew > 2.0`, clipped to `[orig_min, orig_max]`)—allowing missing GDP, population, `_INCOME_PROXY`, and gauge components to be imputed for territories such as `GGY` and `JEY`.
  - Entities with `< 5` real non-synthetic observations in year $y$ (e.g., uninhabited/empty territories like `ATA`, `BVT`, `HMD`, `VAT`) are excluded from KNN and have **all** `TREE_CODES` (including `SYNTHETIC_ZERO_CODES`) masked to `NaN` in year $y$.
- **Post-KNN Re-Mask:** Re-apply `INELIGIBLE` (`LANDLOCKED` $\to$ `NaN` on `UNCTAD.LSCI`).

### Step 3: Income-Stage Calibration (with Uniform `log1p`)
Using Step-2 completed `_INCOME_PROXY` ($X_i = \ln(\max(\text{NGDPDPC}_i, 10^{-6}))$):
1. **`cost_ratio_log`** (`education_cost_quality_adj` with `clip_lower=0.5` for attainment; `labor_productivity_cost_adj` with `clip_lower=1e-6`):
   $$\text{calibrated}_i = \ln(\max(Y_i, \text{clip\_lower})) - \ln(\text{NGDPDPC}_i)$$
2. **`ols`** (`working_hard`, `investing`, and all 5 `culture` leaves):
   - **Uniform Skewness Pre-Transform:** For each year $y$ with $\ge \text{MIN\_CROSS\_SECTION}$ valid pairs, if the unsigned level vector $Y$ satisfies $\min(Y) \ge 0$ and $\text{skew}(Y) > 2.0$, apply $Y \leftarrow \ln(1 + Y)$ **before** `[1%, 99%]` winsorization, OLS slope/intercept fitting, and residualization ($\hat{\varepsilon}_i = Y_i - (\hat{\alpha} + \hat{\beta} X_i)$).
3. **`none`** (all other gauges): Pass post-Step-2 series directly to Step 4.

### Step 4: Component `score_z` & Derived `0–100` `score`
For each active `(leaf_path, component_name, year)` using the year-$y$ selected series from `S-3` (requiring $\ge \text{MIN\_CROSS\_SECTION}$ non-`NaN` calibrated values):
1. If `calib_mode == "none"` and the unsigned vector satisfies $\min(Y) \ge 0$ and $\text{skew}(Y) > 2.0$, apply $Y \leftarrow \ln(1 + Y)$ prior to applying `direction`. *(Never re-apply `log1p` to `ols` or `cost_ratio_log` calibrated outputs.)*
2. Multiply by `direction` ($+1$ or $-1$).
3. Compute `score_z` using `[1%, 99%]`-winsorized cross-sectional $\mu_y, \sigma_y$ (`ddof=0`) and clip to `[-4.5, +4.5]` (emit `0.0` if $\sigma_y \le 10^{-12}$).
4. Derive component `score` (`0–100`) directly from `score_z` via average-tie cross-sectional percentile rank:
   $$\text{score}_{i,y} = \frac{\text{rank}(\text{score\_z}_{i,y}) - 1}{n_y - 1} \times 100$$

### Step 5: Single-Spine Bottom-Up Aggregation, Node Re-Standardization & Provenance
1. **Single Z-Score Spine:** Aggregate **only** `score_z` upward through leaves, intermediate nodes, `@reference` links, top-level gauges, `Quality Only` views (`6c`), and `Empire Quality Only` (`6c`) using weighted averages over non-`NaN` active eligible inputs (`num_z / den_z`).
2. **Node Re-Standardization:** At every multi-component leaf (where `>= 2` active components contribute non-`NaN` values in year $y$) and every multi-child composite node (where `>= 2` active children contribute non-`NaN` values in year $y$, skipping pass-through `@reference` nodes), re-standardize the aggregated `score_z` vector per year using `[1%, 99%]`-winsorized $(\mu_y, \sigma_y)$ and `[-4.5, +4.5]` clipping (for years with $\ge \text{MIN\_CROSS\_SECTION}$ scored entities).
3. **Derived `0–100` `score` at Every Node:** Derive `score` (`0–100`) at every leaf, intermediate node, top-level gauge, `Quality Only` view, and `Empire Quality Only` directly from its final `score_z` via `(rank(score_z) - 1) / (n_y - 1) * 100`. Do **not** aggregate `0–100` ranks independently.
4. **Eligible-Weight Provenance (`weight_present` & `imputed_share`):**
   - At **leaves** (`6` & `6c`), divide `obs_num` and `imp_num` by the sum of weights of **active eligible components** for country `c` in year `y` (`den_elig`, excluding `INELIGIBLE` components such as `UNCTAD.LSCI` for `LANDLOCKED` states and components with no `S-3` winner in year `y`)—never static `1.0`.
   - At **composite nodes** (`6` & `6c` `empire_quality_scores`), compute `wpn = sum(wt * child_wp)` and `impn = sum(wt * child_imp)` over active children and divide by **`den_z`** (the sum of weights of active eligible children contributing a non-`NaN` `score_z` for `(c, y)`)—never static `tot_cw` or `tot_qw`. Ensure `weight_present + imputed_share <= 1.0 + 1e-9` everywhere.
5. **Lean Parquet Outputs:** Drop `NaN` score rows (`dropna(subset=["score_z"])`) before persisting `component_scores.parquet` and `node_scores.parquet`, and keep `rank_support.parquet` aligned with the per-year `S-3` winning `(indicator_code, calib_mode, year)` counts (`n_ranked > 0`).

---

## 7. Documentation & QA / Audit Updates (`7a`, `7b`, `docs/country_gauge_manual.md`)

1. **Synchronize `docs/country_gauge_manual.md`:** Update all methodology sections to reflect:
   - Full 250-entity `UNIVERSE` (no `UNIVERSE_EXCLUDE` / `has_macro`), `min_non_synth_obs >= 5` across base non-synthetic KNN features,
   - `YEAR_FLOOR = 2000`, `TARGET_END_YEAR = CURRENT_YEAR`, `PROJ_FROM = CURRENT_YEAR + 1`, `STALE_BEFORE = CURRENT_YEAR - 4`,
   - Pure `[ingest]` boundary (`EUR`/`XM` bloc handling, Euro Area attribution, ECB `XM` broadcast, and non-issuer reserve zeros in `[prep]`),
   - Per-year global single-winner `S-3` resolution,
   - `UCDP` publication-span zero-filling vs. un-zero-filled `ILO.STRIKES_*`,
   - Uniform `log1p` prior to `ols` and `none` calibration,
   - Single `score_z` aggregation spine deriving `0–100` percentile ranks per node,
   - `ResT`-only `reserve_currency` (`Empire Quality` over 6 intensity-enabled determinants), 5-pillar `culture` (no `savoring_life_vs_achieving`), `75/25` `indebtedness_gauge` (`inflation (-1) + real_policy_rate (+1)`), `_s2_pass`-gated `MS.MIL.TOTL.P1`, promoted global savings (`NY.GNS.ICTR.ZS` / `IMF.NGSD_NGDP`), and eligible-weight provenance denominators.
2. **Update Audit & Hard Invariants (`7a` & `7b`):**
   - Update `APPENDIX_WEIGHTS`, `APPENDIX_GAUGE_MAP`, `df_ledger`, and `EXCLUDED_COMPONENTS` in `7a`/`7b` to match the refined tree (5-pillar `culture`, `75/25` `indebtedness_gauge` with 2-component `monetary_policy`, `ResT`-only `reserve_currency`, `_s2_pass`-gated `MS.MIL.TOTL.P1`; remove/skip `ResQ` benchmark rows and update `empQ` note to 6 determinants).
   - Update bronze/master date invariants to `year >= YEAR_FLOOR` (`2000`) and `year <= TARGET_END_YEAR` (`CURRENT_YEAR`) for non-projections (`PROJ_FROM = CURRENT_YEAR + 1`), verifying `BLOC_CODES` (`EUR`, `XM`) appear only in `imf_cofer`, `bis`, and `bis_fin` bronze caches and **never** in `df_raw_master` (post-expansion), `df_comp_scores`, `df_node_scores`, or `df_quality_scores`.
   - Update Euro Area assertions for `BGR` (`EURO_ACCESSION["BGR"] == 2026`): verify `0.0` reserve shares and `0` ECB `XM` policy rates for `2000–2025` (`year < 2026`), and active membership (`21` active EA members in `2026`) when `2026` bloc data is present.
   - Replace `UNIVERSE_EXCLUDE` and `has_macro` assertions with checks verifying 250-entity `UNIVERSE` coverage, non-scoring of `< 5` non-synthetic base-observation entities, `LANDLOCKED` `UNCTAD.LSCI` exclusion with `weight_present == 1.0` for observed landlocked states, and `weight_present + imputed_share <= 1.0 + 1e-9`.
   - Replace static `_non_live.empty` with per-year `S-3` invariants verifying zero `"dead"` (`NO_ROWS`) components, every active leaf having `>= 1` live component per scored year, and every non-`_s2_pass`-gated component being `"live"` in the active recent window (allowing expected early-window `2000–2006` and 4-year-lag `2026` drop-offs).
   - Add invariants verifying exact rank monotonicity (`spearmanr(score, score_z) == 1.0` at every node/year), `score` $\in [0, 100]$, `score_z` $\in [-4.5, +4.5]$, zero `NaN` rows in persisted `component_scores.parquet` / `node_scores.parquet`, and exact `rank_support` alignment against per-year `S-3` active `(code, calib_mode, year)` counts.
   - Re-run empirical benchmark validation (`V-1`..`V-5`) at `2023` and `TARGET_END_YEAR` (`CURRENT_YEAR`) to verify alignment across `EcoT`, `MilT`, `indebtedness_gauge`, `investing`, `internal_conflict`, and `culture`, and export `test_dalio_gauges.md` from the executed `test_dalio_gauges.ipynb`.