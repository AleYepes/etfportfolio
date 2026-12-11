# Diagnostic Design Doc: Aligning Ray Dalio Country/Empire Gauges (*Great Powers Index: 2024*)

## 1. Context, Scope & Evaluation Baseline

### 1.1 Project Goal & Reference Report
This notebook builds an MVP emulation of the country gauges from Ray Dalio’s *The Great Powers Index: 2024* across **`UNIVERSE = 250` sovereign ISO3 economies** (`2000..CURRENT_YEAR`, where `CURRENT_YEAR = 2026`), rather than only the 24–35 major economies covered in the report.

In the reference report (snapshot as of late 2023 / early 2024), benchmarks stored in `APPENDIX_REFERENCE` (cell `7b`) fall into four groups:
- **Part 1 Overview (`23` sovereigns; `EUR` Eurozone aggregate excluded):** `p2_health` (Z-score), `p2_happy` (Z-score), `p2_average` (equal average Z-score across Strength, Health, Happiness, Future Growth), and `p6_cmp` (Per Capita Competitiveness `%`).
- **Part 1 Current Readings (`23` sovereigns; `Z-scores`):** `p4_*` rows covering the 8 Strength determinants, 6 standalone gauges (`geology`, `resource_allocation_efficiency`, `acts_of_nature`, `infrastructure_and_investment`, `character_determination_civility`, `governance_rule_of_law`), Growth determinants (`productivity_gauge`, `what_you_pay_vs_what_you_get`, `culture` + all 10 sub-pillars, `indebtedness_gauge`, `debt_levels_and_flow`), `wealth_values_gap`, `internal_conflict` (`9` sovereigns), `health_index`, and `happiness_index`.
- **Appendix Headline Empire Scores (`p.135`, `23` sovereigns; `18` for Reserve Currency because Eurozone countries are omitted):** `empT`/`empQ` (`0–1` total and per-capita/quality power scores) and Total/Quality (`*T`/`*Q`, `0–100%` weighted average percent ranks) for the 8 determinants (`Edu`, `Inn`, `Cmp`, `Mil`, `Trd`, `Eco`, `Fin`, `Res`). Note that `p.135 CmpT` is titled *"Competitiveness Culture Investment Total"* in the report and is benchmarked in `7b` against the composite of `what_you_pay_vs_what_you_get`, `culture`, and `infrastructure_and_investment`.
- **Appendix Economic Health / Future Growth (`pp.146–182`, `35` `DALIO_35` sovereigns):**
  - `p146_gdp_ea` (`Future Growth = 25% Working-Age Pop Growth + 75% GPW`, error-adjusted)
  - `p149_gpw_ea` (`Growth Per Worker = 65% Productivity + 35% Indebtedness`, error-adjusted)
  - `p150_prod` (`Productivity = 70% What You Pay vs. What You Get + 30% Culture`)
  - `p151_debt_ea` (`Indebtedness = Debt Levels & Flow + Monetary Policy`, error-adjusted)
  - `p159_pay_get`, `p164_qual_neg_cost` (`34` sovereigns; `ZAF` omitted in report), `p165_prod_neg_cost`, `p165_work_hard`, `p166_investing`
  - `p170_culture` and its 6 sub-pillars (`p172_corruption_sim_inc`, `p174_bureaucracy_sim_inc`, `p176_rule_of_law_sim_inc`, `p178_savoring_sim_inc`, `p180_innovation_sim_inc`, `p182_self_suff_sim_inc` — all *"Score Relative to Countries w/ Similar Income"*), plus `*_world` unadjusted relative-to-world orderings.

### 1.2 Why Alignment Is Evaluated at `HIST_ASOF_YEAR = 2023`
All alignment diagnostics target **`HIST_ASOF_YEAR = 2023`** (`df_val_2023` in cell `7b`). Post-2023 drift (`2023 -> 2026`) reflects real-world macro updates or recent indicator discontinuations (e.g., `LP.LPI.OVRL.XQ` becoming `inactive` in `2026`), not structural model error.

### 1.3 Current Baseline Performance (`2023` `df_val`)
Most headline and structural gauges already align strongly (`Spearman rho >= 0.74`):
- **Strong (`rho = 0.74–0.99`):** `empT = 0.816`, `empQ = 0.939`, all `*T`/`*Q` determinants (`0.812–0.990`, except `CmpT`), `Health = 0.976` (`pearson_z = 0.990`), `What You Pay vs. What You Get = 0.932` (`p.4 r = 0.952`), `Edu Cost-Qual = 0.881`, `Labor Prod Cost = 0.877`, `Working Hard = 0.881`, `Culture: Innovation = 0.766` (`p.4 = 0.817`), `Culture: Self-Sufficiency = 0.807` (`p.4 = 0.840`), `Geology = 0.855`, `Acts of Nature = 0.740`, `Infrastructure & Inv = 0.906`, `Character/Civility = 0.864`, `Governance/RoL = 0.852`, `Future Growth = 0.766`, and `Average 4-Pillar = 0.833` (`r = 0.860`).

All weak or moderate alignment sits in **six specific gauge clusters** (plus their downstream composites):

| Gauge / Sub-Gauge | `2023` Benchmark | Current `rho` (`n`) | `pearson_z` | Downstream Impact |
| :--- | :--- | :--- | :--- | :--- |
| **Culture: Rule of Law** | `p.176 Sim. Income` / `p.4` | `0.114` (`35`) / `0.225` (`23`) | `0.144` | `Culture`, `Productivity`, `GPW`, `CmpT` |
| **Culture: Savoring vs. Achieving** | `p.178 Sim. Income` / `p.4` | `0.233` (`35`) / `0.330` (`23`) | `0.377` | `Culture`, `Productivity`, `GPW`, `CmpT` |
| **Culture: Bureaucracy** | `p.174 Sim. Income` / `p.4` | `0.305` (`35`) / `0.336` (`23`) | `0.377` | `Culture`, `Productivity`, `GPW`, `CmpT` |
| **Culture: Corruption** | `p.172 Sim. Income` / `p.4` | `0.401` (`35`) / `0.353` (`23`) | `0.271` | `Culture`, `Productivity`, `GPW`, `CmpT` |
| **Indebtedness Gauge** | `p.151` (`35`) / `p.4` (`23`) | `0.524` (`35`) / `0.601` (`23`) | `0.678` | `GPW`, `Future Growth` |
| **Resource Allocation Efficiency** | `p.4 RAE (Z)` | `0.581` (`23`) | `0.591` | Standalone |
| **Wealth & Values Gap** | `p.4 WVG (Z)` | `0.616` (`23`) | `0.707` | Standalone |
| **Investing** | `p.166` (`35`) / `p.4` (`23`) | `0.639` (`35`) / `0.705` (`23`) | `0.820` | `What You Pay vs. Get`, `Productivity`, `CmpT` |
| **Happiness Index** | `p.2` (`23`) / `p.4` (`23`) | `0.663` (`23`) / `0.660` (`23`) | `0.765` / `0.757` | `Average 4-Pillar` |
| *Downstream Composites* | `p.170 Culture` / `p.150 Prod` / `p.149 GPW` / `p.135 CmpT` | `0.638` / `0.757` / `0.669` / `0.664` | — | — |

---

## 2. Pipeline Architecture & Constraints

The notebook is a precursor to a decoupled two-package medallion pipeline (**Bronze `ingest`** and **Silver `prep`**). Any changes must preserve these boundaries and QA gates:

1. **`ingest` (`0`, `1`, `2*`) vs. `prep` (`3*–7*`) Boundary:**
   - **Ingest cells (`2*`):** Raw data ingestion only. Functions must return `STD_COLS = ["country_code", "indicator_code", "year", "value", "source", "is_projection"]`, filtered to `UNIVERSE` (`250` ISO3s; `BLOC_CODES = {"EUR", "XM"}` isolated) via `tidy(...)` and `cached(...)`. **Never** filter to `TARGET_SET` (`109` countries from `silver.observations`), and **never** compute `DERIVED.*` series inside ingest cells.
   - **Prep cells (`3*–7*`):** All derived series (`3b`), S-2 candidate screening (`5a`), gauge trees & weights (`5b`), temporal filling / KNN / income residualization / single Z-score spine scoring (`6a`–`6b`), and QA locks (`7a`–`7b`).
2. **Candidate Registration & S-2 Gate (`5a`):**
   - Every tree indicator must be listed in `CORE_AND_PROBE_CANDIDATES` (`5a`), otherwise `df_cand` drops it before S-2 and S-3 logs `NO_ROWS`.
   - S-2 uses ETF-observation weights (`OBS_WEIGHTS`) to reject series failing dynamic outlier fences (`weighted_cov_% >= 69.17%`, `weighted_recent_% >= 19.55%`), `rankable_recent` (`>= 30` countries in `>= 1` year `>= STALE_BEFORE`), or `latest_actual_year >= STALE_BEFORE` (`CURRENT_YEAR - 4 = 2022`).
3. **No Backfill & KNN Gating (`6a`):**
   - Step 1 applies interior linear interpolation + `ffill(limit=3)` **only** (no backward fill). Any new indicator intended to affect `2023` alignment must have actual observations in `<= 2023` (or within 3 years prior to `2023`).
   - Step 2b runs `KNNImputer(n_neighbors=10)` per year only on entities with `>= 5` non-synthetic base observations.
4. **Income Calibration Modes (`6a`):**
   - `_INCOME_PROXY` combines `IMF.NGDPDPC` + `NY.GDP.PCAP.CD`, and `x = ln(_INCOME_PROXY)`.
   - `"ols_target"` (currently active for institutional Culture pillars) fits `[1%, 99%]`-winsorized linear OLS only on `TARGET_SET` (`109` countries).
   - `"ols_spline"` (already implemented in `prepare_income_adjusted`) fits a 1-knot continuous spline at median `x` across all valid `UNIVERSE` countries with a monotonicity guard.
   - `"cost_tilt:<k>"` (currently `"cost_tilt:0.35"` for `working_hard` and `investing`) computes `z_merit - k * z_cost` cross-sectionally without residualizing to zero income correlation.
   - *Note on unused helpers:* `"ols_quad"` and `"ols_target_quad"` also exist inside `prepare_income_adjusted()` (`6a`), but were **not** adopted in the live configuration due to quadratic extrapolation fragility across `250` economies.
5. **QA Invariants (`7a`–`7b`):**
   - `V-1` currently passes with `0` warnings/failures. Any tree weight changes must update `APPENDIX_WEIGHTS` (`7b`), and any resolved/new appendix citations must stay consistent with `APPENDIX_SOURCES` / `PRUNED_GAP_PROVENANCE` (`7a`). *(Housekeeping note: `"RETIRE"` is still listed in `PRUNED_GAP_PROVENANCE` in `7a` even though `OECD.EFFECTIVE_RETIREMENT_AGE` is live in `5b`.)*

---

## 3. Detailed Gauge-by-Gauge Diagnoses

### 3.1 Culture Sub-Pillars (`Rule of Law`, `Bureaucracy`, `Corruption`, `Savoring`) & Residualization

#### Report Design Intent vs. Current Implementation
In Dalio’s report, Culture (`30%` of Productivity; `6` equal pillars) measures behaviors and business-environment norms independent of development stage (*"Score Relative to Countries w/ Similar Income"*):
- **Corruption (`p.171`):** `50%` Transparency International CPI + `50%` WEF surveys (*diversion of public funds*, *irregular payments and bribes*, *favoritism in govt decisions*).
- **Bureaucracy (`p.173`):** Equal mix of World Bank Doing Business (*starting a business*, *construction permits*) + WEF (*burden of govt regulation*).
- **Rule of Law (`p.175`):** Equal mix of WEF (*efficiency of legal frameworks*, *property rights*) + Doing Business (*protecting investors*, *enforcing contracts*). *(Contrast with standalone `governance_rule_of_law` on p.133 / p.4, which is unadjusted relative to the world and already aligns at `0.852`.)*
- **Savoring Life vs. Achieving (`p.177`):** `50%` Average Hours Worked + `50%` World Values Survey (7 items on hard work, achievement, and prioritizing economic growth).

#### Root Causes of Failure (`rho = 0.114–0.401`)
1. **B-READY (`IC.BRE.*`) fails S-2 coverage & starts too late:**
   - World Bank B-READY (`IC.BRE.*`) covers only `100` `UNIVERSE` countries (`weighted_cov_% = 52.73% < 69.17%`) and starts in `2024/2025`. S-2 drops it, forcing S-3 onto **WGI** (`RQ.EST`, `GE.EST`, `RL.EST`) and **V-Dem** (`v2cltrnslw`, `v2exthftps`, `v2excrptps`, `v2clrspct`).
2. **Construct mismatch (Political Democracy vs. Commercial/Administrative Efficiency):**
   - Dalio’s institutional Culture benchmarks reward commercially predictable, low-red-tape states relative to income (`SGP`, `ARE`, `SAU`, `IND`, `CHN`, `THA`, `IDN`) and penalize high-friction ones (`ITA`, `GRC`, `BRA`, `ARG`).
   - V-Dem measures political/civil constraints on the executive, inverting commercially predictable non-democracies. Verified `2023` post-Step-1 correlations (`ols_target`) against Dalio’s Similar-Income benchmarks:
     - `VDEM.v2cltrnslw` vs `p176 RoL`: **`-0.037`** (`VDEM.v2x_jucon = -0.071`)
     - `VDEM.v2clrspct` vs `p172 Corr`: **`-0.015`** (`v2excrptps = 0.232`, `v2exthftps = 0.323`)
     - `RL.EST` vs `p176 RoL`: **`0.208`**; `RQ.EST` vs `p174 Bur`: **`0.296`**; `GE.EST` vs `p174 Bur`: **`0.318`**
     - In `corruption`, `TI.CPI` (`0.50` weight, `ols_target = 0.621`) is heavily diluted by the three weak/zero-signal V-Dem series (`0.50` combined weight).
3. **Linear `ols_target` under-fits the convex income curve:**
   - Institutional scores are flat/noisy at low incomes and steepen sharply above ~$10k GDP/capita. Even after restricting the OLS fit to `TARGET_SET` (`109` countries), linear `ols_target` under-corrects upper-income slopes (`TI.CPI` on `p172`: `none = 0.213`, `ols = 0.481`, `ols_target = 0.621`), leaving rich countries (`CHE`, `CAN`, `DEU`) too high and middle/emerging economies (`IND`, `IDN`, `CHN`) too low.
   - Switching to `"ols_spline"` (already implemented in `6a`) lifts standalone `TI.CPI` from `0.621 -> 0.676`.

#### Excluded / Rejected Approaches (Do Not Reintroduce)
- **Do NOT whitelist `BREADY_CANDIDATES` (`IC.BRE.*`) in `_S2_PASS_SET` (`5a`):** Although previously proposed to inject B-READY into `2024–2026`, it was deliberately excluded from `test_dalio_gauges.md` because (a) `52.73%` coverage violates the `69.17%` S-2 fence and forces KNN imputation across ~150 countries, (b) it provides zero signal at `2023`, and (c) switching from WGI (`2000–2023`) to B-READY (`2024+`) introduces an artificial structural discontinuity.
- **Do NOT switch `CULTURE_PERCEPTION_RESID_MODE` to `"ols_quad"` / `"ols_target_quad"`:** Quadratic fits require heuristic vertex clamping and risk boundary overshoot across `250` sovereigns; use `"ols_spline"` (with its built-in monotonicity guard) instead.

#### Verified Public Sources for Institutional Culture
Two public sources pass S-2 cleanly and have full `2023` coverage:

1. **World Justice Project (WJP) Rule of Law Index**
   - **URL:** `https://worldjusticeproject.org/rule-of-law-index/data/{yr}.csv` (`2019..CURRENT_YEAR`; all years `2019–2026` verified HTTP 200).
   - **Coverage:** `141` `UNIVERSE` countries, **`32/35` `DALIO_35`** (missing `CHE`, `SAU`, `TUR`), `weighted_cov_% = 86.60%`, `weighted_recent_% = 86.60%`, `latest_yr = 2026`.
   - **Format & Parsing Caveat:** Factor-by-country transposed CSV with occasional ragged rows (use `csv.reader`). **Crucially**, factor label punctuation changes across editions—e.g. `2024` and earlier use `"7.6. Civil justice is effectively enforced"` (trailing dot) while `2025–2026` use `"7.6 Civil justice is effectively enforced"` (no dot). Parsers **must** match on normalized leading factor codes (e.g., `r"^\s*(\d+\.\d+)\.?\s+"`), otherwise `7.6` splits into two series and fails recent/2023 checks.
   - **Verified `2023` Sub-Factor Correlations (`ols_spline`):**
     - `2.1` (*Executive branch corruption absence*): **`0.770`** (`Corr`)
     - `2.4` (*Legislative branch corruption absence*): **`0.776`** (`Corr`)
     - `6.3` (*Administrative proceedings without unreasonable delay*): **`0.670`** (`Bur`), **`0.691`** (`RoL`)
     - `7.5` (*Civil justice not subject to unreasonable delay*): **`0.575`** (`RoL`, `ols_target = 0.603`)
     - `7.6` (*Civil justice effectively enforced*): **`0.481`** (`RoL`, `ols_target = 0.552`)
     *(Top-level WJP aggregates like `Factor 7` (`0.295`) or `Overall Score` (`0.300`) correlate poorly; extract sub-factors `2.1`, `2.4`, `6.3`, `7.5`, `7.6` specifically.)*

2. **WIPO Global Innovation Index (GII) Sub-Indicators (`2022–2025`)**
   - **URLs:** Currently `fetch_wipo_gii()` only downloads `2024` & `2025` and extracts `WIPO.GII_SCORE` and `WIPO.NEW_MAJOR_WEBSITES`. Note `wipo.int/edocs/...` and `wipo.int/documents/...` return `404`, whereas **`tind.wipo.int`** returns `HTTP 200` for all 4 editions:
     - `2022`: `https://tind.wipo.int/record/50141/files/wipo-pub-2000-2022-tech1.xlsx`
     - `2023`: `https://tind.wipo.int/record/49356/files/wipo-pub-2000-2023-tech1.xlsx`
     - `2024`: `https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx`
     - `2025`: `https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx`
   - **Format & Parsing:** All 4 workbooks contain `Index Structure` and `Data` sheets (`ISO3`, `NUM`, `SCORE`). Indicator names vary slightly across editions (e.g., `IN.1.3.1` is *"Policies for doing business"* in `2022–2023` and *"Policy stability for doing business†"* in `2024–2025`), so parsing **must** match on `NUM` (normalized via `_clean_wipo_num` stripping `IN.`) and extract `SCORE`.
   - **Verified `2022–2025` Coverage & `2023` Correlations (fills `CHE`, `SAU`, `TUR` missing from WJP):**
     - `WIPO.IN.1.3.1` (*WEF Executive Opinion Survey: policy stability for doing business*, `1–7` scale): present in **all 4 editions** (`128` in `2022`, `129` in `2023`, `130` in `2024`, `135` in `2025`; `136` `UNIVERSE`, **`35/35` `DALIO_35`**, `92.93%` w_cov); **`2023` `ols_spline`: `Bur = 0.640`, `RoL = 0.605`** (also `RAE_raw = 0.649`).
     - `WIPO.IN.1.1.2` (*Government effectiveness*): `141` `UNIVERSE`, `35/35` `DALIO_35`, `92.93%` w_cov; `2023` `ols_spline`: `Bur = 0.528`, `RoL = 0.585`.
     - `WIPO.IN.1.2.2` (*Rule of law*): `141` `UNIVERSE`, `35/35` `DALIO_35`, `92.93%` w_cov; `2023` `ols_spline`: `RoL = 0.390`.
     - *Provenance caveat:* Per WIPO `Index Structure` metadata, `IN.1.1.2` and `IN.1.2.2` wrap standardized WGI `GE.EST` and `RL.EST` scores (performing better than raw WGI mainly because WIPO’s 141-country sample excludes micro-states from the `ols_spline` fit). `WIPO.IN.1.3.1` is independent WEF survey data and is the strongest WIPO signal for both `Bureaucracy` and `Rule of Law`.
     - `WIPO.IN.1.3.2` (*Entrepreneurship policies & culture*, GEM 5y average): `93` `UNIVERSE` (`74` in `2022`, `85` in `2023–2024`, `93` in `2025`), `33/35` `DALIO_35`, `88.55%` w_cov; `2023` `ols_target` vs `p.178 Savoring = +0.396`.

#### Root Causes in `Savoring Life vs. Achieving` (`p.178 = 0.233`, `p.4 = 0.330`)
- Currently `5b` uses **only** `ILO.HOURS_WEEKLY_MALE` (`2023` `ols_target`: `0.242` pre-KNN `n=32`, `0.233` post-KNN), because WVS items (`MANUAL_DOWNLOAD`) and `VACATION` (`NO_PUBLIC_ROUTE`) are absent.
- Weekly hours conditional on employment ignores overall labor-force engagement and entrepreneurial orientation (`SGP` scores negative on ILO hours despite `+2.1` in Dalio).
- Verified `2023` `ols_target` signals:
  - `SL.TLF.CACT.MA.ZS` (Male LFPR, already in `df_master`): **`+0.614`** (borrowed conceptually from `Self-Sufficiency` p.181 as a behavioral proxy for missing WVS values).
  - `DERIVED.PWT_HOURS_WEEKLY` (`35/35` `DALIO_35` through 2023 vs `32/35` pre-KNN for ILO): **`+0.367`**.
  - `WIPO.IN.1.3.2` (GEM Entrepreneurship policies & culture): **`+0.396`**.
  - Equal blend `Hours + Male LFPR + IN.1.3.2` achieves **`0.640` (`r = 0.838`)** on `p.178` (`35`) and **`0.771` (`r = 0.815`)** on `p.4` (`23`). *(Even `PWT_HOURS + Male LFPR` scores `0.660` / `0.789`.)* Note `ILO.HOURS_WEEKLY_MALE` remains preferable as primary hours series for `2024–2026` recency (`PWT` ends at `2023`).

#### Verified Composite Propagation
In a 2023 ablation replacing the 4 weak Culture pillars (`TI.CPI + WJP 2.1/2.4`, `WJP 6.3 + IN.1.1.2`, `WJP 6.3/7.5 + IN.1.2.2`, `Hours + LFPR + IN.1.3.2`, with `ols_spline` on institutional pillars), sub-pillar correlations rose to `Corr = 0.805`, `Bur = 0.584`, `RoL = 0.570`, `Sav = 0.640`, lifting **`Culture (p.170)` from `0.638 -> 0.806` (`r = 0.826`)** and **`Productivity (p.150)` from `0.757 -> 0.878` (`r = 0.891`)** (with further upside when using `WIPO.IN.1.3.1`).

---

### 3.2 Indebtedness Gauge (`p.151 = 0.524`, `p.4 Indebtedness = 0.601`, `p.4 Debt Burden = 0.731`)

#### Report Design Intent & Current Implementation
- Dalio’s report weights `Growth Per Worker = 65% Productivity + 35% Indebtedness`, and Appendix p.143 splits `Indebtedness` `50% Debt Levels & Flow + 50% Monetary Policy`, whereas `5b` retains **`75/25`** with `DERIVED.REAL_POLICY_RATE (+1)` alone in `monetary_policy` and `DERIVED.QEDS_EXT_DEBT_PCT_GDP (-1)` in `debt_levels_and_flow`.
- Report p.133 defines 6 `Indebtedness` dimensions: (a) debt relative to assets, (b) external/internal surpluses & deficits, (c) debt service relative to GDP, (d) own-currency vs foreign-currency debt, (e) domestic vs foreign holders, and (f) credit rating. Report p.141 states countries with *"low amounts of debt relative to incomes, debt growth rates low in relation to income growth rates, and easier monetary policies"* grow faster.
- **Benchmark caveat:** `APPENDIX_REFERENCE["p151_debt_ea"]` (`35` sovereigns) includes Dalio’s country-specific **Error Adjustments** (e.g., unadjusted `CHN 1.4% -> 3.1%`, `KOR 0.9% -> 1.8%`, `ZAF 3.1% -> 1.0%`, `ARG 1.0% -> -0.6%`). For universal-formula tuning, track `p4_indebt` (`23`), `p4_debt_burden` (`23`), and `p151_debt_ea` (`35`)—and consider adding the report's p.151 unadjusted series (`p151_unadj`, not currently in `APPENDIX_REFERENCE`) as a diagnostic reference.

#### Excluded / Regressive Prior Configurations (Do Not Reintroduce)
Prior remediation experiments proved the following configurations fail severely and were deliberately excluded from `test_dalio_gauges.md`:
- **Do NOT use `nominal_policy_rate (-1)` or `real_policy_rate (-1)`:** Both invert Dalio's `Indebtedness` ranking (`nominal_policy_rate (-1)` regressed `p.4` to `0.254` in `2023` and `-0.151` in `2026`, `-0.470` standalone; `real_policy_rate (-1)` regressed `p.4` to `0.015` in `2023` and `-0.209` in `2026`). Lower policy rates reward ZIRP developed economies (`JPN`, `CHE`, `EUR`) or negative-real-rate inflation crises (`ARG`, `TUR`) while crushing positive-rate EMs (`IND`, `IDN`, `BRA`). Keep `DERIVED.REAL_POLICY_RATE` at `direction = +1`.
- **Do NOT pair `inflation (-1)` with `real_policy_rate (+1)` inside `monetary_policy`:** Combining them double-counts `-CPI` (`rate - 2·CPI`) and halves the weight on `real_policy_rate`'s `+0.644` signal with `inflation`'s weak `+0.100` correlation.
- **Do NOT remove `DERIVED.QEDS_EXT_DEBT_PCT_GDP`:** Removing `QEDS` previously dropped every Indebtedness metric (`p.4` `0.576 -> 0.508`, `p.151` `0.539 -> 0.457`, `2026` `0.487 -> 0.376`); it is the #1 standalone public predictor (`0.685` on `p.4`, `0.549` on `p.151`).
- **Do NOT switch `indebtedness_gauge` from `75/25` to `50/50` while `monetary_policy` is rate-only:** Reverting to `50/50` *before* fixing `monetary_policy` improves `p.4 Indebtedness` (`0.601 -> 0.661`) but drops `p.151` (`0.524 -> 0.426`). Only re-test `50/50` after `monetary_policy` and `debt_levels_and_flow` are redesigned with non-rate signals.

#### Root Causes in `monetary_policy` (`rho = 0.187` vs `p151_ea`, `0.643` vs `p4_indebt`)
1. **Single low-coverage series (`DERIVED.REAL_POLICY_RATE`, `direction = +1`):**
   - `3b` computes `DERIVED.REAL_POLICY_RATE = BIS.CBPOL.POLICY_RATE_END - CPI` (~38 central banks + 21 EA members) separately from `DERIVED.MFS_REAL_RATE` (which fails S-2 at `64.35% < 69.17%`). Consequently, `indebtedness_gauge` across `UNIVERSE` suffers **`54.9%` mean `imputed_share`** (`0.625` median).
   - Even inside `DALIO_35`, **`ARE` (`#1` on `p.151` at `+5.2`) and `SGP` are missing in `2023`** and rely on KNN (`ARE = +1.019`, `SGP = +0.928`). Combining `BIS.CBPOL.POLICY_RATE_END` with `IMF.MFS_IR_POLICY_RATE` and `IMF.MFS_IR_MONEY_MARKET_RATE` brings `UNIVERSE` S-2 coverage to `100%`, **but still misses `ARE` and `SGP` in `2023`** unless `IMF.MFS_IR_LENDING_RATE` / `FR.INR.LEND` or a non-rate macro signal is included.
2. **Extreme 2023 inflation/rate shock clipping:**
   - High-inflation / ZIRP anomalies clip `TUR` and `ARG` at `-4.50` (`POL = -1.853`, `HUN = -2.211`) and `BRA` (`+4.336`) / `RUS` (`+4.50`) at `+4.50`.
3. **Missing easing-headroom / growth-capacity signal:**
   - Inspecting the residual `(p4_indebt - 0.65 * p4_debt_burden)` places fast-growing, under-leveraged EMs at the top (`IDN +1.145`, `IND +0.805`, `RUS +0.500`, `ZAF +0.270`) and indebted/low-growth DMs at the bottom (`DEU -2.220`, `KOR -1.390`, `SGP -1.160`, `CHE -1.130`, `NLD -0.900`, `JPN -0.715`).
   - Verified `2023` correlations: `NY.GDP.MKTP.KD.ZG` (`+1`) correlates `0.611` (`p4_ind`) and `0.468` (`p151_ea`), and `FR.INR.RINR` (`n=18`, S-2 flagged at `68.39%`) correlates `0.724` (`p4_ind`) / `0.520` (`p151_unadj`), vs `DERIVED.REAL_POLICY_RATE` (`0.203` `p151_ea`, `0.404` `p151_unadj`).

#### Root Causes in `debt_levels_and_flow` (`0.536` vs `p151_ea`, `0.520` vs `p4_ind`, `0.731` vs `p4_db`)
- **Strong core debt-stock signals:** `-(BIS.TC.G + BIS.TC.P)` (`p4_ind = 0.627`, `p151_unadj = 0.696`), `DERIVED.QEDS_EXT_DEBT_PCT_GDP` (`p4_ind = 0.685`, `p151_ea = 0.549`, `p151_unadj = 0.634`), `BIS.TC.G.PCT_GDP` (`p4_db = 0.624`), `IMF.GGXWDG_NGDP` (`p4_db = 0.596`, `p151_ea = 0.571`), `IMF.GGXWDN_NGDP` (`p4_db = 0.690`, `n=27`).
- **Dilution from equal `0.125` weighting of weak/inverted components:**
  - `debt_service` (`GC.XPN.INTP.RV.ZS`, `-1`): **`-0.251`** (`p4_ind`) / **`-0.184`** (`p151_unadj`) — ZIRP-era DMs report artificially low interest/revenue despite large debt stocks while EMs pay higher nominal coupons.
  - `budget_balance` (`-0.073` `p4_ind`, `+0.411` `p4_db`) and `current_account` (`-0.081` `p4_ind`, `+0.374` `p4_db`).
  - `debt_growth_minus_income` (`-0.043` `p4_db`, `+0.371` `p4_ind`) — raw 5y `BIS.TC.N` level delta rewards post-crisis DM deleveraging (`NLD`) and penalizes Asian credit deepening (`KOR`).
- **`SGP` sovereign-asset distortion:** `BIS.TC.G.PCT_GDP` scores `SGP` at `-3.717` (gross debt issued for CPF/reserves management), while `SGP`’s net debt (`IMF.GGXWDN_NGDP = +0.915`) is un-observed in `2023` (KNN-imputed).

---

### 3.3 Investing (`p.166 = 0.639`, `p.4 = 0.705`)

1. **Shared `cost_tilt:0.35` under-weights cost-of-capital arbitrage:**
   - In Dalio’s report (p.158, p.166), `Investing` (`25%` of `what_you_pay_vs_what_you_get`) gives capital-scarce developing economies a strong cost-of-capital arbitrage advantage (`IND +3.6`, `IDN +2.6`, `CHN +1.6`, `ZAF +1.4`, `THA +1.3`, `BRA +1.0`) while capital-rich DMs sit at the bottom (`USA -0.6`..`NOR -1.2`).
   - Currently in `6a`, `_resid_mode()` forces `investing` to share `WYP_COST_RESID_MODE = "cost_tilt:0.35"` with `working_hard`. At `k = 0.35`, `BRA (-1.069)`, `ZAF (-0.770)`, and `COL (-0.481)` remain negative.
   - `working_hard` already aligns strongly at `k = 0.35` (`0.881`), whereas decoupling `investing` and raising its `cost_tilt` sharply improves `Investing` (`2023` sweep):
     - `ols`: `p.166 = 0.313` | `p.4 = 0.479` *(failed; do not reintroduce)*
     - `cost_tilt:0.0` (unadjusted / `none`): `p.166 = 0.204` | `p.4 = 0.424` *(failed; do not reintroduce)*
     - `cost_tilt:0.35` *(current)*: `p.166 = 0.715` (pre-KNN) / `0.639` (post-KNN) | `p.4 = 0.786`
     - `cost_tilt:0.50`: `p.166 = 0.832` | `p.4 = 0.876`
     - `cost_tilt:0.65`: `p.166 = 0.883` | `p.4 = 0.892`
2. **Component profile & excluded alternatives:**
   - Current `2023` component correlations (`p166` / `p4`): `capital_productivity = 0.631/0.515`, `capital_stock_growth = 0.619/0.738`, `income_volatility (+1) = 0.390/0.311` *(already fixed to `+1` in `5b`; Dalio p.158 explicitly reports `+14%` growth correlation for Income Volatility vs `-21%` for Inflation Volatility—do **not** flip back to `-1`)*, `investment_pct_gdp = 0.340/0.430`, `inflation_volatility (-1) = 0.277/0.475`, `household_savings_rate (NY.GNS.ICTR.ZS) = 0.230/0.482`.
   - **Do NOT promote `OECD.HH_SAVINGS_RATE` over `NY.GNS.ICTR.ZS`:** Although `OECD.HH_SAVINGS_RATE` passes S-2 (`35` countries, `76.38%` w_cov, `r_s = 0.632` vs `NY.GNS.ICTR.ZS` in `2023`), it was intentionally kept as last-resort fallback in `5b` because promoting it would force KNN imputation across ~195 non-OECD countries (`IND`, `IDN`, `CHN`, `BRA`, `ZAF`, `SAU`, `ARG`). Decoupling `investing`'s `cost_tilt` (`~0.50–0.65`) while keeping `NY.GNS.ICTR.ZS` primary is cleaner.

---

### 3.4 Resource Allocation Efficiency (`p.4 RAE = 0.581`)

Per Report Appendix p.133, RAE measures: (a) chronically high unemployment, (b) whether debt growth generates commensurate income growth, (c) labor-market rigidity, and (d) ease of getting loans. Current `2023` component breakdown:
- `SL.UEM.TOTL.ZS` (`0.30` wt): **`+0.611`** (`r = +0.484`)
- `SL.UEM.1524.ZS` (`0.30` wt): **`+0.594`** (`r = +0.396`)
- `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH` (`0.25` wt): **`-0.136`** (`r = +0.004`) — actively harmful.
- `OECD.EPL` (`0.15` wt): **`+0.411`** (`r = +0.449`), observed for only `25/35` `DALIO_35` (`15/23` `p.4`). Heavy skewness clips `USA` and `CAN` at `+4.50` (`TUR = -3.34`, `NLD = -3.04`, `ITA = -2.93`) and KNN-imputes `SGP` (`#1` in Dalio at `+2.1`) to **`-0.225`**.
- **Excluded / Problematic OECD-Only Inputs (Do Not Reintroduce):**
  - **Do NOT reintroduce `OECD.UNEMP_LONGTERM_SHARE` (or keep `OECD.EPL`):** `OECD.UNEMP_LONGTERM_SHARE` (`n = 17` OECD-only) was intentionally removed from RAE in `test_dalio_gauges.md` and replaced with global `SL.UEM.1524.ZS` because OECD-only labor metrics force KNN imputation across major non-OECD powers (`CHN`, `IND`, `IDN`, `SGP`, `SAU`, `BRA`, `RUS`). For the same reason, `OECD.EPL` should be dropped rather than retained or reweighted upward.
- **Verified global alternatives:**
  - `DERIVED.CAPITAL_PRODUCTIVITY` (`10y mean GDP growth / investment % GDP`, already in `df_master`): **`+0.462`** (`r = +0.482`, `n = 23`).
  - `FS.AST.PRVT.GD.ZS` (Domestic credit to private sector % GDP — ease of getting loans, already in `df_master`; identical concept to `WIPO.IN.4.1.2` at `0.334` raw): **`+0.448`** (`r = +0.510`, `n = 21` pre-KNN).
  - `WIPO.IN.1.3.1` (*Policies for doing business*, if ingested for Culture): **`+0.649`** raw vs `p4_rae` (`n = 23`).
- Dropping `debt_growth_minus_income` and `OECD.EPL` in favor of equal-weighted `unemployment + youth_unemployment + DERIVED.CAPITAL_PRODUCTIVITY + FS.AST.PRVT.GD.ZS` lifts `p.4 RAE` from `0.581 -> 0.660` (`r = 0.550`) pre-KNN (with further testing needed on post-KNN fill and weights, or adding `WIPO.IN.1.3.1` if appropriate).

---

### 3.5 Wealth & Values Gap (`p.4 WVG = 0.616`)

Per Report Appendix p.133, WVG combines (a) wealth/income inequality (`top 1%`, `top 10%`, `GINI`) and (b) political/values split (`legislature ideological split`), placing high-inequality/values-gap states like `SAU (-2.9)`, `ZAF (-2.7)`, `MEX (-2.4)`, `SGP (-2.1)`, `RUS (-2.0)` at the bottom. Current `2023` breakdown (`1/7` each):
- All 5 objective inequality measures align cleanly: `WID.TOP1_WEALTH = 0.730`, `WID.TOP10_WEALTH = 0.671`, `WID.TOP10_INCOME = 0.635`, `WID.TOP1_INCOME = 0.632`, `SI.POV.GINI = 0.425` (`20/35` raw in `2023`, `31/35` post-Step-1 ffill; identical to `PIP.GINI`).
- **`VDEM.v2cacamps` (*Political polarization*) is near-noise (`rho = 0.122`, `r = 0.112`):** It measures partisan electoral division, rating autocratic/non-competitive states as low-polarization (`SAU = +1.431`, `SGP = +0.709`) while penalizing `ARG (-1.450)` and `FRA (-0.674)`. Fallback `VDEM.v2smpolsoc` also provides no valid alignment.
- `VDEM.v2xeg_eqdr` (*Equal distribution of resources*) contributes modestly (`rho = 0.377`, `r = 0.340`).
- **Ablation verified:** Dropping `polarization` raises `p.4 WVG` from `0.616 -> 0.685` (`r = 0.747`); keeping only the 5 objective inequality metrics gives **`0.704` (`r = 0.771`)**.

---

### 3.6 Happiness Index (`p.2 = 0.663`, `pearson_z = 0.765`)

1. **Missing 3 of 5 Report Appendix pillars (`77.5%` Dalio weight):**
   - Report Appendix p.136 specifies: `22.5%` Share Reported Happy, `22.5%` Daily Enjoyment, `22.5%` Life Satisfaction (`1–10`), `22.5%` Good Social Support Network, and `10.0%` Suicide Rate.
   - `fetch_whr()` fails on Table 2.1 URLs and falls back to `WHR26_Data_Figure_2.1.xlsx`, yielding **only `WHR.LIFE_LADDER`** (`2011–2025`). Although `5b` includes `_s2_pass`-gated hooks for `WHR.POSITIVE_AFFECT` and `WHR.SOCIAL_SUPPORT`, both remain absent from `df_full`, leaving `5b` running `90% WHR.LIFE_LADDER + 10% WHO.SUICIDE_RATE`.
   - *Trap to avoid (Do Not Use):* `WHR26_Data_Figure_2.1.xlsx` includes `"Explained by: Social support"`, which is a GDP-confounded regression contribution correlating only **`0.261`** with `p2_happy` — do **not** map it to `WHR.SOCIAL_SUPPORT`.
2. **Verified public source (OWID Integrated Values Surveys):**
   - **URL:** `https://ourworldindata.org/grapher/share-of-people-who-say-they-are-happy.csv?v=1&csvType=full&useColumnShortNames=true` (HTTP 200; columns are lowercase `['entity', 'code', 'year', 'happy']`).
   - **S-2 & Coverage:** `113` `UNIVERSE` countries, `34/35` `DALIO_35`, `weighted_cov_% = 94.68%`, `weighted_recent_% = 84.93%`, **`latest_yr = 2022`** (passes S-2 at `CURRENT_YEAR = 2026`). Covers `21/23` `p2_happy` sovereigns at `2023` (missing `SAU`, `ZAF`).
   - **Performance:** Alone correlates `0.698` (`n=21`) vs `p2_happy`. Blending `0.45 * WHR.LIFE_LADDER + 0.45 * OWID_HAPPY + 0.10 * (-WHO.SUICIDE_RATE)` (with standard weight renormalization for `SAU`/`ZAF`) lifts `p.2 Happiness` from **`0.663 -> 0.735`** (`pearson_z = 0.773 -> 0.823` across all `23`; `0.795` / `0.872` on `21` common).
   - **S-2 Boundary Caveat:** Because `latest_yr = 2022` sits exactly on `STALE_BEFORE = CURRENT_YEAR - 4 = 2022`, `5b` **must** gate this indicator behind `if _s2_pass(...)` so it automatically falls back to `0.90 / 0.10` if `CURRENT_YEAR >= 2027` without a newer survey wave.

---

## 4. Verified Non-Issues (Do Not Alter)

- **`p.6 Per Capita Competitiveness (%)` (`rho = 0.502`):** In the report, the Part 1 Per Capita Competitiveness table (`SGP 86%, KOR 81%, RUS 78%, MEX 76%, IND 66%, DEU 57%, USA 42%`) is a fundamentally different construct/ranking from `p.4 Competitiveness (Z)` (`IND +2.4, IDN +1.6, TUR +1.1, CHN +1.0, USA -0.4, DEU -0.8`). Our `strength_determinants/competitiveness` (`@what_you_pay_vs_what_you_get`) aligns strongly with `p.4 Competitiveness (Z)` (**`rho = 0.879`, `pearson_z = 0.946`**) and `p.159` (**`0.932`**) and should not be tuned toward `p.6`.
- **`p.4 Internal Conflict (Z)` (`rho = 0.669`, `r = 0.740`, `n = 9`):** Only 9 countries appear in the report table; alignment is already solid with GDELT/Cline Center skipped (`HEAVY`/`MANUAL_DOWNLOAD`).

---

## 5. Recommended Implementation Sequence & Guardrails

1. **Priority 1 — Culture (`RoL`, `Bur`, `Corr`, `Sav`) + `ols_spline` (highest downstream ROI across `Culture`, `Productivity`, `GPW`, `CmpT`):**
   - *[ingest]* Add `fetch_wjp()` (`2019..CURRENT_YEAR`, normalizing trailing dots on factor prefixes `2.1`, `2.4`, `6.3`, `7.5`, `7.6`), and extend `fetch_wipo_gii()` to fetch `2022–2025` from `tind.wipo.int` and parse `WIPO.IN.1.3.1` and `WIPO.IN.1.3.2` (plus `IN.1.1.2`/`IN.1.2.2` if desired, bearing in mind they wrap WGI) by `NUM` + `SCORE`.
   - *[prep]* Register new codes in `CORE_AND_PROBE_CANDIDATES` (`5a`), replace the weak V-Dem/WGI fallbacks in `5b`, enrich `Savoring` with `SL.TLF.CACT.MA.ZS` / `WIPO.IN.1.3.2`, and switch institutional Culture pillars (`corruption`, `bureaucracy`, `rule_of_law`) in `6a` (`_resid_mode`) to `"ols_spline"`.
2. **Priority 2 — Indebtedness & Monetary Policy (`p.151`, `p.4 Indebt`, `GPW`):**
   - *[prep]* Fix `monetary_policy` coverage and construct (e.g., unifying `BIS.CBPOL` + `IMF.MFS_IR_*` in `3b` and/or incorporating growth/inflation easing-headroom and `ARE`/`SGP` coverage), trim/reweight `debt_levels_and_flow` dilution (`debt_service`, `debt_growth_minus_income`, `SGP` gross vs net debt), and only test `75/25` vs `50/50` after `monetary_policy` is redesigned beyond rate levels.
3. **Priority 3 — Targeted Structural Fixes (`Investing`, `RAE`, `WVG`, `Happiness`):**
   - *[ingest]* Add OWID `share-of-people-who-say-they-are-happy` (`happy` column).
   - *[prep]* Decouple `investing`’s `cost_tilt` (`~0.50–0.65`) from `working_hard` (`0.35`) in `6a`; replace `debt_growth_minus_income` + `OECD.EPL` in `RAE` (`DERIVED.CAPITAL_PRODUCTIVITY` + `FS.AST.PRVT.GD.ZS` / `WIPO.IN.1.3.1`); drop/replace `VDEM.v2cacamps` in `WVG`; add `_s2_pass`-gated OWID Happy to `happiness_comps` (`5b`); update `APPENDIX_WEIGHTS` (`7b`) and `PRUNED_GAP_PROVENANCE` (`7a`) so all `V-1` checks remain green.

### Anti-Regression Guardrail (Previously Tested / Excluded Ideas — Do Not Reintroduce)
| Excluded Idea | Affected Gauge | Why Excluded / Empirical Impact |
| :--- | :--- | :--- |
| `nominal_policy_rate (-1)` or `real_policy_rate (-1)` | `Indebtedness` | Severe ranking inversion (`p.4` `0.254` / `0.015` in `2023`; `-0.151` / `-0.209` in `2026`). |
| `inflation (-1)` paired with `real_policy_rate (+1)` | `Monetary Policy` | Double-counts `-CPI` (`rate - 2·CPI`) and halves `real_policy_rate`'s `+0.644` signal. |
| Removing `DERIVED.QEDS_EXT_DEBT_PCT_GDP` | `Debt Levels & Flow` | Drops all Indebtedness metrics (`0.576 -> 0.508` on `p.4`; `0.539 -> 0.457` on `p.151`). |
| `50/50` split under rate-only `monetary_policy` | `Indebtedness` | Drops `p.151` from `0.524 -> 0.426`. |
| Whitelisting `IC.BRE.*` (`BREADY_CANDIDATES`) in S-2 | `Culture: Bur / RoL` | `52.73%` coverage `< 69.17%` fence; zero `2023` data; forces `2023 -> 2024` regime jump. |
| `"ols_quad"` / `"ols_target_quad"` residualization | `Culture` | Fragile extrapolation/clamping across `250` sovereigns; prefer `"ols_spline"`. |
| `rmode="none"` (`cost_tilt:0.0`) or `rmode="ols"` | `Investing` / `Working Hard` | Strips EM cost arbitrage (`p.166 = 0.204` / `0.313`). |
| Promoting `OECD.HH_SAVINGS_RATE` over `NY.GNS.ICTR.ZS` | `Investing` | Forces KNN imputation on ~195 non-OECD countries (`IND`, `IDN`, `CHN`, `BRA`, etc.). |
| `OECD.UNEMP_LONGTERM_SHARE` (or keeping `OECD.EPL`) | `Resource Alloc. Eff.` | OECD-only coverage forces KNN imputation across non-OECD powers (`SGP`, `CHN`, `IND`). |
| WHR `"Explained by: Social support"` | `Happiness` | GDP-confounded regression term (`rho = 0.261` vs `p2_happy`). |