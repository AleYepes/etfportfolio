# Sovereign Country Gauge Methodology Manual

## 1. Purpose and Scope

This document defines the methodology for computing sovereign country gauges across macroeconomic, institutional, structural-power, forward-growth, and population well-being dimensions.

* **Universe:** All sovereign ISO-3166-1 alpha-3 economies globally (~250 entities). Supranational currency unions or regional aggregates (such as the Eurozone, `EUR`) are **not** scored as standalone entities; member states are scored individually.
* **Unified Output Scale:** Every indicator, sub-gauge, and composite gauge is expressed on a cross-sectional **0–100 percentile rank scale** (`0` = lowest-performing country in that year's cross-section; `100` = highest-performing country). No z-scores, standard-deviation bands, or percentage-point GDP growth forecasts are emitted.
* **Declarative Weights:** Exact component, determinant, sub-gauge, and `size_share` weights are **not** specified in this manual; they live exclusively in declarative code configuration (e.g., `RAY_DALIO_GAUGE_TREES` and companion static dictionaries). This manual governs the conceptual architecture, normalization heuristics, data-lifecycle rules, and mathematical transformations applied to those dictionaries.

---

## 2. Pipeline Architecture & Package Boundaries

The system is organized into three logically distinct stages aligned to repository package boundaries:

1. **`ingest` (Raw Bronze Layer):**
   * Responsible solely for fetching raw external datasets across the full global sovereign universe (~250 countries) and persisting standardized `(country_code, indicator_code, year, value, source, is_projection)` records.
   * **Strict Isolation Rule:** `ingest` must **never** depend on downstream `silver` or `gold` tables (such as `silver.observations`). Fetching all ~250 countries upstream ensures bronze ingestion remains decoupled from current database/portfolio country coverage.
2. **`prep` (Screening, Cleaning, Calibration & Scoring):**
   * Owns all analytical transformations from raw series to gold gauge scores: derived-series construction, observation-weighted data-quality screening, active tree resolution, bounded temporal filling, cross-sectional KNN imputation, income-stage calibration, percentile ranking, and bottom-up tree aggregation.
3. **`qa / audit` (Quarantined Verification Layer):**
   * Holds reference benchmarks, historical source-provenance logs, and regression assertions purely for validation and documentation. It must not sit on the production runtime path.

---

## 3. Gauge Taxonomy & Conceptual Architecture

The model evaluates countries across standalone structural gauges and two headline composite frameworks: **Headline Empire Strength** and **Future Growth Prospects**.

### 3.1 Dual-View Mechanics: `Total` vs. `Quality Only`
Gauges that mix absolute national scale with size-independent capability tag each leaf component with `kind="size"` or `kind="intensity"` (and declare a nominal `size_share` in the tree dictionary):
* **`Total` View:** Combines `size` and `intensity` components according to the node's declarative `size_share` weights. Where a gauge sets `size_share = 1.0` (meaning its `Total` score measures pure absolute scale, as in `trade` and `reserve_currency`), `intensity` components carry zero weight in `Total` while remaining active for `Quality Only`.
* **`Quality Only` View:** Evaluates **only** `kind="intensity"` components (renormalized to sum to `1.0` across the node's intensity components, independent of `size_share`), stripping out raw population and economic-size advantages so small, highly developed economies can be compared directly against large powers.
  * Applies to all size-tagged determinants inside `strength_determinants` (`economic_output`, `financial_center`, `reserve_currency`, `military`, `innovation_and_technology`, `trade`, `education`) as well as standalone size-tagged gauges (`infrastructure_and_investment`, `geology`).
  * **No `Quality Only` View for `competitiveness`:** Because cost competitiveness is inherently relative rather than scale-driven, it has no `Quality Only` split and is excluded from the `Empire Quality Only` composite.

### 3.2 Headline Empire Strength (`strength_determinants`)
Aggregates eight core power determinants into an overall **Empire Total** score and an **Empire Quality Only** score (spanning the seven determinants that possess `intensity` components):
1. **`economic_output`:** PPP-adjusted real economic output (`size`) and PPP GDP per capita (`intensity`). Nominal USD GDP is intentionally excluded from output strength.
2. **`financial_center`:** Capital-market depth and cross-border intermediation—equity market capitalization, equity turnover, international debt securities outstanding, cross-border banking claims, and OTC FX turnover (`size`), paired with market capitalization to GDP and market turnover ratio (`intensity`).
3. **`reserve_currency`:** Global monetary hegemony across official FX reserve holdings (`IMF.COFER_SHARE`), global FX turnover shares, and international debt currency shares (`size`), paired with GDP-scaled currency shares (`share / NGDPD`, `intensity`) to measure reserve status punching weight relative to domestic economic size.
4. **`military`:** Absolute military expenditure, nuclear warhead stockpiles, and any active military-personnel series passing quality screening (`size`), paired with per-capita equivalents (`intensity`).
5. **`innovation_and_technology`:** Absolute R&D spending, researcher headcount, resident patents, and royalty receipts (`size`), paired with R&D % of GDP, researchers per million, patents per capita, and broad innovation indices (`intensity`).
6. **`trade`:** Total goods-and-services exports and merchandise exports (`size`), paired with exports per capita (`intensity`, evaluated exclusively in the `Quality Only` view).
7. **`education`:** Secondary and primary enrollment totals and top-500 university counts (`size`), paired with international test performance (`PISA`), mean years of schooling, tertiary enrollment, secondary completion, education spending % of GDP, and top-100 universities per capita (`intensity`).
8. **`competitiveness`:** Linked via `@reference` exclusively to `productivity_gauge/what_you_pay_vs_what_you_get`. It intentionally excludes `culture` and `infrastructure_and_investment` to prevent double-counting overlapping sub-gauges inside the composite.

### 3.3 Future Growth Prospects (`future_growth`)
Models 10-year forward real GDP growth capacity by blending **expected output-per-worker growth** (driven by `productivity_gauge` and `indebtedness_gauge`) with **forward 10-year working-age population growth** (`DERIVED.WORKING_AGE_GROWTH_FWD10`):
* **`productivity_gauge`:** Split into two structural pillars:
  * **`what_you_pay_vs_what_you_get`:** Captures value-for-money in labor and capital across four sub-leaves:
    * *Cost- and quality-adjusted education* (educational quality and attainment calibrated against per-capita income/cost; no standalone `cost_proxy` term is added).
    * *Cost-adjusted labor productivity* (real output per worker calibrated against per-capita income/cost; no standalone `cost_proxy` term is added).
    * *Working hard* (weekly hours worked combined with inverse 10-year forward change in age-dependency ratio).
    * *Investing* (fixed investment % of GDP, national/household savings rate, trailing capital productivity, capital stock growth, and inverse trailing income and inflation volatility).
  * **`culture`:** Captures six behavioral and institutional drivers of productivity, all evaluated **relative to countries of similar income**:
    * *Corruption* (transparency and public-sector corruption/bribery/favoritism controls).
    * *Bureaucracy* (active business-entry/regulatory efficiency and government effectiveness via World Bank B-READY and WGI).
    * *Rule of law* (predictable laws, property rights, and judicial/contract enforcement via V-Dem, WGI, and B-READY).
    * *Savoring life vs. achieving* (observed work-intensity outcomes).
    * *Innovation* (R&D % of GDP, researchers per million, patents per capita, trademarks per capita, new business registrations per capita, and royalty payments % of GDP).
    * *Self-sufficiency* (hours worked, male labor force participation, effective retirement age, and inverse government transfers/outlays).
* **`indebtedness_gauge`:** Split into two balance-sheet and monetary pillars:
  * **`debt_levels_and_flow`:** Government and private non-financial debt % of GDP, 5-year debt-growth-minus-income-growth, fiscal balance % of GDP, current account balance % of GDP, interest service % of revenue, and net government debt % of GDP.
  * **`monetary_policy`:** Derived **real policy interest rate** (`policy_rate - inflation`, inverted so lower real rates reflect easier monetary conditions) paired with **inflation stability** (`inflation`, inverted so excessive/destabilizing inflation is penalized rather than rewarded).

### 3.4 Standalone Institutional, Endowment, & Well-Being Gauges
* **`infrastructure_and_investment`:** Fixed capital formation, electricity generation, and air passenger/freight volume (`size`), alongside investment % of GDP, savings % of GDP, maritime port connectivity, and internet penetration (`intensity`).
* **`resource_allocation_efficiency`:** Headline unemployment, long-term unemployment share, debt-growth-vs-income-growth, and labor-market rigidity (plus active credit-access indicators if passing quality screening).
* **`geology`:** Land area, total energy production, and cereal/food production (`size`), alongside energy self-sufficiency (`production / consumption`) and net exports of fuel, agriculture, food, and metals as `% of GDP` (`intensity`).
* **`character_determination_civility`:** Weekly hours worked, male labor force participation, effective retirement age, and inverse government transfer payments.
* **`governance_rule_of_law`:** WGI Rule of Law, WGI Control of Corruption, V-Dem Rule of Law, and V-Dem Corruption (inverted).
* **`acts_of_nature`:** Inverse climate vulnerability, disaster readiness (ND-GAIN), and inverse active rolling multi-year natural-disaster deaths/affected per capita (EM-DAT via OWID).
* **`internal_conflict`:** Social mobilization/protests, physical violence protections, internal armed-conflict deaths per capita, and strike days/counts per capita (or per working-age person).
* **`wealth_values_gap`:** Gini coefficient, top 1% and top 10% income and wealth shares (all inverted), equal resource distribution, and inverse political polarization.
* **`health_index`:** Life expectancy, inverse undernourishment, universal health service coverage, inverse child mortality, inverse homicide rate, inverse displaced population share, inverse PM2.5 pollution, safely managed drinking water, and basic sanitation.
* **`happiness_index`:** Maintained as a standalone well-being gauge driven by active annual population life-evaluation surveys (`WHR.LIFE_LADDER`, plus any active sub-dimensions passing quality screening).

### 3.5 Explicit Scope Exclusions
* **External Conflict (pairwise):** Descoped permanently; bilateral country-pair conflict indices do not map onto a single-country cross-sectional model.

---

## 4. Denominator & Unit Normalization Principles

Outside explicit `kind="size"` blocks (which intentionally measure absolute national scale), **every component across the entire tree** must obey one of three globally consistent denominator heuristics prior to residualization and ranking:

1. **Population (`per capita`) — Human, Social, Talent, Disaster, and Physical-Output Scale:**
   Used when an indicator scales naturally with headcount or measures intensity per citizen:
   * *Examples:* GDP per capita, exports per capita (`trade` Quality Only), military spend and personnel per capita, patents per capita, trademarks per capita, new business registrations per capita, researchers per million, top-100 universities per capita, armed-conflict deaths per capita, strike counts and days lost per capita (or per working-age person), natural-disaster deaths/affected per capita, homicide per 100k, and displaced share of population.
   * *Strict Enforcement:* Raw country totals (such as armed-conflict deaths, strike counts/days, and patent, trademark, or new-business counts inside `culture/innovation`) must **never** enter non-`size` leaves un-normalized; they are divided by population (`SP.POP.TOTL`) during derived-series construction.
2. **Nominal GDP (`% of GDP`) — Macroeconomic Allocation, Balance Sheets, Financial Depth & Dollar Flows:**
   Used when a numerator is a financial stock, balance-sheet exposure, or monetary/royalty dollar flow relative to domestic economic capacity:
   * *Examples:* Government and private debt % of GDP, budget and current account balances % of GDP, R&D and education expenditure % of GDP, investment and savings % of GDP, government outlays % of GDP, market capitalization % of GDP, resource net exports % of GDP, royalty flows % of GDP (`BM.GSR.ROYL.CD / NY.GDP.MKTP.CD`), and **`reserve_currency` `Quality Only`** (currency shares divided by nominal GDP `NGDPD`).
3. **Domain-Specific Natural Ratios & Scale-Free Indices:**
   Used when a metric already has an intrinsic domain denominator or is inherently bounded/unitless:
   * *Examples:* Real GDP per worker (`RGDPO / EMP`), equity turnover ratio (`Traded Value / Market Cap`), debt interest service (`Interest / Gov Revenue`), capital productivity (`GDP Growth / Investment % GDP`), energy self-sufficiency (`Energy Production / Consumption`), real policy rates, inflation, 5-year debt-growth-minus-income-growth, weekly hours worked, labor force participation, effective retirement age, dependency-ratio change, unemployment rates, PISA test scores, V-Dem institutional indices, TI CPI, B-READY scores, ND-GAIN indices, WHR Cantril Ladder, and Gini coefficients.

---

## 5. Data Lifecycle: Dynamic Horizon, Screening & Tree Resolution

### 5.1 Dynamic Rolling Date Windows
All scoring windows run from `YEAR_FLOOR` up to dynamically computed upper boundaries based on the execution year (`current_year`), with no hardcoded release dates:
* **Target Reporting Horizon:** `TARGET_END_YEAR = current_year - 1` (e.g., `2025` when executing in `2026`).
* **Projection Cutoff:** `PROJ_FROM = current_year`. Long-range future economic forecasts (`>= current_year`) are excluded from historical scoring, while `current_year - 1` preliminary estimates (such as IMF WEO near-term estimates) are permitted where official national accounts lag. *(Demographic series used to build `DERIVED.WORKING_AGE_GROWTH_FWD10` and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` may read forward UN/WB population projections up to `TARGET_END_YEAR + 10`.)*
* **Strict Recency Cutoff:** `STALE_BEFORE = TARGET_END_YEAR - 3`. Any series failing to maintain rankable cross-sectional actuals at or after `STALE_BEFORE` is automatically rejected as `DISCONTINUED`. Fixed historical snapshots and frozen multi-year releases are dropped rather than carried forward indefinitely, and replaced with actively maintained semantic equivalents where available.

### 5.2 Observation-Weighted Quality Screening (`OBS_WEIGHTS`)
* Screening runs inside `prep` using empirical country observation weights (`OBS_WEIGHTS`) derived from `silver.observations`. Because database holdings follow a steep Pareto distribution across countries, weighting coverage by `OBS_WEIGHTS` ensures core investable markets carry proportional weight in assessing whether an indicator is viable, rather than letting microstates distort coverage percentages.
* **Screen Criteria:** Each candidate indicator is evaluated over its **eligible** country set (excluding `INELIGIBLE` countries from the denominator) on (a) `weighted_cov_%`, (b) `weighted_recent_%` (at `>= STALE_BEFORE`), and (c) `rankable_recent` (having at least `MIN_CROSS_SECTION` eligible reporting countries in at least one year `>= STALE_BEFORE`). Series falling below statistical outlier fences ($\text{median} - 3 \times \text{IQR}$) or failing `rankable_recent` are automatically flagged `DISCONTINUED` (if `latest_actual_year < STALE_BEFORE`) or `LOW_COVERAGE` and excluded.

### 5.3 Active Tree Resolution (No Dead Probes or Permanent Gaps)
* **Pruned Production Tree:** Permanent empty placeholders (for proprietary, manual-download, computationally out-of-scope, or permanently excluded concepts) and failing ad-hoc web scrapers are excluded from the live production tree and runtime ingestion. Source-provenance and gap history are tracked strictly in `qa / audit` metadata.
* **Priority-Tier Resolution:** Where a component defines ordered alternatives (`exact` > `substitute_source` > `proxy_concept`), the resolver deterministically selects the highest-priority live series that clears the quality screen. If all alternatives for a component fail screening, the component is dropped and surviving sibling weights inside that leaf/sub-gauge are renormalized proportionally.

### 5.4 Structural Ineligibility (`INELIGIBLE`) & Euro Area Reserve Attribution (Option A)
Certain metrics require special structural treatment rather than naive missing-value imputation:

* **Euro Area Reserve-Currency Attribution (Option A — GDP-Weighted `EUR` Allocation):**
  * Supranational `EUR` remains excluded from the sovereign universe as a standalone row. Instead, active Euro Area membership `{iso3: accession_year}` is determined dynamically by year (`y >= accession_year`, combining `country_converter` `EURO` metadata with ECB `EXR` currency termination dates).
  * In years before a country's Eurozone accession (`y < accession_year`), and for all non-Eurozone countries, sovereigns receive their own national/legacy currency share (or `0.0` for non-issuers) directly on `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE`.
  * For active Euro Area members (`y >= accession_year`), `EUR`'s global reserve-currency shares (`IMF.COFER_SHARE_EUR_BLOC`, `BIS.FX_TURNOVER_SHARE_EUR_BLOC`, `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`) are dynamically apportioned across active members in proportion to nominal USD GDP:
    $$\text{share}_{c, y} = \text{EUR\_share}_y \times \frac{\text{GDP}_{c, y}}{\sum_{k \in \text{EA}(y)} \text{GDP}_{k, y}}$$
    This prevents double-counting `EUR`, preserves sovereign scale differentiation in `ResT` (`DERIVED.RES_*_SHARE`), and yields the shared Eurozone-wide reserve intensity in `ResQ` ($\text{share}_{c, y} / \text{GDP}_{c, y} = \text{EUR\_share}_y / \sum_{k \in \text{EA}(y)} \text{GDP}_{k, y}$ via `DERIVED.RES_*_PCT_GDP`).
  * Accordingly, active Euro Area members are **not** masked in `INELIGIBLE` and receive observed, non-`NaN` `ResT`, `ResQ`, `Empire Total`, and `Empire Quality Only` scores.
* **Landlocked Maritime Connectivity (`LANDLOCKED`):**
  * Landlocked sovereign states are structurally ineligible for maritime shipping connectivity and receive `NaN` on `UNCTAD.LSCI` (`INELIGIBLE = {"UNCTAD.LSCI": LANDLOCKED}`).

---

## 6. Temporal Filling, Imputation, Calibration & Scoring Engine

After tree resolution, `prep` processes the surviving live indicator panels (alongside auxiliary non-projection series used for KNN conditioning) through a strict five-step sequence for each consecutive year from `YEAR_FLOOR` to `TARGET_END_YEAR`:

### Step 1: Bounded Temporal Filling (Per Country-Indicator)
* **Internal Linear Interpolation:** Gaps strictly inside a country's observed `[first_year, last_year]` span are linearly interpolated across the full interior gap without a length limit (`limit_area="inside"`), so multi-year gaps between real observations do not become `NaN` holes for Step 2.
* **Bounded Forward Carry-Forward:** Trailing lags after a country's last observed year are carried forward **up to a maximum of 3 years**.
* **No Backward Extrapolation:** Values prior to a country's first observed year are never extrapolated backward.
* Every cell populated natively or by Step 1 is marked as **natively observed/temporally filled** (not synthetic imputation).

### Step 2: Cross-Sectional KNN Imputation, Zero-Data Gating & Structural Masking
* **Pre-Residualization Timing & Expanded Feature Pool:** KNN imputation runs *after* Step 1 and *before* Step 3 (income-stage calibration and ranking). The cross-sectional KNN feature pool uses all clean, preprocessed non-projection series—excluding intermediate `*_EUR_BLOC` helpers, superseded raw reserve-share inputs, and near-exact concept duplicates ($|r| > 0.999$)—so orthogonal macro, demographic, energy, and labor variables inform distance matching without double-weighting redundant feeds.
* **Cross-Section & Non-Synthetic Observation Gate:** For every indicator-year that clears the cross-sectional observability floor (`>= MIN_CROSS_SECTION` post-Step-1 non-`NaN` countries in that year), missing values are imputed in standardized feature space (with `log1p` transformation for non-negative skewed series where skewness $> 2.0$, and post-imputation clipping to `[orig_min, orig_max]`). Entities with fewer than `min_non_synth_obs` (`10`) non-synthetic observations in year $y$ (typically zero-GDP/zero-population micro-territories) are excluded from KNN donor/target imputation and have **all** resolved indicators—including `SYNTHETIC_ZERO_CODES` (`ARWU.*`, `FAS.NUCLEAR_STOCKPILE`, and `DERIVED.RES_*` / raw reserve-share series)—masked to `NaN` in year $y$ prior to ranking so zero-data territories never emit fabricated composite scores. *(Gating relies solely on per-country-year non-synthetic indicator counts, never on `silver.observations` weights.)*
* **Structural Re-Masking:** Immediately after KNN completes, all `INELIGIBLE` cells (`LANDLOCKED` port connectivity on `UNCTAD.LSCI`) are **re-masked to `NaN`** so geographically impossible attributes are never fabricated.
* **Mask Preservation:** A boolean provenance mask records which `(country, indicator, year)` cells were natively observed/temporally filled versus KNN-imputed.

### Step 3: Hybrid Income-Stage & Value-for-Money Calibration
Before percentile ranking, two calibration transformations restore relative cost- and income-stage economics inside `productivity_gauge` without introducing z-scores or discrete income-bucket boundaries:

1. **Value-for-Money Cost-Ratio Log (`what_you_pay_vs_what_you_get`):**
   * Inside `education_cost_quality_adj` (quality/`PISA` and attainment/years of schooling) and `labor_productivity_cost_adj` (real output per worker), value-for-money is modeled without any standalone `cost_proxy` component.
   * For each year, each metric $Y_i$ is lower-clipped (`clip_lower = 0.5` for attainment, `1e-6` otherwise) and expressed as a log ratio relative to nominal GDP per capita $\text{NGDPDPC}_i$ (for countries with valid $\text{NGDPDPC}_i$ and cross-section $\ge \text{MIN\_CROSS\_SECTION}$):
     $$\text{cost\_ratio\_log}_i = \ln\left(\max(Y_i, \text{clip\_lower})\right) - \ln(\text{NGDPDPC}_i)$$
   * Ranking `cost_ratio_log` captures whether workers deliver superior education quality, attainment, or output per worker **relative to their nominal income/cost level**, avoiding raw denominator dominance or rich-country score cancellation.
2. **Income-Stage OLS Residualization (`working_hard`, `investing`, `culture`):**
   * To evaluate behavioral, investment, and cultural drivers relative to countries of similar income smoothly without step discontinuities, each component inside `working_hard`, `investing`, and all six `culture` leaves is regressed cross-sectionally via OLS (in metric level $Y_i$) against $\ln(\text{NGDPDPC}_i)$ each year (with 1%/99% outlier winsorization during slope fitting).
   * The resulting OLS residuals $\hat{\varepsilon}_i = Y_i - (\hat{\alpha} + \hat{\beta}\ln(\text{NGDPDPC}_i))$ replace the raw indicator values prior to ranking.
   * **No Double-Adjustment:** The two value-for-money cost-ratio leaves (`education_cost_quality_adj` and `labor_productivity_cost_adj`) are excluded from this second residualization pass.
3. **Unresidualized Global Indicators:** All remaining gauges (`strength_determinants` excluding `competitiveness`, `indebtedness_gauge`, `health_index`, `happiness_index`, `infrastructure_and_investment`, `resource_allocation_efficiency`, `geology`, `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, and `wealth_values_gap`) proceed directly to Step 4 using their properly normalized levels.

### Step 4: Cross-Sectional Percentile Ranking
* For every indicator-year with at least `MIN_CROSS_SECTION` non-`NaN` post-calibration countries (after applying component `direction` `+1` or `-1`), values are converted to average-tie percentile ranks:
  $$\text{score}_{i,t} = \frac{\text{rank}(x_{i,t}) - 1}{n_t - 1} \times 100$$
* `INELIGIBLE` cells and zero-data micro-territories below `min_non_synth_obs` remain `NaN` and are excluded from $n_t$. Indicator-years below `MIN_CROSS_SECTION` remain `NaN`.
* Post-calibration ranked counts ($n_t$) are recorded per `(indicator_code, calib_mode, year)` in `rank_support` so reported support counts match `component_scores` identically across `none`, `ols`, and `cost_ratio_log` modes.

### Step 5: Bottom-Up Aggregation & Provenance Accounting
* Component scores aggregate upward through leaves, intermediate nodes, `@reference` links, and top-level gauges (including `future_growth`'s declarative blend of `productivity_gauge`, `indebtedness_gauge`, and `DERIVED.WORKING_AGE_GROWTH_FWD10`) using weighted averages over non-`NaN` nodes (`num / den`), ensuring `INELIGIBLE` exclusions (such as `LANDLOCKED` on `UNCTAD.LSCI`) drop cleanly from a country's denominator. Under Option A, active Euro Area members carry full non-`NaN` `reserve_currency` scores in both `Empire Total` and `Empire Quality Only`.
* `Quality Only` views execute the exact same bottom-up aggregation restricted strictly to `kind="intensity"` components across size-tagged nodes (ignoring `size_share` and renormalizing intensity weights to sum to `1.0`).
* Every output row in `node_scores` reports two distinct data-backing fields alongside `score` (each propagated bottom-up using the same node weights over eligible active components):
  * **`weight_present`:** Fraction of active eligible node weight backed by **natively observed, linearly interpolated, or boundedly carried-forward** values (excluding KNN-imputed cells).
  * **`imputed_share`:** Fraction of active eligible node weight filled by **KNN imputation**.

---

## 7. QA, Provenance & Regression Boundary

The `qa / audit` section remains strictly decoupled from production execution (`ingest` and `prep`) and preserves:
* The historical source-provenance catalog (documenting why non-public, proprietary, or manual-download conceptual inputs are absent from the live automated pipeline).
* Automated structural assertions (weight-sum locks, `@reference` resolution checks, and denominator consistency checks).
* Empirical Spearman rank-correlation regression checks against historical reference benchmarks to flag unintended drift whenever new series or replacements enter the live tree.