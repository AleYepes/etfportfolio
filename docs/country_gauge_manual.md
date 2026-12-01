# Sovereign Country Gauge Methodology Manual

## 1. Purpose and Scope

This document defines the methodology for computing sovereign country gauges across macroeconomic, institutional, structural-power, forward-growth, and population well-being dimensions.

* **Universe:** All **238 sovereign ISO-3166-1 alpha-3 economies** globally (derived from `country_converter` ISO3 codes minus `UNIVERSE_EXCLUDE`, which strips supranational aggregates such as `EUR`, Antarctica `ATA`, `VAT`, and minor uninhabited/non-sovereign statistical territories). Supranational currency unions are **not** scored as standalone entities; member states are scored individually.
* **Dual Output Scales:** Every indicator, leaf, sub-gauge, composite gauge, `Quality Only` view, and `Empire Quality Only` score is emitted simultaneously on two standardized cross-sectional scales:
  1. **Percentile Rank (`score`, `0–100`):** Cross-sectional average-tie percentile rank (`0` = lowest-performing country in that year's cross-section; `100` = highest-performing country).
  2. **Standardized Z-Score (`score_z`):** Cross-sectional standardized score ($\mu \approx 0, \sigma \approx 1$) computed with skew-safe preprocessing, winsorized moment estimation, tail clipping (`[-4.5, +4.5]`), and bottom-up node re-standardization.
  * Percentage-point GDP growth forecasts are not emitted.
* **Declarative Weights:** Exact component, determinant, sub-gauge, and `size_share` weights are **not** specified in this manual; they live exclusively in declarative code configuration (`RAY_DALIO_GAUGE_TREES` and companion static dictionaries such as `EMPIRE_RAW`). This manual governs the conceptual architecture, normalization heuristics, data-lifecycle rules, and mathematical transformations applied to those dictionaries.

---

## 2. Pipeline Architecture & Package Boundaries

The system is organized into three logically distinct stages aligned to repository package boundaries:

1. **`ingest` (Raw Bronze Layer):**
   * Responsible solely for fetching raw external datasets across the full 238-country sovereign universe and persisting standardized `(country_code, indicator_code, year, value, source, is_projection)` records.
   * **Strict Isolation Rule:** `ingest` must **never** depend on downstream `silver` or `gold` tables (such as `silver.observations`). Fetching the full sovereign universe upstream ensures bronze ingestion remains decoupled from current database/portfolio country coverage.
2. **`prep` (Screening, Cleaning, Calibration & Scoring):**
   * Owns all analytical transformations from raw series to gold gauge scores: derived-series construction, observation-weighted data-quality screening, active tree resolution, bounded temporal filling, cross-sectional KNN imputation, income-stage calibration, dual percentile-rank and Z-score computation, and bottom-up tree aggregation.
3. **`qa / audit` (Quarantined Verification Layer):**
   * Holds reference benchmarks, historical source-provenance logs, structural invariant assertions, and regression tests purely for validation and documentation. It must not sit on the production runtime path.

---

## 3. Gauge Taxonomy & Conceptual Architecture

The model evaluates countries across standalone structural gauges and two headline composite frameworks: **Headline Empire Strength** and **Future Growth Prospects**.

### 3.1 Dual-View Mechanics: `Total` vs. `Quality Only`
Gauges that mix absolute national scale with size-independent capability tag each leaf component with `kind="size"` or `kind="intensity"` (and declare a nominal `size_share` in the tree dictionary):
* **`Total` View:** Combines `size` and `intensity` components according to the node's declarative `size_share` weights. Where a gauge sets `size_share = 1.0` (meaning its `Total` score measures pure absolute scale, as in `trade` and `reserve_currency`), `intensity` components carry zero weight in `Total` while remaining active for `Quality Only`.
* **`Quality Only` View:** Evaluates **only** `kind="intensity"` components (renormalized to sum to `1.0` across the node's intensity components, independent of `size_share`), stripping out raw population and economic-size advantages so small, highly developed economies can be compared directly against large powers.
  * Applies to all size-tagged determinants inside `strength_determinants` (`economic_output`, `financial_center`, `reserve_currency`, `military`, `innovation_and_technology`, `trade`, `education`) as well as standalone size-tagged gauges (`infrastructure_and_investment`, `geology`).
  * **No `Quality Only` View for `competitiveness`:** Because cost competitiveness is inherently relative rather than scale-driven, it has no `Quality Only` split and is excluded from the `Empire Quality Only` composite.
  * Both `score` (`0–100`) and `score_z` are computed for `Quality Only` gauges and `Empire Quality Only`.

### 3.2 Headline Empire Strength (`strength_determinants`)
Aggregates eight core power determinants into an overall **Empire Total** score and an **Empire Quality Only** score (spanning the seven determinants that possess `intensity` components):
1. **`economic_output`:** PPP-adjusted real economic output (`IMF.PPPGDP` / `NY.GDP.MKTP.PP.KD`, `size`) and PPP GDP per capita (`IMF.PPPPC` / `NY.GDP.PCAP.PP.KD`, `intensity`). Nominal USD GDP is intentionally excluded from output strength.
2. **`financial_center`:** Capital-market depth and cross-border intermediation—equity market capitalization (`CM.MKT.LCAP.CD`), equity turnover (`CM.MKT.TRAD.CD`), international debt securities outstanding (`BIS.DEBT_SEC.OUTSTANDING`), cross-border banking claims (`BIS.LBS.CROSSBORDER_CLAIMS`), and OTC FX turnover (`BIS.FX_TURNOVER_VALUE`) (`size`), paired with market capitalization to GDP (`CM.MKT.LCAP.GD.ZS`) and market turnover ratio (`CM.MKT.TRNR`) (`intensity`). Proprietary city rankings (`GFCI`) and private venture-capital series (`VC`) are omitted.
3. **`reserve_currency`:** Global monetary hegemony across official FX reserve holdings (`DERIVED.RES_COFER_SHARE`), global FX turnover shares (`DERIVED.RES_FX_SHARE`), and international debt currency shares (`DERIVED.RES_DEBT_SHARE`) (`size`, `size_share = 1.0`), paired with GDP-scaled currency shares (`share / (GDP_USD / 1e9)`, `DERIVED.RES_*_PCT_GDP`, `intensity`) to measure reserve status punching weight relative to domestic economic size. Non-issuers explicitly receive `0.0` on both share and GDP-scaled intensity series.
4. **`military`:** Absolute military expenditure (`MS.MIL.XPND.CD`) and nuclear warhead stockpiles (`FAS.NUCLEAR_STOCKPILE`, zero-filled for non-nuclear states) (`size`), paired with military expenditure per capita (`DERIVED.PER_CAPITA.MS.MIL.XPND.CD`, `intensity`). *(Note: `MS.MIL.TOTL.P1` is ingested in bronze WDI data for reference/conditioning but is not currently wired into the live `military` leaf; proprietary/manual Global Firepower indices are excluded.)*
5. **`innovation_and_technology`:** Absolute R&D spending (`DERIVED.ABS.RD_SPEND_USD`), researcher headcount (`DERIVED.ABS.RESEARCHERS`), resident patents (`IP.PAT.RESD`), and royalty receipts (`BX.GSR.ROYL.CD`) (`size`), paired with R&D % of GDP, researchers per million, patents per capita, and WIPO GII score (`WIPO.GII_SCORE`) (`intensity`).
6. **`trade`:** Total goods-and-services exports and merchandise exports (`size`, `size_share = 1.0`), paired with exports per capita (`intensity`, evaluated exclusively in the `Quality Only` view).
7. **`education`:** Secondary and primary enrollment totals (`SE.SEC.ENRL`, `SE.PRM.ENRL`) and ARWU top-500 university counts (`ARWU.TOP500_COUNT`, zero-filled across the universe) (`size`), paired with international test performance (`DERIVED.PISA_MEAN`, with HCI/UIS fallback), mean years of schooling (`HDR.MYS` fallback after Barro-Lee `BAR.SCHL.25UP` failed recency), tertiary enrollment, upper-secondary attainment, education spending % of GDP, and ARWU top-100 universities per capita (`intensity`).
8. **`competitiveness`:** Linked via `@reference` exclusively to `productivity_gauge/what_you_pay_vs_what_you_get`. It intentionally excludes `culture` and `infrastructure_and_investment` to prevent double-counting overlapping sub-gauges inside the composite. Methodologically, this aligns with the cost/value `Competitiveness` reading in Dalio's Part 1 table rather than Appendix p. 135's broader `Competitiveness Culture Investment Total` column.

### 3.3 Future Growth Prospects (`future_growth`)
Models 10-year forward real GDP growth capacity as a weighted score blend of **forward 10-year working-age population growth** (`DERIVED.WORKING_AGE_GROWTH_FWD10`) and **expected output-per-worker growth** (`growth_per_worker`, blending `productivity_gauge` and `indebtedness_gauge`). Unlike Dalio's report—which sums percentage-point forecasts ($\hat{g}_{\text{GDP}} = \hat{g}_{\text{WA}} + \hat{g}_{\text{worker}}$) and applies a country-specific historical error-adjustment offset—the local engine combines standardized scores directly without country-specific error offsets.

* **`productivity_gauge`:** Split into two structural pillars:
  * **`what_you_pay_vs_what_you_get`:** Captures value-for-money in labor and capital across four sub-leaves:
    * *Cost- and quality-adjusted education* (`quality` via PISA mean and `attainment` via mean years of schooling, calibrated via `cost_ratio_log` against `NGDPDPC`; cohort-level wage data lacks a public global API, and no standalone `cost_proxy` term is added).
    * *Cost-adjusted labor productivity* (`PWT.RGDPO_PER_WORKER` calibrated via `cost_ratio_log` against `NGDPDPC`; no standalone `cost_proxy` term is added).
    * *Working hard* (weekly hours worked combined with inverse 10-year forward change in age-dependency ratio; paid vacation days lack a public global route and are omitted).
    * *Investing* (fixed investment % of GDP, national/household savings rate, trailing 10-year capital productivity, capital stock growth `PWT.RKNA_GROWTH`, and inverse trailing 10-year income and inflation volatility).
  * **`culture`:** Captures six behavioral and institutional drivers of productivity, all evaluated **relative to countries of similar income** via OLS residualization:
    * *Corruption* (TI CPI and V-Dem public-sector theft, irregular payments, and impartial-administration indices).
    * *Bureaucracy* (World Bank B-READY `IC.BRE.*` indicators are wired at the `exact` tier and monitored by quality screening, deterministically falling back to WGI `RQ.EST` and `GE.EST` while B-READY Round 1/2 global coverage remains below dynamic screening fences).
    * *Rule of law* (V-Dem predictable/transparent laws `VDEM.v2cltrnslw` and B-READY Dispute Resolution / WGI Rule of Law `RL.EST` fallback; `VDEM.v2xcl_prpty` is intentionally excluded due to empirical negative residual correlation with the reference benchmark).
    * *Savoring life vs. achieving* (because World Values Survey items require manual download and are omitted, this leaf currently resolves 100% to observed weekly hours `ILO.HOURS_WEEKLY_MALE`, creating an intentional overlap with `working_hard`, `self_sufficiency`, and `character_determination_civility`).
    * *Innovation* (R&D % of GDP and researchers per million as `inputs`, paired with patents per capita, royalty payments % of GDP `BM.GSR.ROYL.CD / GDP`, new business registrations per capita, new business density, trademarks per capita, and WIPO GII top-level domains per thousand population 15–69 `WIPO.NEW_MAJOR_WEBSITES` as `outputs`; GEM entrepreneurship surveys are omitted).
    * *Self-sufficiency* (weekly hours worked, male labor force participation, effective retirement age, and inverse government transfers, outlays, and employment protection rigidity `OECD.EPL`; discontinued collective bargaining coverage and low-coverage minimum-wage-ratio feeds are pruned by screening with surviving sibling weights renormalized).
* **`indebtedness_gauge`:** Split into two balance-sheet and monetary pillars:
  * **`debt_levels_and_flow`:** Government and private non-financial debt % of GDP (`BIS.TC.G/P` with IMF/WDI fallbacks), 5-year debt-growth-minus-income-growth, fiscal balance % of GDP, current account balance % of GDP, interest service % of revenue, net government debt % of GDP, and gross external debt % of GDP (`DERIVED.QEDS_EXT_DEBT_PCT_GDP`). Proprietary sovereign credit ratings and foreign-held debt shares are omitted.
  * **`monetary_policy`:** Three live inverted components—central bank policy rate (`BIS.CBPOL.POLICY_RATE_END`, with Euro Area `XM` broadcast), derived **real policy interest rate** (`policy_rate - inflation`), and **inflation stability** (`IMF.PCPIPCH`)—after pruning low-coverage lending rates and broad-money growth.

### 3.4 Standalone Institutional, Endowment, & Well-Being Gauges
* **`infrastructure_and_investment`:** Fixed capital formation USD, electricity generation, and air passenger/freight volume (`size`), alongside investment % of GDP, savings % of GDP, maritime port connectivity (`UNCTAD.LSCI`), internet penetration, and logistics performance (`LP.LPI.OVRL.XQ`) (`intensity`). Discontinued rail and legacy WDI shipping series are pruned by screening.
* **`resource_allocation_efficiency`:** Headline unemployment, OECD long-term unemployment share, 5-year debt-growth-minus-income-growth, and OECD EPL labor-market rigidity.
* **`geology`:** Land area, total energy production, cereal production, and renewable freshwater resources (`size`), alongside energy self-sufficiency (`production / consumption`) and net exports of fuel, agriculture, food, and metals as `% of GDP` (`intensity`).
* **`character_determination_civility`:** Weekly hours worked, male labor force participation, effective retirement age, and inverse government transfer payments.
* **`governance_rule_of_law`:** WGI Rule of Law, WGI Control of Corruption, V-Dem Rule of Law, and V-Dem Corruption (inverted).
* **`acts_of_nature`:** Inverse ND-GAIN climate vulnerability, ND-GAIN disaster readiness, and inverse 5-year rolling natural-disaster mortality per 100k (`DERIVED.EMDAT_DISASTER_MORT_5Y_PC`, replacing discontinued COVID outcomes).
* **`internal_conflict`:** V-Dem mobilization/protests, V-Dem physical violence protections (positive), UCDP internal armed-conflict deaths per capita, and ILO strike days lost and strike counts per working-age person.
* **`wealth_values_gap`:** Gini coefficient, WID top 1% and top 10% income and wealth shares (all inverted), V-Dem equal resource distribution, and inverse V-Dem political polarization.
* **`health_index`:** Life expectancy, inverse undernourishment, WHO UHC essential health service coverage, inverse child mortality, inverse homicide rate, inverse displaced population share, inverse PM2.5 pollution, safely managed drinking water, and basic sanitation.
* **`happiness_index`:** Driven 100% by active annual population life-evaluation surveys (`WHR.LIFE_LADDER`), as published WHR Figure 2.1 workbooks currently omit sub-dimensions (`WHR.POSITIVE_AFFECT`, `WHR.SOCIAL_SUPPORT`) and `SH.STA.SUIC.P5` fails recency screening (`2021`).

### 3.5 Explicit Scope Exclusions
* **External Conflict (pairwise):** Descoped permanently; bilateral country-pair conflict indices do not map onto a single-country cross-sectional model.
* **Cycle Wrapper Composites & Top-Level Average:** Dalio's Part 1 wrapper nodes (`Economic/Financial Position`, `Debt Burden`, `Expected Growth`, `Internal Order`, `External Order`, and the 4-pillar `Average` Z-score) are omitted as standalone tree nodes; their underlying determinants are promoted directly to top-level trees.

---

## 4. Denominator & Unit Normalization Principles

Outside explicit `kind="size"` blocks (which intentionally measure absolute national scale), **every component across the entire tree** must obey one of three globally consistent denominator heuristics prior to calibration and dual scoring:

1. **Population (`per capita` or `per working-age person`) — Human, Social, Talent, Disaster, and Physical-Output Scale:**
   Used when an indicator scales naturally with headcount or measures intensity per citizen:
   * *Examples:* GDP per capita, exports per capita (`trade` Quality Only), military spend per capita, patents per capita, trademarks per capita, new business registrations per capita, researchers per million, top-100 universities per capita, armed-conflict deaths per capita, natural-disaster 5-year rolling deaths per 100k, homicide per 100k, and displaced share of population. Strike counts and strike days lost (`ILO.STRIKES_*`) are normalized by working-age population (`SP.POP.1564.TO`, with total population fallback).
   * *Population Fallback Parity:* Total population uses `SP.POP.TOTL` combined with `IMF.LP` (providing coverage for `TWN`), verified cross-sectionally by an automated unit-parity assertion (`0.98 < median < 1.02`).
   * *Strict Enforcement:* Raw country totals (such as armed-conflict deaths, strike counts/days, and patent, trademark, or new-business counts inside `culture/innovation`) must **never** enter non-`size` leaves un-normalized.
2. **Nominal GDP (`% of GDP`) — Macroeconomic Allocation, Balance Sheets, Financial Depth & Dollar Flows:**
   Used when a numerator is a financial stock, balance-sheet exposure, or monetary/royalty dollar flow relative to domestic economic capacity:
   * *Examples:* Government and private debt % of GDP, budget and current account balances % of GDP, R&D and education expenditure % of GDP, investment and savings % of GDP, government outlays % of GDP, market capitalization % of GDP, resource net exports % of GDP, royalty flows % of GDP (`BM.GSR.ROYL.CD / GDP_USD * 100`), and **`reserve_currency` `Quality Only`** (currency shares divided by `GDP_USD / 1e9`, preserving exact `0.0` where `out_share == 0.0`).
   * *USD GDP Fallback Parity:* Nominal USD GDP uses `IMF.NGDPD` combined with `NY.GDP.MKTP.CD`, verified via automated median parity assertion (`0.9 < median < 1.1`).
3. **Domain-Specific Natural Ratios, Rolling Windows & Scale-Free Indices:**
   Used when a metric already has an intrinsic domain denominator, rolling time-series transform, or bounded index scale:
   * *Examples:* Real GDP per worker (`PWT.RGDPO / PWT.EMP`), equity turnover ratio (`CM.MKT.TRNR`), debt interest service (`GC.XPN.INTP.RV.ZS`), 10-year rolling capital productivity (`mean GDP growth / mean investment % GDP`, `min_periods=8`), 10-year rolling GDP growth and inflation volatilities (`min_periods=8`), 5-year rolling EM-DAT disaster mortality (`min_periods=3`, after sparse-panel zero-filling when raw panel density `< 0.90`), within-source 5-year debt-growth-minus-income-growth (`shift(5)` computed independently inside `BIS.TC.N.PCT_GDP` and `FS.AST.PRVT.GD.ZS + IMF.GGXWDG_NGDP` prior to `combine_first`), energy self-sufficiency (`production / consumption`), real policy rates (`policy_rate - inflation`), CPI inflation, weekly hours worked, labor force participation, effective retirement age, 10-year forward dependency-ratio change, unemployment rates, PISA test mean, V-Dem institutional indices, TI CPI, B-READY scores, ND-GAIN indices, WHR Cantril Ladder, and Gini coefficients.

---

## 5. Data Lifecycle: Dynamic Horizon, Screening & Tree Resolution

### 5.1 Dynamic Rolling Date Windows
All scoring windows run from `YEAR_FLOOR` (`1950`) up to dynamically computed upper boundaries based on the execution year (`current_year`), with no hardcoded release dates:
* **Target Reporting Horizon:** `TARGET_END_YEAR = current_year - 1`.
* **Projection Cutoff:** `PROJ_FROM = current_year`. Long-range future economic forecasts (`>= current_year`) are excluded from historical scoring, while `current_year - 1` preliminary estimates (such as IMF WEO near-term estimates) are permitted where official national accounts lag. *(Demographic series used to build `DERIVED.WORKING_AGE_GROWTH_FWD10` and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` may read forward UN/WB population projections up to `TARGET_END_YEAR + 10`.)*
* **Strict Recency Cutoff:** `STALE_BEFORE = TARGET_END_YEAR - 3`. Any series failing to maintain rankable cross-sectional actuals at or after `STALE_BEFORE` is automatically rejected as `DISCONTINUED`.

### 5.2 Observation-Weighted Quality Screening (`OBS_WEIGHTS`)
* Screening runs inside `prep` using empirical country observation weights (`OBS_WEIGHTS`) derived from `silver.observations`. Because database holdings follow a steep Pareto distribution across countries, weighting coverage by `OBS_WEIGHTS` ensures core investable markets carry proportional weight in assessing indicator viability rather than letting microstates distort coverage percentages.
* **Screen Criteria:** Each candidate indicator is evaluated over its **eligible** country set (excluding `INELIGIBLE` countries from both reporting counts and `OBS_WEIGHTS` denominators) on:
  1. `weighted_cov_%` $\ge \text{median} - 3 \times \text{IQR}$,
  2. `weighted_recent_%` (at `>= STALE_BEFORE`) $\ge \text{median} - 3 \times \text{IQR}$,
  3. `rankable_recent`: at least `MIN_CROSS_SECTION` (`30`) eligible reporting countries in at least one year `>= STALE_BEFORE`, and
  4. `latest_actual_year >= STALE_BEFORE`.
* Series failing criterion 4 are flagged `DISCONTINUED`; remaining failures are flagged `LOW_COVERAGE` and excluded from live resolution.

### 5.3 Active Tree Resolution (No Dead Probes or Permanent Gaps)
* **Pruned Production Tree:** Permanent empty placeholders (for proprietary, manual-download, computationally out-of-scope, or permanently excluded concepts) and failing ad-hoc web scrapers are excluded from the live production tree and runtime ingestion. Source-provenance and gap history are tracked strictly in `qa / audit` metadata.
* **Priority-Tier Resolution:** Where a component defines ordered alternatives (`exact` > `substitute_source` > `proxy_concept`), the resolver deterministically selects the highest-priority live series that clears screening. If all alternatives for a component fail screening, the component is dropped and surviving sibling weights inside that leaf/sub-gauge are renormalized proportionally.

### 5.4 Structural Ineligibility (`INELIGIBLE`), Euro Area Rules & Synthetic Zeros
* **Euro Area Reserve-Currency Attribution (Option A — GDP-Weighted `EUR` Allocation):**
  * Supranational `EUR` remains excluded from the sovereign universe as a standalone row. Active Euro Area membership `{iso3: accession_year}` is determined dynamically by year (`y >= accession_year`, combining `country_converter` `EURO` metadata with ECB `EXR` currency termination dates).
  * In years before accession (`y < accession_year`), and for all non-Eurozone countries, sovereigns receive their own national/legacy currency share (or `0.0` for non-issuers) directly on `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE`.
  * For active Euro Area members (`y >= accession_year`), `EUR`'s global reserve-currency shares (`IMF.COFER_SHARE_EUR_BLOC`, `BIS.FX_TURNOVER_SHARE_EUR_BLOC`, `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`) are dynamically apportioned across active members in proportion to nominal USD GDP:
    $$\text{share}_{c, y} = \text{EUR\_share}_y \times \frac{\text{GDP}_{c, y}}{\sum_{k \in \text{EA}(y)} \text{GDP}_{k, y}}$$
    This prevents double-counting `EUR`, preserves sovereign scale differentiation in `ResT`, and yields the shared Eurozone-wide reserve intensity in `ResQ` (`DERIVED.RES_*_PCT_GDP`).
* **Euro Area Policy-Rate Broadcast:** For `BIS.CBPOL.POLICY_RATE_*`, the Euro Area (`XM`) policy rate from `1999` onward is broadcast exclusively to active Euro Area members (`y >= max(1999, accession_year)`) lacking a national policy-rate entry.
* **Landlocked Maritime Connectivity (`LANDLOCKED`):** Landlocked sovereign states are structurally ineligible for maritime shipping connectivity and receive `NaN` on `UNCTAD.LSCI` (`INELIGIBLE = {"UNCTAD.LSCI": LANDLOCKED}`).
* **Structural Zero-Filled Series (`SYNTHETIC_ZERO_CODES`):** Universe-wide structural zero-fills (`ARWU.TOP100_COUNT`, `ARWU.TOP500_COUNT`, `FAS.NUCLEAR_STOCKPILE`, and reserve-currency share / `% of GDP` series) are tracked separately so zero-data micro-territories cannot pass viability gates solely on structural zeros.

---

## 6. Temporal Filling, Imputation, Calibration & Dual Scoring Engine

After tree resolution, `prep` processes the surviving live indicator panels (alongside auxiliary non-projection series used for KNN conditioning) through a strict five-step sequence for each consecutive year from `YEAR_FLOOR` to `TARGET_END_YEAR`:

### Step 1: Bounded Temporal Filling (Per Country-Indicator)
* **Internal Linear Interpolation:** Gaps strictly inside a country's observed `[first_year, last_year]` span are linearly interpolated across the full interior gap without a length limit (`limit_area="inside"`), so multi-year gaps between real observations do not become `NaN` holes for Step 2.
* **Bounded Forward Carry-Forward:** Trailing lags after a country's last observed year are carried forward **up to a maximum of 3 years**.
* **No Backward Extrapolation:** Values prior to a country's first observed year are never extrapolated backward.
* Every cell populated natively or by Step 1 is marked as **natively observed/temporally filled** (not synthetic imputation).

### Step 2: Cross-Sectional KNN Imputation, Macro-Viability Gating & Structural Masking
* **Pre-Residualization Timing & Expanded Feature Pool:** KNN imputation (`KNNImputer(n_neighbors=5, weights="distance")`) runs *after* Step 1 and *before* Step 3. The feature pool retains `_INCOME_PROXY` and all clean, preprocessed non-projection series—excluding `KNN_EXCLUDE_CODES` (redundant raw `IMF.NGDPDPC` / `NY.GDP.PCAP.CD`, intermediate `*_EUR_BLOC` helpers, and superseded raw reserve shares) and near-exact concept duplicates (`|r| > 0.999` across pooled observations)—so orthogonal macro, demographic, energy, and labor variables inform distance matching without double-weighting redundant feeds.
* **Cross-Section, Non-Synthetic & Macro-Presence Gate:** For every indicator-year with at least `MIN_CROSS_SECTION` (`30`) post-Step-1 non-`NaN` countries, missing values are imputed in `ddof=0` standardized feature space (applying `log1p` to non-negative skewed series with `skew > 2.0`, and clipping imputed values to `[orig_min, orig_max]`). Entities lacking **either** `min_non_synth_obs` (`10`) non-synthetic observations **or** at least one natively observed/temporally-filled positive macro anchor (GDP or population) in year $y$ are excluded from KNN donor/target imputation and have **all** resolved indicators—including `SYNTHETIC_ZERO_CODES`—masked to `NaN` in year $y$ prior to calibration and scoring so zero-macro micro-territories never emit fabricated scores. *(Gating relies strictly on per-country-year indicator counts and macro presence, never on `silver.observations` weights.)*
* **Structural Re-Masking:** Immediately after KNN completes, all `INELIGIBLE` cells (`LANDLOCKED` port connectivity on `UNCTAD.LSCI`) are **re-masked to `NaN`** so geographically impossible attributes are never fabricated.
* **Mask Preservation:** A boolean provenance mask records which `(country, indicator, year)` cells were natively observed/temporally filled versus KNN-imputed.

### Step 3: Hybrid Income-Stage & Value-for-Money Calibration
Before cross-sectional scoring, two calibration transformations restore relative cost- and income-stage economics inside `productivity_gauge` without discrete income-bucket boundaries:

1. **Value-for-Money Cost-Ratio Log (`what_you_pay_vs_what_you_get`):**
   * Inside `education_cost_quality_adj` (quality/`PISA` and attainment/years of schooling) and `labor_productivity_cost_adj` (real output per worker), value-for-money is modeled without any standalone `cost_proxy` component.
   * For each year, each metric $Y_i$ is lower-clipped (`clip_lower = 0.5` for attainment, `1e-6` otherwise) and expressed as a log ratio relative to nominal GDP per capita $\text{NGDPDPC}_i$ (for countries with valid $\text{NGDPDPC}_i$ and cross-section $\ge \text{MIN\_CROSS\_SECTION}$):
     $$\text{cost\_ratio\_log}_i = \ln\left(\max(Y_i, \text{clip\_lower})\right) - \ln(\text{NGDPDPC}_i)$$
   * Scoring `cost_ratio_log` captures whether workers deliver superior education quality, attainment, or output per worker **relative to their nominal income/cost level**, avoiding raw denominator dominance or rich-country score cancellation.
2. **Income-Stage OLS Residualization (`working_hard`, `investing`, `culture`):**
   * To evaluate behavioral, investment, and cultural drivers relative to countries of similar income smoothly without step discontinuities, each component inside `working_hard`, `investing`, and all six `culture` leaves is regressed cross-sectionally via OLS (in metric level $Y_i$) against $\ln(\text{NGDPDPC}_i)$ each year (with 1%/99% outlier winsorization during slope fitting).
   * The resulting OLS residuals $\hat{\varepsilon}_i = Y_i - (\hat{\alpha} + \hat{\beta}\ln(\text{NGDPDPC}_i))$ replace the raw indicator values prior to scoring.
   * **No Double-Adjustment:** The two value-for-money cost-ratio leaves (`education_cost_quality_adj` and `labor_productivity_cost_adj`) are excluded from this second residualization pass.
3. **Unresidualized Global Indicators:** All remaining gauges (`strength_determinants` excluding `competitiveness`, `indebtedness_gauge`, `health_index`, `happiness_index`, `infrastructure_and_investment`, `resource_allocation_efficiency`, `geology`, `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, and `wealth_values_gap`) proceed directly to Step 4 using their properly normalized levels.

### Step 4: Dual Cross-Sectional Scoring (`score` and `score_z`)
For every `(indicator_code, calib_mode, year)` with at least `MIN_CROSS_SECTION` (`30`) non-`NaN` post-calibration countries:
1. **Percentile Rank (`score`, `0–100`):** On `directed = calibrated * direction`:
   $$\text{score}_{i,t} = \frac{\text{rank}(x_{i,t}) - 1}{n_t - 1} \times 100$$
2. **Standardized Z-Score (`score_z`):**
   * **Unsigned Skewness Transform:** When `calib_mode == "none"`, if the unsigned post-Step-2 vector is non-negative (`min >= 0`) and strongly right-skewed (`skew > 2.0`), apply `np.log1p` **before** multiplying by `direction` (`+1` or `-1`), ensuring inverted skewed series (e.g., mortality, conflict deaths, disaster deaths) receive the exact same tail compression as positive-direction series.
   * **Winsorized Moment Estimation & Tail Clipping:** After applying `direction`, fit the cross-sectional mean $\mu_t$ and standard deviation $\sigma_t$ (`ddof=0`) on `[1%, 99%]`-winsorized values so hyperinflation or isolated country shocks in a 238-country global panel do not compress the bulk of the distribution. Emit:
     $$\text{score\_z}_{i,t} = \text{clip}\left(\frac{x_{i,t} - \mu_t}{\sigma_t},\ -4.5,\ +4.5\right)$$
     (emitting `0.0` if $\sigma_t \le 10^{-12}$).
* `INELIGIBLE` cells and entities failing the Step 2 macro-viability gate remain `NaN` on both `score` and `score_z` and are excluded from $n_t$. Post-calibration ranked counts ($n_t$) are recorded per `(indicator_code, calib_mode, year)` in `rank_support`, matching `component_scores` identically across `none`, `ols`, and `cost_ratio_log` modes.

### Step 5: Bottom-Up Aggregation, Node Standardization & Provenance Accounting
* **Percentile Rank Aggregation (`score`):** Component `0–100` scores aggregate upward through leaves, intermediate nodes, `@reference` links, and top-level gauges using weighted averages over non-`NaN` nodes (`num / den`), ensuring `INELIGIBLE` exclusions (`LANDLOCKED` on `UNCTAD.LSCI`) drop cleanly from a country's denominator without re-ranking at intermediate nodes.
* **Z-Score Aggregation & Node Re-Standardization (`score_z`):** Component `score_z` values aggregate upward via the exact same weighted numerator/denominator (`num_z / den_z`). At every multi-component leaf (`len(components) > 1`) and every multi-child composite node (skipping pass-through `@reference` nodes), the aggregated cross-sectional vector is **re-standardized** per year (using the same `[1%, 99%]`-winsorized $(\mu_t, \sigma_t)$ fit and `[-4.5, +4.5]` clipping for years with $n_t \ge \text{MIN\_CROSS\_SECTION}$). Re-standardization prevents depth-driven variance shrinkage ($\sigma < 1$) across subtrees of unequal depth, ensuring declarative node weights (e.g., `25% / 75%` or `65% / 35%`) operate on comparable unit-variance inputs at every level of the hierarchy.
* **`Quality Only` Views:** Execute the exact same bottom-up `score` (`0–100`) and node-re-standardized `score_z` aggregation restricted strictly to `kind="intensity"` components across size-tagged nodes (ignoring `size_share` and renormalizing intensity weights to sum to `1.0`), feeding `Empire Quality Only`.
* **Provenance Accounting:** Every output row in `node_scores`, `quality_scores`, and `empire_quality` reports two distinct data-backing fields alongside `score` and `score_z` (propagated bottom-up using the same node weights over eligible active components):
  * **`weight_present`:** Fraction of active eligible node weight backed by **natively observed, linearly interpolated, or boundedly carried-forward** values (excluding KNN-imputed cells).
  * **`imputed_share`:** Fraction of active eligible node weight filled by **KNN imputation**.

---

## 7. QA, Provenance & Regression Boundary

The `qa / audit` section remains strictly decoupled from production execution (`ingest` and `prep`) and maintains:
* **Source-Provenance Ledger:** Full catalog of Appendix source feeds, documenting why proprietary, manual-download, discontinued, or computationally out-of-scope conceptual inputs are excluded from the live automated pipeline.
* **Hard Structural & Lifecycle Invariants:** Zero duplicate primary keys across bronze and master tables; zero non-projection observations past `TARGET_END_YEAR` and zero scored rows past `PROJ_FROM`; zero non-live `S-3` components; zero stale live series (`latest_actual_year < STALE_BEFORE`); Option A Euro Area reserve-share conservation and accession-gated policy-rate checks; zero scored `LANDLOCKED` port-connectivity rows; zero-macro entity exclusion verification; exact `rank_support` vs. `component_scores` count alignment; and strict provenance bounds (`weight_present + imputed_share <= 1.0`).
* **Expanded Empirical Regression Suite:** Validates both `score` (`0–100`) and `score_z` across all four benchmark surfaces in the 2024 Great Powers reference report (at both the `2023` report-era cut and `TARGET_END_YEAR`, plus a `DALIO_35` cohort pass with `min_cross_section=20` and KNN $k \in \{3, 5, 7\}$ sensitivity checks):
  1. **Part 1 Overview** (23 sovereigns: `Health Gauge`, `Happiness Gauge`, and 4-pillar `Average`),
  2. **Part 1 Current Readings Across Major Powers (Z-Score)** (23 sovereigns across all 8 Power Determinants, all 6 Additional Measures of Power, Productivity/Value/Culture sub-gauges including `Working Hard` and `Investing`, `Debt Burden`, Wellbeing, `Wealth/Values Gap`, and 9-sovereign `Internal Conflict`),
  3. **Part 1 Per Capita Reading & Appendix p. 135** (23 sovereigns across `Total` and `Quality Only` power tiers), and
  4. **Appendix Growth, Productivity & Culture Tables (pp. 146–182)** (35 sovereigns).
  * Rank-order agreement is measured via **Spearman $\rho$** on both `score` and `score_z`, while metric-scale alignment against Z-score reference tables is additionally measured via **Pearson $r$** and **MAE** on `score_z`.