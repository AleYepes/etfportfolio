# Sovereign Country Gauge Methodology Manual

## 1. Purpose and Scope

This document defines the methodology for computing sovereign country gauges across macroeconomic, institutional, structural-power, forward-growth, and population well-being dimensions.

* **Universe:** All **250 ISO-3166-1 alpha-3 countries and territories** globally derived from `country_converter` (`cc.data["ISO3"]`, without hardcoded `UNIVERSE_EXCLUDE` or `has_macro` exclusions). Supranational bloc identifiers (`BLOC_CODES = {"EUR", "XM"}`) are used strictly in raw bronze storage where external feeds publish currency-union aggregates and are expanded/removed in `prep`; supranational blocs are **never** scored as standalone entities. Entities lacking `>= 5` real non-synthetic base observations in a given year are gated out prior to KNN imputation and scoring.
* **Single Z-Score Spine & Derived Percentile Scale:** Every indicator, leaf, sub-gauge, composite gauge, `Quality Only` view, and `Empire Quality Only` score is aggregated strictly in standardized **`score_z`** space, with `0–100` **`score`** derived directly from each node's final `score_z`:
  1. **Standardized Z-Score (`score_z`):** Cross-sectional standardized score ($\mu \approx 0, \sigma \approx 1$) computed with uniform skew-safe `log1p` preprocessing, winsorized moment estimation, tail clipping (`[-4.5, +4.5]`), and bottom-up node re-standardization.
  2. **Derived Percentile Rank (`score`, `0–100`):** Cross-sectional average-tie percentile rank of that node's final `score_z` (`0` = lowest-performing country in that year's cross-section; `100` = highest-performing country). Percentile ranks are never aggregated independently across components or nodes, eliminating dual-pipeline divergence and top-end tail compression.
  * Percentage-point GDP growth forecasts are not emitted.
* **Declarative Weights:** Exact component, determinant, sub-gauge, and `size_share` weights are **not** specified in this manual; they live exclusively in declarative code configuration (`RAY_DALIO_GAUGE_TREES` and companion static dictionaries such as `EMPIRE_RAW`). This manual governs the conceptual architecture, normalization heuristics, data-lifecycle rules, and mathematical transformations applied to those dictionaries.

---

## 2. Pipeline Architecture & Package Boundaries

The system is organized into three logically distinct stages aligned to repository package boundaries:

1. **`ingest` (Raw Bronze Layer):**
   * Responsible solely for fetching raw external datasets across the full 250-entity `UNIVERSE` (plus raw `BLOC_CODES` `EUR`/`XM` rows where published by `imf_cofer`, `bis`, and `bis_fin`), trimmed to `year >= YEAR_FLOOR` (`2000`), and persisting standardized `(country_code, indicator_code, year, value, source, is_projection)` records.
   * **Strict Isolation Rule:** `ingest` must **never** depend on downstream `silver` or `gold` tables (such as `silver.observations`), and must **never** execute Euro Area accession attribution, ECB `XM` policy-rate broadcasting, reserve-currency non-issuer zero expansion, or `UCDP` conflict zero-filling. *(Existing sparse/non-occurrence zero-fills for `FAS.NUCLEAR_STOCKPILE`, `ARWU.*`, and `OWID.EMDAT_DISASTER_DEATHS` remain in their respective ingestors.)*
2. **`prep` (Screening, Cleaning, Calibration & Scoring):**
   * Owns all analytical transformations from raw series to gold gauge scores: Euro Area accession attribution (`Option A`), ECB `XM` policy-rate broadcasting, reserve-currency non-issuer zero initialization, `UCDP` publication-span zero-filling, `BLOC_CODES` removal, derived-series construction, observation-weighted data-quality screening (`S-2`), per-year global single-winner resolution (`S-3`), bounded temporal filling, expanded-feature KNN imputation (`min_non_synth_obs >= 5`), income-stage calibration, single-spine `score_z` aggregation with node re-standardization, derived `0–100` percentile ranking, and eligible-weight provenance accounting.
3. **`qa / audit` (Quarantined Verification Layer):**
   * Holds reference benchmarks, historical source-provenance logs, structural and single-spine monotonicity invariant assertions, and regression/sensitivity checks purely for validation and documentation. It must not sit on the production runtime path.

---

## 3. Gauge Taxonomy & Conceptual Architecture

The model evaluates countries across standalone structural gauges and two headline composite frameworks: **Headline Empire Strength** and **Future Growth Prospects**.

### 3.1 Dual-View Mechanics: `Total` vs. `Quality Only`
Gauges that mix absolute national scale with size-independent capability tag each leaf component with `kind="size"` or `kind="intensity"` (and declare a nominal `size_share` in the tree dictionary):
* **`Total` View:** Combines `size` and `intensity` components according to the node's declarative `size_share` weights. Where a gauge sets `size_share = 1.0` (meaning its `Total` score measures pure absolute scale, as in `trade`), `intensity` components carry zero weight in `Total` while remaining active for `Quality Only`.
* **`Quality Only` View:** Evaluates **only** `kind="intensity"` components (renormalized to sum to `1.0` across the node's intensity components, independent of `size_share`), stripping out raw population and economic-size advantages so small, highly developed economies can be compared directly against large powers.
  * Applies to the six size-tagged determinants inside `strength_determinants` that possess intensity components (`economic_output`, `financial_center`, `military`, `innovation_and_technology`, `trade`, `education`) as well as standalone size-tagged gauges (`infrastructure_and_investment`, `geology`).
  * **No `Quality Only` View for `competitiveness` or `reserve_currency`:** Because cost competitiveness is inherently relative and `reserve_currency` measures pure global reserve share scale (`ResT` only, without GDP-divided intensity ratios), neither has a `Quality Only` split and both are excluded from the `Empire Quality Only` composite.
  * Both `score_z` and derived `score` (`0–100`) are emitted for `Quality Only` gauges and `Empire Quality Only`.

### 3.2 Headline Empire Strength (`strength_determinants`)
Aggregates eight core power determinants into an overall **Empire Total** score and an **Empire Quality Only** score (spanning the **six** determinants that possess `intensity` components):
1. **`economic_output`:** PPP-adjusted real economic output (`IMF.PPPGDP` / `NY.GDP.MKTP.PP.KD`, `size`) and PPP GDP per capita (`IMF.PPPPC` / `NY.GDP.PCAP.PP.KD`, `intensity`). Nominal USD GDP is intentionally excluded from output strength.
2. **`financial_center`:** Capital-market depth and cross-border intermediation—equity market capitalization (`CM.MKT.LCAP.CD`), equity turnover (`CM.MKT.TRAD.CD`), international debt securities outstanding (`BIS.DEBT_SEC.OUTSTANDING`), cross-border banking claims (`BIS.LBS.CROSSBORDER_CLAIMS`), and OTC FX turnover (`BIS.FX_TURNOVER_VALUE`) (`size`), paired with market capitalization to GDP (`CM.MKT.LCAP.GD.ZS`) and market turnover ratio (`CM.MKT.TRNR`) (`intensity`). Proprietary city rankings (`GFCI`) and private venture-capital series (`VC`) are omitted.
3. **`reserve_currency` (`ResT` Only):** Global monetary hegemony measured strictly by currency shares across official FX reserve holdings (`DERIVED.RES_COFER_SHARE`), global FX turnover shares (`DERIVED.RES_FX_SHARE`), and international debt currency shares (`DERIVED.RES_DEBT_SHARE`). GDP-divided reserve intensity ratios (`ResQ` / `DERIVED.RES_*_PCT_GDP`) and `Quality Only` tagging are omitted so small Euro Area economies do not inherit artificial top-decile reserve-currency intensity. Non-issuers explicitly receive `0.0` (initialized in `prep`) and active Euro Area members receive GDP-weighted `EUR` shares.
4. **`military`:** Absolute military expenditure (`MS.MIL.XPND.CD`), nuclear warhead stockpiles (`FAS.NUCLEAR_STOCKPILE`, zero-filled for non-nuclear states), and—when clearing `S-2` screening—armed forces personnel (`MS.MIL.TOTL.P1`) (`size`), paired with military expenditure per capita (`DERIVED.PER_CAPITA.MS.MIL.XPND.CD`) and `_s2_pass`-gated armed forces personnel per capita (`DERIVED.PER_CAPITA.MS.MIL.TOTL.P1`) (`intensity`). *(Note: `MS.MIL.TOTL.P1` in WDI currently terminates at `2020` and is screened out as `DISCONTINUED` under `STALE_BEFORE = CURRENT_YEAR - 4` unless WDI resumes publication; proprietary/manual Global Firepower indices are excluded.)*
5. **`innovation_and_technology`:** Absolute R&D spending (`DERIVED.ABS.RD_SPEND_USD`), researcher headcount (`DERIVED.ABS.RESEARCHERS`), resident patents (`IP.PAT.RESD`), and royalty receipts (`BX.GSR.ROYL.CD`) (`size`), paired with R&D % of GDP, researchers per million, patents per capita, and WIPO GII score (`WIPO.GII_SCORE`, active from its `2024` release onward via per-year `S-3`) (`intensity`).
6. **`trade`:** Total goods-and-services exports and merchandise exports (`size`, `size_share = 1.0`), paired with exports per capita (`intensity`, evaluated exclusively in the `Quality Only` view).
7. **`education`:** Secondary and primary enrollment totals (`SE.SEC.ENRL`, `SE.PRM.ENRL`) and ARWU top-500 university counts (`ARWU.TOP500_COUNT`, zero-filled across the universe) (`size`), paired with international test performance (`DERIVED.PISA_MEAN`, with `UIS.CR3` fallback), mean years of schooling (`HDR.MYS` fallback after Barro-Lee `BAR.SCHL.25UP` failed recency), tertiary enrollment, upper-secondary attainment, education spending % of GDP, and ARWU top-100 universities per capita (`intensity`).
8. **`competitiveness`:** Linked via `@reference` exclusively to `productivity_gauge/what_you_pay_vs_what_you_get`. It intentionally excludes `culture` and `infrastructure_and_investment` to prevent double-counting overlapping sub-gauges inside the composite. Methodologically, this aligns with the cost/value `Competitiveness` reading in Dalio's Part 1 table rather than Appendix p. 135's broader `Competitiveness Culture Investment Total` column.

### 3.3 Future Growth Prospects (`future_growth`)
Models 10-year forward real GDP growth capacity as a weighted score blend of **forward 10-year working-age population growth** (`DERIVED.WORKING_AGE_GROWTH_FWD10`) and **expected output-per-worker growth** (`growth_per_worker`, blending `productivity_gauge` and `indebtedness_gauge`). Unlike Dalio's report—which sums percentage-point forecasts ($\hat{g}_{\text{GDP}} = \hat{g}_{\text{WA}} + \hat{g}_{\text{worker}}$) and applies a country-specific historical error-adjustment offset—the local engine combines standardized scores directly without country-specific error offsets.

* **`productivity_gauge`:** Split into two structural pillars:
  * **`what_you_pay_vs_what_you_get`:** Captures value-for-money in labor and capital across four sub-leaves:
    * *Cost- and quality-adjusted education* (`quality` via PISA mean/`UIS.CR3` and `attainment` via mean years of schooling, calibrated via `cost_ratio_log` against `NGDPDPC`; cohort-level wage data lacks a public global API, and no standalone `cost_proxy` term is added).
    * *Cost-adjusted labor productivity* (`PWT.RGDPO_PER_WORKER` calibrated via `cost_ratio_log` against `NGDPDPC`; no standalone `cost_proxy` term is added).
    * *Working hard* (weekly hours worked combined with inverse 10-year forward change in age-dependency ratio; paid vacation days lack a public global route and are omitted).
    * *Investing* (fixed investment % of GDP, global national savings rate prioritizing `NY.GNS.ICTR.ZS` / `IMF.NGSD_NGDP` ahead of `NY.GDS.TOTL.ZS` and narrow `OECD.HH_SAVINGS_RATE` fallback, trailing 10-year capital productivity, capital stock growth `PWT.RKNA_GROWTH`, and inverse trailing 10-year income and inflation volatility).
  * **`culture`:** Captures **five** behavioral and institutional drivers of productivity, all evaluated **relative to countries of similar income** via skew-safe OLS residualization (`savoring_life_vs_achieving` is omitted to avoid triple-counting `ILO.HOURS_WEEKLY_MALE`):
    * *Corruption* (TI CPI and V-Dem public-sector theft, irregular payments, and impartial-administration indices).
    * *Bureaucracy* (World Bank B-READY `IC.BRE.*` indicators are wired at the `exact` tier and monitored by quality screening, falling back to WGI `RQ.EST` and `GE.EST` in years where B-READY fails coverage or has not yet launched).
    * *Rule of law* (V-Dem predictable/transparent laws `VDEM.v2cltrnslw` and B-READY Dispute Resolution / WGI Rule of Law `RL.EST` fallback; `VDEM.v2xcl_prpty` is intentionally excluded due to empirical negative residual correlation with the reference benchmark).
    * *Innovation* (R&D % of GDP and researchers per million as `inputs`, paired with patents per capita, royalty payments % of GDP `BM.GSR.ROYL.CD / GDP`, new business registrations per capita, new business density, trademarks per capita, and WIPO GII top-level domains per thousand population 15–69 `WIPO.NEW_MAJOR_WEBSITES` as `outputs`; GEM entrepreneurship surveys are omitted).
    * *Self-sufficiency* (weekly hours worked, male labor force participation, effective retirement age, and inverse government transfers, outlays, and employment protection rigidity `OECD.EPL`; discontinued collective bargaining coverage and low-coverage minimum-wage-ratio feeds are pruned by screening with surviving sibling weights renormalized).
* **`indebtedness_gauge`:** Split into balance-sheet (`debt_levels_and_flow`) and monetary (`monetary_policy`) pillars, weighted predominantly toward balance-sheet debt metrics:
  * **`debt_levels_and_flow`:** Government and private non-financial debt % of GDP (`BIS.TC.G/P` with IMF/WDI fallbacks), 5-year debt-growth-minus-income-growth, fiscal balance % of GDP, current account balance % of GDP, interest service % of revenue, net government debt % of GDP, and gross external debt % of GDP (`DERIVED.QEDS_EXT_DEBT_PCT_GDP`). Proprietary sovereign credit ratings and foreign-held debt shares are omitted.
  * **`monetary_policy`:** Two non-canceling components—**inflation stability** (`IMF.PCPIPCH` / `FP.CPI.TOTL.ZG`, inverted: lower inflation = healthier) and **real policy interest rate** (`DERIVED.REAL_POLICY_RATE` / `DERIVED.MFS_REAL_RATE` / `FR.INR.RINR`, positive direction: higher positive real rate = monetary discipline & policy easing buffer). Nominal `policy_rate` is omitted from the live gauge (retained in `DERIVED_INPUTS` solely to construct `DERIVED.REAL_POLICY_RATE`) to prevent algebraic cancellation with `inflation`.

### 3.4 Standalone Institutional, Endowment, & Well-Being Gauges
* **`infrastructure_and_investment`:** Fixed capital formation USD, electricity generation, and air passenger/freight volume (`size`), alongside investment % of GDP, savings % of GDP, maritime port connectivity (`UNCTAD.LSCI`), internet penetration, and logistics performance (`LP.LPI.OVRL.XQ`) (`intensity`). Discontinued rail and legacy WDI shipping series are pruned by screening.
* **`resource_allocation_efficiency`:** Headline unemployment, OECD long-term unemployment share, 5-year debt-growth-minus-income-growth, and OECD EPL labor-market rigidity.
* **`geology`:** Land area, total energy production, cereal production, and renewable freshwater resources (`size`), alongside energy self-sufficiency (`production / consumption`) and net exports of fuel, agriculture, food, and metals as `% of GDP` (`intensity`).
* **`character_determination_civility`:** Weekly hours worked, male labor force participation, effective retirement age, and inverse government transfer payments.
* **`governance_rule_of_law`:** WGI Rule of Law, WGI Control of Corruption, V-Dem Rule of Law, and V-Dem Corruption (inverted).
* **`acts_of_nature`:** Inverse ND-GAIN climate vulnerability, ND-GAIN disaster readiness, and inverse 5-year rolling natural-disaster mortality per 100k (`DERIVED.EMDAT_DISASTER_MORT_5Y_PC`, replacing discontinued COVID outcomes).
* **`internal_conflict`:** V-Dem mobilization/protests, V-Dem physical violence protections (positive), UCDP internal armed-conflict deaths per capita (zero-filled in `prep` across UCDP's `[YEAR_FLOOR .. ucdp_max_year]` publication span), and ILO strike days lost and strike counts per working-age person (un-zero-filled).
* **`wealth_values_gap`:** Gini coefficient, WID top 1% and top 10% income and wealth shares (all inverted), V-Dem equal resource distribution, and inverse V-Dem political polarization.
* **`health_index`:** Life expectancy, inverse undernourishment, WHO UHC essential health service coverage, inverse child mortality, inverse homicide rate, inverse displaced population share, inverse PM2.5 pollution, safely managed drinking water, and basic sanitation.
* **`happiness_index`:** Driven 100% by active annual population life-evaluation surveys (`WHR.LIFE_LADDER`), as published WHR Figure 2.1 workbooks currently omit sub-dimensions (`WHR.POSITIVE_AFFECT`, `WHR.SOCIAL_SUPPORT`) and `SH.STA.SUIC.P5` fails recency screening (`2021`).

### 3.5 Explicit Scope Exclusions
* **External Conflict (pairwise):** Descoped permanently; bilateral country-pair conflict indices do not map onto a single-country cross-sectional model.
* **Cycle Wrapper Composites & Top-Level Average:** Dalio's Part 1 wrapper nodes (`Economic/Financial Position`, `Debt Burden`, `Expected Growth`, `Internal Order`, `External Order`, and the 4-pillar `Average` Z-score) are omitted as standalone tree nodes; their underlying determinants are promoted directly to top-level trees.

---

## 4. Denominator & Unit Normalization Principles

Outside explicit `kind="size"` blocks (which intentionally measure absolute national scale), **every component across the entire tree** must obey one of three globally consistent denominator heuristics prior to calibration and scoring:

1. **Population (`per capita` or `per working-age person`) — Human, Social, Talent, Disaster, and Physical-Output Scale:**
   Used when an indicator scales naturally with headcount or measures intensity per citizen:
   * *Examples:* GDP per capita, exports per capita (`trade` Quality Only), military spend per capita, patents per capita, trademarks per capita, new business registrations per capita, researchers per million, top-100 universities per capita, armed-conflict deaths per capita, natural-disaster 5-year rolling deaths per 100k, homicide per 100k, and displaced share of population. Strike counts and strike days lost (`ILO.STRIKES_*`) are normalized by working-age population (`SP.POP.1564.TO`, with total population fallback).
   * *Population Fallback Parity:* Total population uses `SP.POP.TOTL` combined with `IMF.LP` (providing coverage for `TWN`), verified cross-sectionally by an automated unit-parity assertion (`0.98 < median < 1.02`).
   * *Strict Enforcement:* Raw country totals (such as armed-conflict deaths, strike counts/days, and patent, trademark, or new-business counts inside `culture/innovation`) must **never** enter non-`size` leaves un-normalized.
2. **Nominal GDP (`% of GDP`) — Macroeconomic Allocation, Balance Sheets, Financial Depth & Dollar Flows:**
   Used when a numerator is a financial stock, balance-sheet exposure, or monetary/royalty dollar flow relative to domestic economic capacity:
   * *Examples:* Government and private debt % of GDP, budget and current account balances % of GDP, R&D and education expenditure % of GDP, investment and savings % of GDP, government outlays % of GDP, market capitalization % of GDP, resource net exports % of GDP, and royalty flows % of GDP (`BM.GSR.ROYL.CD / GDP_USD * 100`).
   * *USD GDP Fallback Parity:* Nominal USD GDP uses `IMF.NGDPD` combined with `NY.GDP.MKTP.CD`, verified via automated median parity assertion (`0.9 < median < 1.1`).
3. **Domain-Specific Natural Ratios, Rolling Windows & Scale-Free Indices:**
   Used when a metric already has an intrinsic domain denominator, rolling time-series transform, or bounded index scale:
   * *Examples:* Real GDP per worker (`PWT.RGDPO / PWT.EMP`), capital stock growth (`PWT.RKNA_GROWTH`), equity turnover ratio (`CM.MKT.TRNR`), debt interest service (`GC.XPN.INTP.RV.ZS`), 10-year rolling capital productivity (`mean GDP growth / mean investment % GDP`, `min_periods=8`), 10-year rolling GDP growth and inflation volatilities (`min_periods=8`), 5-year rolling EM-DAT disaster mortality (`min_periods=3`, after sparse-panel zero-filling when raw panel density `< 0.90`), within-source 5-year debt-growth-minus-income-growth (`shift(5)` computed independently inside `BIS.TC.N.PCT_GDP` and `FS.AST.PRVT.GD.ZS + IMF.GGXWDG_NGDP` prior to `combine_first`), energy self-sufficiency (`production / consumption`), real policy rates (`policy_rate - inflation`), CPI inflation, weekly hours worked, labor force participation, effective retirement age, 10-year forward dependency-ratio change, unemployment rates, PISA test mean, V-Dem institutional indices, TI CPI, B-READY scores, ND-GAIN indices, WHR Cantril Ladder, and Gini coefficients. *(Note: because `YEAR_FLOOR = 2000` has no pre-2000 buffer, rolling/lagged derived metrics begin once their window/lag fills, e.g., `2001–2007`.)*

---

## 5. Data Lifecycle: Dynamic Horizon, Screening & Tree Resolution

### 5.1 Dynamic Rolling Date Windows
All scoring windows run from `YEAR_FLOOR` (`2000`) up to dynamically computed upper boundaries based on the execution year (`CURRENT_YEAR`), with no hardcoded release dates:
* **Target Reporting Horizon:** `TARGET_END_YEAR = CURRENT_YEAR`.
* **Projection Cutoff:** `PROJ_FROM = CURRENT_YEAR + 1`. Strictly future forecasts (`>= PROJ_FROM`) are excluded from scoring, while `CURRENT_YEAR` actuals/near-term estimates (such as IMF WEO current-year estimates) and bounded 3-year carry-forwards enter scoring. *(Demographic series used to build `DERIVED.WORKING_AGE_GROWTH_FWD10` and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` query `WB-PROJ` from `CURRENT_YEAR - 2` through `TARGET_END_YEAR + 10` so any >1-year WDI population lag is bridged and forward 10-year projections cover through `TARGET_END_YEAR`.)*
* **Recency Cutoff:** `STALE_BEFORE = CURRENT_YEAR - 4` (e.g., `2022` in `2026`). Any series failing to maintain rankable cross-sectional actuals at or after `STALE_BEFORE` is automatically rejected as `DISCONTINUED`, while valid `2022`-lagging global feeds (`LP.LPI.OVRL.XQ`, `ER.H2O.INTR.K3`) remain eligible.

### 5.2 Observation-Weighted Quality Screening (`OBS_WEIGHTS`)
* Screening runs inside `prep` using empirical country observation weights (`OBS_WEIGHTS`) derived from `silver.observations`. Because database holdings follow a steep Pareto distribution across countries, weighting coverage by `OBS_WEIGHTS` ensures core investable markets carry proportional weight in assessing indicator viability rather than letting microstates distort coverage percentages.
* **Screen Criteria:** Each candidate indicator is evaluated over its **eligible** `UNIVERSE` country set (excluding `INELIGIBLE` countries from both reporting counts and `OBS_WEIGHTS` denominators) on:
  1. `weighted_cov_%` $\ge \text{median} - 3 \times \text{IQR}$,
  2. `weighted_recent_%` (at `>= STALE_BEFORE`) $\ge \text{median} - 3 \times \text{IQR}$,
  3. `rankable_recent`: at least `MIN_CROSS_SECTION` (`30`) eligible reporting countries in at least one year `>= STALE_BEFORE`, and
  4. `latest_actual_year >= STALE_BEFORE`.
* Series failing criterion 4 are flagged `DISCONTINUED`; remaining failures are flagged `LOW_COVERAGE` and excluded from live resolution.

### 5.3 Per-Year Active Tree Resolution (`S-3`, Global Single-Winner Per Year)
* **Pruned Production Tree:** Permanent empty placeholders (for proprietary, manual-download, computationally out-of-scope, or permanently excluded concepts) and failing ad-hoc web scrapers are excluded from the live production tree and runtime ingestion. Source-provenance and gap history are tracked strictly in `qa / audit` metadata.
* **Per-Year `(component, year)` Single-Winner Resolution:** After Step 1 bounded temporal filling and applying `INELIGIBLE` and Step-2 per-year viability (`min_non_synth_obs >= 5`), each `(component, year)` resolves globally across all countries in year $y$:
  1. Scan `alts` ordered by `(tier_rank, alt_index)` (`exact` > `substitute_source` > `proxy_concept`).
  2. Select the **single** highest-priority alternative `a` that (a) passes `S-2` screening and (b) has at least `MIN_CROSS_SECTION` (`30`) **viable eligible** post-Step-1 non-`NaN` countries in year $y$.
  3. Every country in year $y$ uses that single winning series for `(component, year)` (zero within-year cross-source mixing).
  4. If no alternative meets criteria (a) and (b) in year $y$ (e.g., `2000–2006` rolling-window startup, `WIPO.GII_SCORE` before `2024`, or `2022`-lagging feeds in `2026` once 3-year `ffill` expires), that component is inactive for year $y$ and drops cleanly out of the leaf's active denominator, renormalizing surviving sibling weights automatically.

### 5.4 Structural Ineligibility (`INELIGIBLE`), Euro Area Rules, Zero-Filling & Synthetic Zeros
* **Euro Area Reserve-Currency Attribution (Option A — GDP-Weighted `EUR` Allocation in `prep`):**
  * Supranational `BLOC_CODES` (`EUR`, `XM`) remain excluded from `UNIVERSE` and are stripped immediately after `prep` expansion. Active Euro Area membership `{iso3: accession_year}` is determined in `prep` (`y >= accession_year`) by combining `country_converter` `EURO` metadata with a maintained sovereign accession schedule (e.g., `BGR: 2026`).
  * In years before accession (`y < accession_year`), and for all non-Eurozone countries, sovereigns receive their own national/legacy currency share (or `0.0` initialized in `prep` for non-issuers) directly on `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE`.
  * For active Euro Area members (`y >= accession_year`), when `EUR` bloc data and positive EA GDP sum exist in year $y$, `EUR`'s global reserve-currency shares (`IMF.COFER_SHARE_EUR_BLOC`, `BIS.FX_TURNOVER_SHARE_EUR_BLOC`, `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`) are dynamically apportioned across active members in proportion to nominal USD GDP:
    $$\text{share}_{c, y} = \text{EUR\_share}_y \times \frac{\text{GDP}_{c, y}}{\sum_{k \in \text{EA}(y)} \text{GDP}_{k, y}}$$
    This prevents double-counting `EUR` and preserves sovereign scale differentiation in `ResT`.
* **Euro Area Policy-Rate Broadcast (in `prep`):** Prior to building `DERIVED.REAL_POLICY_RATE`, `prep` broadcasts `country_code == "XM"` rows on `BIS.CBPOL.POLICY_RATE_*` to active Euro Area members (`y >= max(1999, accession_year)`) lacking a national policy-rate entry.
* **Event Zero-Filling (`UCDP` in `prep`):** Prior to computing `DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS`, `prep` zero-fills `UCDP.INTERNAL_CONFLICT_DEATHS` across `UNIVERSE` x `[YEAR_FLOOR .. ucdp_max_year]` (without zero-filling years after `ucdp_max_year`) and tracks zero-filled cells as synthetic so they do not satisfy Step 2's `min_non_synth_obs` gate. `ILO.STRIKES_*` remain un-zero-filled.
* **Landlocked Maritime Connectivity (`LANDLOCKED`):** Landlocked sovereign states are structurally ineligible for maritime shipping connectivity and receive `NaN` on `UNCTAD.LSCI` (`INELIGIBLE = {"UNCTAD.LSCI": LANDLOCKED}`).
* **Structural Zero-Filled Series (`SYNTHETIC_ZERO_CODES`):** Universe-wide structural zero-fills (`ARWU.TOP100_COUNT`, `ARWU.TOP500_COUNT`, `FAS.NUCLEAR_STOCKPILE`, raw reserve shares, and `DERIVED.RES_*_SHARE`, plus tracked zero-filled `UCDP` cells) are excluded from `non_synth_cols` so zero-data territories cannot pass viability gates solely on structural zeros.

---

## 6. Temporal Filling, Imputation, Calibration & Single-Spine Scoring Engine

After `S-2` screening, `prep` processes all retained series (candidate tree series, derived inputs, and auxiliary non-projection KNN conditioning series) through a strict five-step sequence across consecutive years `YEAR_FLOOR .. TARGET_END_YEAR`:

### Step 1: Bounded Temporal Filling (Per Country-Indicator)
* **Internal Linear Interpolation:** Gaps strictly inside a country's observed `[first_year, last_year]` span are linearly interpolated across the full interior gap without a length limit (`limit_area="inside"`), so multi-year gaps between real observations do not become `NaN` holes for Step 2.
* **Bounded Forward Carry-Forward:** Trailing lags after a country's last observed year are carried forward **up to a maximum of 3 years**.
* **No Backward Extrapolation:** Values prior to a country's first observed year are never extrapolated backward.
* Every cell populated natively or by Step 1 is marked as **natively observed/temporally filled** (not synthetic imputation).

### Step 2: Cross-Sectional KNN Imputation & `min_non_synth_obs >= 5` Viability Gating
* **Pre-Residualization Timing & Expanded Feature Pool:** KNN imputation (`KNNImputer(n_neighbors=10, weights="distance")`) runs *after* Step 1 and *before* Step 3. The feature pool retains `_INCOME_PROXY` and all clean, preprocessed non-projection series—excluding `KNN_EXCLUDE_CODES` (redundant raw `IMF.NGDPDPC` / `NY.GDP.PCAP.CD`, intermediate `*_EUR_BLOC` helpers, and superseded raw reserve shares) and near-exact concept duplicates (`|r| > 0.999` across pooled observations)—so orthogonal macro, demographic, energy, and labor variables inform distance matching without double-weighting redundant feeds.
* **Non-Synthetic Observation Gate (No `has_macro` Requirement):** The `has_macro` (`GDP > 0` / `POP > 0`) requirement is removed. Instead, for every year $y$, entities are gated strictly on **`min_non_synth_obs >= 5`**: counting non-`NaN` observations in year $y$ across **base** non-synthetic feature columns (excluding `SYNTHETIC_ZERO_CODES`, synthetic zero-filled `UCDP` cells, and derived ratios such as `DERIVED.*`, `EIA.ENERGY.SELF_SUFF`, and `UNHCR.DISPLACED_PCT_POP` so derived transforms never double-count raw inputs).
  * Entities with `>= 5` real non-synthetic observations in year $y$ participate as KNN donors/targets (allowing missing GDP, population, `_INCOME_PROXY`, and gauge components to be imputed for active territories such as `GGY` and `JEY`), with imputation run in `ddof=0` standardized feature space (`log1p` on `min >= 0` & `skew > 2.0`) and clipped to `[orig_min, orig_max]`.
  * Entities with `< 5` real non-synthetic observations in year $y$ (e.g., uninhabited/empty territories such as `ATA`, `BVT`, `HMD`, `VAT`) are excluded from KNN and have **all** `TREE_CODES` (including `SYNTHETIC_ZERO_CODES`) masked to `NaN` in year $y$ before calibration and scoring.
* **Structural Re-Masking:** Immediately after KNN completes, all `INELIGIBLE` cells (`LANDLOCKED` port connectivity on `UNCTAD.LSCI`) are **re-masked to `NaN`**.
* **Mask Preservation:** A boolean provenance mask records which `(country, indicator, year)` cells were natively observed/temporally filled versus KNN-imputed.

### Step 3: Hybrid Income-Stage & Value-for-Money Calibration
Before cross-sectional scoring, two calibration transformations restore relative cost- and income-stage economics inside `productivity_gauge` without discrete income-bucket boundaries, using Step-2 completed `_INCOME_PROXY`:

1. **Value-for-Money Cost-Ratio Log (`what_you_pay_vs_what_you_get`):**
   * Inside `education_cost_quality_adj` (quality/`PISA`/`UIS.CR3` and attainment/years of schooling) and `labor_productivity_cost_adj` (real output per worker), value-for-money is modeled without any standalone `cost_proxy` component.
   * For each year, each metric $Y_i$ is lower-clipped (`clip_lower = 0.5` for attainment, `1e-6` otherwise) and expressed as a log ratio relative to nominal GDP per capita $\text{NGDPDPC}_i$ (for countries with valid $\text{NGDPDPC}_i$ and cross-section $\ge \text{MIN\_CROSS\_SECTION}$):
     $$\text{cost\_ratio\_log}_i = \ln\left(\max(Y_i, \text{clip\_lower})\right) - \ln(\text{NGDPDPC}_i)$$
2. **Income-Stage OLS Residualization with Uniform `log1p` (`working_hard`, `investing`, `culture`):**
   * Each component inside `working_hard`, `investing`, and all five `culture` leaves is regressed cross-sectionally via OLS against $\ln(\text{NGDPDPC}_i)$ each year.
   * **Uniform Skewness Pre-Transform:** For each year with $\ge \text{MIN\_CROSS\_SECTION}$ valid pairs, if the unsigned level vector $Y$ satisfies $\min(Y) \ge 0$ and $\text{skew}(Y) > 2.0$, apply $Y \leftarrow \ln(1 + Y)$ **before** `[1%, 99%]` outlier winsorization, OLS slope fitting, and residualization ($\hat{\varepsilon}_i = Y_i - (\hat{\alpha} + \hat{\beta}\ln(\text{NGDPDPC}_i))$).
   * **No Double-Adjustment:** `education_cost_quality_adj` and `labor_productivity_cost_adj` are excluded from this second residualization pass.
3. **Unresidualized Global Indicators:** All remaining gauges (`strength_determinants` excluding `competitiveness`, `indebtedness_gauge`, `health_index`, `happiness_index`, `infrastructure_and_investment`, `resource_allocation_efficiency`, `geology`, `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, and `wealth_values_gap`) proceed directly to Step 4 using their properly normalized levels.

### Step 4: Component `score_z` & Derived Percentile Rank (`score`)
For every active `(leaf_path, component_name, year)` using the year-$y$ `S-3` winning series with at least `MIN_CROSS_SECTION` (`30`) non-`NaN` post-calibration countries:
1. **Unsigned Skewness Transform (`calib_mode == "none"`):** When `calib_mode == "none"`, if the unsigned post-Step-2 vector is non-negative (`min >= 0`) and strongly right-skewed (`skew > 2.0`), apply `np.log1p` **before** multiplying by `direction` (`+1` or `-1`). *(Never re-apply `log1p` to `ols` or `cost_ratio_log` outputs.)*
2. **Winsorized Moment Estimation & Tail Clipping (`score_z`):** After applying `direction`, fit the cross-sectional mean $\mu_t$ and standard deviation $\sigma_t$ (`ddof=0`) on `[1%, 99%]`-winsorized values and emit:
   $$\text{score\_z}_{i,t} = \text{clip}\left(\frac{x_{i,t} - \mu_t}{\sigma_t},\ -4.5,\ +4.5\right)$$
   (emitting `0.0` if $\sigma_t \le 10^{-12}$).
3. **Derived Percentile Rank (`score`, `0–100`):** Derive component `score` directly from `score_z` via average-tie cross-sectional percentile rank:
   $$\text{score}_{i,t} = \frac{\text{rank}(\text{score\_z}_{i,t}) - 1}{n_t - 1} \times 100$$
* `INELIGIBLE` cells and entities failing Step 2's `min_non_synth_obs >= 5` gate remain `NaN` (excluded from $n_t$ and dropped prior to parquet export). Post-calibration ranked counts ($n_t$) are recorded per active `(indicator_code, calib_mode, year)` in `rank_support`, matching `component_scores` identically across `none`, `ols`, and `cost_ratio_log` modes.

### Step 5: Single-Spine Z-Score Aggregation, Derived Node Ranks & Eligible Provenance
* **Single Z-Score Spine (`score_z`) & Node Re-Standardization:** Component `score_z` values aggregate upward through leaves, intermediate nodes, `@reference` links, top-level gauges, `Quality Only` views, and `Empire Quality Only` using weighted averages over non-`NaN` active eligible inputs (`num_z / den_z`). At every multi-component leaf (where `>= 2` active components contribute non-`NaN` values in year $y$) and every multi-child composite node (where `>= 2` active children contribute non-`NaN` values in year $y$, skipping pass-through `@reference` nodes), the aggregated cross-sectional vector is **re-standardized** per year (using `[1%, 99%]`-winsorized $(\mu_t, \sigma_t)$ and `[-4.5, +4.5]` clipping for years with $n_t \ge \text{MIN\_CROSS\_SECTION}$). Re-standardization prevents depth-driven variance shrinkage ($\sigma < 1$) across subtrees of unequal depth, ensuring declarative node weights operate on comparable unit-variance inputs at every level.
* **Derived `0–100` `score` at Every Node:** At every leaf, intermediate node, top-level gauge, `Quality Only` view, and `Empire Quality Only`, `score` (`0–100`) is derived directly as `(rank(score_z) - 1) / (n_t - 1) * 100` from that node's final `score_z`. Percentile ranks are never averaged upward.
* **`Quality Only` Views:** Execute the exact same single-spine `score_z` aggregation and derived `0–100` ranking restricted strictly to `kind="intensity"` components across the 6 intensity-enabled Empire determinants and 2 standalone size-tagged gauges, feeding `Empire Quality Only`.
* **Eligible-Weight Provenance Accounting & Lean Persistence:** Every scored row reports `weight_present` (natively observed / interpolated / carried-forward share) and `imputed_share` (KNN-filled share) relative to the sum of **active eligible** weights for that country and year (`den_elig` at leaves; `den_z` of active contributing children at composite nodes and `Empire Quality Only`)—never static `1.0` / `tot_cw` / `tot_qw`. `NaN` score rows are dropped prior to persisting `component_scores.parquet` and `node_scores.parquet`.

---

## 7. QA, Provenance & Regression Boundary

The `qa / audit` section remains strictly decoupled from production execution (`ingest` and `prep`) and maintains:
* **Source-Provenance Ledger:** Full catalog of Appendix source feeds, documenting why proprietary, manual-download, discontinued, or computationally out-of-scope conceptual inputs are excluded from the live automated pipeline.
* **Hard Structural, Lifecycle & Single-Spine Invariants:**
  * Zero duplicate primary keys across bronze and master tables;
  * `year >= YEAR_FLOOR` (`2000`) and `year <= TARGET_END_YEAR` (`CURRENT_YEAR`) for non-projections (`PROJ_FROM = CURRENT_YEAR + 1`);
  * `BLOC_CODES` (`EUR`, `XM`) confined to `imf_cofer`, `bis`, and `bis_fin` bronze caches and absent from post-expansion `df_raw_master` and all scored outputs;
  * Per-year `S-3` liveness checks (zero `"dead"` components, every active leaf having `>= 1` live component per scored year, and active recent-window liveness for all non-`_s2_pass`-gated components);
  * Option A Euro Area reserve-share conservation and accession-gated policy-rate checks (including `BGR` inactive for `2000–2025` and active from `2026`);
  * Full `250`-entity `UNIVERSE` coverage, non-scoring of `< 5` non-synthetic base-observation entities, `LANDLOCKED` `UNCTAD.LSCI` exclusion with `weight_present == 1.0` attainable for fully observed landlocked states, and `weight_present + imputed_share <= 1.0 + 1e-9`;
  * Exact single-spine rank monotonicity (`spearmanr(score, score_z) == 1.0` at every node/year), `score` $\in [0, 100]$, `score_z` $\in [-4.5, +4.5]$, zero `NaN` rows in persisted `component_scores.parquet` / `node_scores.parquet`, and exact `rank_support` alignment against per-year `S-3` active `(code, calib_mode, year)` winners.
* **Empirical Benchmark, Sensitivity & Provenance Reporting:** Validates global engine outputs (at both the `2023` report-era cut and `TARGET_END_YEAR = CURRENT_YEAR`, with `DALIO_35` also summarized alongside `UNIVERSE` for observation-provenance distributions) across the four benchmark surfaces published in the 2024 Great Powers reference report, plus structural weighting sensitivities:
  1. **Part 1 Overview** (23 sovereigns: `Health Gauge`, `Happiness Gauge`, and 4-pillar `Average`),
  2. **Part 1 Current Readings Across Major Powers (Z-Score)** (23 sovereigns across all 8 Power Determinants, all 6 Additional Measures of Power, Productivity/Value/Culture sub-gauges including `Investing`, `Debt Burden`, Wellbeing, `Wealth/Values Gap`, and 9-sovereign `Internal Conflict`),
  3. **Part 1 Per Capita Reading & Appendix p. 135** (23 sovereigns across `Total` and 6-determinant `Quality Only` power tiers, omitting removed `ResQ`),
  4. **Appendix Growth, Productivity & Culture Tables (pp. 146–182)** (35 sovereigns, omitting removed `p.178 Savoring vs Achieving`), and
  5. **Empire Score Weighting Sensitivities (`2023` cut)** comparing equal `1/8` determinant weighting against baseline `empT` and a `Competitiveness + Culture + Infrastructure & Investment` composite against Appendix p. 135 `CmpT`.
  * Rank-order agreement is measured via **Spearman $\rho$** on `score` (with `score_z` rank equivalence guaranteed by the single-spine monotonicity invariant), while metric-scale alignment against Z-score reference tables is additionally measured via **Pearson $r$** and **MAE** on `score_z`.