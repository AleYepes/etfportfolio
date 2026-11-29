# Functional Requirements Document (FRD): Finalizing the Gauge Model Notebook (`test_dalio_gauges.md`)

**Target Artifact:** `test_dalio_gauges.md` (Jupyter Notebook MVP)  
**Date:** 28 November 2026  
**Scope:** Notebook-level finalization only. Do **not** split the notebook into separate repository packages (`ingest` / `prep`) yet; instead, apply light in-notebook sectioning and finalize all ingestion, screening, imputation, calibration, normalization, and tree specifications so a future porting agent can migrate the notebook cleanly into the target repository's `ingest` (bronze) and `prep` (silver → gold) packages.

---

## 1. Executive Summary & Design Rationale

`test_dalio_gauges.md` implements a global country-scoring model covering up to `250` sovereign ISO3 economies from `1950` onward across two families of composite gauges:
1. **Structural Strength ("Empire") Gauges (`strength_determinants`):** Eight pillars combining absolute scale (`size`) and per-capita/efficiency (`intensity`) into `Total` and `Quality Only` `0–100` percentile-rank scores across major powers (with Eurozone aggregate `EUR` omitted so every scored entity maps to a single sovereign country).
2. **Economic Health & 10-Year Growth Gauges (`productivity_gauge`, `indebtedness_gauge`, `future_growth`, and standalone institutional/well-being/resource gauges):** Evaluates medium-to-long-term economic health, institutions, well-being, and forward growth drivers.

The current MVP flattened all gauges onto a unified `0–100` cross-sectional percentile rank engine across `250` countries, leaving several methodological flaws, data-freshness gaps, and structural inconsistencies:
* **Missing income-stage calibration:** `working_hard`, `investing`, and `culture` were ranked globally without controlling for GDP per capita, causing wealthy developed economies to dominate gauges meant to measure effort, investment discipline, and institutional quality relative to income peers.
* **Broken value-for-money cost logic:** `education_cost_quality_adj` and `labor_productivity_cost_adj` added `-IMF.NGDPDPC` linearly alongside quality/output-per-worker, causing rich countries to score ~`100` on quality/output and ~`0` on cost and cancel out toward ~`50`.
* **Inverted inflation sign & missing demographics:** `IMF.PCPIPCH` (inflation) inside `indebtedness_gauge/monetary_policy` carried `direction = +1`, rewarding high-inflation countries; meanwhile `DERIVED.WORKING_AGE_GROWTH_FWD10` was built in `build_derived()` but never wired into `future_growth`.
* **Denominator & Empire view inconsistencies:** `reserve_currency` lacked a `Quality Only` (`ResQ`) view; `trade` Total mixed `25%` per-capita intensity into an absolute-export gauge; and several non-`size` gauges (`internal_conflict`, `productivity_gauge/culture/innovation`) used raw country totals rather than per-capita or `% of GDP` rates.
* **Dead placeholders, broken ingestion, & stale series:** ~`30` permanent `gap()` placeholders and failing/stale `open_probes` scrapers remained inside the active tree; `SE.PRM.ENRL` failed WDI ingestion (`HTTP 429`); discontinued/event series (*Doing Business* `2019`, `COVID` excess mortality `2022`) lacked active replacements; and `silver.observations` (`OBS_WEIGHTS`) was read before raw fetchers.

This FRD resolves every issue above through six settled design specifications:
1. **Unified `0–100` Scale + Hybrid Calibration:** Keep the lean `0–100` rank engine (no z-scores or regression %-growth outputs), while adding **annual cross-sectional $\ln(\text{NGDPDPC})$ OLS residualization**, **log-OLS value-for-money ratios**, **fixed monetary signs (`REAL_POLICY_RATE = -1`, `IMF.PCPIPCH = -1`)**, and **`25%` working-age demographic growth** in `future_growth`.
2. **Consistent 3-Rule Denominator Heuristics Everywhere:** Enforce `per capita`, `% of GDP`, or natural domain ratios across every non-`size` metric (`ResQ = share / NGDPD`, `internal_conflict`, and `culture/innovation`), while setting `trade` Total to `size_share = 1.0` and adding `ResQ` to `empire_quality_scores()`.
3. **Strict Dynamic Horizon + Pruned Live Tree:** Anchor dates dynamically to `CURRENT_YEAR - 1` with a strict `3–4` year recency cutoff (`STALE_BEFORE`), prune all permanent `gap()` slots and dead probes from the active tree, repair `SE.PRM.ENRL`, and probe/wire active replacements (EM-DAT natural disasters, World Bank B-READY + `GE.EST`/`RL.EST`, WIPO GII parser fix, etc.) subject to S-2 screening.
4. **Weighted Screening (`OBS_WEIGHTS`) Without Bronze Coupling:** Retain Pareto-weighted screening via `silver.observations` (reflecting ETF portfolio importance across the ~`109` held countries, not sovereign data quality) inside `[prep]`.
5. **Bounded Temporal Prep + Unconditional KNN Imputation:** Limit internal linear interpolation and forward carry-forward to `3` years, then apply unconditional cross-sectional KNN imputation across all `250` countries—while **re-masking `INELIGIBLE` structural `NaN`s (`EURO_AREA` reserve shares, `LANDLOCKED` ports)** and tracking **`weight_present` (natively observed/interpolated/carried-forward weight)** separately from **`imputed_share` (KNN-filled weight)**.
6. **Light Three-Section Organization (`[ingest]` → `[prep]` → `[qa / audit]`):** Cleanly separate bronze fetching, silver/gold preparation, and read-only validation inside the single notebook.

---

## 2. Notebook Structure & Target Repository Alignment

### 2.1 In-Notebook Sectioning (`[ingest]` → `[prep]` → `[qa / audit]`)
Lightly reorganize existing cells in `test_dalio_gauges.md` into three clearly labeled sections without breaking into separate Python packages yet:

| Section | Included Responsibilities | Isolation & Boundary Rules |
| :--- | :--- | :--- |
| **`[ingest]` Bronze Raw Fetchers** | Shared HTTP/cache/ISO helpers (`Cell 0`, minus `prep`-only constants), `UNIVERSE` initialization (`250` ISO3 codes via `country_converter`), and all raw API/bulk fetchers (`Cells 2a`–`2aa` + new probes). | **Zero dependency on `duckdb`, `silver.observations`, or `OBS_WEIGHTS`.** Move the `duckdb` / `OBS_WEIGHTS` block (`Cell 1` bottom half) down into `[prep]`. Fetches all `250` countries unconditionally. |
| **`[prep]` Screening, Prep & Gauge Engine** | Load `OBS_WEIGHTS` from `silver.observations` → `build_derived()` (`Cell 3`) → `df_master` assembly & `KEEP_CODES` retention (`Cells 4`, `5b`) → `df_cov`, S-2 screen, & S-3 resolution over pruned live `GAUGE_TREE` (`5c`) → temporal interpolation/carry-forward, unconditional KNN + `INELIGIBLE` re-mask, $\ln(\text{NGDPDPC})$ residualization/ratios, & `run_gauge_engine` / `quality_only_scores` / `empire_quality_scores` (`Cells 6`, `6c`). | Pure offline transformation layer over fetched raw series + `silver.observations`. Produces `component_scores.parquet`, `node_scores.parquet`, and `rank_support.parquet` in `data/dalitest/out/`. |
| **`[qa / audit]` Reference & Validation** | Historical `APPENDIX_SOURCES`, `APPENDIX_GAUGE_MAP`, `EXCLUDED_COMPONENTS`, `PRUNED_GAP_PROVENANCE` (`GAP_REASONS` history), `build_ledger()` (`5b`/`5c`), QA diagnostic tables (`7a`), and `APPENDIX_REFERENCE` / `V-1..V-5` benchmark suite (`7b`). | Strictly read-only audit/regression suite at the bottom of the notebook; never required for production scoring. |

### 2.2 Target Production Repository Context (`etfportfolio`)
Future porting agents migrating this notebook into the `etfportfolio` medallion architecture must respect these repository invariants:
* **Package boundary rule:** `etfportfolio/ingest/` (bronze tables, network/API access) and `etfportfolio/prep/` (offline cleaning, panel building, silver → gold) must **never import from each other** (only from `etfportfolio/core/`).
* **Why `[ingest]` fetches all `250` countries:** Legacy plans coupled `ingest/country_indicators.py` after `silver.observations` to look up held country codes. Fetching all `250` sovereign economies unconditionally eliminates that bronze-to-silver dependency completely—`ingest/` stores raw `bronze` indicator tables cleanly, and `prep/` runs entirely offline using `silver.observations` for `OBS_WEIGHTS` screening and downstream ETF collapse.
* **Downstream `silver.observations` join notes (for future porting, not needed in this notebook):**
  * `silver.observations` (`family = 'country'`) stores **ISO 3166-1 alpha-2 (`code`)** weights (plus occasional `NULL` codes or non-sovereign/offshore codes like `GG`, `JE`, `KY`, `BM` that are absent from sovereign macro databases).
  * When collapsing `ISO3` gauge scores into ETF-level features in `prep/panel.py`, map `ISO2` → `ISO3`, treat `NULL`/unrecognized offshore codes as `0` contribution in numerator while preserving total portfolio weight awareness, align annual macro years using publication-lag rules (`as_of_date.year - 1` before June, else `as_of_date.year`), and expose `weight_present` / `imputed_share` alongside collapsed ETF coverage.

---

## 3. Universe, Horizon & Dynamic Date Policy

Replace all hardcoded calendar constants (`ASOF_YEAR = 2023`, `STALE_BEFORE = 2023`, `PROJ_FROM = 2026`, `2025` / `2041` fetch bounds) with dynamic calendar anchors:

* **`UNIVERSE`:** Retain all `250` sovereign ISO3 economies. Keep **`EUR` (Eurozone aggregate) omitted**.
* **Dynamic Constants (computed from `datetime.date.today().year`):**
  * `CURRENT_YEAR = datetime.date.today().year` (e.g., `2026`).
  * `TARGET_END_YEAR = CURRENT_YEAR - 1` (replaces `ASOF_YEAR`; e.g., `2025`).
  * `PROJ_FROM = CURRENT_YEAR` (excludes future forecasts `year >= CURRENT_YEAR` from scoring, while allowing `TARGET_END_YEAR` IMF WEO near-term estimates when final national accounts lag).
  * `STALE_BEFORE = TARGET_END_YEAR - 3` (e.g., `2022` when `TARGET_END_YEAR = 2025`, enforcing a strict `3`-year max lag / `4`-year active window).
  * `YEAR_FLOOR = 1950`, `MIN_CROSS_SECTION = 30`.
* **Dynamic Fetcher Bounds:**
  * Update `fetch_wb_wdi` (`range(1960, TARGET_END_YEAR + 1)`), `fetch_wb_other` (`f"{YEAR_FLOOR}:{TARGET_END_YEAR}"`), `fetch_unhcr` (`yearTo=TARGET_END_YEAR`), and `fetch_uis` (`endYear=TARGET_END_YEAR`).
  * Update `WB-PROJ` (`Cell 2b`) to fetch `range(CURRENT_YEAR, TARGET_END_YEAR + 11)` (reaching `y + 10` for `TARGET_END_YEAR`, e.g., `2026..2035+`).
  * **Execution order constraint:** `build_derived()` must execute **before** filtering out `is_projection == True`, because `DERIVED.WORKING_AGE_GROWTH_FWD10` and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` at `y <= TARGET_END_YEAR` read `WB-PROJ` (`is_projection == True`) at `y + 10`; derived rows themselves are stamped `is_projection = (int(y) >= PROJ_FROM)` (`False` for `y <= TARGET_END_YEAR`).

---

## 4. `[ingest]` Specifications: Fixes, Cleanup & Pre-Finalization Probes

### 4.1 Mandatory Fixes & Cleanup
1. **Repair `SE.PRM.ENRL` (`fetch_wb_wdi`):** `SE.PRM.ENRL` failed both `wbgapi` and REST fallback with `HTTP 429` (`0` rows, `dead` candidate in `education`). Add stronger pacing / `429` cooldown before the REST fallback and final recovery pass so `SE.PRM.ENRL` ingests cleanly with `>0` rows.
2. **Remove Dead `open_probes` Snapshot Fallback (`Cell 2ab`):** Delete the stale cached fallback (`open_probes (snap)` `4,581 rows / 6 series`) and remove permanently failing or unused probe scrapers after running the sweep below.
3. **Retain `WB-WGI` `GE.EST`:** `fetch_wb_other()` already downloads `GOV_WGI_GE.EST` (normalized to `GE.EST`), which was previously trimmed by `KEEP_CODES` because nothing consumed it. Wiring `GE.EST` into `GAUGE_TREE` (§6.2) retains it automatically.

### 4.2 Pre-Finalization Source Probe Sweep (All S-2 Gated)
Test/repair the following fetchers inside `[ingest]`. **Only series that pass S-2 (`latest_actual_year >= STALE_BEFORE` and Tukey `OBS_WEIGHTS` coverage fences) survive into the live `GAUGE_TREE`:**

1. **EM-DAT Natural Disasters via OWID (`acts_of_nature` replacement for `COVID.EXCESS_MORTALITY_PSCORE`):**
   * Fetch OWID grapher CSV `https://ourworldindata.org/grapher/natural-disasters-deaths.csv?v=1&csvType=full&useColumnShortNames=false` (and optionally `natural-disasters-people-affected.csv`), filtering `Code in UNIVERSE`, storing `OWID.EMDAT_DISASTER_DEATHS`.
   * **Zero-handling check:** Inspect whether OWID reports explicit `0` rows for country-years without disaster deaths or omits zero-death rows; if non-zero rows are sparse per year while `Entity` exists in the dataset, zero-fill `0.0` across active EM-DAT reporting years (`[min_year..max_year]`) for participating `UNIVERSE` countries so peaceful/unaffected years do not turn into `NaN` or get KNN-imputed upward.
   * *Rationale:* `COVID.EXCESS_MORTALITY_PSCORE` (2020–2022 average) is stale under the strict `STALE_BEFORE` cutoff; EM-DAT updates annually through `2025/2026`.
2. **World Bank B-READY (`bureaucracy` & `rule_of_law` replacement for discontinued *Doing Business* `2019`):**
   * Discover the exact World Bank Business Ready (B-READY) source ID and indicator codes dynamically via `https://api.worldbank.org/v2/sources?format=json` / `v2/indicator?source=...` (or World Bank Data360 API if hosted outside `v2` WDI), targeting headline pillars/topics for Business Entry, Regulatory Framework, Public Services, Operational Efficiency, and Dispute Resolution (`2024–2026` releases).
   * Keep only B-READY series clearing S-2 (`>= STALE_BEFORE` and `OBS_WEIGHTS` fence).
3. **WIPO GII 2024/2025 Excel Parser Fix (`WIPO.GII_SCORE` + sub-indicators):**
   * `wipo-pub-2000-2025-gii-tech1.xlsx` (and `2024`) already return `HTTP 200` with `139` indicators on the `Data` sheet; the existing parser failed on indicator code filtering (`no_gii_filter`). Inspect the `Index Structure` sheet to resolve the exact `NUM`/code for the overall GII score (and check for major websites / VC sub-indicators), then extract from `Data`. Wire into `innovation_and_technology` (and `culture/innovation` if relevant sub-indicators exist) only if S-2 passes.
4. **IMF Monetary / Credit Breadth Probe (`indebtedness_gauge`):**
   * Check whether additional IMF SDMX `MFS_IR` / `IFS` / WDI rate or credit indicators pass S-2 alongside `BIS.CBPOL.POLICY_RATE_END` to expand `monetary_policy` beyond ~`52` BIS reporters.
5. **WHR Table 2.1 & Military Manpower Check:**
   * Check whether any current WHR Table 2.1 release exposes `Social support` or `Positive affect` with `latest_actual_year >= STALE_BEFORE`; if not, drop those probe targets and keep `happiness_index` on `WHR.LIFE_LADDER`.
   * Check whether any open annual source updates armed forces manpower past `2020` (`MS.MIL.TOTL.P1`); if not, drop military personnel cleanly and retain `MS.MIL.XPND.CD`, `FAS.NUCLEAR_STOCKPILE`, and `DERIVED.PER_CAPITA.MS.MIL.XPND.CD`.

---

## 5. `[prep]` Stage 1: Denominator Heuristic & `build_derived()`

### 5.1 Three-Rule Denominator Organizing Principle
Every indicator in `GAUGE_TREE` that is **not** an explicit `kind="size"` absolute-scale total must obey one of three consistent normalizers:
1. **Population (`per capita`):** Human, social, and physical-output metrics (`GDP per capita`, `Exports per capita`, `Military spend per capita`, `Patents per capita`, `Researchers per million`, `Top-100 universities per capita`, `Homicide / Disaster deaths per 100k`, `Displaced % of pop`, `Conflict deaths per capita`, `Strikes per working-age pop`, `New businesses per capita`, `Trademarks per capita`). *Important: `IC.BUS.NDNS.ZS` is already new business entry density per 1,000 working-age people—do **not** divide it by population again.*
2. **GDP (`% of GDP`):** Macro allocations, balance sheets, and financial/monetary shares (`Gov/Private debt % GDP`, `Budget balance & Current account % GDP`, `Market Cap % GDP`, `Reserve Currency Share / NGDPD`, `R&D % GDP`, `Education spend % GDP`, `Investment & Savings % GDP`, `Gov outlays % GDP`, `Royalty payments % GDP`, `Resource net exports % GDP`).
3. **Domain-Specific Natural Ratios & Scale-Free Rates:** Output per worker (`PWT.RGDPO / EMP`), `Turnover ratio`, `Debt service / Gov revenue`, `Capital productivity` (`GDP growth / Inv %`), `Energy self-sufficiency` (`Prod / Cons`), institutional/well-being surveys (`V-Dem`, `TI CPI`, `WHR`, `ND-GAIN`), `PISA`, `Gini`, `Unemployment rate`.

### 5.2 Required `build_derived()` Additions & `KEEP_CODES` Updates
Add these builders to `build_derived()` (`Cell 3`), and ensure **all** required inputs (`IMF.NGDPD`, `NY.GDP.MKTP.CD`, `IMF.NGDPDPC`, `NY.GDP.PCAP.CD`, `SP.POP.TOTL`, `SP.POP.1564.TO`, plus all new probe inputs) are listed in `DERIVED_INPUTS` / `CARRIED_SERIES` (`KEEP_CODES` in `Cell 5b`) so none are trimmed:

1. **GDP-Normalized Reserve Currency Shares (`DERIVED.RES_COFER_PCT_GDP`, `DERIVED.RES_FX_PCT_GDP`, `DERIVED.RES_DEBT_PCT_GDP`):**
   * Verify `IMF.NGDPD` vs. `NY.GDP.MKTP.CD / 1e9` unit parity (median ratio across overlapping country-years ≈ `1.0`, i.e., strictly **billions USD**), then compute `gdp_bn = wide("IMF.NGDPD").combine_first(wide("NY.GDP.MKTP.CD") / 1e9)`.
   * Divide each of `IMF.COFER_SHARE`, `BIS.FX_TURNOVER_SHARE`, and `BIS.INTL_DEBT_CCY_SHARE` by `gdp_bn.replace(0, np.nan)`. Non-Eurozone non-issuers remain `0.0`; `EURO_AREA` remains `NaN` (`INELIGIBLE`).
2. **Per-Capita Conflict & Strikes (`internal_conflict`):**
   * `DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS` = `UCDP.INTERNAL_CONFLICT_DEATHS / SP.POP.TOTL`.
   * `DERIVED.PER_CAPITA.ILO_STRIKES_DAYS` = `ILO.STRIKES_DAYS_NOT_WORKED / wide("SP.POP.1564.TO").combine_first(wide("SP.POP.TOTL"))`.
   * `DERIVED.PER_CAPITA.ILO_STRIKES_COUNT` = `ILO.STRIKES_COUNT / wide("SP.POP.1564.TO").combine_first(wide("SP.POP.TOTL"))`.
3. **Normalized Innovation Outputs (`productivity_gauge/culture/innovation`):**
   * `DERIVED.PER_CAPITA.IC_BUS_NREG` = `IC.BUS.NREG / SP.POP.TOTL`.
   * `DERIVED.PER_CAPITA.IP_TMK_RSCT` = `IP.TMK.RSCT / SP.POP.TOTL`.
   * `DERIVED.ROYL_PAY_PCT_GDP` = `BM.GSR.ROYL.CD / gdp_usd` (with `DERIVED.ROYL_REC_PCT_GDP` = `BX.GSR.ROYL.CD / gdp_usd` as fallback), where `gdp_usd = wide("NY.GDP.MKTP.CD").combine_first(wide("IMF.NGDPD") * 1e9)`.
   * *(Keep `BX.GSR.ROYL.CD` raw USD in `strength_determinants/innovation_and_technology/royalties_received` because that component is explicitly `kind="size"`.)*
4. **Real Policy Rate (`indebtedness_gauge/monetary_policy`):**
   * `DERIVED.REAL_POLICY_RATE` = `BIS.CBPOL.POLICY_RATE_END - wide("IMF.PCPIPCH").combine_first(wide("FP.CPI.TOTL.ZG"))`.
5. **Smoothed Disaster Mortality (`acts_of_nature`):**
   * `DERIVED.EMDAT_DISASTER_MORT_5Y_PC` = `(OWID.EMDAT_DISASTER_DEATHS / SP.POP.TOTL * 100_000.0).rolling(5, min_periods=3).mean()`.
6. **Retain `IMF.NGDPDPC` and `NY.GDP.PCAP.CD` in `CARRIED_SERIES`:** Required for KNN conditioning and $\ln(\text{NGDPDPC})$ residualization (§8) even though `cost_proxy` is removed from `GAUGE_TREE`.

---

## 6. `[prep]` Stage 2: S-2 Screening & Pruned Live `GAUGE_TREE`

### 6.1 S-2 Screening Rules
* Load `OBS_WEIGHTS` from `silver.observations` (`WHERE family = 'country'`) inside `[prep]`.
* Keep Tukey `3 * IQR` lower fences on `weighted_cov_%` and `weighted_recent_%` plus `rankable_recent` (`>= MIN_CROSS_SECTION` reporting countries in at least one year `>= STALE_BEFORE`).
* Apply the **strict single recency cutoff** (`latest_actual_year >= STALE_BEFORE`) uniformly across all indicators—no exemptions for slow-cadence series or historical event snapshots.

### 6.2 Pruned Live `GAUGE_TREE` Specification (Zero `gap()` Placeholders)
Remove all static `gap(...)` calls (`PROPRIETARY`, `NO_PUBLIC_ROUTE`, `MANUAL_DOWNLOAD`, `HEAVY`, `OWNER_SKIP`) and failed runtime probes from the active `GAUGE_TREE`. **Preserve all live fallback `alts` chains** (`exact > substitute_source > proxy_concept`) so S-3 continues picking the best S-2-passing tier. For any leaf where `gap()` components are removed, call `norm([...])` across the remaining non-gap components so nominal relative weights are preserved cleanly before S-3 runs:

1. **`future_growth`:**
   * `working_age_growth` (`weight = 0.25`): `DERIVED.WORKING_AGE_GROWTH_FWD10` (`direction = +1`, un-residualized).
   * `growth_per_worker` (`weight = 0.75`): `0.65` `@productivity_gauge` + `0.35` `@indebtedness_gauge`. *(Effective weights: `48.75%` productivity, `26.25%` indebtedness, `25.00%` working-age demographics.)*
2. **`productivity_gauge` (`0.70` What You Pay vs. What You Get / `0.30` Culture):**
   * **`what_you_pay_vs_what_you_get` (`4` leaves @ `0.25` each):**
     * `education_cost_quality_adj`: Remove additive `cost_proxy`. Keep `quality` (`0.50`, `DERIVED.PISA_MEAN` > `UIS.CR3`, transformed via log-OLS residual vs. $\ln(\text{NGDPDPC})$) and `attainment` (`0.50`, `HDR.MYS` > `HDR.EYS` > `SE.TER.CUAT.BA.ZS`, transformed via OLS residual vs. $\ln(\text{NGDPDPC})$).
     * `labor_productivity_cost_adj`: Remove additive `cost_proxy`. Keep `output_per_worker` (`1.00`, `PWT.RGDPO_PER_WORKER` > `SL.GDP.PCAP.EM.KD`, transformed via log-OLS residual vs. $\ln(\text{NGDPDPC})$).
     * `working_hard`: `avg_hours` (`2/3`, `HOURS_WORKED_WEEKLY`) + `dependency_ratio_10y_fwd_change` (`1/3`, `DERIVED.DEPENDENCY_RATIO_CHG_FWD10`, `-1`), residualized vs. $\ln(\text{NGDPDPC})$.
     * `investing`: `norm([...])` over `investment_pct_gdp` (`3.1`), `household_savings_rate` (`3.1`), `capital_productivity` (`3.1`), `capital_stock_growth` (`3.1`), `income_volatility` (`2.6`), `inflation_volatility` (`2.6`); all residualized vs. $\ln(\text{NGDPDPC})$.
   * **`culture` (`6` leaves @ `1/6` each; all components residualized vs. $\ln(\text{NGDPDPC})$):**
     * `corruption`: `TI.CPI` (`0.50`), `VDEM.v2exthftps` (`1/6`), `VDEM.v2excrptps` (`1/6`), `VDEM.v2clrspct` (`1/6`).
     * `bureaucracy`: Equal weights across `RQ.EST` (`+1`), `GE.EST` (`+1`), and any S-2-passing B-READY regulatory/operational indicators (`+1`).
     * `rule_of_law`: Equal weights across `VDEM.v2cltrnslw` (`+1`), `VDEM.v2xcl_prpty` (`+1`), `RL.EST` (`+1`), and any S-2-passing B-READY dispute-resolution indicators (`+1`).
     * `savoring_life_vs_achieving`: `observed_outcomes` (`1.00`, `HOURS_WORKED_WEEKLY`; 7 WVS gaps pruned).
     * `innovation`: `norm([...])` preserving `50%` Inputs (`GB.XPD.RSDV.GD.ZS` `0.125`, `SP.POP.SCIE.RD.P6` `0.125` → normalized to `0.25` each) and `50%` Outputs (`DERIVED.PER_CAPITA.IP.PAT.RESD` `0.125`, `DERIVED.ROYL_PAY_PCT_GDP` `0.125`, `DERIVED.PER_CAPITA.IC_BUS_NREG` `0.0625`, `IC.BUS.NDNS.ZS` `0.0625`, `DERIVED.PER_CAPITA.IP_TMK_RSCT` `0.0625` → normalized over `0.4375`; GEM/WIPO website gaps pruned).
     * `self_sufficiency`: `norm([...])` over `HOURS_WORKED_WEEKLY` (`0.25`), `SL.TLF.CACT.MA.ZS` (`1/12`), `OECD.EFFECTIVE_RETIREMENT_AGE` (`1/12`), `GC.XPN.TRFT.ZS` (`0.125`), `GC.XPN.TOTL.GD.ZS` (`0.125`), `OECD.EPL` (`1/12`) (plus `ILO_CB` / `OECD_MINW` only if kept by S-2; `VACATION.DAYS` gap pruned).
3. **`indebtedness_gauge` (`0.50` Debt Levels & Flow / `0.50` Monetary Policy):**
   * `debt_levels_and_flow`: Equal weights across surviving series (`gov_debt_gdp`, `private_debt_gdp`, `debt_growth_minus_income`, `budget_balance`, `current_account`, `debt_service`, `debt_rel_assets`, plus `foreign_ccy_debt` only if S-2 passes; `credit_rating` & `foreign_held_debt` gaps pruned).
   * `monetary_policy`: Equal weights across `BIS.CBPOL.POLICY_RATE_END` (`-1`), `DERIVED.REAL_POLICY_RATE` (`-1`), and `IMF.PCPIPCH` (`-1`, flipped from `+1` so extreme inflation is penalized rather than rewarded), plus any S-2-passing global IMF rate/money probes.
4. **`strength_determinants` (Empire Score — `EMPIRE_RAW` weights `economic_output: 0.15, financial_center: 0.15, reserve_currency: 0.12, military: 0.12, innovation_and_technology: 0.12, trade: 0.10, education: 0.10, competitiveness: 0.08` normalized to `1.0`; `EUR` omitted):**
   * `competitiveness`: Keep strictly `@productivity_gauge.what_you_pay_vs_what_you_get` (preventing double-counting `culture` and `infrastructure_and_investment`).
   * `trade`: Set `"size_share": 1.0`. `kind="size"` components (`BX.GSR.GNFS.CD`, `TX.VAL.MRCH.CD.WT`) each carry `weight = 0.50` for `Trade Total`; `exports_pc` (`DERIVED.PER_CAPITA.BX.GSR.GNFS.CD`) carries `kind="intensity"`, `weight = 0.0` (Total), and `quality_weight = 1.0` (`TrdQ`).
   * `reserve_currency`: Set `"size_share": 1.0`. `kind="size"` components (`IMF.COFER_SHARE`, `BIS.FX_TURNOVER_SHARE`, `BIS.INTL_DEBT_CCY_SHARE`) each carry `weight = 1/3` for `Reserve Total` (`ResT`); `kind="intensity"` components (`DERIVED.RES_COFER_PCT_GDP`, `DERIVED.RES_FX_PCT_GDP`, `DERIVED.RES_DEBT_PCT_GDP`) each carry `weight = 0.0` (Total) and `quality_weight = 1/3` (`ResQ`).
   * **`quality_only_scores()` & `empire_quality_scores()` (`Cell 6c`) mechanics:**
     * **Critical S-3 / `quality_only_scores()` rule:** `kind="intensity"` components with `weight == 0.0` (when `size_share == 1.0`) must **still be retained by S-3** and scored in `comp_scores` (do not divide by zero when `sum(Total weights) == 1.0`). `quality_only_scores()` must aggregate using `c.get("quality_weight", c["weight"])` (never `0.0`), preventing `ZeroDivisionError` on `trade` and `reserve_currency`.
     * **`empire_quality_scores()`:** Expand from `6` to **7 intensity-enabled determinants** (adding `reserve_currency` alongside `economic_output`, `financial_center`, `military`, `innovation_and_technology`, `trade`, `education`; excluding only `competitiveness`), renormalized via `EMPIRE_RAW`. For `EURO_AREA` countries where `ResQ` is `NaN` (`INELIGIBLE`), aggregate over their `6` non-`NaN` determinants (`ws / w`), reporting `weight_present` accordingly rather than suppressing their Empire Quality score.
5. **Remaining Gauges:**
   * **`happiness_index`:** Standalone gauge with `WHR.LIFE_LADDER` (`1.00`, plus any WHR Table 2.1 sub-column that clears S-2; `WVS.HAPPY` pruned).
   * **`acts_of_nature`:** `1/3` each across `NDGAIN.VULNERABILITY` (`-1`), `NDGAIN.READINESS` (`+1`), and `DERIVED.EMDAT_DISASTER_MORT_5Y_PC` (`-1`) (`COVID` removed).
   * **`internal_conflict`:** Equal `0.20` weights across `VDEM.v2cagenmob` (`-1`), `VDEM.v2x_clphy` (`+1`), `DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS` (`-1`), `DERIVED.PER_CAPITA.ILO_STRIKES_DAYS` (`-1`), and `DERIVED.PER_CAPITA.ILO_STRIKES_COUNT` (`-1`) (`CLINE`/`GDELT` gaps pruned).
   * **`health_index`, `governance_rule_of_law`, `wealth_values_gap`, `infrastructure_and_investment`, `geology`, `resource_allocation_efficiency`, `character_determination_civility`:** Prune any `gap()` items and call `norm([...])` over remaining live components (`SE.PRM.ENRL` restored in `education`; any `WIPO.GII_SCORE` / probe passing S-2 wired appropriately).

---

## 7. `[prep]` Stage 3: Temporal Prep, Unconditional KNN & Provenance Tracking

Execute this exact sequence inside `run_gauge_engine()` (or a dedicated `[prep]` helper called by it) across `years = range(YEAR_FLOOR, TARGET_END_YEAR + 1)` and `countries = UNIVERSE`:

1. **Deduplicated Raw Wide Matrices (`wide`) & Unified Income Proxy:**
   * Pivot each **unique** resolved `indicator_code` (both `size` and `intensity` series) **plus** `IMF.NGDPDPC` and `NY.GDP.PCAP.CD` once into `(years x UNIVERSE)` matrices.
   * Build a unified `_INCOME_PROXY` matrix: `wide["IMF.NGDPDPC"].combine_first(wide["NY.GDP.PCAP.CD"])` so KNN uses the fullest available nominal GDP per capita signal.
   * Apply initial `INELIGIBLE` masks (`EURO_AREA` set to `NaN` on all `6` reserve-currency series; `LANDLOCKED` set to `NaN` on `UNCTAD.LSCI`).
2. **Bounded Temporal Interpolation & Carry-Forward:**
   * Linearly interpolate internal gaps up to **3 consecutive years**: `interpolate(method="linear", axis=0, limit=3, limit_area="inside")`.
   * Carry forward each country's most recent observation up to **3 years**: `ffill(limit=3)` (never backward-filled before a country's first observation, and never past `TARGET_END_YEAR`).
   * Capture boolean matrix **`was_observed[code] = wide[code].notna()`** *prior* to KNN.
3. **Unconditional Cross-Sectional KNN Imputation:**
   * For each year `y` in `years`:
     * Select all feature columns in `wide` (resolved codes + `_INCOME_PROXY`) that have **`>= MIN_CROSS_SECTION` non-`NaN` countries** in year `y`. (Skip columns with `< MIN_CROSS_SECTION` non-`NaN` countries in year `y` so ultra-sparse early historical decades are not fabricated; skip year `y` if fewer than `MIN_CROSS_SECTION` countries have any data.)
     * Pre-transform heavily right-skewed non-negative scale/count columns (`min >= 0` and sample skewness `> 2.0` -> `log1p`), standardize each eligible column (`mean=0, std=1` over observed values), run **`sklearn.impute.KNNImputer(n_neighbors=5, weights="distance")`** unconditionally across all `250` countries, un-standardize / apply `expm1`, and clip imputed values to that column-year's observed `[min, max]` bounds.
     * Write imputed values back into `wide[code].loc[y]` **only where `wide[code].loc[y]` was `NaN`** (never overwriting real/interpolated/carried-forward observations or `0.0`s).
4. **Post-KNN `INELIGIBLE` Re-Mask (Mandatory):**
   * Immediately re-set `INELIGIBLE` cells (`EURO_AREA` on all `6` reserve-currency series; `LANDLOCKED` on `UNCTAD.LSCI`) back to **`NaN`**, guaranteeing KNN never imputes Eurozone national currency shares or landlocked ports while leaving non-Eurozone non-issuers' `0.0`s intact.
5. **Provenance Tracking (`weight_present`, `imputed_share`, & `rank_support`):**
   * For every scored component `(c, y)`:
     * `is_scored = wide[code].notna()`
     * `is_obs = was_observed[code] & is_scored`
     * `is_imp = (~was_observed[code]) & is_scored`
   * Aggregate across active weights in every leaf, parent node, `quality_only_scores()`, and `empire_quality_scores()`:
     * **`weight_present`**: Fraction of active node weight backed by **`is_obs`** (real, linearly interpolated, or bounded carried-forward data).
     * **`imputed_share`**: Fraction of active node weight backed by **`is_imp`** (KNN-filled data).
     * *(For `size_share == 1.0` gauges like `trade` and `reserve_currency`, `Total` tracks weights over `size` components and `quality_only_scores()` tracks weights over `quality_weight`.)*
   * In `rank_support.parquet`, record both **`n_observed`** (pre-KNN `was_observed` count) and **`n_ranked`** (post-KNN scored count entering cross-sectional ranking).

---

## 8. `[prep]` Stage 4: Value-for-Money Ratios, Income Residualization & Scoring

1. **Income Predictor (`x_ln_gdp_pc`):** From the post-KNN `_INCOME_PROXY` matrix, compute `np.log(income_proxy.clip(lower=1e-6))`.
2. **Cross-Sectional OLS Residualizer `residualize_against_income(mat, x_ln_gdp_pc, use_log_y=False)`:**
   * For each year `y` with `>= MIN_CROSS_SECTION` valid `(x, y_val)` pairs:
     * If `use_log_y=True`, set `y_val = np.log(y_val.clip(lower=1e-6))`.
     * Winsorize `x` and `y_val` at the `[1st, 99th]` percentiles **solely to fit the OLS slope and intercept** $(\hat{\alpha}, \hat{\beta})$ robustly, then compute raw residuals $\hat{\epsilon} = y_{\text{val}} - (\hat{\alpha} + \hat{\beta} x)$ for all valid countries.
   * *Log transform rule:* Only `use_log_y=True` where the indicator is strictly positive and ratio-scaled (`DERIVED.PISA_MEAN`, `PWT.RGDPO_PER_WORKER`). Keep `use_log_y=False` for `HDR.MYS` (low values near `0–1`) and all `working_hard` / `investing` / `culture` indicators (several indices such as `V-Dem`, `WGI`, `DERIVED.CAPITAL_PRODUCTIVITY`, `PWT.RKNA_GROWTH`, and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` take negative values).
3. **Explicit Residualization Routing:**
   * **Value-for-Money Ratio Leaves:**
     * `productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj`: `quality` (`use_log_y=True`), `attainment` (`use_log_y=False`).
     * `productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj`: `output_per_worker` (`use_log_y=True`).
   * **Income-Adjusted Productivity & Culture Leaves (`use_log_y=False`):**
     * All components under `productivity_gauge/what_you_pay_vs_what_you_get/working_hard`, `.../investing`, and all 6 leaves under `productivity_gauge/culture/*`.
   * **Un-Residualized (Global Rank Only):**
     * `future_growth/working_age_growth`, `indebtedness_gauge`, `strength_determinants` (except `competitiveness` via `@productivity_gauge.what_you_pay_vs_what_you_get`), `health_index`, `happiness_index`, `acts_of_nature`, `governance_rule_of_law`, `internal_conflict`, `wealth_values_gap`, `geology`, `infrastructure_and_investment`, `resource_allocation_efficiency`, and `character_determination_civility`.
4. **Direction & `0–100` Ranking:**
   * Multiply each prepared matrix by `alt.direction` (`+1` or `-1`), rank cross-sectionally per year where `n >= MIN_CROSS_SECTION` (`(rk - 1) / (n - 1) * 100.0`), and aggregate bottom-up through `GAUGE_TREE`.
   * Write `component_scores.parquet`, `node_scores.parquet` (including both `weight_present` and `imputed_share`), and `rank_support.parquet` to `data/dalitest/out/`.

---

## 9. `[qa / audit]` Reference & Validation Updates

Keep the Appendix audit ledger and benchmark validation suite cleanly at the bottom of the notebook, updated for the finalized specs:
* **`PRUNED_GAP_PROVENANCE` & `build_ledger()`:** Because static `gap()` calls are pruned out of `GAUGE_TREE`, move their `(source_id → reason)` provenance into a static `PRUNED_GAP_PROVENANCE` lookup inside `[qa / audit]` and have `build_ledger()` check `PRUNED_GAP_PROVENANCE` before falling back to `NO_CONSUMER`—so pruned Appendix items (`WVS`, `GEM`, `GFCI`, `RATING`, `VC`, `BLOOMBERG`, `INFRA`, `GDELT`, `CLINE`, `USGS`, `VACATION`, `DEBT_FOR`, `GFP`, `CSET`) continue reporting accurate `gap` provenance rather than misreporting as `skipped / NO_CONSUMER`.
* **`V-1` Assertions (`7b`):** Update `APPENDIX_WEIGHTS` and `EXCLUDED_COMPONENTS` assertions to match the finalized `GAUGE_TREE` (`working_age_growth` in `future_growth`, `GE.EST` in `culture/bureaucracy`, `RL.EST` in `culture/rule_of_law`, `cost_proxy` removed, `0` `gap()` calls in `GAUGE_TREE`).
* **`V-2`–`V-5` Benchmarks:**
  * Enable `p.135 Reserve Currency Quality (ResQ)` comparison against `APPENDIX_REFERENCE["ResQ"]`.
  * Compare `2023` (historical Appendix parity check) and `TARGET_END_YEAR` against `APPENDIX_REFERENCE`, confirming directional improvement on `Productivity`, `What You Pay vs. What You Get`, `Edu/Labor cost-quality`, `Culture`, and `Future Growth`.
  * Report summary distributions of `weight_present` vs. `imputed_share` across `DALIO_24`, `DALIO_35`, and `UNIVERSE`.

---

## 10. Acceptance Criteria

1. **`[ingest]` Isolation:** No cell in `[ingest]` imports `duckdb`, reads `silver.observations`, or references `OBS_WEIGHTS`.
2. **Ingestion & Clean Live Tree:** `GAUGE_TREE` has `0` `gap(...)` calls; `SE.PRM.ENRL` ingests (`>0` rows); `open_probes` snapshot fallback is removed; `0` unresolved `dead` or un-handled `dropped` components remain after S-2/S-3.
3. **Denominator & Empire Parity:** `ResQ` (`share / NGDPD`), `internal_conflict` (per capita), and `culture/innovation` (per capita / `% of GDP`, without double-normalizing `IC.BUS.NDNS.ZS`) follow the 3-rule heuristic; `Trade Total` and `Reserve Total` use `size_share = 1.0`, `TrdQ`/`ResQ` compute cleanly in `quality_only_scores()`, and `empire_quality_scores()` aggregates all `7` intensity-enabled determinants without zero-weight errors or dropping `EURO_AREA` countries.
4. **Dynamic Dates, KNN & Provenance:** `0` rows with `year >= PROJ_FROM` enter scoring; `0` series with `latest_actual_year < STALE_BEFORE` clear S-2; `INELIGIBLE` cells (`EURO_AREA` reserve currency `ResT`/`ResQ`, `LANDLOCKED` `UNCTAD.LSCI`) remain `NaN` after KNN while non-Eurozone non-issuers preserve `0.0`; `weight_present` reflects pre-KNN real/interpolated/carried-forward weight and `imputed_share` reflects KNN-filled weight.
5. **Validation:** `Empire Total` and `Empire Quality` retain strong correlation ($\rho \ge 0.80$ / $\ge 0.90$) with `p.135`, while `Productivity`, `Culture`, `What You Pay`, `Edu/Labor cost-quality`, and `Future Growth` show substantial correlation improvement over the un-calibrated MVP.