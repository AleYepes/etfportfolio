# Functional Requirements Document (FRD): Gauge Model Notebook MVP Audit & Repair Specification

**Target Artifacts:** `test_dalio_gauges.ipynb` (canonical executable notebook) and `test_dalio_gauges.md` (exported markdown mirror)  
**Output Artifacts:** `data/dalitest/raw/*/data.parquet`, `data/dalitest/out/{component_scores,node_scores,rank_support}.parquet`  
**Date:** 29 November 2026  
**Scope:** Repair and finalize the single-notebook MVP (`test_dalio_gauges.ipynb` / `.md`) so its ingestion, derived builders, screening, imputation, calibration, scoring, and audit suite are mathematically sound, bug-free, and ready for clean migration into `etfportfolio/ingest/` and `etfportfolio/prep/`. **Do not** split the notebook into repository packages in this pass; keep the single-notebook three-section layout (`[ingest]` → `[prep]` → `[qa / audit]`).

---

## 1. Self-Contained System Context & Architecture Invariants

Because the repairing agent does not have access to prior conversations, diagnostic scripts, or earlier FRDs, this section establishes the full baseline architecture of `test_dalio_gauges.md` / `.ipynb`:

### 1.1 Purpose & Two Gauge Families
The notebook scores sovereign economies globally from `1950` to `TARGET_END_YEAR` (`CURRENT_YEAR - 1`, currently `2025`) on a unified **`0–100` cross-sectional percentile rank** scale across two composite families:
1. **Structural Strength ("Empire") Gauges (`strength_determinants`):** Eight pillars (`economic_output: 0.15`, `financial_center: 0.15`, `reserve_currency: 0.12`, `military: 0.12`, `innovation_and_technology: 0.12`, `trade: 0.10`, `education: 0.10`, `competitiveness: 0.08`, normalized over `0.94` in `EMPIRE_RAW`) combining absolute scale (`kind="size"`) and per-capita/GDP-normalized efficiency (`kind="intensity"`) into `Total` (`node_scores.parquet`) and `Quality Only` (`quality_only_scores()` / `empire_quality_scores()`). Eurozone aggregate `EUR` is omitted so every row maps to a single sovereign country.
   * `trade` and `reserve_currency` use `size_share = 1.0` (`Total` weights are `100%` on `size` components and `0.0` on `intensity` components, while `intensity` components carry `quality_weight` summing to `1.0` for `TrdQ`/`ResQ`).
   * `empire_quality_scores()` aggregates across the `7` intensity-enabled determinants (all except `competitiveness`). For `EURO_AREA` members (where `reserve_currency` is `INELIGIBLE` / `NaN`), `empire_quality_scores()` aggregates over their `6` non-`NaN` determinants (`ws / w`) while reporting `weight_present` against the full `7`-determinant denominator (`tot_qw`).
2. **Economic Health, 10-Year Growth & Standalone Gauges:**
   * `future_growth`: `0.25` `working_age_growth` (`DERIVED.WORKING_AGE_GROWTH_FWD10`) + `0.75` `growth_per_worker` (`0.65` `@productivity_gauge` + `0.35` `@indebtedness_gauge`).
   * `productivity_gauge`: `0.70` `what_you_pay_vs_what_you_get` (`education_cost_quality_adj`, `labor_productivity_cost_adj`, `working_hard`, `investing` at `0.25` each) + `0.30` `culture` (`corruption`, `bureaucracy`, `rule_of_law`, `savoring_life_vs_achieving`, `innovation`, `self_sufficiency` at `1/6` each).
   * `indebtedness_gauge`: `0.50` `debt_levels_and_flow` + `0.50` `monetary_policy`.
   * Standalone gauges: `health_index`, `happiness_index`, `infrastructure_and_investment`, `resource_allocation_efficiency`, `geology`, `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, `wealth_values_gap`.

### 1.2 Three-Section Boundary & Operational Notes
The notebook is organized into three sequential sections matching the future `etfportfolio` medallion migration:
* **`[ingest]` (Cells `0`, `1`, `2a`–`2ad`):** Bronze raw fetchers writing standardized long schemas (`country_code, indicator_code, year, value, source, is_projection`) to `data/dalitest/raw/<source>/data.parquet` via `cached()`. **Strict rule:** `[ingest]` must have **zero** imports of `duckdb` and **zero** references to `silver.observations` or `OBS_WEIGHTS`. It fetches unconditionally across `UNIVERSE`.
* **`[prep]` (Cells `3a`, `3b`, `5a`, `5b`, `6`, `6c`):** Pure offline transformation layer:
  1. **Cell `3a`:** Loads `OBS_WEIGHTS` from `data/etf.duckdb` (`SELECT * FROM silver.observations WHERE family = 'country'`, mapping `ISO2` `code` → `ISO3` via `country_converter` across `109` held countries, falling back to `DALIO_35` equal weights if DuckDB is unavailable). *Operational warning:* `data/etf.duckdb` is ~`13 GB` and holds a DuckDB file lock when another process (e.g., an active Jupyter kernel) is attached; do not copy it to `/tmp` or run concurrent kernels against it.
  2. **Cell `3b`:** Assembles `df_raw_master`, runs `build_derived()` **before** filtering out `is_projection == True` rows (so `DERIVED.WORKING_AGE_GROWTH_FWD10` and `DERIVED.DEPENDENCY_RATIO_CHG_FWD10` at `y <= TARGET_END_YEAR` can read `WB-PROJ` `PROJ.*` rows at `y + 10`), and combines into `df_full`.
  3. **Cell `5a`:** Runs **S-1** (`df_cov` coverage panel) and **S-2** (`df_screen`): Tukey `3 * IQR` lower fences on `weighted_cov_%` (`70.86%` in current run) and `weighted_recent_%` (`33.66%` in current run), `rankable_recent` requiring `>= MIN_CROSS_SECTION` countries in at least one year `>= STALE_BEFORE`, and strict recency `latest_actual_year >= STALE_BEFORE` (no exemptions).
  4. **Cell `5b`:** Retains `KEEP_CODES` (`TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES`) and runs **S-3** (`_resolve_node`) over `RAY_DALIO_GAUGE_TREES` (`exact > substitute_source > proxy_concept`), renormalizing weights across surviving components/children and preserving `quality_weight` for `kind="intensity"` components even when `weight == 0.0`.
  5. **Cell `6`:** Runs `run_gauge_engine()`: pivots unique series (`years = 1950..TARGET_END_YEAR`), builds `_INCOME_PROXY = IMF.NGDPDPC.combine_first(NY.GDP.PCAP.CD)`, applies initial `INELIGIBLE` masks (`EURO_AREA` `21` members on all `6` reserve-currency series; `LANDLOCKED` `44` members on `UNCTAD.LSCI`), performs bounded temporal interpolation & carry-forward (`<= 3` years), captures `was_observed`, runs annual cross-sectional `KNNImputer(n_neighbors=5, weights="distance")` (with `log1p` for non-negative skewed series `skew > 2.0`, Z-standardization, and `[min, max]` clipping), **re-applies `INELIGIBLE` masks post-KNN**, applies income adjustment / residualization (`_resid_mode()`), computes `0–100` cross-sectional percentile ranks (`(rk - 1) / (n - 1) * 100.0` where `n >= MIN_CROSS_SECTION`), aggregates bottom-up, tracks provenance (`weight_present` = pre-KNN observed/interpolated/carried-forward weight; `imputed_share` = KNN-filled weight), and writes `component_scores.parquet`, `node_scores.parquet`, and `rank_support.parquet` to `data/dalitest/out/`.
  6. **Cell `6c`:** Computes `quality_only_scores()` and `empire_quality_scores()`.
* **`[qa / audit]` (Cells `7a`, `7b`):** Read-only diagnostic ledger (`APPENDIX_SOURCES`, `PRUNED_GAP_PROVENANCE`, `EXCLUDED_COMPONENTS`, `build_ledger()`), alternative-agreement checks, and `V-1..V-5` Spearman validation against Dalio's Appendix D benchmarks (`APPENDIX_REFERENCE`, evaluated over `DALIO_24` = `23` sovereign ISO3 codes and `DALIO_35` = `35` ISO3 codes).

### 1.3 Dynamic Calendar Anchors & Key Constants
* `CURRENT_YEAR = datetime.date.today().year` (`2026`)
* `TARGET_END_YEAR = CURRENT_YEAR - 1` (`2025`)
* `PROJ_FROM = CURRENT_YEAR` (`2026` — **zero** rows with `year >= PROJ_FROM` may enter scoring)
* `STALE_BEFORE = TARGET_END_YEAR - 3` (`2022` — strict 4-year active window)
* `YEAR_FLOOR = 1950`, `MIN_CROSS_SECTION = 30`
* **Three-Rule Denominator Principle:** Every non-`kind="size"` metric must be normalized per capita (`SP.POP.TOTL` or `SP.POP.1564.TO`, noting `IC.BUS.NDNS.ZS` is already per 1,000 working-age people), `% of GDP`, or a scale-free natural ratio.
* **Notebook Execution & Sync Workflow:** Always make edits in `test_dalio_gauges.ipynb`, execute it top-to-bottom (e.g. `.venv/bin/jupyter nbconvert --to notebook --execute --inplace test_dalio_gauges.ipynb`), and regenerate `test_dalio_gauges.md` via `.venv/bin/jupyter nbconvert --to markdown test_dalio_gauges.ipynb` (`nbconvert 7.17.2` is installed in `.venv`; `jupytext` is not installed). Do not read raw `.ipynb` JSON wholesale into context; manipulate cells programmatically with `nbformat`.

---

## 2. Summary of Critical Bugs & Defects Found in Current MVP

An exhaustive audit of `test_dalio_gauges.md`, `data/dalitest/raw/*/data.parquet`, and `data/dalitest/out/*.parquet` identified **eight bugs/defects** across ingestion, derived builders, temporal prep, KNN, calibration, and audit metadata:

| ID | Severity | Component / Cell | Summary of Defect | Observed Symptom in Current Artifacts |
| :--- | :--- | :--- | :--- | :--- |
| **B-1** | **Grave** | `fetch_ndgain()` (Cell `2h`) | Zip filename matching tags both raw index CSVs and GDP-adjusted `delta` CSVs with identical `NDGAIN.READINESS` / `NDGAIN.VULNERABILITY` codes; `drop_duplicates(keep="first")` keeps the delta. | `ndgain/data.parquet` has `868,451` duplicate rows (`5,640` conflicting Readiness & `5,610` conflicting Vulnerability groups). In `2025`, `SGP` scores `2.0` on `disaster_readiness` and `1.2` on `climate_vulnerability` (`USA` `17.7`, `CHE` `15.7`). |
| **B-2** | **Grave** | `fetch_oecd_labour()`, `fetch_pip()`, `fetch_ilostat()` (Cells `2t`, `2n`, `2j`) | Missing sub-dimension filters allow multiple conflicting observations per `(country_code, indicator_code, year)` into bronze caches; `keep="first"` picks arbitrarily. | `oecd_lab`: `1,026 / 1,028` duplicate `OECD.EPL` groups conflict (`USA` 2019 has `[0.0933, 0.8160, 0.7658, 0.6731]`). `pip`: `333` conflicting duplicate groups (`HTI` 2012 Gini `[0.411, 0.605]`). `ilostat`: `4,341` exact duplicate strike rows. |
| **B-3** | **Grave** | `fetch_imf_cofer()` & `build_derived()` `ResQ` (Cells `2e`, `3b`) | (a) `COFER_ISSUERS["CHF"]` includes `LIE` (inconsistent with `BIS_CCY_COUNTRY`). (b) `0.0 / NaN -> NaN` when GDP is missing causes KNN to hallucinate positive `ResQ` for non-issuers. | In `2025` `cofer_share_gdp` (`ResQ`), **`LIE` ranks #1 (`100.0`)** above `USA` (`98.7`), and KNN-imputed non-issuers **`GIB` (`99.6`), `JEY` (`99.1`), and `ERI` (`95.6`)** also outrank `USA`, `JPN`, `GBR`, and `CHE`. |
| **B-4** | **Grave** | `prepare_income_adjusted()` vs `residualize_against_income()` (Cell `6`) | `residualize_against_income()` is dead code; `education_cost_quality_adj` uses `cost_value_z` (`z(y) - z(ln(x))`), collapsing correlation with Appendix D p.164. | `V-2` `p.164 Edu cost-qual` achieves **`rho = -0.145` (2023) / `0.006` (2025)** (`quality` alone `-0.252`). Using `cost_ratio_log` (`ln(y) - ln(NGDPDPC)`, matching `labor_productivity_cost_adj`) yields **`rho = +0.864`** (`0.853` PISA alone, `0.884` MYS alone). |
| **B-5** | **Grave** | `run_gauge_engine()` temporal prep & `fetch_owid_pisa()` (Cells `2z`, `6`) | `.interpolate(limit=3, limit_area="inside").ffill(limit=3)` chains two 3-year operations into a 6-year synthetic bridge stamped `observed=True`; `owid_pisa` `csvType=filtered` only fetched `2025` (missing PISA `2022`). | `DERIVED.PISA_MEAN` ends in `2018` (EdStats) and jumps to `2025` (OWID); `2019–2021` are interpolated and `2022–2024` are forward-filled from interpolated `2021`, all falsely marked `observed=True` (`n_observed=70` in `2022–2024`). |
| **B-6** | **High** | `indebtedness_gauge/monetary_policy` & `fetch_bis()` (Cells `2k`, `5b`) | (a) Dormant loop appends 11 duplicate probe components at `weight=1.0` (`5×` core weights). (b) `lending_rate` & `money_growth` are both `dropped` in S-3 (`Non-live S-3 components: 2`). (c) `BIS.CBPOL` drops Euro Area `XM`, leaving `DEU/FRA/ITA/ESP/NLD` missing post-1998. | `monetary_policy` has only 3 of 5 components, correlates `-0.064` (2023) / `-0.262` (2025) with `p151_debt_ea`, and `indebtedness_gauge` drops to `rho = -0.010` in `2025`. `BIS.CBPOL` has `0` observed Eurozone countries in `2025`. |
| **B-7** | **High** | `UNIVERSE` & unconditional KNN (Cells `1`, `6`) | `UNIVERSE` includes uninhabited/non-macro territories (`10` with `0` non-synthetic series in `2015–2025`, `29` with `<15` and `0` GDP/pop) that only hold synthetic `0.0`s (`ARWU`, `FAS`, `COFER`, `BIS`). KNN fills their all-`NaN` rows to the global mean. | `13` territories have only `5` `observed` components (all synthetic `0.0`s) and `135` KNN-imputed components; `VAT/BVT/HMD/IOT/SGS/UMI` score `53.39` on `strength_determinants` (`weight_present = 0.193`), and every indicator reports `n_ranked = 250`. |
| **B-8** | **Medium** | `wb_bready`, `wipo_gii`, `rule_of_law`, `qa/audit` (Cells `2ac`, `2ad`, `5b`, `7a`) | `wb_bready` (`100` countries, missing `13/23` `DALIO_24`) drops completely in S-2 and misses `IC.BRE.P1.RF`/`P2.PS`/`P3.OE`; `WIPO.NEW_MAJOR_WEBSITES` (`MNE=100, SYC=99.6`) should be verified in `Index Structure`; `PRUNED_GAP_PROVENANCE` mislabels live `50` (`ER.H2O.INTR.K3`) as discontinued. | `15` unused `wb_bready` series downloaded; `p.176 Rule of Law` `rho = 0.220 / 0.156` (`VDEM.v2xcl_prpty` residualized `rho = -0.387`); `10` ledger items remain `skipped` (`8` `NO_CONSUMER`, `2` `OWNER_SKIP`). |

---

## 3. Detailed Repair Specifications: `[ingest]` (Cells `0`–`2ad`)

### 3.1 Clean `UNIVERSE` of Uninhabited & Non-Reporting Micro-Territories (Addresses **B-7**)
* **Current state (`Cell 1`, lines 241–250):** Initializes `250` ISO3 codes from `country_converter` (omitting `EUR`). Across `2015–2025`, `10` members have literally `0` non-synthetic macro series (`ALA`, `ATF`, `BVT`, `CCK`, `HMD`, `IOT`, `PCN`, `SGS`, `SJM`, `UMI`), `ATA` (Antarctica) has `3`, `VAT` (Vatican) has `1`, and `17` additional tiny dependencies (`BES`, `BLM`, `CXR`, `ESH`, `FLK`, `GGY`, `GLP`, `GUF`, `JEY`, `MTQ`, `MYT`, `NFK`, `REU`, `SHN`, `SPM`, `TKL`, `WLF`) also have `0` GDP or population observations (`29` total with `<15` non-synthetic series).
* **Required repair:**
  1. Explicitly exclude the `12` zero-economy / uninhabited territories from `UNIVERSE` at initialization:
     ```python
     UNIVERSE_EXCLUDE = {
         "EUR", "ATA", "ATF", "BVT", "CCK", "HMD", "IOT", "PCN", "SGS", "SJM", "UMI", "ALA", "VAT"
     }
     ```
     (Also review the `17` tiny dependencies with `0` GDP/population in WDI/IMF — e.g. `BLM`, `CXR`, `NFK`, `TKL`, `SHN`, `FLK`, `SPM`, `WLF`, `ESH`, `MYT`, `GLP`, `MTQ`, `GUF`, `REU`, `BES` — or rely on the §4.3 KNN minimum-observation gate so any entity without macro data stays `NaN` rather than getting fabricated scores.)
  2. **Pair with §4.3 safeguard:** Never let KNN impute rows for entities lacking real macro donor features.

### 3.2 Mandatory Fetcher Primary-Key Invariant & HTTP Standardization
* **Primary-key contract for `tidy()` (`Cell 0`, lines 220–236):** Every fetcher in `[ingest]` **must** return unique rows on `(country_code, indicator_code, year)`.
  * Add an explicit duplicate check inside `tidy()` (or right before writing in `cached()`): if `out.duplicated(["country_code", "indicator_code", "year"]).any()`, raise a `ValueError` with the offending `(indicator_code, count)` diagnostics instead of masking dimension bugs behind `Cell 3b`'s `drop_duplicates(..., keep="first")`.
* **HTTP client consistency (`Cell 2f`, line 681):** `fetch_eia_bulk()` uses bare `requests.get(url, ...)` instead of `http_get()`. Replace with `http_get()` (or `_download_zip_atomic()`) so EIA gets the same retry/backoff handling as all other fetchers.

### 3.3 Fix `fetch_ndgain()` Archive Path Matching (Addresses **B-1**)
* **Root cause (`Cell 2h`, lines 773–800):** `ndgain_countryindex_2026.zip` contains **both** the headline index CSVs (e.g., `resources/readiness/readiness.csv` and `resources/vulnerability/vulnerability.csv`) **and** the GDP-adjusted delta CSVs (e.g., `resources/delta/readiness.csv` and `resources/delta/vulnerability.csv`). Because both have `Path(fn).stem.lower() == "readiness"` / `"vulnerability"`, matching on `stem` alone tagged both sets identically, and `keep="first"` silently kept the negative/zero-centered delta files!
* **Required repair:**
  1. Inspect `z.namelist()` inside `fetch_ndgain()` and filter on the **full archive member path `fn.lower()`** (not just `stem`!): exclude any path containing `"delta"`, `"input"`, `"raw"`, `"score"`, `"component"`, `"gain"`, or sub-indicator folders, and select **only** the canonical headline `readiness.csv` and `vulnerability.csv` files (one file per code).
  2. Assert `0` duplicate `(country_code, indicator_code, year)` rows before returning from `fetch_ndgain()`.
  3. **Verify post-refresh (`REFRESH.add("ndgain")`):**
     * `ndgain/data.parquet` has `0` duplicate `(country_code, indicator_code, year)` rows (`5,760` Readiness rows and `5,700` Vulnerability rows across `1995–2024`).
     * In `2024`: `USA` `NDGAIN.READINESS` is `~0.632` (not `-0.100`), `SGP` `NDGAIN.READINESS` is `~0.749` (not `-0.279`), `CHE` `NDGAIN.READINESS` is `~0.674` (not `-0.107`), `DEU` `NDGAIN.READINESS` is `~0.680` (not `0.004`), and `USA` `NDGAIN.VULNERABILITY` is `~0.317` (not `0.029`).

### 3.4 Fix `fetch_oecd_labour()`, `fetch_pip()`, and `fetch_ilostat()` Duplicate Dimensions (Addresses **B-2**)
1. **`fetch_oecd_labour()` (`Cell 2t`, lines 1559–1570):**
   * `OECD.ELS.JAI,DSD_EPL@DF_EPL` with `MEASURE == "EPL_OV"` still contains multiple series per country-year (varying by `VERSION` `V1`–`V4` and contract type: regular individual dismissals vs. collective dismissals vs. temporary contracts; `USA` 2019 has `[0.0933, 0.8160, 0.7658, 0.6731]`).
   * **Fix:** Inspect the SDMX columns of `DSD_EPL@DF_EPL` (e.g., `VERSION`, `SERIES`, `MEASURE`), filter to a single canonical series (preferring regular contracts / overall `EPL_OV` at the latest standard `VERSION`, falling back deterministically per country only if needed), and assert `0` duplicates on `(country_code, year)` for `OECD.EPL`, `OECD.MIN_WAGE_RATIO`, and `OECD.UNEMP_LONGTERM_SHARE`.
2. **`fetch_pip()` (`Cell 2n`, lines 1275–1297):**
   * World Bank PIP returns multiple rows per `(country_code, reporting_year)` when `reporting_level` (`national` vs `urban` vs `rural`) or `welfare_type` (`income` vs `consumption`) varies (`HTI` 2012 has `0.411` and `0.605`).
   * **Fix:** Filter/prioritize `reporting_level == "national"` first, then deterministically rank `welfare_type` (e.g., consistent preference per country or globally `consumption`/`income`) and deduplicate explicitly before returning, asserting `0` duplicates.
3. **`fetch_ilostat()` (`Cell 2j`, lines 927–941):**
   * `STR_DAYS_ECO_NB_A` and `STR_TSTR_ECO_NB_A` produce `4,341` exact duplicate rows (`0` value conflicts) because extra disaggregation columns (`classif2`, survey source) are not collapsed.
   * **Fix:** Filter total/canonical scope and deduplicate deterministically (matching line 923's `.groupby(["country_code", "year"], as_index=False)["obs_value"].median()` pattern), asserting `0` duplicates.

### 3.5 Fix `fetch_imf_cofer()` (`LIE`) & `fetch_bis()` (`XM` Euro Area Policy Rate) (Addresses **B-3a**, **B-6c**)
1. **`fetch_imf_cofer()` (`Cell 2e`, lines 591–600):**
   * Change `COFER_ISSUERS["CHF"]` from `["CHE", "LIE"]` to `["CHE"]`. Crediting Liechtenstein (`LIE`) with Switzerland's reserve-currency share is inconsistent with `BIS_CCY_COUNTRY` (which maps `"CHF": "CHE"` only) and makes `LIE` score `100.0` (above `USA`) in `ResQ`.
2. **`fetch_bis()` (`Cell 2k`, lines 1024–1049):**
   * BIS `WS_CBPOL` reports national policy rates for Eurozone members only up to `1998`, then switches to `REF_AREA == "XM"` (Euro Area / ECB policy rate) from `1999` onward. Because `to_iso3("XM", src="ISO2")` returns `None`, all `EURO_AREA` members (`DEU`, `FRA`, `ITA`, `ESP`, `NLD`, etc.) drop out of `BIS.CBPOL.POLICY_RATE_END` and `BIS.CBPOL.POLICY_RATE_AVG` post-1998 and get KNN-imputed!
   * **Fix:** Extract `REF_AREA == "XM"` rows from `df_cb` (aggregating `end="last"`, `avg="mean"` by `year`), and broadcast the `XM` policy rate to every `c in EURO_AREA` for any `year >= 1999` (or any year where `c` has no national rate in `df_cb`). Keep national `IMF.PCPIPCH` inflation in `build_derived()` so `DERIVED.REAL_POLICY_RATE = policy_rate - national_inflation` reflects real rate differences across Eurozone economies.

### 3.6 Fix `fetch_owid_pisa()` (`csvType=full`) & Audit `fetch_wipo_gii()` / `fetch_wb_bready()` (Addresses **B-5**, **B-8**)
1. **`fetch_owid_pisa()` (`Cell 2z`, line 2212):**
   * Currently requests `csvType=filtered&useColumnShortNames=false&subject={subj}&sex=both`, which returned **only `year == 2025`** (`87` rows per subject) and omitted PISA `2022` and earlier waves.
   * **Fix:** Switch to `csvType=full` (matching `fetch_owid()` and `fetch_emdat()`) and filter `subject`/`sex` in pandas (verifying whether `2022` and earlier waves are present in OWID's CSV).
2. **`fetch_wipo_gii()` (`Cell 2ad`, lines 2484–2486):**
   * `WIPO.NEW_MAJOR_WEBSITES` (`MNE = 100.0`, `SYC = 99.6`, `NLD = 99.2`, `ISL = 98.8`, `CHE = 98.4`, `DEU = 78.5`, `USA = 68.9`, `IND = 1.1` in `2025`) matched `r"(?i)github|top-level domains|websites"`.
   * **Fix:** Print the exact matched `NUM` and `NAME_STR` from WIPO's `Index Structure` sheet during refresh so it is explicitly audited (confirming whether it is generic TLDs/GitHub commits, which is reasonable across `DALIO_24` despite small-state capping at `100.0`, or whether it should be renamed/pruned).
3. **`fetch_wb_bready()` (`Cell 2ac`, lines 2351–2452):**
   * B-READY Round 1/2 currently covers `100` countries (`2025` only) and misses `13/23` `DALIO_24` (`ARG`, `AUS`, `BRA`, `CHE`, `CHN`, `DEU`, `FRA`, `IND`, `JPN`, `NLD`, `RUS`, `SAU`, `ZAF`), so all `15` series fail S-2 (`weighted_cov_% < 70.86%`). Moreover, `_discover_bready_source_and_codes()` truncated at `targets[:15]` and never fetched `IC.BRE.P1.RF`, `IC.BRE.P2.PS`, `IC.BRE.P3.OE` referenced by `_bready_bureaucracy` in `Cell 5b`.
   * **Fix:** Cleanly remove the dead `wb_bready` fetcher and `_bready_bureaucracy` / `_bready_rol` conditional hooks (since `GE.EST`/`RQ.EST` and `VDEM.v2cltrnslw`/`VDEM.v2xcl_prpty`/`RL.EST` are active), unless a future B-READY edition covers major powers.

---

## 4. Detailed Repair Specifications: `[prep]` (Cells `3a`–`6c`)

### 4.1 Preserve Known `0.0` Reserve-Currency Shares in `build_derived()` (Addresses **B-3b**)
* **Current bug (`Cell 3b`, lines 2813–2822):**
  ```python
  for src_code, out_code in [
      ("IMF.COFER_SHARE", "DERIVED.RES_COFER_PCT_GDP"),
      ("BIS.FX_TURNOVER_SHARE", "DERIVED.RES_FX_PCT_GDP"),
      ("BIS.INTL_DEBT_CCY_SHARE", "DERIVED.RES_DEBT_PCT_GDP"),
  ]:
      s_mat = wide(src_code)
      if not s_mat.empty:
          _emit(s_mat / gdp_bn, out_code, proj_flag=False)
  ```
  When `s_mat == 0.0` (a known non-Eurozone non-issuer) and `gdp_bn` is `NaN` (`GIB`, `JEY`, `ERI`, `PRK`, `CUB`, etc.), `0.0 / NaN` produces `NaN`, and KNN then imputes positive `DERIVED.RES_*_PCT_GDP` values (`GIB = 99.6`, `JEY = 99.1`, `ERI = 95.6` in `2025`!).
* **Required repair:**
  ```python
  res_pct = (s_mat / gdp_bn).mask(s_mat == 0.0, 0.0)
  ```
  This keeps pre-reporting years (`s_mat.isna()`) as `NaN`, divides positive shares by `gdp_bn`, and preserves every known `0.0` non-issuer as `0.0` regardless of whether `gdp_bn` is missing.
  * **Verify:** In `component_scores.parquet`, zero non-issuers (`GIB`, `JEY`, `ERI`, etc.) ever appear with `imputed=True` and `score > 50` on `cofer_share_gdp`, `fx_share_gdp`, or `intl_debt_ccy_share_gdp`.

### 4.2 Fix `indebtedness_gauge/monetary_policy` Weighting, Duplicate Loop & S-3 Drops (Addresses **B-6a**, **B-6b**)
* **Current bugs (`Cell 5b`, lines 3194–3234):**
  1. Lines 3220–3234 append 11 probe components with `weight=1.0` (`5×` the `0.20` weight of the first 5 components) that duplicate fallback series already inside `policy_rate`, `real_policy_rate`, `lending_rate`, and `money_growth`.
  2. `lending_rate` and `money_growth` are the **only 2 `dropped` components in S-3** (`WARN: Non-live S-3 components (dead/dropped): 2`), violating the `0` dead/dropped acceptance criterion. Every candidate series across both `imf_fin` and `wb_wdi` (`IMF.MFS_IR_LENDING_RATE` `9/23` `DALIO_24`, `FR.INR.LEND` `11/23`, `IMF.MFS_IR_DEPOSIT_RATE` `9/23`, `IMF.MFS_BROAD_MONEY_YOY` `9/23`, `FM.LBL.BMNY.ZG` `12/23`, `IMF.MFS_IR_TBILL_RATE` `5/23`, `IMF.MFS_IR_BOND_YIELD` `7/23`) misses `USA`/`DEU`/`FRA`/`GBR`/`SGP`/`SAU` in `2022–2025` and fails the `70.86%` `OBS_WEIGHTS` fence.
* **Required repair:**
  1. **Delete lines 3220–3234 completely.**
  2. **Prune `lending_rate` and `money_growth` cleanly from `_monetary_comps`** (unless an alternative global S-2-passing series such as BIS/OECD yields/M3 is added) and `norm(_monetary_comps)` across the 3 live series (`policy_rate`, `real_policy_rate`, `inflation` at `1/3` each), documenting the pruning in `EXCLUDED_COMPONENTS` so S-3 finishes with **`0` `dead` and `0` `dropped` components**.
  3. Verify post-repair (`§3.5`) that `BIS.CBPOL.POLICY_RATE_END` and `DERIVED.REAL_POLICY_RATE` show `observed=True` for all `EURO_AREA` members (`DEU`, `FRA`, `ITA`, `ESP`, `NLD`, etc.) in `2025`.
  4. **Guard against hyperinflation distortions in `imf_fin` (if ever wired):** Note `IMF.MFS_IR_DEPOSIT_RATE` (`max = 130,592%`) and `IMF.MFS_IR_LENDING_RATE` (`max = 99,765%`) contain historical hyperinflation extremes. Also note in QA that `DERIVED.REAL_POLICY_RATE` (`direction = -1`) awards `ARG` `100.0` in `2025` (due to deeply negative real rates from high inflation) and `JPN` `98.8`, which explains `monetary_policy`'s negative correlation (`-0.064` in `2023`, `-0.262` in `2025`) with `p151_debt_ea`.

### 4.3 Fix Temporal Prep Chaining Bug & Prevent KNN Fabrication for Zero-Data Entities (Addresses **B-5**, **B-7**)
* **Bug 1 (`Cell 6`, line 3750):**
  ```python
  w_b = w.interpolate(method="linear", axis=0, limit=3, limit_area="inside").ffill(limit=3)
  ```
  Chaining `.ffill(limit=3)` onto the already-interpolated matrix turns a 3-year bound into a **6-year** synthetic bridge (`2018` real → `2019–2021` interpolated → `2022–2024` forward-filled from `2021`), stamping all 6 synthetic years `observed = True`.
  * **Fix:** Compute forward-fill **on the raw matrix `w` independently**, not on the output of `interpolate`:
    ```python
    w_interp = w.interpolate(method="linear", axis=0, limit=3, limit_area="inside")
    w_ffill = w.ffill(limit=3)
    w_b = w_interp.combine_first(w_ffill)
    ```
    With this fix, any cell `> 3` years from the last *real* observation (e.g., `2022–2024` when real data is `2018` and `2025`) remains `NaN` in both `w_interp` and `w_ffill`, so it is never falsely stamped `observed=True` (and enters KNN only if `min_n` is met).
* **Bug 2 (Unconditional KNN on all-`NaN` / zero-macro rows, `Cell 6`, lines 3764–3800):**
  * Even after removing the `12` uninhabited/zero-economy territories from `UNIVERSE` (§3.1), tiny dependencies lacking GDP/population should not have `140` components fabricated at the global mean (`~50`).
  * **Fix:** Define `SYNTHETIC_ZERO_CODES = {"ARWU.TOP100_COUNT", "ARWU.TOP500_COUNT", "FAS.NUCLEAR_STOCKPILE", "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE", "DERIVED.RES_COFER_PCT_GDP", "DERIVED.RES_FX_PCT_GDP", "DERIVED.RES_DEBT_PCT_GDP"}`. In each year `y`, compute per-country non-synthetic observed count across `elig_cols` (`non_synth_obs = X_raw[[c for c in elig_cols if c not in SYNTHETIC_ZERO_CODES]].notna().sum(axis=1)`). Only write KNN-imputed values back into `wide[c].loc[y]` (lines 3798–3800) for countries where `non_synth_obs >= 5` (and exclude countries with `< 5` non-synthetic observations from fitting/receiving KNN in year `y`).

### 4.4 Repair Value-for-Money Income Calibration (`education_cost_quality_adj` & `labor_productivity_cost_adj`) (Addresses **B-4**)
* **Current bug (`Cell 6`, lines 3630–3702):**
  * `residualize_against_income()` is defined (lines 3680–3702) and **never called** (dead code).
  * `_resid_mode()` routes `education_cost_quality_adj` to `"cost_value_z"` (`z(y) - z(ln(NGDPDPC))`), which produces **`rho = -0.145` (2023) / `0.006` (2025)** against Dalio's Appendix D p.164 (`quality` alone `-0.252`).
  * `_resid_mode()` routes `labor_productivity_cost_adj` to `"cost_ratio_log"` (`ln(y) - ln(NGDPDPC)`), which achieves **`rho = 0.877` (2023) / `0.873` (2025)** against p.165.
* **Why `cost_value_z` fails and why `cost_ratio_log` works:**
  * Dalio's p.164 ("Quality of education relative to cost") and p.165 ("Labor productivity relative to cost") explicitly reward **value-for-money** (`quality / cost` and `output_per_worker / cost`), so rich high-cost countries (`NOR`, `CHE`) rank low and lower-cost economies rank high (`-ln(NGDPDPC)` correlates `0.876` with `p164` and `0.856` with `p165`). Pure OLS residualization (`residualize_against_income`) is orthogonal to `ln(NGDPDPC)` by construction (`rho = 0.213` on `p164` and `0.610` on `p165`).
  * Replacing `"cost_value_z"` with **`cost_ratio_log` (`ln(y) - ln(NGDPDPC)`)** on `education_cost_quality_adj` (`DERIVED.PISA_MEAN` and `HDR.MYS`) yields **`rho = +0.864`** (`0.853` PISA alone, `0.884` MYS alone) on `2023` data against `p164_qual_neg_cost`.
* **Required repair:**
  1. Route `education_cost_quality_adj` to `"cost_ratio_log"` in `_resid_mode()`, using a safe lower clip for schooling years (e.g., `yv.clip(lower=0.5)` for `attainment` so near-zero `HDR.MYS` values in early decades do not distort `log`, and `yv.clip(lower=1e-6)` for `quality`).
  2. Delete the dead function `residualize_against_income()` and the broken `"cost_value_z"` branch in `prepare_income_adjusted()`, leaving only `"cost_ratio_log"` (`education_cost_quality_adj`, `labor_productivity_cost_adj`) and `"ols"` (`working_hard`, `investing`, and all `6` `culture/*` leaves). Update the `note=` strings on `education_cost_quality_adj` / `labor_productivity_cost_adj` in `RAY_DALIO_GAUGE_TREES`.

### 4.5 Review `culture/rule_of_law` (`VDEM.v2xcl_prpty`) (Addresses **B-8**)
* In `V-2`, `p.176 Culture: Rule of Law` has weak correlation (`rho = 0.220` in `2023`, `0.156` in `2025`), driven by `property_rights` (`VDEM.v2xcl_prpty`: raw `rho = 0.031`, OLS-residualized `rho = -0.387`), whereas `RL.EST` (`+0.415` resid, `+0.640` raw) and `VDEM.v2cltrnslw` (`+0.283` resid, `+0.479` raw) align positively.
* Audit whether `VDEM.v2xcl_prpty` should be dropped from `culture/rule_of_law` (keeping `RL.EST` and `VDEM.v2cltrnslw`, and documenting in `EXCLUDED_COMPONENTS` if removed).

---

## 5. Detailed Repair Specifications: `[qa / audit]` (Cells `7a`–`7b`)

1. **Fix `PRUNED_GAP_PROVENANCE` & Ledger Coverage (`Cell 7a`, lines 4201–4232):**
   * Remove stale entry `50: ("dropped", "DISCONTINUED")` — `ER.H2O.INTR.K3` is **live** in `geology` (`183` countries `1961–2022`; `181` observed in `2025` after `ffill(3)`). Keep `56: ("dropped", "DISCONTINUED")` (`SH.STA.SUIC.P5` ends in `2021 < STALE_BEFORE`).
   * Account explicitly for all `APPENDIX_SOURCES` items currently falling through to `skipped / NO_CONSUMER` (e.g. `2`, `3`, `7`, `10`, `26`, `37`, `57`, `62`, plus `21` and `22` in `SOURCE_REASON`), and add `lending_rate`/`money_growth` (if pruned) or `WIPO.NEW_MAJOR_WEBSITES` (if pruned) cleanly so `build_ledger()` has `0` ambiguous classifications.
2. **Tighten `V-1` Assertions (`Cell 7b`, lines 4646–4768):**
   * Convert critical `V-1` sanity checks into explicit `assert` statements (failing loudly rather than only printing `WARN`):
     * `0` duplicate `(country_code, indicator_code, year)` rows in `df_raw_master` and `df_full`.
     * `0` non-live S-3 components (`dead` or `dropped`).
     * `0` scored rows with `year >= PROJ_FROM`.
     * `0` live series with `latest_actual_year < STALE_BEFORE`.
     * `0` `EURO_AREA` scored rows in `reserve_currency` (`ResT` or `ResQ`).
     * `0` `LANDLOCKED` scored rows in `UNCTAD.LSCI`.
     * `0` non-issuer `imputed=True` rows scoring `> 50` in `reserve_currency` `ResQ`, and `LIE` absent from `COFER_ISSUERS`.
     * `weight_present + imputed_share <= 1.0 + 1e-9` everywhere in `node_scores.parquet`, and `observed & imputed == False` everywhere in `component_scores.parquet`.
   * Keep `V-2`–`V-5` correlation tables and `DALIO_24` / `DALIO_35` / `UNIVERSE` provenance summaries, and verify post-repair improvements on `p.164 Edu cost-qual`, `acts_of_nature`, `indebtedness_gauge`, `ResQ`, and `future_growth`.

---

## 6. Code Hygiene & Porting-Readiness Cleanup (Preparation for `etfportfolio/ingest/` & `etfportfolio/prep/`)

While keeping everything inside the single notebook for this pass, eliminate patterns that block clean migration into `etfportfolio/`:
1. **Remove Dead Code:** Delete `residualize_against_income()`, `"cost_value_z"`, and unused `wb_bready` / `_bready_*` hooks if dropped.
2. **Eliminate Implicit Global Dependencies in Core Functions:** Pass `universe`, `ineligible`, `target_end_year`, `proj_from`, and `out_dir` explicitly as parameters to `tidy()`, `build_derived()`, `run_gauge_engine()`, `quality_only_scores()`, and `empire_quality_scores()` (providing sensible defaults if convenient for notebook ergonomics, without mutating or reading hidden globals).
3. **Ensure Re-Run Determinism & Sync:** Set `REFRESH` to include all modified fetchers (`{"ndgain", "oecd_lab", "pip", "ilostat", "imf_cofer", "bis", "owid_pisa"}` plus `"wipo_gii"` if audited), execute `test_dalio_gauges.ipynb` top-to-bottom (`nbconvert --execute --inplace`), clear `REFRESH = set()`, re-export `test_dalio_gauges.md` (`nbconvert --to markdown`), and verify all outputs in `data/dalitest/raw/` and `data/dalitest/out/` are fresh and consistent.

---

## 7. Acceptance Criteria

The repair pass is complete only when **all** of the following hold on a fresh top-to-bottom run:
1. **Zero Duplicate Raw Keys:** Every parquet under `data/dalitest/raw/*/data.parquet` and `df_raw_master` has `0` duplicate `(country_code, indicator_code, year)` rows; `NDGAIN.READINESS` and `NDGAIN.VULNERABILITY` reflect true `0–1` index scores (`USA 2024` Readiness `~0.632`, `SGP` Readiness `~0.749`, not negative GDP-adjusted deltas); `OECD.EPL` and `PIP.*` resolve to a single canonical methodology per country-year.
2. **Clean Reserve Currency (`ResQ`) & Eurozone Monetary Coverage:** `LIE` is absent from `COFER_ISSUERS`; non-issuers without GDP (`GIB`, `JEY`, `ERI`, etc.) preserve `0.0` in `DERIVED.RES_*_PCT_GDP` and never get KNN-imputed above reserve issuers; `BIS.CBPOL.POLICY_RATE_END` broadcasts Euro Area (`XM`) to `EURO_AREA` post-1998 so `DEU`, `FRA`, `ITA`, `ESP`, `NLD` have `observed=True` in `2025`.
3. **Clean Temporal Bound & Clean `UNIVERSE`:** `interpolate(limit=3)` and `ffill(limit=3)` do **not** chain into a 6-year bridge (`DERIVED.PISA_MEAN` `2022–2024` are not falsely stamped `observed=True` from `2018`); `owid_pisa` pulls full available history via `csvType=full`; uninhabited/zero-economy territories (`ATA`, `BVT`, `HMD`, `IOT`, `SGS`, `UMI`, `ALA`, `ATF`, `CCK`, `PCN`, `SJM`, `VAT`) are excluded from `UNIVERSE` and KNN never fabricates scores for entities with `< 5` non-synthetic observed series.
4. **Zero Dead/Dropped S-3 Components & Fixed Calibration:** `df_resolution` has `0` `dead` and `0` `dropped` rows; `_monetary_comps` has no `weight=1.0` duplicate loop; `education_cost_quality_adj` uses `cost_ratio_log` (`V-2` `p.164` `rho >= 0.75` vs `-0.145` previously) and `residualize_against_income` dead code is removed.
5. **All `V-1`–`V-5` Checks Pass:** `0` projection leaks (`year >= PROJ_FROM`), `0` stale live series (`latest_actual_year < STALE_BEFORE`), `0` `INELIGIBLE` leaks post-KNN, strong `Empire Total` (`>= 0.80`) and `Empire Quality` (`>= 0.90`) correlation with `p.135`, and materially improved `p.164`, `acts_of_nature`, `indebtedness_gauge`, and `future_growth`.
