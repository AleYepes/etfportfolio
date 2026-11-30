# Functional Requirements Document (FRD): Gauge Model MVP Finalization & Pre-Migration Spec

**Target Artifacts:** `test_dalio_gauges.ipynb` (canonical executable notebook), `test_dalio_gauges.md` (exported markdown mirror), `docs/country_gauge_manual.md`  
**Output Artifacts:** `data/dalitest/raw/*/data.parquet`, `data/dalitest/out/{component_scores,node_scores,rank_support}.parquet`  
**Date:** 30 November 2026  
**Scope:** Finalize the single-notebook MVP (`test_dalio_gauges.ipynb` / `.md`) by resolving all remaining ingestion, derived-series, imputation, Euro Area accession-timing and GDP-weighted `EUR` reserve-currency attribution, cache-consistency, and summary-table defects so the MVP is verified and clean prior to migration into `etfportfolio/ingest/` and `etfportfolio/prep/`. **Do not** split the notebook into repository packages in this pass; maintain the single-notebook three-section layout (`[ingest]` → `[prep]` → `[qa / audit]`).

---

## 1. Self-Contained System Context & Architecture Invariants

Because the implementing agent will not have access to prior conversations, diagnostic scripts, or earlier FRDs, this section documents the complete baseline architecture of `test_dalio_gauges.ipynb` / `.md`:

### 1.1 Purpose & Composite Families
The notebook scores sovereign economies globally from `YEAR_FLOOR` (`1950`) to `TARGET_END_YEAR` (`CURRENT_YEAR - 1`, currently `2025`) on a unified **`0–100` cross-sectional percentile rank** scale (`(rank - 1) / (n - 1) * 100` where `n >= MIN_CROSS_SECTION = 30`) across two headline composite families and ten standalone gauges:

1. **Structural Strength ("Empire") Gauges (`strength_determinants`):**
   * Eight pillars (`EMPIRE_RAW`: `economic_output: 0.15`, `financial_center: 0.15`, `reserve_currency: 0.12`, `military: 0.12`, `innovation_and_technology: 0.12`, `trade: 0.10`, `education: 0.10`, `competitiveness: 0.08`, normalized over `0.94`).
   * Combines `kind="size"` (absolute scale) and `kind="intensity"` (per-capita / `% of GDP` / scale-free) components into **`Total`** (`node_scores.parquet`) and **`Quality Only`** (`quality_only_scores()` / `empire_quality_scores()`).
   * `trade` and `reserve_currency` set `size_share = 1.0` (`Total` places `100%` weight on `size` components and `0.0` on `intensity` components, while `intensity` components carry `quality_weight` summing to `1.0` for `TrdQ`/`ResQ`).
   * `empire_quality_scores()` aggregates over the `7` intensity-enabled determinants (`competitiveness` is excluded). Supranational `EUR` is excluded from `UNIVERSE` as a standalone row; instead, under Option A (`F-5`), `EUR`'s global reserve-currency shares are dynamically apportioned across active Euro Area members (`y >= EURO_ACCESSION[c]`) in proportion to nominal USD GDP (`DERIVED.RES_*_SHARE` and `DERIVED.RES_*_PCT_GDP`), so all active Euro Area sovereigns (including `DEU`, `ESP`, `FRA`, `ITA`, `NLD`) receive non-`NaN` `ResT`, `ResQ`, and full `7`-determinant `empQ` / `8`-determinant `empT` scores (`tot_qw = 0.86`).

2. **Economic Health, 10-Year Growth & Standalone Gauges:**
   * `future_growth`: `0.25` `working_age_growth` (`DERIVED.WORKING_AGE_GROWTH_FWD10`) + `0.75` `growth_per_worker` (`0.65` `@productivity_gauge` + `0.35` `@indebtedness_gauge`).
   * `productivity_gauge`: `0.70` `what_you_pay_vs_what_you_get` (`education_cost_quality_adj` and `labor_productivity_cost_adj` using `cost_ratio_log = ln(clip(y, clip_lower)) - ln(NGDPDPC)`; `working_hard` and `investing` using cross-sectional OLS residuals vs `ln(NGDPDPC)` with 1%/99% winsorized slope fit) + `0.30` `culture` (`corruption`, `bureaucracy`, `rule_of_law`, `savoring_life_vs_achieving`, `innovation`, `self_sufficiency`, all OLS-residualized vs `ln(NGDPDPC)`).
   * `indebtedness_gauge`: `0.50` `debt_levels_and_flow` + `0.50` `monetary_policy` (`policy_rate`, `real_policy_rate`, `inflation`).
   * Standalone gauges: `health_index`, `happiness_index`, `infrastructure_and_investment`, `resource_allocation_efficiency`, `geology`, `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, `wealth_values_gap`.

### 1.2 Three-Section Pipeline Layout, Calendar Anchors & Operational Rules
* **Sequential Notebook Layout (`42` cells currently in `test_dalio_gauges.ipynb`):**
  * **`[ingest]` (Cells `0`–`2ad`):** Bronze fetchers writing standardized `(country_code, indicator_code, year, value, source, is_projection)` parquets to `data/dalitest/raw/<source>/data.parquet` via `cached()`. `tidy()` enforces `country_code in UNIVERSE` and primary-key uniqueness on `(country_code, indicator_code, year)`. **Strict boundary:** `[ingest]` must have **zero** imports of `duckdb` and **zero** references to `silver.observations` or `OBS_WEIGHTS`.
  * **`[prep]` (Cells `3a`–`6c`):**
    1. `Cell 3a`: Loads `OBS_WEIGHTS` from `data/etf.duckdb` (`SELECT * FROM silver.observations WHERE family = 'country'`, falling back to `DALIO_35` equal weights if DuckDB is unavailable).
    2. `Cell 3b`: Assembles `df_raw_master`, builds `df_derived` before projection filtering (`build_derived()`), and concatenates into `df_full`.
    3. `Cell 5a`: Runs **S-1** (`df_cov`) and **S-2** (`df_screen`) using Tukey `3 * IQR` lower fences on `weighted_cov_%` and `weighted_recent_%`, `rankable_recent` (`>= MIN_CROSS_SECTION` countries in at least one year `>= STALE_BEFORE`), and strict `latest_actual_year >= STALE_BEFORE`.
    4. `Cell 5b`: Retains `KEEP_CODES`, runs **S-3** (`_resolve_node`) over `RAY_DALIO_GAUGE_TREES` (`exact > substitute_source > proxy_concept`), and renormalizes weights across surviving components/children (preserving `quality_weight` for `kind="intensity"`).
    5. `Cell 6`: Runs `run_gauge_engine()`: pivots series (`1950..TARGET_END_YEAR`), builds `_INCOME_PROXY = IMF.NGDPDPC.combine_first(NY.GDP.PCAP.CD)`, applies `INELIGIBLE` masks (`LANDLOCKED` `44` members on `UNCTAD.LSCI`; Euro Area reserve currency is no longer masked to `NaN`), performs Step 1 temporal filling (**full interior linear interpolation** via `limit_area="inside"` combined with **3-year bounded carry-forward** `ffill(limit=3)` on raw `w`, no backward extrapolation), records `was_observed`, runs annual cross-sectional `KNNImputer(n_neighbors=5, weights="distance")` (with `log1p` for non-negative skewed features `skew > 2.0`, Z-standardization, and `[orig_min, orig_max]` clipping), re-applies `INELIGIBLE` masks post-KNN, runs `prepare_income_adjusted()`, computes `0–100` percentile ranks, aggregates bottom-up (`weight_present` and `imputed_share`), and writes `component_scores.parquet`, `node_scores.parquet`, and `rank_support.parquet` to `data/dalitest/out/`.
    6. `Cell 6c`: Computes `quality_only_scores()` and `empire_quality_scores()`.
  * **`[qa / audit]` (Cells `7a`–`7b`):** Read-only diagnostic ledger (`APPENDIX_SOURCES`, `PRUNED_GAP_PROVENANCE`, `EXCLUDED_COMPONENTS`, `build_ledger()`), alternative-agreement checks, and `V-1..V-5` hard assertions + Spearman validation against Dalio Appendix D benchmarks.

* **Dynamic Calendar Anchors:**
  * `CURRENT_YEAR = datetime.date.today().year` (`2026`)
  * `TARGET_END_YEAR = CURRENT_YEAR - 1` (`2025` — latest historical scoring year)
  * `PROJ_FROM = CURRENT_YEAR` (`2026` — zero scored rows with `year >= PROJ_FROM`)
  * `STALE_BEFORE = TARGET_END_YEAR - 3` (`2022` — strict 4-year active window)
  * `YEAR_FLOOR = 1950`, `MIN_CROSS_SECTION = 30`
  * `UNIVERSE_EXCLUDE = {"EUR", "ATA", "ATF", "BVT", "CCK", "HMD", "IOT", "PCN", "SGS", "SJM", "UMI", "ALA", "VAT"}` (`UNIVERSE` = `238` ISO3 economies currently).

* **Operational Rules:**
  * `data/etf.duckdb` is `~13 GB` and holds a DuckDB file lock when another process/kernel is attached; only open `read_only=True` when unlocked and never copy it to `/tmp`.
  * Do **not** read raw `test_dalio_gauges.ipynb` JSON wholesale into context; manipulate cells programmatically with `nbformat`, execute top-to-bottom via `.venv/bin/jupyter nbconvert --to notebook --execute --inplace test_dalio_gauges.ipynb`, and regenerate `test_dalio_gauges.md` via `.venv/bin/jupyter nbconvert --to markdown test_dalio_gauges.ipynb`.
  * `docs/country_gauge_manual.md` Step 1 wording has already been updated to match `w.interpolate(method="linear", axis=0, limit_area="inside")` + `w.ffill(limit=3)` (matching the edit already made in Cell `38` of `test_dalio_gauges.ipynb`). Ensure `test_dalio_gauges.md` is re-exported after all edits so `.ipynb` and `.md` are completely synced.

---

## 2. Summary of Remaining Defects & Settled Design Decisions

| ID | Severity | Component / Cell | Issue Observed | Settled Resolution |
| :--- | :--- | :--- | :--- | :--- |
| **F-1** | **Critical** | `fetch_owid_pisa()` (`Cell 2z`) | Requesting `academic-performance.csv?v=1&csvType=full&useColumnShortNames=false` **without** `&subject={subj}&sex=both` returns **only `Mathematics`**. `fetch_owid_pisa()` silently wrote `PISA.MAT` into all `531/531` rows of `PISA.REA` and `PISA.SCI` (differing from EdStats `LO.PISA.REA`/`SCI` by up to `123.1`/`93.7` points). | Fetch per subject inside the loop with `&subject={subj}&sex=both` + `csvType=full`, assert distinct series, and refresh `owid_pisa`. |
| **F-2** | **High** | `fetch_wb_bready()` (`Cell 2ac`, `Cell 3b`, `Cell 5a–5b`) | `wb_bready` (`100` countries in `2025` Round 2) is cached on disk (`1,500` rows) but omitted from `all_raw_frames`, and `_discover_bready_source_and_codes()` slices `targets[:15]` (missing pillar codes `IC.BRE.P1.RF`/`P2.PS`/`P3.OE`). | **Retain** `wb_bready` for Round 3 (~170 economies in 2026); remove `targets[:15]` truncation, wire `df_wb_bready` into `all_raw_frames` + `CORE_AND_PROBE_CANDIDATES`, and wire B-READY pillars as `exact` fallback-ready alternatives in S-3. |
| **F-3** | **High** | Raw caches, `tidy()`, `build_derived()`, stray cells | Pre-refactor caches (`arwu`, `owid`, `unctad`, `imf_fin`, `uis`, `open_probes`, `bis_fin`, `eia`, `unhcr`) still contain `year == 2026` (`is_projection=False`), excluded territories (`250` countries), and stale `COVID.EXCESS_MORTALITY_PSCORE`; `df_ledger` prints `latest_year = 2026.0`; two scratch cells (`35–36`) sit in `.ipynb`. | Clamp non-projection rows to `year <= target_end_year` in `tidy()` and `build_derived()`, add `V-1` assertions, delete stray cells `35–36` and `raw/open_probes/`, and refresh all bronze caches. |
| **F-4** | **High** | `run_gauge_engine()` KNN & `build_derived()` (`Cells 2d, 3b, 6`) | (a) KNN only uses `resolved_codes` (`124` series) + `_INCOME_PROXY`, ignoring `~90` collected series (`SP.POP.TOTL`, `EIA.ENERGY.CONSUMPTION_QBTU`, `NY.GDP.MKTP.CD`, `IMF.NGDPD`, `PWT.*`, `SL.GDP.PCAP.EM.KD`, etc.). (b) `TWN` lacks `SP.POP.TOTL` in WDI (`93` KNN-imputed components). (c) `0`-GDP micro-territories get fabricated size scores (`BES` `47.3`th-pct `gdp_ppp`; `BLM` `44.9` from synthetic zeros alone). (d) `DEBT_GROWTH_MINUS_INCOME_GROWTH` applies `combine_first` before 5y differencing. | Preprocess & feed all clean non-projection series into KNN; ingest `IMF.LP` as `TWN` pop fallback; gate synthetic-zero-only & zero-macro micro-territory scoring; compute 5y debt diff per source before `combine_first`; assert multi-source unit/scale parity. |
| **F-5** | **Medium** | `EURO_AREA` & `reserve_currency` (`Cells 1, 2e, 2k, 2u, 3b, 5a, 5b, 6, 7b`) | (a) Static 21-country `EURO_AREA` list forces ECB `XM` policy rates and `INELIGIBLE` masking back to `1999`/`1950`—including `BGR` (`2026-01-01`) and pre-accession years of `HRV`, `LTU`, `LVA`, etc. (b) Masking active Euro Area members (`DEU`, `ESP`, `FRA`, `ITA`, `NLD`, etc.) as `INELIGIBLE` (`NaN`) leaves them without `ResT`/`ResQ` scores and distorts `Empire` composites by renormalizing `num / den` over the remaining pillars. | Derive `{iso3: accession_year}` dynamically in `Cell 1` (`cc.data["EURO"]` + `ECB EXR`), gate `XM` policy rates on `y >= accession_year(c)`, and implement **Option A**: emit `EUR` bloc shares as `*_EUR_BLOC` in `[ingest]`, GDP-pro-rate them to active Euro Area members in `build_derived()` (`DERIVED.RES_*_SHARE`, `DERIVED.RES_*_PCT_GDP`), remove Euro Area from `INELIGIBLE`, and update `V-1`/manual. |
| **F-6** | **Medium** | `rank_support` (`Cell 6`) | `rank_support.n_ranked` is computed from `wide[code]` before `prepare_income_adjusted()` intersects with `x_ln_gdp_pc.notna()`, causing `125` mismatches vs `component_scores` (e.g., `1950–1959` `VDEM`/`PWT`, `2015–2022` `ILO.HOURS_WEEKLY_MALE`). Also `7` indicators appear under both `none` and `ols`/`cost_ratio_log`. | Compute `n_ranked` post-calibration directly from the ranked matrices, keying `rank_support` cleanly (including `calib_mode` if counts differ across modes) so `component_scores` and `rank_support` have `0` mismatches. |
| **F-7** | **Low / Cleanup** | `Cell 3a`, `Cell 5b`, `Cell 6`, `Cell 2u` | (a) `Cell 3a` passes `NaN` from `silver.observations` into `coco.convert` (`nan not found in ISO3`). (b) `IMF.MFS_IR_MONEY_MARKET_RATE` is a `0`-row dead fallback in `policy_rate`. (c) `fetch_bis_fin` uses `globals().get("EURO_AREA")` instead of explicit params. | Filter `.dropna()` before `coco.convert`, remove dead `IMF.MFS_IR_MONEY_MARKET_RATE` alt (`0` dead candidates in `df_alt_cov`), and pass `euro_area` / `knn_neighbors` explicitly. |

---

## 3. Detailed Repair Specifications

### 3.1 Fix `fetch_owid_pisa()` Subject Filtering (`F-1`)
* **Root cause (`Cell 2z`):** Currently `fetch_owid_pisa()` fetches `https://ourworldindata.org/grapher/academic-performance.csv?v=1&csvType=full&useColumnShortNames=false` once outside the subject loop. Without `&subject={subj}&sex=both`, OWID returns only `['Entity', 'Code', 'Year', 'Mathematics']`, causing `fetch_owid_pisa()` to emit `Mathematics` values under `PISA.MAT`, `PISA.REA`, and `PISA.SCI` (`531/531` identical rows).
* **Required repair:**
  1. Move the `http_get()` call **inside** the loop over `[("mathematics", "PISA.MAT"), ("reading", "PISA.REA"), ("science", "PISA.SCI")]`, requesting:
     ```python
     pisa_url = (
         f"https://ourworldindata.org/grapher/academic-performance.csv"
         f"?v=1&csvType=full&useColumnShortNames=false&subject={subj}&sex=both"
     )
     ```
     *(Verified live: returns full multi-wave panels—`mathematics`: `550` rows `2003–2025`, `reading`: `586` rows `2000–2025`, `science`: `506` rows `2006–2025`—with distinct `Mathematics`, `Reading`, and `Science` columns.)*
  2. Keep `tidy()` primary-key validation and add an explicit post-parse assertion in `fetch_owid_pisa()` verifying that `PISA.MAT`, `PISA.REA`, and `PISA.SCI` are **not** identical across overlapping `(country_code, year)` pairs.
  3. Refresh `owid_pisa` (`REFRESH.add("owid_pisa")`) and verify `PISA.REA` vs `LO.PISA.REA` and `PISA.SCI` vs `LO.PISA.SCI` match EdStats on overlapping historical waves (`2003–2018`, `median_abs_diff < 0.01`).

### 3.2 Retain & Wire `fetch_wb_bready()` Cleanly (`F-2`)
* **Settled decision:** Keep World Bank B-READY in the MVP so that as its coverage expands from `101` economies (2025 Round 2) to ~`170` economies in the 2026 Third Edition, it automatically promotes into `bureaucracy` and `rule_of_law` once it clears S-2.
* **Required repair:**
  1. In `_discover_bready_source_and_codes()` / `fetch_wb_bready()` (`Cell 2ac`), **remove the `targets[:15]` truncation** and always ensure `BREADY_DEFAULT_CODES` (specifically headline pillar codes `IC.BRE.P1.RF`, `IC.BRE.P2.PS`, `IC.BRE.P3.OE`, plus `IC.BRE.BE.OS`, `IC.BRE.DR.OS`) are included alongside discovered codes.
  2. Include `df_wb_bready` in `all_raw_frames` (`Cell 3b`) and include fetched B-READY codes in `CORE_AND_PROBE_CANDIDATES` (`Cell 5a`) so `df_cov` and `df_screen` track B-READY coverage continuously.
  3. In `RAY_DALIO_GAUGE_TREES` (`Cell 5b`), wire `IC.BRE.P1.RF` (`Regulatory Framework`) / `IC.BRE.P3.OE` (`Operational Efficiency`) / `IC.BRE.P2.PS` (`Public Services`) / `IC.BRE.BE.OS` (`Business Entry`) / `IC.BRE.DR.OS` (`Dispute Resolution`) as `exact` tier alternatives **ahead** of `RQ.EST` / `GE.EST` (`proxy_concept`) in `culture/bureaucracy` and ahead of `RL.EST` (`proxy_concept`) in `culture/rule_of_law` (keeping `VDEM.v2cltrnslw` as `exact` alongside or separate as appropriate). Because `_resolve_node()` selects the highest-priority S-2-passing alternative, while B-READY fails S-2 (`LOW_COVERAGE`), S-3 deterministically falls back to `RQ.EST`/`GE.EST`/`RL.EST` with **`0` `dead`/`dropped` rows**, and will auto-promote B-READY once Round 3 clears S-2.
  4. Update `EXCLUDED_COMPONENTS` (`Cell 7a`) to reflect that B-READY is actively ingested and S-2-monitored (currently screened out by `LOW_COVERAGE` in Round 1/2 pending Round 3).

### 3.3 Enforce Non-Projection Year Guard, Clean Notebook & Refresh Bronze Caches (`F-3`)
* **Required repairs:**
  1. **Enforce `year <= target_end_year` on non-projection rows:**
     * Add `target_end_year=TARGET_END_YEAR` to `tidy(df, source=None, universe=None, target_end_year=TARGET_END_YEAR)`: drop rows where `(~out["is_projection"]) & (out["year"] > int(target_end_year))` so bronze caches can never persist `year >= PROJ_FROM` rows stamped `is_projection=False`.
     * Inside `build_derived(df_base, proj_from=PROJ_FROM, universe=None)`: build a `non_proj_base = df_base[(~df_base["is_projection"]) & (df_base["year"] < proj_from)]` frame for all non-demographic builders (`#3–#17` and `DERIVED.PER_CAPITA.*`), keeping `df_base` (with `PROJ.SP.POP.*`) exclusively for builders `#1` (`WORKING_AGE_GROWTH_*`) and `#2` (`DEPENDENCY_RATIO_CHG_FWD10`), and clamp all `proj_flag=False` derived outputs to `year < proj_from`.
  2. **Add `V-1` invariant assertions (`Cell 7b`):**
     * Assert `int((df_master.loc[~df_master["is_projection"], "year"] >= PROJ_FROM).sum()) == 0`.
     * Assert `int(df_raw_master["country_code"].isin(UNIVERSE_EXCLUDE).sum()) == 0`.
     * Assert every `data/dalitest/raw/*/data.parquet` (excluding `imf_weo` and `wb_other` projection rows) has `max(year) <= TARGET_END_YEAR`, `0` `UNIVERSE_EXCLUDE` codes, and `0` duplicate keys.
  3. **Notebook & cache cleanup:**
     * Delete the two stray interactive cells in `test_dalio_gauges.ipynb` (currently indices `35`: `df_eia[df_eia['year'] == 2024]` and `36`: `df_screen`).
     * Delete the unused `data/dalitest/raw/open_probes/` directory.
     * Clear **all** stale bronze caches (`data/dalitest/raw/*` or set `REFRESH` to all sources), run the full ingestion suite so all parquets match current code (`238` countries, `<= 2025` non-projections, `5` `OWID_CHARTS`), and then reset `REFRESH = set()`.

### 3.4 Expand KNN to All Preprocessed Series, Add `IMF.LP` for `TWN`, & Fix Derived/Territory Edge Cases (`F-4`)

1. **Preprocess and pass all clean non-projection series into KNN (`Cell 6`):**
   * Currently `run_gauge_engine()` restricts `pivot_codes` and `knn_cols` solely to `resolved_codes | {"IMF.NGDPDPC", "NY.GDP.PCAP.CD"}` (`124` series), ignoring `~90` collected/auxiliary series (`SP.POP.TOTL`, `SP.POP.1564.TO`, `NY.GDP.MKTP.CD`, `IMF.NGDPD`, `EIA.ENERGY.CONSUMPTION_QBTU`, `NY.GDP.MKTP.PP.KD`, `NY.GDP.PCAP.PP.KD`, `SL.GDP.PCAP.EM.KD`, `FP.CPI.TOTL.ZG`, `CC.EST`, `PWT.RGDPO`, `PWT.EMP`, `HDR.EYS`, `AG.PRD.FOOD.XD`, etc.).
   * **Required repair:**
     * Pass `df_full` (or expand `KEEP_CODES` to retain all clean candidate + derived + auxiliary raw series in `df_master`) into `run_gauge_engine()`, and set:
       ```python
       all_non_proj_codes = {
           c for c in non_proj["indicator_code"].unique()
           if not str(c).startswith("PROJ.")
       }
       pivot_codes = resolved_codes | all_non_proj_codes | {"IMF.NGDPDPC", "NY.GDP.PCAP.CD"}
       ```
     * Run Step 1 temporal filling (`limit_area="inside"` + `ffill(limit=3)`) and `INELIGIBLE` masking across all `pivot_codes`.
     * Build `knn_cols = sorted((set(wide.keys()) - {"_INCOME_PROXY"})) + ["_INCOME_PROXY"]`, excluding intermediate `*_EUR_BLOC` helper series (`IMF.COFER_SHARE_EUR_BLOC`, `BIS.FX_TURNOVER_SHARE_EUR_BLOC`, `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC`) and superseded raw reserve-share inputs (`IMF.COFER_SHARE`, `BIS.FX_TURNOVER_SHARE`, `BIS.INTL_DEBT_CCY_SHARE`, which omit post-accession Euro Area rows and are replaced by `DERIVED.RES_*_SHARE`). To prevent redundant near-duplicate series (e.g., `IMF.NGDPDPC` + `NY.GDP.PCAP.CD` + `_INCOME_PROXY`, or `OWID.ELECTRICITY_GEN_TWH` + `EIA.ELECTRICITY.GENERATION.BKWH`) from distorting Euclidean KNN distances when a primary series is already present, drop exact-concept duplicates from `knn_cols` **only if** correlation `> 0.999` or keep one canonical representative per redundant pair in `knn_cols` (while keeping high-value orthogonal series like `SP.POP.TOTL`, `SP.POP.1564.TO`, `NY.GDP.MKTP.CD`, `EIA.ENERGY.CONSUMPTION_QBTU`, `PWT.RGDPO`, `PWT.EMP`, `HDR.EYS`, `SL.GDP.PCAP.EM.KD`, `AG.PRD.FOOD.XD`). *(Document the exact `knn_cols` selection clearly.)*
     * Restrict Step 5 income calibration, percentile ranking, `component_scores.parquet`, and `rank_support.parquet` strictly to `resolved_codes`.
     * Expose `knn_neighbors=5` and `min_non_synth_obs=10` as explicit parameters on `run_gauge_engine()`, and add a lightweight sensitivity check in `[qa / audit]` comparing `k in {3, 5, 7}` on `DALIO_35` / `V-2`.

2. **Add `IMF.LP` (IMF WEO Population) fallback for `TWN` (`Cells 2d, 3b`):**
   * WDI omits `SP.POP.TOTL` for `TWN`, forcing all `DERIVED.PER_CAPITA.*` metrics (`TrdQ`, `MilQ`, `EduQ arwu_top100_pc`, `EMDAT`, `UCDP`, `IC_BUS_NREG`, `IP_TMK_RSCT`, `ABS.RESEARCHERS`) to `NaN` and KNN imputation (`93` imputed components for `TWN` in `2025`).
   * **Required repair:**
     * Add `"LP"` to `IMF_CODES` in `fetch_imf_weo()` (`IMF.LP`, verified live in IMF SDMX 3.0 `IMF.RES/WEO` as actual headcount: `TWN 2025 = 23,299,132`, `USA 2025 = 341,890,000`, `CHN 2025 = 1,404,890,000`).
     * In `build_derived()`, assert unit parity (`0.98 < median(IMF.LP / SP.POP.TOTL) < 1.02`) and use `pop = wdi_pop.combine_first(imf_lp)` (filtered to `year < proj_from`) across all `SP.POP.TOTL` normalizers (`#6`, `#9`, `#10`, `#17`). Do **not** blend `SP.POP.1564.TO` with `SP.POP.TOTL`.

3. **Guard synthetic-zero-only scoring & zero-GDP micro-territories (`Cells 1, 6`):**
   * Currently `11` zero-GDP territories (`BLM`, `CXR`, `ESH`, `FLK`, `GLP`, `MYT`, `NFK`, `SHN`, `SPM`, `TKL`, `WLF`) with `0–4` non-synthetic observations skip KNN yet still emit `strength_determinants = 44.91` (`weight_present = 0.193`) solely from synthetic `0.0` rows (`ARWU`, `FAS.NUCLEAR_STOCKPILE`, `COFER`, `BIS` shares). Meanwhile `BES` (`0` GDP, `0` pop, `5` scale-free rows) clears `>= 5` and gets `126` components imputed (`47.3`th-pct `gdp_ppp`).
   * **Required repair:**
     * Increase `min_non_synth_obs` to `10` (note: in current data `BES=5, GGY=6, REU/MTQ/GUF=7, AIA/MSR/MAF=8`, whereas all `36` smallest sovereigns and macro-reporting entities have `>= 11`, with `TWN`/`FSM` at `36` and major states at `47+`).
     * **Crucial missing-gate fix:** Ensure `SYNTHETIC_ZERO_CODES` in `Cell 6` includes `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, and `DERIVED.RES_DEBT_SHARE` (alongside `DERIVED.RES_*_PCT_GDP` and raw reserve-share codes, since non-issuers still receive synthetic `0.0`s). For any `(country_code, year)` that has `non_synth_obs < min_non_synth_obs` (or `c not in donor_countries`), mask **all** `resolved_codes`—including `SYNTHETIC_ZERO_CODES`—to `NaN` in year `y` before ranking so zero-data entities never emit fabricated `44.91` composite scores from synthetic zeros alone.
     * Add a `[qa / audit]` check listing all `UNIVERSE` entities with `0` WDI/IMF GDP and `0` WDI/IMF population (`BES`, `BLM`, `CXR`, `ESH`, `FLK`, `GLP`, `GUF`, `MTQ`, `MYT`, `NFK`, `REU`, `SHN`, `SPM`, `TKL`, `WLF`, etc.) and verify none receive KNN-fabricated `strength_determinants` or synthetic-zero-only scores.

4. **Eliminate cross-source lag corruption & verify multi-source parity in `build_derived()` (`Cell 3b`):**
   * In `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH` ([test_dalio_gauges.md#L2886-L2893](file:///home/alex/Documents/etfportfolio/test_dalio_gauges.md#L2886-L2893)), compute the 5-year difference **within each source independently** before combining:
     ```python
     bis_diff = bis_n_full - bis_n_full.shift(5)
     alt_diff = debt_alt_full - debt_alt_full.shift(5)
     debt_diff = bis_diff.combine_first(alt_diff)
     ```
     so a country can never subtract `BIS.TC.N.PCT_GDP(t)` from `(FS.AST.PRVT.GD.ZS + IMF.GGXWDG_NGDP)(t-5)`.
   * Assert empirical unit/scale parity in `build_derived()` on overlapping observations for `IMF.NGDPD / NY.GDP.MKTP.CD` (`0.9 < med < 1.1`, already present), `IMF.LP / SP.POP.TOTL` (`0.98 < med < 1.02`), `IMF.PCPIPCH` vs `FP.CPI.TOTL.ZG`, and `PISA.*` vs `LO.PISA.*`.

### 3.5 Dynamic Euro Area Membership, Accession-Year Gating & Option A Reserve-Currency Attribution (`F-5`)
* **Root cause (two-part defect):**
  1. **Static membership & pre-accession leaks:** Static 21-country `EURO_AREA` (`Cell 2e`) applies ECB `XM` policy rates back to `1999` and `INELIGIBLE` reserve masking back to `1950`—erroneously giving `BGR` (`2026-01-01` adopter) ECB policy rates and masking `BGR` out of reserve currency for `1999–2025`, while backfilling `XM` onto pre-accession years of `HRV` (`2023`), `LTU` (`2015`), `LVA` (`2014`), `EST` (`2011`), `SVK` (`2009`), `CYP`/`MLT` (`2008`), `SVN` (`2007`), and `GRC` (`2001`).
  2. **Post-accession `NaN`s & composite denominator distortion:** Previously, because supranational `EUR` is excluded from `UNIVERSE` (`UNIVERSE_EXCLUDE`) and `INELIGIBLE` masks all `EURO_AREA` members on `IMF.COFER_SHARE`, `BIS.FX_TURNOVER_SHARE`, `BIS.INTL_DEBT_CCY_SHARE`, and `DERIVED.RES_*_PCT_GDP`, Eurozone countries (`DEU`, `ESP`, `FRA`, `ITA`, `NLD`, etc.) emit `NaN` for `reserve_currency` (`ResT` and `ResQ`). Moreover, because `walk_eval()` and `empire_quality_scores()` renormalize `num / den` over non-`NaN` pillars, dropping `reserve_currency` (`0.12` weight) implicitly imputes each Eurozone country's `reserve_currency` score to the weighted average of its remaining 7 (Total) / 6 (Quality) pillars rather than reflecting actual `EUR` reserve status.
* **Settled design (Option A — GDP-weighted `EUR` attribution):** Keep `EUR` excluded from `UNIVERSE` as a standalone entity, dynamically determine active Euro Area membership `{iso3: accession_year}`, and apportion `EUR`'s reserve-currency shares (`COFER`, `BIS FX turnover`, `BIS international debt`) across active Euro Area members ($y \ge \text{accession}(c)$) proportionally by nominal USD GDP:
  $$\text{share}_{c, y} = \text{EUR\_share}_y \times \frac{\text{GDP}_{c, y}}{\sum_{k \in \text{EA}(y)} \text{GDP}_{k, y}}$$
  This prevents double-counting `EUR`, preserves sovereign scale differentiation in `ResT` (`DEU > FRA > ITA > ESP > NLD > ...`), and simplifies algebraically in `ResQ` (`share_{c,y} / GDP_{c,y} = EUR_share_y / sum_{EA(y)} GDP_{k,y}`) to the true Eurozone-wide reserve intensity shared across monetary union members.
* **Verified dynamic lookup (do NOT rely on `ECB/CL_AREA/latest` XML/JSON—`CL_AREA` returns `406` on JSON and contains only aggregate labels like `"Euro area 21"` without constituent ISO codes):**
  1. **Define `get_euro_area_accession(target_end_year=TARGET_END_YEAR)` in `Cell 1` (right after `UNIVERSE`)** returning `{iso3: accession_year}` dynamically so `[ingest]` and `[prep]` share a single source of truth; delete the static `EURO_AREA` set in `Cell 2e`:
     * **Primary baseline:** Read `cc = coco.CountryConverter(); euro_df = cc.data.loc[cc.data["EURO"].notna(), ["ISO3", "EURO"]]`, which yields the `20` pre-2026 Eurozone members and exact accession years (`AUT: 1999, BEL: 1999, DEU: 1999, ESP: 1999, FIN: 1999, FRA: 1999, IRL: 1999, ITA: 1999, LUX: 1999, NLD: 1999, PRT: 1999, GRC: 2001, SVN: 2007, CYP: 2008, MLT: 2008, SVK: 2009, EST: 2011, LVA: 2014, LTU: 2015, HRV: 2023`).
     * **Dynamic augmentation via ECB Exchange Rates (`EXR`):** Query `https://data-api.ecb.europa.eu/service/data/EXR/M..EUR.SP00.A` (`params={"startPeriod": "1998-01", "format": "csvdata"}`). Any `EU27` member currency whose monthly `EUR` FX rate series ends at `YYYY-12` (verified live: `BGN` ends `2025-12`, whereas `CZK`, `DKK`, `HUF`, `PLN`, `RON`, `SEK` remain active through `2026-11`) maps dynamically to `accession_year = int(last_year) + 1` (yielding `BGR: 2026`), parsed via the ECB `TITLE_COMPL` / `coco` country match (with a minimal static fallback only if the ECB HTTP call fails).
  2. **Gate ECB `XM` policy rate broadcast (`Cell 2k` `fetch_bis()`):** Pass `euro_accession=EURO_ACCESSION` and broadcast `XM` (ECB policy rate) to country `c` in year `y` **only when** `c in euro_accession` and `int(y) >= euro_accession[c]` and `(c, int(y))` has no national rate.
  3. **Emit `EUR` bloc shares + pre-accession sovereign/non-issuer shares in `[ingest]` (`Cells 2e, 2u`) without violating `UNIVERSE`:**
     * Keep `country_code in UNIVERSE` (`0` `UNIVERSE_EXCLUDE` rows in bronze parquets per `F-3`/`V-1`; do **not** emit `country_code == "EUR"`).
     * Mirror `fetch_bis()`'s `XM` pattern using dedicated `*_EUR_BLOC` raw indicator codes so `[ingest]` requires zero GDP joins and raw `IMF.COFER_SHARE` / `BIS.*_SHARE` never hold un-split double-counted `EUR` totals:
       * **`fetch_imf_cofer(euro_accession=EURO_ACCESSION)` (`Cell 2e`):** Emit `IMF.COFER_SHARE` for all `c in UNIVERSE` where `c not in euro_accession or y < euro_accession[c]` (sovereign share for `COFER_ISSUERS`, `0.0` for non-issuers/pre-accession including `BGR` through `2025`). Extract `ccy == "EUR"` (`1999..TARGET_END_YEAR`) and broadcast it as `IMF.COFER_SHARE_EUR_BLOC` to active Euro Area members (`c in euro_accession and y >= euro_accession[c]`). Update `cached("imf_cofer", ..., expected_series=2)`.
       * **`fetch_bis_fin(euro_accession=EURO_ACCESSION)` (`Cell 2u`):**
         * In `WS_DER_OTC_TOV` (`BIS.FX_TURNOVER_SHARE`): extract `DER_CURR_LEG1 == "EUR"` (present `2001–2025`) and broadcast `share = value / (2 * tot)` as `BIS.FX_TURNOVER_SHARE_EUR_BLOC` to active Euro Area members (`c in euro_accession and y >= euro_accession[c]`). For `BIS.FX_TURNOVER_SHARE`, include legacy Eurozone currencies (`DEM: DEU`, `FRF: FRA`, `ITL: ITA`, `NLG: NLD`, `ESP: ESP`) **strictly when** `y < euro_accession[c]` (preserving verified `1989–1998` pre-euro FX turnover without post-1999 overlap), and emit `0.0` for all other `(c, y)` with `c not in euro_accession or y < euro_accession[c]`.
         * In `WS_DEBT_SEC2_PUB` (`BIS.INTL_DEBT_CCY_SHARE`): extract `ISSUE_CUR == "EUR"` (verified distinct from `EU1`; do **not** use `EU1`, which double-counts residual legacy-currency debt during `1999–2002`) for `y >= 1999` and broadcast `share = value / tot` as `BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC` to active Euro Area members (`c in euro_accession and y >= euro_accession[c]`). For `BIS.INTL_DEBT_CCY_SHARE`, include legacy Eurozone currencies (`DEM: DEU`, `FRF: FRA`, `ITL: ITA`, `NLG: NLD`, `ESP: ESP`) **strictly when** `y < euro_accession[c]` (preserving pre-1999 historical shares without double-counting residual `DEM`/`FRF`/`ITL`/`ESP` in `1999–2025`), and emit `0.0` for all other `(c, y)` with `c not in euro_accession or y < euro_accession[c]`.
         * Update `cached("bis_fin", ..., expected_series=7)` (`5` existing + `2` `*_EUR_BLOC` series).
  4. **GDP-weighted allocation & intensity derivation in `build_derived()` (`Cell 3b`):**
     * Pass `euro_accession=EURO_ACCESSION` to `build_derived()`.
     * On `non_proj_base` (`year < proj_from`), using `gdp_usd = (imf_ngdpd.combine_first(gdp_cd) if not imf_ngdpd.empty else gdp_cd).where(lambda x: x > 0)`, iterate over:
       * `("IMF.COFER_SHARE", "IMF.COFER_SHARE_EUR_BLOC", "DERIVED.RES_COFER_SHARE", "DERIVED.RES_COFER_PCT_GDP")`
       * `("BIS.FX_TURNOVER_SHARE", "BIS.FX_TURNOVER_SHARE_EUR_BLOC", "DERIVED.RES_FX_SHARE", "DERIVED.RES_FX_PCT_GDP")`
       * `("BIS.INTL_DEBT_CCY_SHARE", "BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC", "DERIVED.RES_DEBT_SHARE", "DERIVED.RES_DEBT_PCT_GDP")`
     * For each year `y` present in `raw_mat` or `bloc_mat`:
       * Determine active Euro Area countries `ea_y = [c for c in cols if c in euro_accession and y >= euro_accession[c]]`.
       * When `ea_y` is non-empty and `bloc_mat` has observations in year `y`, compute `ea_gdp = gdp_usd.loc[y, ea_y].dropna()` and `ea_w = ea_gdp / ea_gdp.sum()` (asserting `not ea_gdp.empty and ea_gdp.sum() > 0`). Assign `out_share.loc[y, ea_w.index] = bloc_mat.loc[y, ea_w.index] * ea_w`, and assert sum conservation (`abs(out_share.loc[y, ea_w.index].sum() - float(bloc_mat.loc[y, ea_w.index].iloc[0])) < 1e-9`).
       * For all non-active countries (`c not in ea_y`), assign `out_share.loc[y, c] = raw_mat.loc[y, c]`. Emit `out_share` as `DERIVED.RES_*_SHARE`.
       * Compute `DERIVED.RES_*_PCT_GDP = out_share / (gdp_usd / 1e9)`, preserving known `0.0` non-issuers (`out_share == 0.0` -> `0.0` even when `gdp_usd` is `NaN`).
  5. **Wire `DERIVED.RES_*_SHARE` & remove Euro Area from `INELIGIBLE` (`Cells 5a, 5b, 6, 6c, 7b`):**
     * **`Cell 5a`:** Remove the 6 reserve-currency indicators from `INELIGIBLE` (leaving `INELIGIBLE = {"UNCTAD.LSCI": LANDLOCKED}`). Add `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, `DERIVED.RES_DEBT_SHARE` to `CORE_AND_PROBE_CANDIDATES`, and add the 3 `*_EUR_BLOC` codes to `DERIVED_INPUTS`.
     * **`Cell 5b` (`RAY_DALIO_GAUGE_TREES`):** Point `reserve_currency` `size` components (`cofer_share`, `fx_share`, `intl_debt_ccy_share`) to `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, `DERIVED.RES_DEBT_SHARE` (keep `intensity` components on `DERIVED.RES_*_PCT_GDP`).
     * **`Cell 6`:** Add `DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, `DERIVED.RES_DEBT_SHARE` to `SYNTHETIC_ZERO_CODES`, and exclude `*_EUR_BLOC` + superseded raw `IMF.COFER_SHARE` / `BIS.FX_TURNOVER_SHARE` / `BIS.INTL_DEBT_CCY_SHARE` from `knn_cols`.
     * **`Cell 6c` (`empire_quality_scores()`):** Update diagnostic text to reflect that `ResQ` is scored for all sovereigns including active Euro Area members (`weight_present = 1.0` across all `7` intensity-enabled determinants when observed).
     * **`Cell 7b` (`V-1` & `V-2..V-5`):** Replace the obsolete `V-1` assertion requiring `EURO_AREA` to have `0` scored rows in `reserve_currency` with assertions verifying: (a) all active Euro Area members in `TARGET_END_YEAR` (`2025`, including `DEU`, `ESP`, `FRA`, `ITA`, `NLD`) have `observed=True` and non-`NaN` `ResT` and `ResQ` scores; (b) `DERIVED.RES_*_SHARE` sums across active Euro Area members equal `*_EUR_BLOC` within `1e-9` and `DERIVED.RES_*_PCT_GDP` values are equal across active Euro Area members in `2025`; and (c) `BGR` (`2026` adopter) has `DERIVED.RES_*_SHARE == 0.0` and no ECB `XM` policy rate in `1999–2025`. Note that `APPENDIX_REFERENCE["ResT"]` and `["ResQ"]` retain `NaN` for `DEU/FRA/NLD/ITA/ESP` (automatically skipped by `_spearman_row`), while `empT`/`empQ` (`n=23`) now score all 5 at full `reserve_currency` weight (`0.12` / `0.128`).
     * **`docs/country_gauge_manual.md`:** Update Sections 5.4 and 6 to document Option A GDP-weighted `EUR` reserve-currency attribution and remove the obsolete statement that Eurozone members receive `NaN` on reserve-currency series.

### 3.6 Align `rank_support.n_ranked` with Actual Scored Counts (`F-6`)
* **Root cause (`Cell 6`):** `rank_support.parquet` currently counts `wide[code].count(axis=1)` **before** `prepare_income_adjusted()` intersects `mat.loc[y].notna() & x_ln_gdp_pc.loc[y].notna()`, causing `125` mismatches against `component_scores.parquet` (including `1950–1959` `VDEM`/`PWT` where `_INCOME_PROXY` is absent so `component_scores` has `0` scored rows while `rank_support` logs `n_ranked > 0`, and `2015–2022` `ILO.HOURS_WEEKLY_MALE`). Additionally, `7` codes (`ILO.HOURS_WEEKLY_MALE`, `DERIVED.PISA_MEAN`, `HDR.MYS`, `GB.XPD.RSDV.GD.ZS`, `SP.POP.SCIE.RD.P6`, `DERIVED.PER_CAPITA.IP.PAT.RESD`, `NE.GDI.FTOT.ZS`, `IMF.NGSD_NGDP`) are used under both `rmode="none"` and `rmode="ols"`/`"cost_ratio_log"`.
* **Required repair:**
  1. Compute `n_ranked` directly from the post-calibration ranked matrix `r_df` (`int(r_df.loc[y].notna().sum())`), **including `calib_mode`** (`none`, `ols`, `cost_ratio_log`) in `rank_support.parquet` (`["indicator_code", "calib_mode", "year", "n_observed", "n_ranked"]`)—or deduplicated per `(indicator_code, calib_mode, year)`—so every `(code, leaf_path, component_name, year)` row in `component_scores.parquet` matches `rank_support` identically.
  2. Add a hard `V-1` assertion in `Cell 7b` verifying `0` mismatches between `component_scores` `score.notna().sum()` and `rank_support.n_ranked` across all `(code, calib_mode, year)` combinations from `1950` to `TARGET_END_YEAR`.

### 3.7 Minor Cleanup (`F-7`)
* **`Cell 3a` (`silver.observations` mapping):** Drop `NaN` codes (`target_codes["code"].dropna()`) before calling `coco.convert` so it does not emit `nan not found in ISO3`.
* **`Cell 5b` (`policy_rate` dead fallback):** Remove the unused `alt("IMF.MFS_IR_MONEY_MARKET_RATE", "proxy_concept", -1)` fallback from `policy_rate` (`df_alt_cov` currently reports `1` dead candidate for it).
* **`Cells 2e, 2k, 2u, 3b` (`fetch_imf_cofer`, `fetch_bis`, `fetch_bis_fin`, `build_derived`):** Pass `euro_accession=EURO_ACCESSION` explicitly rather than reading `globals().get("EURO_AREA", set())`.

---

## 4. Acceptance Criteria

This finalization pass is complete only when **all** of the following hold on a clean top-to-bottom run of `test_dalio_gauges.ipynb` (with `REFRESH = set()` after refreshing, and `test_dalio_gauges.md` freshly re-exported):

1. **OWID PISA Subjects Distinct & Accurate:** `PISA.MAT`, `PISA.REA`, and `PISA.SCI` in `owid_pisa/data.parquet` are distinct multi-wave series (`2000/2003/2006–2025`) matching EdStats `LO.PISA.*` on overlapping years (`2003–2018`, `median_abs_diff < 0.01`).
2. **B-READY Actively Ingested & Monitored:** `fetch_wb_bready()` fetches headline pillars without `[:15]` truncation, enters `all_raw_frames` / `df_cov` / `df_screen`, and is wired cleanly as `exact` tier alternatives with S-3 fallback leaving `df_resolution` at `0` `dead`/`dropped` rows.
3. **Zero Future-Year Leaks, Clean Notebook & Synced Caches:** Every non-projection parquet in `data/dalitest/raw/*/data.parquet` and `df_raw_master` has `max(year) <= TARGET_END_YEAR` (`2025`), `0` `UNIVERSE_EXCLUDE` rows, and `0` duplicate keys; `df_ledger` shows `latest_year <= 2025`; stray cells `35–36` and `raw/open_probes/` are gone.
4. **Expanded KNN, `TWN` Population, & Clean Debt/Territory Handling:** `knn_cols` uses all preprocessed non-projection series (`SP.POP.TOTL`, `NY.GDP.MKTP.CD`, `EIA.ENERGY.CONSUMPTION_QBTU`, `PWT.*`, etc.); `TWN` uses `IMF.LP` for per-capita derived series (`TWN 2025` per-capita components `observed=True`); `DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH` differences within-source before combining; and entities with `non_synth_obs < min_non_synth_obs` (`10`) emit `NaN` rather than synthetic-zero-only `44.91` or fabricated `47`th-pct `gdp_ppp` scores.
5. **Dynamic Year-Aware Euro Area Membership & Option A Reserve-Currency Scoring:** `{iso3: accession_year}` is derived dynamically in `Cell 1` from `coco` + `ECB EXR`; `BGR` (`2026`) receives neither ECB `XM` policy rates nor `EUR` reserve-currency attribution (`DERIVED.RES_*_SHARE == 0.0`) in `1999–2025`; `DEU`, `ESP`, `FRA`, `ITA`, `NLD` (and all other active Euro Area members) receive `observed=True`, non-`NaN` scores on `reserve_currency` (`ResT` and `ResQ`) and `BIS.CBPOL.POLICY_RATE_END` / `DERIVED.REAL_POLICY_RATE` in `2025`, with Euro Area `DERIVED.RES_*_SHARE` summing to the `EUR` bloc share within `1e-9` and equal `DERIVED.RES_*_PCT_GDP` across active members.
6. **Exact `rank_support` Alignment:** `0` mismatches between `rank_support.n_ranked` and `component_scores` scored country counts across all `1950–2025` rows.
7. **`V-1`–`V-5` & Documentation Sync:** All `V-1` assertions pass, `V-2..V-5` benchmarks hold (`Empire Total >= 0.80`, `Empire Quality >= 0.90`, `p.164 >= 0.80`), `docs/country_gauge_manual.md` matches both Step 1 interpolation behavior and Option A Euro Area reserve-currency attribution, and `test_dalio_gauges.md` matches `test_dalio_gauges.ipynb`.
