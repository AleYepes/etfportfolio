# FRD: Sovereign Country Gauge Pipeline & ETF Panel Collapse

**Status:** Approved Design Specification
**Date:** 15 December 2026
**Scope:**
- Refactor `etfportfolio/ingest/` and `etfportfolio/prep/` into clean domain subdirectories
- New `bronze.country_indicators` and `bronze.country_sources_status` DuckDB tables + `etfportfolio/ingest/indicators/` (~28 sovereign data sources)
- New `silver.country_gauge_scores` and `silver.country_gauge_diagnostics` DuckDB tables + `etfportfolio/prep/gauges/` (Ray Dalio sovereign gauge scoring engine & QA gates)
- Updated `etfportfolio/panel/pipeline.py` collapsing `family = 'country'` holdings into 9 `country_gauge_*` scalar features and dropping raw `country_*` columns from `silver.monthly_panel`

---

## 1. Background and Motivation

### 1.1 Current State of Country Data

`silver.observations` stores per-ETF geographic exposure observations under `family = 'country'`. Each row records the fractional portfolio weight (`value`) for one country in one ETF product on an `effective_date`, with `metric` as the slugified country name (e.g. `united_states`) and `code` as the ISO 3166-1 alpha-2 code (e.g. `US`), or `NULL` when absent from the IBKR payload / mapped via `COUNTRY_CODE_REMAPS` (including `"Unidentified": None`).

In `etfportfolio/prep/observations/extractors.py` (currently `prep/extractors.py`), `extract_holdings` processes `investor_country` via `clean_simplex(..., open_vocab=True, residual_names={"unidentified"})`. Crucially, `clean_simplex` normalizes weights by the total sum *including* `"unidentified"`, and then drops `"unidentified"` rows. As a result, an ETF with 5% US and 95% Unidentified has a single `country` row (`united_states`, `US`, `value = 0.05`) in `silver.observations`.

### 1.2 The Problem with Raw Country Weights

`etfportfolio/panel/pipeline.py` previously materialized every surviving `family = 'country'` observation as an individual `country_<name>` column in `silver.monthly_panel`. This expanded the panel by ~100 sparse, high-cardinality geographic columns that are poorly suited for cross-ETF factor regression and efficient-frontier optimization.

### 1.3 New Design: Sovereign Country Gauge Collapse

Replacing an earlier 6-indicator World Bank prototype, this specification integrates the full longitudinal **Sovereign Country Gauge** methodology (detailed in [docs/country_gauge_manual.md](country_gauge_manual.md)):

1. **Sovereign Ingestion (`ingest/indicators/`):** Fetches ~28 international datasets across the global ~250-economy ISO-3 universe (plus `EUR`/`XM` currency-bloc rows), applies light schema normalization, and persists tidy time-series into DuckDB `bronze.*` tables with a 30-day per-indicator freshness contract.
2. **Sovereign Harmonization & Scoring (`prep/gauges/`):** Reads `bronze.country_indicators` and ETF observation weights from `silver.observations`, expands currency blocs, builds derived series, screens feeds (`S-2`), performs bounded temporal filling, viability-gates entities, resolves a single global winner per component-year (`S-3`), runs cross-sectional KNN imputation, calibrates against income/cost, aggregates strictly in Z-score space with derived `0–100` ranks, enforces pre-commit invariant/audit gates, and materializes two lean Silver tables.
3. **Panel Collapse (`panel/pipeline.py`):** Maps ETF country weights (`ISO-2` -> `ISO-3`) against the **7 Headline Dalio Gauges** (`score_z`) using a strict mid-`Y+1` publication lag, emits 9 `country_gauge_*` scalar features (`7 gauges + coverage + imputed_share`), and **removes** raw `country_*` columns from `silver.monthly_panel` (keeping raw weights in `silver.observations`).

---

## 2. Architecture, Package Taxonomy & Data Flow

### 2.1 Package Isolation Rule

Per [AGENTS.md](../AGENTS.md), top-level packages (`ingest`, `prep`, `panel`) **must not import from each other**. Shared configuration, DuckDB connection handling, logging, endpoints, and SQL schema live exclusively in `etfportfolio/core/`. Every module `etfportfolio/<pkg>/<mod>.py` must have a matching `tests/<pkg>/test_<mod>.py`.

### 2.2 Subdirectory Refactoring

To keep `ingest/` and `prep/` modular and prevent flat directory bloat:

```text
etfportfolio/
├── core/
│   ├── config.py          # + indicator_freshness_window_days = 30.0
│   ├── db.py
│   ├── endpoints.py       # + COUNTRY_CODE_REMAPS (keep updated)
│   ├── logging.py
│   ├── progress.py
│   └── schema.sql         # + 2 bronze tables, 2 silver tables
├── ingest/
│   ├── __init__.py
│   ├── pipeline.py        # Orchestrates Phases 1–9 + `Ingest` CLI
│   ├── clean.py
│   ├── series.py          # Shared by gateway/prices.py and market/fx.py
│   ├── utils.py
│   ├── gateway/           # IB Gateway (clientId 1 & 2)
│   │   ├── __init__.py
│   │   ├── gateway.py
│   │   ├── contracts.py
│   │   └── prices.py
│   ├── ibkr_web/          # IBKR Web App scraping & snapshots
│   │   ├── __init__.py
│   │   ├── session.py
│   │   ├── products.py
│   │   ├── themes.py
│   │   ├── details.py
│   │   ├── landing.py
│   │   └── snapshots.py
│   ├── market/            # Market reference data
│   │   ├── __init__.py
│   │   └── fx.py
│   └── indicators/        # Sovereign macro/institutional feeds (~28 sources)
│       ├── __init__.py
│       ├── helpers.py     # HTTP retry, atomic temp zip download, ISO-3/tidy()
│       ├── wb.py          # WDI, WGI, EdStats, WB Projections, QEDS, PIP
│       ├── imf.py         # WEO, COFER, MFS_IR
│       ├── bis.py         # Total Credit, CBPOL, LBS, Debt Sec, OTC FX
│       ├── oecd.py        # Labour (EPL, Min Wage), Pensions (Retirement Age)
│       ├── institutional.py # V-Dem, WJP, WIPO GII, WHO, HDR, ILOSTAT, WHR, UNHCR
│       ├── macro_misc.py  # EIA, ND-GAIN, OWID, PISA, EM-DAT, ARWU, PWT, WID, UNCTAD, Military
│       └── sync.py        # Freshness check, per-indicator upsert, CLI target filtering
├── prep/
│   ├── __init__.py
│   ├── pipeline.py        # Unified CLI: `prep`, `prep observations`, `prep gauges`
│   ├── observations/      # IBKR snapshot extraction -> silver.observations
│   │   ├── __init__.py
│   │   ├── extractors.py
│   │   ├── pipeline.py
│   │   └── utils.py
│   └── gauges/            # Dalio Sovereign Country Gauge engine -> silver.country_gauge_*
│       ├── __init__.py
│       ├── config.py      # UNIVERSE, BLOC_CODES, DALIO_35, LANDLOCKED, EURO_ACCESSION
│       ├── trees.py       # RAY_DALIO_GAUGE_TREES, HEADLINE_GAUGES, calibration map
│       ├── harmonize.py   # XM broadcast, UCDP zero-fill, build_derived, parity asserts
│       ├── engine.py      # S-2 screen, Step 1 fill, viability, S-3, KNN, Step 3/5, quality-only
│       ├── audit.py       # Mandatory pre-commit invariants + --audit report & 2024 benchmark
│       └── pipeline.py    # Loads bronze + OBS_WEIGHTS, runs engine + audit, writes silver
└── panel/
    ├── __init__.py
    └── pipeline.py        # Consumes silver.observations + silver.country_gauge_scores -> silver.monthly_panel
```

### 2.3 Medallion Pipeline Flow

```mermaid
flowchart LR
    EXT["~28 External Feeds"] -->|"ingest indicators (30d fresh)"| BCI["bronze.country_indicators + status"]
    IBKR["IBKR Gateway & Web"] -->|"ingest Phases 1-8"| BRAW["bronze.snapshots / prices / fx / themes"]
    BRAW -->|"prep observations"| SOBS["silver.observations"]
    BCI -->|"prep gauges"| PGS["prep/gauges engine + QA gate"]
    SOBS -->|"OBS_WEIGHTS (read-only)"| PGS
    PGS -->|"atomic replace"| SCGS["silver.country_gauge_scores + diagnostics"]
    SOBS -->|"panel"| PANEL["silver.monthly_panel (9 country_gauge_* features)"]
    SCGS -->|"mid-Y+1 lag collapse"| PANEL
```

---

## 3. Database Schema & Configuration

### 3.1 Configuration (`etfportfolio/core/config.py`)

Add a 30-day freshness setting for annual/low-frequency sovereign feeds:

```python
indicator_freshness_window_days: float = 30.0
```

### 3.2 Bronze Tables (`etfportfolio/core/schema.sql`)

No `cold_storage` tables and no persistent local Parquet or archive files are used for sovereign indicators.

1. **`bronze.country_indicators`** — Tidy sovereign and bloc raw time-series:

| Column | Type | Notes |
|---|---|---|
| `country_code` | `VARCHAR NOT NULL` | ISO 3166-1 alpha-3 (`USA`, `DEU`) or bloc (`EUR`, `XM`) |
| `indicator_code` | `VARCHAR NOT NULL` | Canonical series ID (e.g. `NY.GDP.MKTP.PP.KD`, `IMF.NGDPD`, `WJP.2_1`) |
| `year` | `INTEGER NOT NULL` | Calendar year (`>= 2000`) |
| `value` | `DOUBLE NOT NULL` | Raw or unit-parsed numeric value |
| `source` | `VARCHAR NOT NULL` | Source tag (e.g. `WB-WDI`, `IMF-WEO`, `BIS-FIN`, `OWID`) |
| `is_projection` | `BOOLEAN NOT NULL` | `TRUE` for forward projections (`WB-PROJ`, `IMF-WEO` with `year > CURRENT_YEAR`) |
| `fetched_at` | `TIMESTAMP WITH TIME ZONE NOT NULL` | UTC timestamp of upsert |
| **Primary Key** | | `(country_code, indicator_code, year)` |

2. **`bronze.country_sources_status`** — Per-indicator freshness and fetch health ledger:

| Column | Type | Notes |
|---|---|---|
| `source` | `VARCHAR NOT NULL` | Feed group/source identifier (e.g. `wb_wdi`, `imf_weo`, `vdem`) |
| `indicator_code` | `VARCHAR NOT NULL` | Indicator ID (or `'*'` for source-wide status when zero series returned) |
| `last_checked_at` | `TIMESTAMP WITH TIME ZONE NOT NULL` | Timestamp of last fetch attempt |
| `status` | `VARCHAR NOT NULL` | `'ok'` or `'error'` |
| `row_count` | `INTEGER NOT NULL` | Rows written for this `(source, indicator_code)` |
| `error_message` | `VARCHAR` | Error detail if `status = 'error'` |
| **Primary Key** | | `(source, indicator_code)` |

### 3.3 Silver Tables (`etfportfolio/core/schema.sql`)

To avoid schema bloat while retaining full component provenance and screening health, `prep/gauges/` materializes exactly **two** Silver tables:

1. **`silver.country_gauge_scores`** — Unified long table covering tree nodes, quality-only views, and component scores:

| Column | Type | Notes |
|---|---|---|
| `score_level` | `VARCHAR NOT NULL` | `'node'`, `'quality'`, or `'component'` |
| `node_path` | `VARCHAR NOT NULL` | Hierarchical path (e.g. `strength_determinants`, `strength_determinants/economic_output`, `empire_quality`, `productivity_gauge`) |
| `component_name` | `VARCHAR NOT NULL` | Component name for `score_level = 'component'`; `''` for `'node'` and `'quality'` |
| `country_code` | `VARCHAR NOT NULL` | ISO 3166-1 alpha-3 (strictly `UNIVERSE`; never `BLOC_CODES`) |
| `year` | `INTEGER NOT NULL` | Calendar year (`2000..CURRENT_YEAR`) |
| `score` | `DOUBLE NOT NULL` | Derived `0–100` cross-sectional percentile rank from `score_z` |
| `score_z` | `DOUBLE NOT NULL` | Standardized cross-sectional Z-score (clipped `[-4.5, 4.5]`) |
| `weight_present` | `DOUBLE NOT NULL` | Active eligible observed weight share `[0.0, 1.0]` (or `1.0/0.0` on component) |
| `imputed_share` | `DOUBLE NOT NULL` | Active eligible KNN-imputed weight share `[0.0, 1.0]` (or `1.0/0.0` on component) |
| `resolved_code` | `VARCHAR` | Winning series code for `'component'`; `NULL` for `'node'`/`'quality'` |
| `observed` | `BOOLEAN` | Whether component was observed (`'component'` only) |
| `imputed` | `BOOLEAN` | Whether component was KNN-imputed (`'component'` only) |
| `computed_at` | `TIMESTAMP WITH TIME ZONE NOT NULL` | Build timestamp |
| **Primary Key** | | `(score_level, node_path, component_name, country_code, year)` |

> [!NOTE]
> The 7 promoted headline gauges queried by `panel/pipeline.py` reside in `silver.country_gauge_scores` under:
> - `(score_level='node', node_path='strength_determinants')` -> `empire_total`
> - `(score_level='quality', node_path='empire_quality')` -> `empire_quality`
> - `(score_level='node', node_path='productivity_gauge')` -> `productivity`
> - `(score_level='node', node_path='indebtedness_gauge')` -> `indebtedness`
> - `(score_level='node', node_path='future_growth')` -> `future_growth`
> - `(score_level='node', node_path='health_index')` -> `health`
> - `(score_level='node', node_path='happiness_index')` -> `happiness`

2. **`silver.country_gauge_diagnostics`** — Compact health ledger for `S-2` screening, `S-3` annual resolution, and rank support:

| Column | Type | Notes |
|---|---|---|
| `record_type` | `VARCHAR NOT NULL` | `'s2_screen'`, `'s3_resolution'`, or `'rank_support'` |
| `year` | `INTEGER NOT NULL` | Calendar year for `'s3_resolution'` / `'rank_support'`; `0` for `'s2_screen'` |
| `indicator_code` | `VARCHAR NOT NULL` | Candidate or resolved indicator code (or `''` if inactive/dead in S-3) |
| `leaf_path` | `VARCHAR NOT NULL` | Tree leaf path for `'s3_resolution'`; `''` otherwise |
| `component_name` | `VARCHAR NOT NULL` | Component name for `'s3_resolution'`; `''` otherwise |
| `status` | `VARCHAR NOT NULL` | `'PASS'`/`'LOW_COVERAGE'`/`'DISCONTINUED'` (S-2), `'live'`/`'inactive'`/`'dropped'`/`'dead'` (S-3), or `calib_mode` (`rank_support`) |
| `detail` | `VARCHAR` | Resolved tier / rejected list / notes |
| `weighted_cov_pct` | `DOUBLE` | S-2 observation-weighted coverage % |
| `weighted_recent_pct` | `DOUBLE` | S-2 observation-weighted recent (`>= STALE_BEFORE`) coverage % |
| `latest_actual_year` | `INTEGER` | S-2 latest non-projection year |
| `n_observed` | `INTEGER` | `rank_support` observed entity count |
| `n_ranked` | `INTEGER` | `rank_support` ranked entity count |
| `computed_at` | `TIMESTAMP WITH TIME ZONE NOT NULL` | Build timestamp |
| **Primary Key** | | `(record_type, year, indicator_code, leaf_path, component_name, status)` |

---

## 4. Sovereign Ingestion (`etfportfolio/ingest/indicators/`)

### 4.1 Design Principles & Light Bronze Cleanup

- **Ingestor isolation:** Ingestors must remain strictly raw. They must **never** read `silver.observations`, apply Euro Area GDP attribution, broadcast `XM` policy rates, zero-fill reserve non-issuers, or zero-fill cross-panel conflicts (`UCDP`). Dataset-native zero conventions (e.g. non-nuclear states in `FAS`, unranked universities in `ARWU`, disaster-free years inside `EM-DAT`'s active span) may be materialized inside their respective fetchers.
- **Universe & `tidy()` normalization (`helpers.py`):**
  - `UNIVERSE`: All ~250 ISO-3 sovereign economies from `country_converter` (`len == 3`, excluding `'not_found'`).
  - `BLOC_CODES = {"EUR", "XM"}`, asserted disjoint from `UNIVERSE`.
  - Dynamic calendar bounds: `YEAR_FLOOR = 2000`, `CURRENT_YEAR = date.today().year`, `TARGET_END_YEAR = CURRENT_YEAR`, `PROJ_FROM = CURRENT_YEAR + 1`.
  - `tidy()` converts country identifiers via `to_iso3()` (preserving `BLOC_CODES` where applicable), casts `year` (`int >= YEAR_FLOOR`) and `value` (`float`), sets `is_projection` (`False` by default, clamping non-projection rows to `year <= TARGET_END_YEAR`), filters to `UNIVERSE` (or `UNIVERSE | BLOC_CODES` for bloc-emitting sources like `imf_cofer`, `bis`, `bis_fin`), and asserts PK uniqueness on `(country_code, indicator_code, year)`.
- **Transient downloads only:** Large archives (V-Dem, PWT, WID, BIS, WIPO, WHR) download into `tempfile.TemporaryDirectory()` using HTTP Range-resumed streaming (`_download_zip_atomic`) and are deleted immediately after parsing into memory. No persistent Parquet or raw zip cache is kept on disk.

### 4.2 Provider Module Grouping (~28 Upstream Sources)

| Module | `source_key` | Upstream Feeds & Key `indicator_code`s |
|---|---|---|
| `wb.py` | `wb_wdi`, `wb_other`, `wb_edstats`, `wb_debt`, `pip` | **WB WDI** (71+ series via `wbgapi` with 429 cooldown + v2 REST fallback + recovery passes); **WB WGI** (`CC.EST`, `GE.EST`, `PV.EST`, `RL.EST`, `RQ.EST`); **WB Projections** (`PROJ.SP.POP.1564.TO`, `PROJ.SP.POP.DPND`); **WB EdStats** (`BAR.*`, `LO.PISA.*`); **WB QEDS** (`WB.QEDS.EXT_DEBT_USD`); **WB PIP** (`PIP.GINI`, `PIP.DECILE10`, etc. with canonical `reporting_level`/`welfare_type`). |
| `imf.py` | `imf_weo`, `imf_cofer`, `imf_fin` | **IMF WEO** SDMX 3.0 CSV (15 series `IMF.*` including `IMF.LP` TWN fallback and `year >= PROJ_FROM` projections); **IMF COFER** (`IMF.COFER_SHARE`, `IMF.COFER_SHARE_EUR_BLOC`); **IMF MFS_IR** (`IMF.MFS_IR_POLICY_RATE`, `IMF.MFS_IR_MONEY_MARKET_RATE`). |
| `bis.py` | `bis`, `bis_fin` | **BIS Total Credit** (`BIS.TC.G.PCT_GDP`, `BIS.TC.P.PCT_GDP`); **BIS CBPOL** (`BIS.CBPOL.POLICY_RATE_END` incl. `XM`); **BIS LBS / Debt Sec / OTC FX** (`BIS.LBS.CROSSBORDER_CLAIMS`, `BIS.DEBT_SEC.OUTSTANDING`, `BIS.FX_TURNOVER_VALUE`, plus `*_SHARE` and `*_EUR_BLOC`). |
| `oecd.py` | `oecd_lab`, `oecd_work` | **OECD Labour** (`OECD.EPL`, `OECD.MIN_WAGE_RATIO` with canonical filtering & zero-dup assert); **OECD Pensions** (`OECD.EFFECTIVE_RETIREMENT_AGE`). |
| `institutional.py` | `vdem`, `wjp`, `wipo_gii`, `who`, `hdr`, `ilostat`, `whr`, `unhcr` | **V-Dem** (`VDEM.*`); **WJP Rule of Law** (`WJP.2_1`, `WJP.2_4`, `WJP.6_3`, `WJP.7_5`); **WIPO GII** (`WIPO.GII_SCORE`, `WIPO.IN.1.3.1`); **WHO GHO** (`SH.UHC.SRVS.CV.XD`, `WHO.SUICIDE_RATE`); **UNDP HDR** (`HDR.MYS`, etc.); **ILOSTAT** (`ILO.HOURS_WEEKLY_MALE`, `ILO.STRIKES_*`); **WHR** (`WHR.LIFE_LADDER`, etc.); **UNHCR** (`UNHCR.DISPLACED_TOTAL`). |
| `macro_misc.py` | `eia`, `ndgain`, `owid`, `owid_pisa`, `emdat`, `arwu`, `pwt`, `wid`, `unctad`, `mil_personnel` | **EIA** (`EIA.ENERGY.*`, `EIA.ELECTRICITY.*`); **ND-GAIN** (`NDGAIN.READINESS`, `NDGAIN.VULNERABILITY`); **OWID** (`FAS.NUCLEAR_STOCKPILE`, `WHR.CANTRIL_LADDER`, `OWID.ELECTRICITY_GEN_TWH`, `TI.CPI`, `UCDP.INTERNAL_CONFLICT_DEATHS`, `OWID.HAPPY`); **OWID PISA** (`PISA.MAT`, `PISA.REA`, `PISA.SCI`); **EM-DAT via OWID** (`OWID.EMDAT_DISASTER_DEATHS`); **ARWU** (`ARWU.TOP100_COUNT`, `ARWU.TOP500_COUNT`); **PWT 11.0** (`PWT.RGDPO`, `PWT.EMP`, `PWT.RKNA`); **WID** (`WID.TOP1_INCOME`, `WID.TOP10_INCOME`, `WID.TOP1_WEALTH`, `WID.TOP10_WEALTH`); **UNCTAD** (`UNCTAD.LSCI`); **Military** (`MIL.ARMED_FORCES_ACTIVE` via Wikipedia IISS + CIA fallback). |

### 4.3 Freshness, Partial-Failure Atomicity & Pipeline Integration

- **No `expected_series` gate:** Freshness and completeness are governed via `bronze.country_sources_status` with a **30-day** freshness window (`settings.indicator_freshness_window_days * 24` hours).
- **Per-indicator atomic upsert:**
  - When `force=False`, `sync.py` checks `bronze.country_sources_status` for each `source_key`. Multi-indicator sources (e.g., `wb_wdi`, `imf_weo`) check freshness at `(source, indicator_code)` granularity so only stale or previously errored indicators are re-fetched when the upstream API supports per-indicator queries; single-archive sources (e.g., `vdem`, `pwt`, `wid`) skip the archive download when all their indicators are fresh.
  - Within a single DuckDB transaction per succeeded `indicator_code`: `DELETE FROM bronze.country_indicators WHERE indicator_code = ? AND source = ?` followed by bulk insert and `UPSERT` into `bronze.country_sources_status` (`status = 'ok'`).
  - If a subset of indicators fails (e.g. HTTP 429 mid-loop in WDI), previously stored sibling indicators in `bronze.country_indicators` are **preserved untouched**, and only the failed `(source, indicator_code)` records `status = 'error'`.
- **Pipeline & CLI wiring (`ingest/pipeline.py`):**
  - `_run_full(force=False)` adds **Phase 9: Sovereign indicators** (`await asyncio.to_thread(indicators.sync, force=force)`). Errors per source are logged cleanly without aborting Phase 9 or failing the overall ingest run.
  - CLI surface exposes `main.py ingest indicators [--source=<source_key>] [--force=False]`.

---

## 5. Sovereign Harmonization & Scoring (`etfportfolio/prep/gauges/`)

### 5.1 Inputs & ETF Observation Weights (`OBS_WEIGHTS`)

`prep/gauges/pipeline.py` reads strictly from DuckDB (`bronze.country_indicators` and `silver.observations`):
- Queries `SELECT code, COUNT(*) AS cnt FROM silver.observations WHERE family = 'country' AND code IS NOT NULL GROUP BY code`.
- Maps ISO-2 `code` to ISO-3 via `country_converter`, filters to `UNIVERSE`, and normalizes counts to `OBS_WEIGHTS` summing to `1.0`.
- If `silver.observations` has zero country rows, falls back to equal weights across `DALIO_35` (the 35 major benchmark economies).

### 5.2 Harmonization & Derived Series (`harmonize.py`)

Before filtering out `is_projection == True`:
1. **`EURO_ACCESSION` & `expand_ecb_xm_rates`:** Builds `{ISO3: accession_year}` from `country_converter` `EURO` metadata plus explicit accession years (including `HRV: 2023`, `BGR: 2026`). Broadcasts `BIS.CBPOL.POLICY_RATE_END` from `XM` to active Euro Area members (`year >= max(1999, accession_year)`) lacking a national entry.
2. **`zerofill_ucdp_conflicts`:** Zero-fills `UCDP.INTERNAL_CONFLICT_DEATHS` across `UNIVERSE × [YEAR_FLOOR .. ucdp_max_year]` (leaving years `> ucdp_max_year` to Step 1 carry-forward) and returns `UCDP_SYNTHETIC_ZERO_KEYS` so synthetic zeros never inflate viability counts.
3. **`build_derived`:** Constructs all 37 derived series with automated unit-parity assertions:
   - Forward 10-year working-age growth (`DERIVED.WORKING_AGE_GROWTH_FWD10`) and dependency-ratio change (`DERIVED.DEPENDENCY_RATIO_CHG_FWD10`) using historical + `PROJ.SP.POP.*` prior to projection filtering.
   - Trailing 10-year volatilities (`DERIVED.GDP_GROWTH_VOL10`, `DERIVED.INFLATION_VOL10`, `min_periods=8`) and capital productivity (`DERIVED.CAPITAL_PRODUCTIVITY`).
   - Unified population normalizer (`SP.POP.TOTL` combined with `IMF.LP` after parity check `0.98 < median < 1.02`) and `UNHCR.DISPLACED_PCT_POP`.
   - PWT per-worker output (`PWT.RGDPO_PER_WORKER`) and capital stock growth (`PWT.RKNA_GROWTH`).
   - Mean PISA score (`DERIVED.PISA_MEAN`, merging `PISA.*` and `LO.PISA.*` after parity check `< 0.01`).
   - Absolute R&D spend (`DERIVED.ABS.RD_SPEND_USD`), researchers (`DERIVED.ABS.RESEARCHERS`), and active armed forces merge (`DERIVED.MIL_PERSONNEL_ACTIVE` after Spearman/ratio check).
   - Per-capita normalizers (`DERIVED.PER_CAPITA.*` for military spend/personnel, patents, exports, ARWU top-100, UCDP deaths, new businesses, trademarks, and working-age-normalized ILO strikes).
   - Net exports % GDP (`DERIVED.NET_EXPORTS_{FUEL,AGRI,FOOD,MMTL}_PCT_GDP`), EIA energy self-sufficiency (`EIA.ENERGY.SELF_SUFF`), QEDS external debt % GDP (`DERIVED.QEDS_EXT_DEBT_PCT_GDP`), royalty payments % GDP (`DERIVED.ROYL_PAY_PCT_GDP`).
   - Reserve-currency non-issuer zeros and GDP-weighted Euro Area attribution (`DERIVED.RES_COFER_SHARE`, `DERIVED.RES_FX_SHARE`, `DERIVED.RES_DEBT_SHARE` with exact EUR conservation assertion).
   - Unified real policy rate (`DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND = policy_rate - CPI`, with WEO vs WDI CPI parity check `< 1.0` pp).
   - Smoothed 5-year EM-DAT mortality per 100k (`DERIVED.EMDAT_DISASTER_MORT_5Y_PC`) and BIS financial-center % GDP (`DERIVED.BIS_{CLAIMS,DEBT_SEC,FX_TURNOVER}_PCT_GDP`).
4. **Bloc Stripping:** Drops `BLOC_CODES` (`EUR`, `XM`) immediately after expansion/derivation and asserts PK uniqueness and zero bloc leakage.

### 5.3 Declarative Gauge Trees (`trees.py`)

`RAY_DALIO_GAUGE_TREES` defines the complete hierarchical scoring specification (settled production weights; no experimental toggle branches):

- **Headline Trees:**
  - `strength_determinants` (`empire_total`): `economic_output` (`0.15`, `size_share=0.75`), `financial_center` (`0.15`, `size_share=0.60`), `reserve_currency` (`0.12`, size-only), `military` (`0.12`, `size_share=0.75`), `innovation_and_technology` (`0.12`, `size_share=0.50`), `trade` (`0.10`, `size_share=1.0`), `education` (`0.10`, `size_share=0.50`), `competitiveness` (`0.08`, `@productivity_gauge.what_you_pay_vs_what_you_get`), normalized over `sum(EMPIRE_RAW) = 1.04`.
  - `empire_quality`: Renormalized `EMPIRE_RAW` weights over the 6 intensity-enabled determinants (`economic_output`, `financial_center`, `military`, `innovation_and_technology`, `trade`, `education`), excluding `reserve_currency` and `competitiveness`.
  - `productivity_gauge` (`productivity`): `what_you_pay_vs_what_you_get` (`0.70` -> `education_cost_quality_adj`, `labor_productivity_cost_adj`, `working_hard`, `investing`) + `culture` (`0.30` -> equal weights across `corruption`, `bureaucracy`, `rule_of_law`, `innovation`, `self_sufficiency`, `savoring_life_vs_achieving`).
  - `indebtedness_gauge` (`indebtedness`): `debt_levels_and_flow` (`0.75` -> `0.80` equal-weighted 4 debt stocks + `0.20` budget/current-account flows, `BIS.TC.*` primary over `IMF`/`WDI`) + `monetary_policy` (`0.25` -> `0.50` unified real policy rate `+1` + `0.50` GDP growth headroom `+1`).
  - `future_growth`: `working_age_growth` (`0.25`) + `growth_per_worker` (`0.75` -> `@productivity_gauge` `0.65` + `@indebtedness_gauge` `0.35`).
  - `health_index` (`health`): 9 health/safety/sanitation components.
  - `happiness_index` (`happiness`): `life_satisfaction` (`0.45`), `share_reported_happy` (`0.45`, `OWID.HAPPY`), `suicide_rate` (`0.10`), with post-S-2 gate locking `(0.90, 0.10)` if `OWID.HAPPY` fails `S-2`.
- **Standalone Structural Gauges:** `infrastructure_and_investment` (`size_share=0.50`), `resource_allocation_efficiency`, `geology` (`size_share=0.50`), `character_determination_civility`, `governance_rule_of_law`, `acts_of_nature`, `internal_conflict`, `wealth_values_gap`. (Stored in `silver.country_gauge_scores` for auditability and future promotion; not collapsed into `silver.monthly_panel` in this version.)

### 5.4 Scoring Engine (`engine.py`)

1. **S-2 Fixed-Floor Screening:** Evaluates actuals (`~is_projection & year <= TARGET_END_YEAR`) over eligible entities (`INELIGIBLE = {"UNCTAD.LSCI": LANDLOCKED}`) weighted by `OBS_WEIGHTS` against `STALE_BEFORE = CURRENT_YEAR - 4`. Requires `weighted_cov_% >= 60.0`, `weighted_recent_% >= 25.0`, `rankable_recent == True` (at least one year `>= STALE_BEFORE` with `>= 30` entities), and `latest_actual_year >= STALE_BEFORE`. Emits `'s2_screen'` diagnostic rows and triggers the post-S-2 `happiness_index` gate.
2. **Step 1 Temporal Fill:** Bounded interior linear interpolation (`limit_area="inside"`) + trailing `ffill(limit=max(3, TARGET_END_YEAR - STALE_BEFORE))`, re-masking `INELIGIBLE` countries (`LANDLOCKED` on `UNCTAD.LSCI`).
3. **Step 2a Viability Gate:** Per year `y`, an entity enters imputation and scoring only if it has `>= 10` non-synthetic, non-derived observed base indicators (`UCDP` counted only on native non-zero-filled observations) AND at least one positive macroeconomic anchor (`_INCOME_PROXY`, `IMF.NGDPD`, `NY.GDP.MKTP.CD`, `IMF.PPPGDP`, `NY.GDP.MKTP.PP.KD`, `SP.POP.TOTL`, `IMF.LP`).
4. **S-3 Global Single-Winner Resolution:** For each `(leaf_path, component, year)`, selects the highest-priority tier (`exact` > `substitute_source` > `proxy_concept`) that passed `S-2` and has `>= 30` viable eligible countries post-Step-1. Emits `'s3_resolution'` diagnostic rows.
5. **Step 2b Cross-Sectional KNN Imputation:** Per year `y`, builds a de-duplicated feature pool (`|r| <= 0.999`, excluding `KNN_EXCLUDE_CODES` and raw reserve shares), applies `log1p` when `min >= 0` and `skew > 2.0`, standardizes, runs `KNNImputer(n_neighbors=min(10, n_donors - 1), weights="distance")` over viable entities only, inverts transforms, clips to `[orig_min, orig_max]`, and re-masks `INELIGIBLE` cells (`UNCTAD.LSCI` for `LANDLOCKED`).
6. **Step 3 Income Calibration & Z-Scoring:** Applies component-specific calibration against `ln(_INCOME_PROXY)`:
   - `cost_ratio_log`: `education_cost_quality_adj`, `labor_productivity_cost_adj` (`clip_lower=0.5` for attainment, `1e-6` otherwise)
   - `cost_tilt:0.50`: `investing` (`z_merit - 0.50 * z_cost`)
   - `cost_tilt:0.35`: `working_hard` (`z_merit - 0.35 * z_cost`)
   - `ols_spline`: `corruption`, `bureaucracy`, `rule_of_law` (1-knot continuous spline with monotone guard)
   - `ols`: remaining `culture/*` leaves
   - `none`: all other components (with `sqrt` unwinsored exemption on `IMF.PPPGDP` and `NY.GDP.MKTP.PP.KD` at Step 3).
   Standardizes cross-sectionally per year (`1%–99%` winsorized fit, clipped `[-4.5, 4.5]`) and derives `0–100` percentile ranks.
7. **Step 5 Bottom-Up Z-Score Spine & Quality-Only Views:** Aggregates strictly in `score_z` space via `_aggregate_weighted_z`, re-standardizing whenever `>= 2` active inputs combine, deriving `0–100` rank from final `score_z`, and tracking `weight_present` / `imputed_share` over active eligible weights. Computes `quality_only_scores` and `empire_quality_scores`.

### 5.5 Mandatory Pre-Commit Audit Gate & CLI (`audit.py`, `prep/pipeline.py`)

Before transactionally replacing `silver.country_gauge_scores` and `silver.country_gauge_diagnostics`, `audit.validate_and_gate()` enforces hard invariants (raising on failure so bad runs never commit):
1. **Structural invariants:** Primary-key uniqueness on both tables, `year` strictly in `[YEAR_FLOOR, CURRENT_YEAR]`, zero `BLOC_CODES` in any table, `UNCTAD.LSCI` absent for `LANDLOCKED`, zero `NaN` in `score`/`score_z`, and `weight_present`, `imputed_share` in `[0.0, 1.0]` with `weight_present + imputed_share <= 1.0 + 1e-6`.
2. **Single-spine monotonicity:** Within every `(score_level, node_path, component_name, year)`, `score` is monotonically non-decreasing with `score_z`.
3. **Screening & S-3 health enforcement:** Every `'live'` row in `'s3_resolution'` corresponds to an indicator that passed `'s2_screen'` (`status = 'PASS'`), and all 7 promoted headline gauges are populated for viable `DALIO_35` core economies through `TARGET_END_YEAR`.

Running `main.py prep gauges --audit` additionally prints the full coverage ledger, recent YoY continuity check, and directional Spearman correlation against the frozen *Great Powers Index: 2024* (`2023` baseline) benchmark.

**CLI Surface (`prep/pipeline.py`):**
- `main.py prep` -> runs `observations()` then `gauges()`
- `main.py prep observations [--force=False]` -> extracts `bronze.snapshots` into `silver.observations`
- `main.py prep gauges [--audit=False]` -> builds sovereign gauges, validates gates, and commits `silver.country_gauge_*`

---

## 6. ETF Monthly Panel Collapse (`etfportfolio/panel/pipeline.py`)

### 6.1 Integration Point & Removal of Raw `country_*` Columns

In `panel/pipeline.py`:
- Raw `family = 'country'` observations **continue to be loaded** into `clean_observations` (retaining `code`) and **continue to build snapshot validity intervals** via `default0_obs` / `default0_live` (so each ETF's country breakdown inherits the exact same point-in-time LOCF gap-cap as before).
- However, **raw `country_*` rows are no longer inserted into `silver.monthly_panel`**: remove `'country'` from `product_universe` / the open-universe insert in Step 8 (while keeping `'country'` in `default0_obs` / `default0_live`, or computing a dedicated `country_live` interval table).

### 6.2 Point-in-Time Year Alignment (Mid-`Y+1` Publication Lag)

Computing the collapse directly on `(product_id, as_of_date)` via `default0_live` (`family = 'country'`) ensures that even when an ETF's holdings snapshot is carried forward across multiple months, each month receives the macro gauge scores that were actually published as of `as_of_date`:

```python
gauge_year = as_of_date.year - 2 if as_of_date.month < 6 else as_of_date.year - 1
gauge_year = max(min_gauge_year, min(max_gauge_year, gauge_year))
```

This enforces a true mid-`Y+1` publication lag (annual data for calendar year `Y` is assumed publicly available starting June of `Y+1`), eliminating look-ahead bias in historical factor regressions.

### 6.3 Collapse Mathematics & Features Emitted

For every `(product_id, as_of_date)` with a live `country` snapshot `snap` (`default0_live` where `family = 'country'`):

1. Join `clean_observations` (`product_id`, `family = 'country'`, `effective_date = snap`) to an ISO-2 -> ISO-3 lookup (constructed via `country_converter`, handling `NULL` or unmapped codes cleanly as `iso3 = None`).
2. Left-join `(iso3, gauge_year)` to the 7 promoted headline gauges in `silver.country_gauge_scores` (pivot of `(score_level='node', node_path=...)` and `(score_level='quality', node_path='empire_quality')`).
3. A holding row `i` with weight `w_i` is **matched** if `iso3` is present and viable in `silver.country_gauge_scores` at `gauge_year`. Unmatched, `NULL`-code, non-sovereign (`GG`, `JE`, etc.), and non-viable rows contribute `0.0` (global `score_z` mean) and `0.0` to `imputed_share`. Note that `"Unidentified"` weights were already accounted for in the denominator by `clean_simplex` during `prep observations`.
4. Compute **un-renormalized** weighted sums (preserving scale differences, e.g., 5% US + 95% Unidentified yields `0.05 * score_z(US)`, and `0.0` when `coverage == 0.0` so zero-coverage/neutral ETFs default to the global mean and do not distort tail factor sorting):

$$\text{country\_gauge\_}\{g\} = \sum_{i \in \text{matched}} w_i \cdot \text{score\_z}_{i, g}$$

$$\text{country\_gauge\_coverage} = \sum_{i \in \text{matched}} w_i$$

$$\text{country\_gauge\_imputed\_share} = \sum_{i \in \text{matched}} w_i \cdot \overline{\text{imputed\_share}}_i$$

where $\overline{\text{imputed\_share}}_i$ is the mean `imputed_share` across the 7 promoted headline gauges for `(iso3_i, gauge_year)`. Because all terms are un-renormalized, $\text{observed\_weight} + \text{country\_gauge\_imputed\_share} + (1 - \text{country\_gauge\_coverage}) = 1.0$ (modulo ETFs whose raw country weights do not sum to 1.0).

5. **Emitted `feature_id`s (9 total, `family = 'country_gauge'`, exempt from Step 5 `global_cutoff` pruning):**
   - `country_gauge_empire_total`
   - `country_gauge_empire_quality`
   - `country_gauge_productivity`
   - `country_gauge_indebtedness`
   - `country_gauge_future_growth`
   - `country_gauge_health`
   - `country_gauge_happiness`
   - `country_gauge_coverage`
   - `country_gauge_imputed_share`

*(ETFs with zero `family = 'country'` observations in `silver.observations` have no `country` rows in `default0_live` and therefore emit no `country_gauge_*` rows.)*

---

## 7. Non-Goals

- **No raw `country_*` columns in `silver.monthly_panel`:** High-cardinality per-country columns are removed from `silver.monthly_panel` (preserved in `silver.observations`).
- **No legacy 6-indicator WB collapse:** Raw WB levels, 3-year rolling growth rates, `SH.TRD.VOL`, and ingest-time Akima spline / 3-point linear extrapolations from the original draft are dropped.
- **No persistent local Parquet/Zip raw caches or `cold_storage.country_indicators`:** All raw indicator storage lives in DuckDB `bronze.*`.
- **No non-headline gauges in `silver.monthly_panel`:** Tier 2 standalone structural gauges and Tier 3 sub-pillars are computed and stored in `silver.country_gauge_scores` for completeness and future promotion, but are not collapsed into `silver.monthly_panel`.
- **No bitemporal restatement history:** Annual sovereign feeds are overwritten per `(source, indicator_code)` on refresh.

---

## 8. Implementation Summary & Verification Plan

### 8.1 Files to Add, Move, Modify, or Delete

| Action | Path | Purpose |
|---|---|---|
| **Modify** | `etfportfolio/core/schema.sql` | Add `bronze.country_indicators`, `bronze.country_sources_status`, `silver.country_gauge_scores`, `silver.country_gauge_diagnostics` |
| **Modify** | `etfportfolio/core/config.py`, `pyproject.toml` | Add `indicator_freshness_window_days = 30.0` |
| **Move** | `etfportfolio/ingest/{gateway,contracts,prices}.py` -> `ingest/gateway/` | Group IB Gateway ingestors (and mirror under `tests/ingest/gateway/`) |
| **Move** | `etfportfolio/ingest/{session,products,themes,details,landing,snapshots}.py` -> `ingest/ibkr_web/` | Group IBKR Web App ingestors (and mirror under `tests/ingest/ibkr_web/`) |
| **Move** | `etfportfolio/ingest/fx.py` -> `ingest/market/fx.py` | Group market reference ingestor (and mirror under `tests/ingest/market/`) |
| **New** | `etfportfolio/ingest/indicators/{helpers,wb,imf,bis,oecd,institutional,macro_misc,sync}.py` | ~28 sovereign feed fetchers, `tidy()`, 30-day freshness, per-indicator upsert (plus matching `tests/ingest/indicators/test_*.py`) |
| **Modify** | `etfportfolio/ingest/pipeline.py`, `ingest/clean.py` | Update moved imports, add Phase 9 `indicators.sync()`, add `Ingest.indicators()` CLI |
| **Move** | `etfportfolio/prep/{extractors,pipeline,utils}.py` -> `prep/observations/` | Group IBKR observation extraction (and mirror under `tests/prep/observations/`) |
| **New** | `etfportfolio/prep/gauges/{config,trees,harmonize,engine,audit,pipeline}.py` | Full Dalio sovereign gauge pipeline, pre-commit QA gates, `--audit` report (plus matching `tests/prep/gauges/test_*.py`) |
| **Modify** | `etfportfolio/prep/pipeline.py` | Unified `Prep` CLI (`prep`, `prep observations`, `prep gauges`) |
| **Modify** | `etfportfolio/panel/pipeline.py`, `tests/panel/test_pipeline.py` | Mid-`Y+1` collapse into 9 `country_gauge_*` features; remove raw `country_*` insert into `silver.monthly_panel` |

### 8.2 Automated & Manual Verification

1. **Test Suite, Lint & Type Check:**
   - Every moved and new module has a corresponding `tests/<pkg>/...` test file using `tests/conftest.py` DuckDB fixtures and mocked HTTP/API responses (zero live network calls in unit tests).
   - Verify:
     - `pytest` (all existing + new unit/integration tests pass with zero skipped assertions)
     - `ruff check .` and `pyright` pass cleanly
2. **Key Behavioral Test Cases:**
   - **Ingest partial failure:** Simulated 429 on 2 of 10 WDI series updates the 8 succeeded series, records `'error'` on the 2 failed series, and preserves prior DB rows for those 2 series.
   - **Freshness window:** Second `sync()` within 30 days skips fresh indicators; `force=True` or `last_checked_at > 30d` re-fetches.
   - **Prep gauges invariants:** Bloc codes (`EUR`, `XM`) expanded then stripped; `LANDLOCKED` masked on `UNCTAD.LSCI` both before and after KNN; `UCDP` synthetic zeros excluded from `min_non_synth_obs`; `S-3` never resolves an `S-2` flagged series; pre-commit gate raises on injected invariant violations.
   - **Panel collapse:** Mid-`Y+1` lag (`2024-05-31` -> `2022`, `2024-06-30` -> `2023`); 5% US + 95% Unidentified yields `0.05 * score_z(US)` and `coverage = 0.05`; 0% coverage yields `0.0` across all 7 gauges and `imputed_share = 0.0`; zero raw `country_*` rows exist in `silver.monthly_panel`.
3. **Manual Smoke Run:**
   - `python main.py ingest indicators --source=imf_weo`
   - `python main.py prep gauges --audit`
   - `python main.py panel`
