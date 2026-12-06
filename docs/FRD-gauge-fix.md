# Remediation & Alignment of the Great Powers Gauge Pipeline

- **Target Artifact:** `test_dalio_gauges.md` (Cells `0`–`7b`)
- **Reference Baseline:** *The Great Powers Index: 2024* (`great_powers_transcribed.md`) — all required reference vectors, formulas, and weights are **embedded directly in Section 3** so no external access to the original report is required.
- **Universe & Vintage Scope:** `250` sovereign ISO3 economies (`UNIVERSE`, `2000..2026`, `STALE_BEFORE = 2022`), with `HIST_ASOF_YEAR = 2023` for report-vintage validation and `TARGET_END_YEAR = 2026` for live scoring.
- **Baseline Validation Health (`7b`, `2023`):** `65` benchmark comparisons — `41` strong (`63.1%`), `16` moderate (`24.6%`), `8` weak (`12.3%`). All `V-1` structural, provenance, single-spine rank monotonicity, and Euro Area invariants currently pass (`QA_FAILURES == []`).

---

## 1. Executive Summary & Problem Statement

The `test_dalio_gauges.md` pipeline already achieves strong alignment on most public-data gauges (`Health = 0.976`, `Innovation = 0.965`, `Trade = 0.951`, `Empire Quality = 0.946`, `What You Pay vs. What You Get = 0.860`, `Governance/RoL = 0.852`, `Reserve Currency = 0.835`). However, `~37%` of the `65` rows in `df_val` (`7b`) currently score `moderate` or `weak`.

Root-cause auditing reveals that **most weak and moderate flags are caused by benchmark misalignments, inverted signs, transformation compression, and strict S-2 screening false negatives—not missing external datasets**:

1. **Benchmark Misalignments in `7b`:** All **five** 35-country `Culture` benchmarks (`p. 172`, `p. 174`, `p. 176`, `p. 180`, and `p. 182`) in `APPENDIX_REFERENCE` were transcribed from Dalio’s **`Score Relative to the World`** tables instead of **`Score Relative to Countries w/ Similar Income`** (while `p. 178 Savoring Life vs. Achieving` is omitted from both `5b` and `7b`). Additionally, `p. 135 Competitiveness Total` (`0.072`) tests `strength_determinants/competitiveness` instead of the 3-pillar **`Competitiveness + Culture + Investment`** composite (already `0.728` in V-3).
2. **`Indebtedness` Sign, Weight & Currency Bugs (`5b`, `3b`):** `DERIVED.REAL_POLICY_RATE` uses `direction = +1` alongside `inflation (-1)`, which rewards tight policy and double-counts `-CPI` (`-CPI + (Rate - CPI) = +Rate - 2·CPI`), whereas simply flipping `real_policy_rate` to `-1` cancels `-CPI` (`-CPI - (Rate - CPI) = -Rate`). Meanwhile `indebtedness_gauge` uses `75/25` weights instead of Dalio’s `50/50`, and `QEDS` all-currency external debt penalizes financial centers / reserve issuers for domestic-currency external debt.
3. **`Economic Output` `log1p` Compression (`6a`):** Log-compressing `IMF.PPPGDP` while leaving `IMF.PPPPC` unlogged shrinks the GDP spread across major powers, allowing small wealthy countries (`SGP`, `CHE`, `NLD`) to overtake `IND`, `BRA`, `IDN`, and `MEX` (`EcoT = 0.535` vs. `EcoQ = 0.990`).
4. **S-2 Blockage of `WB-BREADY` & OLS Curvature (`5a`, `5b`, `6a`):** World Bank B-READY (`IC.BRE.*`, `100` countries, `52.73%` coverage, `2025`) is already ingested (`df_wb_bready`) but dropped by the `67.76%` S-2 fence, forcing `Culture: Bureaucracy` and `Culture: Rule of Law` onto WGI (`r = 0.35–0.50` vs. B-READY). In `2023` (pre-B-READY), 250-country linear OLS flattens the income slope across ~150 low-income economies, causing `Corruption` (`0.305` on `p. 4` despite `0.833` vs. `World`!), `Bureaucracy` (`0.325`), and `Rule of Law` (`0.155`) to fail Dalio’s `Similar Income` rankings.
5. **Pure OLS Stripping EM Cost-Arbitrage (`6a`, `5b`):** In `Working Hard` (`0.649`) and `Investing` (`0.335`), pure linear OLS against `ln(NGDPDPC)` forces EM and DM to have mean `0`, removing the low-cost arbitrage tilt explicitly described on `pp. 165–166`; `Investing` also prioritizes Gross National Savings (`NY.GNS.ICTR.ZS`) over Household Savings (`OECD.HH_SAVINGS_RATE`, `r = 0.365`) and applies negative volatility weights that further penalize EMs.
6. **Targeted Bottlenecks on 5 Gauges:** `Financial Center Quality` (`0.478`, missing `BIS / GDP` intensity), `Military Total` (`0.674`, `nuclear_stockpile` inflated to `37.5%` after `MS.MIL.TOTL.P1` discontinued and enforced by `kinded()`), `Happiness` (`0.645`, only `1` live series), `Resource Alloc. Eff.` (`0.475`, `50%` OECD-only), and `Internal Conflict` (`0.368`, `40%` sparse ILO strike data, `imp_p90 = 0.400`).

---

## 2. Scope, Design Principles & Explicit Non-Goals

### Design Principles & Pipeline Guardrails
- **Preserve the `V-1` Spine & Invariants:** Maintain the single `score_z` spine (`0..100` rank derived monotonically from `score_z`), `250` sovereign `UNIVERSE`, `BLOC_CODES` isolation post-expansion, `min_non_synth_obs >= 5` KNN gating, and zero-NaN parquet contracts.
- **Keep `CORE_AND_PROBE_CANDIDATES` & `V-1` Guards Synchronized:** Any newly added or newly derived indicator code **must** be added to `CORE_AND_PROBE_CANDIDATES` (`5a`), or it will be filtered out before S-2 and trigger a `dead` (`NO_ROWS`) `V-1` failure. Any new `5b` component must carry valid `basis` (`"appendix"`, `"appendix_concept"`, or `"appendix_source"`), integer `page`, and `cites` present in `APPENDIX_SOURCES` (`7a`). Never leave a component whose alternatives all fail S-2 active in `5b` (it triggers `state == "dropped"` in `V-1`).
- **Keep `HIST_ASOF_YEAR = 2023` Separate from `TARGET_END_YEAR = 2026`:** Validate structural changes against `2023` (report vintage) so real-world post-2023 divergence is never mistaken for model error.
- **No Overfitting to 24/35 Countries:** Do not fit arbitrary weights or curves to chase `rho` on 23 countries; every change must be grounded in Section 3 report logic and generalize cleanly across all `250` global economies.

### Explicit Non-Goals (What NOT to Pursue)
1. **Do NOT hunt all `32` non-live/unmapped `df_ledger` items (`7a`):** `7` are intentional `OWNER_SKIP`, `7` are `DISCONTINUED` (Doing Business, NBER CHAT, CLIO Infra), `5` are `PROPRIETARY` (Bloomberg, WEF, VentureSource, Rating agencies, Thomson Reuters), and `3` are `HEAVY` (GDELT). Only **WHO suicide rate**, **WHR affect/support**, **WGI `PV.EST`**, **military personnel**, and **ILOSTAT long-term unemployment / labor underutilization (or WDI youth unemployment)** merit data work.
2. **Do NOT probe replacements for all `29` S-2 flagged series (`df_health`):** Most are unused legacy fallbacks already superseded in S-3 (`BAR.SCHL.25UP` $\rightarrow$ `HDR.MYS`; `LO.PISA.*` $\rightarrow$ `DERIVED.PISA_MEAN`; `IS.SHP.GCNW.XQ` $\rightarrow$ `UNCTAD.LSCI`; `IMF.MFS_IR_*` $\rightarrow$ `BIS.CBPOL`).
3. **Do NOT remediate all `25` low-agreement pairs (`df_agree_low`):** Because S-3 picks one global winner per year across `UNIVERSE` (and `alt_1` wins `2000..2026` on nearly all components), disagreement between `alt_1` and unused `alt_2`/`alt_3` has zero effect on scores. Only `IC.BRE.*` vs. WGI and `NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE` impact live outputs.
4. **Do NOT remove `log1p` across all `kind="size"` components:** `InnT` (`0.965`), `TrdT` (`0.951`), `EduT` (`0.870`), and `FinT` (`0.858`) depend on `log1p` so extreme outliers (`patents_count`, `market_cap`) do not pin `USA`/`CHN` at `z_clip = 4.5` and flatten the remaining 248 countries. Restrict the Step 3 exemption to `IMF.PPPGDP` and `NY.GDP.MKTP.PP.KD`.

---

## 3. Embedded Reference Ground Truth (From *The Great Powers Index: 2024*)

> *Note for implementing agent: Country codes below are normalized to ISO3 (`BRZ`$\rightarrow$`BRA`, `IDR`$\rightarrow$`IDN`, `SAR`$\rightarrow$`SAU`, `SAF`$\rightarrow$`ZAF`, `UAE`$\rightarrow$`ARE`, `PLD`$\rightarrow$`POL`, `TLD`$\rightarrow$`THA`, `CHI`$\rightarrow$`CHL`, `CZK`$\rightarrow$`CZE`). `EUR` (Eurozone aggregate) is excluded when evaluating sovereign ISO3 benchmarks. Note that all 23-sovereign `p. 4` Culture Z-score rows in `7b` are exact values from Part 1, whereas the 12 non-Part-1 countries in Section 3.2 `Similar Income` (and all 35 in `Relative to World`) have exact ranks (`is_z_ref=False`) but visually estimated numeric magnitudes.*

### 3.1 `p. 6` Per Capita Competitiveness & `p. 135` Column Header
- **`p. 135` Header (`CmpT`):** Literally **`Competitiveness Culture Investment Total`** (with footnote: *"Because the notion of competitiveness is inherently relative, we only show the total score for this measure."*).
  - Exact `p. 135` values (`CmpT`, 23 sovereigns): `USA 52, CHN 86, DEU 39, JPN 43, KOR 54, IND 42, GBR 32, FRA 33, RUS 27, SGP 61, AUS 31, TUR 49, CAN 27, CHE 45, BRA 22, NLD 39, IDN 34, ITA 26, ESP 39, SAU 33, MEX 28, ZAF 23, ARG 1`.
- **`p. 6` Per Capita `Competitiveness` (`%`, 23 sovereigns):** `USA 42, CHN 56, DEU 57, JPN 68, KOR 81, IND 66, GBR 50, FRA 28, RUS 78, SGP 86, AUS 47, TUR 75, CAN 50, CHE 38, BRA 58, NLD 53, IDN 60, ITA 49, ESP 57, SAU 56, MEX 76, ZAF 56, ARG 58`. (Ranks `SGP 86%, KOR 81%, RUS 78%, MEX 76%, TUR 75%, JPN 68%, IND 66%` ahead of `USA 42%, CHE 38%, FRA 28%`—test against `productivity_gauge` as well as `competitiveness`.)

### 3.2 `Culture` Dual Rankings (`pp. 171–182`, 35 Sovereign Economies)

#### `Corruption` (`p. 172`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/corruption` & `p. 4`):**
  `IND 3.8; IDN 1.8; CHL 1.4; JPN 1.1; ARE 1.0; SWE 0.9; CHN 0.9; NLD 0.9; SGP 0.8; GBR 0.6; DEU 0.6; THA 0.5; ZAF 0.5; COL 0.3; TUR 0.3; PRT 0.2; CAN 0.2; NOR 0.1; AUS 0.1; FRA 0.1; CHE 0.1; SAU 0.1; ARG 0.0; POL 0.0; BEL -0.1; BRA -0.5; GRC -0.6; USA -0.7; KOR -0.8; ESP -0.8; RUS -0.9; CZE -1.0; MEX -1.3; HUN -1.4; ITA -1.5`
- **Relative to World (order, use for unadjusted / `governance_rule_of_law` checks):**
  `SGP > CHE > NLD > NOR > SWE > ARE > DEU > AUS > GBR > JPN > CAN > BEL > USA > FRA > CHL > SAU > PRT > KOR > CHN > ESP > POL > IND > CZE > ITA > GRC > IDN > TUR > THA > HUN > ZAF > RUS > ARG > COL > BRA > MEX`

#### `Bureaucracy` (`p. 174`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/bureaucracy` & `p. 4`):**
  `IND 3.9; ARE 3.3; SGP 3.0; CHN 3.0; THA 2.8; IDN 2.5; SAU 2.4; TUR 1.9; GBR 1.9; RUS 1.8; JPN 1.6; CHL 1.5; USA 1.4; ZAF 1.3; KOR 1.3; DEU 1.3; NLD 1.1; CAN 1.1; COL 1.1; SWE 1.0; CHE 0.9; AUS 0.9; NOR 0.8; FRA 0.7; PRT 0.6; MEX 0.6; POL 0.3; HUN 0.1; GRC 0.1; BEL 0.1; ARG -0.1; ESP -0.1; ITA -1.2; CZE -1.2; BRA -1.5`
- **Relative to World (order):**
  `SGP > ARE > SAU > GBR > USA > CHN > CHE > NLD > NOR > DEU > JPN > CAN > AUS > SWE > THA > KOR > IND > FRA > TUR > RUS > CHL > IDN > BEL > PRT > POL > GRC > ESP > HUN > MEX > ZAF > COL > ITA > CZE > ARG > BRA`

#### `Rule of Law` (`p. 176`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/rule_of_law` & `p. 4`):**
  `SGP 2.4; THA 1.9; IND 1.8; SAU 1.6; ARE 1.5; ZAF 1.5; CHN 1.4; JPN 1.2; GBR 1.1; IDN 1.1; KOR 0.9; NOR 0.8; CHL 0.7; TUR 0.7; AUS 0.6; SWE 0.5; USA 0.5; CAN 0.4; FRA 0.4; NLD 0.2; DEU 0.2; ESP 0.1; CHE 0.0; BEL -0.1; RUS -0.3; COL -0.4; MEX -0.5; BRA -0.6; PRT -0.6; ARG -0.7; POL -0.8; HUN -0.8; CZE -1.1; GRC -1.9; ITA -2.1`
- **Relative to World (order, use for `governance_rule_of_law` check):**
  `SGP > ARE > NOR > SAU > GBR > USA > AUS > JPN > CHE > SWE > KOR > CAN > NLD > FRA > DEU > CHN > BEL > THA > ESP > CHL > ZAF > TUR > IDN > PRT > IND > CZE > RUS > HUN > POL > MEX > BRA > ITA > COL > ARG > GRC`

#### `Savoring Life vs Achieving` (`pp. 177–178` & `p. 4`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/savoring_life_vs_achieving`; `ARE 4.5` is a clipped-bar placeholder for `> 4.00`):**
  `ARE 4.5; SGP 2.1; SAU 2.0; IND 0.9; CHN 0.7; USA 0.6; IDN 0.5; MEX 0.4; KOR 0.3; JPN -0.5; POL -0.6; AUS -0.7; RUS -0.8; SWE -0.8; CAN -0.9; TUR -1.0; DEU -1.2; HUN -1.2; NOR -1.3; THA -1.3; CHE -1.3; CZE -1.3; GBR -1.4; COL -1.4; ESP -1.5; NLD -1.5; ZAF -1.5; CHL -1.6; ARG -1.7; ITA -2.0; PRT -2.1; BRA -2.2; FRA -2.5; BEL -2.6; GRC -2.7`
- **Part 1 `p. 4` Exact Z-score Vector (23 sovereigns, none clipped):**
  `USA 0.6; CHN 0.7; DEU -1.2; JPN -0.5; KOR 0.3; IND 0.9; GBR -1.4; FRA -2.5; RUS -0.8; SGP 2.1; AUS -0.7; TUR -1.0; CAN -0.9; CHE -1.3; BRA -2.2; NLD -1.5; IDN 0.5; ITA -2.0; ESP -1.5; SAU 2.0; MEX 0.4; ZAF -1.5; ARG -1.7`
- **Relative to World (order):**
  `ARE > IND > SAU > SGP > IDN > CHN > MEX > KOR > USA > RUS > POL > THA > TUR > JPN > ZAF > COL > ARG > HUN > AUS > SWE > CAN > CHL > CZE > DEU > ESP > BRA > GBR > NOR > NLD > PRT > CHE > ITA > GRC > FRA > BEL`
- **Appendix Structure (`p. 177`):** `Observed Outcomes` (`50%` of pillar = `Average Hours Worked`), `Expressed Values` (`50%` = 7 equal WVS items).

#### `Innovation` (`p. 180`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/innovation` & `p. 4`; `KOR 6.0` and `CHE 4.5` exceed chart border):**
  `KOR 6.0; CHE 4.5; NLD 3.8; SWE 3.6; SGP 2.3; USA 2.1; CHN 2.0; DEU 1.5; IND 1.2; JPN 1.1; IDN 1.0; HUN 0.7; GBR 0.7; THA 0.6; TUR 0.0; FRA 0.0; CHL -0.1; BEL -0.1; COL -0.3; BRA -0.4; RUS -0.5; CZE -0.6; POL -0.8; NOR -0.9; AUS -1.0; PRT -1.1; CAN -1.4; ZAF -1.7; ARG -2.1; GRC -2.3; ARE -2.5; ITA -2.6; ESP -2.8; SAU -3.4; MEX -3.5`
- **Relative to World (order):**
  `KOR > CHE > SWE > NLD > USA > SGP > JPN > DEU > GBR > FRA > BEL > NOR > AUS > CAN > HUN > CZE > ARE > PRT > TUR > GRC > ITA > CHL > ESP > CHN > THA > BRA > POL > ARG > IDN > SAU > RUS > COL > IND > ZAF > MEX`

#### `Self-Sufficiency` (`p. 182`)
- **Similar Income (Z-score, use for `productivity_gauge/culture/self_sufficiency` & `p. 4`; `ARE 4.5` clipped `>4.00`):**
  `ARE 4.5; SGP 2.5; SAU 1.6; MEX 1.2; IDN 0.9; CHN 0.6; IND 0.4; USA 0.0; CHE -0.2; KOR -0.2; THA -0.2; RUS -0.7; CHL -1.0; CAN -1.1; JPN -1.1; AUS -1.2; ARG -1.2; COL -1.3; CZE -1.3; TUR -1.4; NLD -1.5; HUN -1.5; GBR -1.5; POL -1.6; NOR -1.9; ZAF -2.0; SWE -2.1; BRA -2.2; DEU -2.3; PRT -2.5; GRC -2.8; BEL -3.2; ESP -3.3; FRA -3.6; ITA -3.8`
- **Relative to World (order):**
  `ARE > SGP > IDN > SAU > MEX > IND > CHN > THA > KOR > USA > RUS > ARG > CHE > COL > CHL > TUR > JPN > HUN > CAN > CZE > ZAF > POL > AUS > GBR > NLD > BRA > NOR > PRT > SWE > DEU > GRC > ESP > BEL > FRA > ITA`

### 3.3 `Working Hard` (`p. 165`) & `Investing` (`p. 166`) Reference Vectors & Rules
- **`Working Hard` (`p. 165`):** `IND 2.2; IDN 1.2; MEX 0.4; CHN 0.2; ARE 0.1; ARG 0.1; SAU 0.0; COL -0.1; THA -0.3; RUS -0.3; TUR -0.6; CHL -0.7; ZAF -0.7; POL -0.7; BRA -0.8; SGP -0.9; HUN -1.1; CZE -1.1; JPN -1.3; KOR -1.3; GBR -1.5; GRC -1.5; SWE -1.6; PRT -1.6; AUS -1.6; USA -1.6; CAN -1.6; BEL -1.9; FRA -1.9; ESP -1.9; ITA -2.0; NOR -2.0; CHE -2.0; NLD -2.0; DEU -2.2`
  - Key text (`p. 165`): *"We expect a country with a hardworking society **that is low-cost** to be more competitive and grow faster than a country with a population that prefers leisure **and is expensive**."*
- **`Investing` (`p. 166`):** `IND 3.6; IDN 2.6; CHN 1.6; ZAF 1.4; THA 1.3; BRA 1.0; TUR 0.9; COL 0.8; RUS 0.5; SAU 0.3; HUN 0.2; POL 0.2; CZE 0.1; CHL 0.1; JPN 0.0; MEX 0.0; PRT 0.0; ARG 0.0; KOR -0.1; ARE -0.1; SGP -0.2; GRC -0.2; ESP -0.4; ITA -0.5; AUS -0.5; FRA -0.5; SWE -0.5; USA -0.6; NLD -0.6; DEU -0.7; BEL -0.7; CHE -0.8; CAN -0.9; GBR -0.9; NOR -1.2`
  - Key text (`p. 166`): *"Investing is measured by looking at 1) the rate of total non-residential fixed investment in a given economy and 2) the **household savings rate**."* Also: *"investments that yield the most productivity gains occur in emerging countries... the investments are not just inexpensive."*
  - Appendix component correlations (`p. 158`): `Investment Pct (+48%)`, `Savings Rate (+44%)`, `Income Volatility (+14%)`, `Inflation Volatility (-21%)`, `Productivity of Capital Investments (+21%)`, `Growth in Capital Stock (+35%)`.

### 3.4 Report Rules for `Indebtedness`, `Economic Output`, `Happiness`, `Financial Center`, `Military`, `Resource Alloc. Eff.`, `Internal Conflict`
- **`Indebtedness` (`pp. 133, 140, 143`):**
  - `Growth Per Worker = 65% Productivity + 35% Indebtedness`; within `Indebtedness`: **`50%` `Debt Levels and Flow` + `50%` `Monetary Policy`** (`p. 143` & footnote).
  - Sign rule (`p. 140`): *"countries that have ... **easier monetary policies** to grow faster over the next 10 years than countries with ... **tighter monetary policies**."*
  - Currency debt rule (`p. 133`): *"d) the amount of debt in its own currency or foreign currency... We constructed this index to not include the reserve currency status of the currency so that we could separately see the debt burden from the ability to fund it because it has a reserve currency."*
- **`Economic Output` (`p. 132`):** *"We measure output primarily through GDP levels **as a share of world** (adjusted for price differences across countries). We allocate some weight to GDP per capita rather than total GDP to capture quality."*
- **`Happiness Index` (`p. 136`):** `Share Reported Happy (22.5%)`, `Share Reported Daily Enjoyment (22.5%)`, `Reported Life Satisfaction 1-10 (22.5%)`, `Good Social Support Network (22.5%)`, `Suicide Rate per 100k (10.0%)`.
- **`Financial Center` (`p. 132`):** *"absolute measures of transaction shares and market capitalizations, as well as more qualitative external indices of financial center cities."*
- **`Military` (`p. 132`):** *"absolute share of military spending and strength measured by number of personnel, nuclear weapons, and external indices of military capabilities."*
- **`Resource Allocation Efficiency` (`p. 133`):** *"chronically high unemployment (i.e. not finding efficient ways to employ its people), if debt growth generates commensurate income growth over time, and external indices and surveys about the rigidity of the labor market and ease of getting loans."*
- **`Internal Conflict` (`p. 133`):** *"actual conflict events (e.g. protests), political conflict (e.g. partisanship), and general discontent (based on surveys)."*

---

## 4. Detailed Remediation Specifications

Execute in **3 sequential phases** so each phase can be benchmarked cleanly without confounding effects.

### Phase 1: Zero-Ingestion Benchmark, Sign, Weight & Scaling Fixes

#### Spec 1A — Fix Benchmark Registry & Sensitivity Targets (`Cell 7b`)
- **Problem:** `p172_corruption`, `p174_bureaucracy`, `p176_rule_of_law`, `p180_innovation`, and `p182_self_suff` in `APPENDIX_REFERENCE` use `Score Relative to the World`, creating false contradictions against `p. 4` (`Similar Income`). `p.135 CmpT` tests `strength_determinants/competitiveness` (`WYPvG`) instead of the 3-pillar header. Global `mae_z` (`2.2–2.6`) reflects `230`-country vs. `24`-power centering.
- **Change:**
  1. Replace `p172_corruption`, `p174_bureaucracy`, `p176_rule_of_law`, `p180_innovation`, and `p182_self_suff` with explicit `*_sim_inc` (using the exact 35-country `Similar Income` vectors from Section 3.2, evaluated with `is_z_ref=False` since the 12 non-Part-1 magnitudes are visual estimates) and `*_world` (using the `Relative to World` rank orders).
  2. Compare `productivity_gauge/culture/*` strictly against `*_sim_inc`, and add an optional comparison of `governance_rule_of_law` against `p176_rule_of_law_world` / `p172_corruption_world`.
  3. Update `p.135 Competitiveness Total (CmpT)` in V-2 to test the `Comp + Culture + Invest` 3-pillar composite (matching V-3's `0.728`, eliminating the misleading `0.072` duplicate), and add a diagnostic row comparing `p.6 Per Capita Competitiveness (%)` against `productivity_gauge` alongside `competitiveness`.
  4. In `_eval_row`, optionally report a sample-standardized `mae_z_24` (`z` re-standardized within `common`) alongside global `mae_z` so Z-shape accuracy (`pearson_z`) is not obscured by the global-vs-24-power mean offset.

#### Spec 1B — Fix `Indebtedness`: Monetary Policy Sign, `50/50` Weights & `QEDS` Currency Bias (`Cells 5a`, `5b`, `7b`)
- **Problem:** `monetary_policy` rewards tight policy (`direction=+1` on `DERIVED.REAL_POLICY_RATE`) and double-counts `-CPI`; weights are `75/25` instead of `50/50`; and `QEDS` gross external debt penalizes reserve/financial-center issuers for domestic-currency external debt.
- **Change:**
  1. In `RAY_DALIO_GAUGE_TREES["indebtedness_gauge"]` (`5b`): change child weights to **`debt_levels_and_flow: 0.50`**, **`monetary_policy: 0.50`**, and update `APPENDIX_WEIGHTS["indebtedness_gauge"]` (`7b`) to match (`0.50 / 0.50`).
  2. Fix `_monetary_comps` (`5b`) so tighter monetary policy is penalized (`p. 140`):
     - Run a `2023` ablation comparing: (a) `inflation (-1)` + `real_policy_rate (-1)` (note: `-CPI` and `-(Rate - CPI)` offset on `CPI`) vs. (b) `inflation (-1)` + `nominal_policy_rate (-1)` (`BIS.CBPOL.POLICY_RATE_END`, which passes S-2 and avoids offsetting/double-counting `-CPI`; note that `IMF.MFS_IR_POLICY_RATE` currently fails S-2 at `46.69%`, and if `FR.INR.LEND` from `WDI_CODES` is used as a fallback it must be added to `CORE_AND_PROBE_CANDIDATES` in `5a`). Adopt the higher-validity, cleaner specification (and update `APPENDIX_WEIGHTS["indebtedness_gauge/monetary_policy"]` in `7b` if component names change).
  3. Fix `foreign_ccy_debt` in `_debt_comps` (`5b`):
     - Inspect the `df_bis_fin` (`bis_fin`) ingestion cell to check whether per-issuer foreign-currency vs. domestic-currency debt stocks are available (note: `BIS.INTL_DEBT_CCY_SHARE` is a currency's share of *global* issuance, not a country's own debt currency split).
     - If per-country foreign-currency debt cannot be constructed cleanly from BIS, **remove `foreign_ccy_debt` cleanly by removing `DERIVED.QEDS_EXT_DEBT_PCT_GDP` from BOTH `alts` and the `if any(_s2_pass(...))` guard in `5b`** (because leaving `foreign_ccy_debt` with only S-2-failed `DT.DOD.DECT.GN.ZS` / `DT.TDS.DECT.EX.ZS` will trigger `state == "dropped"` and fail `V-1` QA!).

#### Spec 1C — Fix `Economic Output` `log1p` Compression (`Cell 6a`)
- **Problem:** In `6a` (Step 3), `rmode == "none"` applies `np.log1p(raw_row)` whenever `min >= 0` and `skew > 2.0`. This compresses `IMF.PPPGDP` / `NY.GDP.MKTP.PP.KD` while leaving `IMF.PPPPC` unlogged, allowing tiny high-GDP-per-capita states to outrank large emerging powers.
- **Change:**
  - Exempt `IMF.PPPGDP` and `NY.GDP.MKTP.PP.KD` from `log1p` compression in **Step 3 only** (keep `log1p` in Step 2b KNN standardization so `USA`/`CHN` do not distort KNN distances).
  - Test linear world-share (`raw_row / raw_row.sum()`) vs. gentler concave power (`raw_row ** 0.5` or `raw_row ** 0.35`), and use `winsor_pct=None` (or `(0.0, 99.5)`) on `IMF.PPPGDP` / `NY.GDP.MKTP.PP.KD` so `99.0` percentile clipping across 230 countries does not flatten `CHN`, `USA`, and `IND` to the same ceiling before `z_clip = 4.5` (noting that even with `winsor_pct=None`, linear world-share reaches `~10 SD` for `USA`/`CHN` and can pin `USA`, `CHN`, and `IND` at `z_clip = 4.5`, whereas `raw_row ** 0.5` preserves `USA/CHN > IND > JPN/DEU` spacing).
  - **Constraint:** Do **not** alter `log1p` behavior for `InnT`, `TrdT`, `EduT`, or `FinT`.

#### Spec 1D — Re-weight `Military` & Add `BIS / GDP` Financial Intensity (`Cells 3b`, `5a`, `5b`)
- **Problem:** With `MS.MIL.TOTL.P1` discontinued (`2020`), `nuclear_stockpile` jumped to `37.5%` of `military` (`MilT = 0.674`). Meanwhile `financial_center` only has 2 equity intensity ratios (`FinQ = 0.478`).
- **Change:**
  1. **Military (`5b`):** While `MS.MIL.TOTL.P1` is inactive, adjust `military` weights from `0.375 / 0.375 / 0.25` to **`0.60` `mil_spend_usd` / `0.15` `nuclear_stockpile` / `0.25` `mil_spend_pc`**. **Important implementation guardrail:** `kinded(0.75, _mil_comps)` in `5b` currently overwrites all `kind="size"` weights equally (`size_share / len(sz)`), so passing `_mil_comps` through `kinded()` would silently revert `0.60 / 0.15` back to `0.375 / 0.375`! Assign `0.60 / 0.15 / 0.25` explicitly (or add explicit weight support to `kinded()`), **preserving `"size_share": 0.75`, `kind="size"` / `kind="intensity"`, and `"quality_weight": 1.0` on `mil_spend_pc`**, and confirm `nominal_weight` reads `0.60 / 0.15 / 0.25` in `df_tree_spec` (`7a`). (Never drop `"size_share"` or `6b` `quality_only_scores` and `df_empire_quality` will skip `military`, and `7a` `_qw_bad` requires `quality_weight` sum `== 1.0`.)
  2. **Financial Center (`3b` + `5a` + `5b`):** In `build_derived()` (`3b`), verify unit alignment of `BIS.LBS.CROSSBORDER_CLAIMS`, `BIS.DEBT_SEC.OUTSTANDING`, and `BIS.FX_TURNOVER_VALUE` against `gdp_usd` (which is in single USD, `IMF.NGDPD` / `NY.GDP.MKTP.CD`), apply exact scale multipliers if BIS series are in millions/billions, and emit:
     - `DERIVED.BIS_CLAIMS_PCT_GDP`
     - `DERIVED.BIS_DEBT_SEC_PCT_GDP`
     - `DERIVED.BIS_FX_TURNOVER_PCT_GDP`
     Add all 3 codes to `CORE_AND_PROBE_CANDIDATES` (`5a`), and add them to `financial_center` (`5b`) with `kind="intensity"` alongside the 5 `size` components (`size_share = 0.50`, giving 5 `size` + 5 `intensity` components). Confirm all 3 pass S-2 (`weighted_cov_%`).

---

### Phase 2: Residualization, `WB-BREADY`, and Cost-Adjustment Refinements

#### Spec 2A — Unblock `WB-BREADY` & Refine `Culture` Income Adjustment (`Cells 5a`, `5b`, `6a`, `7b`)
- **Problem:** `WB-BREADY` (`IC.BRE.*`, `100` countries, `2025`, `52.73%` coverage) is blocked by S-2 (`67.76%` fence), forcing `Bureaucracy` and `Rule of Law` onto WGI (`r = 0.35–0.50` vs. B-READY). Because `IC.BRE.*` launched in `2024/2025`, it has no observations in `2023` (`HIST_ASOF_YEAR`), meaning `2023` `Culture` alignment depends on nonlinear/anchored residualization + restoring `Savoring`, while `2024–2026` live scores benefit from `IC.BRE.*`.
- **Change:**
  1. **S-2 Whitelist for `WB-BREADY` (`5a`):** Whitelist `BREADY_CANDIDATES` in `_S2_PASS_SET` so `IC.BRE.*` goes live in `2024..2026` (while S-3 cleanly falls back to `RQ.EST` / `GE.EST` / `RL.EST` in `2000..2023`), and audit `DALIO_35` native coverage and `imputed_share` in `2026` (checking whether major powers absent from the 100-economy B-READY sample get KNN-imputed).
  2. **Nonlinear / `TARGET_SET`-Anchored Residualization (`6a`):** In `prepare_income_adjusted(..., mode="ols")`, test fitting the income curve across **`TARGET_SET`** (109 major/investable economies, applying the fitted coefficients to all 250 countries) and/or adding a **quadratic `ln(NGDPDPC)^2` / piecewise spline term** for `culture/*` perception indices (`Corruption`, `Bureaucracy`, `Rule of Law`), which are flat across ~150 low-income countries and steep from middle-to-high incomes.
  3. **Restore `Savoring Life vs. Achieving` (`5b`, `7b`):** Add `savoring_life_vs_achieving` as a 6th equal pillar (`weight = 1/6` across all 6 children) under `productivity_gauge/culture` using `HOURS_WORKED_WEEKLY()` (which already accounts for `50%` of Dalio’s `Savoring` pillar on `p. 177`). Update `APPENDIX_WEIGHTS["productivity_gauge/culture"]` in `7b` to `1/6` per pillar, and add `p4_savoring` (exact 23-sovereign vector from Section 3.2) and `p178_savoring_sim_inc` validation rows for `Savoring`.

#### Spec 2B — Diagnose & Align `Working Hard` and `Investing` (`Cells 5b`, `6a`, `7b`)
- **Problem:** `Working Hard` (`0.649`) and `Investing` (`0.335`) strip out the EM cost-arbitrage signal via full OLS on `ln(NGDPDPC)` (whereas `pp. 165–166` explicitly include low-cost EM arbitrage); `Investing` also uses `NY.GNS.ICTR.ZS` (Gross Savings) instead of Household Savings (`OECD.HH_SAVINGS_RATE`, `r = 0.365`) and applies negative volatility penalties that favor DMs over EMs.
- **Change:**
  1. Run a component-level diagnostic correlating each sub-series of `working_hard` (`2` components) and `investing` (`6` components)—both **unadjusted** (`rmode="none"`) and **OLS-adjusted** (`rmode="ols"`)—against Section 3.3 vectors (`p. 165` and `p. 166`).
  2. Test replacing `rmode="ols"` with `rmode="none"` or a cost-adjusted blend (`-ln(NGDPDPC)` / cost-ratio) on `working_hard` and `investing` (`6a`). Check `NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE` (noting the coverage tradeoff: `OECD.HH_SAVINGS_RATE` only covers `~32` OECD countries, so promoting it to `alt_1` in S-3 would force KNN imputation across non-OECD `DALIO_35` powers like `CHN`, `IND`, `IDN`, `SAU`, `SGP`, `ARE`—only promote or blend if `DALIO_35` `imputed_share` remains bounded) and inspect whether `GDP_GROWTH_VOL10` / `INFLATION_VOL10` invert EM vs. DM rankings.
  3. **Regression Guardrail:** Adopt changes to `working_hard` / `investing` **only if** `what_you_pay_vs_what_you_get` remains `>= 0.85` on both `p. 4` and `p. 159`.

---

### Phase 3: Targeted Source & Ingestion Additions (4 High-ROI Items Only)

For every new indicator code below: add ingestion in `2*`, add the code to `CORE_AND_PROBE_CANDIDATES` (`5a`) and `RAY_DALIO_GAUGE_TREES` (`5b`), and refresh only the touched bronze caches (`REFRESH = {...}` temporarily, then reset to `set()`).

1. **`Happiness` (`2*`, `5a`, `5b`) — Restore Multi-Component Coverage:**
   - **Suicide Rate:** Ingest `SDGSUICIDE` / `MH_12` (crude suicide mortality per 100k) in `fetch_who` (`df_who`, already in `all_raw_frames`) as `WHO.SUICIDE_RATE`, and place it ahead of discontinued `SH.STA.SUIC.P5` in `happiness_index`.
   - **WHR Positive Affect & Social Support:** Inspect the `df_whr` ingestion cell to fix why `WHR.POSITIVE_AFFECT` and `WHR.SOCIAL_SUPPORT` yielded zero passing rows, parsing WHR Table 2.1 (`Positive affect`, `Social support`) with weights aligned to `p. 136` (`life_satisfaction: 0.225+`, `daily_enjoyment: 0.225`, `social_support: 0.225`, `suicide_rate: 0.10`, renormalized).
2. **`Resource Allocation Efficiency` (`2*`, `5a`, `5b`) — Reduce OECD-Only Imputation:**
   - Probe `df_ilostat` (already ingested) for global long-term unemployment share or labor-underutilization (`LU2`/`LU3`) / youth unemployment (`SL.UEM.1524.ZS` in WDI) so non-OECD major powers (`SGP`, `CHN`, `IND`, `IDN`, `SAU`, `RUS`, `BRA`) do not have `50%` of this gauge KNN-imputed. (Also add `resource_allocation_efficiency` to `_prov_nodes` in `7b` to track `DALIO_35` `wp_mean` and `imp_p90`.)
3. **`Internal Conflict` (`2b`, `5a`, `5b`) — Add WGI Political Stability (`PV.EST`):**
   - Add `PV.EST` (Political Stability and Absence of Violence/Terrorism) to the existing WGI ingestion cell and include it in `internal_conflict` while capping/down-weighting sparse `ILO.STRIKES_*` from `40%` combined to `15–20%` combined.
4. **`Military` (`2*`, `5a`, `5b`) — Restore Active Military Personnel:**
   - Probe an active public source (e.g., OWID / SIPRI / CIA World Factbook) for `armed_forces_personnel` to restore `mil_personnel` (`size`) and `mil_personnel_pc` (`intensity`), replacing discontinued WDI `MS.MIL.TOTL.P1` (`2020`), while keeping `nuclear_stockpile` weight bounded (e.g., `<= 0.15` rather than `kinded()`'s equal `1/3` of `size_share`).

---

## 5. Verification & Acceptance Criteria

Every phase must pass all existing `V-1` checks with **`0` QA failures** plus the following benchmark targets (evaluated at **`HIST_ASOF_YEAR = 2023`**):

| Check / Gauge | Baseline (`2023`) | Target After Remediation (`2023`) | Notes |
| :--- | :---: | :---: | :--- |
| **All `V-1` Invariants** | `0` failures | `0` failures | Zero-NaN parquets, `spearmanr == 1.0`, `UNIVERSE=250`, `EUR/BGR=2026`, provenance `[0,1]`. |
| **`p.135 CmpT` (3-pillar composite)** | `0.072` (wrong target) | **`>= 0.72`** | Matches V-3 header `Competitiveness Culture Investment Total`. |
| **`p.135 EcoT` & `p.4 Economic Output`** | `0.535` / `0.516` | **`>= 0.85`** | Keep `EcoQ >= 0.98`, `InnT >= 0.95`, `TrdT >= 0.95`, `FinT >= 0.80`. |
| **`p.135 FinQ`** | `0.478` | **`>= 0.75`** | Via `BIS/GDP` intensity components (`3b`/`5a`/`5b`). |
| **`p.135 MilT` & `p.4 Military`** | `0.674` / `0.671` | **`>= 0.80`** | Via spend-led weighting (Ph. 1) + active personnel (Ph. 3). |
| **`p.4 Indebtedness` & `p.151 Debt Impact`** | `0.576` / `0.539` | **`>= 0.70`** | Keep `p.4 Debt Burden >= 0.72`; fix monetary sign per `p. 140`. |
| **`p.170 Culture` & `p.4 Culture` / sub-pillars (`Sim. Income`)** | `0.491` / `0.155–0.464` | **`>= 0.65–0.75`** | Preserve `Innovation >= 0.80`, `Self-Sufficiency >= 0.84`; restore `Savoring` (`>= 0.70`); test `Sim. Income` strictly. |
| **`p.4 Investing` & `p.4 Working Hard`** | `0.335` / `0.649` | **`>= 0.70`** | Keep `WYPvG >= 0.85` on `p. 4` & `p. 159`. |
| **`p.2/p.4 Happiness`** | `0.645` / `0.642` | **`>= 0.72`** | Multi-component (`WHR` affect/support + WHO suicide). |
| **`p.4 Resource Alloc. Eff.` & `Internal Conflict`** | `0.475` / `0.368` | **`>= 0.65`** / improved (`n=9`) | Reduce `DALIO_35` `imp_p90 <= 0.15` (note `n=9` volatility on `Internal Conflict`). |
| **Downstream Rollups (`Prod`, `GPW`, `FG`)** | `0.712` / `0.636` / `0.736` | **`>= 0.80` / `>= 0.75` / `>= 0.80`** | Emerges once `Culture`, `Investing`, and `Indebtedness` are fixed. |

*(Diagnostic constraint: Do **not** optimize hyperparameters on `TARGET_END_YEAR = 2026` against 2024 report values; check `2026` solely for stability, provenance coverage, and absence of S-3/S-2 regressions.)*

---

## 6. Execution Checklist for Implementing Agent

1. **Step 1 (Phase 1A):** Update `APPENDIX_REFERENCE` in `7b` using Section 3.1–3.2 (`Similar Income` vs. `World` split on `p172`, `p174`, `p176`, `p180`, and `p182`; `p.135 CmpT` 3-pillar fix; `p.6` diagnostic; optional `mae_z_24`). Run `7b` to establish the clean baseline before changing model math.
2. **Step 2 (Phase 1B–1D):** Apply `Indebtedness` (`50/50`, monetary sign ablation, `QEDS` removal/BIS check including the `5b` guard), `IMF.PPPGDP` Step 3 exemption (`6a`), `Military` weights bypassing `kinded()` equal-split while keeping `size_share=0.75` and `quality_weight=1.0` (`5b`), and `BIS/GDP` intensity series (`3b`, `5a`, `5b`, verifying unit parity). Re-run `3b`–`7b` and record `V-2` deltas.
3. **Step 3 (Phase 2A–2B):** Run component-level ablations on `Culture` (`IC.BRE.*` S-2 whitelist + nonlinear/`TARGET_SET` OLS + `Savoring` restoration + `APPENDIX_WEIGHTS` & `p4_savoring` update) and `Working Hard` / `Investing` (`NY.GNS.ICTR.ZS` vs. `OECD.HH_SAVINGS_RATE` coverage check + cost-adjustment test, enforcing `WYPvG >= 0.85`). Adopt only changes grounded in Section 3.
4. **Step 4 (Phase 3):** Add WHO suicide, WHR `Positive affect`/`Social support`, WGI `PV.EST`, ILOSTAT global unemployment/youth unemployment, and active military personnel; register every new code in `CORE_AND_PROBE_CANDIDATES` (`5a`) and `5b` with valid `basis`/`page`/`cites`. Refresh only modified bronze caches (`REFRESH = {...}`, then reset to `set()`).
5. **Step 5 (Final Sign-Off):** Re-run full pipeline `0`–`7b` end-to-end, verify `QA_FAILURES == []`, inspect `df_health`, `df_tree_spec`, `df_val`, and `PROVENANCE SUMMARY` (including `resource_allocation_efficiency`), and confirm `DALIO_35` `wp_mean >= 0.90` across all headline gauges.