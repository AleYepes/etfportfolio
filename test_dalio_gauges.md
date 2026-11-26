

``` python
# 0. Setup, Constants & Shared Helpers
import io, os, re, time, gzip, zipfile, json, math, warnings
from pathlib import Path
from collections import defaultdict, namedtuple
import numpy as np
import pandas as pd
import requests
import country_converter as coco
from scipy.stats import spearmanr

warnings.filterwarnings("ignore", category=FutureWarning)

# --- Constants Block (FRD D7, D8, D14, D22-D23, §3) ---
YEAR_FLOOR = 1950                                      # earliest year any source covers (PWT starts 1950)
STALE_BEFORE = 2023                                    # flag series lacking rankable actuals at or after 2023
MIN_CROSS_SECTION = 30                                 # minimum reporting countries in a year for valid ranking
PROJ_FROM = 2026                                       # forward-looking projection boundary
ASOF_YEAR = 2023                                       # year the Appendix comparisons (Empire Score etc.) are read at
REFRESH = {"wb_wdi", "wb_other", "owid", "whr"}        # clear to set() once F-2 repairs have re-cached cleanly
UA = {"User-Agent": "Mozilla/5.0"}
STD_COLS = ["country_code", "indicator_code", "year", "value", "source", "is_projection"]

# --- EIA API Key (FRD Working Principle 5) ---
EIA_API_KEY = os.environ.get("EIA_API_KEY")
EIA_API_KEY = "kJpbTkcdzNctTcTMKHJF9bWdkwbwmqHWJFfRnKGL" # Don't worry about this
if not EIA_API_KEY and Path(".env").exists():
    for line in Path(".env").read_text().splitlines():
        if line.startswith("EIA_API_KEY="):
            EIA_API_KEY = line.split("=", 1)[1].strip().strip('"')
if not EIA_API_KEY:
    print("WARNING: EIA_API_KEY is not set in the environment or .env. EIA fetch will fail without a valid key.")
    print("ACTION: Set EIA_API_KEY in environment and rotate any previously exposed key.")

# --- Directories (FRD D5) ---
RAW_DIR = Path("data/dalitest/raw")
OUT_DIR = Path("data/dalitest/out")
RAW_DIR.mkdir(parents=True, exist_ok=True)
OUT_DIR.mkdir(parents=True, exist_ok=True)

# --- Headline Entity Sets ---
# DALIO_24 holds 23 ISO3 sovereign codes (Eurozone aggregate EUR excluded per D1/A.4).
DALIO_24 = [
    "USA", "CHN", "DEU", "JPN", "KOR", "IND", "GBR", "FRA", "RUS", "SGP",
    "AUS", "TUR", "CAN", "CHE", "BRA", "NLD", "IDN", "ITA", "ESP", "SAU",
    "MEX", "ZAF", "ARG"
]
DALIO_35 = DALIO_24 + [
    "ARE", "POL", "COL", "THA", "CHL", "SWE", "HUN", "CZE", "PRT", "BEL",
    "NOR", "GRC"
]

# --- Shared Helpers & Logging ---
FETCH_LOG = []
PROBE_NOTES = {}   # indicator_code -> {"url": str, "status": str, "reason": str, "detail": str}

def record_probe(code, url, status, reason, detail=""):
    PROBE_NOTES[code] = {"url": url, "status": str(status), "reason": reason, "detail": detail}

def log_fetch(source, rows, n_countries, n_series, expected_series=None):
    entry = {
        "source": source,
        "rows": rows,
        "n_countries": n_countries,
        "n_series": n_series,
        "expected_series": expected_series,
    }
    FETCH_LOG.append(entry)
    exp_str = f" / {expected_series} expected" if expected_series is not None else ""
    status = f"  [{source:<14}] {rows:>7} rows | {n_countries:>3} countries | {n_series:>3} series{exp_str}"
    if rows == 0:
        print(f"WARNING: {status} -> 0 ROWS RECEIVED!")
    elif expected_series is not None and n_series < expected_series:
        print(f"WARNING: {status} -> FEWER SERIES THAN EXPECTED!")
    else:
        print(status)

def cached(source, fetch_fn, refresh=False):
    """Snapshot caching contract (FRD §3): parquet in data/dalitest/raw/<source>/data.parquet."""
    src_dir = RAW_DIR / source
    src_dir.mkdir(parents=True, exist_ok=True)
    pfile = src_dir / "data.parquet"
    if not refresh and pfile.exists():
        try:
            df = pd.read_parquet(pfile)
            log_fetch(source + " (cached)", len(df), df["country_code"].nunique(), df["indicator_code"].nunique())
            return df
        except Exception as e:
            print(f"WARNING: Cache read failed for {source} ({e}). Refetching...")

    try:
        df = fetch_fn()
        if df is not None and not df.empty:
            df.to_parquet(pfile, index=False)
            log_fetch(source, len(df), df["country_code"].nunique(), df["indicator_code"].nunique())
            return df
        else:
            print(f"WARNING: fetch for {source} returned empty dataframe.")
            if pfile.exists():
                print(f"Keeping existing snapshot for {source}.")
                snap = pd.read_parquet(pfile)
                log_fetch(source + " (snap)", len(snap), snap["country_code"].nunique(), snap["indicator_code"].nunique())
                return snap
            log_fetch(source, 0, 0, 0)
            return pd.DataFrame(columns=STD_COLS)
    except Exception as e:
        print(f"WARNING: fetch failed for {source}: {e}")
        if pfile.exists():
            print(f"Keeping existing snapshot for {source}.")
            snap = pd.read_parquet(pfile)
            log_fetch(source + " (snap)", len(snap), snap["country_code"].nunique(), snap["indicator_code"].nunique())
            return snap
        log_fetch(source, 0, 0, 0)
        return pd.DataFrame(columns=STD_COLS)

def http_get(url, params=None, headers=None, timeout=30, tries=3, backoff=1.5):
    """GET with retry on timeouts, 429, 5xx. Never raises (FRD D4); returns None on network failure."""
    h = {**UA, **(headers or {})}
    last = None
    for k in range(tries):
        try:
            r = requests.get(url, params=params, headers=h, timeout=timeout)
            if r.status_code in (429, 500, 502, 503, 504):
                last = f"HTTP {r.status_code}"
                time.sleep(backoff ** (k + 1))
                continue
            return r
        except requests.exceptions.ConnectionError as e:
            print(f"WARNING: Connection failed to {url}: {e}")
            return None
        except requests.RequestException as e:
            last = e
            time.sleep(backoff ** (k + 1))
    print(f"WARNING: GET {url} failed after {tries} tries: {last}")
    return None

# def to_iso3(values, src=None):
#     """Map country names or codes to ISO3 via country_converter. Unknown -> None."""
#     vals = pd.Series(list(values), dtype="object")
#     uniq = [v for v in vals.dropna().unique()]
#     mp = {}
#     if uniq:
#         kw = {"src": src} if src else {}
#         out = coco.convert(names=uniq, to="ISO3", not_found=None, **kw)
#         out = [out] if isinstance(out, str) else out
#         mp = dict(zip(uniq, out))
#     return vals.map(mp)

def to_iso3(values, src=None):
    idx = values.index if isinstance(values, pd.Series) else None
    vals = pd.Series(list(values), index=idx, dtype="object")
    uniq = [v for v in vals.dropna().unique()]
    mp = {}
    if uniq:
        kw = {"src": src} if src else {}
        out = coco.convert(names=uniq, to="ISO3", not_found=None, **kw)
        if not isinstance(out, (list, tuple)):
            out = [out]
        mp = dict(zip(uniq, out))
    return vals.map(mp)

def tidy(df, source=None):
    """Force master schema (FRD §3): country_code, indicator_code, year, value, source, is_projection."""
    if df is None or len(df) == 0:
        return pd.DataFrame(columns=STD_COLS)
    out = df.copy()
    if source is not None:
        out["source"] = source
    if "is_projection" not in out.columns:
        out["is_projection"] = False
    out["is_projection"] = out["is_projection"].fillna(False).astype(bool)
    out["year"] = pd.to_numeric(out["year"], errors="coerce")
    out["value"] = pd.to_numeric(out["value"], errors="coerce")
    out = out.dropna(subset=["country_code", "indicator_code", "year", "value"])
    out["year"] = out["year"].astype(int)
    if "UNIVERSE" in globals():
        out = out[out["country_code"].isin(UNIVERSE)]
    return out[STD_COLS].reset_index(drop=True)
```

``` python
# 1. Global Sovereign Universe & Target Observation Weights
import duckdb

cc = coco.CountryConverter()
raw_iso3 = cc.data["ISO3"].dropna().unique()
UNIVERSE = sorted([
    str(c).strip().upper() for c in raw_iso3
    if isinstance(c, str) and len(c.strip()) == 3 and c.strip().lower() not in ("not_found", "not found")
])

print(f"UNIVERSE initialized: {len(UNIVERSE)} sovereign ISO3 economies.")

# --- Load Database Observations (read-only) & Build OBS_WEIGHTS ---
DB_PATH = Path("data/etf.duckdb")
target_countries = []
OBS_WEIGHTS = pd.Series(0.0, index=UNIVERSE, dtype=float)

if DB_PATH.exists():
    try:
        con = duckdb.connect(str(DB_PATH), read_only=True)
        df_obs = con.execute("SELECT * FROM silver.observations WHERE family = 'country'").df()
        con.close()

        target_codes = df_obs[["metric", "code"]].drop_duplicates().copy()
        target_codes["iso3"] = coco.convert(names=target_codes["code"].tolist(), to="ISO3", not_found=None)

        iso2_to_iso3 = target_codes.dropna(subset=["iso3"]).set_index("code")["iso3"].to_dict()
        df_obs["iso3"] = df_obs["code"].map(iso2_to_iso3)
        valid_obs = df_obs[df_obs["iso3"].isin(UNIVERSE)]

        counts = valid_obs["iso3"].value_counts()
        total_obs = counts.sum()

        if total_obs > 0:
            for c, cnt in counts.items():
                OBS_WEIGHTS[c] = cnt / total_obs

        target_countries = sorted(counts.index.tolist())
        print(f"Loaded {len(target_countries)} target countries from silver.observations ({total_obs:,} valid records).")
    except Exception as e:
        print(f"WARNING: Failed to read silver.observations from {DB_PATH}: {e}")
else:
    print(f"WARNING: DuckDB database not found at {DB_PATH}.")

if OBS_WEIGHTS.sum() == 0:
    print("WARNING: Falling back to equal weights across DALIO_35.")
    target_countries = [c for c in DALIO_35 if c in UNIVERSE]
    for c in target_countries:
        OBS_WEIGHTS[c] = 1.0 / len(target_countries)

TARGET_SET = set(target_countries)
```

    UNIVERSE initialized: 250 sovereign ISO3 economies.

    nan not found in ISO3

    Loaded 109 target countries from silver.observations (283,037 valid records).

``` python
# 2a. World Bank WDI (db 2) with F-2.1 Paged REST Fallback
import wbgapi as wb

WDI_CODES = [
    # Health & Well-being
    "SP.DYN.LE00.IN", "SH.DYN.MORT", "EN.ATM.PM25.MC.M3", "SH.H2O.SMDW.ZS", "SH.H2O.BASW.ZS",
    "SH.STA.SMSS.ZS", "SH.STA.BASS.ZS", "SN.ITK.DEFC.ZS", "SN.ITK.MSFI.ZS", "VC.IHR.PSRC.P5",
    "SH.STA.SUIC.P5",
    # Population & Workforce
    "SP.POP.TOTL", "SP.POP.1564.TO", "SP.POP.DPND", "SL.TLF.CACT.MA.ZS",
    # Economic Output & Structure
    "NY.GDP.MKTP.PP.KD", "NY.GDP.MKTP.CD", "NY.GDP.PCAP.PP.KD", "NY.GDP.PCAP.CD", "NY.GDP.MKTP.KD.ZG",
    "SL.GDP.PCAP.EM.KD",
    # Trade
    "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "TX.VAL.MRCH.CD.WT", "TM.VAL.MRCH.CD.WT",
    # Innovation & R&D
    "IP.PAT.RESD", "IP.TMK.RSCT", "BM.GSR.ROYL.CD", "BX.GSR.ROYL.CD", "GB.XPD.RSDV.GD.ZS",
    "SP.POP.SCIE.RD.P6", "IC.BUS.NREG", "IC.BUS.NDNS.ZS", "IT.NET.USER.ZS",
    # Military
    "MS.MIL.XPND.CD", "MS.MIL.TOTL.P1",
    # Financial Markets & Monetary
    "CM.MKT.LCAP.CD", "CM.MKT.LCAP.GD.ZS", "CM.MKT.TRAD.CD", "CM.MKT.TRNR", "FS.AST.PRVT.GD.ZS",
    "FM.LBL.BMNY.ZG", "FR.INR.RINR", "FR.INR.LEND", "FP.CPI.TOTL.ZG",
    # Education
    "SE.TER.ENRR", "SE.SEC.ENRL", "SE.PRM.ENRL", "SE.XPD.TOTL.GD.ZS", "SE.TER.CUAT.BA.ZS",
    "SE.SEC.CUAT.UP.ZS",
    # Infrastructure & Investment
    "NE.GDI.FTOT.CD", "NE.GDI.FTOT.ZS", "NE.GDI.TOTL.CD", "NE.GDI.TOTL.ZS", "NY.GNS.ICTR.ZS",
    "NY.GDS.TOTL.ZS", "IS.AIR.PSGR", "IS.AIR.GOOD.MT.K1", "IS.RRS.TOTL.KM", "IS.RRS.GOOD.MT.K6",
    "IS.SHP.GCNW.XQ", "LP.LPI.OVRL.XQ",
    # Geology, Resources, Emissions
    "AG.LND.TOTL.K2", "ER.H2O.INTR.K3", "TX.VAL.MMTL.ZS.UN", "TM.VAL.MMTL.ZS.UN", "AG.PRD.CREL.MT",
    "AG.PRD.FOOD.XD", "NY.GDP.TOTL.RT.ZS", "TX.VAL.FUEL.ZS.UN", "TM.VAL.FUEL.ZS.UN", "TX.VAL.AGRI.ZS.UN",
    "TM.VAL.AGRI.ZS.UN", "TX.VAL.FOOD.ZS.UN", "TM.VAL.FOOD.ZS.UN", "EG.IMP.CONS.ZS",
    # Labor & Inequality
    "SL.UEM.TOTL.ZS", "SI.POV.GINI", "SI.DST.10TH.10",
    # Indebtedness & Fiscal
    "BN.CAB.XOKA.GD.ZS", "GC.DOD.TOTL.GD.ZS", "GC.XPN.TOTL.GD.ZS", "GC.NLD.TOTL.GD.ZS", "GC.XPN.INTP.RV.ZS",
    "GC.XPN.INTP.ZS", "GC.XPN.TRFT.ZS", "DT.DOD.DECT.GN.ZS", "DT.TDS.DECT.EX.ZS",
]
WDI_CODES = sorted(set(WDI_CODES))

def _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI"):
    """F-2.1: Paged World Bank v2 REST fallback mapping countryiso3code to UNIVERSE."""
    url = f"https://api.worldbank.org/v2/country/all/indicator/{code}"
    rows = []
    page = 1
    while True:
        params = {"format": "json", "per_page": 20000, "date": f"{YEAR_FLOOR}:2025", "page": page}
        if source_id != 2:
            params["source"] = source_id
        r = http_get(url, params=params, timeout=60)
        if r is None or r.status_code != 200:
            status = r.status_code if r is not None else "CONN_ERR"
            return pd.DataFrame(columns=STD_COLS), f"{url} -> HTTP {status}"
        try:
            payload = r.json()
        except Exception as e:
            return pd.DataFrame(columns=STD_COLS), f"{url} -> JSON parse error: {e}"
        if not isinstance(payload, list) or len(payload) < 2 or not payload[1]:
            if isinstance(payload, list) and payload and isinstance(payload[0], dict) and "message" in payload[0]:
                return pd.DataFrame(columns=STD_COLS), f"{url} -> API message: {payload[0]['message']}"
            break
        meta, recs = payload[0], payload[1]
        for rec in recs:
            iso3 = rec.get("countryiso3code")
            val = rec.get("value")
            yr = rec.get("date")
            if iso3 in UNIVERSE and val is not None and yr is not None:
                try:
                    rows.append({
                        "country_code": iso3,
                        "indicator_code": code,
                        "year": int(yr),
                        "value": float(val),
                        "source": source_label,
                        "is_projection": False,
                    })
                except (ValueError, TypeError):
                    continue
        total_pages = int(meta.get("pages", 1) or 1)
        if page >= total_pages:
            break
        page += 1
    return tidy(pd.DataFrame(rows)), None

def fetch_wb_wdi():
    print(f"Fetching WDI {len(WDI_CODES)} indicators across all economies (wbgapi + v2 REST fallback)...")
    wb.get_options["timeout"] = 60
    frames = []
    wbgapi_failed = []
    rest_recovered = []
    final_failed = []

    for i, code in enumerate(WDI_CODES, 1):
        success = False
        last_err = None
        for attempt in range(1, 3):
            try:
                d = wb.data.DataFrame(code, time=range(YEAR_FLOOR, 2026), labels=False)
                if d is not None and not d.empty:
                    d = d.reset_index()
                    year_cols = [c for c in d.columns if re.match(r"^YR\d{4}$", str(c))]
                    id_cols = [c for c in d.columns if c not in year_cols]
                    m = pd.melt(d, id_vars=id_cols, value_vars=year_cols, var_name="year", value_name="value").dropna(subset=["value"])
                    m["year"] = m["year"].str.replace("YR", "").astype(int)
                    if "economy" in m.columns:
                        m = m.rename(columns={"economy": "country_code"})
                    if "series" in m.columns:
                        m = m.rename(columns={"series": "indicator_code"})
                    else:
                        m["indicator_code"] = code
                    frames.append(tidy(m, source="WB-WDI"))
                    success = True
                    break
            except Exception as e:
                last_err = f"{type(e).__name__}: {str(e)[:120]}"
                if any(x in str(e) for x in ["Connection failed", "Failed to resolve", "nodename"]):
                    break
                time.sleep(attempt)

        if not success:
            print(f"  [{i}/{len(WDI_CODES)}] wbgapi failed for {code} ({last_err}); trying v2 REST fallback...")
            wbgapi_failed.append(code)
            df_rest, err = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI")
            if not df_rest.empty:
                frames.append(df_rest)
                rest_recovered.append(code)
                print(f"    -> REST recovered {len(df_rest):,} rows ({df_rest['country_code'].nunique()} countries) for {code}.")
            else:
                print(f"    -> REST fallback failed for {code}: {err}")
                record_probe(code, f"https://api.worldbank.org/v2/country/all/indicator/{code}", "FAILED", "PROBED_FAILED", str(err))
                final_failed.append(code)
        elif i % 25 == 0 or i == len(WDI_CODES):
            print(f"  [{i}/{len(WDI_CODES)}] processed ({len(frames)} series ingested)")

    print(f"  WDI summary: wbgapi failed={len(wbgapi_failed)}, REST recovered={len(rest_recovered)} {rest_recovered}, final failed={len(final_failed)} {final_failed}")
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, source="WB-WDI")

df_wb_wdi = cached("wb_wdi", fetch_wb_wdi, refresh="wb_wdi" in REFRESH)
```

    Fetching WDI 89 indicators across all economies (wbgapi + v2 REST fallback)...
      [22/89] wbgapi failed for GB.XPD.RSDV.GD.ZS (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); trying v2 REST fallback...
        -> REST recovered 2,467 rows (156 countries) for GB.XPD.RSDV.GD.ZS.
      [23/89] wbgapi failed for GC.DOD.TOTL.GD.ZS (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); trying v2 REST fallback...
        -> REST recovered 1,649 rows (109 countries) for GC.DOD.TOTL.GD.ZS.
      [25/89] wbgapi failed for GC.XPN.INTP.RV.ZS (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); trying v2 REST fallback...
        -> REST recovered 4,505 rows (160 countries) for GC.XPN.INTP.RV.ZS.
      [27/89] wbgapi failed for GC.XPN.TOTL.GD.ZS (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); trying v2 REST fallback...
        -> REST recovered 4,452 rows (161 countries) for GC.XPN.TOTL.GD.ZS.
      [28/89] wbgapi failed for GC.XPN.TRFT.ZS (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/GC.XPN.TRFT.ZS/country/all/time/1950); trying v2 REST fallback...
        -> REST recovered 3,661 rows (154 countries) for GC.XPN.TRFT.ZS.
      [29/89] wbgapi failed for IC.BUS.NDNS.ZS (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IC.BUS.NDNS.ZS/country/all/time/1950); trying v2 REST fallback...
        -> REST recovered 2,911 rows (183 countries) for IC.BUS.NDNS.ZS.
      [30/89] wbgapi failed for IC.BUS.NREG (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IC.BUS.NREG/country/all/time/1950;19); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IC.BUS.NREG failed after 3 tries: HTTP 429
        -> REST fallback failed for IC.BUS.NREG: https://api.worldbank.org/v2/country/all/indicator/IC.BUS.NREG -> HTTP CONN_ERR
      [31/89] wbgapi failed for IP.PAT.RESD (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IP.PAT.RESD/country/all/time/1950;19); trying v2 REST fallback...
        -> REST recovered 4,226 rows (160 countries) for IP.PAT.RESD.
      [32/89] wbgapi failed for IP.TMK.RSCT (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IP.TMK.RSCT/country/all/time/1950;19); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IP.TMK.RSCT failed after 3 tries: HTTP 429
        -> REST fallback failed for IP.TMK.RSCT: https://api.worldbank.org/v2/country/all/indicator/IP.TMK.RSCT -> HTTP CONN_ERR
      [33/89] wbgapi failed for IS.AIR.GOOD.MT.K1 (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IS.AIR.GOOD.MT.K1/country/all/time/1); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IS.AIR.GOOD.MT.K1 failed after 3 tries: HTTP 429
        -> REST fallback failed for IS.AIR.GOOD.MT.K1: https://api.worldbank.org/v2/country/all/indicator/IS.AIR.GOOD.MT.K1 -> HTTP CONN_ERR
      [34/89] wbgapi failed for IS.AIR.PSGR (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IS.AIR.PSGR/country/all/time/1950;19); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IS.AIR.PSGR failed after 3 tries: HTTP 429
        -> REST fallback failed for IS.AIR.PSGR: https://api.worldbank.org/v2/country/all/indicator/IS.AIR.PSGR -> HTTP CONN_ERR
      [35/89] wbgapi failed for IS.RRS.GOOD.MT.K6 (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IS.RRS.GOOD.MT.K6/country/all/time/1); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IS.RRS.GOOD.MT.K6 failed after 3 tries: HTTP 429
        -> REST fallback failed for IS.RRS.GOOD.MT.K6: https://api.worldbank.org/v2/country/all/indicator/IS.RRS.GOOD.MT.K6 -> HTTP CONN_ERR
      [36/89] wbgapi failed for IS.RRS.TOTL.KM (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IS.RRS.TOTL.KM/country/all/time/1950); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IS.RRS.TOTL.KM failed after 3 tries: HTTP 429
        -> REST fallback failed for IS.RRS.TOTL.KM: https://api.worldbank.org/v2/country/all/indicator/IS.RRS.TOTL.KM -> HTTP CONN_ERR
      [37/89] wbgapi failed for IS.SHP.GCNW.XQ (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IS.SHP.GCNW.XQ/country/all/time/1950); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IS.SHP.GCNW.XQ failed after 3 tries: HTTP 429
        -> REST fallback failed for IS.SHP.GCNW.XQ: https://api.worldbank.org/v2/country/all/indicator/IS.SHP.GCNW.XQ -> HTTP CONN_ERR
      [38/89] wbgapi failed for IT.NET.USER.ZS (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/IT.NET.USER.ZS/country/all/time/1950); trying v2 REST fallback...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/IT.NET.USER.ZS failed after 3 tries: HTTP 429
        -> REST fallback failed for IT.NET.USER.ZS: https://api.worldbank.org/v2/country/all/indicator/IT.NET.USER.ZS -> HTTP CONN_ERR
      [39/89] wbgapi failed for LP.LPI.OVRL.XQ (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/LP.LPI.OVRL.XQ/country/all/time/1950); trying v2 REST fallback...
        -> REST recovered 1,071 rows (169 countries) for LP.LPI.OVRL.XQ.
      [40/89] wbgapi failed for MS.MIL.TOTL.P1 (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/MS.MIL.TOTL.P1/country/all/time/1950); trying v2 REST fallback...
        -> REST recovered 5,355 rows (174 countries) for MS.MIL.TOTL.P1.
      [41/89] wbgapi failed for MS.MIL.XPND.CD (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); trying v2 REST fallback...
        -> REST recovered 8,284 rows (167 countries) for MS.MIL.XPND.CD.
      [42/89] wbgapi failed for NE.EXP.GNFS.CD (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/NE.EXP.GNFS.CD/country/all/time/1950); trying v2 REST fallback...
        -> REST recovered 9,045 rows (194 countries) for NE.EXP.GNFS.CD.
      [50/89] processed (42 series ingested)
      [75/89] processed (67 series ingested)
      [83/89] wbgapi failed for TM.VAL.MRCH.CD.WT (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TM.VAL.M); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TM.VAL.MRCH.CD.WT: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TM.VAL.MRCH.CD.WT?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TM.VAL.MRCH.CD.WT: https://api.worldbank.org/v2/country/all/indicator/TM.VAL.MRCH.CD.WT -> HTTP CONN_ERR
      [84/89] wbgapi failed for TX.VAL.AGRI.ZS.UN (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TX.VAL.A); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TX.VAL.AGRI.ZS.UN: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TX.VAL.AGRI.ZS.UN?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TX.VAL.AGRI.ZS.UN: https://api.worldbank.org/v2/country/all/indicator/TX.VAL.AGRI.ZS.UN -> HTTP CONN_ERR
      [85/89] wbgapi failed for TX.VAL.FOOD.ZS.UN (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TX.VAL.F); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TX.VAL.FOOD.ZS.UN: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TX.VAL.FOOD.ZS.UN?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TX.VAL.FOOD.ZS.UN: https://api.worldbank.org/v2/country/all/indicator/TX.VAL.FOOD.ZS.UN -> HTTP CONN_ERR
      [86/89] wbgapi failed for TX.VAL.FUEL.ZS.UN (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TX.VAL.F); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TX.VAL.FUEL.ZS.UN: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TX.VAL.FUEL.ZS.UN?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TX.VAL.FUEL.ZS.UN: https://api.worldbank.org/v2/country/all/indicator/TX.VAL.FUEL.ZS.UN -> HTTP CONN_ERR
      [87/89] wbgapi failed for TX.VAL.MMTL.ZS.UN (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TX.VAL.M); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TX.VAL.MMTL.ZS.UN: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TX.VAL.MMTL.ZS.UN?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TX.VAL.MMTL.ZS.UN: https://api.worldbank.org/v2/country/all/indicator/TX.VAL.MMTL.ZS.UN -> HTTP CONN_ERR
      [88/89] wbgapi failed for TX.VAL.MRCH.CD.WT (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/TX.VAL.M); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/TX.VAL.MRCH.CD.WT: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/TX.VAL.MRCH.CD.WT?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for TX.VAL.MRCH.CD.WT: https://api.worldbank.org/v2/country/all/indicator/TX.VAL.MRCH.CD.WT -> HTTP CONN_ERR
      [89/89] wbgapi failed for VC.IHR.PSRC.P5 (ConnectionError: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/en/sources/2/series/VC.IHR.P); trying v2 REST fallback...
    WARNING: Connection failed to https://api.worldbank.org/v2/country/all/indicator/VC.IHR.PSRC.P5: HTTPSConnectionPool(host='api.worldbank.org', port=443): Max retries exceeded with url: /v2/country/all/indicator/VC.IHR.PSRC.P5?format=json&per_page=20000&date=1950%3A2025&page=1 (Caused by NameResolutionError("HTTPSConnection(host='api.worldbank.org', port=443): Failed to resolve 'api.worldbank.org' ([Errno -3] Temporary failure in name resolution)"))
        -> REST fallback failed for VC.IHR.PSRC.P5: https://api.worldbank.org/v2/country/all/indicator/VC.IHR.PSRC.P5 -> HTTP CONN_ERR
      WDI summary: wbgapi failed=26, REST recovered=11 ['GB.XPD.RSDV.GD.ZS', 'GC.DOD.TOTL.GD.ZS', 'GC.XPN.INTP.RV.ZS', 'GC.XPN.TOTL.GD.ZS', 'GC.XPN.TRFT.ZS', 'IC.BUS.NDNS.ZS', 'IP.PAT.RESD', 'LP.LPI.OVRL.XQ', 'MS.MIL.TOTL.P1', 'MS.MIL.XPND.CD', 'NE.EXP.GNFS.CD'], final failed=15 ['IC.BUS.NREG', 'IP.TMK.RSCT', 'IS.AIR.GOOD.MT.K1', 'IS.AIR.PSGR', 'IS.RRS.GOOD.MT.K6', 'IS.RRS.TOTL.KM', 'IS.SHP.GCNW.XQ', 'IT.NET.USER.ZS', 'TM.VAL.MRCH.CD.WT', 'TX.VAL.AGRI.ZS.UN', 'TX.VAL.FOOD.ZS.UN', 'TX.VAL.FUEL.ZS.UN', 'TX.VAL.MMTL.ZS.UN', 'TX.VAL.MRCH.CD.WT', 'VC.IHR.PSRC.P5']
      [wb_wdi        ]  485489 rows | 216 countries |  74 series

``` python
# 2b. World Bank - Other Databases (F-2.3: fix ENF.CONT.COEN.DB0415 -> .DFRN and fetch DB codes safely)
def _wb_long(d, source, codes, prefix=None, projection=False):
    """Melt a wbgapi wide frame to the master schema. Handles single-code requests."""
    d = d.reset_index()
    y_cols = [c for c in d.columns if re.match(r"^YR\d{4}$", str(c))]
    m = pd.melt(d, id_vars=[c for c in d.columns if c not in y_cols], value_vars=y_cols, var_name="year", value_name="value")
    m["year"] = m["year"].str.replace("YR", "").astype(int)
    m = m.rename(columns={"economy": "country_code", "series": "indicator_code"})
    if "indicator_code" not in m.columns:
        m["indicator_code"] = codes[0]
    if prefix:
        m["indicator_code"] = prefix + m["indicator_code"]
    if projection:
        m["is_projection"] = True
    return tidy(m, source=source)

def fetch_wb_other():
    wb.get_options["timeout"] = 30
    frames = []
    # Note: ENF.CONT.COEN.DB0415 pruned/fixed to ENF.CONT.COEN.DB0415.DFRN (checked individually with REST fallback).
    blocks = [
        ("WB-WGI", 3, ["GOV_WGI_CC.EST", "GOV_WGI_GE.EST", "GOV_WGI_RL.EST", "GOV_WGI_RQ.EST"], {}),
        ("WB-DB", 1, [
            "IC.CNST.PRMT.DFRN.DB1619", "IC.CNST.PRMT.DFRN.DB0615",
            "PROT.MINOR.INV.DFRN.DB1519", "PROT.MINOR.INV.DFRN.DB0614",
            "ENF.CONT.COEN.DB1719.DFRN", "ENF.CONT.COEN.DB0415.DFRN",
            "IC.REG.DFRN.PC.DFRN", "IC.CRED.ACC.LGL.RGHT.012.XD.DB1519.DFRN",
        ], {}),
        ("WB-HCI", 63, ["HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS"], {}),
        ("WB-PROJ", 40, ["SP.POP.1564.TO", "SP.POP.DPND"], {"time": range(2026, 2041)}),
    ]
    for source, db, codes, kw in blocks:
        if source == "WB-DB":
            for code in codes:
                try:
                    d = wb.data.DataFrame([code], db=db, labels=False, **kw)
                    if d is not None and not d.empty:
                        frames.append(_wb_long(d, source, [code]))
                        continue
                except Exception as e:
                    print(f"  {source} {code} wbgapi failed ({type(e).__name__}: {str(e)[:90]}); trying REST db={db}...")
                d_rest, err = _wb_v2_rest_fetch(code, source_id=db, source_label=source)
                if not d_rest.empty:
                    frames.append(d_rest)
                else:
                    print(f"  {source} {code} unavailable ({err}); pruned from DB block.")
            continue
        try:
            d = wb.data.DataFrame(codes, db=db, labels=False, **kw)
            if d is None or d.empty:
                print(f"  {source}: no rows returned")
                continue
            f = _wb_long(d, source, codes, prefix="PROJ." if source == "WB-PROJ" else None, projection=(source == "WB-PROJ"))
            if source == "WB-WGI":
                f["indicator_code"] = f["indicator_code"].str.replace("GOV_WGI_", "", regex=False)
            frames.append(f)
        except Exception as e:
            print(f"  {source} failed: {e}")
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out)

df_wb_other = cached("wb_other", fetch_wb_other, refresh="wb_other" in REFRESH)
```

      WB-WGI failed: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/3/series/GOV_WGI_CC.EST;GOV_WGI_GE.EST;GOV_WGI_RL.EST;GOV_WGI_RQ.EST/country/all/time/all?per_page=1000&page=21&format=json)
      WB-DB IC.CNST.PRMT.DFRN.DB1619 wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/concepts?per_); trying REST db=1...
      WB-DB IC.CNST.PRMT.DFRN.DB0615 wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/concepts?per_); trying REST db=1...
      WB-DB PROT.MINOR.INV.DFRN.DB1519 wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/concepts?per_); trying REST db=1...
      WB-DB PROT.MINOR.INV.DFRN.DB0614 wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/concepts?per_); trying REST db=1...
    WARNING: GET https://api.worldbank.org/v2/country/all/indicator/PROT.MINOR.INV.DFRN.DB0614 failed after 3 tries: HTTP 429
      WB-DB PROT.MINOR.INV.DFRN.DB0614 unavailable (https://api.worldbank.org/v2/country/all/indicator/PROT.MINOR.INV.DFRN.DB0614 -> HTTP CONN_ERR); pruned from DB block.
      WB-DB ENF.CONT.COEN.DB1719.DFRN wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/time/all?per_); trying REST db=1...
      WB-DB ENF.CONT.COEN.DB0415.DFRN wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/series/ENF.CO); trying REST db=1...
      WB-DB IC.REG.DFRN.PC.DFRN wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/series/IC.REG); trying REST db=1...
      WB-DB IC.CRED.ACC.LGL.RGHT.012.XD.DB1519.DFRN wbgapi failed (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/1/series/IC.CRE); trying REST db=1...
      WB-HCI failed: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/63/concepts?per_page=1000&page=1&format=json)
      WB-PROJ failed: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/40/concepts?per_page=1000&page=1&format=json)
      [wb_other      ]   12901 rows | 190 countries |   7 series

``` python
# 2c. World Bank EdStats (db 12)
warnings.filterwarnings("ignore", category=pd.errors.PerformanceWarning)

EDSTATS_CODES = [
    "BAR.SCHL.25UP", "BAR.NOED.25UP.ZS", "BAR.PRM.CMPT.25UP.ZS", "BAR.SEC.CMPT.25UP.ZS", "BAR.TER.CMPT.25UP.ZS",
    "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI",
]

def fetch_wb_edstats():
    wb.get_options["timeout"] = 120
    frames = []
    for code in EDSTATS_CODES:
        for attempt in range(1, 4):
            try:
                d = wb.data.DataFrame(code, db=12, labels=False)
                if d is not None and not d.empty:
                    frames.append(_wb_long(d, "WB-EDSTATS", [code]))
                break
            except Exception as e:
                print(f"  EdStats {code}, attempt {attempt}: {str(e)[:90]}")
                time.sleep(3)
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)

df_wb_edstats = cached("wb_edstats", fetch_wb_edstats, refresh="wb_edstats" in REFRESH)
```

      EdStats BAR.TER.CMPT.25UP.ZS, attempt 1: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/BAR.T
      EdStats BAR.TER.CMPT.25UP.ZS, attempt 2: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/BAR.T
      EdStats BAR.TER.CMPT.25UP.ZS, attempt 3: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/BAR.T
      EdStats LO.PISA.MAT, attempt 1: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.MAT, attempt 2: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.MAT, attempt 3: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.REA, attempt 1: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.REA, attempt 2: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.REA, attempt 3: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.SCI, attempt 1: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.SCI, attempt 2: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      EdStats LO.PISA.SCI, attempt 3: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/12/series/LO.PI
      [wb_edstats    ]    6336 rows | 144 countries |   4 series

``` python
# 2d. IMF WEO
IMF_API = "https://api.imf.org/external/sdmx/3.0/data/dataflow"
IMF_CODES = [
    "GGXWDG_NGDP", "GGXCNL_NGDP", "NGDP_RPCH", "BCA_NGDPD", "PCPIPCH", "LUR",
    "NGDPD", "NGDPDPC", "PPPGDP", "PPPPC", "NGSD_NGDP", "NID_NGDP", "GGX_NGDP", "GGXWDN_NGDP",
]

def fetch_imf_weo():
    rows = []
    print("Fetching IMF WEO via SDMX...")
    for ind in IMF_CODES:
        q_url = f"{IMF_API}/IMF.RES/WEO/~/*.{ind}.A"
        r = http_get(q_url, headers={"Accept": "text/csv"}, timeout=30)
        if r is None:
            print("  Network unavailable: stopping remaining IMF WEO requests.")
            break
        if r.status_code == 200 and r.text.strip():
            df_c = pd.read_csv(io.StringIO(r.text))
            geo_col = "COUNTRY" if "COUNTRY" in df_c.columns else ("REF_AREA" if "REF_AREA" in df_c.columns else None)
            if geo_col is None or "OBS_VALUE" not in df_c.columns or "TIME_PERIOD" not in df_c.columns:
                continue
            df_c = df_c[df_c[geo_col].isin(UNIVERSE)].dropna(subset=["TIME_PERIOD", "OBS_VALUE"])
            for iso3, p, v in zip(df_c[geo_col], df_c["TIME_PERIOD"], df_c["OBS_VALUE"]):
                try:
                    y = int(p)
                    val = float(v)
                    rows.append({
                        "country_code": str(iso3).strip(),
                        "indicator_code": "IMF." + ind,
                        "year": y,
                        "value": val,
                        "source": "IMF-WEO",
                        "is_projection": (y >= PROJ_FROM),
                    })
                except (ValueError, TypeError):
                    continue
    return tidy(pd.DataFrame(rows))

df_imf_weo = cached("imf_weo", fetch_imf_weo, refresh="imf_weo" in REFRESH)
```

    Fetching IMF WEO via SDMX...
      [imf_weo       ]  110719 rows | 195 countries |  14 series

``` python
# 2e. IMF COFER (Reserve Currency)
EURO_AREA = {
    "AUT", "BEL", "BGR", "HRV", "CYP", "EST", "FIN", "FRA", "DEU", "GRC", "IRL", "ITA",
    "LVA", "LTU", "LUX", "MLT", "NLD", "PRT", "SVK", "SVN", "ESP",
}
COFER_ISSUERS = {
    "USD": ["USA"],
    "EUR": [],             # D27: EUR share assigned to nobody; members receive no rows
    "JPY": ["JPN"],
    "GBP": ["GBR"],
    "CNY": ["CHN"],
    "AUD": ["AUS"],
    "CAD": ["CAN"],
    "CHF": ["CHE", "LIE"],
}

def fetch_imf_cofer():
    raw = None
    for key in ("G001.AFXRA.*.SHRO_PT.Q", "G001.*.*.*.Q"):
        r = http_get(f"{IMF_API}/IMF.STA/COFER/~/{key}", headers={"Accept": "text/csv"}, timeout=60)
        if r is not None and r.status_code == 200 and r.text.strip():
            raw = pd.read_csv(io.StringIO(r.text))
            break

    if raw is None or raw.empty:
        print("COFER fetch failed: no data returned from IMF SDMX API.")
        return pd.DataFrame(columns=STD_COLS)

    cols = {c.upper(): c for c in raw.columns}
    ccy_c = next((cols[c] for c in cols if "CURRENCY" in c), None)
    tr_c = next((cols[c] for c in cols if "TRANSFORMATION" in c), None)
    ind_c = cols.get("INDICATOR")
    if ccy_c is None or "OBS_VALUE" not in raw.columns or "TIME_PERIOD" not in raw.columns:
        return pd.DataFrame(columns=STD_COLS)

    d = raw.copy()
    if tr_c is not None:
        d = d[d[tr_c].astype(str).str.contains("SHR", case=False)]
    if ind_c is not None and "AFXRA" in set(d[ind_c].astype(str)):
        d = d[d[ind_c].astype(str) == "AFXRA"]

    d["ccy"] = d[ccy_c].astype(str).str.replace("CI_", "", regex=False).str.upper()
    d = d[d["ccy"].isin(COFER_ISSUERS)]
    d["year"] = pd.to_numeric(d["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
    d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
    d = d.dropna(subset=["year", "value"]).sort_values("TIME_PERIOD").groupby(["ccy", "year"], as_index=False).last()

    currency_shares = defaultdict(dict)
    all_years = set()
    for _, r_val in d.iterrows():
        ccy = r_val["ccy"]
        y = int(r_val["year"])
        currency_shares[ccy][y] = float(r_val["value"])
        all_years.add(y)

    rows = []
    for y in sorted(all_years):
        issuers_for_year = set()
        for ccy, cty_list in COFER_ISSUERS.items():
            share = currency_shares[ccy].get(y, 0.0)
            for iso3 in cty_list:
                if iso3 in UNIVERSE:
                    rows.append({
                        "country_code": iso3,
                        "indicator_code": "IMF.COFER_SHARE",
                        "year": y,
                        "value": share,
                        "source": "IMF-COFER",
                        "is_projection": False,
                    })
                    issuers_for_year.add(iso3)
        for c in UNIVERSE:
            if c not in EURO_AREA and c not in issuers_for_year:
                rows.append({
                    "country_code": c,
                    "indicator_code": "IMF.COFER_SHARE",
                    "year": y,
                    "value": 0.0,
                    "source": "IMF-COFER",
                    "is_projection": False,
                })
    return tidy(pd.DataFrame(rows))

df_imf_cofer = cached("imf_cofer", fetch_imf_cofer, refresh="imf_cofer" in REFRESH)
```

      [imf_cofer     ]    6412 rows | 229 countries |   1 series

``` python
# 2f. US EIA International
EIA_PRODUCTS = {
    44: ({"production": "EIA.ENERGY.PRODUCTION_QBTU", "consumption": "EIA.ENERGY.CONSUMPTION_QBTU"}, ("btu",)),
    2:  ({"generation": "EIA.ELECTRICITY.GENERATION.BKWH"}, ("kwh", "kilowatt")),
}

def fetch_eia():
    if not EIA_API_KEY:
        print("EIA_API_KEY not configured. Skipping live EIA fetch.")
        return pd.DataFrame(columns=STD_COLS)
    base_url = "https://api.eia.gov/v2/international/data/"
    rows, seen = [], []
    for pid, (activities, unit_kws) in EIA_PRODUCTS.items():
        offset = 0
        while True:
            params = {
                "api_key": EIA_API_KEY, "frequency": "annual", "data[0]": "value", "facets[productId][]": pid,
                "length": 5000, "offset": offset, "sort[0][column]": "period", "sort[0][direction]": "asc",
            }
            r = http_get(base_url, params=params, timeout=60)
            if r is None or r.status_code != 200:
                print(f"  EIA product {pid}: HTTP {r.status_code if r is not None else 'CONN_ERR'} at offset {offset}")
                break
            data = r.json().get("response", {}).get("data", [])
            for row in data:
                act = str(row.get("activityName", "")).lower()
                unit = str(row.get("unit", "")).lower()
                seen.append((pid, row.get("activityName"), row.get("unit")))
                code = next((c for k, c in activities.items() if k in act), None)
                if code is None or not any(k in unit for k in unit_kws):
                    continue
                iso3 = row.get("countryRegionId") or to_iso3([row.get("countryRegionName")]).iloc[0]
                try:
                    rows.append({
                        "country_code": iso3, "indicator_code": code,
                        "year": int(row["period"]), "value": float(row["value"]),
                        "source": "EIA", "is_projection": False,
                    })
                except (ValueError, TypeError, KeyError):
                    continue
            if len(data) < 5000:
                break
            offset += 5000
    if seen:
        print("  EIA (product, activity, unit) combinations seen:")
        print(pd.Series(seen).value_counts().head(12).to_string())
    return tidy(pd.DataFrame(rows))

df_eia = cached("eia", fetch_eia, refresh="eia" in REFRESH)
```

    WARNING: GET https://api.eia.gov/v2/international/data/ failed after 3 tries: HTTP 504
      EIA product 44: HTTP CONN_ERR at offset 20000
    WARNING: GET https://api.eia.gov/v2/international/data/ failed after 3 tries: HTTPSConnectionPool(host='api.eia.gov', port=443): Read timed out. (read timeout=60)
      EIA product 2: HTTP CONN_ERR at offset 10000
      EIA (product, activity, unit) combinations seen:
    (44, Production, MTOE)     3463
    (44, Production, QBTU)     3463
    (44, Production, TJ)       3462
    (44, Consumption, MTOE)    3204
    (44, Consumption, QBTU)    3204
    (44, Consumption, TJ)      3204
    (2, Imports, BKWH)          783
    (2, Imports, MTOE)          783
    (2, Imports, QBTU)          783
    (2, Imports, TJ)            783
    (2, Consumption, BKWH)      780
    (2, Exports, BKWH)          612
      [eia           ]    5110 rows | 210 countries |   3 series

``` python
# 2g. V-Dem
VDEM_URL = "https://www.v-dem.net/media/datasets/V-Dem-CY-FullOthers-v16_csv.zip"
VDEM_KEEP = [
    "v2cltrnslw", "v2excrptps", "v2exthftps", "v2clrspct", "v2x_rule", "v2cacamps",
    "v2x_corr", "v2x_pubcorr", "v2x_execorr", "v2xcl_prpty", "v2x_jucon", "v2xeg_eqdr",
    "v2cagenmob", "v2cademmob", "v2x_clphy", "v2smpolsoc",
]

def fetch_vdem():
    print("Streaming V-Dem v16 dataset into memory...")
    r = http_get(VDEM_URL, timeout=120)
    if r is None or r.status_code != 200:
        print(f"V-Dem fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        csv_fn = [f for f in z.namelist() if f.endswith(".csv")][0]
        usecols = ["country_text_id", "year"] + VDEM_KEEP
        d = pd.read_csv(z.open(csv_fn), usecols=lambda c: c in usecols)
    d = d.rename(columns={"country_text_id": "country_code"})
    m = pd.melt(d, id_vars=["country_code", "year"], value_vars=[c for c in VDEM_KEEP if c in d.columns], var_name="indicator_code", value_name="value")
    m["indicator_code"] = "VDEM." + m["indicator_code"]
    return tidy(m, source="VDEM")

df_vdem = cached("vdem", fetch_vdem, refresh="vdem" in REFRESH)
```

    Streaming V-Dem v16 dataset into memory...
      [vdem          ]  363220 rows | 176 countries |  16 series

``` python
# 2h. ND-GAIN
NDGAIN_URL = "https://gain.nd.edu/assets/647440/ndgain_countryindex_2026.zip"

def fetch_ndgain():
    print("Streaming ND-GAIN 2026 archive into memory...")
    r = http_get(NDGAIN_URL, timeout=90)
    if r is None or r.status_code != 200:
        print(f"ND-GAIN fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    rows = []
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        for fn in z.namelist():
            if not fn.endswith(".csv"):
                continue
            stem = Path(fn).stem.lower()
            if "vulnerability" in stem:
                code = "NDGAIN.VULNERABILITY"
            elif "readiness" in stem:
                code = "NDGAIN.READINESS"
            elif "gain" in stem:
                continue
            else:
                code = f"NDGAIN.{stem.upper()}"
            df_c = pd.read_csv(z.open(fn))
            iso_col = df_c.columns[0]
            y_cols = [c for c in df_c.columns if re.match(r"^\d{4}$", str(c))]
            if not y_cols:
                continue
            m = pd.melt(df_c, id_vars=[iso_col], value_vars=y_cols, var_name="year", value_name="value")
            m = m.rename(columns={iso_col: "country_code"})
            m["indicator_code"] = code
            rows.append(m)
    if rows:
        return tidy(pd.concat(rows, ignore_index=True), source="ND-GAIN")
    return pd.DataFrame(columns=STD_COLS)

df_ndgain = cached("ndgain", fetch_ndgain, refresh="ndgain" in REFRESH)
```

    Streaming ND-GAIN 2026 archive into memory...
    WARNING: fetch failed for ndgain: 'utf-8' codec can't decode byte 0xa2 in position 37: invalid start byte
    WARNING:   [ndgain        ]       0 rows |   0 countries |   0 series -> 0 ROWS RECEIVED!

``` python
# 2i. Our World in Data (F-2.2: repaired COVID excess mortality date & column parsing)
OWID_CHARTS = {
    "nuclear-warhead-stockpiles": "FAS.NUCLEAR_STOCKPILE",
    "happiness-cantril-ladder": "WHR.CANTRIL_LADDER",
    "electricity-generation": "OWID.ELECTRICITY_GEN_TWH",
    "ti-corruption-perception-index": "TI.CPI",
    "deaths-in-armed-conflicts": "UCDP.INTERNAL_CONFLICT_DEATHS",
    "excess-mortality-p-scores-average-baseline": "COVID.EXCESS_MORTALITY_PSCORE",
}

def fetch_owid():
    print(f"Fetching {len(OWID_CHARTS)} OWID charts with strict Code-column checking...")
    rows = []
    base_url = "https://ourworldindata.org/grapher/{slug}.csv?v=1&csvType=full&useColumnShortNames=false"

    for slug, code in OWID_CHARTS.items():
        url = base_url.format(slug=slug)
        r = http_get(url, timeout=45)
        if r is None or r.status_code != 200:
            url_fallback = f"https://ourworldindata.org/grapher/{slug}.csv"
            r = http_get(url_fallback, timeout=45)
            url = url_fallback
        if r is None or r.status_code != 200:
            status = r.status_code if r is not None else "CONN_ERR"
            print(f"  OWID chart {slug} HTTP {status} ({url})")
            if code == "COVID.EXCESS_MORTALITY_PSCORE":
                record_probe(code, url, status, "PROBED_FAILED", f"OWID {slug} HTTP {status}")
            continue

        df_c = pd.read_csv(io.StringIO(r.text))
        if "Code" not in df_c.columns:
            print(f"  OWID chart {slug}: missing 'Code' column (cols={list(df_c.columns)})")
            continue
        df_c = df_c.dropna(subset=["Code"]).copy()
        df_c = df_c[df_c["Code"].isin(UNIVERSE)]

        meta_cols = {"Entity", "Code", "Year", "Day", "Week", "Date"}
        val_cols = [c for c in df_c.columns if c not in meta_cols]
        if not val_cols:
            print(f"  OWID chart {slug}: no value columns found (cols={list(df_c.columns)})")
            continue

        if code == "COVID.EXCESS_MORTALITY_PSCORE":
            # Prefer the headline all-ages P-score column rather than annotations/sub-ages
            pref_cols = [c for c in val_cols if any(k in c.lower() for k in ("all ages", "p_avg_all", "p_score", "p-score"))
                         and "annotation" not in c.lower() and "projected" not in c.lower()]
            val_col = pref_cols[0] if pref_cols else val_cols[0]
            tcol = next((c for c in ("Day", "Week", "Date", "Year") if c in df_c.columns), None)
            df_c[val_col] = pd.to_numeric(df_c[val_col], errors="coerce")
            df_c = df_c.dropna(subset=[val_col])
            if tcol is None:
                print(f"  OWID COVID: no time column in {list(df_c.columns)}")
                record_probe(code, url, r.status_code, "PROBED_FAILED", f"No time col in {list(df_c.columns)}")
                continue
            if tcol == "Year":
                yr = pd.to_numeric(df_c[tcol], errors="coerce")
                covid_window = df_c[(yr >= 2020) & (yr <= 2022)]
            else:
                dt = pd.to_datetime(df_c[tcol], format="mixed", errors="coerce")
                covid_window = df_c[(dt >= "2020-01-01") & (dt <= "2022-12-31")]
            agg = covid_window.groupby("Code", as_index=False)[val_col].mean()
            agg["Year"] = 2022
            df_c = agg
            print(f"  OWID COVID parsed: {len(df_c)} countries (2020-2022 mean stamped 2022; col='{val_col}', tcol='{tcol}').")
            if df_c.empty:
                record_probe(code, url, r.status_code, "PROBED_FAILED", f"0 rows in 2020-2022 window (tcol={tcol}, val_col={val_col})")
        else:
            val_col = val_cols[0]
            tcol = next((c for c in ("Day", "Week", "Date") if c in df_c.columns), None)
            if tcol:
                df_c["Year"] = pd.to_datetime(df_c[tcol], format="mixed", errors="coerce").dt.year
                df_c = df_c.groupby(["Code", "Year"], as_index=False)[val_col].mean()

        if code == "FAS.NUCLEAR_STOCKPILE":
            nuclear_states = set(df_c["Code"].unique())
            years = df_c["Year"].dropna().unique()
            zero_rows = [{"Code": c, "Year": y, val_col: 0.0} for y in years for c in UNIVERSE if c not in nuclear_states]
            if zero_rows:
                df_c = pd.concat([df_c, pd.DataFrame(zero_rows)], ignore_index=True)

        df_c[val_col] = pd.to_numeric(df_c[val_col], errors="coerce")
        df_c = df_c.dropna(subset=["Year", val_col])
        for iso3, yr, val in zip(df_c["Code"], df_c["Year"], df_c[val_col]):
            rows.append({
                "country_code": iso3,
                "indicator_code": code,
                "year": int(yr),
                "value": float(val),
                "source": "OWID",
                "is_projection": False,
            })

    return tidy(pd.DataFrame(rows))

df_owid = cached("owid", fetch_owid, refresh="owid" in REFRESH)
```

    Fetching 6 OWID charts with strict Code-column checking...
      OWID COVID parsed: 125 countries (2020-2022 mean stamped 2022; col='Excess mortality P-scores, 5-year average baseline, all ages', tcol='Day').
      [owid          ]   38944 rows | 250 countries |   6 series

``` python
# 2j. ILOSTAT
ILO_URL = "https://rplumber.ilo.org/data/indicator/?id={ind}&timefrom=2000&format=.csv"

def load_ilo_df(url):
    r = http_get(url, timeout=60)
    if r is not None and r.status_code == 200 and r.text.strip():
        try:
            df = pd.read_csv(io.StringIO(r.text))
        except Exception:
            df = pd.read_csv(io.BytesIO(r.content))
        df.columns = [str(c).lower() for c in df.columns]
        return df
    return None

def _ilo_rows(sub, code_name):
    sub = sub.dropna(subset=["country_code", "time", "obs_value"])
    return [
        {"country_code": c, "indicator_code": code_name, "year": int(float(y)), "value": float(v), "source": "ILO", "is_projection": False}
        for c, y, v in zip(sub["country_code"], sub["time"], sub["obs_value"])
    ]

def fetch_ilostat():
    print("Fetching ILOSTAT indicators...")
    rows = []

    d = load_ilo_df(ILO_URL.format(ind="HOW_TEMP_SEX_ECO_NB_A"))
    if d is not None:
        d = d[d["classif1"].astype(str).eq("ECO_AGGREGATE_TOTAL") & d["sex"].isin(["SEX_M", "SEX_T"])].dropna(subset=["obs_value"]).copy()
        d["country_code"] = to_iso3(d["ref_area"])
        d = d.dropna(subset=["country_code"]).groupby(["country_code", "sex", "time"], as_index=False)["obs_value"].median()
        for sex, name in [("SEX_M", "ILO.HOURS_WEEKLY_MALE"), ("SEX_T", "ILO.HOURS_WEEKLY_TOTAL")]:
            rows += _ilo_rows(d[d["sex"] == sex], name)

    for ind_id, code_name in [
        ("STR_DAYS_ECO_NB_A", "ILO.STRIKES_DAYS_NOT_WORKED"),
        ("STR_TSTR_ECO_NB_A", "ILO.STRIKES_COUNT"),
        ("ILR_CBCT_NOC_RT_A", "ILO.COLLECTIVE_BARGAINING_COVERAGE"),
    ]:
        d = load_ilo_df(ILO_URL.format(ind=ind_id))
        if d is None:
            continue
        if "sex" in d.columns:
            d = d[d["sex"].astype(str).str.upper().isin(["SEX_T", "TOTAL", "T"])]
        if "classif1" in d.columns:
            d = d[d["classif1"].isna() | d["classif1"].astype(str).str.endswith("_TOTAL")]
        d = d.copy()
        d["country_code"] = to_iso3(d["ref_area"])
        rows += _ilo_rows(d, code_name)

    return tidy(pd.DataFrame(rows))

df_ilostat = cached("ilostat", fetch_ilostat, refresh="ilostat" in REFRESH)
```

    Fetching ILOSTAT indicators...

    KOS not found in ISO3
    ANT not found in ISO3
    ANT not found in ISO3

      [ilostat       ]    2299 rows | 137 countries |   5 series

``` python
# 2k. BIS Bulk Files (Total Credit & Policy Rates)
BIS_BULK_URLS = {
    "WS_TC": "https://data.bis.org/static/bulk/WS_TC_csv_flat.zip",
    "WS_CBPOL": "https://data.bis.org/static/bulk/WS_CBPOL_csv_flat.zip",
}

def clean_bis_df(df):
    """Normalize BIS SDMX 'CODE:Description' column headers and cell values to CODE."""
    df.columns = [str(c).split(":")[0].strip() for c in df.columns]
    if "OBS_VALUE" in df.columns:
        df["OBS_VALUE"] = pd.to_numeric(df["OBS_VALUE"], errors="coerce")
    for c in df.columns:
        if c not in ("TIME_PERIOD", "OBS_VALUE") and not pd.api.types.is_numeric_dtype(df[c]):
            if c in ("UNIT_TYPE", "UNIT_MEASURE"):
                df[c + "_LABEL"] = df[c].astype(str)
            df[c] = df[c].astype(str).str.split(":").str[0].str.strip()
    return df

def fetch_bis():
    rows = []
    print("Fetching BIS bulk files...")

    r = http_get(BIS_BULK_URLS["WS_TC"], timeout=90)
    if r is not None and r.status_code == 200:
        with zipfile.ZipFile(io.BytesIO(r.content)) as z:
            csv_fn = [f for f in z.namelist() if f.endswith(".csv")][0]
            df_tc = pd.read_csv(z.open(csv_fn), low_memory=False)
        df_tc = clean_bis_df(df_tc)

        if "UNIT_TYPE" in df_tc.columns:
            mask = df_tc["UNIT_TYPE"].isin(["770", "P"])
            if "UNIT_TYPE_LABEL" in df_tc.columns:
                mask = mask | df_tc["UNIT_TYPE_LABEL"].str.contains("GDP", case=False, na=False)
            df_tc = df_tc[mask].copy()

        if "TC_LENDERS" in df_tc.columns and (df_tc["TC_LENDERS"] == "A").any():
            df_tc = df_tc[df_tc["TC_LENDERS"] == "A"].copy()

        if "TC_ADJUST" in df_tc.columns:
            if (df_tc["TC_ADJUST"] == "A").any():
                df_tc = df_tc[df_tc["TC_ADJUST"] == "A"].copy()
            elif (df_tc["TC_ADJUST"] == "N").any():
                df_tc = df_tc[df_tc["TC_ADJUST"] == "N"].copy()

        cty_col = "BORROWERS_CTY" if "BORROWERS_CTY" in df_tc.columns else "REF_AREA"
        if "VALUATION" in df_tc.columns:
            df_tc["_rk"] = df_tc["VALUATION"].map({"M": 0, "N": 1}).fillna(2)
            df_tc = df_tc.sort_values("_rk").drop_duplicates([cty_col, "TC_BORROWERS", "TIME_PERIOD"]).drop(columns=["_rk"])

        for sector, code_name in [("G", "BIS.TC.G.PCT_GDP"), ("P", "BIS.TC.P.PCT_GDP"), ("N", "BIS.TC.N.PCT_GDP")]:
            sub = df_tc[df_tc["TC_BORROWERS"] == sector].copy()
            if sub.empty:
                continue
            sub = sub.reset_index(drop=True)
            iso = to_iso3(sub[cty_col], src="ISO2")
            sub["country_code"] = iso.values if hasattr(iso, "values") else iso
            sub["year"] = pd.to_numeric(sub["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
            sub = sub.dropna(subset=["country_code", "year", "OBS_VALUE"])
            sub["year"] = sub["year"].astype(int)
            agg = sub.groupby(["country_code", "year"])["OBS_VALUE"].mean().reset_index()
            for _, r_val in agg.iterrows():
                rows.append({
                    "country_code": r_val["country_code"],
                    "indicator_code": code_name,
                    "year": int(r_val["year"]),
                    "value": float(r_val["OBS_VALUE"]),
                    "source": "BIS",
                    "is_projection": False,
                })

    r2 = http_get(BIS_BULK_URLS["WS_CBPOL"], timeout=90)
    if r2 is not None and r2.status_code == 200:
        with zipfile.ZipFile(io.BytesIO(r2.content)) as z:
            csv_fn = [f for f in z.namelist() if f.endswith(".csv")][0]
            df_cb = pd.read_csv(z.open(csv_fn), low_memory=False)
        df_cb = clean_bis_df(df_cb)
        ref_col = "REF_AREA" if "REF_AREA" in df_cb.columns else "BORROWERS_CTY"
        df_cb = df_cb.reset_index(drop=True)
        iso = to_iso3(df_cb[ref_col], src="ISO2")
        df_cb["country_code"] = iso.values if hasattr(iso, "values") else iso
        df_cb["year"] = pd.to_numeric(df_cb["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
        df_cb = df_cb.dropna(subset=["country_code", "year", "OBS_VALUE"])
        df_cb["year"] = df_cb["year"].astype(int)
        df_cb = df_cb.sort_values("TIME_PERIOD")
        agg = df_cb.groupby(["country_code", "year"])["OBS_VALUE"].agg(end="last", avg="mean").reset_index()
        for code_name, col in [("BIS.CBPOL.POLICY_RATE_END", "end"), ("BIS.CBPOL.POLICY_RATE_AVG", "avg")]:
            for _, r_val in agg.iterrows():
                rows.append({
                    "country_code": r_val["country_code"],
                    "indicator_code": code_name,
                    "year": int(r_val["year"]),
                    "value": float(r_val[col]),
                    "source": "BIS",
                    "is_projection": False,
                })

    return tidy(pd.DataFrame(rows))

df_bis = cached("bis", fetch_bis, refresh="bis" in REFRESH)
```

    Fetching BIS bulk files...

    5A not found in ISO2
    5R not found in ISO2
    G2 not found in ISO2
    XM not found in ISO2
    4T not found in ISO2
    XM not found in ISO2
    5A not found in ISO2
    4T not found in ISO2
    5R not found in ISO2
    G2 not found in ISO2
    5A not found in ISO2
    4T not found in ISO2
    5R not found in ISO2
    G2 not found in ISO2
    XM not found in ISO2
    XM not found in ISO2

      [bis           ]    9799 rows |  52 countries |   5 series

``` python
# 2l. World Happiness Report (F-2.4: probe Table 2.1 country-year panel; never default missing year to 2024)
WHR_INDEX_PAGES = [
    "https://worldhappiness.report/data-sharing/",
    "https://www.worldhappiness.report/data-sharing/",
    "https://worldhappiness.report/ed/2024/",
]
WHR_TABLE21_URLS = [
    "https://files.worldhappiness.report/WHR26_Data_Table_2.1.xlsx",
    "https://files.worldhappiness.report/WHR25_Data_Table_2.1.xlsx",
    "https://files.worldhappiness.report/WHR24_Data_Table_2.1.xlsx",
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xls",
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xlsx",
    "https://happiness-report.s3.amazonaws.com/2023/DataForTable2.1WHR2023.xls",
    "https://happiness-report.s3.amazonaws.com/2022/DataForTable2.1.xls",
    "https://files.worldhappiness.report/WHR26_Data_Figure_2.1.xlsx",
    "https://files.worldhappiness.report/WHR25_Data_Figure_2.1v3.xlsx",
    "https://files.worldhappiness.report/WHR24_Data_Figure_2.1.xlsx",
]

def _discover_whr_urls():
    found = []
    for page in WHR_INDEX_PAGES:
        r = http_get(page, timeout=25, tries=1)
        if r is None or r.status_code != 200:
            continue
        links = re.findall(r'href=["\']([^"\']+\.(?:xlsx?|csv))["\']', r.text, flags=re.IGNORECASE)
        for u in links:
            if any(k in u.lower() for k in ("table", "2.1", "panel", "figure")):
                if u.startswith("/"):
                    u = "https://worldhappiness.report" + u
                found.append(u)
    # Order Table 2.1 / panel links first, keeping unique order
    ordered = []
    for u in found + WHR_TABLE21_URLS:
        if u not in ordered:
            ordered.append(u)
    ordered.sort(key=lambda u: (0 if "table" in u.lower() else 1))
    return ordered

def _parse_whr_bytes(content, url):
    if url.lower().endswith(".csv"):
        dfs = [pd.read_csv(io.BytesIO(content))]
    else:
        xl = pd.ExcelFile(io.BytesIO(content))
        dfs = [xl.parse(sheet) for sheet in xl.sheet_names]

    rows = []
    for df_w in dfs:
        col_c = next((c for c in df_w.columns if any(k in str(c).lower() for k in ("country", "entity"))), None)
        col_y = next((c for c in df_w.columns if str(c).lower().strip() == "year"), None)
        if not col_c or not col_y:
            # F-2.4: require explicit real year column; never default missing years to 2024
            continue

        df_w = df_w.copy()
        df_w["country_code"] = to_iso3(df_w[col_c])
        df_w["_year"] = pd.to_numeric(df_w[col_y], errors="coerce")
        df_w = df_w.dropna(subset=["country_code", "_year"])
        df_w = df_w[(df_w["_year"] >= YEAR_FLOOR) & (df_w["_year"] <= 2030)]
        if df_w.empty:
            continue

        for col in df_w.columns:
            col_l = str(col).lower()
            if col in (col_c, col_y, "country_code", "_year"):
                continue
            if any(ex in col_l for ex in ("whisker", "dystopia", "rank", "explained", "standard error", "confidence")):
                continue
            if "ladder" in col_l or "happiness" in col_l or "life evaluation" in col_l:
                code = "WHR.LIFE_LADDER"
            elif "social support" in col_l:
                code = "WHR.SOCIAL_SUPPORT"
            elif "positive affect" in col_l:
                code = "WHR.POSITIVE_AFFECT"
            else:
                continue

            sub = df_w[["country_code", "_year", col]].copy()
            sub[col] = pd.to_numeric(sub[col], errors="coerce")
            sub = sub.dropna(subset=[col])
            for iso3, yr, val in zip(sub["country_code"], sub["_year"], sub[col]):
                rows.append({
                    "country_code": iso3,
                    "indicator_code": code,
                    "year": int(yr),
                    "value": float(val),
                    "source": "WHR",
                    "is_projection": False,
                })
    return pd.DataFrame(rows)

def fetch_whr():
    print("Probing WHR Table 2.1 country-year panel routes (F-2.4)...")
    urls = _discover_whr_urls()
    collected = []
    probe_errors = []

    for url in urls[:15]:
        r = http_get(url, timeout=40, tries=2)
        if r is None or r.status_code != 200 or not r.content:
            st = r.status_code if r is not None else "CONN_ERR"
            probe_errors.append(f"{url} -> HTTP {st}")
            continue
        try:
            df_u = _parse_whr_bytes(r.content, url)
        except Exception as e:
            probe_errors.append(f"{url} -> parse error: {type(e).__name__}")
            continue
        if df_u.empty:
            probe_errors.append(f"{url} -> parsed 0 panel rows (no explicit Year or matching columns)")
            continue
        codes_found = sorted(df_u["indicator_code"].unique())
        yr_min, yr_max = int(df_u["year"].min()), int(df_u["year"].max())
        print(f"  WHR hit {url}: series={codes_found}, years={yr_min}-{yr_max}, rows={len(df_u)}")
        collected.append(df_u)
        if {"WHR.LIFE_LADDER", "WHR.SOCIAL_SUPPORT", "WHR.POSITIVE_AFFECT"} <= set(codes_found) and yr_max >= STALE_BEFORE:
            break

    if not collected:
        msg = "; ".join(probe_errors[:4])
        record_probe("WHR.POSITIVE_AFFECT", urls[0] if urls else WHR_TABLE21_URLS[0], "FAILED", "PROBED_FAILED", msg)
        print(f"  WHR Table 2.1 probe returned 0 panel rows ({msg}).")
        return pd.DataFrame(columns=STD_COLS)

    out = tidy(pd.concat(collected, ignore_index=True))
    out = out.sort_values(["country_code", "indicator_code", "year"]).drop_duplicates(
        ["country_code", "indicator_code", "year"], keep="first"
    )
    if "WHR.POSITIVE_AFFECT" not in set(out["indicator_code"]):
        msg = "; ".join(probe_errors[:4]) or "Table 2.1 panel columns lacked Positive affect"
        record_probe("WHR.POSITIVE_AFFECT", urls[0], "NO_COL", "PROBED_FAILED", msg)
    for c, g in out.groupby("indicator_code"):
        print(f"  WHR {c}: {g['country_code'].nunique()} countries, years {int(g['year'].min())}..{int(g['year'].max())}")
    return out.reset_index(drop=True)

df_whr = cached("whr", fetch_whr, refresh="whr" in REFRESH)
```

    Probing WHR Table 2.1 country-year panel routes (F-2.4)...
      WHR hit https://files.worldhappiness.report/WHR26_Data_Figure_2.1.xlsx: series=['WHR.LIFE_LADDER'], years=2011-2025, rows=2116
      WHR hit https://files.worldhappiness.report/WHR25_Data_Figure_2.1v3.xlsx: series=['WHR.LIFE_LADDER'], years=2011-2024, rows=1969
      WHR WHR.LIFE_LADDER: 165 countries, years 2011..2025
      [whr           ]    2106 rows | 165 countries |   1 series

``` python
# 2m. UNHCR Displacement
UNHCR_API = "https://api.unhcr.org/population/v1/population/"

def fetch_unhcr():
    print("Fetching UNHCR displacement by country of origin...")
    rows = []

    def _to_float(v):
        try:
            return float(v) if v is not None else 0.0
        except (ValueError, TypeError):
            return 0.0

    page = 1
    while True:
        params = {
            "coo_all": "true", "cf_type": "ISO",
            "yearFrom": YEAR_FLOOR, "yearTo": 2025,
            "limit": 1000, "page": page,
        }
        r = http_get(UNHCR_API, params=params, timeout=60)
        if r is None or r.status_code != 200:
            print(f"UNHCR fetch HTTP error: {r.status_code if r is not None else 'CONN_ERR'}")
            break
        js = r.json()
        items = js.get("items", [])
        if not items:
            break
        for item in items:
            iso3 = item.get("coo_iso")
            if iso3 not in UNIVERSE:
                continue
            try:
                y = int(item.get("year"))
            except (ValueError, TypeError):
                continue
            val = _to_float(item.get("refugees")) + _to_float(item.get("asylum_seekers")) + _to_float(item.get("idps"))
            rows.append({
                "country_code": iso3,
                "indicator_code": "UNHCR.DISPLACED_TOTAL",
                "year": y,
                "value": val,
                "source": "UNHCR",
                "is_projection": False,
            })
        max_pages = int(js.get("maxPages", 1) or 1)
        if page >= max_pages:
            break
        page += 1

    out = pd.DataFrame(rows)
    if not out.empty:
        agg = out.groupby(["country_code", "year"])["value"].sum().reset_index()
        agg["indicator_code"] = "UNHCR.DISPLACED_TOTAL"
        agg["source"] = "UNHCR"
        agg["is_projection"] = False
        return tidy(agg)
    return pd.DataFrame(columns=STD_COLS)

df_unhcr = cached("unhcr", fetch_unhcr, refresh="unhcr" in REFRESH)
```

    Fetching UNHCR displacement by country of origin...
      [unhcr         ]    7497 rows | 214 countries |   1 series

``` python
# 2n. World Bank PIP
PIP_URL = "https://api.worldbank.org/pip/v1/pip"

def fetch_pip():
    print("Fetching World Bank PIP...")
    r = http_get(PIP_URL, params={"country": "all", "year": "all", "fill_gaps": "false", "format": "csv"}, timeout=90)
    if r is not None and r.status_code == 200 and len(r.text) > 100:
        df_pip = pd.read_csv(io.StringIO(r.text))
        rows = []
        for col, ind_code in [("gini", "PIP.GINI"), ("decile1", "PIP.DECILE1"), ("decile10", "PIP.DECILE10")]:
            if col in df_pip.columns:
                sub = df_pip.dropna(subset=["country_code", "reporting_year", col]).copy()
                sub["country_code"] = to_iso3(sub["country_code"])
                for iso3, yr, val in zip(sub["country_code"], sub["reporting_year"], sub[col]):
                    rows.append({
                        "country_code": iso3,
                        "indicator_code": ind_code,
                        "year": int(yr),
                        "value": float(val),
                        "source": "WB-PIP",
                        "is_projection": False,
                    })
        return tidy(pd.DataFrame(rows))
    return pd.DataFrame(columns=STD_COLS)

df_pip = cached("pip", fetch_pip, refresh="pip" in REFRESH)
```

    Fetching World Bank PIP...
      [pip           ]    7764 rows | 172 countries |   3 series

``` python
# 2o. OECD NAAG - Net Household Saving Rate
OECD_BASE = "https://sdmx.oecd.org/public/rest/data/"
OECD_FLOWS = ["OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V,1.0", "OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V"]
OECD_MEASURE = "B8NS1M"
OECD_UNIT = "PT_B6N_S1M"

def fetch_oecd():
    print("Fetching OECD household savings rate...")
    key = f"A..{OECD_MEASURE}.{OECD_UNIT}."
    need = {"REF_AREA", "MEASURE", "UNIT_MEASURE", "TIME_PERIOD", "OBS_VALUE"}
    for flow in OECD_FLOWS:
        r = http_get(f"{OECD_BASE}{flow}/{key}", params={"startPeriod": "2000", "format": "csvfile"}, timeout=90, tries=2)
        if r is None or r.status_code != 200 or not r.text.strip():
            continue
        d = pd.read_csv(io.StringIO(r.text))
        if not need <= set(d.columns):
            continue
        d = d[(d["MEASURE"] == OECD_MEASURE) & (d["UNIT_MEASURE"] == OECD_UNIT) & (d["REF_AREA"].isin(UNIVERSE))].copy()
        d["year"] = pd.to_numeric(d["TIME_PERIOD"], errors="coerce")
        d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
        d = d.dropna(subset=["year", "value"])
        if d.empty:
            continue
        out = pd.DataFrame({
            "country_code": d["REF_AREA"].values,
            "indicator_code": "OECD.HH_SAVINGS_RATE",
            "year": d["year"].astype(int).values,
            "value": d["value"].astype(float).values,
            "source": "OECD",
            "is_projection": False,
        })
        return tidy(out)
    return pd.DataFrame(columns=STD_COLS)

df_oecd = cached("oecd", fetch_oecd, refresh="oecd" in REFRESH)
```

    Fetching OECD household savings rate...
      [oecd          ]     850 rows |  35 countries |   1 series

``` python
# 2p. ARWU (Shanghai Ranking)
ARWU_API = "https://www.shanghairanking.com/api/pub/v1/arwu/rank"
ARWU_YEARS = range(2019, 2027)
ARWU_REGION_ALIAS = {
    "Chinese Mainland": "CHN", "Mainland China": "CHN", "Taiwan Region": "TWN",
    "Hong Kong SAR": "HKG", "Macau SAR": "MAC", "Hong Kong": "HKG",
}

def fetch_arwu():
    print("Fetching ARWU rankings...")
    frames = []
    for y in ARWU_YEARS:
        r = http_get(ARWU_API, params={"version": y}, timeout=30)
        if r is None:
            print("  Network offline: stopping remaining ARWU requests.")
            break
        if r.status_code != 200:
            continue
        js = r.json()
        data = js.get("data", js) if isinstance(js, dict) else js
        if isinstance(data, dict):
            data = data.get("rankings", data.get("data", []))
        rows = data if isinstance(data, list) else []
        if not rows:
            continue
        parsed = []
        for r_entry in rows:
            if not isinstance(r_entry, dict):
                continue
            rk_raw = str(r_entry.get("ranking", r_entry.get("rank", "")))
            m = re.match(r"^\s*(\d+)", rk_raw)
            rk = int(m.group(1)) if m else 9999
            rg = r_entry.get("region") or r_entry.get("regionRanking")
            iso3 = ARWU_REGION_ALIAS.get(rg) or to_iso3([rg]).iloc[0]
            if iso3 in UNIVERSE:
                parsed.append({"iso3": iso3, "rank": rk})
        if parsed:
            df_p = pd.DataFrame(parsed)
            for cut, code in [(100, "ARWU.TOP100_COUNT"), (500, "ARWU.TOP500_COUNT")]:
                counts = df_p[df_p["rank"] <= cut].groupby("iso3").size()
                for c in UNIVERSE:
                    frames.append({
                        "country_code": c,
                        "indicator_code": code,
                        "year": y,
                        "value": float(counts.get(c, 0)),
                        "source": "ARWU",
                        "is_projection": False,
                    })
    return tidy(pd.DataFrame(frames))

df_arwu = cached("arwu", fetch_arwu, refresh="arwu" in REFRESH)
```

    Fetching ARWU rankings...

    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Macau
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan
    More than one regular expression match for China-Taiwan

      [arwu          ]    4000 rows | 250 countries |   2 series

``` python
# 2q. Penn World Table 11.0
PWT_VARS = ["rgdpo", "emp", "avh", "rkna"]

def fetch_pwt():
    print("Loading Penn World Table 11.0...")
    doi = "doi:10.34894/FABVLR"
    meta_r = http_get("https://dataverse.nl/api/datasets/:persistentId/", params={"persistentId": doi}, timeout=40)
    if meta_r is None or meta_r.status_code != 200:
        print("PWT metadata fetch failed.")
        return pd.DataFrame(columns=STD_COLS)
    files = meta_r.json().get("data", {}).get("latestVersion", {}).get("files", [])
    cands = []
    for f in files:
        fn = f.get("dataFile", {}).get("filename", f.get("label", ""))
        if re.fullmatch(r"(?i)pwt\d+\.(xlsx|dta)", fn):
            cands.append((0 if fn.lower().endswith("dta") else 1, fn, f["dataFile"]["id"]))
    if not cands:
        print(f"No PWT dataset files found for {doi}")
        return pd.DataFrame(columns=STD_COLS)

    _, fn, fid = sorted(cands)[0]
    r = http_get(f"https://dataverse.nl/api/access/datafile/{fid}", params={"format": "original"}, timeout=120)
    if r is None or r.status_code != 200:
        print("PWT file download failed.")
        return pd.DataFrame(columns=STD_COLS)

    df_pwt = pd.read_stata(io.BytesIO(r.content)) if fn.lower().endswith("dta") else pd.read_excel(io.BytesIO(r.content), sheet_name="Data")
    df_pwt.columns = df_pwt.columns.str.lower()
    df_pwt["country_code"] = to_iso3(df_pwt["countrycode"])
    df_pwt = df_pwt[df_pwt["country_code"].isin(UNIVERSE)]

    m = pd.melt(df_pwt, id_vars=["country_code", "year"], value_vars=[v for v in PWT_VARS if v in df_pwt.columns], var_name="indicator_code", value_name="value")
    m["indicator_code"] = "PWT." + m["indicator_code"].str.upper()
    out = tidy(m, source="PWT")

    extra = []
    for iso3, g in out.groupby("country_code"):
        w = g.pivot_table(index="year", columns="indicator_code", values="value", aggfunc="first").sort_index()
        if {"PWT.RGDPO", "PWT.EMP"} <= set(w.columns):
            s = (w["PWT.RGDPO"] / w["PWT.EMP"] * 1e6).dropna()
            for y, val in s.items():
                extra.append({"country_code": iso3, "indicator_code": "PWT.RGDPO_PER_WORKER", "year": int(y), "value": float(val), "source": "PWT", "is_projection": False})
        if "PWT.RKNA" in w.columns:
            s = (w["PWT.RKNA"].pct_change() * 100.0).dropna()
            for y, val in s.items():
                extra.append({"country_code": iso3, "indicator_code": "PWT.RKNA_GROWTH", "year": int(y), "value": float(val), "source": "PWT", "is_projection": False})
    if extra:
        out = pd.concat([out, pd.DataFrame(extra)], ignore_index=True)
    return tidy(out)

df_pwt = cached("pwt", fetch_pwt, refresh="pwt" in REFRESH)
```

    Loading Penn World Table 11.0...
      [pwt           ]   52185 rows | 185 countries |   6 series

``` python
# 2r. World Inequality Database bulk download
WID_URL = "https://wid.world/bulk_download/wid_all_data.zip"
WID_SERIES = {
    ("sptinc992j", "p99p100"): "WID.TOP1_INCOME", ("sptinc992j", "p90p100"): "WID.TOP10_INCOME",
    ("shweal992j", "p99p100"): "WID.TOP1_WEALTH", ("shweal992j", "p90p100"): "WID.TOP10_WEALTH",
}

def fetch_wid():
    path = RAW_DIR / "wid" / "wid_all_data.zip"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists():
        print("  downloading WID bulk zip (~900 MB)...")
        try:
            with requests.get(WID_URL, stream=True, timeout=300, headers=UA) as r:
                if r.status_code != 200:
                    print(f"  WID download HTTP {r.status_code}")
                    return pd.DataFrame(columns=STD_COLS)
                done = 0
                with open(path, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
                        done += len(chunk)
                        if done % (200 << 20) < (1 << 20):
                            print(f"    {done >> 20} MB")
        except requests.RequestException as e:
            print(f"  WID download failed: {e}")
            return pd.DataFrame(columns=STD_COLS)

    z = zipfile.ZipFile(path)
    members = {}
    for n in z.namelist():
        m = re.match(r"^(?:.*/)?WID_data_([A-Z]{2})\.csv$", n)
        if m:
            members[m.group(1)] = n
    iso3 = dict(zip(members, to_iso3(list(members), src="ISO2").tolist()))
    wanted_vars = {v for v, _ in WID_SERIES}
    wanted_pcts = {p for _, p in WID_SERIES}
    rows = []
    for a2, name in members.items():
        c = iso3.get(a2)
        if not c or c not in UNIVERSE:
            continue
        d = pd.read_csv(z.open(name), sep=";", usecols=["variable", "percentile", "year", "value"], dtype={"variable": str, "percentile": str})
        d = d[d["variable"].isin(wanted_vars) & d["percentile"].isin(wanted_pcts)]
        for (v, p), code in WID_SERIES.items():
            s = d[(d["variable"] == v) & (d["percentile"] == p)]
            rows += [{"country_code": c, "indicator_code": code, "year": int(y), "value": float(x), "source": "WID", "is_projection": False}
                     for y, x in zip(s["year"], s["value"])]
    return tidy(pd.DataFrame(rows))

df_wid = cached("wid", fetch_wid, refresh="wid" in REFRESH)
```

      downloading WID bulk zip (~900 MB)...
        200 MB
        400 MB
        600 MB

    CS not found in ISO2
    DD not found in ISO2
    KS not found in ISO2
    SU not found in ISO2
    YU not found in ISO2
    ZZ not found in ISO2
    AN not found in ISO2
    XC not found in ISO2
    XE not found in ISO2
    XI not found in ISO2

      [wid           ]   45070 rows | 215 countries |   4 series

``` python
# 2s. WHO Global Health Observatory: UHC service coverage index (SDG 3.8.1)
def fetch_who_uhc():
    r = http_get("https://ghoapi.azureedge.net/api/UHC_INDEX_REPORTED", params={"$filter": "SpatialDimType eq 'COUNTRY'"}, timeout=90)
    if r is None or r.status_code != 200:
        print(f"  WHO GHO: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    d = pd.DataFrame(r.json().get("value", []))
    if d.empty:
        return pd.DataFrame(columns=STD_COLS)
    d = d[d["Dim1"].isna()] if "Dim1" in d.columns else d
    d = d.assign(value=pd.to_numeric(d["NumericValue"], errors="coerce")).dropna(subset=["value"])
    return tidy(pd.DataFrame({
        "country_code": d["SpatialDim"],
        "indicator_code": "SH.UHC.SRVS.CV.XD",
        "year": d["TimeDim"].astype(int),
        "value": d["value"],
        "source": "WHO-GHO",
        "is_projection": False,
    }))

df_who = cached("who", fetch_who_uhc, refresh="who" in REFRESH)
```

      [who           ]    4680 rows | 195 countries |   1 series

``` python
# 2t. OECD Labour-Market Indicators
def _oecd_csv(flow, start="1985"):
    r = http_get(f"https://sdmx.oecd.org/public/rest/data/{flow}/all", params={"startPeriod": start, "format": "csvfile"}, timeout=120)
    if r is None or r.status_code != 200:
        print(f"  OECD {flow}: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return None
    return pd.read_csv(io.StringIO(r.text)).dropna(subset=["OBS_VALUE"])

def _oecd_rows(d, code):
    return [{"country_code": c, "indicator_code": code, "year": int(y), "value": float(v), "source": "OECD", "is_projection": False}
            for c, y, v in zip(d["REF_AREA"], d["TIME_PERIOD"], d["OBS_VALUE"])]

def fetch_oecd_labour():
    rows = []
    d = _oecd_csv("OECD.ELS.JAI,DSD_EPL@DF_EPL")
    if d is not None:
        rows += _oecd_rows(d[d["MEASURE"] == "EPL_OV"], "OECD.EPL")
    d = _oecd_csv("OECD.ELS.SAE,DSD_EARNINGS@MIN2AVE", start="1990")
    if d is not None:
        rows += _oecd_rows(d[d["AGGREGATION_OPERATION"] == "MEDIAN"], "OECD.MIN_WAGE_RATIO")
    d = _oecd_csv("OECD.ELS.SAE,DSD_DUR@DF_DUR_I")
    if d is not None:
        rows += _oecd_rows(d[(d["SEX"] == "_T") & (d["AGE"] == "_T") & (d["DURATION"] == "Y_GE1")], "OECD.UNEMP_LONGTERM_SHARE")
    return tidy(pd.DataFrame(rows))

df_oecd_lab = cached("oecd_lab", fetch_oecd_labour, refresh="oecd_lab" in REFRESH)
```

      [oecd_lab      ]    6156 rows |  75 countries |   3 series

``` python
# 2u. BIS Bulk Files (LBS banking claims, international debt securities, OTC FX turnover & currency shares)
BIS_FILES_DIR = RAW_DIR / "bis_probe"

def _bis_zip(flow):
    path = BIS_FILES_DIR / f"{flow}.zip"
    if not path.exists():
        BIS_FILES_DIR.mkdir(parents=True, exist_ok=True)
        print(f"  downloading {flow} ...")
        try:
            with requests.get(f"https://data.bis.org/static/bulk/{flow}_csv_flat.zip", stream=True, timeout=300, headers=UA) as r:
                if r.status_code != 200:
                    print(f"  BIS {flow}: HTTP {r.status_code}")
                    return None
                with open(path, "wb") as f:
                    for chunk in r.iter_content(1 << 20):
                        f.write(chunk)
        except requests.RequestException as e:
            print(f"  BIS {flow} failed: {e}")
            return None
    return path

def _bis_chunks(path, chunk=1_000_000):
    if path is None or not Path(path).exists():
        return
    z = zipfile.ZipFile(path)
    name = [n for n in z.namelist() if n.endswith(".csv")][0]
    for ch in pd.read_csv(z.open(name), dtype=str, chunksize=chunk, low_memory=False):
        ch.columns = [str(c).split(":")[0].strip() for c in ch.columns]
        yield ch

def _is(df, col, code):
    return df[col].str.startswith(code + ":", na=False)

def _code(series):
    return series.str.split(":").str[0].str.strip()

BIS_CCY_COUNTRY = {
    "USD": "USA", "JPY": "JPN", "GBP": "GBR", "CHF": "CHE", "CAD": "CAN", "AUD": "AUS", "SEK": "SWE", "NOK": "NOR", "DKK": "DNK",
    "NZD": "NZL", "CNY": "CHN", "HKD": "HKG", "SGD": "SGP", "KRW": "KOR", "INR": "IND", "MXN": "MEX", "BRL": "BRA", "RUB": "RUS",
    "ZAR": "ZAF", "TRY": "TUR", "PLN": "POL", "CZK": "CZE", "HUF": "HUN", "ILS": "ISR", "THB": "THA", "IDR": "IDN", "TWD": "TWN",
    "MYR": "MYS", "PHP": "PHL", "CLP": "CHL", "COP": "COL", "ARS": "ARG", "SAR": "SAU", "AED": "ARE", "RON": "ROU", "ISK": "ISL", "PEN": "PER",
}

def _share_rows(code, shares):
    out = []
    euro = globals().get("EURO_AREA", set())
    for y, g in shares.groupby("year"):
        by_country = {BIS_CCY_COUNTRY[c]: s for c, s in zip(g["ccy"], g["share"]) if c in BIS_CCY_COUNTRY}
        for c in UNIVERSE:
            if c in by_country:
                out.append({"country_code": c, "indicator_code": code, "year": int(y), "value": float(by_country[c]), "source": "BIS", "is_projection": False})
            elif c not in euro:
                out.append({"country_code": c, "indicator_code": code, "year": int(y), "value": 0.0, "source": "BIS", "is_projection": False})
    return out

def fetch_bis_fin():
    rows = []

    parts = []
    for ch in _bis_chunks(_bis_zip("WS_LBS_D_PUB")):
        ch = ch[_is(ch, "L_MEASURE", "S") & ch["TIME_PERIOD"].str.endswith("Q4", na=False)]
        for col, code in [("L_POSITION", "C"), ("L_INSTR", "A"), ("L_DENOM", "TO1"), ("L_CURR_TYPE", "A"), ("L_PARENT_CTY", "5J"),
                          ("L_REP_BANK_TYPE", "A"), ("L_CP_SECTOR", "A"), ("L_CP_COUNTRY", "5J"), ("L_POS_TYPE", "N")]:
            ch = ch[_is(ch, col, code)]
        if len(ch):
            parts.append(pd.DataFrame({"rep": _code(ch["L_REP_CTY"]), "year": ch["TIME_PERIOD"].str[:4].astype(int), "value": pd.to_numeric(ch["OBS_VALUE"], errors="coerce")}))
    if parts:
        d = pd.concat(parts).dropna(subset=["value"])
        d = d[d["rep"] != "5A"]
        d["country_code"] = to_iso3(d["rep"], src="ISO2").values
        rows += [{"country_code": c, "indicator_code": "BIS.LBS.CROSSBORDER_CLAIMS", "year": y, "value": v, "source": "BIS", "is_projection": False}
                 for c, y, v in zip(d["country_code"], d["year"], d["value"]) if c]

    parts, legs = [], []
    for ch in _bis_chunks(_bis_zip("WS_DER_OTC_TOV")):
        for col, code in [("DER_RISK", "B"), ("DER_INSTR", "A"), ("DER_SECTOR_CPY", "A"), ("DER_CPC", "5J"), ("DER_SECTOR_UDL", "A"),
                          ("DER_ISSUE_MAT", "A"), ("DER_RATING", "A"), ("DER_EX_METHOD", "3"), ("DER_CURR_LEG2", "TO1")]:
            ch = ch[_is(ch, col, code)]
        if ch.empty:
            continue
        g = ch[_is(ch, "DER_REP_CTY", "5J") & _is(ch, "DER_BASIS", "C")]
        if len(g):
            legs.append(pd.DataFrame({"ccy": _code(g["DER_CURR_LEG1"]), "year": g["TIME_PERIOD"].str[:4].astype(int), "value": pd.to_numeric(g["OBS_VALUE"], errors="coerce")}))
        c = ch[_is(ch, "DER_CURR_LEG1", "TO1")]
        if len(c):
            parts.append(pd.DataFrame({"rep": _code(c["DER_REP_CTY"]), "basis": _code(c["DER_BASIS"]), "year": c["TIME_PERIOD"].str[:4].astype(int),
                                       "value": pd.to_numeric(c["OBS_VALUE"], errors="coerce")}))
    if parts:
        d = pd.concat(parts).dropna(subset=["value"])
        d = d[d["rep"] != "5J"]
        d["pref"] = d["basis"].map({"C": 0, "B": 1, "A": 2}).fillna(3)
        d = d.sort_values("pref").drop_duplicates(["rep", "year"])
        d["country_code"] = to_iso3(d["rep"], src="ISO2").values
        rows += [{"country_code": c, "indicator_code": "BIS.FX_TURNOVER_VALUE", "year": y, "value": v, "source": "BIS", "is_projection": False}
                 for c, y, v in zip(d["country_code"], d["year"], d["value"]) if c]
    if legs:
        d = pd.concat(legs).dropna(subset=["value"]).drop_duplicates(["ccy", "year"])
        tot = d[d["ccy"] == "TO1"].set_index("year")["value"]
        sh = d[d["ccy"].isin(BIS_CCY_COUNTRY)].copy()
        sh["share"] = sh["value"] / (2 * sh["year"].map(tot))
        rows += _share_rows("BIS.FX_TURNOVER_SHARE", sh.dropna(subset=["share"])[["year", "ccy", "share"]])

    res_parts, cur_parts = [], []
    for ch in _bis_chunks(_bis_zip("WS_DEBT_SEC2_PUB")):
        ch = ch[ch["TIME_PERIOD"].str.endswith("Q4", na=False) & _is(ch, "MEASURE", "I")]
        for col, code in [("ISSUER_BUS_IMM", "1"), ("ISSUER_BUS_ULT", "1"), ("ISSUE_OR_MAT", "A"), ("ISSUE_RE_MAT", "A"), ("ISSUE_RATE", "A"), ("ISSUER_NAT", "3P")]:
            ch = ch[_is(ch, col, code)]
        if ch.empty:
            continue
        cur = _code(ch["ISSUE_CUR"])
        a = ch[(cur == "TO1") & _is(ch, "ISSUE_CUR_GROUP", "A")]
        if len(a):
            res_parts.append(pd.DataFrame({"res": _code(a["ISSUER_RES"]), "year": a["TIME_PERIOD"].str[:4].astype(int), "value": pd.to_numeric(a["OBS_VALUE"], errors="coerce")}))
        g = ch[_is(ch, "ISSUER_RES", "3P")]
        g = g[_code(g["ISSUE_CUR"]).isin(set(BIS_CCY_COUNTRY) | {"TO1", "EU1"})]
        if len(g):
            cur_parts.append(pd.DataFrame({"ccy": _code(g["ISSUE_CUR"]), "grp": _code(g["ISSUE_CUR_GROUP"]), "year": g["TIME_PERIOD"].str[:4].astype(int),
                                           "value": pd.to_numeric(g["OBS_VALUE"], errors="coerce")}))
    if res_parts:
        d = pd.concat(res_parts).dropna(subset=["value"])
        d = d[d["res"] != "3P"]
        d["country_code"] = to_iso3(d["res"], src="ISO2").values
        rows += [{"country_code": c, "indicator_code": "BIS.DEBT_SEC.OUTSTANDING", "year": y, "value": v, "source": "BIS", "is_projection": False}
                 for c, y, v in zip(d["country_code"], d["year"], d["value"]) if c]
    if cur_parts:
        d = pd.concat(cur_parts).dropna(subset=["value"])
        d["pref"] = d["grp"].map({"A": 0, "F": 1, "D": 2}).fillna(3)
        d = d.sort_values("pref").drop_duplicates(["ccy", "year"])
        tot = d[d["ccy"] == "TO1"].set_index("year")["value"]
        sh = d[d["ccy"].isin(BIS_CCY_COUNTRY)].copy()
        sh["share"] = sh["value"] / sh["year"].map(tot)
        rows += _share_rows("BIS.INTL_DEBT_CCY_SHARE", sh.dropna(subset=["share"])[["year", "ccy", "share"]])

    return tidy(pd.DataFrame(rows))

df_bis_fin = cached("bis_fin", fetch_bis_fin, refresh="bis_fin" in REFRESH)
```

      downloading WS_LBS_D_PUB ...
      BIS WS_LBS_D_PUB failed: ('Connection broken: IncompleteRead(283584300 bytes read, 82006595 more expected)', IncompleteRead(283584300 bytes read, 82006595 more expected))
      downloading WS_DER_OTC_TOV ...
      downloading WS_DEBT_SEC2_PUB ...
      BIS WS_DEBT_SEC2_PUB failed: HTTPSConnectionPool(host='data.bis.org', port=443): Read timed out.
      [bis_fin       ]    3564 rows | 248 countries |   2 series

``` python
# 2v. UNDP Human Development Report (F-6.1: Mean & Expected Years of Schooling)
HDR_URL = "https://hdr.undp.org/sites/default/files/2025_HDR/HDR25_Composite_indices_complete_time_series.csv"

def fetch_hdr():
    print("Fetching UNDP HDR composite time series (F-6.1)...")
    r = http_get(HDR_URL, timeout=60)
    if r is None or r.status_code != 200 or not r.content:
        st = r.status_code if r is not None else "CONN_ERR"
        record_probe("HDR.MYS", HDR_URL, st, "PROBED_FAILED", f"HTTP {st}")
        return pd.DataFrame(columns=STD_COLS)
    d = pd.read_csv(io.BytesIO(r.content), encoding="latin-1", low_memory=False)
    iso_col = next((c for c in d.columns if str(c).lower() == "iso3"), None)
    if iso_col is None:
        print(f"  HDR missing iso3 column (cols={list(d.columns[:10])})")
        return pd.DataFrame(columns=STD_COLS)
    d = d[d[iso_col].isin(UNIVERSE)].copy()

    frames = []
    for prefix, ind_code in [("mys_", "HDR.MYS"), ("eys_", "HDR.EYS")]:
        cols = [c for c in d.columns if re.fullmatch(rf"{prefix}\d{{4}}", str(c))]
        if not cols:
            continue
        m = pd.melt(d, id_vars=[iso_col], value_vars=cols, var_name="year", value_name="value")
        m["year"] = m["year"].str.replace(prefix, "", regex=False).astype(int)
        m["country_code"] = m[iso_col]
        m["indicator_code"] = ind_code
        frames.append(tidy(m, source="UNDP-HDR"))

    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)

df_hdr = cached("hdr", fetch_hdr, refresh="hdr" in REFRESH)

# Verify Spearman agreement with BAR.SCHL.25UP in 2000, 2005, 2010 (F-6.1)
if not df_hdr.empty and not df_wb_edstats.empty:
    _bl = df_wb_edstats[df_wb_edstats["indicator_code"] == "BAR.SCHL.25UP"]
    for _hdr_code in ("HDR.MYS", "HDR.EYS"):
        _hd = df_hdr[df_hdr["indicator_code"] == _hdr_code]
        ag_strs = []
        for _y in (2000, 2005, 2010):
            _m = _bl[_bl["year"] == _y][["country_code", "value"]].merge(
                _hd[_hd["year"] == _y][["country_code", "value"]], on="country_code", suffixes=("_bl", "_hdr")
            ).dropna()
            if len(_m) >= 10:
                _rho = spearmanr(_m["value_bl"], _m["value_hdr"])[0]
                ag_strs.append(f"{_y}: rho={_rho:.3f} (n={len(_m)})")
        print(f"  Agreement {_hdr_code} vs BAR.SCHL.25UP -> " + (", ".join(ag_strs) or "insufficient overlap"))
```

    Fetching UNDP HDR composite time series (F-6.1)...
      [hdr           ]   12391 rows | 195 countries |   2 series

``` python
# 2w. UNCTAD Liner Shipping Connectivity Index (F-6.2)
UNCTAD_LSCI_URL = "https://unctadstat-api.unctad.org/bulkdownload/US.LSCI/US_LSCI"

def fetch_unctad():
    print("Fetching UNCTAD Liner Shipping Connectivity Index (F-6.2)...")
    r = http_get(UNCTAD_LSCI_URL, timeout=60)
    if r is None or r.status_code != 200 or not r.content:
        st = r.status_code if r is not None else "CONN_ERR"
        record_probe("UNCTAD.LSCI", UNCTAD_LSCI_URL, st, "PROBED_FAILED", f"HTTP {st}")
        return pd.DataFrame(columns=STD_COLS)

    raw_bytes = r.content
    df_u = None
    if raw_bytes[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as z:
            csv_fn = next((n for n in z.namelist() if n.lower().endswith(".csv")), None)
            if csv_fn:
                df_u = pd.read_csv(z.open(csv_fn), low_memory=False)
    elif raw_bytes[:2] == b"\x1f\x8b":
        df_u = pd.read_csv(io.BytesIO(gzip.decompress(raw_bytes)), low_memory=False)
    else:
        df_u = pd.read_csv(io.BytesIO(raw_bytes), low_memory=False)

    if df_u is None or df_u.empty:
        record_probe("UNCTAD.LSCI", UNCTAD_LSCI_URL, r.status_code, "PROBED_FAILED", "Unrecognized/empty archive")
        return pd.DataFrame(columns=STD_COLS)

    cols_l = {c.lower(): c for c in df_u.columns}
    eco_col = next((cols_l[k] for k in ("economy_label", "economy label", "economy", "country") if k in cols_l), None)
    if eco_col is None:
        eco_col = next((c for c in df_u.columns if "econ" in c.lower() or "countr" in c.lower()), None)
    yr_col = next((cols_l[k] for k in ("quarter_label", "quarter", "year", "period", "time_period") if k in cols_l), None)
    if yr_col is None:
        yr_col = next((c for c in df_u.columns if any(k in c.lower() for k in ("quarter", "year", "period", "time"))), None)
    val_col = next((cols_l[k] for k in ("index_value", "value", "lsci", "obs_value") if k in cols_l), None)
    if val_col is None:
        # Pick numeric column that is not code/year
        num_cands = [c for c in df_u.columns if pd.api.types.is_numeric_dtype(df_u[c]) and c not in (eco_col, yr_col)
                     and "code" not in c.lower() and "id" not in c.lower()]
        val_col = num_cands[-1] if num_cands else None

    if not eco_col or not yr_col or not val_col:
        print(f"  UNCTAD LSCI schema unrecognized: cols={list(df_u.columns)}")
        record_probe("UNCTAD.LSCI", UNCTAD_LSCI_URL, r.status_code, "PROBED_FAILED", f"cols={list(df_u.columns)}")
        return pd.DataFrame(columns=STD_COLS)

    # Filter to total/all-ports series if a sub-dimension column exists
    for subcol in df_u.columns:
        if subcol not in (eco_col, yr_col, val_col) and "series" in subcol.lower():
            uniq = df_u[subcol].dropna().unique()
            if len(uniq) > 1:
                tot = [u for u in uniq if "total" in str(u).lower() or "lsci" in str(u).lower()]
                if tot:
                    df_u = df_u[df_u[subcol] == tot[0]]

    df_u = df_u[[eco_col, yr_col, val_col]].copy()
    df_u["year"] = pd.to_numeric(df_u[yr_col].astype(str).str.extract(r"(\d{4})")[0], errors="coerce")
    df_u["value"] = pd.to_numeric(df_u[val_col], errors="coerce")
    df_u = df_u.dropna(subset=["year", "value"])
    df_u["country_code"] = to_iso3(df_u[eco_col])
    df_u = df_u[df_u["country_code"].isin(UNIVERSE)]
    agg = df_u.groupby(["country_code", "year"], as_index=False)["value"].mean()
    agg["indicator_code"] = "UNCTAD.LSCI"
    agg["source"] = "UNCTAD"
    agg["is_projection"] = False
    out = tidy(agg)
    if not out.empty:
        print(f"  UNCTAD.LSCI parsed: {out['country_code'].nunique()} countries, years {int(out['year'].min())}..{int(out['year'].max())}")
    return out

df_unctad = cached("unctad", fetch_unctad, refresh="unctad" in REFRESH)
```

    Fetching UNCTAD Liner Shipping Connectivity Index (F-6.2)...
    WARNING: fetch failed for unctad: 'utf-8' codec can't decode byte 0xbc in position 2: invalid start byte
    WARNING:   [unctad        ]       0 rows |   0 countries |   0 series -> 0 ROWS RECEIVED!

``` python
# 2x. Indebtedness Specialized DB Probes (F-6.3: WB QEDS/JEDH db 22/23/54 & IMF MFS_IR/IIP)
def fetch_wb_debt():
    print("Probing WB specialized debt DBs (22 QEDS SDDS, 23 QEDS GDDS, 54 JEDH) (F-6.3)...")
    frames = []
    # 1. QEDS Gross External Debt Total USD (quarterly -> latest Q4/available quarter per year)
    for db_id, label in [(22, "WB-QEDS-SDDS"), (23, "WB-QEDS-GDDS")]:
        url = f"https://api.worldbank.org/v2/country/all/indicator/DT.DOD.DECT.CD.AR.US"
        r = http_get(url, params={"source": db_id, "format": "json", "per_page": 20000, "date": "2000Q1:2025Q4"}, timeout=45, tries=2)
        if r is not None and r.status_code == 200:
            try:
                js = r.json()
                if isinstance(js, list) and len(js) > 1 and js[1]:
                    recs = []
                    for rec in js[1]:
                        iso3 = rec.get("countryiso3code")
                        val = rec.get("value")
                        dt_s = str(rec.get("date", ""))
                        if iso3 in UNIVERSE and val is not None and len(dt_s) >= 4:
                            recs.append({"country_code": iso3, "period": dt_s, "year": int(dt_s[:4]), "value": float(val)})
                    if recs:
                        d = pd.DataFrame(recs).sort_values("period").groupby(["country_code", "year"], as_index=False).last()
                        d["indicator_code"] = "WB.QEDS.EXT_DEBT_USD"
                        d["source"] = label
                        d["is_projection"] = False
                        frames.append(tidy(d))
                        print(f"  {label}: {d['country_code'].nunique()} countries, max year {int(d['year'].max())}")
            except Exception as e:
                print(f"  {label} parse note: {e}")

    # 2. Bounded metadata probe of WB DB 54 (JEDH) for any external debt % GDP indicator
    r54 = http_get("https://api.worldbank.org/v2/sources/54/indicators", params={"format": "json", "per_page": 50}, timeout=30, tries=1)
    if r54 is not None and r54.status_code == 200:
        try:
            js54 = r54.json()
            inds = js54[1] if isinstance(js54, list) and len(js54) > 1 and js54[1] else []
            pct_ids = [x["id"] for x in inds if "gdp" in str(x.get("name", "")).lower() or "pct" in str(x.get("name", "")).lower()]
            print(f"  WB DB 54 (JEDH) catalog: {len(inds)} indicators, GDP-scaled matches={pct_ids[:5]}")
        except Exception:
            pass

    if not frames:
        record_probe("WB.QEDS.EXT_DEBT_USD", "https://api.worldbank.org/v2/sources/22", "EMPTY", "PROBED_FAILED", "No QEDS/JEDH rows returned")
        return pd.DataFrame(columns=STD_COLS)
    out = pd.concat(frames, ignore_index=True).drop_duplicates(["country_code", "indicator_code", "year"], keep="first")
    return tidy(out)

def fetch_imf_fin():
    print("Probing IMF SDMX catalogue for MFS_IR and IIP (F-6.3)...")
    rows = []

    # 1. Bounded check of IMF SDMX 2.1 dataflow catalog
    cat_r = http_get("https://api.imf.org/external/sdmx/2.1/dataflow/all", timeout=30, tries=1)
    if cat_r is not None and cat_r.status_code == 200:
        has_mfs = "MFS_IR" in cat_r.text
        has_iip = "IIP" in cat_r.text
        print(f"  IMF SDMX catalog HTTP 200 (MFS_IR={has_mfs}, IIP={has_iip})")
    else:
        print(f"  IMF SDMX catalog HTTP {cat_r.status_code if cat_r is not None else 'CONN_ERR'}")

    # 2. Bounded probe of IMF MFS_IR (SDMX 3.0 CSV)
    mfs_url = f"{IMF_API}/IMF.STA/MFS_IR/~/*.A"
    r_mfs = http_get(mfs_url, headers={"Accept": "text/csv"}, params={"startPeriod": "2010"}, timeout=45, tries=2)
    if r_mfs is not None and r_mfs.status_code == 200 and r_mfs.text.strip():
        d = pd.read_csv(io.StringIO(r_mfs.text), low_memory=False)
        geo = next((c for c in ("COUNTRY", "REF_AREA") if c in d.columns), None)
        ind_c = next((c for c in ("INDICATOR", "SERIES_CODE") if c in d.columns), None)
        if geo and ind_c and "TIME_PERIOD" in d.columns and "OBS_VALUE" in d.columns:
            d = d[d[geo].isin(UNIVERSE)].copy()
            d["year"] = pd.to_numeric(d["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
            d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
            d = d.dropna(subset=["year", "value"])
            # Match monetary policy rate and commercial lending rate indicator codes/labels
            ind_str = d[ind_c].astype(str)
            for pattern, target_code in [
                (r"FPOLM|MPOL|POLICY", "IMF.MFS_IR_POLICY_RATE"),
                (r"FILR|LEND", "IMF.MFS_IR_LENDING_RATE"),
            ]:
                sub = d[ind_str.str.contains(pattern, case=False, regex=True)]
                if not sub.empty:
                    # Pick most populated sub-indicator to keep units consistent
                    top_ind = sub[ind_c].value_counts().index[0]
                    sub = sub[sub[ind_c] == top_ind].groupby([geo, "year"], as_index=False)["value"].mean()
                    for iso3, yr, val in zip(sub[geo], sub["year"], sub["value"]):
                        rows.append({
                            "country_code": iso3, "indicator_code": target_code,
                            "year": int(yr), "value": float(val), "source": "IMF-MFS_IR", "is_projection": False,
                        })
                    print(f"  {target_code} ({top_ind}): {sub[geo].nunique()} countries, max year {int(sub['year'].max())}")
    else:
        st = r_mfs.status_code if r_mfs is not None else "CONN_ERR"
        print(f"  IMF MFS_IR probe HTTP {st} ({mfs_url})")
        record_probe("IMF.MFS_IR_LENDING_RATE", mfs_url, st, "PROBED_FAILED", f"HTTP {st}")

    # 3. Bounded probe of IMF IIP (net IIP % GDP if available)
    iip_url = f"{IMF_API}/IMF.STA/IIP/~/*.A"
    r_iip = http_get(iip_url, headers={"Accept": "text/csv"}, params={"startPeriod": "2010"}, timeout=45, tries=1)
    if r_iip is not None and r_iip.status_code == 200 and r_iip.text.strip():
        d_iip = pd.read_csv(io.StringIO(r_iip.text), low_memory=False)
        print(f"  IMF IIP probe HTTP 200: {len(d_iip)} rows, cols={list(d_iip.columns[:8])}")
    else:
        st = r_iip.status_code if r_iip is not None else "CONN_ERR"
        print(f"  IMF IIP probe HTTP {st} ({iip_url})")

    return tidy(pd.DataFrame(rows))

df_wb_debt = cached("wb_debt", fetch_wb_debt, refresh="wb_debt" in REFRESH)
df_imf_fin = cached("imf_fin", fetch_imf_fin, refresh="imf_fin" in REFRESH)
```

    Probing WB specialized debt DBs (22 QEDS SDDS, 23 QEDS GDDS, 54 JEDH) (F-6.3)...
      WB DB 54 (JEDH) catalog: 28 indicators, GDP-scaled matches=[]
    WARNING: fetch for wb_debt returned empty dataframe.
    WARNING:   [wb_debt       ]       0 rows |   0 countries |   0 series -> 0 ROWS RECEIVED!
    Probing IMF SDMX catalogue for MFS_IR and IIP (F-6.3)...
      IMF SDMX catalog HTTP 200 (MFS_IR=True, IIP=True)
      IMF IIP probe HTTP 200: 1 rows, cols=['STRUCTURE[;]', 'STRUCTURE_ID', 'ACTION', 'COUNTRY', 'BOP_ACCOUNTING_ENTRY', 'INDICATOR', 'UNIT', 'FREQUENCY']
    WARNING: fetch for imf_fin returned empty dataframe.
    WARNING:   [imf_fin       ]       0 rows |   0 countries |   0 series -> 0 ROWS RECEIVED!

``` python
# 2y. Targeted Recurring Open-Data Probes (F-6.4: WIPO GII, OECD SDMX retire/hours, PISA 2022/2025 + UNESCO UIS)
def fetch_open_probes():
    print("Running bounded open-data probes (F-6.4)...")
    rows = []

    # (a) WIPO GII annual TIND spreadsheets (1 bounded check per vintage)
    gii_urls = [
        (2025, "https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx"),
        (2024, "https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx"),
    ]
    gii_hit = False
    gii_errs = []
    for yr, url in gii_urls:
        r = http_get(url, timeout=40, tries=1)
        if r is None or r.status_code != 200 or not r.content:
            st = r.status_code if r is not None else "CONN_ERR"
            gii_errs.append(f"{url} -> HTTP {st}")
            continue
        try:
            xl = pd.ExcelFile(io.BytesIO(r.content))
            for sheet in xl.sheet_names[:5]:
                df_g = xl.parse(sheet)
                cols_s = [str(c).lower() for c in df_g.columns]
                eco_c = next((c for c in df_g.columns if any(k in str(c).lower() for k in ("economy", "country"))), None)
                scr_c = next((c for c in df_g.columns if "score" in str(c).lower() or "gii" in str(c).lower()), None)
                if eco_c and scr_c:
                    df_g["country_code"] = to_iso3(df_g[eco_c])
                    df_g["val"] = pd.to_numeric(df_g[scr_c], errors="coerce")
                    sub = df_g.dropna(subset=["country_code", "val"])
                    sub = sub[sub["country_code"].isin(UNIVERSE)]
                    if len(sub) >= 30:
                        for c, v in zip(sub["country_code"], sub["val"]):
                            rows.append({"country_code": c, "indicator_code": "WIPO.GII_SCORE", "year": yr,
                                         "value": float(v), "source": "WIPO-GII", "is_projection": False})
                        gii_hit = True
                        print(f"  WIPO GII {yr} parsed: {len(sub)} countries from {url}")
                        break
        except Exception as e:
            gii_errs.append(f"{url} -> parse {type(e).__name__}: {str(e)[:80]}")
    if not gii_hit:
        msg = "; ".join(gii_errs) or "No GII Excel schema matched"
        print(f"  WIPO GII probe failed: {msg}")
        record_probe("WIPO.GII_SCORE", gii_urls[0][1], "FAILED", "PROBED_FAILED", msg)
    record_probe("WIPO.NEW_MAJOR_WEBSITES", gii_urls[0][1], "MANUAL", "MANUAL_DOWNLOAD",
                 "WIPO GII sub-indicator 7.3.4 (GitHub/websites) requires WIPO GII bulk tables / manual download (https://www.wipo.int/global_innovation_index/).")

    # (b) OECD SDMX effective retirement age & average annual hours worked
    ret_url = f"{OECD_BASE}OECD.ELS.SPD,DSD_PAG@DF_PAG,1.0/all"
    r_ret = http_get(ret_url, params={"startPeriod": "2000", "format": "csvfile"}, timeout=45, tries=1)
    if r_ret is not None and r_ret.status_code == 200 and r_ret.text.strip():
        d_ret = pd.read_csv(io.StringIO(r_ret.text), low_memory=False)
        meas_c = next((c for c in ("MEASURE", "INDICATOR") if c in d_ret.columns), None)
        if meas_c and "REF_AREA" in d_ret.columns and "TIME_PERIOD" in d_ret.columns and "OBS_VALUE" in d_ret.columns:
            sub = d_ret[d_ret[meas_c].astype(str).str.contains("ELMEA", case=False, na=False)].copy()
            if "SEX" in sub.columns and (sub["SEX"] == "_T").any():
                sub = sub[sub["SEX"] == "_T"]
            elif "SEX" in sub.columns and (sub["SEX"] == "M").any():
                sub = sub[sub["SEX"] == "M"]
            sub = sub[sub["REF_AREA"].isin(UNIVERSE)].copy()
            sub["year"] = pd.to_numeric(sub["TIME_PERIOD"], errors="coerce")
            sub["value"] = pd.to_numeric(sub["OBS_VALUE"], errors="coerce")
            sub = sub.dropna(subset=["year", "value"]).groupby(["REF_AREA", "year"], as_index=False)["value"].mean()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.EFFECTIVE_RETIREMENT_AGE",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
            print(f"  OECD ELMEA (effective retirement age): {sub['REF_AREA'].nunique()} countries, max year {int(sub['year'].max()) if not sub.empty else 'none'}")
        else:
            record_probe("OECD.EFFECTIVE_RETIREMENT_AGE", ret_url, r_ret.status_code, "PROBED_FAILED", f"Missing expected columns in {list(d_ret.columns[:8])}")
    else:
        st = r_ret.status_code if r_ret is not None else "CONN_ERR"
        print(f"  OECD ELMEA probe HTTP {st} ({ret_url})")
        record_probe("OECD.EFFECTIVE_RETIREMENT_AGE", ret_url, st, "PROBED_FAILED", f"HTTP {st}")

    hrs_url = f"{OECD_BASE}OECD.ELS.SAE,DSD_HW@DF_AVG_ANN_HRS_WKD,1.0/all"
    r_hrs = http_get(hrs_url, params={"startPeriod": "2000", "format": "csvfile"}, timeout=45, tries=1)
    if r_hrs is not None and r_hrs.status_code == 200 and r_hrs.text.strip():
        d_hrs = pd.read_csv(io.StringIO(r_hrs.text), low_memory=False)
        if {"REF_AREA", "TIME_PERIOD", "OBS_VALUE"} <= set(d_hrs.columns):
            sub = d_hrs[d_hrs["REF_AREA"].isin(UNIVERSE)].copy()
            for dim_c, pref_val in [("EMP_STAT", "EMP"), ("WORK_TIME", "_T"), ("SEX", "_T"), ("AGE", "_T")]:
                if dim_c in sub.columns and (sub[dim_c] == pref_val).any():
                    sub = sub[sub[dim_c] == pref_val]
            sub["year"] = pd.to_numeric(sub["TIME_PERIOD"], errors="coerce")
            sub["value"] = pd.to_numeric(sub["OBS_VALUE"], errors="coerce") / 52.0
            sub = sub.dropna(subset=["year", "value"]).groupby(["REF_AREA", "year"], as_index=False)["value"].median()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.HOURS_WEEKLY",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
            print(f"  OECD annual hours (/52 -> weekly): {sub['REF_AREA'].nunique()} countries, max year {int(sub['year'].max()) if not sub.empty else 'none'}")
    else:
        st = r_hrs.status_code if r_hrs is not None else "CONN_ERR"
        print(f"  OECD annual hours probe HTTP {st} ({hrs_url})")

    # (c) PISA 2022/2025 via OWID academic-performance + UNESCO UIS bounded probe
    for subj, pcode in [("mathematics", "PISA.MAT"), ("reading", "PISA.REA"), ("science", "PISA.SCI")]:
        pisa_url = f"https://ourworldindata.org/grapher/academic-performance.csv?v=1&csvType=full&useColumnShortNames=true&subject={subj}&sex=both"
        rp = http_get(pisa_url, timeout=45, tries=1)
        if rp is not None and rp.status_code == 200 and rp.text.strip():
            dp = pd.read_csv(io.StringIO(rp.text))
            if {"Code", "Year"} <= set(dp.columns):
                dp = dp[dp["Code"].isin(UNIVERSE)].copy()
                vcols = [c for c in dp.columns if c not in ("Entity", "Code", "Year", "subject", "sex")]
                if vcols:
                    vc = vcols[0]
                    dp[vc] = pd.to_numeric(dp[vc], errors="coerce")
                    dp["Year"] = pd.to_numeric(dp["Year"], errors="coerce")
                    dp = dp.dropna(subset=["Year", vc])
                    for iso3, yr, val in zip(dp["Code"], dp["Year"], dp[vc]):
                        rows.append({"country_code": iso3, "indicator_code": pcode,
                                     "year": int(yr), "value": float(val), "source": "OWID-PISA", "is_projection": False})
                    print(f"  OWID {pcode}: {dp['Code'].nunique()} countries, years {int(dp['Year'].min())}..{int(dp['Year'].max())}")
        else:
            print(f"  OWID {pcode} probe HTTP {rp.status_code if rp is not None else 'CONN_ERR'}")

    uis_url = "https://api.uis.unesco.org/api/public/data/indicators"
    r_uis = http_get(uis_url, params={"indicator": "CR.3", "startYear": 2015, "endYear": 2025}, timeout=30, tries=1)
    if r_uis is not None and r_uis.status_code == 200:
        recs = r_uis.json().get("records", [])
        u_rows = []
        for rec in recs:
            iso3 = rec.get("geoUnit")
            yr = rec.get("year")
            val = rec.get("value")
            if iso3 in UNIVERSE and yr is not None and val is not None:
                u_rows.append({"country_code": iso3, "indicator_code": "UIS.CR3",
                               "year": int(yr), "value": float(val), "source": "UNESCO-UIS", "is_projection": False})
        rows.extend(u_rows)
        if u_rows:
            print(f"  UNESCO UIS CR.3: {len({x['country_code'] for x in u_rows})} countries, max year {max(x['year'] for x in u_rows)}")
    else:
        print(f"  UNESCO UIS probe HTTP {r_uis.status_code if r_uis is not None else 'CONN_ERR'}")

    return tidy(pd.DataFrame(rows))

df_open_probes = cached("open_probes", fetch_open_probes, refresh="open_probes" in REFRESH)
```

    Running bounded open-data probes (F-6.4)...
      WIPO GII 2025 parsed: 13921 countries from https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx
      WIPO GII 2024 parsed: 13376 countries from https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx
      OECD ELMEA (effective retirement age): 51 countries, max year 2024
      OECD annual hours (/52 -> weekly): 45 countries, max year 2025
      UNESCO UIS CR.3: 184 countries, max year 2026
      [open_probes   ]   31617 rows | 193 countries |   4 series

``` python
# 3. Derived Series (F-2.5, F-6)
def build_derived(df_base):
    print("Building derived series...")
    rows = []

    def wide(code):
        sub = df_base[df_base["indicator_code"] == code]
        if sub.empty:
            return pd.DataFrame()
        return sub.pivot_table(index="year", columns="country_code", values="value", aggfunc="first").sort_index()

    # 1. Working age population growth YoY & forward 10y
    wa = wide("SP.POP.1564.TO")
    wa_proj = wide("PROJ.SP.POP.1564.TO")
    if wa.empty:
        print("  NOTE: SP.POP.1564.TO has no rows; working-age growth series cannot be built.")
    elif wa_proj.empty:
        print("  NOTE: PROJ.SP.POP.1564.TO has no rows; forward-10y growth stops 10 years before the last actual year.")
    if not wa.empty:
        wa_combined = wa.combine_first(wa_proj) if not wa_proj.empty else wa
        yoy = (wa_combined.pct_change() * 100.0).dropna(how="all")
        for y in yoy.index:
            for c, val in yoy.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.WORKING_AGE_GROWTH_YOY",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= PROJ_FROM})
        for y in wa_combined.index:
            if y + 10 in wa_combined.index:
                t0, t10 = wa_combined.loc[y], wa_combined.loc[y + 10]
                fwd = (((t10 / t0).replace(0, np.nan) ** (1.0 / 10.0)) - 1.0) * 100.0
                for c, val in fwd.dropna().items():
                    rows.append({"country_code": c, "indicator_code": "DERIVED.WORKING_AGE_GROWTH_FWD10",
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= PROJ_FROM})

    # 2. Dependency ratio change forward 10y: DPND(t+10) - DPND(t)
    dpnd = wide("SP.POP.DPND")
    dpnd_proj = wide("PROJ.SP.POP.DPND")
    if not dpnd.empty:
        dpnd_comb = dpnd.combine_first(dpnd_proj) if not dpnd_proj.empty else dpnd
        for y in dpnd_comb.index:
            if y + 10 in dpnd_comb.index:
                chg = dpnd_comb.loc[y + 10] - dpnd_comb.loc[y]
                for c, val in chg.dropna().items():
                    rows.append({"country_code": c, "indicator_code": "DERIVED.DEPENDENCY_RATIO_CHG_FWD10",
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= PROJ_FROM})

    # 3. Trailing 10y volatilities: GDP growth and inflation (>= 8 obs)
    for code, derived_name in [("NY.GDP.MKTP.KD.ZG", "DERIVED.GDP_GROWTH_VOL10"), ("FP.CPI.TOTL.ZG", "DERIVED.INFLATION_VOL10")]:
        mat = wide(code)
        if not mat.empty:
            vol = mat.rolling(10, min_periods=8).std()
            for y in vol.index:
                for c, val in vol.loc[y].dropna().items():
                    rows.append({"country_code": c, "indicator_code": derived_name,
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 4. Capital productivity: mean GDP growth / mean investment % over t-9..t
    gdp_g = wide("NY.GDP.MKTP.KD.ZG")
    inv_pct = wide("NE.GDI.FTOT.ZS")
    if not gdp_g.empty and not inv_pct.empty:
        m_g = gdp_g.rolling(10, min_periods=8).mean()
        m_inv = inv_pct.rolling(10, min_periods=8).mean()
        cp = m_g / m_inv.replace(0, np.nan)
        for y in cp.index:
            for c, val in cp.loc[y].dropna().items():
                if m_inv.loc[y, c] > 0:
                    rows.append({"country_code": c, "indicator_code": "DERIVED.CAPITAL_PRODUCTIVITY",
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 5. Debt growth minus income growth: Debt/GDP(t) - Debt/GDP(t-5)
    bis_n = wide("BIS.TC.N.PCT_GDP")
    wb_priv = wide("FS.AST.PRVT.GD.ZS")
    imf_gov = wide("IMF.GGXWDG_NGDP")
    debt_alt = wb_priv + imf_gov if not wb_priv.empty and not imf_gov.empty else pd.DataFrame()
    debt_mat = bis_n.combine_first(debt_alt) if not bis_n.empty else debt_alt
    if not debt_mat.empty:
        d_chg = debt_mat - debt_mat.shift(5)
        for y in d_chg.index:
            for c, val in d_chg.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 6. Displaced % of population
    disp = wide("UNHCR.DISPLACED_TOTAL")
    pop = wide("SP.POP.TOTL")
    if not disp.empty and not pop.empty:
        disp_pct = (disp / pop * 100.0).dropna(how="all")
        for y in disp_pct.index:
            for c, val in disp_pct.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "UNHCR.DISPLACED_PCT_POP",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 7. PWT Weekly Hours
    pwt_avh = wide("PWT.AVH")
    if not pwt_avh.empty:
        w_hrs = pwt_avh / 52.0
        for y in w_hrs.index:
            for c, val in w_hrs.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.PWT_HOURS_WEEKLY",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 8. PISA Mean (prefer OWID 2003-2025 PISA.* combined with EdStats LO.PISA.*)
    pisa_stack = []
    for o_code, e_code in [("PISA.MAT", "LO.PISA.MAT"), ("PISA.REA", "LO.PISA.REA"), ("PISA.SCI", "LO.PISA.SCI")]:
        om, em = wide(o_code), wide(e_code)
        comb = om.combine_first(em) if not om.empty else em
        if not comb.empty:
            pisa_stack.append(comb)
    if pisa_stack:
        pisa_mean = pd.concat(pisa_stack).groupby(level=0).mean()
        for y in pisa_mean.index:
            for c, val in pisa_mean.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.PISA_MEAN",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 9. Absolute R&D Spend USD and Researchers
    rd_gdp = wide("GB.XPD.RSDV.GD.ZS")
    gdp_cd = wide("NY.GDP.MKTP.CD")
    if not rd_gdp.empty and not gdp_cd.empty:
        rd_abs = rd_gdp / 100.0 * gdp_cd
        for y in rd_abs.index:
            for c, val in rd_abs.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.ABS.RD_SPEND_USD",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    res_p6 = wide("SP.POP.SCIE.RD.P6")
    if not res_p6.empty and not pop.empty:
        res_abs = res_p6 * pop / 1e6
        for y in res_abs.index:
            for c, val in res_abs.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.ABS.RESEARCHERS",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 10. Per capita builders (includes F-2.5 NE.EXP.GNFS.CD)
    for base_code in ["MS.MIL.XPND.CD", "MS.MIL.TOTL.P1", "IP.PAT.RESD", "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT"]:
        b_mat = wide(base_code)
        if not b_mat.empty and not pop.empty:
            pc_mat = b_mat / pop
            for y in pc_mat.index:
                for c, val in pc_mat.loc[y].dropna().items():
                    rows.append({"country_code": c, "indicator_code": f"DERIVED.PER_CAPITA.{base_code}",
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 11. Net exports % of GDP (FUEL, AGRI, FOOD, MMTL)
    merch_tx = wide("TX.VAL.MRCH.CD.WT")
    merch_tm = wide("TM.VAL.MRCH.CD.WT")
    for category in ["FUEL", "AGRI", "FOOD", "MMTL"]:
        tx_share = wide(f"TX.VAL.{category}.ZS.UN")
        tm_share = wide(f"TM.VAL.{category}.ZS.UN")
        if not tx_share.empty and not tm_share.empty and not merch_tx.empty and not merch_tm.empty and not gdp_cd.empty:
            net_exp = (tx_share / 100.0 * merch_tx) - (tm_share / 100.0 * merch_tm)
            net_pct = net_exp / gdp_cd * 100.0
            for y in net_pct.index:
                for c, val in net_pct.loc[y].dropna().items():
                    rows.append({"country_code": c, "indicator_code": f"DERIVED.NET_EXPORTS_{category}_PCT_GDP",
                                 "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 12. Energy self-sufficiency = production / consumption (EIA)
    e_prod, e_cons = wide("EIA.ENERGY.PRODUCTION_QBTU"), wide("EIA.ENERGY.CONSUMPTION_QBTU")
    if not e_prod.empty and not e_cons.empty:
        ss = e_prod / e_cons.replace(0, np.nan)
        for y in ss.index:
            for c, val in ss.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "EIA.ENERGY.SELF_SUFF",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 13. QEDS Gross External Debt % of GDP (F-6.3)
    qeds = wide("WB.QEDS.EXT_DEBT_USD")
    if not qeds.empty and not gdp_cd.empty:
        qeds_pct = qeds / gdp_cd.replace(0, np.nan) * 100.0
        for y in qeds_pct.index:
            for c, val in qeds_pct.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.QEDS_EXT_DEBT_PCT_GDP",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    # 14. IMF MFS_IR Real Rate = Policy/Lending Rate - WEO Inflation (F-6.3)
    mfs_pol = wide("IMF.MFS_IR_POLICY_RATE")
    mfs_lend = wide("IMF.MFS_IR_LENDING_RATE")
    mfs_base = mfs_pol.combine_first(mfs_lend) if not mfs_pol.empty else mfs_lend
    weo_cpi = wide("IMF.PCPIPCH")
    if not mfs_base.empty and not weo_cpi.empty:
        real_r = mfs_base - weo_cpi
        for y in real_r.index:
            for c, val in real_r.loc[y].dropna().items():
                rows.append({"country_code": c, "indicator_code": "DERIVED.MFS_REAL_RATE",
                             "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": False})

    out = tidy(pd.DataFrame(rows))
    print(f"Derived series built: {len(out):,} rows, {out['indicator_code'].nunique()} series.")
    return out
```

``` python
# 4. Master Assembly (F-5, F-7: df_probes removed; all new cached() frames appended)
all_raw_frames = [
    df_wb_wdi, df_wb_other, df_wb_edstats, df_imf_weo, df_imf_cofer,
    df_eia, df_vdem, df_ndgain, df_owid, df_ilostat, df_bis, df_bis_fin, df_wid, df_who, df_oecd_lab,
    df_whr, df_unhcr, df_pip, df_oecd, df_arwu, df_pwt,
    df_hdr, df_unctad, df_wb_debt, df_imf_fin, df_open_probes,
]

frames_clean = [f for f in all_raw_frames if f is not None and not f.empty]
df_raw_master = pd.concat(frames_clean, ignore_index=True) if frames_clean else pd.DataFrame(columns=STD_COLS)
df_raw_master = df_raw_master.drop_duplicates(["country_code", "indicator_code", "year"], keep="first")

df_derived = build_derived(df_raw_master)

derived_frames = [f for f in [df_raw_master, df_derived] if f is not None and not f.empty]
df_master = pd.concat(derived_frames, ignore_index=True) if derived_frames else pd.DataFrame(columns=STD_COLS)
df_master = df_master.drop_duplicates(["country_code", "indicator_code", "year"], keep="first").reset_index(drop=True)
AVAILABLE_CODES = set(df_master["indicator_code"].unique())

print(f"Master table initial assembly: {len(df_master):,} observations across {df_master['country_code'].nunique()} countries and {df_master['indicator_code'].nunique()} series.")
```

    Building derived series...
      NOTE: PROJ.SP.POP.1564.TO has no rows; forward-10y growth stops 10 years before the last actual year.
    Derived series built: 122,281 rows, 18 series.
    Master table initial assembly: 1,309,836 observations across 250 countries and 183 series.

``` python
# 5. Declarative Gauge Tree (M-1..M-4, M-9, F-3, F-4, F-6)
Alt = namedtuple("Alt", ["code", "tier", "direction", "status", "reason"], defaults=[None, None])

def alt(code, tier="exact", direction=1, status=None, reason=None):
    return Alt(code=code, tier=tier, direction=direction, status=status, reason=reason)

def gap(code, direction, reason):
    """Declared GAP: no data expected. `reason` is one of GAP_REASONS."""
    return alt(code, "exact", direction, status="GAP", reason=reason)

def probed_alt(code, direction=1, default_reason="PROBED_FAILED"):
    """Wire as live alt if data landed in df_master, else as coded GAP with probe reason."""
    if "AVAILABLE_CODES" in globals() and code in AVAILABLE_CODES:
        return alt(code, "exact", direction)
    info = PROBE_NOTES.get(code, {}) if "PROBE_NOTES" in globals() else {}
    return gap(code, direction, info.get("reason", default_reason))

def probe_note(code, fallback_note):
    info = PROBE_NOTES.get(code, {}) if "PROBE_NOTES" in globals() else {}
    if info.get("url"):
        return f"Probe {info['url']} -> {info.get('status', '')}: {info.get('detail', '')}".strip()
    return fallback_note

# Closed 9-code GAP_REASONS (FRD D25, F-3; PROBE_NEXT removed)
GAP_REASONS = {
    "PROPRIETARY", "NO_PUBLIC_ROUTE", "MANUAL_DOWNLOAD", "PROBED_FAILED",
    "HEAVY", "OWNER_SKIP", "NO_CONSUMER", "DISCONTINUED", "LOW_COVERAGE",
}

def comp(name, weight, alts, basis, page, cites=(), kind=None, note=None):
    c = {"name": name, "weight": weight, "alts": alts, "basis": basis, "page": page, "cites": list(cites)}
    if kind:
        c["kind"] = kind
    if note:
        c["note"] = note
    return c

def kinded(size_share, comps):
    sz = [c for c in comps if c["kind"] == "size"]
    it = [c for c in comps if c["kind"] == "intensity"]
    for c in sz:
        c["weight"] = size_share / len(sz)
    for c in it:
        c["weight"] = (1.0 - size_share) / len(it)
    return comps

def norm(comps):
    t = sum(c["weight"] for c in comps)
    for c in comps:
        c["weight"] = c["weight"] / t
    return comps

HOURS_WORKED_WEEKLY = lambda: [
    alt("ILO.HOURS_WEEKLY_MALE", "exact", +1),
    alt("ILO.HOURS_WEEKLY_TOTAL", "substitute_source", +1),
    alt("DERIVED.PWT_HOURS_WEEKLY", "proxy_concept", +1),
    alt("OECD.HOURS_WEEKLY", "proxy_concept", +1),
]
# M-2: WAGE stand-ins tagged proxy_concept
GDP_PC_COST = lambda: [
    alt("IMF.NGDPDPC", "proxy_concept", -1),
    alt("NY.GDP.PCAP.CD", "proxy_concept", -1),
]
PISA_MEAN = lambda: [
    alt("DERIVED.PISA_MEAN", "exact", +1),
    alt("HD.HCI.HLOS", "proxy_concept", +1),
    alt("UIS.CR3", "proxy_concept", +1),
]

# D15 Empire Score determinant weights (normalised)
EMPIRE_RAW = {
    "economic_output": 0.15, "financial_center": 0.15, "reserve_currency": 0.12, "military": 0.12,
    "innovation_and_technology": 0.12, "trade": 0.10, "education": 0.10, "competitiveness": 0.08,
}
_E = sum(EMPIRE_RAW.values())
def ew(k):
    return EMPIRE_RAW[k] / _E

RAY_DALIO_GAUGE_TREES = {
    # ---------------------------------------------------------------- Health (p.136)
    "health_index": {"weight": 1.0, "provenance": "appendix", "components": [
        comp("life_expectancy", 0.300, [alt("SP.DYN.LE00.IN", "exact", +1)], "appendix", 136, ["W01"]),
        comp("food_insecurity", 0.150, [alt("SN.ITK.DEFC.ZS", "exact", -1), alt("SN.ITK.MSFI.ZS", "proxy_concept", -1)], "appendix", 136, [43]),
        comp("essential_health_services", 0.150, [alt("SH.UHC.SRVS.CV.XD", "substitute_source", +1)], "appendix", 136, [1]),
        comp("child_mortality", 0.100, [alt("SH.DYN.MORT", "substitute_source", -1)], "appendix", 136, [8]),
        comp("homicide", 0.075, [alt("VC.IHR.PSRC.P5", "substitute_source", -1)], "appendix", 136, [27]),
        comp("displaced_population", 0.075, [alt("UNHCR.DISPLACED_PCT_POP", "substitute_source", -1)], "appendix", 136, [41]),
        comp("air_pollution", 0.050, [alt("EN.ATM.PM25.MC.M3", "substitute_source", -1)], "appendix", 136, [39]),
        comp("safely_managed_drinking_water", 0.050, [alt("SH.H2O.SMDW.ZS", "exact", +1), alt("SH.H2O.BASW.ZS", "proxy_concept", +1)], "appendix", 136, [42]),
        comp("basic_sanitation", 0.050, [alt("SH.STA.BASS.ZS", "exact", +1), alt("SH.STA.SMSS.ZS", "proxy_concept", +1)], "appendix", 136, ["W02"]),
    ]},
    # ---------------------------------------------------------------- Happiness (p.136)
    "happiness_index": {"weight": 1.0, "provenance": "appendix", "components": [
        comp("share_reported_happy", 0.225, [gap("WVS.HAPPY", +1, "MANUAL_DOWNLOAD")], "appendix", 136, ["WVS"],
             note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
        comp("share_reported_daily_enjoyment", 0.225, [probed_alt("WHR.POSITIVE_AFFECT", +1)], "appendix_concept", 136, ["WHR_AFF"],
             note=probe_note("WHR.POSITIVE_AFFECT", "Probed WHR Table 2.1 workbooks on files.worldhappiness.report / worldhappiness.report.")),
        comp("life_satisfaction", 0.225, [alt("WHR.LIFE_LADDER", "exact", +1), alt("WHR.CANTRIL_LADDER", "substitute_source", +1)], "appendix", 136, ["WHR_AFF", "W03"]),
        comp("good_social_support_network", 0.225, [alt("WHR.SOCIAL_SUPPORT", "substitute_source", +1)], "appendix", 136, ["WHR_AFF"]),
        comp("suicide_rate", 0.100, [alt("SH.STA.SUIC.P5", "exact", -1)], "appendix", 136, [56]),
    ]},
    # ---------------------------------------------------------------- Productivity (pp.143, 155, 158, 169)
    "productivity_gauge": {"weight": 1.0, "provenance": "appendix", "children": {
        "what_you_pay_vs_what_you_get": {"weight": 0.70, "provenance": "appendix", "children": {
            "education_cost_quality_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                comp("cost_proxy", 1/3, GDP_PC_COST(), "appendix_concept", 160, ["WAGE"],
                     note="Stand-in for cost of an educated worker (wage data unavailable); p.160 names nominal GDP per capita as simple cost measure."),
                comp("quality", 1/3, PISA_MEAN(), "appendix_concept", 162, [29],
                     note="Appendix: 'internationally accepted measure of education quality'."),
                comp("attainment", 1/3, [alt("BAR.SCHL.25UP", "exact", +1), alt("HDR.MYS", "substitute_source", +1),
                                         alt("HDR.EYS", "proxy_concept", +1), alt("HD.HCI.EYRS", "proxy_concept", +1),
                                         alt("SE.TER.CUAT.BA.ZS", "proxy_concept", +1)], "appendix", 162, [16]),
            ]},
            "labor_productivity_cost_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                comp("cost_proxy", 1/2, GDP_PC_COST(), "appendix_concept", 165, ["WAGE"]),
                comp("output_per_worker", 1/2, [alt("PWT.RGDPO_PER_WORKER", "exact", +1), alt("SL.GDP.PCAP.EM.KD", "substitute_source", +1)], "appendix", 165, [48]),
            ]},
            "working_hard": {"weight": 0.25, "provenance": "appendix", "components": [
                comp("avg_hours", 2/3, HOURS_WORKED_WEEKLY(), "appendix", 158, [28]),
                comp("dependency_ratio_10y_fwd_change", 1/3, [alt("DERIVED.DEPENDENCY_RATIO_CHG_FWD10", "exact", -1)], "appendix", 158, ["W04"]),
            ]},
            "investing": {"weight": 0.25, "provenance": "appendix", "components": norm([
                comp("investment_pct_gdp", 3.1, [alt("NE.GDI.FTOT.ZS", "exact", +1), alt("IMF.NID_NGDP", "proxy_concept", +1), alt("NE.GDI.TOTL.ZS", "proxy_concept", +1)], "appendix", 158, ["W05"]),
                comp("household_savings_rate", 3.1, [alt("OECD.HH_SAVINGS_RATE", "exact", +1), alt("IMF.NGSD_NGDP", "proxy_concept", +1), alt("NY.GNS.ICTR.ZS", "proxy_concept", +1), alt("NY.GDS.TOTL.ZS", "proxy_concept", +1)], "appendix", 158, ["OECD_SAV"]),
                comp("capital_productivity", 3.1, [alt("DERIVED.CAPITAL_PRODUCTIVITY", "exact", +1)], "appendix", 158, ["W08"]),
                comp("capital_stock_growth", 3.1, [alt("PWT.RKNA_GROWTH", "exact", +1)], "appendix", 158, ["W09"]),
                comp("income_volatility", 2.6, [alt("DERIVED.GDP_GROWTH_VOL10", "exact", -1)], "appendix", 158, [49, "W06"]),
                comp("inflation_volatility", 2.6, [alt("DERIVED.INFLATION_VOL10", "exact", -1)], "appendix", 158, ["W07"]),
            ])},
        }},
        "culture": {"weight": 0.30, "provenance": "appendix", "children": {
            "corruption": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("transparency_index", 0.5, [alt("TI.CPI", "exact", +1), alt("CC.EST", "proxy_concept", +1)], "appendix", 171, ["W10"]),
                comp("surveys_diversion_funds", 1/6, [alt("VDEM.v2exthftps", "exact", +1), alt("VDEM.v2x_pubcorr", "proxy_concept", -1)], "appendix_concept", 171, [46, "W11"]),
                comp("surveys_irregular_payments", 1/6, [alt("VDEM.v2excrptps", "exact", +1), alt("VDEM.v2x_execorr", "proxy_concept", -1)], "appendix_concept", 171, [46, "W12"]),
                comp("surveys_favoritism", 1/6, [alt("VDEM.v2clrspct", "exact", +1), alt("GE.EST", "proxy_concept", +1)], "appendix_concept", 171, [51, "W13"]),
            ]},
            "bureaucracy": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("starting_business", 1/3, [alt("IC.REG.DFRN.PC.DFRN", "exact", +1)], "appendix", 173, [55]),
                comp("construction_permits", 1/3, [alt("IC.CNST.PRMT.DFRN.DB1619", "exact", +1), alt("IC.CNST.PRMT.DFRN.DB0615", "substitute_source", +1)], "appendix", 173, [12]),
                comp("regulation_burden", 1/3, [alt("RQ.EST", "proxy_concept", +1)], "appendix_concept", 173, ["W14"],
                     note="WEF burden-of-regulation survey is proprietary; WGI regulatory quality stands in."),
            ]},
            "rule_of_law": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("legal_frameworks_efficiency", 1/4, [alt("VDEM.v2cltrnslw", "exact", +1), alt("VDEM.v2x_jucon", "proxy_concept", +1)], "appendix", 175, [61, "W15"]),
                comp("property_rights", 1/4, [alt("VDEM.v2xcl_prpty", "proxy_concept", +1), alt("RL.EST", "proxy_concept", +1)], "appendix_concept", 175, ["W16"]),
                comp("protecting_investors", 1/4, [alt("PROT.MINOR.INV.DFRN.DB1519", "exact", +1), alt("PROT.MINOR.INV.DFRN.DB0614", "substitute_source", +1)], "appendix", 175, [44]),
                comp("enforcing_contracts", 1/4, [alt("ENF.CONT.COEN.DB1719.DFRN", "exact", +1), alt("ENF.CONT.COEN.DB0415.DFRN", "substitute_source", +1)], "appendix", 175, [19]),
            ]},
            "savoring_life_vs_achieving": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("observed_outcomes", 0.5, HOURS_WORKED_WEEKLY(), "appendix", 177, [28]),
                comp("expressed_values_responsibilities", 0.5/7, [gap("WVS.CHILDREN_RESPONSIBILITY", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_growth", 0.5/7, [gap("WVS.GROWTH_IMPORTANT", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_good_time", 0.5/7, [gap("WVS.GOOD_TIME_IMPORTANT", -1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_success", 0.5/7, [gap("WVS.SUCCESS_IMPORTANT", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_growth_env", 0.5/7, [gap("WVS.GROWTH_OVER_ENVIRONMENT", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_competition", 0.5/7, [gap("WVS.COMPETITION_NOT_HARMFUL", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
                comp("expressed_values_hard_work", 0.5/7, [gap("WVS.HARD_WORK_LEADS_TO_SUCCESS", +1, "MANUAL_DOWNLOAD")], "appendix", 177, ["WVS"],
                     note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
            ]},
            "innovation": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("inputs_rd_spend", 0.125, [alt("GB.XPD.RSDV.GD.ZS", "substitute_source", +1)], "appendix", 179, [24]),
                comp("inputs_researchers", 0.125, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix", 179, ["W17"]),
                comp("inputs_fear_failure", 0.125, [gap("GEM.FEAR_OF_FAILURE", -1, "MANUAL_DOWNLOAD")], "appendix", 179, ["GEM"],
                     note="Global Entrepreneurship Monitor APS data requires manual download: https://www.gemconsortium.org/data"),
                comp("inputs_entrepreneurship", 0.125, [gap("GEM.ENTREPRENEURSHIP_PREVALENCE", +1, "MANUAL_DOWNLOAD")], "appendix", 179, ["GEM"],
                     note="Global Entrepreneurship Monitor APS data requires manual download: https://www.gemconsortium.org/data"),
                comp("outputs_patents", 0.125, [alt("IP.PAT.RESD", "exact", +1)], "appendix", 179, [36, 40]),
                comp("outputs_royalties", 0.125, [alt("BM.GSR.ROYL.CD", "exact", +1), alt("BX.GSR.ROYL.CD", "proxy_concept", +1)], "appendix", 179, [52]),
                comp("outputs_new_businesses", 0.0625, [alt("IC.BUS.NREG", "substitute_source", +1)], "appendix", 179, [63]),
                comp("outputs_pct_creating_businesses", 0.0625, [alt("IC.BUS.NDNS.ZS", "proxy_concept", +1)], "appendix", 179, [63]),
                comp("outputs_major_websites", 0.0625, [probed_alt("WIPO.NEW_MAJOR_WEBSITES", +1, "MANUAL_DOWNLOAD")], "appendix", 179, [64],
                     note=probe_note("WIPO.NEW_MAJOR_WEBSITES", "WIPO GII sub-indicator 7.3.4 requires manual download: https://www.wipo.int/global_innovation_index/")),
                comp("outputs_trademarks", 0.0625, [alt("IP.TMK.RSCT", "exact", +1)], "appendix", 179, ["W18"]),
            ]},
            "self_sufficiency": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("hard_work_hours", 0.25, HOURS_WORKED_WEEKLY(), "appendix", 181, [28]),
                comp("hard_work_lfpr", 1/12, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 181, [33]),
                comp("hard_work_retire_age", 1/12, [probed_alt("OECD.EFFECTIVE_RETIREMENT_AGE", +1)], "appendix", 181, ["RETIRE"],
                     note=probe_note("OECD.EFFECTIVE_RETIREMENT_AGE", "Probed OECD SDMX DSD_PAG@DF_PAG (ELMEA).")),
                comp("hard_work_vacation", 1/12, [gap("VACATION.DAYS", -1, "NO_PUBLIC_ROUTE")], "appendix", 181, ["VACATION"],
                     note="No unified cross-country statutory/actual vacation days API; fragmented ILO/OECD national tables (https://ilostat.ilo.org/)."),
                comp("gov_support_transfers", 0.125, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 181, ["W19"]),
                comp("gov_support_outlays", 0.125, [alt("GC.XPN.TOTL.GD.ZS", "exact", -1), alt("IMF.GGX_NGDP", "substitute_source", -1)], "appendix", 181, ["W20"]),
                comp("rigidity_collective_bargaining", 1/12, [alt("ILO.COLLECTIVE_BARGAINING_COVERAGE", "exact", -1)], "appendix", 181, ["ILO_CB"]),
                comp("rigidity_hiring_firing", 1/12, [alt("OECD.EPL", "exact", -1)], "appendix", 181, ["EPL"]),
                comp("rigidity_min_wage", 1/12, [alt("OECD.MIN_WAGE_RATIO", "exact", -1)], "appendix", 181, ["ILO_MINW"]),
            ]},
        }},
    }},
    # ---------------------------------------------------------------- Indebtedness (p.133)
    "indebtedness_gauge": {"weight": 1.0, "provenance": "heuristic", "children": {
        "debt_levels_and_flow": {"weight": 0.5, "provenance": "heuristic", "components": [
            comp("gov_debt_gdp", 0.10, [alt("BIS.TC.G.PCT_GDP", "exact", -1), alt("IMF.GGXWDG_NGDP", "substitute_source", -1), alt("GC.DOD.TOTL.GD.ZS", "substitute_source", -1)], "appendix_concept", 133),
            comp("private_debt_gdp", 0.10, [alt("BIS.TC.P.PCT_GDP", "exact", -1), alt("BIS.TC.N.PCT_GDP", "proxy_concept", -1), alt("FS.AST.PRVT.GD.ZS", "proxy_concept", -1)], "appendix_concept", 133),
            comp("debt_growth_minus_income", 0.10, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
            comp("budget_balance", 0.10, [alt("IMF.GGXCNL_NGDP", "exact", +1), alt("GC.NLD.TOTL.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
            comp("current_account", 0.10, [alt("IMF.BCA_NGDPD", "exact", +1), alt("BN.CAB.XOKA.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
            comp("debt_service", 0.10, [alt("GC.XPN.INTP.RV.ZS", "exact", -1), alt("GC.XPN.INTP.ZS", "proxy_concept", -1)], "appendix_concept", 133),
            comp("foreign_ccy_debt", 0.10, [alt("DT.DOD.DECT.GN.ZS", "proxy_concept", -1), alt("DT.TDS.DECT.EX.ZS", "proxy_concept", -1),
                                            alt("DERIVED.QEDS_EXT_DEBT_PCT_GDP", "proxy_concept", -1)], "appendix_concept", 133),
            comp("debt_rel_assets", 0.10, [alt("IMF.GGXWDN_NGDP", "proxy_concept", -1)], "appendix_concept", 133),
            comp("credit_rating", 0.10, [gap("RATING.SOVEREIGN", +1, "PROPRIETARY")], "appendix_concept", 133, ["RATING"],
                 note="Vendor data (S&P Global / Moody's / Fitch sovereign credit ratings)."),
            comp("foreign_held_debt", 0.10, [gap("DEBT.FOREIGN_HELD_SHARE", -1, "NO_PUBLIC_ROUTE")], "appendix_concept", 133, ["DEBT_FOR"],
                 note="IMF Sovereign Debt Investor Base covers only static Excel releases (~48 countries); no unified global API."),
        ]},
        "monetary_policy": {"weight": 0.5, "provenance": "heuristic", "components": [
            comp("policy_rate", 0.20, [alt("BIS.CBPOL.POLICY_RATE_END", "exact", -1), alt("BIS.CBPOL.POLICY_RATE_AVG", "substitute_source", -1),
                                       alt("IMF.MFS_IR_POLICY_RATE", "substitute_source", -1)], "appendix_concept", 141),
            comp("real_interest_rate", 0.20, [alt("FR.INR.RINR", "exact", -1), alt("DERIVED.MFS_REAL_RATE", "proxy_concept", -1)], "appendix_concept", 141),
            comp("lending_rate", 0.20, [alt("FR.INR.LEND", "exact", -1), alt("IMF.MFS_IR_LENDING_RATE", "substitute_source", -1)], "appendix_concept", 141),
            comp("money_growth", 0.20, [alt("FM.LBL.BMNY.ZG", "exact", +1)], "appendix_concept", 141),
            comp("inflation", 0.20, [alt("IMF.PCPIPCH", "exact", +1), alt("FP.CPI.TOTL.ZG", "substitute_source", +1)], "appendix_concept", 141),
        ]},
    }},
    # ---------------------------------------------------------------- Productivity/Output Growth (p.143)
    "future_growth": {"weight": 1.0, "provenance": "appendix", "children": {
        "productivity_impact": {"weight": 0.65, "provenance": "appendix", "reference": "@productivity_gauge"},
        "indebtedness_impact": {"weight": 0.35, "provenance": "appendix", "reference": "@indebtedness_gauge"},
    }},
    # ---------------------------------------------------------------- Empire Score (p.135)
    "strength_determinants": {"weight": 1.0, "provenance": "heuristic", "children": {
        "economic_output": {"weight": ew("economic_output"), "provenance": "heuristic", "size_share": 0.75, "components": kinded(0.75, [
            comp("gdp_ppp", 0, [alt("IMF.PPPGDP", "exact", +1), alt("NY.GDP.MKTP.PP.KD", "substitute_source", +1)], "appendix_concept", 132, kind="size"),
            comp("gdp_pc_ppp", 0, [alt("IMF.PPPPC", "exact", +1), alt("NY.GDP.PCAP.PP.KD", "substitute_source", +1)], "appendix_concept", 132, kind="intensity"),
        ])},
        "financial_center": {"weight": ew("financial_center"), "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, [
            comp("market_cap", 0, [alt("CM.MKT.LCAP.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("traded_value", 0, [alt("CM.MKT.TRAD.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("intl_debt_sec", 0, [alt("BIS.DEBT_SEC.OUTSTANDING", "exact", +1)], "appendix_concept", 132, ["BIS_FX"], kind="size"),
            comp("banking_claims", 0, [alt("BIS.LBS.CROSSBORDER_CLAIMS", "exact", +1)], "appendix", 132, [5], kind="size"),
            comp("fx_turnover", 0, [alt("BIS.FX_TURNOVER_VALUE", "exact", +1)], "appendix", 132, [38], kind="size"),
            comp("market_cap_gdp", 0, [alt("CM.MKT.LCAP.GD.ZS", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("turnover_ratio", 0, [alt("CM.MKT.TRNR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("gfci_score", 0, [gap("GFCI.SCORE", +1, "NO_PUBLIC_ROUTE")], "appendix_concept", 132, ["GFCI"], kind="intensity",
                 note="Z/Yen Global Financial Centres Index is published as PDF/web reports only (https://www.longfinance.net/)."),
        ])},
        "reserve_currency": {"weight": ew("reserve_currency"), "provenance": "heuristic", "components": [
            comp("cofer_share", 1/3, [alt("IMF.COFER_SHARE", "exact", +1)], "appendix_concept", 133, ["COFER"]),
            comp("fx_share", 1/3, [alt("BIS.FX_TURNOVER_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"]),
            comp("intl_debt_ccy_share", 1/3, [alt("BIS.INTL_DEBT_CCY_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"]),
        ]},
        "military": {"weight": ew("military"), "provenance": "heuristic", "size_share": 0.75, "components": kinded(0.75, [
            comp("mil_spend_usd", 0, [alt("MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("mil_personnel", 0, [alt("MS.MIL.TOTL.P1", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("nuclear_stockpile", 0, [alt("FAS.NUCLEAR_STOCKPILE", "exact", +1)], "appendix", 132, [35], kind="size"),
            comp("mil_spend_pc", 0, [alt("DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 135, kind="intensity"),
            comp("mil_personnel_pc", 0, [alt("DERIVED.PER_CAPITA.MS.MIL.TOTL.P1", "exact", +1)], "appendix_concept", 135, kind="intensity"),
            # M-2: GFP.POWERINDEX -> OWNER_SKIP
            comp("power_index", 0, [gap("GFP.POWERINDEX", +1, "OWNER_SKIP")], "appendix_concept", 132, kind="intensity",
                 note="Global Firepower Index skipped per owner decision (https://www.globalfirepower.com/; static annual snapshot)."),
        ])},
        "innovation_and_technology": {"weight": ew("innovation_and_technology"), "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, [
            comp("patents_count", 0, [alt("IP.PAT.RESD", "exact", +1)], "appendix", 132, [36, 40], kind="size"),
            comp("rd_spend_usd", 0, [alt("DERIVED.ABS.RD_SPEND_USD", "exact", +1)], "appendix", 132, [24], kind="size"),
            comp("researchers_total", 0, [alt("DERIVED.ABS.RESEARCHERS", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("royalties_received", 0, [alt("BX.GSR.ROYL.CD", "proxy_concept", +1)], "appendix", 132, [52], kind="size"),
            comp("vc_funding", 0, [gap("VC.TOTAL_FUNDING", +1, "PROPRIETARY")], "appendix_concept", 132, ["VC"], kind="size",
                 note="Vendor data (Dow Jones VentureSource / PitchBook / Crunchbase)."),
            comp("cset_ai", 0, [gap("CSET.AI_OUTPUT", +1, "OWNER_SKIP")], "appendix", 132, [4], kind="size",
                 note="CSET Country Activity Tracker (https://cat.eto.tech/) skipped per owner decision."),
            comp("rd_spend_gdp", 0, [alt("GB.XPD.RSDV.GD.ZS", "exact", +1)], "appendix", 132, [24], kind="intensity"),
            comp("researchers_per_capita", 0, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("patents_per_capita", 0, [alt("DERIVED.PER_CAPITA.IP.PAT.RESD", "exact", +1)], "appendix", 135, [36, 40], kind="intensity"),
            comp("wipo_gii", 0, [probed_alt("WIPO.GII_SCORE", +1)], "appendix_concept", 132, ["WIPO_GII"], kind="intensity",
                 note=probe_note("WIPO.GII_SCORE", "Probed WIPO GII annual TIND workbooks (https://www.wipo.int/global_innovation_index/).")),
            comp("bloomberg_innovation", 0, [gap("BLOOMBERG.INNOVATION_INDEX", +1, "PROPRIETARY")], "appendix", 132, [6], kind="intensity",
                 note="Vendor data (Bloomberg Innovation Index; Bloomberg Terminal)."),
        ])},
        "trade": {"weight": ew("trade"), "provenance": "heuristic", "size_share": 0.75, "components": kinded(0.75, [
            comp("exports_usd", 0, [alt("BX.GSR.GNFS.CD", "exact", +1), alt("NE.EXP.GNFS.CD", "substitute_source", +1)], "appendix_concept", 132, kind="size"),
            comp("merch_exports_usd", 0, [alt("TX.VAL.MRCH.CD.WT", "exact", +1)], "appendix_concept", 132, kind="size"),
            # M-2: add DERIVED.PER_CAPITA.NE.EXP.GNFS.CD as substitute_source
            comp("exports_pc", 0, [alt("DERIVED.PER_CAPITA.BX.GSR.GNFS.CD", "exact", +1),
                                    alt("DERIVED.PER_CAPITA.NE.EXP.GNFS.CD", "substitute_source", +1)], "appendix_concept", 135, kind="intensity"),
        ])},
        "education": {"weight": ew("education"), "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, [
            comp("sec_enrolment", 0, [alt("SE.SEC.ENRL", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("prm_enrolment", 0, [alt("SE.PRM.ENRL", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("arwu_top500", 0, [alt("ARWU.TOP500_COUNT", "exact", +1)], "appendix", 132, [53], kind="size"),
            comp("pisa", 0, PISA_MEAN(), "appendix_concept", 132, [29], kind="intensity"),
            comp("years_schooling", 0, [alt("BAR.SCHL.25UP", "exact", +1), alt("HDR.MYS", "substitute_source", +1),
                                        alt("HDR.EYS", "proxy_concept", +1), alt("HD.HCI.EYRS", "proxy_concept", +1)], "appendix", 132, [16], kind="intensity"),
            comp("ter_enrolment_ratio", 0, [alt("SE.TER.ENRR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("sec_attainment_ratio", 0, [alt("SE.SEC.CUAT.UP.ZS", "exact", +1)], "appendix_concept", 132, [16], kind="intensity"),
            comp("edu_spend_gdp", 0, [alt("SE.XPD.TOTL.GD.ZS", "exact", +1)], "appendix", 132, [15], kind="intensity"),
            comp("arwu_top100_pc", 0, [alt("DERIVED.PER_CAPITA.ARWU.TOP100_COUNT", "exact", +1)], "appendix", 135, [53], kind="intensity"),
        ])},
        "competitiveness": {"weight": ew("competitiveness"), "provenance": "appendix", "reference": "@productivity_gauge.what_you_pay_vs_what_you_get"},
    }},
    # ---------------------------------------------------------------- Infrastructure & Investment (p.132)
    "infrastructure_and_investment": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, [
        comp("gross_capital_formation_usd", 0, [alt("NE.GDI.FTOT.CD", "exact", +1), alt("NE.GDI.TOTL.CD", "proxy_concept", +1)], "appendix_concept", 132, kind="size"),
        comp("electricity_gen", 0, [alt("OWID.ELECTRICITY_GEN_TWH", "exact", +1), alt("EIA.ELECTRICITY.GENERATION.BKWH", "substitute_source", +1)], "appendix_source", 183, [17], kind="size"),
        comp("air_passengers", 0, [alt("IS.AIR.PSGR", "exact", +1)], "appendix_source", 183, [25], kind="size"),
        comp("air_freight", 0, [alt("IS.AIR.GOOD.MT.K1", "exact", +1)], "appendix_source", 183, [25], kind="size"),
        comp("rail_lines", 0, [alt("IS.RRS.TOTL.KM", "exact", +1)], "appendix_source", 184, [47], kind="size"),
        comp("rail_freight", 0, [alt("IS.RRS.GOOD.MT.K6", "exact", +1)], "appendix_source", 184, [47], kind="size"),
        comp("investment_pct_gdp", 0, [alt("NE.GDI.FTOT.ZS", "exact", +1), alt("IMF.NID_NGDP", "proxy_concept", +1)], "appendix_concept", 132, kind="intensity"),
        comp("savings_pct_gdp", 0, [alt("NY.GNS.ICTR.ZS", "exact", +1), alt("IMF.NGSD_NGDP", "substitute_source", +1)], "appendix_concept", 132, kind="intensity"),
        comp("logistics_perf", 0, [alt("LP.LPI.OVRL.XQ", "exact", +1)], "appendix_concept", 132, kind="intensity"),
        comp("infra_quality", 0, [gap("INFRA.QUALITY_INDEX", +1, "PROPRIETARY")], "appendix_concept", 132, ["INFRA"], kind="intensity",
             note="Vendor data (World Economic Forum Global Competitiveness Index infrastructure pillar)."),
        comp("port_connectivity", 0, [alt("IS.SHP.GCNW.XQ", "proxy_concept", +1), alt("UNCTAD.LSCI", "substitute_source", +1)], "appendix_source", 184, [54], kind="intensity"),
        comp("internet_users", 0, [alt("IT.NET.USER.ZS", "exact", +1)], "appendix_source", 184, [32], kind="intensity"),
    ])},
    # ---------------------------------------------------------------- Resource Allocation Efficiency (p.133)
    "resource_allocation_efficiency": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("unemployment_rate", 0.20, [alt("SL.UEM.TOTL.ZS", "exact", -1), alt("IMF.LUR", "substitute_source", -1)], "appendix_concept", 133),
        comp("longterm_unemp_share", 0.20, [alt("OECD.UNEMP_LONGTERM_SHARE", "exact", -1)], "appendix_concept", 133),
        comp("debt_growth_minus_income", 0.20, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
        comp("ease_getting_loans", 0.20, [alt("IC.CRED.ACC.LGL.RGHT.012.XD.DB1519.DFRN", "proxy_concept", +1)], "appendix_concept", 133),
        comp("labor_rigidity_epl", 0.20, [alt("OECD.EPL", "exact", -1)], "appendix_concept", 133, ["EPL"]),
    ]},
    # ---------------------------------------------------------------- Geology (p.133)
    "geology": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, [
        comp("land_area", 0, [alt("AG.LND.TOTL.K2", "exact", +1)], "appendix_concept", 133, kind="size"),
        comp("energy_production", 0, [alt("EIA.ENERGY.PRODUCTION_QBTU", "exact", +1)], "appendix", 133, [18], kind="size"),
        comp("food_production", 0, [alt("AG.PRD.CREL.MT", "exact", +1)], "appendix_concept", 133, kind="size"),
        comp("metals_production", 0, [gap("USGS.METALS_PRODUCTION", +1, "NO_PUBLIC_ROUTE")], "appendix", 133, [34], kind="size",
             note="USGS Mineral Commodity Summaries published as per-commodity PDFs/CSVs without unified ISO3 totals (https://www.usgs.gov/centers/national-minerals-information-center)."),
        comp("freshwater_resources", 0, [alt("ER.H2O.INTR.K3", "exact", +1)], "appendix", 133, [50], kind="size"),
        comp("natural_resource_rents", 0, [alt("NY.GDP.TOTL.RT.ZS", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("energy_self_suff", 0, [alt("EIA.ENERGY.SELF_SUFF", "exact", +1), alt("EG.IMP.CONS.ZS", "proxy_concept", -1)], "appendix_concept", 133, [18], kind="intensity"),
        comp("net_exports_fuel", 0, [alt("DERIVED.NET_EXPORTS_FUEL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_agri", 0, [alt("DERIVED.NET_EXPORTS_AGRI_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_food", 0, [alt("DERIVED.NET_EXPORTS_FOOD_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_metals", 0, [alt("DERIVED.NET_EXPORTS_MMTL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
    ])},
    # ---------------------------------------------------------------- Character / Civility / Determination (p.133)
    "character_determination_civility": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("hours_worked", 1/6, HOURS_WORKED_WEEKLY(), "appendix", 133, [28]),
        comp("male_lfpr", 1/6, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 133, [33]),
        comp("gov_transfers", 1/6, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 133),
        comp("effective_retirement_age", 1/6, [probed_alt("OECD.EFFECTIVE_RETIREMENT_AGE", +1)], "appendix", 133, ["RETIRE"],
             note=probe_note("OECD.EFFECTIVE_RETIREMENT_AGE", "Probed OECD SDMX DSD_PAG@DF_PAG (ELMEA).")),
        comp("hard_work_success_survey", 1/6, [gap("WVS.HARD_WORK_LEADS_TO_SUCCESS", +1, "MANUAL_DOWNLOAD")], "appendix", 133, ["WVS"],
             note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
        comp("success_important_survey", 1/6, [gap("WVS.SUCCESS_IMPORTANT", +1, "MANUAL_DOWNLOAD")], "appendix", 133, ["WVS"],
             note="World Values Survey Wave 7 requires registration/download: https://www.worldvaluessurvey.org/WVSContents.jsp"),
    ]},
    # ---------------------------------------------------------------- Rule of Law / Governance (p.133)
    "governance_rule_of_law": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("rule_of_law_wgi", 0.25, [alt("RL.EST", "substitute_source", +1)], "appendix_concept", 133),
        comp("corruption_wgi", 0.25, [alt("CC.EST", "substitute_source", +1)], "appendix_concept", 133),
        comp("rule_of_law_vdem", 0.25, [alt("VDEM.v2x_rule", "substitute_source", +1)], "appendix_concept", 133, [61]),
        comp("corruption_vdem", 0.25, [alt("VDEM.v2x_corr", "proxy_concept", -1)], "appendix_concept", 133, [46]),
    ]},
    # ---------------------------------------------------------------- Acts of Nature (p.133)
    "acts_of_nature": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("climate_vulnerability", 1/3, [alt("NDGAIN.VULNERABILITY", "proxy_concept", -1)], "appendix", 133, [9]),
        comp("disaster_readiness", 1/3, [alt("NDGAIN.READINESS", "substitute_source", +1)], "appendix", 133, [9]),
        comp("covid_excess_mortality", 1/3, [alt("COVID.EXCESS_MORTALITY_PSCORE", "substitute_source", -1)], "appendix", 133, ["COVID"]),
    ]},
    # ---------------------------------------------------------------- Internal Conflict (p.132-133; M-2 split into 4 x 1/24)
    "internal_conflict": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("protests_vdem", 1/6, [alt("VDEM.v2cagenmob", "proxy_concept", -1), alt("VDEM.v2cademmob", "proxy_concept", -1)], "appendix_concept", 133),
        comp("physical_violence_vdem", 1/6, [alt("VDEM.v2x_clphy", "proxy_concept", +1)], "appendix_concept", 133),
        comp("internal_conflict_deaths", 1/6, [alt("UCDP.INTERNAL_CONFLICT_DEATHS", "substitute_source", -1)], "appendix", 133, [31]),
        comp("strikes_days_lost", 1/6, [alt("ILO.STRIKES_DAYS_NOT_WORKED", "exact", -1)], "appendix", 133, [13]),
        comp("strikes_count", 1/6, [alt("ILO.STRIKES_COUNT", "exact", -1)], "appendix", 133, [60]),
        comp("conflict_cline_center", 1/24, [gap("CLINE.CONFLICT_PER_CAPITA", -1, "MANUAL_DOWNLOAD")], "appendix", 133, [11],
             note="Cline Center SPEED/Phoenix dataset requires registration/manual download (https://clinecenter.illinois.edu/data)."),
        comp("conflict_gdelt_discontent", 1/24, [gap("GDELT.DISCONTENT_TERMS", -1, "HEAVY")], "appendix", 133, [14],
             note="Google BigQuery gdelt-bq.gdeltv2 (>10 TB GKG/Events tables); multi-TB scan out of scope."),
        comp("conflict_gdelt_govt_disapproval", 1/24, [gap("GDELT.GOVT_DISAPPROVAL", -1, "HEAVY")], "appendix", 133, [23],
             note="Google BigQuery gdelt-bq.gdeltv2 (>10 TB GKG/Events tables); multi-TB scan out of scope."),
        comp("conflict_gdelt_protests", 1/24, [gap("GDELT.PROTEST_INTENSITY", -1, "HEAVY")], "appendix", 133, [45],
             note="Google BigQuery gdelt-bq.gdeltv2 (>10 TB GKG/Events tables); multi-TB scan out of scope."),
    ]},
    # ---------------------------------------------------------------- Gaps in Wealth, Opportunity & Values (p.133)
    "wealth_values_gap": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("gini", 1/7, [alt("SI.POV.GINI", "exact", -1), alt("PIP.GINI", "substitute_source", -1)], "appendix", 133, [20]),
        comp("top1_income", 1/7, [alt("WID.TOP1_INCOME", "exact", -1)], "appendix", 133, [58]),
        comp("top10_income", 1/7, [alt("WID.TOP10_INCOME", "exact", -1), alt("SI.DST.10TH.10", "proxy_concept", -1), alt("PIP.DECILE10", "proxy_concept", -1)], "appendix", 133, [30, 58]),
        comp("top1_wealth", 1/7, [alt("WID.TOP1_WEALTH", "exact", -1)], "appendix", 133, [59]),
        comp("top10_wealth", 1/7, [alt("WID.TOP10_WEALTH", "exact", -1)], "appendix", 133, [59]),
        comp("equal_distribution_resources", 1/7, [alt("VDEM.v2xeg_eqdr", "proxy_concept", +1)], "appendix_concept", 133),
        comp("polarization", 1/7, [alt("VDEM.v2cacamps", "proxy_concept", -1), alt("VDEM.v2smpolsoc", "proxy_concept", +1)], "appendix_concept", 133),
    ]},
}

APPENDIX_GAUGE_MAP = {
    "Education": "strength_determinants/education",
    "Innovation & Technology": "strength_determinants/innovation_and_technology",
    "Cost Competitiveness": "strength_determinants/competitiveness",
    "Infrastructure & Investment": "infrastructure_and_investment",
    "Economic Output": "strength_determinants/economic_output",
    "Productivity/Output Growth": "future_growth",
    "Trade": "strength_determinants/trade",
    "Military Strength": "strength_determinants/military",
    "Financial Markets and Financial Center": "strength_determinants/financial_center",
    "Reserve Status": "strength_determinants/reserve_currency",
    "Indebtedness": "indebtedness_gauge",
    "Internal Conflict": "internal_conflict",
    "Rule of Law/Governance": "governance_rule_of_law",
    "Gaps in Wealth, Opportunity & Values": "wealth_values_gap",
    "Geology": "geology",
    "Character/Civility/Determination": "character_determination_civility",
    "Resource Allocation Efficiency": "resource_allocation_efficiency",
    "Acts of Nature": "acts_of_nature",
    "External Conflict": None,
    "Health Index": "health_index",
    "Happiness Index": "happiness_index",
}
EXCLUDED_COMPONENTS = {
    "external_order_cycle (whole tree)": "External Conflict is pairwise; descoped (OWNER_SKIP)",
    "economic_financial_cycle, internal_order_cycle, additional_measures wrappers": "not Appendix gauges; children promoted to top-level trees",
    "governance_rule_of_law: WGI government effectiveness, regulatory quality": "no Appendix counterpart (K-3)",
    "internal_conflict: WGI political stability (PV.EST)": "no Appendix counterpart (K-3)",
    "geology: OWID oil, gas, coal production": "uncited sources (K-3); EIA total energy production covers 'energy production'",
    "economic_output: nominal GDP and nominal GDP per capita": "Appendix specifies GDP 'adjusted for price differences'",
    "financial_center: domestic credit to private sector": "not cited as a financial-center measure",
    "capital_stock_growth: perpetual-inventory alternative": "no builder and not cited",
}

def iter_leaves(tree_dict, path=(), eff_weight=1.0):
    for name, node in tree_dict.items():
        curr_path = path + (name,)
        w = eff_weight * node.get("weight", 1.0)
        if "reference" in node:
            yield "/".join(curr_path), {"reference": node["reference"]}, w
        elif "components" in node:
            yield "/".join(curr_path), node["components"], w
        elif "children" in node:
            yield from iter_leaves(node["children"], curr_path, w)

def iter_leaf_nodes(tree_dict, path=(), eff_weight=1.0):
    for name, node in tree_dict.items():
        curr_path = path + (name,)
        w = eff_weight * node.get("weight", 1.0)
        if "components" in node:
            yield "/".join(curr_path), node, w
        elif "children" in node:
            yield from iter_leaf_nodes(node["children"], curr_path, w)

def check_tree_weights(tree_dict):
    out = []
    def walk(node, p):
        if "children" in node:
            t = sum(ch.get("weight", 0.0) for ch in node["children"].values())
            if abs(t - 1.0) > 1e-3:
                out.append((p, round(t, 4)))
            for k, ch in node["children"].items():
                walk(ch, f"{p}/{k}")
        elif "components" in node:
            t = sum(c.get("weight", 0.0) for c in node["components"])
            if abs(t - 1.0) > 1e-3:
                out.append((p + " (components)", round(t, 4)))
    for k, root in tree_dict.items():
        walk(root, k)
    return out

KINDED_LEAVES = [p for p, n, _ in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES) if "size_share" in n]
print(f"Tree: {len(RAY_DALIO_GAUGE_TREES)} top-level gauges, "
      f"{sum(len(c) for _, c, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(c, list))} components, "
      f"{len(KINDED_LEAVES)} with a size/intensity split.")
print("Weight sums that are not 1.0:", check_tree_weights(RAY_DALIO_GAUGE_TREES) or "none")

df_kinds = pd.DataFrame([
    {"gauge_path": p, "component": c["name"], "kind": c["kind"], "weight": round(c["weight"], 4), "primary_code": c["alts"][0].code}
    for p, n, _ in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES) if "size_share" in n for c in n["components"]
])
display(df_kinds)
```

    Tree: 14 top-level gauges, 179 components, 8 with a size/intensity split.
    Weight sums that are not 1.0: none

``` csv
,gauge_path,component,kind,weight,primary_code
0,strength_determinants/economic_output,gdp_ppp,size,0.7500,IMF.PPPGDP
1,strength_determinants/economic_output,gdp_pc_ppp,intensity,0.2500,IMF.PPPPC
2,strength_determinants/financial_center,market_cap,size,0.1000,CM.MKT.LCAP.CD
3,strength_determinants/financial_center,traded_value,size,0.1000,CM.MKT.TRAD.CD
4,strength_determinants/financial_center,intl_debt_sec,size,0.1000,BIS.DEBT_SEC.OUTSTANDING
...,...,...,...,...,...
57,geology,energy_self_suff,intensity,0.0833,EIA.ENERGY.SELF_SUFF
58,geology,net_exports_fuel,intensity,0.0833,DERIVED.NET_EXPORTS_FUEL_PCT_GDP
59,geology,net_exports_agri,intensity,0.0833,DERIVED.NET_EXPORTS_AGRI_PCT_GDP
60,geology,net_exports_food,intensity,0.0833,DERIVED.NET_EXPORTS_FOOD_PCT_GDP
61,geology,net_exports_metals,intensity,0.0833,DERIVED.NET_EXPORTS_MMTL_PCT_GDP
```

``` python
# 5b. Appendix Sources (64 A.7 + concept rows + W01-W20) & Master Retention (F-4, F-5)
APPENDIX_SOURCES = [
    (1, 'Access to essential health services', 'Social Progress Imperative', 183),
    (2, 'Aerospace and defense sector returns', 'Thomson Reuters', 183),
    (3, 'Agriculture, forestry, fishing value added', 'WDI', 183),
    (4, 'AI: new companies, patents, citations', 'CSET', 183),
    (5, 'Banking claims by currency and source country', 'BIS', 183),
    (6, 'Bloomberg Innovation Index', 'Bloomberg', 183),
    (7, 'Book titles per capita', 'CLIO Infra', 183),
    (8, 'Child mortality rate', 'Social Progress Imperative', 183),
    (9, 'Climate vulnerability and preparedness, subcomponents', 'ND-GAIN', 183),
    (10, 'CO2 emissions', 'CLIO Infra', 183),
    (11, 'Conflict intensity and count per capita', 'Cline Center', 183),
    (12, 'Construction permits score', 'WB Doing Business', 183),
    (13, 'Days lost to labor disputes', 'CLIO Infra', 183),
    (14, 'Discontent, populism, conflict terms in media', 'GDELT', 183),
    (15, 'Education spending', 'WDI', 183),
    (16, 'Educational attainment', 'Barro-Lee', 183),
    (17, 'Electricity production', 'NBER CHAT', 183),
    (18, 'Energy production and consumption', 'EIA', 183),
    (19, 'Enforcing contracts score', 'WB Doing Business', 183),
    (20, 'GINI coefficient', 'WDI', 183),
    (21, 'Google searches for political conflict terms', 'Google Trends', 183),
    (22, 'Google searches indicating discontent', 'Google Trends', 183),
    (23, 'Government disapproval, verbal opposition in news', 'GDELT', 183),
    (24, 'Gross expenditure on R&D', 'WIPO GII', 183),
    (25, 'Historical aviation passengers and cargo', 'NBER CHAT', 183),
    (26, 'Historical technology adoption', 'NBER CHAT', 183),
    (27, 'Homicide rate', 'Social Progress Imperative', 183),
    (28, 'Hours worked per week', 'World Inequality Database', 183),
    (29, 'Human Capital Index', 'World Bank', 183),
    (30, 'Income distributions', 'World Bank', 183),
    (31, 'Internal armed conflict', 'CLIO Infra', 183),
    (32, 'Internet users', 'NBER CHAT', 183),
    (33, 'Male labor force participation', 'World Bank', 183),
    (34, 'Metals and ores production', 'CLIO Infra', 183),
    (35, 'Nuclear weapon stockpile', 'Federation of American Scientists', 183),
    (36, 'Number of new patents', 'WIPO GII', 184),
    (37, 'Numeracy', 'CLIO Infra', 184),
    (38, 'OTC FX turnover', 'BIS', 184),
    (39, 'Particulate matter pollution', 'Social Progress Imperative', 184),
    (40, 'Patent applications', 'WDI', 184),
    (41, 'People displaced by conflict and violence', 'WDI', 184),
    (42, 'People using safely managed drinking water', 'World Bank', 184),
    (43, 'Prevalence of undernourishment', 'World Bank', 184),
    (44, 'Protecting investors value score', 'WB Doing Business', 184),
    (45, 'Protest intensity index', 'GDELT', 184),
    (46, 'Public sector corruption and theft', 'V-Dem', 184),
    (47, 'Rail lines opened and rail cargo', 'NBER CHAT', 184),
    (48, 'Real GDP per worker', 'Penn World Table', 184),
    (49, 'Real growth rate', 'World Bank', 184),
    (50, 'Renewable freshwater resources', 'WDI', 184),
    (51, 'Rigorous and impartial government score', 'V-Dem', 184),
    (52, 'Royalty and license fees', 'WIPO GII', 184),
    (53, 'Share of universities in top 500', 'Shanghai Ranking', 184),
    (54, 'Shipping tonnage by sail, steam, motor and total', 'NBER CHAT', 184),
    (55, 'Starting a business score', 'WB Doing Business', 184),
    (56, 'Suicide mortality rate', 'World Bank', 184),
    (57, 'Tariff rate', 'World Bank', 184),
    (58, 'Top 1% and top 10% income shares', 'World Inequality Database', 184),
    (59, 'Top 1% and top 10% wealth shares', 'World Inequality Database', 184),
    (60, 'Total labor disputes', 'CLIO Infra', 184),
    (61, 'Transparent laws with predictable enforcement', 'V-Dem', 184),
    (62, 'Universities founded', 'CLIO Infra', 184),
    (63, 'Number of new businesses, people creating businesses', 'WIPO GII', 184),
    (64, 'Number of new major websites', 'WIPO GII', 184),
    ("WVS", "World Values Survey items (8)", "World Values Survey", 177),
    ("GEM", "GEM fear of failure & entrepreneurship", "GEM", 179),
    ("GFCI", "Financial Center Index", "Z/Yen", 132),
    ("VACATION", "Vacation days", "ILO / National", 181),
    ("RETIRE", "Effective retirement age", "OECD", 181),
    ("EPL", "Employment protection / hiring-firing rigidity", "OECD", 181),
    ("WAGE", "Wages by education cohort", "ILO / OECD", 162),
    ("RATING", "Sovereign credit rating", "Rating agencies", 133),
    ("DEBT_FOR", "Foreign-held debt share", "IMF / National", 133),
    ("VC", "Venture capital funding", "VentureSource", 132),
    ("INFRA", "Infrastructure quality index", "WEF", 132),
    ("BIS_FX", "FX / debt-securities currency shares", "BIS", 133),
    ("WIPO_GII", "WIPO GII overall score", "WIPO", 132),
    ("OECD_SAV", "Household savings rate", "OECD", 158),
    ("ILO_CB", "Collective bargaining coverage", "ILO", 181),
    ("ILO_MINW", "Minimum wage relative to median wage", "OECD", 181),
    ("COFER", "Currency share of official reserves", "IMF COFER", 133),
    ("WHR_AFF", "Social support & positive affect surveys", "World Happiness Report", 136),
    ("COVID", "COVID outcomes (acts of nature)", "OWID", 133),
    # Appendix C weight-table rows (W01-W20)
    ("W01", "Life expectancy at birth", "World Bank", 136),
    ("W02", "Basic sanitation access", "World Bank", 136),
    ("W03", "Reported life satisfaction (1-10)", "World Happiness Report", 136),
    ("W04", "Change in dependency ratio, 10y fwd", "World Bank", 158),
    ("W05", "Investment % (non-residential fixed)", "World Bank", 158),
    ("W06", "Income volatility", "World Bank", 158),
    ("W07", "Inflation volatility", "World Bank", 158),
    ("W08", "Productivity of capital investments", "World Bank", 158),
    ("W09", "Growth in capital stock", "Penn World Table", 158),
    ("W10", "Transparency index", "Transparency International", 171),
    ("W11", "WEF: diversion of public funds", "V-Dem", 171),
    ("W12", "WEF: irregular payments and bribes", "V-Dem", 171),
    ("W13", "WEF: favoritism in govt decisions", "V-Dem", 171),
    ("W14", "WEF: burden of govt regulation", "World Bank WGI", 173),
    ("W15", "WEF: legal framework efficiency", "V-Dem", 175),
    ("W16", "WEF: property rights", "V-Dem", 175),
    ("W17", "Researchers", "WDI", 179),
    ("W18", "New trademark creation", "WDI", 179),
    ("W19", "Transfer payments to households", "WDI", 181),
    ("W20", "Government outlays", "WDI", 181),
]
SOURCE_REASON = {21: "OWNER_SKIP", 22: "OWNER_SKIP"}

CARRIED_SERIES = {"DERIVED.WORKING_AGE_GROWTH_FWD10", "DERIVED.WORKING_AGE_GROWTH_YOY"}
DERIVED_INPUTS = {
    "SP.POP.1564.TO", "PROJ.SP.POP.1564.TO", "SP.POP.DPND", "PROJ.SP.POP.DPND", "NY.GDP.MKTP.KD.ZG", "FP.CPI.TOTL.ZG",
    "NE.GDI.FTOT.ZS", "UNHCR.DISPLACED_TOTAL", "SP.POP.TOTL", "PWT.AVH",
    "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI", "PISA.MAT", "PISA.REA", "PISA.SCI",
    "GB.XPD.RSDV.GD.ZS", "NY.GDP.MKTP.CD", "SP.POP.SCIE.RD.P6", "MS.MIL.XPND.CD", "MS.MIL.TOTL.P1", "IP.PAT.RESD",
    "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT", "TX.VAL.MRCH.CD.WT", "TM.VAL.MRCH.CD.WT",
    "TX.VAL.FUEL.ZS.UN", "TM.VAL.FUEL.ZS.UN", "TX.VAL.AGRI.ZS.UN", "TM.VAL.AGRI.ZS.UN",
    "TX.VAL.FOOD.ZS.UN", "TM.VAL.FOOD.ZS.UN", "TX.VAL.MMTL.ZS.UN", "TM.VAL.MMTL.ZS.UN",
    "BIS.TC.N.PCT_GDP", "FS.AST.PRVT.GD.ZS", "IMF.GGXWDG_NGDP",
    "EIA.ENERGY.PRODUCTION_QBTU", "EIA.ENERGY.CONSUMPTION_QBTU",
    "WB.QEDS.EXT_DEBT_USD", "IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_LENDING_RATE",
}
TREE_CODES = {a.code for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list) for c in comps for a in c["alts"]}
KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES

if not df_master.attrs.get("retained"):
    df_full = df_master
df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)].reset_index(drop=True)
df_master.attrs["retained"] = True
_trimmed = df_full[~df_full["indicator_code"].isin(KEEP_CODES)].groupby("indicator_code")["country_code"].nunique()
print(f"Retention: kept {df_master['indicator_code'].nunique()} series ({len(df_master):,} rows); trimmed {len(_trimmed)} with no consumer.")
_expected_derived = {c for c in TREE_CODES if c.startswith("DERIVED.") or c == "EIA.ENERGY.SELF_SUFF"} | CARRIED_SERIES
_missing_der = sorted(_expected_derived - set(df_master["indicator_code"]))
print("Derived series expected by tree/checks but not built:", _missing_der or "none")
```

    Retention: kept 173 series (1,243,436 rows); trimmed 10 with no consumer.
    Derived series expected by tree/checks but not built: ['DERIVED.MFS_REAL_RATE', 'DERIVED.NET_EXPORTS_AGRI_PCT_GDP', 'DERIVED.NET_EXPORTS_FOOD_PCT_GDP', 'DERIVED.NET_EXPORTS_FUEL_PCT_GDP', 'DERIVED.NET_EXPORTS_MMTL_PCT_GDP', 'DERIVED.PISA_MEAN', 'DERIVED.QEDS_EXT_DEBT_PCT_GDP']

``` python
# 5c. Coverage Panel (S-1), Dynamic Screen (S-2), Single-Series Resolve (S-3), & Derived Ledger (F-4)
import copy

LANDLOCKED = {
    "AFG", "AND", "ARM", "AUT", "AZE", "BLR", "BTN", "BOL", "BWA", "BFA", "BDI", "CAF", "TCD", "CZE",
    "ETH", "HUN", "KAZ", "KGZ", "LAO", "LSO", "LIE", "LUX", "MWI", "MLI", "MDA", "MNG", "NPL", "NER",
    "MKD", "PRY", "RWA", "SMR", "SRB", "SVK", "SSD", "SWZ", "CHE", "TJK", "TKM", "UGA", "UZB", "VAT",
    "ZMB", "ZWE",
}
INELIGIBLE = {
    "IMF.COFER_SHARE": EURO_AREA,
    "BIS.FX_TURNOVER_SHARE": EURO_AREA,
    "BIS.INTL_DEBT_CCY_SHARE": EURO_AREA,
    "UNCTAD.LSCI": LANDLOCKED,
}

# --- S-1: Raw Coverage Panel df_cov (includes projections, no thresholds) ---
cov_panel_rows = []
for code, g in df_master.groupby("indicator_code"):
    excl = INELIGIBLE.get(code, set())
    elig = [c for c in UNIVERSE if c not in excl]
    elig_set = set(elig)
    n_elig = len(elig)
    elig_obs_total = float(OBS_WEIGHTS[elig].sum())
    g_elig = g[g["country_code"].isin(elig_set)]
    for yr, gy in g_elig.groupby("year"):
        rep = set(gy["country_code"].unique())
        n_rep = len(rep)
        cov = n_rep / n_elig if n_elig else 0.0
        cov_obs = float(OBS_WEIGHTS[list(rep)].sum()) / elig_obs_total if elig_obs_total > 0 else 0.0
        cov_panel_rows.append({
            "indicator_code": code,
            "year": int(yr),
            "n_eligible": n_elig,
            "n_reporting": n_rep,
            "cov": round(cov, 4),
            "cov_obs": round(cov_obs, 4),
            "is_projection": bool(gy["is_projection"].all()),
        })

df_cov = pd.DataFrame(cov_panel_rows).sort_values(["indicator_code", "year"]).reset_index(drop=True)
print(f"S-1 df_cov built: {len(df_cov):,} indicator-years across {df_cov['indicator_code'].nunique()} series.")

# Example: aggregate df_cov across 2015-2024 for health_index components
_health_codes = [a.code for c in RAY_DALIO_GAUGE_TREES["health_index"]["components"] for a in c["alts"]]
_ex = df_cov[(df_cov["indicator_code"].isin(_health_codes)) & (df_cov["year"].between(2015, 2024))]
display(_ex.groupby("indicator_code", as_index=False).agg(
    years=("year", "count"), mean_cov=("cov", "mean"), mean_cov_obs=("cov_obs", "mean")
).round(3))

# --- S-2: Dynamic Outlier + Rankable-Recency Screen (actuals only, non-interpolated) ---
screen_rows = []
for code, g in df_master.groupby("indicator_code"):
    actuals = g[~g["is_projection"]]
    ev = actuals if not actuals.empty else g
    excl = INELIGIBLE.get(code, set())
    elig = [c for c in UNIVERSE if c not in excl]
    elig_set = set(elig)
    elig_w = float(OBS_WEIGHTS[elig].sum())
    ev_elig = ev[ev["country_code"].isin(elig_set)]

    all_rep = set(ev_elig["country_code"].unique())
    recent_rep = set(ev_elig[ev_elig["year"] >= STALE_BEFORE]["country_code"].unique())
    w_cov = 100.0 * float(OBS_WEIGHTS[list(all_rep)].sum()) / elig_w if elig_w > 0 else 0.0
    w_rec = 100.0 * float(OBS_WEIGHTS[list(recent_rep)].sum()) / elig_w if elig_w > 0 else 0.0
    cs = ev_elig.groupby("year")["country_code"].nunique()
    rankable_recent = bool((cs[cs.index >= STALE_BEFORE] >= MIN_CROSS_SECTION).any())
    latest_actual = int(ev_elig["year"].max()) if not ev_elig.empty else int(ev["year"].max())

    screen_rows.append({
        "indicator_code": code,
        "n_eligible": len(elig),
        "n_countries": len(all_rep),
        "weighted_cov_%": round(w_cov, 2),
        "weighted_recent_%": round(w_rec, 2),
        "latest_actual_year": latest_actual,
        "rankable_recent": rankable_recent,
    })

df_screen = pd.DataFrame(screen_rows)
med_cov = float(df_screen["weighted_cov_%"].median())
iqr_cov = float(df_screen["weighted_cov_%"].quantile(0.75) - df_screen["weighted_cov_%"].quantile(0.25))
fence_cov = med_cov - 3.0 * iqr_cov

med_rec = float(df_screen["weighted_recent_%"].median())
iqr_rec = float(df_screen["weighted_recent_%"].quantile(0.75) - df_screen["weighted_recent_%"].quantile(0.25))
fence_rec = med_rec - 3.0 * iqr_rec

df_screen["flagged"] = (
    (df_screen["weighted_cov_%"] < fence_cov)
    | (df_screen["weighted_recent_%"] < fence_rec)
    | (~df_screen["rankable_recent"])
)
df_screen["screen_reason"] = np.where(
    ~df_screen["flagged"], "",
    np.where(df_screen["latest_actual_year"] < STALE_BEFORE, "DISCONTINUED", "LOW_COVERAGE"),
)
print(f"S-2 Screen fences: weighted_cov_% median={med_cov:.1f}, IQR={iqr_cov:.1f}, fence={fence_cov:.2f} | "
      f"weighted_recent_% median={med_rec:.1f}, IQR={iqr_rec:.1f}, fence={fence_rec:.2f}")
print(f"S-2 Flagged: {int(df_screen['flagged'].sum())} / {len(df_screen)} series "
      f"({df_screen.loc[df_screen['flagged'], 'screen_reason'].value_counts().to_dict()})")
display(df_screen[df_screen["flagged"]].sort_values(["screen_reason", "weighted_recent_%"]))

# Appendix E comparison (informational)
APPENDIX_E_EXPECTED_DROPS = {
    "IC.CNST.PRMT.DFRN.DB1619", "IC.CNST.PRMT.DFRN.DB0615", "PROT.MINOR.INV.DFRN.DB1519", "PROT.MINOR.INV.DFRN.DB0614",
    "ENF.CONT.COEN.DB1719.DFRN", "ENF.CONT.COEN.DB0415.DFRN", "IC.REG.DFRN.PC.DFRN", "IC.CRED.ACC.LGL.RGHT.012.XD.DB1519.DFRN",
    "BAR.SCHL.25UP", "HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS", "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI",
    "DERIVED.PISA_MEAN", "LP.LPI.OVRL.XQ", "IS.SHP.GCNW.XQ", "IS.RRS.TOTL.KM", "IS.RRS.GOOD.MT.K6",
    "MS.MIL.TOTL.P1", "DERIVED.PER_CAPITA.MS.MIL.TOTL.P1", "NY.GDP.TOTL.RT.ZS", "ILO.COLLECTIVE_BARGAINING_COVERAGE",
    "DT.DOD.DECT.GN.ZS", "DT.TDS.DECT.EX.ZS", "FR.INR.LEND", "FR.INR.RINR",
    "ILO.HOURS_WEEKLY_MALE", "ILO.HOURS_WEEKLY_TOTAL", "ILO.STRIKES_DAYS_NOT_WORKED", "ILO.STRIKES_COUNT",
    "OECD.HH_SAVINGS_RATE", "OECD.MIN_WAGE_RATIO",
}
_flagged_set = set(df_screen.loc[df_screen["flagged"], "indicator_code"])
_exp_present = APPENDIX_E_EXPECTED_DROPS & set(df_screen["indicator_code"])
print("Appendix E diff (expected-but-kept):", sorted(_exp_present - _flagged_set) or "none")
print("Appendix E diff (flagged-but-not-expected):", sorted(_flagged_set - _exp_present) or "none")
for _w in ("BIS.CBPOL.POLICY_RATE_END", "BIS.CBPOL.POLICY_RATE_AVG", "BIS.LBS.CROSSBORDER_CLAIMS", "BIS.FX_TURNOVER_VALUE"):
    _r = df_screen[df_screen["indicator_code"] == _w]
    if not _r.empty:
        _rr = _r.iloc[0]
        print(f"  Watch {_w}: flagged={_rr['flagged']} ({_rr['screen_reason'] or 'KEEP'}), "
              f"rankable_recent={_rr['rankable_recent']}, w_cov={_rr['weighted_cov_%']}, w_rec={_rr['weighted_recent_%']}")

# --- S-3: Deterministic Single-Series Resolve Step ---
_TIER_RANK = {"exact": 0, "substitute_source": 1, "proxy_concept": 2}
_screen_map = df_screen.set_index("indicator_code").to_dict("index")
_res_rows = []

def _gauge_name(lp):
    p = lp.split("/")
    return p[1] if p[0] == "strength_determinants" else p[0]

def _resolve_node(node, path_parts):
    lp = "/".join(path_parts)
    if "reference" in node:
        return copy.deepcopy(node)
    if "components" in node:
        surviving = []
        for c in node["components"]:
            ordered = sorted(enumerate(c["alts"]), key=lambda t: (_TIER_RANK.get(t[1].tier, 99), t[0]))
            chosen = None
            rejected = []
            had_data_reasons = []
            for _, a in ordered:
                if a.status == "GAP":
                    rejected.append(f"{a.code}:GAP({a.reason})")
                    continue
                info = _screen_map.get(a.code)
                if info is None:
                    rejected.append(f"{a.code}:NO_ROWS")
                    continue
                if info["flagged"]:
                    rejected.append(f"{a.code}:{info['screen_reason']}")
                    had_data_reasons.append(info["screen_reason"])
                    continue
                chosen = a
                break

            if chosen is not None:
                c_new = copy.deepcopy(c)
                c_new["nominal_weight"] = c["weight"]
                c_new["alts"] = [chosen]
                surviving.append(c_new)
                _res_rows.append({
                    "gauge": _gauge_name(lp), "leaf_path": lp, "component": c["name"],
                    "kind": c.get("kind", ""), "nominal_weight": c["weight"],
                    "resolved_code": chosen.code, "resolved_tier": chosen.tier,
                    "state": "live", "reason": "", "rejected": "; ".join(rejected),
                })
            else:
                if had_data_reasons:
                    st, rsn = "dropped", had_data_reasons[0]
                elif all(a.status == "GAP" for a in c["alts"]):
                    st, rsn = "gap", c["alts"][0].reason
                else:
                    st, rsn = "dead", "NO_ROWS"
                _res_rows.append({
                    "gauge": _gauge_name(lp), "leaf_path": lp, "component": c["name"],
                    "kind": c.get("kind", ""), "nominal_weight": c["weight"],
                    "resolved_code": "", "resolved_tier": "",
                    "state": st, "reason": rsn, "rejected": "; ".join(rejected),
                })

        if not surviving:
            return None
        tot_w = sum(c["weight"] for c in surviving)
        for c in surviving:
            c["weight"] = c["weight"] / tot_w
        out_node = copy.deepcopy(node)
        out_node["components"] = surviving
        return out_node

    if "children" in node:
        res_children = {}
        for ch_k, ch_v in node["children"].items():
            rc = _resolve_node(ch_v, path_parts + (ch_k,))
            if rc is not None:
                res_children[ch_k] = rc
        if not res_children:
            return None
        tot_cw = sum(ch.get("weight", 1.0) for ch in res_children.values())
        for ch in res_children.values():
            ch["weight"] = ch.get("weight", 1.0) / tot_cw
        out_node = copy.deepcopy(node)
        out_node["children"] = res_children
        return out_node
    return None

trees_resolved = {}
for t_name, t_node in RAY_DALIO_GAUGE_TREES.items():
    rn = _resolve_node(t_node, (t_name,))
    if rn is not None:
        trees_resolved[t_name] = rn
    else:
        print(f"NOTICE (M-7): top-level tree '{t_name}' has zero surviving components after S-3 resolution.")
        trees_resolved[t_name] = {"weight": t_node.get("weight", 1.0), "provenance": t_node.get("provenance", "heuristic"), "components": []}

df_resolution = pd.DataFrame(_res_rows)
print("S-3 Resolution state counts:", df_resolution["state"].value_counts().to_dict())

# Per-gauge share of nominal weight dropped/unavailable
_nom_leaf_w = {lp: lw for lp, _, lw in iter_leaves(RAY_DALIO_GAUGE_TREES)}
df_res_eff = df_resolution.copy()
df_res_eff["nom_eff_w"] = df_res_eff["leaf_path"].map(_nom_leaf_w) * df_res_eff["nominal_weight"]
_g_tot = df_res_eff.groupby("gauge")["nom_eff_w"].sum()
_g_drop = df_res_eff[df_res_eff["state"] != "live"].groupby("gauge")["nom_eff_w"].sum()
_g_s2 = df_res_eff[df_res_eff["state"] == "dropped"].groupby("gauge")["nom_eff_w"].sum()
df_drop_summary = pd.DataFrame({
    "screen_dropped_share": (_g_s2 / _g_tot).fillna(0.0).round(3),
    "total_unavailable_share": (_g_drop / _g_tot).fillna(0.0).round(3),
})
display(df_drop_summary)

# Post-drop effective size_share for the 8 tagged gauges
_eff_sz = []
for lp, node, _ in iter_leaf_nodes(trees_resolved):
    if "size_share" in node:
        sz_w = sum(c["weight"] for c in node["components"] if c.get("kind") == "size")
        _eff_sz.append({"gauge_path": lp, "nominal_size_share": node["size_share"], "post_drop_size_share": round(sz_w, 3),
                        "surviving_comps": len(node["components"])})
display(pd.DataFrame(_eff_sz))

# M-7: Check APPENDIX_GAUGE_MAP targets
for g_label, g_path in APPENDIX_GAUGE_MAP.items():
    if g_path is None:
        continue
    parts = g_path.split("/")
    cur = trees_resolved.get(parts[0])
    for p in parts[1:]:
        cur = (cur or {}).get("children", {}).get(p)
    if cur is None or (isinstance(cur.get("components"), list) and len(cur["components"]) == 0):
        print(f"NOTICE (M-7): Mapped gauge '{g_label}' ({g_path}) has zero surviving components after resolution.")

# --- F-4: Derived Ledger computed from df_resolution (S-3) + df_master ---
_TIER_STATUS = {"exact": "live", "substitute_source": "substitute", "proxy_concept": "proxy"}
_TIER_ORDER = {"exact": 0, "substitute_source": 1, "proxy_concept": 2}
_res_lookup = df_resolution.set_index(["leaf_path", "component"]).to_dict("index")
_cov_stats = df_master[~df_master["is_projection"]].groupby("indicator_code").agg(
    n=("country_code", "nunique"), last=("year", "max")
)
_consumers = defaultdict(list)
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for _i in _c["cites"]:
                _consumers[_i].append((_lp, _c))

def build_ledger():
    rows = []
    for sid, indicator, source, page in APPENDIX_SOURCES:
        cons = _consumers.get(sid, [])
        if not cons:
            status, reason = "skipped", SOURCE_REASON.get(sid, "NO_CONSUMER")
            used_codes = []
        else:
            res_items = [_res_lookup[(lp, c["name"])] for lp, c in cons if (lp, c["name"]) in _res_lookup]
            live_items = [r for r in res_items if r["state"] == "live"]
            if live_items:
                best = min(live_items, key=lambda r: _TIER_ORDER.get(r["resolved_tier"], 99))
                status, reason = _TIER_STATUS[best["resolved_tier"]], ""
                used_codes = sorted({r["resolved_code"] for r in live_items})
            else:
                dropped_items = [r for r in res_items if r["state"] == "dropped"]
                dead_items = [r for r in res_items if r["state"] == "dead"]
                if dropped_items:
                    status, reason = "dropped", dropped_items[0]["reason"]
                elif dead_items:
                    status, reason = "dead", "NO_ROWS"
                else:
                    gap_items = [r for r in res_items if r["state"] == "gap"]
                    status, reason = "gap", (gap_items[0]["reason"] if gap_items else "NO_PUBLIC_ROUTE")
                used_codes = sorted({a.code for _, c in cons for a in c["alts"] if a.code in _cov_stats.index})

        rows.append({
            "id": sid, "indicator": indicator, "source": source, "page": page,
            "components": len(cons),
            "codes_with_data": ", ".join(used_codes),
            "n_countries": max((int(_cov_stats.loc[c, "n"]) for c in used_codes if c in _cov_stats.index), default=0),
            "latest_year": max((int(_cov_stats.loc[c, "last"]) for c in used_codes if c in _cov_stats.index), default=np.nan),
            "status": status, "reason": reason,
        })
    return pd.DataFrame(rows)

df_ledger = build_ledger()
print("Ledger status counts:", df_ledger["status"].value_counts().to_dict())
print("Ledger reasons:", df_ledger.loc[df_ledger["reason"] != "", "reason"].value_counts().to_dict())
display(df_ledger)
```

    S-1 df_cov built: 10,753 indicator-years across 173 series.

``` csv
,indicator_code,years,mean_cov,mean_cov_obs
0,EN.ATM.PM25.MC.M3,9,0.800,0.944
1,SH.DYN.MORT,10,0.784,0.916
2,SH.H2O.BASW.ZS,10,0.827,0.976
3,SH.H2O.SMDW.ZS,10,0.599,0.857
4,SH.STA.BASS.ZS,10,0.814,0.975
5,SH.STA.SMSS.ZS,10,0.576,0.923
6,SH.UHC.SRVS.CV.XD,9,0.780,0.915
7,SN.ITK.DEFC.ZS,10,0.666,0.884
8,SN.ITK.MSFI.ZS,10,0.512,0.842
9,SP.DYN.LE00.IN,10,0.864,0.977
10,UNHCR.DISPLACED_PCT_POP,10,0.774,0.941
```

    S-2 Screen fences: weighted_cov_% median=94.6, IQR=5.4, fence=78.52 | weighted_recent_% median=93.0, IQR=34.2, fence=-9.40
    S-2 Flagged: 34 / 173 series ({'DISCONTINUED': 22, 'LOW_COVERAGE': 12})

``` csv
,indicator_code,n_eligible,n_countries,weighted_cov_%,weighted_recent_%,latest_actual_year,rankable_recent,flagged,screen_reason
4,BAR.SCHL.25UP,250,144,93.01,0.00,2010,False,True,DISCONTINUED
20,COVID.EXCESS_MORTALITY_PSCORE,250,125,93.08,0.00,2022,False,True,DISCONTINUED
25,DERIVED.DEPENDENCY_RATIO_CHG_FWD10,250,216,97.66,0.00,2015,False,True,DISCONTINUED
31,DERIVED.PER_CAPITA.MS.MIL.TOTL.P1,250,174,91.46,0.00,2020,False,True,DISCONTINUED
35,DERIVED.WORKING_AGE_GROWTH_FWD10,250,216,97.66,0.00,2015,False,True,DISCONTINUED
40,EIA.ELECTRICITY.GENERATION.BKWH,250,185,94.81,0.00,1981,False,True,DISCONTINUED
41,EIA.ENERGY.CONSUMPTION_QBTU,250,191,99.13,0.00,1991,False,True,DISCONTINUED
42,EIA.ENERGY.PRODUCTION_QBTU,250,210,99.20,0.00,1992,False,True,DISCONTINUED
43,EIA.ENERGY.SELF_SUFF,250,187,99.13,0.00,1991,False,True,DISCONTINUED
45,ENF.CONT.COEN.DB0415.DFRN,250,188,93.49,0.00,2014,False,True,DISCONTINUED
46,ENF.CONT.COEN.DB1719.DFRN,250,190,93.50,0.00,2019,False,True,DISCONTINUED
47,ER.H2O.INTR.K3,250,183,91.96,0.00,2022,False,True,DISCONTINUED
64,IC.CNST.PRMT.DFRN.DB0615,250,188,93.49,0.00,2014,False,True,DISCONTINUED
65,IC.CNST.PRMT.DFRN.DB1619,250,190,93.50,0.00,2019,False,True,DISCONTINUED
66,IC.CRED.ACC.LGL.RGHT.012.XD.DB1519.DFRN,250,190,93.50,0.00,2019,False,True,DISCONTINUED
67,IC.REG.DFRN.PC.DFRN,250,190,93.50,0.00,2019,False,True,DISCONTINUED
68,ILO.COLLECTIVE_BARGAINING_COVERAGE,250,99,89.31,0.00,2020,False,True,DISCONTINUED
87,LP.LPI.OVRL.XQ,250,169,92.97,0.00,2022,False,True,DISCONTINUED
88,MS.MIL.TOTL.P1,250,174,91.46,0.00,2020,False,True,DISCONTINUED
100,NY.GDP.TOTL.RT.ZS,250,213,97.62,0.00,2021,False,True,DISCONTINUED
112,PROT.MINOR.INV.DFRN.DB1519,250,190,93.50,0.00,2019,False,True,DISCONTINUED
127,SH.STA.SUIC.P5,250,185,91.96,0.00,2021,False,True,DISCONTINUED
37,DT.DOD.DECT.GN.ZS,250,122,8.16,8.15,2025,True,True,LOW_COVERAGE
38,DT.TDS.DECT.EX.ZS,250,122,8.16,8.15,2025,True,True,LOW_COVERAGE
70,ILO.HOURS_WEEKLY_TOTAL,250,44,41.81,10.41,2025,False,True,LOW_COVERAGE
72,ILO.STRIKES_DAYS_NOT_WORKED,250,80,88.79,10.56,2024,False,True,LOW_COVERAGE
69,ILO.HOURS_WEEKLY_MALE,250,44,47.01,12.54,2025,False,True,LOW_COVERAGE
71,ILO.STRIKES_COUNT,250,85,88.06,17.48,2024,False,True,LOW_COVERAGE
51,FR.INR.LEND,250,148,68.39,19.20,2025,True,True,LOW_COVERAGE
52,FR.INR.RINR,250,148,68.39,19.20,2025,True,True,LOW_COVERAGE
55,GC.DOD.TOTL.GD.ZS,250,109,69.75,44.66,2024,True,True,LOW_COVERAGE
49,FM.LBL.BMNY.ZG,250,166,62.50,46.01,2025,True,True,LOW_COVERAGE
107,OECD.MIN_WAGE_RATIO,250,33,67.07,67.07,2025,True,True,LOW_COVERAGE
105,OECD.HH_SAVINGS_RATE,250,35,76.38,76.36,2025,True,True,LOW_COVERAGE
```

    Appendix E diff (expected-but-kept): none
    Appendix E diff (flagged-but-not-expected): ['COVID.EXCESS_MORTALITY_PSCORE', 'DERIVED.DEPENDENCY_RATIO_CHG_FWD10', 'DERIVED.WORKING_AGE_GROWTH_FWD10', 'EIA.ELECTRICITY.GENERATION.BKWH', 'EIA.ENERGY.CONSUMPTION_QBTU', 'EIA.ENERGY.PRODUCTION_QBTU', 'EIA.ENERGY.SELF_SUFF', 'ER.H2O.INTR.K3', 'FM.LBL.BMNY.ZG', 'GC.DOD.TOTL.GD.ZS', 'SH.STA.SUIC.P5']
      Watch BIS.CBPOL.POLICY_RATE_END: flagged=False (KEEP), rankable_recent=True, w_cov=80.39, w_rec=57.87
      Watch BIS.CBPOL.POLICY_RATE_AVG: flagged=False (KEEP), rankable_recent=True, w_cov=80.39, w_rec=57.87
      Watch BIS.FX_TURNOVER_VALUE: flagged=False (KEEP), rankable_recent=True, w_cov=93.37, w_rec=88.32
    NOTICE (M-7): top-level tree 'acts_of_nature' has zero surviving components after S-3 resolution.
    S-3 Resolution state counts: {'live': 106, 'gap': 28, 'dead': 23, 'dropped': 22}

``` csv
gauge,screen_dropped_share,total_unavailable_share
acts_of_nature,0.333,1.000
character_determination_civility,0.000,0.333
economic_output,0.000,0.000
education,0.000,0.000
financial_center,0.000,0.367
geology,0.283,0.717
governance_rule_of_law,0.000,0.500
happiness_index,0.100,0.775
health_index,0.000,0.075
indebtedness_gauge,0.350,0.450
infrastructure_and_investment,0.083,0.667
innovation_and_technology,0.000,0.267
internal_conflict,0.333,0.500
military,0.333,0.417
productivity_gauge,0.125,0.193
reserve_currency,0.000,0.333
resource_allocation_efficiency,0.200,0.200
trade,0.000,0.375
wealth_values_gap,0.000,0.000
```

``` csv
,gauge_path,nominal_size_share,post_drop_size_share,surviving_comps
0,strength_determinants/economic_output,0.75,0.750,2
1,strength_determinants/financial_center,0.50,0.474,5
2,strength_determinants/military,0.75,0.857,3
3,strength_determinants/innovation_and_technology,0.50,0.455,8
4,strength_determinants/trade,0.75,0.600,2
5,strength_determinants/education,0.50,0.500,9
6,infrastructure_and_investment,0.50,0.500,4
7,geology,0.50,0.706,3
```

    NOTICE (M-7): Mapped gauge 'Acts of Nature' (acts_of_nature) has zero surviving components after resolution.
    Ledger status counts: {'live': 44, 'gap': 16, 'dropped': 12, 'skipped': 10, 'dead': 9, 'proxy': 7, 'substitute': 5}
    Ledger reasons: {'NO_ROWS': 9, 'DISCONTINUED': 9, 'NO_CONSUMER': 8, 'PROPRIETARY': 4, 'MANUAL_DOWNLOAD': 4, 'NO_PUBLIC_ROUTE': 4, 'OWNER_SKIP': 3, 'LOW_COVERAGE': 3, 'HEAVY': 3}

``` csv
,id,indicator,source,page,components,codes_with_data,n_countries,latest_year,status,reason
0,1,Access to essential health services,Social Progress Imperative,183,1,SH.UHC.SRVS.CV.XD,195,2023.0,substitute,
1,2,Aerospace and defense sector returns,Thomson Reuters,183,0,,0,NaN,skipped,NO_CONSUMER
2,3,"Agriculture, forestry, fishing value added",WDI,183,0,,0,NaN,skipped,NO_CONSUMER
3,4,"AI: new companies, patents, citations",CSET,183,1,,0,NaN,gap,OWNER_SKIP
4,5,Banking claims by currency and source country,BIS,183,1,,0,NaN,dead,NO_ROWS
...,...,...,...,...,...,...,...,...,...,...
98,W16,WEF: property rights,V-Dem,175,1,VDEM.v2xcl_prpty,176,2025.0,proxy,
99,W17,Researchers,WDI,179,1,SP.POP.SCIE.RD.P6,145,2024.0,live,
100,W18,New trademark creation,WDI,179,1,,0,NaN,dead,NO_ROWS
101,W19,Transfer payments to households,WDI,181,1,GC.XPN.TRFT.ZS,154,2024.0,live,
102,W20,Government outlays,WDI,181,1,GC.XPN.TOTL.GD.ZS,161,2024.0,live,
```

``` python
# 6. Simplified Non-Stitching Scoring Engine (S-4: internal linear interpolation only, zero extrapolation)
def _stack_all(m):
    try:
        return m.stack(future_stack=True)
    except TypeError:
        return m.stack(dropna=False)

def run_gauge_engine(df, trees, year_floor=1950, min_cross_section=30, universe=None, write_outputs=True):
    countries = list(UNIVERSE if universe is None else universe)
    non_proj = df[~df["is_projection"].astype(bool)] if (not df.empty and "is_projection" in df.columns) else df
    if not non_proj.empty:
        last_actual_year = int(non_proj["year"].max())
        years = list(range(year_floor, last_actual_year + 1))
    else:
        years = [2024]

    resolved_codes = {
        a.code
        for _, comps, _ in iter_leaves(trees)
        if isinstance(comps, list)
        for c in comps
        for a in c.get("alts", [])[:1]
    }
    code_dirs = defaultdict(set)
    for _, comps, _ in iter_leaves(trees):
        if isinstance(comps, list):
            for c in comps:
                for a in c.get("alts", [])[:1]:
                    code_dirs[a.code].add(a.direction)

    # 1. Pivot resolved indicators into consecutive years x countries & apply internal linear interpolation
    wide = {}
    if not non_proj.empty and "indicator_code" in non_proj.columns:
        sub_df = non_proj[non_proj["indicator_code"].isin(resolved_codes)]
        for code, g in sub_df.groupby("indicator_code"):
            w = g.pivot_table(index="year", columns="country_code", values="value", aggfunc="first")
            w = w.reindex(index=years, columns=countries)
            excl = INELIGIBLE.get(code, set()) if "INELIGIBLE" in globals() else set()
            if excl:
                drop_cols = [c for c in w.columns if c in excl]
                if drop_cols:
                    w[drop_cols] = np.nan
            # D19a: internal linear interpolation only; zero extrapolation outside [first, last] actual
            wide[code] = w.interpolate(method="linear", axis=0, limit_area="inside")

    empty_mat = pd.DataFrame(np.nan, index=years, columns=countries)

    # 2. Rank within each year (post-interpolation) iff n >= min_cross_section
    ranked_mats = {}
    rank_support_rows = []
    min_n = max(2, int(min_cross_section))
    for code, w in wide.items():
        counts = w.count(axis=1)
        for y in years:
            rank_support_rows.append({"indicator_code": code, "year": y, "n_ranked": int(counts.get(y, 0))})
        for d in code_dirs.get(code, ()):
            directed = w * d
            r_df = empty_mat.copy()
            for y in years:
                n = int(counts.get(y, 0))
                if n >= min_n:
                    row = directed.loc[y].dropna()
                    rk = row.rank(method="average", ascending=True)
                    r_df.loc[y, rk.index] = (rk - 1.0) / (n - 1.0) * 100.0
            ranked_mats[(code, d)] = r_df
    df_rank_support = pd.DataFrame(rank_support_rows, columns=["indicator_code", "year", "n_ranked"])

    # 3. Single-series component scores and leaf aggregation
    comp_score_records, leaf_scores, leaf_w_pres = [], {}, {}
    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        if not comps:
            leaf_scores[leaf_path] = empty_mat.copy()
            leaf_w_pres[leaf_path] = pd.DataFrame(0.0, index=years, columns=countries)
            continue
        scores, weights = [], []
        for comp in comps:
            a = comp["alts"][0]
            c_score = ranked_mats.get((a.code, a.direction), empty_mat)
            scores.append(c_score)
            weights.append(comp.get("weight", 1.0))

            st = _stack_all(c_score).reset_index()
            st.columns = ["year", "country_code", "score"]
            st["code"] = a.code
            st["observed"] = st["score"].notna()
            st["leaf_path"] = leaf_path
            st["component_name"] = comp["name"]
            comp_score_records.append(st)

        num = pd.DataFrame(0.0, index=years, columns=countries)
        den = num.copy()
        for wt, s in zip(weights, scores):
            num += wt * s.fillna(0.0)
            den += wt * s.notna().astype(float)
        tot_w = sum(weights)
        leaf_scores[leaf_path] = num / den.replace(0.0, np.nan)
        leaf_w_pres[leaf_path] = den / tot_w if tot_w > 0 else den

    comp_cols = ["country_code", "year", "leaf_path", "component_name", "code", "score", "observed"]
    df_comp_scores = (pd.concat(comp_score_records, ignore_index=True)[comp_cols]
                      if comp_score_records else pd.DataFrame(columns=comp_cols))

    # 4. Bottom-up node scores; @references evaluated on demand
    node_scores, node_w_pres, node_records = {}, {}, []
    done_trees, in_progress = set(), set()

    def eval_tree(name):
        if name in done_trees or name in in_progress:
            return
        in_progress.add(name)
        walk_eval(trees[name], name)
        in_progress.discard(name)
        done_trees.add(name)

    def walk_eval(node, path_str):
        if "reference" in node:
            ref_path = "/".join(node["reference"].lstrip("@").split("."))
            top = ref_path.split("/")[0]
            if top not in done_trees and top in trees:
                eval_tree(top)
            s = node_scores.get(ref_path, empty_mat.copy())
            wp = node_w_pres.get(ref_path, pd.DataFrame(0.0, index=years, columns=countries))
        elif "components" in node:
            s = leaf_scores.get(path_str, empty_mat.copy())
            wp = leaf_w_pres.get(path_str, pd.DataFrame(0.0, index=years, columns=countries))
        else:
            ch_s, ch_w, ch_wp = [], [], []
            for ch_name, ch_node in node.get("children", {}).items():
                cs, cwp = walk_eval(ch_node, f"{path_str}/{ch_name}")
                ch_s.append(cs); ch_w.append(ch_node.get("weight", 1.0)); ch_wp.append(cwp)
            num = pd.DataFrame(0.0, index=years, columns=countries)
            den, wpn = num.copy(), num.copy()
            for wt, cs, cwp in zip(ch_w, ch_s, ch_wp):
                num += wt * cs.fillna(0.0)
                den += wt * cs.notna().astype(float)
                wpn += wt * cwp.fillna(0.0)
            tot_cw = sum(ch_w)
            s = num / den.replace(0.0, np.nan)
            wp = wpn / tot_cw if tot_cw > 0 else wpn

        node_scores[path_str], node_w_pres[path_str] = s, wp
        rec = _stack_all(s).reset_index()
        rec.columns = ["year", "country_code", "score"]
        rec["weight_present"] = _stack_all(wp).values
        rec["node_path"] = path_str
        node_records.append(rec)
        return s, wp

    for tree_name in trees:
        eval_tree(tree_name)

    node_cols = ["country_code", "year", "node_path", "score", "weight_present"]
    df_node_scores = (pd.concat(node_records, ignore_index=True)[node_cols]
                      if node_records else pd.DataFrame(columns=node_cols))

    if write_outputs:
        df_comp_scores.to_parquet(OUT_DIR / "component_scores.parquet", index=False)
        df_node_scores.to_parquet(OUT_DIR / "node_scores.parquet", index=False)
        df_rank_support.to_parquet(OUT_DIR / "rank_support.parquet", index=False)
        print("Engine complete! Outputs written to data/dalitest/out/.")
    return df_comp_scores, df_node_scores, df_rank_support

df_comp_scores, df_node_scores, df_rank_support = run_gauge_engine(
    df_master, trees_resolved, year_floor=YEAR_FLOOR, min_cross_section=MIN_CROSS_SECTION
)
```

    Engine complete! Outputs written to data/dalitest/out/.

``` python
# 6c. Quality-Only Views & Empire Score Quality-Only (M-4)
def quality_only_scores(df_comp, trees):
    out = []
    for path, node, _ in iter_leaf_nodes(trees):
        if "size_share" not in node:
            continue
        w = {c["name"]: c["weight"] for c in node["components"] if c.get("kind") == "intensity"}
        if not w:
            continue
        sub = df_comp[(df_comp["leaf_path"] == path) & df_comp["component_name"].isin(w) & df_comp["score"].notna()].copy()
        if sub.empty:
            continue
        sub["w"] = sub["component_name"].map(w)
        sub["ws"] = sub["score"] * sub["w"]
        g = sub.groupby(["country_code", "year"], as_index=False).agg(ws=("ws", "sum"), w=("w", "sum"))
        g["score"] = g["ws"] / g["w"]
        g["weight_present"] = g["w"] / sum(w.values())
        g["gauge_path"] = path
        out.append(g[["country_code", "year", "gauge_path", "score", "weight_present"]])
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=["country_code", "year", "gauge_path", "score", "weight_present"])

def empire_quality_scores(df_qual):
    """M-4: Renormalised D15 weights across the 6 intensity-tagged determinants (competitiveness & reserve_currency excluded)."""
    q_dets = ["economic_output", "financial_center", "military", "innovation_and_technology", "trade", "education"]
    q_weights = {f"strength_determinants/{k}": EMPIRE_RAW[k] for k in q_dets}
    tot_qw = sum(q_weights.values())
    sub = df_qual[df_qual["gauge_path"].isin(q_weights) & df_qual["score"].notna()].copy()
    if sub.empty:
        return pd.DataFrame(columns=["country_code", "year", "score", "weight_present"])
    sub["w"] = sub["gauge_path"].map(q_weights)
    sub["ws"] = sub["score"] * sub["w"]
    g = sub.groupby(["country_code", "year"], as_index=False).agg(ws=("ws", "sum"), w=("w", "sum"))
    g["score"] = g["ws"] / g["w"]
    g["weight_present"] = g["w"] / tot_qw
    return g[["country_code", "year", "score", "weight_present"]]

df_quality_scores = quality_only_scores(df_comp_scores, trees_resolved)
df_empire_quality = empire_quality_scores(df_quality_scores)
print("Empire Score Quality-only computed over 6 intensity-tagged determinants (competitiveness and reserve_currency excluded: no Quality-only view).")

_resolved_kinded = [p for p, n, _ in iter_leaf_nodes(trees_resolved) if "size_share" in n]
_tot = df_node_scores[df_node_scores["node_path"].isin(_resolved_kinded)].rename(columns={"node_path": "gauge_path", "score": "total"})
df_views = _tot.merge(
    df_quality_scores.rename(columns={"score": "quality_only", "weight_present": "wp_quality"}),
    on=["country_code", "year", "gauge_path"], how="left",
)
_v = df_views[(df_views["year"] == ASOF_YEAR) & df_views["country_code"].isin(DALIO_24)].copy()
_v = _v.assign(gauge=_v["gauge_path"].str.split("/").str[-1])
print(f"Total vs Quality-only at {ASOF_YEAR} (Dalio-24), 0-100 percent ranks:")
display(_v.pivot_table(index="country_code", columns="gauge", values=["total", "quality_only"]).round(0))
```

    Empire Score Quality-only computed over 6 intensity-tagged determinants (competitiveness and reserve_currency excluded: no Quality-only view).
    Total vs Quality-only at 2023 (Dalio-24), 0-100 percent ranks:

``` csv
gauge.country_code,quality_only.economic_output,quality_only.education,quality_only.financial_center,quality_only.geology,quality_only.infrastructure_and_investment,quality_only.innovation_and_technology,quality_only.military,quality_only.trade,total.economic_output,total.education,total.financial_center,total.geology,total.infrastructure_and_investment,total.innovation_and_technology,total.military,total.trade
ARG,64.0,71.0,NaN,71.0,27.0,42.0,54.0,38.0,80.0,79.0,23.0,89.0,56.0,55.0,59.0,59.0
AUS,88.0,88.0,84.0,91.0,56.0,80.0,95.0,80.0,90.0,84.0,84.0,94.0,74.0,85.0,74.0,85.0
BRA,55.0,47.0,79.0,74.0,20.0,61.0,53.0,38.0,86.0,73.0,77.0,91.0,57.0,74.0,66.0,68.0
CAN,86.0,89.0,89.0,83.0,53.0,79.0,84.0,81.0,91.0,85.0,90.0,93.0,74.0,85.0,72.0,88.0
CHE,96.0,87.0,87.0,32.0,83.0,88.0,84.0,97.0,85.0,74.0,87.0,37.0,83.0,86.0,66.0,94.0
CHN,60.0,63.0,85.0,53.0,98.0,78.0,64.0,45.0,90.0,85.0,89.0,86.0,99.0,89.0,94.0,78.0
DEU,90.0,80.0,74.0,19.0,56.0,90.0,87.0,86.0,95.0,85.0,81.0,63.0,76.0,94.0,74.0,94.0
ESP,79.0,60.0,72.0,17.0,46.0,65.0,80.0,72.0,89.0,73.0,73.0,61.0,69.0,76.0,70.0,84.0
FRA,85.0,78.0,NaN,35.0,52.0,84.0,88.0,78.0,93.0,84.0,86.0,72.0,74.0,89.0,96.0,90.0
GBR,85.0,84.0,NaN,40.0,25.0,88.0,93.0,79.0,93.0,88.0,92.0,65.0,60.0,92.0,97.0,91.0
IDN,45.0,33.0,64.0,82.0,89.0,32.0,33.0,29.0,84.0,56.0,61.0,92.0,91.0,60.0,62.0,62.0
IND,33.0,32.0,85.0,44.0,89.0,67.0,40.0,19.0,82.0,67.0,85.0,82.0,94.0,81.0,90.0,65.0
ITA,84.0,58.0,NaN,13.0,54.0,71.0,81.0,75.0,92.0,73.0,51.0,57.0,73.0,81.0,72.0,87.0
JPN,81.0,80.0,91.0,9.0,81.0,91.0,73.0,65.0,94.0,88.0,93.0,56.0,90.0,95.0,71.0,84.0
KOR,84.0,90.0,91.0,12.0,87.0,99.0,90.0,77.0,91.0,86.0,88.0,46.0,92.0,97.0,74.0,87.0
MEX,59.0,40.0,57.0,56.0,48.0,28.0,51.0,57.0,85.0,68.0,61.0,82.0,71.0,51.0,65.0,78.0
NLD,94.0,79.0,NaN,9.0,54.0,85.0,91.0,96.0,88.0,77.0,73.0,32.0,70.0,87.0,71.0,97.0
RUS,74.0,77.0,62.0,80.0,64.0,67.0,86.0,48.0,92.0,84.0,67.0,93.0,80.0,77.0,97.0,73.0
SAU,91.0,65.0,74.0,88.0,82.0,52.0,98.0,70.0,91.0,76.0,70.0,76.0,88.0,62.0,76.0,80.0
SGP,99.0,62.0,86.0,1.0,71.0,95.0,99.0,99.0,86.0,56.0,86.0,9.0,75.0,91.0,72.0,97.0
TUR,70.0,53.0,72.0,19.0,87.0,69.0,66.0,54.0,88.0,75.0,70.0,67.0,90.0,77.0,68.0,73.0
USA,95.0,94.0,92.0,72.0,37.0,96.0,99.0,68.0,98.0,97.0,96.0,91.0,68.0,98.0,100.0,87.0
ZAF,45.0,51.0,83.0,75.0,15.0,34.0,36.0,41.0,74.0,70.0,76.0,83.0,48.0,53.0,53.0,63.0
```

``` python
# 7a. QA Reports (S-5, M-8: displayed, not saved)
from IPython.display import display

def show(title, df, n=60):
    print(f"=== {title} ({len(df)} rows) ===")
    display(df.head(n) if n else df)

wide_map = {code: g.set_index(["year", "country_code"])["value"] for code, g in df_master.groupby("indicator_code")}
code_leaf_map, _tier_sets = defaultdict(list), defaultdict(set)
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for _a in _c["alts"]:
                code_leaf_map[_a.code].append(_lp)
                _tier_sets[_a.code].add(_a.tier)

def _gauge(leaf_path):
    p = leaf_path.split("/")
    return p[1] if p[0] == "strength_determinants" else p[0]

# 1. Series health (from df_cov + S-2 screen)
_src_map = df_master.groupby("indicator_code")["source"].first().to_dict()
_proj_map = df_master.groupby("indicator_code")["is_projection"].any().to_dict()
_deg_map = df_master.groupby("indicator_code")["value"].nunique().lt(5).to_dict()

df_health = df_screen.copy()
df_health["gauge"] = df_health["indicator_code"].map(lambda c: _gauge(code_leaf_map[c][0]) if code_leaf_map.get(c) else "unassigned")
df_health["source"] = df_health["indicator_code"].map(_src_map)
df_health["eligible_cov_%"] = (df_health["n_countries"] / df_health["n_eligible"] * 100).round(1)
df_health["degenerate"] = df_health["indicator_code"].map(_deg_map)
df_health["has_projection"] = df_health["indicator_code"].map(_proj_map)
df_health = df_health[[
    "gauge", "indicator_code", "source", "n_eligible", "n_countries", "eligible_cov_%",
    "weighted_cov_%", "weighted_recent_%", "latest_actual_year", "rankable_recent",
    "flagged", "screen_reason", "degenerate", "has_projection",
]].sort_values(["gauge", "weighted_cov_%"], ascending=[True, False])
show("1. Series health (df_cov + S-2)", df_health, None)

# 2. Registry
def classify_series(code):
    if code in code_leaf_map:
        return "stand_in" if _tier_sets[code] == {"proxy_concept"} else "wired"
    if code in CARRIED_SERIES:
        return "carried"
    return "derived_input" if code in DERIVED_INPUTS else "no_consumer"

df_registry = (df_master.groupby("indicator_code").agg(
    source=("source", "first"), n_countries=("country_code", "nunique"),
    first_year=("year", "min"), last_year=("year", "max")
).reset_index().rename(columns={"indicator_code": "code"}))
df_registry["status"] = df_registry["code"].map(classify_series)
df_registry["leaves"] = df_registry["code"].map(lambda c: "; ".join(sorted(set(code_leaf_map.get(c, [])))))
print("2. Registry status counts:", df_registry["status"].value_counts().to_dict())

# 3. Candidate coverage & dead candidates
cov_rows = []
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for i, a in enumerate(_c["alts"]):
                g = wide_map.get(a.code)
                rep = set(g.index.get_level_values("country_code")) if g is not None else set()
                cov_rows.append({
                    "leaf": _lp, "component": _c["name"], "alt_index": i, "code": a.code, "tier": a.tier,
                    "countries": len(rep),
                    "weighted_cov_%": round(OBS_WEIGHTS[list(rep)].sum() * 100, 1) if rep else 0.0,
                    "gap": a.status == "GAP", "reason": a.reason or "", "dead": (not rep) and a.status != "GAP",
                })
df_alt_cov = pd.DataFrame(cov_rows)
show("3. Dead candidates (in tree, not GAP, 0 rows)", df_alt_cov[df_alt_cov["dead"]], None)

# 4. Effective-weights tree export (M-8)
_res_map = df_resolution.set_index(["leaf_path", "component"]).to_dict("index")
eff_rows = []
for _lp, _node, _lw in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES):
    for _c in _node["components"]:
        rinfo = _res_map.get((_lp, _c["name"]), {})
        eff_prov = "appendix" if (_node.get("provenance") == "appendix" and _c["basis"] == "appendix") else "heuristic"
        eff_rows.append({
            "gauge": _gauge(_lp), "leaf_path": _lp, "component": _c["name"], "kind": _c.get("kind", ""),
            "basis": _c["basis"], "page": _c["page"], "cites": _c["cites"],
            "nominal_weight": _c["weight"], "effective_weight": _lw * _c["weight"],
            "effective_provenance": eff_prov,
            "resolved_code": rinfo.get("resolved_code", ""),
            "resolved_tier": rinfo.get("resolved_tier", "") or "none",
            "state": rinfo.get("state", "dead"),
            "drop_reason": rinfo.get("reason", ""),
            "alts": " > ".join(f"{a.code}[{a.tier[:3]},{a.direction:+d}" + (f",{a.reason}" if a.status == "GAP" else "") + "]" for a in _c["alts"]),
        })
df_eff = pd.DataFrame(eff_rows)
show("4. Tree export / effective weights (M-8)", df_eff, 25)

def _share(col):
    t = df_eff.pivot_table(index="gauge", columns=col, values="effective_weight", aggfunc="sum", fill_value=0.0)
    return t.div(t.sum(axis=1), axis=0).round(3)

_dropped_share = (df_eff.assign(_is_drop=df_eff["state"] != "live")
                  .groupby("gauge")
                  .apply(lambda g: g.loc[g["_is_drop"], "effective_weight"].sum() / g["effective_weight"].sum())
                  .rename("unavailable_share").round(3).to_frame())
eff_summary = pd.concat({"by_state": _share("state"), "by_tier": _share("resolved_tier"), "by_basis": _share("basis"), "summary": _dropped_share}, axis=1)
print("Share of each gauge's nominal weight (competitiveness is a @reference and not expanded here):")
display(eff_summary)

# 5. Direction map (ambiguous signs)
dir_rows = []
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for a in _c["alts"]:
                amb = any(k in a.code for k in ["CPI", "INFLATION", "CBPOL", "TRFT", "TOTL.GD.ZS", "EPL", "COLLECTIVE"]) or ("cost" in _c["name"] and "GDP" in a.code)
                dir_rows.append({"code": a.code, "leaf_path": _lp, "direction": a.direction, "ambiguous": amb, "tier": a.tier})
df_dir = pd.DataFrame(dir_rows).drop_duplicates(["code", "leaf_path"])
show("5. Direction map: ambiguous signs", df_dir[df_dir["ambiguous"]], None)

# 6. Agreement between alternatives (S-5: direction-signed value * direction)
agree = []
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            alts = _c["alts"]
            for i in range(len(alts)):
                for j in range(i + 1, len(alts)):
                    c1, d1 = alts[i].code, alts[i].direction
                    c2, d2 = alts[j].code, alts[j].direction
                    if c1 in wide_map and c2 in wide_map:
                        al = pd.concat([wide_map[c1] * d1, wide_map[c2] * d2], axis=1, keys=["v1", "v2"]).dropna()
                        tg = al[al.index.get_level_values("country_code").isin(TARGET_SET)]
                        agree.append({
                            "leaf_path": _lp, "component": _c["name"],
                            "alt_1": f"{c1}({d1:+d})", "alt_2": f"{c2}({d2:+d})",
                            "overlap": len(al), "target_overlap": len(tg),
                            "spearman_global": round(spearmanr(al["v1"], al["v2"])[0], 3) if len(al) >= 5 else np.nan,
                            "spearman_target": round(spearmanr(tg["v1"], tg["v2"])[0], 3) if len(tg) >= 5 else np.nan,
                        })
df_agreement = pd.DataFrame(agree)
show("6. Agreement between alternatives (direction-signed)", df_agreement, None)

# 7. Resolution table (S-3)
show("7. Resolution table (S-3)", df_resolution, None)
```

    === 1. Series health (df_cov + S-2) (173 rows) ===

``` csv
,gauge,indicator_code,source,n_eligible,n_countries,eligible_cov_%,weighted_cov_%,weighted_recent_%,latest_actual_year,rankable_recent,flagged,screen_reason,degenerate,has_projection
20,acts_of_nature,COVID.EXCESS_MORTALITY_PSCORE,OWID,250,125,50.0,93.08,0.00,2022,False,True,DISCONTINUED,False,False
97,economic_output,NY.GDP.MKTP.PP.KD,WB-WDI,250,199,79.6,97.45,97.41,2025,True,False,,False,False
99,economic_output,NY.GDP.PCAP.PP.KD,WB-WDI,250,199,79.6,97.45,97.41,2025,True,False,,False,False
84,economic_output,IMF.PPPGDP,IMF-WEO,250,195,78.0,95.32,95.32,2025,True,False,,False,True
85,economic_output,IMF.PPPPC,IMF-WEO,250,195,78.0,95.32,95.32,2025,True,False,,False,True
...,...,...,...,...,...,...,...,...,...,...,...,...,...,...
165,wealth_values_gap,VDEM.v2xeg_eqdr,VDEM,250,176,70.4,94.63,94.63,2025,True,False,,False,False
110,wealth_values_gap,PIP.DECILE10,WB-PIP,250,172,68.8,89.38,48.09,2025,True,False,,False,False
111,wealth_values_gap,PIP.GINI,WB-PIP,250,172,68.8,89.38,48.09,2025,True,False,,False,False
129,wealth_values_gap,SI.DST.10TH.10,WB-WDI,250,171,68.4,87.68,48.09,2025,True,False,,False,False
130,wealth_values_gap,SI.POV.GINI,WB-WDI,250,171,68.4,87.68,48.09,2025,True,False,,False,False
```

    2. Registry status counts: {'wired': 121, 'stand_in': 37, 'derived_input': 13, 'carried': 2}
    === 3. Dead candidates (in tree, not GAP, 0 rows) (38 rows) ===

``` csv
,leaf,component,alt_index,code,tier,countries,weighted_cov_%,gap,reason,dead
5,health_index,homicide,0,VC.IHR.PSRC.P5,substitute_source,0,0.0,False,,True
16,happiness_index,good_social_support_network,0,WHR.SOCIAL_SUPPORT,substitute_source,0,0.0,False,,True
20,productivity_gauge/what_you_pay_vs_what_you_ge...,quality,0,DERIVED.PISA_MEAN,exact,0,0.0,False,,True
21,productivity_gauge/what_you_pay_vs_what_you_ge...,quality,1,HD.HCI.HLOS,proxy_concept,0,0.0,False,,True
26,productivity_gauge/what_you_pay_vs_what_you_ge...,attainment,3,HD.HCI.EYRS,proxy_concept,0,0.0,False,,True
49,productivity_gauge/culture/corruption,transparency_index,1,CC.EST,proxy_concept,0,0.0,False,,True
55,productivity_gauge/culture/corruption,surveys_favoritism,1,GE.EST,proxy_concept,0,0.0,False,,True
59,productivity_gauge/culture/bureaucracy,regulation_burden,0,RQ.EST,proxy_concept,0,0.0,False,,True
63,productivity_gauge/culture/rule_of_law,property_rights,1,RL.EST,proxy_concept,0,0.0,False,,True
65,productivity_gauge/culture/rule_of_law,protecting_investors,1,PROT.MINOR.INV.DFRN.DB0614,substitute_source,0,0.0,False,,True
86,productivity_gauge/culture/innovation,outputs_new_businesses,0,IC.BUS.NREG,substitute_source,0,0.0,False,,True
89,productivity_gauge/culture/innovation,outputs_trademarks,0,IP.TMK.RSCT,exact,0,0.0,False,,True
118,indebtedness_gauge/debt_levels_and_flow,foreign_ccy_debt,2,DERIVED.QEDS_EXT_DEBT_PCT_GDP,proxy_concept,0,0.0,False,,True
124,indebtedness_gauge/monetary_policy,policy_rate,2,IMF.MFS_IR_POLICY_RATE,substitute_source,0,0.0,False,,True
126,indebtedness_gauge/monetary_policy,real_interest_rate,1,DERIVED.MFS_REAL_RATE,proxy_concept,0,0.0,False,,True
128,indebtedness_gauge/monetary_policy,lending_rate,1,IMF.MFS_IR_LENDING_RATE,substitute_source,0,0.0,False,,True
138,strength_determinants/financial_center,intl_debt_sec,0,BIS.DEBT_SEC.OUTSTANDING,exact,0,0.0,False,,True
139,strength_determinants/financial_center,banking_claims,0,BIS.LBS.CROSSBORDER_CLAIMS,exact,0,0.0,False,,True
146,strength_determinants/reserve_currency,intl_debt_ccy_share,0,BIS.INTL_DEBT_CCY_SHARE,exact,0,0.0,False,,True
166,strength_determinants/trade,merch_exports_usd,0,TX.VAL.MRCH.CD.WT,exact,0,0.0,False,,True
172,strength_determinants/education,pisa,0,DERIVED.PISA_MEAN,exact,0,0.0,False,,True
173,strength_determinants/education,pisa,1,HD.HCI.HLOS,proxy_concept,0,0.0,False,,True
178,strength_determinants/education,years_schooling,3,HD.HCI.EYRS,proxy_concept,0,0.0,False,,True
187,infrastructure_and_investment,air_passengers,0,IS.AIR.PSGR,exact,0,0.0,False,,True
188,infrastructure_and_investment,air_freight,0,IS.AIR.GOOD.MT.K1,exact,0,0.0,False,,True
189,infrastructure_and_investment,rail_lines,0,IS.RRS.TOTL.KM,exact,0,0.0,False,,True
190,infrastructure_and_investment,rail_freight,0,IS.RRS.GOOD.MT.K6,exact,0,0.0,False,,True
197,infrastructure_and_investment,port_connectivity,0,IS.SHP.GCNW.XQ,proxy_concept,0,0.0,False,,True
198,infrastructure_and_investment,port_connectivity,1,UNCTAD.LSCI,substitute_source,0,0.0,False,,True
199,infrastructure_and_investment,internet_users,0,IT.NET.USER.ZS,exact,0,0.0,False,,True
214,geology,net_exports_fuel,0,DERIVED.NET_EXPORTS_FUEL_PCT_GDP,exact,0,0.0,False,,True
215,geology,net_exports_agri,0,DERIVED.NET_EXPORTS_AGRI_PCT_GDP,exact,0,0.0,False,,True
216,geology,net_exports_food,0,DERIVED.NET_EXPORTS_FOOD_PCT_GDP,exact,0,0.0,False,,True
217,geology,net_exports_metals,0,DERIVED.NET_EXPORTS_MMTL_PCT_GDP,exact,0,0.0,False,,True
227,governance_rule_of_law,rule_of_law_wgi,0,RL.EST,substitute_source,0,0.0,False,,True
228,governance_rule_of_law,corruption_wgi,0,CC.EST,substitute_source,0,0.0,False,,True
231,acts_of_nature,climate_vulnerability,0,NDGAIN.VULNERABILITY,proxy_concept,0,0.0,False,,True
232,acts_of_nature,disaster_readiness,0,NDGAIN.READINESS,substitute_source,0,0.0,False,,True
```

    === 4. Tree export / effective weights (M-8) (179 rows) ===

``` csv
,gauge,leaf_path,component,kind,basis,page,cites,nominal_weight,effective_weight,effective_provenance,resolved_code,resolved_tier,state,drop_reason,alts
0,health_index,health_index,life_expectancy,,appendix,136,[W01],0.300000,0.300000,appendix,SP.DYN.LE00.IN,exact,live,,"SP.DYN.LE00.IN[exa,+1]"
1,health_index,health_index,food_insecurity,,appendix,136,[43],0.150000,0.150000,appendix,SN.ITK.DEFC.ZS,exact,live,,"SN.ITK.DEFC.ZS[exa,-1] > SN.ITK.MSFI.ZS[pro,-1]"
2,health_index,health_index,essential_health_services,,appendix,136,[1],0.150000,0.150000,appendix,SH.UHC.SRVS.CV.XD,substitute_source,live,,"SH.UHC.SRVS.CV.XD[sub,+1]"
3,health_index,health_index,child_mortality,,appendix,136,[8],0.100000,0.100000,appendix,SH.DYN.MORT,substitute_source,live,,"SH.DYN.MORT[sub,-1]"
4,health_index,health_index,homicide,,appendix,136,[27],0.075000,0.075000,appendix,,none,dead,NO_ROWS,"VC.IHR.PSRC.P5[sub,-1]"
5,health_index,health_index,displaced_population,,appendix,136,[41],0.075000,0.075000,appendix,UNHCR.DISPLACED_PCT_POP,substitute_source,live,,"UNHCR.DISPLACED_PCT_POP[sub,-1]"
6,health_index,health_index,air_pollution,,appendix,136,[39],0.050000,0.050000,appendix,EN.ATM.PM25.MC.M3,substitute_source,live,,"EN.ATM.PM25.MC.M3[sub,-1]"
7,health_index,health_index,safely_managed_drinking_water,,appendix,136,[42],0.050000,0.050000,appendix,SH.H2O.SMDW.ZS,exact,live,,"SH.H2O.SMDW.ZS[exa,+1] > SH.H2O.BASW.ZS[pro,+1]"
8,health_index,health_index,basic_sanitation,,appendix,136,[W02],0.050000,0.050000,appendix,SH.STA.BASS.ZS,exact,live,,"SH.STA.BASS.ZS[exa,+1] > SH.STA.SMSS.ZS[pro,+1]"
9,happiness_index,happiness_index,share_reported_happy,,appendix,136,[WVS],0.225000,0.225000,appendix,,none,gap,MANUAL_DOWNLOAD,"WVS.HAPPY[exa,+1,MANUAL_DOWNLOAD]"
10,happiness_index,happiness_index,share_reported_daily_enjoyment,,appendix_concept,136,[WHR_AFF],0.225000,0.225000,heuristic,,none,gap,PROBED_FAILED,"WHR.POSITIVE_AFFECT[exa,+1,PROBED_FAILED]"
11,happiness_index,happiness_index,life_satisfaction,,appendix,136,"[WHR_AFF, W03]",0.225000,0.225000,appendix,WHR.LIFE_LADDER,exact,live,,"WHR.LIFE_LADDER[exa,+1] > WHR.CANTRIL_LADDER[s..."
12,happiness_index,happiness_index,good_social_support_network,,appendix,136,[WHR_AFF],0.225000,0.225000,appendix,,none,dead,NO_ROWS,"WHR.SOCIAL_SUPPORT[sub,+1]"
13,happiness_index,happiness_index,suicide_rate,,appendix,136,[56],0.100000,0.100000,appendix,,none,dropped,DISCONTINUED,"SH.STA.SUIC.P5[exa,-1]"
14,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,cost_proxy,,appendix_concept,160,[WAGE],0.333333,0.058333,heuristic,IMF.NGDPDPC,proxy_concept,live,,"IMF.NGDPDPC[pro,-1] > NY.GDP.PCAP.CD[pro,-1]"
15,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,quality,,appendix_concept,162,[29],0.333333,0.058333,heuristic,UIS.CR3,proxy_concept,live,,"DERIVED.PISA_MEAN[exa,+1] > HD.HCI.HLOS[pro,+1..."
16,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,attainment,,appendix,162,[16],0.333333,0.058333,heuristic,HDR.MYS,substitute_source,live,,"BAR.SCHL.25UP[exa,+1] > HDR.MYS[sub,+1] > HDR...."
17,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,cost_proxy,,appendix_concept,165,[WAGE],0.500000,0.087500,heuristic,IMF.NGDPDPC,proxy_concept,live,,"IMF.NGDPDPC[pro,-1] > NY.GDP.PCAP.CD[pro,-1]"
18,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,output_per_worker,,appendix,165,[48],0.500000,0.087500,heuristic,PWT.RGDPO_PER_WORKER,exact,live,,"PWT.RGDPO_PER_WORKER[exa,+1] > SL.GDP.PCAP.EM...."
19,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,avg_hours,,appendix,158,[28],0.666667,0.116667,appendix,DERIVED.PWT_HOURS_WEEKLY,proxy_concept,live,,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEK..."
20,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,dependency_ratio_10y_fwd_change,,appendix,158,[W04],0.333333,0.058333,appendix,,none,dropped,DISCONTINUED,"DERIVED.DEPENDENCY_RATIO_CHG_FWD10[exa,-1]"
21,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,investment_pct_gdp,,appendix,158,[W05],0.176136,0.030824,appendix,NE.GDI.FTOT.ZS,exact,live,,"NE.GDI.FTOT.ZS[exa,+1] > IMF.NID_NGDP[pro,+1] ..."
22,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,household_savings_rate,,appendix,158,[OECD_SAV],0.176136,0.030824,appendix,IMF.NGSD_NGDP,proxy_concept,live,,"OECD.HH_SAVINGS_RATE[exa,+1] > IMF.NGSD_NGDP[p..."
23,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,capital_productivity,,appendix,158,[W08],0.176136,0.030824,appendix,DERIVED.CAPITAL_PRODUCTIVITY,exact,live,,"DERIVED.CAPITAL_PRODUCTIVITY[exa,+1]"
24,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,capital_stock_growth,,appendix,158,[W09],0.176136,0.030824,appendix,PWT.RKNA_GROWTH,exact,live,,"PWT.RKNA_GROWTH[exa,+1]"
```

    Share of each gauge's nominal weight (competitiveness is a @reference and not expanded here):

``` csv
gauge,by_state.dead,by_state.dropped,by_state.gap,by_state.live,by_tier.exact,by_tier.none,by_tier.proxy_concept,by_tier.substitute_source,by_basis.appendix,by_basis.appendix_concept,by_basis.appendix_source,summary.unavailable_share
acts_of_nature,0.667,0.333,0.000,0.000,0.000,1.000,0.000,0.000,1.000,0.000,0.000,1.000
character_determination_civility,0.000,0.000,0.333,0.667,0.500,0.333,0.167,0.000,1.000,0.000,0.000,0.333
economic_output,0.000,0.000,0.000,1.000,1.000,0.000,0.000,0.000,0.000,1.000,0.000,0.000
education,0.000,0.000,0.000,1.000,0.833,0.000,0.083,0.083,0.417,0.583,0.000,0.000
financial_center,0.200,0.000,0.167,0.633,0.633,0.367,0.000,0.000,0.200,0.800,0.000,0.367
geology,0.333,0.283,0.100,0.283,0.200,0.717,0.083,0.000,0.300,0.700,0.000,0.717
governance_rule_of_law,0.500,0.000,0.000,0.500,0.000,0.500,0.250,0.250,0.000,1.000,0.000,0.500
happiness_index,0.225,0.100,0.450,0.225,0.225,0.775,0.000,0.000,0.775,0.225,0.000,0.775
health_index,0.075,0.000,0.000,0.925,0.550,0.075,0.000,0.375,1.000,0.000,0.000,0.075
indebtedness_gauge,0.000,0.350,0.100,0.550,0.500,0.450,0.050,0.000,0.000,1.000,0.000,0.450
infrastructure_and_investment,0.500,0.083,0.083,0.333,0.333,0.667,0.000,0.000,0.000,0.417,0.583,0.667
innovation_and_technology,0.000,0.000,0.267,0.733,0.650,0.267,0.083,0.000,0.633,0.367,0.000,0.267
internal_conflict,0.000,0.333,0.167,0.500,0.000,0.500,0.333,0.167,0.667,0.333,0.000,0.500
military,0.000,0.333,0.083,0.583,0.583,0.417,0.000,0.000,0.250,0.750,0.000,0.417
productivity_gauge,0.023,0.125,0.045,0.807,0.338,0.193,0.405,0.065,0.742,0.258,0.000,0.193
reserve_currency,0.333,0.000,0.000,0.667,0.667,0.333,0.000,0.000,0.000,1.000,0.000,0.333
resource_allocation_efficiency,0.000,0.200,0.000,0.800,0.800,0.200,0.000,0.000,0.000,1.000,0.000,0.200
trade,0.375,0.000,0.000,0.625,0.625,0.375,0.000,0.000,0.000,1.000,0.000,0.375
wealth_values_gap,0.000,0.000,0.000,1.000,0.714,0.000,0.286,0.000,0.714,0.286,0.000,0.000
```

    === 5. Direction map: ambiguous signs (19 rows) ===

``` csv
,code,leaf_path,direction,ambiguous,tier
18,IMF.NGDPDPC,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,proxy_concept
19,NY.GDP.PCAP.CD,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,proxy_concept
28,IMF.NGDPDPC,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,proxy_concept
29,NY.GDP.PCAP.CD,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,proxy_concept
47,DERIVED.INFLATION_VOL10,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,exact
48,TI.CPI,productivity_gauge/culture/corruption,1,True,exact
97,GC.XPN.TRFT.ZS,productivity_gauge/culture/self_sufficiency,-1,True,exact
98,GC.XPN.TOTL.GD.ZS,productivity_gauge/culture/self_sufficiency,-1,True,exact
100,ILO.COLLECTIVE_BARGAINING_COVERAGE,productivity_gauge/culture/self_sufficiency,-1,True,exact
101,OECD.EPL,productivity_gauge/culture/self_sufficiency,-1,True,exact
105,GC.DOD.TOTL.GD.ZS,indebtedness_gauge/debt_levels_and_flow,-1,True,substitute_source
111,GC.NLD.TOTL.GD.ZS,indebtedness_gauge/debt_levels_and_flow,1,True,substitute_source
122,BIS.CBPOL.POLICY_RATE_END,indebtedness_gauge/monetary_policy,-1,True,exact
123,BIS.CBPOL.POLICY_RATE_AVG,indebtedness_gauge/monetary_policy,-1,True,substitute_source
130,IMF.PCPIPCH,indebtedness_gauge/monetary_policy,1,True,exact
131,FP.CPI.TOTL.ZG,indebtedness_gauge/monetary_policy,1,True,substitute_source
181,SE.XPD.TOTL.GD.ZS,strength_determinants/education,1,True,exact
205,OECD.EPL,resource_allocation_efficiency,-1,True,exact
223,GC.XPN.TRFT.ZS,character_determination_civility,-1,True,exact
```

    === 6. Agreement between alternatives (direction-signed) (84 rows) ===

``` csv
,leaf_path,component,alt_1,alt_2,overlap,target_overlap,spearman_global,spearman_target
0,health_index,food_insecurity,SN.ITK.DEFC.ZS(-1),SN.ITK.MSFI.ZS(-1),1197,695,0.849,0.695
1,health_index,safely_managed_drinking_water,SH.H2O.SMDW.ZS(+1),SH.H2O.BASW.ZS(+1),3716,2092,0.880,0.875
2,health_index,basic_sanitation,SH.STA.BASS.ZS(+1),SH.STA.SMSS.ZS(+1),3569,2068,0.806,0.726
3,happiness_index,life_satisfaction,WHR.LIFE_LADDER(+1),WHR.CANTRIL_LADDER(+1),2089,1257,1.000,1.000
4,productivity_gauge/what_you_pay_vs_what_you_ge...,cost_proxy,IMF.NGDPDPC(-1),NY.GDP.PCAP.CD(-1),7905,4188,0.992,0.996
...,...,...,...,...,...,...,...,...
79,wealth_values_gap,gini,SI.POV.GINI(-1),PIP.GINI(-1),2434,1811,0.990,0.988
80,wealth_values_gap,top10_income,WID.TOP10_INCOME(-1),SI.DST.10TH.10(-1),2416,1810,0.849,0.856
81,wealth_values_gap,top10_income,WID.TOP10_INCOME(-1),PIP.DECILE10(-1),2436,1826,0.841,0.846
82,wealth_values_gap,top10_income,SI.DST.10TH.10(-1),PIP.DECILE10(-1),2434,1811,0.993,0.991
83,wealth_values_gap,polarization,VDEM.v2cacamps(-1),VDEM.v2smpolsoc(+1),4561,2417,0.681,0.659
```

    === 7. Resolution table (S-3) (179 rows) ===

``` csv
,gauge,leaf_path,component,kind,nominal_weight,resolved_code,resolved_tier,state,reason,rejected
0,health_index,health_index,life_expectancy,,0.300000,SP.DYN.LE00.IN,exact,live,,
1,health_index,health_index,food_insecurity,,0.150000,SN.ITK.DEFC.ZS,exact,live,,
2,health_index,health_index,essential_health_services,,0.150000,SH.UHC.SRVS.CV.XD,substitute_source,live,,
3,health_index,health_index,child_mortality,,0.100000,SH.DYN.MORT,substitute_source,live,,
4,health_index,health_index,homicide,,0.075000,,,dead,NO_ROWS,VC.IHR.PSRC.P5:NO_ROWS
...,...,...,...,...,...,...,...,...,...,...
174,wealth_values_gap,wealth_values_gap,top10_income,,0.142857,WID.TOP10_INCOME,exact,live,,
175,wealth_values_gap,wealth_values_gap,top1_wealth,,0.142857,WID.TOP1_WEALTH,exact,live,,
176,wealth_values_gap,wealth_values_gap,top10_wealth,,0.142857,WID.TOP10_WEALTH,exact,live,,
177,wealth_values_gap,wealth_values_gap,equal_distribution_resources,,0.142857,VDEM.v2xeg_eqdr,proxy_concept,live,,
178,wealth_values_gap,wealth_values_gap,polarization,,0.142857,VDEM.v2cacamps,proxy_concept,live,,
```

``` python
# 7b. Validation Suite (V-1..V-5: print-only checks, Appendix D registry, sensitivities, Dalio-35 pass)
def resolve_ref(ref, trees):
    parts = ref.lstrip("@").split(".")
    node = trees.get(parts[0])
    for p in parts[1:]:
        node = (node or {}).get("children", {}).get(p)
    return node

def _get_node(trees, path_str):
    parts = path_str.split("/")
    node = trees.get(parts[0])
    for p in parts[1:]:
        node = (node or {}).get("children", {}).get(p)
    return node

# --- V-1: Structural, Weight, Ledger & Data Sanity Checks (print-only) ---
print("=== V-1 STRUCTURAL & WEIGHT CHECKS ===")
unresolved = [(lp, comps["reference"]) for lp, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES)
              if isinstance(comps, dict) and resolve_ref(comps["reference"], RAY_DALIO_GAUGE_TREES) is None]
print(f"{'OK' if not unresolved else 'WARN'}: Unresolved @references: {unresolved or 'none'}")

bad_reason = [(c["name"], a.reason) for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list)
              for c in comps for a in c["alts"] if a.status == "GAP" and a.reason not in GAP_REASONS]
print(f"{'OK' if not bad_reason else 'WARN'}: GAP alternatives with unknown reason: {bad_reason or 'none'}")

_cite_ids = {s[0] for s in APPENDIX_SOURCES}
bad_cites = [(c["name"], i) for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list)
             for c in comps for i in c["cites"] if i not in _cite_ids]
print(f"{'OK' if not bad_cites else 'WARN'}: Unresolved cites in APPENDIX_SOURCES: {bad_cites or 'none'}")

bad_meta = [(lp, c["name"]) for lp, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list)
            for c in comps if c.get("basis") not in {"appendix", "appendix_concept", "appendix_source"} or not isinstance(c.get("page"), int)]
print(f"{'OK' if not bad_meta else 'WARN'}: Components missing valid basis/page: {bad_meta or 'none'}")

empty_mapped = [g for g, p in APPENDIX_GAUGE_MAP.items() if p is not None and
                df_node_scores[(df_node_scores["node_path"] == p) & (df_node_scores["year"] == ASOF_YEAR) & df_node_scores["score"].notna()].empty]
print(f"{'OK' if not empty_mapped else 'WARN'}: APPENDIX_GAUGE_MAP nodes with 0 scores at {ASOF_YEAR}: {empty_mapped or 'none'}")

excl_hits = []
for legacy in ("external_order_cycle", "economic_financial_cycle", "internal_order_cycle", "additional_measures"):
    if legacy in RAY_DALIO_GAUGE_TREES:
        excl_hits.append(legacy)
_gov_codes = {a.code for c in RAY_DALIO_GAUGE_TREES["governance_rule_of_law"]["components"] for a in c["alts"]}
if _gov_codes & {"GE.EST", "RQ.EST"}:
    excl_hits.append("governance_rule_of_law:GE.EST/RQ.EST")
_ic_codes = {a.code for c in RAY_DALIO_GAUGE_TREES["internal_conflict"]["components"] for a in c["alts"]}
if "PV.EST" in _ic_codes:
    excl_hits.append("internal_conflict:PV.EST")
_eo_codes = {a.code for c in RAY_DALIO_GAUGE_TREES["strength_determinants"]["children"]["economic_output"]["components"] for a in c["alts"]}
if _eo_codes & {"NY.GDP.MKTP.CD", "NY.GDP.PCAP.CD"}:
    excl_hits.append("economic_output:nominal_GDP")
_fc_codes = {a.code for c in RAY_DALIO_GAUGE_TREES["strength_determinants"]["children"]["financial_center"]["components"] for a in c["alts"]}
if "FS.AST.PRVT.GD.ZS" in _fc_codes:
    excl_hits.append("financial_center:FS.AST.PRVT.GD.ZS")
print(f"{'OK' if not excl_hits else 'WARN'}: Overlap with EXCLUDED_COMPONENTS: {excl_hits or 'none'}")

# All 15 Appendix Weight Locks (M-5 / M-6) against nominal RAY_DALIO_GAUGE_TREES
APPENDIX_WEIGHTS = {
    "health_index": {"life_expectancy": 0.30, "food_insecurity": 0.15, "essential_health_services": 0.15, "child_mortality": 0.10,
                     "homicide": 0.075, "displaced_population": 0.075, "air_pollution": 0.05, "safely_managed_drinking_water": 0.05, "basic_sanitation": 0.05},
    "happiness_index": {"share_reported_happy": 0.225, "share_reported_daily_enjoyment": 0.225, "life_satisfaction": 0.225,
                        "good_social_support_network": 0.225, "suicide_rate": 0.10},
    "future_growth": {"productivity_impact": 0.65, "indebtedness_impact": 0.35},
    "productivity_gauge": {"what_you_pay_vs_what_you_get": 0.70, "culture": 0.30},
    "productivity_gauge/what_you_pay_vs_what_you_get": {"education_cost_quality_adj": 0.25, "labor_productivity_cost_adj": 0.25,
                                                        "working_hard": 0.25, "investing": 0.25},
    "productivity_gauge/what_you_pay_vs_what_you_get/working_hard": {"avg_hours": 2/3, "dependency_ratio_10y_fwd_change": 1/3},
    "productivity_gauge/what_you_pay_vs_what_you_get/investing": {"investment_pct_gdp": 3.1, "household_savings_rate": 3.1, "capital_productivity": 3.1,
                                                                  "capital_stock_growth": 3.1, "income_volatility": 2.6, "inflation_volatility": 2.6},
    "productivity_gauge/culture": {"corruption": 1/6, "bureaucracy": 1/6, "rule_of_law": 1/6,
                                   "savoring_life_vs_achieving": 1/6, "innovation": 1/6, "self_sufficiency": 1/6},
    "productivity_gauge/culture/corruption": {"transparency_index": 0.5, "surveys_diversion_funds": 1/6,
                                              "surveys_irregular_payments": 1/6, "surveys_favoritism": 1/6},
    "productivity_gauge/culture/bureaucracy": {"starting_business": 1/3, "construction_permits": 1/3, "regulation_burden": 1/3},
    "productivity_gauge/culture/rule_of_law": {"legal_frameworks_efficiency": 0.25, "property_rights": 0.25,
                                               "protecting_investors": 0.25, "enforcing_contracts": 0.25},
    "productivity_gauge/culture/savoring_life_vs_achieving": {"observed_outcomes": 0.5, "expressed_values_responsibilities": 0.5/7,
                                                              "expressed_values_growth": 0.5/7, "expressed_values_good_time": 0.5/7,
                                                              "expressed_values_success": 0.5/7, "expressed_values_growth_env": 0.5/7,
                                                              "expressed_values_competition": 0.5/7, "expressed_values_hard_work": 0.5/7},
    "productivity_gauge/culture/innovation": {"inputs_rd_spend": 0.125, "inputs_researchers": 0.125, "inputs_fear_failure": 0.125,
                                              "inputs_entrepreneurship": 0.125, "outputs_patents": 0.125, "outputs_royalties": 0.125,
                                              "outputs_new_businesses": 0.0625, "outputs_pct_creating_businesses": 0.0625,
                                              "outputs_major_websites": 0.0625, "outputs_trademarks": 0.0625},
    "productivity_gauge/culture/self_sufficiency": {"hard_work_hours": 0.25, "hard_work_lfpr": 1/12, "hard_work_retire_age": 1/12,
                                                    "hard_work_vacation": 1/12, "gov_support_transfers": 0.125, "gov_support_outlays": 0.125,
                                                    "rigidity_collective_bargaining": 1/12, "rigidity_hiring_firing": 1/12, "rigidity_min_wage": 1/12},
    "indebtedness_gauge": {"debt_levels_and_flow": 0.50, "monetary_policy": 0.50},
}

for lp, tbl in APPENDIX_WEIGHTS.items():
    node = _get_node(RAY_DALIO_GAUGE_TREES, lp)
    tot = sum(tbl.values())
    if node is None:
        print(f"WARN: Missing path {lp}")
        continue
    actual = {c["name"]: c["weight"] for c in node["components"]} if "components" in node else {k: v["weight"] for k, v in node["children"].items()}
    diffs = [abs(actual[k] - tbl[k] / tot) for k in tbl if k in actual]
    max_d = max(diffs) if diffs else 1.0
    st = "OK" if len(diffs) == len(tbl) and max_d <= 0.005 else "WARN"
    print(f"{st}: Weight lock {lp}: {len(diffs)}/{len(tbl)} matched, max_abs_diff={max_d:.4f}")

hours_w = sum(lw * c["weight"] for _, node, lw in iter_leaf_nodes({"productivity_gauge": RAY_DALIO_GAUGE_TREES["productivity_gauge"]})
              for c in node["components"] if "ILO.HOURS_WEEKLY_MALE" in [a.code for a in c["alts"]])
print(f"INFO: Hours-worked nominal effective weight in productivity_gauge: {hours_w*100:.2f}% (Appendix C: 15.45%)")
print("INFO: D15 Empire weights:", {k: round(v["weight"], 3) for k, v in RAY_DALIO_GAUGE_TREES["strength_determinants"]["children"].items()})

# Ledger checks
print("INFO: Ledger status:", df_ledger["status"].value_counts().to_dict())
print("INFO: Ledger dropped items:", df_ledger.loc[df_ledger["status"] == "dropped", ["id", "reason"]].to_dict("records") or "none")
print("INFO: Ledger dead items:", df_ledger.loc[df_ledger["status"] == "dead", "id"].tolist() or "none")
_pn_cnt = int((df_ledger["reason"] == "PROBE_NEXT").sum())
print(f"{'OK' if _pn_cnt == 0 else 'WARN'}: PROBE_NEXT count = {_pn_cnt}")

# Data sanity
PDF_NGDPDPC_35 = {"IND": 2.5, "IDN": 4.8, "ZAF": 6.2, "THA": 7.0, "COL": 7.9, "BRA": 10.0, "ARG": 10.4, "CHN": 12.7, "MEX": 14.8, "TUR": 14.8,
    "RUS": 14.9, "CHL": 16.3, "POL": 22.7, "HUN": 23.0, "GRC": 24.3, "PRT": 29.1, "JPN": 30.8, "CZE": 32.5, "SAU": 33.1, "ESP": 34.5,
    "KOR": 35.6, "ITA": 38.9, "FRA": 47.0, "GBR": 51.2, "ARE": 54.0, "DEU": 55.1, "CAN": 55.3, "BEL": 55.5, "SWE": 57.1, "NLD": 66.6,
    "AUS": 67.6, "USA": 83.1, "NOR": 87.4, "SGP": 91.6, "CHE": 101.1}
PDF_WA_GROWTH_FWD10 = {"IND": 0.9, "ARE": 0.8, "IDN": 0.7, "SAU": 1.6, "TUR": 0.4, "CHN": -0.4, "POL": -0.6, "ZAF": 1.0, "RUS": -0.3, "COL": 0.5,
    "SGP": -0.2, "MEX": 0.8, "CHL": 0.2, "SWE": 0.4, "AUS": 0.6, "ARG": 0.8, "THA": -0.7, "HUN": -0.5, "CZE": 0.0, "KOR": -1.2,
    "BRA": 0.1, "USA": 0.2, "GBR": 0.4, "NLD": -0.2, "JPN": -0.8, "CAN": 0.3, "PRT": -0.8, "BEL": -0.2, "FRA": -0.1, "NOR": 0.1,
    "ESP": -0.7, "CHE": -0.3, "GRC": -0.9, "DEU": -1.1, "ITA": -1.1}

def _at(code, year):
    s = df_master[(df_master["indicator_code"] == code) & (df_master["year"] == year)].drop_duplicates("country_code")
    return s.set_index("country_code")["value"]

imf = _at("IMF.NGDPDPC", 2024)
if not imf.empty:
    dev = {c: abs(float(imf[c]) / 1000 - t) / t for c, t in PDF_NGDPDPC_35.items() if c in imf.index}
    med_dev = np.median(list(dev.values())) * 100
    print(f"{'OK' if med_dev <= 30 else 'WARN'}: IMF.NGDPDPC 2024 vs p.161 ({len(dev)} countries): median rel dev={med_dev:.1f}%, max={max(dev.values())*100:.1f}% ({max(dev, key=dev.get)})")
else:
    print("WARN: IMF.NGDPDPC 2024: no data")

wa = _at("DERIVED.WORKING_AGE_GROWTH_FWD10", 2024)
if not wa.empty:
    d_wa = np.array([abs(float(wa[c]) - t) for c, t in PDF_WA_GROWTH_FWD10.items() if c in wa.index])
    print(f"OK: Working-age growth 2024 vs p.148 ({len(d_wa)} countries): {(d_wa <= 0.3).mean()*100:.0f}% within 0.3 pp")
else:
    print("WARN: DERIVED.WORKING_AGE_GROWTH_FWD10 2024: no data")

# --- V-2 & V-5: Appendix D Reference Registry ---
PDF_CODE_MAP = {"BRZ": "BRA", "IDR": "IDN", "SAR": "SAU", "SAF": "ZAF", "UAE": "ARE",
                "PLD": "POL", "TLD": "THA", "CHI": "CHL", "CZK": "CZE", "EUR": None}
def _map_code(c):
    return PDF_CODE_MAP.get(c, c)

def _parse_p135():
    raw = """
    USA 0.89 0.71 87 96 68 70 52 86 84 73 32 49 61 99 100 100 83
    CHN 0.80 0.30 72 56 64 54 86 63 6 100 8 45 16 44 39 5 1
    EUR 0.56 0.43 59 80 36 43 46 38 25 79 37 38 45 40 34 36 33
    DEU 0.38 0.54 45 82 35 60 39 20 21 51 100 18 52 25 36 --- ---
    JPN 0.33 0.40 48 82 34 55 43 27 11 13 29 19 40 29 49 10 23
    KOR 0.32 0.54 50 89 38 70 54 33 56 7 59 6 42 15 29 0 1
    IND 0.30 0.07 36 5 10 16 42 51 1 6 0 20 6 6 5 0 0
    GBR 0.29 0.46 48 89 26 43 32 34 26 15 58 11 44 25 39 10 41
    FRA 0.27 0.45 41 81 25 47 33 33 34 14 59 11 43 25 45 --- ---
    RUS 0.26 0.28 38 61 15 24 27 53 41 0 14 14 26 0 1 0 0
    SGP 0.24 0.89 35 71 26 59 61 14 92 11 100 1 100 19 39 0 7
    AUS 0.23 0.56 44 89 24 51 31 22 37 0 31 3 48 17 47 3 37
    TUR 0.21 0.28 20 37 17 37 49 28 16 0 12 10 29 0 0 0 0
    CAN 0.21 0.50 45 89 22 45 27 16 21 4 68 4 47 18 52 4 28
    CHE 0.19 0.66 40 83 32 69 45 0 18 2 100 1 68 18 84 0 9
    BRZ 0.18 0.14 17 25 11 25 22 27 6 0 4 10 13 1 2 0 0
    NLD 0.17 0.55 37 76 29 65 39 0 25 12 100 2 55 19 50 --- ---
    IDR 0.17 0.13 13 13 8 20 34 25 0 0 2 8 11 0 0 0 0
    ITA 0.17 0.31 32 63 15 31 26 27 28 6 48 8 40 14 28 --- ---
    ESP 0.17 0.34 33 65 11 23 39 18 19 0 46 5 38 19 31 --- ---
    SAR 0.15 0.45 19 45 11 26 33 25 100 0 38 4 45 0 5 0 1
    MEX 0.14 0.15 24 38 5 11 28 14 2 2 17 9 19 0 1 0 0
    SAF 0.10 0.12 12 30 7 17 23 11 0 0 6 3 12 0 1 0 0
    ARG 0.07 0.14 12 24 6 16 1 15 2 0 6 3 20 0 0 0 0
    """
    cols = ["empT", "empQ", "EduT", "EduQ", "InnT", "InnQ", "CmpT", "MilT", "MilQ", "TrdT", "TrdQ", "EcoT", "EcoQ", "FinT", "FinQ", "ResT", "ResQ"]
    out = {c: {} for c in cols}
    for line in raw.strip().splitlines():
        parts = line.split()
        iso = _map_code(parts[0])
        if not iso:
            continue
        for c, v in zip(cols, parts[1:]):
            out[c][iso] = np.nan if v == "---" else float(v)
    return out

def _parse_vec(s, pair_idx=None):
    out = {}
    for item in s.split(";"):
        ps = item.strip().split()
        if not ps:
            continue
        iso = _map_code(ps[0])
        if iso:
            out[iso] = float(ps[1 if pair_idx is None else 1 + pair_idx])
    return out

def _parse_order(s):
    codes = [_map_code(x) for x in s.split() if _map_code(x)]
    n = len(codes)
    return {c: float(n - i) for i, c in enumerate(codes)}

APPENDIX_REFERENCE = {
    **_parse_p135(),
    "p146_gdp_ea": _parse_vec("IND 6.3 8.1; UAE 5.5 5.7; IDR 5.5 6.8; SAR 4.6 5.4; TUR 4.0 4.0; CHN 4.0 3.7; PLD 2.9 2.5; SAF 2.9 4.5; RUS 2.9 3.3; COL 2.8 4.3; SGP 2.6 2.8; MEX 2.5 3.9; CHI 2.4 2.8; SWE 2.3 1.8; AUS 2.1 2.1; ARG 2.0 2.9; TLD 1.9 2.8; HUN 1.9 1.7; CZK 1.9 1.9; KOR 1.8 1.3; BRZ 1.7 2.6; USA 1.4 1.5; GBR 1.3 1.1; NLD 1.2 0.9; JPN 1.2 1.1; CAN 1.2 1.3; PRT 1.1 0.9; BEL 0.9 0.2; FRA 0.9 0.3; NOR 0.8 -0.2; ESP 0.3 -0.2; CHE 0.2 0.2; GRC 0.0 -0.1; DEU -0.5 -0.7; ITA -0.5 -1.1", 0),
    "p149_gpw_ea": _parse_vec("IND 5.3 7.1; IDR 4.8 6.1; UAE 4.8 5.0; CHN 4.3 4.0; TUR 3.6 3.7; PLD 3.5 3.1; RUS 3.1 3.6; SAR 3.0 3.8; KOR 3.0 2.5; SGP 2.8 3.1; TLD 2.7 3.5; HUN 2.4 2.2; COL 2.3 3.8; CHI 2.2 2.6; JPN 1.9 1.9; SWE 1.9 1.5; SAF 1.9 3.5; PRT 1.9 1.7; CZK 1.8 1.9; MEX 1.7 3.1; BRZ 1.6 2.5; AUS 1.5 1.5; NLD 1.4 1.0; USA 1.2 1.3; ARG 1.2 2.1; BEL 1.1 0.3; FRA 1.0 0.4; ESP 1.0 0.6; GBR 0.9 0.7; GRC 0.9 0.8; CAN 0.9 1.0; NOR 0.6 -0.4; ITA 0.6 -0.0; DEU 0.6 0.4; CHE 0.5 0.5", 0),
    "p150_prod": _parse_vec("IND 6.1; IDR 5.0; CHN 5.0; TUR 4.5; UAE 4.2; SGP 3.7; KOR 3.6; SAR 3.3; RUS 3.2; TLD 3.0; COL 2.7; PLD 2.7; JPN 2.6; CHI 2.5; HUN 2.4; SWE 2.3; SAF 2.2; ARG 2.1; MEX 1.9; BRZ 1.6; USA 1.6; GBR 1.6; NLD 1.5; PRT 1.5; CZK 1.2; FRA 1.1; DEU 1.1; AUS 1.0; GRC 0.9; BEL 0.9; ESP 0.9; CAN 0.8; CHE 0.4; ITA 0.3; NOR 0.2"),
    "p151_debt_ea": _parse_vec("UAE 5.2 5.7; IDR 4.4 5.0; PLD 4.3 4.1; IND 3.8 4.0; CHN 3.1 1.4; RUS 2.7 3.2; PRT 2.6 2.6; AUS 2.5 2.4; CZK 2.1 2.7; TLD 2.0 2.0; TUR 2.0 2.1; HUN 1.9 1.5; SAR 1.8 3.7; KOR 1.8 0.9; CHI 1.6 1.7; COL 1.5 3.1; BEL 1.5 1.2; NOR 1.4 1.2; MEX 1.4 2.9; ESP 1.3 1.4; NLD 1.3 1.2; SWE 1.3 1.0; SGP 1.2 1.2; BRZ 1.1 2.2; ITA 1.1 1.3; SAF 1.0 3.1; CAN 1.0 1.3; CHE 1.0 1.0; FRA 0.9 1.0; JPN 0.7 0.5; GRC 0.7 1.0; USA 0.4 0.5; DEU -0.3 0.0; GBR -0.4 -0.3; ARG -0.6 1.0", 0),
    "p159_pay_get": _parse_vec("IND 7.2; IDR 5.6; TUR 4.5; COL 4.4; CHN 4.3; RUS 4.0; SAF 4.0; TLD 3.7; BRZ 3.7; MEX 3.7; ARG 3.4; SAR 3.2; HUN 3.1; UAE 3.1; PLD 3.1; CHI 3.0; SGP 2.3; KOR 2.3; CZK 2.3; JPN 2.2; GRC 2.0; PRT 1.9; SWE 1.3; USA 1.2; AUS 1.2; ESP 1.2; CAN 1.1; GBR 1.1; ITA 1.0; FRA 0.8; BEL 0.7; NLD 0.5; DEU 0.5; CHE -0.4; NOR -0.9"),
    "p170_culture": _parse_vec("SGP 1.7; IND 1.6; UAE 1.5; CHN 1.1; IDR 1.0; KOR 1.0; TLD 0.6; SAR 0.6; CHE 0.5; USA 0.5; JPN 0.4; NLD 0.4; SWE 0.4; GBR 0.2; CHI 0.1; TUR 0.1; DEU 0.0; AUS -0.2; RUS -0.2; CAN -0.2; SAF -0.3; COL -0.3; NOR -0.3; MEX -0.4; PLD -0.5; HUN -0.5; FRA -0.6; PRT -0.7; ARG -0.8; BEL -0.8; CZK -0.9; BRZ -1.0; ESP -1.1; GRC -1.3; ITA -1.7"),
    "p164_qual_neg_cost": {k: -v for k, v in _parse_vec("IND -92; IDR -85; CHN -83; COL -83; RUS -82; MEX -75; BRZ -73; ARG -71; CHI -70; TLD -69; TUR -67; PLD -66; KOR -65; HUN -63; UAE -58; SGP -53; JPN -52; SAR -45; CZK -42; GRC -37; CAN -17; PRT -13; GBR -12; ESP -6; USA 0; AUS 4; ITA 4; SWE 13; DEU 33; BEL 38; FRA 59; NLD 64; CHE 92; NOR 106").items()},
    "p165_prod_neg_cost": {k: -v for k, v in _parse_vec("TUR -97; IND -95; IDR -90; COL -89; RUS -87; SAF -87; HUN -87; BRZ -84; SAR -82; PLD -81; MEX -80; ARG -80; UAE -79; TLD -78; CHI -78; CHN -78; SGP -66; KOR -65; CZK -61; GRC -60; JPN -52; PRT -41; ESP -38; ITA -26; CAN -22; SWE -21; DEU -18; GBR -17; BEL -5; FRA -1; USA 0; AUS 0; NLD 2; NOR 20; CHE 81").items()},
    "p172_corruption": _parse_order("SGP CHE NLD NOR SWE UAE DEU AUS GBR JPN CAN BEL USA FRA CHI SAR PRT KOR CHN ESP PLD IND CZK ITA GRC IDR TUR TLD HUN SAF RUS ARG COL BRZ MEX"),
    "p174_bureaucracy": _parse_order("SGP UAE SAR GBR USA CHN CHE NLD NOR DEU JPN CAN AUS SWE TLD KOR IND FRA TUR RUS CHI IDR BEL PRT PLD GRC ESP HUN MEX SAF COL ITA CZK ARG BRZ"),
    "p176_rule_of_law": _parse_order("SGP UAE NOR SAR GBR USA AUS JPN CHE SWE KOR CAN NLD FRA DEU CHN BEL TLD ESP CHI SAF TUR IDR PRT IND CZK RUS HUN PLD MEX BRZ ITA COL ARG GRC"),
    "p178_savoring": _parse_order("UAE IND SAR SGP IDR CHN MEX KOR USA RUS PLD TLD TUR JPN SAF COL ARG HUN AUS SWE CAN CHI CZK DEU ESP BRZ GBR NOR NLD PRT CHE ITA GRC FRA BEL"),
    "p180_innovation": _parse_order("KOR CHE SWE NLD USA SGP JPN DEU GBR FRA BEL NOR AUS CAN HUN CZK UAE PRT TUR GRC ITA CHI ESP CHN TLD BRZ PLD ARG IDR SAR RUS COL IND SAF MEX"),
    "p182_self_suff": _parse_order("UAE SGP IDR SAR MEX IND CHN TLD KOR USA RUS ARG CHE COL CHI TUR JPN HUN CAN CZK SAF PLD AUS GBR NLD BRZ NOR PRT SWE DEU GRC ESP BEL FRA ITA"),
}

def _spearman_row(label, ours_series, ref_dict, note=""):
    common = [c for c, rv in ref_dict.items() if pd.notna(rv) and c in ours_series.index and pd.notna(ours_series[c])]
    if len(common) < 5:
        return {"comparison": label, "n": len(common), "rho": np.nan, "strength": "insufficient_n", "note": note}
    rho = float(spearmanr([ours_series[c] for c in common], [ref_dict[c] for c in common])[0])
    strength = "strong" if rho >= 0.7 else ("moderate" if rho >= 0.4 else "weak")
    return {"comparison": label, "n": len(common), "rho": round(rho, 3), "strength": strength, "note": note}

def _node_at(df_ns, path, yr=ASOF_YEAR):
    return df_ns[(df_ns["node_path"] == path) & (df_ns["year"] == yr)].set_index("country_code")["score"]

def _qual_at(df_qs, path, yr=ASOF_YEAR):
    return df_qs[(df_qs["gauge_path"] == path) & (df_qs["year"] == yr)].set_index("country_code")["score"]

# Empire Score Total & Quality-only (all 23 & weight_present >= 0.6)
_emp_df = df_node_scores[(df_node_scores["node_path"] == "strength_determinants") & (df_node_scores["year"] == ASOF_YEAR)].set_index("country_code")
_empQ_df = df_empire_quality[df_empire_quality["year"] == ASOF_YEAR].set_index("country_code")
print("\n=== V-1 EMPIRE SCORE SANITY (ASOF_YEAR) ===")
for lbl, sr, ref in [
    ("Empire Total (all 23)", _emp_df["score"], APPENDIX_REFERENCE["empT"]),
    ("Empire Total (wp >= 0.6)", _emp_df.loc[_emp_df["weight_present"] >= 0.6, "score"], APPENDIX_REFERENCE["empT"]),
    ("Empire Quality (all 23)", _empQ_df["score"], APPENDIX_REFERENCE["empQ"]),
    ("Empire Quality (wp >= 0.6)", _empQ_df.loc[_empQ_df["weight_present"] >= 0.6, "score"], APPENDIX_REFERENCE["empQ"]),
]:
    r = _spearman_row(lbl, sr, ref)
    print(f"INFO: {r['comparison']}: rho={r['rho']} (n={r['n']}, {r['strength']})")

# V-2 & V-5 Validation Table
val_specs = [
    ("p.135 Empire Total (empT)", _emp_df["score"], APPENDIX_REFERENCE["empT"], ""),
    ("p.135 Empire Quality (empQ)", _empQ_df["score"], APPENDIX_REFERENCE["empQ"], "6 tagged dets"),
    ("p.135 Education Total (EduT)", _node_at(df_node_scores, "strength_determinants/education"), APPENDIX_REFERENCE["EduT"], ""),
    ("p.135 Education Quality (EduQ)", _qual_at(df_quality_scores, "strength_determinants/education"), APPENDIX_REFERENCE["EduQ"], ""),
    ("p.135 Innovation Total (InnT)", _node_at(df_node_scores, "strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnT"], ""),
    ("p.135 Innovation Quality (InnQ)", _qual_at(df_quality_scores, "strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnQ"], ""),
    ("p.135 Competitiveness Total (CmpT)", _node_at(df_node_scores, "strength_determinants/competitiveness"), APPENDIX_REFERENCE["CmpT"], "Total only"),
    ("p.135 Military Total (MilT)", _node_at(df_node_scores, "strength_determinants/military"), APPENDIX_REFERENCE["MilT"], ""),
    ("p.135 Military Quality (MilQ)", _qual_at(df_quality_scores, "strength_determinants/military"), APPENDIX_REFERENCE["MilQ"], ""),
    ("p.135 Trade Total (TrdT)", _node_at(df_node_scores, "strength_determinants/trade"), APPENDIX_REFERENCE["TrdT"], ""),
    ("p.135 Trade Quality (TrdQ)", _qual_at(df_quality_scores, "strength_determinants/trade"), APPENDIX_REFERENCE["TrdQ"], ""),
    ("p.135 Economic Output Total (EcoT)", _node_at(df_node_scores, "strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoT"], ""),
    ("p.135 Economic Output Quality (EcoQ)", _qual_at(df_quality_scores, "strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoQ"], ""),
    ("p.135 Financial Center Total (FinT)", _node_at(df_node_scores, "strength_determinants/financial_center"), APPENDIX_REFERENCE["FinT"], ""),
    ("p.135 Financial Center Quality (FinQ)", _qual_at(df_quality_scores, "strength_determinants/financial_center"), APPENDIX_REFERENCE["FinQ"], ""),
    ("p.135 Reserve Currency Total (ResT)", _node_at(df_node_scores, "strength_determinants/reserve_currency"), APPENDIX_REFERENCE["ResT"], "No ResQ in tree"),
    ("p.150 Productivity impact", _node_at(df_node_scores, "productivity_gauge"), APPENDIX_REFERENCE["p150_prod"], ""),
    ("p.151 Indebtedness impact", _node_at(df_node_scores, "indebtedness_gauge"), APPENDIX_REFERENCE["p151_debt_ea"], "Proprietary stats"),
    ("p.159 What-you-pay-vs-get", _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get"), APPENDIX_REFERENCE["p159_pay_get"], ""),
    ("p.170 Culture impact", _node_at(df_node_scores, "productivity_gauge/culture"), APPENDIX_REFERENCE["p170_culture"], ""),
    ("p.146 Real GDP growth (info)", _node_at(df_node_scores, "future_growth"), APPENDIX_REFERENCE["p146_gdp_ea"], "Informational"),
    ("p.149 Growth/worker (info)", _node_at(df_node_scores, "future_growth"), APPENDIX_REFERENCE["p149_gpw_ea"], "Informational"),
    ("p.164 Edu cost-qual (-cost, info)", _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj"), APPENDIX_REFERENCE["p164_qual_neg_cost"], "Informational"),
    ("p.165 Labor prod cost (-cost, info)", _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj"), APPENDIX_REFERENCE["p165_prod_neg_cost"], "Informational"),
    ("p.172 Culture: Corruption", _node_at(df_node_scores, "productivity_gauge/culture/corruption"), APPENDIX_REFERENCE["p172_corruption"], ""),
    ("p.174 Culture: Bureaucracy", _node_at(df_node_scores, "productivity_gauge/culture/bureaucracy"), APPENDIX_REFERENCE["p174_bureaucracy"], ""),
    ("p.176 Culture: Rule of Law", _node_at(df_node_scores, "productivity_gauge/culture/rule_of_law"), APPENDIX_REFERENCE["p176_rule_of_law"], ""),
    ("p.178 Culture: Savoring vs Achieving", _node_at(df_node_scores, "productivity_gauge/culture/savoring_life_vs_achieving"), APPENDIX_REFERENCE["p178_savoring"], ""),
    ("p.180 Culture: Innovation", _node_at(df_node_scores, "productivity_gauge/culture/innovation"), APPENDIX_REFERENCE["p180_innovation"], ""),
    ("p.182 Culture: Self-Sufficiency", _node_at(df_node_scores, "productivity_gauge/culture/self_sufficiency"), APPENDIX_REFERENCE["p182_self_suff"], ""),
]
df_val = pd.DataFrame([_spearman_row(lbl, s, r, nt) for lbl, s, r, nt in val_specs])
print("\n=== V-2 & V-5 APPENDIX D VALIDATION (ASOF_YEAR = 2023) ===")
display(df_val)

# --- V-3: Empire Score Sensitivities ---
print("\n=== V-3 EMPIRE SCORE SENSITIVITIES ===")
_dets = list(EMPIRE_RAW.keys())
_det_mat = pd.concat([_node_at(df_node_scores, f"strength_determinants/{d}").rename(d) for d in _dets], axis=1)
_eq_emp = _det_mat.mean(axis=1)
_cmp_comp = pd.concat([
    _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get").rename("wyp"),
    _node_at(df_node_scores, "productivity_gauge/culture").rename("cul"),
    _node_at(df_node_scores, "infrastructure_and_investment").rename("inv"),
], axis=1).mean(axis=1)
display(pd.DataFrame([
    _spearman_row("Empire D15 weights vs empT", _emp_df["score"], APPENDIX_REFERENCE["empT"], f"n={len([c for c in DALIO_24 if c in _emp_df.index])}/23"),
    _spearman_row("Empire Equal 1/8 weights vs empT", _eq_emp, APPENDIX_REFERENCE["empT"], "Equal-weight sensitivity"),
    _spearman_row("Competitiveness only vs p.135 CmpT", _node_at(df_node_scores, "strength_determinants/competitiveness"), APPENDIX_REFERENCE["CmpT"], "Tree mapping"),
    _spearman_row("Comp+Culture+Invest composite vs p.135 CmpT", _cmp_comp, APPENDIX_REFERENCE["CmpT"], "p.135 header sensitivity"),
]))

# --- V-4: Dalio-35 Validation Pass (min_cross_section=20, write_outputs=False) ---
print("\n=== V-4 DALIO-35 VALIDATION PASS ===")
dalio35_universe = [c for c in DALIO_35 if c in UNIVERSE]
d35_comp, d35_node, _ = run_gauge_engine(
    df_master, trees_resolved, year_floor=YEAR_FLOOR, min_cross_section=20,
    universe=dalio35_universe, write_outputs=False,
)
d35_qual = quality_only_scores(d35_comp, trees_resolved)
d35_empQ = empire_quality_scores(d35_qual)

d35_specs = [
    ("p.135 empT", _node_at(d35_node, "strength_determinants"), APPENDIX_REFERENCE["empT"]),
    ("p.135 empQ", d35_empQ[d35_empQ["year"] == ASOF_YEAR].set_index("country_code")["score"], APPENDIX_REFERENCE["empQ"]),
    ("p.135 EduT", _node_at(d35_node, "strength_determinants/education"), APPENDIX_REFERENCE["EduT"]),
    ("p.135 EduQ", _qual_at(d35_qual, "strength_determinants/education"), APPENDIX_REFERENCE["EduQ"]),
    ("p.135 InnT", _node_at(d35_node, "strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnT"]),
    ("p.135 InnQ", _qual_at(d35_qual, "strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnQ"]),
    ("p.135 CmpT", _node_at(d35_node, "strength_determinants/competitiveness"), APPENDIX_REFERENCE["CmpT"]),
    ("p.135 MilT", _node_at(d35_node, "strength_determinants/military"), APPENDIX_REFERENCE["MilT"]),
    ("p.135 MilQ", _qual_at(d35_qual, "strength_determinants/military"), APPENDIX_REFERENCE["MilQ"]),
    ("p.135 TrdT", _node_at(d35_node, "strength_determinants/trade"), APPENDIX_REFERENCE["TrdT"]),
    ("p.135 TrdQ", _qual_at(d35_qual, "strength_determinants/trade"), APPENDIX_REFERENCE["TrdQ"]),
    ("p.135 EcoT", _node_at(d35_node, "strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoT"]),
    ("p.135 EcoQ", _qual_at(d35_qual, "strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoQ"]),
    ("p.135 FinT", _node_at(d35_node, "strength_determinants/financial_center"), APPENDIX_REFERENCE["FinT"]),
    ("p.135 FinQ", _qual_at(d35_qual, "strength_determinants/financial_center"), APPENDIX_REFERENCE["FinQ"]),
    ("p.135 ResT", _node_at(d35_node, "strength_determinants/reserve_currency"), APPENDIX_REFERENCE["ResT"]),
]
df_d35 = pd.DataFrame([_spearman_row(lbl, s, r) for lbl, s, r in d35_specs]).rename(
    columns={"n": "n_d35", "rho": "rho_d35", "strength": "str_d35"}
)
df_u250 = df_val.iloc[:16][["comparison", "n", "rho", "strength"]].copy()
df_u250["key"] = [x.split("(")[0].replace("p.135 ", "").strip() for x in df_u250["comparison"]]
df_d35["key"] = [x.replace("p.135 ", "").strip() for x in df_d35["comparison"]]
df_sbs = df_u250[["comparison", "n", "rho", "strength"]].merge(
    df_d35[["comparison", "n_d35", "rho_d35", "str_d35"]],
    left_index=True, right_index=True, suffixes=("_UNIVERSE", "_D35"),
)
display(df_sbs[["comparison_UNIVERSE", "n", "rho", "strength", "n_d35", "rho_d35", "str_d35"]])
```

    === V-1 STRUCTURAL & WEIGHT CHECKS ===
    OK: Unresolved @references: none
    OK: GAP alternatives with unknown reason: none
    OK: Unresolved cites in APPENDIX_SOURCES: none
    OK: Components missing valid basis/page: none
    WARN: APPENDIX_GAUGE_MAP nodes with 0 scores at 2023: ['Acts of Nature']
    OK: Overlap with EXCLUDED_COMPONENTS: none
    OK: Weight lock health_index: 9/9 matched, max_abs_diff=0.0000
    OK: Weight lock happiness_index: 5/5 matched, max_abs_diff=0.0000
    OK: Weight lock future_growth: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get: 4/4 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/working_hard: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/investing: 6/6 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture: 6/6 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/corruption: 4/4 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/bureaucracy: 3/3 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/rule_of_law: 4/4 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/savoring_life_vs_achieving: 8/8 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/innovation: 10/10 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/self_sufficiency: 9/9 matched, max_abs_diff=0.0000
    OK: Weight lock indebtedness_gauge: 2/2 matched, max_abs_diff=0.0000
    INFO: Hours-worked nominal effective weight in productivity_gauge: 15.42% (Appendix C: 15.45%)
    INFO: D15 Empire weights: {'economic_output': 0.16, 'financial_center': 0.16, 'reserve_currency': 0.128, 'military': 0.128, 'innovation_and_technology': 0.128, 'trade': 0.106, 'education': 0.106, 'competitiveness': 0.085}
    INFO: Ledger status: {'live': 44, 'gap': 16, 'dropped': 12, 'skipped': 10, 'dead': 9, 'proxy': 7, 'substitute': 5}
    INFO: Ledger dropped items: [{'id': 12, 'reason': 'DISCONTINUED'}, {'id': 13, 'reason': 'LOW_COVERAGE'}, {'id': 19, 'reason': 'DISCONTINUED'}, {'id': 44, 'reason': 'DISCONTINUED'}, {'id': 50, 'reason': 'DISCONTINUED'}, {'id': 55, 'reason': 'DISCONTINUED'}, {'id': 56, 'reason': 'DISCONTINUED'}, {'id': 60, 'reason': 'LOW_COVERAGE'}, {'id': 'ILO_CB', 'reason': 'DISCONTINUED'}, {'id': 'ILO_MINW', 'reason': 'LOW_COVERAGE'}, {'id': 'COVID', 'reason': 'DISCONTINUED'}, {'id': 'W04', 'reason': 'DISCONTINUED'}]
    INFO: Ledger dead items: [5, 9, 25, 27, 32, 47, 54, 'W14', 'W18']
    OK: PROBE_NEXT count = 0
    OK: IMF.NGDPDPC 2024 vs p.161 (35 countries): median rel dev=2.8%, max=30.3% (ARG)
    WARN: DERIVED.WORKING_AGE_GROWTH_FWD10 2024: no data

    === V-1 EMPIRE SCORE SANITY (ASOF_YEAR) ===
    INFO: Empire Total (all 23): rho=0.843 (n=23, strong)
    INFO: Empire Total (wp >= 0.6): rho=0.843 (n=23, strong)
    INFO: Empire Quality (all 23): rho=0.971 (n=23, strong)
    INFO: Empire Quality (wp >= 0.6): rho=0.971 (n=23, strong)

    === V-2 & V-5 APPENDIX D VALIDATION (ASOF_YEAR = 2023) ===

``` csv
,comparison,n,rho,strength,note
0,p.135 Empire Total (empT),23,0.843,strong,
1,p.135 Empire Quality (empQ),23,0.971,strong,6 tagged dets
2,p.135 Education Total (EduT),23,0.799,strong,
3,p.135 Education Quality (EduQ),23,0.913,strong,
4,p.135 Innovation Total (InnT),23,0.934,strong,
5,p.135 Innovation Quality (InnQ),23,0.918,strong,
6,p.135 Competitiveness Total (CmpT),23,0.467,moderate,Total only
7,p.135 Military Total (MilT),23,0.737,strong,
8,p.135 Military Quality (MilQ),23,0.939,strong,
9,p.135 Trade Total (TrdT),23,0.609,moderate,
10,p.135 Trade Quality (TrdQ),23,0.964,strong,
11,p.135 Economic Output Total (EcoT),23,0.514,moderate,
12,p.135 Economic Output Quality (EcoQ),23,0.990,strong,
13,p.135 Financial Center Total (FinT),23,0.775,strong,
14,p.135 Financial Center Quality (FinQ),18,0.808,strong,
15,p.135 Reserve Currency Total (ResT),18,0.839,strong,No ResQ in tree
16,p.150 Productivity impact,35,0.571,moderate,
17,p.151 Indebtedness impact,35,0.298,weak,Proprietary stats
18,p.159 What-you-pay-vs-get,35,0.585,moderate,
19,p.170 Culture impact,35,0.390,weak,
20,p.146 Real GDP growth (info),35,0.542,moderate,Informational
21,p.149 Growth/worker (info),35,0.573,moderate,Informational
22,"p.164 Edu cost-qual (-cost, info)",34,-0.340,weak,Informational
23,"p.165 Labor prod cost (-cost, info)",35,0.074,weak,Informational
24,p.172 Culture: Corruption,35,0.881,strong,
25,p.174 Culture: Bureaucracy,0,NaN,insufficient_n,
26,p.176 Culture: Rule of Law,35,0.263,weak,
27,p.178 Culture: Savoring vs Achieving,35,0.656,moderate,
28,p.180 Culture: Innovation,35,0.782,strong,
29,p.182 Culture: Self-Sufficiency,35,0.878,strong,
```

    === V-3 EMPIRE SCORE SENSITIVITIES ===

``` csv
,comparison,n,rho,strength,note
0,Empire D15 weights vs empT,23,0.843,strong,n=23/23
1,Empire Equal 1/8 weights vs empT,23,0.852,strong,Equal-weight sensitivity
2,Competitiveness only vs p.135 CmpT,23,0.467,moderate,Tree mapping
3,Comp+Culture+Invest composite vs p.135 CmpT,23,0.689,moderate,p.135 header sensitivity
```

    === V-4 DALIO-35 VALIDATION PASS ===

``` csv
,comparison_UNIVERSE,n,rho,strength,n_d35,rho_d35,str_d35
0,p.135 Empire Total (empT),23,0.843,strong,23,0.877,strong
1,p.135 Empire Quality (empQ),23,0.971,strong,23,0.964,strong
2,p.135 Education Total (EduT),23,0.799,strong,23,0.774,strong
3,p.135 Education Quality (EduQ),23,0.913,strong,23,0.875,strong
4,p.135 Innovation Total (InnT),23,0.934,strong,23,0.937,strong
5,p.135 Innovation Quality (InnQ),23,0.918,strong,23,0.920,strong
6,p.135 Competitiveness Total (CmpT),23,0.467,moderate,23,0.412,moderate
7,p.135 Military Total (MilT),23,0.737,strong,23,0.768,strong
8,p.135 Military Quality (MilQ),23,0.939,strong,23,0.939,strong
9,p.135 Trade Total (TrdT),23,0.609,moderate,23,0.782,strong
10,p.135 Trade Quality (TrdQ),23,0.964,strong,23,0.964,strong
11,p.135 Economic Output Total (EcoT),23,0.514,moderate,23,0.888,strong
12,p.135 Economic Output Quality (EcoQ),23,0.990,strong,23,0.990,strong
13,p.135 Financial Center Total (FinT),23,0.775,strong,23,0.811,strong
14,p.135 Financial Center Quality (FinQ),18,0.808,strong,18,0.714,strong
15,p.135 Reserve Currency Total (ResT),18,0.839,strong,18,0.839,strong
```
