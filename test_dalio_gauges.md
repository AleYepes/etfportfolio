```python
# 0. [ingest] Setup, Dynamic Calendar Anchors & Shared HTTP / Cache / ISO Helpers
import io, os, re, time, gzip, zipfile, json, math, shutil, subprocess, tempfile, datetime, warnings
from pathlib import Path
from collections import defaultdict
import numpy as np
import pandas as pd
import requests
import country_converter as coco

warnings.filterwarnings("ignore", category=FutureWarning)

# --- Dynamic Calendar Anchors (FRD §3) ---
CURRENT_YEAR = datetime.date.today().year
TARGET_END_YEAR = CURRENT_YEAR - 1
PROJ_FROM = CURRENT_YEAR
YEAR_FLOOR = 1950

# Clear to set() once new/repaired sources have cached cleanly
REFRESH = {
    "wb_wdi", "wb_other", "wb_edstats", "imf_weo", "owid", "whr",
    "unhcr", "imf_fin", "wb_debt", "uis", "emdat", "wb_bready", "wipo_gii",
}
UA = {"User-Agent": "Mozilla/5.0"}
STD_COLS = ["country_code", "indicator_code", "year", "value", "source", "is_projection"]

# --- EIA API Key ---
EIA_API_KEY = os.environ.get("EIA_API_KEY")
if not EIA_API_KEY and Path(".env").exists():
    for line in Path(".env").read_text().splitlines():
        if line.startswith("EIA_API_KEY="):
            EIA_API_KEY = line.split("=", 1)[1].strip().strip('"')
if not EIA_API_KEY:
    print("WARNING: EIA_API_KEY is not set in the environment or .env. EIA fetch will fail without a valid key.")

# --- Bronze Raw Directory ---
RAW_DIR = Path("data/dalitest/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

# --- Shared Fetch Logging & Probe Provenance ---
FETCH_LOG = []
PROBE_NOTES = {}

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

def cached(source, fetch_fn, refresh=False, expected_series=None):
    """Snapshot caching contract: refuses to overwrite a fuller snapshot if expected_series is unmet."""
    src_dir = RAW_DIR / source
    src_dir.mkdir(parents=True, exist_ok=True)
    pfile = src_dir / "data.parquet"
    if not refresh and pfile.exists():
        try:
            df = pd.read_parquet(pfile)
            log_fetch(source + " (cached)", len(df), df["country_code"].nunique(), df["indicator_code"].nunique(), expected_series)
            return df
        except Exception as e:
            print(f"WARNING: Cache read failed for {source} ({e}). Refetching...")

    snap = None
    if pfile.exists():
        try:
            snap = pd.read_parquet(pfile)
        except Exception:
            snap = None

    try:
        df = fetch_fn()
        if df is not None and not df.empty:
            n_ser = df["indicator_code"].nunique()
            if (
                expected_series is not None
                and n_ser < expected_series
                and snap is not None
                and snap["indicator_code"].nunique() > n_ser
            ):
                print(f"WARNING: {source} returned only {n_ser}/{expected_series} series; keeping fuller snapshot ({snap['indicator_code'].nunique()} series).")
                log_fetch(source + " (snap)", len(snap), snap["country_code"].nunique(), snap["indicator_code"].nunique(), expected_series)
                return snap
            df.to_parquet(pfile, index=False)
            log_fetch(source, len(df), df["country_code"].nunique(), n_ser, expected_series)
            return df
        else:
            print(f"WARNING: fetch for {source} returned empty dataframe.")
            if snap is not None and not snap.empty:
                print(f"Keeping existing snapshot for {source}.")
                log_fetch(source + " (snap)", len(snap), snap["country_code"].nunique(), snap["indicator_code"].nunique(), expected_series)
                return snap
            log_fetch(source, 0, 0, 0, expected_series)
            return pd.DataFrame(columns=STD_COLS)
    except Exception as e:
        print(f"WARNING: fetch failed for {source}: {e}")
        if snap is not None and not snap.empty:
            print(f"Keeping existing snapshot for {source}.")
            log_fetch(source + " (snap)", len(snap), snap["country_code"].nunique(), snap["indicator_code"].nunique(), expected_series)
            return snap
        log_fetch(source, 0, 0, 0, expected_series)
        return pd.DataFrame(columns=STD_COLS)

def http_get(url, params=None, headers=None, timeout=30, tries=3, backoff=1.8):
    """GET with Retry-After + backoff on 429/5xx. Never raises; returns None only on transport errors."""
    h = {**UA, **(headers or {})}
    last_resp = None
    last_err = None
    for k in range(tries):
        try:
            r = requests.get(url, params=params, headers=h, timeout=timeout)
            if r.status_code in (429, 500, 502, 503, 504):
                last_resp = r
                last_err = f"HTTP {r.status_code}"
                if k < tries - 1:
                    ra = r.headers.get("Retry-After")
                    default_wait = (15.0 * (k + 1)) if r.status_code == 429 else (backoff ** (k + 1))
                    try:
                        wait_s = min(90.0, max(1.0, float(ra))) if ra else min(90.0, default_wait)
                    except ValueError:
                        wait_s = min(90.0, default_wait)
                    time.sleep(wait_s)
                continue
            return r
        except requests.exceptions.ConnectionError as e:
            if "Temporary failure in name resolution" in str(e) and k < min(1, tries - 1):
                time.sleep(3.0)
                continue
            print(f"WARNING: Connection failed to {url}: {e}")
            return None
        except requests.RequestException as e:
            last_err = e
            if k < tries - 1:
                time.sleep(backoff ** (k + 1))
    print(f"WARNING: GET {url} failed after {tries} tries: {last_err}")
    return last_resp

def _download_zip_atomic(url, path, label, timeout=(30, 120), tries=8):
    """Stream a remote zip with HTTP Range resume, verify CRC/CSV members, and atomically rename."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        try:
            with zipfile.ZipFile(path) as z:
                if not [n for n in z.namelist() if n.lower().endswith(".csv")]:
                    raise zipfile.BadZipFile("No CSV members in archive")
                z.infolist()
            return path
        except Exception:
            print(f"  {label}: removing corrupt/truncated zip {path.name}...")
            path.unlink(missing_ok=True)

    part = path.with_suffix(".zip.part")
    part.unlink(missing_ok=True)
    for attempt in range(1, tries + 1):
        existing = part.stat().st_size if part.exists() else 0
        hdrs = {**UA, "Range": f"bytes={existing}-"} if existing > 0 else dict(UA)
        print(f"  downloading {label} (attempt {attempt}/{tries}, resume={existing >> 20} MB)...")
        try:
            with requests.get(url, stream=True, timeout=timeout, headers=hdrs) as r:
                if r.status_code == 416 and existing > 0:
                    pass
                elif r.status_code not in (200, 206):
                    print(f"  {label} download HTTP {r.status_code}")
                    time.sleep(3 * attempt)
                    continue
                else:
                    mode = "ab" if (r.status_code == 206 and existing > 0) else "wb"
                    done = existing if mode == "ab" else 0
                    with open(part, mode) as f:
                        for chunk in r.iter_content(1 << 20):
                            if not chunk:
                                continue
                            f.write(chunk)
                            done += len(chunk)
                            if done % (100 << 20) < (1 << 20):
                                print(f"    {done >> 20} MB")
            with zipfile.ZipFile(part) as z:
                if not [n for n in z.namelist() if n.lower().endswith(".csv")]:
                    raise zipfile.BadZipFile("No CSV members in archive")
            os.replace(part, path)
            return path
        except zipfile.BadZipFile as e:
            print(f"  {label} zip integrity check failed ({e}); resetting partial file...")
            part.unlink(missing_ok=True)
            time.sleep(3)
        except Exception as e:
            print(f"  {label} download interrupted: {e}")
            time.sleep(min(15, 2 * attempt))
    part.unlink(missing_ok=True)
    return None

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
    """Force bronze schema: country_code, indicator_code, year, value, source, is_projection."""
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


```python
# 1. [ingest] Global Sovereign Universe (250 ISO3 Economies; EUR Omitted)
cc = coco.CountryConverter()
raw_iso3 = cc.data["ISO3"].dropna().unique()
UNIVERSE = sorted([
    str(c).strip().upper() for c in raw_iso3
    if isinstance(c, str) and len(c.strip()) == 3 and c.strip().lower() not in ("not_found", "not found") and c.strip().upper() != "EUR"
])

print(f"[ingest] UNIVERSE initialized: {len(UNIVERSE)} sovereign ISO3 economies (TARGET_END_YEAR={TARGET_END_YEAR}, PROJ_FROM={PROJ_FROM}).")
```

    [ingest] UNIVERSE initialized: 250 sovereign ISO3 economies (TARGET_END_YEAR=2025, PROJ_FROM=2026).



```python
# 2a. [ingest] World Bank WDI (db 2) with 429 Cooldown, v2 REST Fallback & Multi-Pass Recovery
import wbgapi as wb

WDI_CODES = sorted(set([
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
]))

def _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=None, prefix=None, projection=False):
    """Paged World Bank v2 REST fallback supporting WDI, WGI, HCI, EdStats, B-READY, and Projections."""
    url = f"https://api.worldbank.org/v2/country/all/indicator/{code}"
    dr = date_range or f"1960:{TARGET_END_YEAR}"
    ind_code = f"{prefix}{code}" if prefix else code
    rows = []
    page = 1
    while True:
        params = {"format": "json", "per_page": 20000, "date": dr, "page": page}
        if source_id != 2:
            params["source"] = source_id
        r = http_get(url, params=params, timeout=60, tries=6, backoff=2.5)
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
            iso3 = rec.get("countryiso3code") or (rec.get("country") or {}).get("id")
            val = rec.get("value")
            yr = rec.get("date")
            if iso3 in UNIVERSE and val is not None and yr is not None:
                try:
                    rows.append({
                        "country_code": iso3,
                        "indicator_code": ind_code,
                        "year": int(yr),
                        "value": float(val),
                        "source": source_label,
                        "is_projection": bool(projection),
                    })
                except (ValueError, TypeError):
                    continue
        total_pages = int(meta.get("pages", 1) or 1)
        if page >= total_pages:
            break
        page += 1
        time.sleep(0.5)
    return tidy(pd.DataFrame(rows)), None

def fetch_wb_wdi():
    print(f"Fetching WDI {len(WDI_CODES)} indicators across all economies (wbgapi + paced v2 REST fallback)...")
    wb.get_options["timeout"] = 60
    frames = []
    wbgapi_failed, rest_recovered, final_failed = [], [], []

    for i, code in enumerate(WDI_CODES, 1):
        success = False
        last_err = ""
        for attempt in range(1, 3):
            try:
                d = wb.data.DataFrame(code, time=range(1960, TARGET_END_YEAR + 1), labels=False)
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
                if "429" in last_err:
                    break
                time.sleep(2.5 if any(x in last_err for x in ["Connection failed", "Failed to resolve", "nodename"]) else attempt)

        if not success:
            print(f"  [{i}/{len(WDI_CODES)}] wbgapi failed for {code} ({last_err}); cooling down 35s & trying v2 REST...")
            wbgapi_failed.append(code)
            if "429" in last_err:
                time.sleep(35.0)
            df_rest, err = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=f"1960:{TARGET_END_YEAR}")
            if not df_rest.empty:
                frames.append(df_rest)
                rest_recovered.append(code)
                print(f"    -> REST recovered {len(df_rest):,} rows ({df_rest['country_code'].nunique()} countries) for {code}.")
            else:
                print(f"    -> REST fallback deferred for {code}: {err}")
                final_failed.append(code)
        elif i % 25 == 0 or i == len(WDI_CODES):
            print(f"  [{i}/{len(WDI_CODES)}] processed ({len(frames)} series ingested)")

        time.sleep(1.3)
        if i % 25 == 0 and i < len(WDI_CODES):
            time.sleep(12.0)

    # Multi-pass recovery after rate-limit cooldown for any remaining stragglers (e.g., SE.PRM.ENRL)
    for cooldown in (60.0, 90.0):
        if not final_failed:
            break
        print(f"  Waiting {int(cooldown)}s before WDI recovery pass for {final_failed}...")
        time.sleep(cooldown)
        still_failed = []
        for code in final_failed:
            df_rest, err = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=f"1960:{TARGET_END_YEAR}")
            if not df_rest.empty:
                frames.append(df_rest)
                rest_recovered.append(code)
                print(f"    -> Recovery pass recovered {len(df_rest):,} rows ({df_rest['country_code'].nunique()} countries) for {code}.")
            else:
                print(f"    -> Recovery pass failed for {code}: {err}")
                still_failed.append(code)
            time.sleep(3.0)
        final_failed = still_failed

    for code in final_failed:
        record_probe(code, f"https://api.worldbank.org/v2/country/all/indicator/{code}", "FAILED", "PROBED_FAILED", "WDI rate-limited or empty")

    print(f"  WDI summary: wbgapi failed={len(wbgapi_failed)}, REST recovered={len(rest_recovered)}, final failed={len(final_failed)} {final_failed}")
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, source="WB-WDI")

df_wb_wdi = cached("wb_wdi", fetch_wb_wdi, refresh="wb_wdi" in REFRESH, expected_series=len(WDI_CODES))
```

    Fetching WDI 89 indicators across all economies (wbgapi + paced v2 REST fallback)...
      [18/89] wbgapi failed for FP.CPI.TOTL.ZG (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/FP.CPI.TOTL.ZG/country/all/time/YR19); cooling down 35s & trying v2 REST...
        -> REST recovered 9,151 rows (193 countries) for FP.CPI.TOTL.ZG.
      [25/89] processed (25 series ingested)
      [33/89] wbgapi failed for IS.AIR.GOOD.MT.K1 (ReadTimeout: HTTPSConnectionPool(host='api.worldbank.org', port=443): Read timed out. (read timeout=60)); cooling down 35s & trying v2 REST...
        -> REST recovered 7,560 rows (184 countries) for IS.AIR.GOOD.MT.K1.
      [50/89] processed (50 series ingested)
      [75/89] processed (75 series ingested)
      [77/89] wbgapi failed for SP.POP.SCIE.RD.P6 (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/SP.POP.SCIE.RD.P6/country/all/time/Y); cooling down 35s & trying v2 REST...
        -> REST recovered 1,973 rows (145 countries) for SP.POP.SCIE.RD.P6.
      [78/89] wbgapi failed for SP.POP.TOTL (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/SP.POP.TOTL/country/all/time/YR1960;); cooling down 35s & trying v2 REST...
        -> REST recovered 14,226 rows (216 countries) for SP.POP.TOTL.
      [79/89] wbgapi failed for TM.VAL.AGRI.ZS.UN (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/TM.VAL.AGRI.ZS.UN/country/all/time/Y); cooling down 35s & trying v2 REST...
        -> REST recovered 8,084 rows (198 countries) for TM.VAL.AGRI.ZS.UN.
      [80/89] wbgapi failed for TM.VAL.FOOD.ZS.UN (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/TM.VAL.FOOD.ZS.UN/country/all/time/Y); cooling down 35s & trying v2 REST...
        -> REST recovered 8,093 rows (198 countries) for TM.VAL.FOOD.ZS.UN.
      [81/89] wbgapi failed for TM.VAL.FUEL.ZS.UN (APIError: APIError: [429] Too Many Requests (https://api.worldbank.org/v2/en/sources/2/series/TM.VAL.FUEL.ZS.UN/country/all/time/Y); cooling down 35s & trying v2 REST...
        -> REST recovered 8,083 rows (198 countries) for TM.VAL.FUEL.ZS.UN.
      [89/89] processed (89 series ingested)
      WDI summary: wbgapi failed=7, REST recovered=7, final failed=0 []
      [wb_wdi        ]  578817 rows | 216 countries |  89 series / 89 expected



```python
# 2b. [ingest] World Bank - Other Databases (WGI, HCI, Projections)
def _wb_long(d, source, codes, prefix=None, projection=False):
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
    wb.get_options["timeout"] = 45
    time.sleep(3.0)
    frames = []
    proj_end = TARGET_END_YEAR + 11
    blocks = [
        ("WB-WGI", 3, ["GOV_WGI_CC.EST", "GOV_WGI_GE.EST", "GOV_WGI_RL.EST", "GOV_WGI_RQ.EST"], {}),
        ("WB-HCI", 63, ["HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS"], {}),
        ("WB-PROJ", 40, ["SP.POP.1564.TO", "SP.POP.DPND"], {"time": range(CURRENT_YEAR, proj_end + 1)}),
    ]
    for source, db, codes, kw in blocks:
        is_proj = (source == "WB-PROJ")
        prefix = "PROJ." if is_proj else None
        date_range = f"{CURRENT_YEAR}:{proj_end}" if is_proj else f"{YEAR_FLOOR}:{TARGET_END_YEAR}"

        for code in codes:
            df_part = pd.DataFrame(columns=STD_COLS)
            try:
                d = wb.data.DataFrame([code], db=db, labels=False, **kw)
                if d is not None and not d.empty:
                    df_part = _wb_long(d, source, [code], prefix=prefix, projection=is_proj)
            except Exception as e:
                print(f"  {source} {code} wbgapi failed ({type(e).__name__}: {str(e)[:90]}); trying REST db={db}...")
                if "429" in str(e):
                    time.sleep(5.0)

            if df_part.empty:
                df_part, err = _wb_v2_rest_fetch(
                    code, source_id=db, source_label=source,
                    date_range=date_range, prefix=prefix, projection=is_proj,
                )
                if df_part.empty:
                    print(f"  {source} {code} unavailable ({err}).")

            if not df_part.empty:
                if source == "WB-WGI":
                    df_part["indicator_code"] = df_part["indicator_code"].str.replace("GOV_WGI_", "", regex=False)
                frames.append(df_part)
            time.sleep(0.5)

    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out)

df_wb_other = cached("wb_other", fetch_wb_other, refresh="wb_other" in REFRESH, expected_series=9)
```

      [wb_other      ]   28890 rows | 224 countries |   9 series / 9 expected



```python
# 2c. [ingest] World Bank EdStats (db 12) with REST Fallback
warnings.filterwarnings("ignore", category=pd.errors.PerformanceWarning)

EDSTATS_CODES = [
    "BAR.SCHL.25UP", "BAR.NOED.25UP.ZS", "BAR.PRM.CMPT.25UP.ZS", "BAR.SEC.CMPT.25UP.ZS", "BAR.TER.CMPT.25UP.ZS",
    "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI",
]

def fetch_wb_edstats():
    wb.get_options["timeout"] = 120
    frames = []
    for code in EDSTATS_CODES:
        df_part = pd.DataFrame(columns=STD_COLS)
        for attempt in range(1, 3):
            try:
                d = wb.data.DataFrame(code, db=12, labels=False)
                if d is not None and not d.empty:
                    df_part = _wb_long(d, "WB-EDSTATS", [code])
                break
            except Exception as e:
                print(f"  EdStats {code}, attempt {attempt}: {str(e)[:90]}")
                time.sleep(4 * attempt)

        if df_part.empty:
            df_part, err = _wb_v2_rest_fetch(code, source_id=12, source_label="WB-EDSTATS", date_range=f"{YEAR_FLOOR}:{TARGET_END_YEAR}")
            if df_part.empty:
                print(f"  EdStats {code} REST fallback failed ({err}).")

        if not df_part.empty:
            frames.append(df_part)
        time.sleep(0.5)

    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)

df_wb_edstats = cached("wb_edstats", fetch_wb_edstats, refresh="wb_edstats" in REFRESH, expected_series=len(EDSTATS_CODES))
```

      [wb_edstats    ]    9178 rows | 153 countries |   8 series / 8 expected



```python
# 2d. [ingest] IMF WEO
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



```python
# 2e. [ingest] IMF COFER (Reserve Currency Shares)
EURO_AREA = {
    "AUT", "BEL", "BGR", "HRV", "CYP", "EST", "FIN", "FRA", "DEU", "GRC", "IRL", "ITA",
    "LVA", "LTU", "LUX", "MLT", "NLD", "PRT", "SVK", "SVN", "ESP",
}
COFER_ISSUERS = {
    "USD": ["USA"],
    "EUR": [],             # EUR share assigned to no sovereign; Eurozone members omitted (INELIGIBLE)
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
    d = d[d["year"] <= TARGET_END_YEAR]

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

      [imf_cofer     ]    6183 rows | 229 countries |   1 series



```python
# 2f. [ingest] US EIA International Bulk
def fetch_eia_bulk():
    url = "https://api.eia.gov/bulk/INTL.zip"
    r = requests.get(url, headers=UA, timeout=(30, 120))
    r.raise_for_status()

    rows = []
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        txt_name = [n for n in z.namelist() if n.endswith(".txt")][0]
        with z.open(txt_name) as f:
            for line in f:
                obj = json.loads(line)
                if "series_id" not in obj or obj.get("f") != "A":
                    continue
                sid = obj["series_id"]
                if sid.startswith("INTL.44-1-") and sid.endswith("-QBTU.A"):
                    code = "EIA.ENERGY.PRODUCTION_QBTU"
                elif sid.startswith("INTL.44-2-") and sid.endswith("-QBTU.A"):
                    code = "EIA.ENERGY.CONSUMPTION_QBTU"
                elif sid.startswith("INTL.2-12-") and sid.endswith("-BKWH.A"):
                    code = "EIA.ELECTRICITY.GENERATION.BKWH"
                else:
                    continue

                iso3 = sid.split("-")[2]
                if iso3 not in UNIVERSE:
                    continue
                for yr, val in obj.get("data", []):
                    if val is None or val == "--" or val == "NA":
                        continue
                    try:
                        y_int = int(yr)
                        if y_int > TARGET_END_YEAR:
                            continue
                        rows.append({
                            "country_code": iso3,
                            "indicator_code": code,
                            "year": y_int,
                            "value": float(val),
                            "source": "EIA",
                            "is_projection": False,
                        })
                    except (ValueError, TypeError):
                        continue
    return tidy(pd.DataFrame(rows))

df_eia = cached("eia", fetch_eia_bulk, refresh="eia" in REFRESH, expected_series=3)
```

      [eia           ]   28193 rows | 218 countries |   3 series / 3 expected



```python
# 2g. [ingest] V-Dem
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



```python
# 2h. [ingest] ND-GAIN
NDGAIN_URL = "https://gain.nd.edu/assets/647440/ndgain_countryindex_2026.zip"

def fetch_ndgain():
    print("Streaming ND-GAIN archive into memory...")
    r = http_get(NDGAIN_URL, timeout=90)
    if r is None or r.status_code != 200:
        print(f"ND-GAIN fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    rows = []
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        for fn in z.namelist():
            name = Path(fn).name
            if not fn.endswith(".csv") or fn.startswith("__MACOSX") or name.startswith("._"):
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
            try:
                raw_csv = z.open(fn).read()
                try:
                    df_c = pd.read_csv(io.BytesIO(raw_csv), encoding="utf-8")
                except UnicodeDecodeError:
                    df_c = pd.read_csv(io.BytesIO(raw_csv), encoding="latin-1")
                iso_col = df_c.columns[0]
                y_cols = [c for c in df_c.columns if re.match(r"^\d{4}$", str(c))]
                if not y_cols:
                    continue
                m = pd.melt(df_c, id_vars=[iso_col], value_vars=y_cols, var_name="year", value_name="value")
                m = m.rename(columns={iso_col: "country_code"})
                m["indicator_code"] = code
                rows.append(m)
            except Exception as e:
                print(f"  ND-GAIN skipping {fn}: {type(e).__name__}: {e}")
                continue
    if rows:
        return tidy(pd.concat(rows, ignore_index=True), source="ND-GAIN")
    return pd.DataFrame(columns=STD_COLS)

df_ndgain = cached("ndgain", fetch_ndgain, refresh="ndgain" in REFRESH)
```

    Streaming ND-GAIN archive into memory...
      [ndgain        ]  969581 rows | 192 countries |  18 series



```python
# 2i. [ingest] Our World in Data (Core Indicators)
OWID_CHARTS = {
    "nuclear-warhead-stockpiles": "FAS.NUCLEAR_STOCKPILE",
    "happiness-cantril-ladder": "WHR.CANTRIL_LADDER",
    "electricity-generation": "OWID.ELECTRICITY_GEN_TWH",
    "ti-corruption-perception-index": "TI.CPI",
    "deaths-in-armed-conflicts": "UCDP.INTERNAL_CONFLICT_DEATHS",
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
            continue

        df_c = pd.read_csv(io.StringIO(r.text))
        if "Code" not in df_c.columns:
            print(f"  OWID chart {slug}: missing 'Code' column (cols={list(df_c.columns)})")
            continue
        df_c = df_c.dropna(subset=["Code"]).copy()
        df_c = df_c[df_c["Code"].isin(UNIVERSE)]

        meta_cols = {"Entity", "Code", "Year", "Day", "Week", "Date"}
        val_cols = [c for c in df_c.columns if c not in meta_cols and "annotation" not in c.lower()]
        if not val_cols:
            print(f"  OWID chart {slug}: no value columns found (cols={list(df_c.columns)})")
            continue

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
        df_c["Year"] = pd.to_numeric(df_c["Year"], errors="coerce")
        df_c = df_c.dropna(subset=["Year", val_col])
        df_c = df_c[df_c["Year"] <= TARGET_END_YEAR]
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

df_owid = cached("owid", fetch_owid, refresh="owid" in REFRESH, expected_series=len(OWID_CHARTS))
```

    Fetching 5 OWID charts with strict Code-column checking...
      [owid          ]   38569 rows | 250 countries |   5 series / 5 expected



```python
# 2j. [ingest] ILOSTAT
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
    out = []
    for c, y, v in zip(sub["country_code"], sub["time"], sub["obs_value"]):
        yi = int(float(y))
        if yi <= TARGET_END_YEAR:
            out.append({"country_code": c, "indicator_code": code_name, "year": yi, "value": float(v), "source": "ILO", "is_projection": False})
    return out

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


      [ilostat       ]   11969 rows | 191 countries |   5 series



```python
# 2k. [ingest] BIS Bulk Files (Total Credit & Central Bank Policy Rates)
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
            sub = sub[sub["year"] <= TARGET_END_YEAR]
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
        df_cb = df_cb[df_cb["year"] <= TARGET_END_YEAR].sort_values("TIME_PERIOD")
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


      [bis           ]    9596 rows |  52 countries |   5 series



```python
# 2l. [ingest] World Happiness Report (Dynamic Table & Figure 2.1 Probes)
WHR_INDEX_PAGES = [
    "https://worldhappiness.report/data-sharing/",
    "https://www.worldhappiness.report/data-sharing/",
]
WHR_TABLE21_URLS = [
    f"https://files.worldhappiness.report/WHR{y % 100:02d}_Data_Table_2.1.xlsx"
    for y in range(CURRENT_YEAR, CURRENT_YEAR - 5, -1)
] + [
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xls",
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xlsx",
    "https://happiness-report.s3.amazonaws.com/2023/DataForTable2.1WHR2023.xls",
] + [
    f"https://files.worldhappiness.report/WHR{y % 100:02d}_Data_Figure_2.1.xlsx"
    for y in range(CURRENT_YEAR, CURRENT_YEAR - 4, -1)
] + [
    "https://files.worldhappiness.report/WHR25_Data_Figure_2.1v3.xlsx",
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
    ordered = []
    for u in WHR_TABLE21_URLS + found:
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
            continue

        df_w = df_w.copy()
        df_w["country_code"] = to_iso3(df_w[col_c])
        df_w["_year"] = pd.to_numeric(df_w[col_y], errors="coerce")
        df_w = df_w.dropna(subset=["country_code", "_year"])
        df_w = df_w[(df_w["_year"] >= YEAR_FLOOR) & (df_w["_year"] <= TARGET_END_YEAR)]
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
    print("Probing WHR Table 2.1 & Figure 2.1 country-year panel routes...")
    urls = _discover_whr_urls()
    collected = []
    probe_errors = []
    recency_cutoff = TARGET_END_YEAR - 3

    for url in urls[:25]:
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
            probe_errors.append(f"{url} -> parsed 0 panel rows")
            continue
        codes_found = sorted(df_u["indicator_code"].unique())
        yr_min, yr_max = int(df_u["year"].min()), int(df_u["year"].max())
        print(f"  WHR hit {url}: series={codes_found}, years={yr_min}-{yr_max}, rows={len(df_u)}")
        collected.append(df_u)
        have = set().union(*(d["indicator_code"].unique() for d in collected))
        if {"WHR.LIFE_LADDER", "WHR.SOCIAL_SUPPORT", "WHR.POSITIVE_AFFECT"} <= have and yr_max >= recency_cutoff:
            break

    if not collected:
        msg = "; ".join(probe_errors[:4])
        record_probe("WHR.POSITIVE_AFFECT", urls[0] if urls else WHR_TABLE21_URLS[0], "FAILED", "PROBED_FAILED", msg)
        record_probe("WHR.SOCIAL_SUPPORT", urls[0] if urls else WHR_TABLE21_URLS[0], "FAILED", "PROBED_FAILED", msg)
        print(f"  WHR probe returned 0 panel rows ({msg}).")
        return pd.DataFrame(columns=STD_COLS)

    out = tidy(pd.concat(collected, ignore_index=True))
    out = out.sort_values(["country_code", "indicator_code", "year"]).drop_duplicates(
        ["country_code", "indicator_code", "year"], keep="first"
    )
    for missing_whr in ("WHR.POSITIVE_AFFECT", "WHR.SOCIAL_SUPPORT"):
        if missing_whr not in set(out["indicator_code"]):
            msg = "; ".join(probe_errors[:4]) or "Published WHR Table/Figure 2.1 workbooks lacked column"
            record_probe(missing_whr, urls[0], "NO_COL", "PROBED_FAILED", msg)
    for c, g in out.groupby("indicator_code"):
        print(f"  WHR {c}: {g['country_code'].nunique()} countries, years {int(g['year'].min())}..{int(g['year'].max())}")
    return out.reset_index(drop=True)

df_whr = cached("whr", fetch_whr, refresh="whr" in REFRESH)
```

    Probing WHR Table 2.1 & Figure 2.1 country-year panel routes...
      WHR hit https://files.worldhappiness.report/WHR26_Data_Figure_2.1.xlsx: series=['WHR.LIFE_LADDER'], years=2011-2025, rows=2116
      WHR hit https://files.worldhappiness.report/WHR25_Data_Figure_2.1.xlsx: series=['WHR.LIFE_LADDER'], years=2011-2024, rows=1969
      WHR hit https://files.worldhappiness.report/WHR25_Data_Figure_2.1v3.xlsx: series=['WHR.LIFE_LADDER'], years=2011-2024, rows=1969
      WHR WHR.LIFE_LADDER: 165 countries, years 2011..2025
      [whr           ]    2106 rows | 165 countries |   1 series



```python
# 2m. [ingest] UNHCR Displacement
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
            "yearFrom": YEAR_FLOOR, "yearTo": TARGET_END_YEAR,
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



```python
# 2n. [ingest] World Bank PIP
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
                    yi = int(yr)
                    if yi <= TARGET_END_YEAR:
                        rows.append({
                            "country_code": iso3,
                            "indicator_code": ind_code,
                            "year": yi,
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



```python
# 2o. [ingest] OECD NAAG - Net Household Saving Rate
OECD_BASE = "https://sdmx.oecd.org/public/rest/data/"
OECD_FLOWS = ["OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V,1.0", "OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V"]
OECD_MEASURE = "B8NS1M"
OECD_UNIT = "PT_B6N_S1M"

def fetch_oecd():
    print("Fetching OECD household savings rate...")
    key = f"A..{OECD_MEASURE}.{OECD_UNIT}."
    need = {"REF_AREA", "MEASURE", "UNIT_MEASURE", "TIME_PERIOD", "OBS_VALUE"}
    for flow in OECD_FLOWS:
        r = http_get(f"{OECD_BASE}{flow}/{key}", params={"startPeriod": "2000", "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=90, tries=2)
        if r is None or r.status_code != 200 or not r.text.strip():
            continue
        d = pd.read_csv(io.StringIO(r.text))
        if not need <= set(d.columns):
            continue
        d = d[(d["MEASURE"] == OECD_MEASURE) & (d["UNIT_MEASURE"] == OECD_UNIT) & (d["REF_AREA"].isin(UNIVERSE))].copy()
        d["year"] = pd.to_numeric(d["TIME_PERIOD"], errors="coerce")
        d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
        d = d.dropna(subset=["year", "value"])
        d = d[d["year"] <= TARGET_END_YEAR]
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



```python
# 2p. [ingest] ARWU (Shanghai Ranking)
ARWU_API = "https://www.shanghairanking.com/api/pub/v1/arwu/rank"
ARWU_YEARS = range(2019, TARGET_END_YEAR + 2)
ARWU_REGION_ALIAS = {
    "Chinese Mainland": "CHN", "Mainland China": "CHN", "Taiwan Region": "TWN",
    "Hong Kong SAR": "HKG", "Macau SAR": "MAC", "Hong Kong": "HKG",
}

def fetch_arwu():
    print("Fetching ARWU rankings...")
    frames = []
    for y in ARWU_YEARS:
        if y > TARGET_END_YEAR:
            continue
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


      [arwu          ]    3500 rows | 250 countries |   2 series



```python
# 2q. [ingest] Penn World Table 11.0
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
    out = out[out["year"] <= TARGET_END_YEAR]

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



```python
# 2r. [ingest] World Inequality Database (WID) Bulk Download
WID_URL = "https://wid.world/bulk_download/wid_all_data.zip"
WID_SERIES = {
    ("sptinc992j", "p99p100"): "WID.TOP1_INCOME", ("sptinc992j", "p90p100"): "WID.TOP10_INCOME",
    ("shweal992j", "p99p100"): "WID.TOP1_WEALTH", ("shweal992j", "p90p100"): "WID.TOP10_WEALTH",
}

def fetch_wid():
    path = _download_zip_atomic(WID_URL, RAW_DIR / "wid" / "wid_all_data.zip", "WID bulk zip (~900 MB)", timeout=600, tries=3)
    if path is None:
        return pd.DataFrame(columns=STD_COLS)

    with zipfile.ZipFile(path) as z:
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
                rows += [
                    {"country_code": c, "indicator_code": code, "year": int(y), "value": float(x), "source": "WID", "is_projection": False}
                    for y, x in zip(s["year"], s["value"]) if int(y) <= TARGET_END_YEAR
                ]
    return tidy(pd.DataFrame(rows))

df_wid = cached("wid", fetch_wid, refresh="wid" in REFRESH, expected_series=4)
```

      downloading WID bulk zip (~900 MB) (attempt 1/3, resume=0 MB)...
        100 MB
        200 MB
        300 MB
        400 MB
        500 MB
        600 MB
        700 MB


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


      [wid           ]   45070 rows | 215 countries |   4 series / 4 expected



```python
# 2s. [ingest] WHO Global Health Observatory: UHC Service Coverage Index (SDG 3.8.1)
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
    d["year"] = pd.to_numeric(d["TimeDim"], errors="coerce")
    d = d.dropna(subset=["year"])
    d = d[d["year"] <= TARGET_END_YEAR]
    return tidy(pd.DataFrame({
        "country_code": d["SpatialDim"],
        "indicator_code": "SH.UHC.SRVS.CV.XD",
        "year": d["year"].astype(int),
        "value": d["value"],
        "source": "WHO-GHO",
        "is_projection": False,
    }))

df_who = cached("who", fetch_who_uhc, refresh="who" in REFRESH)
```

      [who           ]    4680 rows | 195 countries |   1 series



```python
# 2t. [ingest] OECD Labour-Market Indicators
def _oecd_csv(flow, start="1985"):
    r = http_get(f"https://sdmx.oecd.org/public/rest/data/{flow}/all", params={"startPeriod": start, "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=120)
    if r is None or r.status_code != 200:
        print(f"  OECD {flow}: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return None
    return pd.read_csv(io.StringIO(r.text)).dropna(subset=["OBS_VALUE"])

def _oecd_rows(d, code):
    return [
        {"country_code": c, "indicator_code": code, "year": int(y), "value": float(v), "source": "OECD", "is_projection": False}
        for c, y, v in zip(d["REF_AREA"], d["TIME_PERIOD"], d["OBS_VALUE"]) if int(y) <= TARGET_END_YEAR
    ]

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



```python
# 2u. [ingest] BIS Bulk Files (LBS Banking Claims, Debt Securities, OTC FX Turnover & Currency Shares)
BIS_FILES_DIR = RAW_DIR / "bis_probe"

def _bis_zip(flow):
    return _download_zip_atomic(
        f"https://data.bis.org/static/bulk/{flow}_csv_flat.zip",
        BIS_FILES_DIR / f"{flow}.zip",
        f"BIS {flow}",
        timeout=(30, 120),
        tries=8,
    )

def _bis_chunks(path, chunk=1_000_000):
    if path is None or not Path(path).exists():
        return
    with zipfile.ZipFile(path) as z:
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
    "NZD": "NZL", "CNY": "CHN", "HKD": "HKG", "SGD": "SGP", "KRW": "KOR", "INR": "IND", "MXN": "MEX", "BRL": "BRA", "RUS": "RUS",
    "RUB": "RUS", "ZAR": "ZAF", "TRY": "TUR", "PLN": "POL", "CZK": "CZE", "HUF": "HUN", "ILS": "ISR", "THB": "THA", "IDR": "IDN",
    "TWD": "TWN", "MYR": "MYS", "PHL": "PHL", "PHP": "PHL", "CLP": "CHL", "COP": "COL", "ARS": "ARG", "SAR": "SAU", "AED": "ARE",
    "RON": "ROU", "ISK": "ISL", "PEN": "PER",
}

def _share_rows(code, shares):
    out = []
    euro = globals().get("EURO_AREA", set())
    for y, g in shares.groupby("year"):
        if int(y) > TARGET_END_YEAR:
            continue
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
        d = d[(d["rep"] != "5A") & (d["year"] <= TARGET_END_YEAR)]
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
        d = d[(d["rep"] != "5J") & (d["year"] <= TARGET_END_YEAR)]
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
        d = d[(d["res"] != "3P") & (d["year"] <= TARGET_END_YEAR)]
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

df_bis_fin = cached("bis_fin", fetch_bis_fin, refresh="bis_fin" in REFRESH, expected_series=5)
```

      downloading BIS WS_LBS_D_PUB (attempt 1/8, resume=0 MB)...
        100 MB
        200 MB
        300 MB
      downloading BIS WS_DER_OTC_TOV (attempt 1/8, resume=0 MB)...
      downloading BIS WS_DEBT_SEC2_PUB (attempt 1/8, resume=0 MB)...
        100 MB


    4W not found in ISO2
    4U not found in ISO2
    1C not found in ISO2
    1Z not found in ISO2
    5R not found in ISO2
    AN not found in ISO2
    3C not found in ISO2
    4T not found in ISO2
    C9 not found in ISO2
    CS not found in ISO2
    4Y not found in ISO2


      [bis_fin       ]   24974 rows | 250 countries |   5 series / 5 expected



```python
# 2v. [ingest] UNDP Human Development Report (Mean & Expected Years of Schooling)
HDR_URL = "https://hdr.undp.org/sites/default/files/2025_HDR/HDR25_Composite_indices_complete_time_series.csv"

def fetch_hdr():
    print("Fetching UNDP HDR composite time series...")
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
        m = m[m["year"] <= TARGET_END_YEAR]
        m["country_code"] = m[iso_col]
        m["indicator_code"] = ind_code
        frames.append(tidy(m, source="UNDP-HDR"))

    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)

df_hdr = cached("hdr", fetch_hdr, refresh="hdr" in REFRESH)
```

    Fetching UNDP HDR composite time series...
      [hdr           ]   12391 rows | 195 countries |   2 series



```python
# 2w. [ingest] UNCTAD Liner Shipping Connectivity Index
UNCTAD_LSCI_URLS = [
    "https://unctadstat-api.unctad.org/bulkdownload/US.LSCI/US_LSCI",
    "https://unctadstat-api.unctad.org/bulkdownload/US.LSCI/US_LSCI.7z",
    "https://unctadstat-api.unctad.org/bulkdownload/US.LSCI/US_LSCI.csv",
]

def _read_csv_bytes(raw_bytes):
    for enc in ("utf-8-sig", "utf-8", "latin-1"):
        try:
            text = raw_bytes.decode(enc)
        except UnicodeDecodeError:
            continue
        for sep in (",", ";", "\t"):
            try:
                df = pd.read_csv(io.StringIO(text), sep=sep, low_memory=False)
                if len(df.columns) > 1:
                    df.columns = [str(c).strip() for c in df.columns]
                    return df
            except Exception:
                continue
    return None

def _extract_7z_first_csv(raw_bytes):
    with tempfile.TemporaryDirectory() as td:
        try:
            import py7zr
            with py7zr.SevenZipFile(io.BytesIO(raw_bytes), mode="r") as z7:
                z7.extractall(path=td)
            for ext in ("*.csv", "*.tsv", "*.txt"):
                found = next(Path(td).rglob(ext), None)
                if found:
                    return found.read_bytes()
        except Exception as e:
            print(f"  UNCTAD py7zr extract note ({type(e).__name__}: {e}); trying CLI fallback...")

        arc = Path(td) / "arc.7z"
        arc.write_bytes(raw_bytes)
        for cmd in ("7z", "7zz", "7za"):
            exe = shutil.which(cmd)
            if exe:
                subprocess.run([exe, "x", "-y", f"-o{td}", str(arc)], check=True, stdout=subprocess.DEVNULL)
                for ext in ("*.csv", "*.tsv", "*.txt"):
                    csv_p = next(Path(td).rglob(ext), None)
                    if csv_p:
                        return csv_p.read_bytes()
        bsdtar = shutil.which("bsdtar")
        if bsdtar:
            res = subprocess.run([bsdtar, "-xf", str(arc), "-C", td], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if res.returncode == 0:
                for ext in ("*.csv", "*.tsv", "*.txt"):
                    csv_p = next(Path(td).rglob(ext), None)
                    if csv_p:
                        return csv_p.read_bytes()
    raise RuntimeError("UNCTAD endpoint serves .7z; install 'py7zr' or 7z CLI")

def _unctad_download():
    hdrs = {
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": "https://unctadstat.unctad.org/",
    }
    last_status, last_url = "CONN_ERR", UNCTAD_LSCI_URLS[0]
    for url in UNCTAD_LSCI_URLS:
        last_url = url
        r = http_get(url, headers=hdrs, timeout=90, tries=2)
        if r is not None and r.status_code == 200 and r.content:
            head = r.content[:200].lstrip().lower()
            if not head.startswith((b"<!doctype", b"<html", b"{")):
                return r.content, r.status_code, url
            last_status = "200_HTML_OR_JSON"
        else:
            last_status = r.status_code if r is not None else "CONN_ERR"

        curl = shutil.which("curl")
        if curl:
            res = subprocess.run(
                [curl, "-fsSL", "--max-time", "90", "-H", "Referer: https://unctadstat.unctad.org/", url],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            if res.returncode == 0 and res.stdout:
                head = res.stdout[:200].lstrip().lower()
                if not head.startswith((b"<!doctype", b"<html", b"{")):
                    return res.stdout, 200, url
        print(f"  UNCTAD GET {url} -> {last_status}")
    return None, last_status, last_url

def fetch_unctad():
    print("Fetching UNCTAD Liner Shipping Connectivity Index...")
    raw_bytes, status, hit_url = _unctad_download()
    if not raw_bytes:
        record_probe("UNCTAD.LSCI", hit_url, status, "PROBED_FAILED", f"Download failed ({status})")
        return pd.DataFrame(columns=STD_COLS)

    df_u = None
    if raw_bytes[:6] == b"7z\xbc\xaf\x27\x1c":
        csv_bytes = _extract_7z_first_csv(raw_bytes)
        if csv_bytes:
            df_u = _read_csv_bytes(csv_bytes)
    elif raw_bytes[:2] == b"PK":
        with zipfile.ZipFile(io.BytesIO(raw_bytes)) as z:
            csv_fn = next((n for n in z.namelist() if n.lower().endswith((".csv", ".tsv", ".txt"))), None)
            if csv_fn:
                df_u = _read_csv_bytes(z.open(csv_fn).read())
    elif raw_bytes[:2] == b"\x1f\x8b":
        df_u = _read_csv_bytes(gzip.decompress(raw_bytes))
    else:
        df_u = _read_csv_bytes(raw_bytes)

    if df_u is None or df_u.empty:
        record_probe("UNCTAD.LSCI", hit_url, status, "PROBED_FAILED", "Unrecognized/empty archive")
        return pd.DataFrame(columns=STD_COLS)

    cols_l = {c.lower(): c for c in df_u.columns}
    eco_cands = [cols_l[k] for k in ("economy_label", "economy label", "economy_name", "country_label", "country", "entity", "economy", "economy_code") if k in cols_l]
    eco_cands += [c for c in df_u.columns if ("econ" in c.lower() or "countr" in c.lower()) and c not in eco_cands]
    eco_col = eco_cands[0] if eco_cands else None

    yr_cands = [cols_l[k] for k in ("year", "quarter_label", "quarter", "period", "time_period", "date") if k in cols_l]
    yr_cands += [c for c in df_u.columns if any(k in c.lower() for k in ("year", "quarter", "period", "time", "date")) and c not in yr_cands]
    yr_col = None
    for c in yr_cands:
        yrs = pd.to_numeric(df_u[c].astype(str).str.extract(r"(\d{4})")[0], errors="coerce")
        if yrs.between(YEAR_FLOOR, TARGET_END_YEAR + 1).any():
            yr_col = c
            break

    for subcol in df_u.columns:
        sl = subcol.lower()
        if subcol not in (eco_col, yr_col) and any(k in sl for k in ("series", "indicator", "measure", "variable")) and "footnote" not in sl:
            uniq = df_u[subcol].dropna().unique()
            if len(uniq) > 1:
                tot = [u for u in uniq if ("index" in str(u).lower() or "lsci" in str(u).lower() or "total" in str(u).lower())
                       and not any(bad in str(u).lower() for bad in ("growth", "change", "rank"))]
                if tot:
                    df_u = df_u[df_u[subcol] == tot[0]].copy()

    val_col = next((cols_l[k] for k in ("index_value", "lsci", "value", "obs_value", "index") if k in cols_l), None)
    if val_col is None:
        bad_kw = ("footnote", "missing", "rank", "growth", "change", "code", "id")
        val_cands = [c for c in df_u.columns if c not in (eco_col, yr_col)
                     and any(k in c.lower() for k in ("index", "lsci", "value"))
                     and not any(b in c.lower() for b in bad_kw)]
        if not val_cands:
            val_cands = [c for c in df_u.columns if c not in (eco_col, yr_col)
                         and not any(b in c.lower() for b in bad_kw)
                         and pd.to_numeric(df_u[c], errors="coerce").notna().mean() > 0.2]
        val_col = val_cands[0] if val_cands else None

    if not eco_col or not yr_col or not val_col:
        record_probe("UNCTAD.LSCI", hit_url, status, "PROBED_FAILED", f"cols={list(df_u.columns)}")
        return pd.DataFrame(columns=STD_COLS)

    df_u = df_u[[eco_col, yr_col, val_col]].copy()
    df_u["year"] = pd.to_numeric(df_u[yr_col].astype(str).str.extract(r"(\d{4})")[0], errors="coerce")
    df_u["value"] = pd.to_numeric(df_u[val_col], errors="coerce")
    df_u = df_u.dropna(subset=["year", "value"])
    df_u = df_u[df_u["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]

    eco_vals = df_u[eco_col].astype(str).str.strip()
    if not eco_vals.empty and eco_vals.str.fullmatch(r"\d{1,3}").mean() > 0.5:
        df_u["country_code"] = to_iso3(eco_vals.str.lstrip("0").replace("", "0"), src="UNcode")
    else:
        df_u["country_code"] = to_iso3(eco_vals)
    df_u = df_u[df_u["country_code"].isin(UNIVERSE)]

    if df_u.empty:
        record_probe("UNCTAD.LSCI", hit_url, status, "PROBED_FAILED", "0 rows after UNIVERSE filtering")
        return pd.DataFrame(columns=STD_COLS)

    agg = df_u.groupby(["country_code", "year"], as_index=False)["value"].mean()
    agg["indicator_code"] = "UNCTAD.LSCI"
    agg["source"] = "UNCTAD"
    agg["is_projection"] = False
    out = tidy(agg)
    if not out.empty:
        print(f"  UNCTAD.LSCI parsed: {out['country_code'].nunique()} countries, years {int(out['year'].min())}..{int(out['year'].max())}")
    return out

df_unctad = cached("unctad", fetch_unctad, refresh="unctad" in REFRESH, expected_series=1)
```

    Fetching UNCTAD Liner Shipping Connectivity Index...
      UNCTAD py7zr extract note (ModuleNotFoundError: No module named 'py7zr'); trying CLI fallback...


    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    More than one regular expression match for China, Taiwan Province of
    Netherlands Antilles not found in regex
    Serbia and Montenegro not found in regex


      UNCTAD.LSCI parsed: 187 countries, years 2006..2025
      [unctad        ]    3549 rows | 187 countries |   1 series / 1 expected



```python
# 2x. [ingest] Indebtedness & Monetary Breadth Probes (WB QEDS & IMF SDMX 3.0 MFS_IR + MFS_MA)
def fetch_wb_debt():
    print("Probing WB specialized debt DBs (22 QEDS SDDS, 23 QEDS GDDS)...")
    frames = []
    probe_errs = []
    for db_id, label, date_param in [
        (22, "WB-QEDS-SDDS", f"2000Q1:{TARGET_END_YEAR}Q4"),
        (23, "WB-QEDS-GDDS", None),
    ]:
        url = "https://api.worldbank.org/v2/country/all/indicator/DT.DOD.DECT.CD.AR.US"
        recs = []
        page = 1
        err_msg = None
        while True:
            params = {"source": db_id, "format": "json", "per_page": 20000, "page": page}
            if date_param:
                params["date"] = date_param
            r = http_get(url, params=params, timeout=60, tries=3, backoff=2.0)
            if r is None or r.status_code != 200:
                err_msg = f"{label} HTTP {r.status_code if r is not None else 'CONN_ERR'}"
                break
            try:
                js = r.json()
            except Exception as e:
                err_msg = f"{label}: JSON {type(e).__name__}"
                break
            if not isinstance(js, list) or len(js) < 2 or not js[1]:
                msg = js[0].get("message") if isinstance(js, list) and js and isinstance(js[0], dict) else "empty payload"
                if page == 1:
                    err_msg = f"{label}: {msg}"
                break

            meta, page_recs = js[0], js[1]
            missing_names = [
                (rec.get("country") or {}).get("value")
                for rec in page_recs
                if not rec.get("countryiso3code") and (rec.get("country") or {}).get("id") not in UNIVERSE
            ]
            name_map = {}
            if missing_names:
                uniq_names = list(dict.fromkeys(n for n in missing_names if n))
                if uniq_names:
                    name_map = dict(zip(uniq_names, to_iso3(uniq_names).tolist()))

            for rec in page_recs:
                val = rec.get("value")
                dt_s = str(rec.get("date", ""))
                if val is None or len(dt_s) < 4 or not dt_s[:4].isdigit():
                    continue
                yr = int(dt_s[:4])
                if yr > TARGET_END_YEAR:
                    continue
                cty = rec.get("country") or {}
                iso3 = rec.get("countryiso3code") or cty.get("id")
                if iso3 not in UNIVERSE:
                    iso3 = name_map.get(cty.get("value"))
                if iso3 in UNIVERSE:
                    recs.append({"country_code": iso3, "period": dt_s, "year": yr, "value": float(val)})

            total_pages = int(meta.get("pages", 1) or 1)
            if page >= total_pages:
                break
            page += 1
            time.sleep(0.25)

        if recs:
            d = pd.DataFrame(recs).sort_values("period").groupby(["country_code", "year"], as_index=False).last()
            d["indicator_code"] = "WB.QEDS.EXT_DEBT_USD"
            d["source"] = label
            d["is_projection"] = False
            frames.append(tidy(d))
            print(f"  {label}: {d['country_code'].nunique()} countries, max year {int(d['year'].max())}")
        elif err_msg:
            probe_errs.append(err_msg)
        else:
            probe_errs.append(f"{label} 0 UNIVERSE records")
        time.sleep(0.5)

    if not frames:
        detail = "; ".join(probe_errs) or "No QEDS rows returned"
        record_probe("WB.QEDS.EXT_DEBT_USD", "https://api.worldbank.org/v2/sources/22", "EMPTY", "PROBED_FAILED", detail)
        record_probe("DERIVED.QEDS_EXT_DEBT_PCT_GDP", "https://api.worldbank.org/v2/sources/22", "EMPTY", "PROBED_FAILED", detail)
        return pd.DataFrame(columns=STD_COLS)
    out = pd.concat(frames, ignore_index=True).drop_duplicates(["country_code", "indicator_code", "year"], keep="first")
    return tidy(out)

def _imf_sdmx3_key(agency, flow_id, freq="M"):
    s_url = f"https://api.imf.org/external/sdmx/3.0/structure/dataflow/{agency}/{flow_id}/~"
    rs = http_get(s_url, params={"references": "datastructure"}, headers={"Accept": "application/json"}, timeout=30, tries=1)
    if rs is not None and rs.status_code == 200:
        try:
            dsds = rs.json().get("data", {}).get("dataStructures", [])
            if dsds:
                dims = dsds[0].get("dataStructureComponents", {}).get("dimensionList", {}).get("dimensions", [])
                dims = sorted(dims, key=lambda x: x.get("position", 0))
                if dims:
                    return ".".join(freq if str(d.get("id", "")).upper() in ("FREQ", "FREQUENCY") else "*" for d in dims)
        except Exception:
            pass
    return ""

def fetch_imf_fin():
    print("Probing IMF SDMX 3.0 MFS_IR (rates) & MFS_MA (broad money growth)...")
    rows = []

    # 1. IMF.STA/MFS_IR: extract each rate series independently
    dfs_ir = []
    mfs_url = f"{IMF_API}/IMF.STA/MFS_IR/~/"
    for freq in ("M", "A"):
        key = _imf_sdmx3_key("IMF.STA", "MFS_IR", freq=freq)
        url_f = f"{IMF_API}/IMF.STA/MFS_IR/~/{key}" if key else mfs_url
        r_mfs = http_get(url_f, headers={"Accept": "text/csv"}, params={"c[TIME_PERIOD]": "ge:2005"}, timeout=60, tries=2)
        if r_mfs is not None and r_mfs.status_code == 200 and r_mfs.text.strip():
            d_part = pd.read_csv(io.StringIO(r_mfs.text), low_memory=False)
            if not d_part.empty:
                dfs_ir.append(d_part)

    if dfs_ir:
        d = pd.concat(dfs_ir, ignore_index=True)
        geo = next((c for c in ("COUNTRY", "REF_AREA") if c in d.columns), None)
        ind_c = next((c for c in ("INDICATOR", "SERIES_CODE") if c in d.columns), None)
        if geo and ind_c and "TIME_PERIOD" in d.columns and "OBS_VALUE" in d.columns:
            d = d[d[geo].isin(UNIVERSE)].copy()
            d["TIME_PERIOD"] = d["TIME_PERIOD"].astype(str)
            d["year"] = pd.to_numeric(d["TIME_PERIOD"].str[:4], errors="coerce")
            d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
            d = d.dropna(subset=["year", "value"])
            d = d[d["year"] <= TARGET_END_YEAR].sort_values("TIME_PERIOD")
            ind_str = d[ind_c].astype(str)

            ir_specs = [
                (["MFS166_RT_PT_A_PT", "FPOLM", "MPOL"], "IMF.MFS_IR_POLICY_RATE", "last"),
                (["MMRT_RT_PT_A_PT", "FIMM"], "IMF.MFS_IR_MONEY_MARKET_RATE", "mean"),
                (["MFS135_RT_PT_A_PT", "FIDR"], "IMF.MFS_IR_DEPOSIT_RATE", "mean"),
                (["MFS162_RT_PT_A_PT", "FILR"], "IMF.MFS_IR_LENDING_RATE", "mean"),
                (["GSTBILY_RT_PT_A_PT"], "IMF.MFS_IR_TBILL_RATE", "mean"),
                (["S13BOND_RT_PT_A_PT"], "IMF.MFS_IR_BOND_YIELD", "mean"),
            ]
            for pats, target_code, agg_fn in ir_specs:
                sub = pd.DataFrame()
                chosen = None
                for pat in pats:
                    cand = d[ind_str.str.contains(pat, case=False, regex=False)]
                    if not cand.empty:
                        chosen = cand[ind_c].value_counts().index[0]
                        sub = cand[cand[ind_c] == chosen]
                        break
                if not sub.empty:
                    sub_y = sub.groupby([geo, "year"], as_index=False)["value"].agg(agg_fn)
                    for iso3, yr, val in zip(sub_y[geo], sub_y["year"], sub_y["value"]):
                        rows.append({
                            "country_code": iso3, "indicator_code": target_code,
                            "year": int(yr), "value": float(val), "source": "IMF-MFS_IR", "is_projection": False,
                        })
                    print(f"  {target_code} ({chosen}): {sub_y[geo].nunique()} countries, max year {int(sub_y['year'].max())}")
                else:
                    record_probe(target_code, mfs_url, "NO_MATCH", "PROBED_FAILED", "Pattern not matched in MFS_IR")
    else:
        for c in ("IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_MONEY_MARKET_RATE", "IMF.MFS_IR_DEPOSIT_RATE", "IMF.MFS_IR_LENDING_RATE"):
            record_probe(c, mfs_url, "EMPTY", "PROBED_FAILED", "No M/A rows returned from IMF.STA/MFS_IR")

    # 2. IMF.STA/MFS_MA: broad money YoY growth probe (domestic currency XDC)
    ma_url = f"{IMF_API}/IMF.STA/MFS_MA/~/"
    key_ma = _imf_sdmx3_key("IMF.STA", "MFS_MA", freq="A")
    url_ma = f"{IMF_API}/IMF.STA/MFS_MA/~/{key_ma}" if key_ma else ma_url
    r_ma = http_get(url_ma, headers={"Accept": "text/csv"}, params={"c[TIME_PERIOD]": "ge:2005"}, timeout=60, tries=2)
    if r_ma is not None and r_ma.status_code == 200 and r_ma.text.strip():
        d_ma = pd.read_csv(io.StringIO(r_ma.text), low_memory=False)
        geo = next((c for c in ("COUNTRY", "REF_AREA") if c in d_ma.columns), None)
        ind_c = next((c for c in ("INDICATOR", "SERIES_CODE") if c in d_ma.columns), None)
        if geo and ind_c and "TIME_PERIOD" in d_ma.columns and "OBS_VALUE" in d_ma.columns:
            d_ma = d_ma[d_ma[geo].isin(UNIVERSE)].copy()
            if "UNIT" in d_ma.columns and (d_ma["UNIT"].astype(str) == "XDC").any():
                d_ma = d_ma[d_ma["UNIT"].astype(str) == "XDC"]
            d_ma["year"] = pd.to_numeric(d_ma["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
            d_ma["value"] = pd.to_numeric(d_ma["OBS_VALUE"], errors="coerce")
            d_ma = d_ma.dropna(subset=["year", "value"])
            d_ma = d_ma[d_ma["year"] <= TARGET_END_YEAR].sort_values("TIME_PERIOD")
            ind_str = d_ma[ind_c].astype(str)
            bm_cand = d_ma[ind_str.str.contains("BM|M3|FM", case=False, regex=True)]
            if not bm_cand.empty:
                best_ind = bm_cand[ind_c].value_counts().index[0]
                bm = bm_cand[bm_cand[ind_c] == best_ind].groupby([geo, "year"], as_index=False)["value"].last()
                bm = bm.sort_values([geo, "year"])
                bm["prev_val"] = bm.groupby(geo)["value"].shift(1)
                bm["prev_yr"] = bm.groupby(geo)["year"].shift(1)
                bm = bm[(bm["year"] - bm["prev_yr"] == 1) & (bm["prev_val"] > 0)].copy()
                bm["yoy"] = (bm["value"] / bm["prev_val"] - 1.0) * 100.0
                for iso3, yr, val in zip(bm[geo], bm["year"], bm["yoy"]):
                    rows.append({
                        "country_code": iso3, "indicator_code": "IMF.MFS_BROAD_MONEY_YOY",
                        "year": int(yr), "value": float(val), "source": "IMF-MFS_MA", "is_projection": False,
                    })
                print(f"  IMF.MFS_BROAD_MONEY_YOY ({best_ind}): {bm[geo].nunique()} countries, max year {int(bm['year'].max())}")

    return tidy(pd.DataFrame(rows))

df_wb_debt = cached("wb_debt", fetch_wb_debt, refresh="wb_debt" in REFRESH)
df_imf_fin = cached("imf_fin", fetch_imf_fin, refresh="imf_fin" in REFRESH)
```

    Probing WB specialized debt DBs (22 QEDS SDDS, 23 QEDS GDDS)...


    Euro area not found in regex


      WB-QEDS-SDDS: 128 countries, max year 2025
      [wb_debt       ]    2300 rows | 128 countries |   1 series
    Probing IMF SDMX 3.0 MFS_IR (rates) & MFS_MA (broad money growth)...
      IMF.MFS_IR_POLICY_RATE (MFS166_RT_PT_A_PT): 82 countries, max year 2025
      IMF.MFS_IR_MONEY_MARKET_RATE (MMRT_RT_PT_A_PT): 89 countries, max year 2025
      IMF.MFS_IR_DEPOSIT_RATE (MFS135_RT_PT_A_PT): 138 countries, max year 2025
      IMF.MFS_IR_LENDING_RATE (MFS162_RT_PT_A_PT): 133 countries, max year 2025
      IMF.MFS_IR_TBILL_RATE (GSTBILY_RT_PT_A_PT): 85 countries, max year 2025
      IMF.MFS_IR_BOND_YIELD (S13BOND_RT_PT_A_PT): 67 countries, max year 2025
      IMF.MFS_BROAD_MONEY_YOY (BM_MAI): 144 countries, max year 2025
      [imf_fin       ]   21478 rows | 169 countries |   7 series



```python
# 2y. [ingest] OECD Pensions & Hours Worked (Effective Retirement Age & Weekly Hours)
def fetch_oecd_work():
    print("Fetching OECD effective retirement age and annual hours worked...")
    rows = []

    ret_url = f"{OECD_BASE}OECD.ELS.SPD,DSD_PAG@DF_PAG,1.0/all"
    r_ret = http_get(ret_url, params={"startPeriod": "2000", "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=45, tries=2)
    if r_ret is not None and r_ret.status_code == 200 and r_ret.text.strip():
        d_ret = pd.read_csv(io.StringIO(r_ret.text), low_memory=False)
        meas_c = next((c for c in ("MEASURE", "INDICATOR") if c in d_ret.columns), None)
        if meas_c and {"REF_AREA", "TIME_PERIOD", "OBS_VALUE"} <= set(d_ret.columns):
            sub = d_ret[d_ret[meas_c].astype(str).str.contains("ELMEA", case=False, na=False)].copy()
            if "SEX" in sub.columns and (sub["SEX"] == "_T").any():
                sub = sub[sub["SEX"] == "_T"]
            elif "SEX" in sub.columns and (sub["SEX"] == "M").any():
                sub = sub[sub["SEX"] == "M"]
            sub = sub[sub["REF_AREA"].isin(UNIVERSE)].copy()
            sub["year"] = pd.to_numeric(sub["TIME_PERIOD"], errors="coerce")
            sub["value"] = pd.to_numeric(sub["OBS_VALUE"], errors="coerce")
            sub = sub.dropna(subset=["year", "value"])
            sub = sub[sub["year"] <= TARGET_END_YEAR].groupby(["REF_AREA", "year"], as_index=False)["value"].mean()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.EFFECTIVE_RETIREMENT_AGE",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
    else:
        st = r_ret.status_code if r_ret is not None else "CONN_ERR"
        record_probe("OECD.EFFECTIVE_RETIREMENT_AGE", ret_url, st, "PROBED_FAILED", f"HTTP {st}")

    hrs_url = f"{OECD_BASE}OECD.ELS.SAE,DSD_HW@DF_AVG_ANN_HRS_WKD,1.0/all"
    r_hrs = http_get(hrs_url, params={"startPeriod": "2000", "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=45, tries=2)
    if r_hrs is not None and r_hrs.status_code == 200 and r_hrs.text.strip():
        d_hrs = pd.read_csv(io.StringIO(r_hrs.text), low_memory=False)
        if {"REF_AREA", "TIME_PERIOD", "OBS_VALUE"} <= set(d_hrs.columns):
            sub = d_hrs[d_hrs["REF_AREA"].isin(UNIVERSE)].copy()
            for dim_c, pref_val in [("EMP_STAT", "EMP"), ("WORK_TIME", "_T"), ("SEX", "_T"), ("AGE", "_T")]:
                if dim_c in sub.columns and (sub[dim_c] == pref_val).any():
                    sub = sub[sub[dim_c] == pref_val]
            sub["year"] = pd.to_numeric(sub["TIME_PERIOD"], errors="coerce")
            sub["value"] = pd.to_numeric(sub["OBS_VALUE"], errors="coerce") / 52.0
            sub = sub.dropna(subset=["year", "value"])
            sub = sub[sub["year"] <= TARGET_END_YEAR].groupby(["REF_AREA", "year"], as_index=False)["value"].median()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.HOURS_WEEKLY",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
    else:
        print(f"  OECD annual hours HTTP {r_hrs.status_code if r_hrs is not None else 'CONN_ERR'}")

    return tidy(pd.DataFrame(rows))

df_oecd_work = cached("oecd_work", fetch_oecd_work, refresh="oecd_work" in REFRESH, expected_series=2)
```

    Fetching OECD effective retirement age and annual hours worked...
      [oecd_work     ]    2407 rows |  52 countries |   2 series / 2 expected



```python
# 2z. [ingest] OWID PISA Academic Performance
def fetch_owid_pisa():
    print("Fetching PISA (Math, Reading, Science) via OWID academic-performance...")
    rows = []
    for subj, pcode in [("mathematics", "PISA.MAT"), ("reading", "PISA.REA"), ("science", "PISA.SCI")]:
        pisa_url = f"https://ourworldindata.org/grapher/academic-performance.csv?v=1&csvType=filtered&useColumnShortNames=false&subject={subj}&sex=both"
        rp = http_get(pisa_url, timeout=45, tries=2)
        if rp is None or rp.status_code != 200 or not rp.text.strip():
            print(f"  OWID {pcode} HTTP {rp.status_code if rp is not None else 'CONN_ERR'}")
            continue
        dp = pd.read_csv(io.StringIO(rp.text))
        cols_l = {c.lower(): c for c in dp.columns}
        code_c, yr_c, ent_c = cols_l.get("code"), cols_l.get("year"), cols_l.get("entity")
        if code_c is None and ent_c is not None:
            dp["Code"] = to_iso3(dp[ent_c])
            code_c = "Code"
        if code_c is None or yr_c is None:
            continue
        if "subject" in cols_l:
            dp = dp[dp[cols_l["subject"]].astype(str).str.lower() == subj]
        if "sex" in cols_l:
            dp = dp[dp[cols_l["sex"]].astype(str).str.lower().isin(("both", "all", "total"))]
        dp = dp[dp[code_c].isin(UNIVERSE)].copy()
        ignore = {c for c in (ent_c, code_c, yr_c, cols_l.get("subject"), cols_l.get("sex")) if c}
        vcols = [c for c in dp.columns if c not in ignore and "annotation" not in c.lower()]
        if not vcols:
            continue
        vc = vcols[0]
        dp[vc] = pd.to_numeric(dp[vc], errors="coerce")
        dp[yr_c] = pd.to_numeric(dp[yr_c], errors="coerce")
        dp = dp.dropna(subset=[yr_c, vc])
        dp = dp[dp[yr_c] <= TARGET_END_YEAR]
        for iso3, yr, val in zip(dp[code_c], dp[yr_c], dp[vc]):
            rows.append({"country_code": iso3, "indicator_code": pcode,
                         "year": int(yr), "value": float(val), "source": "OWID-PISA", "is_projection": False})
    return tidy(pd.DataFrame(rows))

df_owid_pisa = cached("owid_pisa", fetch_owid_pisa, refresh="owid_pisa" in REFRESH, expected_series=3)
```

    Fetching PISA (Math, Reading, Science) via OWID academic-performance...
      [owid_pisa     ]     261 rows |  87 countries |   3 series / 3 expected



```python
# 2aa. [ingest] UNESCO UIS Completion Rate (CR.3)
def fetch_uis():
    print("Fetching UNESCO UIS CR.3 (upper secondary completion rate)...")
    uis_url = "https://api.uis.unesco.org/api/public/data/indicators"
    r_uis = http_get(uis_url, params={"indicator": "CR.3", "startYear": 2015, "endYear": TARGET_END_YEAR}, timeout=30, tries=2)
    if r_uis is None or r_uis.status_code != 200:
        print(f"  UNESCO UIS HTTP {r_uis.status_code if r_uis is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    recs = r_uis.json().get("records", [])
    rows = [
        {"country_code": rec["geoUnit"], "indicator_code": "UIS.CR3",
         "year": int(rec["year"]), "value": float(rec["value"]), "source": "UNESCO-UIS", "is_projection": False}
        for rec in recs
        if rec.get("geoUnit") in UNIVERSE and rec.get("year") is not None and rec.get("value") is not None
        and int(rec["year"]) <= TARGET_END_YEAR
    ]
    return tidy(pd.DataFrame(rows))

df_uis = cached("uis", fetch_uis, refresh="uis" in REFRESH, expected_series=1)
```

    Fetching UNESCO UIS CR.3 (upper secondary completion rate)...
      [uis           ]    1912 rows | 184 countries |   1 series / 1 expected



```python
# 2ab. [ingest] EM-DAT Natural Disasters via OWID (acts_of_nature active replacement)
EMDAT_DEATHS_URL = "https://ourworldindata.org/grapher/natural-disasters-deaths.csv?v=1&csvType=full&useColumnShortNames=false"

def fetch_emdat():
    print("Fetching EM-DAT natural disaster deaths via OWID...")
    r = http_get(EMDAT_DEATHS_URL, timeout=60, tries=3)
    if r is None or r.status_code != 200 or not r.text.strip():
        st = r.status_code if r is not None else "CONN_ERR"
        record_probe("OWID.EMDAT_DISASTER_DEATHS", EMDAT_DEATHS_URL, st, "PROBED_FAILED", f"HTTP {st}")
        return pd.DataFrame(columns=STD_COLS)

    df_e = pd.read_csv(io.StringIO(r.text), low_memory=False)
    if "Code" not in df_e.columns or "Year" not in df_e.columns:
        record_probe("OWID.EMDAT_DISASTER_DEATHS", EMDAT_DEATHS_URL, "SCHEMA", "PROBED_FAILED", f"cols={list(df_e.columns)}")
        return pd.DataFrame(columns=STD_COLS)

    df_e = df_e[df_e["Code"].isin(UNIVERSE)].copy()
    df_e["Year"] = pd.to_numeric(df_e["Year"], errors="coerce")
    df_e = df_e.dropna(subset=["Year"])
    df_e["Year"] = df_e["Year"].astype(int)
    df_e = df_e[(df_e["Year"] >= YEAR_FLOOR) & (df_e["Year"] <= TARGET_END_YEAR)]

    meta_cols = {"Entity", "Code", "Year", "Day", "Week", "Date"}
    val_cols = [
        c for c in df_e.columns
        if c not in meta_cols and not any(k in c.lower() for k in ("annotation", "projected", "per 100", "rate", "share"))
    ]
    if not val_cols:
        record_probe("OWID.EMDAT_DISASTER_DEATHS", EMDAT_DEATHS_URL, "NO_COL", "PROBED_FAILED", f"cols={list(df_e.columns)}")
        return pd.DataFrame(columns=STD_COLS)

    tot_col = next((c for c in val_cols if any(k in c.lower() for k in ("all disaster", "all_disaster", "total"))), None)
    if tot_col is not None:
        df_e["_val"] = pd.to_numeric(df_e[tot_col], errors="coerce")
    else:
        num_df = df_e[val_cols].apply(pd.to_numeric, errors="coerce")
        df_e["_val"] = num_df.sum(axis=1, min_count=1)

    df_e = df_e.dropna(subset=["_val"]).groupby(["Code", "Year"], as_index=False)["_val"].sum()
    if df_e.empty:
        return pd.DataFrame(columns=STD_COLS)

    # Zero-handling check: if non-zero rows are sparse across active EM-DAT reporting years,
    # zero-fill 0.0 for participating UNIVERSE countries so peaceful years are not NaN/imputed upward.
    participating = sorted(df_e["Code"].unique())
    min_yr, max_yr = int(df_e["Year"].min()), int(df_e["Year"].max())
    full_grid = pd.MultiIndex.from_product([participating, range(min_yr, max_yr + 1)], names=["Code", "Year"])
    density = len(df_e) / max(1, len(full_grid))
    zero_share = float((df_e["_val"] == 0).mean())
    if density < 0.90:
        df_e = df_e.set_index(["Code", "Year"]).reindex(full_grid).fillna({"_val": 0.0}).reset_index()
        print(f"  EM-DAT zero-filled sparse panel (raw density={density:.2f}, raw zero_share={zero_share:.2f}) -> {len(df_e):,} rows ({len(participating)} countries, {min_yr}..{max_yr}).")
    else:
        print(f"  EM-DAT dense panel (density={density:.2f}, zero_share={zero_share:.2f}) -> {len(df_e):,} rows ({len(participating)} countries, {min_yr}..{max_yr}).")

    out = pd.DataFrame({
        "country_code": df_e["Code"],
        "indicator_code": "OWID.EMDAT_DISASTER_DEATHS",
        "year": df_e["Year"],
        "value": df_e["_val"],
        "source": "OWID-EMDAT",
        "is_projection": False,
    })
    return tidy(out)

df_emdat = cached("emdat", fetch_emdat, refresh="emdat" in REFRESH, expected_series=1)
```

    Fetching EM-DAT natural disaster deaths via OWID...
      EM-DAT zero-filled sparse panel (raw density=0.36, raw zero_share=0.26) -> 16,492 rows (217 countries, 1950..2025).
      [emdat         ]   16492 rows | 217 countries |   1 series / 1 expected



```python
# 2ac. [ingest] World Bank B-READY (bureaucracy & rule_of_law active replacement for Doing Business)
BREADY_DEFAULT_CODES = [
    "IC.BRE.P1.RF", "IC.BRE.P2.PS", "IC.BRE.P3.OE",
    "IC.BRE.BE.OS", "IC.BRE.BE.P1", "IC.BRE.BE.P2", "IC.BRE.BE.P3",
    "IC.BRE.DR.OS", "IC.BRE.DR.P1", "IC.BRE.DR.P2", "IC.BRE.DR.P3",
]

def _discover_bready_source_and_codes():
    src_ids = [2]
    r_src = http_get("https://api.worldbank.org/v2/sources", params={"format": "json", "per_page": 200}, timeout=30, tries=2)
    if r_src is not None and r_src.status_code == 200:
        try:
            payload = r_src.json()
            if isinstance(payload, list) and len(payload) > 1 and isinstance(payload[1], list):
                for s in payload[1]:
                    nm = str(s.get("name", "")).lower()
                    if "business ready" in nm or "b-ready" in nm:
                        sid = int(s["id"])
                        if sid not in src_ids:
                            src_ids.insert(0, sid)
        except Exception:
            pass

    discovered = []
    for sid in src_ids:
        r_ind = http_get(
            f"https://api.worldbank.org/v2/indicator",
            params={"source": sid, "format": "json", "per_page": 1000},
            timeout=45, tries=2,
        )
        if r_ind is None or r_ind.status_code != 200:
            continue
        try:
            payload = r_ind.json()
            if isinstance(payload, list) and len(payload) > 1 and isinstance(payload[1], list):
                for rec in payload[1]:
                    cid = str(rec.get("id", ""))
                    cname = str(rec.get("name", "")).lower()
                    if cid.startswith("IC.BRE.") and any(
                        k in cname for k in ("overall", "regulatory framework", "public services", "operational efficiency", "business entry", "dispute resolution")
                    ):
                        discovered.append((sid, cid))
        except Exception:
            continue
        if discovered:
            break

    if not discovered:
        discovered = [(src_ids[0], c) for c in BREADY_DEFAULT_CODES]
    return discovered

def fetch_wb_bready():
    print("Probing World Bank B-READY (v2 API + Data360 fallback)...")
    targets = _discover_bready_source_and_codes()
    frames = []
    seen_codes = set()

    for sid, code in targets[:15]:
        if code in seen_codes:
            continue
        df_part, _ = _wb_v2_rest_fetch(code, source_id=sid, source_label="WB-BREADY", date_range=f"2023:{TARGET_END_YEAR}")
        if df_part.empty and sid != 2:
            df_part, _ = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-BREADY", date_range=f"2023:{TARGET_END_YEAR}")
        if not df_part.empty:
            frames.append(df_part)
            seen_codes.add(code)
        time.sleep(0.3)

    # Data360 API fallback if v2 endpoints have not yet mirrored B-READY pillars
    if not frames:
        d360_url = "https://data360api.worldbank.org/data360/data"
        for code in BREADY_DEFAULT_CODES:
            ind_360 = "WB_BREADY_" + code.replace(".", "_")
            r3 = http_get(d360_url, params={"DATABASE_ID": "WB_BREADY", "INDICATOR": ind_360}, timeout=45, tries=2)
            if r3 is None or r3.status_code != 200:
                continue
            try:
                recs = r3.json().get("value", [])
                rows = []
                for rec in recs:
                    iso3 = str(rec.get("REF_AREA", "")).strip()
                    yr = pd.to_numeric(rec.get("TIME_PERIOD"), errors="coerce")
                    val = pd.to_numeric(rec.get("OBS_VALUE"), errors="coerce")
                    if iso3 in UNIVERSE and pd.notna(yr) and pd.notna(val) and int(yr) <= TARGET_END_YEAR:
                        rows.append({
                            "country_code": iso3, "indicator_code": code,
                            "year": int(yr), "value": float(val), "source": "WB-BREADY", "is_projection": False,
                        })
                if rows:
                    frames.append(tidy(pd.DataFrame(rows)))
            except Exception:
                continue

    if not frames:
        record_probe("WB.BREADY", "https://api.worldbank.org/v2/sources", "EMPTY", "PROBED_FAILED", "No B-READY series returned")
        return pd.DataFrame(columns=STD_COLS)

    out = tidy(pd.concat(frames, ignore_index=True))
    print(f"  WB B-READY ingested: {out['indicator_code'].nunique()} series, {out['country_code'].nunique()} countries.")
    return out

df_wb_bready = cached("wb_bready", fetch_wb_bready, refresh="wb_bready" in REFRESH)
```

    Probing World Bank B-READY (v2 API + Data360 fallback)...
      WB B-READY ingested: 15 series, 100 countries.
      [wb_bready     ]    1500 rows | 100 countries |  15 series



```python
# 2ad. [ingest] WIPO Global Innovation Index (Index Structure -> NUM Lookup -> Data)
def _parse_wipo_gii_excel(raw_bytes, edition_year):
    xl = pd.ExcelFile(io.BytesIO(raw_bytes))
    if not {"Index Structure", "Data"} <= set(xl.sheet_names):
        return [], f"missing Index Structure/Data sheets ({xl.sheet_names})"

    idx_df = xl.parse("Index Structure")
    idx_df.columns = [str(c).strip().upper() for c in idx_df.columns]
    if not {"NUM", "NAME"} <= set(idx_df.columns):
        return [], f"Index Structure unexpected cols={list(idx_df.columns)}"

    idx_df["NUM_STR"] = idx_df["NUM"].astype(str).str.strip()
    idx_df["NAME_STR"] = idx_df["NAME"].astype(str).str.strip()

    # Resolve overall GII score NUM (and optional major websites / VC sub-indicators)
    target_nums = {}
    gii_mask = idx_df["NAME_STR"].str.fullmatch(r"(?i)global innovation index(?:\s*score)?")
    if not gii_mask.any() and "LEVEL" in idx_df.columns:
        gii_mask = pd.to_numeric(idx_df["LEVEL"], errors="coerce").eq(0)
    if not gii_mask.any():
        gii_mask = idx_df["NAME_STR"].str.contains(r"(?i)^global innovation index", na=False)
    if gii_mask.any():
        target_nums[idx_df.loc[gii_mask, "NUM_STR"].iloc[0]] = "WIPO.GII_SCORE"

    web_mask = idx_df["NAME_STR"].str.contains(r"(?i)github|top-level domains|websites", na=False)
    if web_mask.any():
        target_nums[idx_df.loc[web_mask, "NUM_STR"].iloc[0]] = "WIPO.NEW_MAJOR_WEBSITES"

    if not target_nums:
        return [], "no GII NUM matched in Index Structure"

    data_df = xl.parse("Data")
    data_df.columns = [str(c).strip().upper() for c in data_df.columns]
    num_col = next((c for c in data_df.columns if c in ("NUM", "IND_CODE", "CODE", "INDICATOR")), None)
    val_col = next((c for c in data_df.columns if c in ("SCORE", "VALUE", "OBS_VALUE", "DATA")), None)
    iso_col = next((c for c in data_df.columns if c in ("ISO3", "ECONOMY_ISO3", "COUNTRY_CODE")), None)
    eco_col = next((c for c in data_df.columns if "ECONOMY" in c or "COUNTRY" in c), None)
    yr_col = next((c for c in data_df.columns if "YEAR" in c), None)

    if num_col is None or val_col is None:
        return [], f"Data sheet missing NUM/SCORE cols={list(data_df.columns)}"

    if iso_col is None and "Economies" in xl.sheet_names and eco_col is not None:
        econ_df = xl.parse("Economies")
        econ_df.columns = [str(c).strip().upper() for c in econ_df.columns]
        if {"ISO3", "ECONOMY_NAME"} <= set(econ_df.columns):
            eco_map = econ_df.dropna(subset=["ISO3", "ECONOMY_NAME"]).set_index("ECONOMY_NAME")["ISO3"].to_dict()
            data_df["ISO3"] = data_df[eco_col].map(eco_map)
            iso_col = "ISO3"

    if iso_col is None and eco_col is not None:
        data_df["ISO3"] = to_iso3(data_df[eco_col])
        iso_col = "ISO3"
    if iso_col is None:
        return [], f"Data sheet missing ISO3/ECONOMY cols={list(data_df.columns)}"

    data_df["NUM_STR"] = data_df[num_col].astype(str).str.strip()
    sub = data_df[data_df["NUM_STR"].isin(target_nums)].copy()
    sub["country_code"] = sub[iso_col].astype(str).str.strip().str.upper()
    sub = sub[sub["country_code"].isin(UNIVERSE)].copy()
    sub["value"] = pd.to_numeric(sub[val_col], errors="coerce")
    sub["year"] = pd.to_numeric(sub[yr_col], errors="coerce").fillna(edition_year) if yr_col else edition_year
    sub = sub.dropna(subset=["value", "year"])
    sub = sub[sub["year"] <= TARGET_END_YEAR]

    out_rows = []
    for _, r in sub.iterrows():
        out_rows.append({
            "country_code": r["country_code"],
            "indicator_code": target_nums[r["NUM_STR"]],
            "year": int(r["year"]),
            "value": float(r["value"]),
            "source": "WIPO-GII",
            "is_projection": False,
        })
    return out_rows, f"parsed {len(out_rows)} rows across {sorted(set(target_nums.values()))}"

def fetch_wipo_gii():
    print("Fetching WIPO Global Innovation Index (2024/2025 Excel workbooks)...")
    gii_urls = [
        (2025, "https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx"),
        (2024, "https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx"),
    ]
    all_rows, errs = [], []
    for yr, url in gii_urls:
        if yr > TARGET_END_YEAR:
            continue
        r = http_get(url, timeout=45, tries=2)
        if r is None or r.status_code != 200 or not r.content:
            errs.append(f"{url} -> HTTP {r.status_code if r is not None else 'CONN_ERR'}")
            continue
        try:
            gii_rows, info = _parse_wipo_gii_excel(r.content, yr)
            if gii_rows:
                all_rows.extend(gii_rows)
                print(f"  WIPO GII {yr}: {info}")
            else:
                errs.append(f"{url} -> {info}")
        except Exception as e:
            errs.append(f"{url} -> parse {type(e).__name__}: {str(e)[:80]}")

    if not all_rows:
        msg = "; ".join(errs) or "No WIPO GII rows parsed"
        record_probe("WIPO.GII_SCORE", gii_urls[0][1], "FAILED", "PROBED_FAILED", msg)
        return pd.DataFrame(columns=STD_COLS)

    out = tidy(pd.DataFrame(all_rows)).drop_duplicates(["country_code", "indicator_code", "year"], keep="first")
    return out

df_wipo_gii = cached("wipo_gii", fetch_wipo_gii, refresh="wipo_gii" in REFRESH)
```

    Fetching WIPO Global Innovation Index (2024/2025 Excel workbooks)...
      WIPO GII 2025: parsed 278 rows across ['WIPO.GII_SCORE', 'WIPO.NEW_MAJOR_WEBSITES']
      WIPO GII 2024: parsed 266 rows across ['WIPO.GII_SCORE', 'WIPO.NEW_MAJOR_WEBSITES']
      [wipo_gii      ]     544 rows | 139 countries |   2 series



```python
# 3a. [prep] Prep Constants, Output Paths & ETF Observation Weights (silver.observations)
import duckdb
from sklearn.impute import KNNImputer

STALE_BEFORE = TARGET_END_YEAR - 3
MIN_CROSS_SECTION = 30
OUT_DIR = Path("data/dalitest/out")
OUT_DIR.mkdir(parents=True, exist_ok=True)

DALIO_24 = [
    "USA", "CHN", "DEU", "JPN", "KOR", "IND", "GBR", "FRA", "RUS", "SGP",
    "AUS", "TUR", "CAN", "CHE", "BRA", "NLD", "IDN", "ITA", "ESP", "SAU",
    "MEX", "ZAF", "ARG",
]
DALIO_35 = DALIO_24 + [
    "ARE", "POL", "COL", "THA", "CHL", "SWE", "HUN", "CZE", "PRT", "BEL",
    "NOR", "GRC",
]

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

    nan not found in ISO3


    Loaded 109 target countries from silver.observations (283,037 valid records).



```python
# 3b. [prep] Derived Series (Pre-Projection-Filter) & Raw-to-Full Master Assembly
def build_derived(df_base):
    print("Building derived series (before filtering is_projection == True)...")
    rows = []

    def wide(code):
        sub = df_base[df_base["indicator_code"] == code]
        if sub.empty:
            return pd.DataFrame()
        return sub.pivot_table(index="year", columns="country_code", values="value", aggfunc="first").sort_index()

    def _emit(mat, code, proj_flag=None):
        if mat is None or mat.empty:
            return
        for y in mat.index:
            yi = int(y)
            is_p = (yi >= PROJ_FROM) if proj_flag is None else bool(proj_flag)
            for c, val in mat.loc[y].dropna().items():
                rows.append({
                    "country_code": c, "indicator_code": code,
                    "year": yi, "value": float(val), "source": "DERIVED", "is_projection": is_p,
                })

    # 1. Working age population growth YoY & forward 10y
    wa = wide("SP.POP.1564.TO")
    wa_proj = wide("PROJ.SP.POP.1564.TO")
    if not wa.empty:
        wa_combined = wa.combine_first(wa_proj) if not wa_proj.empty else wa
        yoy = (wa_combined.pct_change() * 100.0).dropna(how="all")
        _emit(yoy, "DERIVED.WORKING_AGE_GROWTH_YOY")
        for y in wa_combined.index:
            if y + 10 in wa_combined.index:
                t0, t10 = wa_combined.loc[y], wa_combined.loc[y + 10]
                fwd = (((t10 / t0.where(t0 > 0)).replace(0, np.nan) ** (1.0 / 10.0)) - 1.0) * 100.0
                for c, val in fwd.dropna().items():
                    rows.append({
                        "country_code": c, "indicator_code": "DERIVED.WORKING_AGE_GROWTH_FWD10",
                        "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= PROJ_FROM,
                    })

    # 2. Dependency ratio change forward 10y: DPND(t+10) - DPND(t)
    dpnd = wide("SP.POP.DPND")
    dpnd_proj = wide("PROJ.SP.POP.DPND")
    if not dpnd.empty:
        dpnd_comb = dpnd.combine_first(dpnd_proj) if not dpnd_proj.empty else dpnd
        for y in dpnd_comb.index:
            if y + 10 in dpnd_comb.index:
                chg = dpnd_comb.loc[y + 10] - dpnd_comb.loc[y]
                for c, val in chg.dropna().items():
                    rows.append({
                        "country_code": c, "indicator_code": "DERIVED.DEPENDENCY_RATIO_CHG_FWD10",
                        "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= PROJ_FROM,
                    })

    # 3. Trailing 10y volatilities: GDP growth and inflation (>= 8 obs)
    for code, derived_name in [("NY.GDP.MKTP.KD.ZG", "DERIVED.GDP_GROWTH_VOL10"), ("FP.CPI.TOTL.ZG", "DERIVED.INFLATION_VOL10")]:
        mat = wide(code)
        if not mat.empty:
            mat = mat.reindex(range(int(mat.index.min()), int(mat.index.max()) + 1))
            _emit(mat.rolling(10, min_periods=8).std(), derived_name, proj_flag=False)

    # 4. Capital productivity: mean GDP growth / mean investment % over t-9..t
    gdp_g = wide("NY.GDP.MKTP.KD.ZG")
    inv_pct = wide("NE.GDI.FTOT.ZS")
    if not gdp_g.empty and not inv_pct.empty:
        full_idx = range(min(int(gdp_g.index.min()), int(inv_pct.index.min())), max(int(gdp_g.index.max()), int(inv_pct.index.max())) + 1)
        m_g = gdp_g.reindex(full_idx).rolling(10, min_periods=8).mean()
        m_inv = inv_pct.reindex(full_idx).rolling(10, min_periods=8).mean()
        cp = m_g / m_inv.where(m_inv > 0)
        _emit(cp, "DERIVED.CAPITAL_PRODUCTIVITY", proj_flag=False)

    # 5. Debt growth minus income growth: Debt/GDP(t) - Debt/GDP(t-5)
    bis_n = wide("BIS.TC.N.PCT_GDP")
    wb_priv = wide("FS.AST.PRVT.GD.ZS")
    imf_gov = wide("IMF.GGXWDG_NGDP")
    debt_alt = wb_priv + imf_gov if not wb_priv.empty and not imf_gov.empty else pd.DataFrame()
    debt_mat = bis_n.combine_first(debt_alt) if not bis_n.empty else debt_alt
    if not debt_mat.empty:
        debt_mat = debt_mat.reindex(range(int(debt_mat.index.min()), int(debt_mat.index.max()) + 1))
        _emit(debt_mat - debt_mat.shift(5), "DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", proj_flag=False)

    # 6. Displaced % of population
    disp = wide("UNHCR.DISPLACED_TOTAL")
    pop = wide("SP.POP.TOTL")
    pop_pos = pop.where(pop > 0) if not pop.empty else pd.DataFrame()
    if not disp.empty and not pop_pos.empty:
        _emit(disp / pop_pos * 100.0, "UNHCR.DISPLACED_PCT_POP", proj_flag=False)

    # 7. PWT Weekly Hours
    pwt_avh = wide("PWT.AVH")
    if not pwt_avh.empty:
        _emit(pwt_avh / 52.0, "DERIVED.PWT_HOURS_WEEKLY", proj_flag=False)

    # 8. PISA Mean (prefer OWID PISA.* combined with EdStats LO.PISA.*)
    pisa_stack = []
    for o_code, e_code in [("PISA.MAT", "LO.PISA.MAT"), ("PISA.REA", "LO.PISA.REA"), ("PISA.SCI", "LO.PISA.SCI")]:
        om, em = wide(o_code), wide(e_code)
        comb = om.combine_first(em) if not om.empty else em
        if not comb.empty:
            pisa_stack.append(comb)
    if pisa_stack:
        _emit(pd.concat(pisa_stack).groupby(level=0).mean(), "DERIVED.PISA_MEAN", proj_flag=False)

    # 9. Absolute R&D Spend USD and Researchers (for kind="size")
    rd_gdp = wide("GB.XPD.RSDV.GD.ZS")
    gdp_cd = wide("NY.GDP.MKTP.CD")
    imf_ngdpd = wide("IMF.NGDPD")
    if not rd_gdp.empty and not gdp_cd.empty:
        _emit(rd_gdp / 100.0 * gdp_cd, "DERIVED.ABS.RD_SPEND_USD", proj_flag=False)

    res_p6 = wide("SP.POP.SCIE.RD.P6")
    if not res_p6.empty and not pop_pos.empty:
        _emit(res_p6 * pop_pos / 1e6, "DERIVED.ABS.RESEARCHERS", proj_flag=False)

    # 10. Per-capita normalizers (Rule 1)
    if not pop_pos.empty:
        for base_code in ["MS.MIL.XPND.CD", "IP.PAT.RESD", "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT"]:
            b_mat = wide(base_code)
            if not b_mat.empty:
                _emit(b_mat / pop_pos, f"DERIVED.PER_CAPITA.{base_code}", proj_flag=False)

        for src_code, out_code in [
            ("UCDP.INTERNAL_CONFLICT_DEATHS", "DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS"),
            ("IC.BUS.NREG", "DERIVED.PER_CAPITA.IC_BUS_NREG"),
            ("IP.TMK.RSCT", "DERIVED.PER_CAPITA.IP_TMK_RSCT"),
        ]:
            b_mat = wide(src_code)
            if not b_mat.empty:
                _emit(b_mat / pop_pos, out_code, proj_flag=False)

        pop_wa = wide("SP.POP.1564.TO")
        pop_wa_pos = (pop_wa.combine_first(pop) if not pop_wa.empty else pop).where(lambda x: x > 0)
        for src_code, out_code in [
            ("ILO.STRIKES_DAYS_NOT_WORKED", "DERIVED.PER_CAPITA.ILO_STRIKES_DAYS"),
            ("ILO.STRIKES_COUNT", "DERIVED.PER_CAPITA.ILO_STRIKES_COUNT"),
        ]:
            b_mat = wide(src_code)
            if not b_mat.empty:
                _emit(b_mat / pop_wa_pos, out_code, proj_flag=False)

    # 11. Net exports % of GDP (FUEL, AGRI, FOOD, MMTL)
    merch_tx = wide("TX.VAL.MRCH.CD.WT")
    merch_tm = wide("TM.VAL.MRCH.CD.WT")
    gdp_cd_pos = gdp_cd.where(gdp_cd > 0) if not gdp_cd.empty else pd.DataFrame()
    for category in ["FUEL", "AGRI", "FOOD", "MMTL"]:
        tx_share = wide(f"TX.VAL.{category}.ZS.UN")
        tm_share = wide(f"TM.VAL.{category}.ZS.UN")
        if not tx_share.empty and not tm_share.empty and not merch_tx.empty and not merch_tm.empty and not gdp_cd_pos.empty:
            net_exp = (tx_share / 100.0 * merch_tx) - (tm_share / 100.0 * merch_tm)
            _emit(net_exp / gdp_cd_pos * 100.0, f"DERIVED.NET_EXPORTS_{category}_PCT_GDP", proj_flag=False)

    # 12. Energy self-sufficiency = production / consumption (EIA)
    e_prod, e_cons = wide("EIA.ENERGY.PRODUCTION_QBTU"), wide("EIA.ENERGY.CONSUMPTION_QBTU")
    if not e_prod.empty and not e_cons.empty:
        _emit(e_prod / e_cons.where(e_cons > 0), "EIA.ENERGY.SELF_SUFF", proj_flag=False)

    # 13. QEDS Gross External Debt % of GDP
    qeds = wide("WB.QEDS.EXT_DEBT_USD")
    if not qeds.empty and not gdp_cd_pos.empty:
        _emit(qeds / gdp_cd_pos * 100.0, "DERIVED.QEDS_EXT_DEBT_PCT_GDP", proj_flag=False)

    # 14. GDP-normalized Reserve Currency Shares (ResQ: share / NGDPD in bn USD)
    if not imf_ngdpd.empty and not gdp_cd.empty:
        ratio = (imf_ngdpd / (gdp_cd / 1e9).where(gdp_cd > 0)).stack().dropna()
        if not ratio.empty:
            med_ratio = float(ratio.median())
            print(f"  Unit parity check IMF.NGDPD / (NY.GDP.MKTP.CD / 1e9): median={med_ratio:.4f}")
    gdp_bn = (imf_ngdpd.combine_first(gdp_cd / 1e9) if not imf_ngdpd.empty else (gdp_cd / 1e9)).where(lambda x: x > 0)
    if not gdp_bn.empty:
        for src_code, out_code in [
            ("IMF.COFER_SHARE", "DERIVED.RES_COFER_PCT_GDP"),
            ("BIS.FX_TURNOVER_SHARE", "DERIVED.RES_FX_PCT_GDP"),
            ("BIS.INTL_DEBT_CCY_SHARE", "DERIVED.RES_DEBT_PCT_GDP"),
        ]:
            s_mat = wide(src_code)
            if not s_mat.empty:
                _emit(s_mat / gdp_bn, out_code, proj_flag=False)

    # 15. Royalty Payments / Receipts % of GDP (culture/innovation)
    gdp_usd = (gdp_cd.combine_first(imf_ngdpd * 1e9) if not gdp_cd.empty else (imf_ngdpd * 1e9)).where(lambda x: x > 0)
    if not gdp_usd.empty:
        for src_code, out_code in [
            ("BM.GSR.ROYL.CD", "DERIVED.ROYL_PAY_PCT_GDP"),
            ("BX.GSR.ROYL.CD", "DERIVED.ROYL_REC_PCT_GDP"),
        ]:
            r_mat = wide(src_code)
            if not r_mat.empty:
                _emit(r_mat / gdp_usd * 100.0, out_code, proj_flag=False)

    # 16. Real Policy Rate & IMF MFS Real Rate
    weo_cpi = wide("IMF.PCPIPCH")
    wdi_cpi = wide("FP.CPI.TOTL.ZG")
    cpi_comb = weo_cpi.combine_first(wdi_cpi) if not weo_cpi.empty else wdi_cpi
    cb_pol = wide("BIS.CBPOL.POLICY_RATE_END")
    if not cb_pol.empty and not cpi_comb.empty:
        _emit(cb_pol - cpi_comb, "DERIVED.REAL_POLICY_RATE", proj_flag=False)

    mfs_pol = wide("IMF.MFS_IR_POLICY_RATE")
    mfs_mm = wide("IMF.MFS_IR_MONEY_MARKET_RATE")
    mfs_lend = wide("IMF.MFS_IR_LENDING_RATE")
    mfs_base = mfs_pol.combine_first(mfs_mm) if not mfs_pol.empty else mfs_mm
    if not mfs_lend.empty:
        mfs_base = mfs_base.combine_first(mfs_lend) if not mfs_base.empty else mfs_lend
    if not mfs_base.empty and not cpi_comb.empty:
        _emit(mfs_base - cpi_comb, "DERIVED.MFS_REAL_RATE", proj_flag=False)

    # 17. Smoothed 5-year EM-DAT Disaster Mortality per 100k population
    emdat = wide("OWID.EMDAT_DISASTER_DEATHS")
    if not emdat.empty and not pop_pos.empty:
        emdat_pc = emdat / pop_pos * 100_000.0
        if not emdat_pc.dropna(how="all").empty:
            yr_lo, yr_hi = int(emdat_pc.dropna(how="all").index.min()), int(emdat_pc.dropna(how="all").index.max())
            emdat_pc = emdat_pc.reindex(range(yr_lo, yr_hi + 1))
            _emit(emdat_pc.rolling(5, min_periods=3).mean(), "DERIVED.EMDAT_DISASTER_MORT_5Y_PC", proj_flag=False)

    out = tidy(pd.DataFrame(rows))
    print(f"Derived series built: {len(out):,} rows, {out['indicator_code'].nunique()} series.")
    return out

all_raw_frames = [
    df_wb_wdi, df_wb_other, df_wb_edstats, df_imf_weo, df_imf_cofer,
    df_eia, df_vdem, df_ndgain, df_owid, df_ilostat, df_bis, df_bis_fin, df_wid, df_who, df_oecd_lab,
    df_whr, df_unhcr, df_pip, df_oecd, df_arwu, df_pwt,
    df_hdr, df_unctad, df_wb_debt, df_imf_fin,
    df_oecd_work, df_owid_pisa, df_uis, df_emdat, df_wb_bready, df_wipo_gii,
]

frames_clean = [f for f in all_raw_frames if f is not None and not f.empty]
df_raw_master = pd.concat(frames_clean, ignore_index=True) if frames_clean else pd.DataFrame(columns=STD_COLS)
df_raw_master = df_raw_master.drop_duplicates(["country_code", "indicator_code", "year"], keep="first")

df_derived = build_derived(df_raw_master)

derived_frames = [f for f in [df_raw_master, df_derived] if f is not None and not f.empty]
df_full = pd.concat(derived_frames, ignore_index=True) if derived_frames else pd.DataFrame(columns=STD_COLS)
df_full = df_full.drop_duplicates(["country_code", "indicator_code", "year"], keep="first").reset_index(drop=True)
AVAILABLE_CODES = set(df_full["indicator_code"].unique())

print(f"Master table initial assembly: {len(df_full):,} observations across {df_full['country_code'].nunique()} countries and {df_full['indicator_code'].nunique()} series.")
```

    Building derived series (before filtering is_projection == True)...
      Unit parity check IMF.NGDPD / (NY.GDP.MKTP.CD / 1e9): median=1000014558.4410
    Derived series built: 226,121 rows, 36 series.
    Master table initial assembly: 1,723,163 observations across 250 countries and 271 series.



```python
# 5a. [prep] S-1 Coverage Panel (df_cov) & S-2 Dynamic Outlier / Recency Screen (df_screen)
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
    "DERIVED.RES_COFER_PCT_GDP": EURO_AREA,
    "DERIVED.RES_FX_PCT_GDP": EURO_AREA,
    "DERIVED.RES_DEBT_PCT_GDP": EURO_AREA,
    "UNCTAD.LSCI": LANDLOCKED,
}

CARRIED_SERIES = {
    "DERIVED.WORKING_AGE_GROWTH_FWD10", "DERIVED.WORKING_AGE_GROWTH_YOY",
    "IMF.NGDPDPC", "NY.GDP.PCAP.CD",
}
DERIVED_INPUTS = {
    "SP.POP.1564.TO", "PROJ.SP.POP.1564.TO", "SP.POP.DPND", "PROJ.SP.POP.DPND", "NY.GDP.MKTP.KD.ZG", "FP.CPI.TOTL.ZG",
    "NE.GDI.FTOT.ZS", "UNHCR.DISPLACED_TOTAL", "SP.POP.TOTL", "PWT.AVH",
    "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI", "PISA.MAT", "PISA.REA", "PISA.SCI",
    "GB.XPD.RSDV.GD.ZS", "NY.GDP.MKTP.CD", "IMF.NGDPD", "IMF.NGDPDPC", "NY.GDP.PCAP.CD",
    "SP.POP.SCIE.RD.P6", "MS.MIL.XPND.CD", "IP.PAT.RESD", "IP.TMK.RSCT", "IC.BUS.NREG",
    "BM.GSR.ROYL.CD", "BX.GSR.ROYL.CD", "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT",
    "TX.VAL.MRCH.CD.WT", "TM.VAL.MRCH.CD.WT",
    "TX.VAL.FUEL.ZS.UN", "TM.VAL.FUEL.ZS.UN", "TX.VAL.AGRI.ZS.UN", "TM.VAL.AGRI.ZS.UN",
    "TX.VAL.FOOD.ZS.UN", "TM.VAL.FOOD.ZS.UN", "TX.VAL.MMTL.ZS.UN", "TM.VAL.MMTL.ZS.UN",
    "BIS.TC.N.PCT_GDP", "FS.AST.PRVT.GD.ZS", "IMF.GGXWDG_NGDP",
    "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE",
    "UCDP.INTERNAL_CONFLICT_DEATHS", "ILO.STRIKES_DAYS_NOT_WORKED", "ILO.STRIKES_COUNT",
    "BIS.CBPOL.POLICY_RATE_END", "IMF.PCPIPCH",
    "EIA.ENERGY.PRODUCTION_QBTU", "EIA.ENERGY.CONSUMPTION_QBTU",
    "WB.QEDS.EXT_DEBT_USD", "IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_MONEY_MARKET_RATE", "IMF.MFS_IR_LENDING_RATE",
    "OWID.EMDAT_DISASTER_DEATHS",
}
CORE_AND_PROBE_CANDIDATES = {
    # Core gauge series
    "SP.DYN.LE00.IN", "SN.ITK.DEFC.ZS", "SN.ITK.MSFI.ZS", "SH.UHC.SRVS.CV.XD", "SH.DYN.MORT",
    "VC.IHR.PSRC.P5", "UNHCR.DISPLACED_PCT_POP", "EN.ATM.PM25.MC.M3", "SH.H2O.SMDW.ZS", "SH.H2O.BASW.ZS",
    "SH.STA.BASS.ZS", "SH.STA.SMSS.ZS",
    "WHR.LIFE_LADDER", "WHR.CANTRIL_LADDER", "WHR.POSITIVE_AFFECT", "WHR.SOCIAL_SUPPORT", "SH.STA.SUIC.P5",
    "DERIVED.PISA_MEAN", "HD.HCI.HLOS", "UIS.CR3", "BAR.SCHL.25UP", "HDR.MYS", "HDR.EYS", "HD.HCI.EYRS", "SE.TER.CUAT.BA.ZS",
    "PWT.RGDPO_PER_WORKER", "SL.GDP.PCAP.EM.KD",
    "ILO.HOURS_WEEKLY_MALE", "ILO.HOURS_WEEKLY_TOTAL", "DERIVED.PWT_HOURS_WEEKLY", "OECD.HOURS_WEEKLY",
    "DERIVED.DEPENDENCY_RATIO_CHG_FWD10",
    "NE.GDI.FTOT.ZS", "IMF.NID_NGDP", "NE.GDI.TOTL.ZS", "OECD.HH_SAVINGS_RATE", "IMF.NGSD_NGDP", "NY.GNS.ICTR.ZS", "NY.GDS.TOTL.ZS",
    "DERIVED.CAPITAL_PRODUCTIVITY", "PWT.RKNA_GROWTH", "DERIVED.GDP_GROWTH_VOL10", "DERIVED.INFLATION_VOL10",
    "TI.CPI", "CC.EST", "VDEM.v2exthftps", "VDEM.v2x_pubcorr", "VDEM.v2excrptps", "VDEM.v2x_execorr", "VDEM.v2clrspct", "GE.EST",
    "RQ.EST", "VDEM.v2cltrnslw", "VDEM.v2x_jucon", "VDEM.v2xcl_prpty", "RL.EST",
    "GB.XPD.RSDV.GD.ZS", "SP.POP.SCIE.RD.P6", "DERIVED.PER_CAPITA.IP.PAT.RESD",
    "DERIVED.ROYL_PAY_PCT_GDP", "DERIVED.ROYL_REC_PCT_GDP", "DERIVED.PER_CAPITA.IC_BUS_NREG", "IC.BUS.NDNS.ZS",
    "DERIVED.PER_CAPITA.IP_TMK_RSCT", "WIPO.NEW_MAJOR_WEBSITES", "WIPO.GII_SCORE",
    "SL.TLF.CACT.MA.ZS", "OECD.EFFECTIVE_RETIREMENT_AGE", "GC.XPN.TRFT.ZS", "GC.XPN.TOTL.GD.ZS", "IMF.GGX_NGDP",
    "ILO.COLLECTIVE_BARGAINING_COVERAGE", "OECD.EPL", "OECD.MIN_WAGE_RATIO",
    "BIS.TC.G.PCT_GDP", "IMF.GGXWDG_NGDP", "GC.DOD.TOTL.GD.ZS",
    "BIS.TC.P.PCT_GDP", "BIS.TC.N.PCT_GDP", "FS.AST.PRVT.GD.ZS",
    "DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "IMF.GGXCNL_NGDP", "GC.NLD.TOTL.GD.ZS", "IMF.BCA_NGDPD", "BN.CAB.XOKA.GD.ZS",
    "GC.XPN.INTP.RV.ZS", "GC.XPN.INTP.ZS", "DT.DOD.DECT.GN.ZS", "DT.TDS.DECT.EX.ZS", "DERIVED.QEDS_EXT_DEBT_PCT_GDP", "IMF.GGXWDN_NGDP",
    "BIS.CBPOL.POLICY_RATE_END", "BIS.CBPOL.POLICY_RATE_AVG", "DERIVED.REAL_POLICY_RATE", "IMF.PCPIPCH", "FP.CPI.TOTL.ZG",
    "IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_MONEY_MARKET_RATE", "IMF.MFS_IR_DEPOSIT_RATE", "IMF.MFS_IR_LENDING_RATE",
    "IMF.MFS_IR_TBILL_RATE", "IMF.MFS_IR_BOND_YIELD", "IMF.MFS_BROAD_MONEY_YOY", "DERIVED.MFS_REAL_RATE",
    "FR.INR.RINR", "FR.INR.LEND", "FM.LBL.BMNY.ZG",
    "IMF.PPPGDP", "NY.GDP.MKTP.PP.KD", "IMF.PPPPC", "NY.GDP.PCAP.PP.KD",
    "CM.MKT.LCAP.CD", "CM.MKT.TRAD.CD", "BIS.DEBT_SEC.OUTSTANDING", "BIS.LBS.CROSSBORDER_CLAIMS", "BIS.FX_TURNOVER_VALUE",
    "CM.MKT.LCAP.GD.ZS", "CM.MKT.TRNR",
    "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE",
    "DERIVED.RES_COFER_PCT_GDP", "DERIVED.RES_FX_PCT_GDP", "DERIVED.RES_DEBT_PCT_GDP",
    "MS.MIL.XPND.CD", "FAS.NUCLEAR_STOCKPILE", "DERIVED.PER_CAPITA.MS.MIL.XPND.CD",
    "IP.PAT.RESD", "DERIVED.ABS.RD_SPEND_USD", "DERIVED.ABS.RESEARCHERS", "BX.GSR.ROYL.CD",
    "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "TX.VAL.MRCH.CD.WT", "DERIVED.PER_CAPITA.BX.GSR.GNFS.CD", "DERIVED.PER_CAPITA.NE.EXP.GNFS.CD",
    "SE.SEC.ENRL", "SE.PRM.ENRL", "ARWU.TOP500_COUNT", "SE.TER.ENRR", "SE.SEC.CUAT.UP.ZS", "SE.XPD.TOTL.GD.ZS", "DERIVED.PER_CAPITA.ARWU.TOP100_COUNT",
    "NE.GDI.FTOT.CD", "NE.GDI.TOTL.CD", "OWID.ELECTRICITY_GEN_TWH", "EIA.ELECTRICITY.GENERATION.BKWH",
    "IS.AIR.PSGR", "IS.AIR.GOOD.MT.K1", "IS.RRS.TOTL.KM", "IS.RRS.GOOD.MT.K6",
    "NY.GNS.ICTR.ZS", "LP.LPI.OVRL.XQ", "IS.SHP.GCNW.XQ", "UNCTAD.LSCI", "IT.NET.USER.ZS",
    "SL.UEM.TOTL.ZS", "IMF.LUR", "OECD.UNEMP_LONGTERM_SHARE",
    "AG.LND.TOTL.K2", "EIA.ENERGY.PRODUCTION_QBTU", "AG.PRD.CREL.MT", "ER.H2O.INTR.K3",
    "NY.GDP.TOTL.RT.ZS", "EIA.ENERGY.SELF_SUFF", "EG.IMP.CONS.ZS",
    "DERIVED.NET_EXPORTS_FUEL_PCT_GDP", "DERIVED.NET_EXPORTS_AGRI_PCT_GDP", "DERIVED.NET_EXPORTS_FOOD_PCT_GDP", "DERIVED.NET_EXPORTS_MMTL_PCT_GDP",
    "VDEM.v2x_rule", "VDEM.v2x_corr",
    "NDGAIN.VULNERABILITY", "NDGAIN.READINESS", "DERIVED.EMDAT_DISASTER_MORT_5Y_PC",
    "VDEM.v2cagenmob", "VDEM.v2cademmob", "VDEM.v2x_clphy", "DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS",
    "DERIVED.PER_CAPITA.ILO_STRIKES_DAYS", "DERIVED.PER_CAPITA.ILO_STRIKES_COUNT",
    "SI.POV.GINI", "PIP.GINI", "WID.TOP1_INCOME", "WID.TOP10_INCOME", "SI.DST.10TH.10", "PIP.DECILE10",
    "WID.TOP1_WEALTH", "WID.TOP10_WEALTH", "VDEM.v2xeg_eqdr", "VDEM.v2cacamps", "VDEM.v2smpolsoc",
}
BREADY_CANDIDATES = {c for c in AVAILABLE_CODES if c.startswith("IC.BRE.")}
CANDIDATE_CODES = CORE_AND_PROBE_CANDIDATES | BREADY_CANDIDATES | DERIVED_INPUTS | CARRIED_SERIES

df_cand = df_full[df_full["indicator_code"].isin(CANDIDATE_CODES)].reset_index(drop=True)

# --- S-1: Raw Coverage Panel df_cov (includes projections, no thresholds) ---
cov_panel_rows = []
for code, g in df_cand.groupby("indicator_code"):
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

# --- S-2: Dynamic Outlier + Strict Single Recency Cutoff Screen (actuals only) ---
screen_rows = []
for code, g in df_cand.groupby("indicator_code"):
    actuals = g[(~g["is_projection"]) & (g["year"] <= TARGET_END_YEAR)]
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
    | (df_screen["latest_actual_year"] < STALE_BEFORE)
)
df_screen["screen_reason"] = np.where(
    ~df_screen["flagged"], "",
    np.where(df_screen["latest_actual_year"] < STALE_BEFORE, "DISCONTINUED", "LOW_COVERAGE"),
)
_S2_PASS_SET = set(df_screen.loc[~df_screen["flagged"], "indicator_code"])

def _s2_pass(code):
    return code in _S2_PASS_SET

print(f"S-2 Screen fences (STALE_BEFORE={STALE_BEFORE}): weighted_cov_% fence={fence_cov:.2f} | weighted_recent_% fence={fence_rec:.2f}")
print(f"S-2 Passing: {len(_S2_PASS_SET)} / {len(df_screen)} series | Flagged: {int(df_screen['flagged'].sum())} ({df_screen.loc[df_screen['flagged'], 'screen_reason'].value_counts().to_dict()})")
```

    S-1 df_cov built: 13,263 indicator-years across 243 series.
    S-2 Screen fences (STALE_BEFORE=2022): weighted_cov_% fence=70.86 | weighted_recent_% fence=33.66
    S-2 Passing: 201 / 243 series | Flagged: 42 ({'LOW_COVERAGE': 30, 'DISCONTINUED': 12})



```python
# 5b. [prep] Pruned Live GAUGE_TREE (Zero gap() Calls), Exact Retention & S-3 Single-Series Resolution
import copy
from collections import namedtuple

Alt = namedtuple("Alt", ["code", "tier", "direction"], defaults=["exact", 1])

def alt(code, tier="exact", direction=1):
    return Alt(code=code, tier=tier, direction=direction)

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
    if it:
        for c in it:
            c["quality_weight"] = 1.0 / len(it)
    return comps

def norm(comps):
    t = sum(c["weight"] for c in comps)
    for c in comps:
        c["weight"] = c["weight"] / t
    return comps

def norm_group(target_share, comps):
    t = sum(c["weight"] for c in comps)
    if t > 0:
        for c in comps:
            c["weight"] = c["weight"] / t * target_share
    return comps

HOURS_WORKED_WEEKLY = lambda: [
    alt("ILO.HOURS_WEEKLY_MALE", "exact", +1),
    alt("ILO.HOURS_WEEKLY_TOTAL", "substitute_source", +1),
    alt("DERIVED.PWT_HOURS_WEEKLY", "proxy_concept", +1),
    alt("OECD.HOURS_WEEKLY", "proxy_concept", +1),
]
PISA_MEAN = lambda: [
    alt("DERIVED.PISA_MEAN", "exact", +1),
    alt("HD.HCI.HLOS", "proxy_concept", +1),
    alt("UIS.CR3", "proxy_concept", +1),
]

EMPIRE_RAW = {
    "economic_output": 0.15, "financial_center": 0.15, "reserve_currency": 0.12, "military": 0.12,
    "innovation_and_technology": 0.12, "trade": 0.10, "education": 0.10, "competitiveness": 0.08,
}
_E = sum(EMPIRE_RAW.values())
def ew(k):
    return EMPIRE_RAW[k] / _E

# --- Conditional S-2-gated probe components ---
_bready_bureaucracy = [
    comp(f"bready_{c.lower().replace('.', '_')}", 1.0, [alt(c, "exact", +1)], "appendix", 173, [12, 55])
    for c in ("IC.BRE.BE.OS", "IC.BRE.P1.RF", "IC.BRE.P2.PS", "IC.BRE.P3.OE") if _s2_pass(c)
]
_bready_rol = [
    comp(f"bready_{c.lower().replace('.', '_')}", 1.0, [alt(c, "exact", +1)], "appendix", 175, [19, 44])
    for c in ("IC.BRE.DR.OS", "IC.BRE.DR.P3") if _s2_pass(c)
]

_innov_inputs = [
    comp("inputs_rd_spend", 0.125, [alt("GB.XPD.RSDV.GD.ZS", "substitute_source", +1)], "appendix", 179, [24]),
    comp("inputs_researchers", 0.125, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix", 179, ["W17"]),
]
_innov_outputs = [
    comp("outputs_patents", 0.125, [alt("DERIVED.PER_CAPITA.IP.PAT.RESD", "exact", +1)], "appendix", 179, [36, 40]),
    comp("outputs_royalties", 0.125, [alt("DERIVED.ROYL_PAY_PCT_GDP", "exact", +1), alt("DERIVED.ROYL_REC_PCT_GDP", "proxy_concept", +1)], "appendix", 179, [52]),
    comp("outputs_new_businesses", 0.0625, [alt("DERIVED.PER_CAPITA.IC_BUS_NREG", "substitute_source", +1)], "appendix", 179, [63]),
    comp("outputs_pct_creating_businesses", 0.0625, [alt("IC.BUS.NDNS.ZS", "proxy_concept", +1)], "appendix", 179, [63]),
    comp("outputs_trademarks", 0.0625, [alt("DERIVED.PER_CAPITA.IP_TMK_RSCT", "exact", +1)], "appendix", 179, ["W18"]),
]
if _s2_pass("WIPO.NEW_MAJOR_WEBSITES"):
    _innov_outputs.append(comp("outputs_major_websites", 0.0625, [alt("WIPO.NEW_MAJOR_WEBSITES", "exact", +1)], "appendix", 179, [64]))

_self_suff_comps = [
    comp("hard_work_hours", 0.25, HOURS_WORKED_WEEKLY(), "appendix", 181, [28]),
    comp("hard_work_lfpr", 1/12, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 181, [33]),
    comp("gov_support_transfers", 0.125, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 181, ["W19"]),
    comp("gov_support_outlays", 0.125, [alt("GC.XPN.TOTL.GD.ZS", "exact", -1), alt("IMF.GGX_NGDP", "substitute_source", -1)], "appendix", 181, ["W20"]),
    comp("rigidity_hiring_firing", 1/12, [alt("OECD.EPL", "exact", -1)], "appendix", 181, ["EPL"]),
]
if _s2_pass("OECD.EFFECTIVE_RETIREMENT_AGE"):
    _self_suff_comps.append(comp("hard_work_retire_age", 1/12, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 181, ["RETIRE"]))
if _s2_pass("ILO.COLLECTIVE_BARGAINING_COVERAGE"):
    _self_suff_comps.append(comp("rigidity_collective_bargaining", 1/12, [alt("ILO.COLLECTIVE_BARGAINING_COVERAGE", "exact", -1)], "appendix", 181, ["ILO_CB"]))
if _s2_pass("OECD.MIN_WAGE_RATIO"):
    _self_suff_comps.append(comp("rigidity_min_wage", 1/12, [alt("OECD.MIN_WAGE_RATIO", "exact", -1)], "appendix", 181, ["ILO_MINW"]))

_debt_comps = [
    comp("gov_debt_gdp", 0.10, [alt("BIS.TC.G.PCT_GDP", "exact", -1), alt("IMF.GGXWDG_NGDP", "substitute_source", -1), alt("GC.DOD.TOTL.GD.ZS", "substitute_source", -1)], "appendix_concept", 133),
    comp("private_debt_gdp", 0.10, [alt("BIS.TC.P.PCT_GDP", "exact", -1), alt("BIS.TC.N.PCT_GDP", "proxy_concept", -1), alt("FS.AST.PRVT.GD.ZS", "proxy_concept", -1)], "appendix_concept", 133),
    comp("debt_growth_minus_income", 0.10, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
    comp("budget_balance", 0.10, [alt("IMF.GGXCNL_NGDP", "exact", +1), alt("GC.NLD.TOTL.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
    comp("current_account", 0.10, [alt("IMF.BCA_NGDPD", "exact", +1), alt("BN.CAB.XOKA.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
    comp("debt_service", 0.10, [alt("GC.XPN.INTP.RV.ZS", "exact", -1), alt("GC.XPN.INTP.ZS", "proxy_concept", -1)], "appendix_concept", 133),
    comp("debt_rel_assets", 0.10, [alt("IMF.GGXWDN_NGDP", "proxy_concept", -1)], "appendix_concept", 133),
]
if any(_s2_pass(c) for c in ("DT.DOD.DECT.GN.ZS", "DT.TDS.DECT.EX.ZS", "DERIVED.QEDS_EXT_DEBT_PCT_GDP")):
    _debt_comps.append(comp("foreign_ccy_debt", 0.10, [
        alt("DT.DOD.DECT.GN.ZS", "proxy_concept", -1),
        alt("DT.TDS.DECT.EX.ZS", "proxy_concept", -1),
        alt("DERIVED.QEDS_EXT_DEBT_PCT_GDP", "substitute_source", -1),
    ], "appendix_concept", 133))

_monetary_comps = [
    comp("policy_rate", 1.0, [alt("BIS.CBPOL.POLICY_RATE_END", "exact", -1), alt("BIS.CBPOL.POLICY_RATE_AVG", "substitute_source", -1)], "appendix_concept", 141),
    comp("real_policy_rate", 1.0, [alt("DERIVED.REAL_POLICY_RATE", "exact", -1)], "appendix_concept", 141),
    comp("inflation", 1.0, [alt("IMF.PCPIPCH", "exact", -1), alt("FP.CPI.TOTL.ZG", "substitute_source", -1)], "appendix_concept", 141),
]
for _m_name, _m_code, _m_dir in [
    ("imf_policy_rate", "IMF.MFS_IR_POLICY_RATE", -1),
    ("imf_money_market_rate", "IMF.MFS_IR_MONEY_MARKET_RATE", -1),
    ("imf_deposit_rate", "IMF.MFS_IR_DEPOSIT_RATE", -1),
    ("imf_lending_rate", "IMF.MFS_IR_LENDING_RATE", -1),
    ("imf_tbill_rate", "IMF.MFS_IR_TBILL_RATE", -1),
    ("imf_bond_yield", "IMF.MFS_IR_BOND_YIELD", -1),
    ("imf_mfs_real_rate", "DERIVED.MFS_REAL_RATE", -1),
    ("imf_broad_money_yoy", "IMF.MFS_BROAD_MONEY_YOY", +1),
    ("wdi_real_interest_rate", "FR.INR.RINR", -1),
    ("wdi_lending_rate", "FR.INR.LEND", -1),
    ("wdi_money_growth", "FM.LBL.BMNY.ZG", +1),
]:
    if _s2_pass(_m_code):
        _monetary_comps.append(comp(_m_name, 1.0, [alt(_m_code, "exact", _m_dir)], "appendix_concept", 141))

_happiness_comps = [
    comp("life_satisfaction", 1.0, [alt("WHR.LIFE_LADDER", "exact", +1), alt("WHR.CANTRIL_LADDER", "substitute_source", +1)], "appendix", 136, ["WHR_AFF", "W03"]),
]
if _s2_pass("WHR.POSITIVE_AFFECT"):
    _happiness_comps.append(comp("share_reported_daily_enjoyment", 1.0, [alt("WHR.POSITIVE_AFFECT", "exact", +1)], "appendix_concept", 136, ["WHR_AFF"]))
if _s2_pass("WHR.SOCIAL_SUPPORT"):
    _happiness_comps.append(comp("good_social_support_network", 1.0, [alt("WHR.SOCIAL_SUPPORT", "exact", +1)], "appendix", 136, ["WHR_AFF"]))
if _s2_pass("SH.STA.SUIC.P5"):
    _happiness_comps.append(comp("suicide_rate", 0.45, [alt("SH.STA.SUIC.P5", "exact", -1)], "appendix", 136, [56]))

_innov_tech_comps = [
    comp("patents_count", 0, [alt("IP.PAT.RESD", "exact", +1)], "appendix", 132, [36, 40], kind="size"),
    comp("rd_spend_usd", 0, [alt("DERIVED.ABS.RD_SPEND_USD", "exact", +1)], "appendix", 132, [24], kind="size"),
    comp("researchers_total", 0, [alt("DERIVED.ABS.RESEARCHERS", "exact", +1)], "appendix_concept", 132, kind="size"),
    comp("royalties_received", 0, [alt("BX.GSR.ROYL.CD", "proxy_concept", +1)], "appendix", 132, [52], kind="size"),
    comp("rd_spend_gdp", 0, [alt("GB.XPD.RSDV.GD.ZS", "exact", +1)], "appendix", 132, [24], kind="intensity"),
    comp("researchers_per_capita", 0, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix_concept", 132, kind="intensity"),
    comp("patents_per_capita", 0, [alt("DERIVED.PER_CAPITA.IP.PAT.RESD", "exact", +1)], "appendix", 135, [36, 40], kind="intensity"),
]
if _s2_pass("WIPO.GII_SCORE"):
    _innov_tech_comps.append(comp("wipo_gii", 0, [alt("WIPO.GII_SCORE", "exact", +1)], "appendix_concept", 132, ["WIPO_GII"], kind="intensity"))

_infra_comps = [
    comp("gross_capital_formation_usd", 0, [alt("NE.GDI.FTOT.CD", "exact", +1), alt("NE.GDI.TOTL.CD", "proxy_concept", +1)], "appendix_concept", 132, kind="size"),
    comp("electricity_gen", 0, [alt("OWID.ELECTRICITY_GEN_TWH", "exact", +1), alt("EIA.ELECTRICITY.GENERATION.BKWH", "substitute_source", +1)], "appendix_source", 183, [17], kind="size"),
    comp("air_passengers", 0, [alt("IS.AIR.PSGR", "exact", +1)], "appendix_source", 183, [25], kind="size"),
    comp("air_freight", 0, [alt("IS.AIR.GOOD.MT.K1", "exact", +1)], "appendix_source", 183, [25], kind="size"),
    comp("investment_pct_gdp", 0, [alt("NE.GDI.FTOT.ZS", "exact", +1), alt("IMF.NID_NGDP", "proxy_concept", +1)], "appendix_concept", 132, kind="intensity"),
    comp("savings_pct_gdp", 0, [alt("NY.GNS.ICTR.ZS", "exact", +1), alt("IMF.NGSD_NGDP", "substitute_source", +1)], "appendix_concept", 132, kind="intensity"),
    comp("port_connectivity", 0, [alt("IS.SHP.GCNW.XQ", "proxy_concept", +1), alt("UNCTAD.LSCI", "substitute_source", +1)], "appendix_source", 184, [54], kind="intensity"),
    comp("internet_users", 0, [alt("IT.NET.USER.ZS", "exact", +1)], "appendix_source", 184, [32], kind="intensity"),
]
if _s2_pass("IS.RRS.TOTL.KM"):
    _infra_comps.append(comp("rail_lines", 0, [alt("IS.RRS.TOTL.KM", "exact", +1)], "appendix_source", 184, [47], kind="size"))
if _s2_pass("IS.RRS.GOOD.MT.K6"):
    _infra_comps.append(comp("rail_freight", 0, [alt("IS.RRS.GOOD.MT.K6", "exact", +1)], "appendix_source", 184, [47], kind="size"))
if _s2_pass("LP.LPI.OVRL.XQ"):
    _infra_comps.append(comp("logistics_perf", 0, [alt("LP.LPI.OVRL.XQ", "exact", +1)], "appendix_concept", 132, kind="intensity"))

_geology_comps = [
    comp("land_area", 0, [alt("AG.LND.TOTL.K2", "exact", +1)], "appendix_concept", 133, kind="size"),
    comp("energy_production", 0, [alt("EIA.ENERGY.PRODUCTION_QBTU", "exact", +1)], "appendix", 133, [18], kind="size"),
    comp("food_production", 0, [alt("AG.PRD.CREL.MT", "exact", +1)], "appendix_concept", 133, kind="size"),
    comp("energy_self_suff", 0, [alt("EIA.ENERGY.SELF_SUFF", "exact", +1), alt("EG.IMP.CONS.ZS", "proxy_concept", -1)], "appendix_concept", 133, [18], kind="intensity"),
    comp("net_exports_fuel", 0, [alt("DERIVED.NET_EXPORTS_FUEL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
    comp("net_exports_agri", 0, [alt("DERIVED.NET_EXPORTS_AGRI_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
    comp("net_exports_food", 0, [alt("DERIVED.NET_EXPORTS_FOOD_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
    comp("net_exports_metals", 0, [alt("DERIVED.NET_EXPORTS_MMTL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
]
if _s2_pass("ER.H2O.INTR.K3"):
    _geology_comps.append(comp("freshwater_resources", 0, [alt("ER.H2O.INTR.K3", "exact", +1)], "appendix", 133, [50], kind="size"))
if _s2_pass("NY.GDP.TOTL.RT.ZS"):
    _geology_comps.append(comp("natural_resource_rents", 0, [alt("NY.GDP.TOTL.RT.ZS", "exact", +1)], "appendix_concept", 133, kind="intensity"))

_char_comps = [
    comp("hours_worked", 1/6, HOURS_WORKED_WEEKLY(), "appendix", 133, [28]),
    comp("male_lfpr", 1/6, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 133, [33]),
    comp("gov_transfers", 1/6, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 133, ["W19"]),
]
if _s2_pass("OECD.EFFECTIVE_RETIREMENT_AGE"):
    _char_comps.append(comp("effective_retirement_age", 1/6, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 133, ["RETIRE"]))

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
    "happiness_index": {"weight": 1.0, "provenance": "appendix", "components": norm(_happiness_comps)},

    # ---------------------------------------------------------------- Productivity (pp.143, 155, 158, 169)
    "productivity_gauge": {"weight": 1.0, "provenance": "appendix", "children": {
        "what_you_pay_vs_what_you_get": {"weight": 0.70, "provenance": "appendix", "children": {
            "education_cost_quality_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                comp("quality", 0.50, PISA_MEAN(), "appendix_concept", 162, [29],
                     note="Log-OLS residualized against ln(NGDPDPC)."),
                comp("attainment", 0.50, [alt("BAR.SCHL.25UP", "exact", +1), alt("HDR.MYS", "substitute_source", +1),
                                          alt("HDR.EYS", "proxy_concept", +1), alt("HD.HCI.EYRS", "proxy_concept", +1),
                                          alt("SE.TER.CUAT.BA.ZS", "proxy_concept", +1)], "appendix", 162, [16],
                     note="OLS residualized against ln(NGDPDPC)."),
            ]},
            "labor_productivity_cost_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                comp("output_per_worker", 1.00, [alt("PWT.RGDPO_PER_WORKER", "exact", +1), alt("SL.GDP.PCAP.EM.KD", "substitute_source", +1)], "appendix", 165, [48],
                     note="Log-OLS residualized against ln(NGDPDPC)."),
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
            "bureaucracy": {"weight": 1/6, "provenance": "appendix", "components": norm([
                comp("regulation_burden", 1.0, [alt("RQ.EST", "proxy_concept", +1)], "appendix_concept", 173, ["W14"]),
                comp("govt_effectiveness", 1.0, [alt("GE.EST", "proxy_concept", +1)], "appendix_concept", 173, [12, 55, "W14"]),
                *_bready_bureaucracy,
            ])},
            "rule_of_law": {"weight": 1/6, "provenance": "appendix", "components": norm([
                comp("legal_frameworks_efficiency", 1.0, [alt("VDEM.v2cltrnslw", "exact", +1), alt("VDEM.v2x_jucon", "proxy_concept", +1)], "appendix", 175, [61, "W15"]),
                comp("property_rights", 1.0, [alt("VDEM.v2xcl_prpty", "proxy_concept", +1), alt("RL.EST", "proxy_concept", +1)], "appendix_concept", 175, ["W16"]),
                comp("rule_of_law_wgi", 1.0, [alt("RL.EST", "proxy_concept", +1)], "appendix_concept", 175, [19, 44, "W16"]),
                *_bready_rol,
            ])},
            "savoring_life_vs_achieving": {"weight": 1/6, "provenance": "appendix", "components": [
                comp("observed_outcomes", 1.00, HOURS_WORKED_WEEKLY(), "appendix", 177, [28]),
            ]},
            "innovation": {"weight": 1/6, "provenance": "appendix", "components": norm_group(0.50, _innov_inputs) + norm_group(0.50, _innov_outputs)},
            "self_sufficiency": {"weight": 1/6, "provenance": "appendix", "components": norm(_self_suff_comps)},
        }},
    }},
    # ---------------------------------------------------------------- Indebtedness (p.133)
    "indebtedness_gauge": {"weight": 1.0, "provenance": "heuristic", "children": {
        "debt_levels_and_flow": {"weight": 0.50, "provenance": "heuristic", "components": norm(_debt_comps)},
        "monetary_policy": {"weight": 0.50, "provenance": "heuristic", "components": norm(_monetary_comps)},
    }},
    # ---------------------------------------------------------------- Future Growth (p.143 & p.148)
    "future_growth": {"weight": 1.0, "provenance": "appendix", "children": {
        "working_age_growth": {"weight": 0.25, "provenance": "appendix", "components": [
            comp("working_age_pop_10y_fwd_growth", 1.0, [alt("DERIVED.WORKING_AGE_GROWTH_FWD10", "exact", +1)], "appendix", 148, ["W21"]),
        ]},
        "growth_per_worker": {"weight": 0.75, "provenance": "appendix", "children": {
            "productivity_impact": {"weight": 0.65, "provenance": "appendix", "reference": "@productivity_gauge"},
            "indebtedness_impact": {"weight": 0.35, "provenance": "appendix", "reference": "@indebtedness_gauge"},
        }},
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
        ])},
        "reserve_currency": {"weight": ew("reserve_currency"), "provenance": "heuristic", "size_share": 1.0, "components": kinded(1.0, [
            comp("cofer_share", 0, [alt("IMF.COFER_SHARE", "exact", +1)], "appendix_concept", 133, ["COFER"], kind="size"),
            comp("fx_share", 0, [alt("BIS.FX_TURNOVER_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"], kind="size"),
            comp("intl_debt_ccy_share", 0, [alt("BIS.INTL_DEBT_CCY_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"], kind="size"),
            comp("cofer_share_gdp", 0, [alt("DERIVED.RES_COFER_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["COFER"], kind="intensity"),
            comp("fx_share_gdp", 0, [alt("DERIVED.RES_FX_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["BIS_FX"], kind="intensity"),
            comp("intl_debt_ccy_share_gdp", 0, [alt("DERIVED.RES_DEBT_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["BIS_FX"], kind="intensity"),
        ])},
        "military": {"weight": ew("military"), "provenance": "heuristic", "size_share": 0.75, "components": kinded(0.75, [
            comp("mil_spend_usd", 0, [alt("MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("nuclear_stockpile", 0, [alt("FAS.NUCLEAR_STOCKPILE", "exact", +1)], "appendix", 132, [35], kind="size"),
            comp("mil_spend_pc", 0, [alt("DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 135, kind="intensity"),
        ])},
        "innovation_and_technology": {"weight": ew("innovation_and_technology"), "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, _innov_tech_comps)},
        "trade": {"weight": ew("trade"), "provenance": "heuristic", "size_share": 1.0, "components": kinded(1.0, [
            comp("exports_usd", 0, [alt("BX.GSR.GNFS.CD", "exact", +1), alt("NE.EXP.GNFS.CD", "substitute_source", +1)], "appendix_concept", 132, kind="size"),
            comp("merch_exports_usd", 0, [alt("TX.VAL.MRCH.CD.WT", "exact", +1)], "appendix_concept", 132, kind="size"),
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
    "infrastructure_and_investment": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, _infra_comps)},
    # ---------------------------------------------------------------- Resource Allocation Efficiency (p.133)
    "resource_allocation_efficiency": {"weight": 1.0, "provenance": "heuristic", "components": norm([
        comp("unemployment_rate", 0.25, [alt("SL.UEM.TOTL.ZS", "exact", -1), alt("IMF.LUR", "substitute_source", -1)], "appendix_concept", 133),
        comp("longterm_unemp_share", 0.25, [alt("OECD.UNEMP_LONGTERM_SHARE", "exact", -1)], "appendix_concept", 133),
        comp("debt_growth_minus_income", 0.25, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
        comp("labor_rigidity_epl", 0.25, [alt("OECD.EPL", "exact", -1)], "appendix_concept", 133, ["EPL"]),
    ])},
    # ---------------------------------------------------------------- Geology (p.133)
    "geology": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, _geology_comps)},
    # ---------------------------------------------------------------- Character / Civility / Determination (p.133)
    "character_determination_civility": {"weight": 1.0, "provenance": "heuristic", "components": norm(_char_comps)},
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
        comp("disaster_mortality_5y", 1/3, [alt("DERIVED.EMDAT_DISASTER_MORT_5Y_PC", "exact", -1)], "appendix", 133, ["EMDAT"]),
    ]},
    # ---------------------------------------------------------------- Internal Conflict (p.132-133)
    "internal_conflict": {"weight": 1.0, "provenance": "heuristic", "components": [
        comp("protests_vdem", 0.20, [alt("VDEM.v2cagenmob", "proxy_concept", -1), alt("VDEM.v2cademmob", "proxy_concept", -1)], "appendix_concept", 133),
        comp("physical_violence_vdem", 0.20, [alt("VDEM.v2x_clphy", "proxy_concept", +1)], "appendix_concept", 133),
        comp("internal_conflict_deaths", 0.20, [alt("DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS", "substitute_source", -1)], "appendix", 133, [31]),
        comp("strikes_days_lost", 0.20, [alt("DERIVED.PER_CAPITA.ILO_STRIKES_DAYS", "exact", -1)], "appendix", 133, [13]),
        comp("strikes_count", 0.20, [alt("DERIVED.PER_CAPITA.ILO_STRIKES_COUNT", "exact", -1)], "appendix", 133, [60]),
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

# Exact retention for live tree + derived inputs + carried series (incl. IMF.NGDPDPC, NY.GDP.PCAP.CD)
TREE_CODES = {a.code for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list) for c in comps for a in c["alts"]}
KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES
df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)].reset_index(drop=True)
df_master.attrs["retained"] = True
print(f"Retention: kept {df_master['indicator_code'].nunique()} series ({len(df_master):,} rows).")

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
                st, rsn = ("dropped", had_data_reasons[0]) if had_data_reasons else ("dead", "NO_ROWS")
                _res_rows.append({
                    "gauge": _gauge_name(lp), "leaf_path": lp, "component": c["name"],
                    "kind": c.get("kind", ""), "nominal_weight": c["weight"],
                    "resolved_code": "", "resolved_tier": "",
                    "state": st, "reason": rsn, "rejected": "; ".join(rejected),
                })

        if not surviving:
            return None
        tot_w = sum(c["weight"] for c in surviving)
        if tot_w > 0:
            for c in surviving:
                c["weight"] = c["weight"] / tot_w
        it_surv = [c for c in surviving if "quality_weight" in c]
        tot_qw = sum(c["quality_weight"] for c in it_surv)
        if tot_qw > 0:
            for c in it_surv:
                c["quality_weight"] = c["quality_weight"] / tot_qw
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
    trees_resolved[t_name] = rn if rn is not None else {
        "weight": t_node.get("weight", 1.0), "provenance": t_node.get("provenance", "heuristic"), "components": [],
    }

df_resolution = pd.DataFrame(_res_rows)
print("Weight sums != 1.0:", check_tree_weights(RAY_DALIO_GAUGE_TREES) or "none")
print("S-3 Resolution state counts:", df_resolution["state"].value_counts().to_dict())
```

    Retention: kept 214 series (1,512,539 rows).
    Weight sums != 1.0: none
    S-3 Resolution state counts: {'live': 140}



```python
# 6. [prep] Temporal Prep (3y Bound), Unconditional KNN, Income Residualization & 0-100 Scoring Engine
def _stack_all(m):
    try:
        return m.stack(future_stack=True)
    except TypeError:
        return m.stack(dropna=False)

def _resid_mode(leaf_path, comp_name):
    if leaf_path == "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj":
        return "log_ols" if comp_name == "quality" else "ols"
    if leaf_path == "productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj":
        return "log_ols"
    if (
        leaf_path.startswith("productivity_gauge/what_you_pay_vs_what_you_get/working_hard")
        or leaf_path.startswith("productivity_gauge/what_you_pay_vs_what_you_get/investing")
        or leaf_path.startswith("productivity_gauge/culture/")
    ):
        return "ols"
    return "none"

def residualize_against_income(mat, x_ln_gdp_pc, use_log_y=False, min_cross_section=MIN_CROSS_SECTION):
    """Cross-sectional OLS residualization vs ln(NGDPDPC) with 1%/99% winsorized slope fit."""
    out = pd.DataFrame(np.nan, index=mat.index, columns=mat.columns)
    min_n = max(2, int(min_cross_section))
    for y in mat.index:
        valid = mat.loc[y].notna() & x_ln_gdp_pc.loc[y].notna()
        if int(valid.sum()) < min_n:
            continue
        x = x_ln_gdp_pc.loc[y, valid].astype(float)
        yv = mat.loc[y, valid].astype(float)
        if use_log_y:
            yv = np.log(yv.clip(lower=1e-6))
        x_lo, x_hi = np.nanpercentile(x, [1.0, 99.0])
        y_lo, y_hi = np.nanpercentile(yv, [1.0, 99.0])
        xw = np.clip(x, x_lo, x_hi)
        yw = np.clip(yv, y_lo, y_hi)
        var_x = float(np.var(xw))
        if var_x <= 1e-12:
            continue
        beta = float(np.cov(xw, yw, ddof=0)[0, 1] / var_x)
        alpha = float(np.mean(yw) - beta * np.mean(xw))
        out.loc[y, valid] = yv - (alpha + beta * x)
    return out

def run_gauge_engine(df, trees, year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR,
                     min_cross_section=MIN_CROSS_SECTION, universe=None, write_outputs=True):
    countries = list(UNIVERSE if universe is None else universe)
    non_proj = df[
        (~df["is_projection"].astype(bool)) & (df["year"] >= year_floor) & (df["year"] <= target_end_year)
    ] if (not df.empty and "is_projection" in df.columns) else df
    years = list(range(year_floor, int(target_end_year) + 1))

    resolved_codes = {
        a.code
        for _, comps, _ in iter_leaves(trees)
        if isinstance(comps, list)
        for c in comps
        for a in c.get("alts", [])[:1]
    }
    code_specs = defaultdict(set)
    for lp, comps, _ in iter_leaves(trees):
        if isinstance(comps, list):
            for c in comps:
                rmode = _resid_mode(lp, c["name"])
                for a in c.get("alts", [])[:1]:
                    code_specs[a.code].add((a.direction, rmode))

    # 1. Deduplicated raw wide matrices + unified income proxy
    pivot_codes = resolved_codes | {"IMF.NGDPDPC", "NY.GDP.PCAP.CD"}
    wide = {}
    if not non_proj.empty and "indicator_code" in non_proj.columns:
        sub_df = non_proj[non_proj["indicator_code"].isin(pivot_codes)]
        for code, g in sub_df.groupby("indicator_code"):
            w = g.pivot_table(index="year", columns="country_code", values="value", aggfunc="first")
            w = w.reindex(index=years, columns=countries)
            excl = INELIGIBLE.get(code, set()) if "INELIGIBLE" in globals() else set()
            if excl:
                drop_cols = [c for c in w.columns if c in excl]
                if drop_cols:
                    w[drop_cols] = np.nan
            wide[code] = w

    empty_mat = pd.DataFrame(np.nan, index=years, columns=countries)
    inc_imf = wide.get("IMF.NGDPDPC", empty_mat)
    inc_wdi = wide.get("NY.GDP.PCAP.CD", empty_mat)
    wide["_INCOME_PROXY"] = inc_imf.combine_first(inc_wdi)

    # 2. Bounded internal linear interpolation (<=3y) & carry-forward (<=3y); capture was_observed
    was_observed = {}
    for code, w in list(wide.items()):
        w_b = w.interpolate(method="linear", axis=0, limit=3, limit_area="inside").ffill(limit=3)
        excl = INELIGIBLE.get(code, set()) if "INELIGIBLE" in globals() else set()
        if excl:
            drop_cols = [c for c in w_b.columns if c in excl]
            if drop_cols:
                w_b[drop_cols] = np.nan
        wide[code] = w_b
        was_observed[code] = w_b.notna()

    wide["_INCOME_PROXY"] = wide["_INCOME_PROXY"].combine_first(
        wide.get("IMF.NGDPDPC", empty_mat).combine_first(wide.get("NY.GDP.PCAP.CD", empty_mat))
    )
    was_observed["_INCOME_PROXY"] = wide["_INCOME_PROXY"].notna()

    # 3. Unconditional cross-sectional KNN imputation per year
    min_n = max(2, int(min_cross_section))
    knn_cols = sorted(resolved_codes) + ["_INCOME_PROXY"]
    for y in years:
        elig_cols = [c for c in knn_cols if c in wide and int(wide[c].loc[y].notna().sum()) >= min_n]
        if not elig_cols:
            continue
        X_raw = pd.DataFrame({c: wide[c].loc[y] for c in elig_cols}, index=countries)
        if int(X_raw.notna().any(axis=1).sum()) < min_n:
            continue

        Z = pd.DataFrame(np.nan, index=countries, columns=elig_cols)
        meta_tf = {}
        for c in elig_cols:
            vals = X_raw[c].dropna()
            orig_min, orig_max = float(vals.min()), float(vals.max())
            sk = vals.skew()
            is_skew = (orig_min >= 0.0) and pd.notna(sk) and (float(sk) > 2.0)
            work = np.log1p(X_raw[c]) if is_skew else X_raw[c].copy()
            mu = float(work.mean())
            sd = float(work.std(ddof=0))
            if pd.isna(sd) or sd <= 1e-12:
                sd = 1.0
            Z[c] = (work - mu) / sd
            meta_tf[c] = (is_skew, mu, sd, orig_min, orig_max)

        n_nb = min(5, max(1, len(countries) - 1))
        Z_imp = KNNImputer(n_neighbors=n_nb, weights="distance").fit_transform(Z.values)
        for j, c in enumerate(elig_cols):
            is_skew, mu, sd, orig_min, orig_max = meta_tf[c]
            v_hat = Z_imp[:, j] * sd + mu
            if is_skew:
                v_hat = np.expm1(v_hat)
            v_hat = np.clip(v_hat, orig_min, orig_max)
            na_mask = wide[c].loc[y].isna()
            if na_mask.any():
                wide[c].loc[y, na_mask] = v_hat[na_mask.values]

    # 4. Mandatory post-KNN INELIGIBLE re-mask
    for code, w in wide.items():
        excl = INELIGIBLE.get(code, set()) if "INELIGIBLE" in globals() else set()
        if excl:
            drop_cols = [c for c in w.columns if c in excl]
            if drop_cols:
                w[drop_cols] = np.nan

    # 5. Income residualization & 0-100 cross-sectional ranking
    x_ln_gdp_pc = np.log(wide["_INCOME_PROXY"].clip(lower=1e-6))
    ranked_mats = {}
    rank_support_rows = []
    for code in sorted(resolved_codes):
        w = wide.get(code, empty_mat)
        obs_cnts = was_observed.get(code, empty_mat.notna()).sum(axis=1)
        post_cnts = w.count(axis=1)
        for y in years:
            n_post = int(post_cnts.get(y, 0))
            rank_support_rows.append({
                "indicator_code": code,
                "year": y,
                "n_observed": int(obs_cnts.get(y, 0)),
                "n_ranked": n_post if n_post >= min_n else 0,
            })

        specs = code_specs.get(code, set())
        prep_cache = {}
        for _, rmode in specs:
            if rmode not in prep_cache:
                if rmode == "none":
                    prep_cache[rmode] = w
                elif rmode == "ols":
                    prep_cache[rmode] = residualize_against_income(w, x_ln_gdp_pc, use_log_y=False, min_cross_section=min_n)
                elif rmode == "log_ols":
                    prep_cache[rmode] = residualize_against_income(w, x_ln_gdp_pc, use_log_y=True, min_cross_section=min_n)

        for d, rmode in specs:
            directed = prep_cache[rmode] * d
            r_df = empty_mat.copy()
            for y in years:
                row = directed.loc[y].dropna()
                n = len(row)
                if n >= min_n:
                    rk = row.rank(method="average", ascending=True)
                    r_df.loc[y, rk.index] = (rk - 1.0) / (n - 1.0) * 100.0
            ranked_mats[(code, d, rmode)] = r_df

    df_rank_support = pd.DataFrame(rank_support_rows, columns=["indicator_code", "year", "n_observed", "n_ranked"])

    # 6. Component scores, leaf aggregation, and provenance (weight_present vs imputed_share)
    comp_score_records, leaf_scores, leaf_w_pres, leaf_imp_sh = [], {}, {}, {}
    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        if not comps:
            leaf_scores[leaf_path] = empty_mat.copy()
            leaf_w_pres[leaf_path] = pd.DataFrame(0.0, index=years, columns=countries)
            leaf_imp_sh[leaf_path] = pd.DataFrame(0.0, index=years, columns=countries)
            continue

        scores, weights, obs_masks, imp_masks = [], [], [], []
        for c_item in comps:
            a = c_item["alts"][0]
            rmode = _resid_mode(leaf_path, c_item["name"])
            c_score = ranked_mats.get((a.code, a.direction, rmode), empty_mat)
            w_obs_m = was_observed.get(a.code, pd.DataFrame(False, index=years, columns=countries))
            is_scored = c_score.notna()
            is_obs = w_obs_m & is_scored
            is_imp = (~w_obs_m) & is_scored

            scores.append(c_score)
            weights.append(c_item.get("weight", 1.0))
            obs_masks.append(is_obs)
            imp_masks.append(is_imp)

            st = _stack_all(c_score).reset_index()
            st.columns = ["year", "country_code", "score"]
            st["code"] = a.code
            st["observed"] = _stack_all(is_obs).values.astype(bool)
            st["imputed"] = _stack_all(is_imp).values.astype(bool)
            st["leaf_path"] = leaf_path
            st["component_name"] = c_item["name"]
            comp_score_records.append(st)

        num = pd.DataFrame(0.0, index=years, columns=countries)
        den, obs_den, imp_den = num.copy(), num.copy(), num.copy()
        for wt, s, om, im in zip(weights, scores, obs_masks, imp_masks):
            num += wt * s.fillna(0.0)
            den += wt * s.notna().astype(float)
            obs_den += wt * om.astype(float)
            imp_den += wt * im.astype(float)
        tot_w = sum(weights)
        leaf_scores[leaf_path] = num / den.replace(0.0, np.nan)
        leaf_w_pres[leaf_path] = obs_den / tot_w if tot_w > 0 else obs_den
        leaf_imp_sh[leaf_path] = imp_den / tot_w if tot_w > 0 else imp_den

    comp_cols = ["country_code", "year", "leaf_path", "component_name", "code", "score", "observed", "imputed"]
    df_comp_scores = (pd.concat(comp_score_records, ignore_index=True)[comp_cols]
                      if comp_score_records else pd.DataFrame(columns=comp_cols))

    # 7. Bottom-up node scores & provenance; @references evaluated on demand
    node_scores, node_w_pres, node_imp_sh, node_records = {}, {}, {}, []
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
            imp = node_imp_sh.get(ref_path, pd.DataFrame(0.0, index=years, columns=countries))
        elif "components" in node:
            s = leaf_scores.get(path_str, empty_mat.copy())
            wp = leaf_w_pres.get(path_str, pd.DataFrame(0.0, index=years, columns=countries))
            imp = leaf_imp_sh.get(path_str, pd.DataFrame(0.0, index=years, columns=countries))
        else:
            ch_s, ch_w, ch_wp, ch_imp = [], [], [], []
            for ch_name, ch_node in node.get("children", {}).items():
                cs, cwp, cimp = walk_eval(ch_node, f"{path_str}/{ch_name}")
                ch_s.append(cs); ch_w.append(ch_node.get("weight", 1.0)); ch_wp.append(cwp); ch_imp.append(cimp)
            num = pd.DataFrame(0.0, index=years, columns=countries)
            den, wpn, impn = num.copy(), num.copy(), num.copy()
            for wt, cs, cwp, cimp in zip(ch_w, ch_s, ch_wp, ch_imp):
                num += wt * cs.fillna(0.0)
                den += wt * cs.notna().astype(float)
                wpn += wt * cwp.fillna(0.0)
                impn += wt * cimp.fillna(0.0)
            tot_cw = sum(ch_w)
            s = num / den.replace(0.0, np.nan)
            wp = wpn / tot_cw if tot_cw > 0 else wpn
            imp = impn / tot_cw if tot_cw > 0 else impn

        node_scores[path_str], node_w_pres[path_str], node_imp_sh[path_str] = s, wp, imp
        rec = _stack_all(s).reset_index()
        rec.columns = ["year", "country_code", "score"]
        rec["weight_present"] = _stack_all(wp).values
        rec["imputed_share"] = _stack_all(imp).values
        rec["node_path"] = path_str
        node_records.append(rec)
        return s, wp, imp

    for tree_name in trees:
        eval_tree(tree_name)

    node_cols = ["country_code", "year", "node_path", "score", "weight_present", "imputed_share"]
    df_node_scores = (pd.concat(node_records, ignore_index=True)[node_cols]
                      if node_records else pd.DataFrame(columns=node_cols))

    if write_outputs:
        df_comp_scores.to_parquet(OUT_DIR / "component_scores.parquet", index=False)
        df_node_scores.to_parquet(OUT_DIR / "node_scores.parquet", index=False)
        df_rank_support.to_parquet(OUT_DIR / "rank_support.parquet", index=False)
        print("Engine complete! Outputs written to data/dalitest/out/.")
    return df_comp_scores, df_node_scores, df_rank_support

df_comp_scores, df_node_scores, df_rank_support = run_gauge_engine(
    df_master, trees_resolved, year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR, min_cross_section=MIN_CROSS_SECTION
)
```

    Engine complete! Outputs written to data/dalitest/out/.



```python
# 6c. [prep] Quality-Only Views & Empire Score Quality-Only (7 Intensity-Enabled Determinants)
def quality_only_scores(df_comp, trees):
    out = []
    for path, node, _ in iter_leaf_nodes(trees):
        if "size_share" not in node:
            continue
        w = {
            c["name"]: c.get("quality_weight", c["weight"])
            for c in node["components"]
            if c.get("kind") == "intensity"
        }
        w = {k: v for k, v in w.items() if v > 0}
        if not w:
            continue
        tot_w = sum(w.values())
        sub = df_comp[(df_comp["leaf_path"] == path) & df_comp["component_name"].isin(w) & df_comp["score"].notna()].copy()
        if sub.empty:
            continue
        sub["w"] = sub["component_name"].map(w)
        sub["ws"] = sub["score"] * sub["w"]
        sub["w_obs"] = sub["w"] * sub["observed"].astype(float)
        sub["w_imp"] = sub["w"] * sub["imputed"].astype(float)
        g = sub.groupby(["country_code", "year"], as_index=False).agg(
            ws=("ws", "sum"), w=("w", "sum"), w_obs=("w_obs", "sum"), w_imp=("w_imp", "sum")
        )
        g["score"] = g["ws"] / g["w"]
        g["weight_present"] = g["w_obs"] / tot_w
        g["imputed_share"] = g["w_imp"] / tot_w
        g["gauge_path"] = path
        out.append(g[["country_code", "year", "gauge_path", "score", "weight_present", "imputed_share"]])
    cols = ["country_code", "year", "gauge_path", "score", "weight_present", "imputed_share"]
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=cols)

def empire_quality_scores(df_qual):
    """Renormalised EMPIRE_RAW weights across all 7 intensity-enabled determinants (including ResQ; competitiveness excluded)."""
    q_dets = [
        "economic_output", "financial_center", "reserve_currency",
        "military", "innovation_and_technology", "trade", "education",
    ]
    q_weights = {f"strength_determinants/{k}": EMPIRE_RAW[k] for k in q_dets}
    tot_qw = sum(q_weights.values())
    sub = df_qual[df_qual["gauge_path"].isin(q_weights) & df_qual["score"].notna()].copy()
    if sub.empty:
        return pd.DataFrame(columns=["country_code", "year", "score", "weight_present", "imputed_share"])
    sub["w"] = sub["gauge_path"].map(q_weights)
    sub["ws"] = sub["score"] * sub["w"]
    sub["w_obs"] = sub["w"] * sub["weight_present"]
    sub["w_imp"] = sub["w"] * sub["imputed_share"]
    g = sub.groupby(["country_code", "year"], as_index=False).agg(
        ws=("ws", "sum"), w=("w", "sum"), w_obs=("w_obs", "sum"), w_imp=("w_imp", "sum")
    )
    g["score"] = g["ws"] / g["w"]
    g["weight_present"] = g["w_obs"] / tot_qw
    g["imputed_share"] = g["w_imp"] / tot_qw
    return g[["country_code", "year", "score", "weight_present", "imputed_share"]]

df_quality_scores = quality_only_scores(df_comp_scores, trees_resolved)
df_empire_quality = empire_quality_scores(df_quality_scores)
print("Empire Score Quality-only computed over 7 intensity-enabled determinants (ResQ included; EURO_AREA aggregated over non-NaN determinants).")

_resolved_kinded = [p for p, n, _ in iter_leaf_nodes(trees_resolved) if "size_share" in n]
_tot = df_node_scores[df_node_scores["node_path"].isin(_resolved_kinded)].rename(columns={"node_path": "gauge_path", "score": "total"})
df_views = _tot.merge(
    df_quality_scores.rename(columns={"score": "quality_only", "weight_present": "wp_quality", "imputed_share": "imp_quality"}),
    on=["country_code", "year", "gauge_path"], how="left",
)
_v = df_views[(df_views["year"] == TARGET_END_YEAR) & df_views["country_code"].isin(DALIO_24)].copy()
_v = _v.assign(gauge=_v["gauge_path"].str.split("/").str[-1])
print(f"Total vs Quality-only at {TARGET_END_YEAR} (Dalio-24), 0-100 percent ranks:")
display(_v.pivot_table(index="country_code", columns="gauge", values=["total", "quality_only"]).round(0))
```

    Empire Score Quality-only computed over 7 intensity-enabled determinants (ResQ included; EURO_AREA aggregated over non-NaN determinants).
    Total vs Quality-only at 2025 (Dalio-24), 0-100 percent ranks:



```csv
gauge.country_code,quality_only.economic_output,quality_only.education,quality_only.financial_center,quality_only.geology,quality_only.infrastructure_and_investment,quality_only.innovation_and_technology,quality_only.military,quality_only.reserve_currency,quality_only.trade,total.economic_output,total.education,total.financial_center,total.geology,total.infrastructure_and_investment,total.innovation_and_technology,total.military,total.reserve_currency,total.trade
ARG,55.0,62.0,43.0,69.0,47.0,61.0,43.0,72.0,38.0,80.0,75.0,48.0,81.0,66.0,73.0,58.0,73.0,82.0
AUS,86.0,91.0,95.0,86.0,76.0,92.0,93.0,98.0,75.0,90.0,88.0,95.0,91.0,84.0,92.0,76.0,98.0,91.0
BRA,46.0,59.0,89.0,86.0,50.0,70.0,57.0,76.0,33.0,84.0,77.0,84.0,92.0,72.0,81.0,67.0,79.0,91.0
CAN,85.0,90.0,97.0,84.0,73.0,90.0,88.0,96.0,79.0,92.0,88.0,97.0,91.0,84.0,93.0,75.0,98.0,94.0
CHE,97.0,90.0,95.0,56.0,90.0,95.0,88.0,98.0,98.0,89.0,80.0,95.0,57.0,89.0,94.0,72.0,98.0,94.0
CHN,51.0,67.0,96.0,47.0,93.0,92.0,74.0,92.0,42.0,88.0,84.0,97.0,73.0,96.0,95.0,93.0,98.0,100.0
DEU,87.0,90.0,91.0,54.0,75.0,96.0,95.0,NaN,84.0,95.0,91.0,94.0,69.0,86.0,97.0,79.0,NaN,99.0
ESP,80.0,66.0,92.0,60.0,75.0,81.0,87.0,NaN,73.0,91.0,77.0,93.0,71.0,84.0,87.0,75.0,NaN,93.0
FRA,84.0,85.0,89.0,63.0,69.0,93.0,90.0,NaN,76.0,94.0,88.0,92.0,76.0,82.0,95.0,96.0,NaN,97.0
GBR,84.0,91.0,93.0,58.0,65.0,93.0,93.0,98.0,79.0,93.0,92.0,96.0,70.0,80.0,96.0,97.0,99.0,97.0
IDN,36.0,33.0,88.0,83.0,75.0,61.0,32.0,75.0,27.0,82.0,56.0,77.0,90.0,84.0,73.0,60.0,76.0,88.0
IND,28.0,41.0,98.0,46.0,79.0,73.0,37.0,75.0,16.0,81.0,61.0,90.0,72.0,88.0,83.0,83.0,79.0,95.0
ITA,82.0,63.0,87.0,46.0,70.0,87.0,87.0,NaN,73.0,92.0,76.0,90.0,63.0,81.0,91.0,76.0,NaN,96.0
JPN,79.0,85.0,97.0,39.0,85.0,96.0,81.0,97.0,63.0,94.0,89.0,98.0,62.0,91.0,97.0,74.0,99.0,98.0
KOR,84.0,92.0,98.0,40.0,93.0,99.0,89.0,76.0,77.0,92.0,89.0,96.0,56.0,95.0,99.0,76.0,77.0,97.0
MEX,49.0,48.0,76.0,62.0,57.0,46.0,51.0,78.0,57.0,84.0,70.0,76.0,78.0,75.0,66.0,64.0,79.0,95.0
NLD,93.0,88.0,92.0,73.0,78.0,93.0,96.0,NaN,96.0,90.0,84.0,94.0,64.0,84.0,94.0,77.0,NaN,98.0
RUS,74.0,70.0,79.0,67.0,67.0,81.0,94.0,73.0,43.0,93.0,81.0,83.0,83.0,81.0,87.0,98.0,75.0,92.0
SAU,88.0,68.0,91.0,62.0,89.0,75.0,98.0,74.0,67.0,92.0,78.0,86.0,65.0,91.0,81.0,79.0,75.0,90.0
SGP,100.0,79.0,91.0,41.0,85.0,96.0,99.0,81.0,100.0,90.0,68.0,92.0,35.0,87.0,94.0,77.0,80.0,96.0
TUR,70.0,55.0,74.0,49.0,85.0,84.0,79.0,76.0,53.0,90.0,66.0,80.0,68.0,91.0,88.0,73.0,78.0,89.0
USA,95.0,91.0,98.0,70.0,68.0,96.0,98.0,99.0,67.0,98.0,95.0,99.0,85.0,84.0,98.0,99.0,100.0,100.0
ZAF,34.0,54.0,94.0,78.0,46.0,53.0,31.0,80.0,36.0,74.0,72.0,85.0,81.0,64.0,67.0,55.0,78.0,84.0
```




```python
# 7a. [prep] Appendix Audit Ledger, Pruned Gap Provenance & Diagnostic QA Reports
from IPython.display import display
from scipy.stats import spearmanr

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
    ("EMDAT", "Natural disaster mortality (EM-DAT 5y avg)", "EM-DAT / OWID", 133),
    ("GFP", "Global Firepower Index", "Global Firepower", 132),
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
    ("W21", "Working-age population growth, 10y fwd", "World Bank", 148),
]

SOURCE_REASON = {21: "OWNER_SKIP", 22: "OWNER_SKIP"}

# Provenance preserved for static gaps and discontinued items pruned from live GAUGE_TREE (FRD §9)
PRUNED_GAP_PROVENANCE = {
    4: ("gap", "OWNER_SKIP"),
    6: ("gap", "PROPRIETARY"),
    11: ("gap", "MANUAL_DOWNLOAD"),
    12: ("dropped", "DISCONTINUED"),
    14: ("gap", "HEAVY"),
    19: ("dropped", "DISCONTINUED"),
    23: ("gap", "HEAVY"),
    34: ("gap", "NO_PUBLIC_ROUTE"),
    44: ("dropped", "DISCONTINUED"),
    45: ("gap", "HEAVY"),
    47: ("dropped", "DISCONTINUED"),
    50: ("dropped", "DISCONTINUED"),
    55: ("dropped", "DISCONTINUED"),
    56: ("dropped", "DISCONTINUED"),
    64: ("gap", "MANUAL_DOWNLOAD"),
    "WVS": ("gap", "MANUAL_DOWNLOAD"),
    "GEM": ("gap", "MANUAL_DOWNLOAD"),
    "GFCI": ("gap", "NO_PUBLIC_ROUTE"),
    "VACATION": ("gap", "NO_PUBLIC_ROUTE"),
    "WAGE": ("dropped", "NO_PUBLIC_ROUTE"),
    "RATING": ("gap", "PROPRIETARY"),
    "DEBT_FOR": ("gap", "NO_PUBLIC_ROUTE"),
    "VC": ("gap", "PROPRIETARY"),
    "INFRA": ("gap", "PROPRIETARY"),
    "WIPO_GII": ("gap", "PROBED_FAILED"),
    "ILO_CB": ("dropped", "DISCONTINUED"),
    "ILO_MINW": ("dropped", "LOW_COVERAGE"),
    "COVID": ("dropped", "DISCONTINUED"),
    "GFP": ("gap", "OWNER_SKIP"),
    "RETIRE": ("dropped", "LOW_COVERAGE"),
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
    "governance_rule_of_law: WGI government effectiveness, regulatory quality": "no Appendix counterpart (moved GE.EST to productivity_gauge/culture/bureaucracy)",
    "internal_conflict: WGI political stability (PV.EST)": "no Appendix counterpart",
    "geology: OWID oil, gas, coal production": "uncited sources; EIA total energy production covers 'energy production'",
    "economic_output: nominal GDP and nominal GDP per capita": "Appendix specifies GDP 'adjusted for price differences'",
    "financial_center: domestic credit to private sector": "not cited as a financial-center measure",
    "capital_stock_growth: perpetual-inventory alternative": "no builder and not cited",
    "education_cost_quality_adj & labor_productivity_cost_adj: linear cost_proxy": "replaced by log-OLS residualization against ln(NGDPDPC)",
}

# --- Agreement check: HDR.MYS / HDR.EYS vs BAR.SCHL.25UP ---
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
        print(f"Agreement {_hdr_code} vs BAR.SCHL.25UP -> " + (", ".join(ag_strs) or "insufficient overlap"))

# --- Audit Ledger (checks live consumers first, then PRUNED_GAP_PROVENANCE, then NO_CONSUMER) ---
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
            for _i in _c["alts"]:
                for _cite in _c["cites"]:
                    _consumers[_cite].append((_lp, _c))

def build_ledger():
    rows = []
    for sid, indicator, source, page in APPENDIX_SOURCES:
        cons = _consumers.get(sid, [])
        if cons:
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
                    status, reason = "gap", "NO_PUBLIC_ROUTE"
                used_codes = sorted({a.code for _, c in cons for a in c["alts"] if a.code in _cov_stats.index})
        elif sid in PRUNED_GAP_PROVENANCE:
            status, reason = PRUNED_GAP_PROVENANCE[sid]
            used_codes = []
        else:
            status, reason = "skipped", SOURCE_REASON.get(sid, "NO_CONSUMER")
            used_codes = []

        rows.append({
            "id": sid, "indicator": indicator, "source": source, "page": page,
            "components": len({(lp, c["name"]) for lp, c in cons}),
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

# 1. Series health (df_cov + S-2)
_src_map = df_full.groupby("indicator_code")["source"].first().to_dict()
_proj_map = df_full.groupby("indicator_code")["is_projection"].any().to_dict()
_deg_map = df_full.groupby("indicator_code")["value"].nunique().lt(5).to_dict()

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

# 3. Dead candidates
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
                    "dead": not rep,
                })
df_alt_cov = pd.DataFrame(cov_rows)
show("3. Dead candidates (in live tree, 0 rows)", df_alt_cov[df_alt_cov["dead"]], None)

# 4. Effective-weights tree export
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
            "alts": " > ".join(f"{a.code}[{a.tier[:3]},{a.direction:+d}]" for a in _c["alts"]),
        })
df_eff = pd.DataFrame(eff_rows)
show("4. Tree export / effective weights", df_eff, 25)

# 5. Direction map (ambiguous signs)
dir_rows = []
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for a in _c["alts"]:
                amb = any(k in a.code for k in ["CPI", "PCPIPCH", "INFLATION", "CBPOL", "REAL_POLICY", "TRFT", "TOTL.GD.ZS", "EPL", "COLLECTIVE"])
                dir_rows.append({"code": a.code, "leaf_path": _lp, "direction": a.direction, "ambiguous": amb, "tier": a.tier})
df_dir = pd.DataFrame(dir_rows).drop_duplicates(["code", "leaf_path"])
show("5. Direction map: ambiguous signs", df_dir[df_dir["ambiguous"]], None)

# 6. Agreement between alternatives (direction-signed)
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

    Agreement HDR.MYS vs BAR.SCHL.25UP -> 2000: rho=0.954 (n=143), 2005: rho=0.961 (n=143), 2010: rho=0.969 (n=143)
    Agreement HDR.EYS vs BAR.SCHL.25UP -> 2000: rho=0.819 (n=142), 2005: rho=0.830 (n=143), 2010: rho=0.821 (n=143)
    Ledger status counts: {'live': 59, 'gap': 16, 'skipped': 10, 'substitute': 9, 'proxy': 6, 'dropped': 6}
    Ledger reasons: {'NO_CONSUMER': 8, 'NO_PUBLIC_ROUTE': 5, 'OWNER_SKIP': 4, 'PROPRIETARY': 4, 'DISCONTINUED': 4, 'MANUAL_DOWNLOAD': 3, 'HEAVY': 3, 'LOW_COVERAGE': 1}



```csv
,id,indicator,source,page,components,codes_with_data,n_countries,latest_year,status,reason
0,1,Access to essential health services,Social Progress Imperative,183,1,SH.UHC.SRVS.CV.XD,195,2023.0,substitute,
1,2,Aerospace and defense sector returns,Thomson Reuters,183,0,,0,NaN,skipped,NO_CONSUMER
2,3,"Agriculture, forestry, fishing value added",WDI,183,0,,0,NaN,skipped,NO_CONSUMER
3,4,"AI: new companies, patents, citations",CSET,183,0,,0,NaN,gap,OWNER_SKIP
4,5,Banking claims by currency and source country,BIS,183,1,BIS.LBS.CROSSBORDER_CLAIMS,48,2025.0,live,
...,...,...,...,...,...,...,...,...,...,...
101,W17,Researchers,WDI,179,1,SP.POP.SCIE.RD.P6,145,2024.0,live,
102,W18,New trademark creation,WDI,179,1,DERIVED.PER_CAPITA.IP_TMK_RSCT,161,2024.0,live,
103,W19,Transfer payments to households,WDI,181,2,GC.XPN.TRFT.ZS,154,2024.0,live,
104,W20,Government outlays,WDI,181,1,GC.XPN.TOTL.GD.ZS,161,2024.0,live,
105,W21,"Working-age population growth, 10y fwd",World Bank,148,1,DERIVED.WORKING_AGE_GROWTH_FWD10,216,2025.0,live,
```



    === 1. Series health (df_cov + S-2) (243 rows) ===



```csv
,gauge,indicator_code,source,n_eligible,n_countries,eligible_cov_%,weighted_cov_%,weighted_recent_%,latest_actual_year,rankable_recent,flagged,screen_reason,degenerate,has_projection
29,acts_of_nature,DERIVED.EMDAT_DISASTER_MORT_5Y_PC,DERIVED,250,203,81.2,94.61,94.61,2025,True,False,,False,False
141,acts_of_nature,NDGAIN.READINESS,ND-GAIN,250,192,76.8,91.54,91.54,2024,True,False,,False,False
142,acts_of_nature,NDGAIN.VULNERABILITY,ND-GAIN,250,190,76.0,91.54,91.54,2024,True,False,,False,False
150,economic_output,NY.GDP.MKTP.PP.KD,WB-WDI,250,199,79.6,97.45,97.45,2025,True,False,,False,False
152,economic_output,NY.GDP.PCAP.PP.KD,WB-WDI,250,199,79.6,97.45,97.45,2025,True,False,,False,False
...,...,...,...,...,...,...,...,...,...,...,...,...,...,...
233,wealth_values_gap,VDEM.v2xeg_eqdr,VDEM,250,176,70.4,94.63,94.63,2025,True,False,,False,False
164,wealth_values_gap,PIP.DECILE10,WB-PIP,250,172,68.8,89.38,63.00,2025,True,False,,False,False
165,wealth_values_gap,PIP.GINI,WB-PIP,250,172,68.8,89.38,63.00,2025,True,False,,False,False
189,wealth_values_gap,SI.DST.10TH.10,WB-WDI,250,171,68.4,87.68,63.00,2025,True,False,,False,False
190,wealth_values_gap,SI.POV.GINI,WB-WDI,250,171,68.4,87.68,63.00,2025,True,False,,False,False
```



    2. Registry status counts: {'wired': 132, 'stand_in': 41, 'derived_input': 38, 'carried': 3}
    === 3. Dead candidates (in live tree, 0 rows) (0 rows) ===



```csv
,leaf,component,alt_index,code,tier,countries,weighted_cov_%,dead
```



    === 4. Tree export / effective weights (140 rows) ===



```csv
,gauge,leaf_path,component,kind,basis,page,cites,nominal_weight,effective_weight,effective_provenance,resolved_code,resolved_tier,state,alts
0,health_index,health_index,life_expectancy,,appendix,136,[W01],0.300000,0.300000,appendix,SP.DYN.LE00.IN,exact,live,"SP.DYN.LE00.IN[exa,+1]"
1,health_index,health_index,food_insecurity,,appendix,136,[43],0.150000,0.150000,appendix,SN.ITK.DEFC.ZS,exact,live,"SN.ITK.DEFC.ZS[exa,-1] > SN.ITK.MSFI.ZS[pro,-1]"
2,health_index,health_index,essential_health_services,,appendix,136,[1],0.150000,0.150000,appendix,SH.UHC.SRVS.CV.XD,substitute_source,live,"SH.UHC.SRVS.CV.XD[sub,+1]"
3,health_index,health_index,child_mortality,,appendix,136,[8],0.100000,0.100000,appendix,SH.DYN.MORT,substitute_source,live,"SH.DYN.MORT[sub,-1]"
4,health_index,health_index,homicide,,appendix,136,[27],0.075000,0.075000,appendix,VC.IHR.PSRC.P5,substitute_source,live,"VC.IHR.PSRC.P5[sub,-1]"
5,health_index,health_index,displaced_population,,appendix,136,[41],0.075000,0.075000,appendix,UNHCR.DISPLACED_PCT_POP,substitute_source,live,"UNHCR.DISPLACED_PCT_POP[sub,-1]"
6,health_index,health_index,air_pollution,,appendix,136,[39],0.050000,0.050000,appendix,EN.ATM.PM25.MC.M3,substitute_source,live,"EN.ATM.PM25.MC.M3[sub,-1]"
7,health_index,health_index,safely_managed_drinking_water,,appendix,136,[42],0.050000,0.050000,appendix,SH.H2O.SMDW.ZS,exact,live,"SH.H2O.SMDW.ZS[exa,+1] > SH.H2O.BASW.ZS[pro,+1]"
8,health_index,health_index,basic_sanitation,,appendix,136,[W02],0.050000,0.050000,appendix,SH.STA.BASS.ZS,exact,live,"SH.STA.BASS.ZS[exa,+1] > SH.STA.SMSS.ZS[pro,+1]"
9,happiness_index,happiness_index,life_satisfaction,,appendix,136,"[WHR_AFF, W03]",1.000000,1.000000,appendix,WHR.LIFE_LADDER,exact,live,"WHR.LIFE_LADDER[exa,+1] > WHR.CANTRIL_LADDER[s..."
10,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,quality,,appendix_concept,162,[29],0.500000,0.087500,heuristic,DERIVED.PISA_MEAN,exact,live,"DERIVED.PISA_MEAN[exa,+1] > HD.HCI.HLOS[pro,+1..."
11,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,attainment,,appendix,162,[16],0.500000,0.087500,heuristic,HDR.MYS,substitute_source,live,"BAR.SCHL.25UP[exa,+1] > HDR.MYS[sub,+1] > HDR...."
12,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,output_per_worker,,appendix,165,[48],1.000000,0.175000,heuristic,PWT.RGDPO_PER_WORKER,exact,live,"PWT.RGDPO_PER_WORKER[exa,+1] > SL.GDP.PCAP.EM...."
13,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,avg_hours,,appendix,158,[28],0.666667,0.116667,appendix,ILO.HOURS_WEEKLY_MALE,exact,live,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEK..."
14,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,dependency_ratio_10y_fwd_change,,appendix,158,[W04],0.333333,0.058333,appendix,DERIVED.DEPENDENCY_RATIO_CHG_FWD10,exact,live,"DERIVED.DEPENDENCY_RATIO_CHG_FWD10[exa,-1]"
15,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,investment_pct_gdp,,appendix,158,[W05],0.176136,0.030824,appendix,NE.GDI.FTOT.ZS,exact,live,"NE.GDI.FTOT.ZS[exa,+1] > IMF.NID_NGDP[pro,+1] ..."
16,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,household_savings_rate,,appendix,158,[OECD_SAV],0.176136,0.030824,appendix,OECD.HH_SAVINGS_RATE,exact,live,"OECD.HH_SAVINGS_RATE[exa,+1] > IMF.NGSD_NGDP[p..."
17,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,capital_productivity,,appendix,158,[W08],0.176136,0.030824,appendix,DERIVED.CAPITAL_PRODUCTIVITY,exact,live,"DERIVED.CAPITAL_PRODUCTIVITY[exa,+1]"
18,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,capital_stock_growth,,appendix,158,[W09],0.176136,0.030824,appendix,PWT.RKNA_GROWTH,exact,live,"PWT.RKNA_GROWTH[exa,+1]"
19,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,income_volatility,,appendix,158,"[49, W06]",0.147727,0.025852,appendix,DERIVED.GDP_GROWTH_VOL10,exact,live,"DERIVED.GDP_GROWTH_VOL10[exa,-1]"
20,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_ge...,inflation_volatility,,appendix,158,[W07],0.147727,0.025852,appendix,DERIVED.INFLATION_VOL10,exact,live,"DERIVED.INFLATION_VOL10[exa,-1]"
21,productivity_gauge,productivity_gauge/culture/corruption,transparency_index,,appendix,171,[W10],0.500000,0.025000,appendix,TI.CPI,exact,live,"TI.CPI[exa,+1] > CC.EST[pro,+1]"
22,productivity_gauge,productivity_gauge/culture/corruption,surveys_diversion_funds,,appendix_concept,171,"[46, W11]",0.166667,0.008333,heuristic,VDEM.v2exthftps,exact,live,"VDEM.v2exthftps[exa,+1] > VDEM.v2x_pubcorr[pro..."
23,productivity_gauge,productivity_gauge/culture/corruption,surveys_irregular_payments,,appendix_concept,171,"[46, W12]",0.166667,0.008333,heuristic,VDEM.v2excrptps,exact,live,"VDEM.v2excrptps[exa,+1] > VDEM.v2x_execorr[pro..."
24,productivity_gauge,productivity_gauge/culture/corruption,surveys_favoritism,,appendix_concept,171,"[51, W13]",0.166667,0.008333,heuristic,VDEM.v2clrspct,exact,live,"VDEM.v2clrspct[exa,+1] > GE.EST[pro,+1]"
```



    === 5. Direction map: ambiguous signs (15 rows) ===



```csv
,code,leaf_path,direction,ambiguous,tier
39,DERIVED.INFLATION_VOL10,productivity_gauge/what_you_pay_vs_what_you_ge...,-1,True,exact
40,TI.CPI,productivity_gauge/culture/corruption,1,True,exact
73,GC.XPN.TRFT.ZS,productivity_gauge/culture/self_sufficiency,-1,True,exact
74,GC.XPN.TOTL.GD.ZS,productivity_gauge/culture/self_sufficiency,-1,True,exact
76,OECD.EPL,productivity_gauge/culture/self_sufficiency,-1,True,exact
80,GC.DOD.TOTL.GD.ZS,indebtedness_gauge/debt_levels_and_flow,-1,True,substitute_source
86,GC.NLD.TOTL.GD.ZS,indebtedness_gauge/debt_levels_and_flow,1,True,substitute_source
95,BIS.CBPOL.POLICY_RATE_END,indebtedness_gauge/monetary_policy,-1,True,exact
96,BIS.CBPOL.POLICY_RATE_AVG,indebtedness_gauge/monetary_policy,-1,True,substitute_source
97,DERIVED.REAL_POLICY_RATE,indebtedness_gauge/monetary_policy,-1,True,exact
98,IMF.PCPIPCH,indebtedness_gauge/monetary_policy,-1,True,exact
99,FP.CPI.TOTL.ZG,indebtedness_gauge/monetary_policy,-1,True,substitute_source
146,SE.XPD.TOTL.GD.ZS,strength_determinants/education,1,True,exact
166,OECD.EPL,resource_allocation_efficiency,-1,True,exact
182,GC.XPN.TRFT.ZS,character_determination_civility,-1,True,exact
```



    === 6. Agreement between alternatives (direction-signed) (99 rows) ===



```csv
,leaf_path,component,alt_1,alt_2,overlap,target_overlap,spearman_global,spearman_target
0,health_index,food_insecurity,SN.ITK.DEFC.ZS(-1),SN.ITK.MSFI.ZS(-1),1197,695,0.849,0.695
1,health_index,safely_managed_drinking_water,SH.H2O.SMDW.ZS(+1),SH.H2O.BASW.ZS(+1),3716,2092,0.880,0.875
2,health_index,basic_sanitation,SH.STA.BASS.ZS(+1),SH.STA.SMSS.ZS(+1),3569,2068,0.806,0.726
3,happiness_index,life_satisfaction,WHR.LIFE_LADDER(+1),WHR.CANTRIL_LADDER(+1),2089,1257,1.000,1.000
4,productivity_gauge/what_you_pay_vs_what_you_ge...,quality,DERIVED.PISA_MEAN(+1),HD.HCI.HLOS(+1),75,66,0.872,0.842
...,...,...,...,...,...,...,...,...
94,wealth_values_gap,gini,SI.POV.GINI(-1),PIP.GINI(-1),2434,1811,0.990,0.988
95,wealth_values_gap,top10_income,WID.TOP10_INCOME(-1),SI.DST.10TH.10(-1),2416,1810,0.849,0.856
96,wealth_values_gap,top10_income,WID.TOP10_INCOME(-1),PIP.DECILE10(-1),2436,1826,0.841,0.846
97,wealth_values_gap,top10_income,SI.DST.10TH.10(-1),PIP.DECILE10(-1),2434,1811,0.993,0.991
98,wealth_values_gap,polarization,VDEM.v2cacamps(-1),VDEM.v2smpolsoc(+1),4561,2417,0.681,0.659
```



    === 7. Resolution table (S-3) (140 rows) ===



```csv
,gauge,leaf_path,component,kind,nominal_weight,resolved_code,resolved_tier,state,reason,rejected
0,health_index,health_index,life_expectancy,,0.300000,SP.DYN.LE00.IN,exact,live,,
1,health_index,health_index,food_insecurity,,0.150000,SN.ITK.DEFC.ZS,exact,live,,
2,health_index,health_index,essential_health_services,,0.150000,SH.UHC.SRVS.CV.XD,substitute_source,live,,
3,health_index,health_index,child_mortality,,0.100000,SH.DYN.MORT,substitute_source,live,,
4,health_index,health_index,homicide,,0.075000,VC.IHR.PSRC.P5,substitute_source,live,,
...,...,...,...,...,...,...,...,...,...,...
135,wealth_values_gap,wealth_values_gap,top10_income,,0.142857,WID.TOP10_INCOME,exact,live,,
136,wealth_values_gap,wealth_values_gap,top1_wealth,,0.142857,WID.TOP1_WEALTH,exact,live,,
137,wealth_values_gap,wealth_values_gap,top10_wealth,,0.142857,WID.TOP10_WEALTH,exact,live,,
138,wealth_values_gap,wealth_values_gap,equal_distribution_resources,,0.142857,VDEM.v2xeg_eqdr,proxy_concept,live,,
139,wealth_values_gap,wealth_values_gap,polarization,,0.142857,VDEM.v2cacamps,proxy_concept,live,,
```




```python
# 7b. [prep] Validation Suite (V-1..V-5, Appendix D Parity, Invariant Checks & Provenance Summary)
HIST_ASOF_YEAR = 2023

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

# --- V-1: Structural, Weight, Invariant & Data Sanity Checks ---
print("=== V-1 STRUCTURAL, INVARIANT & WEIGHT CHECKS ===")
unresolved = [(lp, comps["reference"]) for lp, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES)
              if isinstance(comps, dict) and resolve_ref(comps["reference"], RAY_DALIO_GAUGE_TREES) is None]
print(f"{'OK' if not unresolved else 'WARN'}: Unresolved @references: {unresolved or 'none'}")

_cite_ids = {s[0] for s in APPENDIX_SOURCES}
bad_cites = [(c["name"], i) for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list)
             for c in comps for i in c["cites"] if i not in _cite_ids]
print(f"{'OK' if not bad_cites else 'WARN'}: Unresolved cites in APPENDIX_SOURCES: {bad_cites or 'none'}")

bad_meta = [(lp, c["name"]) for lp, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list)
            for c in comps if c.get("basis") not in {"appendix", "appendix_concept", "appendix_source"} or not isinstance(c.get("page"), int)]
print(f"{'OK' if not bad_meta else 'WARN'}: Components missing valid basis/page: {bad_meta or 'none'}")

for yr_chk in sorted({HIST_ASOF_YEAR, TARGET_END_YEAR}):
    empty_mapped = [g for g, p in APPENDIX_GAUGE_MAP.items() if p is not None and
                    df_node_scores[(df_node_scores["node_path"] == p) & (df_node_scores["year"] == yr_chk) & df_node_scores["score"].notna()].empty]
    print(f"{'OK' if not empty_mapped else 'WARN'}: APPENDIX_GAUGE_MAP nodes with 0 scores at {yr_chk}: {empty_mapped or 'none'}")

# Invariant checks (FRD §10)
_non_live = df_resolution[df_resolution["state"] != "live"]
print(f"{'OK' if _non_live.empty else 'WARN'}: Non-live S-3 components (dead/dropped): {len(_non_live)}")

_proj_leaks = int((df_node_scores["year"] >= PROJ_FROM).sum())
print(f"{'OK' if _proj_leaks == 0 else 'WARN'}: Scored rows with year >= PROJ_FROM ({PROJ_FROM}): {_proj_leaks}")

_live_codes = set(df_resolution.loc[df_resolution["state"] == "live", "resolved_code"])
_stale_live = df_screen[(df_screen["indicator_code"].isin(_live_codes)) & (df_screen["latest_actual_year"] < STALE_BEFORE)]
print(f"{'OK' if _stale_live.empty else 'WARN'}: Live series with latest_actual_year < STALE_BEFORE ({STALE_BEFORE}): {list(_stale_live['indicator_code']) or 'none'}")

_eur_res_scored = df_comp_scores[
    df_comp_scores["leaf_path"].eq("strength_determinants/reserve_currency")
    & df_comp_scores["country_code"].isin(EURO_AREA)
    & df_comp_scores["score"].notna()
]
print(f"{'OK' if _eur_res_scored.empty else 'WARN'}: EURO_AREA scored rows in reserve_currency (must be 0 / NaN post-KNN): {len(_eur_res_scored)}")

_non_eur_res = df_comp_scores[
    df_comp_scores["leaf_path"].eq("strength_determinants/reserve_currency")
    & df_comp_scores["country_code"].isin(["BRA", "IND", "ZAF", "ARG"])
    & (df_comp_scores["year"] == TARGET_END_YEAR)
    & df_comp_scores["score"].notna()
]
print(f"{'OK' if not _non_eur_res.empty else 'WARN'}: Non-Eurozone non-issuers scored in reserve_currency at {TARGET_END_YEAR}: {len(_non_eur_res)} rows")

_ll_lsci = df_comp_scores[
    (df_comp_scores["code"] == "UNCTAD.LSCI")
    & df_comp_scores["country_code"].isin(LANDLOCKED)
    & df_comp_scores["score"].notna()
]
print(f"{'OK' if _ll_lsci.empty else 'WARN'}: LANDLOCKED scored rows for UNCTAD.LSCI (must be 0 / NaN post-KNN): {len(_ll_lsci)}")

_qw_bad = [
    (lp, round(sum(c["quality_weight"] for c in node["components"] if c.get("kind") == "intensity"), 4))
    for lp, node, _ in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES)
    if "size_share" in node and abs(sum(c["quality_weight"] for c in node["components"] if c.get("kind") == "intensity") - 1.0) > 1e-3
]
print(f"{'OK' if not _qw_bad else 'WARN'}: Kinded leaves with quality_weight sum != 1.0: {_qw_bad or 'none'}")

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
_edu_cost = [c["name"] for c in RAY_DALIO_GAUGE_TREES["productivity_gauge"]["children"]["what_you_pay_vs_what_you_get"]["children"]["education_cost_quality_adj"]["components"] if c["name"] == "cost_proxy"]
_lab_cost = [c["name"] for c in RAY_DALIO_GAUGE_TREES["productivity_gauge"]["children"]["what_you_pay_vs_what_you_get"]["children"]["labor_productivity_cost_adj"]["components"] if c["name"] == "cost_proxy"]
if _edu_cost or _lab_cost:
    excl_hits.append("linear_cost_proxy_present")
print(f"{'OK' if not excl_hits else 'WARN'}: Overlap with EXCLUDED_COMPONENTS: {excl_hits or 'none'}")

# Updated Weight Locks for Pruned Live GAUGE_TREE
APPENDIX_WEIGHTS = {
    "health_index": {"life_expectancy": 0.30, "food_insecurity": 0.15, "essential_health_services": 0.15, "child_mortality": 0.10,
                     "homicide": 0.075, "displaced_population": 0.075, "air_pollution": 0.05, "safely_managed_drinking_water": 0.05, "basic_sanitation": 0.05},
    "future_growth": {"working_age_growth": 0.25, "growth_per_worker": 0.75},
    "future_growth/growth_per_worker": {"productivity_impact": 0.65, "indebtedness_impact": 0.35},
    "productivity_gauge": {"what_you_pay_vs_what_you_get": 0.70, "culture": 0.30},
    "productivity_gauge/what_you_pay_vs_what_you_get": {"education_cost_quality_adj": 0.25, "labor_productivity_cost_adj": 0.25,
                                                        "working_hard": 0.25, "investing": 0.25},
    "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj": {"quality": 0.50, "attainment": 0.50},
    "productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj": {"output_per_worker": 1.00},
    "productivity_gauge/what_you_pay_vs_what_you_get/working_hard": {"avg_hours": 2/3, "dependency_ratio_10y_fwd_change": 1/3},
    "productivity_gauge/what_you_pay_vs_what_you_get/investing": {"investment_pct_gdp": 3.1, "household_savings_rate": 3.1, "capital_productivity": 3.1,
                                                                  "capital_stock_growth": 3.1, "income_volatility": 2.6, "inflation_volatility": 2.6},
    "productivity_gauge/culture": {"corruption": 1/6, "bureaucracy": 1/6, "rule_of_law": 1/6,
                                   "savoring_life_vs_achieving": 1/6, "innovation": 1/6, "self_sufficiency": 1/6},
    "productivity_gauge/culture/corruption": {"transparency_index": 0.5, "surveys_diversion_funds": 1/6,
                                              "surveys_irregular_payments": 1/6, "surveys_favoritism": 1/6},
    "productivity_gauge/culture/savoring_life_vs_achieving": {"observed_outcomes": 1.0},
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

# Innovation 50/50 split check
_in_node = _get_node(RAY_DALIO_GAUGE_TREES, "productivity_gauge/culture/innovation")
_in_inp = sum(c["weight"] for c in _in_node["components"] if c["name"].startswith("inputs_"))
_in_out = sum(c["weight"] for c in _in_node["components"] if c["name"].startswith("outputs_"))
print(f"{'OK' if abs(_in_inp - 0.5) < 1e-4 and abs(_in_out - 0.5) < 1e-4 else 'WARN'}: culture/innovation 50/50 split: inputs={_in_inp:.4f}, outputs={_in_out:.4f}")
print("INFO: D15 Empire weights:", {k: round(v["weight"], 3) for k, v in RAY_DALIO_GAUGE_TREES["strength_determinants"]["children"].items()})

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

def _node_at(df_ns, path, yr=HIST_ASOF_YEAR):
    return df_ns[(df_ns["node_path"] == path) & (df_ns["year"] == yr)].set_index("country_code")["score"]

def _qual_at(df_qs, path, yr=HIST_ASOF_YEAR):
    return df_qs[(df_qs["gauge_path"] == path) & (df_qs["year"] == yr)].set_index("country_code")["score"]

def _build_val_table(df_ns, df_qs, df_emp_q, yr):
    _emp_df = df_ns[(df_ns["node_path"] == "strength_determinants") & (df_ns["year"] == yr)].set_index("country_code")
    _empQ_df = df_emp_q[df_emp_q["year"] == yr].set_index("country_code")
    val_specs = [
        ("p.135 Empire Total (empT)", _emp_df["score"], APPENDIX_REFERENCE["empT"], ""),
        ("p.135 Empire Quality (empQ)", _empQ_df["score"], APPENDIX_REFERENCE["empQ"], "7 tagged dets (incl. ResQ)"),
        ("p.135 Education Total (EduT)", _node_at(df_ns, "strength_determinants/education", yr), APPENDIX_REFERENCE["EduT"], ""),
        ("p.135 Education Quality (EduQ)", _qual_at(df_qs, "strength_determinants/education", yr), APPENDIX_REFERENCE["EduQ"], ""),
        ("p.135 Innovation Total (InnT)", _node_at(df_ns, "strength_determinants/innovation_and_technology", yr), APPENDIX_REFERENCE["InnT"], ""),
        ("p.135 Innovation Quality (InnQ)", _qual_at(df_qs, "strength_determinants/innovation_and_technology", yr), APPENDIX_REFERENCE["InnQ"], ""),
        ("p.135 Competitiveness Total (CmpT)", _node_at(df_ns, "strength_determinants/competitiveness", yr), APPENDIX_REFERENCE["CmpT"], "Total only"),
        ("p.135 Military Total (MilT)", _node_at(df_ns, "strength_determinants/military", yr), APPENDIX_REFERENCE["MilT"], ""),
        ("p.135 Military Quality (MilQ)", _qual_at(df_qs, "strength_determinants/military", yr), APPENDIX_REFERENCE["MilQ"], ""),
        ("p.135 Trade Total (TrdT)", _node_at(df_ns, "strength_determinants/trade", yr), APPENDIX_REFERENCE["TrdT"], "size_share=1.0"),
        ("p.135 Trade Quality (TrdQ)", _qual_at(df_qs, "strength_determinants/trade", yr), APPENDIX_REFERENCE["TrdQ"], ""),
        ("p.135 Economic Output Total (EcoT)", _node_at(df_ns, "strength_determinants/economic_output", yr), APPENDIX_REFERENCE["EcoT"], ""),
        ("p.135 Economic Output Quality (EcoQ)", _qual_at(df_qs, "strength_determinants/economic_output", yr), APPENDIX_REFERENCE["EcoQ"], ""),
        ("p.135 Financial Center Total (FinT)", _node_at(df_ns, "strength_determinants/financial_center", yr), APPENDIX_REFERENCE["FinT"], ""),
        ("p.135 Financial Center Quality (FinQ)", _qual_at(df_qs, "strength_determinants/financial_center", yr), APPENDIX_REFERENCE["FinQ"], ""),
        ("p.135 Reserve Currency Total (ResT)", _node_at(df_ns, "strength_determinants/reserve_currency", yr), APPENDIX_REFERENCE["ResT"], "size_share=1.0"),
        ("p.135 Reserve Currency Quality (ResQ)", _qual_at(df_qs, "strength_determinants/reserve_currency", yr), APPENDIX_REFERENCE["ResQ"], "share / NGDPD"),
        ("p.150 Productivity impact", _node_at(df_ns, "productivity_gauge", yr), APPENDIX_REFERENCE["p150_prod"], "Income-adjusted"),
        ("p.151 Indebtedness impact", _node_at(df_ns, "indebtedness_gauge", yr), APPENDIX_REFERENCE["p151_debt_ea"], "Fixed monetary signs"),
        ("p.159 What-you-pay-vs-get", _node_at(df_ns, "productivity_gauge/what_you_pay_vs_what_you_get", yr), APPENDIX_REFERENCE["p159_pay_get"], "Income-adjusted"),
        ("p.170 Culture impact", _node_at(df_ns, "productivity_gauge/culture", yr), APPENDIX_REFERENCE["p170_culture"], "Income-adjusted"),
        ("p.146 Real GDP growth (Future Growth)", _node_at(df_ns, "future_growth", yr), APPENDIX_REFERENCE["p146_gdp_ea"], "25% WA + 75% GPW"),
        ("p.149 Growth/worker (GPW)", _node_at(df_ns, "future_growth/growth_per_worker", yr), APPENDIX_REFERENCE["p149_gpw_ea"], "65% Prod + 35% Debt"),
        ("p.164 Edu cost-qual (log-OLS resid)", _node_at(df_ns, "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj", yr), APPENDIX_REFERENCE["p164_qual_neg_cost"], ""),
        ("p.165 Labor prod cost (log-OLS resid)", _node_at(df_ns, "productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj", yr), APPENDIX_REFERENCE["p165_prod_neg_cost"], ""),
        ("p.172 Culture: Corruption", _node_at(df_ns, "productivity_gauge/culture/corruption", yr), APPENDIX_REFERENCE["p172_corruption"], "OLS resid"),
        ("p.174 Culture: Bureaucracy", _node_at(df_ns, "productivity_gauge/culture/bureaucracy", yr), APPENDIX_REFERENCE["p174_bureaucracy"], "OLS resid"),
        ("p.176 Culture: Rule of Law", _node_at(df_ns, "productivity_gauge/culture/rule_of_law", yr), APPENDIX_REFERENCE["p176_rule_of_law"], "OLS resid"),
        ("p.178 Culture: Savoring vs Achieving", _node_at(df_ns, "productivity_gauge/culture/savoring_life_vs_achieving", yr), APPENDIX_REFERENCE["p178_savoring"], "OLS resid"),
        ("p.180 Culture: Innovation", _node_at(df_ns, "productivity_gauge/culture/innovation", yr), APPENDIX_REFERENCE["p180_innovation"], "OLS resid"),
        ("p.182 Culture: Self-Sufficiency", _node_at(df_ns, "productivity_gauge/culture/self_sufficiency", yr), APPENDIX_REFERENCE["p182_self_suff"], "OLS resid"),
    ]
    return pd.DataFrame([_spearman_row(lbl, s, r, nt) for lbl, s, r, nt in val_specs])

# Empire Score Sanity (HIST_ASOF_YEAR = 2023 & TARGET_END_YEAR)
for _yr in sorted({HIST_ASOF_YEAR, TARGET_END_YEAR}):
    _emp_df = df_node_scores[(df_node_scores["node_path"] == "strength_determinants") & (df_node_scores["year"] == _yr)].set_index("country_code")
    _empQ_df = df_empire_quality[df_empire_quality["year"] == _yr].set_index("country_code")
    print(f"\n=== V-1 EMPIRE SCORE SANITY ({_yr}) ===")
    for lbl, sr, ref in [
        ("Empire Total (all 23)", _emp_df["score"], APPENDIX_REFERENCE["empT"]),
        ("Empire Total (wp >= 0.6)", _emp_df.loc[_emp_df["weight_present"] >= 0.6, "score"], APPENDIX_REFERENCE["empT"]),
        ("Empire Quality (all 23)", _empQ_df["score"], APPENDIX_REFERENCE["empQ"]),
        ("Empire Quality (wp >= 0.6)", _empQ_df.loc[_empQ_df["weight_present"] >= 0.6, "score"], APPENDIX_REFERENCE["empQ"]),
    ]:
        r = _spearman_row(lbl, sr, ref)
        print(f"INFO: {r['comparison']}: rho={r['rho']} (n={r['n']}, {r['strength']})")

# V-2 & V-5 Validation Tables: 2023 (Appendix parity) and TARGET_END_YEAR
df_val_2023 = _build_val_table(df_node_scores, df_quality_scores, df_empire_quality, HIST_ASOF_YEAR)
df_val_cur = _build_val_table(df_node_scores, df_quality_scores, df_empire_quality, TARGET_END_YEAR)
df_val = df_val_2023.merge(
    df_val_cur[["comparison", "n", "rho", "strength"]].rename(
        columns={"n": f"n_{TARGET_END_YEAR}", "rho": f"rho_{TARGET_END_YEAR}", "strength": f"str_{TARGET_END_YEAR}"}
    ),
    on="comparison",
)
print(f"\n=== V-2 & V-5 APPENDIX D VALIDATION ({HIST_ASOF_YEAR} & {TARGET_END_YEAR}) ===")
display(df_val)

# --- V-3: Empire Score Sensitivities (HIST_ASOF_YEAR = 2023) ---
print(f"\n=== V-3 EMPIRE SCORE SENSITIVITIES ({HIST_ASOF_YEAR}) ===")
_emp_23 = df_node_scores[(df_node_scores["node_path"] == "strength_determinants") & (df_node_scores["year"] == HIST_ASOF_YEAR)].set_index("country_code")
_dets = list(EMPIRE_RAW.keys())
_det_mat = pd.concat([_node_at(df_node_scores, f"strength_determinants/{d}", HIST_ASOF_YEAR).rename(d) for d in _dets], axis=1)
_eq_emp = _det_mat.mean(axis=1)
_cmp_comp = pd.concat([
    _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get", HIST_ASOF_YEAR).rename("wyp"),
    _node_at(df_node_scores, "productivity_gauge/culture", HIST_ASOF_YEAR).rename("cul"),
    _node_at(df_node_scores, "infrastructure_and_investment", HIST_ASOF_YEAR).rename("inv"),
], axis=1).mean(axis=1)
display(pd.DataFrame([
    _spearman_row("Empire D15 weights vs empT", _emp_23["score"], APPENDIX_REFERENCE["empT"], f"n={len([c for c in DALIO_24 if c in _emp_23.index])}/23"),
    _spearman_row("Empire Equal 1/8 weights vs empT", _eq_emp, APPENDIX_REFERENCE["empT"], "Equal-weight sensitivity"),
    _spearman_row("Competitiveness only vs p.135 CmpT", _node_at(df_node_scores, "strength_determinants/competitiveness", HIST_ASOF_YEAR), APPENDIX_REFERENCE["CmpT"], "Tree mapping"),
    _spearman_row("Comp+Culture+Invest composite vs p.135 CmpT", _cmp_comp, APPENDIX_REFERENCE["CmpT"], "p.135 header sensitivity"),
]))

# --- V-4: Dalio-35 Validation Pass (min_cross_section=20, write_outputs=False) ---
print(f"\n=== V-4 DALIO-35 VALIDATION PASS ({HIST_ASOF_YEAR}) ===")
dalio35_universe = [c for c in DALIO_35 if c in UNIVERSE]
d35_comp, d35_node, _ = run_gauge_engine(
    df_master, trees_resolved, year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR,
    min_cross_section=20, universe=dalio35_universe, write_outputs=False,
)
d35_qual = quality_only_scores(d35_comp, trees_resolved)
d35_empQ = empire_quality_scores(d35_qual)

d35_specs = [
    ("p.135 empT", _node_at(d35_node, "strength_determinants", HIST_ASOF_YEAR), APPENDIX_REFERENCE["empT"]),
    ("p.135 empQ", d35_empQ[d35_empQ["year"] == HIST_ASOF_YEAR].set_index("country_code")["score"], APPENDIX_REFERENCE["empQ"]),
    ("p.135 EduT", _node_at(d35_node, "strength_determinants/education", HIST_ASOF_YEAR), APPENDIX_REFERENCE["EduT"]),
    ("p.135 EduQ", _qual_at(d35_qual, "strength_determinants/education", HIST_ASOF_YEAR), APPENDIX_REFERENCE["EduQ"]),
    ("p.135 InnT", _node_at(d35_node, "strength_determinants/innovation_and_technology", HIST_ASOF_YEAR), APPENDIX_REFERENCE["InnT"]),
    ("p.135 InnQ", _qual_at(d35_qual, "strength_determinants/innovation_and_technology", HIST_ASOF_YEAR), APPENDIX_REFERENCE["InnQ"]),
    ("p.135 CmpT", _node_at(d35_node, "strength_determinants/competitiveness", HIST_ASOF_YEAR), APPENDIX_REFERENCE["CmpT"]),
    ("p.135 MilT", _node_at(d35_node, "strength_determinants/military", HIST_ASOF_YEAR), APPENDIX_REFERENCE["MilT"]),
    ("p.135 MilQ", _qual_at(d35_qual, "strength_determinants/military", HIST_ASOF_YEAR), APPENDIX_REFERENCE["MilQ"]),
    ("p.135 TrdT", _node_at(d35_node, "strength_determinants/trade", HIST_ASOF_YEAR), APPENDIX_REFERENCE["TrdT"]),
    ("p.135 TrdQ", _qual_at(d35_qual, "strength_determinants/trade", HIST_ASOF_YEAR), APPENDIX_REFERENCE["TrdQ"]),
    ("p.135 EcoT", _node_at(d35_node, "strength_determinants/economic_output", HIST_ASOF_YEAR), APPENDIX_REFERENCE["EcoT"]),
    ("p.135 EcoQ", _qual_at(d35_qual, "strength_determinants/economic_output", HIST_ASOF_YEAR), APPENDIX_REFERENCE["EcoQ"]),
    ("p.135 FinT", _node_at(d35_node, "strength_determinants/financial_center", HIST_ASOF_YEAR), APPENDIX_REFERENCE["FinT"]),
    ("p.135 FinQ", _qual_at(d35_qual, "strength_determinants/financial_center", HIST_ASOF_YEAR), APPENDIX_REFERENCE["FinQ"]),
    ("p.135 ResT", _node_at(d35_node, "strength_determinants/reserve_currency", HIST_ASOF_YEAR), APPENDIX_REFERENCE["ResT"]),
    ("p.135 ResQ", _qual_at(d35_qual, "strength_determinants/reserve_currency", HIST_ASOF_YEAR), APPENDIX_REFERENCE["ResQ"]),
]
df_d35 = pd.DataFrame([_spearman_row(lbl, s, r) for lbl, s, r in d35_specs]).rename(
    columns={"n": "n_d35", "rho": "rho_d35", "strength": "str_d35"}
)
df_u250 = df_val_2023.iloc[:17][["comparison", "n", "rho", "strength"]].copy()
df_sbs = df_u250.merge(df_d35, left_index=True, right_index=True, suffixes=("_UNIVERSE", "_D35"))
display(df_sbs[["comparison_UNIVERSE", "n", "rho", "strength", "n_d35", "rho_d35", "str_d35"]])

# --- Provenance Distributions: weight_present vs imputed_share across DALIO_24, DALIO_35, UNIVERSE ---
print(f"\n=== PROVENANCE SUMMARY: weight_present vs imputed_share ({TARGET_END_YEAR}) ===")
_prov_nodes = [
    "strength_determinants", "productivity_gauge", "indebtedness_gauge",
    "future_growth", "health_index", "acts_of_nature", "internal_conflict",
]
_prov_rows = []
_ns_cur = df_node_scores[(df_node_scores["year"] == TARGET_END_YEAR) & (df_node_scores["node_path"].isin(_prov_nodes))]
_eq_cur = df_empire_quality[df_empire_quality["year"] == TARGET_END_YEAR].assign(node_path="empire_quality")
_prov_all = pd.concat([
    _ns_cur[["country_code", "node_path", "weight_present", "imputed_share"]],
    _eq_cur[["country_code", "node_path", "weight_present", "imputed_share"]],
], ignore_index=True)

for grp_name, grp_set in [("DALIO_24", set(DALIO_24)), ("DALIO_35", set(DALIO_35)), ("UNIVERSE", set(UNIVERSE))]:
    sub_g = _prov_all[_prov_all["country_code"].isin(grp_set)]
    for np_name, g in sub_g.groupby("node_path"):
        _prov_rows.append({
            "cohort": grp_name,
            "gauge": np_name,
            "n_countries": int(g["country_code"].nunique()),
            "wp_mean": round(float(g["weight_present"].mean()), 3),
            "wp_median": round(float(g["weight_present"].median()), 3),
            "wp_p10": round(float(g["weight_present"].quantile(0.10)), 3),
            "imp_mean": round(float(g["imputed_share"].mean()), 3),
            "imp_median": round(float(g["imputed_share"].median()), 3),
            "imp_p90": round(float(g["imputed_share"].quantile(0.90)), 3),
        })
display(pd.DataFrame(_prov_rows).sort_values(["cohort", "gauge"]))
```

    === V-1 STRUCTURAL, INVARIANT & WEIGHT CHECKS ===
    OK: Unresolved @references: none
    OK: Unresolved cites in APPENDIX_SOURCES: none
    OK: Components missing valid basis/page: none
    OK: APPENDIX_GAUGE_MAP nodes with 0 scores at 2023: none
    OK: APPENDIX_GAUGE_MAP nodes with 0 scores at 2025: none
    OK: Non-live S-3 components (dead/dropped): 0
    OK: Scored rows with year >= PROJ_FROM (2026): 0
    OK: Live series with latest_actual_year < STALE_BEFORE (2022): none
    OK: EURO_AREA scored rows in reserve_currency (must be 0 / NaN post-KNN): 0
    OK: Non-Eurozone non-issuers scored in reserve_currency at 2025: 24 rows
    OK: LANDLOCKED scored rows for UNCTAD.LSCI (must be 0 / NaN post-KNN): 0
    OK: Kinded leaves with quality_weight sum != 1.0: none
    OK: Overlap with EXCLUDED_COMPONENTS: none
    OK: Weight lock health_index: 9/9 matched, max_abs_diff=0.0000
    OK: Weight lock future_growth: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock future_growth/growth_per_worker: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get: 4/4 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj: 1/1 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/working_hard: 2/2 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/what_you_pay_vs_what_you_get/investing: 6/6 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture: 6/6 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/corruption: 4/4 matched, max_abs_diff=0.0000
    OK: Weight lock productivity_gauge/culture/savoring_life_vs_achieving: 1/1 matched, max_abs_diff=0.0000
    OK: Weight lock indebtedness_gauge: 2/2 matched, max_abs_diff=0.0000
    OK: culture/innovation 50/50 split: inputs=0.5000, outputs=0.5000
    INFO: D15 Empire weights: {'economic_output': 0.16, 'financial_center': 0.16, 'reserve_currency': 0.128, 'military': 0.128, 'innovation_and_technology': 0.128, 'trade': 0.106, 'education': 0.106, 'competitiveness': 0.085}
    
    === V-1 EMPIRE SCORE SANITY (2023) ===
    INFO: Empire Total (all 23): rho=0.793 (n=23, strong)
    INFO: Empire Total (wp >= 0.6): rho=0.793 (n=23, strong)
    INFO: Empire Quality (all 23): rho=0.973 (n=23, strong)
    INFO: Empire Quality (wp >= 0.6): rho=0.973 (n=23, strong)
    
    === V-1 EMPIRE SCORE SANITY (2025) ===
    INFO: Empire Total (all 23): rho=0.791 (n=23, strong)
    INFO: Empire Total (wp >= 0.6): rho=0.791 (n=23, strong)
    INFO: Empire Quality (all 23): rho=0.965 (n=23, strong)
    INFO: Empire Quality (wp >= 0.6): rho=0.965 (n=23, strong)
    
    === V-2 & V-5 APPENDIX D VALIDATION (2023 & 2025) ===



```csv
,comparison,n,rho,strength,note,n_2025,rho_2025,str_2025
0,p.135 Empire Total (empT),23,0.793,strong,,23,0.791,strong
1,p.135 Empire Quality (empQ),23,0.973,strong,7 tagged dets (incl. ResQ),23,0.965,strong
2,p.135 Education Total (EduT),23,0.798,strong,,23,0.818,strong
3,p.135 Education Quality (EduQ),23,0.952,strong,,23,0.952,strong
4,p.135 Innovation Total (InnT),23,0.949,strong,,23,0.960,strong
5,p.135 Innovation Quality (InnQ),23,0.924,strong,,23,0.930,strong
6,p.135 Competitiveness Total (CmpT),23,0.445,moderate,Total only,23,0.350,weak
7,p.135 Military Total (MilT),23,0.649,moderate,,23,0.634,moderate
8,p.135 Military Quality (MilQ),23,0.939,strong,,23,0.917,strong
9,p.135 Trade Total (TrdT),23,0.943,strong,size_share=1.0,23,0.946,strong
10,p.135 Trade Quality (TrdQ),23,0.964,strong,,23,0.979,strong
11,p.135 Economic Output Total (EcoT),23,0.359,weak,,23,0.381,weak
12,p.135 Economic Output Quality (EcoQ),23,0.990,strong,,23,0.988,strong
13,p.135 Financial Center Total (FinT),23,0.853,strong,,23,0.846,strong
14,p.135 Financial Center Quality (FinQ),23,0.636,moderate,,23,0.665,moderate
15,p.135 Reserve Currency Total (ResT),18,0.834,strong,size_share=1.0,18,0.816,strong
16,p.135 Reserve Currency Quality (ResQ),18,0.837,strong,share / NGDPD,18,0.820,strong
17,p.150 Productivity impact,35,0.303,weak,Income-adjusted,35,0.303,weak
18,p.151 Indebtedness impact,35,0.310,weak,Fixed monetary signs,35,-0.032,weak
19,p.159 What-you-pay-vs-get,35,0.262,weak,Income-adjusted,35,0.189,weak
20,p.170 Culture impact,35,0.419,moderate,Income-adjusted,35,0.409,moderate
21,p.146 Real GDP growth (Future Growth),35,0.489,moderate,25% WA + 75% GPW,35,0.410,moderate
22,p.149 Growth/worker (GPW),35,0.272,weak,65% Prod + 35% Debt,35,0.080,weak
23,p.164 Edu cost-qual (log-OLS resid),34,-0.464,weak,,34,-0.293,weak
24,p.165 Labor prod cost (log-OLS resid),35,0.279,weak,,35,-0.131,weak
25,p.172 Culture: Corruption,35,0.831,strong,OLS resid,35,0.850,strong
26,p.174 Culture: Bureaucracy,35,0.484,moderate,OLS resid,35,0.523,moderate
27,p.176 Culture: Rule of Law,35,0.233,weak,OLS resid,35,0.170,weak
28,p.178 Culture: Savoring vs Achieving,35,0.526,moderate,OLS resid,35,0.546,moderate
29,p.180 Culture: Innovation,35,0.729,strong,OLS resid,35,0.752,strong
30,p.182 Culture: Self-Sufficiency,35,0.845,strong,OLS resid,35,0.891,strong
```



    
    === V-3 EMPIRE SCORE SENSITIVITIES (2023) ===



```csv
,comparison,n,rho,strength,note
0,Empire D15 weights vs empT,23,0.793,strong,n=23/23
1,Empire Equal 1/8 weights vs empT,23,0.801,strong,Equal-weight sensitivity
2,Competitiveness only vs p.135 CmpT,23,0.445,moderate,Tree mapping
3,Comp+Culture+Invest composite vs p.135 CmpT,23,0.778,strong,p.135 header sensitivity
```



    
    === V-4 DALIO-35 VALIDATION PASS (2023) ===



```csv
,comparison_UNIVERSE,n,rho,strength,n_d35,rho_d35,str_d35
0,p.135 Empire Total (empT),23,0.793,strong,23,0.863,strong
1,p.135 Empire Quality (empQ),23,0.973,strong,23,0.973,strong
2,p.135 Education Total (EduT),23,0.798,strong,23,0.828,strong
3,p.135 Education Quality (EduQ),23,0.952,strong,23,0.933,strong
4,p.135 Innovation Total (InnT),23,0.949,strong,23,0.949,strong
5,p.135 Innovation Quality (InnQ),23,0.924,strong,23,0.927,strong
6,p.135 Competitiveness Total (CmpT),23,0.445,moderate,23,0.387,weak
7,p.135 Military Total (MilT),23,0.649,moderate,23,0.704,strong
8,p.135 Military Quality (MilQ),23,0.939,strong,23,0.939,strong
9,p.135 Trade Total (TrdT),23,0.943,strong,23,0.942,strong
10,p.135 Trade Quality (TrdQ),23,0.964,strong,23,0.964,strong
11,p.135 Economic Output Total (EcoT),23,0.359,weak,23,0.888,strong
12,p.135 Economic Output Quality (EcoQ),23,0.990,strong,23,0.990,strong
13,p.135 Financial Center Total (FinT),23,0.853,strong,23,0.842,strong
14,p.135 Financial Center Quality (FinQ),23,0.636,moderate,23,0.727,strong
15,p.135 Reserve Currency Total (ResT),18,0.834,strong,18,0.835,strong
16,p.135 Reserve Currency Quality (ResQ),18,0.837,strong,18,0.805,strong
```



    
    === PROVENANCE SUMMARY: weight_present vs imputed_share (2025) ===



```csv
,cohort,gauge,n_countries,wp_mean,wp_median,wp_p10,imp_mean,imp_median,imp_p90
0,DALIO_24,acts_of_nature,23,0.986,1.000,1.000,0.014,0.000,0.000
1,DALIO_24,empire_quality,23,0.923,0.961,0.721,0.047,0.019,0.157
2,DALIO_24,future_growth,23,0.933,0.912,0.890,0.067,0.087,0.110
3,DALIO_24,health_index,23,0.967,1.000,0.880,0.033,0.000,0.120
4,DALIO_24,indebtedness_gauge,23,0.889,0.938,0.667,0.111,0.062,0.333
5,DALIO_24,internal_conflict,23,0.887,1.000,0.600,0.113,0.000,0.400
6,DALIO_24,productivity_gauge,23,0.922,0.969,0.778,0.078,0.031,0.222
7,DALIO_24,strength_determinants,23,0.932,0.957,0.783,0.041,0.032,0.107
8,DALIO_35,acts_of_nature,35,0.990,1.000,1.000,0.010,0.000,0.000
9,DALIO_35,empire_quality,35,0.908,0.961,0.686,0.061,0.019,0.174
10,DALIO_35,future_growth,35,0.939,0.955,0.890,0.061,0.045,0.110
11,DALIO_35,health_index,35,0.973,1.000,0.885,0.027,0.000,0.115
12,DALIO_35,indebtedness_gauge,35,0.878,1.000,0.667,0.122,0.000,0.333
13,DALIO_35,internal_conflict,35,0.863,1.000,0.600,0.137,0.000,0.400
14,DALIO_35,productivity_gauge,35,0.941,0.987,0.798,0.059,0.012,0.202
15,DALIO_35,strength_determinants,35,0.921,0.950,0.761,0.049,0.032,0.112
16,UNIVERSE,acts_of_nature,250,0.780,1.000,0.000,0.220,0.000,1.000
17,UNIVERSE,empire_quality,250,0.601,0.682,0.000,0.387,0.318,1.000
18,UNIVERSE,future_growth,250,0.628,0.713,0.029,0.372,0.287,0.971
19,UNIVERSE,health_index,250,0.757,0.925,0.000,0.243,0.075,1.000
20,UNIVERSE,indebtedness_gauge,250,0.421,0.417,0.000,0.579,0.583,1.000
21,UNIVERSE,internal_conflict,250,0.510,0.600,0.000,0.490,0.400,1.000
22,UNIVERSE,productivity_gauge,250,0.621,0.694,0.053,0.379,0.306,0.947
23,UNIVERSE,strength_determinants,250,0.657,0.714,0.193,0.333,0.286,0.807
```


