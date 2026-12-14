```python
# 0. [ingest] Setup, Dynamic Calendar Anchors & Shared HTTP / Cache / ISO Helpers
import io, os, re, time, gzip, zipfile, json, math, shutil, logging, subprocess, tempfile, datetime, warnings
from pathlib import Path
from collections import defaultdict
import numpy as np
import pandas as pd
import requests
import country_converter as coco

warnings.filterwarnings("ignore", category=FutureWarning)
pd.set_option("display.max_rows", None)
pd.set_option("display.max_columns", None)
pd.set_option("display.max_colwidth", None)

# Shared CountryConverter instance + silence coco warning spam
_COCO = coco.CountryConverter()
for _lg_name in ("country_converter", "country_converter.country_converter"):
    _lg = logging.getLogger(_lg_name)
    _lg.setLevel(logging.ERROR)
    _lg.propagate = False
for _lg_name, _lg in list(logging.Logger.manager.loggerDict.items()):
    if _lg_name.startswith("country_converter") and isinstance(_lg, logging.Logger):
        _lg.setLevel(logging.ERROR)
        _lg.propagate = False

CURRENT_YEAR = datetime.date.today().year
TARGET_END_YEAR = CURRENT_YEAR
PROJ_FROM = CURRENT_YEAR + 1
YEAR_FLOOR = 2000
STALE_BEFORE = CURRENT_YEAR - 4

UA = {"User-Agent": "Mozilla/5.0"}
STD_COLS = ["country_code", "indicator_code", "year", "value", "source", "is_projection"]

RAW_DIR = Path("data/dalitest/raw")
RAW_DIR.mkdir(parents=True, exist_ok=True)

# Populate temporarily with source names when refreshing bronze caches, then reset to set().
REFRESH = {}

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
    status = f"[{source:<14}] {rows:>7} rows | {n_countries:>3} countries | {n_series:>3} series{exp_str}"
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
        out = _COCO.convert(names=uniq, to="ISO3", not_found=None, **kw)
        if not isinstance(out, (list, tuple)):
            out = [out]
        mp = dict(zip(uniq, out))
    return vals.map(mp)

def tidy(df, source=None, universe=None, target_end_year=TARGET_END_YEAR, year_floor=YEAR_FLOOR):
    """Force bronze schema, bound year >= year_floor and non-projections <= target_end_year, & enforce primary-key uniqueness."""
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
    if year_floor is not None:
        out = out[out["year"] >= int(year_floor)]
    if target_end_year is not None:
        out = out[~((~out["is_projection"]) & (out["year"] > int(target_end_year)))]
    if universe is not None:
        out = out[out["country_code"].isin(universe)]
    dups = out.duplicated(["country_code", "indicator_code", "year"])
    if dups.any():
        bad = out.loc[dups].groupby("indicator_code").size().to_dict()
        raise ValueError(f"Duplicate (country_code, indicator_code, year) rows in tidy({source}): {bad}")
    return out[STD_COLS].reset_index(drop=True)
```

```python
# 1. [ingest] Full Global Sovereign Universe & Bloc Codes
cc = _COCO
raw_iso3 = cc.data["ISO3"].dropna().unique()
UNIVERSE = sorted({
    str(c).strip().upper()
    for c in raw_iso3
    if isinstance(c, str)
    and len(c.strip()) == 3
    and c.strip().lower() not in ("not_found", "not found")
})
BLOC_CODES = {"EUR", "XM"}
assert BLOC_CODES.isdisjoint(UNIVERSE), f"BLOC_CODES overlap UNIVERSE: {BLOC_CODES & set(UNIVERSE)}"

print(f"[ingest] UNIVERSE initialized: {len(UNIVERSE)} sovereign ISO3 economies | BLOC_CODES={sorted(BLOC_CODES)}.")
```

[ingest] UNIVERSE initialized: 250 sovereign ISO3 economies | BLOC_CODES=['EUR', 'XM'].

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
    "SL.UEM.TOTL.ZS", "SL.UEM.1524.ZS", "SI.POV.GINI", "SI.DST.10TH.10",
    # Indebtedness & Fiscal
    "BN.CAB.XOKA.GD.ZS", "GC.DOD.TOTL.GD.ZS", "GC.XPN.TOTL.GD.ZS", "GC.NLD.TOTL.GD.ZS", "GC.XPN.INTP.RV.ZS",
    "GC.XPN.INTP.ZS", "GC.XPN.TRFT.ZS", "DT.DOD.DECT.GN.ZS", "DT.TDS.DECT.EX.ZS",
]))

def _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=None, prefix=None, projection=False, universe=None):
    """Paged World Bank v2 REST fallback supporting WDI, WGI, HCI, and Projections."""
    url = f"https://api.worldbank.org/v2/country/all/indicator/{code}"
    dr = date_range or f"{YEAR_FLOOR}:{TARGET_END_YEAR}"
    ind_code = f"{prefix}{code}" if prefix else code
    uni = UNIVERSE if universe is None else universe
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
            if iso3 in uni and val is not None and yr is not None:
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
    return tidy(pd.DataFrame(rows), universe=uni), None

def fetch_wb_wdi():
    wb.get_options["timeout"] = 60
    frames = []
    wbgapi_failed, rest_recovered, final_failed = [], [], []
    dr = f"{YEAR_FLOOR}:{TARGET_END_YEAR}"

    for i, code in enumerate(WDI_CODES, 1):
        success = False
        last_err = ""
        for attempt in range(1, 3):
            try:
                d = wb.data.DataFrame(code, time=range(YEAR_FLOOR, TARGET_END_YEAR + 1), labels=False)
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
                    frames.append(tidy(m, source="WB-WDI", universe=UNIVERSE))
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
            df_rest, err = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=dr, universe=UNIVERSE)
            if not df_rest.empty:
                frames.append(df_rest)
                rest_recovered.append(code)
            else:
                print(f"    -> REST fallback deferred for {code}: {err}")
                final_failed.append(code)

        time.sleep(1.3)
        if i % 25 == 0 and i < len(WDI_CODES):
            time.sleep(12.0)

    for cooldown in (60.0, 90.0):
        if not final_failed:
            break
        print(f"  Waiting {int(cooldown)}s before WDI recovery pass for {final_failed}...")
        time.sleep(cooldown)
        still_failed = []
        for code in final_failed:
            df_rest, err = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-WDI", date_range=dr, universe=UNIVERSE)
            if not df_rest.empty:
                frames.append(df_rest)
                rest_recovered.append(code)
            else:
                print(f"    -> Recovery pass failed for {code}: {err}")
                still_failed.append(code)
            time.sleep(3.0)
        final_failed = still_failed

    for code in final_failed:
        record_probe(code, f"https://api.worldbank.org/v2/country/all/indicator/{code}", "FAILED", "PROBED_FAILED", "WDI rate-limited or empty")

    if wbgapi_failed or final_failed:
        print(f"  WDI recovery summary: wbgapi failed={len(wbgapi_failed)}, REST recovered={len(rest_recovered)}, final failed={len(final_failed)} {final_failed}")
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, source="WB-WDI", universe=UNIVERSE)

df_wb_wdi = cached("wb_wdi", fetch_wb_wdi, refresh="wb_wdi" in REFRESH, expected_series=len(WDI_CODES))
```

[wb_wdi (cached)]  335850 rows | 216 countries |  90 series / 90 expected

```python
# 2b. [ingest] World Bank - Other Databases (WGI, HCI, Projections)
def _wb_long(d, source, codes, prefix=None, projection=False, universe=None):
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
    return tidy(m, source=source, universe=universe)

def fetch_wb_other():
    wb.get_options["timeout"] = 45
    time.sleep(3.0)
    frames = []
    proj_start = max(YEAR_FLOOR, CURRENT_YEAR - 2)
    proj_end = TARGET_END_YEAR + 10
    blocks = [
        ("WB-WGI", 3, ["GOV_WGI_CC.EST", "GOV_WGI_GE.EST", "GOV_WGI_PV.EST", "GOV_WGI_RL.EST", "GOV_WGI_RQ.EST"], {}),
        ("WB-HCI", 63, ["HD.HCI.OVRL", "HD.HCI.EYRS", "HD.HCI.HLOS"], {}),
        ("WB-PROJ", 40, ["SP.POP.1564.TO", "SP.POP.DPND"], {"time": range(proj_start, proj_end + 1)}),
    ]
    for source, db, codes, kw in blocks:
        is_proj = (source == "WB-PROJ")
        prefix = "PROJ." if is_proj else None
        date_range = f"{proj_start}:{proj_end}" if is_proj else f"{YEAR_FLOOR}:{TARGET_END_YEAR}"

        for code in codes:
            df_part = pd.DataFrame(columns=STD_COLS)
            try:
                d = wb.data.DataFrame([code], db=db, labels=False, **kw)
                if d is not None and not d.empty:
                    df_part = _wb_long(d, source, [code], prefix=prefix, projection=is_proj, universe=UNIVERSE)
            except Exception as e:
                print(f"  {source} {code} wbgapi failed ({type(e).__name__}: {str(e)[:90]}); trying REST db={db}...")
                if "429" in str(e):
                    time.sleep(5.0)

            if df_part.empty:
                df_part, err = _wb_v2_rest_fetch(
                    code, source_id=db, source_label=source,
                    date_range=date_range, prefix=prefix, projection=is_proj, universe=UNIVERSE,
                )
                if df_part.empty and source == "WB-WGI" and code.startswith("GOV_WGI_"):
                    alt_code = code.replace("GOV_WGI_", "", 1)
                    for alt_db in (db, 2):
                        df_part, err = _wb_v2_rest_fetch(
                            alt_code, source_id=alt_db, source_label=source,
                            date_range=date_range, prefix=prefix, projection=is_proj, universe=UNIVERSE,
                        )
                        if not df_part.empty:
                            break
                if df_part.empty:
                    print(f"  {source} {code} unavailable ({err}).")

            if not df_part.empty:
                if source == "WB-WGI":
                    df_part["indicator_code"] = df_part["indicator_code"].str.replace("GOV_WGI_", "", regex=False)
                frames.append(df_part)
            time.sleep(0.5)

    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, universe=UNIVERSE)

df_wb_other = cached("wb_other", fetch_wb_other, refresh="wb_other" in REFRESH, expected_series=10)
```

[wb_other (cached)]   33493 rows | 224 countries |  10 series / 10 expected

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
                    df_part = _wb_long(d, "WB-EDSTATS", [code], universe=UNIVERSE)
                break
            except Exception as e:
                print(f"  EdStats {code}, attempt {attempt}: {str(e)[:90]}")
                time.sleep(4 * attempt)

        if df_part.empty:
            df_part, err = _wb_v2_rest_fetch(
                code, source_id=12, source_label="WB-EDSTATS",
                date_range=f"{YEAR_FLOOR}:{TARGET_END_YEAR}", universe=UNIVERSE,
            )
            if df_part.empty:
                print(f"  EdStats {code} REST fallback failed ({err}).")

        if not df_part.empty:
            frames.append(df_part)
        time.sleep(0.5)

    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, universe=UNIVERSE)

df_wb_edstats = cached("wb_edstats", fetch_wb_edstats, refresh="wb_edstats" in REFRESH, expected_series=len(EDSTATS_CODES))
```

[wb_edstats (cached)]    3418 rows | 153 countries |   8 series / 8 expected

```python
# 2d. [ingest] IMF WEO (Includes IMF.LP Population Fallback for TWN)
IMF_API = "https://api.imf.org/external/sdmx/3.0/data/dataflow"
IMF_CODES = [
    "GGXWDG_NGDP", "GGXCNL_NGDP", "NGDP_RPCH", "BCA_NGDPD", "PCPIPCH", "LUR",
    "NGDPD", "NGDPDPC", "PPPGDP", "PPPPC", "NGSD_NGDP", "NID_NGDP", "GGX_NGDP", "GGXWDN_NGDP",
    "LP",
]

def fetch_imf_weo():
    rows = []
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
                    if y < YEAR_FLOOR:
                        continue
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
    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_imf_weo = cached("imf_weo", fetch_imf_weo, refresh="imf_weo" in REFRESH, expected_series=len(IMF_CODES))
```

[imf_weo (cached)]   83665 rows | 195 countries |  15 series / 15 expected

```python
# 2e. [ingest] IMF COFER (Pure Raw Currency Issuer Shares + EUR Bloc Row)
COFER_ISSUERS = {
    "USD": "USA",
    "JPY": "JPN",
    "GBP": "GBR",
    "CNY": "CHN",
    "AUD": "AUS",
    "CAD": "CAN",
    "CHF": "CHE",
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
    d = d[d["ccy"].isin(set(COFER_ISSUERS) | {"EUR"})]
    d["year"] = pd.to_numeric(d["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
    d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
    d = d.dropna(subset=["year", "value"]).sort_values("TIME_PERIOD").groupby(["ccy", "year"], as_index=False).last()
    d = d[(d["year"] >= YEAR_FLOOR) & (d["year"] <= TARGET_END_YEAR)]

    rows = []
    for _, r_val in d.iterrows():
        ccy = r_val["ccy"]
        y = int(r_val["year"])
        val = float(r_val["value"])
        if ccy == "EUR":
            if y >= 1999:
                rows.append({
                    "country_code": "EUR",
                    "indicator_code": "IMF.COFER_SHARE_EUR_BLOC",
                    "year": y,
                    "value": val,
                    "source": "IMF-COFER",
                    "is_projection": False,
                })
        else:
            iso3 = COFER_ISSUERS[ccy]
            if iso3 in UNIVERSE:
                rows.append({
                    "country_code": iso3,
                    "indicator_code": "IMF.COFER_SHARE",
                    "year": y,
                    "value": val,
                    "source": "IMF-COFER",
                    "is_projection": False,
                })

    return tidy(pd.DataFrame(rows), universe=set(UNIVERSE) | BLOC_CODES)

df_imf_cofer = cached("imf_cofer", fetch_imf_cofer, refresh="imf_cofer" in REFRESH, expected_series=2)
```

[imf_cofer (cached)]     176 rows |   8 countries |   2 series / 2 expected

```python
# 2f. [ingest] US EIA International Bulk
def fetch_eia_bulk():
    url = "https://api.eia.gov/bulk/INTL.zip"
    r = http_get(url, timeout=(30, 120), tries=3)
    if r is None or r.status_code != 200 or not r.content:
        print(f"EIA bulk fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)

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
                        if y_int < YEAR_FLOOR or y_int > TARGET_END_YEAR:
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
    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_eia = cached("eia", fetch_eia_bulk, refresh="eia" in REFRESH, expected_series=3)
```

[eia (cached)  ]   16349 rows | 218 countries |   3 series / 3 expected

```python
# 2g. [ingest] V-Dem
VDEM_URL = "https://www.v-dem.net/media/datasets/V-Dem-CY-FullOthers-v16_csv.zip"
VDEM_KEEP = [
    "v2cltrnslw", "v2excrptps", "v2exthftps", "v2clrspct", "v2x_rule", "v2cacamps",
    "v2x_corr", "v2x_pubcorr", "v2x_execorr", "v2xcl_prpty", "v2x_jucon", "v2xeg_eqdr",
    "v2cagenmob", "v2cademmob", "v2x_clphy", "v2smpolsoc",
]

def fetch_vdem():
    r = http_get(VDEM_URL, timeout=120)
    if r is None or r.status_code != 200:
        print(f"V-Dem fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        csv_fn = [f for f in z.namelist() if f.endswith(".csv")][0]
        usecols = ["country_text_id", "year"] + VDEM_KEEP
        d = pd.read_csv(z.open(csv_fn), usecols=lambda c: c in usecols)
    d = d.rename(columns={"country_text_id": "country_code"})
    d["year"] = pd.to_numeric(d["year"], errors="coerce")
    d = d[d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
    m = pd.melt(d, id_vars=["country_code", "year"], value_vars=[c for c in VDEM_KEEP if c in d.columns], var_name="indicator_code", value_name="value")
    m["indicator_code"] = "VDEM." + m["indicator_code"]
    return tidy(m, source="VDEM", universe=UNIVERSE)

df_vdem = cached("vdem", fetch_vdem, refresh="vdem" in REFRESH)
```

[vdem (cached) ]   73006 rows | 176 countries |  16 series

```python
# 2h. [ingest] ND-GAIN (Canonical Headline Readiness & Vulnerability CSVs Only; Excludes Delta/Sub-Indicators)
NDGAIN_URL = "https://gain.nd.edu/assets/647440/ndgain_countryindex_2026.zip"

def fetch_ndgain():
    r = http_get(NDGAIN_URL, timeout=90)
    if r is None or r.status_code != 200:
        print(f"ND-GAIN fetch failed: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)

    bad_substrings = ("delta", "input", "raw", "score", "component", "indicator", "sub", "trend")
    selected = {}
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        for fn in sorted(z.namelist()):
            fl = fn.lower().replace("\\", "/")
            parts = [p for p in fl.split("/") if p]
            if not parts or not fl.endswith(".csv") or parts[0] == "__macosx" or parts[-1].startswith("._"):
                continue
            parent_parts = parts[:-1]
            if any(any(tok in p for tok in bad_substrings) or p == "gain" for p in parent_parts):
                continue
            if parts[-1] == "readiness.csv" and parts[-2] == "readiness":
                selected.setdefault("NDGAIN.READINESS", []).append(fn)
            elif parts[-1] == "vulnerability.csv" and parts[-2] == "vulnerability":
                selected.setdefault("NDGAIN.VULNERABILITY", []).append(fn)

        for code, fns in selected.items():
            if len(fns) != 1:
                raise ValueError(f"ND-GAIN expected exactly 1 canonical CSV for {code}, found {fns}")
        if set(selected) != {"NDGAIN.READINESS", "NDGAIN.VULNERABILITY"}:
            raise ValueError(f"ND-GAIN missing headline CSVs; selected={selected}")

        rows = []
        for code, fns in selected.items():
            fn = fns[0]
            raw_csv = z.open(fn).read()
            try:
                df_c = pd.read_csv(io.BytesIO(raw_csv), encoding="utf-8")
            except UnicodeDecodeError:
                df_c = pd.read_csv(io.BytesIO(raw_csv), encoding="latin-1")
            iso_col = "ISO3" if "ISO3" in df_c.columns else df_c.columns[0]
            y_cols = [c for c in df_c.columns if re.match(r"^\d{4}$", str(c)) and YEAR_FLOOR <= int(c) <= TARGET_END_YEAR]
            if not y_cols:
                raise ValueError(f"ND-GAIN {fn} had no YYYY columns in [{YEAR_FLOOR}, {TARGET_END_YEAR}]")
            m = pd.melt(df_c, id_vars=[iso_col], value_vars=y_cols, var_name="year", value_name="value")
            m = m.rename(columns={iso_col: "country_code"})
            m["indicator_code"] = code
            rows.append(m)

    out = tidy(pd.concat(rows, ignore_index=True), source="ND-GAIN", universe=UNIVERSE)
    assert not out.duplicated(["country_code", "indicator_code", "year"]).any(), "ND-GAIN duplicate keys remain"
    return out

df_ndgain = cached("ndgain", fetch_ndgain, refresh="ndgain" in REFRESH, expected_series=2)
```

[ndgain (cached)]    9550 rows | 192 countries |   2 series / 2 expected

```python
# 2i. [ingest] Our World in Data (Core Indicators)
OWID_CHARTS = {
    "nuclear-warhead-stockpiles": "FAS.NUCLEAR_STOCKPILE",
    "happiness-cantril-ladder": "WHR.CANTRIL_LADDER",
    "electricity-generation": "OWID.ELECTRICITY_GEN_TWH",
    "ti-corruption-perception-index": "TI.CPI",
    "deaths-in-armed-conflicts": "UCDP.INTERNAL_CONFLICT_DEATHS",
    "share-of-people-who-say-they-are-happy": "OWID.HAPPY",
}

def fetch_owid():
    rows = []
    base_url = "https://ourworldindata.org/grapher/{slug}.csv?v=1&csvType=full&useColumnShortNames=false"
    short_url = "https://ourworldindata.org/grapher/{slug}.csv?v=1&csvType=full&useColumnShortNames=true"

    for slug, code in OWID_CHARTS.items():
        url = (short_url if code == "OWID.HAPPY" else base_url).format(slug=slug)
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
        col_map = {str(c).strip().lower(): c for c in df_c.columns}
        code_col = col_map.get("code")
        if code_col is None:
            print(f"  OWID chart {slug}: missing 'Code' column (cols={list(df_c.columns)})")
            continue

        df_c = df_c.dropna(subset=[code_col]).copy()
        df_c["_Code"] = df_c[code_col].astype(str).str.strip().str.upper()
        df_c = df_c[df_c["_Code"].isin(UNIVERSE)]

        meta_lower = {"entity", "code", "year", "day", "week", "date"}
        val_cols = [
            c for c in df_c.columns
            if str(c).strip().lower() not in meta_lower
            and c != "_Code"
            and "annotation" not in str(c).lower()
        ]
        if not val_cols:
            print(f"  OWID chart {slug}: no value columns found (cols={list(df_c.columns)})")
            continue

        val_col = val_cols[0]
        tcol = next((col_map[k] for k in ("day", "week", "date") if k in col_map), None)
        yr_col = col_map.get("year")
        if tcol:
            df_c["_Year"] = pd.to_datetime(df_c[tcol], format="mixed", errors="coerce").dt.year
            df_c = df_c.groupby(["_Code", "_Year"], as_index=False)[val_col].mean()
        elif yr_col:
            df_c["_Year"] = pd.to_numeric(df_c[yr_col], errors="coerce")
        else:
            print(f"  OWID chart {slug}: missing 'Year'/time column (cols={list(df_c.columns)})")
            continue

        df_c[val_col] = pd.to_numeric(df_c[val_col], errors="coerce")
        df_c = df_c.dropna(subset=["_Year", val_col])
        df_c["_Year"] = df_c["_Year"].astype(int)
        df_c = df_c[df_c["_Year"].between(YEAR_FLOOR, TARGET_END_YEAR)]

        if code == "FAS.NUCLEAR_STOCKPILE" and not df_c.empty:
            present_pairs = set(zip(df_c["_Code"], df_c["_Year"]))
            years = sorted(df_c["_Year"].unique())
            zero_rows = [
                {"_Code": c, "_Year": y, val_col: 0.0}
                for y in years for c in UNIVERSE
                if (c, y) not in present_pairs
            ]
            if zero_rows:
                df_c = pd.concat([df_c, pd.DataFrame(zero_rows)], ignore_index=True)

        for iso3, yr, val in zip(df_c["_Code"], df_c["_Year"], df_c[val_col]):
            rows.append({
                "country_code": iso3,
                "indicator_code": code,
                "year": int(yr),
                "value": float(val),
                "source": "OWID",
                "is_projection": False,
            })

    out_df = pd.DataFrame(rows)
    if not out_df.empty:
        out_df = out_df.drop_duplicates(subset=["country_code", "indicator_code", "year"], keep="first")
    return tidy(out_df, universe=UNIVERSE)

df_owid = cached("owid", fetch_owid, refresh="owid" in REFRESH, expected_series=len(OWID_CHARTS))
```

[owid (cached) ]   21946 rows | 250 countries |   6 series / 6 expected

```python
# 2j. [ingest] ILOSTAT (Canonical Scope Filtering & Deterministic Deduplication)
ILO_URL = f"https://rplumber.ilo.org/data/indicator/?id={{ind}}&timefrom={YEAR_FLOOR}&format=.csv"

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
    sub = sub.dropna(subset=["country_code", "year", "obs_value"])
    out = []
    for c, y, v in zip(sub["country_code"], sub["year"], sub["obs_value"]):
        yi = int(y)
        if YEAR_FLOOR <= yi <= TARGET_END_YEAR:
            out.append({"country_code": c, "indicator_code": code_name, "year": yi, "value": float(v), "source": "ILO", "is_projection": False})
    return out

def fetch_ilostat():
    rows = []

    d = load_ilo_df(ILO_URL.format(ind="HOW_TEMP_SEX_ECO_NB_A"))
    if d is not None:
        d = d[d["classif1"].astype(str).eq("ECO_AGGREGATE_TOTAL") & d["sex"].isin(["SEX_M", "SEX_T"])].copy()
        d["country_code"] = to_iso3(d["ref_area"])
        d["year"] = pd.to_numeric(d["time"], errors="coerce")
        d["obs_value"] = pd.to_numeric(d["obs_value"], errors="coerce")
        d = d.dropna(subset=["country_code", "year", "obs_value"])
        d = d[d["country_code"].isin(UNIVERSE) & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        d = d.groupby(["country_code", "sex", "year"], as_index=False)["obs_value"].median()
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
        if "classif2" in d.columns:
            d = d[d["classif2"].isna() | d["classif2"].astype(str).str.endswith("_TOTAL")]
        d = d.copy()
        d["country_code"] = to_iso3(d["ref_area"])
        d["year"] = pd.to_numeric(d["time"], errors="coerce")
        d["obs_value"] = pd.to_numeric(d["obs_value"], errors="coerce")
        d = d.dropna(subset=["country_code", "year", "obs_value"])
        d = d[d["country_code"].isin(UNIVERSE) & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        d = d.groupby(["country_code", "year"], as_index=False)["obs_value"].median()
        rows += _ilo_rows(d, code_name)

    out = tidy(pd.DataFrame(rows), universe=UNIVERSE)
    assert not out.duplicated(["country_code", "indicator_code", "year"]).any(), "ILOSTAT duplicate keys remain"
    return out

df_ilostat = cached("ilostat", fetch_ilostat, refresh="ilostat" in REFRESH)
```

[ilostat (cached)]    7628 rows | 191 countries |   5 series

```python
# 2k. [ingest] BIS Bulk Files (Total Credit & Central Bank Policy Rates incl. Raw XM Bloc Rows)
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
            sub = sub[sub["country_code"].isin(UNIVERSE) & sub["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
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
        df_cb["ref_code"] = df_cb[ref_col].astype(str).str.strip().str.upper()
        df_cb["year"] = pd.to_numeric(df_cb["TIME_PERIOD"].astype(str).str[:4], errors="coerce")
        df_cb = df_cb.dropna(subset=["year", "OBS_VALUE"])
        df_cb["year"] = df_cb["year"].astype(int)
        df_cb = df_cb[df_cb["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].sort_values("TIME_PERIOD")

        # Raw Euro Area (XM) policy rate series (broadcast happens in [prep])
        xm_sub = df_cb[(df_cb["ref_code"] == "XM") & (df_cb["year"] >= 1999)]
        xm_agg = xm_sub.groupby("year")["OBS_VALUE"].agg(end="last", avg="mean").reset_index()
        xm_agg["country_code"] = "XM"

        # National policy rates
        iso = to_iso3(df_cb[ref_col], src="ISO2")
        df_cb["country_code"] = iso.values if hasattr(iso, "values") else iso
        nat = df_cb.dropna(subset=["country_code"])
        nat = nat[nat["country_code"].isin(UNIVERSE)]
        agg = nat.groupby(["country_code", "year"])["OBS_VALUE"].agg(end="last", avg="mean").reset_index()

        if not xm_agg.empty:
            agg = pd.concat([agg, xm_agg[["country_code", "year", "end", "avg"]]], ignore_index=True)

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

    return tidy(pd.DataFrame(rows), universe=set(UNIVERSE) | BLOC_CODES)

df_bis = cached("bis", fetch_bis, refresh="bis" in REFRESH, expected_series=5)
```

[bis (cached)  ]    5555 rows |  53 countries |   5 series / 5 expected

```python
# 2l. [ingest] World Happiness Report (Dynamic Table & Figure 2.1 Probes)
WHR_INDEX_PAGES = [
    "https://worldhappiness.report/data-sharing/",
    "https://www.worldhappiness.report/data-sharing/",
    "https://worldhappiness.report/ed/2025/",
    "https://worldhappiness.report/ed/2024/",
    "https://worldhappiness.report/ed/2023/",
]
WHR_TABLE21_URLS = [
    f"https://files.worldhappiness.report/WHR{y % 100:02d}_Data_Table_2.1.xlsx"
    for y in range(CURRENT_YEAR, CURRENT_YEAR - 5, -1)
] + [
    "https://files.worldhappiness.report/WHR25_Data_Table_2.1v3.xlsx",
    "https://files.worldhappiness.report/WHR25_Data_Table_2.1v2.xlsx",
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xls",
    "https://happiness-report.s3.amazonaws.com/2024/DataForTable2.1.xlsx",
    "https://happiness-report.s3.amazonaws.com/2023/DataForTable2.1WHR2023.xls",
    "https://happiness-report.s3.amazonaws.com/2022/DataForTable2.1WHR2022.xls",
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
            if any(k in u.lower() for k in ("table", "2.1", "panel", "figure", "whr")):
                if u.startswith("/"):
                    u = "https://worldhappiness.report" + u
                found.append(u)
    ordered = []
    for u in WHR_TABLE21_URLS + found:
        if u not in ordered:
            ordered.append(u)
    ordered.sort(key=lambda u: (0 if "table" in u.lower() else 1))
    return ordered

def _open_whr_tables(content, url):
    if url.lower().endswith(".csv"):
        return [pd.read_csv(io.BytesIO(content))]
    engines = [None, "xlrd", "calamine"] if url.lower().endswith(".xls") else [None, "openpyxl", "calamine", "xlrd"]
    last_err = None
    for eng in engines:
        try:
            xl = pd.ExcelFile(io.BytesIO(content), engine=eng)
            return [xl.parse(sheet) for sheet in xl.sheet_names]
        except Exception as e:
            last_err = e
    if url.lower().endswith(".xls"):
        soffice = shutil.which("libreoffice") or shutil.which("soffice")
        if soffice:
            with tempfile.TemporaryDirectory() as td:
                in_p = Path(td) / "whr.xls"
                in_p.write_bytes(content)
                res = subprocess.run(
                    [soffice, "--headless", "--convert-to", "xlsx", "--outdir", td, str(in_p)],
                    stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                )
                out_p = Path(td) / "whr.xlsx"
                if res.returncode == 0 and out_p.exists():
                    xl = pd.ExcelFile(out_p)
                    return [xl.parse(sheet) for sheet in xl.sheet_names]
    raise last_err

def _parse_whr_bytes(content, url):
    dfs = _open_whr_tables(content, url)
    rows = []
    for df_w in dfs:
        col_norm = {c: re.sub(r"\s+", " ", str(c)).strip().lower() for c in df_w.columns}
        col_c = next((c for c, cl in col_norm.items() if any(k in cl for k in ("country", "entity"))), None)
        col_y = next((c for c, cl in col_norm.items() if cl == "year"), None)
        if not col_c or not col_y:
            continue

        df_w = df_w.copy()
        df_w["country_code"] = to_iso3(df_w[col_c])
        df_w["_year"] = pd.to_numeric(df_w[col_y], errors="coerce")
        df_w = df_w.dropna(subset=["country_code", "_year"])
        df_w = df_w[df_w["_year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        if df_w.empty:
            continue

        for col in df_w.columns:
            if col in (col_c, col_y, "country_code", "_year"):
                continue
            col_l = col_norm.get(col, str(col).lower())
            if any(ex in col_l for ex in ("whisker", "dystopia", "rank", "explained", "standard error", "confidence", "lower", "upper")):
                continue
            if any(k in col_l for k in ("ladder", "happiness", "life evaluation", "cantril")):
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
    urls = _discover_whr_urls()
    collected = []
    probe_errors = []
    recency_cutoff = TARGET_END_YEAR - 3

    for url in urls[:35]:
        r = http_get(url, timeout=40, tries=2)
        if r is None or r.status_code != 200 or not r.content:
            st = r.status_code if r is not None else "CONN_ERR"
            probe_errors.append(f"{url} -> HTTP {st}")
            continue
        try:
            df_u = _parse_whr_bytes(r.content, url)
        except Exception as e:
            probe_errors.append(f"{url} -> parse error: {type(e).__name__}: {str(e)[:80]}")
            continue
        if df_u.empty:
            probe_errors.append(f"{url} -> parsed 0 panel rows")
            continue
        collected.append(df_u)
        have = set().union(*(d["indicator_code"].unique() for d in collected))
        yr_max = max(int(d["year"].max()) for d in collected)
        if {"WHR.LIFE_LADDER", "WHR.SOCIAL_SUPPORT", "WHR.POSITIVE_AFFECT"} <= have and yr_max >= recency_cutoff:
            break

    if not collected:
        msg = "; ".join(probe_errors[:5])
        record_probe("WHR.POSITIVE_AFFECT", urls[0] if urls else WHR_TABLE21_URLS[0], "FAILED", "PROBED_FAILED", msg)
        record_probe("WHR.SOCIAL_SUPPORT", urls[0] if urls else WHR_TABLE21_URLS[0], "FAILED", "PROBED_FAILED", msg)
        print(f"  WHR probe returned 0 panel rows ({msg}).")
        return pd.DataFrame(columns=STD_COLS)

    out_pre = pd.concat(collected, ignore_index=True)
    out_pre = out_pre.drop_duplicates(["country_code", "indicator_code", "year"], keep="first")
    out = tidy(out_pre, universe=UNIVERSE)
    missing = [c for c in ("WHR.POSITIVE_AFFECT", "WHR.SOCIAL_SUPPORT") if c not in set(out["indicator_code"])]
    if missing:
        msg = "; ".join(probe_errors[:5]) or "Published WHR Table/Figure 2.1 workbooks lacked column"
        print(f"  WARNING: WHR missing {missing}; probe notes: {msg}")
        for missing_whr in missing:
            record_probe(missing_whr, urls[0], "NO_COL", "PROBED_FAILED", msg)
    return out.reset_index(drop=True)

df_whr = cached("whr", fetch_whr, refresh="whr" in REFRESH)
```

[whr (cached)  ]    2106 rows | 165 countries |   1 series

```python
# 2m. [ingest] UNHCR Displacement
UNHCR_API = "https://api.unhcr.org/population/v1/population/"

def fetch_unhcr():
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
        return tidy(agg, universe=UNIVERSE)
    return pd.DataFrame(columns=STD_COLS)

df_unhcr = cached("unhcr", fetch_unhcr, refresh="unhcr" in REFRESH)
```

[unhcr (cached)]    5180 rows | 214 countries |   1 series

```python
# 2n. [ingest] World Bank PIP (Canonical reporting_level & welfare_type Selection)
PIP_URL = "https://api.worldbank.org/pip/v1/pip"

def fetch_pip():
    r = http_get(PIP_URL, params={"country": "all", "year": "all", "fill_gaps": "false", "format": "csv"}, timeout=90)
    if r is None or r.status_code != 200 or len(r.text) <= 100:
        return pd.DataFrame(columns=STD_COLS)

    df_pip = pd.read_csv(io.StringIO(r.text), low_memory=False)
    df_pip = df_pip.dropna(subset=["country_code", "reporting_year"]).copy()
    df_pip["iso3"] = to_iso3(df_pip["country_code"])
    df_pip["year"] = pd.to_numeric(df_pip["reporting_year"], errors="coerce")
    df_pip = df_pip.dropna(subset=["iso3", "year"])
    df_pip["year"] = df_pip["year"].astype(int)
    df_pip = df_pip[df_pip["iso3"].isin(UNIVERSE) & df_pip["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].copy()

    if "reporting_level" in df_pip.columns:
        rl = df_pip["reporting_level"].astype(str).str.strip().str.lower()
        df_pip["_rl_rk"] = rl.map({"national": 0, "urban": 1, "rural": 2}).fillna(3)
    else:
        df_pip["_rl_rk"] = 0

    if "welfare_type" in df_pip.columns:
        wt = df_pip["welfare_type"].astype(str).str.strip().str.lower()
        df_pip["_wt_rk"] = wt.map({"consumption": 0, "income": 1}).fillna(2)
    else:
        df_pip["_wt_rk"] = 0

    sort_cols = ["iso3", "year", "_rl_rk", "_wt_rk"]
    if "survey_acronym" in df_pip.columns:
        sort_cols.append("survey_acronym")
    df_pip = df_pip.sort_values(sort_cols).drop_duplicates(["iso3", "year"], keep="first")

    rows = []
    for col, ind_code in [("gini", "PIP.GINI"), ("decile1", "PIP.DECILE1"), ("decile10", "PIP.DECILE10")]:
        if col in df_pip.columns:
            sub = df_pip.dropna(subset=[col])
            for iso3, yr, val in zip(sub["iso3"], sub["year"], sub[col]):
                rows.append({
                    "country_code": iso3,
                    "indicator_code": ind_code,
                    "year": int(yr),
                    "value": float(val),
                    "source": "WB-PIP",
                    "is_projection": False,
                })
    out = tidy(pd.DataFrame(rows), universe=UNIVERSE)
    assert not out.duplicated(["country_code", "indicator_code", "year"]).any(), "PIP duplicate keys remain"
    return out

df_pip = cached("pip", fetch_pip, refresh="pip" in REFRESH, expected_series=3)
```

[pip (cached)  ]    5634 rows | 169 countries |   3 series / 3 expected

```python
# 2o. [ingest] OECD NAAG - Net Household Saving Rate
OECD_BASE = "https://sdmx.oecd.org/public/rest/data/"
OECD_FLOWS = ["OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V,1.0", "OECD.SDD.NAD,DSD_NAAG@DF_NAAG_V"]
OECD_MEASURE = "B8NS1M"
OECD_UNIT = "PT_B6N_S1M"

def fetch_oecd():
    key = f"A..{OECD_MEASURE}.{OECD_UNIT}."
    need = {"REF_AREA", "MEASURE", "UNIT_MEASURE", "TIME_PERIOD", "OBS_VALUE"}
    for flow in OECD_FLOWS:
        r = http_get(f"{OECD_BASE}{flow}/{key}", params={"startPeriod": str(YEAR_FLOOR), "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=90, tries=2)
        if r is None or r.status_code != 200 or not r.text.strip():
            continue
        d = pd.read_csv(io.StringIO(r.text))
        if not need <= set(d.columns):
            continue
        d = d[(d["MEASURE"] == OECD_MEASURE) & (d["UNIT_MEASURE"] == OECD_UNIT) & (d["REF_AREA"].isin(UNIVERSE))].copy()
        d["year"] = pd.to_numeric(d["TIME_PERIOD"], errors="coerce")
        d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
        d = d.dropna(subset=["year", "value"])
        d = d[d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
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
        return tidy(out, universe=UNIVERSE)
    return pd.DataFrame(columns=STD_COLS)

df_oecd = cached("oecd", fetch_oecd, refresh="oecd" in REFRESH)
```

[oecd (cached) ]     850 rows |  35 countries |   1 series

```python
# 2p. [ingest] ARWU (Shanghai Ranking)
ARWU_API = "https://www.shanghairanking.com/api/pub/v1/arwu/rank"
ARWU_YEARS = range(max(2019, YEAR_FLOOR), TARGET_END_YEAR + 1)
ARWU_REGION_ALIAS = {
    "Chinese Mainland": "CHN", "Mainland China": "CHN", "Taiwan Region": "TWN",
    "Hong Kong SAR": "HKG", "Macau SAR": "MAC", "Hong Kong": "HKG",
}

def fetch_arwu():
    frames = []
    reg_cache = dict(ARWU_REGION_ALIAS)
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

        raw_rgs = {
            r_entry.get("region") or r_entry.get("regionRanking")
            for r_entry in rows if isinstance(r_entry, dict)
        }
        missing_rgs = [rg for rg in raw_rgs if rg is not None and rg not in reg_cache]
        if missing_rgs:
            mapped = to_iso3(missing_rgs).tolist()
            for rg, iso in zip(missing_rgs, mapped):
                reg_cache[rg] = iso

        parsed = []
        for r_entry in rows:
            if not isinstance(r_entry, dict):
                continue
            rk_raw = str(r_entry.get("ranking", r_entry.get("rank", "")))
            m = re.match(r"^\s*(\d+)", rk_raw)
            rk = int(m.group(1)) if m else 9999
            rg = r_entry.get("region") or r_entry.get("regionRanking")
            iso3 = reg_cache.get(rg)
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
    return tidy(pd.DataFrame(frames), universe=UNIVERSE)

df_arwu = cached("arwu", fetch_arwu, refresh="arwu" in REFRESH)
```

[arwu (cached) ]    4000 rows | 250 countries |   2 series

```python
# 2q. [ingest] Penn World Table 11.0
PWT_VARS = ["rgdpo", "emp", "avh", "rkna"]

def fetch_pwt():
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
    return tidy(m, source="PWT", universe=UNIVERSE)

df_pwt = cached("pwt", fetch_pwt, refresh="pwt" in REFRESH, expected_series=len(PWT_VARS))
```

[pwt (cached)  ]   22371 rows | 185 countries |   6 series / 4 expected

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
                    for y, x in zip(s["year"], s["value"])
                    if YEAR_FLOOR <= int(y) <= TARGET_END_YEAR
                ]
    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_wid = cached("wid", fetch_wid, refresh="wid" in REFRESH, expected_series=4)
```

[wid (cached)  ]   21930 rows | 215 countries |   4 series / 4 expected

```python
# 2s. [ingest] WHO Global Health Observatory: UHC Service Coverage Index & Suicide Rate
def _fetch_who_indicator(ind_code, out_code, sex_prefs=("SEX_BTSX", "BTSX")):
    url = f"https://ghoapi.azureedge.net/api/{ind_code}"
    r = http_get(url, params={"$filter": "SpatialDimType eq 'COUNTRY'"}, timeout=90)
    if r is None or r.status_code != 200:
        print(f"  WHO GHO ({ind_code}): HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    d = pd.DataFrame(r.json().get("value", []))
    if d.empty:
        return pd.DataFrame(columns=STD_COLS)

    if "Dim1" in d.columns and d["Dim1"].notna().any():
        dim1_vals = set(d["Dim1"].dropna().astype(str))
        chosen_d1 = next((sp for sp in sex_prefs if sp in dim1_vals), None)
        if chosen_d1 is not None:
            d = d[d["Dim1"].astype(str) == chosen_d1]
        elif d["Dim1"].isna().any():
            d = d[d["Dim1"].isna()]
    if "Dim2" in d.columns and d["Dim2"].notna().any():
        dim2_vals = set(d["Dim2"].dropna().astype(str))
        age_pref = next((a for a in ("AGEGROUP_ALL", "ALL", "_T", "TOTAL") if a in dim2_vals), None)
        if age_pref is not None:
            d = d[d["Dim2"].astype(str) == age_pref]
        elif d["Dim2"].isna().any():
            d = d[d["Dim2"].isna()]

    d = d.assign(
        value=pd.to_numeric(d["NumericValue"], errors="coerce"),
        year=pd.to_numeric(d["TimeDim"], errors="coerce"),
    ).dropna(subset=["SpatialDim", "year", "value"])
    d = d[d["SpatialDim"].isin(UNIVERSE) & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
    if d.empty:
        return pd.DataFrame(columns=STD_COLS)
    d["year"] = d["year"].astype(int)
    agg = d.groupby(["SpatialDim", "year"], as_index=False)["value"].mean()
    return tidy(pd.DataFrame({
        "country_code": agg["SpatialDim"],
        "indicator_code": out_code,
        "year": agg["year"],
        "value": agg["value"],
        "source": "WHO-GHO",
        "is_projection": False,
    }), universe=UNIVERSE)

def fetch_who():
    frames = []
    uhc = _fetch_who_indicator("UHC_INDEX_REPORTED", "SH.UHC.SRVS.CV.XD")
    if not uhc.empty:
        frames.append(uhc)
    suic = _fetch_who_indicator("SDGSUICIDE", "WHO.SUICIDE_RATE")
    if suic.empty:
        suic = _fetch_who_indicator("MH_12", "WHO.SUICIDE_RATE")
    if not suic.empty:
        frames.append(suic)
    else:
        record_probe("WHO.SUICIDE_RATE", "https://ghoapi.azureedge.net/api/SDGSUICIDE", "EMPTY", "PROBED_FAILED", "SDGSUICIDE and MH_12 returned 0 rows")
    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, universe=UNIVERSE)

df_who = cached("who", fetch_who, refresh="who" in REFRESH, expected_series=2)
```

[who (cached)  ]    9120 rows | 196 countries |   2 series / 2 expected

```python
# 2t. [ingest] OECD Labour-Market Indicators (Canonical Series Filtering & Zero-Duplicate Enforcement)
def _oecd_csv(flow, start=None):
    sp = str(start if start is not None else YEAR_FLOOR)
    r = http_get(f"https://sdmx.oecd.org/public/rest/data/{flow}/all", params={"startPeriod": sp, "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=120)
    if r is None or r.status_code != 200:
        print(f"  OECD {flow}: HTTP {r.status_code if r is not None else 'CONN_ERR'}")
        return None
    return pd.read_csv(io.StringIO(r.text), low_memory=False).dropna(subset=["OBS_VALUE"])

def _oecd_rows(d, code):
    d = d.copy()
    d["country_code"] = d["REF_AREA"].astype(str).str.strip().str.upper()
    d["year"] = pd.to_numeric(d["TIME_PERIOD"], errors="coerce")
    d["value"] = pd.to_numeric(d["OBS_VALUE"], errors="coerce")
    d = d.dropna(subset=["country_code", "year", "value"])
    d["year"] = d["year"].astype(int)
    d = d[d["country_code"].isin(UNIVERSE) & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
    assert not d.duplicated(["country_code", "year"]).any(), f"{code} still has duplicate (country_code, year) rows"
    return [
        {"country_code": c, "indicator_code": code, "year": int(y), "value": float(v), "source": "OECD", "is_projection": False}
        for c, y, v in zip(d["country_code"], d["year"], d["value"])
    ]

def fetch_oecd_labour():
    rows = []

    # 1. OECD.EPL: canonical EPL_OV series (preferring regular/overall series at latest VERSION)
    d = _oecd_csv("OECD.ELS.JAI,DSD_EPL@DF_EPL")
    if d is not None:
        sub = d[d["MEASURE"] == "EPL_OV"].copy()
        if "FREQ" in sub.columns and (sub["FREQ"] == "A").any():
            sub = sub[sub["FREQ"] == "A"]
        if "UNIT_MEASURE" in sub.columns and (sub["UNIT_MEASURE"] == "0_TO_6").any():
            sub = sub[sub["UNIT_MEASURE"] == "0_TO_6"]
        if "SERIES" in sub.columns:
            sub["_ser_rk"] = sub["SERIES"].astype(str).map(
                lambda s: 0 if any(k in s.upper() for k in ("EPL_OV", "EPL_R", "REG", "_T")) else 1
            )
        else:
            sub["_ser_rk"] = 0
        if "VERSION" in sub.columns:
            ver_num = pd.to_numeric(sub["VERSION"].astype(str).str.extract(r"(\d+)")[0], errors="coerce").fillna(0)
            sub["_ver_rk"] = -ver_num
        else:
            sub["_ver_rk"] = 0
        extra_dims = [
            c for c in sub.columns
            if c not in {"REF_AREA", "TIME_PERIOD", "OBS_VALUE", "_ser_rk", "_ver_rk", "OBS_STATUS", "UNIT_MULT", "DECIMALS"}
            and not c.startswith("CONF_")
        ]
        sub = sub.sort_values(["REF_AREA", "TIME_PERIOD", "_ser_rk", "_ver_rk"] + extra_dims)
        sub = sub.drop_duplicates(["REF_AREA", "TIME_PERIOD"], keep="first")
        rows += _oecd_rows(sub, "OECD.EPL")

    # 2. OECD.MIN_WAGE_RATIO: canonical annual median ratio
    d = _oecd_csv("OECD.ELS.SAE,DSD_EARNINGS@MIN2AVE")
    if d is not None:
        sub = d[d["AGGREGATION_OPERATION"] == "MEDIAN"].copy()
        for dim_c, pref in [("FREQ", "A"), ("SEX", "_T"), ("AGE", "_T")]:
            if dim_c in sub.columns and (sub[dim_c] == pref).any():
                sub = sub[sub[dim_c] == pref]
        extra_dims = [
            c for c in sub.columns
            if c not in {"REF_AREA", "TIME_PERIOD", "OBS_VALUE", "OBS_STATUS", "UNIT_MULT", "DECIMALS"}
        ]
        sub = sub.sort_values(["REF_AREA", "TIME_PERIOD"] + extra_dims)
        sub = sub.drop_duplicates(["REF_AREA", "TIME_PERIOD"], keep="first")
        rows += _oecd_rows(sub, "OECD.MIN_WAGE_RATIO")

    # 3. OECD.UNEMP_LONGTERM_SHARE: canonical annual total % of unemployment (>= 1 year)
    d = _oecd_csv("OECD.ELS.SAE,DSD_DUR@DF_DUR_I")
    if d is not None:
        sub = d[(d["SEX"] == "_T") & (d["AGE"] == "_T") & (d["DURATION"] == "Y_GE1")].copy()
        if "FREQ" in sub.columns and (sub["FREQ"] == "A").any():
            sub = sub[sub["FREQ"] == "A"]
        if "UNIT_MEASURE" in sub.columns:
            pct_mask = sub["UNIT_MEASURE"].astype(str).str.startswith(("PT_", "PC"))
            if pct_mask.any():
                sub = sub[pct_mask]
        extra_dims = [
            c for c in sub.columns
            if c not in {"REF_AREA", "TIME_PERIOD", "OBS_VALUE", "OBS_STATUS", "UNIT_MULT", "DECIMALS"}
        ]
        sub = sub.sort_values(["REF_AREA", "TIME_PERIOD"] + extra_dims)
        sub = sub.drop_duplicates(["REF_AREA", "TIME_PERIOD"], keep="first")
        rows += _oecd_rows(sub, "OECD.UNEMP_LONGTERM_SHARE")

    out = tidy(pd.DataFrame(rows), universe=UNIVERSE)
    assert not out.duplicated(["country_code", "indicator_code", "year"]).any(), "OECD labour duplicate keys remain"
    return out

df_oecd_lab = cached("oecd_lab", fetch_oecd_labour, refresh="oecd_lab" in REFRESH, expected_series=3)
```

[oecd_lab (cached)]    2911 rows |  75 countries |   3 series / 3 expected

```python
# 2u. [ingest] BIS Bulk Files (LBS Banking Claims, Debt Securities, OTC FX Turnover & Raw Currency / EUR Bloc Shares)
BIS_FILES_DIR = RAW_DIR / "bis_probe"

def _bis_zip(flow):
    return _download_zip_atomic(
        f"https://data.bis.org/static/bulk/{flow}_csv_flat.zip",
        BIS_FILES_DIR / f"{flow}.zip",
        f"BIS {flow}",
        timeout=(30, 120),
        tries=80,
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
LEGACY_EUR_CCY_COUNTRY = {
    "DEM": "DEU", "FRF": "FRA", "ITL": "ITA", "NLG": "NLD", "ESP": "ESP",
}

def _share_rows(code, bloc_code, shares):
    """Emit raw issuer currency shares and country_code='EUR' bloc share without UNIVERSE zero-fill or EA broadcast."""
    out = []
    ccy_map = {**BIS_CCY_COUNTRY, **LEGACY_EUR_CCY_COUNTRY}
    for y, g in shares.groupby("year"):
        yi = int(y)
        if yi < YEAR_FLOOR or yi > TARGET_END_YEAR:
            continue
        by_country = {}
        eur_share = None
        for ccy, s in zip(g["ccy"], g["share"]):
            if ccy == "EUR":
                if yi >= 1999:
                    eur_share = float(s)
            elif ccy in ccy_map:
                iso3 = ccy_map[ccy]
                if iso3 in UNIVERSE:
                    by_country[iso3] = float(s)

        for c, val in sorted(by_country.items()):
            out.append({
                "country_code": c, "indicator_code": code,
                "year": yi, "value": val,
                "source": "BIS", "is_projection": False,
            })
        if eur_share is not None:
            out.append({
                "country_code": "EUR", "indicator_code": bloc_code,
                "year": yi, "value": eur_share,
                "source": "BIS", "is_projection": False,
            })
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
        d = d[(d["rep"] != "5A") & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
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
        d = d[(d["rep"] != "5J") & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        d["pref"] = d["basis"].map({"C": 0, "B": 1, "A": 2}).fillna(3)
        d = d.sort_values("pref").drop_duplicates(["rep", "year"])
        d["country_code"] = to_iso3(d["rep"], src="ISO2").values
        rows += [{"country_code": c, "indicator_code": "BIS.FX_TURNOVER_VALUE", "year": y, "value": v, "source": "BIS", "is_projection": False}
                 for c, y, v in zip(d["country_code"], d["year"], d["value"]) if c]
    if legs:
        d = pd.concat(legs).dropna(subset=["value"]).drop_duplicates(["ccy", "year"])
        tot = d[d["ccy"] == "TO1"].set_index("year")["value"]
        fx_ccys = set(BIS_CCY_COUNTRY) | set(LEGACY_EUR_CCY_COUNTRY) | {"EUR"}
        sh = d[d["ccy"].isin(fx_ccys)].copy()
        sh["share"] = sh["value"] / (2 * sh["year"].map(tot))
        rows += _share_rows(
            "BIS.FX_TURNOVER_SHARE",
            "BIS.FX_TURNOVER_SHARE_EUR_BLOC",
            sh.dropna(subset=["share"])[["year", "ccy", "share"]],
        )

    res_parts, cur_parts = [], []
    debt_ccys = set(BIS_CCY_COUNTRY) | set(LEGACY_EUR_CCY_COUNTRY) | {"TO1", "EUR"}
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
        g = g[_code(g["ISSUE_CUR"]).isin(debt_ccys)]
        if len(g):
            cur_parts.append(pd.DataFrame({"ccy": _code(g["ISSUE_CUR"]), "grp": _code(g["ISSUE_CUR_GROUP"]), "year": g["TIME_PERIOD"].str[:4].astype(int),
                                           "value": pd.to_numeric(g["OBS_VALUE"], errors="coerce")}))
    if res_parts:
        d = pd.concat(res_parts).dropna(subset=["value"])
        d = d[(d["res"] != "3P") & d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        d["country_code"] = to_iso3(d["res"], src="ISO2").values
        rows += [{"country_code": c, "indicator_code": "BIS.DEBT_SEC.OUTSTANDING", "year": y, "value": v, "source": "BIS", "is_projection": False}
                 for c, y, v in zip(d["country_code"], d["year"], d["value"]) if c]
    if cur_parts:
        d = pd.concat(cur_parts).dropna(subset=["value"])
        d["pref"] = d["grp"].map({"A": 0, "F": 1, "D": 2}).fillna(3)
        d = d.sort_values("pref").drop_duplicates(["ccy", "year"])
        tot = d[d["ccy"] == "TO1"].set_index("year")["value"]
        sh = d[d["ccy"].isin(debt_ccys - {"TO1"})].copy()
        sh["share"] = sh["value"] / sh["year"].map(tot)
        rows += _share_rows(
            "BIS.INTL_DEBT_CCY_SHARE",
            "BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC",
            sh.dropna(subset=["share"])[["year", "ccy", "share"]],
        )

    return tidy(pd.DataFrame(rows), universe=set(UNIVERSE) | BLOC_CODES)

df_bis_fin = cached("bis_fin", fetch_bis_fin, refresh="bis_fin" in REFRESH, expected_series=7)
```

[bis_fin (cached)]    6002 rows | 155 countries |   7 series / 7 expected

```python
# 2v. [ingest] UNDP Human Development Report (Mean & Expected Years of Schooling)
HDR_URL = "https://hdr.undp.org/sites/default/files/2025_HDR/HDR25_Composite_indices_complete_time_series.csv"

def fetch_hdr():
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
        m = m[m["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]
        m["country_code"] = m[iso_col]
        m["indicator_code"] = ind_code
        frames.append(tidy(m, source="UNDP-HDR", universe=UNIVERSE))

    out = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=STD_COLS)
    return tidy(out, universe=UNIVERSE)

df_hdr = cached("hdr", fetch_hdr, refresh="hdr" in REFRESH)
```

[hdr (cached)  ]    9132 rows | 195 countries |   2 series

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
        except Exception:
            pass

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
    return None, last_status, last_url

def fetch_unctad():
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
    return tidy(agg, universe=UNIVERSE)

df_unctad = cached("unctad", fetch_unctad, refresh="unctad" in REFRESH, expected_series=1)
```

[unctad (cached)]    3726 rows | 187 countries |   1 series / 1 expected

```python
# 2x. [ingest] Indebtedness & Monetary Breadth Probes (WB QEDS & IMF SDMX 3.0 MFS_IR + MFS_MA)
def fetch_wb_debt():
    frames = []
    probe_errs = []
    for db_id, label, date_param in [
        (22, "WB-QEDS-SDDS", f"{YEAR_FLOOR}Q1:{TARGET_END_YEAR}Q4"),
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
                if yr < YEAR_FLOOR or yr > TARGET_END_YEAR:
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
            frames.append(tidy(d, universe=UNIVERSE))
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
    return tidy(out, universe=UNIVERSE)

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
    rows = []
    time_filter = {"c[TIME_PERIOD]": f"ge:{YEAR_FLOOR}"}

    dfs_ir = []
    mfs_url = f"{IMF_API}/IMF.STA/MFS_IR/~/"
    for freq in ("M", "A"):
        key = _imf_sdmx3_key("IMF.STA", "MFS_IR", freq=freq)
        url_f = f"{IMF_API}/IMF.STA/MFS_IR/~/{key}" if key else mfs_url
        r_mfs = http_get(url_f, headers={"Accept": "text/csv"}, params=time_filter, timeout=60, tries=2)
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
            d = d[d["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].sort_values("TIME_PERIOD")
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
                else:
                    record_probe(target_code, mfs_url, "NO_MATCH", "PROBED_FAILED", "Pattern not matched in MFS_IR")
    else:
        for c in ("IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_MONEY_MARKET_RATE", "IMF.MFS_IR_DEPOSIT_RATE", "IMF.MFS_IR_LENDING_RATE"):
            record_probe(c, mfs_url, "EMPTY", "PROBED_FAILED", "No M/A rows returned from IMF.STA/MFS_IR")

    ma_url = f"{IMF_API}/IMF.STA/MFS_MA/~/"
    key_ma = _imf_sdmx3_key("IMF.STA", "MFS_MA", freq="A")
    url_ma = f"{IMF_API}/IMF.STA/MFS_MA/~/{key_ma}" if key_ma else ma_url
    r_ma = http_get(url_ma, headers={"Accept": "text/csv"}, params=time_filter, timeout=60, tries=2)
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
            d_ma = d_ma[d_ma["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].sort_values("TIME_PERIOD")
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

    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_wb_debt = cached("wb_debt", fetch_wb_debt, refresh="wb_debt" in REFRESH)
df_imf_fin = cached("imf_fin", fetch_imf_fin, refresh="imf_fin" in REFRESH)
```

[wb_debt (cached)]    2408 rows | 128 countries |   1 series
[imf_fin (cached)]   16109 rows | 169 countries |   7 series

```python
# 2y. [ingest] OECD Pensions & Hours Worked (Effective Retirement Age & Weekly Hours)
def fetch_oecd_work():
    rows = []

    ret_url = f"{OECD_BASE}OECD.ELS.SPD,DSD_PAG@DF_PAG,1.0/all"
    r_ret = http_get(ret_url, params={"startPeriod": str(YEAR_FLOOR), "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=45, tries=2)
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
            sub = sub[sub["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].groupby(["REF_AREA", "year"], as_index=False)["value"].mean()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.EFFECTIVE_RETIREMENT_AGE",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
    else:
        st = r_ret.status_code if r_ret is not None else "CONN_ERR"
        record_probe("OECD.EFFECTIVE_RETIREMENT_AGE", ret_url, st, "PROBED_FAILED", f"HTTP {st}")

    hrs_url = f"{OECD_BASE}OECD.ELS.SAE,DSD_HW@DF_AVG_ANN_HRS_WKD,1.0/all"
    r_hrs = http_get(hrs_url, params={"startPeriod": str(YEAR_FLOOR), "endPeriod": str(TARGET_END_YEAR), "format": "csvfile"}, timeout=45, tries=2)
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
            sub = sub[sub["year"].between(YEAR_FLOOR, TARGET_END_YEAR)].groupby(["REF_AREA", "year"], as_index=False)["value"].median()
            for iso3, yr, val in zip(sub["REF_AREA"], sub["year"], sub["value"]):
                rows.append({"country_code": iso3, "indicator_code": "OECD.HOURS_WEEKLY",
                             "year": int(yr), "value": float(val), "source": "OECD", "is_projection": False})
    else:
        print(f"  OECD annual hours HTTP {r_hrs.status_code if r_hrs is not None else 'CONN_ERR'}")

    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_oecd_work = cached("oecd_work", fetch_oecd_work, refresh="oecd_work" in REFRESH, expected_series=2)
```

[oecd_work (cached)]    2407 rows |  52 countries |   2 series / 2 expected

```python
# 2z. [ingest] OWID PISA Academic Performance (Per-Subject Fetch & Distinctness Verification)
def fetch_owid_pisa():
    rows = []
    for subj, pcode in [("mathematics", "PISA.MAT"), ("reading", "PISA.REA"), ("science", "PISA.SCI")]:
        pisa_url = (
            f"https://ourworldindata.org/grapher/academic-performance.csv"
            f"?v=1&csvType=full&useColumnShortNames=false&subject={subj}&sex=both"
        )
        rp = http_get(pisa_url, timeout=60, tries=2)
        if rp is None or rp.status_code != 200 or not rp.text.strip():
            print(f"  OWID PISA ({subj}) HTTP {rp.status_code if rp is not None else 'CONN_ERR'}")
            continue

        dp = pd.read_csv(io.StringIO(rp.text), low_memory=False)
        cols_l = {c.lower(): c for c in dp.columns}
        code_c, yr_c, ent_c = cols_l.get("code"), cols_l.get("year"), cols_l.get("entity")
        if code_c is None and ent_c is not None:
            dp["Code"] = to_iso3(dp[ent_c])
            code_c = "Code"
        if code_c is None or yr_c is None:
            continue

        dp = dp[dp[code_c].isin(UNIVERSE)].copy()
        dp[yr_c] = pd.to_numeric(dp[yr_c], errors="coerce")
        dp = dp.dropna(subset=[yr_c])
        dp = dp[dp[yr_c].between(YEAR_FLOOR, TARGET_END_YEAR)]

        subj_col = cols_l.get("subject")
        sex_col = cols_l.get("sex")
        ignore = {c for c in (ent_c, code_c, yr_c, subj_col, sex_col) if c}

        if subj_col is not None:
            dp = dp[dp[subj_col].astype(str).str.lower() == subj]
        if sex_col is not None:
            dp = dp[dp[sex_col].astype(str).str.lower().isin(("both", "all", "total"))]
        vcols = [c for c in dp.columns if c not in ignore and "annotation" not in c.lower()]
        if subj_col is None and len(vcols) > 1:
            vcols = [c for c in vcols if subj[:4] in c.lower() and not any(g in c.lower() for g in ("boy", "girl", "male", "female"))] or vcols
        if not vcols:
            continue

        vc = vcols[0]
        dp[vc] = pd.to_numeric(dp[vc], errors="coerce")
        dp = dp.dropna(subset=[vc]).groupby([code_c, yr_c], as_index=False)[vc].mean()
        for iso3, yr, val in zip(dp[code_c], dp[yr_c], dp[vc]):
            rows.append({
                "country_code": iso3, "indicator_code": pcode,
                "year": int(yr), "value": float(val), "source": "OWID-PISA", "is_projection": False,
            })

    out = tidy(pd.DataFrame(rows), universe=UNIVERSE)
    if not out.empty:
        piv_chk = out.pivot(index=["country_code", "year"], columns="indicator_code", values="value")
        assert {"PISA.MAT", "PISA.REA", "PISA.SCI"} <= set(piv_chk.columns), f"Missing PISA subjects: {set(piv_chk.columns)}"
        for a, b in [("PISA.MAT", "PISA.REA"), ("PISA.MAT", "PISA.SCI"), ("PISA.REA", "PISA.SCI")]:
            ov = piv_chk[[a, b]].dropna()
            assert len(ov) > 0 and not np.allclose(ov[a].values, ov[b].values), f"PISA subjects {a} and {b} are identical!"
    return out

df_owid_pisa = cached("owid_pisa", fetch_owid_pisa, refresh="owid_pisa" in REFRESH, expected_series=3)
```

[owid_pisa (cached)]    1585 rows |  95 countries |   3 series / 3 expected

```python
# 2aa. [ingest] UNESCO UIS Completion Rate (CR.3)
def fetch_uis():
    uis_url = "https://api.uis.unesco.org/api/public/data/indicators"
    r_uis = http_get(uis_url, params={"indicator": "CR.3", "startYear": YEAR_FLOOR, "endYear": TARGET_END_YEAR}, timeout=30, tries=2)
    if r_uis is None or r_uis.status_code != 200:
        print(f"  UNESCO UIS HTTP {r_uis.status_code if r_uis is not None else 'CONN_ERR'}")
        return pd.DataFrame(columns=STD_COLS)
    recs = r_uis.json().get("records", [])
    rows = [
        {"country_code": rec["geoUnit"], "indicator_code": "UIS.CR3",
         "year": int(rec["year"]), "value": float(rec["value"]), "source": "UNESCO-UIS", "is_projection": False}
        for rec in recs
        if rec.get("geoUnit") in UNIVERSE and rec.get("year") is not None and rec.get("value") is not None
        and YEAR_FLOOR <= int(rec["year"]) <= TARGET_END_YEAR
    ]
    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_uis = cached("uis", fetch_uis, refresh="uis" in REFRESH, expected_series=1)
```

[uis (cached)  ]    1830 rows | 184 countries |   1 series / 1 expected

```python
# 2ab. [ingest] EM-DAT Natural Disasters via OWID (acts_of_nature active replacement)
EMDAT_DEATHS_URL = "https://ourworldindata.org/grapher/natural-disasters-deaths.csv?v=1&csvType=full&useColumnShortNames=false"

def fetch_emdat():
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
    df_e = df_e[df_e["Year"].between(YEAR_FLOOR, TARGET_END_YEAR)]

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

    participating = sorted(df_e["Code"].unique())
    min_yr, max_yr = int(df_e["Year"].min()), int(df_e["Year"].max())
    full_grid = pd.MultiIndex.from_product([participating, range(min_yr, max_yr + 1)], names=["Code", "Year"])
    density = len(df_e) / max(1, len(full_grid))
    if density < 0.90:
        df_e = df_e.set_index(["Code", "Year"]).reindex(full_grid).fillna({"_val": 0.0}).reset_index()

    out = pd.DataFrame({
        "country_code": df_e["Code"],
        "indicator_code": "OWID.EMDAT_DISASTER_DEATHS",
        "year": df_e["Year"],
        "value": df_e["_val"],
        "source": "OWID-EMDAT",
        "is_projection": False,
    })
    return tidy(out, universe=UNIVERSE)

df_emdat = cached("emdat", fetch_emdat, refresh="emdat" in REFRESH, expected_series=1)
```

[emdat (cached)]    5616 rows | 216 countries |   1 series / 1 expected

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
            "https://api.worldbank.org/v2/indicator",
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

    default_sid = discovered[0][0] if discovered else src_ids[0]
    seen = {cid for _, cid in discovered}
    for c in BREADY_DEFAULT_CODES:
        if c not in seen:
            discovered.append((default_sid, c))
            seen.add(c)
    return discovered

def fetch_wb_bready():
    targets = _discover_bready_source_and_codes()
    frames = []
    seen_codes = set()
    dr = f"{max(2023, YEAR_FLOOR)}:{TARGET_END_YEAR}"

    for sid, code in targets:
        if code in seen_codes:
            continue
        df_part, _ = _wb_v2_rest_fetch(code, source_id=sid, source_label="WB-BREADY", date_range=dr)
        if df_part.empty and sid != 2:
            df_part, _ = _wb_v2_rest_fetch(code, source_id=2, source_label="WB-BREADY", date_range=dr)
        if not df_part.empty:
            frames.append(df_part)
            seen_codes.add(code)
        time.sleep(0.25)

    headline_bready = {"IC.BRE.P1.RF", "IC.BRE.P2.PS", "IC.BRE.P3.OE", "IC.BRE.BE.OS", "IC.BRE.DR.OS"}
    if not frames or not (headline_bready <= seen_codes):
        d360_url = "https://data360api.worldbank.org/data360/data"
        for code in BREADY_DEFAULT_CODES:
            if code in seen_codes:
                continue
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
                    if iso3 in UNIVERSE and pd.notna(yr) and pd.notna(val) and YEAR_FLOOR <= int(yr) <= TARGET_END_YEAR:
                        rows.append({
                            "country_code": iso3, "indicator_code": code,
                            "year": int(yr), "value": float(val), "source": "WB-BREADY", "is_projection": False,
                        })
                if rows:
                    frames.append(tidy(pd.DataFrame(rows)))
                    seen_codes.add(code)
            except Exception:
                continue

    if not frames:
        record_probe("WB.BREADY", "https://api.worldbank.org/v2/sources", "EMPTY", "PROBED_FAILED", "No B-READY series returned")
        return pd.DataFrame(columns=STD_COLS)

    return tidy(pd.concat(frames, ignore_index=True))

df_wb_bready = cached("wb_bready", fetch_wb_bready, refresh="wb_bready" in REFRESH)
```

[wb_bready (cached)]    3000 rows | 100 countries |  30 series

```python
# 2ad. [ingest] WIPO Global Innovation Index (Index Structure -> NUM / Synthetic Key Lookup -> Data)
_GII_SYNTH_KEY = "__GII_SCORE__"

def _clean_wipo_num(series):
    s = np.where(series.isna(), "", series.astype(str).str.strip())
    out = pd.Series(s, index=series.index, dtype="object")
    out[out.str.lower().isin({"nan", "none"})] = ""
    out = out.str.replace(r"(?i)^IN\.", "", regex=True).str.strip()
    return out

def _parse_wipo_gii_excel(raw_bytes, edition_year):
    xl = pd.ExcelFile(io.BytesIO(raw_bytes))
    if not {"Index Structure", "Data"} <= set(xl.sheet_names):
        return [], f"missing Index Structure/Data sheets ({xl.sheet_names})"

    idx_df = xl.parse("Index Structure")
    idx_df.columns = [str(c).strip().upper() for c in idx_df.columns]
    if not {"NUM", "NAME"} <= set(idx_df.columns):
        return [], f"Index Structure unexpected cols={list(idx_df.columns)}"

    idx_df["NUM_STR"] = _clean_wipo_num(idx_df["NUM"])
    idx_df["NAME_STR"] = idx_df["NAME"].astype(str).str.strip()

    target_nums = {
        "1.3.1": "WIPO.IN.1.3.1",
        "1.3.2": "WIPO.IN.1.3.2",
    }
    gii_mask = idx_df["NAME_STR"].str.fullmatch(r"(?i)global innovation index(?:\s*score)?")
    if not gii_mask.any() and "LEVEL" in idx_df.columns:
        gii_mask = pd.to_numeric(idx_df["LEVEL"], errors="coerce").eq(0)
    if not gii_mask.any():
        gii_mask = idx_df["NAME_STR"].str.contains(r"(?i)^global innovation index", na=False)
    if gii_mask.any():
        gii_num = idx_df.loc[gii_mask, "NUM_STR"].iloc[0]
        target_nums[gii_num if gii_num else _GII_SYNTH_KEY] = "WIPO.GII_SCORE"

    web_mask = idx_df["NAME_STR"].str.contains(r"(?i)github|top-level domains|websites", na=False)
    if web_mask.any():
        web_num = idx_df.loc[web_mask, "NUM_STR"].iloc[0]
        if web_num:
            target_nums[web_num] = "WIPO.NEW_MAJOR_WEBSITES"

    if not target_nums:
        return [], "no GII NUM matched in Index Structure"

    data_df = xl.parse("Data")
    data_df.columns = [str(c).strip().upper() for c in data_df.columns]
    num_col = next((c for c in data_df.columns if c in ("NUM", "IND_CODE", "CODE", "INDICATOR")), None)
    val_col = next((c for c in data_df.columns if c in ("SCORE", "VALUE", "OBS_VALUE", "DATA")), None)
    iso_col = next((c for c in data_df.columns if c in ("ISO3", "ECONOMY_ISO3", "COUNTRY_CODE")), None)
    eco_col = next((c for c in data_df.columns if "ECONOMY" in c or "COUNTRY" in c), None)
    yr_col = next((c for c in data_df.columns if "YEAR" in c), None)

    name_col = next(
        (c for c in data_df.columns if c in ("NAME", "INDICATOR_NAME", "IND_NAME", "INDICATOR", "TITLE", "INDICATOR_TITLE") and c != num_col),
        None,
    )
    if name_col is None:
        name_col = next(
            (c for c in data_df.columns
             if ("NAME" in c or "TITLE" in c or "INDICATOR" in c)
             and c != num_col and "ECONOMY" not in c and "COUNTRY" not in c and "SHORT" not in c),
            None,
        )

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

    data_df["NUM_STR"] = _clean_wipo_num(data_df[num_col])
    if _GII_SYNTH_KEY in target_nums:
        if name_col is None:
            raise ValueError(f"WIPO {edition_year} Data sheet missing indicator-name column for blank-NUM matching (cols={list(data_df.columns)})")
        blank_num = data_df["NUM_STR"] == ""
        gii_name_mask = data_df[name_col].astype(str).str.strip().str.contains(r"(?i)^global innovation index", na=False)
        data_df.loc[blank_num & gii_name_mask, "NUM_STR"] = _GII_SYNTH_KEY

    sub = data_df[data_df["NUM_STR"].isin(target_nums)].copy()
    sub["country_code"] = sub[iso_col].astype(str).str.strip().str.upper()
    sub = sub[sub["country_code"].isin(UNIVERSE)].copy()
    sub["value"] = pd.to_numeric(sub[val_col], errors="coerce")
    sub["year"] = pd.to_numeric(sub[yr_col], errors="coerce").fillna(edition_year) if yr_col else edition_year
    sub = sub.dropna(subset=["value", "year"])
    sub = sub[sub["year"].between(YEAR_FLOOR, TARGET_END_YEAR)]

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
    gii_urls = [
        (2025, "https://tind.wipo.int/record/58882/files/wipo-pub-2000-2025-gii-tech1.xlsx"),
        (2024, "https://tind.wipo.int/record/50205/files/wipo-pub-2000-2024-tech1.xlsx"),
        (2023, "https://tind.wipo.int/record/49356/files/wipo-pub-2000-2023-tech1.xlsx"),
        (2022, "https://tind.wipo.int/record/50141/files/wipo-pub-2000-2022-tech1.xlsx"),
    ]
    all_rows, errs = [], []
    for yr, url in gii_urls:
        if yr < YEAR_FLOOR or yr > TARGET_END_YEAR:
            continue
        r = http_get(url, timeout=45, tries=2)
        if r is None or r.status_code != 200 or not r.content:
            errs.append(f"{url} -> HTTP {r.status_code if r is not None else 'CONN_ERR'}")
            continue
        try:
            gii_rows, info = _parse_wipo_gii_excel(r.content, yr)
            if gii_rows:
                all_rows.extend(gii_rows)
            else:
                errs.append(f"{url} -> {info}")
        except Exception as e:
            errs.append(f"{url} -> parse {type(e).__name__}: {str(e)[:80]}")

    if not all_rows:
        msg = "; ".join(errs) or "No WIPO GII rows parsed"
        record_probe("WIPO.GII_SCORE", gii_urls[0][1], "FAILED", "PROBED_FAILED", msg)
        return pd.DataFrame(columns=STD_COLS)

    out_pre = pd.DataFrame(all_rows).drop_duplicates(
        subset=["country_code", "indicator_code", "year"], keep="first"
    )
    return tidy(out_pre, universe=UNIVERSE)

df_wipo_gii = cached("wipo_gii", fetch_wipo_gii, refresh="wipo_gii" in REFRESH, expected_series=4)
```

[wipo_gii (cached)]    1931 rows | 141 countries |   4 series / 4 expected

```python
# 2ae. [ingest] Active Armed Forces Personnel (Wikipedia IISS Table + CIA World Factbook Fallback)
from html.parser import HTMLParser

WIKI_MIL_URL = "https://en.wikipedia.org/wiki/List_of_countries_by_number_of_military_and_paramilitary_personnel"
WFB_ZIP_URL = "https://github.com/factbook/factbook.json/archive/refs/heads/master.zip"

class _SimpleTableParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tables, self._tbl, self._row, self._cell = [], None, None, None
        self._in_cell = False

    def handle_starttag(self, tag, attrs):
        if tag == "table":
            self._tbl = []
        elif tag == "tr" and self._tbl is not None:
            self._row = []
        elif tag in ("td", "th") and self._row is not None:
            self._cell, self._in_cell = [], True

    def handle_data(self, data):
        if self._in_cell:
            self._cell.append(data)

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self._in_cell:
            self._row.append(" ".join("".join(self._cell).split()))
            self._in_cell = False
        elif tag == "tr" and self._row is not None:
            if self._row:
                self._tbl.append(self._row)
            self._row = None
        elif tag == "table" and self._tbl is not None:
            if self._tbl:
                self.tables.append(self._tbl)
            self._tbl = None

def _parse_personnel_num(val):
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return np.nan
    s = re.sub(r"\[[^\]]*\]|\([^)]*\)", " ", str(val))
    s = s.replace(",", "").replace("~", "").replace("+", "").strip()
    m = re.search(r"(\d+(?:\.\d+)?)", s)
    return float(m.group(1)) if m else np.nan

def _parse_wfb_personnel_text(text):
    if not text:
        return np.nan
    t = str(text)
    if re.search(r"(?i)no regular military|no standing military|no military forces|none\b", t[:120]):
        return 0.0
    for pat in [
        r"(?:approximately|about|roughly|up to|over|around|nearly|total of)?\s*([\d,\.]+)\s*(million|thousand)?\s*(?:active[\s\-]*(?:duty\s*)?(?:military\s*|armed\s*|defense\s*|defence\s*)?(?:personnel|troops|forces|soldiers))",
        r"active[\s\-]*(?:duty\s*)?(?:military\s*|armed\s*)?(?:personnel|troops|forces)?[:\s]+(?:approximately|about|roughly)?\s*([\d,\.]+)\s*(million|thousand)?",
    ]:
        m = re.search(pat, t, flags=re.IGNORECASE)
        if m:
            num = float(m.group(1).replace(",", ""))
            unit = (m.group(2) or "").lower()
            if unit == "million":
                num *= 1e6
            elif unit == "thousand":
                num *= 1e3
            if 0.0 <= num <= 10_000_000.0:
                return num
    return np.nan

def fetch_mil_personnel():
    min_countries = 30
    snap_year = min(TARGET_END_YEAR, max(2024, CURRENT_YEAR - 1))
    by_iso = {}

    # 1. Primary: Wikipedia IISS Active Military Personnel table
    wiki_hdrs = {
        "User-Agent": "DalioGaugesPipeline/1.0 (https://en.wikipedia.org/; research)",
        "Accept-Language": "en-US,en;q=0.9",
    }
    r = http_get(WIKI_MIL_URL, headers=wiki_hdrs, timeout=45, tries=2)
    if r is not None and r.status_code == 200 and r.text:
        parsed_rows = []
        try:
            tables = pd.read_html(io.StringIO(r.text))
            for tbl in tables:
                cols = [" ".join(map(str, c)).strip() if isinstance(c, tuple) else str(c) for c in tbl.columns]
                c_col = next((i for i, cl in enumerate(cols) if "country" in cl.lower()), None)
                a_col = next((i for i, cl in enumerate(cols) if "active" in cl.lower() and "total" not in cl.lower()), None)
                if c_col is not None and a_col is not None:
                    for _, row in tbl.iterrows():
                        parsed_rows.append((row.iloc[c_col], row.iloc[a_col]))
                    if len(parsed_rows) >= min_countries:
                        break
                    parsed_rows = []
        except Exception:
            tp = _SimpleTableParser()
            tp.feed(r.text)
            for tbl in tp.tables:
                hdr = tbl[0]
                c_col = next((i for i, cl in enumerate(hdr) if "country" in cl.lower()), None)
                a_col = next((i for i, cl in enumerate(hdr) if "active" in cl.lower() and "total" not in cl.lower()), None)
                if c_col is not None and a_col is not None and len(tbl) > min_countries:
                    for row in tbl[1:]:
                        if len(row) > max(c_col, a_col):
                            parsed_rows.append((row[c_col], row[a_col]))
                    break

        if parsed_rows:
            names = [re.sub(r"\[[^\]]*\]", "", str(nm)).strip() for nm, _ in parsed_rows]
            isos = to_iso3(names).tolist()
            cand = {}
            for iso3, (_, raw_val) in zip(isos, parsed_rows):
                val = _parse_personnel_num(raw_val)
                if iso3 in UNIVERSE and pd.notna(val) and 0.0 <= val <= 10_000_000.0:
                    cand[iso3] = max(cand.get(iso3, 0.0), float(val))
            if len(cand) >= min_countries and cand.get("USA", 0) > 500_000 and cand.get("CHN", 0) > 500_000:
                for iso3, val in cand.items():
                    by_iso[iso3] = (val, "IISS-WIKI")

    # 2. Supplement missing countries (or fallback) via CIA World Factbook JSON archive
    r_wfb = http_get(WFB_ZIP_URL, timeout=90, tries=2)
    if r_wfb is not None and r_wfb.status_code == 200 and r_wfb.content:
        try:
            wfb_raw = []
            with zipfile.ZipFile(io.BytesIO(r_wfb.content)) as z:
                for n in z.namelist():
                    if not re.match(r"^[^/]+/(?!meta/|world/)[a-z-]+/[a-z]{2}\.json$", n):
                        continue
                    js = json.loads(z.open(n).read().decode("utf-8", errors="ignore"))
                    gov = js.get("Government", {})
                    cname = (
                        (gov.get("Country name", {}).get("conventional short form") or {}).get("text")
                        or (gov.get("Country name", {}).get("conventional long form") or {}).get("text")
                        or js.get("name")
                    )
                    if not cname or str(cname).lower() == "none":
                        cname = (gov.get("Country name", {}).get("conventional long form") or {}).get("text")
                    mil_sec = js.get("Military and Security", {})
                    txt = (mil_sec.get("Military and security service personnel strengths") or {}).get("text", "")
                    val = _parse_wfb_personnel_text(txt)
                    if cname and pd.notna(val):
                        wfb_raw.append((str(cname).strip(), float(val)))
            if wfb_raw:
                isos = to_iso3([nm for nm, _ in wfb_raw]).tolist()
                for iso3, (_, val) in zip(isos, wfb_raw):
                    if iso3 in UNIVERSE and iso3 not in by_iso:
                        by_iso[iso3] = (val, "CIA-WFB")
        except Exception as e:
            print(f"  CIA-WFB fallback parse warning: {e}")

    if not by_iso:
        record_probe("MIL.ARMED_FORCES_ACTIVE", WIKI_MIL_URL, "EMPTY", "PROBED_FAILED", "No armed forces personnel rows parsed")
        return pd.DataFrame(columns=STD_COLS)

    rows = [
        {
            "country_code": iso3,
            "indicator_code": "MIL.ARMED_FORCES_ACTIVE",
            "year": snap_year,
            "value": float(val),
            "source": src,
            "is_projection": False,
        }
        for iso3, (val, src) in sorted(by_iso.items())
    ]
    return tidy(pd.DataFrame(rows), universe=UNIVERSE)

df_mil_personnel = cached("mil_personnel", fetch_mil_personnel, refresh="mil_personnel" in REFRESH, expected_series=1)
```

[mil_personnel (cached)]     176 rows | 176 countries |   1 series / 1 expected

```python
# 2af. [ingest] World Justice Project (WJP) Rule of Law Index (2019..CURRENT_YEAR)
import csv

WJP_FACTOR_MAP = {
    "2.1": "WJP.2_1",
    "2.4": "WJP.2_4",
    "6.3": "WJP.6_3",
    "7.5": "WJP.7_5",
    "7.6": "WJP.7_6",
}
_WJP_FACTOR_RE = re.compile(r"^\s*(2\.1|2\.4|6\.3|7\.5|7\.6)\.?\s+")

def fetch_wjp():
    rows = []
    for yr in range(2019, CURRENT_YEAR + 1):
        if yr < YEAR_FLOOR or yr > TARGET_END_YEAR:
            continue
        url = f"https://worldjusticeproject.org/rule-of-law-index/data/{yr}.csv"
        r = http_get(url, timeout=45, tries=2)
        if r is None or r.status_code != 200 or not r.content:
            continue

        text = r.content.decode("utf-8-sig", errors="replace")
        reader = csv.reader(io.StringIO(text))
        parsed = [row for row in reader if row and any(str(cell).strip() for cell in row)]
        if len(parsed) < 2:
            continue

        hdr_idx = next(
            (i for i, row in enumerate(parsed)
             if len(row) > 10 and str(row[0]).strip().lower() in ("country", "countries", "factor", "")),
            0,
        )
        hdr = [str(c).strip() for c in parsed[hdr_idx]]
        if len(hdr) <= 2:
            continue

        raw_names = hdr[1:]
        isos = to_iso3(raw_names).tolist()
        col_iso_pairs = [
            (col_i, iso)
            for col_i, iso in enumerate(isos, start=1)
            if iso in UNIVERSE
        ]
        if not col_iso_pairs:
            continue

        for row in parsed[hdr_idx + 1:]:
            label = str(row[0]).strip()
            m = _WJP_FACTOR_RE.match(label)
            if not m:
                continue
            code = WJP_FACTOR_MAP[m.group(1)]
            n_cells = len(row)
            for col_i, iso in col_iso_pairs:
                if col_i >= n_cells:
                    continue
                val = pd.to_numeric(str(row[col_i]).strip(), errors="coerce")
                if pd.notna(val):
                    rows.append({
                        "country_code": iso,
                        "indicator_code": code,
                        "year": int(yr),
                        "value": float(val),
                        "source": "WJP",
                        "is_projection": False,
                    })

    if not rows:
        record_probe("WJP.2_1", "https://worldjusticeproject.org/rule-of-law-index/data/2023.csv", "EMPTY", "PROBED_FAILED", "No WJP rows parsed")
        return pd.DataFrame(columns=STD_COLS)

    out_df = pd.DataFrame(rows).drop_duplicates(
        subset=["country_code", "indicator_code", "year"], keep="first"
    )
    return tidy(out_df, source="WJP", universe=UNIVERSE)

df_wjp = cached("wjp", fetch_wjp, refresh="wjp" in REFRESH, expected_series=len(WJP_FACTOR_MAP))
```

[wjp (cached)  ]    5515 rows | 143 countries |   5 series / 5 expected

```python
# 3a. [prep] Prep Constants, Output Paths & ETF Observation Weights (silver.observations)
import duckdb
from sklearn.impute import KNNImputer

MIN_CROSS_SECTION = 30
OUT_DIR = Path("data/dalitest/out")
OUT_DIR.mkdir(parents=True, exist_ok=True)

DALIO_35 = [
    "USA", "CHN", "DEU", "JPN", "KOR", "IND", "GBR", "FRA", "RUS", "SGP",
    "AUS", "TUR", "CAN", "CHE", "BRA", "NLD", "IDN", "ITA", "ESP", "SAU",
    "MEX", "ZAF", "ARG", "ARE", "POL", "COL", "THA", "CHL", "SWE", "HUN",
    "CZE", "PRT", "BEL", "NOR", "GRC",
]

DB_PATH = Path("data/etf.duckdb")
target_countries = []
OBS_WEIGHTS = pd.Series(0.0, index=UNIVERSE, dtype=float)

if DB_PATH.exists():
    try:
        con = duckdb.connect(str(DB_PATH), read_only=True)
        df_obs = con.execute("SELECT * FROM silver.observations WHERE family = 'country'").df()
        con.close()

        target_codes = df_obs[["code"]].dropna(subset=["code"]).drop_duplicates().copy()
        if not target_codes.empty:
            target_codes["iso3"] = to_iso3(target_codes["code"])
            iso2_to_iso3 = target_codes.dropna(subset=["iso3"]).set_index("code")["iso3"].to_dict()
            df_obs["iso3"] = df_obs["code"].map(iso2_to_iso3)
        else:
            df_obs["iso3"] = None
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

Loaded 109 target countries from silver.observations (283,037 valid records).

```python
# 3b. [prep] Euro Accession, XM Broadcast, UCDP Zero-Fill, Derived Series & Option A EUR Attribution
def get_euro_area_accession(universe=UNIVERSE):
    """
    Build {ISO3: accession_year} from country_converter EURO metadata and known
    sovereign Euro Area accession years (including BGR: 2026).
    """
    cc = _COCO if "_COCO" in globals() else coco.CountryConverter()
    cc_df = cc.data
    euro_iso3 = set(
        cc_df.loc[cc_df["EURO"].astype(str).str.upper().eq("EURO"), "ISO3"].dropna().astype(str)
    )
    known_acc = {
        "AUT": 1999, "BEL": 1999, "DEU": 1999, "ESP": 1999, "FIN": 1999, "FRA": 1999,
        "IRL": 1999, "ITA": 1999, "LUX": 1999, "NLD": 1999, "PRT": 1999,
        "GRC": 2001, "SVN": 2007, "CYP": 2008, "MLT": 2008, "SVK": 2009,
        "EST": 2011, "LVA": 2014, "LTU": 2015, "HRV": 2023, "BGR": 2026,
    }
    unknown_euro = sorted((euro_iso3 & set(universe)) - set(known_acc))
    if unknown_euro:
        print(f"WARNING: EURO-flagged countries missing from known_acc (defaulting to 1999): {unknown_euro}")
    out = {}
    for iso3 in sorted((euro_iso3 | set(known_acc)) & set(universe)):
        out[iso3] = int(known_acc.get(iso3, 1999))
    return out


def expand_ecb_xm_rates(df_in, euro_accession, universe=UNIVERSE):
    """Broadcast BIS ECB XM policy rates to active Euro Area members lacking a national row."""
    if df_in.empty:
        return df_in
    univ_set = set(universe)
    add_rows = []
    for code in ("BIS.CBPOL.POLICY_RATE_END", "BIS.CBPOL.POLICY_RATE_AVG"):
        sub = df_in[df_in["indicator_code"] == code]
        xm_sub = sub[sub["country_code"] == "XM"]
        if xm_sub.empty:
            continue
        nat_keys = set(
            zip(
                sub.loc[sub["country_code"].isin(univ_set), "country_code"],
                sub.loc[sub["country_code"].isin(univ_set), "year"].astype(int),
            )
        )
        for _, r in xm_sub.iterrows():
            y = int(r["year"])
            for iso3, acc_y in euro_accession.items():
                if iso3 in univ_set and y >= max(1999, int(acc_y)) and (iso3, y) not in nat_keys:
                    add_rows.append({
                        "country_code": iso3,
                        "indicator_code": code,
                        "year": y,
                        "value": float(r["value"]),
                        "source": r["source"],
                        "is_projection": bool(r["is_projection"]),
                    })
                    nat_keys.add((iso3, y))
    if not add_rows:
        return df_in
    return pd.concat([df_in, pd.DataFrame(add_rows)], ignore_index=True)


def zerofill_ucdp_conflicts(df_in, universe=UNIVERSE, year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR):
    """
    Zero-fill UCDP.INTERNAL_CONFLICT_DEATHS across UNIVERSE x [year_floor .. ucdp_max_year].
    Years after ucdp_max_year are NOT zero-filled (left to Step 1 ffill(limit=3)).
    Returns (df_out, synth_zero_keys, ucdp_max_year).
    """
    ucdp_mask = (
        (df_in["indicator_code"] == "UCDP.INTERNAL_CONFLICT_DEATHS")
        & df_in["country_code"].isin(universe)
        & (~df_in["is_projection"].astype(bool))
        & (df_in["year"] >= int(year_floor))
        & (df_in["year"] <= int(target_end_year))
    )
    ucdp_sub = df_in.loc[ucdp_mask]
    if ucdp_sub.empty:
        return df_in, set(), None

    ucdp_max_year = int(ucdp_sub["year"].max())
    native_keys = set(zip(ucdp_sub["country_code"], ucdp_sub["year"].astype(int)))
    synth_keys = set()
    add_rows = []
    for y in range(int(year_floor), ucdp_max_year + 1):
        for c in universe:
            if (c, y) not in native_keys:
                synth_keys.add((c, y))
                add_rows.append({
                    "country_code": c,
                    "indicator_code": "UCDP.INTERNAL_CONFLICT_DEATHS",
                    "year": y,
                    "value": 0.0,
                    "source": "UCDP-ZERO-FILL",
                    "is_projection": False,
                })
    if not add_rows:
        return df_in, synth_keys, ucdp_max_year
    return pd.concat([df_in, pd.DataFrame(add_rows)], ignore_index=True), synth_keys, ucdp_max_year


def build_derived(df_base, proj_from=PROJ_FROM, universe=None, euro_accession=None):
    print("Building derived series (before filtering is_projection == True)...")
    univ = list(UNIVERSE if universe is None else universe)
    ea_acc = EURO_ACCESSION if euro_accession is None else euro_accession
    rows = []

    non_proj_base = df_base[(~df_base["is_projection"].astype(bool)) & (df_base["year"] < int(proj_from))]

    def wide(code, src_df=non_proj_base):
        sub = src_df[src_df["indicator_code"] == code]
        if sub.empty:
            return pd.DataFrame()
        return sub.pivot_table(index="year", columns="country_code", values="value", aggfunc="first").sort_index()

    def _emit(mat, code, proj_flag=None):
        if mat is None or mat.empty:
            return
        for y in mat.index:
            yi = int(y)
            is_p = (yi >= int(proj_from)) if proj_flag is None else bool(proj_flag)
            if not is_p and yi >= int(proj_from):
                continue
            for c, val in mat.loc[y].dropna().items():
                if c in univ:
                    rows.append({
                        "country_code": c, "indicator_code": code,
                        "year": yi, "value": float(val), "source": "DERIVED", "is_projection": is_p,
                    })

    # 1. Working age population growth YoY & forward 10y (uses full df_base with PROJ.SP.POP.*)
    wa = wide("SP.POP.1564.TO", src_df=df_base)
    wa_proj = wide("PROJ.SP.POP.1564.TO", src_df=df_base)
    if not wa.empty:
        wa_combined = wa.combine_first(wa_proj) if not wa_proj.empty else wa
        yoy = (wa_combined.pct_change() * 100.0).dropna(how="all")
        _emit(yoy, "DERIVED.WORKING_AGE_GROWTH_YOY")
        for y in wa_combined.index:
            if y + 10 in wa_combined.index:
                t0, t10 = wa_combined.loc[y], wa_combined.loc[y + 10]
                fwd = (((t10 / t0.where(t0 > 0)).replace(0, np.nan) ** (1.0 / 10.0)) - 1.0) * 100.0
                for c, val in fwd.dropna().items():
                    if c in univ:
                        rows.append({
                            "country_code": c, "indicator_code": "DERIVED.WORKING_AGE_GROWTH_FWD10",
                            "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= int(proj_from),
                        })

    # 2. Dependency ratio change forward 10y: DPND(t+10) - DPND(t) (uses full df_base)
    dpnd = wide("SP.POP.DPND", src_df=df_base)
    dpnd_proj = wide("PROJ.SP.POP.DPND", src_df=df_base)
    if not dpnd.empty:
        dpnd_comb = dpnd.combine_first(dpnd_proj) if not dpnd_proj.empty else dpnd
        for y in dpnd_comb.index:
            if y + 10 in dpnd_comb.index:
                chg = dpnd_comb.loc[y + 10] - dpnd_comb.loc[y]
                for c, val in chg.dropna().items():
                    if c in univ:
                        rows.append({
                            "country_code": c, "indicator_code": "DERIVED.DEPENDENCY_RATIO_CHG_FWD10",
                            "year": int(y), "value": float(val), "source": "DERIVED", "is_projection": int(y) >= int(proj_from),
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

    # 5. Debt growth minus income growth: compute 5y diff within each source independently before combine_first
    bis_n = wide("BIS.TC.N.PCT_GDP")
    wb_priv = wide("FS.AST.PRVT.GD.ZS")
    imf_gov = wide("IMF.GGXWDG_NGDP")
    debt_alt = wb_priv + imf_gov if not wb_priv.empty and not imf_gov.empty else pd.DataFrame()

    bis_diff = pd.DataFrame()
    if not bis_n.empty:
        bis_n_full = bis_n.reindex(range(int(bis_n.index.min()), int(bis_n.index.max()) + 1))
        bis_diff = bis_n_full - bis_n_full.shift(5)

    alt_diff = pd.DataFrame()
    if not debt_alt.empty:
        debt_alt_full = debt_alt.reindex(range(int(debt_alt.index.min()), int(debt_alt.index.max()) + 1))
        alt_diff = debt_alt_full - debt_alt_full.shift(5)

    debt_diff = bis_diff.combine_first(alt_diff) if not bis_diff.empty else alt_diff
    if not debt_diff.empty:
        _emit(debt_diff, "DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", proj_flag=False)

    # 6. Displaced % of population & unified population normalizer (WDI SP.POP.TOTL + IMF.LP for TWN)
    wdi_pop = wide("SP.POP.TOTL")
    imf_lp = wide("IMF.LP")
    if not wdi_pop.empty and not imf_lp.empty:
        pop_ratio = (imf_lp / wdi_pop.where(wdi_pop > 0)).stack().dropna()
        if not pop_ratio.empty:
            med_pop = float(pop_ratio.median())
            print(f"  Unit parity check IMF.LP / SP.POP.TOTL: median={med_pop:.4f}")
            assert 0.98 < med_pop < 1.02, f"Unexpected population parity ratio: {med_pop}"
    pop = wdi_pop.combine_first(imf_lp) if (not wdi_pop.empty and not imf_lp.empty) else (imf_lp if wdi_pop.empty else wdi_pop)
    pop_pos = pop.where(pop > 0) if not pop.empty else pd.DataFrame()

    disp = wide("UNHCR.DISPLACED_TOTAL")
    if not disp.empty and not pop_pos.empty:
        _emit(disp / pop_pos * 100.0, "UNHCR.DISPLACED_PCT_POP", proj_flag=False)

    # 7. PWT Derived Series (Weekly Hours, Output per Worker, Capital Stock Growth)
    pwt_avh = wide("PWT.AVH")
    if not pwt_avh.empty:
        _emit(pwt_avh / 52.0, "DERIVED.PWT_HOURS_WEEKLY", proj_flag=False)

    pwt_rgdpo = wide("PWT.RGDPO")
    pwt_emp = wide("PWT.EMP")
    if not pwt_rgdpo.empty and not pwt_emp.empty:
        _emit(pwt_rgdpo / pwt_emp.where(pwt_emp > 0) * 1e6, "PWT.RGDPO_PER_WORKER", proj_flag=False)

    pwt_rkna = wide("PWT.RKNA")
    if not pwt_rkna.empty:
        pwt_rkna_full = pwt_rkna.reindex(range(int(pwt_rkna.index.min()), int(pwt_rkna.index.max()) + 1))
        _emit(
            (pwt_rkna_full.pct_change(fill_method=None) * 100.0).replace([np.inf, -np.inf], np.nan),
            "PWT.RKNA_GROWTH",
            proj_flag=False,
        )

    # 8. PISA Mean (with EdStats overlap parity check; prefer OWID PISA.* combined with EdStats LO.PISA.*)
    pisa_stack = []
    for o_code, e_code in [("PISA.MAT", "LO.PISA.MAT"), ("PISA.REA", "LO.PISA.REA"), ("PISA.SCI", "LO.PISA.SCI")]:
        om, em = wide(o_code), wide(e_code)
        if not om.empty and not em.empty:
            pisa_diff = (om - em).abs().stack().dropna()
            if not pisa_diff.empty:
                med_pisa_diff = float(pisa_diff.median())
                print(f"  Parity check {o_code} vs {e_code}: median_abs_diff={med_pisa_diff:.4f} (n={len(pisa_diff)})")
                assert med_pisa_diff < 0.01, f"PISA subject mismatch for {o_code} vs {e_code}: median_abs_diff={med_pisa_diff}"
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

    # 9b. Active Armed Forces Personnel (extends WDI 2000..2020 MS.MIL.TOTL.P1 with current MIL.ARMED_FORCES_ACTIVE)
    mil_act = wide("MIL.ARMED_FORCES_ACTIVE")
    mil_wdi = wide("MS.MIL.TOTL.P1")
    mil_comb = pd.DataFrame()
    if not mil_act.empty:
        if not mil_wdi.empty:
            act_last = mil_act.ffill().iloc[-1]
            wdi_last = mil_wdi.ffill().iloc[-1]
            ov = pd.concat([act_last.rename("act"), wdi_last.rename("wdi")], axis=1).dropna()
            ov_pos = ov[(ov["act"] > 0) & (ov["wdi"] > 0)]
            if len(ov_pos) >= 30:
                med_mil_ratio = float((ov_pos["act"] / ov_pos["wdi"]).median())
                mil_rho = float(ov_pos["act"].corr(ov_pos["wdi"], method="spearman"))
                print(f"  Unit parity check MIL.ARMED_FORCES_ACTIVE vs MS.MIL.TOTL.P1: median_ratio={med_mil_ratio:.4f}, rho={mil_rho:.4f} (n={len(ov_pos)})")
                assert 0.5 < med_mil_ratio < 2.0 and mil_rho > 0.85, f"Unexpected military personnel parity: ratio={med_mil_ratio}, rho={mil_rho}"
            mil_comb = mil_act.combine_first(mil_wdi)
        else:
            mil_comb = mil_act
        _emit(mil_comb, "DERIVED.MIL_PERSONNEL_ACTIVE", proj_flag=False)

    # 10. Per-capita normalizers (Rule 1)
    if not pop_pos.empty:
        for base_code in [
            "MS.MIL.XPND.CD", "MS.MIL.TOTL.P1", "IP.PAT.RESD",
            "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT",
        ]:
            b_mat = wide(base_code)
            if not b_mat.empty:
                _emit(b_mat / pop_pos, f"DERIVED.PER_CAPITA.{base_code}", proj_flag=False)

        if not mil_comb.empty:
            _emit(mil_comb / pop_pos, "DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE", proj_flag=False)

        ucdp_mat = wide("UCDP.INTERNAL_CONFLICT_DEATHS")
        if not ucdp_mat.empty:
            ucdp_pc = (ucdp_mat / pop_pos).where(~ucdp_mat.eq(0.0), 0.0)
            _emit(ucdp_pc, "DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS", proj_flag=False)

        for src_code, out_code in [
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

    # 14. Option A: Reserve-Currency Non-Issuer Zeros & GDP-weighted EUR Attribution (ResT only)
    if not imf_ngdpd.empty and not gdp_cd.empty:
        ratio = (imf_ngdpd / gdp_cd.where(gdp_cd > 0)).stack().dropna()
        if not ratio.empty:
            med_ratio = float(ratio.median())
            print(f"  Unit parity check IMF.NGDPD / NY.GDP.MKTP.CD: median={med_ratio:.4f}")
            assert 0.9 < med_ratio < 1.1, f"Unexpected USD parity ratio: {med_ratio}"
    gdp_usd = (imf_ngdpd.combine_first(gdp_cd) if not imf_ngdpd.empty else gdp_cd).where(lambda x: x > 0)

    if not gdp_usd.empty:
        all_cols = sorted(set(univ))
        for raw_code, bloc_code, out_share_code in [
            ("IMF.COFER_SHARE", "IMF.COFER_SHARE_EUR_BLOC", "DERIVED.RES_COFER_SHARE"),
            ("BIS.FX_TURNOVER_SHARE", "BIS.FX_TURNOVER_SHARE_EUR_BLOC", "DERIVED.RES_FX_SHARE"),
            ("BIS.INTL_DEBT_CCY_SHARE", "BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC", "DERIVED.RES_DEBT_SHARE"),
        ]:
            raw_mat = wide(raw_code)
            bloc_mat = wide(bloc_code)
            all_yrs = sorted(
                set(raw_mat.index if not raw_mat.empty else [])
                | set(bloc_mat.index if not bloc_mat.empty else [])
            )
            if not all_yrs or not all_cols:
                continue

            raw_al = raw_mat.reindex(index=all_yrs, columns=all_cols) if not raw_mat.empty else pd.DataFrame(np.nan, index=all_yrs, columns=all_cols)
            gdp_al = gdp_usd.reindex(index=all_yrs, columns=all_cols)
            out_share = pd.DataFrame(np.nan, index=all_yrs, columns=all_cols, dtype=float)

            for y in all_yrs:
                ea_y = [c for c in all_cols if c in ea_acc and int(y) >= int(ea_acc[c])]
                ea_set_y = set(ea_y)
                non_ea_y = [c for c in all_cols if c not in ea_set_y]
                if non_ea_y:
                    out_share.loc[y, non_ea_y] = raw_al.loc[y, non_ea_y].fillna(0.0)

                eur_total = np.nan
                if not bloc_mat.empty and "EUR" in bloc_mat.columns and y in bloc_mat.index:
                    v_eur = bloc_mat.loc[y, "EUR"]
                    if pd.notna(v_eur):
                        eur_total = float(v_eur)
                if ea_y and pd.notna(eur_total):
                    ea_gdp = gdp_al.loc[y, ea_y].dropna()
                    assert not ea_gdp.empty and float(ea_gdp.sum()) > 0, (
                        f"Missing positive Euro Area GDP sum in {y} for {out_share_code}"
                    )
                    ea_w = ea_gdp / float(ea_gdp.sum())
                    out_share.loc[y, ea_w.index] = eur_total * ea_w
                    assert abs(float(out_share.loc[y, ea_w.index].sum()) - eur_total) < 1e-9, (
                        f"EUR share conservation failed for {out_share_code} in {y}"
                    )

            _emit(out_share, out_share_code, proj_flag=False)

    # 15. Royalty Payments / Receipts % of GDP (culture/innovation)
        for src_code, out_code in [
            ("BM.GSR.ROYL.CD", "DERIVED.ROYL_PAY_PCT_GDP"),
            ("BX.GSR.ROYL.CD", "DERIVED.ROYL_REC_PCT_GDP"),
        ]:
            r_mat = wide(src_code)
            if not r_mat.empty:
                _emit(r_mat / gdp_usd * 100.0, out_code, proj_flag=False)

    # 16. Real Policy Rate, IMF MFS Real Rate & Unified Real Policy Rate Variants (+ CPI parity check)
    weo_cpi = wide("IMF.PCPIPCH")
    wdi_cpi = wide("FP.CPI.TOTL.ZG")
    if not weo_cpi.empty and not wdi_cpi.empty:
        cpi_ov = pd.concat([weo_cpi.stack().rename("weo"), wdi_cpi.stack().rename("wdi")], axis=1).dropna()
        if len(cpi_ov) >= 30:
            cpi_diff = (cpi_ov["weo"] - cpi_ov["wdi"]).abs()
            med_cpi_diff = float(cpi_diff.median())
            print(f"  Unit parity check IMF.PCPIPCH vs FP.CPI.TOTL.ZG: median_abs_diff={med_cpi_diff:.4f} pp (n={len(cpi_ov)})")
            assert med_cpi_diff < 1.0, f"Unexpected CPI scale divergence: {med_cpi_diff}"

    cpi_comb = weo_cpi.combine_first(wdi_cpi) if not weo_cpi.empty else wdi_cpi
    cb_pol = wide("BIS.CBPOL.POLICY_RATE_END")
    if not cb_pol.empty and not cpi_comb.empty:
        _emit(cb_pol - cpi_comb, "DERIVED.REAL_POLICY_RATE", proj_flag=False)

    mfs_pol = wide("IMF.MFS_IR_POLICY_RATE")
    mfs_mm = wide("IMF.MFS_IR_MONEY_MARKET_RATE")
    mfs_lend = wide("IMF.MFS_IR_LENDING_RATE")
    mfs_nolend = mfs_pol.combine_first(mfs_mm) if not mfs_pol.empty else mfs_mm
    mfs_base = mfs_nolend.combine_first(mfs_lend) if (not mfs_nolend.empty and not mfs_lend.empty) else (mfs_lend if mfs_nolend.empty else mfs_nolend)
    if not mfs_base.empty and not cpi_comb.empty:
        _emit(mfs_base - cpi_comb, "DERIVED.MFS_REAL_RATE", proj_flag=False)

    unified_pol_nolend = cb_pol.combine_first(mfs_nolend) if (not cb_pol.empty and not mfs_nolend.empty) else (mfs_nolend if cb_pol.empty else cb_pol)
    if not unified_pol_nolend.empty and not cpi_comb.empty:
        _emit(unified_pol_nolend - cpi_comb, "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND", proj_flag=False)

    unified_pol = cb_pol.combine_first(mfs_base) if (not cb_pol.empty and not mfs_base.empty) else (mfs_base if cb_pol.empty else cb_pol)
    if not unified_pol.empty and not cpi_comb.empty:
        _emit(unified_pol - cpi_comb, "DERIVED.UNIFIED_REAL_POLICY_RATE", proj_flag=False)

    # 17. Smoothed 5-year EM-DAT Disaster Mortality per 100k population
    emdat = wide("OWID.EMDAT_DISASTER_DEATHS")
    if not emdat.empty and not pop_pos.empty:
        emdat_pc = emdat / pop_pos * 100_000.0
        if not emdat_pc.dropna(how="all").empty:
            yr_lo, yr_hi = int(emdat_pc.dropna(how="all").index.min()), int(emdat_pc.dropna(how="all").index.max())
            emdat_pc = emdat_pc.reindex(range(yr_lo, yr_hi + 1))
            _emit(emdat_pc.rolling(5, min_periods=3).mean(), "DERIVED.EMDAT_DISASTER_MORT_5Y_PC", proj_flag=False)

    # 18. BIS Financial Center Intensity (% of GDP; BIS bulk USD series are in millions -> * 1e6 vs single-USD gdp_usd)
    if not gdp_usd.empty:
        for bis_code, out_code, lo_med, hi_med in [
            ("BIS.LBS.CROSSBORDER_CLAIMS", "DERIVED.BIS_CLAIMS_PCT_GDP", 1.0, 500.0),
            ("BIS.DEBT_SEC.OUTSTANDING", "DERIVED.BIS_DEBT_SEC_PCT_GDP", 0.5, 500.0),
            ("BIS.FX_TURNOVER_VALUE", "DERIVED.BIS_FX_TURNOVER_PCT_GDP", 0.5, 200.0),
        ]:
            b_mat = wide(bis_code)
            if not b_mat.empty:
                b_pct_gdp = (b_mat * 1e6) / gdp_usd * 100.0
                b_ov = b_pct_gdp.stack().dropna()
                if not b_ov.empty:
                    med_b = float(b_ov.median())
                    print(f"  Unit parity check {out_code} (BIS * 1e6 / gdp_usd * 100): median={med_b:.2f}%")
                    assert lo_med < med_b < hi_med, f"Unexpected BIS/GDP scale for {out_code}: median={med_b}"
                _emit(b_pct_gdp, out_code, proj_flag=False)

    out = tidy(pd.DataFrame(rows), universe=univ, year_floor=YEAR_FLOOR, target_end_year=int(proj_from) - 1)
    print(f"Derived series built: {len(out):,} rows, {out['indicator_code'].nunique()} series.")
    return out


all_raw_frames = [
    df_wb_wdi, df_wb_other, df_wb_edstats, df_imf_weo, df_imf_cofer,
    df_eia, df_vdem, df_ndgain, df_owid, df_ilostat, df_bis, df_bis_fin, df_wid, df_who, df_oecd_lab,
    df_whr, df_unhcr, df_pip, df_oecd, df_arwu, df_pwt,
    df_hdr, df_unctad, df_wb_debt, df_imf_fin,
    df_oecd_work, df_owid_pisa, df_uis, df_emdat, df_wb_bready, df_wipo_gii, df_mil_personnel, df_wjp,
]

EURO_ACCESSION = get_euro_area_accession(universe=UNIVERSE)
print(f"EURO_ACCESSION ({len(EURO_ACCESSION)} sovereigns): BGR={EURO_ACCESSION.get('BGR')}, active in {TARGET_END_YEAR}={sum(TARGET_END_YEAR >= y for y in EURO_ACCESSION.values())}")

_allowed_with_blocs = set(UNIVERSE) | BLOC_CODES
_DERIVED_PWT_CODES = {"PWT.RGDPO_PER_WORKER", "PWT.RKNA_GROWTH"}
frames_with_blocs = [
    f[
        f["country_code"].isin(_allowed_with_blocs)
        & (f["year"] >= int(YEAR_FLOOR))
        & (~f["indicator_code"].isin(_DERIVED_PWT_CODES))
    ].copy()
    for f in all_raw_frames if f is not None and not f.empty
]
df_raw_with_blocs = pd.concat(frames_with_blocs, ignore_index=True) if frames_with_blocs else pd.DataFrame(columns=STD_COLS)
df_raw_with_blocs = expand_ecb_xm_rates(df_raw_with_blocs, EURO_ACCESSION, universe=UNIVERSE)
df_raw_with_blocs, UCDP_SYNTHETIC_ZERO_KEYS, UCDP_MAX_YEAR = zerofill_ucdp_conflicts(
    df_raw_with_blocs, universe=UNIVERSE, year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR
)
print(f"UCDP zero-fill: {len(UCDP_SYNTHETIC_ZERO_KEYS):,} synthetic zero cells across {YEAR_FLOOR}..{UCDP_MAX_YEAR}.")

# Filter BLOC_CODES out immediately after expansion so only UNIVERSE entities enter screening, KNN, and scoring
df_derived = build_derived(df_raw_with_blocs, proj_from=PROJ_FROM, universe=UNIVERSE, euro_accession=EURO_ACCESSION)
df_raw_master = df_raw_with_blocs[df_raw_with_blocs["country_code"].isin(UNIVERSE)].reset_index(drop=True)

raw_dups = df_raw_master.duplicated(["country_code", "indicator_code", "year"])
assert not raw_dups.any(), f"Duplicate primary keys in df_raw_master: {df_raw_master.loc[raw_dups].groupby('indicator_code').size().to_dict()}"
assert not df_raw_master["country_code"].isin(BLOC_CODES).any(), "BLOC_CODES leaked into df_raw_master"

derived_frames = [f for f in [df_raw_master, df_derived] if f is not None and not f.empty]
df_full = pd.concat(derived_frames, ignore_index=True) if derived_frames else pd.DataFrame(columns=STD_COLS)
df_full = df_full[df_full["country_code"].isin(UNIVERSE)].reset_index(drop=True)
full_dups = df_full.duplicated(["country_code", "indicator_code", "year"])
assert not full_dups.any(), f"Duplicate primary keys in df_full: {df_full.loc[full_dups].groupby('indicator_code').size().to_dict()}"
assert not df_full["country_code"].isin(BLOC_CODES).any(), "BLOC_CODES leaked into df_full"

print(f"Master table initial assembly: {len(df_full):,} observations across {df_full['country_code'].nunique()} countries and {df_full['indicator_code'].nunique()} series.")
```

EURO_ACCESSION (21 sovereigns): BGR=2026, active in 2026=21
UCDP zero-fill: 1,378 synthetic zero cells across 2000..2025.
Building derived series (before filtering is_projection == True)...
  Unit parity check IMF.LP / SP.POP.TOTL: median=1.0000
  Parity check PISA.MAT vs LO.PISA.MAT: median_abs_diff=0.0000 (n=354)
  Parity check PISA.REA vs LO.PISA.REA: median_abs_diff=0.0000 (n=391)
  Parity check PISA.SCI vs LO.PISA.SCI: median_abs_diff=0.0000 (n=314)
  Unit parity check MIL.ARMED_FORCES_ACTIVE vs MS.MIL.TOTL.P1: median_ratio=0.8542, rho=0.9663 (n=162)
  Unit parity check IMF.NGDPD / NY.GDP.MKTP.CD: median=1.0000
  Unit parity check IMF.PCPIPCH vs FP.CPI.TOTL.ZG: median_abs_diff=0.0131 pp (n=4555)
  Unit parity check DERIVED.BIS_CLAIMS_PCT_GDP (BIS * 1e6 / gdp_usd * 100): median=62.41%
  Unit parity check DERIVED.BIS_DEBT_SEC_PCT_GDP (BIS * 1e6 / gdp_usd * 100): median=13.48%
  Unit parity check DERIVED.BIS_FX_TURNOVER_PCT_GDP (BIS * 1e6 / gdp_usd * 100): median=3.12%
Derived series built: 163,336 rows, 46 series.
Master table initial assembly: 882,164 observations across 250 countries and 291 series.

```python
# 5a. [prep] S-2 Dynamic Outlier / Recency Screen (df_screen)
LANDLOCKED = {
    "AFG", "AND", "ARM", "AUT", "AZE", "BLR", "BTN", "BOL", "BWA", "BFA", "BDI", "CAF", "TCD", "CZE",
    "ETH", "HUN", "KAZ", "KGZ", "LAO", "LSO", "LIE", "LUX", "MWI", "MLI", "MDA", "MNG", "NPL", "NER",
    "MKD", "PRY", "RWA", "SMR", "SRB", "SVK", "SSD", "SWZ", "CHE", "TJK", "TKM", "UGA", "UZB", "VAT",
    "ZMB", "ZWE",
}
# All countries are scored uniformly on reserve_currency; only LANDLOCKED on UNCTAD.LSCI stays masked.
INELIGIBLE = {
    "UNCTAD.LSCI": LANDLOCKED,
}

CARRIED_SERIES = {
    "DERIVED.WORKING_AGE_GROWTH_FWD10", "DERIVED.WORKING_AGE_GROWTH_YOY",
    "IMF.NGDPDPC", "NY.GDP.PCAP.CD",
}
DERIVED_INPUTS = {
    "SP.POP.1564.TO", "PROJ.SP.POP.1564.TO", "SP.POP.DPND", "PROJ.SP.POP.DPND", "NY.GDP.MKTP.KD.ZG", "FP.CPI.TOTL.ZG",
    "NE.GDI.FTOT.ZS", "UNHCR.DISPLACED_TOTAL", "SP.POP.TOTL", "IMF.LP", "PWT.AVH",
    "LO.PISA.MAT", "LO.PISA.REA", "LO.PISA.SCI", "PISA.MAT", "PISA.REA", "PISA.SCI",
    "GB.XPD.RSDV.GD.ZS", "NY.GDP.MKTP.CD", "IMF.NGDPD", "IMF.NGDPDPC", "NY.GDP.PCAP.CD",
    "SP.POP.SCIE.RD.P6", "MS.MIL.XPND.CD", "MS.MIL.TOTL.P1", "MIL.ARMED_FORCES_ACTIVE", "DERIVED.MIL_PERSONNEL_ACTIVE",
    "IP.PAT.RESD", "IP.TMK.RSCT", "IC.BUS.NREG",
    "BM.GSR.ROYL.CD", "BX.GSR.ROYL.CD", "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "ARWU.TOP100_COUNT",
    "TX.VAL.MRCH.CD.WT", "TM.VAL.MRCH.CD.WT",
    "TX.VAL.FUEL.ZS.UN", "TM.VAL.FUEL.ZS.UN", "TX.VAL.AGRI.ZS.UN", "TM.VAL.AGRI.ZS.UN",
    "TX.VAL.FOOD.ZS.UN", "TM.VAL.FOOD.ZS.UN", "TX.VAL.MMTL.ZS.UN", "TM.VAL.MMTL.ZS.UN",
    "BIS.TC.N.PCT_GDP", "FS.AST.PRVT.GD.ZS", "IMF.GGXWDG_NGDP",
    "BIS.LBS.CROSSBORDER_CLAIMS", "BIS.DEBT_SEC.OUTSTANDING", "BIS.FX_TURNOVER_VALUE",
    "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE",
    "UCDP.INTERNAL_CONFLICT_DEATHS", "ILO.STRIKES_DAYS_NOT_WORKED", "ILO.STRIKES_COUNT",
    "BIS.CBPOL.POLICY_RATE_END", "IMF.PCPIPCH",
    "EIA.ENERGY.PRODUCTION_QBTU", "EIA.ENERGY.CONSUMPTION_QBTU",
    "WB.QEDS.EXT_DEBT_USD", "IMF.MFS_IR_POLICY_RATE", "IMF.MFS_IR_MONEY_MARKET_RATE", "IMF.MFS_IR_LENDING_RATE",
    "OWID.EMDAT_DISASTER_DEATHS",
}
BREADY_CANDIDATES = set(BREADY_DEFAULT_CODES) | (
    set(df_wb_bready["indicator_code"].unique()) if "df_wb_bready" in globals() and not df_wb_bready.empty else set()
)
CORE_AND_PROBE_CANDIDATES = {
    # Core gauge series
    "SP.DYN.LE00.IN", "SN.ITK.DEFC.ZS", "SN.ITK.MSFI.ZS", "SH.UHC.SRVS.CV.XD", "SH.DYN.MORT",
    "VC.IHR.PSRC.P5", "UNHCR.DISPLACED_PCT_POP", "EN.ATM.PM25.MC.M3", "SH.H2O.SMDW.ZS", "SH.H2O.BASW.ZS",
    "SH.STA.BASS.ZS", "SH.STA.SMSS.ZS",
    "WHR.LIFE_LADDER", "WHR.CANTRIL_LADDER", "WHR.POSITIVE_AFFECT", "WHR.SOCIAL_SUPPORT", "WHO.SUICIDE_RATE", "SH.STA.SUIC.P5",
    "OWID.HAPPY",
    "DERIVED.PISA_MEAN", "HD.HCI.HLOS", "UIS.CR3", "BAR.SCHL.25UP", "HDR.MYS", "HDR.EYS", "HD.HCI.EYRS", "SE.TER.CUAT.BA.ZS",
    "PWT.RGDPO_PER_WORKER", "SL.GDP.PCAP.EM.KD",
    "ILO.HOURS_WEEKLY_MALE", "ILO.HOURS_WEEKLY_TOTAL", "DERIVED.PWT_HOURS_WEEKLY", "OECD.HOURS_WEEKLY",
    "DERIVED.DEPENDENCY_RATIO_CHG_FWD10",
    "NE.GDI.FTOT.ZS", "IMF.NID_NGDP", "NE.GDI.TOTL.ZS", "OECD.HH_SAVINGS_RATE", "IMF.NGSD_NGDP", "NY.GNS.ICTR.ZS", "NY.GDS.TOTL.ZS",
    "DERIVED.CAPITAL_PRODUCTIVITY", "PWT.RKNA_GROWTH", "DERIVED.GDP_GROWTH_VOL10", "DERIVED.INFLATION_VOL10",
    "TI.CPI", "CC.EST", "VDEM.v2exthftps", "VDEM.v2x_pubcorr", "VDEM.v2excrptps", "VDEM.v2x_execorr", "VDEM.v2clrspct", "GE.EST",
    "RQ.EST", "VDEM.v2cltrnslw", "VDEM.v2x_jucon", "RL.EST", "PV.EST",
    "WJP.2_1", "WJP.2_4", "WJP.6_3", "WJP.7_5", "WJP.7_6",
    "WIPO.IN.1.3.1", "WIPO.IN.1.3.2",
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
    "DERIVED.UNIFIED_REAL_POLICY_RATE", "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND", "NY.GDP.MKTP.KD.ZG",
    "IMF.MFS_IR_POLICY_RATE", "DERIVED.MFS_REAL_RATE", "FR.INR.RINR", "FR.INR.LEND",
    "IMF.PPPGDP", "NY.GDP.MKTP.PP.KD", "IMF.PPPPC", "NY.GDP.PCAP.PP.KD",
    "CM.MKT.LCAP.CD", "CM.MKT.TRAD.CD", "BIS.DEBT_SEC.OUTSTANDING", "BIS.LBS.CROSSBORDER_CLAIMS", "BIS.FX_TURNOVER_VALUE",
    "CM.MKT.LCAP.GD.ZS", "CM.MKT.TRNR",
    "DERIVED.BIS_CLAIMS_PCT_GDP", "DERIVED.BIS_DEBT_SEC_PCT_GDP", "DERIVED.BIS_FX_TURNOVER_PCT_GDP",
    "DERIVED.RES_COFER_SHARE", "DERIVED.RES_FX_SHARE", "DERIVED.RES_DEBT_SHARE",
    "MS.MIL.XPND.CD", "MS.MIL.TOTL.P1", "DERIVED.MIL_PERSONNEL_ACTIVE", "FAS.NUCLEAR_STOCKPILE",
    "DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "DERIVED.PER_CAPITA.MS.MIL.TOTL.P1", "DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE",
    "IP.PAT.RESD", "DERIVED.ABS.RD_SPEND_USD", "DERIVED.ABS.RESEARCHERS", "BX.GSR.ROYL.CD",
    "BX.GSR.GNFS.CD", "NE.EXP.GNFS.CD", "TX.VAL.MRCH.CD.WT", "DERIVED.PER_CAPITA.BX.GSR.GNFS.CD", "DERIVED.PER_CAPITA.NE.EXP.GNFS.CD",
    "SE.SEC.ENRL", "SE.PRM.ENRL", "ARWU.TOP500_COUNT", "SE.TER.ENRR", "SE.SEC.CUAT.UP.ZS", "SE.XPD.TOTL.GD.ZS", "DERIVED.PER_CAPITA.ARWU.TOP100_COUNT",
    "NE.GDI.FTOT.CD", "NE.GDI.TOTL.CD", "OWID.ELECTRICITY_GEN_TWH", "EIA.ELECTRICITY.GENERATION.BKWH",
    "IS.AIR.PSGR", "IS.AIR.GOOD.MT.K1", "IS.RRS.TOTL.KM", "IS.RRS.GOOD.MT.K6",
    "NY.GNS.ICTR.ZS", "LP.LPI.OVRL.XQ", "IS.SHP.GCNW.XQ", "UNCTAD.LSCI", "IT.NET.USER.ZS",
    "SL.UEM.TOTL.ZS", "SL.UEM.1524.ZS", "IMF.LUR", "OECD.UNEMP_LONGTERM_SHARE",
    "AG.LND.TOTL.K2", "EIA.ENERGY.PRODUCTION_QBTU", "AG.PRD.CREL.MT", "ER.H2O.INTR.K3",
    "NY.GDP.TOTL.RT.ZS", "EIA.ENERGY.SELF_SUFF", "EG.IMP.CONS.ZS",
    "DERIVED.NET_EXPORTS_FUEL_PCT_GDP", "DERIVED.NET_EXPORTS_AGRI_PCT_GDP", "DERIVED.NET_EXPORTS_FOOD_PCT_GDP", "DERIVED.NET_EXPORTS_MMTL_PCT_GDP",
    "VDEM.v2x_rule", "VDEM.v2x_corr",
    "NDGAIN.VULNERABILITY", "NDGAIN.READINESS", "DERIVED.EMDAT_DISASTER_MORT_5Y_PC",
    "VDEM.v2cagenmob", "VDEM.v2cademmob", "VDEM.v2x_clphy", "DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS",
    "DERIVED.PER_CAPITA.ILO_STRIKES_DAYS", "DERIVED.PER_CAPITA.ILO_STRIKES_COUNT",
    "SI.POV.GINI", "PIP.GINI", "WID.TOP1_INCOME", "WID.TOP10_INCOME", "SI.DST.10TH.10", "PIP.DECILE10",
    "WID.TOP1_WEALTH", "WID.TOP10_WEALTH", "VDEM.v2xeg_eqdr", "VDEM.v2cacamps", "VDEM.v2smpolsoc",
} | BREADY_CANDIDATES
CANDIDATE_CODES = CORE_AND_PROBE_CANDIDATES | DERIVED_INPUTS | CARRIED_SERIES

df_cand = df_full[df_full["indicator_code"].isin(CANDIDATE_CODES)].reset_index(drop=True)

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

S-2 Screen fences (STALE_BEFORE=2022): weighted_cov_% fence=66.11 | weighted_recent_% fence=29.59
S-2 Passing: 219 / 274 series | Flagged: 55 ({'LOW_COVERAGE': 41, 'DISCONTINUED': 14})

```python
# 5b. [prep] Gauge Tree Definition & REMEDIATION_FLAGS Switchboard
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
    sz_sum = sum(c.get("weight", 0.0) for c in sz)
    for c in sz:
        c["weight"] = (c["weight"] / sz_sum * size_share) if sz_sum > 0 else (size_share / len(sz))
    it_sum = sum(c.get("weight", 0.0) for c in it)
    for c in it:
        c["weight"] = (c["weight"] / it_sum * (1.0 - size_share)) if it_sum > 0 else ((1.0 - size_share) / len(it))
    if it:
        it_tot = sum(c["weight"] for c in it)
        for c in it:
            c["quality_weight"] = (c["weight"] / it_tot) if it_tot > 0 else (1.0 / len(it))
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

REMEDIATION_FLAGS = {
    "culture_institutional": True,
    "culture_resid_spline": True,
    "culture_ols_log1p": False,
    "savoring_bundle": "2part",
    "investing_cost_tilt": True,
    "monetary_redesign": True,
    "unified_rate_code": "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND",
    "debt_pruning": True,
    "indebtedness_split": (0.75, 0.25),
    "monetary_internal_split": (0.50, 0.50),
    "debt_stock_flow_split": (0.80, 0.20),
    "rae_redesign": True,
    "wvg_pruning": True,
    "happiness_owid": True,
    "include_oecd_retire": True,
    "include_oecd_retire_in_self_suff": False,
    "include_oecd_min_wage": True,
    "fin_center_mode": "weighted_s60",
    "innovation_include_tlds": False,
}

def build_gauge_trees(flags, s2_pass_fn=_s2_pass):
    for key in ("indebtedness_split", "monetary_internal_split", "debt_stock_flow_split"):
        assert key in flags and len(flags[key]) == 2 and abs(sum(flags[key]) - 1.0) < 1e-9, (
            f"Tuple weight sum != 1.0 for flags[{key!r}] = {flags.get(key)}"
        )

    # --- Culture: Innovation & Self-Sufficiency ---
    innov_inputs = [
        comp("inputs_rd_spend", 0.125, [alt("GB.XPD.RSDV.GD.ZS", "substitute_source", +1)], "appendix", 179, [24]),
        comp("inputs_researchers", 0.125, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix", 179, ["W17"]),
    ]
    innov_outputs = [
        comp("outputs_patents", 0.125, [alt("DERIVED.PER_CAPITA.IP.PAT.RESD", "exact", +1)], "appendix", 179, [36, 40]),
        comp("outputs_royalties", 0.125, [alt("DERIVED.ROYL_PAY_PCT_GDP", "exact", +1), alt("DERIVED.ROYL_REC_PCT_GDP", "proxy_concept", +1)], "appendix", 179, [52]),
        comp("outputs_new_businesses", 0.0625, [alt("DERIVED.PER_CAPITA.IC_BUS_NREG", "substitute_source", +1)], "appendix", 179, [63]),
        comp("outputs_pct_creating_businesses", 0.0625, [alt("IC.BUS.NDNS.ZS", "proxy_concept", +1)], "appendix", 179, [63]),
        comp("outputs_trademarks", 0.0625, [alt("DERIVED.PER_CAPITA.IP_TMK_RSCT", "exact", +1)], "appendix", 179, ["W18"]),
    ]
    if flags.get("innovation_include_tlds", True) and s2_pass_fn("WIPO.NEW_MAJOR_WEBSITES"):
        innov_outputs.append(comp("outputs_major_websites", 0.0625, [alt("WIPO.NEW_MAJOR_WEBSITES", "exact", +1)], "appendix", 179, [64]))

    self_suff_comps = [
        comp("hard_work_hours", 0.25, HOURS_WORKED_WEEKLY(), "appendix", 181, [28]),
        comp("hard_work_lfpr", 1/12, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 181, [33]),
        comp("gov_support_transfers", 0.125, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 181, ["W19"]),
        comp("gov_support_outlays", 0.125, [alt("GC.XPN.TOTL.GD.ZS", "exact", -1), alt("IMF.GGX_NGDP", "substitute_source", -1)], "appendix", 181, ["W20"]),
        comp("rigidity_hiring_firing", 1/12, [alt("OECD.EPL", "exact", -1)], "appendix", 181, ["EPL"]),
    ]
    if flags.get("include_oecd_retire", False) and s2_pass_fn("OECD.EFFECTIVE_RETIREMENT_AGE"):
        self_suff_comps.append(comp("hard_work_retire_age", 1/12, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 181, ["RETIRE"]))
    if flags.get("include_oecd_retire_in_self_suff", False) and s2_pass_fn("OECD.EFFECTIVE_RETIREMENT_AGE"):
        self_suff_comps.append(comp("hard_work_retire_age", 1/12, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 181, ["RETIRE"]))
    if s2_pass_fn("ILO.COLLECTIVE_BARGAINING_COVERAGE"):
        self_suff_comps.append(comp("rigidity_collective_bargaining", 1/12, [alt("ILO.COLLECTIVE_BARGAINING_COVERAGE", "exact", -1)], "appendix", 181, ["ILO_CB"]))
    if flags.get("include_oecd_min_wage", False) and s2_pass_fn("OECD.MIN_WAGE_RATIO"):
        self_suff_comps.append(comp("rigidity_min_wage", 1/12, [alt("OECD.MIN_WAGE_RATIO", "exact", -1)], "appendix", 181, ["ILO_MINW"]))
    if s2_pass_fn("OECD.MIN_WAGE_RATIO"):
        self_suff_comps.append(comp("rigidity_min_wage", 1/12, [alt("OECD.MIN_WAGE_RATIO", "exact", -1)], "appendix", 181, ["ILO_MINW"]))

    # --- Cluster 1: Institutional Culture (Corruption, Bureaucracy, Rule of Law) ---
    if flags.get("culture_institutional", False):
        corruption_comps = [
            comp("transparency_index", 0.50, [alt("TI.CPI", "exact", +1), alt("CC.EST", "proxy_concept", +1)], "appendix", 171, ["W10"]),
            comp("exec_corruption", 0.25, [alt("WJP.2_1", "substitute_source", +1)], "appendix_concept", 171, [46, "W11"]),
            comp("legis_corruption", 0.25, [alt("WJP.2_4", "substitute_source", +1)], "appendix_concept", 171, [46, "W12"]),
        ]
        bureaucracy_comps = [
            comp("policy_stability_reg", 0.50, [alt("WIPO.IN.1.3.1", "exact", +1), alt("RQ.EST", "proxy_concept", +1)], "appendix_concept", 173, ["W14"]),
            comp("admin_efficiency", 0.50, [alt("WJP.6_3", "substitute_source", +1), alt("GE.EST", "proxy_concept", +1)], "appendix_concept", 173, [12, 55, "W14"]),
        ]
        rol_comps = [
            comp("legal_predictability", 1/3, [alt("WIPO.IN.1.3.1", "exact", +1), alt("RL.EST", "proxy_concept", +1)], "appendix_concept", 175, [19, 44, "W16"]),
            comp("admin_justice_delay", 1/3, [alt("WJP.6_3", "substitute_source", +1)], "appendix", 175, [61, "W15"]),
            comp("civil_justice_delay", 1/3, [alt("WJP.7_5", "substitute_source", +1)], "appendix", 175, [61, "W15"]),
        ]
    else:
        corruption_comps = [
            comp("transparency_index", 0.5, [alt("TI.CPI", "exact", +1), alt("CC.EST", "proxy_concept", +1)], "appendix", 171, ["W10"]),
            comp("surveys_diversion_funds", 1/6, [alt("VDEM.v2exthftps", "exact", +1), alt("VDEM.v2x_pubcorr", "proxy_concept", -1)], "appendix_concept", 171, [46, "W11"]),
            comp("surveys_irregular_payments", 1/6, [alt("VDEM.v2excrptps", "exact", +1), alt("VDEM.v2x_execorr", "proxy_concept", -1)], "appendix_concept", 171, [46, "W12"]),
            comp("surveys_favoritism", 1/6, [alt("VDEM.v2clrspct", "exact", +1), alt("GE.EST", "proxy_concept", +1)], "appendix_concept", 171, [51, "W13"]),
        ]
        bureaucracy_comps = norm([
            comp("regulation_burden", 1.0, [alt("IC.BRE.P1.RF", "exact", +1), alt("IC.BRE.BE.OS", "exact", +1), alt("RQ.EST", "proxy_concept", +1)], "appendix_concept", 173, ["W14"]),
            comp("govt_effectiveness", 1.0, [alt("IC.BRE.P3.OE", "exact", +1), alt("IC.BRE.P2.PS", "exact", +1), alt("GE.EST", "proxy_concept", +1)], "appendix_concept", 173, [12, 55, "W14"]),
        ])
        rol_comps = norm([
            comp("legal_frameworks_efficiency", 1.0, [alt("VDEM.v2cltrnslw", "exact", +1), alt("VDEM.v2x_jucon", "proxy_concept", +1)], "appendix", 175, [61, "W15"]),
            comp("rule_of_law_wgi", 1.0, [alt("IC.BRE.DR.OS", "exact", +1), alt("IC.BRE.P1.RF", "exact", +1), alt("RL.EST", "proxy_concept", +1)], "appendix_concept", 175, [19, 44, "W16"]),
        ])

    # --- Cluster 2: Savoring Life vs. Achieving ---
    sav_mode = flags.get("savoring_bundle", False)
    if sav_mode == "3part":
        savoring_comps = [
            comp("avg_hours_savoring", 1/3, HOURS_WORKED_WEEKLY(), "appendix", 177, [28]),
            comp("male_lfpr_savoring", 1/3, [alt("SL.TLF.CACT.MA.ZS", "substitute_source", +1)], "appendix", 177, [33]),
            comp("entrepreneurship_culture", 1/3, [alt("WIPO.IN.1.3.2", "proxy_concept", +1)], "appendix", 177, ["GEM"]),
        ]
    elif sav_mode == "2part":
        savoring_comps = [
            comp("avg_hours_savoring", 0.50, HOURS_WORKED_WEEKLY(), "appendix", 177, [28]),
            comp("male_lfpr_savoring", 0.50, [alt("SL.TLF.CACT.MA.ZS", "substitute_source", +1)], "appendix", 177, [33]),
        ]
    else:
        savoring_comps = [
            comp("avg_hours_savoring", 1.0, HOURS_WORKED_WEEKLY(), "appendix", 177, [28]),
        ]

    # --- Cluster 3: Indebtedness Gauge (Debt Levels/Flow + Monetary Policy) ---
    if flags.get("debt_pruning", False):
        w_stock, w_flow = flags["debt_stock_flow_split"]
        debt_comps = [
            comp("gov_debt_gdp", w_stock / 4.0, [alt("BIS.TC.G.PCT_GDP", "exact", -1), alt("IMF.GGXWDG_NGDP", "substitute_source", -1), alt("GC.DOD.TOTL.GD.ZS", "substitute_source", -1)], "appendix_concept", 133),
            comp("private_debt_gdp", w_stock / 4.0, [alt("BIS.TC.P.PCT_GDP", "exact", -1), alt("BIS.TC.N.PCT_GDP", "proxy_concept", -1), alt("FS.AST.PRVT.GD.ZS", "proxy_concept", -1)], "appendix_concept", 133),
            comp("ext_debt_gdp", w_stock / 4.0, [alt("DERIVED.QEDS_EXT_DEBT_PCT_GDP", "exact", -1)], "appendix_concept", 133),
            comp("debt_rel_assets", w_stock / 4.0, [alt("IMF.GGXWDN_NGDP", "proxy_concept", -1)], "appendix_concept", 133),
            comp("budget_balance", w_flow / 2.0, [alt("IMF.GGXCNL_NGDP", "exact", +1), alt("GC.NLD.TOTL.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
            comp("current_account", w_flow / 2.0, [alt("IMF.BCA_NGDPD", "exact", +1), alt("BN.CAB.XOKA.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
        ]
    else:
        debt_comps = norm([
            comp("gov_debt_gdp", 0.10, [alt("BIS.TC.G.PCT_GDP", "exact", -1), alt("IMF.GGXWDG_NGDP", "substitute_source", -1), alt("GC.DOD.TOTL.GD.ZS", "substitute_source", -1)], "appendix_concept", 133),
            comp("private_debt_gdp", 0.10, [alt("BIS.TC.P.PCT_GDP", "exact", -1), alt("BIS.TC.N.PCT_GDP", "proxy_concept", -1), alt("FS.AST.PRVT.GD.ZS", "proxy_concept", -1)], "appendix_concept", 133),
            comp("ext_debt_gdp", 0.10, [alt("DERIVED.QEDS_EXT_DEBT_PCT_GDP", "exact", -1)], "appendix_concept", 133),
            comp("debt_growth_minus_income", 0.10, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
            comp("budget_balance", 0.10, [alt("IMF.GGXCNL_NGDP", "exact", +1), alt("GC.NLD.TOTL.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
            comp("current_account", 0.10, [alt("IMF.BCA_NGDPD", "exact", +1), alt("BN.CAB.XOKA.GD.ZS", "substitute_source", +1)], "appendix_concept", 133),
            comp("debt_service", 0.10, [alt("GC.XPN.INTP.RV.ZS", "exact", -1), alt("GC.XPN.INTP.ZS", "proxy_concept", -1)], "appendix_concept", 133),
            comp("debt_rel_assets", 0.10, [alt("IMF.GGXWDN_NGDP", "proxy_concept", -1)], "appendix_concept", 133),
        ])

    if flags.get("monetary_redesign", False):
        w_rate, w_gdp = flags["monetary_internal_split"]
        rate_code = flags.get("unified_rate_code", "DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND")
        if w_gdp == 0.0:
            monetary_comps = [
                comp("unified_real_policy_rate", 1.00, [alt(rate_code, "exact", +1)], "appendix_concept", 141),
            ]
        else:
            monetary_comps = norm([
                comp("unified_real_policy_rate", w_rate, [alt(rate_code, "exact", +1)], "appendix_concept", 141),
                comp("gdp_growth_headroom", w_gdp, [alt("NY.GDP.MKTP.KD.ZG", "proxy_concept", +1)], "appendix_concept", 141),
            ])
        w_debt, w_mon = flags["indebtedness_split"]
    else:
        monetary_comps = [
            comp("real_policy_rate", 1.00, [alt("DERIVED.REAL_POLICY_RATE", "exact", +1)], "appendix_concept", 141),
        ]
        w_debt, w_mon = (0.75, 0.25)

    # --- Cluster 4: Happiness Index ---
    if flags.get("happiness_owid", False) and s2_pass_fn("OWID.HAPPY"):
        happiness_comps = [
            comp("life_satisfaction", 0.45, [alt("WHR.LIFE_LADDER", "exact", +1), alt("WHR.CANTRIL_LADDER", "substitute_source", +1)], "appendix", 136, ["WHR_AFF", "W03"]),
            comp("share_reported_happy", 0.45, [alt("OWID.HAPPY", "substitute_source", +1)], "appendix", 136, ["WHR_AFF"]),
        ]
        if s2_pass_fn("WHO.SUICIDE_RATE") or s2_pass_fn("SH.STA.SUIC.P5"):
            happiness_comps.append(
                comp("suicide_rate", 0.10, [alt("WHO.SUICIDE_RATE", "exact", -1), alt("SH.STA.SUIC.P5", "substitute_source", -1)], "appendix", 136, [56])
            )
        happiness_comps = norm(happiness_comps)
    else:
        happiness_comps = [
            comp("life_satisfaction", 1.0, [alt("WHR.LIFE_LADDER", "exact", +1), alt("WHR.CANTRIL_LADDER", "substitute_source", +1)], "appendix", 136, ["WHR_AFF", "W03"]),
        ]
        if s2_pass_fn("WHR.POSITIVE_AFFECT"):
            happiness_comps.append(comp("share_reported_daily_enjoyment", 1.0, [alt("WHR.POSITIVE_AFFECT", "exact", +1)], "appendix_concept", 136, ["WHR_AFF"]))
        if s2_pass_fn("WHR.SOCIAL_SUPPORT"):
            happiness_comps.append(comp("good_social_support_network", 1.0, [alt("WHR.SOCIAL_SUPPORT", "exact", +1)], "appendix", 136, ["WHR_AFF"]))
        if s2_pass_fn("WHO.SUICIDE_RATE") or s2_pass_fn("SH.STA.SUIC.P5"):
            whr_w_sum = sum(c["weight"] for c in happiness_comps)
            happiness_comps.append(comp(
                "suicide_rate", whr_w_sum * (0.10 / 0.90),
                [alt("WHO.SUICIDE_RATE", "exact", -1), alt("SH.STA.SUIC.P5", "substitute_source", -1)],
                "appendix", 136, [56],
            ))
        happiness_comps = norm(happiness_comps)

    # --- Financial Center (Workstream D) ---
    fin_mode = flags.get("fin_center_mode", "weighted")
    fin_size_comps = [
        comp("market_cap", 0, [alt("CM.MKT.LCAP.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
        comp("traded_value", 0, [alt("CM.MKT.TRAD.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
        comp("intl_debt_sec", 0, [alt("BIS.DEBT_SEC.OUTSTANDING", "exact", +1)], "appendix_concept", 132, ["BIS_FX"], kind="size"),
        comp("banking_claims", 0, [alt("BIS.LBS.CROSSBORDER_CLAIMS", "exact", +1)], "appendix", 132, [5], kind="size"),
        comp("fx_turnover", 0, [alt("BIS.FX_TURNOVER_VALUE", "exact", +1)], "appendix", 132, [38], kind="size"),
    ]
    if fin_mode == "balanced":
        fin_size_share = 0.50
        fin_int_comps = [
            comp("market_cap_gdp", 0, [alt("CM.MKT.LCAP.GD.ZS", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("turnover_ratio", 0, [alt("CM.MKT.TRNR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("intl_debt_sec_gdp", 0, [alt("DERIVED.BIS_DEBT_SEC_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["BIS_FX"], kind="intensity"),
            comp("banking_claims_gdp", 0, [alt("DERIVED.BIS_CLAIMS_PCT_GDP", "exact", +1)], "appendix", 135, [5], kind="intensity"),
            comp("fx_turnover_gdp", 0, [alt("DERIVED.BIS_FX_TURNOVER_PCT_GDP", "exact", +1)], "appendix", 135, [38], kind="intensity"),
        ]
    elif fin_mode in ("weighted", "weighted_s60"):
        fin_size_share = 0.60 if fin_mode == "weighted_s60" else 0.50
        fin_int_comps = [
            comp("market_cap_gdp", 0.20, [alt("CM.MKT.LCAP.GD.ZS", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("turnover_ratio", 0.15, [alt("CM.MKT.TRNR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("intl_debt_sec_gdp", 0.05, [alt("DERIVED.BIS_DEBT_SEC_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["BIS_FX"], kind="intensity"),
            comp("banking_claims_gdp", 0.05, [alt("DERIVED.BIS_CLAIMS_PCT_GDP", "exact", +1)], "appendix", 135, [5], kind="intensity"),
            comp("fx_turnover_gdp", 0.05, [alt("DERIVED.BIS_FX_TURNOVER_PCT_GDP", "exact", +1)], "appendix", 135, [38], kind="intensity"),
        ]
    elif fin_mode == "wdi_only":
        fin_size_share = 0.50
        fin_int_comps = [
            comp("market_cap_gdp", 0.25, [alt("CM.MKT.LCAP.GD.ZS", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("turnover_ratio", 0.25, [alt("CM.MKT.TRNR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
        ]
    else:
        raise ValueError(f"Unknown fin_center_mode: {fin_mode!r}")

    # --- Empire Determinants, Infra, Geology, Character ---
    if s2_pass_fn("DERIVED.MIL_PERSONNEL_ACTIVE") and s2_pass_fn("DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE"):
        mil_comps = [
            comp("mil_spend_usd", 0.40, [alt("MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("mil_personnel", 0.20, [alt("DERIVED.MIL_PERSONNEL_ACTIVE", "substitute_source", +1)], "appendix_concept", 132, kind="size"),
            comp("nuclear_stockpile", 0.15, [alt("FAS.NUCLEAR_STOCKPILE", "exact", +1)], "appendix", 132, [35], kind="size"),
            comp("mil_spend_pc", 0.125, [alt("DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 135, kind="intensity"),
            comp("mil_personnel_pc", 0.125, [alt("DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE", "substitute_source", +1)], "appendix_concept", 135, kind="intensity"),
        ]
    elif s2_pass_fn("MS.MIL.TOTL.P1") and s2_pass_fn("DERIVED.PER_CAPITA.MS.MIL.TOTL.P1"):
        mil_comps = [
            comp("mil_spend_usd", 0.40, [alt("MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("mil_personnel", 0.20, [alt("MS.MIL.TOTL.P1", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("nuclear_stockpile", 0.15, [alt("FAS.NUCLEAR_STOCKPILE", "exact", +1)], "appendix", 132, [35], kind="size"),
            comp("mil_spend_pc", 0.125, [alt("DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 135, kind="intensity"),
            comp("mil_personnel_pc", 0.125, [alt("DERIVED.PER_CAPITA.MS.MIL.TOTL.P1", "exact", +1)], "appendix_concept", 135, kind="intensity"),
        ]
    else:
        mil_comps = [
            comp("mil_spend_usd", 0.60, [alt("MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("nuclear_stockpile", 0.15, [alt("FAS.NUCLEAR_STOCKPILE", "exact", +1)], "appendix", 132, [35], kind="size"),
            comp("mil_spend_pc", 0.25, [alt("DERIVED.PER_CAPITA.MS.MIL.XPND.CD", "exact", +1)], "appendix_concept", 135, kind="intensity"),
        ]

    innov_tech_comps = [
        comp("patents_count", 0, [alt("IP.PAT.RESD", "exact", +1)], "appendix", 132, [36, 40], kind="size"),
        comp("rd_spend_usd", 0, [alt("DERIVED.ABS.RD_SPEND_USD", "exact", +1)], "appendix", 132, [24], kind="size"),
        comp("researchers_total", 0, [alt("DERIVED.ABS.RESEARCHERS", "exact", +1)], "appendix_concept", 132, kind="size"),
        comp("royalties_received", 0, [alt("BX.GSR.ROYL.CD", "proxy_concept", +1)], "appendix", 132, [52], kind="size"),
        comp("rd_spend_gdp", 0, [alt("GB.XPD.RSDV.GD.ZS", "exact", +1)], "appendix", 132, [24], kind="intensity"),
        comp("researchers_per_capita", 0, [alt("SP.POP.SCIE.RD.P6", "exact", +1)], "appendix_concept", 132, kind="intensity"),
        comp("patents_per_capita", 0, [alt("DERIVED.PER_CAPITA.IP.PAT.RESD", "exact", +1)], "appendix", 135, [36, 40], kind="intensity"),
    ]
    if s2_pass_fn("WIPO.GII_SCORE"):
        innov_tech_comps.append(comp("wipo_gii", 0, [alt("WIPO.GII_SCORE", "exact", +1)], "appendix_concept", 132, ["WIPO_GII"], kind="intensity"))

    infra_comps = [
        comp("gross_capital_formation_usd", 0, [alt("NE.GDI.FTOT.CD", "exact", +1), alt("NE.GDI.TOTL.CD", "proxy_concept", +1)], "appendix_concept", 132, kind="size"),
        comp("electricity_gen", 0, [alt("OWID.ELECTRICITY_GEN_TWH", "exact", +1), alt("EIA.ELECTRICITY.GENERATION.BKWH", "substitute_source", +1)], "appendix_source", 183, [17], kind="size"),
        comp("air_passengers", 0, [alt("IS.AIR.PSGR", "exact", +1)], "appendix_source", 183, [25], kind="size"),
        comp("air_freight", 0, [alt("IS.AIR.GOOD.MT.K1", "exact", +1)], "appendix_source", 183, [25], kind="size"),
        comp("investment_pct_gdp", 0, [alt("NE.GDI.FTOT.ZS", "exact", +1), alt("IMF.NID_NGDP", "proxy_concept", +1)], "appendix_concept", 132, kind="intensity"),
        comp("savings_pct_gdp", 0, [alt("NY.GNS.ICTR.ZS", "exact", +1), alt("IMF.NGSD_NGDP", "substitute_source", +1)], "appendix_concept", 132, kind="intensity"),
        comp("port_connectivity", 0, [alt("IS.SHP.GCNW.XQ", "proxy_concept", +1), alt("UNCTAD.LSCI", "substitute_source", +1)], "appendix_source", 184, [54], kind="intensity"),
        comp("internet_users", 0, [alt("IT.NET.USER.ZS", "exact", +1)], "appendix_source", 184, [32], kind="intensity"),
    ]
    if s2_pass_fn("IS.RRS.TOTL.KM"):
        infra_comps.append(comp("rail_lines", 0, [alt("IS.RRS.TOTL.KM", "exact", +1)], "appendix_source", 184, [47], kind="size"))
    if s2_pass_fn("IS.RRS.GOOD.MT.K6"):
        infra_comps.append(comp("rail_freight", 0, [alt("IS.RRS.GOOD.MT.K6", "exact", +1)], "appendix_source", 184, [47], kind="size"))
    if s2_pass_fn("LP.LPI.OVRL.XQ"):
        infra_comps.append(comp("logistics_perf", 0, [alt("LP.LPI.OVRL.XQ", "exact", +1)], "appendix_concept", 132, kind="intensity"))

    geology_comps = [
        comp("land_area", 0, [alt("AG.LND.TOTL.K2", "exact", +1)], "appendix_concept", 133, kind="size"),
        comp("energy_production", 0, [alt("EIA.ENERGY.PRODUCTION_QBTU", "exact", +1)], "appendix", 133, [18], kind="size"),
        comp("food_production", 0, [alt("AG.PRD.CREL.MT", "exact", +1)], "appendix_concept", 133, kind="size"),
        comp("energy_self_suff", 0, [alt("EIA.ENERGY.SELF_SUFF", "exact", +1), alt("EG.IMP.CONS.ZS", "proxy_concept", -1)], "appendix_concept", 133, [18], kind="intensity"),
        comp("net_exports_fuel", 0, [alt("DERIVED.NET_EXPORTS_FUEL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_agri", 0, [alt("DERIVED.NET_EXPORTS_AGRI_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_food", 0, [alt("DERIVED.NET_EXPORTS_FOOD_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
        comp("net_exports_metals", 0, [alt("DERIVED.NET_EXPORTS_MMTL_PCT_GDP", "exact", +1)], "appendix_concept", 133, kind="intensity"),
    ]
    if s2_pass_fn("ER.H2O.INTR.K3"):
        geology_comps.append(comp("freshwater_resources", 0, [alt("ER.H2O.INTR.K3", "exact", +1)], "appendix", 133, [50], kind="size"))
    if s2_pass_fn("NY.GDP.TOTL.RT.ZS"):
        geology_comps.append(comp("natural_resource_rents", 0, [alt("NY.GDP.TOTL.RT.ZS", "exact", +1)], "appendix_concept", 133, kind="intensity"))

    char_comps = [
        comp("hours_worked", 1/6, HOURS_WORKED_WEEKLY(), "appendix", 133, [28]),
        comp("male_lfpr", 1/6, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 133, [33]),
        comp("gov_transfers", 1/6, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 133, ["W19"]),
    ]
    if flags.get("include_oecd_retire", False) and s2_pass_fn("OECD.EFFECTIVE_RETIREMENT_AGE"):
        char_comps.append(comp("effective_retirement_age", 1/6, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 133, ["RETIRE"]))

    # --- Cluster 5: Resource Allocation Efficiency ---
    if flags.get("rae_redesign", False):
        rae_comps = norm([
            comp("unemployment_rate", 0.20, [alt("SL.UEM.TOTL.ZS", "exact", -1), alt("IMF.LUR", "substitute_source", -1)], "appendix_concept", 133),
            comp("youth_unemployment", 0.20, [alt("SL.UEM.1524.ZS", "substitute_source", -1)], "appendix_concept", 133),
            comp("capital_productivity", 0.20, [alt("DERIVED.CAPITAL_PRODUCTIVITY", "proxy_concept", +1)], "appendix_concept", 133, ["W08"]),
            comp("private_credit_depth", 0.20, [alt("FS.AST.PRVT.GD.ZS", "proxy_concept", +1)], "appendix_concept", 133),
            comp("business_policy_stability", 0.20, [alt("WIPO.IN.1.3.1", "proxy_concept", +1)], "appendix_concept", 133),
        ])
    else:
        rae_comps = norm([
            comp("unemployment_rate", 0.30, [alt("SL.UEM.TOTL.ZS", "exact", -1), alt("IMF.LUR", "substitute_source", -1)], "appendix_concept", 133),
            comp("youth_unemployment", 0.30, [alt("SL.UEM.1524.ZS", "substitute_source", -1)], "appendix_concept", 133),
            comp("debt_growth_minus_income", 0.25, [alt("DERIVED.DEBT_GROWTH_MINUS_INCOME_GROWTH", "exact", -1)], "appendix_concept", 133),
            comp("labor_rigidity_epl", 0.15, [alt("OECD.EPL", "exact", -1)], "appendix_concept", 133, ["EPL"]),
        ])

    # --- Cluster 6: Wealth & Values Gap ---
    if flags.get("wvg_pruning", False):
        wvg_comps = norm([
            comp("gini", 0.20, [alt("SI.POV.GINI", "exact", -1), alt("PIP.GINI", "substitute_source", -1)], "appendix", 133, [20]),
            comp("top1_income", 0.20, [alt("WID.TOP1_INCOME", "exact", -1)], "appendix", 133, [58]),
            comp("top10_income", 0.20, [alt("WID.TOP10_INCOME", "exact", -1), alt("SI.DST.10TH.10", "proxy_concept", -1), alt("PIP.DECILE10", "proxy_concept", -1)], "appendix", 133, [30, 58]),
            comp("top1_wealth", 0.20, [alt("WID.TOP1_WEALTH", "exact", -1)], "appendix", 133, [59]),
            comp("top10_wealth", 0.20, [alt("WID.TOP10_WEALTH", "exact", -1)], "appendix", 133, [59]),
        ])
    else:
        wvg_comps = norm([
            comp("gini", 1/7, [alt("SI.POV.GINI", "exact", -1), alt("PIP.GINI", "substitute_source", -1)], "appendix", 133, [20]),
            comp("top1_income", 1/7, [alt("WID.TOP1_INCOME", "exact", -1)], "appendix", 133, [58]),
            comp("top10_income", 1/7, [alt("WID.TOP10_INCOME", "exact", -1), alt("SI.DST.10TH.10", "proxy_concept", -1), alt("PIP.DECILE10", "proxy_concept", -1)], "appendix", 133, [30, 58]),
            comp("top1_wealth", 1/7, [alt("WID.TOP1_WEALTH", "exact", -1)], "appendix", 133, [59]),
            comp("top10_wealth", 1/7, [alt("WID.TOP10_WEALTH", "exact", -1)], "appendix", 133, [59]),
            comp("equal_distribution_resources", 1/7, [alt("VDEM.v2xeg_eqdr", "proxy_concept", +1)], "appendix_concept", 133),
            comp("polarization", 1/7, [alt("VDEM.v2cacamps", "proxy_concept", -1), alt("VDEM.v2smpolsoc", "proxy_concept", +1)], "appendix_concept", 133),
        ])

    return {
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
        "happiness_index": {"weight": 1.0, "provenance": "appendix", "components": happiness_comps},

        # ---------------------------------------------------------------- Productivity (pp.143, 155, 158, 169)
        "productivity_gauge": {"weight": 1.0, "provenance": "appendix", "children": {
            "what_you_pay_vs_what_you_get": {"weight": 0.70, "provenance": "appendix", "children": {
                "education_cost_quality_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                    comp("quality", 0.50, PISA_MEAN(), "appendix_concept", 162, [29],
                         note="Cost-ratio log: ln(quality) - ln(NGDPDPC) (value-for-money)."),
                    comp("attainment", 0.50, [alt("BAR.SCHL.25UP", "exact", +1), alt("HDR.MYS", "substitute_source", +1),
                                              alt("HDR.EYS", "proxy_concept", +1), alt("HD.HCI.EYRS", "proxy_concept", +1),
                                              alt("SE.TER.CUAT.BA.ZS", "proxy_concept", +1)], "appendix", 162, [16],
                         note="Cost-ratio log: ln(clip(attainment, 0.5)) - ln(NGDPDPC) (value-for-money)."),
                ]},
                "labor_productivity_cost_adj": {"weight": 0.25, "provenance": "heuristic", "components": [
                    comp("output_per_worker", 1.00, [alt("PWT.RGDPO_PER_WORKER", "exact", +1), alt("SL.GDP.PCAP.EM.KD", "substitute_source", +1)], "appendix", 165, [48],
                         note="Cost-ratio log: ln(output_per_worker) - ln(NGDPDPC) (labor-cost arbitrage)."),
                ]},
                "working_hard": {"weight": 0.25, "provenance": "appendix", "components": [
                    comp("avg_hours", 2/3, HOURS_WORKED_WEEKLY(), "appendix", 158, [28]),
                    comp("dependency_ratio_10y_fwd_change", 1/3, [alt("DERIVED.DEPENDENCY_RATIO_CHG_FWD10", "exact", -1)], "appendix", 158, ["W04"]),
                ]},
                "investing": {"weight": 0.25, "provenance": "appendix", "components": norm([
                    comp("investment_pct_gdp", 3.1, [alt("NE.GDI.FTOT.ZS", "exact", +1), alt("IMF.NID_NGDP", "proxy_concept", +1), alt("NE.GDI.TOTL.ZS", "proxy_concept", +1)], "appendix", 158, ["W05"]),
                    comp("household_savings_rate", 3.1, [alt("NY.GNS.ICTR.ZS", "exact", +1), alt("IMF.NGSD_NGDP", "substitute_source", +1), alt("NY.GDS.TOTL.ZS", "proxy_concept", +1), alt("OECD.HH_SAVINGS_RATE", "proxy_concept", +1)], "appendix", 158, ["OECD_SAV"]),
                    comp("capital_productivity", 3.1, [alt("DERIVED.CAPITAL_PRODUCTIVITY", "exact", +1)], "appendix", 158, ["W08"]),
                    comp("capital_stock_growth", 3.1, [alt("PWT.RKNA_GROWTH", "exact", +1)], "appendix", 158, ["W09"]),
                    comp("income_volatility", 2.6, [alt("DERIVED.GDP_GROWTH_VOL10", "exact", +1)], "appendix", 158, [49, "W06"]),
                    comp("inflation_volatility", 2.6, [alt("DERIVED.INFLATION_VOL10", "exact", -1)], "appendix", 158, ["W07"]),
                ])},
            }},
            "culture": {"weight": 0.30, "provenance": "appendix", "children": {
                "corruption": {"weight": 1/6, "provenance": "appendix", "components": corruption_comps},
                "bureaucracy": {"weight": 1/6, "provenance": "appendix", "components": bureaucracy_comps},
                "rule_of_law": {"weight": 1/6, "provenance": "appendix", "components": rol_comps},
                "savoring_life_vs_achieving": {"weight": 1/6, "provenance": "appendix", "components": savoring_comps},
                "innovation": {"weight": 1/6, "provenance": "appendix", "components": norm_group(0.50, innov_inputs) + norm_group(0.50, innov_outputs)},
                "self_sufficiency": {"weight": 1/6, "provenance": "appendix", "components": norm(self_suff_comps)},
            }},
        }},
        # ---------------------------------------------------------------- Indebtedness (p.133, p.143)
        "indebtedness_gauge": {"weight": 1.0, "provenance": "heuristic", "children": {
            "debt_levels_and_flow": {"weight": w_debt, "provenance": "heuristic", "components": norm(debt_comps)},
            "monetary_policy": {"weight": w_mon, "provenance": "heuristic", "components": norm(monetary_comps)},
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
            "financial_center": {"weight": ew("financial_center"), "provenance": "heuristic", "size_share": fin_size_share, "components": kinded(fin_size_share, fin_size_comps + fin_int_comps)},
            "reserve_currency": {"weight": ew("reserve_currency"), "provenance": "heuristic", "components": norm([
                comp("cofer_share", 1/3, [alt("DERIVED.RES_COFER_SHARE", "exact", +1)], "appendix_concept", 133, ["COFER"]),
                comp("fx_share", 1/3, [alt("DERIVED.RES_FX_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"]),
                comp("intl_debt_ccy_share", 1/3, [alt("DERIVED.RES_DEBT_SHARE", "exact", +1)], "appendix_concept", 133, ["BIS_FX"]),
            ])},
            "military": {"weight": ew("military"), "provenance": "heuristic", "size_share": 0.75, "components": kinded(0.75, mil_comps)},
            "innovation_and_technology": {"weight": ew("innovation_and_technology"), "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, innov_tech_comps)},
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
        "infrastructure_and_investment": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, infra_comps)},
        # ---------------------------------------------------------------- Resource Allocation Efficiency (p.133)
        "resource_allocation_efficiency": {"weight": 1.0, "provenance": "heuristic", "components": rae_comps},
        # ---------------------------------------------------------------- Geology (p.133)
        "geology": {"weight": 1.0, "provenance": "heuristic", "size_share": 0.50, "components": kinded(0.50, geology_comps)},
        # ---------------------------------------------------------------- Character / Civility / Determination (p.133)
        "character_determination_civility": {"weight": 1.0, "provenance": "heuristic", "components": norm(char_comps)},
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
        # ---------------------------------------------------------------- Internal Conflict (p.132-133; ILO strikes capped at 0.15 combined)
        "internal_conflict": {"weight": 1.0, "provenance": "heuristic", "components": [
            comp("political_stability_wgi", 0.25, [alt("PV.EST", "substitute_source", +1)], "appendix_concept", 133),
            comp("protests_vdem", 0.20, [alt("VDEM.v2cagenmob", "proxy_concept", -1), alt("VDEM.v2cademmob", "proxy_concept", -1)], "appendix_concept", 133),
            comp("physical_violence_vdem", 0.20, [alt("VDEM.v2x_clphy", "proxy_concept", +1)], "appendix_concept", 133),
            comp("internal_conflict_deaths", 0.20, [alt("DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS", "substitute_source", -1)], "appendix", 133, [31]),
            comp("strikes_days_lost", 0.075, [alt("DERIVED.PER_CAPITA.ILO_STRIKES_DAYS", "exact", -1)], "appendix", 133, [13]),
            comp("strikes_count", 0.075, [alt("DERIVED.PER_CAPITA.ILO_STRIKES_COUNT", "exact", -1)], "appendix", 133, [60]),
        ]},
        # ---------------------------------------------------------------- Gaps in Wealth, Opportunity & Values (p.133)
        "wealth_values_gap": {"weight": 1.0, "provenance": "heuristic", "components": wvg_comps},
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

RAY_DALIO_GAUGE_TREES = build_gauge_trees(REMEDIATION_FLAGS)
TREE_CODES = {a.code for _, comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES) if isinstance(comps, list) for c in comps for a in c["alts"]}
KEEP_CODES = TREE_CODES | DERIVED_INPUTS | CARRIED_SERIES
df_master = df_full[df_full["indicator_code"].isin(KEEP_CODES)].reset_index(drop=True)
print(f"Retention: kept {df_master['indicator_code'].nunique()} series ({len(df_master):,} rows).")
print("Weight sums != 1.0:", check_tree_weights(RAY_DALIO_GAUGE_TREES) or "none")
```

Retention: kept 214 series (741,683 rows).
Weight sums != 1.0: none

```python
# 6a. [prep] Temporal Prep, Macro-Anchored / min_non_synth_obs>=10 Gated KNN (k=10), Per-Year S-3 & Single Z-Score Spine
SYNTHETIC_ZERO_CODES = {
    "ARWU.TOP100_COUNT", "ARWU.TOP500_COUNT", "FAS.NUCLEAR_STOCKPILE",
    "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE",
    "DERIVED.RES_COFER_SHARE", "DERIVED.RES_FX_SHARE", "DERIVED.RES_DEBT_SHARE",
}

KNN_EXCLUDE_CODES = {
    "_INCOME_PROXY",
    "IMF.NGDPDPC", "NY.GDP.PCAP.CD",
    "IMF.COFER_SHARE_EUR_BLOC", "BIS.FX_TURNOVER_SHARE_EUR_BLOC", "BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC",
    "IMF.COFER_SHARE", "BIS.FX_TURNOVER_SHARE", "BIS.INTL_DEBT_CCY_SHARE",
}

# Step-3-only exemption for PPP GDP size so log1p does not compress major economies below city-states;
# Step 2b KNN keeps log1p on these codes, and all other size series (InnT/TrdT/EduT/FinT) keep log1p.
_STEP3_SQRT_UNWINSORED_CODES = {"IMF.PPPGDP", "NY.GDP.MKTP.PP.KD"}

# Calibration switches (synchronized with REMEDIATION_FLAGS & 7b _rs_cmp)
WYP_COST_RESID_MODE = "cost_tilt:0.35"
CULTURE_PERCEPTION_RESID_MODE = "ols_spline" if REMEDIATION_FLAGS["culture_resid_spline"] else "ols_target"
INVESTING_COST_RESID_MODE = "cost_tilt:0.50" if REMEDIATION_FLAGS["investing_cost_tilt"] else WYP_COST_RESID_MODE

_TIER_RANK = {"exact": 0, "substitute_source": 1, "proxy_concept": 2}

def _stack_all(m):
    try:
        return m.stack(future_stack=True)
    except TypeError:
        return m.stack(dropna=False)

def _gauge_name(lp):
    p = lp.split("/")
    return p[1] if p[0] == "strength_determinants" else p[0]

def make_resid_mode_fn(flags):
    cult_mode = "ols_spline" if flags.get("culture_resid_spline", False) else "ols_target"
    inv_mode = "cost_tilt:0.50" if flags.get("investing_cost_tilt", False) else WYP_COST_RESID_MODE
    log1p_cfg = flags.get("culture_ols_log1p", False)

    def _fn(leaf_path, comp_name):
        if leaf_path in (
            "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj",
            "productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj",
        ):
            return "cost_ratio_log"
        if leaf_path.startswith("productivity_gauge/what_you_pay_vs_what_you_get/investing"):
            return inv_mode
        if leaf_path.startswith("productivity_gauge/what_you_pay_vs_what_you_get/working_hard"):
            return WYP_COST_RESID_MODE
        if leaf_path in (
            "productivity_gauge/culture/corruption",
            "productivity_gauge/culture/bureaucracy",
            "productivity_gauge/culture/rule_of_law",
        ):
            return cult_mode
        if leaf_path.startswith("productivity_gauge/culture/"):
            leaf_sub = leaf_path.rsplit("/", 1)[-1]
            if isinstance(log1p_cfg, dict):
                use_log1p = bool(log1p_cfg.get(leaf_sub, False))
            elif isinstance(log1p_cfg, (set, list, tuple)):
                use_log1p = leaf_sub in log1p_cfg
            else:
                use_log1p = bool(log1p_cfg)
            return "ols_log1p" if use_log1p else "ols"
        return "none"

    return _fn

_resid_mode = make_resid_mode_fn(REMEDIATION_FLAGS)

def _resid_clip_lower(leaf_path, comp_name):
    if leaf_path == "productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj" and comp_name == "attainment":
        return 0.5
    return 1e-6

def prepare_income_adjusted(
    mat,
    x_ln_gdp_pc,
    mode,
    min_cross_section=MIN_CROSS_SECTION,
    clip_lower=1e-6,
    fit_countries=None,
):
    """
    - 'cost_ratio_log': ln(clip(y, clip_lower)) - ln(NGDPDPC).
    - 'ols' / 'ols_target': un-logged [1%, 99%] winsorized linear OLS residualization vs ln(NGDPDPC)
      (fit across all valid countries or TARGET_SET when '_target' is specified).
    - 'ols_log1p' / 'ols_target_log1p': log1p pre-transform if min(Y)>=0 and skew(Y)>2.0,
      followed by [1%, 99%] winsorized linear OLS residualization.
    - 'ols_spline' / 'ols_target_spline': log1p pre-transform if min(Y)>=0 and skew(Y)>2.0,
      followed by 1-knot continuous spline y ~ 1 + x + max(0, x - median_x)
      with monotone non-decreasing guard against spurious V-reversals at the low-income segment.
    - 'ols_quad' / 'ols_target_quad': log1p pre-transform if min(Y)>=0 and skew(Y)>2.0,
      followed by centered quadratic y ~ 1 + dx + dx^2 with vertex/range clamp.
    """
    out = pd.DataFrame(np.nan, index=mat.index, columns=mat.columns, dtype=float)
    min_n = max(2, int(min_cross_section))
    fit_set = (
        set(TARGET_SET)
        if (fit_countries is None and "TARGET_SET" in globals())
        else (set(fit_countries) if fit_countries is not None else set(mat.columns))
    )
    fit_col_mask = pd.Series(mat.columns.isin(fit_set), index=mat.columns, dtype=bool)

    for y in mat.index:
        valid = mat.loc[y].notna() & x_ln_gdp_pc.loc[y].notna()
        if int(valid.sum()) < min_n:
            continue
        x = x_ln_gdp_pc.loc[y, valid].astype(float)
        yv = mat.loc[y, valid].astype(float)

        if mode == "cost_ratio_log":
            out.loc[y, valid] = np.log(yv.clip(lower=clip_lower)) - x
            continue

        if mode not in (
            "ols", "ols_target",
            "ols_log1p", "ols_target_log1p",
            "ols_spline", "ols_target_spline",
            "ols_quad", "ols_target_quad",
        ):
            raise ValueError(f"Unknown residualization mode: {mode}")

        if any(tok in mode for tok in ("log1p", "spline", "quad")) and float(yv.min()) >= 0.0:
            sk = yv.skew()
            if pd.notna(sk) and float(sk) > 2.0:
                yv = np.log1p(yv)

        use_target = "target" in mode
        fit_mask = (valid & fit_col_mask) if use_target else valid
        if int(fit_mask.sum()) < min_n:
            fit_mask = valid
        fit_idx = fit_mask.index[fit_mask]
        xf = x_ln_gdp_pc.loc[y, fit_idx].astype(float)
        yf = yv.loc[fit_idx].astype(float)

        x_lo, x_hi = np.nanpercentile(xf, [1.0, 99.0])
        y_lo, y_hi = np.nanpercentile(yf, [1.0, 99.0])
        xw, yw = np.clip(xf, x_lo, x_hi), np.clip(yf, y_lo, y_hi)
        var_x = float(np.var(xw))
        if var_x <= 1e-12:
            continue

        if mode in ("ols_spline", "ols_target_spline"):
            x0 = float(np.median(xw))
            hinge_w = (xw - x0).clip(lower=0.0)
            A = np.column_stack([np.ones(len(xw)), xw.to_numpy(dtype=float), hinge_w.to_numpy(dtype=float)])
            if np.linalg.matrix_rank(A) < 3 or float(np.var(hinge_w)) <= 1e-12:
                beta = float(np.cov(xw, yw, ddof=0)[0, 1] / var_x)
                alpha = float(np.mean(yw) - beta * np.mean(xw))
                y_hat = alpha + beta * x
            else:
                b0, b1, b2 = np.linalg.lstsq(A, yw.to_numpy(dtype=float), rcond=None)[0]
                if b1 < 0.0 and (b1 + b2) > 0.0:
                    A2 = np.column_stack([np.ones(len(xw)), hinge_w.to_numpy(dtype=float)])
                    b0, b2 = np.linalg.lstsq(A2, yw.to_numpy(dtype=float), rcond=None)[0]
                    b1 = 0.0
                y_hat = b0 + b1 * x + b2 * (x - x0).clip(lower=0.0)
        elif mode in ("ols_quad", "ols_target_quad"):
            x_mean = float(np.mean(xw))
            dx_w = (xw - x_mean).to_numpy(dtype=float)
            A = np.column_stack([np.ones(len(xw)), dx_w, dx_w ** 2])
            if np.linalg.matrix_rank(A) < 3:
                beta = float(np.cov(xw, yw, ddof=0)[0, 1] / var_x)
                alpha = float(np.mean(yw) - beta * np.mean(xw))
                y_hat = alpha + beta * x
            else:
                b0, b1, b2 = np.linalg.lstsq(A, yw.to_numpy(dtype=float), rcond=None)[0]
                x_eval = x.copy()
                if b1 > 0.0 and b2 > 1e-9:
                    x_v = x_mean - b1 / (2.0 * b2)
                    x_eval = x_eval.clip(lower=max(x_lo, x_v), upper=x_hi)
                elif b1 > 0.0 and b2 < -1e-9:
                    x_v = x_mean - b1 / (2.0 * b2)
                    x_eval = x_eval.clip(lower=x_lo, upper=min(x_hi, x_v))
                dx_e = x_eval - x_mean
                y_hat = b0 + b1 * dx_e + b2 * (dx_e ** 2)
        else:
            beta = float(np.cov(xw, yw, ddof=0)[0, 1] / var_x)
            alpha = float(np.mean(yw) - beta * np.mean(xw))
            y_hat = alpha + beta * x

        out.loc[y, valid] = yv - y_hat
    return out

def _zscore_panel(mat, min_cross_section=MIN_CROSS_SECTION, winsor_pct=(1.0, 99.0), z_clip=4.5, active_mask_by_year=None):
    """Cross-sectional Z-score per year with winsorized (mean, std) fit and tail clipping."""
    out = pd.DataFrame(np.nan, index=mat.index, columns=mat.columns, dtype=float)
    min_n = max(2, int(min_cross_section))
    for y in mat.index:
        row = mat.loc[y].dropna().astype(float)
        if len(row) < min_n:
            continue
        if active_mask_by_year is not None and not bool(active_mask_by_year.get(y, True)):
            out.loc[y, row.index] = row
            continue
        fit = np.clip(row, *np.nanpercentile(row, winsor_pct)) if winsor_pct is not None else row
        mu = float(fit.mean())
        sd = float(fit.std(ddof=0))
        if pd.isna(sd) or sd <= 1e-12:
            out.loc[y, row.index] = 0.0
        else:
            zv = (row - mu) / sd
            if z_clip is not None:
                zv = np.clip(zv, -float(z_clip), float(z_clip))
            out.loc[y, row.index] = zv
    return out

def _rank_from_z_panel(z_mat, min_cross_section=MIN_CROSS_SECTION):
    """Derive 0-100 cross-sectional percentile rank directly from final score_z."""
    out = pd.DataFrame(np.nan, index=z_mat.index, columns=z_mat.columns, dtype=float)
    min_n = max(2, int(min_cross_section))
    for y in z_mat.index:
        row = z_mat.loc[y].dropna().astype(float)
        n = len(row)
        if n >= min_n:
            rk = row.rank(method="average", ascending=True)
            out.loc[y, rk.index] = (rk - 1.0) / (n - 1.0) * 100.0
    return out

def _select_knn_columns(wide, priority_codes, min_cross_section=MIN_CROSS_SECTION):
    """
    Select clean, non-redundant KNN feature columns:
    - Excludes intermediate *_EUR_BLOC helpers, raw reserve shares, and raw income proxy inputs.
    - Orders canonical representatives first (_INCOME_PROXY, priority_codes, remaining series).
    - Prunes near-exact duplicates (|r| > 0.999 across pooled observations).
    """
    ordered_cands = ["_INCOME_PROXY"] + sorted(priority_codes - KNN_EXCLUDE_CODES) + sorted(
        set(wide.keys()) - priority_codes - KNN_EXCLUDE_CODES
    )
    ordered_cands = [c for c in ordered_cands if c in wide]

    pooled = {}
    for c in ordered_cands:
        s = _stack_all(wide[c]).dropna()
        if len(s) < min_cross_section:
            continue
        vmin = float(s.min())
        sk = s.skew()
        if vmin >= 0.0 and pd.notna(sk) and float(sk) > 2.0:
            s = np.log1p(s)
        pooled[c] = s

    kept = []
    dropped_dups = []
    min_ov = max(int(min_cross_section), 50)
    for c in ordered_cands:
        if c not in pooled:
            continue
        sc = pooled[c]
        is_dup = False
        for kc in kept:
            sk_vec = pooled[kc]
            common = sc.index.intersection(sk_vec.index)
            if len(common) < min_ov:
                continue
            a = sc.loc[common].to_numpy(dtype=float)
            b = sk_vec.loc[common].to_numpy(dtype=float)
            sa, sb = float(np.std(a)), float(np.std(b))
            if sa <= 1e-12 or sb <= 1e-12:
                continue
            corr = float(np.corrcoef(a, b)[0, 1])
            if np.isfinite(corr) and abs(corr) > 0.999:
                is_dup = True
                dropped_dups.append((c, kc, round(corr, 6)))
                break
        if not is_dup:
            kept.append(c)

    if "_INCOME_PROXY" in kept:
        kept = [c for c in kept if c != "_INCOME_PROXY"] + ["_INCOME_PROXY"]
    return kept, dropped_dups

def run_gauge_engine(
    df,
    trees,
    year_floor=YEAR_FLOOR,
    target_end_year=TARGET_END_YEAR,
    min_cross_section=MIN_CROSS_SECTION,
    universe=None,
    ineligible=None,
    s2_pass_set=None,
    screen_map=None,
    ucdp_synth_keys=None,
    out_dir=None,
    write_outputs=True,
    knn_neighbors=10,
    min_non_synth_obs=10,
    require_macro_anchor=True,
    fit_universe=None,
    resid_mode_fn=None,
):
    countries = list(UNIVERSE if universe is None else universe)
    fit_countries = (
        (set(TARGET_SET) & set(countries))
        if (fit_universe is None and "TARGET_SET" in globals())
        else (set(fit_universe) & set(countries) if fit_universe is not None else set(countries))
    )
    rmode_fn = _resid_mode if resid_mode_fn is None else resid_mode_fn
    inelig = INELIGIBLE if (ineligible is None and "INELIGIBLE" in globals()) else (ineligible or {})
    s2_pass = _S2_PASS_SET if (s2_pass_set is None and "_S2_PASS_SET" in globals()) else set(s2_pass_set or ())
    scr_map = (
        df_screen.set_index("indicator_code").to_dict("index")
        if (screen_map is None and "df_screen" in globals())
        else (screen_map or {})
    )
    ucdp_synth = (
        UCDP_SYNTHETIC_ZERO_KEYS
        if (ucdp_synth_keys is None and "UCDP_SYNTHETIC_ZERO_KEYS" in globals())
        else set(ucdp_synth_keys or ())
    )
    dest_dir = Path(OUT_DIR if (out_dir is None and "OUT_DIR" in globals()) else out_dir) if write_outputs else None

    non_proj = df[
        (~df["is_projection"].astype(bool))
        & (df["year"] >= int(year_floor))
        & (df["year"] <= int(target_end_year))
        & (df["country_code"].isin(countries))
    ] if (not df.empty and "is_projection" in df.columns) else df
    years = list(range(int(year_floor), int(target_end_year) + 1))

    all_tree_codes = {
        a.code
        for _, comps, _ in iter_leaves(trees)
        if isinstance(comps, list)
        for c in comps
        for a in c.get("alts", [])
    }

    # 1. Deduplicated raw wide matrices across all non-projection series + unified income proxy
    all_non_proj_codes = {
        str(c) for c in non_proj["indicator_code"].unique()
        if not str(c).startswith("PROJ.")
    } if (not non_proj.empty and "indicator_code" in non_proj.columns) else set()
    pivot_codes = all_tree_codes | all_non_proj_codes | {"IMF.NGDPDPC", "NY.GDP.PCAP.CD"}

    wide = {}
    if not non_proj.empty and "indicator_code" in non_proj.columns:
        sub_df = non_proj[non_proj["indicator_code"].isin(pivot_codes)]
        for code, g in sub_df.groupby("indicator_code"):
            w = g.pivot_table(index="year", columns="country_code", values="value", aggfunc="first")
            w = w.reindex(index=years, columns=countries)
            excl = inelig.get(code, set())
            if excl:
                drop_cols = [c for c in w.columns if c in excl]
                if drop_cols:
                    w[drop_cols] = np.nan
            wide[code] = w

    empty_mat = pd.DataFrame(np.nan, index=years, columns=countries, dtype=float)
    inc_imf = wide.get("IMF.NGDPDPC", empty_mat)
    inc_wdi = wide.get("NY.GDP.PCAP.CD", empty_mat)
    wide["_INCOME_PROXY"] = inc_imf.combine_first(inc_wdi)

    # Track genuinely native UCDP observations (excluding synthetic zero-fills and carry-forwards thereof)
    ucdp_native_obs = pd.DataFrame(False, index=years, columns=countries, dtype=bool)
    if "UCDP.INTERNAL_CONFLICT_DEATHS" in wide:
        u_raw = wide["UCDP.INTERNAL_CONFLICT_DEATHS"].copy()
        if ucdp_synth:
            for c_s, y_s in ucdp_synth:
                if y_s in u_raw.index and c_s in u_raw.columns:
                    u_raw.loc[y_s, c_s] = np.nan
        u_nat_filled = u_raw.interpolate(method="linear", axis=0, limit_area="inside").combine_first(u_raw.ffill(limit=3))
        ucdp_native_obs = u_nat_filled.notna()

    # Step 1: Bounded temporal filling (interior linear interp + 3-year carry-forward)
    was_observed = {}
    for code, w in list(wide.items()):
        w_interp = w.interpolate(method="linear", axis=0, limit_area="inside")
        w_ffill = w.ffill(limit=3)
        w_b = w_interp.combine_first(w_ffill)
        excl = inelig.get(code, set())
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

    # Step 2a: Determine per-year viable entity mask (min_non_synth_obs + optional macro-anchor gate)
    min_n = max(2, int(min_cross_section))
    priority_codes = (all_tree_codes & s2_pass) if s2_pass else all_tree_codes
    knn_cols, knn_dropped = _select_knn_columns(wide, priority_codes, min_cross_section=min_n)
    if write_outputs:
        print(f"KNN feature pool: {len(knn_cols)} series retained ({len(knn_dropped)} near-duplicates pruned with |r| > 0.999).")

    def _is_base_non_synth_col(c):
        return (
            c not in SYNTHETIC_ZERO_CODES
            and not str(c).startswith("DERIVED.")
            and c not in ("EIA.ENERGY.SELF_SUFF", "UNHCR.DISPLACED_PCT_POP")
        )

    macro_anchor_codes = [
        c for c in ("_INCOME_PROXY", "IMF.NGDPD", "NY.GDP.MKTP.CD", "IMF.PPPGDP", "NY.GDP.MKTP.PP.KD", "SP.POP.TOTL", "IMF.LP")
        if c in wide
    ]

    viable_by_year = {}
    elig_cols_by_year = {}
    for y in years:
        elig_cols = [c for c in knn_cols if c in wide and int(wide[c].loc[y].notna().sum()) >= min_n]
        elig_cols_by_year[y] = elig_cols
        base_cols = [c for c in elig_cols if _is_base_non_synth_col(c)]
        if not base_cols:
            viable_by_year[y] = set()
            continue
        obs_df = pd.DataFrame(
            {
                c: (ucdp_native_obs.loc[y] if c == "UCDP.INTERNAL_CONFLICT_DEATHS" else wide[c].loc[y].notna())
                for c in base_cols
            },
            index=countries,
        )
        non_synth_obs = obs_df.sum(axis=1)
        gate_req = min(int(min_non_synth_obs), max(1, len(base_cols)))
        if require_macro_anchor and macro_anchor_codes:
            has_macro = pd.Series(False, index=countries)
            for mc in macro_anchor_codes:
                obs_m = was_observed[mc].loc[y] if mc in was_observed else wide[mc].loc[y].notna()
                has_macro = has_macro | (obs_m & wide[mc].loc[y].gt(0).fillna(False))
            is_viable = (non_synth_obs >= gate_req) & has_macro
        else:
            is_viable = non_synth_obs >= gate_req
        viable_by_year[y] = {c for c in countries if bool(is_viable.loc[c])}

    # S-3: Per-year global single-winner resolution on post-Step-1 viable eligible counts
    res_rows = []
    win_lookup = {}  # (leaf_path, comp_name, year) -> Alt or None
    active_specs = defaultdict(set)  # code -> {(direction, rmode, clip_lo)}

    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        g_name = _gauge_name(leaf_path)
        for c_item in comps:
            c_name = c_item["name"]
            c_kind = c_item.get("kind", "")
            c_nw = c_item.get("weight", 1.0)
            rmode = rmode_fn(leaf_path, c_name)
            clip_lo = _resid_clip_lower(leaf_path, c_name)
            ordered = sorted(enumerate(c_item["alts"]), key=lambda t: (_TIER_RANK.get(t[1].tier, 99), t[0]))

            for y in years:
                viable_y = viable_by_year.get(y, set())
                chosen = None
                rejected = []
                had_s2_fail = []
                had_s2_pass = False

                for _, a in ordered:
                    info = scr_map.get(a.code)
                    if info is None:
                        rejected.append(f"{a.code}:NO_ROWS")
                        continue
                    if s2_pass and a.code not in s2_pass:
                        rsn = info.get("screen_reason", "S2_FAIL") or "S2_FAIL"
                        rejected.append(f"{a.code}:{rsn}")
                        had_s2_fail.append(rsn)
                        continue
                    had_s2_pass = True
                    excl = inelig.get(a.code, set())
                    elig_viable = [c for c in viable_y if c not in excl]
                    n_post1 = int(wide[a.code].loc[y, elig_viable].notna().sum()) if (a.code in wide and elig_viable) else 0
                    if n_post1 < min_n:
                        rejected.append(f"{a.code}:LT_MIN_CS({n_post1}<{min_n})")
                        continue
                    chosen = a
                    break

                win_lookup[(leaf_path, c_name, y)] = chosen
                if chosen is not None:
                    active_specs[chosen.code].add((chosen.direction, rmode, clip_lo))
                    res_rows.append({
                        "gauge": g_name, "leaf_path": leaf_path, "component": c_name,
                        "kind": c_kind, "nominal_weight": c_nw, "year": y,
                        "resolved_code": chosen.code, "resolved_tier": chosen.tier,
                        "state": "live", "reason": "", "rejected": "; ".join(rejected),
                    })
                else:
                    if had_s2_pass:
                        st, rsn = "inactive", f"LT_MIN_CS({min_n})"
                    elif had_s2_fail:
                        st, rsn = "dropped", had_s2_fail[0]
                    else:
                        st, rsn = "dead", "NO_ROWS"
                    res_rows.append({
                        "gauge": g_name, "leaf_path": leaf_path, "component": c_name,
                        "kind": c_kind, "nominal_weight": c_nw, "year": y,
                        "resolved_code": "", "resolved_tier": "",
                        "state": st, "reason": rsn, "rejected": "; ".join(rejected),
                    })

    df_resolution = pd.DataFrame(res_rows)

    # Step 2b: Cross-sectional KNN imputation per year (viable entities only; non-viable masked to NaN)
    for y in years:
        viable_y = viable_by_year.get(y, set())
        donor_countries = [c for c in countries if c in viable_y]
        non_donor_countries = [c for c in countries if c not in viable_y]

        if non_donor_countries:
            for tc in all_tree_codes:
                if tc in wide:
                    wide[tc].loc[y, non_donor_countries] = np.nan
                if tc in was_observed:
                    was_observed[tc].loc[y, non_donor_countries] = False

        elig_cols = elig_cols_by_year.get(y, [])
        if not elig_cols or len(donor_countries) < min_n:
            continue

        X_all = pd.DataFrame({c: wide[c].loc[y] for c in elig_cols}, index=countries)
        elig_cols = [c for c in elig_cols if int(X_all.loc[donor_countries, c].notna().sum()) >= min_n]
        if not elig_cols:
            continue
        X_raw = X_all.loc[donor_countries, elig_cols]

        Z = pd.DataFrame(np.nan, index=donor_countries, columns=elig_cols, dtype=float)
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

        n_nb = min(int(knn_neighbors), max(1, len(donor_countries) - 1))
        Z_imp = KNNImputer(n_neighbors=n_nb, weights="distance").fit_transform(Z.values)
        for j, c in enumerate(elig_cols):
            is_skew, mu, sd, orig_min, orig_max = meta_tf[c]
            v_hat = Z_imp[:, j] * sd + mu
            if is_skew:
                v_hat = np.expm1(v_hat)
            v_hat = np.clip(v_hat, orig_min, orig_max)
            na_mask = wide[c].loc[y, donor_countries].isna()
            if na_mask.any():
                wide[c].loc[y, na_mask.index[na_mask]] = v_hat[na_mask.values]

    # Post-KNN mandatory INELIGIBLE re-mask
    for code, w in wide.items():
        excl = inelig.get(code, set())
        if excl:
            drop_cols = [c for c in w.columns if c in excl]
            if drop_cols:
                w[drop_cols] = np.nan

    # Step 3 & Step 4: Income calibration, component score_z & derived 0-100 score
    x_ln_gdp_pc = np.log(wide["_INCOME_PROXY"].clip(lower=1e-6))
    ranked_mats, z_mats = {}, {}
    for code, specs in active_specs.items():
        w = wide.get(code, empty_mat)
        prep_cache = {}
        for _, rmode, clip_lo in specs:
            ckey = (rmode, clip_lo)
            if ckey not in prep_cache:
                prep_cache[ckey] = (
                    w if (rmode == "none" or str(rmode).startswith("cost_tilt:"))
                    else prepare_income_adjusted(
                        w, x_ln_gdp_pc, rmode,
                        min_cross_section=min_n, clip_lower=clip_lo, fit_countries=fit_countries,
                    )
                )

        for d, rmode, clip_lo in specs:
            raw_cal = prep_cache[(rmode, clip_lo)]
            z_df = empty_mat.copy()
            cost_k = float(rmode.split(":", 1)[1]) if str(rmode).startswith("cost_tilt:") else None
            for y in years:
                raw_row = raw_cal.loc[y].dropna().astype(float)
                if cost_k is not None:
                    valid_idx = raw_row.index.intersection(x_ln_gdp_pc.loc[y].dropna().index)
                    raw_row = raw_row.loc[valid_idx]
                n = len(raw_row)
                if n >= min_n:
                    if code in _STEP3_SQRT_UNWINSORED_CODES and rmode == "none":
                        raw_row = np.power(raw_row.clip(lower=0.0), 0.5)
                        winsor_bounds = None
                    else:
                        if (rmode == "none" or cost_k is not None) and float(raw_row.min()) >= 0.0:
                            sk = raw_row.skew()
                            if pd.notna(sk) and float(sk) > 2.0:
                                raw_row = np.log1p(raw_row)
                        winsor_bounds = (1.0, 99.0)
                    work = raw_row * d
                    if cost_k is not None:
                        fit_w = np.clip(work, *np.nanpercentile(work, winsor_bounds))
                        sd_w = float(fit_w.std(ddof=0))
                        z_merit = (
                            pd.Series(0.0, index=work.index)
                            if (pd.isna(sd_w) or sd_w <= 1e-12)
                            else (work - float(fit_w.mean())) / sd_w
                        )
                        x_row = x_ln_gdp_pc.loc[y, work.index].astype(float)
                        fit_x = np.clip(x_row, *np.nanpercentile(x_row, winsor_bounds))
                        sd_x = float(fit_x.std(ddof=0))
                        z_cost = (
                            pd.Series(0.0, index=work.index)
                            if (pd.isna(sd_x) or sd_x <= 1e-12)
                            else (x_row - float(fit_x.mean())) / sd_x
                        )
                        work = z_merit - cost_k * z_cost
                    fit = np.clip(work, *np.nanpercentile(work, winsor_bounds)) if winsor_bounds is not None else work
                    mu, sd = float(fit.mean()), float(fit.std(ddof=0))
                    if pd.isna(sd) or sd <= 1e-12:
                        z_df.loc[y, work.index] = 0.0
                    else:
                        z_df.loc[y, work.index] = np.clip((work - mu) / sd, -4.5, 4.5)
            z_mats[(code, d, rmode, clip_lo)] = z_df
            ranked_mats[(code, d, rmode, clip_lo)] = _rank_from_z_panel(z_df, min_cross_section=min_n)

    # Step 5: Component outputs, single-spine score_z leaf aggregation, re-standardization & eligible-weight provenance
    comp_score_records = []
    leaf_scores, leaf_z_scores, leaf_w_pres, leaf_imp_sh = {}, {}, {}, {}
    rank_support_acc = {}  # (code, calib_mode, year) -> (n_observed, n_ranked)

    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        if not comps:
            leaf_scores[leaf_path] = empty_mat.copy()
            leaf_z_scores[leaf_path] = empty_mat.copy()
            leaf_w_pres[leaf_path] = pd.DataFrame(0.0, index=years, columns=countries)
            leaf_imp_sh[leaf_path] = pd.DataFrame(0.0, index=years, columns=countries)
            continue

        comp_zs, weights, obs_masks, imp_masks, elig_masks = [], [], [], [], []
        for c_item in comps:
            c_name = c_item["name"]
            rmode = rmode_fn(leaf_path, c_name)
            clip_lo = _resid_clip_lower(leaf_path, c_name)

            c_score = empty_mat.copy()
            c_z = empty_mat.copy()
            c_code_col = pd.Series("", index=years, dtype=object)
            is_obs = pd.DataFrame(False, index=years, columns=countries, dtype=bool)
            is_imp = pd.DataFrame(False, index=years, columns=countries, dtype=bool)
            is_elig_active = pd.DataFrame(False, index=years, columns=countries, dtype=bool)

            for y in years:
                chosen = win_lookup.get((leaf_path, c_name, y))
                if chosen is None:
                    continue
                key = (chosen.code, chosen.direction, rmode, clip_lo)
                z_row = z_mats[key].loc[y]
                s_row = ranked_mats[key].loc[y]
                if not z_row.notna().any():
                    continue
                w_obs_row = was_observed.get(chosen.code, pd.DataFrame(False, index=years, columns=countries)).loc[y]
                scored_row = z_row.notna()
                obs_row = w_obs_row & scored_row
                imp_row = (~w_obs_row) & scored_row

                c_z.loc[y] = z_row
                c_score.loc[y] = s_row
                c_code_col.loc[y] = chosen.code
                is_obs.loc[y] = obs_row
                is_imp.loc[y] = imp_row

                excl = inelig.get(chosen.code, set())
                viable_y = viable_by_year.get(y, set())
                elig_row = pd.Series([(c in viable_y and c not in excl) for c in countries], index=countries) & scored_row
                is_elig_active.loc[y] = elig_row

                rs_key = (chosen.code, rmode, y)
                if rs_key not in rank_support_acc:
                    rank_support_acc[rs_key] = (int(w_obs_row.sum()), int(scored_row.sum()))

            comp_zs.append(c_z)
            weights.append(c_item.get("weight", 1.0))
            obs_masks.append(is_obs)
            imp_masks.append(is_imp)
            elig_masks.append(is_elig_active)

            st = _stack_all(c_score).reset_index()
            st.columns = ["year", "country_code", "score"]
            st["score_z"] = _stack_all(c_z).values
            st["code"] = st["year"].map(c_code_col)
            st["observed"] = _stack_all(is_obs).values.astype(bool)
            st["imputed"] = _stack_all(is_imp).values.astype(bool)
            st["leaf_path"] = leaf_path
            st["component_name"] = c_name
            st = st.dropna(subset=["score_z"])
            if not st.empty:
                comp_score_records.append(st)

        num_z = pd.DataFrame(0.0, index=years, columns=countries)
        den_z, obs_num, imp_num, den_elig = num_z.copy(), num_z.copy(), num_z.copy(), num_z.copy()
        for wt, sz, om, im, em in zip(weights, comp_zs, obs_masks, imp_masks, elig_masks):
            num_z += wt * sz.fillna(0.0)
            den_z += wt * sz.notna().astype(float)
            obs_num += wt * om.astype(float)
            imp_num += wt * im.astype(float)
            den_elig += wt * em.astype(float)

        raw_leaf_z = num_z / den_z.replace(0.0, np.nan)
        active_comp_cnt = pd.Series(
            {y: sum(1 for sz in comp_zs if sz.loc[y].notna().any()) for y in years}
        )
        leaf_winsor = None if leaf_path == "strength_determinants/economic_output" else (1.0, 99.0)
        final_leaf_z = _zscore_panel(
            raw_leaf_z,
            min_cross_section=min_n,
            winsor_pct=leaf_winsor,
            active_mask_by_year=(active_comp_cnt >= 2),
        )
        leaf_z_scores[leaf_path] = final_leaf_z
        leaf_scores[leaf_path] = _rank_from_z_panel(final_leaf_z, min_cross_section=min_n)
        leaf_w_pres[leaf_path] = (obs_num / den_elig.replace(0.0, np.nan)).fillna(0.0)
        leaf_imp_sh[leaf_path] = (imp_num / den_elig.replace(0.0, np.nan)).fillna(0.0)

    comp_cols = ["country_code", "year", "leaf_path", "component_name", "code", "score", "score_z", "observed", "imputed"]
    df_comp_scores = (
        pd.concat(comp_score_records, ignore_index=True)[comp_cols].dropna(subset=["score_z"]).reset_index(drop=True)
        if comp_score_records else pd.DataFrame(columns=comp_cols)
    )

    df_rank_support = pd.DataFrame(
        [
            {"indicator_code": k[0], "calib_mode": k[1], "year": k[2], "n_observed": v[0], "n_ranked": v[1]}
            for k, v in sorted(rank_support_acc.items())
            if v[1] > 0
        ],
        columns=["indicator_code", "calib_mode", "year", "n_observed", "n_ranked"],
    )

    # Bottom-up node aggregation strictly in score_z space; rank 0-100 derived from final score_z
    node_scores, node_z_scores, node_w_pres, node_imp_sh, node_records = {}, {}, {}, {}, []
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
            sz = node_z_scores.get(ref_path, empty_mat.copy())
            wp = node_w_pres.get(ref_path, pd.DataFrame(0.0, index=years, columns=countries))
            imp = node_imp_sh.get(ref_path, pd.DataFrame(0.0, index=years, columns=countries))
        elif "components" in node:
            s = leaf_scores.get(path_str, empty_mat.copy())
            sz = leaf_z_scores.get(path_str, empty_mat.copy())
            wp = leaf_w_pres.get(path_str, pd.DataFrame(0.0, index=years, columns=countries))
            imp = leaf_imp_sh.get(path_str, pd.DataFrame(0.0, index=years, columns=countries))
        else:
            ch_z, ch_w, ch_wp, ch_imp = [], [], [], []
            for ch_name, ch_node in node.get("children", {}).items():
                _, csz, cwp, cimp = walk_eval(ch_node, f"{path_str}/{ch_name}")
                ch_z.append(csz); ch_w.append(ch_node.get("weight", 1.0)); ch_wp.append(cwp); ch_imp.append(cimp)
            num_z = pd.DataFrame(0.0, index=years, columns=countries)
            den_z, wpn, impn = num_z.copy(), num_z.copy(), num_z.copy()
            for wt, csz, cwp, cimp in zip(ch_w, ch_z, ch_wp, ch_imp):
                active_ch = csz.notna()
                num_z += wt * csz.fillna(0.0)
                den_z += wt * active_ch.astype(float)
                wpn += wt * cwp.where(active_ch, 0.0).fillna(0.0)
                impn += wt * cimp.where(active_ch, 0.0).fillna(0.0)

            raw_z = num_z / den_z.replace(0.0, np.nan)
            active_ch_cnt = pd.Series(
                {y: sum(1 for csz in ch_z if csz.loc[y].notna().any()) for y in years}
            )
            sz = _zscore_panel(
                raw_z,
                min_cross_section=min_n,
                active_mask_by_year=(active_ch_cnt >= 2),
            )
            s = _rank_from_z_panel(sz, min_cross_section=min_n)
            wp = (wpn / den_z.replace(0.0, np.nan)).fillna(0.0)
            imp = (impn / den_z.replace(0.0, np.nan)).fillna(0.0)

        node_scores[path_str], node_z_scores[path_str] = s, sz
        node_w_pres[path_str], node_imp_sh[path_str] = wp, imp
        rec = _stack_all(s).reset_index()
        rec.columns = ["year", "country_code", "score"]
        rec["score_z"] = _stack_all(sz).values
        rec["weight_present"] = _stack_all(wp).values
        rec["imputed_share"] = _stack_all(imp).values
        rec["node_path"] = path_str
        rec = rec.dropna(subset=["score_z"])
        if not rec.empty:
            node_records.append(rec)
        return s, sz, wp, imp

    for tree_name in trees:
        eval_tree(tree_name)

    node_cols = ["country_code", "year", "node_path", "score", "score_z", "weight_present", "imputed_share"]
    df_node_scores = (
        pd.concat(node_records, ignore_index=True)[node_cols].dropna(subset=["score_z"]).reset_index(drop=True)
        if node_records else pd.DataFrame(columns=node_cols)
    )

    if write_outputs and dest_dir is not None:
        dest_dir.mkdir(parents=True, exist_ok=True)
        df_comp_scores.to_parquet(dest_dir / "component_scores.parquet", index=False)
        df_node_scores.to_parquet(dest_dir / "node_scores.parquet", index=False)
        df_rank_support.to_parquet(dest_dir / "rank_support.parquet", index=False)
        print(f"Engine complete! Outputs written to {dest_dir}/.")
    return df_comp_scores, df_node_scores, df_rank_support, df_resolution


df_comp_scores, df_node_scores, df_rank_support, df_resolution = run_gauge_engine(
    df_full,
    RAY_DALIO_GAUGE_TREES,
    year_floor=YEAR_FLOOR,
    target_end_year=TARGET_END_YEAR,
    min_cross_section=MIN_CROSS_SECTION,
    universe=UNIVERSE,
    ineligible=INELIGIBLE,
    s2_pass_set=_S2_PASS_SET,
    screen_map=df_screen.set_index("indicator_code").to_dict("index"),
    ucdp_synth_keys=UCDP_SYNTHETIC_ZERO_KEYS,
    out_dir=OUT_DIR,
    write_outputs=True,
    knn_neighbors=10,
    min_non_synth_obs=10,
    require_macro_anchor=True,
    resid_mode_fn=_resid_mode,
)
print("S-3 per-year resolution state counts:", df_resolution["state"].value_counts().to_dict())
```

KNN feature pool: 276 series retained (9 near-duplicates pruned with |r| > 0.999).
Engine complete! Outputs written to data/dalitest/out/.
S-3 per-year resolution state counts: {'live': 3565, 'inactive': 269}

```python
# 6b. [prep] Quality-Only Views & Empire Score Quality-Only (6 Intensity-Enabled Determinants; Single Z-Score Spine)
def _standardize_and_rank_df(df, raw_z_col, active_cnt_by_year, min_cross_section=MIN_CROSS_SECTION):
    """Re-standardize score_z per year when >= 2 active inputs contribute, then derive 0-100 rank from score_z."""
    if df.empty:
        return pd.Series(dtype=float), pd.Series(dtype=float)
    piv = df.pivot(index="year", columns="country_code", values=raw_z_col)
    active_mask = pd.Series({y: int(active_cnt_by_year.get(y, 0)) >= 2 for y in piv.index})
    z_mat = _zscore_panel(piv, min_cross_section=min_cross_section, active_mask_by_year=active_mask)
    s_mat = _rank_from_z_panel(z_mat, min_cross_section=min_cross_section)
    z_long = z_mat.stack().rename("_z").reset_index()
    s_long = s_mat.stack().rename("_s").reset_index()
    merged = df[["country_code", "year"]].merge(z_long, on=["country_code", "year"], how="left").merge(
        s_long, on=["country_code", "year"], how="left"
    )
    return merged["_z"], merged["_s"]

def quality_only_scores(df_comp, trees, min_cross_section=MIN_CROSS_SECTION):
    out = []
    cols = ["country_code", "year", "gauge_path", "score", "score_z", "weight_present", "imputed_share"]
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
        sub = df_comp[
            (df_comp["leaf_path"] == path)
            & df_comp["component_name"].isin(w)
            & df_comp["score_z"].notna()
        ].copy()
        if sub.empty:
            continue
        sub["w"] = sub["component_name"].map(w)
        sub["wsz"] = sub["score_z"] * sub["w"]
        sub["w_obs"] = sub["w"] * sub["observed"].astype(float)
        sub["w_imp"] = sub["w"] * sub["imputed"].astype(float)
        active_cnt = sub.groupby("year")["component_name"].nunique().to_dict()

        g = sub.groupby(["country_code", "year"], as_index=False).agg(
            wsz=("wsz", "sum"), w=("w", "sum"),
            w_obs=("w_obs", "sum"), w_imp=("w_imp", "sum"),
        )
        g["score_z_raw"] = g["wsz"] / g["w"].replace(0.0, np.nan)
        z_ser, s_ser = _standardize_and_rank_df(g, "score_z_raw", active_cnt, min_cross_section=min_cross_section)
        g["score_z"] = z_ser.to_numpy(dtype=float)
        g["score"] = s_ser.to_numpy(dtype=float)
        g["weight_present"] = (g["w_obs"] / g["w"].replace(0.0, np.nan)).fillna(0.0)
        g["imputed_share"] = (g["w_imp"] / g["w"].replace(0.0, np.nan)).fillna(0.0)
        g["gauge_path"] = path
        g = g.dropna(subset=["score_z"])
        if not g.empty:
            out.append(g[cols])
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame(columns=cols)

def empire_quality_scores(df_qual, empire_raw=None, min_cross_section=MIN_CROSS_SECTION):
    """Renormalised empire_raw weights across the 6 intensity-enabled determinants (reserve_currency is ResT-only; competitiveness excluded)."""
    cols = ["country_code", "year", "score", "score_z", "weight_present", "imputed_share"]
    eraw = EMPIRE_RAW if empire_raw is None else empire_raw
    q_dets = [
        "economic_output", "financial_center",
        "military", "innovation_and_technology", "trade", "education",
    ]
    q_weights = {f"strength_determinants/{k}": eraw[k] for k in q_dets}
    sub = df_qual[df_qual["gauge_path"].isin(q_weights) & df_qual["score_z"].notna()].copy()
    if sub.empty:
        return pd.DataFrame(columns=cols)
    sub["w"] = sub["gauge_path"].map(q_weights)
    sub["wsz"] = sub["score_z"] * sub["w"]
    sub["w_obs"] = sub["w"] * sub["weight_present"]
    sub["w_imp"] = sub["w"] * sub["imputed_share"]
    active_cnt = sub.groupby("year")["gauge_path"].nunique().to_dict()

    g = sub.groupby(["country_code", "year"], as_index=False).agg(
        wsz=("wsz", "sum"), w=("w", "sum"),
        w_obs=("w_obs", "sum"), w_imp=("w_imp", "sum"),
    )
    g["score_z_raw"] = g["wsz"] / g["w"].replace(0.0, np.nan)
    z_ser, s_ser = _standardize_and_rank_df(g, "score_z_raw", active_cnt, min_cross_section=min_cross_section)
    g["score_z"] = z_ser.to_numpy(dtype=float)
    g["score"] = s_ser.to_numpy(dtype=float)
    g["weight_present"] = (g["w_obs"] / g["w"].replace(0.0, np.nan)).fillna(0.0)
    g["imputed_share"] = (g["w_imp"] / g["w"].replace(0.0, np.nan)).fillna(0.0)
    return g.dropna(subset=["score_z"])[cols].reset_index(drop=True)

df_quality_scores = quality_only_scores(df_comp_scores, RAY_DALIO_GAUGE_TREES, min_cross_section=MIN_CROSS_SECTION)
df_empire_quality = empire_quality_scores(df_quality_scores, empire_raw=EMPIRE_RAW, min_cross_section=MIN_CROSS_SECTION)
print("Empire Score Quality-only computed over 6 intensity-enabled determinants (reserve_currency is ResT-only; competitiveness excluded; single Z-score spine).")

HEADLINE_GAUGES = {
    "strength_determinants": "empire_total",
    "productivity_gauge": "productivity",
    "indebtedness_gauge": "indebtedness",
    "future_growth": "future_growth",
    "health_index": "health",
    "happiness_index": "happiness",
}
_hl_node = df_node_scores[
    (df_node_scores["year"] == TARGET_END_YEAR)
    & df_node_scores["country_code"].isin(DALIO_35)
    & df_node_scores["node_path"].isin(HEADLINE_GAUGES)
].assign(gauge=lambda d: d["node_path"].map(HEADLINE_GAUGES))
_hl_eq = df_empire_quality[
    (df_empire_quality["year"] == TARGET_END_YEAR)
    & df_empire_quality["country_code"].isin(DALIO_35)
].assign(gauge="empire_quality")
_hl = pd.concat([
    _hl_node[["country_code", "gauge", "score"]],
    _hl_eq[["country_code", "gauge", "score"]],
], ignore_index=True)
print(f"Headline gauge percentile ranks (0-100) at {TARGET_END_YEAR} (Dalio-35):")
display(
    _hl.pivot(index="country_code", columns="gauge", values="score")
    [["empire_total", "empire_quality", "productivity", "indebtedness", "future_growth", "health", "happiness"]]
    .sort_values("empire_total", ascending=False)
    .round(0)
)
```

Empire Score Quality-only computed over 6 intensity-enabled determinants (reserve_currency is ResT-only; competitiveness excluded; single Z-score spine).
Headline gauge percentile ranks (0-100) at 2026 (Dalio-35):

```csv
gauge.country_code,empire_total,empire_quality,productivity,indebtedness,future_growth,health,happiness
USA,100.0,98.0,20.0,2.0,8.0,81.0,78.0
CHN,100.0,84.0,78.0,28.0,53.0,77.0,58.0
GBR,99.0,92.0,20.0,3.0,11.0,89.0,81.0
JPN,99.0,95.0,52.0,0.0,9.0,99.0,43.0
DEU,98.0,93.0,18.0,23.0,15.0,87.0,83.0
FRA,98.0,89.0,10.0,0.0,1.0,88.0,63.0
IND,97.0,58.0,98.0,54.0,84.0,33.0,12.0
CAN,97.0,94.0,27.0,10.0,21.0,94.0,85.0
ITA,96.0,82.0,3.0,1.0,0.0,95.0,83.0
KOR,96.0,99.0,60.0,82.0,55.0,96.0,30.0
AUS,95.0,94.0,23.0,38.0,32.0,98.0,84.0
ESP,95.0,86.0,5.0,5.0,3.0,95.0,76.0
NLD,94.0,93.0,15.0,15.0,14.0,90.0,94.0
CHE,94.0,99.0,30.0,57.0,35.0,100.0,86.0
SGP,93.0,100.0,52.0,6.0,27.0,99.0,82.0
RUS,93.0,78.0,32.0,100.0,62.0,60.0,31.0
BEL,92.0,89.0,12.0,1.0,2.0,93.0,74.0
SAU,91.0,88.0,59.0,99.0,76.0,69.0,93.0
SWE,91.0,93.0,39.0,59.0,43.0,97.0,91.0
TUR,90.0,76.0,40.0,100.0,70.0,66.0,37.0
BRA,89.0,61.0,16.0,47.0,23.0,63.0,81.0
POL,89.0,85.0,20.0,69.0,30.0,80.0,72.0
NOR,88.0,98.0,13.0,97.0,40.0,98.0,92.0
ARE,87.0,91.0,87.0,73.0,78.0,83.0,93.0
MEX,87.0,50.0,26.0,94.0,51.0,52.0,89.0
IDN,85.0,36.0,83.0,99.0,90.0,36.0,52.0
THA,84.0,68.0,58.0,42.0,44.0,61.0,62.0
GRC,83.0,87.0,14.0,3.0,3.0,85.0,48.0
ZAF,82.0,67.0,54.0,43.0,54.0,27.0,21.0
CZE,81.0,78.0,22.0,87.0,39.0,85.0,79.0
CHL,81.0,79.0,44.0,74.0,47.0,80.0,65.0
PRT,80.0,75.0,7.0,6.0,5.0,88.0,49.0
HUN,78.0,80.0,11.0,23.0,13.0,78.0,36.0
ARG,77.0,53.0,19.0,77.0,40.0,71.0,67.0
COL,76.0,49.0,41.0,78.0,52.0,49.0,60.0
```

```python
# 7a. [qa / audit] Appendix Audit Ledger, Unified Tree Spec & Diagnostic QA Reports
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

PRUNED_GAP_PROVENANCE = {
    2: ("gap", "PROPRIETARY"),
    3: ("skipped", "OWNER_SKIP"),
    4: ("gap", "OWNER_SKIP"),
    6: ("gap", "PROPRIETARY"),
    7: ("gap", "NO_PUBLIC_ROUTE"),
    10: ("skipped", "OWNER_SKIP"),
    11: ("gap", "MANUAL_DOWNLOAD"),
    12: ("dropped", "DISCONTINUED"),
    14: ("gap", "HEAVY"),
    19: ("dropped", "DISCONTINUED"),
    21: ("skipped", "OWNER_SKIP"),
    22: ("skipped", "OWNER_SKIP"),
    23: ("gap", "HEAVY"),
    26: ("gap", "DISCONTINUED"),
    34: ("gap", "NO_PUBLIC_ROUTE"),
    37: ("gap", "DISCONTINUED"),
    44: ("dropped", "DISCONTINUED"),
    45: ("gap", "HEAVY"),
    47: ("dropped", "DISCONTINUED"),
    51: ("skipped", "CONSTRUCT_REPLACED"),
    55: ("dropped", "DISCONTINUED"),
    56: ("dropped", "DISCONTINUED"),
    57: ("skipped", "OWNER_SKIP"),
    62: ("gap", "DISCONTINUED"),
    "WVS": ("gap", "MANUAL_DOWNLOAD"),
    "GEM": ("gap", "MANUAL_DOWNLOAD"),
    "GFCI": ("gap", "NO_PUBLIC_ROUTE"),
    "VACATION": ("gap", "NO_PUBLIC_ROUTE"),
    "WAGE": ("dropped", "NO_PUBLIC_ROUTE"),
    "RATING": ("gap", "PROPRIETARY"),
    "DEBT_FOR": ("gap", "NO_PUBLIC_ROUTE"),
    "VC": ("gap", "PROPRIETARY"),
    "INFRA": ("gap", "PROPRIETARY"),
    "ILO_CB": ("dropped", "DISCONTINUED"),
    "ILO_MINW": ("dropped", "LOW_COVERAGE"),
    "COVID": ("dropped", "DISCONTINUED"),
    "GFP": ("gap", "OWNER_SKIP"),
    "W13": ("skipped", "CONSTRUCT_REPLACED"),
}
if not REMEDIATION_FLAGS.get("include_oecd_retire", False):
    PRUNED_GAP_PROVENANCE["RETIRE"] = ("dropped", "LOW_COVERAGE")
if not REMEDIATION_FLAGS.get("innovation_include_tlds", True):
    PRUNED_GAP_PROVENANCE[64] = ("skipped", "CONSTRUCT_REPLACED")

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

# --- Summarize per-year S-3 resolution table across YEAR_FLOOR..TARGET_END_YEAR ---
_TIER_STATUS = {"exact": "live", "substitute_source": "substitute", "proxy_concept": "proxy"}
_TIER_ORDER = {"exact": 0, "substitute_source": 1, "proxy_concept": 2}

def _summarize_resolution(df_res):
    sum_rows = []
    for (g_name, lp, cname), grp in df_res.groupby(["gauge", "leaf_path", "component"], sort=False):
        grp_s = grp.sort_values("year")
        live_g = grp_s[grp_s["state"] == "live"]
        last_row = grp_s.iloc[-1]
        if not live_g.empty:
            best_recent = live_g.iloc[-1]
            codes_used = ", ".join(dict.fromkeys(live_g["resolved_code"].tolist()))
            live_yrs = live_g["year"].astype(int).tolist()
            span = f"{min(live_yrs)}..{max(live_yrs)}" if len(live_yrs) > 1 else str(live_yrs[0])
            best_tier = min(live_g["resolved_tier"].tolist(), key=lambda t: _TIER_ORDER.get(t, 99))
            st = "live"
            rsn = "" if last_row["state"] == "live" else f"inactive_in_{int(last_row['year'])}:{last_row['reason']}"
        else:
            codes_used = ""
            span = ""
            best_tier = ""
            st = last_row["state"]
            rsn = last_row["reason"]
            best_recent = last_row
        sum_rows.append({
            "gauge": g_name,
            "leaf_path": lp,
            "component": cname,
            "kind": last_row.get("kind", ""),
            "nominal_weight": float(last_row["nominal_weight"]),
            "n_years_live": int(len(live_g)),
            "live_span": span,
            "codes_used": codes_used,
            "resolved_code": best_recent["resolved_code"],
            "resolved_tier": best_tier,
            "latest_year_state": last_row["state"],
            "state": st,
            "reason": rsn,
            "rejected": last_row["rejected"],
        })
    return pd.DataFrame(sum_rows)

df_resolution_summary = _summarize_resolution(df_resolution)

# --- Audit Ledger ---
_res_lookup = df_resolution_summary.set_index(["leaf_path", "component"]).to_dict("index")
_cov_stats = df_master[~df_master["is_projection"]].groupby("indicator_code").agg(
    n=("country_code", "nunique"), last=("year", "max")
)
_consumers = defaultdict(list)
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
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
                used_codes = sorted({c.strip() for r in live_items for c in r["codes_used"].split(",") if c.strip()})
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

def show(title, df, n=999):
    print(f"=== {title} ({len(df)} rows) ===")
    display(df.head(n) if n else df)

df_ledger = build_ledger()
assert not (df_ledger["reason"] == "NO_CONSUMER").any(), f"Unclassified NO_CONSUMER items: {df_ledger.loc[df_ledger['reason'] == 'NO_CONSUMER', 'id'].tolist()}"
print("Ledger status counts:", df_ledger["status"].value_counts().to_dict())
print("Ledger reasons:", df_ledger.loc[df_ledger["reason"] != "", "reason"].value_counts().to_dict())
show("Appendix ledger: non-live / unmapped items", df_ledger[df_ledger["status"].isin(["gap", "dropped", "skipped"])], None)

wide_map = {code: g.set_index(["year", "country_code"])["value"] for code, g in df_master.groupby("indicator_code")}
code_leaf_map = defaultdict(list)
for _lp, _comps, _ in iter_leaves(RAY_DALIO_GAUGE_TREES):
    if isinstance(_comps, list):
        for _c in _comps:
            for _a in _c["alts"]:
                code_leaf_map[_a.code].append(_lp)

def _gauge(leaf_path):
    p = leaf_path.split("/")
    return p[1] if p[0] == "strength_determinants" else p[0]

# 1. Series health exceptions (S-2)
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

_unassigned_bready = (df_health["gauge"] == "unassigned") & df_health["indicator_code"].str.startswith("IC.BRE.")
_health_exc = df_health[(df_health["flagged"] | df_health["degenerate"]) & ~_unassigned_bready]
print(
    f"S-2 Series health: {int((~df_health['flagged']).sum())}/{len(df_health)} pass | "
    f"{int(df_health['flagged'].sum())} flagged ({int(_unassigned_bready.sum())} unassigned IC.BRE.* omitted) | "
    f"{int(df_health['degenerate'].sum())} degenerate"
)
show("Series health exceptions (flagged or degenerate)", _health_exc, None)

# 2. Dead candidates check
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
if df_alt_cov["dead"].any():
    show("Dead candidates (in live tree, 0 rows)", df_alt_cov[df_alt_cov["dead"]], None)
else:
    print("OK: 0 dead candidates in live tree.")

# 3. Unified tree specification & per-year S-3 resolution
eff_rows = []
for _lp, _node, _lw in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES):
    for _c in _node["components"]:
        eff_prov = "appendix" if (_node.get("provenance") == "appendix" and _c["basis"] == "appendix") else "heuristic"
        eff_rows.append({
            "gauge": _gauge(_lp), "leaf_path": _lp, "component": _c["name"], "kind": _c.get("kind", ""),
            "basis": _c["basis"], "page": _c["page"], "cites": _c["cites"],
            "effective_weight": _lw * _c["weight"],
            "effective_provenance": eff_prov,
            "alts": " > ".join(f"{a.code}[{a.tier[:3]},{a.direction:+d}]" for a in _c["alts"]),
        })
df_eff = pd.DataFrame(eff_rows)
df_tree_spec = df_eff[
    ["gauge", "leaf_path", "component", "kind", "basis", "page", "cites",
     "effective_weight", "effective_provenance", "alts"]
].merge(
    df_resolution_summary[
        ["gauge", "leaf_path", "component", "nominal_weight", "n_years_live", "live_span",
         "codes_used", "resolved_code", "resolved_tier", "latest_year_state", "state", "reason", "rejected"]
    ],
    on=["gauge", "leaf_path", "component"],
    how="left",
)
show("Unified tree specification & per-year S-3 resolution", df_tree_spec, None)

# 4. Deduplicated low-agreement alternative pairs (direction-signed)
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
df_agree_uniq = (
    df_agreement.groupby(["alt_1", "alt_2"], as_index=False, sort=False)
    .agg(
        leaves=("leaf_path", lambda s: ", ".join(dict.fromkeys(s))),
        overlap=("overlap", "first"),
        target_overlap=("target_overlap", "first"),
        spearman_global=("spearman_global", "first"),
        spearman_target=("spearman_target", "first"),
    )
)
df_agree_low = df_agree_uniq[(df_agree_uniq["spearman_global"] < 0.70) | (df_agree_uniq["spearman_target"] < 0.70)]
show(f"Low-agreement alternative pairs (<0.70 of {len(df_agree_uniq)} unique pairs)", df_agree_low, None)
```

Ledger status counts: {'live': 57, 'gap': 21, 'substitute': 16, 'skipped': 8, 'dropped': 4}
Ledger reasons: {'OWNER_SKIP': 7, 'NO_PUBLIC_ROUTE': 6, 'DISCONTINUED': 6, 'PROPRIETARY': 5, 'MANUAL_DOWNLOAD': 3, 'HEAVY': 3, 'CONSTRUCT_REPLACED': 3}
=== Appendix ledger: non-live / unmapped items (33 rows) ===

```csv
,id,indicator,source,page,components,codes_with_data,n_countries,latest_year,status,reason
1,2,Aerospace and defense sector returns,Thomson Reuters,183,0,,0,NaN,gap,PROPRIETARY
2,3,"Agriculture, forestry, fishing value added",WDI,183,0,,0,NaN,skipped,OWNER_SKIP
3,4,"AI: new companies, patents, citations",CSET,183,0,,0,NaN,gap,OWNER_SKIP
5,6,Bloomberg Innovation Index,Bloomberg,183,0,,0,NaN,gap,PROPRIETARY
6,7,Book titles per capita,CLIO Infra,183,0,,0,NaN,gap,NO_PUBLIC_ROUTE
9,10,CO2 emissions,CLIO Infra,183,0,,0,NaN,skipped,OWNER_SKIP
10,11,Conflict intensity and count per capita,Cline Center,183,0,,0,NaN,gap,MANUAL_DOWNLOAD
13,14,"Discontent, populism, conflict terms in media",GDELT,183,0,,0,NaN,gap,HEAVY
20,21,Google searches for political conflict terms,Google Trends,183,0,,0,NaN,skipped,OWNER_SKIP
21,22,Google searches indicating discontent,Google Trends,183,0,,0,NaN,skipped,OWNER_SKIP
22,23,"Government disapproval, verbal opposition in news",GDELT,183,0,,0,NaN,gap,HEAVY
25,26,Historical technology adoption,NBER CHAT,183,0,,0,NaN,gap,DISCONTINUED
33,34,Metals and ores production,CLIO Infra,183,0,,0,NaN,gap,NO_PUBLIC_ROUTE
36,37,Numeracy,CLIO Infra,184,0,,0,NaN,gap,DISCONTINUED
44,45,Protest intensity index,GDELT,184,0,,0,NaN,gap,HEAVY
46,47,Rail lines opened and rail cargo,NBER CHAT,184,0,,0,NaN,dropped,DISCONTINUED
50,51,Rigorous and impartial government score,V-Dem,184,0,,0,NaN,skipped,CONSTRUCT_REPLACED
56,57,Tariff rate,World Bank,184,0,,0,NaN,skipped,OWNER_SKIP
61,62,Universities founded,CLIO Infra,184,0,,0,NaN,gap,DISCONTINUED
63,64,Number of new major websites,WIPO GII,184,0,,0,NaN,skipped,CONSTRUCT_REPLACED
64,WVS,World Values Survey items (8),World Values Survey,177,0,,0,NaN,gap,MANUAL_DOWNLOAD
65,GEM,GEM fear of failure & entrepreneurship,GEM,179,0,,0,NaN,gap,MANUAL_DOWNLOAD
66,GFCI,Financial Center Index,Z/Yen,132,0,,0,NaN,gap,NO_PUBLIC_ROUTE
67,VACATION,Vacation days,ILO / National,181,0,,0,NaN,gap,NO_PUBLIC_ROUTE
70,WAGE,Wages by education cohort,ILO / OECD,162,0,,0,NaN,dropped,NO_PUBLIC_ROUTE
71,RATING,Sovereign credit rating,Rating agencies,133,0,,0,NaN,gap,PROPRIETARY
72,DEBT_FOR,Foreign-held debt share,IMF / National,133,0,,0,NaN,gap,NO_PUBLIC_ROUTE
73,VC,Venture capital funding,VentureSource,132,0,,0,NaN,gap,PROPRIETARY
74,INFRA,Infrastructure quality index,WEF,132,0,,0,NaN,gap,PROPRIETARY
78,ILO_CB,Collective bargaining coverage,ILO,181,0,,0,NaN,dropped,DISCONTINUED
82,COVID,COVID outcomes (acts of nature),OWID,133,0,,0,NaN,dropped,DISCONTINUED
84,GFP,Global Firepower Index,Global Firepower,132,0,,0,NaN,gap,OWNER_SKIP
97,W13,WEF: favoritism in govt decisions,V-Dem,171,0,,0,NaN,skipped,CONSTRUCT_REPLACED
```

S-2 Series health: 219/274 pass | 55 flagged (30 unassigned IC.BRE.* omitted) | 0 degenerate
=== Series health exceptions (flagged or degenerate) (25 rows) ===

```csv
,gauge,indicator_code,source,n_eligible,n_countries,eligible_cov_%,weighted_cov_%,weighted_recent_%,latest_actual_year,rankable_recent,flagged,screen_reason,degenerate,has_projection
210,happiness_index,SH.STA.SUIC.P5,WB-WDI,250,185,74.0,91.96,0.00,2021,False,True,DISCONTINUED,False,False
81,indebtedness_gauge,GC.DOD.TOTL.GD.ZS,WB-WDI,250,87,34.8,50.79,48.26,2024,True,True,LOW_COVERAGE,False,False
153,infrastructure_and_investment,IS.SHP.GCNW.XQ,WB-WDI,250,169,67.6,90.09,0.00,2021,False,True,DISCONTINUED,False,False
88,productivity_gauge,HD.HCI.EYRS,WB-HCI,250,174,69.6,93.03,0.00,2020,False,True,DISCONTINUED,False,False
89,productivity_gauge,HD.HCI.HLOS,WB-HCI,250,174,69.6,93.03,0.00,2020,False,True,DISCONTINUED,False,False
4,productivity_gauge,BAR.SCHL.25UP,WB-EDSTATS,250,144,57.6,93.01,0.00,2010,False,True,DISCONTINUED,False,False
174,unassigned,NY.GDP.TOTL.RT.ZS,WB-WDI,250,213,85.2,97.62,0.00,2021,False,True,DISCONTINUED,False,False
49,unassigned,DERIVED.PER_CAPITA.MS.MIL.TOTL.P1,DERIVED,250,172,68.8,91.46,0.00,2020,False,True,DISCONTINUED,False,False
160,unassigned,MS.MIL.TOTL.P1,WB-WDI,250,172,68.8,91.46,0.00,2020,False,True,DISCONTINUED,False,False
155,unassigned,LO.PISA.MAT,WB-EDSTATS,250,84,33.6,91.11,0.00,2018,False,True,DISCONTINUED,False,False
156,unassigned,LO.PISA.REA,WB-EDSTATS,250,84,33.6,91.11,0.00,2018,False,True,DISCONTINUED,False,False
157,unassigned,LO.PISA.SCI,WB-EDSTATS,250,84,33.6,91.11,0.00,2018,False,True,DISCONTINUED,False,False
124,unassigned,ILO.COLLECTIVE_BARGAINING_COVERAGE,ILO,250,99,39.6,89.31,0.00,2020,False,True,DISCONTINUED,False,False
151,unassigned,IS.RRS.GOOD.MT.K6,WB-WDI,250,110,44.0,87.82,0.00,2021,False,True,DISCONTINUED,False,False
152,unassigned,IS.RRS.TOTL.KM,WB-WDI,250,112,44.8,84.47,0.00,2021,False,True,DISCONTINUED,False,False
77,unassigned,FR.INR.LEND,WB-WDI,250,147,58.8,68.39,21.34,2025,True,True,LOW_COVERAGE,False,False
78,unassigned,FR.INR.RINR,WB-WDI,250,147,58.8,68.39,21.34,2025,True,True,LOW_COVERAGE,False,False
35,unassigned,DERIVED.MFS_REAL_RATE,DERIVED,250,144,57.6,64.35,47.21,2026,True,True,LOW_COVERAGE,False,False
8,unassigned,BIS.FX_TURNOVER_SHARE,BIS,250,36,14.4,62.77,62.77,2025,True,True,LOW_COVERAGE,False,False
137,unassigned,IMF.MFS_IR_LENDING_RATE,IMF-MFS_IR,250,133,53.2,53.61,17.67,2026,True,True,LOW_COVERAGE,False,False
138,unassigned,IMF.MFS_IR_MONEY_MARKET_RATE,IMF-MFS_IR,250,89,35.6,52.28,10.73,2026,True,True,LOW_COVERAGE,False,False
139,unassigned,IMF.MFS_IR_POLICY_RATE,IMF-MFS_IR,250,82,32.8,46.69,43.77,2026,True,True,LOW_COVERAGE,False,False
130,unassigned,IMF.COFER_SHARE,IMF-COFER,250,7,2.8,42.98,42.98,2026,False,True,LOW_COVERAGE,False,False
66,unassigned,DT.DOD.DECT.GN.ZS,WB-WDI,250,122,48.8,8.16,8.16,2025,True,True,LOW_COVERAGE,False,False
67,unassigned,DT.TDS.DECT.EX.ZS,WB-WDI,250,121,48.4,8.16,8.15,2025,True,True,LOW_COVERAGE,False,False
```

OK: 0 dead candidates in live tree.
=== Unified tree specification & per-year S-3 resolution (142 rows) ===

```csv
,gauge,leaf_path,component,kind,basis,page,cites,effective_weight,effective_provenance,alts,nominal_weight,n_years_live,live_span,codes_used,resolved_code,resolved_tier,latest_year_state,state,reason,rejected
0,health_index,health_index,life_expectancy,,appendix,136,[W01],0.300000,appendix,"SP.DYN.LE00.IN[exa,+1]",0.300000,27,2000..2026,SP.DYN.LE00.IN,SP.DYN.LE00.IN,exact,live,live,,
1,health_index,health_index,food_insecurity,,appendix,136,[43],0.150000,appendix,"SN.ITK.DEFC.ZS[exa,-1] > SN.ITK.MSFI.ZS[pro,-1]",0.150000,26,2001..2026,SN.ITK.DEFC.ZS,SN.ITK.DEFC.ZS,exact,live,live,,
2,health_index,health_index,essential_health_services,,appendix,136,[1],0.150000,appendix,"SH.UHC.SRVS.CV.XD[sub,+1]",0.150000,27,2000..2026,SH.UHC.SRVS.CV.XD,SH.UHC.SRVS.CV.XD,substitute_source,live,live,,
3,health_index,health_index,child_mortality,,appendix,136,[8],0.100000,appendix,"SH.DYN.MORT[sub,-1]",0.100000,27,2000..2026,SH.DYN.MORT,SH.DYN.MORT,substitute_source,live,live,,
4,health_index,health_index,homicide,,appendix,136,[27],0.075000,appendix,"VC.IHR.PSRC.P5[sub,-1]",0.075000,27,2000..2026,VC.IHR.PSRC.P5,VC.IHR.PSRC.P5,substitute_source,live,live,,
5,health_index,health_index,displaced_population,,appendix,136,[41],0.075000,appendix,"UNHCR.DISPLACED_PCT_POP[sub,-1]",0.075000,27,2000..2026,UNHCR.DISPLACED_PCT_POP,UNHCR.DISPLACED_PCT_POP,substitute_source,live,live,,
6,health_index,health_index,air_pollution,,appendix,136,[39],0.050000,appendix,"EN.ATM.PM25.MC.M3[sub,-1]",0.050000,27,2000..2026,EN.ATM.PM25.MC.M3,EN.ATM.PM25.MC.M3,substitute_source,live,live,,
7,health_index,health_index,safely_managed_drinking_water,,appendix,136,[42],0.050000,appendix,"SH.H2O.SMDW.ZS[exa,+1] > SH.H2O.BASW.ZS[pro,+1]",0.050000,27,2000..2026,SH.H2O.SMDW.ZS,SH.H2O.SMDW.ZS,exact,live,live,,
8,health_index,health_index,basic_sanitation,,appendix,136,[W02],0.050000,appendix,"SH.STA.BASS.ZS[exa,+1] > SH.STA.SMSS.ZS[pro,+1]",0.050000,27,2000..2026,SH.STA.BASS.ZS,SH.STA.BASS.ZS,exact,live,live,,
9,happiness_index,happiness_index,life_satisfaction,,appendix,136,"[WHR_AFF, W03]",0.450000,appendix,"WHR.LIFE_LADDER[exa,+1] > WHR.CANTRIL_LADDER[sub,+1]",0.450000,16,2011..2026,WHR.LIFE_LADDER,WHR.LIFE_LADDER,exact,live,live,,
10,happiness_index,happiness_index,share_reported_happy,,appendix,136,[WHR_AFF],0.450000,appendix,"OWID.HAPPY[sub,+1]",0.450000,22,2004..2025,OWID.HAPPY,OWID.HAPPY,substitute_source,inactive,live,inactive_in_2026:LT_MIN_CS(30),OWID.HAPPY:LT_MIN_CS(0<30)
11,happiness_index,happiness_index,suicide_rate,,appendix,136,[56],0.100000,appendix,"WHO.SUICIDE_RATE[exa,-1] > SH.STA.SUIC.P5[sub,-1]",0.100000,27,2000..2026,WHO.SUICIDE_RATE,WHO.SUICIDE_RATE,exact,live,live,,
12,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj,quality,,appendix_concept,162,[29],0.087500,heuristic,"DERIVED.PISA_MEAN[exa,+1] > HD.HCI.HLOS[pro,+1] > UIS.CR3[pro,+1]",0.500000,27,2000..2026,DERIVED.PISA_MEAN,DERIVED.PISA_MEAN,exact,live,live,,
13,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj,attainment,,appendix,162,[16],0.087500,heuristic,"BAR.SCHL.25UP[exa,+1] > HDR.MYS[sub,+1] > HDR.EYS[pro,+1] > HD.HCI.EYRS[pro,+1] > SE.TER.CUAT.BA.ZS[pro,+1]",0.500000,27,2000..2026,HDR.MYS,HDR.MYS,substitute_source,live,live,,BAR.SCHL.25UP:DISCONTINUED
14,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj,output_per_worker,,appendix,165,[48],0.175000,heuristic,"PWT.RGDPO_PER_WORKER[exa,+1] > SL.GDP.PCAP.EM.KD[sub,+1]",1.000000,27,2000..2026,PWT.RGDPO_PER_WORKER,PWT.RGDPO_PER_WORKER,exact,live,live,,
15,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/working_hard,avg_hours,,appendix,158,[28],0.116667,appendix,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEKLY_TOTAL[sub,+1] > DERIVED.PWT_HOURS_WEEKLY[pro,+1] > OECD.HOURS_WEEKLY[pro,+1]",0.666667,27,2000..2026,ILO.HOURS_WEEKLY_MALE,ILO.HOURS_WEEKLY_MALE,exact,live,live,,
16,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/working_hard,dependency_ratio_10y_fwd_change,,appendix,158,[W04],0.058333,appendix,"DERIVED.DEPENDENCY_RATIO_CHG_FWD10[exa,-1]",0.333333,27,2000..2026,DERIVED.DEPENDENCY_RATIO_CHG_FWD10,DERIVED.DEPENDENCY_RATIO_CHG_FWD10,exact,live,live,,
17,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,investment_pct_gdp,,appendix,158,[W05],0.030824,appendix,"NE.GDI.FTOT.ZS[exa,+1] > IMF.NID_NGDP[pro,+1] > NE.GDI.TOTL.ZS[pro,+1]",0.176136,27,2000..2026,NE.GDI.FTOT.ZS,NE.GDI.FTOT.ZS,exact,live,live,,
18,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,household_savings_rate,,appendix,158,[OECD_SAV],0.030824,appendix,"NY.GNS.ICTR.ZS[exa,+1] > IMF.NGSD_NGDP[sub,+1] > NY.GDS.TOTL.ZS[pro,+1] > OECD.HH_SAVINGS_RATE[pro,+1]",0.176136,27,2000..2026,NY.GNS.ICTR.ZS,NY.GNS.ICTR.ZS,exact,live,live,,
19,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,capital_productivity,,appendix,158,[W08],0.030824,appendix,"DERIVED.CAPITAL_PRODUCTIVITY[exa,+1]",0.176136,20,2007..2026,DERIVED.CAPITAL_PRODUCTIVITY,DERIVED.CAPITAL_PRODUCTIVITY,exact,live,live,,
20,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,capital_stock_growth,,appendix,158,[W09],0.030824,appendix,"PWT.RKNA_GROWTH[exa,+1]",0.176136,26,2001..2026,PWT.RKNA_GROWTH,PWT.RKNA_GROWTH,exact,live,live,,
21,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,income_volatility,,appendix,158,"[49, W06]",0.025852,appendix,"DERIVED.GDP_GROWTH_VOL10[exa,+1]",0.147727,20,2007..2026,DERIVED.GDP_GROWTH_VOL10,DERIVED.GDP_GROWTH_VOL10,exact,live,live,,
22,productivity_gauge,productivity_gauge/what_you_pay_vs_what_you_get/investing,inflation_volatility,,appendix,158,[W07],0.025852,appendix,"DERIVED.INFLATION_VOL10[exa,-1]",0.147727,20,2007..2026,DERIVED.INFLATION_VOL10,DERIVED.INFLATION_VOL10,exact,live,live,,
23,productivity_gauge,productivity_gauge/culture/corruption,transparency_index,,appendix,171,[W10],0.025000,appendix,"TI.CPI[exa,+1] > CC.EST[pro,+1]",0.500000,27,2000..2026,"CC.EST, TI.CPI",TI.CPI,exact,live,live,,
24,productivity_gauge,productivity_gauge/culture/corruption,exec_corruption,,appendix_concept,171,"[46, W11]",0.012500,heuristic,"WJP.2_1[sub,+1]",0.250000,8,2019..2026,WJP.2_1,WJP.2_1,substitute_source,live,live,,
25,productivity_gauge,productivity_gauge/culture/corruption,legis_corruption,,appendix_concept,171,"[46, W12]",0.012500,heuristic,"WJP.2_4[sub,+1]",0.250000,8,2019..2026,WJP.2_4,WJP.2_4,substitute_source,live,live,,
26,productivity_gauge,productivity_gauge/culture/bureaucracy,policy_stability_reg,,appendix_concept,173,[W14],0.025000,heuristic,"WIPO.IN.1.3.1[exa,+1] > RQ.EST[pro,+1]",0.500000,27,2000..2026,"RQ.EST, WIPO.IN.1.3.1",WIPO.IN.1.3.1,exact,live,live,,
27,productivity_gauge,productivity_gauge/culture/bureaucracy,admin_efficiency,,appendix_concept,173,"[12, 55, W14]",0.025000,heuristic,"WJP.6_3[sub,+1] > GE.EST[pro,+1]",0.500000,27,2000..2026,"GE.EST, WJP.6_3",WJP.6_3,substitute_source,live,live,,
28,productivity_gauge,productivity_gauge/culture/rule_of_law,legal_predictability,,appendix_concept,175,"[19, 44, W16]",0.016667,heuristic,"WIPO.IN.1.3.1[exa,+1] > RL.EST[pro,+1]",0.333333,27,2000..2026,"RL.EST, WIPO.IN.1.3.1",WIPO.IN.1.3.1,exact,live,live,,
29,productivity_gauge,productivity_gauge/culture/rule_of_law,admin_justice_delay,,appendix,175,"[61, W15]",0.016667,appendix,"WJP.6_3[sub,+1]",0.333333,8,2019..2026,WJP.6_3,WJP.6_3,substitute_source,live,live,,
30,productivity_gauge,productivity_gauge/culture/rule_of_law,civil_justice_delay,,appendix,175,"[61, W15]",0.016667,appendix,"WJP.7_5[sub,+1]",0.333333,8,2019..2026,WJP.7_5,WJP.7_5,substitute_source,live,live,,
31,productivity_gauge,productivity_gauge/culture/savoring_life_vs_achieving,avg_hours_savoring,,appendix,177,[28],0.025000,appendix,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEKLY_TOTAL[sub,+1] > DERIVED.PWT_HOURS_WEEKLY[pro,+1] > OECD.HOURS_WEEKLY[pro,+1]",0.500000,27,2000..2026,ILO.HOURS_WEEKLY_MALE,ILO.HOURS_WEEKLY_MALE,exact,live,live,,
32,productivity_gauge,productivity_gauge/culture/savoring_life_vs_achieving,male_lfpr_savoring,,appendix,177,[33],0.025000,appendix,"SL.TLF.CACT.MA.ZS[sub,+1]",0.500000,27,2000..2026,SL.TLF.CACT.MA.ZS,SL.TLF.CACT.MA.ZS,substitute_source,live,live,,
33,productivity_gauge,productivity_gauge/culture/innovation,inputs_rd_spend,,appendix,179,[24],0.012500,appendix,"GB.XPD.RSDV.GD.ZS[sub,+1]",0.250000,27,2000..2026,GB.XPD.RSDV.GD.ZS,GB.XPD.RSDV.GD.ZS,substitute_source,live,live,,
34,productivity_gauge,productivity_gauge/culture/innovation,inputs_researchers,,appendix,179,[W17],0.012500,appendix,"SP.POP.SCIE.RD.P6[exa,+1]",0.250000,27,2000..2026,SP.POP.SCIE.RD.P6,SP.POP.SCIE.RD.P6,exact,live,live,,
35,productivity_gauge,productivity_gauge/culture/innovation,outputs_patents,,appendix,179,"[36, 40]",0.007143,appendix,"DERIVED.PER_CAPITA.IP.PAT.RESD[exa,+1]",0.142857,27,2000..2026,DERIVED.PER_CAPITA.IP.PAT.RESD,DERIVED.PER_CAPITA.IP.PAT.RESD,exact,live,live,,
36,productivity_gauge,productivity_gauge/culture/innovation,outputs_royalties,,appendix,179,[52],0.007143,appendix,"DERIVED.ROYL_PAY_PCT_GDP[exa,+1] > DERIVED.ROYL_REC_PCT_GDP[pro,+1]",0.142857,27,2000..2026,DERIVED.ROYL_PAY_PCT_GDP,DERIVED.ROYL_PAY_PCT_GDP,exact,live,live,,
37,productivity_gauge,productivity_gauge/culture/innovation,outputs_new_businesses,,appendix,179,[63],0.003571,appendix,"DERIVED.PER_CAPITA.IC_BUS_NREG[sub,+1]",0.071429,21,2006..2026,DERIVED.PER_CAPITA.IC_BUS_NREG,DERIVED.PER_CAPITA.IC_BUS_NREG,substitute_source,live,live,,
38,productivity_gauge,productivity_gauge/culture/innovation,outputs_pct_creating_businesses,,appendix,179,[63],0.003571,appendix,"IC.BUS.NDNS.ZS[pro,+1]",0.071429,21,2006..2026,IC.BUS.NDNS.ZS,IC.BUS.NDNS.ZS,proxy_concept,live,live,,
39,productivity_gauge,productivity_gauge/culture/innovation,outputs_trademarks,,appendix,179,[W18],0.003571,appendix,"DERIVED.PER_CAPITA.IP_TMK_RSCT[exa,+1]",0.071429,23,2004..2026,DERIVED.PER_CAPITA.IP_TMK_RSCT,DERIVED.PER_CAPITA.IP_TMK_RSCT,exact,live,live,,
40,productivity_gauge,productivity_gauge/culture/self_sufficiency,hard_work_hours,,appendix,181,[28],0.013636,appendix,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEKLY_TOTAL[sub,+1] > DERIVED.PWT_HOURS_WEEKLY[pro,+1] > OECD.HOURS_WEEKLY[pro,+1]",0.272727,27,2000..2026,ILO.HOURS_WEEKLY_MALE,ILO.HOURS_WEEKLY_MALE,exact,live,live,,
41,productivity_gauge,productivity_gauge/culture/self_sufficiency,hard_work_lfpr,,appendix,181,[33],0.004545,appendix,"SL.TLF.CACT.MA.ZS[exa,+1]",0.090909,27,2000..2026,SL.TLF.CACT.MA.ZS,SL.TLF.CACT.MA.ZS,exact,live,live,,
42,productivity_gauge,productivity_gauge/culture/self_sufficiency,gov_support_transfers,,appendix,181,[W19],0.006818,appendix,"GC.XPN.TRFT.ZS[exa,-1]",0.136364,27,2000..2026,GC.XPN.TRFT.ZS,GC.XPN.TRFT.ZS,exact,live,live,,
43,productivity_gauge,productivity_gauge/culture/self_sufficiency,gov_support_outlays,,appendix,181,[W20],0.006818,appendix,"GC.XPN.TOTL.GD.ZS[exa,-1] > IMF.GGX_NGDP[sub,-1]",0.136364,27,2000..2026,GC.XPN.TOTL.GD.ZS,GC.XPN.TOTL.GD.ZS,exact,live,live,,
44,productivity_gauge,productivity_gauge/culture/self_sufficiency,rigidity_hiring_firing,,appendix,181,[EPL],0.004545,appendix,"OECD.EPL[exa,-1]",0.090909,19,2008..2026,OECD.EPL,OECD.EPL,exact,live,live,,
45,productivity_gauge,productivity_gauge/culture/self_sufficiency,hard_work_retire_age,,appendix,181,[RETIRE],0.004545,appendix,"OECD.EFFECTIVE_RETIREMENT_AGE[exa,+1]",0.090909,27,2000..2026,OECD.EFFECTIVE_RETIREMENT_AGE,OECD.EFFECTIVE_RETIREMENT_AGE,exact,live,live,,
46,productivity_gauge,productivity_gauge/culture/self_sufficiency,rigidity_min_wage,,appendix,181,[ILO_MINW],0.004545,appendix,"OECD.MIN_WAGE_RATIO[exa,-1]",0.090909,40,2007..2026,OECD.MIN_WAGE_RATIO,OECD.MIN_WAGE_RATIO,exact,live,live,,
47,productivity_gauge,productivity_gauge/culture/self_sufficiency,rigidity_min_wage,,appendix,181,[ILO_MINW],0.004545,appendix,"OECD.MIN_WAGE_RATIO[exa,-1]",0.090909,40,2007..2026,OECD.MIN_WAGE_RATIO,OECD.MIN_WAGE_RATIO,exact,live,live,,
48,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,gov_debt_gdp,,appendix_concept,133,[],0.150000,heuristic,"BIS.TC.G.PCT_GDP[exa,-1] > IMF.GGXWDG_NGDP[sub,-1] > GC.DOD.TOTL.GD.ZS[sub,-1]",0.200000,27,2000..2026,BIS.TC.G.PCT_GDP,BIS.TC.G.PCT_GDP,exact,live,live,,
49,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,private_debt_gdp,,appendix_concept,133,[],0.150000,heuristic,"BIS.TC.P.PCT_GDP[exa,-1] > BIS.TC.N.PCT_GDP[pro,-1] > FS.AST.PRVT.GD.ZS[pro,-1]",0.200000,27,2000..2026,BIS.TC.P.PCT_GDP,BIS.TC.P.PCT_GDP,exact,live,live,,
50,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,ext_debt_gdp,,appendix_concept,133,[],0.150000,heuristic,"DERIVED.QEDS_EXT_DEBT_PCT_GDP[exa,-1]",0.200000,24,2003..2026,DERIVED.QEDS_EXT_DEBT_PCT_GDP,DERIVED.QEDS_EXT_DEBT_PCT_GDP,exact,live,live,,
51,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,debt_rel_assets,,appendix_concept,133,[],0.150000,heuristic,"IMF.GGXWDN_NGDP[pro,-1]",0.200000,27,2000..2026,IMF.GGXWDN_NGDP,IMF.GGXWDN_NGDP,proxy_concept,live,live,,
52,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,budget_balance,,appendix_concept,133,[],0.075000,heuristic,"IMF.GGXCNL_NGDP[exa,+1] > GC.NLD.TOTL.GD.ZS[sub,+1]",0.100000,27,2000..2026,IMF.GGXCNL_NGDP,IMF.GGXCNL_NGDP,exact,live,live,,
53,indebtedness_gauge,indebtedness_gauge/debt_levels_and_flow,current_account,,appendix_concept,133,[],0.075000,heuristic,"IMF.BCA_NGDPD[exa,+1] > BN.CAB.XOKA.GD.ZS[sub,+1]",0.100000,27,2000..2026,IMF.BCA_NGDPD,IMF.BCA_NGDPD,exact,live,live,,
54,indebtedness_gauge,indebtedness_gauge/monetary_policy,unified_real_policy_rate,,appendix_concept,141,[],0.125000,heuristic,"DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND[exa,+1]",0.500000,27,2000..2026,DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND,DERIVED.UNIFIED_REAL_POLICY_RATE_NOLEND,exact,live,live,,
55,indebtedness_gauge,indebtedness_gauge/monetary_policy,gdp_growth_headroom,,appendix_concept,141,[],0.125000,heuristic,"NY.GDP.MKTP.KD.ZG[pro,+1]",0.500000,27,2000..2026,NY.GDP.MKTP.KD.ZG,NY.GDP.MKTP.KD.ZG,proxy_concept,live,live,,
56,future_growth,future_growth/working_age_growth,working_age_pop_10y_fwd_growth,,appendix,148,[W21],0.250000,appendix,"DERIVED.WORKING_AGE_GROWTH_FWD10[exa,+1]",1.000000,27,2000..2026,DERIVED.WORKING_AGE_GROWTH_FWD10,DERIVED.WORKING_AGE_GROWTH_FWD10,exact,live,live,,
57,economic_output,strength_determinants/economic_output,gdp_ppp,size,appendix_concept,132,[],0.119681,heuristic,"IMF.PPPGDP[exa,+1] > NY.GDP.MKTP.PP.KD[sub,+1]",0.750000,27,2000..2026,IMF.PPPGDP,IMF.PPPGDP,exact,live,live,,
58,economic_output,strength_determinants/economic_output,gdp_pc_ppp,intensity,appendix_concept,132,[],0.039894,heuristic,"IMF.PPPPC[exa,+1] > NY.GDP.PCAP.PP.KD[sub,+1]",0.250000,27,2000..2026,IMF.PPPPC,IMF.PPPPC,exact,live,live,,
59,financial_center,strength_determinants/financial_center,market_cap,size,appendix_concept,132,[],0.019149,heuristic,"CM.MKT.LCAP.CD[exa,+1]",0.120000,27,2000..2026,CM.MKT.LCAP.CD,CM.MKT.LCAP.CD,exact,live,live,,
60,financial_center,strength_determinants/financial_center,traded_value,size,appendix_concept,132,[],0.019149,heuristic,"CM.MKT.TRAD.CD[exa,+1]",0.120000,27,2000..2026,CM.MKT.TRAD.CD,CM.MKT.TRAD.CD,exact,live,live,,
61,financial_center,strength_determinants/financial_center,intl_debt_sec,size,appendix_concept,132,[BIS_FX],0.019149,heuristic,"BIS.DEBT_SEC.OUTSTANDING[exa,+1]",0.120000,27,2000..2026,BIS.DEBT_SEC.OUTSTANDING,BIS.DEBT_SEC.OUTSTANDING,exact,live,live,,
62,financial_center,strength_determinants/financial_center,banking_claims,size,appendix,132,[5],0.019149,heuristic,"BIS.LBS.CROSSBORDER_CLAIMS[exa,+1]",0.120000,25,2002..2026,BIS.LBS.CROSSBORDER_CLAIMS,BIS.LBS.CROSSBORDER_CLAIMS,exact,live,live,,
63,financial_center,strength_determinants/financial_center,fx_turnover,size,appendix,132,[38],0.019149,heuristic,"BIS.FX_TURNOVER_VALUE[exa,+1]",0.120000,26,2001..2026,BIS.FX_TURNOVER_VALUE,BIS.FX_TURNOVER_VALUE,exact,live,live,,
64,financial_center,strength_determinants/financial_center,market_cap_gdp,intensity,appendix_concept,132,[],0.025532,heuristic,"CM.MKT.LCAP.GD.ZS[exa,+1]",0.160000,27,2000..2026,CM.MKT.LCAP.GD.ZS,CM.MKT.LCAP.GD.ZS,exact,live,live,,
65,financial_center,strength_determinants/financial_center,turnover_ratio,intensity,appendix_concept,132,[],0.019149,heuristic,"CM.MKT.TRNR[exa,+1]",0.120000,27,2000..2026,CM.MKT.TRNR,CM.MKT.TRNR,exact,live,live,,
66,financial_center,strength_determinants/financial_center,intl_debt_sec_gdp,intensity,appendix_concept,135,[BIS_FX],0.006383,heuristic,"DERIVED.BIS_DEBT_SEC_PCT_GDP[exa,+1]",0.040000,27,2000..2026,DERIVED.BIS_DEBT_SEC_PCT_GDP,DERIVED.BIS_DEBT_SEC_PCT_GDP,exact,live,live,,
67,financial_center,strength_determinants/financial_center,banking_claims_gdp,intensity,appendix,135,[5],0.006383,heuristic,"DERIVED.BIS_CLAIMS_PCT_GDP[exa,+1]",0.040000,25,2002..2026,DERIVED.BIS_CLAIMS_PCT_GDP,DERIVED.BIS_CLAIMS_PCT_GDP,exact,live,live,,
68,financial_center,strength_determinants/financial_center,fx_turnover_gdp,intensity,appendix,135,[38],0.006383,heuristic,"DERIVED.BIS_FX_TURNOVER_PCT_GDP[exa,+1]",0.040000,26,2001..2026,DERIVED.BIS_FX_TURNOVER_PCT_GDP,DERIVED.BIS_FX_TURNOVER_PCT_GDP,exact,live,live,,
69,reserve_currency,strength_determinants/reserve_currency,cofer_share,,appendix_concept,133,[COFER],0.042553,heuristic,"DERIVED.RES_COFER_SHARE[exa,+1]",0.333333,27,2000..2026,DERIVED.RES_COFER_SHARE,DERIVED.RES_COFER_SHARE,exact,live,live,,
70,reserve_currency,strength_determinants/reserve_currency,fx_share,,appendix_concept,133,[BIS_FX],0.042553,heuristic,"DERIVED.RES_FX_SHARE[exa,+1]",0.333333,26,2001..2026,DERIVED.RES_FX_SHARE,DERIVED.RES_FX_SHARE,exact,live,live,,
71,reserve_currency,strength_determinants/reserve_currency,intl_debt_ccy_share,,appendix_concept,133,[BIS_FX],0.042553,heuristic,"DERIVED.RES_DEBT_SHARE[exa,+1]",0.333333,27,2000..2026,DERIVED.RES_DEBT_SHARE,DERIVED.RES_DEBT_SHARE,exact,live,live,,
72,military,strength_determinants/military,mil_spend_usd,size,appendix_concept,132,[],0.051064,heuristic,"MS.MIL.XPND.CD[exa,+1]",0.400000,27,2000..2026,MS.MIL.XPND.CD,MS.MIL.XPND.CD,exact,live,live,,
73,military,strength_determinants/military,mil_personnel,size,appendix_concept,132,[],0.025532,heuristic,"DERIVED.MIL_PERSONNEL_ACTIVE[sub,+1]",0.200000,27,2000..2026,DERIVED.MIL_PERSONNEL_ACTIVE,DERIVED.MIL_PERSONNEL_ACTIVE,substitute_source,live,live,,
74,military,strength_determinants/military,nuclear_stockpile,size,appendix,132,[35],0.019149,heuristic,"FAS.NUCLEAR_STOCKPILE[exa,+1]",0.150000,27,2000..2026,FAS.NUCLEAR_STOCKPILE,FAS.NUCLEAR_STOCKPILE,exact,live,live,,
75,military,strength_determinants/military,mil_spend_pc,intensity,appendix_concept,135,[],0.015957,heuristic,"DERIVED.PER_CAPITA.MS.MIL.XPND.CD[exa,+1]",0.125000,27,2000..2026,DERIVED.PER_CAPITA.MS.MIL.XPND.CD,DERIVED.PER_CAPITA.MS.MIL.XPND.CD,exact,live,live,,
76,military,strength_determinants/military,mil_personnel_pc,intensity,appendix_concept,135,[],0.015957,heuristic,"DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE[sub,+1]",0.125000,27,2000..2026,DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE,DERIVED.PER_CAPITA.MIL_PERSONNEL_ACTIVE,substitute_source,live,live,,
77,innovation_and_technology,strength_determinants/innovation_and_technology,patents_count,size,appendix,132,"[36, 40]",0.015957,heuristic,"IP.PAT.RESD[exa,+1]",0.125000,27,2000..2026,IP.PAT.RESD,IP.PAT.RESD,exact,live,live,,
78,innovation_and_technology,strength_determinants/innovation_and_technology,rd_spend_usd,size,appendix,132,[24],0.015957,heuristic,"DERIVED.ABS.RD_SPEND_USD[exa,+1]",0.125000,27,2000..2026,DERIVED.ABS.RD_SPEND_USD,DERIVED.ABS.RD_SPEND_USD,exact,live,live,,
79,innovation_and_technology,strength_determinants/innovation_and_technology,researchers_total,size,appendix_concept,132,[],0.015957,heuristic,"DERIVED.ABS.RESEARCHERS[exa,+1]",0.125000,27,2000..2026,DERIVED.ABS.RESEARCHERS,DERIVED.ABS.RESEARCHERS,exact,live,live,,
80,innovation_and_technology,strength_determinants/innovation_and_technology,royalties_received,size,appendix,132,[52],0.015957,heuristic,"BX.GSR.ROYL.CD[pro,+1]",0.125000,27,2000..2026,BX.GSR.ROYL.CD,BX.GSR.ROYL.CD,proxy_concept,live,live,,
81,innovation_and_technology,strength_determinants/innovation_and_technology,rd_spend_gdp,intensity,appendix,132,[24],0.015957,heuristic,"GB.XPD.RSDV.GD.ZS[exa,+1]",0.125000,27,2000..2026,GB.XPD.RSDV.GD.ZS,GB.XPD.RSDV.GD.ZS,exact,live,live,,
82,innovation_and_technology,strength_determinants/innovation_and_technology,researchers_per_capita,intensity,appendix_concept,132,[],0.015957,heuristic,"SP.POP.SCIE.RD.P6[exa,+1]",0.125000,27,2000..2026,SP.POP.SCIE.RD.P6,SP.POP.SCIE.RD.P6,exact,live,live,,
83,innovation_and_technology,strength_determinants/innovation_and_technology,patents_per_capita,intensity,appendix,135,"[36, 40]",0.015957,heuristic,"DERIVED.PER_CAPITA.IP.PAT.RESD[exa,+1]",0.125000,27,2000..2026,DERIVED.PER_CAPITA.IP.PAT.RESD,DERIVED.PER_CAPITA.IP.PAT.RESD,exact,live,live,,
84,innovation_and_technology,strength_determinants/innovation_and_technology,wipo_gii,intensity,appendix_concept,132,[WIPO_GII],0.015957,heuristic,"WIPO.GII_SCORE[exa,+1]",0.125000,5,2022..2026,WIPO.GII_SCORE,WIPO.GII_SCORE,exact,live,live,,
85,trade,strength_determinants/trade,exports_usd,size,appendix_concept,132,[],0.053191,heuristic,"BX.GSR.GNFS.CD[exa,+1] > NE.EXP.GNFS.CD[sub,+1]",0.500000,27,2000..2026,BX.GSR.GNFS.CD,BX.GSR.GNFS.CD,exact,live,live,,
86,trade,strength_determinants/trade,merch_exports_usd,size,appendix_concept,132,[],0.053191,heuristic,"TX.VAL.MRCH.CD.WT[exa,+1]",0.500000,27,2000..2026,TX.VAL.MRCH.CD.WT,TX.VAL.MRCH.CD.WT,exact,live,live,,
87,trade,strength_determinants/trade,exports_pc,intensity,appendix_concept,135,[],0.000000,heuristic,"DERIVED.PER_CAPITA.BX.GSR.GNFS.CD[exa,+1] > DERIVED.PER_CAPITA.NE.EXP.GNFS.CD[sub,+1]",0.000000,27,2000..2026,DERIVED.PER_CAPITA.BX.GSR.GNFS.CD,DERIVED.PER_CAPITA.BX.GSR.GNFS.CD,exact,live,live,,
88,education,strength_determinants/education,sec_enrolment,size,appendix_concept,132,[],0.017730,heuristic,"SE.SEC.ENRL[exa,+1]",0.166667,27,2000..2026,SE.SEC.ENRL,SE.SEC.ENRL,exact,live,live,,
89,education,strength_determinants/education,prm_enrolment,size,appendix_concept,132,[],0.017730,heuristic,"SE.PRM.ENRL[exa,+1]",0.166667,27,2000..2026,SE.PRM.ENRL,SE.PRM.ENRL,exact,live,live,,
90,education,strength_determinants/education,arwu_top500,size,appendix,132,[53],0.017730,heuristic,"ARWU.TOP500_COUNT[exa,+1]",0.166667,8,2019..2026,ARWU.TOP500_COUNT,ARWU.TOP500_COUNT,exact,live,live,,
91,education,strength_determinants/education,pisa,intensity,appendix_concept,132,[29],0.008865,heuristic,"DERIVED.PISA_MEAN[exa,+1] > HD.HCI.HLOS[pro,+1] > UIS.CR3[pro,+1]",0.083333,27,2000..2026,DERIVED.PISA_MEAN,DERIVED.PISA_MEAN,exact,live,live,,
92,education,strength_determinants/education,years_schooling,intensity,appendix,132,[16],0.008865,heuristic,"BAR.SCHL.25UP[exa,+1] > HDR.MYS[sub,+1] > HDR.EYS[pro,+1] > HD.HCI.EYRS[pro,+1]",0.083333,27,2000..2026,HDR.MYS,HDR.MYS,substitute_source,live,live,,BAR.SCHL.25UP:DISCONTINUED
93,education,strength_determinants/education,ter_enrolment_ratio,intensity,appendix_concept,132,[],0.008865,heuristic,"SE.TER.ENRR[exa,+1]",0.083333,27,2000..2026,SE.TER.ENRR,SE.TER.ENRR,exact,live,live,,
94,education,strength_determinants/education,sec_attainment_ratio,intensity,appendix_concept,132,[16],0.008865,heuristic,"SE.SEC.CUAT.UP.ZS[exa,+1]",0.083333,27,2000..2026,SE.SEC.CUAT.UP.ZS,SE.SEC.CUAT.UP.ZS,exact,live,live,,
95,education,strength_determinants/education,edu_spend_gdp,intensity,appendix,132,[15],0.008865,heuristic,"SE.XPD.TOTL.GD.ZS[exa,+1]",0.083333,27,2000..2026,SE.XPD.TOTL.GD.ZS,SE.XPD.TOTL.GD.ZS,exact,live,live,,
96,education,strength_determinants/education,arwu_top100_pc,intensity,appendix,135,[53],0.008865,heuristic,"DERIVED.PER_CAPITA.ARWU.TOP100_COUNT[exa,+1]",0.083333,8,2019..2026,DERIVED.PER_CAPITA.ARWU.TOP100_COUNT,DERIVED.PER_CAPITA.ARWU.TOP100_COUNT,exact,live,live,,
97,infrastructure_and_investment,infrastructure_and_investment,gross_capital_formation_usd,size,appendix_concept,132,[],0.125000,heuristic,"NE.GDI.FTOT.CD[exa,+1] > NE.GDI.TOTL.CD[pro,+1]",0.125000,27,2000..2026,NE.GDI.FTOT.CD,NE.GDI.FTOT.CD,exact,live,live,,
98,infrastructure_and_investment,infrastructure_and_investment,electricity_gen,size,appendix_source,183,[17],0.125000,heuristic,"OWID.ELECTRICITY_GEN_TWH[exa,+1] > EIA.ELECTRICITY.GENERATION.BKWH[sub,+1]",0.125000,27,2000..2026,OWID.ELECTRICITY_GEN_TWH,OWID.ELECTRICITY_GEN_TWH,exact,live,live,,
99,infrastructure_and_investment,infrastructure_and_investment,air_passengers,size,appendix_source,183,[25],0.125000,heuristic,"IS.AIR.PSGR[exa,+1]",0.125000,27,2000..2026,IS.AIR.PSGR,IS.AIR.PSGR,exact,live,live,,
100,infrastructure_and_investment,infrastructure_and_investment,air_freight,size,appendix_source,183,[25],0.125000,heuristic,"IS.AIR.GOOD.MT.K1[exa,+1]",0.125000,27,2000..2026,IS.AIR.GOOD.MT.K1,IS.AIR.GOOD.MT.K1,exact,live,live,,
101,infrastructure_and_investment,infrastructure_and_investment,investment_pct_gdp,intensity,appendix_concept,132,[],0.100000,heuristic,"NE.GDI.FTOT.ZS[exa,+1] > IMF.NID_NGDP[pro,+1]",0.100000,27,2000..2026,NE.GDI.FTOT.ZS,NE.GDI.FTOT.ZS,exact,live,live,,
102,infrastructure_and_investment,infrastructure_and_investment,savings_pct_gdp,intensity,appendix_concept,132,[],0.100000,heuristic,"NY.GNS.ICTR.ZS[exa,+1] > IMF.NGSD_NGDP[sub,+1]",0.100000,27,2000..2026,NY.GNS.ICTR.ZS,NY.GNS.ICTR.ZS,exact,live,live,,
103,infrastructure_and_investment,infrastructure_and_investment,port_connectivity,intensity,appendix_source,184,[54],0.100000,heuristic,"IS.SHP.GCNW.XQ[pro,+1] > UNCTAD.LSCI[sub,+1]",0.100000,21,2006..2026,UNCTAD.LSCI,UNCTAD.LSCI,substitute_source,live,live,,
104,infrastructure_and_investment,infrastructure_and_investment,internet_users,intensity,appendix_source,184,[32],0.100000,heuristic,"IT.NET.USER.ZS[exa,+1]",0.100000,27,2000..2026,IT.NET.USER.ZS,IT.NET.USER.ZS,exact,live,live,,
105,infrastructure_and_investment,infrastructure_and_investment,logistics_perf,intensity,appendix_concept,132,[],0.100000,heuristic,"LP.LPI.OVRL.XQ[exa,+1]",0.100000,19,2007..2025,LP.LPI.OVRL.XQ,LP.LPI.OVRL.XQ,exact,inactive,live,inactive_in_2026:LT_MIN_CS(30),LP.LPI.OVRL.XQ:LT_MIN_CS(0<30)
106,resource_allocation_efficiency,resource_allocation_efficiency,unemployment_rate,,appendix_concept,133,[],0.200000,heuristic,"SL.UEM.TOTL.ZS[exa,-1] > IMF.LUR[sub,-1]",0.200000,27,2000..2026,SL.UEM.TOTL.ZS,SL.UEM.TOTL.ZS,exact,live,live,,
107,resource_allocation_efficiency,resource_allocation_efficiency,youth_unemployment,,appendix_concept,133,[],0.200000,heuristic,"SL.UEM.1524.ZS[sub,-1]",0.200000,27,2000..2026,SL.UEM.1524.ZS,SL.UEM.1524.ZS,substitute_source,live,live,,
108,resource_allocation_efficiency,resource_allocation_efficiency,capital_productivity,,appendix_concept,133,[W08],0.200000,heuristic,"DERIVED.CAPITAL_PRODUCTIVITY[pro,+1]",0.200000,20,2007..2026,DERIVED.CAPITAL_PRODUCTIVITY,DERIVED.CAPITAL_PRODUCTIVITY,proxy_concept,live,live,,
109,resource_allocation_efficiency,resource_allocation_efficiency,private_credit_depth,,appendix_concept,133,[],0.200000,heuristic,"FS.AST.PRVT.GD.ZS[pro,+1]",0.200000,27,2000..2026,FS.AST.PRVT.GD.ZS,FS.AST.PRVT.GD.ZS,proxy_concept,live,live,,
110,resource_allocation_efficiency,resource_allocation_efficiency,business_policy_stability,,appendix_concept,133,[],0.200000,heuristic,"WIPO.IN.1.3.1[pro,+1]",0.200000,5,2022..2026,WIPO.IN.1.3.1,WIPO.IN.1.3.1,proxy_concept,live,live,,
111,geology,geology,land_area,size,appendix_concept,133,[],0.125000,heuristic,"AG.LND.TOTL.K2[exa,+1]",0.125000,27,2000..2026,AG.LND.TOTL.K2,AG.LND.TOTL.K2,exact,live,live,,
112,geology,geology,energy_production,size,appendix,133,[18],0.125000,heuristic,"EIA.ENERGY.PRODUCTION_QBTU[exa,+1]",0.125000,27,2000..2026,EIA.ENERGY.PRODUCTION_QBTU,EIA.ENERGY.PRODUCTION_QBTU,exact,live,live,,
113,geology,geology,food_production,size,appendix_concept,133,[],0.125000,heuristic,"AG.PRD.CREL.MT[exa,+1]",0.125000,27,2000..2026,AG.PRD.CREL.MT,AG.PRD.CREL.MT,exact,live,live,,
114,geology,geology,energy_self_suff,intensity,appendix_concept,133,[18],0.100000,heuristic,"EIA.ENERGY.SELF_SUFF[exa,+1] > EG.IMP.CONS.ZS[pro,-1]",0.100000,27,2000..2026,EIA.ENERGY.SELF_SUFF,EIA.ENERGY.SELF_SUFF,exact,live,live,,
115,geology,geology,net_exports_fuel,intensity,appendix_concept,133,[],0.100000,heuristic,"DERIVED.NET_EXPORTS_FUEL_PCT_GDP[exa,+1]",0.100000,27,2000..2026,DERIVED.NET_EXPORTS_FUEL_PCT_GDP,DERIVED.NET_EXPORTS_FUEL_PCT_GDP,exact,live,live,,
116,geology,geology,net_exports_agri,intensity,appendix_concept,133,[],0.100000,heuristic,"DERIVED.NET_EXPORTS_AGRI_PCT_GDP[exa,+1]",0.100000,27,2000..2026,DERIVED.NET_EXPORTS_AGRI_PCT_GDP,DERIVED.NET_EXPORTS_AGRI_PCT_GDP,exact,live,live,,
117,geology,geology,net_exports_food,intensity,appendix_concept,133,[],0.100000,heuristic,"DERIVED.NET_EXPORTS_FOOD_PCT_GDP[exa,+1]",0.100000,27,2000..2026,DERIVED.NET_EXPORTS_FOOD_PCT_GDP,DERIVED.NET_EXPORTS_FOOD_PCT_GDP,exact,live,live,,
118,geology,geology,net_exports_metals,intensity,appendix_concept,133,[],0.100000,heuristic,"DERIVED.NET_EXPORTS_MMTL_PCT_GDP[exa,+1]",0.100000,27,2000..2026,DERIVED.NET_EXPORTS_MMTL_PCT_GDP,DERIVED.NET_EXPORTS_MMTL_PCT_GDP,exact,live,live,,
119,geology,geology,freshwater_resources,size,appendix,133,[50],0.125000,heuristic,"ER.H2O.INTR.K3[exa,+1]",0.125000,26,2000..2025,ER.H2O.INTR.K3,ER.H2O.INTR.K3,exact,inactive,live,inactive_in_2026:LT_MIN_CS(30),ER.H2O.INTR.K3:LT_MIN_CS(0<30)
120,character_determination_civility,character_determination_civility,hours_worked,,appendix,133,[28],0.250000,heuristic,"ILO.HOURS_WEEKLY_MALE[exa,+1] > ILO.HOURS_WEEKLY_TOTAL[sub,+1] > DERIVED.PWT_HOURS_WEEKLY[pro,+1] > OECD.HOURS_WEEKLY[pro,+1]",0.250000,27,2000..2026,ILO.HOURS_WEEKLY_MALE,ILO.HOURS_WEEKLY_MALE,exact,live,live,,
121,character_determination_civility,character_determination_civility,male_lfpr,,appendix,133,[33],0.250000,heuristic,"SL.TLF.CACT.MA.ZS[exa,+1]",0.250000,27,2000..2026,SL.TLF.CACT.MA.ZS,SL.TLF.CACT.MA.ZS,exact,live,live,,
122,character_determination_civility,character_determination_civility,gov_transfers,,appendix,133,[W19],0.250000,heuristic,"GC.XPN.TRFT.ZS[exa,-1]",0.250000,27,2000..2026,GC.XPN.TRFT.ZS,GC.XPN.TRFT.ZS,exact,live,live,,
123,character_determination_civility,character_determination_civility,effective_retirement_age,,appendix,133,[RETIRE],0.250000,heuristic,"OECD.EFFECTIVE_RETIREMENT_AGE[exa,+1]",0.250000,27,2000..2026,OECD.EFFECTIVE_RETIREMENT_AGE,OECD.EFFECTIVE_RETIREMENT_AGE,exact,live,live,,
124,governance_rule_of_law,governance_rule_of_law,rule_of_law_wgi,,appendix_concept,133,[],0.250000,heuristic,"RL.EST[sub,+1]",0.250000,27,2000..2026,RL.EST,RL.EST,substitute_source,live,live,,
125,governance_rule_of_law,governance_rule_of_law,corruption_wgi,,appendix_concept,133,[],0.250000,heuristic,"CC.EST[sub,+1]",0.250000,27,2000..2026,CC.EST,CC.EST,substitute_source,live,live,,
126,governance_rule_of_law,governance_rule_of_law,rule_of_law_vdem,,appendix_concept,133,[61],0.250000,heuristic,"VDEM.v2x_rule[sub,+1]",0.250000,27,2000..2026,VDEM.v2x_rule,VDEM.v2x_rule,substitute_source,live,live,,
127,governance_rule_of_law,governance_rule_of_law,corruption_vdem,,appendix_concept,133,[46],0.250000,heuristic,"VDEM.v2x_corr[pro,-1]",0.250000,27,2000..2026,VDEM.v2x_corr,VDEM.v2x_corr,proxy_concept,live,live,,
128,acts_of_nature,acts_of_nature,climate_vulnerability,,appendix,133,[9],0.333333,heuristic,"NDGAIN.VULNERABILITY[pro,-1]",0.333333,27,2000..2026,NDGAIN.VULNERABILITY,NDGAIN.VULNERABILITY,proxy_concept,live,live,,
129,acts_of_nature,acts_of_nature,disaster_readiness,,appendix,133,[9],0.333333,heuristic,"NDGAIN.READINESS[sub,+1]",0.333333,27,2000..2026,NDGAIN.READINESS,NDGAIN.READINESS,substitute_source,live,live,,
130,acts_of_nature,acts_of_nature,disaster_mortality_5y,,appendix,133,[EMDAT],0.333333,heuristic,"DERIVED.EMDAT_DISASTER_MORT_5Y_PC[exa,-1]",0.333333,25,2002..2026,DERIVED.EMDAT_DISASTER_MORT_5Y_PC,DERIVED.EMDAT_DISASTER_MORT_5Y_PC,exact,live,live,,
131,internal_conflict,internal_conflict,political_stability_wgi,,appendix_concept,133,[],0.250000,heuristic,"PV.EST[sub,+1]",0.250000,27,2000..2026,PV.EST,PV.EST,substitute_source,live,live,,
132,internal_conflict,internal_conflict,protests_vdem,,appendix_concept,133,[],0.200000,heuristic,"VDEM.v2cagenmob[pro,-1] > VDEM.v2cademmob[pro,-1]",0.200000,27,2000..2026,VDEM.v2cagenmob,VDEM.v2cagenmob,proxy_concept,live,live,,
133,internal_conflict,internal_conflict,physical_violence_vdem,,appendix_concept,133,[],0.200000,heuristic,"VDEM.v2x_clphy[pro,+1]",0.200000,27,2000..2026,VDEM.v2x_clphy,VDEM.v2x_clphy,proxy_concept,live,live,,
134,internal_conflict,internal_conflict,internal_conflict_deaths,,appendix,133,[31],0.200000,heuristic,"DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS[sub,-1]",0.200000,27,2000..2026,DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS,DERIVED.PER_CAPITA.UCDP_CONFLICT_DEATHS,substitute_source,live,live,,
135,internal_conflict,internal_conflict,strikes_days_lost,,appendix,133,[13],0.075000,heuristic,"DERIVED.PER_CAPITA.ILO_STRIKES_DAYS[exa,-1]",0.075000,27,2000..2026,DERIVED.PER_CAPITA.ILO_STRIKES_DAYS,DERIVED.PER_CAPITA.ILO_STRIKES_DAYS,exact,live,live,,
136,internal_conflict,internal_conflict,strikes_count,,appendix,133,[60],0.075000,heuristic,"DERIVED.PER_CAPITA.ILO_STRIKES_COUNT[exa,-1]",0.075000,27,2000..2026,DERIVED.PER_CAPITA.ILO_STRIKES_COUNT,DERIVED.PER_CAPITA.ILO_STRIKES_COUNT,exact,live,live,,
137,wealth_values_gap,wealth_values_gap,gini,,appendix,133,[20],0.200000,heuristic,"SI.POV.GINI[exa,-1] > PIP.GINI[sub,-1]",0.200000,27,2000..2026,SI.POV.GINI,SI.POV.GINI,exact,live,live,,
138,wealth_values_gap,wealth_values_gap,top1_income,,appendix,133,[58],0.200000,heuristic,"WID.TOP1_INCOME[exa,-1]",0.200000,27,2000..2026,WID.TOP1_INCOME,WID.TOP1_INCOME,exact,live,live,,
139,wealth_values_gap,wealth_values_gap,top10_income,,appendix,133,"[30, 58]",0.200000,heuristic,"WID.TOP10_INCOME[exa,-1] > SI.DST.10TH.10[pro,-1] > PIP.DECILE10[pro,-1]",0.200000,27,2000..2026,WID.TOP10_INCOME,WID.TOP10_INCOME,exact,live,live,,
140,wealth_values_gap,wealth_values_gap,top1_wealth,,appendix,133,[59],0.200000,heuristic,"WID.TOP1_WEALTH[exa,-1]",0.200000,27,2000..2026,WID.TOP1_WEALTH,WID.TOP1_WEALTH,exact,live,live,,
141,wealth_values_gap,wealth_values_gap,top10_wealth,,appendix,133,[59],0.200000,heuristic,"WID.TOP10_WEALTH[exa,-1]",0.200000,27,2000..2026,WID.TOP10_WEALTH,WID.TOP10_WEALTH,exact,live,live,,
```

=== Low-agreement alternative pairs (<0.70 of 62 unique pairs) (14 rows) ===

```csv
,alt_1,alt_2,leaves,overlap,target_overlap,spearman_global,spearman_target
0,SN.ITK.DEFC.ZS(-1),SN.ITK.MSFI.ZS(-1),health_index,1197,695,0.849,0.695
6,DERIVED.PISA_MEAN(+1),UIS.CR3(+1),"productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj, strength_determinants/education",328,304,0.427,0.442
7,HD.HCI.HLOS(+1),UIS.CR3(+1),"productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj, strength_determinants/education",289,220,0.694,0.630
16,HDR.EYS(+1),SE.TER.CUAT.BA.ZS(+1),productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj,1296,842,0.753,0.657
17,HD.HCI.EYRS(+1),SE.TER.CUAT.BA.ZS(+1),productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj,295,200,0.754,0.627
21,ILO.HOURS_WEEKLY_MALE(+1),OECD.HOURS_WEEKLY(+1),"productivity_gauge/what_you_pay_vs_what_you_get/working_hard, productivity_gauge/culture/savoring_life_vs_achieving, productivity_gauge/culture/self_sufficiency, character_determination_civility",1101,1075,0.656,0.659
30,NY.GNS.ICTR.ZS(+1),OECD.HH_SAVINGS_RATE(+1),productivity_gauge/what_you_pay_vs_what_you_get/investing,838,812,0.365,0.384
32,IMF.NGSD_NGDP(+1),OECD.HH_SAVINGS_RATE(+1),productivity_gauge/what_you_pay_vs_what_you_get/investing,850,824,0.381,0.399
33,NY.GDS.TOTL.ZS(+1),OECD.HH_SAVINGS_RATE(+1),productivity_gauge/what_you_pay_vs_what_you_get/investing,850,824,0.369,0.395
35,WIPO.IN.1.3.1(+1),RQ.EST(+1),productivity_gauge/culture/bureaucracy,522,359,0.607,0.614
36,WJP.6_3(+1),GE.EST(+1),productivity_gauge/culture/bureaucracy,960,580,0.683,0.740
37,WIPO.IN.1.3.1(+1),RL.EST(+1),productivity_gauge/culture/rule_of_law,522,359,0.578,0.553
38,DERIVED.ROYL_PAY_PCT_GDP(+1),DERIVED.ROYL_REC_PCT_GDP(+1),productivity_gauge/culture/innovation,2896,1862,0.629,0.640
45,BIS.TC.N.PCT_GDP(-1),FS.AST.PRVT.GD.ZS(-1),indebtedness_gauge/debt_levels_and_flow,978,978,0.599,0.599
```

```python
# 7b. [qa / audit] Validation Suite (V-1..V-5, Rank Monotonicity, Per-Year S-3, 2023 Report Alignment & 2025->2026 Continuity)
from scipy.stats import spearmanr, pearsonr

HIST_ASOF_YEAR = 2023

QA_FAILURES = []

def qa_check(cond, msg, level="WARN"):
    if not cond:
        QA_FAILURES.append((level, msg))
        print(f"{level}: {msg}")
    return bool(cond)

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

# Non-halting invariant checks: Universe, Calendar, Blocs, Keys, Bronze Audit
qa_check(len(UNIVERSE) == 250 and BLOC_CODES.isdisjoint(UNIVERSE), f"Invalid UNIVERSE ({len(UNIVERSE)}) or BLOC_CODES overlap")

_dup_raw = int(df_raw_master.duplicated(["country_code", "indicator_code", "year"]).sum())
_dup_full = int(df_full.duplicated(["country_code", "indicator_code", "year"]).sum())
qa_check(_dup_raw == 0 and _dup_full == 0, f"Duplicate keys found: raw={_dup_raw}, full={_dup_full}")

_pre_floor_full = int((df_full["year"] < YEAR_FLOOR).sum())
_non_proj_future = int((df_master.loc[~df_master["is_projection"].astype(bool), "year"] >= PROJ_FROM).sum())
qa_check(_pre_floor_full == 0, f"Pre-YEAR_FLOOR ({YEAR_FLOOR}) rows in df_full: {_pre_floor_full}")
qa_check(_non_proj_future == 0, f"Non-projection rows with year >= PROJ_FROM ({PROJ_FROM}): {_non_proj_future}")

for _name, _df_chk in [
    ("df_raw_master", df_raw_master),
    ("df_full", df_full),
    ("df_comp_scores", df_comp_scores),
    ("df_node_scores", df_node_scores),
    ("df_quality_scores", df_quality_scores),
    ("df_empire_quality", df_empire_quality),
]:
    _bad_blocs = int(_df_chk["country_code"].isin(BLOC_CODES).sum())
    qa_check(_bad_blocs == 0, f"BLOC_CODES leaked into {_name}: {_bad_blocs} rows")
    qa_check(set(_df_chk["country_code"].unique()) <= set(UNIVERSE), f"Non-UNIVERSE codes in {_name}")

_raw_parquet_files = sorted(RAW_DIR.glob("*/data.parquet"))
_bronze_ok = True
for _pf in _raw_parquet_files:
    _src_name = _pf.parent.name
    _dp = pd.read_parquet(_pf)
    if _dp.empty:
        continue
    _bronze_ok &= qa_check(int(_dp["year"].min()) >= YEAR_FLOOR, f"{_src_name}/data.parquet has year < {YEAR_FLOOR} (refresh bronze cache)")
    _non_p = _dp[~_dp["is_projection"].astype(bool)] if "is_projection" in _dp.columns else _dp
    if not _non_p.empty:
        _bronze_ok &= qa_check(int(_non_p["year"].max()) <= TARGET_END_YEAR, f"{_src_name}/data.parquet has non-projection year > {TARGET_END_YEAR}")
    if _src_name not in ("imf_weo", "wb_other") and "is_projection" in _dp.columns:
        _bronze_ok &= qa_check(not _dp["is_projection"].astype(bool).any(), f"{_src_name}/data.parquet unexpectedly contains projection rows")
    _dp_codes = set(_dp["country_code"].unique())
    if _src_name in ("imf_cofer", "bis", "bis_fin"):
        _bronze_ok &= qa_check(_dp_codes <= (set(UNIVERSE) | BLOC_CODES), f"{_src_name}/data.parquet has invalid codes: {_dp_codes - (set(UNIVERSE) | BLOC_CODES)}")
    else:
        _bronze_ok &= qa_check(_dp_codes.isdisjoint(BLOC_CODES), f"{_src_name}/data.parquet unexpectedly contains BLOC_CODES")
        _bronze_ok &= qa_check(_dp_codes <= set(UNIVERSE), f"{_src_name}/data.parquet has non-UNIVERSE codes")
    _bronze_ok &= qa_check(int(_dp.duplicated(["country_code", "indicator_code", "year"]).sum()) == 0, f"{_src_name}/data.parquet has duplicate keys")
if _bronze_ok:
    print(f"OK: Bronze & master audit passed across {len(_raw_parquet_files)} caches (year in [{YEAR_FLOOR}, {TARGET_END_YEAR}], 250 UNIVERSE, clean BLOC_CODES isolation).")

# Per-year S-3 invariants
_dead_res = df_resolution[df_resolution["state"] == "dead"]
_drop_res = df_resolution[df_resolution["state"] == "dropped"]
_s3_ok = True
_s3_ok &= qa_check(_dead_res.empty, f"Dead (NO_ROWS) S-3 components found:\n{_dead_res[['leaf_path', 'component', 'year', 'rejected']].drop_duplicates()}")
_s3_ok &= qa_check(_drop_res.empty, f"Dropped (S-2 failed) S-3 components found:\n{_drop_res[['leaf_path', 'component', 'year', 'reason']].drop_duplicates()}")

_leaf_yr_live = df_resolution[df_resolution["state"] == "live"].groupby(["leaf_path", "year"])["component"].nunique()
_scored_leaves = set(df_resolution["leaf_path"].unique())
_recent_lo = min(STALE_BEFORE, TARGET_END_YEAR - 1)
_recent_hi = max(_recent_lo, TARGET_END_YEAR - 1)

_empty_early = defaultdict(list)
_empty_recent = []
for _lp in sorted(_scored_leaves):
    for _y in range(YEAR_FLOOR, TARGET_END_YEAR + 1):
        if _leaf_yr_live.get((_lp, _y), 0) < 1:
            if _y >= _recent_lo:
                _empty_recent.append((_lp, _y))
            else:
                _empty_early[_lp].append(_y)

if _empty_early:
    _early_sum = {lp: f"{min(ys)}..{max(ys)} ({len(ys)} yrs)" for lp, ys in _empty_early.items()}
    print(f"INFO: Leaves with 0 live components before series inception: {_early_sum}")
_s3_ok &= qa_check(not _empty_recent, f"Leaves with 0 live components in recent window [{_recent_lo}..{TARGET_END_YEAR}]: {_empty_recent}")

_not_live_recent = [
    (lp, cn)
    for (lp, cn), g in df_resolution.groupby(["leaf_path", "component"])
    if not (g.loc[g["year"].between(_recent_lo, _recent_hi), "state"] == "live").any()
]
_s3_ok &= qa_check(not _not_live_recent, f"Components not live in active recent window [{_recent_lo}..{_recent_hi}]: {_not_live_recent}")
if _s3_ok:
    print(f"OK: Per-year S-3 invariants passed (0 dead, 0 dropped, all leaves >= 1 live component in [{_recent_lo}..{TARGET_END_YEAR}], all components live in [{_recent_lo}..{_recent_hi}]).")

_proj_leaks = int((df_node_scores["year"] >= PROJ_FROM).sum())
qa_check(_proj_leaks == 0, f"Scored rows with year >= PROJ_FROM ({PROJ_FROM}): {_proj_leaks}")

_live_codes = set(df_resolution.loc[df_resolution["state"] == "live", "resolved_code"])
_stale_live = df_screen[(df_screen["indicator_code"].isin(_live_codes)) & (df_screen["latest_actual_year"] < STALE_BEFORE)]
qa_check(_stale_live.empty, f"Stale live series: {list(_stale_live['indicator_code'])}")

# Single-spine score_z / score bounds, zero-NaN persistence, and exact rank monotonicity
_persisted_comp = pd.read_parquet(OUT_DIR / "component_scores.parquet")
_persisted_node = pd.read_parquet(OUT_DIR / "node_scores.parquet")
_persisted_rs = pd.read_parquet(OUT_DIR / "rank_support.parquet")
_spine_ok = True
_spine_ok &= qa_check(int(_persisted_comp[["score", "score_z"]].isna().sum().sum()) == 0, "NaN score/score_z rows persisted in component_scores.parquet")
_spine_ok &= qa_check(int(_persisted_node[["score", "score_z"]].isna().sum().sum()) == 0, "NaN score/score_z rows persisted in node_scores.parquet")
_spine_ok &= qa_check(bool((_persisted_rs["n_ranked"] > 0).all()), "rank_support.parquet contains n_ranked <= 0 rows")

for _tname, _tdf, _grp_cols in [
    ("df_comp_scores", df_comp_scores, ["leaf_path", "component_name", "year"]),
    ("df_node_scores", df_node_scores, ["node_path", "year"]),
    ("df_quality_scores", df_quality_scores, ["gauge_path", "year"]),
    ("df_empire_quality", df_empire_quality, ["year"]),
]:
    if not qa_check({"score", "score_z"} <= set(_tdf.columns), f"{_tname} missing score or score_z column"):
        _spine_ok = False
        continue
    _spine_ok &= qa_check(int(_tdf[["score", "score_z"]].isna().sum().sum()) == 0, f"{_tname} contains NaN score/score_z")
    _spine_ok &= qa_check(float(_tdf["score"].min()) >= -1e-9 and float(_tdf["score"].max()) <= 100.0 + 1e-9, f"{_tname} score out of [0, 100]")
    _spine_ok &= qa_check(float(_tdf["score_z"].abs().max()) <= 4.5 + 1e-9, f"{_tname} |score_z| > 4.5")
    for _gk, _gg in _tdf.groupby(_grp_cols):
        _gg_clean = _gg[["score", "score_z"]].dropna()
        if _gg_clean["score_z"].nunique() >= 2:
            _sr = float(spearmanr(_gg_clean["score"], _gg_clean["score_z"])[0])
            if not qa_check(abs(_sr - 1.0) < 1e-9, f"Rank monotonicity failed in {_tname} at {_gk}: spearmanr={_sr}"):
                _spine_ok = False
if _spine_ok:
    print("OK: Single-spine rank monotonicity (spearmanr == 1.0), bounds [0,100] & [-4.5,4.5], and zero-NaN parquet persistence verified.")

# Euro Area & BGR (EURO_ACCESSION['BGR'] == 2026) checks
_ea_ok = True
_ea_ok &= qa_check(EURO_ACCESSION.get("BGR") == 2026, f"Expected EURO_ACCESSION['BGR'] == 2026, got {EURO_ACCESSION.get('BGR')}")
_ea_2025 = sorted(c for c, ay in EURO_ACCESSION.items() if c in UNIVERSE and 2025 >= int(ay))
_ea_2026 = sorted(c for c, ay in EURO_ACCESSION.items() if c in UNIVERSE and 2026 >= int(ay))
_ea_ok &= qa_check(len(_ea_2025) == 20 and len(_ea_2026) == 21 and "BGR" in _ea_2026,
                   f"Unexpected EA counts: 2025={len(_ea_2025)}, 2026={len(_ea_2026)}, BGR_in_2026={'BGR' in _ea_2026}")

for _bloc_s, _sh_s in [
    ("IMF.COFER_SHARE_EUR_BLOC", "DERIVED.RES_COFER_SHARE"),
    ("BIS.FX_TURNOVER_SHARE_EUR_BLOC", "DERIVED.RES_FX_SHARE"),
    ("BIS.INTL_DEBT_CCY_SHARE_EUR_BLOC", "DERIVED.RES_DEBT_SHARE"),
]:
    _eur_bloc = df_raw_with_blocs[(df_raw_with_blocs["indicator_code"] == _bloc_s) & (df_raw_with_blocs["country_code"] == "EUR")]
    if not qa_check(not _eur_bloc.empty, f"Missing EUR bloc rows for {_bloc_s}"):
        _ea_ok = False
        continue
    _latest_eur_y = int(_eur_bloc["year"].max())
    _ea_latest = sorted(c for c, ay in EURO_ACCESSION.items() if c in UNIVERSE and _latest_eur_y >= int(ay))
    _eur_val = float(_eur_bloc.loc[_eur_bloc["year"] == _latest_eur_y, "value"].iloc[0])
    _sh_latest = df_derived[(df_derived["indicator_code"] == _sh_s) & (df_derived["year"] == _latest_eur_y) & df_derived["country_code"].isin(_ea_latest)]["value"]
    _ea_ok &= qa_check(abs(float(_sh_latest.sum()) - _eur_val) < 1e-9, f"{_sh_s} sum != {_bloc_s} in {_latest_eur_y}")

    _bgr_pre = df_derived[(df_derived["indicator_code"] == _sh_s) & (df_derived["country_code"] == "BGR") & df_derived["year"].between(YEAR_FLOOR, 2025)]["value"]
    _ea_ok &= qa_check(not _bgr_pre.empty and bool((_bgr_pre == 0.0).all()), f"BGR {_sh_s} must be 0.0 in {YEAR_FLOOR}..2025")
    if (2026 in set(_eur_bloc["year"])) and TARGET_END_YEAR >= 2026:
        _bgr_2026 = df_derived[(df_derived["indicator_code"] == _sh_s) & (df_derived["country_code"] == "BGR") & (df_derived["year"] == 2026)]["value"]
        _ea_ok &= qa_check(len(_bgr_2026) == 1 and float(_bgr_2026.iloc[0]) > 0.0, f"BGR {_sh_s} must be > 0.0 in 2026 when 2026 EUR bloc data is present")

_bgr_xm_pre = df_raw_master[
    (df_raw_master["indicator_code"] == "BIS.CBPOL.POLICY_RATE_END")
    & (df_raw_master["country_code"] == "BGR")
    & df_raw_master["year"].between(YEAR_FLOOR, 2025)
]
_ea_ok &= qa_check(_bgr_xm_pre.empty, f"BGR unexpectedly received ECB XM policy rate in {YEAR_FLOOR}..2025: {len(_bgr_xm_pre)} rows")

_ea_res_comp = df_comp_scores[
    df_comp_scores["leaf_path"].eq("strength_determinants/reserve_currency")
    & df_comp_scores["country_code"].isin(_ea_2025)
    & (df_comp_scores["year"] == 2025)
]
_ea_ok &= qa_check(not _ea_res_comp.empty and bool(_ea_res_comp["observed"].all()), "Active 2025 EA members must have observed=True in reserve_currency")
if TARGET_END_YEAR >= 2026:
    _ea_rest_26 = df_node_scores[
        df_node_scores["node_path"].eq("strength_determinants/reserve_currency")
        & df_node_scores["country_code"].isin(_ea_2026)
        & (df_node_scores["year"] == 2026)
    ]
    _ea_ok &= qa_check(len(_ea_rest_26) == 21, f"Expected 21 active EA members in reserve_currency at 2026, got {len(_ea_rest_26)}")
if _ea_ok:
    print(f"OK: Euro Area & BGR=2026 gating verified (20 EA in 2025, 21 EA in 2026, BGR 0.0 shares & 0 XM rates pre-2026).")

# Non-issuer reserve currency & LANDLOCKED LSCI checks
_misc_ok = True
_all_ccy_issuers = {c for cs in COFER_ISSUERS.values() for c in cs} | set(BIS_CCY_COUNTRY.values()) | set(EURO_ACCESSION.keys())
_non_issuer_imp_res = df_comp_scores[
    df_comp_scores["leaf_path"].eq("strength_determinants/reserve_currency")
    & (~df_comp_scores["country_code"].isin(_all_ccy_issuers))
    & df_comp_scores["imputed"]
    & (df_comp_scores["score"] > 50.0)
]
_lie_absent = all("LIE" not in cs for cs in COFER_ISSUERS.values())
_misc_ok &= qa_check(_non_issuer_imp_res.empty, f"Non-issuer imputed >50 in ResT: {len(_non_issuer_imp_res)} rows")
_misc_ok &= qa_check(_lie_absent, "LIE must be absent from COFER_ISSUERS")

_ll_lsci = df_comp_scores[(df_comp_scores["code"] == "UNCTAD.LSCI") & df_comp_scores["country_code"].isin(LANDLOCKED)]
_misc_ok &= qa_check(_ll_lsci.empty, f"LANDLOCKED scored rows for UNCTAD.LSCI: {len(_ll_lsci)}")
_che_infra = df_node_scores[
    (df_node_scores["node_path"] == "infrastructure_and_investment")
    & (df_node_scores["country_code"] == "CHE")
    & (df_node_scores["year"] == TARGET_END_YEAR)
]
_che_comp = df_comp_scores[
    (df_comp_scores["leaf_path"] == "infrastructure_and_investment")
    & (df_comp_scores["country_code"] == "CHE")
    & (df_comp_scores["year"] == TARGET_END_YEAR)
]
if not _che_comp.empty and not _che_infra.empty and bool(_che_comp["observed"].all()):
    _misc_ok &= qa_check(abs(float(_che_infra["weight_present"].iloc[0]) - 1.0) < 1e-9,
                         f"Landlocked CHE with all eligible infra observed should have weight_present==1.0, got {float(_che_infra['weight_present'].iloc[0])}")

# UCDP zero-fill vs ILO un-zero-filled check
if UCDP_MAX_YEAR is not None:
    _ucdp_win = df_raw_master[
        (df_raw_master["indicator_code"] == "UCDP.INTERNAL_CONFLICT_DEATHS")
        & df_raw_master["year"].between(YEAR_FLOOR, UCDP_MAX_YEAR)
    ]
    _misc_ok &= qa_check(len(_ucdp_win) == len(UNIVERSE) * (UCDP_MAX_YEAR - YEAR_FLOOR + 1), "UCDP zero-fill incomplete inside publication span")
    _ucdp_post = df_raw_master[
        (df_raw_master["indicator_code"] == "UCDP.INTERNAL_CONFLICT_DEATHS")
        & (df_raw_master["year"] > UCDP_MAX_YEAR)
        & (df_raw_master["source"] == "UCDP-ZERO-FILL")
    ]
    _misc_ok &= qa_check(_ucdp_post.empty, "UCDP must NOT be zero-filled after ucdp_max_year")
_ilo_cnt = df_raw_master[df_raw_master["indicator_code"] == "ILO.STRIKES_DAYS_NOT_WORKED"]["country_code"].nunique()
_misc_ok &= qa_check(_ilo_cnt < len(UNIVERSE), "ILO.STRIKES_DAYS_NOT_WORKED must remain un-zero-filled")

# Non-scoring of zero-macro / < 10 real non-synthetic base-observation entities & TWN pop fallback
_twn_pc = df_comp_scores[
    (df_comp_scores["country_code"] == "TWN")
    & (df_comp_scores["year"] == TARGET_END_YEAR)
    & df_comp_scores["code"].str.startswith("DERIVED.PER_CAPITA.")
]
_misc_ok &= qa_check(int(_twn_pc["observed"].sum()) > 0, "TWN must have observed DERIVED.PER_CAPITA components via IMF.LP")

_sparse_check_entities = ["ATA", "BVT", "HMD", "VAT"]
_sparse_scored = df_node_scores[
    (df_node_scores["year"] == TARGET_END_YEAR)
    & df_node_scores["country_code"].isin(_sparse_check_entities)
]
_misc_ok &= qa_check(_sparse_scored.empty, f"Ultra-sparse/zero-macro entities unexpectedly scored:\n{_sparse_scored}")
if _misc_ok:
    print(f"OK: Ultra-sparse/zero-macro entities ({_sparse_check_entities}) excluded; LANDLOCKED LSCI & UCDP zero-fill checks passed.")

# Exact rank_support vs component_scores alignment (per-year S-3 multiplicity)
_cs_chk = df_comp_scores[["code", "leaf_path", "component_name", "year", "score"]].copy()
_cs_chk["calib_mode"] = [_resid_mode(lp, cn) for lp, cn in zip(_cs_chk["leaf_path"], _cs_chk["component_name"])]
_cs_chk["_scored"] = _cs_chk["score"].notna().astype(int)
_cs_cnt = (
    _cs_chk.groupby(["code", "calib_mode", "year"], as_index=False)["_scored"]
    .sum()
    .rename(columns={"code": "indicator_code", "_scored": "n_comp_scored"})
)
_mult = (
    _cs_chk[["code", "calib_mode", "year", "leaf_path", "component_name"]]
    .drop_duplicates()
    .groupby(["code", "calib_mode", "year"], as_index=False)
    .size()
    .rename(columns={"code": "indicator_code", "size": "_mult"})
)
_rs_cmp = _cs_cnt.merge(_mult, on=["indicator_code", "calib_mode", "year"], how="outer").merge(
    df_rank_support, on=["indicator_code", "calib_mode", "year"], how="outer"
)
_rs_mismatch = _rs_cmp[
    _rs_cmp["n_ranked"].isna()
    | _rs_cmp["n_comp_scored"].isna()
    | (_rs_cmp["n_comp_scored"] % _rs_cmp["_mult"] != 0)
    | ((_rs_cmp["n_comp_scored"] // _rs_cmp["_mult"]) != _rs_cmp["n_ranked"])
]
if qa_check(_rs_mismatch.empty, f"rank_support mismatches found:\n{_rs_mismatch}"):
    print("OK: rank_support vs component_scores exact per-year alignment verified.")

# Provenance bounds across all output tables
_prov_ok = True
for _ptname, _ptdf in [
    ("df_node_scores", df_node_scores),
    ("df_quality_scores", df_quality_scores),
    ("df_empire_quality", df_empire_quality),
]:
    _bad_p = _ptdf[
        (_ptdf["weight_present"] < -1e-9)
        | (_ptdf["imputed_share"] < -1e-9)
        | ((_ptdf["weight_present"] + _ptdf["imputed_share"]) > 1.0 + 1e-9)
    ]
    _prov_ok &= qa_check(_bad_p.empty, f"Provenance bounds violated in {_ptname}: {len(_bad_p)} rows")
_prov_ok &= qa_check(not (df_comp_scores["observed"] & df_comp_scores["imputed"]).any(), "observed & imputed overlap in df_comp_scores")
if _prov_ok:
    print("OK: Provenance bounds (0 <= wp, imp; wp + imp <= 1.0) verified across all tables.")

_ez_pol = df_comp_scores[
    df_comp_scores["leaf_path"].eq("indebtedness_gauge/monetary_policy")
    & df_comp_scores["component_name"].isin(["real_policy_rate", "unified_real_policy_rate"])
    & df_comp_scores["country_code"].isin(["DEU", "FRA", "ITA", "ESP", "NLD"])
    & (df_comp_scores["year"] == TARGET_END_YEAR)
]
print(f"INFO: Eurozone-5 monetary_policy rate observed in {TARGET_END_YEAR}: {int(_ez_pol['observed'].sum())}/{len(_ez_pol)}")

_qw_bad = [
    (lp, round(sum(c["quality_weight"] for c in node["components"] if c.get("kind") == "intensity"), 4))
    for lp, node, _ in iter_leaf_nodes(RAY_DALIO_GAUGE_TREES)
    if "size_share" in node and abs(sum(c["quality_weight"] for c in node["components"] if c.get("kind") == "intensity") - 1.0) > 1e-3
]
print(f"{'OK' if not _qw_bad else 'WARN'}: Kinded leaves with quality_weight sum != 1.0: {_qw_bad or 'none'}")

# Dynamic Weight Locks synchronized with REMEDIATION_FLAGS
_corr_weights = (
    {"transparency_index": 0.50, "exec_corruption": 0.25, "legis_corruption": 0.25}
    if REMEDIATION_FLAGS.get("culture_institutional", False)
    else {"transparency_index": 0.5, "surveys_diversion_funds": 1/6,
          "surveys_irregular_payments": 1/6, "surveys_favoritism": 1/6}
)
if REMEDIATION_FLAGS.get("monetary_redesign", False):
    _w_debt, _w_mon = REMEDIATION_FLAGS["indebtedness_split"]
    _w_rate, _w_gdp = REMEDIATION_FLAGS["monetary_internal_split"]
    _mon_weights = (
        {"unified_real_policy_rate": 1.00}
        if _w_gdp == 0.0
        else {"unified_real_policy_rate": _w_rate, "gdp_growth_headroom": _w_gdp}
    )
else:
    _w_debt, _w_mon = (0.75, 0.25)
    _mon_weights = {"real_policy_rate": 1.00}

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
    "productivity_gauge/culture/corruption": _corr_weights,
    "indebtedness_gauge": {"debt_levels_and_flow": _w_debt, "monetary_policy": _w_mon},
    "indebtedness_gauge/monetary_policy": _mon_weights,
}

_wl_ok = True
for lp, tbl in APPENDIX_WEIGHTS.items():
    node = _get_node(RAY_DALIO_GAUGE_TREES, lp)
    tot = sum(tbl.values())
    if not qa_check(node is not None, f"Missing weight-lock path {lp}"):
        _wl_ok = False
        continue
    actual = {c["name"]: c["weight"] for c in node["components"]} if "components" in node else {k: v["weight"] for k, v in node["children"].items()}
    diffs = [abs(actual[k] - tbl[k] / tot) for k in tbl if k in actual]
    max_d = max(diffs) if diffs else 1.0
    _wl_ok &= qa_check(len(diffs) == len(tbl) and max_d <= 0.005, f"Weight lock mismatch at {lp}: {len(diffs)}/{len(tbl)}, max_abs_diff={max_d:.4f}")
_in_node = _get_node(RAY_DALIO_GAUGE_TREES, "productivity_gauge/culture/innovation")
_in_inp = sum(c["weight"] for c in _in_node["components"] if c["name"].startswith("inputs_"))
_in_out = sum(c["weight"] for c in _in_node["components"] if c["name"].startswith("outputs_"))
_wl_ok &= qa_check(abs(_in_inp - 0.5) < 1e-4 and abs(_in_out - 0.5) < 1e-4, f"culture/innovation 50/50 split failed: inputs={_in_inp:.4f}, outputs={_in_out:.4f}")
if _wl_ok:
    print(f"OK: All {len(APPENDIX_WEIGHTS)} weight locks + culture/innovation 50/50 split passed.")
print("INFO: D15 Empire weights:", {k: round(v["weight"], 3) for k, v in RAY_DALIO_GAUGE_TREES["strength_determinants"]["children"].items()})

# --- V-1 2025 -> 2026 Operational Continuity Diagnostic (Internal Engine Only) ---
if TARGET_END_YEAR >= 2026:
    print("\n=== V-1 2025 -> 2026 OPERATIONAL CONTINUITY DIAGNOSTIC ===")
    _res_25 = df_resolution[df_resolution["year"] == 2025][["gauge", "leaf_path", "component", "state", "resolved_code"]].rename(
        columns={"state": "state_2025", "resolved_code": "code_2025"}
    )
    _res_26 = df_resolution[df_resolution["year"] == 2026][["gauge", "leaf_path", "component", "state", "resolved_code"]].rename(
        columns={"state": "state_2026", "resolved_code": "code_2026"}
    )
    _res_diff = _res_25.merge(_res_26, on=["gauge", "leaf_path", "component"], how="outer")
    _res_changed = _res_diff[
        (_res_diff["state_2025"] != _res_diff["state_2026"])
        | (_res_diff["code_2025"] != _res_diff["code_2026"])
    ]
    if _res_changed.empty:
        print("OK: 0 active-component transitions between 2025 and 2026.")
    else:
        print(f"INFO: {len(_res_changed)} active-component state/code transitions between 2025 and 2026:")
        display(_res_changed)
        _affected_nodes = sorted({
            lp.split("/")[0] if lp.split("/")[0] != "strength_determinants" else lp
            for lp in _res_changed["leaf_path"].unique()
        } | set(_res_changed["leaf_path"].unique()))
        _cont_rows = []
        for _np in _affected_nodes:
            _s25 = df_node_scores[(df_node_scores["node_path"] == _np) & (df_node_scores["year"] == 2025)].set_index("country_code")["score"]
            _s26 = df_node_scores[(df_node_scores["node_path"] == _np) & (df_node_scores["year"] == 2026)].set_index("country_code")["score"]
            _common_u = _s25.index.intersection(_s26.index)
            _common_35 = [c for c in DALIO_35 if c in _common_u]
            _cont_rows.append({
                "node_path": _np,
                "n_universe": len(_common_u),
                "rho_25_26_universe": round(float(spearmanr(_s25.loc[_common_u], _s26.loc[_common_u])[0]), 3) if len(_common_u) >= 5 else np.nan,
                "n_dalio35": len(_common_35),
                "rho_25_26_dalio35": round(float(spearmanr(_s25.loc[_common_35], _s26.loc[_common_35])[0]), 3) if len(_common_35) >= 5 else np.nan,
            })
        display(pd.DataFrame(_cont_rows))

print(f"INFO: V-1 QA invariant summary: {len(QA_FAILURES)} warnings/failures logged.")

# --- V-2 & V-5: Full Report Benchmark Registry (2023 Only) ---
PDF_CODE_MAP = {"BRZ": "BRA", "IDR": "IDN", "SAR": "SAU", "SAF": "ZAF", "UAE": "ARE",
                "PLD": "POL", "TLD": "THA", "CHI": "CHL", "CZK": "CZE", "EUR": None}
PART1_COLS = [
    "USA", "CHN", "EUR", "DEU", "JPN", "KOR", "IND", "GBR", "FRA", "RUS", "SGP", "AUS",
    "TUR", "CAN", "CHE", "BRA", "NLD", "IDN", "ITA", "ESP", "SAU", "MEX", "ZAF", "ARG",
]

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
    cols = ["empT", "empQ", "EduT", "EduQ", "InnT", "InnQ", "CmpT", "MilT", "MilQ", "TrdT", "TrdQ", "EcoT", "EcoQ", "FinT", "FinQ", "ResT"]
    out = {c: {} for c in cols}
    for line in raw.strip().splitlines():
        parts = line.split()
        iso = _map_code(parts[0])
        if not iso:
            continue
        for c, v in zip(cols, parts[1:]):
            out[c][iso] = np.nan if v == "---" else float(v)
    return out

def _parse_part1_and_z_tables():
    raw_csv = """
    p2_health,1.33,1.27,2.15,2.06,2.42,2.30,-1.41,2.29,2.19,0.04,2.45,2.27,0.66,2.21,2.34,0.29,2.13,-0.36,2.22,2.31,1.14,0.04,-1.73,0.88
    p2_happy,0.98,1.20,0.88,0.85,0.56,-0.16,-0.55,1.65,0.98,0.00,0.48,1.27,-0.06,1.21,1.30,1.06,1.50,1.58,0.83,0.76,0.54,1.41,0.13,0.94
    p2_average,1.12,1.28,0.80,0.46,0.57,0.40,-0.25,0.77,0.51,-0.10,0.58,0.67,0.08,0.53,0.48,0.02,0.54,0.32,0.23,0.31,0.32,0.08,-0.72,0.03
    p4_edu,2.0,1.6,0.5,-0.3,0.1,0.2,-0.8,-0.1,-0.6,-0.7,-0.5,-0.3,-1.8,-0.3,-0.5,-1.3,-0.8,-1.8,-1.0,-0.9,-1.2,-1.5,-1.7,-1.8
    p4_inn,1.9,1.8,0.2,-0.2,0.0,0.3,-1.1,-0.3,-0.4,-0.7,-0.5,-0.6,-0.9,-0.7,-0.3,-1.0,-0.4,-1.2,-0.8,-0.9,-1.2,-1.3,-1.2,-1.2
    p4_cmp,-0.4,1.0,-0.6,-0.8,0.0,0.1,2.4,-0.5,-0.7,0.9,0.1,-0.4,1.1,-0.5,-1.2,0.7,-0.8,1.6,-0.6,-0.5,0.5,0.7,0.8,0.6
    p4_mil,2.1,0.9,-0.1,-0.7,-0.4,-0.3,0.4,-0.1,-0.2,0.6,-1.1,-0.7,-0.5,-1.0,-2.0,-0.5,-1.7,-0.6,-0.5,-0.8,-0.7,-1.1,-1.2,-1.0
    p4_trd,1.3,1.7,1.2,0.5,-0.6,-0.7,-0.7,-0.5,-0.5,-1.0,-0.6,-1.1,-1.1,-0.8,-0.8,-1.1,-0.6,-1.2,-0.7,-0.9,-1.1,-0.8,-1.3,-1.3
    p4_eco,1.7,1.6,1.0,-0.2,-0.2,-0.9,0.1,-0.6,-0.6,-0.5,-1.5,-1.3,-0.7,-1.1,-1.4,-0.7,-1.4,-0.8,-0.8,-1.0,-1.2,-0.8,-1.2,-1.2
    p4_fin,2.7,0.2,0.4,-0.1,-0.1,-0.3,-0.6,0.0,-0.2,-1.3,-0.3,-0.3,-1.1,-0.3,-0.3,-0.8,-0.4,-1.0,-0.6,-0.6,-0.8,-1.1,-0.8,-1.2
    p4_res,1.9,-0.6,0.2,,-0.4,-0.7,-0.7,-0.4,,-0.7,-0.7,-0.6,-0.7,-0.6,-0.7,-0.7,,-0.7,,,-0.7,-0.7,-0.7,-0.7
    p4_geo,1.6,0.6,-0.8,-0.6,-0.9,-0.8,0.2,-0.8,-0.5,2.0,-0.5,1.9,-0.6,0.7,-0.4,1.9,-0.4,0.4,-0.7,-0.5,0.3,-0.3,-0.2,-0.3
    p4_rae,2.0,0.7,-0.8,0.6,0.6,-0.1,0.2,-0.4,-1.3,-0.2,2.1,-0.4,-0.4,0.3,-0.4,-1.4,0.1,0.5,-2.2,-1.4,0.2,-0.4,-0.6,-2.2
    p4_aon,-0.2,0.0,0.1,1.2,1.4,1.7,-2.4,0.4,-0.1,-0.1,-0.2,1.5,-0.1,1.3,1.3,-2.4,0.5,-2.2,-1.0,-0.7,-1.8,-1.2,-2.1,-2.1
    p4_inf,0.9,2.5,0.5,-0.4,-0.1,0.0,-0.4,-0.6,-0.3,-1.2,-0.2,-0.7,-0.4,-0.7,-0.2,-1.1,-0.4,-0.5,-0.7,-0.5,-0.6,-1.1,-1.0,-1.5
    p4_cdc,1.1,1.4,-1.0,-0.5,0.2,0.9,1.4,-0.3,-1.5,0.3,2.7,0.2,-0.1,0.1,0.3,-0.9,-0.3,1.4,-1.4,-1.0,2.3,1.6,-0.5,-0.2
    p4_gov,0.7,-0.4,-0.5,0.7,0.8,-0.1,-1.2,1.0,0.4,-2.0,2.4,0.9,-1.2,0.6,1.2,-2.4,1.1,-1.4,-1.8,-0.7,0.5,-2.3,-1.5,-2.4
    p4_prod,-0.2,2.3,-1.2,-1.0,0.4,0.9,4.5,-0.5,-1.2,1.2,1.4,-0.6,1.7,-0.8,-1.2,0.5,-0.7,3.1,-1.8,-1.3,1.2,0.8,1.1,0.4
    p4_wyp,-0.5,1.6,-0.8,-1.0,0.1,0.2,3.5,-0.6,-0.8,1.4,0.2,-0.5,1.7,-0.6,-1.6,1.1,-1.0,2.4,-0.7,-0.5,0.8,1.1,1.3,0.9
    p4_edu_prod,-0.2,1.5,-0.9,-0.9,0.8,1.1,1.6,0.0,-1.4,1.4,0.9,-0.3,1.1,0.1,-2.1,1.3,-1.5,1.5,-0.3,-0.1,0.7,1.3,,1.2
    p4_lab_prod,-0.2,1.2,0.1,0.1,0.7,1.0,1.5,0.1,-0.2,1.4,1.0,-0.2,1.6,0.2,-1.6,1.3,-0.2,1.4,0.3,0.5,1.3,1.3,1.4,1.2
    p4_work_hard,-1.6,0.2,-2.0,-2.2,-1.3,-1.3,2.2,-1.5,-1.9,-0.3,-0.9,-1.6,-0.6,-1.6,-2.0,-0.8,-2.0,1.2,-2.0,-1.9,0.0,0.4,-0.7,0.1
    p4_investing,-0.6,1.6,-0.6,-0.7,0.0,-0.1,3.6,-0.9,-0.5,0.5,-0.2,-0.5,0.9,-0.9,-0.8,1.0,-0.6,2.6,-0.5,-0.4,0.3,0.0,1.4,0.0
    p4_culture,0.6,1.4,-0.6,0.0,0.5,1.3,2.0,0.2,-0.8,-0.2,2.2,-0.2,0.1,-0.3,0.7,-1.2,0.5,1.3,-2.2,-1.4,0.7,-0.5,-0.3,-1.0
    p4_corr,-0.7,0.9,0.0,0.6,1.1,-0.8,3.8,0.6,0.1,-0.9,0.8,0.1,0.3,0.2,0.1,-0.5,0.9,1.8,-1.5,-0.8,0.1,-1.3,0.5,0.0
    p4_bur,1.4,3.0,0.5,1.3,1.6,1.3,3.9,1.9,0.7,1.8,3.0,0.9,1.9,1.1,0.9,-1.5,1.1,2.5,-1.2,-0.1,2.4,0.6,1.3,-0.1
    p4_rol_cul,0.5,1.4,-0.2,0.2,1.2,0.9,1.8,1.1,0.4,-0.3,2.4,0.6,0.7,0.4,0.0,-0.6,0.2,1.1,-2.1,0.1,1.6,-0.5,1.5,-0.7
    p4_innov_cul,2.1,2.0,0.2,1.5,1.1,6.0,1.2,0.7,0.0,-0.5,2.3,-1.0,0.0,-1.4,4.5,-0.4,3.8,1.0,-2.6,-2.8,-3.4,-3.5,-1.7,-2.1
    p4_self_suff,0.0,0.6,-2.8,-2.3,-1.1,-0.2,0.4,-1.5,-3.6,-0.7,2.5,-1.2,-1.4,-1.1,-0.2,-2.2,-1.5,0.9,-3.8,-3.3,1.6,1.2,-2.0,-1.2
    p4_indebt,-1.3,-0.7,-1.1,-1.7,-1.3,-1.0,1.0,-1.9,-1.0,0.5,-0.9,0.0,-0.3,-0.8,-1.0,-0.2,-0.9,1.6,-0.8,-0.7,0.8,0.3,0.4,-1.0
    p4_happy,1.0,1.2,0.9,0.9,0.6,-0.2,-0.5,1.7,1.0,0.0,0.5,1.3,-0.1,1.2,1.3,1.1,1.5,1.6,0.8,0.8,0.5,1.4,0.1,0.9
    p4_health,1.3,1.3,2.2,2.1,2.4,2.3,-1.4,2.3,2.2,0.0,2.4,2.3,0.7,2.2,2.3,0.3,2.1,-0.4,2.2,2.3,1.1,0.0,-1.7,0.9
    p4_debt_burden,-1.9,-0.2,-0.4,0.8,-0.9,0.6,0.3,-1.9,-1.0,0.0,0.4,-0.4,0.2,-0.3,0.2,-0.3,0.0,0.7,-0.5,-0.9,1.7,0.4,0.2,-0.8
    p4_wvg,-1.8,0.4,0.0,0.5,0.9,0.7,0.0,-0.1,0.8,-2.0,-2.1,0.6,-1.1,0.5,-0.5,-1.8,0.7,0.6,0.5,0.6,-2.9,-2.4,-2.7,0.6
    p4_int_conf,-1.1,0.4,0.3,0.5,1.7,,,-1.1,0.0,-1.6,,,,,,,0.9,,,-0.1,,,,
    p6_cmp,42,56,46,57,68,81,66,50,28,78,86,47,75,50,38,58,53,60,49,57,56,76,56,58
    """
    out = {}
    for line in raw_csv.strip().splitlines():
        parts = [p.strip() for p in line.split(",")]
        key, vals = parts[0], parts[1:]
        d = {}
        for c, v in zip(PART1_COLS, vals):
            if c == "EUR" or v == "":
                continue
            d[c] = float(v)
        out[key] = d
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
    codes = [_map_code(x) for x in s.replace(">", " ").split() if _map_code(x)]
    n = len(codes)
    return {c: float(n - i) for i, c in enumerate(codes)}

_P151_RAW = "UAE 5.2 5.7; IDR 4.4 5.0; PLD 4.3 4.1; IND 3.8 4.0; CHN 3.1 1.4; RUS 2.7 3.2; PRT 2.6 2.6; AUS 2.5 2.4; CZK 2.1 2.7; TLD 2.0 2.0; TUR 2.0 2.1; HUN 1.9 1.5; SAR 1.8 3.7; KOR 1.8 0.9; CHI 1.6 1.7; COL 1.5 3.1; BEL 1.5 1.2; NOR 1.4 1.2; MEX 1.4 2.9; ESP 1.3 1.4; NLD 1.3 1.2; SWE 1.3 1.0; SGP 1.2 1.2; BRZ 1.1 2.2; ITA 1.1 1.3; SAF 1.0 3.1; CAN 1.0 1.3; CHE 1.0 1.0; FRA 0.9 1.0; JPN 0.7 0.5; GRC 0.7 1.0; USA 0.4 0.5; DEU -0.3 0.0; GBR -0.4 -0.3; ARG -0.6 1.0"

APPENDIX_REFERENCE = {
    **_parse_p135(),
    **_parse_part1_and_z_tables(),
    "p146_gdp_ea": _parse_vec("IND 6.3 8.1; UAE 5.5 5.7; IDR 5.5 6.8; SAR 4.6 5.4; TUR 4.0 4.0; CHN 4.0 3.7; PLD 2.9 2.5; SAF 2.9 4.5; RUS 2.9 3.3; COL 2.8 4.3; SGP 2.6 2.8; MEX 2.5 3.9; CHI 2.4 2.8; SWE 2.3 1.8; AUS 2.1 2.1; ARG 2.0 2.9; TLD 1.9 2.8; HUN 1.9 1.7; CZK 1.9 1.9; KOR 1.8 1.3; BRZ 1.7 2.6; USA 1.4 1.5; GBR 1.3 1.1; NLD 1.2 0.9; JPN 1.2 1.1; CAN 1.2 1.3; PRT 1.1 0.9; BEL 0.9 0.2; FRA 0.9 0.3; NOR 0.8 -0.2; ESP 0.3 -0.2; CHE 0.2 0.2; GRC 0.0 -0.1; DEU -0.5 -0.7; ITA -0.5 -1.1", 0),
    "p149_gpw_ea": _parse_vec("IND 5.3 7.1; IDR 4.8 6.1; UAE 4.8 5.0; CHN 4.3 4.0; TUR 3.6 3.7; PLD 3.5 3.1; RUS 3.1 3.6; SAR 3.0 3.8; KOR 3.0 2.5; SGP 2.8 3.1; TLD 2.7 3.5; HUN 2.4 2.2; COL 2.3 3.8; CHI 2.2 2.6; JPN 1.9 1.9; SWE 1.9 1.5; SAF 1.9 3.5; PRT 1.9 1.7; CZK 1.8 1.9; MEX 1.7 3.1; BRZ 1.6 2.5; AUS 1.5 1.5; NLD 1.4 1.0; USA 1.2 1.3; ARG 1.2 2.1; BEL 1.1 0.3; FRA 1.0 0.4; ESP 1.0 0.6; GBR 0.9 0.7; GRC 0.9 0.8; CAN 0.9 1.0; NOR 0.6 -0.4; ITA 0.6 -0.0; DEU 0.6 0.4; CHE 0.5 0.5", 0),
    "p150_prod": _parse_vec("IND 6.1; IDR 5.0; CHN 5.0; TUR 4.5; UAE 4.2; SGP 3.7; KOR 3.6; SAR 3.3; RUS 3.2; TLD 3.0; COL 2.7; PLD 2.7; JPN 2.6; CHI 2.5; HUN 2.4; SWE 2.3; SAF 2.2; ARG 2.1; MEX 1.9; BRZ 1.6; USA 1.6; GBR 1.6; NLD 1.5; PRT 1.5; CZK 1.2; FRA 1.1; DEU 1.1; AUS 1.0; GRC 0.9; BEL 0.9; ESP 0.9; CAN 0.8; CHE 0.4; ITA 0.3; NOR 0.2"),
    "p151_debt_ea": _parse_vec(_P151_RAW, 0),
    "p151_unadj": _parse_vec(_P151_RAW, 1),
    "p159_pay_get": _parse_vec("IND 7.2; IDR 5.6; TUR 4.5; COL 4.4; CHN 4.3; RUS 4.0; SAF 4.0; TLD 3.7; BRZ 3.7; MEX 3.7; ARG 3.4; SAR 3.2; HUN 3.1; UAE 3.1; PLD 3.1; CHI 3.0; SGP 2.3; KOR 2.3; CZK 2.3; JPN 2.2; GRC 2.0; PRT 1.9; SWE 1.3; USA 1.2; AUS 1.2; ESP 1.2; CAN 1.1; GBR 1.1; ITA 1.0; FRA 0.8; BEL 0.7; NLD 0.5; DEU 0.5; CHE -0.4; NOR -0.9"),
    "p170_culture": _parse_vec("SGP 1.7; IND 1.6; UAE 1.5; CHN 1.1; IDR 1.0; KOR 1.0; TLD 0.6; SAR 0.6; CHE 0.5; USA 0.5; JPN 0.4; NLD 0.4; SWE 0.4; GBR 0.2; CHI 0.1; TUR 0.1; DEU 0.0; AUS -0.2; RUS -0.2; CAN -0.2; SAF -0.3; COL -0.3; NOR -0.3; MEX -0.4; PLD -0.5; HUN -0.5; FRA -0.6; PRT -0.7; ARG -0.8; BEL -0.8; CZK -0.9; BRZ -1.0; ESP -1.1; GRC -1.3; ITA -1.7"),
    "p164_qual_neg_cost": {k: -v for k, v in _parse_vec("IND -92; IDR -85; CHN -83; COL -83; RUS -82; MEX -75; BRZ -73; ARG -71; CHI -70; TLD -69; TUR -67; PLD -66; KOR -65; HUN -63; UAE -58; SGP -53; JPN -52; SAR -45; CZK -42; GRC -37; CAN -17; PRT -13; GBR -12; ESP -6; USA 0; AUS 4; ITA 4; SWE 13; DEU 33; BEL 38; FRA 59; NLD 64; CHE 92; NOR 106").items()},
    "p165_prod_neg_cost": {k: -v for k, v in _parse_vec("TUR -97; IND -95; IDR -90; COL -89; RUS -87; SAF -87; HUN -87; BRZ -84; SAR -82; PLD -81; MEX -80; ARG -80; UAE -79; TLD -78; CHI -78; CHN -78; SGP -66; KOR -65; CZK -61; GRC -60; JPN -52; PRT -41; ESP -38; ITA -26; CAN -22; SWE -21; DEU -18; GBR -17; BEL -5; FRA -1; USA 0; AUS 0; NLD 2; NOR 20; CHE 81").items()},
    "p165_work_hard": _parse_vec("IND 2.2; IDN 1.2; MEX 0.4; CHN 0.2; ARE 0.1; ARG 0.1; SAU 0.0; COL -0.1; THA -0.3; RUS -0.3; TUR -0.6; CHL -0.7; ZAF -0.7; POL -0.7; BRA -0.8; SGP -0.9; HUN -1.1; CZE -1.1; JPN -1.3; KOR -1.3; GBR -1.5; GRC -1.5; SWE -1.6; PRT -1.6; AUS -1.6; USA -1.6; CAN -1.6; BEL -1.9; FRA -1.9; ESP -1.9; ITA -2.0; NOR -2.0; CHE -2.0; NLD -2.0; DEU -2.2"),
    "p166_investing": _parse_vec("IND 3.6; IDN 2.6; CHN 1.6; ZAF 1.4; THA 1.3; BRA 1.0; TUR 0.9; COL 0.8; RUS 0.5; SAU 0.3; HUN 0.2; POL 0.2; CZE 0.1; CHL 0.1; JPN 0.0; MEX 0.0; PRT 0.0; ARG 0.0; KOR -0.1; ARE -0.1; SGP -0.2; GRC -0.2; ESP -0.4; ITA -0.5; AUS -0.5; FRA -0.5; SWE -0.5; USA -0.6; NLD -0.6; DEU -0.7; BEL -0.7; CHE -0.8; CAN -0.9; GBR -0.9; NOR -1.2"),
    "p172_corruption_sim_inc": _parse_vec("IND 3.8; IDN 1.8; CHL 1.4; JPN 1.1; ARE 1.0; SWE 0.9; CHN 0.9; NLD 0.9; SGP 0.8; GBR 0.6; DEU 0.6; THA 0.5; ZAF 0.5; COL 0.3; TUR 0.3; PRT 0.2; CAN 0.2; NOR 0.1; AUS 0.1; FRA 0.1; CHE 0.1; SAU 0.1; ARG 0.0; POL 0.0; BEL -0.1; BRA -0.5; GRC -0.6; USA -0.7; KOR -0.8; ESP -0.8; RUS -0.9; CZE -1.0; MEX -1.3; HUN -1.4; ITA -1.5"),
    "p172_corruption_world": _parse_order("SGP > CHE > NLD > NOR > SWE > ARE > DEU > AUS > GBR > JPN > CAN > BEL > USA > FRA > CHL > SAU > PRT > KOR > CHN > ESP > POL > IND > CZE > ITA > GRC > IDN > TUR > THA > HUN > ZAF > RUS > ARG > COL > BRA > MEX"),
    "p174_bureaucracy_sim_inc": _parse_vec("IND 3.9; ARE 3.3; SGP 3.0; CHN 3.0; THA 2.8; IDN 2.5; SAU 2.4; TUR 1.9; GBR 1.9; RUS 1.8; JPN 1.6; CHL 1.5; USA 1.4; ZAF 1.3; KOR 1.3; DEU 1.3; NLD 1.1; CAN 1.1; COL 1.1; SWE 1.0; CHE 0.9; AUS 0.9; NOR 0.8; FRA 0.7; PRT 0.6; MEX 0.6; POL 0.3; HUN 0.1; GRC 0.1; BEL 0.1; ARG -0.1; ESP -0.1; ITA -1.2; CZE -1.2; BRA -1.5"),
    "p174_bureaucracy_world": _parse_order("SGP > ARE > SAU > GBR > USA > CHN > CHE > NLD > NOR > DEU > JPN > CAN > AUS > SWE > THA > KOR > IND > FRA > TUR > RUS > CHL > IDN > BEL > PRT > POL > GRC > ESP > HUN > MEX > ZAF > COL > ITA > CZE > ARG > BRA"),
    "p176_rule_of_law_sim_inc": _parse_vec("SGP 2.4; THA 1.9; IND 1.8; SAU 1.6; ARE 1.5; ZAF 1.5; CHN 1.4; JPN 1.2; GBR 1.1; IDN 1.1; KOR 0.9; NOR 0.8; CHL 0.7; TUR 0.7; AUS 0.6; SWE 0.5; USA 0.5; CAN 0.4; FRA 0.4; NLD 0.2; DEU 0.2; ESP 0.1; CHE 0.0; BEL -0.1; RUS -0.3; COL -0.4; MEX -0.5; BRA -0.6; PRT -0.6; ARG -0.7; POL -0.8; HUN -0.8; CZE -1.1; GRC -1.9; ITA -2.1"),
    "p176_rule_of_law_world": _parse_order("SGP > ARE > NOR > SAU > GBR > USA > AUS > JPN > CHE > SWE > KOR > CAN > NLD > FRA > DEU > CHN > BEL > THA > ESP > CHL > ZAF > TUR > IDN > PRT > IND > CZE > RUS > HUN > POL > MEX > BRA > ITA > COL > ARG > GRC"),
    "p4_savoring": _parse_vec("USA 0.6; CHN 0.7; DEU -1.2; JPN -0.5; KOR 0.3; IND 0.9; GBR -1.4; FRA -2.5; RUS -0.8; SGP 2.1; AUS -0.7; TUR -1.0; CAN -0.9; CHE -1.3; BRA -2.2; NLD -1.5; IDN 0.5; ITA -2.0; ESP -1.5; SAU 2.0; MEX 0.4; ZAF -1.5; ARG -1.7"),
    "p178_savoring_sim_inc": _parse_vec("ARE 4.5; SGP 2.1; SAU 2.0; IND 0.9; CHN 0.7; USA 0.6; IDN 0.5; MEX 0.4; KOR 0.3; JPN -0.5; POL -0.6; AUS -0.7; RUS -0.8; SWE -0.8; CAN -0.9; TUR -1.0; DEU -1.2; HUN -1.2; NOR -1.3; THA -1.3; CHE -1.3; CZE -1.3; GBR -1.4; COL -1.4; ESP -1.5; NLD -1.5; ZAF -1.5; CHL -1.6; ARG -1.7; ITA -2.0; PRT -2.1; BRA -2.2; FRA -2.5; BEL -2.6; GRC -2.7"),
    "p180_innovation_sim_inc": _parse_vec("KOR 6.0; CHE 4.5; NLD 3.8; SWE 3.6; SGP 2.3; USA 2.1; CHN 2.0; DEU 1.5; IND 1.2; JPN 1.1; IDN 1.0; HUN 0.7; GBR 0.7; THA 0.6; TUR 0.0; FRA 0.0; CHL -0.1; BEL -0.1; COL -0.3; BRA -0.4; RUS -0.5; CZE -0.6; POL -0.8; NOR -0.9; AUS -1.0; PRT -1.1; CAN -1.4; ZAF -1.7; ARG -2.1; GRC -2.3; ARE -2.5; ITA -2.6; ESP -2.8; SAU -3.4; MEX -3.5"),
    "p180_innovation_world": _parse_order("KOR > CHE > SWE > NLD > USA > SGP > JPN > DEU > GBR > FRA > BEL > NOR > AUS > CAN > HUN > CZE > ARE > PRT > TUR > GRC > ITA > CHL > ESP > CHN > THA > BRA > POL > ARG > IDN > SAU > RUS > COL > IND > ZAF > MEX"),
    "p182_self_suff_sim_inc": _parse_vec("ARE 4.5; SGP 2.5; SAU 1.6; MEX 1.2; IDN 0.9; CHN 0.6; IND 0.4; USA 0.0; CHE -0.2; KOR -0.2; THA -0.2; RUS -0.7; CHL -1.0; CAN -1.1; JPN -1.1; AUS -1.2; ARG -1.2; COL -1.3; CZE -1.3; TUR -1.4; NLD -1.5; HUN -1.5; GBR -1.5; POL -1.6; NOR -1.9; ZAF -2.0; SWE -2.1; BRA -2.2; DEU -2.3; PRT -2.5; GRC -2.8; BEL -3.2; ESP -3.3; FRA -3.6; ITA -3.8"),
    "p182_self_suff_world": _parse_order("ARE > SGP > IDN > SAU > MEX > IND > CHN > THA > KOR > USA > RUS > ARG > CHE > COL > CHL > TUR > JPN > HUN > CAN > CZE > ZAF > POL > AUS > GBR > NLD > BRA > NOR > PRT > SWE > DEU > GRC > ESP > BEL > FRA > ITA"),
}

def _eval_row(label, pct_series, z_series, ref_dict, is_z_ref=False, note=""):
    common = [
        c for c, rv in ref_dict.items()
        if pd.notna(rv) and c in pct_series.index and pd.notna(pct_series[c]) and c in z_series.index and pd.notna(z_series[c])
    ]
    if len(common) < 5:
        return {
            "comparison": label, "n": len(common), "rho": np.nan,
            "pearson_z": np.nan, "mae_z": np.nan, "mae_z_24": np.nan,
            "strength": "insufficient_n", "note": note,
        }
    ref_v = [ref_dict[c] for c in common]
    pct_v = [pct_series[c] for c in common]
    z_v = [z_series[c] for c in common]
    rho = float(spearmanr(pct_v, ref_v)[0])
    if is_z_ref:
        z_arr = np.asarray(z_v, dtype=float)
        ref_arr = np.asarray(ref_v, dtype=float)
        r_z = float(pearsonr(z_arr, ref_arr)[0]) if (np.std(z_arr) > 1e-12 and np.std(ref_arr) > 1e-12) else np.nan
        mae_z = float(np.mean(np.abs(z_arr - ref_arr)))
        z_sd = float(np.std(z_arr, ddof=0))
        z_24 = (z_arr - float(np.mean(z_arr))) / z_sd if z_sd > 1e-12 else (z_arr - float(np.mean(z_arr)))
        mae_z_24 = float(np.mean(np.abs(z_24 - ref_arr)))
    else:
        r_z = np.nan
        mae_z = np.nan
        mae_z_24 = np.nan
    strength = "strong" if rho >= 0.7 else ("moderate" if rho >= 0.4 else "weak")
    return {
        "comparison": label, "n": len(common),
        "rho": round(rho, 3),
        "pearson_z": round(r_z, 3) if pd.notna(r_z) else np.nan,
        "mae_z": round(mae_z, 3) if pd.notna(mae_z) else np.nan,
        "mae_z_24": round(mae_z_24, 3) if pd.notna(mae_z_24) else np.nan,
        "strength": strength, "note": note,
    }

def _node_at(df_ns, path, yr=HIST_ASOF_YEAR, col="score"):
    return df_ns[(df_ns["node_path"] == path) & (df_ns["year"] == yr)].set_index("country_code")[col]

def _qual_at(df_qs, path, yr=HIST_ASOF_YEAR, col="score"):
    return df_qs[(df_qs["gauge_path"] == path) & (df_qs["year"] == yr)].set_index("country_code")[col]

def _build_val_table(df_ns, df_qs, df_emp_q, yr=HIST_ASOF_YEAR, flags=None):
    flg = REMEDIATION_FLAGS if flags is None else flags
    rmode_fn = make_resid_mode_fn(flg)
    cult_mode = "ols_spline" if flg.get("culture_resid_spline", False) else "ols_target"
    sav_mode_str = rmode_fn("productivity_gauge/culture/savoring_life_vs_achieving", "avg_hours_savoring")
    inn_mode_str = rmode_fn("productivity_gauge/culture/innovation", "inputs_rd_spend")
    ss_mode_str = rmode_fn("productivity_gauge/culture/self_sufficiency", "hard_work_hours")
    inv_mode = "cost_tilt:0.50" if flg.get("investing_cost_tilt", False) else WYP_COST_RESID_MODE
    indebt_note = (
        f"{flg['indebtedness_split']}; mon={flg['monetary_internal_split']}"
        if flg.get("monetary_redesign", False)
        else "75/25; real_policy_rate (+1)"
    )

    _emp_df = df_ns[(df_ns["node_path"] == "strength_determinants") & (df_ns["year"] == yr)].set_index("country_code")
    _empQ_df = df_emp_q[df_emp_q["year"] == yr].set_index("country_code")

    def _n_pair(path):
        return _node_at(df_ns, path, yr, "score"), _node_at(df_ns, path, yr, "score_z")

    def _q_pair(path):
        return _qual_at(df_qs, path, yr, "score"), _qual_at(df_qs, path, yr, "score_z")

    p1_avg_z = pd.concat([
        _node_at(df_ns, "strength_determinants", yr, "score_z"),
        _node_at(df_ns, "health_index", yr, "score_z"),
        _node_at(df_ns, "happiness_index", yr, "score_z"),
        _node_at(df_ns, "future_growth", yr, "score_z"),
    ], axis=1).mean(axis=1)

    _cmp3_pct = pd.concat([
        _node_at(df_ns, "productivity_gauge/what_you_pay_vs_what_you_get", yr, "score").rename("wyp"),
        _node_at(df_ns, "productivity_gauge/culture", yr, "score").rename("cul"),
        _node_at(df_ns, "infrastructure_and_investment", yr, "score").rename("inv"),
    ], axis=1).mean(axis=1)
    _cmp3_z = pd.concat([
        _node_at(df_ns, "productivity_gauge/what_you_pay_vs_what_you_get", yr, "score_z").rename("wyp"),
        _node_at(df_ns, "productivity_gauge/culture", yr, "score_z").rename("cul"),
        _node_at(df_ns, "infrastructure_and_investment", yr, "score_z").rename("inv"),
    ], axis=1).mean(axis=1)

    val_specs = [
        # Appendix p.135 (23 / 18 sovereigns; Reserve Quality omitted as ResT-only)
        ("p.135 Empire Total (empT)", _emp_df["score"], _emp_df["score_z"], APPENDIX_REFERENCE["empT"], False, ""),
        ("p.135 Empire Quality (empQ)", _empQ_df["score"], _empQ_df["score_z"], APPENDIX_REFERENCE["empQ"], False, "6 intensity-enabled dets (ResT-only)"),
        ("p.135 Education Total (EduT)", *_n_pair("strength_determinants/education"), APPENDIX_REFERENCE["EduT"], False, ""),
        ("p.135 Education Quality (EduQ)", *_q_pair("strength_determinants/education"), APPENDIX_REFERENCE["EduQ"], False, ""),
        ("p.135 Innovation Total (InnT)", *_n_pair("strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnT"], False, ""),
        ("p.135 Innovation Quality (InnQ)", *_q_pair("strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["InnQ"], False, ""),
        ("p.135 Competitiveness Total (CmpT)", _cmp3_pct, _cmp3_z, APPENDIX_REFERENCE["CmpT"], False, "p.135 Comp+Cul+Inv header (3-pillar composite)"),
        ("p.135 Military Total (MilT)", *_n_pair("strength_determinants/military"), APPENDIX_REFERENCE["MilT"], False, ""),
        ("p.135 Military Quality (MilQ)", *_q_pair("strength_determinants/military"), APPENDIX_REFERENCE["MilQ"], False, ""),
        ("p.135 Trade Total (TrdT)", *_n_pair("strength_determinants/trade"), APPENDIX_REFERENCE["TrdT"], False, "size_share=1.0"),
        ("p.135 Trade Quality (TrdQ)", *_q_pair("strength_determinants/trade"), APPENDIX_REFERENCE["TrdQ"], False, ""),
        ("p.135 Economic Output Total (EcoT)", *_n_pair("strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoT"], False, ""),
        ("p.135 Economic Output Quality (EcoQ)", *_q_pair("strength_determinants/economic_output"), APPENDIX_REFERENCE["EcoQ"], False, ""),
        ("p.135 Financial Center Total (FinT)", *_n_pair("strength_determinants/financial_center"), APPENDIX_REFERENCE["FinT"], False, f"fin_mode={flg.get('fin_center_mode', 'weighted')}"),
        ("p.135 Financial Center Quality (FinQ)", *_q_pair("strength_determinants/financial_center"), APPENDIX_REFERENCE["FinQ"], False, f"fin_mode={flg.get('fin_center_mode', 'weighted')}"),
        ("p.135 Reserve Currency Total (ResT)", *_n_pair("strength_determinants/reserve_currency"), APPENDIX_REFERENCE["ResT"], False, "ResT-only"),
        # Appendix pp.146-182 (35 sovereigns; Culture sub-pillars vs Similar Income, unadjusted RoL vs World)
        ("p.150 Productivity impact", *_n_pair("productivity_gauge"), APPENDIX_REFERENCE["p150_prod"], False, "Income-adjusted"),
        ("p.151 Indebtedness impact", *_n_pair("indebtedness_gauge"), APPENDIX_REFERENCE["p151_debt_ea"], False, indebt_note),
        ("p.151 Indebtedness (Unadjusted)", *_n_pair("indebtedness_gauge"), APPENDIX_REFERENCE["p151_unadj"], False, "Unadjusted formula output (no historical error adj.)"),
        ("p.159 What-you-pay-vs-get", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get"), APPENDIX_REFERENCE["p159_pay_get"], False, "Cost-adjusted (4 pillars)"),
        ("p.170 Culture impact", *_n_pair("productivity_gauge/culture"), APPENDIX_REFERENCE["p170_culture"], False, "6 equal pillars"),
        ("p.146 Real GDP growth (Future Growth)", *_n_pair("future_growth"), APPENDIX_REFERENCE["p146_gdp_ea"], False, "25% WA + 75% GPW"),
        ("p.149 Growth/worker (GPW)", *_n_pair("future_growth/growth_per_worker"), APPENDIX_REFERENCE["p149_gpw_ea"], False, "65% Prod + 35% Debt"),
        ("p.164 Edu cost-qual (cost ratio log)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj"), APPENDIX_REFERENCE["p164_qual_neg_cost"], False, "ln(y) - ln(NGDPDPC)"),
        ("p.165 Labor prod cost (log ratio)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj"), APPENDIX_REFERENCE["p165_prod_neg_cost"], False, "ln(y) - ln(NGDPDPC)"),
        ("p.165 Working Hard (35)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/working_hard"), APPENDIX_REFERENCE["p165_work_hard"], False, WYP_COST_RESID_MODE),
        ("p.166 Investing (35)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/investing"), APPENDIX_REFERENCE["p166_investing"], False, f"{inv_mode}; income_vol(+1)"),
        ("p.172 Culture: Corruption (35, Sim. Income)", *_n_pair("productivity_gauge/culture/corruption"), APPENDIX_REFERENCE["p172_corruption_sim_inc"], False, f"Similar Income; {cult_mode}"),
        ("p.174 Culture: Bureaucracy (35, Sim. Income)", *_n_pair("productivity_gauge/culture/bureaucracy"), APPENDIX_REFERENCE["p174_bureaucracy_sim_inc"], False, f"Similar Income; {cult_mode}"),
        ("p.176 Culture: Rule of Law (35, Sim. Income)", *_n_pair("productivity_gauge/culture/rule_of_law"), APPENDIX_REFERENCE["p176_rule_of_law_sim_inc"], False, f"Similar Income; {cult_mode}"),
        ("p.178 Culture: Savoring (35, Sim. Income)", *_n_pair("productivity_gauge/culture/savoring_life_vs_achieving"), APPENDIX_REFERENCE["p178_savoring_sim_inc"], False, f"Similar Income; bundle={flg.get('savoring_bundle')}; {sav_mode_str} resid"),
        ("p.180 Culture: Innovation (35, Sim. Income)", *_n_pair("productivity_gauge/culture/innovation"), APPENDIX_REFERENCE["p180_innovation_sim_inc"], False, f"Similar Income; {inn_mode_str} resid"),
        ("p.182 Culture: Self-Sufficiency (35, Sim. Income)", *_n_pair("productivity_gauge/culture/self_sufficiency"), APPENDIX_REFERENCE["p182_self_suff_sim_inc"], False, f"Similar Income; {ss_mode_str} resid"),
        ("p.176 Governance/RoL vs World RoL (35)", *_n_pair("governance_rule_of_law"), APPENDIX_REFERENCE["p176_rule_of_law_world"], False, "Relative to World (unadjusted)"),
        ("p.172 Governance/RoL vs World Corruption (35)", *_n_pair("governance_rule_of_law"), APPENDIX_REFERENCE["p172_corruption_world"], False, "Relative to World (unadjusted)"),
        # Part 1 Overview (p.2) & Per Capita Competitiveness (p.6)
        ("p.2 Health Gauge (Z)", *_n_pair("health_index"), APPENDIX_REFERENCE["p2_health"], True, "Part 1 Overview"),
        ("p.2 Happiness Gauge (Z)", *_n_pair("happiness_index"), APPENDIX_REFERENCE["p2_happy"], True, "Part 1 Overview"),
        ("p.2 Average 4-Pillar (Z)", p1_avg_z, p1_avg_z, APPENDIX_REFERENCE["p2_average"], True, "Strength+Health+Happy+FG (Z-avg)"),
        ("p.6 Per Capita Competitiveness (%)", *_n_pair("strength_determinants/competitiveness"), APPENDIX_REFERENCE["p6_cmp"], False, "Part 1 Per Capita table (WYPvG)"),
        ("p.6 Per Capita Competitiveness (%) [vs Productivity]", *_n_pair("productivity_gauge"), APPENDIX_REFERENCE["p6_cmp"], False, "Part 1 Per Capita table (diag vs productivity_gauge)"),
        # Current Readings Across Major Powers (pp.4-5 Z-scores, 23 sovereigns)
        ("p.4 Education (Z)", *_n_pair("strength_determinants/education"), APPENDIX_REFERENCE["p4_edu"], True, ""),
        ("p.4 Innovation & Tech (Z)", *_n_pair("strength_determinants/innovation_and_technology"), APPENDIX_REFERENCE["p4_inn"], True, ""),
        ("p.4 Competitiveness (Z)", *_n_pair("strength_determinants/competitiveness"), APPENDIX_REFERENCE["p4_cmp"], True, "Matches WYPvG"),
        ("p.4 Military (Z)", *_n_pair("strength_determinants/military"), APPENDIX_REFERENCE["p4_mil"], True, ""),
        ("p.4 Trade (Z)", *_n_pair("strength_determinants/trade"), APPENDIX_REFERENCE["p4_trd"], True, ""),
        ("p.4 Economic Output (Z)", *_n_pair("strength_determinants/economic_output"), APPENDIX_REFERENCE["p4_eco"], True, ""),
        ("p.4 Financial Center (Z)", *_n_pair("strength_determinants/financial_center"), APPENDIX_REFERENCE["p4_fin"], True, f"fin_mode={flg.get('fin_center_mode', 'weighted')}"),
        ("p.4 Reserve Currency (Z)", *_n_pair("strength_determinants/reserve_currency"), APPENDIX_REFERENCE["p4_res"], True, ""),
        ("p.4 Geology (Z)", *_n_pair("geology"), APPENDIX_REFERENCE["p4_geo"], True, "Standalone"),
        ("p.4 Resource Alloc Eff (Z)", *_n_pair("resource_allocation_efficiency"), APPENDIX_REFERENCE["p4_rae"], True, "Standalone"),
        ("p.4 Acts of Nature (Z)", *_n_pair("acts_of_nature"), APPENDIX_REFERENCE["p4_aon"], True, "Standalone"),
        ("p.4 Infrastructure & Inv (Z)", *_n_pair("infrastructure_and_investment"), APPENDIX_REFERENCE["p4_inf"], True, "Standalone"),
        ("p.4 Character/Civility (Z)", *_n_pair("character_determination_civility"), APPENDIX_REFERENCE["p4_cdc"], True, "Standalone"),
        ("p.4 Governance/RoL (Z)", *_n_pair("governance_rule_of_law"), APPENDIX_REFERENCE["p4_gov"], True, "Standalone"),
        ("p.4 Productivity (Z)", *_n_pair("productivity_gauge"), APPENDIX_REFERENCE["p4_prod"], True, "Income-adjusted"),
        ("p.4 What-you-pay-vs-get (Z)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get"), APPENDIX_REFERENCE["p4_wyp"], True, "Cost-adjusted (4 pillars)"),
        ("p.4 Education Prod (Z)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/education_cost_quality_adj"), APPENDIX_REFERENCE["p4_edu_prod"], True, "22 sovereigns (ZAF NaN)"),
        ("p.4 Labor Productivity (Z)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/labor_productivity_cost_adj"), APPENDIX_REFERENCE["p4_lab_prod"], True, "Cost-ratio log"),
        ("p.4 Working Hard (Z)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/working_hard"), APPENDIX_REFERENCE["p4_work_hard"], True, WYP_COST_RESID_MODE),
        ("p.4 Investing (Z)", *_n_pair("productivity_gauge/what_you_pay_vs_what_you_get/investing"), APPENDIX_REFERENCE["p4_investing"], True, f"{inv_mode}; income_vol(+1)"),
        ("p.4 Culture (Z)", *_n_pair("productivity_gauge/culture"), APPENDIX_REFERENCE["p4_culture"], True, "6 equal pillars"),
        ("p.4 Culture: Corruption (Z)", *_n_pair("productivity_gauge/culture/corruption"), APPENDIX_REFERENCE["p4_corr"], True, cult_mode),
        ("p.4 Culture: Bureaucracy (Z)", *_n_pair("productivity_gauge/culture/bureaucracy"), APPENDIX_REFERENCE["p4_bur"], True, cult_mode),
        ("p.4 Culture: Rule of Law (Z)", *_n_pair("productivity_gauge/culture/rule_of_law"), APPENDIX_REFERENCE["p4_rol_cul"], True, cult_mode),
        ("p.4 Culture: Savoring (Z)", *_n_pair("productivity_gauge/culture/savoring_life_vs_achieving"), APPENDIX_REFERENCE["p4_savoring"], True, f"bundle={flg.get('savoring_bundle')}; {sav_mode_str} resid"),
        ("p.4 Culture: Innovation (Z)", *_n_pair("productivity_gauge/culture/innovation"), APPENDIX_REFERENCE["p4_innov_cul"], True, f"{inn_mode_str} resid"),
        ("p.4 Culture: Self-Sufficiency (Z)", *_n_pair("productivity_gauge/culture/self_sufficiency"), APPENDIX_REFERENCE["p4_self_suff"], True, f"{ss_mode_str} resid"),
        ("p.4 Indebtedness (Z)", *_n_pair("indebtedness_gauge"), APPENDIX_REFERENCE["p4_indebt"], True, indebt_note),
        ("p.4 Happiness Index (Z)", *_n_pair("happiness_index"), APPENDIX_REFERENCE["p4_happy"], True, ""),
        ("p.4 Health Index (Z)", *_n_pair("health_index"), APPENDIX_REFERENCE["p4_health"], True, ""),
        ("p.4 Debt Burden (Z)", *_n_pair("indebtedness_gauge/debt_levels_and_flow"), APPENDIX_REFERENCE["p4_debt_burden"], True, "Debt levels/flow"),
        ("p.4 Wealth/Values Gap (Z)", *_n_pair("wealth_values_gap"), APPENDIX_REFERENCE["p4_wvg"], True, "Standalone"),
        ("p.4 Internal Conflict (Z)", *_n_pair("internal_conflict"), APPENDIX_REFERENCE["p4_int_conf"], True, "9 sovereigns in PDF"),
    ]
    return pd.DataFrame([_eval_row(lbl, ps, zs, ref, is_z, nt) for lbl, ps, zs, ref, is_z, nt in val_specs])

# V-2 & V-5 Validation Table: HIST_ASOF_YEAR = 2023 ONLY
df_val = _build_val_table(df_node_scores, df_quality_scores, df_empire_quality, HIST_ASOF_YEAR, flags=REMEDIATION_FLAGS)
print(f"\n=== V-2 & V-5 FULL REPORT VALIDATION ({HIST_ASOF_YEAR} ONLY) ===")
display(df_val)

# --- Workstream F: Read-Only Conditional Diagnostic for p.2 Average 4-Pillar (Z) ---
_p2_avg_row = df_val[df_val["comparison"] == "p.2 Average 4-Pillar (Z)"]
if not _p2_avg_row.empty and pd.notna(_p2_avg_row["rho"].iloc[0]) and float(_p2_avg_row["rho"].iloc[0]) < 0.84:
    _p2_ref = APPENDIX_REFERENCE["p2_average"]
    _p2_df = pd.DataFrame({
        "strength": _node_at(df_node_scores, "strength_determinants", HIST_ASOF_YEAR, "score_z"),
        "health": _node_at(df_node_scores, "health_index", HIST_ASOF_YEAR, "score_z"),
        "happiness": _node_at(df_node_scores, "happiness_index", HIST_ASOF_YEAR, "score_z"),
        "future_growth": _node_at(df_node_scores, "future_growth", HIST_ASOF_YEAR, "score_z"),
    }).reindex(list(_p2_ref.keys())).dropna()
    if len(_p2_df) >= 5:
        _p2_stds = _p2_df.std(ddof=0).round(3).to_dict()
        _p2_eq_var_z = ((_p2_df - _p2_df.mean()) / _p2_df.std(ddof=0).replace(0.0, np.nan)).mean(axis=1)
        _eq_res = _eval_row(
            "p.2 Average 4-Pillar (Z) [Dalio-23 equal-var diag]",
            _p2_eq_var_z, _p2_eq_var_z, _p2_ref, True,
            "Read-only diagnostic: equalized pillar std across Dalio-23",
        )
        print(f"\n=== WORKSTREAM F DIAGNOSTIC: p.2 Average 4-Pillar (Z) rho={_p2_avg_row['rho'].iloc[0]} < 0.84 ===")
        print("Within-Dalio-23 pillar stds:", _p2_stds)
        display(pd.DataFrame([_eq_res]))

# --- V-3: Empire Score Sensitivities (HIST_ASOF_YEAR = 2023) ---
print(f"\n=== V-3 EMPIRE SCORE SENSITIVITIES ({HIST_ASOF_YEAR}) ===")
_dets = list(EMPIRE_RAW.keys())
_eq_emp_pct = pd.concat([_node_at(df_node_scores, f"strength_determinants/{d}", HIST_ASOF_YEAR, "score").rename(d) for d in _dets], axis=1).mean(axis=1)
_eq_emp_z = pd.concat([_node_at(df_node_scores, f"strength_determinants/{d}", HIST_ASOF_YEAR, "score_z").rename(d) for d in _dets], axis=1).mean(axis=1)
_cmp_comp_pct = pd.concat([
    _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get", HIST_ASOF_YEAR, "score").rename("wyp"),
    _node_at(df_node_scores, "productivity_gauge/culture", HIST_ASOF_YEAR, "score").rename("cul"),
    _node_at(df_node_scores, "infrastructure_and_investment", HIST_ASOF_YEAR, "score").rename("inv"),
], axis=1).mean(axis=1)
_cmp_comp_z = pd.concat([
    _node_at(df_node_scores, "productivity_gauge/what_you_pay_vs_what_you_get", HIST_ASOF_YEAR, "score_z").rename("wyp"),
    _node_at(df_node_scores, "productivity_gauge/culture", HIST_ASOF_YEAR, "score_z").rename("cul"),
    _node_at(df_node_scores, "infrastructure_and_investment", HIST_ASOF_YEAR, "score_z").rename("inv"),
], axis=1).mean(axis=1)

display(pd.DataFrame([
    _eval_row("Empire Equal 1/8 weights vs empT", _eq_emp_pct, _eq_emp_z, APPENDIX_REFERENCE["empT"], False, "Equal-weight sensitivity"),
    _eval_row("Comp+Culture+Invest composite vs p.135 CmpT", _cmp_comp_pct, _cmp_comp_z, APPENDIX_REFERENCE["CmpT"], False, "p.135 header sensitivity"),
]))

# --- Provenance Distributions: weight_present vs imputed_share across DALIO_35, UNIVERSE ---
print(f"\n=== PROVENANCE SUMMARY: weight_present vs imputed_share ({TARGET_END_YEAR}) ===")
_prov_nodes = [
    "strength_determinants", "productivity_gauge", "indebtedness_gauge",
    "future_growth", "health_index", "happiness_index",
    "resource_allocation_efficiency", "acts_of_nature", "internal_conflict",
]
_prov_rows = []
_ns_cur = df_node_scores[(df_node_scores["year"] == TARGET_END_YEAR) & (df_node_scores["node_path"].isin(_prov_nodes))]
_eq_cur = df_empire_quality[df_empire_quality["year"] == TARGET_END_YEAR].assign(node_path="empire_quality")
_prov_all = pd.concat([
    _ns_cur[["country_code", "node_path", "weight_present", "imputed_share"]],
    _eq_cur[["country_code", "node_path", "weight_present", "imputed_share"]],
], ignore_index=True)

for grp_name, grp_set in [("DALIO_35", set(DALIO_35)), ("UNIVERSE", set(UNIVERSE))]:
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
OK: APPENDIX_GAUGE_MAP nodes with 0 scores at 2026: none
OK: Bronze & master audit passed across 33 caches (year in [2000, 2026], 250 UNIVERSE, clean BLOC_CODES isolation).
OK: Per-year S-3 invariants passed (0 dead, 0 dropped, all leaves >= 1 live component in [2022..2026], all components live in [2022..2025]).
OK: Single-spine rank monotonicity (spearmanr == 1.0), bounds [0,100] & [-4.5,4.5], and zero-NaN parquet persistence verified.
OK: Euro Area & BGR=2026 gating verified (20 EA in 2025, 21 EA in 2026, BGR 0.0 shares & 0 XM rates pre-2026).
OK: Ultra-sparse/zero-macro entities (['ATA', 'BVT', 'HMD', 'VAT']) excluded; LANDLOCKED LSCI & UCDP zero-fill checks passed.
WARN: rank_support mismatches found:
           indicator_code calib_mode  year  n_comp_scored  _mult  n_observed  \
2350  OECD.MIN_WAGE_RATIO        ols  2007            432      1          30   
2351  OECD.MIN_WAGE_RATIO        ols  2008            432      1          30   
2352  OECD.MIN_WAGE_RATIO        ols  2009            432      1          30   
2353  OECD.MIN_WAGE_RATIO        ols  2010            432      1          32   
2354  OECD.MIN_WAGE_RATIO        ols  2011            434      1          32   
2355  OECD.MIN_WAGE_RATIO        ols  2012            434      1          32   
2356  OECD.MIN_WAGE_RATIO        ols  2013            434      1          32   
2357  OECD.MIN_WAGE_RATIO        ols  2014            434      1          32   
2358  OECD.MIN_WAGE_RATIO        ols  2015            434      1          33   
2359  OECD.MIN_WAGE_RATIO        ols  2016            434      1          33   
2360  OECD.MIN_WAGE_RATIO        ols  2017            434      1          33   
2361  OECD.MIN_WAGE_RATIO        ols  2018            434      1          33   
2362  OECD.MIN_WAGE_RATIO        ols  2019            434      1          33   
2363  OECD.MIN_WAGE_RATIO        ols  2020            434      1          33   
2364  OECD.MIN_WAGE_RATIO        ols  2021            434      1          33   
2365  OECD.MIN_WAGE_RATIO        ols  2022            434      1          33   
2366  OECD.MIN_WAGE_RATIO        ols  2023            434      1          33   
2367  OECD.MIN_WAGE_RATIO        ols  2024            434      1          33   
2368  OECD.MIN_WAGE_RATIO        ols  2025            432      1          33   
2369  OECD.MIN_WAGE_RATIO        ols  2026            432      1          33   

      n_ranked  
2350       216  
2351       216  
2352       216  
2353       216  
2354       217  
2355       217  
2356       217  
2357       217  
2358       217  
2359       217  
2360       217  
2361       217  
2362       217  
2363       217  
2364       217  
2365       217  
2366       217  
2367       217  
2368       216  
2369       216  
OK: Provenance bounds (0 <= wp, imp; wp + imp <= 1.0) verified across all tables.
INFO: Eurozone-5 monetary_policy rate observed in 2026: 5/5
OK: Kinded leaves with quality_weight sum != 1.0: none
OK: All 13 weight locks + culture/innovation 50/50 split passed.
INFO: D15 Empire weights: {'economic_output': 0.16, 'financial_center': 0.16, 'reserve_currency': 0.128, 'military': 0.128, 'innovation_and_technology': 0.128, 'trade': 0.106, 'education': 0.106, 'competitiveness': 0.085}

=== V-1 2025 -> 2026 OPERATIONAL CONTINUITY DIAGNOSTIC ===
INFO: 3 active-component state/code transitions between 2025 and 2026:

```csv
,gauge,leaf_path,component,state_2025,code_2025,state_2026,code_2026
32,geology,geology,freshwater_resources,live,ER.H2O.INTR.K3,inactive,
43,happiness_index,happiness_index,share_reported_happy,live,OWID.HAPPY,inactive,
68,infrastructure_and_investment,infrastructure_and_investment,logistics_perf,live,LP.LPI.OVRL.XQ,inactive,
```

```csv
,node_path,n_universe,rho_25_26_universe,n_dalio35,rho_25_26_dalio35
0,geology,216,0.984,35,0.973
1,happiness_index,216,0.649,35,0.740
2,infrastructure_and_investment,216,0.989,35,0.966
```

INFO: V-1 QA invariant summary: 1 warnings/failures logged.

=== V-2 & V-5 FULL REPORT VALIDATION (2023 ONLY) ===

```csv
,comparison,n,rho,pearson_z,mae_z,mae_z_24,strength,note
0,p.135 Empire Total (empT),23,0.841,NaN,NaN,NaN,strong,
1,p.135 Empire Quality (empQ),23,0.955,NaN,NaN,NaN,strong,6 intensity-enabled dets (ResT-only)
2,p.135 Education Total (EduT),23,0.887,NaN,NaN,NaN,strong,
3,p.135 Education Quality (EduQ),23,0.881,NaN,NaN,NaN,strong,
4,p.135 Innovation Total (InnT),23,0.965,NaN,NaN,NaN,strong,
5,p.135 Innovation Quality (InnQ),23,0.919,NaN,NaN,NaN,strong,
6,p.135 Competitiveness Total (CmpT),23,0.762,NaN,NaN,NaN,strong,p.135 Comp+Cul+Inv header (3-pillar composite)
7,p.135 Military Total (MilT),23,0.833,NaN,NaN,NaN,strong,
8,p.135 Military Quality (MilQ),23,0.982,NaN,NaN,NaN,strong,
9,p.135 Trade Total (TrdT),23,0.951,NaN,NaN,NaN,strong,size_share=1.0
10,p.135 Trade Quality (TrdQ),23,0.964,NaN,NaN,NaN,strong,
11,p.135 Economic Output Total (EcoT),23,0.892,NaN,NaN,NaN,strong,
12,p.135 Economic Output Quality (EcoQ),23,0.990,NaN,NaN,NaN,strong,
13,p.135 Financial Center Total (FinT),23,0.869,NaN,NaN,NaN,strong,fin_mode=weighted_s60
14,p.135 Financial Center Quality (FinQ),23,0.786,NaN,NaN,NaN,strong,fin_mode=weighted_s60
15,p.135 Reserve Currency Total (ResT),18,0.835,NaN,NaN,NaN,strong,ResT-only
16,p.150 Productivity impact,35,0.816,NaN,NaN,NaN,strong,Income-adjusted
17,p.151 Indebtedness impact,35,0.615,NaN,NaN,NaN,moderate,"(0.75, 0.25); mon=(0.5, 0.5)"
18,p.151 Indebtedness (Unadjusted),35,0.650,NaN,NaN,NaN,moderate,Unadjusted formula output (no historical error adj.)
19,p.159 What-you-pay-vs-get,35,0.937,NaN,NaN,NaN,strong,Cost-adjusted (4 pillars)
20,p.170 Culture impact,35,0.793,NaN,NaN,NaN,strong,6 equal pillars
21,p.146 Real GDP growth (Future Growth),35,0.823,NaN,NaN,NaN,strong,25% WA + 75% GPW
22,p.149 Growth/worker (GPW),35,0.713,NaN,NaN,NaN,strong,65% Prod + 35% Debt
23,p.164 Edu cost-qual (cost ratio log),34,0.881,NaN,NaN,NaN,strong,ln(y) - ln(NGDPDPC)
24,p.165 Labor prod cost (log ratio),35,0.877,NaN,NaN,NaN,strong,ln(y) - ln(NGDPDPC)
25,p.165 Working Hard (35),35,0.878,NaN,NaN,NaN,strong,cost_tilt:0.35
26,p.166 Investing (35),35,0.793,NaN,NaN,NaN,strong,cost_tilt:0.50; income_vol(+1)
27,"p.172 Culture: Corruption (35, Sim. Income)",35,0.597,NaN,NaN,NaN,moderate,Similar Income; ols_spline
28,"p.174 Culture: Bureaucracy (35, Sim. Income)",35,0.529,NaN,NaN,NaN,moderate,Similar Income; ols_spline
29,"p.176 Culture: Rule of Law (35, Sim. Income)",35,0.563,NaN,NaN,NaN,moderate,Similar Income; ols_spline
30,"p.178 Culture: Savoring (35, Sim. Income)",35,0.585,NaN,NaN,NaN,moderate,Similar Income; bundle=2part; ols resid
31,"p.180 Culture: Innovation (35, Sim. Income)",35,0.755,NaN,NaN,NaN,strong,Similar Income; ols resid
32,"p.182 Culture: Self-Sufficiency (35, Sim. Income)",35,0.758,NaN,NaN,NaN,strong,Similar Income; ols resid
33,p.176 Governance/RoL vs World RoL (35),35,0.638,NaN,NaN,NaN,moderate,Relative to World (unadjusted)
34,p.172 Governance/RoL vs World Corruption (35),35,0.880,NaN,NaN,NaN,strong,Relative to World (unadjusted)
35,p.2 Health Gauge (Z),23,0.976,0.990,0.734,1.276,strong,Part 1 Overview
36,p.2 Happiness Gauge (Z),23,0.807,0.846,0.348,0.815,strong,Part 1 Overview
37,p.2 Average 4-Pillar (Z),23,0.810,0.862,0.470,0.556,strong,Strength+Health+Happy+FG (Z-avg)
38,p.6 Per Capita Competitiveness (%),23,0.544,NaN,NaN,NaN,moderate,Part 1 Per Capita table (WYPvG)
39,p.6 Per Capita Competitiveness (%) [vs Productivity],23,0.480,NaN,NaN,NaN,moderate,Part 1 Per Capita table (diag vs productivity_gauge)
40,p.4 Education (Z),23,0.890,0.833,2.557,0.692,strong,
41,p.4 Innovation & Tech (Z),23,0.984,0.871,2.288,0.555,strong,
42,p.4 Competitiveness (Z),23,0.896,0.947,0.822,0.288,strong,Matches WYPvG
43,p.4 Military (Z),23,0.828,0.874,2.005,0.557,strong,
44,p.4 Trade (Z),23,0.975,0.863,2.189,0.758,strong,
45,p.4 Economic Output (Z),23,0.885,0.906,2.825,0.697,strong,
46,p.4 Financial Center (Z),23,0.927,0.751,2.463,0.641,strong,fin_mode=weighted_s60
47,p.4 Reserve Currency (Z),18,0.835,0.561,1.792,0.609,strong,
48,p.4 Geology (Z),23,0.854,0.850,0.998,0.418,strong,Standalone
49,p.4 Resource Alloc Eff (Z),23,0.730,0.708,0.964,0.646,strong,Standalone
50,p.4 Acts of Nature (Z),23,0.740,0.659,1.212,0.817,strong,Standalone
51,p.4 Infrastructure & Inv (Z),23,0.906,0.896,2.218,0.529,strong,Standalone
52,p.4 Character/Civility (Z),23,0.860,0.777,1.189,0.628,strong,Standalone
53,p.4 Governance/RoL (Z),23,0.852,0.798,1.005,0.632,strong,Standalone
54,p.4 Productivity (Z),23,0.813,0.896,0.927,0.705,strong,Income-adjusted
55,p.4 What-you-pay-vs-get (Z),23,0.907,0.954,1.015,0.464,strong,Cost-adjusted (4 pillars)
56,p.4 Education Prod (Z),22,0.842,0.751,1.198,0.689,strong,22 sovereigns (ZAF NaN)
57,p.4 Labor Productivity (Z),23,0.897,0.802,1.155,0.743,strong,Cost-ratio log
58,p.4 Working Hard (Z),23,0.843,0.852,0.525,0.959,strong,cost_tilt:0.35
59,p.4 Investing (Z),23,0.829,0.872,0.659,0.430,strong,cost_tilt:0.50; income_vol(+1)
60,p.4 Culture (Z),23,0.784,0.796,0.863,0.559,strong,6 equal pillars
61,p.4 Culture: Corruption (Z),23,0.613,0.458,0.964,0.887,moderate,ols_spline
62,p.4 Culture: Bureaucracy (Z),23,0.466,0.563,1.088,1.325,moderate,ols_spline
63,p.4 Culture: Rule of Law (Z),23,0.441,0.555,1.007,0.871,moderate,ols_spline
64,p.4 Culture: Savoring (Z),23,0.637,0.644,0.966,0.891,moderate,bundle=2part; ols resid
65,p.4 Culture: Innovation (Z),23,0.850,0.867,1.275,1.332,strong,ols resid
66,p.4 Culture: Self-Sufficiency (Z),23,0.748,0.668,1.028,1.244,strong,ols resid
67,p.4 Indebtedness (Z),23,0.705,0.741,1.168,0.705,strong,"(0.75, 0.25); mon=(0.5, 0.5)"
68,p.4 Happiness Index (Z),23,0.811,0.844,0.353,0.822,strong,
69,p.4 Health Index (Z),23,0.969,0.990,0.734,1.270,strong,
70,p.4 Debt Burden (Z),23,0.695,0.697,1.187,0.575,moderate,Debt levels/flow
71,p.4 Wealth/Values Gap (Z),23,0.707,0.771,0.773,0.678,strong,Standalone
72,p.4 Internal Conflict (Z),9,0.611,0.742,0.616,0.644,moderate,9 sovereigns in PDF
```

=== WORKSTREAM F DIAGNOSTIC: p.2 Average 4-Pillar (Z) rho=0.81 < 0.84 ===
Within-Dalio-23 pillar stds: {'strength': 0.933, 'health': 0.569, 'happiness': 0.775, 'future_growth': 1.032}

```csv
,comparison,n,rho,pearson_z,mae_z,mae_z_24,strength,note
0,p.2 Average 4-Pillar (Z) [Dalio-23 equal-var diag],23,0.876,0.912,0.362,0.526,strong,Read-only diagnostic: equalized pillar std across Dalio-23
```

=== V-3 EMPIRE SCORE SENSITIVITIES (2023) ===

```csv
,comparison,n,rho,pearson_z,mae_z,mae_z_24,strength,note
0,Empire Equal 1/8 weights vs empT,23,0.891,NaN,NaN,NaN,strong,Equal-weight sensitivity
1,Comp+Culture+Invest composite vs p.135 CmpT,23,0.762,NaN,NaN,NaN,strong,p.135 header sensitivity
```

=== PROVENANCE SUMMARY: weight_present vs imputed_share (2026) ===

```csv
,cohort,gauge,n_countries,wp_mean,wp_median,wp_p10,imp_mean,imp_median,imp_p90
0,DALIO_35,acts_of_nature,35,0.990,1.000,1.000,0.010,0.000,0.000
1,DALIO_35,empire_quality,35,0.906,0.919,0.836,0.094,0.081,0.164
2,DALIO_35,future_growth,35,0.957,0.989,0.882,0.043,0.011,0.118
3,DALIO_35,happiness_index,35,1.000,1.000,1.000,0.000,0.000,0.000
4,DALIO_35,health_index,35,0.962,1.000,0.885,0.038,0.000,0.115
5,DALIO_35,indebtedness_gauge,35,0.946,1.000,0.850,0.054,0.000,0.150
6,DALIO_35,internal_conflict,35,0.938,1.000,0.850,0.062,0.000,0.150
7,DALIO_35,productivity_gauge,35,0.941,0.980,0.816,0.059,0.020,0.184
8,DALIO_35,resource_allocation_efficiency,35,0.966,1.000,0.800,0.034,0.000,0.200
9,DALIO_35,strength_determinants,35,0.937,0.936,0.891,0.063,0.064,0.109
10,UNIVERSE,acts_of_nature,216,0.901,1.000,0.333,0.099,0.000,0.667
11,UNIVERSE,empire_quality,216,0.657,0.693,0.293,0.343,0.307,0.707
12,UNIVERSE,future_growth,216,0.721,0.740,0.417,0.279,0.260,0.583
13,UNIVERSE,happiness_index,216,0.868,1.000,0.000,0.132,0.000,1.000
14,UNIVERSE,health_index,216,0.863,0.925,0.625,0.137,0.075,0.375
15,UNIVERSE,indebtedness_gauge,216,0.516,0.425,0.175,0.484,0.575,0.825
16,UNIVERSE,internal_conflict,216,0.793,0.850,0.450,0.207,0.150,0.550
17,UNIVERSE,productivity_gauge,216,0.692,0.744,0.265,0.308,0.256,0.735
18,UNIVERSE,resource_allocation_efficiency,216,0.766,0.900,0.200,0.234,0.100,0.800
19,UNIVERSE,strength_determinants,216,0.727,0.755,0.433,0.273,0.245,0.567
```

```python
# [EXP 1] Bug-Fix Verification, Fast Exact 2023 Evaluator & Isolated Counterfactual Attribution
import time
import numpy as np
import pandas as pd
from collections import defaultdict
from scipy.stats import spearmanr

OLDER_RHO = {
    "p.135 Empire Total (empT)": 0.816, "p.135 Empire Quality (empQ)": 0.955,
    "p.135 Education Total (EduT)": 0.870, "p.135 Education Quality (EduQ)": 0.883,
    "p.135 Innovation Total (InnT)": 0.965, "p.135 Innovation Quality (InnQ)": 0.919,
    "p.135 Competitiveness Total (CmpT)": 0.743, "p.135 Military Total (MilT)": 0.833,
    "p.135 Military Quality (MilQ)": 0.982, "p.135 Trade Total (TrdT)": 0.951,
    "p.135 Trade Quality (TrdQ)": 0.964, "p.135 Economic Output Total (EcoT)": 0.911,
    "p.135 Economic Output Quality (EcoQ)": 0.990, "p.135 Financial Center Total (FinT)": 0.863,
    "p.135 Financial Center Quality (FinQ)": 0.811, "p.135 Reserve Currency Total (ResT)": 0.835,
    "p.150 Productivity impact": 0.839, "p.151 Indebtedness impact": 0.610,
    "p.151 Indebtedness (Unadjusted)": 0.634, "p.159 What-you-pay-vs-get": 0.936,
    "p.170 Culture impact": 0.817, "p.146 Real GDP growth (Future Growth)": 0.829,
    "p.149 Growth/worker (GPW)": 0.718, "p.164 Edu cost-qual (cost ratio log)": 0.882,
    "p.165 Labor prod cost (log ratio)": 0.877, "p.165 Working Hard (35)": 0.881,
    "p.166 Investing (35)": 0.792, "p.172 Culture: Corruption (35, Sim. Income)": 0.588,
    "p.174 Culture: Bureaucracy (35, Sim. Income)": 0.528, "p.176 Culture: Rule of Law (35, Sim. Income)": 0.568,
    "p.178 Culture: Savoring (35, Sim. Income)": 0.590, "p.180 Culture: Innovation (35, Sim. Income)": 0.753,
    "p.182 Culture: Self-Sufficiency (35, Sim. Income)": 0.808, "p.176 Governance/RoL vs World RoL (35)": 0.638,
    "p.172 Governance/RoL vs World Corruption (35)": 0.880, "p.2 Health Gauge (Z)": 0.976,
    "p.2 Happiness Gauge (Z)": 0.782, "p.2 Average 4-Pillar (Z)": 0.800,
    "p.6 Per Capita Competitiveness (%)": 0.545, "p.6 Per Capita Competitiveness (%) [vs Productivity]": 0.491,
    "p.4 Education (Z)": 0.881, "p.4 Innovation & Tech (Z)": 0.984,
    "p.4 Competitiveness (Z)": 0.896, "p.4 Military (Z)": 0.828,
    "p.4 Trade (Z)": 0.975, "p.4 Economic Output (Z)": 0.903,
    "p.4 Financial Center (Z)": 0.886, "p.4 Reserve Currency (Z)": 0.835,
    "p.4 Geology (Z)": 0.855, "p.4 Resource Alloc Eff (Z)": 0.730,
    "p.4 Acts of Nature (Z)": 0.742, "p.4 Infrastructure & Inv (Z)": 0.910,
    "p.4 Character/Civility (Z)": 0.860, "p.4 Governance/RoL (Z)": 0.852,
    "p.4 Productivity (Z)": 0.809, "p.4 What-you-pay-vs-get (Z)": 0.907,
    "p.4 Education Prod (Z)": 0.843, "p.4 Labor Productivity (Z)": 0.897,
    "p.4 Working Hard (Z)": 0.843, "p.4 Investing (Z)": 0.827,
    "p.4 Culture (Z)": 0.785, "p.4 Culture: Corruption (Z)": 0.595,
    "p.4 Culture: Bureaucracy (Z)": 0.466, "p.4 Culture: Rule of Law (Z)": 0.440,
    "p.4 Culture: Savoring (Z)": 0.645, "p.4 Culture: Innovation (Z)": 0.808,
    "p.4 Culture: Self-Sufficiency (Z)": 0.782, "p.4 Indebtedness (Z)": 0.705,
    "p.4 Happiness Index (Z)": 0.787, "p.4 Health Index (Z)": 0.969,
    "p.4 Debt Burden (Z)": 0.686, "p.4 Wealth/Values Gap (Z)": 0.704,
    "p.4 Internal Conflict (Z)": 0.669,
}
LATEST_RHO = df_val.set_index("comparison")["rho"].to_dict()

def make_resid_mode_fn_exp(flags):
    base_fn = make_resid_mode_fn(flags)
    overrides = flags.get("culture_resid_overrides") or {}
    if not overrides:
        return base_fn
    def _fn(leaf_path, comp_name):
        if leaf_path.startswith("productivity_gauge/culture/"):
            sub = leaf_path.rsplit("/", 1)[-1]
            if sub in overrides:
                return overrides[sub]
        return base_fn(leaf_path, comp_name)
    return _fn

def build_gauge_trees_exp(flags, s2_pass_fn=_s2_pass):
    """
    Patched build_gauge_trees:
    1) Fixes duplicate rigidity_min_wage & orphaned include_oecd_retire in self_suff_comps.
    2) Exposes unlocked structural weights (fin_center custom, eco_size_share, infra_size_share, internal_conflict).
    """
    base_flags = (
        {**flags, "fin_center_mode": "weighted_s60"}
        if flags.get("fin_center_mode") == "custom"
        else flags
    )
    trees = build_gauge_trees(base_flags, s2_pass_fn=s2_pass_fn)

    # 1. Clean self_sufficiency (preserving exact Appendix weights unless components toggled off)
    ss_comps = [
        comp("hard_work_hours", 0.25, HOURS_WORKED_WEEKLY(), "appendix", 181, [28]),
        comp("hard_work_lfpr", 1/12, [alt("SL.TLF.CACT.MA.ZS", "exact", +1)], "appendix", 181, [33]),
        comp("gov_support_transfers", 0.125, [alt("GC.XPN.TRFT.ZS", "exact", -1)], "appendix", 181, ["W19"]),
        comp("gov_support_outlays", 0.125, [alt("GC.XPN.TOTL.GD.ZS", "exact", -1), alt("IMF.GGX_NGDP", "substitute_source", -1)], "appendix", 181, ["W20"]),
        comp("rigidity_hiring_firing", 1/12, [alt("OECD.EPL", "exact", -1)], "appendix", 181, ["EPL"]),
    ]
    if flags.get("include_oecd_retire_in_self_suff", False) and s2_pass_fn("OECD.EFFECTIVE_RETIREMENT_AGE"):
        ss_comps.append(comp("hard_work_retire_age", 1/12, [alt("OECD.EFFECTIVE_RETIREMENT_AGE", "exact", +1)], "appendix", 181, ["RETIRE"]))
    if s2_pass_fn("ILO.COLLECTIVE_BARGAINING_COVERAGE"):
        ss_comps.append(comp("rigidity_collective_bargaining", 1/12, [alt("ILO.COLLECTIVE_BARGAINING_COVERAGE", "exact", -1)], "appendix", 181, ["ILO_CB"]))
    if flags.get("include_oecd_min_wage", False) and s2_pass_fn("OECD.MIN_WAGE_RATIO"):
        ss_comps.append(comp("rigidity_min_wage", 1/12, [alt("OECD.MIN_WAGE_RATIO", "exact", -1)], "appendix", 181, ["ILO_MINW"]))
    trees["productivity_gauge"]["children"]["culture"]["children"]["self_sufficiency"]["components"] = norm(ss_comps)

    # 2. Optional custom Financial Center weights (unlocked)
    if flags.get("fin_center_mode") == "custom":
        fin_sz_sh = float(flags.get("fin_size_share", 0.60))
        sz_w = list(flags.get("fin_size_weights", [0.2] * 5))
        in_w = list(flags.get("fin_int_weights", [0.4, 0.3, 0.1, 0.1, 0.1]))
        fin_comps = [
            comp("market_cap", sz_w[0], [alt("CM.MKT.LCAP.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("traded_value", sz_w[1], [alt("CM.MKT.TRAD.CD", "exact", +1)], "appendix_concept", 132, kind="size"),
            comp("intl_debt_sec", sz_w[2], [alt("BIS.DEBT_SEC.OUTSTANDING", "exact", +1)], "appendix_concept", 132, ["BIS_FX"], kind="size"),
            comp("banking_claims", sz_w[3], [alt("BIS.LBS.CROSSBORDER_CLAIMS", "exact", +1)], "appendix", 132, [5], kind="size"),
            comp("fx_turnover", sz_w[4], [alt("BIS.FX_TURNOVER_VALUE", "exact", +1)], "appendix", 132, [38], kind="size"),
            comp("market_cap_gdp", in_w[0], [alt("CM.MKT.LCAP.GD.ZS", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("turnover_ratio", in_w[1], [alt("CM.MKT.TRNR", "exact", +1)], "appendix_concept", 132, kind="intensity"),
            comp("intl_debt_sec_gdp", in_w[2], [alt("DERIVED.BIS_DEBT_SEC_PCT_GDP", "exact", +1)], "appendix_concept", 135, ["BIS_FX"], kind="intensity"),
            comp("banking_claims_gdp", in_w[3], [alt("DERIVED.BIS_CLAIMS_PCT_GDP", "exact", +1)], "appendix", 135, [5], kind="intensity"),
            comp("fx_turnover_gdp", in_w[4], [alt("DERIVED.BIS_FX_TURNOVER_PCT_GDP", "exact", +1)], "appendix", 135, [38], kind="intensity"),
        ]
        fc_node = trees["strength_determinants"]["children"]["financial_center"]
        fc_node["size_share"] = fin_sz_sh
        fc_node["components"] = kinded(fin_sz_sh, fin_comps)

    # 3. Optional Economic Output size_share (unlocked)
    if "eco_size_share" in flags:
        eco_sh = float(flags["eco_size_share"])
        eo_node = trees["strength_determinants"]["children"]["economic_output"]
        eo_node["size_share"] = eco_sh
        eo_node["components"] = kinded(eco_sh, [
            comp("gdp_ppp", 0, [alt("IMF.PPPGDP", "exact", +1), alt("NY.GDP.MKTP.PP.KD", "substitute_source", +1)], "appendix_concept", 132, kind="size"),
            comp("gdp_pc_ppp", 0, [alt("IMF.PPPPC", "exact", +1), alt("NY.GDP.PCAP.PP.KD", "substitute_source", +1)], "appendix_concept", 132, kind="intensity"),
        ])

    # 4. Optional Infrastructure size_share (unlocked)
    if "infra_size_share" in flags:
        inf_sh = float(flags["infra_size_share"])
        inf_node = trees["infrastructure_and_investment"]
        inf_node["size_share"] = inf_sh
        for c in inf_node["components"]:
            c["weight"] = 0.0
        inf_node["components"] = kinded(inf_sh, inf_node["components"])

    # 5. Optional Internal Conflict weights (unlocked; strikes combined <= 0.15)
    if "internal_conflict_weights" in flags:
        icw = flags["internal_conflict_weights"]
        ic_comps = trees["internal_conflict"]["components"]
        for c in ic_comps:
            if c["name"] in icw:
                c["weight"] = float(icw[c["name"]])
        trees["internal_conflict"]["components"] = norm(ic_comps)

    return trees

# --- Step 1 & Step 2 KNN Cache for Fast Exact HIST_ASOF_YEAR (2023) Evaluation ---
_SCR_MAP = df_screen.set_index("indicator_code").to_dict("index")
_YEARS_FULL = list(range(int(YEAR_FLOOR), int(TARGET_END_YEAR) + 1))

def _build_step1_cache():
    non_proj = df_full[
        (~df_full["is_projection"].astype(bool))
        & (df_full["year"] >= int(YEAR_FLOOR))
        & (df_full["year"] <= int(TARGET_END_YEAR))
        & (df_full["country_code"].isin(UNIVERSE))
    ]
    codes = ({str(c) for c in non_proj["indicator_code"].unique() if not str(c).startswith("PROJ.")}
             | {"IMF.NGDPDPC", "NY.GDP.PCAP.CD"})
    wide_raw = {}
    for code, g in non_proj[non_proj["indicator_code"].isin(codes)].groupby("indicator_code"):
        w = g.pivot_table(index="year", columns="country_code", values="value", aggfunc="first").reindex(index=_YEARS_FULL, columns=UNIVERSE)
        excl = INELIGIBLE.get(code, set())
        if excl:
            drop_cols = [c for c in w.columns if c in excl]
            if drop_cols:
                w[drop_cols] = np.nan
        wide_raw[code] = w

    empty_mat = pd.DataFrame(np.nan, index=_YEARS_FULL, columns=UNIVERSE, dtype=float)
    wide_raw["_INCOME_PROXY"] = wide_raw.get("IMF.NGDPDPC", empty_mat).combine_first(wide_raw.get("NY.GDP.PCAP.CD", empty_mat))

    ucdp_native_obs = pd.DataFrame(False, index=_YEARS_FULL, columns=UNIVERSE, dtype=bool)
    if "UCDP.INTERNAL_CONFLICT_DEATHS" in wide_raw:
        u_raw = wide_raw["UCDP.INTERNAL_CONFLICT_DEATHS"].copy()
        for c_s, y_s in UCDP_SYNTHETIC_ZERO_KEYS:
            if y_s in u_raw.index and c_s in u_raw.columns:
                u_raw.loc[y_s, c_s] = np.nan
        ucdp_native_obs = u_raw.interpolate(method="linear", axis=0, limit_area="inside").combine_first(u_raw.ffill(limit=3)).notna()

    wide_s1, was_obs_s1 = {}, {}
    for code, w in wide_raw.items():
        w_b = w.interpolate(method="linear", axis=0, limit_area="inside").combine_first(w.ffill(limit=3))
        excl = INELIGIBLE.get(code, set())
        if excl:
            drop_cols = [c for c in w_b.columns if c in excl]
            if drop_cols:
                w_b[drop_cols] = np.nan
        wide_s1[code] = w_b
        was_obs_s1[code] = w_b.notna()

    wide_s1["_INCOME_PROXY"] = wide_s1["_INCOME_PROXY"].combine_first(
        wide_s1.get("IMF.NGDPDPC", empty_mat).combine_first(wide_s1.get("NY.GDP.PCAP.CD", empty_mat))
    )
    was_obs_s1["_INCOME_PROXY"] = wide_s1["_INCOME_PROXY"].notna()
    return wide_s1, was_obs_s1, ucdp_native_obs

t0 = time.time()
_WIDE_S1, _WAS_OBS_S1, _UCDP_NAT_OBS = _build_step1_cache()
_KNN_COLS_CACHE = {}
_KNN_2023_CACHE = {}
print(f"Step-1 cache built in {time.time() - t0:.2f}s ({len(_WIDE_S1)} series).")

def _get_knn_2023(all_tree_codes, min_non_synth_obs=10, require_macro_anchor=True, knn_neighbors=10):
    tc_key = frozenset(all_tree_codes)
    cache_key = (int(min_non_synth_obs), bool(require_macro_anchor), int(knn_neighbors), tc_key)
    if cache_key in _KNN_2023_CACHE:
        return _KNN_2023_CACHE[cache_key]

    min_n = max(2, int(min_non_synth_obs))
    priority_codes = tc_key & _S2_PASS_SET
    if priority_codes not in _KNN_COLS_CACHE:
        _KNN_COLS_CACHE[priority_codes] = _select_knn_columns(_WIDE_S1, set(priority_codes), min_cross_section=MIN_CROSS_SECTION)[0]
    knn_cols = _KNN_COLS_CACHE[priority_codes]

    y = HIST_ASOF_YEAR
    elig_cols = [c for c in knn_cols if c in _WIDE_S1 and int(_WIDE_S1[c].loc[y].notna().sum()) >= MIN_CROSS_SECTION]

    def _is_base_non_synth_col(c):
        return (
            c not in SYNTHETIC_ZERO_CODES
            and not str(c).startswith("DERIVED.")
            and c not in ("EIA.ENERGY.SELF_SUFF", "UNHCR.DISPLACED_PCT_POP")
        )

    base_cols = [c for c in elig_cols if _is_base_non_synth_col(c)]
    if not base_cols:
        viable_y = set()
    else:
        obs_df = pd.DataFrame(
            {c: (_UCDP_NAT_OBS.loc[y] if c == "UCDP.INTERNAL_CONFLICT_DEATHS" else _WIDE_S1[c].loc[y].notna()) for c in base_cols},
            index=UNIVERSE,
        )
        non_synth_obs = obs_df.sum(axis=1)
        gate_req = min(int(min_non_synth_obs), max(1, len(base_cols)))
        macro_anchor_codes = [
            c for c in ("_INCOME_PROXY", "IMF.NGDPD", "NY.GDP.MKTP.CD", "IMF.PPPGDP", "NY.GDP.MKTP.PP.KD", "SP.POP.TOTL", "IMF.LP")
            if c in _WIDE_S1
        ]
        if require_macro_anchor and macro_anchor_codes:
            has_macro = pd.Series(False, index=UNIVERSE)
            for mc in macro_anchor_codes:
                obs_m = _WAS_OBS_S1[mc].loc[y] if mc in _WAS_OBS_S1 else _WIDE_S1[mc].loc[y].notna()
                has_macro = has_macro | (obs_m & _WIDE_S1[mc].loc[y].gt(0).fillna(False))
            is_viable = (non_synth_obs >= gate_req) & has_macro
        else:
            is_viable = non_synth_obs >= gate_req
        viable_y = {c for c in UNIVERSE if bool(is_viable.loc[c])}

    pre_knn = {c: _WIDE_S1[c].loc[y].copy() for c in _WIDE_S1}
    was_obs = {c: _WAS_OBS_S1[c].loc[y].copy() for c in _WAS_OBS_S1}
    post_knn = {c: s.copy() for c, s in pre_knn.items()}

    donor_countries = [c for c in UNIVERSE if c in viable_y]
    non_donor_countries = [c for c in UNIVERSE if c not in viable_y]
    if non_donor_countries:
        for tc in all_tree_codes:
            if tc in post_knn:
                post_knn[tc].loc[non_donor_countries] = np.nan
            if tc in was_obs:
                was_obs[tc].loc[non_donor_countries] = False

    elig_cols_knn = [c for c in elig_cols if int(post_knn[c].loc[donor_countries].notna().sum()) >= MIN_CROSS_SECTION] if len(donor_countries) >= MIN_CROSS_SECTION else []
    if elig_cols_knn:
        X_raw = pd.DataFrame({c: post_knn[c].loc[donor_countries] for c in elig_cols_knn}, index=donor_countries)
        Z = pd.DataFrame(np.nan, index=donor_countries, columns=elig_cols_knn, dtype=float)
        meta_tf = {}
        for c in elig_cols_knn:
            vals = X_raw[c].dropna()
            orig_min, orig_max = float(vals.min()), float(vals.max())
            sk = vals.skew()
            is_skew = (orig_min >= 0.0) and pd.notna(sk) and (float(sk) > 2.0)
            work = np.log1p(X_raw[c]) if is_skew else X_raw[c].copy()
            mu, sd = float(work.mean()), float(work.std(ddof=0))
            if pd.isna(sd) or sd <= 1e-12:
                sd = 1.0
            Z[c] = (work - mu) / sd
            meta_tf[c] = (is_skew, mu, sd, orig_min, orig_max)
        n_nb = min(int(knn_neighbors), max(1, len(donor_countries) - 1))
        Z_imp = KNNImputer(n_neighbors=n_nb, weights="distance").fit_transform(Z.values)
        for j, c in enumerate(elig_cols_knn):
            is_skew, mu, sd, orig_min, orig_max = meta_tf[c]
            v_hat = Z_imp[:, j] * sd + mu
            if is_skew:
                v_hat = np.expm1(v_hat)
            v_hat = np.clip(v_hat, orig_min, orig_max)
            na_mask = post_knn[c].loc[donor_countries].isna()
            if na_mask.any():
                post_knn[c].loc[na_mask.index[na_mask]] = v_hat[na_mask.values]

    for code, s in post_knn.items():
        excl = INELIGIBLE.get(code, set())
        if excl:
            drop_cols = [c for c in s.index if c in excl]
            if drop_cols:
                s.loc[drop_cols] = np.nan

    res = (pre_knn, post_knn, was_obs, viable_y)
    _KNN_2023_CACHE[cache_key] = res
    return res

def eval_asof_2023(trees, flags, min_non_synth_obs=10, require_macro_anchor=True, knn_neighbors=10, resid_mode_fn=None):
    y = HIST_ASOF_YEAR
    min_n = max(2, int(min_non_synth_obs))
    rmode_fn = make_resid_mode_fn_exp(flags) if resid_mode_fn is None else resid_mode_fn
    all_tree_codes = {
        a.code for _, comps, _ in iter_leaves(trees)
        if isinstance(comps, list) for c in comps for a in c.get("alts", [])
    }
    pre_knn, post_knn, was_obs, viable_y = _get_knn_2023(
        all_tree_codes, min_non_synth_obs=min_non_synth_obs,
        require_macro_anchor=require_macro_anchor, knn_neighbors=knn_neighbors,
    )

    # S-3 at y=2023
    win_lookup = {}
    active_specs = defaultdict(set)
    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        for c_item in comps:
            c_name = c_item["name"]
            rmode = rmode_fn(leaf_path, c_name)
            clip_lo = _resid_clip_lower(leaf_path, c_name)
            ordered = sorted(enumerate(c_item["alts"]), key=lambda t: (_TIER_RANK.get(t[1].tier, 99), t[0]))
            chosen = None
            for _, a in ordered:
                if a.code not in _SCR_MAP or a.code not in _S2_PASS_SET:
                    continue
                excl = INELIGIBLE.get(a.code, set())
                elig_viable = [c for c in viable_y if c not in excl]
                n_post1 = int(pre_knn[a.code].loc[elig_viable].notna().sum()) if (a.code in pre_knn and elig_viable) else 0
                if n_post1 >= MIN_CROSS_SECTION:
                    chosen = a
                    break
            win_lookup[(leaf_path, c_name)] = chosen
            if chosen is not None:
                active_specs[chosen.code].add((chosen.direction, rmode, clip_lo))

    # Step 3 & Step 4 at y=2023
    empty_ser = pd.Series(np.nan, index=UNIVERSE, dtype=float)
    x_ln_df = pd.DataFrame([np.log(post_knn["_INCOME_PROXY"].clip(lower=1e-6))], index=[y], columns=UNIVERSE)
    fit_countries = set(TARGET_SET) & set(UNIVERSE)
    z_mats, ranked_mats = {}, {}
    for code, specs in active_specs.items():
        w_1row = pd.DataFrame([post_knn.get(code, empty_ser)], index=[y], columns=UNIVERSE)
        prep_cache = {}
        for _, rmode, clip_lo in specs:
            ckey = (rmode, clip_lo)
            if ckey not in prep_cache:
                prep_cache[ckey] = (
                    w_1row if (rmode == "none" or str(rmode).startswith("cost_tilt:"))
                    else prepare_income_adjusted(w_1row, x_ln_df, rmode, min_cross_section=MIN_CROSS_SECTION, clip_lower=clip_lo, fit_countries=fit_countries)
                )
        for d, rmode, clip_lo in specs:
            raw_row = prep_cache[(rmode, clip_lo)].loc[y].dropna().astype(float)
            cost_k = float(rmode.split(":", 1)[1]) if str(rmode).startswith("cost_tilt:") else None
            if cost_k is not None:
                raw_row = raw_row.loc[raw_row.index.intersection(x_ln_df.loc[y].dropna().index)]
            z_ser = empty_ser.copy()
            if len(raw_row) >= MIN_CROSS_SECTION:
                if code in _STEP3_SQRT_UNWINSORED_CODES and rmode == "none":
                    raw_row = np.power(raw_row.clip(lower=0.0), 0.5)
                    winsor_bounds = None
                else:
                    if (rmode == "none" or cost_k is not None) and float(raw_row.min()) >= 0.0:
                        sk = raw_row.skew()
                        if pd.notna(sk) and float(sk) > 2.0:
                            raw_row = np.log1p(raw_row)
                    winsor_bounds = (1.0, 99.0)
                work = raw_row * d
                if cost_k is not None:
                    fit_w = np.clip(work, *np.nanpercentile(work, winsor_bounds))
                    sd_w = float(fit_w.std(ddof=0))
                    z_merit = pd.Series(0.0, index=work.index) if (pd.isna(sd_w) or sd_w <= 1e-12) else (work - float(fit_w.mean())) / sd_w
                    x_row = x_ln_df.loc[y, work.index].astype(float)
                    fit_x = np.clip(x_row, *np.nanpercentile(x_row, winsor_bounds))
                    sd_x = float(fit_x.std(ddof=0))
                    z_cost = pd.Series(0.0, index=work.index) if (pd.isna(sd_x) or sd_x <= 1e-12) else (x_row - float(fit_x.mean())) / sd_x
                    work = z_merit - cost_k * z_cost
                fit = np.clip(work, *np.nanpercentile(work, winsor_bounds)) if winsor_bounds is not None else work
                mu, sd = float(fit.mean()), float(fit.std(ddof=0))
                z_ser.loc[work.index] = 0.0 if (pd.isna(sd) or sd <= 1e-12) else np.clip((work - mu) / sd, -4.5, 4.5)
            z_df = pd.DataFrame([z_ser], index=[y], columns=UNIVERSE)
            z_mats[(code, d, rmode, clip_lo)] = z_ser
            ranked_mats[(code, d, rmode, clip_lo)] = _rank_from_z_panel(z_df, min_cross_section=MIN_CROSS_SECTION).loc[y]

    # Step 5 at y=2023
    comp_records = []
    leaf_scores, leaf_z_scores, leaf_w_pres, leaf_imp_sh = {}, {}, {}, {}
    empty_df1 = pd.DataFrame(np.nan, index=[y], columns=UNIVERSE, dtype=float)
    for leaf_path, comps, _ in iter_leaves(trees):
        if not isinstance(comps, list):
            continue
        comp_zs, weights, obs_masks, imp_masks, elig_masks = [], [], [], [], []
        for c_item in comps:
            c_name = c_item["name"]
            rmode = rmode_fn(leaf_path, c_name)
            clip_lo = _resid_clip_lower(leaf_path, c_name)
            chosen = win_lookup.get((leaf_path, c_name))
            if chosen is None:
                comp_zs.append(empty_ser); weights.append(c_item.get("weight", 1.0))
                f_ser = pd.Series(False, index=UNIVERSE, dtype=bool)
                obs_masks.append(f_ser); imp_masks.append(f_ser); elig_masks.append(f_ser)
                continue
            key = (chosen.code, chosen.direction, rmode, clip_lo)
            z_row, s_row = z_mats[key], ranked_mats[key]
            w_obs_row = was_obs.get(chosen.code, pd.Series(False, index=UNIVERSE, dtype=bool))
            scored_row = z_row.notna()
            obs_row = w_obs_row & scored_row
            imp_row = (~w_obs_row) & scored_row
            excl = INELIGIBLE.get(chosen.code, set())
            elig_row = pd.Series([(c in viable_y and c not in excl) for c in UNIVERSE], index=UNIVERSE) & scored_row

            comp_zs.append(z_row); weights.append(c_item.get("weight", 1.0))
            obs_masks.append(obs_row); imp_masks.append(imp_row); elig_masks.append(elig_row)
            idx_v = scored_row.index[scored_row]
            if len(idx_v):
                comp_records.append(pd.DataFrame({
                    "country_code": idx_v, "year": y, "leaf_path": leaf_path, "component_name": c_name,
                    "code": chosen.code, "score": s_row.loc[idx_v].values, "score_z": z_row.loc[idx_v].values,
                    "observed": obs_row.loc[idx_v].values, "imputed": imp_row.loc[idx_v].values,
                }))

        num_z = pd.Series(0.0, index=UNIVERSE)
        den_z, obs_num, imp_num, den_elig = num_z.copy(), num_z.copy(), num_z.copy(), num_z.copy()
        for wt, sz, om, im, em in zip(weights, comp_zs, obs_masks, imp_masks, elig_masks):
            num_z += wt * sz.fillna(0.0)
            den_z += wt * sz.notna().astype(float)
            obs_num += wt * om.astype(float)
            imp_num += wt * im.astype(float)
            den_elig += wt * em.astype(float)
        raw_leaf_df = pd.DataFrame([num_z / den_z.replace(0.0, np.nan)], index=[y], columns=UNIVERSE)
        active_cnt = sum(1 for sz in comp_zs if sz.notna().any())
        leaf_winsor = None if leaf_path == "strength_determinants/economic_output" else (1.0, 99.0)
        final_leaf_z = _zscore_panel(raw_leaf_df, min_cross_section=MIN_CROSS_SECTION, winsor_pct=leaf_winsor, active_mask_by_year={y: active_cnt >= 2})
        leaf_z_scores[leaf_path] = final_leaf_z
        leaf_scores[leaf_path] = _rank_from_z_panel(final_leaf_z, min_cross_section=MIN_CROSS_SECTION)
        leaf_w_pres[leaf_path] = pd.DataFrame([(obs_num / den_elig.replace(0.0, np.nan)).fillna(0.0)], index=[y], columns=UNIVERSE)
        leaf_imp_sh[leaf_path] = pd.DataFrame([(imp_num / den_elig.replace(0.0, np.nan)).fillna(0.0)], index=[y], columns=UNIVERSE)

    df_comp_23 = pd.concat(comp_records, ignore_index=True) if comp_records else pd.DataFrame(
        columns=["country_code", "year", "leaf_path", "component_name", "code", "score", "score_z", "observed", "imputed"]
    )
    node_scores, node_z_scores, node_w_pres, node_imp_sh, node_records = {}, {}, {}, {}, []
    done_trees = set()

    def eval_tree(name):
        if name in done_trees:
            return
        walk_eval(trees[name], name)
        done_trees.add(name)

    def walk_eval(node, path_str):
        if "reference" in node:
            ref_path = "/".join(node["reference"].lstrip("@").split("."))
            top = ref_path.split("/")[0]
            if top not in done_trees and top in trees:
                eval_tree(top)
            s, sz = node_scores.get(ref_path, empty_df1), node_z_scores.get(ref_path, empty_df1)
            wp, imp = node_w_pres.get(ref_path, empty_df1 * 0.0), node_imp_sh.get(ref_path, empty_df1 * 0.0)
        elif "components" in node:
            s, sz = leaf_scores.get(path_str, empty_df1), leaf_z_scores.get(path_str, empty_df1)
            wp, imp = leaf_w_pres.get(path_str, empty_df1 * 0.0), leaf_imp_sh.get(path_str, empty_df1 * 0.0)
        else:
            ch_z, ch_w, ch_wp, ch_imp = [], [], [], []
            for ch_name, ch_node in node.get("children", {}).items():
                _, csz, cwp, cimp = walk_eval(ch_node, f"{path_str}/{ch_name}")
                ch_z.append(csz); ch_w.append(ch_node.get("weight", 1.0)); ch_wp.append(cwp); ch_imp.append(cimp)
            num_z = pd.DataFrame(0.0, index=[y], columns=UNIVERSE)
            den_z, wpn, impn = num_z.copy(), num_z.copy(), num_z.copy()
            for wt, csz, cwp, cimp in zip(ch_w, ch_z, ch_wp, ch_imp):
                act = csz.notna()
                num_z += wt * csz.fillna(0.0)
                den_z += wt * act.astype(float)
                wpn += wt * cwp.where(act, 0.0).fillna(0.0)
                impn += wt * cimp.where(act, 0.0).fillna(0.0)
            active_cnt = sum(1 for csz in ch_z if csz.loc[y].notna().any())
            sz = _zscore_panel(num_z / den_z.replace(0.0, np.nan), min_cross_section=MIN_CROSS_SECTION, active_mask_by_year={y: active_cnt >= 2})
            s = _rank_from_z_panel(sz, min_cross_section=MIN_CROSS_SECTION)
            wp = (wpn / den_z.replace(0.0, np.nan)).fillna(0.0)
            imp = (impn / den_z.replace(0.0, np.nan)).fillna(0.0)
        node_scores[path_str], node_z_scores[path_str] = s, sz
        node_w_pres[path_str], node_imp_sh[path_str] = wp, imp
        z_s = sz.loc[y].dropna()
        if not z_s.empty:
            node_records.append(pd.DataFrame({
                "country_code": z_s.index, "year": y, "node_path": path_str,
                "score": s.loc[y, z_s.index].values, "score_z": z_s.values,
                "weight_present": wp.loc[y, z_s.index].values, "imputed_share": imp.loc[y, z_s.index].values,
            }))
        return s, sz, wp, imp

    for tname in trees:
        eval_tree(tname)
    df_node_23 = pd.concat(node_records, ignore_index=True)
    df_qual_23 = quality_only_scores(df_comp_23, trees, min_cross_section=MIN_CROSS_SECTION)
    df_empq_23 = empire_quality_scores(df_qual_23, empire_raw=EMPIRE_RAW, min_cross_section=MIN_CROSS_SECTION)
    val_23 = _build_val_table(df_node_23, df_qual_23, df_empq_23, yr=y, flags=flags)
    return val_23, df_node_23, df_comp_23, viable_y

# Parity assertion vs df_val in memory
_par_val, _, _, _ = eval_asof_2023(RAY_DALIO_GAUGE_TREES, REMEDIATION_FLAGS, min_non_synth_obs=10, require_macro_anchor=True, knn_neighbors=10)
_par_diff = (_par_val.set_index("comparison")["rho"] - df_val.set_index("comparison")["rho"]).abs().max()
assert _par_diff < 1e-12, f"Fast 2023 evaluator mismatch vs df_val: max_diff={_par_diff}"
print(f"OK: Fast 2023 evaluator exact parity verified (max_abs_diff = {_par_diff:.1e}).")

# --- Isolated Counterfactual Experiments ---
_ABLATIONS = [
    ("0_bugfix_only", {}, 10, True, 10),
    ("1_bugfix_log1p_ss_only", {"culture_ols_log1p": {"innovation": False, "self_sufficiency": True, "savoring_life_vs_achieving": False}}, 10, True, 10),
    ("2_bugfix_drop_minwage", {"include_oecd_min_wage": False}, 10, True, 10),
    ("3_bugfix_drop_minwage_log1p_ss", {"include_oecd_min_wage": False, "culture_ols_log1p": {"innovation": False, "self_sufficiency": True, "savoring_life_vs_achieving": False}}, 10, True, 10),
    ("4_bugfix_retire_in_ss", {"include_oecd_retire_in_self_suff": True, "include_oecd_min_wage": False}, 10, True, 10),
    ("5_bugfix_plus_tlds", {"innovation_include_tlds": True}, 10, True, 10),
    ("6_bugfix_fin_balanced", {"fin_center_mode": "balanced"}, 10, True, 10),
    ("7_bugfix_knn_k8", {}, 10, True, 8),
    ("8_bugfix_knn_k12", {}, 10, True, 12),
    ("9_bugfix_minobs5_macroT", {}, 5, True, 10),
    ("10_bugfix_minobs8_macroT", {}, 8, True, 10),
    ("11_bugfix_minobs5_macroF_older_knn", {}, 5, False, 10),
]

_ab_cols = {}
for lbl, ov, m_obs, mac, k_nb in _ABLATIONS:
    fl = {**REMEDIATION_FLAGS, **ov}
    tr = build_gauge_trees_exp(fl)
    v23, _, _, _ = eval_asof_2023(tr, fl, min_non_synth_obs=m_obs, require_macro_anchor=mac, knn_neighbors=k_nb)
    _ab_cols[lbl] = v23.set_index("comparison")["rho"]

df_ab = pd.DataFrame(_ab_cols)
df_ab.insert(0, "Older", pd.Series(OLDER_RHO))
df_ab.insert(1, "Latest", pd.Series(LATEST_RHO))

_FOCUS_METRICS = [
    # All regressed in Latest vs Older
    "p.4 Internal Conflict (Z)",
    "p.182 Culture: Self-Sufficiency (35, Sim. Income)",
    "p.4 Culture: Self-Sufficiency (Z)",
    "p.135 Financial Center Quality (FinQ)",
    "p.170 Culture impact",
    "p.150 Productivity impact",
    "p.135 Economic Output Total (EcoT)",
    "p.4 Economic Output (Z)",
    "p.6 Per Capita Competitiveness (%) [vs Productivity]",
    "p.4 Culture: Savoring (Z)",
    "p.146 Real GDP growth (Future Growth)",
    "p.149 Growth/worker (GPW)",
    "p.176 Culture: Rule of Law (35, Sim. Income)",
    "p.178 Culture: Savoring (35, Sim. Income)",
    "p.4 Infrastructure & Inv (Z)",
    "p.165 Working Hard (35)",
    # Key improved / guarded monitors
    "p.135 Empire Total (empT)",
    "p.135 Empire Quality (empQ)",
    "p.135 Education Total (EduT)",
    "p.135 Competitiveness Total (CmpT)",
    "p.135 Financial Center Total (FinT)",
    "p.4 Financial Center (Z)",
    "p.4 Culture: Innovation (Z)",
    "p.4 Culture: Corruption (Z)",
    "p.4 Productivity (Z)",
    "p.2 Happiness Gauge (Z)",
    "p.2 Average 4-Pillar (Z)",
    "p.4 Debt Burden (Z)",
    "p.151 Indebtedness impact",
]
print("=== ISOLATED COUNTERFACTUALS (2023 Spearman rho) ===")
display(df_ab.loc[_FOCUS_METRICS].round(3))

# Summary rows across ALL 73 metrics
_guarded = [m for m in LATEST_RHO if LATEST_RHO[m] >= OLDER_RHO[m]]
_regressed = [m for m in LATEST_RHO if LATEST_RHO[m] < OLDER_RHO[m]]
_sum_ab = []
for col in [c[0] for c in _ABLATIONS]:
    n_guard_drop = sum(df_ab.loc[m, col] < LATEST_RHO[m] - 1e-6 for m in _guarded)
    n_rec_older = sum(df_ab.loc[m, col] >= OLDER_RHO[m] - 1e-6 for m in _regressed)
    _sum_ab.append({
        "case": col,
        "mean_rho_all73": round(float(df_ab[col].mean()), 4),
        "mean_rho_regressed": round(float(df_ab.loc[_regressed, col].mean()), 4),
        "guarded_regressed_cnt": int(n_guard_drop),
        "recovered_to_older_cnt": f"{n_rec_older}/{len(_regressed)}",
    })
display(pd.DataFrame(_sum_ab))

# Country-level diagnostic for Internal Conflict & EcoT under (5, False) vs (10, True)
_, _n23_old, _c23_old, _v_old = eval_asof_2023(RAY_DALIO_GAUGE_TREES, REMEDIATION_FLAGS, 5, False, 10)
_, _n23_new, _c23_new, _v_new = eval_asof_2023(RAY_DALIO_GAUGE_TREES, REMEDIATION_FLAGS, 10, True, 10)
print(f"Entities dropped by (10, True) vs (5, False) in 2023 ({len(_v_old - _v_new)}): {sorted(_v_old - _v_new)}")

_ic_old = _n23_old[_n23_old["node_path"] == "internal_conflict"].set_index("country_code")["score_z"]
_ic_new = _n23_new[_n23_new["node_path"] == "internal_conflict"].set_index("country_code")["score_z"]
_ic_ref = pd.Series(APPENDIX_REFERENCE["p4_int_conf"]).dropna()
_ic_cmp = pd.DataFrame({
    "pdf_z": _ic_ref,
    "z_min5": _ic_old.reindex(_ic_ref.index),
    "z_min10": _ic_new.reindex(_ic_ref.index),
})
_ic_cmp["rk_pdf"] = _ic_cmp["pdf_z"].rank(ascending=False)
_ic_cmp["rk_min5"] = _ic_cmp["z_min5"].rank(ascending=False)
_ic_cmp["rk_min10"] = _ic_cmp["z_min10"].rank(ascending=False)
print("=== Internal Conflict (n=9) Rank Shift: (5, False) vs (10, True) ===")
display(_ic_cmp.sort_values("rk_pdf").round(3))
```

Step-1 cache built in 57.69s (290 series).
OK: Fast 2023 evaluator exact parity verified (max_abs_diff = 0.0e+00).
=== ISOLATED COUNTERFACTUALS (2023 Spearman rho) ===

```csv
comparison,Older,Latest,0_bugfix_only,1_bugfix_log1p_ss_only,2_bugfix_drop_minwage,3_bugfix_drop_minwage_log1p_ss,4_bugfix_retire_in_ss,5_bugfix_plus_tlds,6_bugfix_fin_balanced,7_bugfix_knn_k8,8_bugfix_knn_k12,9_bugfix_minobs5_macroT,10_bugfix_minobs8_macroT,11_bugfix_minobs5_macroF_older_knn
p.4 Internal Conflict (Z),0.669,0.611,0.611,0.611,0.611,0.611,0.611,0.611,0.611,0.611,0.669,0.611,0.611,0.669
"p.182 Culture: Self-Sufficiency (35, Sim. Income)",0.808,0.758,0.784,0.784,0.813,0.813,0.808,0.784,0.784,0.812,0.765,0.784,0.784,0.780
p.4 Culture: Self-Sufficiency (Z),0.782,0.748,0.783,0.783,0.804,0.804,0.845,0.783,0.783,0.802,0.789,0.783,0.783,0.784
p.135 Financial Center Quality (FinQ),0.811,0.786,0.786,0.786,0.786,0.786,0.786,0.786,0.813,0.783,0.790,0.786,0.786,0.775
p.170 Culture impact,0.817,0.793,0.834,0.834,0.827,0.827,0.816,0.810,0.834,0.836,0.834,0.834,0.834,0.817
p.150 Productivity impact,0.839,0.816,0.819,0.819,0.810,0.810,0.812,0.796,0.819,0.829,0.816,0.819,0.819,0.827
p.135 Economic Output Total (EcoT),0.911,0.892,0.892,0.892,0.892,0.892,0.892,0.892,0.892,0.911,0.885,0.892,0.892,0.911
p.4 Economic Output (Z),0.903,0.885,0.885,0.885,0.885,0.885,0.885,0.885,0.885,0.903,0.876,0.885,0.885,0.903
p.6 Per Capita Competitiveness (%) [vs Productivity],0.491,0.480,0.509,0.509,0.509,0.509,0.508,0.477,0.509,0.523,0.510,0.509,0.509,0.509
p.4 Culture: Savoring (Z),0.645,0.637,0.637,0.637,0.637,0.637,0.637,0.637,0.637,0.637,0.605,0.637,0.637,0.645
p.146 Real GDP growth (Future Growth),0.829,0.823,0.825,0.825,0.827,0.827,0.826,0.819,0.825,0.826,0.825,0.825,0.825,0.825
p.149 Growth/worker (GPW),0.718,0.713,0.717,0.717,0.718,0.718,0.721,0.708,0.717,0.717,0.715,0.717,0.717,0.715
"p.176 Culture: Rule of Law (35, Sim. Income)",0.568,0.563,0.563,0.563,0.563,0.563,0.563,0.563,0.563,0.557,0.570,0.563,0.563,0.568
"p.178 Culture: Savoring (35, Sim. Income)",0.590,0.585,0.585,0.585,0.585,0.585,0.585,0.585,0.585,0.585,0.576,0.585,0.585,0.590
p.4 Infrastructure & Inv (Z),0.910,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.906,0.910
p.165 Working Hard (35),0.881,0.878,0.878,0.878,0.878,0.878,0.878,0.878,0.878,0.883,0.890,0.878,0.878,0.882
p.135 Empire Total (empT),0.816,0.841,0.841,0.841,0.841,0.841,0.841,0.841,0.821,0.841,0.841,0.841,0.841,0.835
p.135 Empire Quality (empQ),0.955,0.955,0.955,0.955,0.955,0.955,0.955,0.955,0.955,0.955,0.954,0.955,0.955,0.950
p.135 Education Total (EduT),0.870,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.887,0.870
p.135 Competitiveness Total (CmpT),0.743,0.762,0.714,0.714,0.658,0.658,0.684,0.725,0.714,0.726,0.710,0.714,0.714,0.734
p.135 Financial Center Total (FinT),0.863,0.869,0.869,0.869,0.869,0.869,0.869,0.869,0.863,0.867,0.875,0.869,0.869,0.869
p.4 Financial Center (Z),0.886,0.927,0.927,0.927,0.927,0.927,0.927,0.927,0.886,0.918,0.930,0.927,0.927,0.927
p.4 Culture: Innovation (Z),0.808,0.850,0.850,0.850,0.850,0.850,0.850,0.836,0.850,0.861,0.851,0.850,0.850,0.845
p.4 Culture: Corruption (Z),0.595,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.613,0.595
p.4 Productivity (Z),0.809,0.813,0.810,0.810,0.808,0.808,0.802,0.815,0.810,0.815,0.812,0.810,0.810,0.810
p.2 Happiness Gauge (Z),0.782,0.807,0.807,0.807,0.807,0.807,0.807,0.807,0.807,0.805,0.805,0.807,0.807,0.782
p.2 Average 4-Pillar (Z),0.800,0.810,0.810,0.810,0.798,0.798,0.809,0.814,0.823,0.812,0.814,0.810,0.810,0.799
p.4 Debt Burden (Z),0.686,0.695,0.695,0.695,0.695,0.695,0.695,0.695,0.695,0.686,0.695,0.695,0.695,0.686
p.151 Indebtedness impact,0.610,0.615,0.615,0.615,0.615,0.615,0.615,0.615,0.615,0.608,0.607,0.615,0.615,0.610
```

```csv
,case,mean_rho_all73,mean_rho_regressed,guarded_regressed_cnt,recovered_to_older_cnt
0,0_bugfix_only,0.8009,0.7641,2,4/23
1,1_bugfix_log1p_ss_only,0.8009,0.7641,2,4/23
2,2_bugfix_drop_minwage,0.8001,0.7647,3,6/23
3,3_bugfix_drop_minwage_log1p_ss,0.8001,0.7647,3,6/23
4,4_bugfix_retire_in_ss,0.8006,0.7648,3,4/23
5,5_bugfix_plus_tlds,0.7988,0.7582,3,1/23
6,6_bugfix_fin_balanced,0.8005,0.7653,5,5/23
7,7_bugfix_knn_k8,0.8022,0.7689,12,8/23
8,8_bugfix_knn_k12,0.8006,0.7645,16,9/23
9,9_bugfix_minobs5_macroT,0.8009,0.7641,2,4/23
10,10_bugfix_minobs8_macroT,0.8009,0.7641,2,4/23
11,11_bugfix_minobs5_macroF_older_knn,0.7998,0.7680,22,18/23
```

Entities dropped by (10, True) vs (5, False) in 2023 (12): ['AIA', 'BES', 'COK', 'ESH', 'GGY', 'GLP', 'GUF', 'JEY', 'MSR', 'MTQ', 'NIU', 'REU']
=== Internal Conflict (n=9) Rank Shift: (5, False) vs (10, True) ===

```csv
,pdf_z,z_min5,z_min10,rk_pdf,rk_min5,rk_min10
JPN,1.7,1.570,1.572,1.0,1.0,1.0
NLD,0.9,0.147,0.179,2.0,2.0,2.0
DEU,0.5,-0.572,-0.537,3.0,4.0,4.0
CHN,0.4,-1.249,-1.195,4.0,8.0,9.0
FRA,0.0,-1.034,-0.979,5.0,6.0,6.0
ESP,-0.1,-0.149,-0.113,6.0,3.0,3.0
GBR,-1.1,-1.249,-1.188,7.5,9.0,8.0
USA,-1.1,-0.611,-0.582,7.5,5.0,5.0
RUS,-1.6,-1.190,-1.141,9.0,7.0,7.0
```

```python
# [EXP 2] Fast Precomputed Guarded Nevergrad Search + Full 2000..2026 Verification
try:
    import nevergrad as ng
except ImportError as exc:
    raise ImportError("nevergrad is required: run `%pip install -q nevergrad`") from exc

import time
import numpy as np
import pandas as pd
from scipy.stats import spearmanr

assert "eval_asof_2023" in globals() and "OLDER_RHO" in globals(), "Run Experimentation Cell 1 first."

# Hardcoded Latest 7b rho baseline so upstream 5b edits never weaken guardrails
LATEST_RHO = {
    "p.135 Empire Total (empT)": 0.841, "p.135 Empire Quality (empQ)": 0.955,
    "p.135 Education Total (EduT)": 0.887, "p.135 Education Quality (EduQ)": 0.881,
    "p.135 Innovation Total (InnT)": 0.965, "p.135 Innovation Quality (InnQ)": 0.919,
    "p.135 Competitiveness Total (CmpT)": 0.762, "p.135 Military Total (MilT)": 0.833,
    "p.135 Military Quality (MilQ)": 0.982, "p.135 Trade Total (TrdT)": 0.951,
    "p.135 Trade Quality (TrdQ)": 0.964, "p.135 Economic Output Total (EcoT)": 0.892,
    "p.135 Economic Output Quality (EcoQ)": 0.990, "p.135 Financial Center Total (FinT)": 0.869,
    "p.135 Financial Center Quality (FinQ)": 0.786, "p.135 Reserve Currency Total (ResT)": 0.835,
    "p.150 Productivity impact": 0.816, "p.151 Indebtedness impact": 0.615,
    "p.151 Indebtedness (Unadjusted)": 0.650, "p.159 What-you-pay-vs-get": 0.937,
    "p.170 Culture impact": 0.793, "p.146 Real GDP growth (Future Growth)": 0.823,
    "p.149 Growth/worker (GPW)": 0.713, "p.164 Edu cost-qual (cost ratio log)": 0.881,
    "p.165 Labor prod cost (log ratio)": 0.877, "p.165 Working Hard (35)": 0.878,
    "p.166 Investing (35)": 0.793, "p.172 Culture: Corruption (35, Sim. Income)": 0.597,
    "p.174 Culture: Bureaucracy (35, Sim. Income)": 0.529, "p.176 Culture: Rule of Law (35, Sim. Income)": 0.563,
    "p.178 Culture: Savoring (35, Sim. Income)": 0.585, "p.180 Culture: Innovation (35, Sim. Income)": 0.755,
    "p.182 Culture: Self-Sufficiency (35, Sim. Income)": 0.758, "p.176 Governance/RoL vs World RoL (35)": 0.638,
    "p.172 Governance/RoL vs World Corruption (35)": 0.880, "p.2 Health Gauge (Z)": 0.976,
    "p.2 Happiness Gauge (Z)": 0.807, "p.2 Average 4-Pillar (Z)": 0.810,
    "p.6 Per Capita Competitiveness (%)": 0.544, "p.6 Per Capita Competitiveness (%) [vs Productivity]": 0.480,
    "p.4 Education (Z)": 0.890, "p.4 Innovation & Tech (Z)": 0.984,
    "p.4 Competitiveness (Z)": 0.896, "p.4 Military (Z)": 0.828,
    "p.4 Trade (Z)": 0.975, "p.4 Economic Output (Z)": 0.885,
    "p.4 Financial Center (Z)": 0.927, "p.4 Reserve Currency (Z)": 0.835,
    "p.4 Geology (Z)": 0.854, "p.4 Resource Alloc Eff (Z)": 0.730,
    "p.4 Acts of Nature (Z)": 0.740, "p.4 Infrastructure & Inv (Z)": 0.906,
    "p.4 Character/Civility (Z)": 0.860, "p.4 Governance/RoL (Z)": 0.852,
    "p.4 Productivity (Z)": 0.813, "p.4 What-you-pay-vs-get (Z)": 0.907,
    "p.4 Education Prod (Z)": 0.842, "p.4 Labor Productivity (Z)": 0.897,
    "p.4 Working Hard (Z)": 0.843, "p.4 Investing (Z)": 0.829,
    "p.4 Culture (Z)": 0.784, "p.4 Culture: Corruption (Z)": 0.613,
    "p.4 Culture: Bureaucracy (Z)": 0.466, "p.4 Culture: Rule of Law (Z)": 0.441,
    "p.4 Culture: Savoring (Z)": 0.637, "p.4 Culture: Innovation (Z)": 0.850,
    "p.4 Culture: Self-Sufficiency (Z)": 0.748, "p.4 Indebtedness (Z)": 0.705,
    "p.4 Happiness Index (Z)": 0.811, "p.4 Health Index (Z)": 0.969,
    "p.4 Debt Burden (Z)": 0.695, "p.4 Wealth/Values Gap (Z)": 0.707,
    "p.4 Internal Conflict (Z)": 0.611,
}

NG_BUDGET = 800
GUARD_TOL = 0.0  # 0.0 forbids ANY drop below LATEST_RHO on improved/unchanged gauges
KNN_CHOICES = [8, 9, 10, 12]  # macro=True & min_obs=10 (Cell 1 proved min_obs 5/8/10 identical under macro=True)

GUARDED_METRICS = [m for m in LATEST_RHO if LATEST_RHO[m] >= OLDER_RHO[m]]
REGRESSED_METRICS = [m for m in LATEST_RHO if LATEST_RHO[m] < OLDER_RHO[m]]
ALL_METRICS = list(LATEST_RHO.keys())

_REF_SPECS = {
    "p.135 Empire Total (empT)": ("emp_s", APPENDIX_REFERENCE["empT"]),
    "p.135 Empire Quality (empQ)": ("empQ_s", APPENDIX_REFERENCE["empQ"]),
    "p.135 Competitiveness Total (CmpT)": ("cmp3_s", APPENDIX_REFERENCE["CmpT"]),
    "p.135 Economic Output Total (EcoT)": ("eco_s", APPENDIX_REFERENCE["EcoT"]),
    "p.135 Economic Output Quality (EcoQ)": ("ecoQ_s", APPENDIX_REFERENCE["EcoQ"]),
    "p.135 Financial Center Total (FinT)": ("fin_s", APPENDIX_REFERENCE["FinT"]),
    "p.135 Financial Center Quality (FinQ)": ("finQ_s", APPENDIX_REFERENCE["FinQ"]),
    "p.150 Productivity impact": ("prod_s", APPENDIX_REFERENCE["p150_prod"]),
    "p.170 Culture impact": ("cul_s", APPENDIX_REFERENCE["p170_culture"]),
    "p.146 Real GDP growth (Future Growth)": ("fg_s", APPENDIX_REFERENCE["p146_gdp_ea"]),
    "p.149 Growth/worker (GPW)": ("gpw_s", APPENDIX_REFERENCE["p149_gpw_ea"]),
    "p.182 Culture: Self-Sufficiency (35, Sim. Income)": ("ss_s", APPENDIX_REFERENCE["p182_self_suff_sim_inc"]),
    "p.2 Average 4-Pillar (Z)": ("p2_avg_z", APPENDIX_REFERENCE["p2_average"]),
    "p.6 Per Capita Competitiveness (%) [vs Productivity]": ("prod_s", APPENDIX_REFERENCE["p6_cmp"]),
    "p.4 Economic Output (Z)": ("eco_z", APPENDIX_REFERENCE["p4_eco"]),
    "p.4 Financial Center (Z)": ("fin_z", APPENDIX_REFERENCE["p4_fin"]),
    "p.4 Infrastructure & Inv (Z)": ("inf_z", APPENDIX_REFERENCE["p4_inf"]),
    "p.4 Productivity (Z)": ("prod_z", APPENDIX_REFERENCE["p4_prod"]),
    "p.4 Culture (Z)": ("cul_z", APPENDIX_REFERENCE["p4_culture"]),
    "p.4 Culture: Self-Sufficiency (Z)": ("ss_z", APPENDIX_REFERENCE["p4_self_suff"]),
    "p.4 Internal Conflict (Z)": ("ic_z", APPENDIX_REFERENCE["p4_int_conf"]),
}

_U_POS = {c: i for i, c in enumerate(UNIVERSE)}
_REF_IDX = {}
for _m, (_arr_key, _rdict) in _REF_SPECS.items():
    _pairs = [(_U_POS[c], float(rv)) for c, rv in _rdict.items() if pd.notna(rv) and c in _U_POS]
    _REF_IDX[_m] = (
        _arr_key,
        np.array([p[0] for p in _pairs], dtype=int),
        np.array([p[1] for p in _pairs], dtype=float),
    )

def _zscore_np(raw, winsor_pct=(1.0, 99.0), active_restd=True):
    valid = ~np.isnan(raw)
    if int(valid.sum()) < MIN_CROSS_SECTION:
        return np.full(len(raw), np.nan, dtype=float)
    if not active_restd:
        return raw.copy()
    v = raw[valid]
    fit = np.clip(v, *np.nanpercentile(v, winsor_pct)) if winsor_pct is not None else v
    mu, sd = float(fit.mean()), float(fit.std(ddof=0))
    out = np.full(len(raw), np.nan, dtype=float)
    out[valid] = 0.0 if (np.isnan(sd) or sd <= 1e-12) else np.clip((v - mu) / sd, -4.5, 4.5)
    return out

def _rank_np(z):
    valid = ~np.isnan(z)
    n = int(valid.sum())
    out = np.full(len(z), np.nan, dtype=float)
    if n >= MIN_CROSS_SECTION:
        rk = pd.Series(z[valid]).rank(method="average", ascending=True).to_numpy(dtype=float)
        out[valid] = (rk - 1.0) / (n - 1.0) * 100.0
    return out

def _agg_leaf(mat, w, winsor_pct=(1.0, 99.0), active_restd=True):
    mask = ~np.isnan(mat)
    num = np.where(mask, mat, 0.0) @ w
    den = mask.astype(float) @ w
    raw = np.where(den > 0.0, num / np.where(den > 0.0, den, 1.0), np.nan)
    z = _zscore_np(raw, winsor_pct=winsor_pct, active_restd=active_restd)
    return z, _rank_np(z)

def _nanmean_cols(cols):
    mat = np.column_stack(cols)
    cnt = (~np.isnan(mat)).sum(axis=1)
    s = np.nansum(mat, axis=1)
    return np.where(cnt > 0, s / np.where(cnt > 0, cnt, 1), np.nan)

# --- Precompute Step 1-3 + Unchanged Leaves Once per (knn_neighbors, include_oecd_min_wage) ---
_FAST_PRECOMP = {}
t_pre = time.time()
_TUNABLE_LEAVES = {
    "ss": "productivity_gauge/culture/self_sufficiency",
    "fin": "strength_determinants/financial_center",
    "eco": "strength_determinants/economic_output",
    "inf": "infrastructure_and_investment",
    "ic": "internal_conflict",
}

for k_nb in KNN_CHOICES:
    for min_w in (False, True):
        fl_b = {
            **REMEDIATION_FLAGS,
            "include_oecd_retire_in_self_suff": True,
            "include_oecd_min_wage": min_w,
            "innovation_include_tlds": False,
            "culture_ols_log1p": False,
        }
        tr_b = build_gauge_trees_exp(fl_b)
        v23, dn23, dc23, _ = eval_asof_2023(tr_b, fl_b, min_non_synth_obs=10, require_macro_anchor=True, knn_neighbors=k_nb)
        dq23 = quality_only_scores(dc23, tr_b, min_cross_section=MIN_CROSS_SECTION)

        def _node_z(np_str):
            return dn23[dn23["node_path"] == np_str].set_index("country_code")["score_z"].reindex(UNIVERSE).to_numpy(dtype=float)

        def _node_s(np_str):
            return dn23[dn23["node_path"] == np_str].set_index("country_code")["score"].reindex(UNIVERSE).to_numpy(dtype=float)

        def _qual_z(gp_str):
            return dq23[dq23["gauge_path"] == gp_str].set_index("country_code")["score_z"].reindex(UNIVERSE).to_numpy(dtype=float)

        leaf_mats = {}
        for lkey, lpath in _TUNABLE_LEAVES.items():
            sub = dc23[dc23["leaf_path"] == lpath]
            piv = sub.pivot(index="component_name", columns="country_code", values="score_z")
            node_comps = tr_b["productivity_gauge"]["children"]["culture"]["children"]["self_sufficiency"]["components"] if lkey == "ss" else (
                tr_b["strength_determinants"]["children"][
                    "financial_center" if lkey == "fin" else "economic_output"
                ]["components"] if lkey in ("fin", "eco") else tr_b[
                    "infrastructure_and_investment" if lkey == "inf" else "internal_conflict"
                ]["components"]
            )
            c_names = [c["name"] for c in node_comps if c["name"] in piv.index]
            c_kinds = [c.get("kind", "") for c in node_comps if c["name"] in piv.index]
            c_nom_w = [c["weight"] for c in node_comps if c["name"] in piv.index]
            mat = piv.reindex(index=c_names, columns=UNIVERSE).to_numpy(dtype=float).T  # 250 x M
            leaf_mats[lkey] = {
                "names": c_names, "kinds": c_kinds, "nom_w": np.array(c_nom_w, dtype=float),
                "pos": {n: i for i, n in enumerate(c_names)}, "mat": mat,
            }

        _FAST_PRECOMP[(k_nb, min_w)] = {
            "val_base": v23.set_index("comparison")["rho"].to_dict(),
            "leaf_mats": leaf_mats,
            # Unchanged culture children (5 of 6) + WYP + indebtedness + WA + health + happiness
            "cul_fixed": [_node_z(f"productivity_gauge/culture/{k}") for k in (
                "corruption", "bureaucracy", "rule_of_law", "savoring_life_vs_achieving", "innovation"
            )],
            "wyp_z": _node_z("productivity_gauge/what_you_pay_vs_what_you_get"),
            "wyp_s": _node_s("productivity_gauge/what_you_pay_vs_what_you_get"),
            "indebt_z": _node_z("indebtedness_gauge"),
            "wa_z": _node_z("future_growth/working_age_growth"),
            "health_z": _node_z("health_index"),
            "happy_z": _node_z("happiness_index"),
            # Unchanged Empire determinants (5 of 8; competitiveness uses wyp_z)
            "emp_fixed": {d: _node_z(f"strength_determinants/{d}") for d in (
                "reserve_currency", "military", "innovation_and_technology", "trade", "education"
            )},
            "qual_fixed": {d: _qual_z(f"strength_determinants/{d}") for d in (
                "military", "innovation_and_technology", "trade", "education"
            )},
        }
        print(f"  [precomp {len(_FAST_PRECOMP)}/{len(KNN_CHOICES) * 2}] k_nb={k_nb}, min_wage={min_w} ready ({time.time() - t_pre:.1f}s)")

_EMP_W = {k: ew(k) for k in EMPIRE_RAW}
_EQ_DETS = ("economic_output", "financial_center", "military", "innovation_and_technology", "trade", "education")
_EQ_W = np.array([EMPIRE_RAW[d] for d in _EQ_DETS], dtype=float)
_EQ_W /= _EQ_W.sum()

def _fast_eval_kw(kw):
    pc = _FAST_PRECOMP[(int(kw["knn_neighbors"]), bool(kw["include_oecd_min_wage"]))]
    lm = pc["leaf_mats"]

    # 1. Self-Sufficiency
    ss_info = lm["ss"]
    ss_w = ss_info["nom_w"].copy()
    if not kw["include_oecd_retire_in_self_suff"] and "hard_work_retire_age" in ss_info["pos"]:
        ss_w[ss_info["pos"]["hard_work_retire_age"]] = 0.0
    ss_w /= ss_w.sum()
    ss_z, ss_s = _agg_leaf(ss_info["mat"], ss_w, winsor_pct=(1.0, 99.0), active_restd=True)

    # 2. Financial Center (Total + Quality)
    fin_info = lm["fin"]
    sz_raw = np.array([kw["fin_sz_mktcap"], kw["fin_sz_traded"], kw["fin_sz_debt"], kw["fin_sz_claims"], kw["fin_sz_fx"]], dtype=float)
    in_raw = np.array([kw["fin_in_mktcap_gdp"], kw["fin_in_turnover"], kw["fin_in_debt_gdp"], kw["fin_in_claims_gdp"], kw["fin_in_fx_gdp"]], dtype=float)
    fin_sh = float(kw["fin_size_share"])
    sz_w = sz_raw / sz_raw.sum() * fin_sh
    in_q_w = in_raw / in_raw.sum()
    in_w = in_q_w * (1.0 - fin_sh)
    fin_w = np.concatenate([sz_w, in_w])
    fin_z, fin_s = _agg_leaf(fin_info["mat"], fin_w, winsor_pct=(1.0, 99.0), active_restd=True)
    finQ_z, finQ_s = _agg_leaf(fin_info["mat"][:, 5:], in_q_w, winsor_pct=(1.0, 99.0), active_restd=True)

    # 3. Economic Output (Total + Quality; leaf_winsor=None, EcoQ single intensity comp)
    eco_info = lm["eco"]
    eco_sh = float(kw["eco_size_share"])
    eco_z, eco_s = _agg_leaf(eco_info["mat"], np.array([eco_sh, 1.0 - eco_sh], dtype=float), winsor_pct=None, active_restd=True)
    ecoQ_z, ecoQ_s = _agg_leaf(eco_info["mat"][:, 1:2], np.array([1.0], dtype=float), winsor_pct=(1.0, 99.0), active_restd=False)

    # 4. Infrastructure & Investment
    inf_info = lm["inf"]
    inf_sh = float(kw["infra_size_share"])
    is_sz = np.array([k == "size" for k in inf_info["kinds"]], dtype=bool)
    inf_w = np.where(is_sz, inf_sh / max(1, int(is_sz.sum())), (1.0 - inf_sh) / max(1, int((~is_sz).sum())))
    inf_z, inf_s = _agg_leaf(inf_info["mat"], inf_w, winsor_pct=(1.0, 99.0), active_restd=True)

    # 5. Internal Conflict
    ic_info = lm["ic"]
    ic_st = float(kw["ic_strikes_cap"])
    ic_sp = float(kw["ic_strikes_split"])
    ic_w = np.array([
        kw["ic_pv"], kw["ic_protest"], kw["ic_phys"], kw["ic_ucdp"],
        ic_st * ic_sp, ic_st * (1.0 - ic_sp),
    ], dtype=float)
    ic_w /= ic_w.sum()
    ic_z, _ = _agg_leaf(ic_info["mat"], ic_w, winsor_pct=(1.0, 99.0), active_restd=True)

    # 6. Downstream Parents (Culture -> Productivity -> GPW -> Future Growth, Empire, CmpT, p2_avg)
    cul_z, cul_s = _agg_leaf(np.column_stack(pc["cul_fixed"] + [ss_z]), np.full(6, 1.0 / 6.0), winsor_pct=(1.0, 99.0), active_restd=True)
    prod_z, prod_s = _agg_leaf(np.column_stack([pc["wyp_z"], cul_z]), np.array([0.70, 0.30]), winsor_pct=(1.0, 99.0), active_restd=True)
    gpw_z, gpw_s = _agg_leaf(np.column_stack([prod_z, pc["indebt_z"]]), np.array([0.65, 0.35]), winsor_pct=(1.0, 99.0), active_restd=True)
    fg_z, fg_s = _agg_leaf(np.column_stack([pc["wa_z"], gpw_z]), np.array([0.25, 0.75]), winsor_pct=(1.0, 99.0), active_restd=True)

    emp_cols = [eco_z, fin_z, pc["emp_fixed"]["reserve_currency"], pc["emp_fixed"]["military"],
                pc["emp_fixed"]["innovation_and_technology"], pc["emp_fixed"]["trade"], pc["emp_fixed"]["education"], pc["wyp_z"]]
    emp_wts = np.array([_EMP_W[d] for d in (
        "economic_output", "financial_center", "reserve_currency", "military",
        "innovation_and_technology", "trade", "education", "competitiveness",
    )], dtype=float)
    emp_z, emp_s = _agg_leaf(np.column_stack(emp_cols), emp_wts, winsor_pct=(1.0, 99.0), active_restd=True)

    eq_cols = [ecoQ_z, finQ_z, pc["qual_fixed"]["military"], pc["qual_fixed"]["innovation_and_technology"],
               pc["qual_fixed"]["trade"], pc["qual_fixed"]["education"]]
    _, empQ_s = _agg_leaf(np.column_stack(eq_cols), _EQ_W, winsor_pct=(1.0, 99.0), active_restd=True)

    cmp3_s = _nanmean_cols([pc["wyp_s"], cul_s, inf_s])
    p2_avg_z = _nanmean_cols([emp_z, pc["health_z"], pc["happy_z"], fg_z])

    arrs = {
        "ss_s": ss_s, "ss_z": ss_z, "cul_s": cul_s, "cul_z": cul_z, "prod_s": prod_s, "prod_z": prod_z,
        "gpw_s": gpw_s, "fg_s": fg_s, "fin_s": fin_s, "fin_z": fin_z, "finQ_s": finQ_s,
        "eco_s": eco_s, "eco_z": eco_z, "ecoQ_s": ecoQ_s, "inf_z": inf_z, "ic_z": ic_z,
        "emp_s": emp_s, "empQ_s": empQ_s, "cmp3_s": cmp3_s, "p2_avg_z": p2_avg_z,
    }
    rho_map = dict(pc["val_base"])
    for m, (akey, idx, rvals) in _REF_IDX.items():
        v = arrs[akey][idx]
        ok = ~np.isnan(v)
        rho_map[m] = round(float(spearmanr(v[ok], rvals[ok])[0]), 3)
    return rho_map

def _unpack_candidate(kw):
    ic_strikes = float(kw["ic_strikes_cap"])
    ic_sp = float(kw["ic_strikes_split"])
    flags = {
        **REMEDIATION_FLAGS,
        "include_oecd_retire_in_self_suff": bool(kw["include_oecd_retire_in_self_suff"]),
        "include_oecd_min_wage": bool(kw["include_oecd_min_wage"]),
        "innovation_include_tlds": False,
        "culture_ols_log1p": False,
        "fin_center_mode": "custom",
        "fin_size_share": float(kw["fin_size_share"]),
        "fin_size_weights": [
            float(kw["fin_sz_mktcap"]), float(kw["fin_sz_traded"]),
            float(kw["fin_sz_debt"]), float(kw["fin_sz_claims"]), float(kw["fin_sz_fx"]),
        ],
        "fin_int_weights": [
            float(kw["fin_in_mktcap_gdp"]), float(kw["fin_in_turnover"]),
            float(kw["fin_in_debt_gdp"]), float(kw["fin_in_claims_gdp"]), float(kw["fin_in_fx_gdp"]),
        ],
        "eco_size_share": float(kw["eco_size_share"]),
        "infra_size_share": float(kw["infra_size_share"]),
        "internal_conflict_weights": {
            "political_stability_wgi": float(kw["ic_pv"]),
            "protests_vdem": float(kw["ic_protest"]),
            "physical_violence_vdem": float(kw["ic_phys"]),
            "internal_conflict_deaths": float(kw["ic_ucdp"]),
            "strikes_days_lost": ic_strikes * ic_sp,
            "strikes_count": ic_strikes * (1.0 - ic_sp),
        },
    }
    return flags, 10, True, int(kw["knn_neighbors"])

# Parity assertion between fast precomputed evaluator and exact eval_asof_2023
_PAR_KW = {
    "knn_neighbors": 8, "include_oecd_retire_in_self_suff": False, "include_oecd_min_wage": True,
    "fin_size_share": 0.62, "fin_sz_mktcap": 0.25, "fin_sz_traded": 0.22, "fin_sz_debt": 0.18, "fin_sz_claims": 0.15, "fin_sz_fx": 0.20,
    "fin_in_mktcap_gdp": 0.30, "fin_in_turnover": 0.25, "fin_in_debt_gdp": 0.15, "fin_in_claims_gdp": 0.15, "fin_in_fx_gdp": 0.15,
    "eco_size_share": 0.81, "infra_size_share": 0.55,
    "ic_pv": 0.28, "ic_protest": 0.18, "ic_phys": 0.22, "ic_ucdp": 0.19, "ic_strikes_cap": 0.13, "ic_strikes_split": 0.60,
}
_par_fl, _pm, _pmac, _pk = _unpack_candidate(_PAR_KW)
_par_slow = eval_asof_2023(build_gauge_trees_exp(_par_fl), _par_fl, _pm, _pmac, _pk)[0].set_index("comparison")["rho"].to_dict()
_par_fast = _fast_eval_kw(_PAR_KW)
_max_fast_diff = max(abs(_par_fast[m] - _par_slow[m]) for m in ALL_METRICS)
assert _max_fast_diff < 1e-12, f"Fast evaluator parity mismatch: {_max_fast_diff}"
print(f"OK: Fast Nevergrad evaluator exact parity verified across all 73 metrics (max_abs_diff = {_max_fast_diff:.1e}).")

def _score_candidate(kw):
    rho_map = _fast_eval_kw(kw)
    guard_shortfalls = [max(0.0, (LATEST_RHO[m] - GUARD_TOL) - rho_map[m]) for m in GUARDED_METRICS]
    guard_pen = 2000.0 * sum(guard_shortfalls) + 5.0 * sum(s > 0.0 for s in guard_shortfalls)
    further_drops = [max(0.0, LATEST_RHO[m] - rho_map[m]) for m in REGRESSED_METRICS]
    drop_pen = 400.0 * sum(further_drops)
    unrec_gaps = [max(0.0, OLDER_RHO[m] - rho_map[m]) for m in REGRESSED_METRICS]
    worst_gap = max(unrec_gaps) if unrec_gaps else 0.0
    reg_gain = float(np.mean([rho_map[m] - LATEST_RHO[m] for m in REGRESSED_METRICS]))
    all_gain = float(np.mean([rho_map[m] - LATEST_RHO[m] for m in ALL_METRICS]))
    reg_l2 = (
        0.02 * (kw["eco_size_share"] - 0.75) ** 2
        + 0.02 * (kw["infra_size_share"] - 0.50) ** 2
        + 0.02 * (kw["fin_size_share"] - 0.60) ** 2
    )
    loss = guard_pen + drop_pen + 30.0 * sum(unrec_gaps) + 25.0 * worst_gap - 5.0 * reg_gain - 2.0 * all_gain + reg_l2
    return loss, rho_map, guard_shortfalls, unrec_gaps

param = ng.p.Instrumentation(
    knn_neighbors=ng.p.TransitionChoice(KNN_CHOICES),
    include_oecd_retire_in_self_suff=ng.p.TransitionChoice([True, False]),
    include_oecd_min_wage=ng.p.TransitionChoice([True, False]),
    fin_size_share=ng.p.Scalar(init=0.60, lower=0.50, upper=0.72),
    fin_sz_mktcap=ng.p.Scalar(init=0.20, lower=0.05, upper=0.55),
    fin_sz_traded=ng.p.Scalar(init=0.20, lower=0.05, upper=0.55),
    fin_sz_debt=ng.p.Scalar(init=0.20, lower=0.05, upper=0.55),
    fin_sz_claims=ng.p.Scalar(init=0.20, lower=0.05, upper=0.55),
    fin_sz_fx=ng.p.Scalar(init=0.20, lower=0.05, upper=0.55),
    fin_in_mktcap_gdp=ng.p.Scalar(init=0.30, lower=0.05, upper=0.60),
    fin_in_turnover=ng.p.Scalar(init=0.25, lower=0.05, upper=0.60),
    fin_in_debt_gdp=ng.p.Scalar(init=0.15, lower=0.05, upper=0.50),
    fin_in_claims_gdp=ng.p.Scalar(init=0.15, lower=0.05, upper=0.50),
    fin_in_fx_gdp=ng.p.Scalar(init=0.15, lower=0.05, upper=0.50),
    eco_size_share=ng.p.Scalar(init=0.78, lower=0.70, upper=0.88),
    infra_size_share=ng.p.Scalar(init=0.50, lower=0.40, upper=0.65),
    ic_pv=ng.p.Scalar(init=0.25, lower=0.10, upper=0.45),
    ic_protest=ng.p.Scalar(init=0.20, lower=0.05, upper=0.35),
    ic_phys=ng.p.Scalar(init=0.20, lower=0.05, upper=0.35),
    ic_ucdp=ng.p.Scalar(init=0.20, lower=0.05, upper=0.35),
    ic_strikes_cap=ng.p.Scalar(init=0.15, lower=0.02, upper=0.15),
    ic_strikes_split=ng.p.Scalar(init=0.50, lower=0.20, upper=0.80),
)

optimizer = ng.optimizers.NGOpt(parametrization=param, budget=NG_BUDGET, num_workers=1)

_SEEDS = [
    {"knn_neighbors": 10, "include_oecd_retire_in_self_suff": True, "include_oecd_min_wage": True,
     "fin_size_share": 0.60, "fin_sz_mktcap": 0.20, "fin_sz_traded": 0.20, "fin_sz_debt": 0.20, "fin_sz_claims": 0.20, "fin_sz_fx": 0.20,
     "fin_in_mktcap_gdp": 0.25, "fin_in_turnover": 0.20, "fin_in_debt_gdp": 0.18, "fin_in_claims_gdp": 0.19, "fin_in_fx_gdp": 0.18,
     "eco_size_share": 0.80, "infra_size_share": 0.50, "ic_pv": 0.25, "ic_protest": 0.20, "ic_phys": 0.20, "ic_ucdp": 0.20,
     "ic_strikes_cap": 0.15, "ic_strikes_split": 0.50},
    {"knn_neighbors": 10, "include_oecd_retire_in_self_suff": False, "include_oecd_min_wage": False,
     "fin_size_share": 0.60, "fin_sz_mktcap": 0.20, "fin_sz_traded": 0.20, "fin_sz_debt": 0.20, "fin_sz_claims": 0.20, "fin_sz_fx": 0.20,
     "fin_in_mktcap_gdp": 0.25, "fin_in_turnover": 0.20, "fin_in_debt_gdp": 0.18, "fin_in_claims_gdp": 0.19, "fin_in_fx_gdp": 0.18,
     "eco_size_share": 0.80, "infra_size_share": 0.50, "ic_pv": 0.25, "ic_protest": 0.20, "ic_phys": 0.20, "ic_ucdp": 0.20,
     "ic_strikes_cap": 0.15, "ic_strikes_split": 0.50},
    {"knn_neighbors": 8, "include_oecd_retire_in_self_suff": False, "include_oecd_min_wage": True,
     "fin_size_share": 0.60, "fin_sz_mktcap": 0.20, "fin_sz_traded": 0.20, "fin_sz_debt": 0.20, "fin_sz_claims": 0.20, "fin_sz_fx": 0.20,
     "fin_in_mktcap_gdp": 0.35, "fin_in_turnover": 0.25, "fin_in_debt_gdp": 0.13, "fin_in_claims_gdp": 0.14, "fin_in_fx_gdp": 0.13,
     "eco_size_share": 0.78, "infra_size_share": 0.50, "ic_pv": 0.25, "ic_protest": 0.20, "ic_phys": 0.20, "ic_ucdp": 0.20,
     "ic_strikes_cap": 0.15, "ic_strikes_split": 0.50},
]
for _sd in _SEEDS:
    try:
        optimizer.suggest(**_sd)
    except Exception:
        pass

t0 = time.time()
best_rec = None
for step in range(NG_BUDGET):
    cand = optimizer.ask()
    loss, rho_map, g_short, u_gaps = _score_candidate(cand.kwargs)
    optimizer.tell(cand, loss)
    if best_rec is None or loss < best_rec["loss"]:
        best_rec = {
            "step": step, "loss": loss, "kwargs": dict(cand.kwargs),
            "n_guard_viol": sum(s > 0.0 for s in g_short),
            "n_unrec": sum(g > 0.0 for g in u_gaps),
            "mean_rho": float(np.mean(list(rho_map.values()))),
        }
        print(f"  [step {step:>3}] loss={loss:7.3f} | guard_viol={best_rec['n_guard_viol']} | unrecovered={best_rec['n_unrec']}/{len(REGRESSED_METRICS)} | mean_rho={best_rec['mean_rho']:.4f}")

print(f"Nevergrad search ({NG_BUDGET} evals) finished in {time.time() - t0:.2f}s.")

# --- Exact Full-Panel (2000..2026) Verification through Unmodified run_gauge_engine ---
best_flags, best_m_obs, best_mac, best_k_nb = _unpack_candidate(best_rec["kwargs"])
best_trees = build_gauge_trees_exp(best_flags)
best_rmode = make_resid_mode_fn_exp(best_flags)

assert not check_tree_weights(best_trees), f"Tree weight error: {check_tree_weights(best_trees)}"
print(f"\nWinning KNN/viability params: min_non_synth_obs={best_m_obs}, require_macro_anchor={best_mac}, knn_neighbors={best_k_nb}")
print("Winning flag deltas vs Latest REMEDIATION_FLAGS:")
for k in sorted(set(best_flags) | set(REMEDIATION_FLAGS)):
    if best_flags.get(k) != REMEDIATION_FLAGS.get(k):
        print(f"  {k}: {best_flags.get(k)}")

df_comp_win, df_node_win, df_rs_win, df_res_win = run_gauge_engine(
    df_full, best_trees,
    year_floor=YEAR_FLOOR, target_end_year=TARGET_END_YEAR, min_cross_section=MIN_CROSS_SECTION,
    universe=UNIVERSE, ineligible=INELIGIBLE, s2_pass_set=_S2_PASS_SET,
    screen_map=df_screen.set_index("indicator_code").to_dict("index"),
    ucdp_synth_keys=UCDP_SYNTHETIC_ZERO_KEYS,
    write_outputs=False,
    knn_neighbors=best_k_nb, min_non_synth_obs=best_m_obs, require_macro_anchor=best_mac,
    resid_mode_fn=best_rmode,
)
df_qual_win = quality_only_scores(df_comp_win, best_trees, min_cross_section=MIN_CROSS_SECTION)
df_empq_win = empire_quality_scores(df_qual_win, empire_raw=EMPIRE_RAW, min_cross_section=MIN_CROSS_SECTION)
df_val_win = _build_val_table(df_node_win, df_qual_win, df_empq_win, HIST_ASOF_YEAR, flags=best_flags)

# Verify rank_support alignment (0 mismatches)
_cs_w = df_comp_win[["code", "leaf_path", "component_name", "year", "score"]].copy()
_cs_w["calib_mode"] = [best_rmode(lp, cn) for lp, cn in zip(_cs_w["leaf_path"], _cs_w["component_name"])]
_cs_w["_scored"] = _cs_w["score"].notna().astype(int)
_rs_w = (
    _cs_w.groupby(["code", "calib_mode", "year"], as_index=False)["_scored"].sum().rename(columns={"code": "indicator_code", "_scored": "n_comp_scored"})
    .merge(_cs_w[["code", "calib_mode", "year", "leaf_path", "component_name"]].drop_duplicates()
           .groupby(["code", "calib_mode", "year"], as_index=False).size().rename(columns={"code": "indicator_code", "size": "_mult"}),
           on=["indicator_code", "calib_mode", "year"], how="outer")
    .merge(df_rs_win, on=["indicator_code", "calib_mode", "year"], how="outer")
)
_rs_bad_w = _rs_w[_rs_w["n_ranked"].isna() | (_rs_w["n_comp_scored"] % _rs_w["_mult"] != 0) | ((_rs_w["n_comp_scored"] // _rs_w["_mult"]) != _rs_w["n_ranked"])]
print(f"Full-panel rank_support mismatches: {len(_rs_bad_w)}")

win_rho = df_val_win.set_index("comparison")["rho"]
cmp_tbl = pd.DataFrame({
    "Older": pd.Series(OLDER_RHO),
    "Latest": pd.Series(LATEST_RHO),
    "Remediated": win_rho,
})
cmp_tbl["d_vs_Latest"] = (cmp_tbl["Remediated"] - cmp_tbl["Latest"]).round(3)
cmp_tbl["d_vs_Older"] = (cmp_tbl["Remediated"] - cmp_tbl["Older"]).round(3)
cmp_tbl["bucket"] = np.where(cmp_tbl["Latest"] < cmp_tbl["Older"], "WAS_REGRESSED", "GUARDED")
cmp_tbl["status"] = np.where(
    cmp_tbl["bucket"] == "GUARDED",
    np.where(cmp_tbl["Remediated"] < cmp_tbl["Latest"] - 1e-6, "REGRESSED_GUARD",
             np.where(cmp_tbl["Remediated"] > cmp_tbl["Latest"] + 1e-6, "IMPROVED_MORE", "HELD")),
    np.where(cmp_tbl["Remediated"] >= cmp_tbl["Older"] - 1e-6, "RECOVERED",
             np.where(cmp_tbl["Remediated"] > cmp_tbl["Latest"] + 1e-6, "PARTIAL_RECOVERY", "STILL_LOW")),
)

print("\n=== FULL-PANEL SUMMARY ACROSS ALL 73 METRICS ===")
print(f"Mean rho -> Older: {cmp_tbl['Older'].mean():.4f} | Latest: {cmp_tbl['Latest'].mean():.4f} | Remediated: {cmp_tbl['Remediated'].mean():.4f}")
print("Status breakdown:", cmp_tbl["status"].value_counts().to_dict())
display(cmp_tbl[(cmp_tbl["bucket"] == "WAS_REGRESSED") | (cmp_tbl["status"] != "HELD")].round(3))
```

  [precomp 1/8] k_nb=8, min_wage=False ready (8.9s)
  [precomp 2/8] k_nb=8, min_wage=True ready (14.8s)
  [precomp 3/8] k_nb=9, min_wage=False ready (20.6s)
  [precomp 4/8] k_nb=9, min_wage=True ready (26.8s)
  [precomp 5/8] k_nb=10, min_wage=False ready (31.2s)
  [precomp 6/8] k_nb=10, min_wage=True ready (36.1s)
  [precomp 7/8] k_nb=12, min_wage=False ready (40.7s)
  [precomp 8/8] k_nb=12, min_wage=True ready (44.3s)
OK: Fast Nevergrad evaluator exact parity verified across all 73 metrics (max_abs_diff = 0.0e+00).
  [step   0] loss=320.738 | guard_viol=13 | unrecovered=15/23 | mean_rho=0.8025
  [step   2] loss=230.534 | guard_viol=5 | unrecovered=20/23 | mean_rho=0.8013
  [step   3] loss=186.999 | guard_viol=5 | unrecovered=20/23 | mean_rho=0.8006
  [step   5] loss=162.282 | guard_viol=5 | unrecovered=19/23 | mean_rho=0.8022
  [step  39] loss=149.483 | guard_viol=4 | unrecovered=19/23 | mean_rho=0.8026
  [step  47] loss=149.469 | guard_viol=4 | unrecovered=19/23 | mean_rho=0.8034
  [step  68] loss=145.651 | guard_viol=4 | unrecovered=16/23 | mean_rho=0.8027
  [step  79] loss=145.530 | guard_viol=4 | unrecovered=16/23 | mean_rho=0.8027
  [step  83] loss=145.409 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8028
  [step  84] loss=145.407 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8029
  [step  85] loss=145.401 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8032
  [step  86] loss=145.401 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8033
  [step  92] loss=145.401 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8033
  [step  97] loss=135.431 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8034
  [step 107] loss=135.400 | guard_viol=4 | unrecovered=15/23 | mean_rho=0.8034
  [step 275] loss=135.195 | guard_viol=4 | unrecovered=18/23 | mean_rho=0.8026
  [step 347] loss=127.225 | guard_viol=4 | unrecovered=18/23 | mean_rho=0.8027
  [step 401] loss=127.195 | guard_viol=4 | unrecovered=18/23 | mean_rho=0.8027
  [step 657] loss=127.195 | guard_viol=4 | unrecovered=18/23 | mean_rho=0.8027
Nevergrad search (800 evals) finished in 24.35s.

Winning KNN/viability params: min_non_synth_obs=10, require_macro_anchor=True, knn_neighbors=10
Winning flag deltas vs Latest REMEDIATION_FLAGS:
  eco_size_share: 0.78
  fin_center_mode: custom
  fin_int_weights: [0.3, 0.3142567634720342, 0.2631496198893202, 0.14408217623251002, 0.15]
  fin_size_share: 0.6255377638233408
  fin_size_weights: [0.19802746421000827, 0.23865922688322702, 0.1783369079899462, 0.26112640958868555, 0.34542709483340156]
  include_oecd_retire_in_self_suff: True
  infra_size_share: 0.4945184744839094
  internal_conflict_weights: {'political_stability_wgi': 0.29686470040995605, 'protests_vdem': 0.20015186299686, 'physical_violence_vdem': 0.14654423340723444, 'internal_conflict_deaths': 0.19530634226134302, 'strikes_days_lost': 0.04951601037526399, 'strikes_count': 0.07687891883214398}
Full-panel rank_support mismatches: 0

=== FULL-PANEL SUMMARY ACROSS ALL 73 METRICS ===
Mean rho -> Older: 0.7994 | Latest: 0.7992 | Remediated: 0.8027
Status breakdown: {'HELD': 43, 'STILL_LOW': 13, 'RECOVERED': 5, 'PARTIAL_RECOVERY': 5, 'REGRESSED_GUARD': 4, 'IMPROVED_MORE': 3}

```csv
,Older,Latest,Remediated,d_vs_Latest,d_vs_Older,bucket,status
p.135 Empire Total (empT),0.816,0.841,0.840,-0.001,0.024,GUARDED,REGRESSED_GUARD
p.135 Empire Quality (empQ),0.955,0.955,0.957,0.002,0.002,GUARDED,IMPROVED_MORE
p.135 Education Quality (EduQ),0.883,0.881,0.881,0.000,-0.002,WAS_REGRESSED,STILL_LOW
p.135 Competitiveness Total (CmpT),0.743,0.762,0.726,-0.036,-0.017,GUARDED,REGRESSED_GUARD
p.135 Economic Output Total (EcoT),0.911,0.892,0.917,0.025,0.006,WAS_REGRESSED,RECOVERED
p.135 Financial Center Total (FinT),0.863,0.869,0.894,0.025,0.031,GUARDED,IMPROVED_MORE
p.135 Financial Center Quality (FinQ),0.811,0.786,0.793,0.007,-0.018,WAS_REGRESSED,PARTIAL_RECOVERY
p.150 Productivity impact,0.839,0.816,0.819,0.003,-0.020,WAS_REGRESSED,PARTIAL_RECOVERY
p.170 Culture impact,0.817,0.793,0.813,0.020,-0.004,WAS_REGRESSED,PARTIAL_RECOVERY
p.146 Real GDP growth (Future Growth),0.829,0.823,0.820,-0.003,-0.009,WAS_REGRESSED,STILL_LOW
p.149 Growth/worker (GPW),0.718,0.713,0.711,-0.002,-0.007,WAS_REGRESSED,STILL_LOW
p.164 Edu cost-qual (cost ratio log),0.882,0.881,0.881,0.000,-0.001,WAS_REGRESSED,STILL_LOW
p.165 Working Hard (35),0.881,0.878,0.878,0.000,-0.003,WAS_REGRESSED,STILL_LOW
"p.176 Culture: Rule of Law (35, Sim. Income)",0.568,0.563,0.563,0.000,-0.005,WAS_REGRESSED,STILL_LOW
"p.178 Culture: Savoring (35, Sim. Income)",0.590,0.585,0.585,0.000,-0.005,WAS_REGRESSED,STILL_LOW
"p.182 Culture: Self-Sufficiency (35, Sim. Income)",0.808,0.758,0.807,0.049,-0.001,WAS_REGRESSED,PARTIAL_RECOVERY
p.2 Average 4-Pillar (Z),0.800,0.810,0.822,0.012,0.022,GUARDED,IMPROVED_MORE
p.6 Per Capita Competitiveness (%),0.545,0.544,0.544,0.000,-0.001,WAS_REGRESSED,STILL_LOW
p.6 Per Capita Competitiveness (%) [vs Productivity],0.491,0.480,0.498,0.018,0.007,WAS_REGRESSED,RECOVERED
p.4 Economic Output (Z),0.903,0.885,0.910,0.025,0.007,WAS_REGRESSED,RECOVERED
p.4 Financial Center (Z),0.886,0.927,0.923,-0.004,0.037,GUARDED,REGRESSED_GUARD
p.4 Geology (Z),0.855,0.854,0.854,0.000,-0.001,WAS_REGRESSED,STILL_LOW
p.4 Acts of Nature (Z),0.742,0.740,0.740,0.000,-0.002,WAS_REGRESSED,STILL_LOW
p.4 Infrastructure & Inv (Z),0.910,0.906,0.910,0.004,0.000,WAS_REGRESSED,RECOVERED
p.4 Productivity (Z),0.809,0.813,0.803,-0.010,-0.006,GUARDED,REGRESSED_GUARD
p.4 Education Prod (Z),0.843,0.842,0.842,0.000,-0.001,WAS_REGRESSED,STILL_LOW
p.4 Culture (Z),0.785,0.784,0.784,0.000,-0.001,WAS_REGRESSED,STILL_LOW
p.4 Culture: Savoring (Z),0.645,0.637,0.637,0.000,-0.008,WAS_REGRESSED,STILL_LOW
p.4 Culture: Self-Sufficiency (Z),0.782,0.748,0.779,0.031,-0.003,WAS_REGRESSED,PARTIAL_RECOVERY
p.4 Internal Conflict (Z),0.669,0.611,0.703,0.092,0.034,WAS_REGRESSED,RECOVERED
```
