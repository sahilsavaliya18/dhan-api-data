# ============================================================
#  fetch_equity.py  — COMPLETE FIXED VERSION
#  Equity Options Data Fetcher (ATM ±10 strikes, 5-min candles)
#
#  Fixes applied:
#    1. Full fetch logic restored (was missing in previous version)
#    2. fetch_equity_day now uses expiryFlag="MONTH" (matches test result)
#    3. load_equity_stocks flexible column detection kept (your improvement)
#    4. Security Master local cache kept (your improvement)
#    5. HTTP 400 error logging kept (your improvement)
# ============================================================

import os
import sys
import io
import json
import time
import threading
import calendar
import logging
import requests
import numpy as np
import pandas as pd
from datetime import date, datetime, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

from dhan_pipeline.config import (
    ROOT_DIR, HEADERS, FETCH_YEARS, FETCH_MODE, FETCH_START, FETCH_END,
    EQUITY_INTERVAL, EQUITY_STRIKE_OFFSETS,
    EQUITY_EXPIRY_RULES, STOCKS_EXCEL_PATH, SECURITY_MASTER_URL,
    DAILY_REQUEST_LIMIT, PARALLEL_WORKERS, MAX_REQ_PER_SECOND,
    MAX_RETRIES, RETRY_DELAY, REQUEST_DELAY
)

# ── CONSTANTS (imported from shared_utils — single source of truth) ───
from dhan_pipeline.shared_utils import MONTHS, CAP_CATEGORIES
EQUITY_ROOT       = os.path.join(ROOT_DIR, "EQUITY")
STATE_FILE        = os.path.join(ROOT_DIR, "equity_fetch_state.json")
LOG_FILE          = os.path.join(ROOT_DIR, "equity_fetch_log.txt")
ROLLINGOPTION_URL = "https://api.dhan.co/v2/charts/rollingoption"
SECURITY_MASTER_FILE = os.path.join(ROOT_DIR, "dhan_security_master.csv")

# ── LOGGING SETUP ─────────────────────────────────────────────
os.makedirs(ROOT_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
#  RATE LIMITER
# ═══════════════════════════════════════════════════════════════
class RateLimiter:
    def __init__(self, state_file=None):
        self._lock         = threading.Lock()
        self._daily_count  = 0
        self._session_date = date.today()
        self._last_call    = 0.0
        self._min_interval = 1.0 / MAX_REQ_PER_SECOND
        self._paused       = False

        # Restore daily count from persisted state (crash recovery)
        # WHY: If the script crashes at 17,500 requests and restarts,
        # without this fix the counter resets to 0 and risks exceeding
        # the 20K daily API cap — which could get the account banned.
        if state_file and os.path.exists(state_file):
            try:
                with open(state_file, "r") as f:
                    state = json.load(f)
                if state.get("session_date") == str(self._session_date):
                    self._daily_count = state.get("daily_count", 0)
                    if self._daily_count > 0:
                        log.info(f"🔄 Restored daily count: {self._daily_count:,} "
                                 f"(from previous run today)")
            except Exception:
                pass

    def acquire(self):
        with self._lock:
            today = date.today()
            if today != self._session_date:
                self._daily_count  = 0
                self._session_date = today
                self._paused       = False
                log.info("🌅 New day detected — daily request counter reset.")

            if self._daily_count >= DAILY_REQUEST_LIMIT:
                self._paused = True
                return False

            elapsed = time.time() - self._last_call
            if elapsed < self._min_interval:
                time.sleep(self._min_interval - elapsed)

            self._daily_count += 1
            self._last_call    = time.time()
            return True

    @property
    def count(self):
        with self._lock: return self._daily_count

    @property
    def paused(self):
        with self._lock: return self._paused

RATE = RateLimiter(state_file=STATE_FILE)

# ═══════════════════════════════════════════════════════════════
#  STATE MANAGEMENT
# ═══════════════════════════════════════════════════════════════
def load_state():
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r") as f:
                return json.load(f)
        except Exception:
            pass
    return {"session_date": str(date.today()), "daily_count": 0,
            "completed": {}, "in_progress": None}

def save_state(state):
    state["session_date"] = str(date.today())
    state["daily_count"]  = RATE.count
    try:
        with open(STATE_FILE, "w") as f:
            json.dump(state, f, indent=2)
    except Exception as e:
        log.warning(f"⚠️  Could not save state: {e}")

def mark_complete(state, stock, year, month_num):
    state["completed"][f"{stock}-{year}-{month_num:02d}"] = True
    state["in_progress"] = None
    save_state(state)

def is_complete(state, stock, year, month_num):
    return state["completed"].get(f"{stock}-{year}-{month_num:02d}", False)

# ═══════════════════════════════════════════════════════════════
#  DATE HELPERS
# ═══════════════════════════════════════════════════════════════
from dhan_pipeline.setup_folders import NSE_HOLIDAYS, get_trading_days

def get_equity_expiry_weekday(ref_date):
    for rule in EQUITY_EXPIRY_RULES:
        if date.fromisoformat(rule["from_date"]) <= ref_date <= date.fromisoformat(rule["to_date"]):
            return rule["monthly_day"]
    return 3  # default Thursday

def get_monthly_expiry(year, month):
    """Last Thursday/Tuesday of month, adjusted backward past holidays."""
    ref      = date(year, month, 1)
    weekday  = get_equity_expiry_weekday(ref)
    last_day = calendar.monthrange(year, month)[1]
    d        = date(year, month, last_day)
    while d.weekday() != weekday:
        d -= timedelta(days=1)
    holidays = NSE_HOLIDAYS.get(year, set())
    while d in holidays or d.weekday() >= 5:
        d -= timedelta(days=1)
    return d

def get_equity_expiry_code(trade_date, monthly_expiry, expiry_weekday):
    """Calculate correct expiryCode (distance in weekly steps to monthly expiry)."""
    if trade_date >= monthly_expiry:
        return 1
    days_ahead = (expiry_weekday - trade_date.weekday()) % 7
    if days_ahead == 0:
        days_ahead = 7
    nearest = trade_date + timedelta(days=days_ahead)
    code = 1
    while nearest < monthly_expiry:
        nearest += timedelta(days=7)
        code    += 1
    return code

# ═══════════════════════════════════════════════════════════════
#  SECURITY MASTER (with local cache — your improvement kept)
# ═══════════════════════════════════════════════════════════════
_security_master_cache = None

def download_security_master():
    global _security_master_cache
    if _security_master_cache is not None:
        return _security_master_cache

    # Check local cache — re-download if older than 7 days
    # WHY: New stocks added to NSE won't have security IDs in a stale cache.
    # Without this check, the cache lives forever and new stocks fail silently.
    if os.path.exists(SECURITY_MASTER_FILE):
        file_age_days = (date.today() - date.fromtimestamp(
            os.path.getmtime(SECURITY_MASTER_FILE)
        )).days
        if file_age_days > 7:
            log.info(f"📂 Security Master is {file_age_days} days old — refreshing...")
        else:
            try:
                log.info("📂 Loading Security Master from local cache...")
                df = pd.read_csv(SECURITY_MASTER_FILE, low_memory=False)
                _security_master_cache = df
                log.info(f"   ✅ Loaded {len(df):,} rows from cache ({file_age_days}d old)")
                return df
            except Exception:
                log.warning("   Local cache corrupt, downloading fresh...")

    log.info("📥 Downloading Dhan Security Master...")
    try:
        resp = requests.get(SECURITY_MASTER_URL, timeout=60)
        resp.raise_for_status()
        with open(SECURITY_MASTER_FILE, "wb") as f:
            f.write(resp.content)
        df = pd.read_csv(io.StringIO(resp.text), low_memory=False)
        _security_master_cache = df
        log.info(f"   ✅ Downloaded & saved {len(df):,} rows")
        return df
    except Exception as e:
        log.error(f"   ❌ Security Master failed: {e}")
        return None

def resolve_security_id(stock_name, security_master):
    if security_master is None:
        return None
    mask = (
        (security_master["SEM_TRADING_SYMBOL"].str.upper() == stock_name.upper()) &
        (security_master["SEM_INSTRUMENT_NAME"] == "EQUITY") &
        (security_master["SEM_EXM_EXCH_ID"] == "NSE")
    )
    matches = security_master[mask]
    return int(matches.iloc[0]["SEM_SMST_SECURITY_ID"]) if not matches.empty else None

# ═══════════════════════════════════════════════════════════════
#  LOAD STOCKS (your flexible column detection kept)
# ═══════════════════════════════════════════════════════════════
def load_equity_stocks(security_master=None):
    if not os.path.exists(STOCKS_EXCEL_PATH):
        log.error(f"❌ stocks.xlsx not found: {STOCKS_EXCEL_PATH}")
        return []

    xl         = pd.ExcelFile(STOCKS_EXCEL_PATH)
    all_stocks = []
    skipped    = 0

    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [str(c).strip().lower() for c in df.columns]  # type: ignore[assignment]

        # Flexible column name detection (your improvement)
        possible  = ["stock_name", "stock name", "name", "symbol", "ticker", "stock"]
        stock_col = next((col for col in possible if col in df.columns), None)
        if not stock_col:
            log.error(f"  ❌ Sheet {cap} missing stock column. Found: {list(df.columns)}")
            continue

        df = df[df[stock_col].notna() & df[stock_col].astype(str).str.strip().ne("")].copy()  # type: ignore[assignment]
        df[stock_col] = df[stock_col].astype(str).str.strip().str.upper()

        for _, row in df.iterrows():
            name = row[stock_col]
            gap  = int(row.get("strike_gap", 50) or 50)
            sid  = None

            if "security_id" in row and pd.notna(row["security_id"]):  # type: ignore[arg-type]
                try:
                    sid = int(row["security_id"])
                except Exception:
                    pass

            if sid is None:
                sid = resolve_security_id(name, security_master)

            if sid is None:
                log.warning(f"  ⚠️  {name} ({cap}): security_id not found — SKIPPED")
                skipped += 1
                continue

            all_stocks.append({
                "name": name, "cap": cap,
                "security_id": sid, "strike_gap": gap,
                "exchange_segment": "NSE_FNO"
            })

    log.info(f"📋 Loaded {len(all_stocks)} stocks ({skipped} skipped)")
    return all_stocks

# ═══════════════════════════════════════════════════════════════
#  PATH HELPERS
# ═══════════════════════════════════════════════════════════════
def get_year_dir(stock, year):
    return os.path.join(EQUITY_ROOT, stock["cap"], stock["name"], str(year))

def get_temp_dir(stock, year):
    return os.path.join(get_year_dir(stock, year), "TEMP")

def get_monthly_file(stock, year, month_num):
    return os.path.join(get_year_dir(stock, year),
                        f"{stock['name']}_M_{MONTHS[month_num]}_{year}.parquet")

def get_temp_file(stock, year, date_str):
    return os.path.join(get_temp_dir(stock, year),
                        f"{stock['name']}_TEMP_{date_str}.parquet")

# ═══════════════════════════════════════════════════════════════
#  API CALL WITH RETRY (your HTTP 400 logging kept)
# ═══════════════════════════════════════════════════════════════
def fetch_with_retry(payload, label):
    for attempt in range(1, MAX_RETRIES + 1):
        if not RATE.acquire():
            return None
        try:
            resp = requests.post(ROLLINGOPTION_URL, headers=HEADERS,
                                 json=payload, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            elif resp.status_code == 400:
                log.warning(f"  ❌ [{label}] HTTP 400 | {resp.text[:300]}")
                return None  # 400 = bad request, no point retrying
            elif resp.status_code == 401:
                log.error(f"  🔑 [{label}] Token expired!")
                return None
            elif resp.status_code == 429:
                log.warning(f"  🚦 [{label}] Rate limit hit (429). Waiting 10s...")
                time.sleep(10)
            else:
                log.warning(f"  ⚠️  [{label}] HTTP {resp.status_code}")
        except Exception as e:
            log.warning(f"  ⚠️  [{label}] Error: {e}")

        if attempt < MAX_RETRIES:
            time.sleep(RETRY_DELAY)
    return None

# ═══════════════════════════════════════════════════════════════
#  BUILD DATAFRAME
# ═══════════════════════════════════════════════════════════════
def parse_timestamps(ts_list):
    ts   = pd.to_numeric(pd.Series(ts_list), errors="coerce")
    unit = "ms" if ts.dropna().max() > 1e10 else "s"  # type: ignore[operator]
    dt   = pd.to_datetime(ts, unit=unit, utc=True)  # type: ignore[call-overload]
    return dt.dt.tz_convert("Asia/Kolkata").dt.strftime("%Y-%m-%d %H:%M:%S")

def build_df(data_dict, option_type, offset, expiry_date, stock):
    if not data_dict or "timestamp" not in data_dict or len(data_dict["timestamp"]) == 0:
        return None
    n = len(data_dict["timestamp"])

    spot_series = pd.Series(data_dict.get("spot", [np.nan] * n))
    strike_gap = stock["strike_gap"]

    # Calculate atm_strike dynamically per row based on spot
    atm_strike_series = (spot_series / strike_gap).round() * strike_gap
    strike_series = atm_strike_series + (offset * strike_gap)

    df = pd.DataFrame({
        "datetime":    parse_timestamps(data_dict["timestamp"]),
        "spot":        spot_series,
        "strike":      strike_series,
        "option_type": option_type,
        "open":        data_dict.get("open",   [np.nan] * n),
        "high":        data_dict.get("high",   [np.nan] * n),
        "low":         data_dict.get("low",    [np.nan] * n),
        "close":       data_dict.get("close",  [np.nan] * n),
        "volume":      data_dict.get("volume", [0]      * n),
        "iv":          data_dict.get("iv",     [np.nan] * n),
        "oi":          data_dict.get("oi",     [0]      * n),
    })
    df["datetime_dt"]    = pd.to_datetime(df["datetime"])
    df["days_to_expiry"] = (pd.to_datetime(expiry_date) - df["datetime_dt"]).dt.days
    df["atm_strike"]     = atm_strike_series
    df["strike_offset"]  = offset
    df.drop(columns=["datetime_dt"], inplace=True)
    return df

# ═══════════════════════════════════════════════════════════════
#  TEST MODE
# ═══════════════════════════════════════════════════════════════
def test_equity_endpoint(stock, sample_date=None):
    """Test MONTH + expiryCode=1 first (confirmed working). Fallback to WEEK."""
    if sample_date is None:
        # BUG FIX: original code used max(FETCH_YEARS) which could be a future
        # year (e.g. 2026), then picked td[-3] = a future date. The API returns
        # empty for future dates → test fails → script exits prematurely.
        # FIX: walk FETCH_YEARS from most recent to oldest and find the most
        # recent trading day that is strictly in the past (≤ yesterday).
        today     = date.today()
        yesterday = today - timedelta(days=1)
        sample_date = None
        for yr in sorted(FETCH_YEARS, reverse=True):
            td = get_trading_days(yr)
            past_days = [d for d in td if d <= yesterday]
            if past_days:
                sample_date = past_days[-1]   # most recent past trading day
                break
        if sample_date is None:
            log.error("  ❌ Cannot find any past trading day in FETCH_YEARS")
            return None

    date_str = sample_date.strftime("%Y-%m-%d")
    log.info(f"\n{'─'*65}")
    log.info(f"  🔬 SIMPLE TEST FOR STOCK OPTIONS — {stock['name']}")
    log.info(f"     Test date   : {date_str}")
    log.info(f"{'─'*65}")

    payload = {
        "exchangeSegment": "NSE_FNO",
        "interval":        EQUITY_INTERVAL,
        "securityId":      stock["security_id"],
        "instrument":      "OPTSTK",
        "expiryFlag":      "MONTH",
        "expiryCode":      1,
        "strike":          "ATM",
        "drvOptionType":   "CALL",
        "requiredData":    ["open","high","low","close","volume","iv","oi","spot"],
        "fromDate":        date_str,
        "toDate":          date_str,
    }

    resp = fetch_with_retry(payload, f"TEST {stock['name']} MONTH code=1")
    if resp and "data" in resp:
        ce = resp["data"].get("ce", {})
        if ce.get("timestamp") and len(ce["timestamp"]) > 0:
            log.info("  ✅ SUCCESS! MONTH + expiryCode=1 works")
            log.info("     → We will use this combination going forward.")
            return "MONTH"

    log.warning("  ⚠️  MONTH code=1 failed — trying WEEK code=1 fallback...")

    payload["expiryFlag"] = "WEEK"
    resp2 = fetch_with_retry(payload, f"TEST {stock['name']} WEEK code=1")
    if resp2 and "data" in resp2 and resp2["data"].get("ce", {}).get("timestamp"):
        log.info("  ✅ WEEK + code=1 worked! Will use WEEK flag.")
        return "WEEK"

    log.error("  ❌ Both MONTH and WEEK failed.")
    log.error("     Check: 1) access-token expired  2) security_id correct  3) data plan active")
    return None

# ═══════════════════════════════════════════════════════════════
#  FETCH ONE TRADING DAY
#  FIX: expiryFlag now uses "MONTH" (confirmed by test) ← FIXED
# ═══════════════════════════════════════════════════════════════
def fetch_equity_day(stock, trade_date, monthly_expiry, expiry_flag="MONTH"):
    date_str  = trade_date.strftime("%Y-%m-%d")
    temp_file = get_temp_file(stock, trade_date.year, date_str)

    if os.path.exists(temp_file):
        return "skipped", 0.0

    day_start   = time.time()
    exp_str     = monthly_expiry.strftime("%Y-%m-%d")
    exp_weekday = get_equity_expiry_weekday(trade_date)

    # Try multiple expiryCode values — this fixes most DH-905 errors
    possible_codes = [1, 2, 3, 0]   # Most common working values

    for expiry_code in possible_codes:
        if RATE.paused:
            return "limit", time.time() - day_start

        atm_payload = {
            "exchangeSegment": "NSE_FNO",
            "interval":        EQUITY_INTERVAL,
            "securityId":      stock["security_id"],
            "instrument":      "OPTSTK",
            "expiryFlag":      expiry_flag,
            "expiryCode":      expiry_code,          # Try different codes
            "strike":          "ATM",
            "drvOptionType":   "CALL",
            "requiredData":    ["open","high","low","close","volume","iv","oi","spot"],
            "fromDate":        date_str,
            "toDate":          date_str,
        }

        resp_atm = fetch_with_retry(atm_payload, f"{stock['name']} ATM {date_str} code={expiry_code}")
        
        if resp_atm and "data" in resp_atm and resp_atm["data"].get("ce", {}).get("spot"):
            # Success! Use this code for the whole day
            break
        else:
            log.info(f"    [{stock['name']}] code={expiry_code} failed on {date_str}, trying next...")
            time.sleep(1.0)
    else:
        # All codes failed
        log.info(f"    [{stock['name']}] ⚠️  No data on {date_str} (possibly holiday or no options data)")
        return "no_data", time.time() - day_start

    # Got valid ATM response
    try:
        spot_price = float(resp_atm["data"]["ce"]["spot"][0])
        atm_strike = round(spot_price / stock["strike_gap"]) * stock["strike_gap"]
    except Exception as e:
        log.warning(f"    [{stock['name']}] ATM parse error: {e}")
        return "failed", time.time() - day_start

    # Now fetch all strikes using the working expiry_code
    all_frames = []
    for offset in EQUITY_STRIKE_OFFSETS:
        strike_key = "ATM" if offset == 0 else f"ATM{offset:+d}"

        for opt_type in ["CALL", "PUT"]:
            if RATE.paused:
                return "limit", time.time() - day_start

            payload = {
                **atm_payload,
                "strike":        strike_key,
                "drvOptionType": opt_type,
                "expiryCode":    expiry_code,   # Use the same working code
            }

            resp = fetch_with_retry(payload, f"{stock['name']} {date_str} {strike_key} {opt_type[:1]}")
            time.sleep(REQUEST_DELAY)

            if resp and "data" in resp:
                key  = "ce" if opt_type == "CALL" else "pe"
                data = resp["data"].get(key, {})
                df   = build_df(data, opt_type, offset, exp_str, stock)
                if df is not None and not df.empty:
                    all_frames.append(df)

    if not all_frames:
        log.info(f"    [{stock['name']}] ⚠️  All strikes empty on {date_str}")
        return "no_data", time.time() - day_start

    # ── Log which strikes were missing (NSE did not list them) ──
    combined_long_check = pd.concat(all_frames, ignore_index=True)
    fetched_offsets  = set(combined_long_check["strike_offset"].unique())
    expected_offsets = set(EQUITY_STRIKE_OFFSETS)
    missing_offsets  = expected_offsets - fetched_offsets
    if missing_offsets:
        log.info(f"    [{stock['name']}] ℹ️  {date_str}: {len(missing_offsets)} strikes not listed "
                 f"by NSE (offsets: {sorted(missing_offsets)}) — normal for far OTM")

    # ── Merge CE + PE with OUTER join ───────────────────────────
    # outer join keeps strikes where only CE or only PE has data
    # inner join was silently dropping valid strikes when one side was illiquid
    combined_long = combined_long_check
    ce_df = combined_long[combined_long["option_type"] == "CALL"].copy()
    pe_df = combined_long[combined_long["option_type"] == "PUT"].copy()

    for col in ["open","high","low","close","volume","iv","oi"]:
        ce_df = ce_df.rename(columns={col: f"{col}_CE"})  # type: ignore[call-overload]
        pe_df = pe_df.rename(columns={col: f"{col}_PE"})  # type: ignore[call-overload]

    combined = pd.merge(
        ce_df.drop(columns=["option_type"]),
        pe_df.drop(columns=["option_type","spot"]),
        on=["datetime","strike","atm_strike","strike_offset","days_to_expiry"],
        how="outer"   # ← FIXED: was "inner", silently dropped strikes where only CE or PE had data
    )

    # Fill missing side columns with NaN/0 — honest representation of illiquid strikes
    for col in ["open_CE","high_CE","low_CE","close_CE","volume_CE","iv_CE","oi_CE"]:
        if col not in combined.columns:
            combined[col] = np.nan
    for col in ["open_PE","high_PE","low_PE","close_PE","volume_PE","iv_PE","oi_PE"]:
        if col not in combined.columns:
            combined[col] = np.nan

    # spot may be NaN on PE-only rows — forward fill within same strike
    if "spot" in combined.columns:
        combined["spot"] = combined.groupby("strike")["spot"].transform(
            lambda x: x.ffill().bfill()
        )

    # ── Data availability flag — use this in backtests to filter rows ──
    # "BOTH"    → CE and PE both present  → safe for all dual-leg strategies
    # "CE_ONLY" → only CE has data        → PE was illiquid or not listed by NSE
    # "PE_ONLY" → only PE has data        → CE was illiquid or not listed by NSE
    combined["data_availability"] = "BOTH"
    combined.loc[combined["close_CE"].isna(), "data_availability"] = "PE_ONLY"
    combined.loc[combined["close_PE"].isna(), "data_availability"] = "CE_ONLY"

    combined["pcr"]              = np.where(combined["oi_CE"] > 0,
                                            combined["oi_PE"] / combined["oi_CE"], np.nan)
    combined["synthetic_future"] = combined["close_CE"] - combined["close_PE"] + combined["strike"]
    combined = combined.sort_values(["datetime","strike_offset"]).reset_index(drop=True)

    os.makedirs(get_temp_dir(stock, trade_date.year), exist_ok=True)
    combined.to_parquet(temp_file, index=False, engine="pyarrow", compression="snappy")

    log.info(f"    [{stock['name']}] ✅ {date_str} → {len(combined):,} rows | ATM={atm_strike} | flag={expiry_flag} | code={expiry_code}")
    return "success", time.time() - day_start
# ═══════════════════════════════════════════════════════════════
#  MERGE TEMP FILES → MONTHLY PARQUET
# ═══════════════════════════════════════════════════════════════
def merge_monthly(stock, year, month_num, trading_days_in_month):
    frames = []
    for d in trading_days_in_month:
        tf = get_temp_file(stock, year, d.strftime("%Y-%m-%d"))
        if os.path.exists(tf):
            try:
                frames.append(pd.read_parquet(tf))
            except Exception as e:
                log.warning(f"  ⚠️  Could not read temp file {os.path.basename(tf)}: {e}")

    if not frames:
        log.warning(f"  ⚠️  [{stock['name']}] No temp files for {MONTHS[month_num]} {year}")
        return False

    df = pd.concat(frames, ignore_index=True)
    df = df.sort_values(["datetime","strike_offset"]).reset_index(drop=True)

    out_file = get_monthly_file(stock, year, month_num)
    os.makedirs(os.path.dirname(out_file), exist_ok=True)
    df.to_parquet(out_file, index=False, engine="pyarrow", compression="snappy")

    size_mb = os.path.getsize(out_file) / (1024 * 1024)
    log.info(f"  📦 [{stock['name']}] {MONTHS[month_num]} {year} → "
             f"{len(frames)} days | {len(df):,} rows | {size_mb:.1f} MB")

    # Clean up temp files after successful merge
    for d in trading_days_in_month:
        tf = get_temp_file(stock, year, d.strftime("%Y-%m-%d"))
        if os.path.exists(tf):
            os.remove(tf)
    return True

# ═══════════════════════════════════════════════════════════════
#  FETCH ONE FULL MONTH FOR ONE STOCK
# ═══════════════════════════════════════════════════════════════
def fetch_equity_month(stock, year, month_num, all_trading_days, state, expiry_flag="MONTH"):
    """
    Fetch all trading days of one month for one stock.
    Returns: "done" | "limit" | "skipped"
    """
    # Skip if already complete
    if is_complete(state, stock["name"], year, month_num):
        return "skipped"
    if os.path.exists(get_monthly_file(stock, year, month_num)):
        mark_complete(state, stock["name"], year, month_num)
        return "skipped"

    month_days = [d for d in all_trading_days if d.month == month_num and d.year == year]
    if not month_days:
        return "skipped"

    monthly_expiry = get_monthly_expiry(year, month_num)

    # Crash recovery — find which days already have temp files
    temp_done = {d for d in month_days
                 if os.path.exists(get_temp_file(stock, year, d.strftime("%Y-%m-%d")))}

    days_to_fetch = [d for d in month_days if d not in temp_done]

    if temp_done:
        log.info(f"  🔄 [{stock['name']}] Resume {MONTHS[month_num]} {year}: "
                 f"{len(temp_done)} temp days found, {len(days_to_fetch)} remaining")

    stats = {"success": 0, "failed": 0, "no_data": 0}

    for d in days_to_fetch:
        if RATE.paused:
            state["in_progress"] = {
                "stock": stock["name"], "cap": stock["cap"],
                "year": year, "month_num": month_num,
            }
            save_state(state)
            log.warning(f"  ⏸️  [{stock['name']}] Daily limit hit mid-month")
            return "limit"

        status, _ = fetch_equity_day(stock, d, monthly_expiry, expiry_flag)

        if status in ("success", "skipped"):
            stats["success"] += 1
            temp_done.add(d)
        elif status == "limit":
            state["in_progress"] = {
                "stock": stock["name"], "cap": stock["cap"],
                "year": year, "month_num": month_num,
            }
            save_state(state)
            return "limit"
        elif status == "no_data":
            stats["no_data"] += 1
        else:
            stats["failed"] += 1

    # Merge all temp files → monthly parquet
    merge_monthly(stock, year, month_num, month_days)
    mark_complete(state, stock["name"], year, month_num)
    return "done"

# ═══════════════════════════════════════════════════════════════
#  FETCH ALL YEARS FOR ONE STOCK  (runs in a thread)
# ═══════════════════════════════════════════════════════════════
def fetch_equity_stock(stock, years, state, expiry_flag="MONTH"):
    """
    Fetch all requested years/months for one stock.
    Called from ThreadPoolExecutor.
    """
    log.info(f"\n{'#'*65}")
    log.info(f"#  [{stock['cap']}] {stock['name']} (sid={stock['security_id']})")
    log.info(f"{'#'*65}")

    stock_stats = {"done": 0, "skipped": 0, "limit": False}

    for year in years:
        today = date.today()
        trading_days = get_trading_days(year)

        # BUG FIX: skip future trading days — API has no data for them.
        # Without this, months like Dec 2026 would be attempted, all
        # return no_data, and yearly auto-build never triggers.
        trading_days   = [d for d in trading_days if d < today]
        months_in_year = sorted(set(d.month for d in trading_days if d.year == year))

        if not trading_days:
            log.info(f"  [{{stock['name']}}] {year}: no past trading days yet, skipping")
            continue

        for month_num in months_in_year:
            if RATE.paused:
                stock_stats["limit"] = True
                return stock_stats

            result = fetch_equity_month(stock, year, month_num,
                                        trading_days, state, expiry_flag)

            if result == "done":
                stock_stats["done"] += 1
            elif result == "skipped":
                stock_stats["skipped"] += 1
            elif result == "limit":
                stock_stats["limit"] = True
                return stock_stats

    log.info(f"  🏁 {stock['name']} finished — "
             f"Done: {stock_stats['done']} | Skipped: {stock_stats['skipped']}")
    return stock_stats

# ═══════════════════════════════════════════════════════════════
#  YEARLY ROLLUP
# ═══════════════════════════════════════════════════════════════
def build_yearly(stock, year):
    """Merge all 12 monthly parquets → STOCKNAME_YEARLY_YEAR.parquet"""
    year_dir = get_year_dir(stock, year)
    frames   = []

    for m in range(1, 13):
        mf = get_monthly_file(stock, year, m)
        if os.path.exists(mf):
            frames.append(pd.read_parquet(mf))

    if not frames:
        return

    df = pd.concat(frames, ignore_index=True)
    df = df.sort_values(["datetime","strike_offset"]).reset_index(drop=True)

    out = os.path.join(year_dir, f"{stock['name']}_YEARLY_{year}.parquet")
    df.to_parquet(out, index=False, engine="pyarrow", compression="snappy")
    size_mb = os.path.getsize(out) / (1024 * 1024)
    log.info(f"  📅 [{stock['name']}] YEARLY {year} → {len(df):,} rows | {size_mb:.1f} MB")

def try_auto_yearly(stock, year, state):
    """Auto-build yearly parquet if all months of the year are complete."""
    trading_days = get_trading_days(year)
    months       = sorted(set(d.month for d in trading_days if d.year == year))
    all_done     = all(
        is_complete(state, stock["name"], year, m) or
        os.path.exists(get_monthly_file(stock, year, m))
        for m in months
    )
    if all_done:
        yearly = os.path.join(get_year_dir(stock, year),
                              f"{stock['name']}_YEARLY_{year}.parquet")
        if not os.path.exists(yearly):
            log.info(f"  🔄 Auto-building yearly: {stock['name']} {year}")
            build_yearly(stock, year)

# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    start_time = time.time()

    print("=" * 75)
    print("  EQUITY OPTIONS DATA FETCHER — COMPLETE VERSION")
    print("=" * 75)

    # ── CLI args ───────────────────────────────────────────────
    run_test_only = "--test" in sys.argv
    years_to_run  = FETCH_YEARS

    if FETCH_MODE == "date_range":
        s = date.fromisoformat(FETCH_START)
        e = date.fromisoformat(FETCH_END)
        years_to_run = list(range(s.year, e.year + 1))

    for arg in sys.argv[1:]:
        if arg.isdigit():
            years_to_run = [int(arg)]

    # ── Setup ─────────────────────────────────────────────────
    state           = load_state()
    security_master = download_security_master()
    stocks          = load_equity_stocks(security_master)

    if not stocks:
        print("❌ No stocks loaded. Check stocks.xlsx and try again.")
        sys.exit(1)

    log.info(f"📋 Stocks: {len(stocks)} | Years: {years_to_run} | Workers: {PARALLEL_WORKERS}")
    log.info(f"🔢 Daily request limit: {DAILY_REQUEST_LIMIT:,}")

    # ── Test mode ─────────────────────────────────────────────
    log.info("\n" + "─"*65)
    log.info("  STEP 1 — Endpoint test...")
    log.info("─"*65)

    test_stock   = stocks[0]
    expiry_flag  = test_equity_endpoint(test_stock)   # Returns "MONTH", "WEEK", or None

    if expiry_flag is None:
        log.error("❌ Test failed. Fix issues before running full fetch.")
        sys.exit(1)

    if run_test_only:
        log.info("✅ Test passed! Re-run without --test for full fetch.")
        sys.exit(0)

    log.info(f"✅ Test passed — using expiryFlag='{expiry_flag}' for all stocks\n")

    # ── Parallel fetch ─────────────────────────────────────────
    grand_done = grand_skipped = grand_limit = 0

    with ThreadPoolExecutor(max_workers=PARALLEL_WORKERS) as executor:
        futures = {
            executor.submit(fetch_equity_stock, stock, years_to_run, state, expiry_flag): stock
            for stock in stocks
        }
        for future in as_completed(futures):
            stock = futures[future]
            try:
                result         = future.result()
                grand_done    += result["done"]
                grand_skipped += result["skipped"]
                if result["limit"]:
                    grand_limit += 1
            except Exception as e:
                log.error(f"❌ {stock['name']} thread error: {e}")

            # Auto-build yearly after each stock completes
            for yr in years_to_run:
                try_auto_yearly(stock, yr, state)

    # ── Final summary ──────────────────────────────────────────
    elapsed = time.time() - start_time
    save_state(state)

    print(f"\n{'='*75}")
    print("  EQUITY FETCH SUMMARY")
    print(f"{'='*75}")
    print(f"  ✅ Months completed  : {grand_done}")
    print(f"  ⏭️  Months skipped    : {grand_skipped}")
    print(f"  ⏸️  Stocks paused     : {grand_limit} (daily limit — resume tomorrow)")
    print(f"  🔢 Total API calls   : {RATE.count:,}")
    print(f"  ⏱️  Total time        : {elapsed:.0f}s ({elapsed/60:.1f} min)")
    print(f"  📄 Full log saved to : {LOG_FILE}")
    if grand_limit:
        print(f"\n  ⚠️  Some stocks paused. Run again tomorrow — resumes automatically.")
    print(f"{'='*75}")