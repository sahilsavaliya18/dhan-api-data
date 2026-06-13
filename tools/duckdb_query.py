# ============================================================
#  duckdb_query.py
#  Query helpers for INDEX (NIFTY/SENSEX), EQUITY options,
#  and FUTURES (index + equity) parquets
#
#  ┌─────────────────────────────────────────────────────────┐
#  │  PIPELINE ORDER (run in this sequence):                 │
#  │  1. setup_folders.py  → folders & calendars             │
#  │  2. fetch_index.py    → NIFTY/SENSEX options            │
#  │     fetch_equity.py   → equity options                  │
#  │  3. add_greeks.py     → enriches options with Greeks    │
#  │  4. build_rollups.py  → options rollups                 │
#  │  5. fetch_futures.py  → index + equity futures          │
#  │  6. verify_data.py    → verifies all data               │
#  │  duckdb_query.py      ← YOU ARE HERE (use in analysis)  │
#  └─────────────────────────────────────────────────────────┘
#
#  ── OPTIONS (INDEX) ──────────────────────────────────────────
#    load_day(index_key, date_str)
#    load_month(index_key, year, month_num, offsets=None)
#    load_date_range(index_key, from_date, to_date, offsets=None)
#    load_atm_all_years(index_key=None)
#    load_by_delta_range(index_key, from_date, to_date,
#                        min_delta, max_delta, side="call")
#
#  ── OPTIONS (EQUITY) ─────────────────────────────────────────
#    load_equity_month(stock_name, year, month_num, offsets=None)
#    load_equity_year(stock_name, year, offsets=None)
#    load_equity_date_range(stock_name, from_date, to_date, offsets=None)
#    load_equity_atm_all_years(stock_name, offsets=[0])
#    load_equity_by_delta_range(stock_name, from_date, to_date,
#                               min_delta, max_delta, side="call")
#    load_equity_multi_stocks(stock_names, year, month_num=None, offsets=None)
#    search_equity_stock(stock_name)
#
#  ── FUTURES (INDEX) ──────────────────────────────────────────
#    load_futures_index_day(index_key, date_str)
#    load_futures_index_month(index_key, year, month_num)
#    load_futures_index_year(index_key, year)
#    load_futures_index_date_range(index_key, from_date, to_date)
#
#  ── FUTURES (EQUITY) ─────────────────────────────────────────
#    load_futures_equity_month(stock_name, year, month_num)
#    load_futures_equity_year(stock_name, year)
#    load_futures_equity_date_range(stock_name, from_date, to_date)
#
#  ── FUTURES (COMBINED — options + futures) ───────────────────
#    load_combined_index(index_key, from_date, to_date,
#                        strike_offsets=None)
#    load_combined_equity(stock_name, from_date, to_date,
#                         strike_offsets=None)
#
#  ── ROLL CALENDAR ────────────────────────────────────────────
#    load_roll_calendar(instrument, year=None, stock_name=None)
# ============================================================

import os
import glob
import duckdb
import pandas as pd
from dhan_pipeline.config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, STOCKS_EXCEL_PATH,
    FUTURES_CONFIG,
)

con = duckdb.connect()

MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",     8: "AUGUST",
    9: "SEPTEMBER",10: "OCTOBER", 11: "NOVEMBER",12: "DECEMBER"
}
CAP_CATEGORIES  = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]
EQUITY_ROOT     = os.path.join(ROOT_DIR, "EQUITY")
FUTURES_ROOT    = os.path.join(ROOT_DIR, "FUTURES")


def _fwd(path):
    return path.replace("\\", "/")


def _q(files):
    """Format file list for DuckDB read_parquet."""
    if isinstance(files, str):
        return f"'{_fwd(files)}'"
    if len(files) == 1:
        return f"'{_fwd(files[0])}'"
    return str([_fwd(f) for f in files])


# ══════════════════════════════════════════════════════════════
#  MODULE-LEVEL CACHES — avoid repeated filesystem scans
# ══════════════════════════════════════════════════════════════
_FILE_CACHE = {}
_STOCK_CAP_CACHE = {}


def _cached_glob(cache_key, pattern):
    """Cache glob results. File list doesn't change mid-session."""
    if cache_key not in _FILE_CACHE:
        _FILE_CACHE[cache_key] = sorted(glob.glob(pattern))
    return list(_FILE_CACHE[cache_key])   # return copy to prevent mutation


def invalidate_cache():
    """
    Clear all cached file lists and stock lookups.
    Call this after fetching new data (fetch_index/fetch_equity/fetch_futures)
    to ensure new files are discovered.
    """
    _FILE_CACHE.clear()
    _STOCK_CAP_CACHE.clear()


# ══════════════════════════════════════════════════════════════
#  OPTIONS — INDEX HELPERS
# ══════════════════════════════════════════════════════════════
def get_index_root(index_key):
    return os.path.join(ROOT_DIR, INDEX_CONFIG[index_key]["name"])


def get_all_daily_files(index_key=None, years=None):
    targets = [index_key] if index_key else (
        (["NIFTY"] if ENABLE_NIFTY else []) +
        (["SENSEX"] if ENABLE_SENSEX else [])
    )
    files, target_years = [], years or FETCH_YEARS
    if isinstance(target_years, int):
        target_years = [target_years]
    for idx in targets:
        for y in target_years:
            pattern = os.path.join(get_index_root(idx), "RAW", str(y), "*", "*",
                                   f"{INDEX_CONFIG[idx]['name']}_DAILY_*.parquet")
            cache_key = f"idx_daily_{idx}_{y}"
            files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


def get_all_monthly_files(index_key=None, years=None):
    targets = [index_key] if index_key else (
        (["NIFTY"] if ENABLE_NIFTY else []) +
        (["SENSEX"] if ENABLE_SENSEX else [])
    )
    files, target_years = [], years or FETCH_YEARS
    if isinstance(target_years, int):
        target_years = [target_years]
    for idx in targets:
        for y in target_years:
            pattern = os.path.join(get_index_root(idx), "RAW", str(y), "*",
                                   f"{INDEX_CONFIG[idx]['name']}_M_*.parquet")
            cache_key = f"idx_monthly_{idx}_{y}"
            files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


def _best_index_files(index_key=None, years=None):
    files = get_all_monthly_files(index_key, years)
    return files or get_all_daily_files(index_key, years)


# ── OPTIONS INDEX QUERY FUNCTIONS ────────────────────────────
def load_day(index_key, date_str):
    """Load single trading day for an index options."""
    from datetime import date as _date
    d          = pd.to_datetime(date_str).date()
    week_label = f"WEEK{(d.day-1)//7 + 1}"
    month_name = MONTHS[d.month]
    path = os.path.join(get_index_root(index_key), "RAW", str(d.year),
                        month_name, week_label,
                        f"{INDEX_CONFIG[index_key]['name']}_DAILY_{week_label}_{date_str}.parquet")
    if not os.path.exists(path):
        print(f"⚠️  No data: {date_str} {index_key}")
        return None
    return con.execute(f"SELECT * FROM read_parquet('{_fwd(path)}')").fetchdf()


def load_month(index_key, year, month_num, offsets=None):
    """Load full month for an index options (prefers monthly rollup)."""
    index_name = INDEX_CONFIG[index_key]["name"]
    month_name = MONTHS[month_num]
    mfile = os.path.join(get_index_root(index_key), "RAW", str(year), month_name,
                         f"{index_name}_M_{month_name}_{year}.parquet")
    off   = f"WHERE strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    if os.path.exists(mfile):
        return con.execute(
            f"SELECT * FROM read_parquet('{_fwd(mfile)}') {off} ORDER BY datetime, strike_offset"
        ).fetchdf()
    pattern = os.path.join(get_index_root(index_key), "RAW", str(year),
                           month_name, "*", f"{index_name}_DAILY_*.parquet")
    files   = [_fwd(f) for f in glob.glob(pattern)]
    if not files:
        return None
    off2 = f"WHERE strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) "
        f"{off2} ORDER BY datetime, strike_offset"
    ).fetchdf()


def load_date_range(index_key, from_date, to_date, offsets=None):
    """Load any date range for an index options."""
    files = get_all_daily_files(index_key)
    if not files:
        return None
    off = f"AND strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
        {off}
        ORDER BY datetime, strike_offset
    """).fetchdf()


def load_atm_all_years(index_key=None):
    """Load ATM (strike_offset=0) for all years."""
    files = _best_index_files(index_key)
    if not files:
        return None
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) "
        f"WHERE strike_offset = 0 ORDER BY datetime"
    ).fetchdf()


def load_by_delta_range(index_key, from_date, to_date,
                        min_delta, max_delta, side="call"):
    """
    Load index options rows where call_DELTA or put_DELTA
    falls within [min_delta, max_delta].
    Requires add_greeks.py to have been run first.

    Example:
        df = load_by_delta_range("NIFTY", "2025-01-01", "2025-01-31",
                                 0.25, 0.35, side="call")
        df = load_by_delta_range("NIFTY", "2025-01-01", "2025-01-31",
                                 -0.35, -0.25, side="put")
    """
    files = get_all_daily_files(index_key)
    if not files:
        print(f"⚠️  No files found for {index_key}")
        return None

    delta_col = "call_DELTA" if side.lower() == "call" else "put_DELTA"
    try:
        import pyarrow.parquet as pq
        schema = pq.read_schema(files[0])
        if delta_col not in schema.names:
            print(f"⚠️  {delta_col} not found in {index_key}. Run add_greeks.py first.")
            return None
    except Exception:
        pass

    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
          AND {delta_col} >= {min_delta}
          AND {delta_col} <= {max_delta}
        ORDER BY datetime, strike_offset
    """).fetchdf()


# ══════════════════════════════════════════════════════════════
#  OPTIONS — EQUITY HELPERS
# ══════════════════════════════════════════════════════════════
def search_equity_stock(stock_name):
    """Return cap category for a stock, or None if not found. Cached."""
    name = stock_name.upper()
    if name in _STOCK_CAP_CACHE:
        return _STOCK_CAP_CACHE[name]
    for cap in CAP_CATEGORIES:
        if os.path.exists(os.path.join(EQUITY_ROOT, cap, name)):
            _STOCK_CAP_CACHE[name] = cap
            return cap
    if os.path.exists(STOCKS_EXCEL_PATH):
        xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
        for cap in CAP_CATEGORIES:
            if cap in xl.sheet_names:
                df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
                df.columns = [c.strip().lower() for c in df.columns]  # type: ignore[assignment]
                df["stock_name"] = df["stock_name"].str.strip().str.upper()
                if name in df["stock_name"].values:
                    _STOCK_CAP_CACHE[name] = cap
                    return cap
    _STOCK_CAP_CACHE[name] = None
    return None


def get_equity_monthly_files(stock_name, years=None):
    cap  = search_equity_stock(stock_name)
    if cap is None:
        return []
    name = stock_name.upper()
    yrs  = years or FETCH_YEARS
    if isinstance(yrs, int):
        yrs = [yrs]
    files = []
    for y in yrs:
        cache_key = f"eq_monthly_{name}_{y}"
        pattern = os.path.join(EQUITY_ROOT, cap, name, str(y), f"{name}_M_*.parquet")
        files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


def get_equity_yearly_files(stock_name, years=None):
    cap  = search_equity_stock(stock_name)
    if cap is None:
        return []
    name = stock_name.upper()
    yrs  = years or FETCH_YEARS
    if isinstance(yrs, int):
        yrs = [yrs]
    files = []
    for y in yrs:
        yf = os.path.join(EQUITY_ROOT, cap, name, str(y), f"{name}_YEARLY_{y}.parquet")
        if os.path.exists(yf):
            files.append(_fwd(yf))
    return sorted(files)


def _best_equity_files(stock_name, years=None):
    files = get_equity_yearly_files(stock_name, years)
    return files or get_equity_monthly_files(stock_name, years)


# ── OPTIONS EQUITY QUERY FUNCTIONS ────────────────────────────
def load_equity_month(stock_name, year, month_num, offsets=None):
    cap  = search_equity_stock(stock_name)
    name = stock_name.upper()
    if cap is None:
        print(f"⚠️  Stock not found: {stock_name}")
        return None
    month_name   = MONTHS[month_num]
    monthly_file = os.path.join(EQUITY_ROOT, cap, name, str(year),
                                f"{name}_M_{month_name}_{year}.parquet")
    off          = f"WHERE strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    if os.path.exists(monthly_file):
        return con.execute(
            f"SELECT * FROM read_parquet('{_fwd(monthly_file)}') "
            f"{off} ORDER BY datetime, strike_offset"
        ).fetchdf()
    print(f"⚠️  Monthly file not found for {name} {month_name} {year}")
    return None


def load_equity_year(stock_name, year, offsets=None):
    cap  = search_equity_stock(stock_name)
    name = stock_name.upper()
    if cap is None:
        print(f"⚠️  Stock not found: {stock_name}")
        return None
    off         = f"WHERE strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    yearly_file = os.path.join(EQUITY_ROOT, cap, name, str(year),
                               f"{name}_YEARLY_{year}.parquet")
    if os.path.exists(yearly_file):
        return con.execute(
            f"SELECT * FROM read_parquet('{_fwd(yearly_file)}') "
            f"{off} ORDER BY datetime, strike_offset"
        ).fetchdf()
    monthly_files = get_equity_monthly_files(name, years=[year])
    if not monthly_files:
        print(f"⚠️  No data found for {name} {year}")
        return None
    off2 = f"WHERE strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    return con.execute(
        f"SELECT * FROM read_parquet({monthly_files}, union_by_name=true) "
        f"{off2} ORDER BY datetime, strike_offset"
    ).fetchdf()


def load_equity_date_range(stock_name, from_date, to_date, offsets=None):
    files = get_equity_monthly_files(stock_name)
    if not files:
        print(f"⚠️  No files found for {stock_name}")
        return None
    off = f"AND strike_offset IN ({','.join(map(str, offsets))})" if offsets else ""
    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
        {off}
        ORDER BY datetime, strike_offset
    """).fetchdf()


def load_equity_atm_all_years(stock_name, years=None):
    files = _best_equity_files(stock_name, years)
    if not files:
        print(f"⚠️  No data for {stock_name}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) "
        f"WHERE strike_offset = 0 ORDER BY datetime"
    ).fetchdf()


def load_equity_multi_stocks(stock_names, year, month_num=None, offsets=None):
    result = {}
    for name in stock_names:
        df = (load_equity_month(name, year, month_num, offsets)
              if month_num else load_equity_year(name, year, offsets))
        if df is not None:
            df["stock"] = name.upper()
            result[name.upper()] = df
    return result


def load_equity_by_delta_range(stock_name, from_date, to_date,
                               min_delta, max_delta, side="call"):
    """
    Load equity options rows where call_DELTA or put_DELTA
    falls within [min_delta, max_delta].
    Requires add_greeks.py to have been run first.

    Example:
        df = load_equity_by_delta_range("RELIANCE", "2025-01-01", "2025-01-31",
                                        0.25, 0.35, side="call")
        df = load_equity_by_delta_range("RELIANCE", "2025-01-01", "2025-01-31",
                                        -0.35, -0.25, side="put")
    """
    files = get_equity_monthly_files(stock_name)
    if not files:
        print(f"⚠️  No files found for {stock_name}")
        return None
    delta_col = "call_DELTA" if side.lower() == "call" else "put_DELTA"
    try:
        import pyarrow.parquet as pq
        schema = pq.read_schema(files[0])
        if delta_col not in schema.names:
            print(f"⚠️  {delta_col} not found. Run add_greeks.py first.")
            return None
    except Exception:
        pass
    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
          AND {delta_col} >= {min_delta}
          AND {delta_col} <= {max_delta}
        ORDER BY datetime, strike_offset
    """).fetchdf()


# ══════════════════════════════════════════════════════════════
#  FUTURES — INDEX HELPERS
# ══════════════════════════════════════════════════════════════
def _futures_index_root(index_key):
    return os.path.join(FUTURES_ROOT, "INDEX", index_key)


def get_futures_index_monthly_files(index_key, years=None):
    """Return all monthly rollup parquet paths for index futures."""
    root = _futures_index_root(index_key)
    yrs  = years or FETCH_YEARS
    if isinstance(yrs, int):
        yrs = [yrs]
    files = []
    for y in yrs:
        cache_key = f"fut_idx_monthly_{index_key}_{y}"
        pattern = os.path.join(root, "RAW", str(y), "*",
                         f"{index_key}_FUT_M_*.parquet")
        files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


def get_futures_index_daily_files(index_key, years=None):
    """Return all daily parquet paths for index futures."""
    root = _futures_index_root(index_key)
    yrs  = years or FETCH_YEARS
    if isinstance(yrs, int):
        yrs = [yrs]
    files = []
    for y in yrs:
        cache_key = f"fut_idx_daily_{index_key}_{y}"
        pattern = os.path.join(root, "RAW", str(y), "*",
                         f"{index_key}_FUT_????-??-??.parquet")
        files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


def _best_futures_index_files(index_key, years=None):
    files = get_futures_index_monthly_files(index_key, years)
    return files or get_futures_index_daily_files(index_key, years)


# ── FUTURES INDEX QUERY FUNCTIONS ────────────────────────────
def load_futures_index_day(index_key, date_str):
    """
    Load single day of index futures.
    Example: load_futures_index_day("NIFTY", "2025-01-15")
    """
    d          = pd.to_datetime(date_str).date()
    month_name = MONTHS[d.month]
    path       = os.path.join(_futures_index_root(index_key), "RAW",
                              str(d.year), month_name,
                              f"{index_key}_FUT_{date_str}.parquet")
    if not os.path.exists(path):
        print(f"⚠️  No futures data: {index_key} {date_str}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet('{_fwd(path)}') ORDER BY datetime"
    ).fetchdf()


def load_futures_index_month(index_key, year, month_num):
    """
    Load one month of index futures (prefers monthly rollup).
    Example: load_futures_index_month("NIFTY", 2025, 1)
    """
    month_name = MONTHS[month_num]
    mfile      = os.path.join(_futures_index_root(index_key), "RAW",
                              str(year), month_name,
                              f"{index_key}_FUT_M_{month_name}_{year}.parquet")
    if os.path.exists(mfile):
        return con.execute(
            f"SELECT * FROM read_parquet('{_fwd(mfile)}') ORDER BY datetime"
        ).fetchdf()
    # Fallback to daily files
    pattern = os.path.join(_futures_index_root(index_key), "RAW",
                           str(year), month_name, f"{index_key}_FUT_*.parquet")
    files   = [_fwd(f) for f in glob.glob(pattern) if "_M_" not in f]
    if not files:
        print(f"⚠️  No futures data: {index_key} {month_name} {year}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) ORDER BY datetime"
    ).fetchdf()


def load_futures_index_year(index_key, year):
    """
    Load a full year of index futures.
    Example: load_futures_index_year("NIFTY", 2025)
    """
    files = get_futures_index_monthly_files(index_key, years=[year])
    if not files:
        files = get_futures_index_daily_files(index_key, years=[year])
    if not files:
        print(f"⚠️  No futures data for {index_key} {year}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) ORDER BY datetime"
    ).fetchdf()


def load_futures_index_date_range(index_key, from_date, to_date):
    """
    Load index futures for any date range (uses monthly rollup files).
    Example: load_futures_index_date_range("NIFTY", "2025-01-01", "2025-03-31")

    Columns: datetime, open, high, low, close, volume, oi,
             expiry_date, days_to_expiry, contract_month, roll_date,
             spot, basis, synthetic_future
    """
    files = _best_futures_index_files(index_key)
    if not files:
        print(f"⚠️  No futures files found for {index_key}")
        return None
    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
        ORDER BY datetime
    """).fetchdf()


# ══════════════════════════════════════════════════════════════
#  FUTURES — EQUITY HELPERS
# ══════════════════════════════════════════════════════════════
def _find_futures_equity_cap(stock_name):
    """Find which cap category a stock's futures data is stored under."""
    name = stock_name.upper()
    for cap in FUTURES_CONFIG["EQUITY"]["cap_filter"] + CAP_CATEGORIES:
        if os.path.exists(os.path.join(FUTURES_ROOT, "EQUITY", cap, name)):
            return cap
    return None


def get_futures_equity_monthly_files(stock_name, years=None):
    """Return all monthly futures parquet paths for an equity stock."""
    cap  = _find_futures_equity_cap(stock_name)
    if cap is None:
        return []
    name = stock_name.upper()
    yrs  = years or FETCH_YEARS
    if isinstance(yrs, int):
        yrs = [yrs]
    files = []
    for y in yrs:
        cache_key = f"fut_eq_monthly_{name}_{y}"
        pattern = os.path.join(FUTURES_ROOT, "EQUITY", cap, name,
                         str(y), f"{name}_FUT_M_*.parquet")
        files.extend(_cached_glob(cache_key, pattern))
    return sorted([_fwd(f) for f in files])


# ── FUTURES EQUITY QUERY FUNCTIONS ────────────────────────────
def load_futures_equity_month(stock_name, year, month_num):
    """
    Load one month of equity futures.
    Example: load_futures_equity_month("RELIANCE", 2025, 1)

    Columns: datetime, open, high, low, close, volume, oi,
             expiry_date, days_to_expiry, contract_month, roll_date,
             spot, basis, synthetic_future
    """
    cap  = _find_futures_equity_cap(stock_name)
    name = stock_name.upper()
    if cap is None:
        print(f"⚠️  Futures data not found for {stock_name}. Run fetch_futures.py first.")
        return None
    month_name = MONTHS[month_num]
    path       = os.path.join(FUTURES_ROOT, "EQUITY", cap, name,
                              str(year), f"{name}_FUT_M_{month_name}_{year}.parquet")
    if not os.path.exists(path):
        print(f"⚠️  No futures file: {name} {month_name} {year}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet('{_fwd(path)}') ORDER BY datetime"
    ).fetchdf()


def load_futures_equity_year(stock_name, year):
    """
    Load a full year of equity futures.
    Example: load_futures_equity_year("RELIANCE", 2025)
    """
    files = get_futures_equity_monthly_files(stock_name, years=[year])
    if not files:
        print(f"⚠️  No futures data for {stock_name} {year}")
        return None
    return con.execute(
        f"SELECT * FROM read_parquet({files}, union_by_name=true) ORDER BY datetime"
    ).fetchdf()


def load_futures_equity_date_range(stock_name, from_date, to_date):
    """
    Load equity futures for any date range.
    Example: load_futures_equity_date_range("RELIANCE", "2025-01-01", "2025-06-30")
    """
    files = get_futures_equity_monthly_files(stock_name)
    if not files:
        print(f"⚠️  No futures files for {stock_name}")
        return None
    return con.execute(f"""
        SELECT * FROM read_parquet({files}, union_by_name=true)
        WHERE datetime >= '{from_date} 09:00:00'
          AND datetime <= '{to_date} 15:30:00'
        ORDER BY datetime
    """).fetchdf()


# ══════════════════════════════════════════════════════════════
#  COMBINED — OPTIONS + FUTURES  (for futures+options strategies)
# ══════════════════════════════════════════════════════════════
def load_combined_index(index_key, from_date, to_date, strike_offsets=None):
    """
    Load options AND futures data for an index in one call.
    Returns dict: {"options": DataFrame, "futures": DataFrame}

    Use for strategies that require both legs simultaneously
    (e.g. covered futures + short call, delta-neutral with futures hedge).

    strike_offsets : list of ints, e.g. [0, 1, -1] for ATM and near-strikes.
                     None → load all offsets.

    Example:
        data = load_combined_index("NIFTY", "2025-01-01", "2025-01-31",
                                   strike_offsets=[0, 1, -1])
        opts = data["options"]    # options data with Greeks
        futs = data["futures"]    # futures data with basis + synthetic_future
    """
    options_df = load_date_range(index_key, from_date, to_date,
                                 offsets=strike_offsets)
    futures_df = load_futures_index_date_range(index_key, from_date, to_date)

    if options_df is None and futures_df is None:
        print(f"⚠️  No data found for {index_key} between {from_date} and {to_date}")
        return None

    return {"options": options_df, "futures": futures_df}


def load_combined_equity(stock_name, from_date, to_date, strike_offsets=None):
    """
    Load options AND futures data for an equity stock in one call.
    Returns dict: {"options": DataFrame, "futures": DataFrame}

    Use for strategies like covered futures, protective options,
    or basis trading (options implied futures vs actual futures).

    Example:
        data = load_combined_equity("RELIANCE", "2025-01-01", "2025-01-31",
                                    strike_offsets=[0])
        opts = data["options"]    # equity options with Greeks
        futs = data["futures"]    # equity futures with basis
    """
    options_df = load_equity_date_range(stock_name, from_date, to_date,
                                        offsets=strike_offsets)
    futures_df = load_futures_equity_date_range(stock_name, from_date, to_date)

    if options_df is None and futures_df is None:
        print(f"⚠️  No data for {stock_name} between {from_date} and {to_date}")
        return None

    return {"options": options_df, "futures": futures_df}


# ══════════════════════════════════════════════════════════════
#  ROLL CALENDAR
# ══════════════════════════════════════════════════════════════
def load_roll_calendar(instrument, year=None, stock_name=None):
    """
    Load roll calendar CSV for an instrument.

    Columns:
        year, month, expiry_date, roll_date,
        close_on_roll, close_after_roll, ratio_adj_factor

    ratio_adj_factor: multiply all prices BEFORE roll_date by this
                      factor to eliminate roll gaps (ratio back-adjustment).
                      NaN means insufficient data to compute.

    Parameters:
        instrument  : "NIFTY", "SENSEX", or stock name e.g. "RELIANCE"
        year        : int or None (None → load ALL years from master CSV)
        stock_name  : required only when instrument is an equity stock

    Examples:
        # All years, NIFTY
        rc = load_roll_calendar("NIFTY")

        # 2025 only, NIFTY
        rc = load_roll_calendar("NIFTY", year=2025)

        # RELIANCE roll calendar
        rc = load_roll_calendar("RELIANCE")
    """
    instr = instrument.upper()

    # Check if it's an index
    if instr in FUTURES_CONFIG["INDEX"]:
        meta_dir = os.path.join(FUTURES_ROOT, "INDEX", instr, "METADATA")
    else:
        # Equity stock
        cap = _find_futures_equity_cap(instr)
        if cap is None:
            print(f"⚠️  No futures data directory found for {instr}")
            return None
        meta_dir = os.path.join(FUTURES_ROOT, "EQUITY", cap, instr)

    if year is not None:
        csv_path = os.path.join(meta_dir, f"roll_calendar_{year}.csv")
    else:
        csv_path = os.path.join(meta_dir, "roll_calendar_ALL.csv")

    if not os.path.exists(csv_path):
        print(f"⚠️  Roll calendar not found: {csv_path}")
        print(f"     Run: python fetch_futures.py --rollcalendar")
        return None

    return pd.read_csv(csv_path)


# ══════════════════════════════════════════════════════════════
#  DEMO / TEST
# ══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    print("=" * 70)
    print("  DUCKDB QUERY DEMO")
    print("=" * 70)

    # ── Index options demo ────────────────────────────────────
    if ENABLE_NIFTY:
        print("\n[INDEX OPTIONS] ATM data for NIFTY (all years)...")
        df = load_atm_all_years("NIFTY")
        if df is not None:
            print(f"  Shape: {df.shape} | Range: {df['datetime'].min()} → {df['datetime'].max()}")
            if "call_DELTA" in df.columns:
                print(f"  Greeks: ✅ | call_DELTA valid: "
                      f"{df['call_DELTA'].notna().mean()*100:.1f}%")
            else:
                print("  Greeks: ⚠️  not present — run add_greeks.py first")

    # ── Equity options demo ───────────────────────────────────
    if ENABLE_EQUITY and os.path.exists(STOCKS_EXCEL_PATH):
        xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
        sample = None
        for cap in CAP_CATEGORIES:
            if cap in xl.sheet_names:
                df_xl: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
                df_xl.columns = [c.strip().lower() for c in df_xl.columns]  # type: ignore[assignment]
                valid = df_xl[df_xl["stock_name"].notna()]["stock_name"].tolist()
                if valid:
                    sample = str(valid[0]).strip().upper()
                    break

        if sample:
            print(f"\n[EQUITY OPTIONS] ATM data for {sample}...")
            df = load_equity_atm_all_years(sample)
            if df is not None:
                print(f"  Shape: {df.shape} | Range: "
                      f"{df['datetime'].min()} → {df['datetime'].max()}")
            else:
                print(f"  No data — run fetch_equity.py first")

    # ── Futures demo ──────────────────────────────────────────
    print("\n[FUTURES] Checking for index futures data...")
    for idx in ["NIFTY", "SENSEX"]:
        if idx in FUTURES_CONFIG["INDEX"]:
            files = get_futures_index_monthly_files(idx)
            if files:
                df = con.execute(
                    f"SELECT * FROM read_parquet('{files[0]}') "
                    f"ORDER BY datetime LIMIT 5"
                ).fetchdf()
                print(f"  {idx} futures: {len(files)} monthly files found")
                print(f"  Sample columns: {list(df.columns)}")
                if "basis" in df.columns:
                    print(f"  Enrichment: ✅ (basis, synthetic_future present)")
            else:
                print(f"  {idx} futures: no data — run fetch_futures.py first")

    print("\n✅ Available functions:")
    print("  OPTIONS INDEX  → load_day(), load_month(), load_date_range(),")
    print("                   load_atm_all_years(), load_by_delta_range()")
    print("  OPTIONS EQUITY → load_equity_month(), load_equity_year(),")
    print("                   load_equity_date_range(), load_equity_atm_all_years(),")
    print("                   load_equity_multi_stocks(), load_equity_by_delta_range()")
    print("  FUTURES INDEX  → load_futures_index_day(), load_futures_index_month(),")
    print("                   load_futures_index_year(), load_futures_index_date_range()")
    print("  FUTURES EQUITY → load_futures_equity_month(), load_futures_equity_year(),")
    print("                   load_futures_equity_date_range()")
    print("  COMBINED       → load_combined_index(), load_combined_equity()")
    print("  ROLL CALENDAR  → load_roll_calendar('NIFTY') or load_roll_calendar('RELIANCE')")
    print()
    print("  Examples:")
    print("    # Index futures")
    print("    df = load_futures_index_date_range('NIFTY', '2025-01-01', '2025-03-31')")
    print()
    print("    # Equity futures")
    print("    df = load_futures_equity_year('RELIANCE', 2025)")
    print()
    print("    # Combined (options + futures) for a strategy")
    print("    data = load_combined_equity('RELIANCE', '2025-01-01', '2025-01-31',")
    print("                                strike_offsets=[0, 1, -1])")
    print("    opts = data['options']")
    print("    futs = data['futures']")
    print()
    print("    # Roll calendar for back-adjustment")
    print("    rc = load_roll_calendar('NIFTY')")
    print("    rc = load_roll_calendar('RELIANCE', year=2025)")
    print("=" * 70)