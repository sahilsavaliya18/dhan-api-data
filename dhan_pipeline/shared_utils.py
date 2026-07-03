# ============================================================
#  shared_utils.py — Shared constants, helpers, and caches
#  Used across the entire pipeline to avoid duplication.
#
#  This module is imported by:
#    fetch_index.py, fetch_equity.py, build_rollups.py,
#    add_greeks.py, fetch_futures.py, verify_data.py,
#    duckdb_query.py
#
#  WHY THIS EXISTS:
#    Before v5.2, every file had its own copy of MONTHS dict,
#    CAP_CATEGORIES list, _has_greek_cols(), stock list loader,
#    and calendar reader. This caused:
#      - Maintenance burden (change in one file → change in 7)
#      - Subtle inconsistencies between copies
#      - Repeated file I/O for the same data (stocks.xlsx,
#        trading_days CSVs)
# ============================================================

import os
import pandas as pd
import pyarrow.parquet as pq
from dhan_pipeline.config import ROOT_DIR, STOCKS_EXCEL_PATH


# ═══════════════════════════════════════════════════════════════
#  CONSTANTS — canonical definitions, import everywhere
# ═══════════════════════════════════════════════════════════════
MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",      8: "AUGUST",
    9: "SEPTEMBER",10: "OCTOBER", 11: "NOVEMBER", 12: "DECEMBER"
}
MONTHS_REV = {v: k for k, v in MONTHS.items()}   # "APRIL" → 4

CAP_CATEGORIES = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]

EQUITY_ROOT = os.path.join(ROOT_DIR, "EQUITY")

# ── Greek column names (must match add_greeks.py output) ─────
GREEK_COLS     = ["call_DELTA", "call_GAMMA", "put_DELTA", "put_GAMMA"]
GREEK_COLS_SET = frozenset(GREEK_COLS)


# ═══════════════════════════════════════════════════════════════
#  GREEKS HELPER
# ═══════════════════════════════════════════════════════════════
def has_greek_cols(filepath):
    """
    Fast schema-only check — reads parquet metadata, not the data.
    Returns True if all 4 Greek columns are present in the file.
    """
    try:
        schema_names = set(pq.read_schema(filepath).names)
        return GREEK_COLS_SET.issubset(schema_names)
    except (OSError, Exception):
        return False


# ═══════════════════════════════════════════════════════════════
#  STOCK LIST — cached, single source of truth
# ═══════════════════════════════════════════════════════════════
_STOCK_LIST_CACHE = {}   # keyed by target_stock (None = all)


def load_stock_list(target_stock=None):
    """
    Load stocks from STOCKS.xlsx. Returns list of dicts: [{name, cap}].
    Results are cached — safe to call repeatedly.

    Replaces:
      build_rollups.load_equity_stock_list()
      add_greeks.load_stock_list()
      fetch_futures._load_equity_stocks()
      verify_data.load_equity_stock_list()
    """
    cache_key = (target_stock or "").upper()
    if cache_key in _STOCK_LIST_CACHE:
        return list(_STOCK_LIST_CACHE[cache_key])

    if not os.path.exists(STOCKS_EXCEL_PATH):
        return []

    xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
    result = []
    _upper = target_stock.upper() if target_stock else None

    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [c.strip().lower() for c in df.columns]  # type: ignore[assignment]

        # Flexible column detection
        possible = ["stock_name", "stock name", "name", "symbol", "ticker", "stock"]
        col = next((c for c in possible if c in df.columns), None)
        if col is None:
            continue

        names = df[col].dropna().astype(str).str.strip().str.upper()
        names = names[(names != "") & (names != "NAN")]
        if _upper:
            names = names[names == _upper]
        result.extend({"name": n, "cap": cap} for n in names)

    _STOCK_LIST_CACHE[cache_key] = result
    return list(result)


# ═══════════════════════════════════════════════════════════════
#  TRADING CALENDAR — cached CSV reads
# ═══════════════════════════════════════════════════════════════
_CALENDAR_CACHE = {}   # keyed by (source, year)


def load_trading_calendar(year, source="equity"):
    """
    Load trading calendar CSV for a given year. Cached.

    source:
      "equity" → reads from EQUITY/METADATA/trading_days_YEAR.csv
      index_key (e.g. "NIFTY") → reads from INDEX_ROOT/METADATA/trading_days_YEAR.csv
    """
    cache_key = (source, year)
    if cache_key in _CALENDAR_CACHE:
        return _CALENDAR_CACHE[cache_key]

    if source == "equity":
        cal_path = os.path.join(EQUITY_ROOT, "METADATA", f"trading_days_{year}.csv")
    else:
        from dhan_pipeline.config import INDEX_CONFIG
        index_name = INDEX_CONFIG[source]["name"]
        cal_path = os.path.join(ROOT_DIR, index_name, "METADATA", f"trading_days_{year}.csv")

    if not os.path.exists(cal_path):
        return None

    cal = pd.read_csv(cal_path)
    _CALENDAR_CACHE[cache_key] = cal
    return cal


# ═══════════════════════════════════════════════════════════════
#  DISK SPACE CHECK — prevents mid-fetch data corruption
# ═══════════════════════════════════════════════════════════════
def check_disk_space(path, min_gb=20):
    """
    Check if the drive containing `path` has at least `min_gb` GB free.
    Returns (ok: bool, free_gb: float).

    WHY THIS EXISTS:
      The pipeline generates 50–200 GB of parquet data. Running out of
      disk space mid-write can corrupt parquet files irreversibly.
      Call this at the start of any fetch script.
    """
    import shutil
    try:
        total, used, free = shutil.disk_usage(os.path.abspath(path))
        free_gb = free / (1024 ** 3)
        return free_gb >= min_gb, free_gb
    except Exception:
        return True, 0.0  # can't check → assume OK

