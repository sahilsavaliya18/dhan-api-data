# ============================================================
#  verify_data.py
#  Verifies all fetched data — INDEX options, EQUITY options,
#  and FUTURES (index + equity)
#
#  ┌─────────────────────────────────────────────────────────┐
#  │  PIPELINE ORDER (run in this sequence):                 │
#  │  1. setup_folders.py  → folders & calendars             │
#  │  2. fetch_index.py    → NIFTY/SENSEX daily data         │
#  │     fetch_equity.py   → equity monthly data             │
#  │  3. add_greeks.py     → enriches parquets with Greeks   │
#  │  4. build_rollups.py  → monthly/weekly/yearly rollups   │
#  │  5. fetch_futures.py  → index + equity futures          │
#  │  6. verify_data.py    ← YOU ARE HERE                    │
#  └─────────────────────────────────────────────────────────┘
#
#  Usage:
#    python verify_data.py              → verify everything
#    python verify_data.py 2025         → specific year
#    python verify_data.py equity       → equity options only
#    python verify_data.py index        → index options only
#    python verify_data.py futures      → futures only
#    python verify_data.py RELIANCE     → one stock (options + futures)
#    python verify_data.py --greeks     → show detailed Greek coverage %
# ============================================================

import os
import sys
import pandas as pd
import pyarrow.parquet as pq
from datetime import date
from config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, STOCKS_EXCEL_PATH,
)

# FUTURES_CONFIG import — graceful fallback if not yet in config.py
try:
    from config import FUTURES_CONFIG, ENABLE_INDEX_FUTURES, ENABLE_EQUITY_FUTURES
    HAS_FUTURES_CONFIG = True
except ImportError:
    HAS_FUTURES_CONFIG = False
    ENABLE_INDEX_FUTURES = False
    ENABLE_EQUITY_FUTURES = False
    FUTURES_CONFIG = {"INDEX": {}, "EQUITY": {"cap_filter": ["LARGE_CAP"]}}


from setup_folders import get_trading_days

MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",     8: "AUGUST",
    9: "SEPTEMBER", 10: "OCTOBER", 11: "NOVEMBER", 12: "DECEMBER"
}
CAP_CATEGORIES = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]
EQUITY_ROOT = os.path.join(ROOT_DIR, "EQUITY")
FUTURES_ROOT = os.path.join(ROOT_DIR, "FUTURES")

# ── Greek column names (must match add_greeks.py output) ─────
GREEK_COLS = ["call_DELTA", "call_GAMMA", "put_DELTA", "put_GAMMA"]
GREEK_COLS_SET = frozenset(GREEK_COLS)


def get_index_root(index_key):
    return os.path.join(ROOT_DIR, INDEX_CONFIG[index_key]["name"])


# ═══════════════════════════════════════════════════════════════
#  GREEKS HELPERS
# ═══════════════════════════════════════════════════════════════

def _has_greek_cols(filepath):
    """
    Fast schema-only check — reads parquet metadata, not the data.
    Returns True if all 4 Greek columns are present in the file.
    """
    try:
        schema_names = set(pq.read_schema(filepath).names)
        return GREEK_COLS_SET.issubset(schema_names)
    except (OSError, Exception):  # corrupt/missing file
        return False


def check_greeks(filepath):
    """
    Full Greeks status check for a single parquet file.
    Reads only Greek columns to compute per-column non-NaN coverage %.

    Returns:
        {
          "present"  : bool,
          "coverage" : {"call_DELTA": 94.2, ...} or None
        }
    """
    try:
        schema_names = set(pq.read_schema(filepath).names)
        if not GREEK_COLS_SET.issubset(schema_names):
            return {"present": False, "coverage": None}
        df = pd.read_parquet(filepath, columns=GREEK_COLS)
        n = len(df)
        coverage = {
            c: round(df[c].notna().sum() / n * 100, 1) if n > 0 else 0.0
            for c in GREEK_COLS
        }
        return {"present": True, "coverage": coverage}
    except (OSError, Exception):  # corrupt/missing file
        return {"present": False, "coverage": None}


# ═══════════════════════════════════════════════════════════════
#  INDEX VERIFICATION
# ═══════════════════════════════════════════════════════════════

def verify_index_year(index_key, year):
    index_name = INDEX_CONFIG[index_key]["name"]
    index_root = get_index_root(index_key)
    cal_path = os.path.join(index_root, "METADATA", f"trading_days_{year}.csv")

    if not os.path.exists(cal_path):
        print(f"  ❌ Calendar not found for {index_name} {year}")
        return None

    calendar = pd.read_csv(cal_path)
    total_days = len(calendar)
    fetched, missing = [], []
    total_rows, total_size_mb = 0, 0.0
    first_daily_file = None   # used for Greeks check

    # Localize for speed in tight loop
    _exists = os.path.exists
    _getsize = os.path.getsize
    _join = os.path.join
    _meta = pq.read_metadata
    raw_base = _join(index_root, "RAW", str(year))

    for row in calendar.itertuples(index=False):
        d_str = row.date  # type: ignore[attr-defined]
        month_name = row.month  # type: ignore[attr-defined]
        week_label = row.week  # type: ignore[attr-defined]
        daily_file = _join(raw_base, month_name, week_label,
                           f"{index_name}_DAILY_{week_label}_{d_str}.parquet")

        if _exists(daily_file):
            num_rows = _meta(daily_file).num_rows
            sz = _getsize(daily_file) / (1024 * 1024)
            total_rows += num_rows
            total_size_mb += sz
            fetched.append({"date": d_str, "rows": num_rows,
                            "size_mb": round(sz, 3), "month": month_name})
            if first_daily_file is None:
                first_daily_file = daily_file
        else:
            missing.append(d_str)

    month_breakdown = {}
    if fetched:
        df_f = pd.DataFrame(fetched)
        for mname, grp in df_f.groupby("month"):
            month_breakdown[mname] = {
                "days": len(grp), "rows": int(grp["rows"].sum()),
                "size_mb": grp["size_mb"].sum(),
            }

    # ── Greeks: fast schema check on one sample daily file ────
    greeks_status = {"present": False, "coverage": None}
    if first_daily_file:
        greeks_status["present"] = _has_greek_cols(first_daily_file)

    return {
        "index": index_name, "year": year,
        "total_days": total_days, "fetched": len(fetched),
        "missing": len(missing), "total_rows": total_rows,
        "total_size_mb": total_size_mb,
        "missing_dates": missing, "month_breakdown": month_breakdown,
        "greeks_status": greeks_status,
        "sample_file": first_daily_file,
    }


def print_index_year_report(r, verbose=True, show_greeks_detail=False):
    g = r["greeks_status"]
    greek_tag = "  [Greeks: ✅]" if g["present"] else "  [Greeks: ⚠️ not enriched]"

    print(f"\n  {'─'*65}")
    print(f"  {r['index']} {r['year']}  |  "
          f"✅ {r['fetched']}/{r['total_days']} days  |  "
          f"{r['total_rows']:,} rows  |  {r['total_size_mb']:.1f} MB"
          f"{greek_tag}")

    if r["missing"]:
        print(f"  ❌ Missing days: {r['missing']}")
        if verbose and r["missing_dates"]:
            for d in r["missing_dates"][:8]:
                print(f"       {d}")
            if len(r["missing_dates"]) > 8:
                print(f"       ... and {len(r['missing_dates'])-8} more")

    if verbose and r["month_breakdown"]:
        print(f"\n  {'Month':<12} {'Days':>6} {'Rows':>12} {'Size MB':>9}")
        print(f"  {'─'*45}")
        for mname in MONTHS.values():
            m = r["month_breakdown"].get(mname)
            if m:
                print(f"  {mname:<12} {m['days']:>6} {m['rows']:>12,} {m['size_mb']:>8.1f}")

    # ── Deep Greeks detail (--greeks flag) ────────────────────
    if show_greeks_detail and g["present"] and r["sample_file"]:
        gs = check_greeks(r["sample_file"])  # full read for coverage
        if gs["present"] and gs["coverage"]:
            print("\n  [Greeks detail — sampled from one daily file]")
            for col, pct in gs["coverage"].items():
                bar = "✅" if pct >= 90 else ("⚠️ " if pct >= 50 else "❌")
                print(f"    {col:<15} : {pct:>5.1f}% valid  {bar}")
    elif show_greeks_detail and not g["present"]:
        print(f"\n  [Greeks] ⚠️  Not enriched — run: python add_greeks.py index {r['year']}")


# ═══════════════════════════════════════════════════════════════
#  EQUITY VERIFICATION
# ═══════════════════════════════════════════════════════════════

def load_equity_stock_list(target_stock=None):
    if not os.path.exists(STOCKS_EXCEL_PATH):
        return []
    xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
    result = []
    _upper = target_stock.upper() if target_stock else None
    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [c.strip().lower() for c in df.columns]
        possible_cols = ["stock_name", "stock name", "name",
                         "symbol", "ticker", "scrip", "stock"]
        col = next((c for c in possible_cols if c in df.columns), None)
        if col is None:
            try:
                print(f"  ⚠️  Sheet '{cap}' has no recognised stock column. "
                      f"Found: {list(df.columns)}")
            except UnicodeEncodeError:
                print(f"  [WARN] Sheet '{cap}' has no recognised stock column. "
                      f"Found: {list(df.columns)}")
            continue
        # Vectorized: extract valid stock names at once
        names = df[col].dropna().astype(str).str.strip().str.upper()
        names = names[(names != "") & (names != "NAN")]
        if _upper:
            names = names[names == _upper]
        result.extend({"name": n, "cap": cap} for n in names)
    return result


def verify_equity_stock_year(stock, year):
    _join = os.path.join
    _exists = os.path.exists
    _getsize = os.path.getsize

    stock_name = stock["name"]
    year_dir = _join(EQUITY_ROOT, stock["cap"], stock_name, str(year))

    if not _exists(year_dir):
        return None

    cal_path = _join(EQUITY_ROOT, "METADATA", f"trading_days_{year}.csv")
    if not _exists(cal_path):
        return None

    cal = pd.read_csv(cal_path)
    months_all = sorted(cal["month_num"].unique())

    present = []
    missing = []
    total_rows, total_size_mb = 0, 0.0
    first_monthly_file = None  # used for Greeks check

    _meta = pq.read_metadata
    temp_dir = _join(year_dir, "TEMP")
    temp_dir_exists = _exists(temp_dir)
    temp_prefix = f"{stock_name}_TEMP_"

    for m in months_all:
        month_name = MONTHS[m]
        monthly_file = _join(year_dir, f"{stock_name}_M_{month_name}_{year}.parquet")

        if _exists(monthly_file):
            try:
                num_rows = _meta(monthly_file).num_rows
                sz = _getsize(monthly_file) / (1024 * 1024)
                total_rows += num_rows
                total_size_mb += sz
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": num_rows, "size_mb": round(sz, 3),
                    "status": "✅"
                })
                if first_monthly_file is None:
                    first_monthly_file = monthly_file
            except (OSError, Exception):  # corrupt parquet
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": 0, "size_mb": 0, "status": "⚠️ corrupt"
                })
        else:
            temp_count = 0
            if temp_dir_exists:
                temp_count = sum(1 for f in os.listdir(temp_dir)
                                 if f.startswith(temp_prefix)
                                 and f.endswith(".parquet"))
            if temp_count > 0:
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": 0, "size_mb": 0,
                    "status": f"🔄 {temp_count} temp days"
                })
            else:
                missing.append(month_name)

    yearly_file = _join(year_dir, f"{stock_name}_YEARLY_{year}.parquet")
    has_yearly = _exists(yearly_file)
    yearly_mb = _getsize(yearly_file) / (1024*1024) if has_yearly else 0

    greeks_status = {"present": False, "coverage": None}
    if first_monthly_file:
        greeks_status["present"] = _has_greek_cols(first_monthly_file)

    return {
        "stock": stock_name, "cap": stock["cap"], "year": year,
        "total_months": len(months_all),
        "present": len(present),
        "missing": len(missing),
        "missing_months": missing,
        "total_rows": total_rows,
        "total_size_mb": total_size_mb,
        "monthly_details": present,
        "has_yearly": has_yearly,
        "yearly_mb": yearly_mb,
        "greeks_status": greeks_status,
        "sample_file": first_monthly_file,
    }


def print_equity_report(r, verbose=True, show_greeks_detail=False):
    status_icon = "✅" if r["missing"] == 0 else "⚠️ "
    yearly_tag = f" | 📅 YEARLY {r['yearly_mb']:.1f}MB" if r["has_yearly"] else ""
    g = r["greeks_status"]
    greek_tag = "  [Greeks: ✅]" if g["present"] else "  [Greeks: ⚠️ not enriched]"

    print(f"\n  {'─'*65}")
    print(f"  {status_icon} {r['stock']} ({r['cap']}) {r['year']}  |  "
          f"{r['present']}/{r['total_months']} months  |  "
          f"{r['total_rows']:,} rows  |  {r['total_size_mb']:.1f} MB"
          f"{yearly_tag}{greek_tag}")

    if r["missing_months"]:
        print(f"  ❌ Missing months: {', '.join(r['missing_months'])}")

    if verbose and r["monthly_details"]:
        print(f"\n  {'Month':<12} {'Status':<20} {'Rows':>12} {'Size MB':>9}")
        print(f"  {'─'*58}")
        for m in r["monthly_details"]:
            print(f"  {m['month']:<12} {m['status']:<20} {m['rows']:>12,} {m['size_mb']:>8.1f}")

    # ── Deep Greeks detail (--greeks flag) ────────────────────
    if show_greeks_detail and g["present"] and r["sample_file"]:
        gs = check_greeks(r["sample_file"])  # full read for coverage stats
        if gs["present"] and gs["coverage"]:
            print("\n  [Greeks detail — sampled from first monthly file]")
            for col, pct in gs["coverage"].items():
                bar = "✅" if pct >= 90 else ("⚠️ " if pct >= 50 else "❌")
                print(f"    {col:<15} : {pct:>5.1f}% valid  {bar}")
    elif show_greeks_detail and not g["present"]:
        print("\n  [Greeks] ⚠️  Not enriched — run: "
              f"python add_greeks.py {r['stock']} {r['year']}")


# ═══════════════════════════════════════════════════════════════
#  FUTURES VERIFICATION — INDEX
# ═══════════════════════════════════════════════════════════════

def verify_futures_index_year(index_key, year):
    """
    Verify index futures monthly parquets for one year.
    Checks: file existence, row counts, sizes, synthetic_future
    validity, basis validity, roll calendar presence.

    Returns dict or None if no futures folder exists.
    """
    idx_root = os.path.join(FUTURES_ROOT, "INDEX", index_key)
    meta_dir = os.path.join(idx_root, "METADATA")

    if not os.path.exists(idx_root):
        return None

    trading_days = get_trading_days(year)
    today = date.today()
    # Only count past months — future months have no data by definition
    past_days = [d for d in trading_days if d <= today]
    expected_months = sorted(set(d.month for d in past_days))

    if not expected_months:
        return None

    present = []
    missing = []
    total_rows, total_size_mb = 0, 0.0
    synth_valid_total = 0
    synth_total = 0
    first_file = None

    for m in expected_months:
        month_name = MONTHS[m]
        mf = os.path.join(idx_root, "RAW", str(year), month_name,
                          f"{index_key}_FUT_M_{month_name}_{year}.parquet")
        if os.path.exists(mf):
            try:
                df = pd.read_parquet(mf)
                sz = os.path.getsize(mf) / (1024 * 1024)
                sv = df["synthetic_future"].notna().sum() if "synthetic_future" in df.columns else 0
                src = df["source"].iloc[0] if "source" in df.columns else "unknown"
                total_rows += len(df)
                total_size_mb += sz
                synth_valid_total += sv
                synth_total += len(df)
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": len(df), "size_mb": round(sz, 3),
                    "synth_pct": round(sv / len(df) * 100, 1) if len(df) > 0 else 0.0,
                    "source": src,
                    "status": "✅",
                })
                if first_file is None:
                    first_file = mf
            except Exception as e:
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": 0, "size_mb": 0, "synth_pct": 0.0,
                    "source": "error", "status": f"⚠️  corrupt: {e}",
                })
        else:
            missing.append(month_name)

    roll_cal_path = os.path.join(meta_dir, f"roll_calendar_{year}.csv")
    has_roll_cal = os.path.exists(roll_cal_path)
    nan_ratios = 0
    if has_roll_cal:
        rc = pd.read_csv(roll_cal_path)
        nan_ratios = int(rc["ratio_adj_factor"].isna().sum()) if "ratio_adj_factor" in rc.columns else 0

    synth_pct_overall = (
        round(synth_valid_total / synth_total * 100, 1)
        if synth_total > 0 else 0.0
    )

    return {
        "index_key":         index_key,
        "year":              year,
        "expected_months":   len(expected_months),
        "present":           len(present),
        "missing":           len(missing),
        "missing_months":    missing,
        "total_rows":        total_rows,
        "total_size_mb":     total_size_mb,
        "synth_pct":         synth_pct_overall,
        "monthly_details":   present,
        "has_roll_cal":      has_roll_cal,
        "nan_ratios":        nan_ratios,
        "first_file":        first_file,
    }


def print_futures_index_report(r, verbose=True):
    status = "✅" if r["missing"] == 0 else "⚠️ "
    roll = "📋 ✅" if r["has_roll_cal"] else "📋 ❌ missing"
    ratio_warn = (f"  ⚠️  {r['nan_ratios']} months have NaN ratio_adj_factor"
                  if r["nan_ratios"] else "")

    print(f"\n  {'─'*65}")
    print(f"  {status} {r['index_key']} FUTURES {r['year']}  |  "
          f"{r['present']}/{r['expected_months']} months  |  "
          f"{r['total_rows']:,} rows  |  {r['total_size_mb']:.1f} MB  |  "
          f"synthetic={r['synth_pct']}%  |  {roll}")

    if r["missing_months"]:
        print(f"  ❌ Missing months: {', '.join(r['missing_months'])}")
    if ratio_warn:
        print(ratio_warn)

    if verbose and r["monthly_details"]:
        print(f"\n  {'Month':<12} {'Source':<12} {'Rows':>10} {'MB':>7} {'Synth%':>8}")
        print(f"  {'─'*55}")
        for m in r["monthly_details"]:
            print(f"  {m['month']:<12} {m['source']:<12} "
                  f"{m['rows']:>10,} {m['size_mb']:>6.1f} {m['synth_pct']:>7.1f}%")


# ═════════════════════════════════════════════════════════════════
#  FUTURES VERIFICATION — EQUITY
# ═════════════════════════════════════════════════════════════════

def _find_futures_equity_cap(stock_name):
    """Find which cap folder the stock's futures data lives in."""
    name = stock_name.upper()
    for cap in CAP_CATEGORIES:
        if os.path.exists(os.path.join(FUTURES_ROOT, "EQUITY", cap, name)):
            return cap
    return None


def verify_futures_equity_stock_year(stock_name, year):
    """
    Verify equity futures monthly parquets for one stock-year.
    Returns dict or None if no data folder found.
    """
    _join = os.path.join
    _exists = os.path.exists
    _getsize = os.path.getsize

    cap = _find_futures_equity_cap(stock_name)
    if cap is None:
        return None

    stock_dir = _join(FUTURES_ROOT, "EQUITY", cap, stock_name)
    year_dir = _join(stock_dir, str(year))
    if not _exists(year_dir):
        return None

    trading_days = get_trading_days(year)
    today = date.today()
    past_days = [d for d in trading_days if d <= today]
    expected_months = sorted({d.month for d in past_days})

    if not expected_months:
        return None

    present = []
    missing = []
    total_rows, total_size_mb = 0, 0.0
    synth_valid_total = 0
    synth_total = 0

    _meta = pq.read_metadata

    for m in expected_months:
        month_name = MONTHS[m]
        mf = _join(year_dir,
                   f"{stock_name}_FUT_M_{month_name}_{year}.parquet")
        if _exists(mf):
            try:
                num_rows = _meta(mf).num_rows
                sz = _getsize(mf) / (1024 * 1024)
                # Read only the columns we need
                df = pd.read_parquet(mf, columns=["synthetic_future", "source"])
                sv = int(df["synthetic_future"].notna().sum()) if "synthetic_future" in df.columns else 0
                src = df["source"].iloc[0] if "source" in df.columns else "unknown"
                total_rows += num_rows
                total_size_mb += sz
                synth_valid_total += sv
                synth_total += num_rows
                present.append({
                    "month": month_name, "rows": num_rows,
                    "size_mb": round(sz, 3),
                    "synth_pct": round(sv / num_rows * 100, 1) if num_rows > 0 else 0.0,
                    "source": src, "status": "✅",
                })
            except Exception:
                present.append({
                    "month": month_name, "rows": 0, "size_mb": 0,
                    "synth_pct": 0.0, "source": "error",
                    "status": "⚠️  corrupt",
                })
        else:
            missing.append(month_name)

    roll_cal_path = _join(stock_dir, f"roll_calendar_{year}.csv")
    has_roll_cal = _exists(roll_cal_path)
    nan_ratios = 0
    if has_roll_cal:
        rc = pd.read_csv(roll_cal_path)
        nan_ratios = int(rc["ratio_adj_factor"].isna().sum()) if "ratio_adj_factor" in rc.columns else 0

    synth_pct_overall = (
        round(synth_valid_total / synth_total * 100, 1)
        if synth_total > 0 else 0.0
    )

    return {
        "stock":           stock_name,
        "cap":             cap,
        "year":            year,
        "expected_months": len(expected_months),
        "present":         len(present),
        "missing":         len(missing),
        "missing_months":  missing,
        "total_rows":      total_rows,
        "total_size_mb":   total_size_mb,
        "synth_pct":       synth_pct_overall,
        "monthly_details": present,
        "has_roll_cal":    has_roll_cal,
        "nan_ratios":      nan_ratios,
    }


def print_futures_equity_report(r, verbose=False):
    status = "✅" if r["missing"] == 0 else "⚠️ "
    roll = "📋 ✅" if r["has_roll_cal"] else "📋 ❌ missing"
    ratio_warn = (f"  ⚠️  {r['nan_ratios']} months have NaN ratio_adj_factor"
                  if r["nan_ratios"] else "")

    print(f"\n  {'─'*65}")
    print(f"  {status} {r['stock']} ({r['cap']}) FUTURES {r['year']}  |  "
          f"{r['present']}/{r['expected_months']} months  |  "
          f"{r['total_rows']:,} rows  |  {r['total_size_mb']:.1f} MB  |  "
          f"synthetic={r['synth_pct']}%  |  {roll}")

    if r["missing_months"]:
        print(f"  ❌ Missing months: {', '.join(r['missing_months'])}")
    if ratio_warn:
        print(ratio_warn)

    if verbose and r["monthly_details"]:
        print(f"\n  {'Month':<12} {'Source':<12} {'Rows':>10} {'MB':>7} {'Synth%':>8}")
        print(f"  {'─'*55}")
        for m in r["monthly_details"]:
            print(f"  {m['month']:<12} {m['source']:<12} "
                  f"{m['rows']:>10,} {m['size_mb']:>6.1f} {m['synth_pct']:>7.1f}%")


# ═══════════════════════════════════════════════════════════════
#  EXCEL EXPORT
# ═══════════════════════════════════════════════════════════════

def export_to_excel(
    index_results, equity_results,
    fut_index_results, fut_equity_results,
    output_path
):
    """
    Export all verification results to a multi-sheet Excel file.
    Sheets: Summary | Index_Options | Equity_Options |
            Index_Futures | Equity_Futures
    """
    import openpyxl
    from openpyxl.styles import (
        PatternFill, Font, Alignment, Border, Side)
    from openpyxl.utils import get_column_letter

    wb = openpyxl.Workbook()

    # ── Colour palette ────────────────────────────────────────
    GREEN = PatternFill("solid", fgColor="C6EFCE")
    YELLOW = PatternFill("solid", fgColor="FFEB9C")
    RED = PatternFill("solid", fgColor="FFC7CE")
    HEADER = PatternFill("solid", fgColor="1F4E79")
    GREY = PatternFill("solid", fgColor="F2F2F2")

    WHITE_FONT = Font(bold=True, color="FFFFFF")
    CENTER = Alignment(horizontal="center", vertical="center")
    LEFT = Alignment(horizontal="left",   vertical="center")
    RIGHT = Alignment(horizontal="right",  vertical="center")

    thin = Side(style="thin", color="CCCCCC")
    BORDER = Border(left=thin, right=thin, top=thin, bottom=thin)

    def _hdr(ws, r_num, ci, val, fill=HEADER, font=WHITE_FONT):
        cell = ws.cell(row=r_num, column=ci, value=val)
        cell.fill, cell.font, cell.alignment, cell.border = fill, font, CENTER, BORDER
        return cell

    def _cell(ws, r_num, ci, val, fill=None, font=None, align=None):
        cell = ws.cell(row=r_num, column=ci, value=val)
        if fill:
            cell.fill = fill
        if font:
            cell.font = font
        cell.alignment = align or LEFT
        cell.border = BORDER
        return cell

    def _status_fill(ok, partial=False):  # noqa: kept for future use
        if ok:
            return GREEN
        if partial:
            return YELLOW
        return RED

    def _autofit(ws, extra=4):
        for column_cells in ws.columns:
            max_len = max(
                (len(str(cell_obj.value)) for cell_obj in column_cells if cell_obj.value is not None),
                default=8
            )
            ws.column_dimensions[get_column_letter(column_cells[0].column)].width = (
                min(max_len + extra, 40)
            )

    # ══════════════════════════════════════════════════════════
    #  SHEET 1 — SUMMARY
    # ══════════════════════════════════════════════════════════
    ws = wb.active
    assert ws is not None
    ws.title = "Summary"
    ws.sheet_view.showGridLines = False

    # Title
    ws.merge_cells("A1:G1")
    t = ws["A1"]
    t.value = "DATA VERIFICATION — EXECUTIVE SUMMARY"
    t.font = Font(bold=True, size=14, color="FFFFFF")
    t.fill = PatternFill("solid", fgColor="1F4E79")
    t.alignment = CENTER
    ws.row_dimensions[1].height = 28

    ws.merge_cells("A2:G2")
    ws["A2"].value = f"Generated: {date.today().strftime('%d %B %Y')}"
    ws["A2"].alignment = CENTER
    ws["A2"].font = Font(italic=True, color="595959")

    # ── Section helper ─────────────────────────────────────────
    def _section(ws, cur_row, title, headers, rows_data, status_col=None):
        ws.row_dimensions[cur_row].height = 6
        cur_row += 1
        ws.merge_cells(f"A{cur_row}:G{cur_row}")
        title_cell = ws.cell(row=cur_row, column=1, value=title)
        title_cell.fill, title_cell.font, title_cell.alignment = (
            PatternFill("solid", fgColor="2E75B6"),
            Font(bold=True, color="FFFFFF", size=11),
            LEFT
        )
        ws.row_dimensions[cur_row].height = 20
        cur_row += 1
        for ci, h in enumerate(headers, 1):
            _hdr(ws, cur_row, ci, h, fill=PatternFill("solid", fgColor="4472C4"))
        cur_row += 1
        for rd in rows_data:
            row_fill = None
            if status_col is not None and status_col < len(rd):
                v = rd[status_col]
                if v == "✅ Complete":
                    row_fill = GREEN
                elif v == "⚠️  Partial":
                    row_fill = YELLOW
                elif v == "❌ Missing":
                    row_fill = RED
            for ci, val in enumerate(rd, 1):
                _cell(ws, cur_row, ci, val,
                      fill=row_fill or (GREY if cur_row % 2 == 0 else None),
                      align=RIGHT if ci > 2 else LEFT)
            cur_row += 1
        return cur_row

    # ── Index options summary ─────────────────────────────────
    idx_rows = []
    for res in index_results:
        status = ("✅ Complete" if res["missing"] == 0 else "⚠️  Partial")
        idx_rows.append([
            res["index"], res["year"],
            f"{res['fetched']}/{res['total_days']}",
            res["missing"],
            f"{res['total_rows']:,}",
            f"{res['total_size_mb']:.1f} MB",
            "✅" if res["greeks_status"]["present"] else "❌",
            status,
        ])
    cur = _section(
        ws, 4, "INDEX OPTIONS",
        ["Index", "Year", "Days Fetched", "Missing", "Rows", "Size", "Greeks", "Status"],
        idx_rows, status_col=7)

    # ── Equity options summary ────────────────────────────────
    eq_rows = []
    for res in equity_results:
        status = ("✅ Complete" if res["missing"] == 0
                  else "⚠️  Partial" if res["present"] > 0 else "❌ Missing")
        eq_rows.append([
            res["stock"], res["cap"], res["year"],
            f"{res['present']}/{res['total_months']}",
            res["missing"],
            f"{res['total_rows']:,}",
            f"{res['total_size_mb']:.1f} MB",
            "✅" if res["greeks_status"]["present"] else "❌",
            status,
        ])
    cur = _section(
        ws, cur + 1, "EQUITY OPTIONS",
        ["Stock", "Cap", "Year", "Months", "Missing", "Rows", "Size", "Greeks", "Status"],
        eq_rows, status_col=8)

    # ── Index futures summary ─────────────────────────────────
    fi_rows = []
    for res in fut_index_results:
        status = "✅ Complete" if res["missing"] == 0 else "⚠️  Partial"
        fi_rows.append([
            res["index_key"], res["year"],
            f"{res['present']}/{res['expected_months']}",
            res["missing"],
            f"{res['total_rows']:,}",
            f"{res['total_size_mb']:.1f} MB",
            f"{res['synth_pct']:.1f}%",
            "✅" if res["has_roll_cal"] else "❌",
            status,
        ])
    cur = _section(
        ws, cur + 1, "INDEX FUTURES",
        ["Index", "Year", "Months", "Missing", "Rows", "Size", "Synth%", "RollCal", "Status"],
        fi_rows, status_col=8)

    # ── Equity futures summary ────────────────────────────────
    fe_rows = []
    for res in fut_equity_results:
        status = ("✅ Complete" if res["missing"] == 0
                  else "⚠️  Partial" if res["present"] > 0 else "❌ Missing")
        fe_rows.append([
            res["stock"], res["cap"], res["year"],
            f"{res['present']}/{res['expected_months']}",
            res["missing"],
            f"{res['total_rows']:,}",
            f"{res['total_size_mb']:.1f} MB",
            f"{res['synth_pct']:.1f}%",
            "✅" if res["has_roll_cal"] else "❌",
            status,
        ])
    _section(
        ws, cur + 1, "EQUITY FUTURES",
        ["Stock", "Cap", "Year", "Months", "Missing", "Rows", "Size", "Synth%", "RollCal", "Status"],
        fe_rows, status_col=9)

    _autofit(ws)

    # ══════════════════════════════════════════════════════════
    #  SHEET 2 — INDEX OPTIONS (detailed)
    # ══════════════════════════════════════════════════════════
    ws2 = wb.create_sheet("Index_Options")
    ws2.sheet_view.showGridLines = False
    headers = ["Index", "Year", "Total Days", "Fetched", "Missing Days",
               "Total Rows", "Size MB", "Greeks Present",
               "Missing Dates (first 5)"]
    for ci, h in enumerate(headers, 1):
        _hdr(ws2, 1, ci, h)
    r_num = 2
    for res in index_results:
        row_fill = GREEN if res["missing"] == 0 else (YELLOW if res["fetched"] > 0 else RED)
        row_data = [
            res["index"], res["year"], res["total_days"], res["fetched"], res["missing"],
            res["total_rows"], round(res["total_size_mb"], 1),
            "Yes" if res["greeks_status"]["present"] else "No",
            ", ".join(res["missing_dates"][:5]) if res["missing_dates"] else "—",
        ]
        for ci, val in enumerate(row_data, 1):
            _cell(ws2, r_num, ci, val, fill=row_fill, align=RIGHT if ci > 2 else LEFT)
        r_num += 1
    _autofit(ws2)

    # ══════════════════════════════════════════════════════════
    #  SHEET 3 — EQUITY OPTIONS (detailed)
    # ══════════════════════════════════════════════════════════
    ws3 = wb.create_sheet("Equity_Options")
    ws3.sheet_view.showGridLines = False
    headers = ["Stock", "Cap Category", "Year", "Total Months",
               "Present", "Missing", "Total Rows", "Size MB",
               "Has Yearly", "Greeks Present", "Missing Months"]
    for ci, h in enumerate(headers, 1):
        _hdr(ws3, 1, ci, h)
    r_num = 2
    for res in equity_results:
        row_fill = GREEN if res["missing"] == 0 else (YELLOW if res["present"] > 0 else RED)
        row_data = [
            res["stock"], res["cap"], res["year"], res["total_months"],
            res["present"], res["missing"],
            res["total_rows"], round(res["total_size_mb"], 1),
            "Yes" if res["has_yearly"] else "No",
            "Yes" if res["greeks_status"]["present"] else "No",
            ", ".join(res["missing_months"]) if res["missing_months"] else "—",
        ]
        for ci, val in enumerate(row_data, 1):
            _cell(ws3, r_num, ci, val, fill=row_fill, align=RIGHT if ci > 2 else LEFT)
        r_num += 1
    _autofit(ws3)

    # ══════════════════════════════════════════════════════════
    #  SHEET 4 — INDEX FUTURES (detailed)
    # ══════════════════════════════════════════════════════════
    ws4 = wb.create_sheet("Index_Futures")
    ws4.sheet_view.showGridLines = False
    headers = ["Index", "Year", "Expected Months", "Present",
               "Missing", "Total Rows", "Size MB",
               "Synth% Valid", "Roll Calendar", "Missing Months"]
    for ci, h in enumerate(headers, 1):
        _hdr(ws4, 1, ci, h)
    r_num = 2
    for res in fut_index_results:
        row_fill = GREEN if res["missing"] == 0 else (YELLOW if res["present"] > 0 else RED)
        row_data = [
            res["index_key"], res["year"], res["expected_months"],
            res["present"], res["missing"],
            res["total_rows"], round(res["total_size_mb"], 1),
            f"{res['synth_pct']:.1f}%",
            "Yes" if res["has_roll_cal"] else "No",
            ", ".join(res["missing_months"]) if res["missing_months"] else "—",
        ]
        for ci, val in enumerate(row_data, 1):
            _cell(ws4, r_num, ci, val, fill=row_fill, align=RIGHT if ci > 2 else LEFT)
        r_num += 1
    _autofit(ws4)

    # ══════════════════════════════════════════════════════════
    #  SHEET 5 — EQUITY FUTURES (detailed)
    # ══════════════════════════════════════════════════════════
    ws5 = wb.create_sheet("Equity_Futures")
    ws5.sheet_view.showGridLines = False
    headers = ["Stock", "Cap Category", "Year", "Expected Months",
               "Present", "Missing", "Total Rows", "Size MB",
               "Synth% Valid", "Roll Calendar", "Missing Months"]
    for ci, h in enumerate(headers, 1):
        _hdr(ws5, 1, ci, h)
    r_num = 2
    for res in fut_equity_results:
        row_fill = GREEN if res["missing"] == 0 else (YELLOW if res["present"] > 0 else RED)
        row_data = [
            res["stock"], res["cap"], res["year"], res["expected_months"],
            res["present"], res["missing"],
            res["total_rows"], round(res["total_size_mb"], 1),
            f"{res['synth_pct']:.1f}%",
            "Yes" if res["has_roll_cal"] else "No",
            ", ".join(res["missing_months"]) if res["missing_months"] else "—",
        ]
        for ci, val in enumerate(row_data, 1):
            _cell(ws5, r_num, ci, val, fill=row_fill, align=RIGHT if ci > 2 else LEFT)
        r_num += 1
    _autofit(ws5)

    wb.save(output_path)


# ═══════════════════════════════════════════════════════════════
#  EXECUTIVE SUMMARY PRINTER
# ═══════════════════════════════════════════════════════════════

def print_executive_summary(
    index_results, equity_results,
    fut_index_results, fut_equity_results,
    show_greeks_detail=False
):
    """
    Print a compact horizontal/pivoted summary.
    Rows = instruments/stocks.  Columns = years.
    One line per stock — no vertical sprawl.
    """
    W = 90

    # All unique years across every result set
    all_years = sorted(set(
        r["year"] for r in
        index_results + equity_results +
        fut_index_results + fut_equity_results
    ))
    YW = 8   # width of each year column

    def _ycell(present, total, width=YW):
        """Format one year cell: complete / partial / missing / N/A."""
        if total == 0:
            return f"{'—':^{width}}"
        if present == 0:
            return f"{'❌':^{width}}"
        ratio = f"{present}/{total}"
        if present < total:
            return f"{'⚠ '+ratio:^{width}}"
        return f"{ratio:^{width}}"

    def _year_header(prefix_len):
        h = " " * prefix_len
        for y in all_years:
            h += f"  {str(y):^{YW}}"
        return h

    def _divider(prefix_len):
        return "  " + "─" * (prefix_len - 2 + (YW + 2) * len(all_years) + 22)

    print(f"\n{'═'*W}")
    print("  EXECUTIVE SUMMARY — DATA VERIFICATION REPORT")
    print(f"  {date.today().strftime('%d %B %Y')}")
    print(f"{'═'*W}")

    # ── INDEX OPTIONS ─────────────────────────────────────────
    if index_results:
        lookup = {(r["index"], r["year"]): r for r in index_results}
        indices = sorted(set(r["index"] for r in index_results))
        PFX = 12   # prefix width (index name)

        print("\nINDEX OPTIONS  (days fetched per year)")
        print(_divider(PFX))
        print(_year_header(PFX) + f"  {'Greeks':^8}  {'Total Rows':>12}")
        print(_divider(PFX))

        for idx in indices:
            row = f"  {idx:<{PFX-2}}"
            total = 0
            for y in all_years:
                r = lookup.get((idx, y))
                if r is None:
                    row += f"  {'—':^{YW}}"
                else:
                    row += f"  {_ycell(r['fetched'], r['total_days'])}"
                    total += r["total_rows"]
            g = "✅" if any(
                lookup.get((idx, y), {}).get(
                    "greeks_status", {}).get("present", False)
                for y in all_years) else "❌"
            row += f"  {g:^8}  {total:>12,}"
            print(row)
            if show_greeks_detail:
                for y in all_years:
                    r = lookup.get((idx, y))
                    if r and r.get("greeks_status", {}).get("present") and r.get("sample_file"):
                        gs = check_greeks(r["sample_file"])
                        if gs["present"] and gs["coverage"]:
                            for col, pct in gs["coverage"].items():
                                bar = "✅" if pct >= 90 else ("⚠️" if pct >= 50 else "❌")
                                print(f"    {y}  {col:<15}: {pct:>5.1f}% {bar}")
                        break
        print(_divider(PFX))

    # ── EQUITY OPTIONS ────────────────────────────────────────
    if equity_results:
        lookup = {}
        for r in equity_results:
            lookup[(r["stock"], r["year"])] = r
        stocks = sorted(set(r["stock"] for r in equity_results))
        caps = {r["stock"]: r["cap"] for r in equity_results}
        PFX = 28   # stock(14) + cap(12) + spacing(2)

        print("\nEQUITY OPTIONS  (months present per year)")
        print(_divider(PFX))
        print(f"  {'Stock':<14}{'Cap':<12}" +
              "".join(f"  {str(y):^{YW}}" for y in all_years) +
              f"  {'Greeks':^8}  {'Total Rows':>12}")
        print(_divider(PFX))

        for stk in stocks:
            cap = caps[stk]
            row = f"  {stk:<14}{cap:<12}"
            total = 0
            for y in all_years:
                r = lookup.get((stk, y))
                if r is None:
                    row += f"  {'—':^{YW}}"
                else:
                    row += f"  {_ycell(r['present'], r['total_months'])}"
                    total += r["total_rows"]
            g = "✅" if any(
                lookup.get((stk, y), {}).get(
                    "greeks_status", {}).get("present", False)
                for y in all_years) else "❌"
            row += f"  {g:^8}  {total:>12,}"
            print(row)
        print(_divider(PFX))

        # Equity totals row
        ok = sum(1 for r in equity_results if r["missing"] == 0)
        pt = sum(1 for r in equity_results if 0 < r["missing"] < r["total_months"])
        ms = sum(1 for r in equity_results if r["present"] == 0)
        tr = sum(r["total_rows"] for r in equity_results)
        sz = sum(r["total_size_mb"] for r in equity_results)
        print(f"  ✅ Complete: {ok}  ⚠️  Partial: {pt}  ❌ Missing: {ms}"
              f"  |  Rows: {tr:,}  |  Size: {sz:.1f} MB")

    # ── INDEX FUTURES ─────────────────────────────────────────
    if fut_index_results:
        lookup = {(r["index_key"], r["year"]): r for r in fut_index_results}
        indices = sorted(set(r["index_key"] for r in fut_index_results))
        PFX = 12

        print("\nINDEX FUTURES  (months built per year)")
        print(_divider(PFX))
        print(_year_header(PFX) +
              f"  {'RollCal':^8}  {'Synth%':>8}  {'Total Rows':>12}")
        print(_divider(PFX))

        for idx in indices:
            row = f"  {idx:<{PFX-2}}"
            total = 0
            synth_vals = []
            for y in all_years:
                r = lookup.get((idx, y))
                if r is None:
                    row += f"  {'—':^{YW}}"
                else:
                    row += f"  {_ycell(r['present'], r['expected_months'])}"
                    total += r["total_rows"]
                    synth_vals.append(r["synth_pct"])
            rc = "✅" if any(
                lookup.get((idx, y), {}).get("has_roll_cal", False)
                for y in all_years) else "❌"
            avg_s = (sum(synth_vals)/len(synth_vals)) if synth_vals else 0
            row += f"  {rc:^8}  {avg_s:>7.1f}%  {total:>12,}"
            print(row)
        print(_divider(PFX))

    # ── EQUITY FUTURES ────────────────────────────────────────
    if fut_equity_results:
        lookup = {(r["stock"], r["year"]): r for r in fut_equity_results}
        stocks = sorted(set(r["stock"] for r in fut_equity_results))
        caps = {r["stock"]: r["cap"] for r in fut_equity_results}
        PFX = 28

        print("\nEQUITY FUTURES  (months built per year)")
        print(_divider(PFX))
        print(f"  {'Stock':<14}{'Cap':<12}" +
              "".join(f"  {str(y):^{YW}}" for y in all_years) +
              f"  {'Synth%':>8}  {'Total Rows':>12}")
        print(_divider(PFX))

        for stk in stocks:
            cap = caps[stk]
            row = f"  {stk:<14}{cap:<12}"
            total = 0
            synth_vals = []
            for y in all_years:
                r = lookup.get((stk, y))
                if r is None:
                    row += f"  {'—':^{YW}}"
                else:
                    row += f"  {_ycell(r['present'], r['expected_months'])}"
                    total += r["total_rows"]
                    synth_vals.append(r["synth_pct"])
            avg_s = (sum(synth_vals)/len(synth_vals)) if synth_vals else 0
            row += f"  {avg_s:>7.1f}%  {total:>12,}"
            print(row)
        print(_divider(PFX))

        ok = sum(1 for r in fut_equity_results if r["missing"] == 0)
        pt = sum(1 for r in fut_equity_results if 0 < r["missing"] < r["expected_months"])
        ms = sum(1 for r in fut_equity_results if r["present"] == 0)
        tr = sum(r["total_rows"] for r in fut_equity_results)
        sz = sum(r["total_size_mb"] for r in fut_equity_results)
        print(f"  ✅ Complete: {ok}  ⚠️  Partial: {pt}  ❌ Missing: {ms}"
              f"  |  Rows: {tr:,}  |  Size: {sz:.1f} MB")

    # ── GRAND TOTAL ───────────────────────────────────────────
    grand_rows = (
        sum(r["total_rows"] for r in index_results) +
        sum(r["total_rows"] for r in equity_results) +
        sum(r["total_rows"] for r in fut_index_results) +
        sum(r["total_rows"] for r in fut_equity_results)
    )
    grand_size = (
        sum(r["total_size_mb"] for r in index_results) +
        sum(r["total_size_mb"] for r in equity_results) +
        sum(r["total_size_mb"] for r in fut_index_results) +
        sum(r["total_size_mb"] for r in fut_equity_results)
    )
    print(f"\n{'═'*W}")
    print(f"  GRAND TOTAL  |  All rows: {grand_rows:,}  |  "
          f"Total size: {grand_size:.1f} MB")
    print(f"{'═'*W}")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import datetime as _dt
    sys.stdout.reconfigure(encoding='utf-8', errors='replace')  # type: ignore[attr-defined]

    print("=" * 75)
    print("  DATA VERIFICATION — OPTIONS + FUTURES")
    print("  Collecting results silently... please wait.")
    print("=" * 75)

    args = sys.argv[1:]
    years_to_check = FETCH_YEARS
    futures_only = "futures" in args
    equity_only = "equity" in args and not futures_only
    index_only = "index" in args and not futures_only
    show_greeks_detail = "--greeks" in args
    no_excel = "--no-excel" in args
    target_stock = None

    for arg in args:
        if arg.isdigit():
            years_to_check = [int(arg)]
        elif (arg.upper() not in ("EQUITY", "INDEX", "FUTURES")
              and not arg.isdigit()
              and not arg.startswith("--")):
            target_stock = arg.upper()

    # ── Collect all results silently ──────────────────────────
    index_results = []
    equity_results = []
    fut_index_results = []
    fut_equity_results = []
    cached_stocks = None

    # ── INDEX OPTIONS ──────────────────────────────────────────
    if not equity_only and not futures_only:
        indices = []
        if ENABLE_NIFTY:
            indices.append("NIFTY")
        if ENABLE_SENSEX:

            indices.append("SENSEX")
        for index_key in indices:
            for year in years_to_check:
                print(f"  Checking {index_key} options {year}...", end="\r")
                r = verify_index_year(index_key, year)
                if r:
                    index_results.append(r)

    # ── EQUITY OPTIONS ─────────────────────────────────────────
    if not index_only and not futures_only and ENABLE_EQUITY:
        if cached_stocks is None:
            cached_stocks = load_equity_stock_list(target_stock)
        for stock in cached_stocks:
            for year in years_to_check:
                print(f"  Checking {stock['name']} options {year}...", end="\r")
                r = verify_equity_stock_year(stock, year)
                if r:
                    equity_results.append(r)

    # ── INDEX FUTURES ──────────────────────────────────────────
    show_idx_fut = futures_only or (not equity_only and not index_only) or index_only
    if show_idx_fut and HAS_FUTURES_CONFIG and ENABLE_INDEX_FUTURES:
        if os.path.exists(os.path.join(FUTURES_ROOT, "INDEX")):
            for index_key in FUTURES_CONFIG["INDEX"].keys():
                for year in years_to_check:
                    print(f"  Checking {index_key} futures {year}...", end="\r")
                    r = verify_futures_index_year(index_key, year)
                    if r:
                        fut_index_results.append(r)

    # ── EQUITY FUTURES ─────────────────────────────────────────
    show_eq_fut = futures_only or (not equity_only and not index_only) or equity_only
    if show_eq_fut and HAS_FUTURES_CONFIG and ENABLE_EQUITY_FUTURES:
        if os.path.exists(os.path.join(FUTURES_ROOT, "EQUITY")):
            if cached_stocks is None:
                cached_stocks = load_equity_stock_list(target_stock)
            stocks = list(cached_stocks)
            if not stocks:
                for cap in FUTURES_CONFIG["EQUITY"]["cap_filter"]:
                    cap_dir = os.path.join(FUTURES_ROOT, "EQUITY", cap)
                    if os.path.exists(cap_dir):
                        for s in sorted(os.listdir(cap_dir)):
                            if os.path.isdir(os.path.join(cap_dir, s)):
                                stocks.append({"name": s, "cap": cap})
            for stock in stocks:
                for year in years_to_check:
                    print(f"  Checking {stock['name']} futures {year}...", end="\r")
                    r = verify_futures_equity_stock_year(stock["name"], year)
                    if r:
                        fut_equity_results.append(r)

    # Clear the progress line
    print(" " * 60, end="\r")

    # ── Print executive summary ────────────────────────────────
    print_executive_summary(
        index_results, equity_results,
        fut_index_results, fut_equity_results,
        show_greeks_detail=show_greeks_detail
    )

    # ── Export to Excel ────────────────────────────────────────
    if not no_excel:
        timestamp = _dt.datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
        excel_path = os.path.join(
            ROOT_DIR, f"verify_report_{timestamp}.xlsx"
        )
        try:
            export_to_excel(
                index_results, equity_results,
                fut_index_results, fut_equity_results,
                excel_path
            )
            print("\n📊 Excel report saved:")
            print(f"     {excel_path}")
        except ImportError:
            print("\n⚠️  openpyxl not installed — skipping Excel export.")
            print("     Install with: pip install openpyxl")
        except Exception as e:
            print(f"\n⚠️  Excel export failed: {e}")

    print(f"\n{'='*75}")
    print("  Verification Complete")
    print(f"{'='*75}\n")
    print("  Usage:")
    print("    python verify_data.py              → all data")
    print("    python verify_data.py 2025         → one year")
    print("    python verify_data.py futures      → futures only")
    print("    python verify_data.py equity       → equity only")
    print("    python verify_data.py RELIANCE     → one stock")
    print("    python verify_data.py --greeks     → include Greeks detail")
    print("    python verify_data.py --no-excel   → skip Excel export")
    print()
