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
from dhan_pipeline.config import (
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


from dhan_pipeline.setup_folders import get_trading_days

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
                num_rows = pq.read_metadata(mf).num_rows
                sz = os.path.getsize(mf) / (1024 * 1024)
                # Read only the columns we need
                df = pd.read_parquet(mf, columns=["synthetic_future", "source"])
                sv = int(df["synthetic_future"].notna().sum()) if "synthetic_future" in df.columns else 0
                src = df["source"].iloc[0] if "source" in df.columns else "unknown"
                total_rows += num_rows
                total_size_mb += sz
                synth_valid_total += sv
                synth_total += num_rows
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": num_rows, "size_mb": round(sz, 3),
                    "synth_pct": round(sv / num_rows * 100, 1) if num_rows > 0 else 0.0,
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
    Sheets: Summary | Index_Options | Equity_Options | Index_Futures | Equity_Futures
    """
    import openpyxl
    from openpyxl.styles import (PatternFill, Font, Alignment, Border, Side)
    from openpyxl.utils import get_column_letter

    wb = openpyxl.Workbook()

    # ── Colour palette ────────────────────────────────────────
    GREEN = PatternFill("solid", fgColor="C6EFCE")
    YELLOW = PatternFill("solid", fgColor="FFEB9C")
    RED = PatternFill("solid", fgColor="FFC7CE")
    HEADER = PatternFill("solid", fgColor="1F4E79")
    GREY = PatternFill("solid", fgColor="F2F2F2")
    DARK_NAVY = PatternFill("solid", fgColor="002060")

    WHITE_FONT = Font(bold=True, color="FFFFFF")
    CENTER = Alignment(horizontal="center", vertical="center")
    LEFT = Alignment(horizontal="left",   vertical="center")
    RIGHT = Alignment(horizontal="right",  vertical="center")

    thin = Side(style="thin", color="CCCCCC")
    BORDER = Border(left=thin, right=thin, top=thin, bottom=thin)

    def _cell(ws, r_num, ci, val, fill=None, font=None, align=None, number_format=None):
        cell = ws.cell(row=r_num, column=ci, value=val)
        if fill: cell.fill = fill
        if font: cell.font = font
        cell.alignment = align or LEFT
        cell.border = BORDER
        if number_format: cell.number_format = number_format
        return cell

    def _hdr(ws, r_num, ci, val, fill=HEADER, font=WHITE_FONT):
        return _cell(ws, r_num, ci, val, fill=fill, font=font, align=CENTER)

    def _autofit(ws, extra=4):
        for column_cells in ws.columns:
            max_len = max(
                (len(str(cell_obj.value)) for cell_obj in column_cells if cell_obj.value is not None),
                default=8
            )
            ws.column_dimensions[get_column_letter(column_cells[0].column)].width = min(max_len + extra, 40)

    # ── Extract all years ─────────────────────────────────────
    all_years = sorted(set(
        r["year"] for r in
        index_results + equity_results +
        fut_index_results + fut_equity_results
    ))

    # ══════════════════════════════════════════════════════════
    #  SHEET 1 — EXECUTIVE SUMMARY
    # ══════════════════════════════════════════════════════════
    ws = wb.active
    assert ws is not None
    ws.title = "Summary"
    ws.sheet_view.showGridLines = False

    # Title
    ws.merge_cells("A1:E1")
    t = ws["A1"]
    t.value = "DATA VERIFICATION — EXECUTIVE SUMMARY"
    t.font = Font(bold=True, size=14, color="FFFFFF")
    t.fill = DARK_NAVY
    t.alignment = CENTER
    ws.row_dimensions[1].height = 28

    from datetime import date
    ws.merge_cells("A2:E2")
    t2 = ws["A2"]
    t2.value = f"Generated: {date.today().strftime('%d %B %Y')}"
    t2.alignment = CENTER
    t2.font = Font(italic=True, color="595959")

    # Metrics calculation
    def calc_metrics(res_list, is_futures=False):
        if not res_list:
            return {"rows": 0, "size": 0.0, "ok": 0, "total": 0, "cov": 0.0}
        rows = sum(r["total_rows"] for r in res_list)
        sz = sum(r["total_size_mb"] for r in res_list)
        total_items = len(res_list)
        ok_items = sum(1 for r in res_list if r["missing"] == 0)
        
        if is_futures:
            avg_cov = sum(r["synth_pct"] for r in res_list) / total_items if total_items else 0.0
        else:
            present_key = "fetched" if "fetched" in res_list[0] else "present"
            total_key = "total_days" if "total_days" in res_list[0] else "total_months"
            total_possible = sum(r[total_key] for r in res_list)
            total_present = sum(r[present_key] for r in res_list)
            avg_cov = (total_present / total_possible * 100) if total_possible else 0.0
            
        return {"rows": rows, "size": sz, "ok": ok_items, "total": total_items, "cov": avg_cov}

    m_idx = calc_metrics(index_results)
    m_eq = calc_metrics(equity_results)
    m_fut = {"rows": 0, "size": 0.0, "ok": 0, "total": 0, "cov": 0.0}
    if fut_index_results or fut_equity_results:
        f_combined = fut_index_results + fut_equity_results
        m_fut = calc_metrics(f_combined, is_futures=True)

    g_rows = m_idx["rows"] + m_eq["rows"] + m_fut["rows"]
    g_size = m_idx["size"] + m_eq["size"] + m_fut["size"]
    g_ok = m_idx["ok"] + m_eq["ok"] + m_fut["ok"]
    g_tot = m_idx["total"] + m_eq["total"] + m_fut["total"]
    # Weight coverage by rows roughly, or simple average of the 3 if they exist. Actually, let's just do a simple average of non-zero coverages.
    covs = [c for c in (m_idx["cov"], m_eq["cov"], m_fut["cov"]) if c > 0]
    g_cov = sum(covs)/len(covs) if covs else 0.0

    # Draw KPI Table
    headers = ["Metric", "Index Options", "Equity Options", "Futures", "GRAND TOTAL"]
    r_num = 4
    for ci, h in enumerate(headers, 1):
        _hdr(ws, r_num, ci, h)
    
    metrics_data = [
        ("Total Rows", m_idx["rows"], m_eq["rows"], m_fut["rows"], g_rows),
        ("Data Size (MB)", m_idx["size"], m_eq["size"], m_fut["size"], g_size),
        ("Complete Files", f"{m_idx['ok']}/{m_idx['total']}", f"{m_eq['ok']}/{m_eq['total']}", f"{m_fut['ok']}/{m_fut['total']}", f"{g_ok}/{g_tot}"),
        ("Coverage %", m_idx["cov"]/100.0, m_eq["cov"]/100.0, m_fut["cov"]/100.0, g_cov/100.0)
    ]

    r_num += 1
    for row_data in metrics_data:
        label = row_data[0]
        _cell(ws, r_num, 1, label, fill=GREY, font=Font(bold=True))
        for ci, val in enumerate(row_data[1:], 2):
            fmt = "#,##0" if "Rows" in label else ("0.1" if "Size" in label else None)
            if "Coverage" in label:
                fmt = "0.0%"
            
            # Colour coding
            fill = None
            if "Complete" in label:
                # parse "ok/total"
                parts = str(val).split('/')
                if len(parts) == 2 and parts[1] != '0':
                    if parts[0] == parts[1]: fill = GREEN
                    elif parts[0] == '0': fill = RED
                    else: fill = YELLOW
            elif "Coverage" in label:
                v = float(val)
                if v >= 0.999: fill = GREEN
                elif v >= 0.5: fill = YELLOW
                elif v > 0: fill = RED

            _cell(ws, r_num, ci, val, fill=fill, align=RIGHT, number_format=fmt)
        r_num += 1

    _autofit(ws)

    # ── Helper for horizontal detail sheets ───────────────────
    def _create_horizontal_sheet(sheet_name, title, results_list, row_keys, id_col_name, cap_col=False, is_futures=False):
        ws_det = wb.create_sheet(sheet_name)
        ws_det.sheet_view.showGridLines = False

        # Build headers
        headers = [id_col_name]
        if cap_col: headers.append("Cap")
        
        for y in all_years: headers.append(str(y))
        
        if is_futures:
            headers.extend(["RollCal", "Synth%", "Total Rows", "Size MB"])
        else:
            headers.extend(["Greeks", "Total Rows", "Size MB"])

        for ci, h in enumerate(headers, 1):
            _hdr(ws_det, 1, ci, h)

        if not results_list:
            ws_det.merge_cells("A2:C2")
            _cell(ws_det, 2, 1, "(No data or disabled in config)")
            _autofit(ws_det)
            return

        # Group by identifier
        id_key = row_keys[0]
        grouped = {}
        for r in results_list:
            identifier = r[id_key]
            if identifier not in grouped:
                grouped[identifier] = []
            grouped[identifier].append(r)

        r_num = 2
        
        # Sort identifiers by data completeness descending, then alphabetically
        def get_sort_key(ident):
            items = grouped[ident]
            if is_futures:
                total_present = sum(item.get("present", 0) for item in items)
            else:
                total_present = sum(item.get("fetched", item.get("present", 0)) for item in items)
            return (-total_present, ident)

        for identifier in sorted(grouped.keys(), key=get_sort_key):
            items = grouped[identifier]
            lookup = {item["year"]: item for item in items}
            
            # Determine overall Greeks or RollCal and Synth
            total_rows = sum(item["total_rows"] for item in items)
            total_size = sum(item["total_size_mb"] for item in items)
            
            row_data = [identifier]
            if cap_col:
                row_data.append(items[0].get("cap", "—"))

            for y in all_years:
                item = lookup.get(y)
                if not item:
                    row_data.append("—")
                else:
                    if is_futures:
                        present = item["present"]
                        expected = item["expected_months"]
                    else:
                        present = item.get("fetched", item.get("present", 0))
                        expected = item.get("total_days", item.get("total_months", 0))
                    row_data.append(f"{present}/{expected}")

            if is_futures:
                has_rc = any(item.get("has_roll_cal", False) for item in items)
                synth_vals = [item["synth_pct"] for item in items]
                avg_synth = sum(synth_vals)/len(synth_vals) if synth_vals else 0.0
                row_data.extend(["✅" if has_rc else "❌", avg_synth/100.0, total_rows, total_size])
            else:
                has_greeks = any(item.get("greeks_status", {}).get("present", False) for item in items)
                row_data.extend(["✅" if has_greeks else "❌", total_rows, total_size])

            # Write row
            for ci, val in enumerate(row_data, 1):
                fmt = None
                fill = None
                align = LEFT if ci <= (2 if cap_col else 1) else RIGHT

                # Colour fractions
                if isinstance(val, str) and "/" in val and len(val.split("/")) == 2 and val.split("/")[0].isdigit():
                    p, e = val.split("/")
                    if e != "0":
                        if p == e: fill = GREEN
                        elif p == "0": fill = RED
                        else: fill = YELLOW

                # Formatting
                if headers[ci-1] == "Total Rows": fmt = "#,##0"
                if headers[ci-1] == "Size MB": fmt = "0.1"
                if headers[ci-1] == "Synth%": fmt = "0.0%"

                _cell(ws_det, r_num, ci, val, fill=fill, align=align, number_format=fmt)
            r_num += 1

        _autofit(ws_det)

    # Sheet 2: Index Options
    _create_horizontal_sheet("Index_Options", "INDEX OPTIONS", index_results, ["index"], "Index")
    
    # Sheet 3: Equity Options
    _create_horizontal_sheet("Equity_Options", "EQUITY OPTIONS", equity_results, ["stock"], "Stock", cap_col=True)

    # Sheet 4: Index Futures
    _create_horizontal_sheet("Index_Futures", "INDEX FUTURES", fut_index_results, ["index_key"], "Index", is_futures=True)

    # Sheet 5: Equity Futures
    _create_horizontal_sheet("Equity_Futures", "EQUITY FUTURES", fut_equity_results, ["stock"], "Stock", cap_col=True, is_futures=True)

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
