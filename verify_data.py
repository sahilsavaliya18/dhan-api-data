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
import glob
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
    HAS_FUTURES_CONFIG    = False
    ENABLE_INDEX_FUTURES  = False
    ENABLE_EQUITY_FUTURES = False
    FUTURES_CONFIG        = {"INDEX": {}, "EQUITY": {"cap_filter": ["LARGE_CAP"]}}

MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",     8: "AUGUST",
    9: "SEPTEMBER",10: "OCTOBER", 11: "NOVEMBER",12: "DECEMBER"
}
CAP_CATEGORIES  = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]
EQUITY_ROOT     = os.path.join(ROOT_DIR, "EQUITY")
FUTURES_ROOT    = os.path.join(ROOT_DIR, "FUTURES")

# ── Greek column names (must match add_greeks.py output) ─────
GREEK_COLS = ["call_DELTA", "call_GAMMA", "put_DELTA", "put_GAMMA"]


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
        schema = pq.read_schema(filepath)
        return all(c in schema.names for c in GREEK_COLS)
    except Exception:
        return False


def check_greeks(filepath):
    """
    Full Greeks status check for a single parquet file.
    Reads the entire file to compute per-column non-NaN coverage %.

    Returns:
        {
          "present"  : bool,
          "coverage" : {"call_DELTA": 94.2, ...} or None
        }
    """
    if not os.path.exists(filepath):
        return {"present": False, "coverage": None}
    try:
        df      = pd.read_parquet(filepath)
        present = all(c in df.columns for c in GREEK_COLS)
        if not present:
            return {"present": False, "coverage": None}
        n        = len(df)
        coverage = {
            c: round(df[c].notna().sum() / n * 100, 1) if n > 0 else 0.0
            for c in GREEK_COLS
        }
        return {"present": True, "coverage": coverage}
    except Exception:
        return {"present": False, "coverage": None}


# ═══════════════════════════════════════════════════════════════
#  INDEX VERIFICATION
# ═══════════════════════════════════════════════════════════════
def verify_index_year(index_key, year):
    index_name = INDEX_CONFIG[index_key]["name"]
    cal_path   = os.path.join(get_index_root(index_key), "METADATA", f"trading_days_{year}.csv")

    if not os.path.exists(cal_path):
        print(f"  ❌ Calendar not found for {index_name} {year}")
        return None

    calendar   = pd.read_csv(cal_path)
    total_days = len(calendar)
    fetched, missing = [], []
    total_rows, total_size_mb = 0, 0.0
    first_daily_file = None   # used for Greeks check

    for _, row in calendar.iterrows():
        d_str      = row["date"]
        month_name = row["month"]
        week_label = row["week"]
        week_path  = os.path.join(get_index_root(index_key), "RAW", str(year), month_name, week_label)
        daily_file = os.path.join(week_path, f"{index_name}_DAILY_{week_label}_{d_str}.parquet")

        if os.path.exists(daily_file):
            df  = pd.read_parquet(daily_file)
            sz  = os.path.getsize(daily_file) / (1024 * 1024)
            total_rows    += len(df)
            total_size_mb += sz
            fetched.append({"date": d_str, "rows": len(df),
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
                "days": len(grp), "rows": grp["rows"].sum(),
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
    g         = r["greeks_status"]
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
            print(f"\n  [Greeks detail — sampled from one daily file]")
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
    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df = xl.parse(cap)
        df.columns = [c.strip().lower() for c in df.columns]
        for _, row in df[df["stock_name"].notna()].iterrows():
            name = str(row["stock_name"]).strip().upper()
            if target_stock and name != target_stock.upper():
                continue
            result.append({"name": name, "cap": cap})
    return result


def verify_equity_stock_year(stock, year):
    year_dir = os.path.join(EQUITY_ROOT, stock["cap"], stock["name"], str(year))

    if not os.path.exists(year_dir):
        return None

    cal_path = os.path.join(EQUITY_ROOT, "METADATA", f"trading_days_{year}.csv")
    if not os.path.exists(cal_path):
        return None

    cal        = pd.read_csv(cal_path)
    months_all = sorted(cal["month_num"].unique())

    present  = []
    missing  = []
    total_rows, total_size_mb = 0, 0.0
    temp_counts = {}
    first_monthly_file = None  # used for Greeks check

    for m in months_all:
        month_name   = MONTHS[m]
        monthly_file = os.path.join(year_dir, f"{stock['name']}_M_{month_name}_{year}.parquet")
        temp_dir     = os.path.join(year_dir, "TEMP")

        if os.path.exists(monthly_file):
            try:
                df   = pd.read_parquet(monthly_file)
                sz   = os.path.getsize(monthly_file) / (1024 * 1024)
                total_rows    += len(df)
                total_size_mb += sz
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": len(df), "size_mb": round(sz, 3),
                    "status": "✅"
                })
                if first_monthly_file is None:
                    first_monthly_file = monthly_file
            except Exception:
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": 0, "size_mb": 0, "status": "⚠️ corrupt"
                })
        else:
            temp_count = 0
            if os.path.exists(temp_dir):
                temp_count = len([f for f in os.listdir(temp_dir)
                                  if f.startswith(f"{stock['name']}_TEMP_")
                                  and f.endswith(".parquet")])
            if temp_count > 0:
                temp_counts[month_name] = temp_count
                present.append({
                    "month": month_name, "month_num": m,
                    "rows": 0, "size_mb": 0,
                    "status": f"🔄 {temp_count} temp days"
                })
            else:
                missing.append(month_name)

    yearly_file = os.path.join(year_dir, f"{stock['name']}_YEARLY_{year}.parquet")
    has_yearly  = os.path.exists(yearly_file)
    yearly_mb   = os.path.getsize(yearly_file) / (1024*1024) if has_yearly else 0

    # ── Greeks: fast schema check on first available monthly file ─
    greeks_status = {"present": False, "coverage": None}
    if first_monthly_file:
        greeks_status["present"] = _has_greek_cols(first_monthly_file)

    return {
        "stock": stock["name"], "cap": stock["cap"], "year": year,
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
    yearly_tag  = f" | 📅 YEARLY {r['yearly_mb']:.1f}MB" if r["has_yearly"] else ""
    g           = r["greeks_status"]
    greek_tag   = "  [Greeks: ✅]" if g["present"] else "  [Greeks: ⚠️ not enriched]"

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
            print(f"\n  [Greeks detail — sampled from first monthly file]")
            for col, pct in gs["coverage"].items():
                bar = "✅" if pct >= 90 else ("⚠️ " if pct >= 50 else "❌")
                print(f"    {col:<15} : {pct:>5.1f}% valid  {bar}")
    elif show_greeks_detail and not g["present"]:
        print(f"\n  [Greeks] ⚠️  Not enriched — run: "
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
    idx_root   = os.path.join(FUTURES_ROOT, "INDEX", index_key)
    meta_dir   = os.path.join(idx_root, "METADATA")

    if not os.path.exists(idx_root):
        return None

    from setup_folders import get_trading_days
    trading_days    = get_trading_days(year)
    today           = date.today()
    # Only count past months — future months have no data by definition
    past_days       = [d for d in trading_days if d <= today]
    expected_months = sorted(set(d.month for d in past_days))

    if not expected_months:
        return None

    present  = []
    missing  = []
    total_rows, total_size_mb = 0, 0.0
    synth_valid_total = 0
    synth_total       = 0
    first_file        = None

    for m in expected_months:
        month_name = MONTHS[m]
        mf = os.path.join(idx_root, "RAW", str(year), month_name,
                          f"{index_key}_FUT_M_{month_name}_{year}.parquet")
        if os.path.exists(mf):
            try:
                df  = pd.read_parquet(mf)
                sz  = os.path.getsize(mf) / (1024 * 1024)
                sv  = df["synthetic_future"].notna().sum() if "synthetic_future" in df.columns else 0
                src = df["source"].iloc[0] if "source" in df.columns else "unknown"
                total_rows    += len(df)
                total_size_mb += sz
                synth_valid_total += sv
                synth_total       += len(df)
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
    has_roll_cal  = os.path.exists(roll_cal_path)
    nan_ratios    = 0
    if has_roll_cal:
        rc = pd.read_csv(roll_cal_path)
        nan_ratios = rc["ratio_adj_factor"].isna().sum() if "ratio_adj_factor" in rc.columns else 0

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
    roll   = "📋 ✅" if r["has_roll_cal"] else "📋 ❌ missing"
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


# ═══════════════════════════════════════════════════════════════
#  FUTURES VERIFICATION — EQUITY
# ═══════════════════════════════════════════════════════════════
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
    cap = _find_futures_equity_cap(stock_name)
    if cap is None:
        return None

    stock_dir = os.path.join(FUTURES_ROOT, "EQUITY", cap, stock_name)
    year_dir  = os.path.join(stock_dir, str(year))
    if not os.path.exists(year_dir):
        return None

    from setup_folders import get_trading_days
    trading_days    = get_trading_days(year)
    today           = date.today()
    past_days       = [d for d in trading_days if d <= today]
    expected_months = sorted(set(d.month for d in past_days))

    if not expected_months:
        return None

    present  = []
    missing  = []
    total_rows, total_size_mb = 0, 0.0
    synth_valid_total = 0
    synth_total       = 0

    for m in expected_months:
        month_name = MONTHS[m]
        mf = os.path.join(year_dir,
                          f"{stock_name}_FUT_M_{month_name}_{year}.parquet")
        if os.path.exists(mf):
            try:
                df  = pd.read_parquet(mf)
                sz  = os.path.getsize(mf) / (1024 * 1024)
                sv  = df["synthetic_future"].notna().sum() if "synthetic_future" in df.columns else 0
                src = df["source"].iloc[0] if "source" in df.columns else "unknown"
                total_rows    += len(df)
                total_size_mb += sz
                synth_valid_total += sv
                synth_total       += len(df)
                present.append({
                    "month": month_name, "rows": len(df),
                    "size_mb": round(sz, 3),
                    "synth_pct": round(sv / len(df) * 100, 1) if len(df) > 0 else 0.0,
                    "source": src, "status": "✅",
                })
            except Exception as e:
                present.append({
                    "month": month_name, "rows": 0, "size_mb": 0,
                    "synth_pct": 0.0, "source": "error",
                    "status": f"⚠️  corrupt",
                })
        else:
            missing.append(month_name)

    roll_cal_path = os.path.join(stock_dir, f"roll_calendar_{year}.csv")
    has_roll_cal  = os.path.exists(roll_cal_path)
    nan_ratios    = 0
    if has_roll_cal:
        rc = pd.read_csv(roll_cal_path)
        nan_ratios = rc["ratio_adj_factor"].isna().sum() if "ratio_adj_factor" in rc.columns else 0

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
    roll   = "📋 ✅" if r["has_roll_cal"] else "📋 ❌ missing"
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
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    print("=" * 75)
    print("  DATA VERIFICATION — OPTIONS (INDEX + EQUITY) + FUTURES")
    print("=" * 75)

    args               = sys.argv[1:]
    years_to_check     = FETCH_YEARS
    futures_only       = "futures" in args
    equity_only        = "equity"  in args and not futures_only
    index_only         = "index"   in args and not futures_only
    show_greeks_detail = "--greeks" in args
    target_stock       = None

    for arg in args:
        if arg.isdigit():
            years_to_check = [int(arg)]
        elif arg.upper() not in ("EQUITY", "INDEX", "FUTURES") and not arg.isdigit() and arg not in ("--greeks",):
            target_stock = arg.upper()

    if show_greeks_detail:
        print("  [--greeks mode: full Greek column coverage will be shown]\n")

    # ── INDEX OPTIONS SECTION ─────────────────────────────────
    if not equity_only and not futures_only:
        print(f"\n{'═'*75}")
        print("  INDEX OPTIONS DATA")
        print(f"{'═'*75}")

        index_reports = []
        grand = {"days": 0, "fetched": 0, "rows": 0, "size": 0.0}

        indices = []
        if ENABLE_NIFTY:  indices.append("NIFTY")
        if ENABLE_SENSEX: indices.append("SENSEX")

        for index_key in indices:
            for year in years_to_check:
                r = verify_index_year(index_key, year)
                if r is None:
                    continue
                index_reports.append(r)
                print_index_year_report(r, verbose=True,
                                        show_greeks_detail=show_greeks_detail)
                grand["days"]    += r["total_days"]
                grand["fetched"] += r["fetched"]
                grand["rows"]    += r["total_rows"]
                grand["size"]    += r["total_size_mb"]

        if len(index_reports) > 1:
            print(f"\n{'─'*75}")
            print(f"  {'Index-Year':<16} {'Days':>8} {'Fetched':>8} {'Missing':>8} "
                  f"{'Rows':>12} {'MB':>8} {'Greeks':>8}")
            print(f"  {'─'*75}")
            for r in index_reports:
                g_flag = "✅" if r["greeks_status"]["present"] else "⚠️"
                print(f"  {r['index']+' '+str(r['year']):<16} {r['total_days']:>8} "
                      f"{r['fetched']:>8} {r['missing']:>8} "
                      f"{r['total_rows']:>12,} {r['total_size_mb']:>7.1f}  {g_flag}")
            print(f"  {'─'*75}")
            print(f"  {'TOTAL':<16} {grand['days']:>8} {grand['fetched']:>8} "
                  f"{grand['days']-grand['fetched']:>8} "
                  f"{grand['rows']:>12,} {grand['size']:>7.1f}")

    # ── EQUITY OPTIONS SECTION ────────────────────────────────
    if not index_only and not futures_only and ENABLE_EQUITY:
        print(f"\n{'═'*75}")
        print("  EQUITY OPTIONS DATA")
        print(f"{'═'*75}")

        stocks = load_equity_stock_list(target_stock)
        if not stocks:
            print("  ⚠️  No stocks found. Check stocks.xlsx.")
        else:
            equity_grand = {
                "total_stock_years": 0, "complete": 0,
                "partial": 0, "missing": 0,
                "rows": 0, "size": 0.0,
                "greeks_ok": 0, "greeks_missing": 0,
            }
            for stock in stocks:
                for year in years_to_check:
                    r = verify_equity_stock_year(stock, year)
                    if r is None:
                        continue
                    print_equity_report(r,
                                        verbose=(target_stock is not None),
                                        show_greeks_detail=show_greeks_detail)
                    equity_grand["total_stock_years"] += 1
                    equity_grand["rows"]   += r["total_rows"]
                    equity_grand["size"]   += r["total_size_mb"]
                    if r["missing"] == 0:
                        equity_grand["complete"] += 1
                    elif r["present"] > 0:
                        equity_grand["partial"]  += 1
                    else:
                        equity_grand["missing"]  += 1
                    if r["greeks_status"]["present"]:
                        equity_grand["greeks_ok"] += 1
                    else:
                        equity_grand["greeks_missing"] += 1

            if equity_grand["total_stock_years"] > 0:
                print(f"\n{'─'*75}")
                print(f"  EQUITY OPTIONS GRAND TOTAL")
                print(f"{'─'*75}")
                print(f"  Stock-Years checked : {equity_grand['total_stock_years']}")
                print(f"  ✅ Fully complete   : {equity_grand['complete']}")
                print(f"  🔄 Partial          : {equity_grand['partial']}")
                print(f"  ❌ Not started      : {equity_grand['missing']}")
                print(f"  Total rows          : {equity_grand['rows']:,}")
                print(f"  Total size          : {equity_grand['size']:.1f} MB")
                print(f"  Greeks enriched     : {equity_grand['greeks_ok']} / "
                      f"{equity_grand['total_stock_years']}  "
                      f"{'✅' if equity_grand['greeks_missing'] == 0 else '⚠️ run add_greeks.py'}")

    # ── INDEX FUTURES SECTION ─────────────────────────────────
    # Show when: futures_only, or no section filter at all,
    # or index_only (index options + index futures together)
    show_idx_futures = futures_only or (not equity_only and not index_only) or index_only

    if show_idx_futures and HAS_FUTURES_CONFIG and ENABLE_INDEX_FUTURES:
        fut_idx_dir_exists = os.path.exists(os.path.join(FUTURES_ROOT, "INDEX"))
        if fut_idx_dir_exists:
            print(f"\n{'═'*75}")
            print("  INDEX FUTURES DATA  (synthetic_future from options ATM)")
            print(f"{'═'*75}")

            fut_idx_reports = []
            fut_grand = {"months": 0, "present": 0, "rows": 0, "size": 0.0}

            for index_key in FUTURES_CONFIG["INDEX"].keys():
                for year in years_to_check:
                    r = verify_futures_index_year(index_key, year)
                    if r is None:
                        continue
                    fut_idx_reports.append(r)
                    # verbose monthly breakdown only for single-year queries
                    print_futures_index_report(r, verbose=(len(years_to_check) == 1))
                    fut_grand["months"]  += r["expected_months"]
                    fut_grand["present"] += r["present"]
                    fut_grand["rows"]    += r["total_rows"]
                    fut_grand["size"]    += r["total_size_mb"]

            if not fut_idx_reports:
                print("  ⚠️  No index futures data found. Run: python fetch_futures.py index")
            elif len(fut_idx_reports) > 1:
                print(f"\n{'─'*75}")
                print(f"  {'Instrument-Year':<22} {'Months':>8} "
                      f"{'Rows':>12} {'MB':>8} {'Synth%':>8} {'RollCal':>8}")
                print(f"  {'─'*65}")
                for r in fut_idx_reports:
                    rc_flag = "✅" if r["has_roll_cal"] else "❌"
                    label   = f"{r['index_key']} FUT {r['year']}"
                    print(f"  {label:<22} {r['present']:>4}/{r['expected_months']:<3} "
                          f"{r['total_rows']:>12,} {r['total_size_mb']:>7.1f} "
                          f"{r['synth_pct']:>7.1f}%  {rc_flag}")
                print(f"  {'─'*65}")
                print(f"  {'TOTAL':<22} {fut_grand['present']:>4}/{fut_grand['months']:<3} "
                      f"{fut_grand['rows']:>12,} {fut_grand['size']:>7.1f}")

    # ── EQUITY FUTURES SECTION ────────────────────────────────
    show_eq_futures = futures_only or (not equity_only and not index_only) or equity_only

    if show_eq_futures and HAS_FUTURES_CONFIG and ENABLE_EQUITY_FUTURES:
        fut_eq_dir_exists = os.path.exists(os.path.join(FUTURES_ROOT, "EQUITY"))
        if fut_eq_dir_exists:
            print(f"\n{'═'*75}")
            print("  EQUITY FUTURES DATA  (synthetic_future from options ATM)")
            print(f"{'═'*75}")

            # Build stock list: from stocks.xlsx if available, else scan folder
            stocks = load_equity_stock_list(target_stock)
            if not stocks:
                for cap in FUTURES_CONFIG["EQUITY"]["cap_filter"]:
                    cap_dir = os.path.join(FUTURES_ROOT, "EQUITY", cap)
                    if os.path.exists(cap_dir):
                        for s in sorted(os.listdir(cap_dir)):
                            if os.path.isdir(os.path.join(cap_dir, s)):
                                stocks.append({"name": s, "cap": cap})

            if not stocks:
                print("  ⚠️  No equity futures data found. Run: python fetch_futures.py equity")
            else:
                fut_eq_grand = {
                    "total": 0, "complete": 0, "partial": 0,
                    "rows": 0, "size": 0.0,
                }
                fut_eq_reports = []

                for stock in stocks:
                    for year in years_to_check:
                        r = verify_futures_equity_stock_year(stock["name"], year)
                        if r is None:
                            continue
                        fut_eq_reports.append(r)
                        print_futures_equity_report(
                            r, verbose=(target_stock is not None))
                        fut_eq_grand["total"] += 1
                        fut_eq_grand["rows"]  += r["total_rows"]
                        fut_eq_grand["size"]  += r["total_size_mb"]
                        if r["missing"] == 0:
                            fut_eq_grand["complete"] += 1
                        elif r["present"] > 0:
                            fut_eq_grand["partial"] += 1

                if not fut_eq_reports:
                    print("  ⚠️  No equity futures data found. Run: python fetch_futures.py equity")
                elif fut_eq_grand["total"] > 0:
                    print(f"\n{'─'*75}")
                    print(f"  EQUITY FUTURES GRAND TOTAL")
                    print(f"{'─'*75}")
                    print(f"  Stock-Years checked : {fut_eq_grand['total']}")
                    print(f"  ✅ Fully complete   : {fut_eq_grand['complete']}")
                    print(f"  🔄 Partial          : {fut_eq_grand['partial']}")
                    print(f"  ❌ Not started      : "
                          f"{fut_eq_grand['total'] - fut_eq_grand['complete'] - fut_eq_grand['partial']}")
                    print(f"  Total rows          : {fut_eq_grand['rows']:,}")
                    print(f"  Total size          : {fut_eq_grand['size']:.1f} MB")

    print(f"\n{'='*75}")
    print("  Verification Complete")
    print(f"{'='*75}\n")