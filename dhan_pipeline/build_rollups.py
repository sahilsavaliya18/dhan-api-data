# ============================================================
#  build_rollups.py
#  Builds rollup parquets for INDEX and EQUITY
#
#  INDEX   → Monthly  : NIFTY_M_APRIL_2025.parquet
#           → Weekly   : NIFTY_WEEK1_APRIL_2025.parquet
#
#  EQUITY  → Yearly   : RELIANCE_YEARLY_2021.parquet
#             (monthly files are built by fetch_equity.py automatically)
#
#  ┌─────────────────────────────────────────────────────────┐
#  │  PIPELINE ORDER (run in this sequence):                 │
#  │  1. setup_folders.py  → folders & calendars             │
#  │  2. fetch_index.py    → NIFTY/SENSEX daily data         │
#  │     fetch_equity.py   → equity monthly data             │
#  │  3. add_greeks.py     → enriches parquets with Greeks   │
#  │  4. build_rollups.py  ← YOU ARE HERE                    │
#  │                                                         │
#  │  ⚠️  GREEKS NOTE:                                       
#  │  If you ran add_greeks.py BEFORE this script, rollups   │
#  │  built here will still contain Greeks because:          │
#  │    - Index monthly = merged from Greeks-enriched daily  │
#  │    - Equity yearly = merged from Greeks-enriched monthly│
#  │  If you run this script BEFORE add_greeks.py, rollups   │
#  │  won't have Greeks until add_greeks.py processes them.  │
#  │  Use --skip-if-greeks to protect already-enriched files.│
#  └─────────────────────────────────────────────────────────┘
#
#  Usage:
#    python build_rollups.py                        → all index rollups, all years
#    python build_rollups.py 2025                   → all index rollups, 2025 only
#    python build_rollups.py 2025 monthly           → index monthly only
#    python build_rollups.py 2025 weekly            → index weekly only
#    python build_rollups.py 2025 yearly equity     → equity yearly for 2025
#    python build_rollups.py equity                 → all equity yearly, all years
#    python build_rollups.py 2021 yearly RELIANCE   → yearly for one stock
#    python build_rollups.py --skip-if-greeks       → skip files that already have Greeks
# ============================================================

import os
import sys
import pandas as pd
import pyarrow.parquet as pq
from dhan_pipeline.config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, STOCKS_EXCEL_PATH
)

MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",     8: "AUGUST",
    9: "SEPTEMBER",10: "OCTOBER", 11: "NOVEMBER",12: "DECEMBER"
}
CAP_CATEGORIES = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]
EQUITY_ROOT    = os.path.join(ROOT_DIR, "EQUITY")

# ── Greek column names (must match add_greeks.py output) ─────
GREEK_COLS = ["call_DELTA", "call_GAMMA", "put_DELTA", "put_GAMMA"]


def get_index_root(index_key):
    return os.path.join(ROOT_DIR, INDEX_CONFIG[index_key]["name"])


# ═══════════════════════════════════════════════════════════════
#  GREEKS HELPER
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


# ═══════════════════════════════════════════════════════════════
#  INDEX — MONTHLY ROLLUP
# ═══════════════════════════════════════════════════════════════
def load_calendar(index_key, year):
    cal_path = os.path.join(get_index_root(index_key), "METADATA", f"trading_days_{year}.csv")
    if not os.path.exists(cal_path):
        print(f"❌ Calendar not found for {index_key} {year}")
        return None
    cal = pd.read_csv(cal_path)
    return [pd.to_datetime(d).date() for d in cal["date"]]


def build_monthly(index_key, year, month_from=1, month_to=12, skip_if_greeks=False):
    index_name   = INDEX_CONFIG[index_key]["name"]
    trading_days = load_calendar(index_key, year)
    if not trading_days:
        return

    by_month = {}
    for d in trading_days:
        by_month.setdefault(d.month, []).append(d)

    print(f"\n📦 Building MONTHLY rollups for {index_name} {year}")

    for month_num in sorted(m for m in by_month if month_from <= m <= month_to):
        month_name = MONTHS[month_num]
        month_dir  = os.path.join(get_index_root(index_key), "RAW", str(year), month_name)
        out_file   = os.path.join(month_dir, f"{index_name}_M_{month_name}_{year}.parquet")

        # ── Skip-if-greeks guard ──────────────────────────────
        if skip_if_greeks and os.path.exists(out_file) and _has_greek_cols(out_file):
            print(f"  ⏭️  {index_name}_M_{month_name}_{year}.parquet — skipped "
                  f"(Greeks already present, --skip-if-greeks active)")
            continue

        valid_paths = []
        for d in by_month[month_num]:
            week_label = f"WEEK{(d.day-1)//7 + 1}"
            daily_path = os.path.join(month_dir, week_label,
                                      f"{index_name}_DAILY_{week_label}_{d.strftime('%Y-%m-%d')}.parquet")
            if os.path.exists(daily_path):
                valid_paths.append(daily_path)

        if not valid_paths:
            print(f"  ⚠️  No data for {month_name} {year}")
            continue

        # Batch read: PyArrow reads all files with parallel I/O in one call
        table = pq.read_table(valid_paths)
        df = table.to_pandas()
        df = df.sort_values(["datetime","strike_offset"]).reset_index(drop=True)
        os.makedirs(month_dir, exist_ok=True)
        df.to_parquet(out_file, index=False, engine="pyarrow", compression="snappy")

        n_days     = len(valid_paths)
        size_mb    = os.path.getsize(out_file) / (1024 * 1024)
        has_greeks = _has_greek_cols(out_file)
        greek_note = "  [Greeks: ✅]" if has_greeks else "  [Greeks: ⚠️ — run add_greeks.py]"

        print(f"  ✅ {index_name}_M_{month_name}_{year}.parquet | "
              f"{n_days} days | {len(df):,} rows | {size_mb:.1f} MB{greek_note}")


# ═══════════════════════════════════════════════════════════════
#  INDEX — WEEKLY ROLLUP
# ═══════════════════════════════════════════════════════════════
def build_weekly(index_key, year, skip_if_greeks=False):
    index_name = INDEX_CONFIG[index_key]["name"]
    raw_root   = os.path.join(get_index_root(index_key), "RAW", str(year))
    print(f"\n📦 Building WEEKLY rollups for {index_name} {year}")

    for month_name in MONTHS.values():
        month_path = os.path.join(raw_root, month_name)
        if not os.path.exists(month_path):
            continue
        for week_name in sorted(os.listdir(month_path)):
            if not week_name.startswith("WEEK"):
                continue
            week_path = os.path.join(month_path, week_name)
            out_file  = os.path.join(week_path, f"{index_name}_{week_name}_{month_name}_{year}.parquet")

            # ── Skip-if-greeks guard ──────────────────────────
            if skip_if_greeks and os.path.exists(out_file) and _has_greek_cols(out_file):
                print(f"  ⏭️  {os.path.basename(out_file)} — skipped "
                      f"(Greeks already present, --skip-if-greeks active)")
                continue

            daily_files = [
                os.path.join(week_path, f)
                for f in os.listdir(week_path)
                if f.startswith(f"{index_name}_DAILY_{week_name}_") and f.endswith(".parquet")
            ]
            if not daily_files:
                continue

            # Batch read: PyArrow reads all files with parallel I/O
            table = pq.read_table(daily_files)
            df = table.to_pandas()
            df = df.sort_values(["datetime","strike_offset"]).reset_index(drop=True)
            df.to_parquet(out_file, index=False, engine="pyarrow", compression="snappy")

            size_mb    = os.path.getsize(out_file) / (1024 * 1024)
            has_greeks = _has_greek_cols(out_file)
            greek_note = "  [Greeks: ✅]" if has_greeks else "  [Greeks: ⚠️ — run add_greeks.py]"

            print(f"  ✅ {os.path.basename(out_file)} | "
                  f"{len(df):,} rows | {size_mb:.1f} MB{greek_note}")


# ═══════════════════════════════════════════════════════════════
#  EQUITY — YEARLY ROLLUP
# ═══════════════════════════════════════════════════════════════
def load_equity_stock_list(target_stock=None):
    """Returns list of dicts: [{name, cap}]"""
    if not os.path.exists(STOCKS_EXCEL_PATH):
        print(f"⚠️  stocks.xlsx not found: {STOCKS_EXCEL_PATH}")
        return []
    xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
    result = []
    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [c.strip().lower() for c in df.columns]
        for row in df[df["stock_name"].notna()].itertuples(index=False):
            name = str(getattr(row, "stock_name", "")).strip().upper()
            if target_stock and name != target_stock.upper():
                continue
            result.append({"name": name, "cap": cap})
    return result


def build_equity_yearly(year, target_stock=None, skip_if_greeks=False):
    """
    Merge all monthly parquets for the given year into yearly files.
    Processes all stocks unless target_stock is specified.
    """
    print(f"\n📦 Building EQUITY YEARLY rollup for {year}")
    stocks  = load_equity_stock_list(target_stock)
    built   = 0
    skipped = 0

    for stock in stocks:
        year_dir    = os.path.join(EQUITY_ROOT, stock["cap"], stock["name"], str(year))
        yearly_file = os.path.join(year_dir, f"{stock['name']}_YEARLY_{year}.parquet")

        if not os.path.exists(year_dir):
            skipped += 1
            continue

        # ── Skip-if-greeks guard ──────────────────────────────
        if skip_if_greeks and os.path.exists(yearly_file) and _has_greek_cols(yearly_file):
            print(f"  ⏭️  {stock['name']}_YEARLY_{year}.parquet — skipped "
                  f"(Greeks already present, --skip-if-greeks active)")
            skipped += 1
            continue

        monthly_paths = []
        for m in range(1, 13):
            month_name = MONTHS[m]
            mf = os.path.join(year_dir, f"{stock['name']}_M_{month_name}_{year}.parquet")
            if os.path.exists(mf):
                monthly_paths.append(mf)

        if not monthly_paths:
            print(f"  ⚠️  {stock['name']} {year}: no monthly files found — skipped")
            skipped += 1
            continue

        try:
            # Batch read: PyArrow reads all monthly files with parallel I/O
            table = pq.read_table(monthly_paths)
            df = table.to_pandas()
        except Exception as e:
            print(f"  ⚠️  Could not read monthly files for {stock['name']} {year}: {e}")
            skipped += 1
            continue

        df = df.sort_values(["datetime","strike_offset"]).reset_index(drop=True)
        df.to_parquet(yearly_file, index=False, engine="pyarrow", compression="snappy")

        size_mb    = os.path.getsize(yearly_file) / (1024 * 1024)
        has_greeks = _has_greek_cols(yearly_file)
        greek_note = "  [Greeks: ✅]" if has_greeks else "  [Greeks: ⚠️ — run add_greeks.py]"

        print(f"  ✅ {stock['name']}_YEARLY_{year}.parquet | "
              f"{len(monthly_paths)} months | {len(df):,} rows | {size_mb:.1f} MB{greek_note}")
        built += 1

    print(f"\n  EQUITY {year} → Built: {built} | Skipped: {skipped}")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    print("=" * 75)
    print("  BUILD ROLLUPS")
    print("=" * 75)

    args            = sys.argv[1:]
    years           = FETCH_YEARS
    build_type      = "both"
    equity_mode     = False
    target_stock    = None
    skip_if_greeks  = "--skip-if-greeks" in args

    if skip_if_greeks:
        print("  [--skip-if-greeks active: files with existing Greeks will be skipped]\n")

    # Parse args (excluding flags)
    clean_args = [a for a in args if not a.startswith("--")]

    for arg in clean_args:
        if arg.isdigit():
            years = [int(arg)]
        elif arg.lower() in ("monthly", "weekly", "both"):
            build_type = arg.lower()
        elif arg.lower() == "equity":
            equity_mode = True
        elif arg.lower() == "yearly":
            build_type = "yearly"
        elif arg.lower() not in ("monthly", "weekly", "both", "equity", "yearly") and not arg.isdigit():
            target_stock = arg.upper()

    # ── Index rollups ─────────────────────────────────────────
    if not equity_mode:
        for index_key in ["NIFTY", "SENSEX"]:
            if (index_key == "NIFTY" and not ENABLE_NIFTY) or \
               (index_key == "SENSEX" and not ENABLE_SENSEX):
                continue
            for year in years:
                if build_type in ("both", "monthly"):
                    build_monthly(index_key, year, skip_if_greeks=skip_if_greeks)
                if build_type in ("both", "weekly"):
                    build_weekly(index_key, year, skip_if_greeks=skip_if_greeks)

    # ── Equity rollups ────────────────────────────────────────
    if equity_mode or build_type == "yearly":
        if ENABLE_EQUITY or equity_mode:
            for year in years:
                build_equity_yearly(year, target_stock,
                                    skip_if_greeks=skip_if_greeks)

    print("\n" + "="*75)
    print("  ROLLUPS BUILD COMPLETE")
    print("="*75)
    print("\n  ⚠️  GREEKS REMINDER:")
    print("  If add_greeks.py has NOT been run yet, new rollups will not have")
    print("  Greek columns. Run: python add_greeks.py  to enrich them.")
    print("  If add_greeks.py WAS already run, rollups built from enriched source")
    print("  files (daily for index, monthly for equity) already carry Greeks.\n")
    print("Usage examples:")
    print("  python build_rollups.py                        → index monthly+weekly, all years")
    print("  python build_rollups.py 2025                   → index, 2025 only")
    print("  python build_rollups.py 2025 monthly           → index monthly only")
    print("  python build_rollups.py equity                 → equity yearly, all years")
    print("  python build_rollups.py 2021 yearly equity     → equity yearly, 2021 only")
    print("  python build_rollups.py 2021 yearly RELIANCE   → RELIANCE yearly, 2021 only")
    print("  python build_rollups.py --skip-if-greeks       → skip files that already have Greeks")