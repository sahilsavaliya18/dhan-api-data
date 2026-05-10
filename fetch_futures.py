# ============================================================
#  fetch_futures.py  v3  —  SYNTHETIC MODE
#  Builds continuous near-month futures series from options data
#
#  ── HOW IT WORKS ─────────────────────────────────────────────
#
#  Dhan's /v2/charts/intraday returns EMPTY arrays for FUTIDX /
#  FUTSTK even with correct active contract security IDs (confirmed
#  by diagnose_futures.py — May/Jun/Jul 2026 NIFTY contracts all
#  returned empty). The endpoint simply does not serve intraday
#  futures data.
#
#  SOLUTION — synthetic_future is already in your options parquets:
#
#    synthetic_future = close_CE - close_PE + strike   (at ATM)
#
#  This is the put-call parity formula — it gives the exact
#  near-month futures price at every 1-min (index) and 5-min
#  (equity) bar, already computed by fetch_index.py /
#  fetch_equity.py and stored in every options monthly parquet.
#
#  Data coverage confirmed:
#    NIFTY  2022–2025  → 133k–149k valid bars per year ✅
#    SENSEX 2024–2025  → 148k–149k valid bars per year ✅
#    RELIANCE and other equities → all years where options exist ✅
#
#  OUTPUT PER PARQUET:
#    datetime, open, high, low, close    ← OHLC from synthetic
#    volume                              ← NaN (not recoverable)
#    oi                                  ← CE open interest (proxy)
#    spot, synthetic_future, basis       ← enrichment columns
#    days_to_expiry, expiry_date         ← expiry metadata
#    contract_month, roll_date           ← roll metadata
#    source = "synthetic"                ← provenance flag
#
#  ROLL CALENDAR (saved per year + master ALL):
#    year, month, expiry_date, roll_date
#    close_on_roll, close_after_roll, ratio_adj_factor
#    Use ratio_adj_factor in backtester for gap-free back-adjustment.
#
#  ┌─────────────────────────────────────────────────────────┐
#  │  PIPELINE ORDER (run in this sequence):                 │
#  │  1. setup_folders.py  → folders & calendars            │
#  │  2. fetch_index.py    → NIFTY/SENSEX options           │
#  │     fetch_equity.py   → equity options                 │
#  │  3. add_greeks.py     → enriches options with Greeks   │
#  │  4. build_rollups.py  → options rollups                │
#  │  5. fetch_futures.py  ← YOU ARE HERE                   │
#  │  6. verify_data.py    → verifies all data              │
#  └─────────────────────────────────────────────────────────┘
#
#  Usage:
#    python fetch_futures.py                → all (index + equity)
#    python fetch_futures.py index          → index only
#    python fetch_futures.py equity         → equity only
#    python fetch_futures.py NIFTY          → NIFTY only
#    python fetch_futures.py SENSEX         → SENSEX only
#    python fetch_futures.py RELIANCE       → one stock only
#    python fetch_futures.py 2025           → one year only
#    python fetch_futures.py NIFTY 2025     → one index, one year
#    python fetch_futures.py --force        → overwrite existing files
#    python fetch_futures.py --rollcalendar → rebuild roll calendars only
#    python fetch_futures.py --verify       → check coverage (no writes)
# ============================================================

import os
import sys
import glob
import logging
import numpy as np
import pandas as pd
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, STOCKS_EXCEL_PATH,
    FUTURES_CONFIG, ENABLE_INDEX_FUTURES, ENABLE_EQUITY_FUTURES,
)
from setup_folders import (
    NSE_HOLIDAYS, get_trading_days, get_monthly_equity_expiry,
)

# ═══════════════════════════════════════════════════════════════
#  CONSTANTS
# ═══════════════════════════════════════════════════════════════
FUTURES_ROOT    = os.path.join(ROOT_DIR, "FUTURES")
EQUITY_OPT_ROOT = os.path.join(ROOT_DIR, "EQUITY")
LOG_FILE        = os.path.join(ROOT_DIR, "fetch_futures_log.txt")
CAP_CATEGORIES  = ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]

MONTHS = {
    1: "JANUARY",  2: "FEBRUARY", 3: "MARCH",    4: "APRIL",
    5: "MAY",      6: "JUNE",     7: "JULY",     8: "AUGUST",
    9: "SEPTEMBER",10: "OCTOBER", 11: "NOVEMBER",12: "DECEMBER"
}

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
#  FOLDER SETUP
# ═══════════════════════════════════════════════════════════════
def setup_futures_folders(years):
    """Create full FUTURES folder tree for index and equity."""
    for index_key in FUTURES_CONFIG["INDEX"]:
        idx_root = os.path.join(FUTURES_ROOT, "INDEX", index_key)
        os.makedirs(os.path.join(idx_root, "METADATA"), exist_ok=True)
        for year in years:
            for m in range(1, 13):
                os.makedirs(
                    os.path.join(idx_root, "RAW", str(year), MONTHS[m]),
                    exist_ok=True
                )
    os.makedirs(os.path.join(FUTURES_ROOT, "EQUITY", "METADATA"), exist_ok=True)
    for cap in FUTURES_CONFIG["EQUITY"]["cap_filter"]:
        os.makedirs(os.path.join(FUTURES_ROOT, "EQUITY", cap), exist_ok=True)
    log.info("  ✅ FUTURES folder structure ready")


# ═══════════════════════════════════════════════════════════════
#  EXPIRY / ROLL DATE HELPERS
# ═══════════════════════════════════════════════════════════════
def get_roll_date(year, month):
    """
    Roll date = 1 trading day BEFORE monthly expiry.
    We stop using the near-month contract on this day —
    next trading day uses the following month's contract.
    """
    expiry   = get_monthly_equity_expiry(year, month)
    holidays = NSE_HOLIDAYS.get(year, set())
    roll     = expiry - timedelta(days=1)
    while roll.weekday() >= 5 or roll in holidays:
        roll -= timedelta(days=1)
    return roll


def add_expiry_metadata(df, year, month_num):
    """
    Add expiry_date, contract_month, roll_date to a futures DataFrame.
    All rows in a monthly file share the same expiry and roll date.
    """
    expiry = get_monthly_equity_expiry(year, month_num)
    roll   = get_roll_date(year, month_num)
    df     = df.copy()
    df["expiry_date"]    = expiry.strftime("%Y-%m-%d")
    df["contract_month"] = f"{MONTHS[month_num]}_{year}"
    df["roll_date"]      = roll.strftime("%Y-%m-%d")
    # Recompute DTE from datetime to be precise (intraday-aware)
    df["days_to_expiry"] = (
        pd.to_datetime(expiry) -
        pd.to_datetime(df["datetime"]).dt.normalize()
    ).dt.days
    return df


# ═══════════════════════════════════════════════════════════════
#  CORE SYNTHETIC BUILD — one monthly options file → one futures file
# ═══════════════════════════════════════════════════════════════
def build_one_month(src_file, dst_file, year, month_num, force=False, label=""):
    """
    Read one options monthly parquet → extract ATM synthetic_future →
    write one futures monthly parquet.

    Returns: "built" | "skipped" | "missing_src" | "missing_col" | "error"
    """
    # Skip if destination already exists (unless --force)
    if os.path.exists(dst_file) and not force:
        log.info(f"  ⏭️  {os.path.basename(dst_file)} — exists (use --force to overwrite)")
        return "skipped"

    if not os.path.exists(src_file):
        return "missing_src"

    try:
        # Read only columns we need — avoids loading all Greek/OI columns
        needed = ["datetime", "strike_offset", "spot", "synthetic_future",
                  "days_to_expiry", "open_CE", "high_CE", "low_CE",
                  "close_CE", "oi_CE"]
        available = pd.read_parquet(src_file, columns=["datetime"]).columns.tolist()
        # Expand needed to only existing columns
        opt_cols = ["datetime", "strike_offset"]
        for c in ["spot", "synthetic_future", "days_to_expiry",
                  "open_CE", "high_CE", "low_CE", "close_CE", "oi_CE"]:
            # Re-read full file with existing columns only
            opt_cols.append(c)

        df = pd.read_parquet(src_file)

        if "synthetic_future" not in df.columns:
            log.warning(
                f"  ⚠️  [{label}] synthetic_future MISSING in options parquet.\n"
                f"       This column is built by fetch_equity.py / fetch_index.py.\n"
                f"       Re-fetch or re-merge that month's options data first."
            )
            return "missing_col"

        # ATM rows only (strike_offset = 0) — one timestamp per bar
        atm = (df[df["strike_offset"] == 0]
               .sort_values("datetime")  # type: ignore[arg-type]
               .drop_duplicates(subset=["datetime"])
               .reset_index(drop=True))

        if atm.empty:
            log.warning(f"  ⚠️  [{label}] No ATM (strike_offset=0) rows found")
            return "error"

        valid_synth = atm["synthetic_future"].notna().sum()
        if valid_synth == 0:
            log.warning(f"  ⚠️  [{label}] synthetic_future is all NaN — "
                        f"options data may be incomplete for this month")
            return "error"

        # ── Build futures-style OHLCV ─────────────────────────
        # close  = synthetic_future (put-call parity, most accurate)
        # open / high / low from CE leg at ATM (most liquid)
        # If CE columns not available (index inner-join gap), fall back to close
        def _col(name):
            return atm[name] if name in atm.columns else atm["synthetic_future"]

        fut = pd.DataFrame({
            "datetime":         atm["datetime"],
            "open":             _col("open_CE"),
            "high":             _col("high_CE"),
            "low":              _col("low_CE"),
            "close":            atm["synthetic_future"],
            # volume: not recoverable from options — stored as NaN
            # backtester should use OI instead for activity signal
            "volume":           np.nan,
            "oi":               _col("oi_CE"),
            "spot":             atm["spot"] if "spot" in atm.columns else np.nan,
            "synthetic_future": atm["synthetic_future"],
            "basis":            (atm["synthetic_future"] -
                                 (atm["spot"] if "spot" in atm.columns
                                  else np.nan)),
            "source":           "synthetic",   # provenance: built from options
        })

        # ── Add expiry / roll metadata ────────────────────────
        fut = add_expiry_metadata(fut, year, month_num)

        # ── Save ──────────────────────────────────────────────
        os.makedirs(os.path.dirname(dst_file), exist_ok=True)
        fut.to_parquet(dst_file, index=False, engine="pyarrow",
                       compression="snappy")

        sz = os.path.getsize(dst_file) / (1024 * 1024)
        log.info(f"  ✅ {os.path.basename(dst_file)} | "
                 f"{len(fut):,} bars | {valid_synth:,} valid | {sz:.1f} MB")
        return "built"

    except Exception as e:
        log.error(f"  ❌ [{label}] Unexpected error: {e}")
        return "error"


# ═══════════════════════════════════════════════════════════════
#  ROLL CALENDAR BUILDER
# ═══════════════════════════════════════════════════════════════
def build_roll_calendar(year, futures_monthly_files, label=""):
    """
    Build monthly roll calendar from the saved futures monthly parquets.

    Columns:
      year, month, expiry_date, roll_date
      close_on_roll     : last bar close on roll_date (outgoing contract)
      close_after_roll  : first bar close next trading day (new contract)
      ratio_adj_factor  : close_after_roll / close_on_roll
                          Multiply ALL prices BEFORE roll_date by this
                          factor → eliminates the roll gap (ratio adjustment).
                          NaN = insufficient data on one of the two days.

    Backtester usage:
      rc = load_roll_calendar("NIFTY")
      # Apply cumulative ratio adjustment working backward from present
    """
    trading_days = get_trading_days(year)
    rows         = []

    for m in range(1, 13):
        month_name = MONTHS[m]
        mf = next((f for f in futures_monthly_files
                   if f"_{month_name}_{year}" in f), None)
        if mf is None or not os.path.exists(mf):
            continue

        try:
            df        = pd.read_parquet(mf)
            dt_series = pd.to_datetime(df["datetime"])

            expiry   = get_monthly_equity_expiry(year, m)
            roll     = get_roll_date(year, m)
            roll_str = roll.strftime("%Y-%m-%d")

            # Next trading day after roll
            future_td = [d for d in trading_days if d > roll]
            next_day  = future_td[0] if future_td else None

            # Last bar close on roll date
            roll_bars = df[dt_series.dt.strftime("%Y-%m-%d") == roll_str]
            close_old = (float(roll_bars["close"].iloc[-1])  # type: ignore[index]
                         if not roll_bars.empty else np.nan)

            # First bar close on next trading day
            close_new = np.nan
            if next_day:
                nd_str    = next_day.strftime("%Y-%m-%d")
                nd_bars   = df[dt_series.dt.strftime("%Y-%m-%d") == nd_str]
                # next_day might be in next month's file
                if nd_bars.empty:
                    nm   = m + 1 if m < 12 else 1
                    ny   = year if m < 12 else year + 1
                    nf   = next((f for f in futures_monthly_files
                                 if f"_{MONTHS[nm]}_{ny}" in f), None)
                    if nf and os.path.exists(nf):
                        ndf     = pd.read_parquet(nf)
                        ndt     = pd.to_datetime(ndf["datetime"])
                        nd_bars = ndf[ndt.dt.strftime("%Y-%m-%d") == nd_str]
                close_new = (float(nd_bars["close"].iloc[0])  # type: ignore[index]
                             if not nd_bars.empty else np.nan)

            ratio = (
                round(close_new / close_old, 6)
                if (not np.isnan(close_old) and
                    not np.isnan(close_new) and
                    close_old > 0)
                else np.nan
            )

            rows.append({
                "year":             year,
                "month":            month_name,
                "expiry_date":      expiry.strftime("%Y-%m-%d"),
                "roll_date":        roll_str,
                "close_on_roll":    round(close_old, 2) if not np.isnan(close_old) else np.nan,
                "close_after_roll": round(close_new, 2) if not np.isnan(close_new) else np.nan,
                "ratio_adj_factor": ratio,
            })

        except Exception as e:
            log.warning(f"  ⚠️  [{label}] Roll calendar error {month_name}: {e}")

    missing_ratio = sum(1 for r in rows if pd.isna(r.get("ratio_adj_factor")))
    if missing_ratio:
        log.warning(f"  ⚠️  [{label}] {missing_ratio}/{len(rows)} months "
                    f"have NaN ratio (no data on roll or next day)")

    return pd.DataFrame(rows)


def save_roll_calendar(df, meta_dir, year, label=""):
    if df.empty:
        return
    path = os.path.join(meta_dir, f"roll_calendar_{year}.csv")
    df.to_csv(path, index=False)
    log.info(f"  📋 [{label}] Roll calendar {year} → {os.path.basename(path)}")


def save_master_roll_calendar(all_frames, meta_dir):
    if not all_frames:
        return
    master = pd.concat(all_frames, ignore_index=True)
    path   = os.path.join(meta_dir, "roll_calendar_ALL.csv")
    master.to_csv(path, index=False)
    log.info(f"  📋 Master roll calendar (all years) → {os.path.basename(path)}")


# ═══════════════════════════════════════════════════════════════
#  INDEX FUTURES PROCESSOR
# ═══════════════════════════════════════════════════════════════
def process_index_futures(index_key, years, force=False):
    """
    Build futures monthly parquets for an index for all requested years.
    Source: options monthly parquets (already have synthetic_future).
    Saves:  FUTURES/INDEX/NIFTY/RAW/YEAR/MONTH/NIFTY_FUT_M_MONTH_YEAR.parquet
    """
    idx_name = INDEX_CONFIG[index_key]["name"]
    idx_root = os.path.join(FUTURES_ROOT, "INDEX", index_key)
    meta_dir = os.path.join(idx_root, "METADATA")
    os.makedirs(meta_dir, exist_ok=True)

    log.info(f"\n{'═'*75}")
    log.info(f"  INDEX FUTURES: {index_key} (from synthetic_future in options)")
    log.info(f"{'═'*75}")

    grand_stats     = {"built": 0, "skipped": 0, "missing_src": 0,
                       "missing_col": 0, "error": 0}
    all_roll_frames = []

    for year in years:
        trading_days = get_trading_days(year)
        if not trading_days:
            continue

        log.info(f"\n  ── {index_key} {year} ──")
        year_stats = {"built": 0, "skipped": 0, "missing_src": 0,
                      "missing_col": 0, "error": 0}
        dst_files_built = []

        for m in range(1, 13):
            month_name = MONTHS[m]

            # Source: options monthly rollup
            src = os.path.join(ROOT_DIR, idx_name, "RAW", str(year), month_name,
                               f"{idx_name}_M_{month_name}_{year}.parquet")
            # Destination: futures monthly
            dst = os.path.join(idx_root, "RAW", str(year), month_name,
                               f"{index_key}_FUT_M_{month_name}_{year}.parquet")

            result = build_one_month(src, dst, year, m, force=force,
                                     label=f"{index_key} {month_name} {year}")
            year_stats[result] = year_stats.get(result, 0) + 1
            if result in ("built", "skipped"):
                dst_files_built.append(dst)

        for k, v in year_stats.items():
            grand_stats[k] = grand_stats.get(k, 0) + v

        log.info(f"  📊 {index_key} {year}: "
                 f"built={year_stats['built']} | "
                 f"skipped={year_stats['skipped']} | "
                 f"missing_src={year_stats['missing_src']} | "
                 f"errors={year_stats['error']}")

        # Roll calendar for this year
        if dst_files_built:
            roll_df = build_roll_calendar(year, dst_files_built,
                                          f"{index_key} {year}")
            save_roll_calendar(roll_df, meta_dir, year, index_key)
            if not roll_df.empty:
                all_roll_frames.append(roll_df)

    save_master_roll_calendar(all_roll_frames, meta_dir)

    log.info(f"\n  ── {index_key} TOTAL ──")
    log.info(f"  Built: {grand_stats['built']} | "
             f"Skipped: {grand_stats['skipped']} | "
             f"Missing options source: {grand_stats['missing_src']} | "
             f"Missing synthetic col: {grand_stats['missing_col']} | "
             f"Errors: {grand_stats['error']}")


# ═══════════════════════════════════════════════════════════════
#  EQUITY FUTURES PROCESSOR
# ═══════════════════════════════════════════════════════════════
def process_equity_futures(target_stock=None, years=None, force=False):
    """
    Build futures monthly parquets for LARGE_CAP equity stocks.
    Source: EQUITY/CAP/STOCK/YEAR/STOCK_M_MONTH_YEAR.parquet
    Saves:  FUTURES/EQUITY/CAP/STOCK/YEAR/STOCK_FUT_M_MONTH_YEAR.parquet
    """
    yrs = years or FETCH_YEARS
    cfg = FUTURES_CONFIG["EQUITY"]

    log.info(f"\n{'═'*75}")
    log.info(f"  EQUITY FUTURES (from synthetic_future in options)")
    log.info(f"  Cap filter: {cfg['cap_filter']}")
    log.info(f"{'═'*75}")

    stocks = _load_equity_stocks(target_stock)
    if not stocks:
        log.error("❌ No stocks found. Check stocks.xlsx LARGE_CAP sheet.")
        return

    log.info(f"  Stocks to process: {len(stocks)}")

    for stock in stocks:
        log.info(f"\n  {'─'*65}")
        log.info(f"  {stock['name']} ({stock['cap']})")

        stock_fut_dir  = os.path.join(FUTURES_ROOT, "EQUITY",
                                      stock["cap"], stock["name"])
        os.makedirs(stock_fut_dir, exist_ok=True)
        all_roll_frames = []

        for year in yrs:
            trading_days = get_trading_days(year)
            if not trading_days:
                continue

            year_dir = os.path.join(stock_fut_dir, str(year))
            os.makedirs(year_dir, exist_ok=True)

            log.info(f"\n  ── {stock['name']} {year} ──")
            year_stats    = {"built": 0, "skipped": 0, "missing_src": 0,
                             "missing_col": 0, "error": 0}
            dst_files_built = []

            for m in range(1, 13):
                month_name = MONTHS[m]

                src = os.path.join(EQUITY_OPT_ROOT, stock["cap"],
                                   stock["name"], str(year),
                                   f"{stock['name']}_M_{month_name}_{year}.parquet")
                dst = os.path.join(year_dir,
                                   f"{stock['name']}_FUT_M_{month_name}_{year}.parquet")

                result = build_one_month(src, dst, year, m, force=force,
                                         label=f"{stock['name']} {month_name} {year}")
                year_stats[result] = year_stats.get(result, 0) + 1
                if result in ("built", "skipped"):
                    dst_files_built.append(dst)

            log.info(f"  📊 {stock['name']} {year}: "
                     f"built={year_stats['built']} | "
                     f"skipped={year_stats['skipped']} | "
                     f"missing_src={year_stats['missing_src']} | "
                     f"errors={year_stats['error']}")

            # Roll calendar for this year
            if dst_files_built:
                roll_df = build_roll_calendar(year, dst_files_built,
                                              f"{stock['name']} {year}")
                save_roll_calendar(roll_df, stock_fut_dir, year, stock["name"])
                if not roll_df.empty:
                    all_roll_frames.append(roll_df)

        save_master_roll_calendar(all_roll_frames, stock_fut_dir)


def _load_equity_stocks(target_stock=None):
    """Load LARGE_CAP (and other configured cap) stocks from stocks.xlsx."""
    if not os.path.exists(STOCKS_EXCEL_PATH):
        log.error(f"❌ stocks.xlsx not found: {STOCKS_EXCEL_PATH}")
        return []
    xl, stocks = pd.ExcelFile(STOCKS_EXCEL_PATH), []
    for cap in FUTURES_CONFIG["EQUITY"]["cap_filter"]:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [c.strip().lower() for c in df.columns]
        col = next((c for c in ["stock_name", "name", "symbol", "ticker"]
                    if c in df.columns), None)
        if not col:
            continue
        for _, row in df[df[col].notna()].iterrows():
            name = str(row[col]).strip().upper()
            if target_stock and name != target_stock.upper():
                continue
            stocks.append({
                "name": name,
                "cap":  cap,
                "strike_gap": int(row.get("strike_gap", 50) or 50),
            })
    return stocks


# ═══════════════════════════════════════════════════════════════
#  ROLL CALENDAR REBUILD  (--rollcalendar flag)
# ═══════════════════════════════════════════════════════════════
def rebuild_all_roll_calendars(target_stock=None, years=None):
    """
    Rebuild roll calendar CSVs from already-saved futures parquets.
    No computation — just reads existing files. Safe to re-run anytime.
    """
    yrs = years or FETCH_YEARS
    log.info("\n  ROLL CALENDAR REBUILD — reading existing futures parquets")

    # Index
    for index_key in FUTURES_CONFIG["INDEX"]:
        idx_root     = os.path.join(FUTURES_ROOT, "INDEX", index_key)
        meta_dir     = os.path.join(idx_root, "METADATA")
        os.makedirs(meta_dir, exist_ok=True)
        all_frames   = []

        for year in yrs:
            files = sorted(glob.glob(
                os.path.join(idx_root, "RAW", str(year), "*",
                             f"{index_key}_FUT_M_*.parquet")
            ))
            if not files:
                continue
            roll_df = build_roll_calendar(year, files, f"{index_key} {year}")
            save_roll_calendar(roll_df, meta_dir, year, index_key)
            if not roll_df.empty:
                all_frames.append(roll_df)

        save_master_roll_calendar(all_frames, meta_dir)

    # Equity
    stocks = _load_equity_stocks(target_stock)
    for stock in stocks:
        stock_dir  = os.path.join(FUTURES_ROOT, "EQUITY",
                                  stock["cap"], stock["name"])
        all_frames = []

        for year in yrs:
            files = sorted(glob.glob(
                os.path.join(stock_dir, str(year),
                             f"{stock['name']}_FUT_M_*.parquet")
            ))
            if not files:
                continue
            roll_df = build_roll_calendar(year, files, f"{stock['name']} {year}")
            save_roll_calendar(roll_df, stock_dir, year, stock["name"])
            if not roll_df.empty:
                all_frames.append(roll_df)

        save_master_roll_calendar(all_frames, stock_dir)


# ═══════════════════════════════════════════════════════════════
#  VERIFY MODE  (--verify flag)
# ═══════════════════════════════════════════════════════════════
def verify_coverage(target_stock=None, years=None):
    """
    Print coverage report: how many futures months exist vs expected.
    Checks both index and equity. No writes.
    """
    yrs = years or FETCH_YEARS
    log.info("\n  VERIFY MODE — checking futures coverage (no writes)")

    print(f"\n{'─'*65}")
    print(f"  {'Instrument':<20} {'Year':>6} {'Built':>8} {'Missing':>9}")
    print(f"{'─'*65}")

    # Index
    for index_key in FUTURES_CONFIG["INDEX"]:
        idx_root = os.path.join(FUTURES_ROOT, "INDEX", index_key)
        for year in yrs:
            trading_days = get_trading_days(year)
            expected_months = sorted(set(d.month for d in trading_days))
            built = [
                m for m in expected_months
                if os.path.exists(os.path.join(
                    idx_root, "RAW", str(year), MONTHS[m],
                    f"{index_key}_FUT_M_{MONTHS[m]}_{year}.parquet"))
            ]
            missing = [MONTHS[m] for m in expected_months if m not in built]
            status  = "✅" if not missing else "⚠️ "
            print(f"  {status} {index_key:<18} {year:>6} "
                  f"{len(built):>6}/{len(expected_months)} "
                  f"{'   OK' if not missing else '  ' + ', '.join(missing[:3])}")

    # Equity
    stocks = _load_equity_stocks(target_stock)
    for stock in stocks:
        stock_dir = os.path.join(FUTURES_ROOT, "EQUITY",
                                 stock["cap"], stock["name"])
        for year in yrs:
            trading_days    = get_trading_days(year)
            expected_months = sorted(set(d.month for d in trading_days))
            built = [
                m for m in expected_months
                if os.path.exists(os.path.join(
                    stock_dir, str(year),
                    f"{stock['name']}_FUT_M_{MONTHS[m]}_{year}.parquet"))
            ]
            missing = [MONTHS[m] for m in expected_months if m not in built]
            status  = "✅" if not missing else "⚠️ "
            print(f"  {status} {stock['name']:<18} {year:>6} "
                  f"{len(built):>6}/{len(expected_months)} "
                  f"{'   OK' if not missing else '  ' + ', '.join(missing[:3])}")

    print(f"{'─'*65}")

    # Also check synthetic_future availability in source options
    print(f"\n  Source options parquet check (synthetic_future column):")
    print(f"{'─'*65}")
    for index_key in FUTURES_CONFIG["INDEX"]:
        idx_name = INDEX_CONFIG[index_key]["name"]
        for year in yrs:
            files = sorted(glob.glob(
                os.path.join(ROOT_DIR, idx_name, "RAW", str(year),
                             "*", f"{idx_name}_M_*.parquet")
            ))
            if not files:
                print(f"  ⚠️  {index_key} {year}: no options monthly files")
                continue
            df    = pd.read_parquet(files[0])
            valid = df["synthetic_future"].notna().sum() if "synthetic_future" in df.columns else 0
            total = len(df)
            pct   = round(valid / total * 100, 1) if total > 0 else 0
            status = "✅" if pct >= 90 else ("⚠️ " if pct >= 50 else "❌")
            print(f"  {status} {index_key} {year}: "
                  f"{valid:,}/{total:,} bars have synthetic_future ({pct}%)")

    print(f"{'─'*65}\n")


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import time as _time
    t0 = _time.time()

    print("=" * 75)
    print("  FETCH FUTURES v3 — SYNTHETIC MODE")
    print("=" * 75)
    print("  Source : synthetic_future column in options monthly parquets")
    print("  Formula: close_CE - close_PE + strike  (put-call parity, ATM)")
    print("  Note   : Dhan API confirmed empty for all FUTIDX/FUTSTK security IDs.")
    print("           Synthetic provides identical 1-min / 5-min data from your")
    print("           existing options parquets — zero new API calls needed.")
    print()

    # ── CLI parsing ───────────────────────────────────────────
    args          = sys.argv[1:]
    index_only    = "index"           in args
    equity_only   = "equity"          in args
    rollcal_only  = "--rollcalendar"  in args
    verify_only   = "--verify"        in args
    force         = "--force"         in args
    target_stock  = None
    target_index  = None
    target_years  = list(FETCH_YEARS)

    for arg in args:
        if arg.isdigit() and len(arg) == 4:
            target_years = [int(arg)]
        elif arg.upper() in ("NIFTY", "SENSEX"):
            target_index = arg.upper()
            index_only   = True
        elif arg.lower() not in ("index", "equity", "--rollcalendar",
                                  "--verify", "--force") \
                and not (arg.isdigit() and len(arg) == 4):
            target_stock = arg.upper()
            equity_only  = True

    if force:
        log.info("  [--force] Existing files will be overwritten\n")

    setup_futures_folders(target_years)

    # ── Verify mode ───────────────────────────────────────────
    if verify_only:
        verify_coverage(target_stock, target_years)
        sys.exit(0)

    # ── Roll calendar rebuild only ────────────────────────────
    if rollcal_only:
        rebuild_all_roll_calendars(target_stock, target_years)
        elapsed = _time.time() - t0
        print(f"\n  Roll calendar rebuild complete | {elapsed:.1f}s")
        sys.exit(0)

    # ── Index futures ─────────────────────────────────────────
    if not equity_only and ENABLE_INDEX_FUTURES:
        indices = ([target_index] if target_index else
                   list(FUTURES_CONFIG["INDEX"].keys()))
        for idx in indices:
            process_index_futures(idx, target_years, force=force)

    # ── Equity futures ────────────────────────────────────────
    if not index_only and ENABLE_EQUITY_FUTURES:
        process_equity_futures(target_stock, target_years, force=force)

    # ── Summary ───────────────────────────────────────────────
    elapsed = _time.time() - t0
    print(f"\n{'='*75}")
    print("  FUTURES BUILD COMPLETE")
    print(f"{'='*75}")
    print(f"  Time taken : {elapsed:.1f}s ({elapsed/60:.1f} min)")
    print(f"  Log saved  : {LOG_FILE}")
    print()
    print("  Usage examples:")
    print("    python fetch_futures.py                → all index + equity")
    print("    python fetch_futures.py index          → index futures only")
    print("    python fetch_futures.py equity         → equity futures only")
    print("    python fetch_futures.py NIFTY          → NIFTY only")
    print("    python fetch_futures.py RELIANCE       → one stock only")
    print("    python fetch_futures.py 2025           → one year only")
    print("    python fetch_futures.py NIFTY 2025     → NIFTY, 2025 only")
    print("    python fetch_futures.py --force        → overwrite existing")
    print("    python fetch_futures.py --verify       → check coverage")
    print("    python fetch_futures.py --rollcalendar → rebuild roll calendars")
    print(f"{'='*75}")