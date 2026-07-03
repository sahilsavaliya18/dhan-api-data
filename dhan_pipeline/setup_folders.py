# ============================================================
#  setup_folders.py
#  Creates folder structure + trading calendars
#  Supports: NIFTY, SENSEX, EQUITY (LARGE/MID/SMALL CAP)
#  Run BEFORE fetching any data.
# ============================================================

import os
import sys
import calendar
import pandas as pd
from datetime import date, timedelta
from dhan_pipeline.config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, EQUITY_EXPIRY_RULES, STOCKS_EXCEL_PATH
)

# ── Constants (imported from shared_utils — single source of truth) ───
from dhan_pipeline.shared_utils import MONTHS, CAP_CATEGORIES

def get_week_label(dt):
    return f"WEEK{(dt.day - 1) // 7 + 1}"

# ── NSE HOLIDAYS 2021–2026 ────────────────────────────────────
NSE_HOLIDAYS = {
    2021: {
        date(2021, 1, 26), date(2021, 3, 11), date(2021, 3, 29), date(2021, 4, 2),
        date(2021, 4, 14), date(2021, 4, 21), date(2021, 5, 13), date(2021, 7, 21),
        date(2021, 8, 19), date(2021, 10, 15), date(2021, 11, 4), date(2021, 11, 5),
        date(2021, 11, 19), date(2021, 12, 25),
    },
    2022: {
        date(2022, 1, 26), date(2022, 3, 1), date(2022, 3, 18), date(2022, 4, 14),
        date(2022, 4, 15), date(2022, 5, 3), date(2022, 8, 9), date(2022, 8, 15),
        date(2022, 8, 31), date(2022, 10, 5), date(2022, 10, 24), date(2022, 10, 26),
        date(2022, 11, 8), date(2022, 12, 25),
    },
    2023: {
        date(2023, 1, 26), date(2023, 3, 7), date(2023, 3, 30), date(2023, 4, 4),
        date(2023, 4, 7), date(2023, 4, 14), date(2023, 5, 1), date(2023, 6, 28),
        date(2023, 8, 15), date(2023, 9, 19), date(2023, 10, 2), date(2023, 10, 24),
        date(2023, 11, 13), date(2023, 11, 14), date(2023, 11, 27), date(2023, 12, 25),
    },
    2024: {
        date(2024, 1, 22), date(2024, 1, 26), date(2024, 3, 25), date(2024, 4, 9),
        date(2024, 4, 11), date(2024, 4, 14), date(2024, 4, 17), date(2024, 5, 23),
        date(2024, 6, 17), date(2024, 7, 17), date(2024, 8, 15), date(2024, 10, 2),
        date(2024, 11, 1), date(2024, 11, 15), date(2024, 12, 25),
    },
    2025: {
        date(2025, 1, 26), date(2025, 2, 26), date(2025, 3, 14), date(2025, 4, 14),
        date(2025, 4, 18), date(2025, 5, 1), date(2025, 8, 15), date(2025, 8, 27),
        date(2025, 10, 2), date(2025, 10, 24), date(2025, 10, 25), date(2025, 11, 5),
        date(2025, 12, 25),
    },
    # ── 2026 holidays — verified from official NSE circular ────
    # Source: NSE Circular, nseindia.com trading holidays 2026
    # Note: Mahashivratri (Feb 15) and Independence Day (Aug 15)
    #       fall on weekends in 2026 — NOT trading holidays.
    2026: {
        date(2026, 1, 15),   # Municipal Corporation Election (Maharashtra)
        date(2026, 1, 26),   # Republic Day
        date(2026, 3, 3),    # Holi
        date(2026, 3, 26),   # Shri Ram Navami
        date(2026, 3, 31),   # Shri Mahavir Jayanti
        date(2026, 4, 3),    # Good Friday
        date(2026, 4, 14),   # Dr. Baba Saheb Ambedkar Jayanti
        date(2026, 5, 1),    # Maharashtra Day
        date(2026, 5, 28),   # Bakri Id
        date(2026, 6, 26),   # Muharram
        date(2026, 9, 14),   # Ganesh Chaturthi
        date(2026, 10, 2),   # Mahatma Gandhi Jayanti
        date(2026, 10, 20),  # Dussehra
        date(2026, 11, 10),  # Diwali-Balipratipada
        date(2026, 11, 24),  # Prakash Gurpurb Sri Guru Nanak Dev
        date(2026, 12, 25),  # Christmas
    },
}

def get_all_holidays():
    """Flat set of all known holidays across all years."""
    all_h = set()
    for h in NSE_HOLIDAYS.values():
        all_h |= h
    return all_h

ALL_HOLIDAYS = get_all_holidays()

def get_trading_days(year):
    """Mon–Fri excluding NSE holidays."""
    holidays = NSE_HOLIDAYS.get(year, set())
    days, d = [], date(year, 1, 1)
    while d.year == year:
        if d.weekday() < 5 and d not in holidays:
            days.append(d)
        d += timedelta(days=1)
    return days

def get_expiry_weekly_day(index_key, trade_date):
    for rule in INDEX_CONFIG[index_key]["expiry_rules"]:
        if date.fromisoformat(rule["from_date"]) <= trade_date <= date.fromisoformat(rule["to_date"]):
            return rule["weekly_day"]
    return None

# ── EQUITY EXPIRY HELPERS ─────────────────────────────────────
def get_equity_expiry_weekday(ref_date):
    """Return weekday (0=Mon…4=Fri) for monthly equity expiry on a given date."""
    for rule in EQUITY_EXPIRY_RULES:
        if date.fromisoformat(rule["from_date"]) <= ref_date <= date.fromisoformat(rule["to_date"]):
            return rule["monthly_day"]
    return 3  # default Thursday

def get_monthly_equity_expiry(year, month):
    """
    Last Thursday (or Tuesday from Sep-2025) of the month,
    shifted backward if that day is a holiday or weekend.
    """
    ref = date(year, month, 1)
    weekday = get_equity_expiry_weekday(ref)
    last_day = calendar.monthrange(year, month)[1]
    d = date(year, month, last_day)
    while d.weekday() != weekday:
        d -= timedelta(days=1)
    # Move back past holidays
    holidays = NSE_HOLIDAYS.get(year, set())
    while d in holidays or d.weekday() >= 5:
        d -= timedelta(days=1)
    return d

# ── LOAD STOCKS FROM EXCEL ────────────────────────────────────

def load_equity_stocks():
    """Read stocks.xlsx; returns dict cap → list of stock_names."""
    if not os.path.exists(STOCKS_EXCEL_PATH):
        print(f"  ⚠️  stocks.xlsx not found at: {STOCKS_EXCEL_PATH}")
        print(f"       Create it with sheets: LARGE_CAP | MID_CAP | SMALL_CAP")
        print(f"       Required column: stock_name")
        return {}

    xl = pd.ExcelFile(STOCKS_EXCEL_PATH)
    stocks = {}

    for cap in CAP_CATEGORIES:
        if cap in xl.sheet_names:
            df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]
            
            # Normalize column names (strip + lower)
            df.columns = [str(c).strip().lower() for c in df.columns]  # type: ignore[assignment]
            
            # Try possible column name variations
            possible_names = ["stock_name", "stock name", "name", "symbol", "ticker", "scrip"]
            stock_col = None
            for col in possible_names:
                if col in df.columns:
                    stock_col = col
                    break
            
            if stock_col is None:
                print(f"  ⚠️  Sheet '{cap}' does not have any of these columns: {possible_names}")
                print(f"       Found columns: {list(df.columns)}")
                stocks[cap] = []
                continue
                
            # Clean and extract valid stock names
            df_clean = df[df[stock_col].notna() & df[stock_col].astype(str).str.strip().ne('')]
            valid = df_clean[stock_col].astype(str).str.strip().tolist()  # type: ignore[union-attr]
            
            stocks[cap] = valid
            print(f"  ✅ {cap}: {len(valid)} stocks loaded from column '{stock_col}'")
        else:
            stocks[cap] = []
            print(f"  ⚠️  Sheet '{cap}' not found in stocks.xlsx")

    return stocks

# ── INDEX SETUP ───────────────────────────────────────────────
def setup_index(index_key, years):
    cfg = INDEX_CONFIG[index_key]
    index_root = os.path.join(ROOT_DIR, cfg["name"])
    print(f"\n{'─'*65}")
    print(f"  SETTING UP {cfg['name']}")
    print(f"{'─'*65}")

    os.makedirs(os.path.join(index_root, "METADATA"), exist_ok=True)
    os.makedirs(os.path.join(index_root, "RAW"), exist_ok=True)

    total_days = 0
    for year in years:
        print(f"\n  📁 {year}...")
        trading_days = get_trading_days(year)
        for d in trading_days:
            week_path = os.path.join(index_root, "RAW", str(year), MONTHS[d.month], get_week_label(d))
            os.makedirs(week_path, exist_ok=True)

        rows = [{
            "date": d.strftime("%Y-%m-%d"),
            "day_name": d.strftime("%A"),
            "month": MONTHS[d.month],
            "week": get_week_label(d),
            "month_num": d.month,
            "weekly_expiry_day": get_expiry_weekly_day(index_key, d),
        } for d in trading_days]

        cal_path = os.path.join(index_root, "METADATA", f"trading_days_{year}.csv")
        pd.DataFrame(rows).to_csv(cal_path, index=False)
        print(f"  ✅ {year}: {len(trading_days)} days | calendar saved")
        total_days += len(trading_days)

    print(f"\n  🎉 {cfg['name']} setup complete — {total_days} total trading days")

# ── EQUITY SETUP ──────────────────────────────────────────────
def setup_equity(years):
    equity_root  = os.path.join(ROOT_DIR, "EQUITY")
    meta_dir     = os.path.join(equity_root, "METADATA")
    os.makedirs(meta_dir, exist_ok=True)

    print(f"\n{'─'*65}")
    print(f"  SETTING UP EQUITY")
    print(f"{'─'*65}")

    # ── Shared trading calendar (same holidays for all stocks) ─
    for year in years:
        trading_days = get_trading_days(year)
        rows = []
        for d in trading_days:
            expiry = get_monthly_equity_expiry(d.year, d.month)
            rows.append({
                "date":            d.strftime("%Y-%m-%d"),
                "day_name":        d.strftime("%A"),
                "month":           MONTHS[d.month],
                "month_num":       d.month,
                "monthly_expiry":  expiry.strftime("%Y-%m-%d"),
                "expiry_weekday":  get_equity_expiry_weekday(d),
            })
        cal_path = os.path.join(meta_dir, f"trading_days_{year}.csv")
        pd.DataFrame(rows).to_csv(cal_path, index=False)
        print(f"  ✅ Equity calendar {year}: {len(trading_days)} days saved")

    # ── Per-stock folders ─────────────────────────────────────
    stocks = load_equity_stocks()
    if not stocks:
        print("  ⚠️  No stocks loaded — folders not created.")
        print("       Add stocks to Excel then re-run setup_folders.py")
        return

    total_stocks = 0
    for cap in CAP_CATEGORIES:
        cap_dir = os.path.join(equity_root, cap)
        os.makedirs(cap_dir, exist_ok=True)

        for stock_name in stocks.get(cap, []):
            stock_root = os.path.join(cap_dir, stock_name.upper())
            for year in years:
                year_dir  = os.path.join(stock_root, str(year))
                temp_dir  = os.path.join(year_dir, "TEMP")
                os.makedirs(year_dir, exist_ok=True)
                os.makedirs(temp_dir, exist_ok=True)
            total_stocks += 1

        if stocks.get(cap):
            print(f"  📂 {cap}: {len(stocks[cap])} stocks × {len(years)} years created")

    print(f"\n  🎉 Equity setup complete — {total_stocks} stocks × {len(years)} years")

# ── MAIN ─────────────────────────────────────────────────────
if __name__ == "__main__":
    print("=" * 70)
    print("  OPTIONS DATA PIPELINE — FOLDER SETUP")
    print("=" * 70)

    years_to_setup = FETCH_YEARS
    if len(sys.argv) >= 2 and sys.argv[1].isdigit():
        years_to_setup = [int(sys.argv[1])]

    if ENABLE_NIFTY:
        setup_index("NIFTY", years_to_setup)
    if ENABLE_SENSEX:
        setup_index("SENSEX", years_to_setup)
    if ENABLE_EQUITY:
        setup_equity(years_to_setup)

    print(f"\n{'='*70}")
    print("  SETUP COMPLETE ✓")
    print("  Next step: python fetch_data.py  (for NIFTY/SENSEX)")
    print("             python fetch_equity.py  (for equity stocks)")
    print(f"{'='*70}")
